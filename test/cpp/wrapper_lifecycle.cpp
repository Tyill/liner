// Regression tests for cpp/liner_broker.h, run by test/sqlite/integration_cpp_wrapper_lifecycle.py
// (the binary is built with ASan+UBSan):
// 1. setStatusCallback is init-only before the first run(): refused inside a receive callback
//    and after run(), keeping the first callback.
// 2. stop() answered LNR_ERR_BUSY and setStatusCallback answered LNR_ERR_INVALID_ARG (already ran)
//    return false at once, without waiting; the first callback is kept.
// 3. The broker deleted inside its receive callback: the delete is refused and reported on
//    stderr, the callbacks are kept and the leaked client still delivers, the process goes on
//    (child process).
// 4. Attempting to replace or clear the status callback while statuses arrive is refused (init-only)
//    and keeps the first callback. An empty receive callback is refused.
// 5. One thread of the client died during its start: run() answers true, the client is not
//    running and the thread still alive keeps calling the receive callback it was given: the
//    second run() must not free it.
// 6. run() on a stopped client from several threads at once, each with its own callback:
//    none of them frees the callback the listener thread uses.
// 7. The receive callback gets the whole message, with a zero byte inside, and both topics
//    as std::string_view; every kind of a callable taking std::string_view given to `run` is
//    accepted, one taking const std::string& does not compile; an empty callback or a null function pointer
//    is refused. Needs C++17.
// 8. sendTo and sendAll accept std::string_view slices (with embedded NUL and no terminator),
//    const char*, and std::string; an empty std::string_view is refused without dereferencing null.

#include "liner_broker.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {

int g_failures = 0;

void check(bool ok, const char* what) {
    std::printf("%s: %s\n", ok ? "ok" : "FAIL", what);
    std::fflush(stdout);
    if (!ok) {
        ++g_failures;
    }
}

void sleepMs(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

bool waitUntil(const std::function<bool()>& pred, int timeoutMs) {
    const std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) {
            return true;
        }
        sleepMs(10);
    }
    return pred();
}

long long elapsedMs(const std::chrono::steady_clock::time_point& t0) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - t0)
        .count();
}

std::atomic<int> g_received{0};
std::atomic<int> g_setResult{-1};
std::atomic<int> g_oldHits{0};
std::atomic<int> g_newHits{0};

LinerBroker* g_changer = nullptr;  // scene 1
LinerBroker* g_doomed = nullptr;   // scene 3, child process only

void onStatusOld(int, std::string_view, std::string_view, std::string_view) {
    ++g_oldHits;
}

void onStatusNew(int, std::string_view, std::string_view, std::string_view) {
    ++g_newHits;
}

void onRecvNoop(std::string_view, std::string_view, std::string_view) {}

std::atomic<int> g_recvHits{0};
std::atomic<bool> g_recvOk{false};
std::string g_recvTopic;
std::string g_recvMsg;
// Case 7: the receive callback as a function pointer. What it saw is in the four variables
// above.
void onRecvView(std::string_view to, std::string_view from, std::string_view data) {
    ++g_recvHits;
    g_recvOk = g_recvOk.load() && to == g_recvTopic && from == "wrap_s7" && data == g_recvMsg;
}
// `noexcept` is part of the function pointer type.
void onRecvViewNoexcept(std::string_view to, std::string_view from,
                        std::string_view data) noexcept {
    onRecvView(to, from, data);
}

// Case 7, one round: the listener `lisName` on `lisTopic` is created and started with `cb`,
// the sender "wrap_s7" sends `msg` to `lisTopic`; true when `cb` was called within 5 s. What
// `cb` saw is its own check.
template <class CB>
bool receiveRound(const char* lisName, const char* lisTopic, const std::string& addr,
                  const std::string& db, const std::string& msg, std::atomic<int>& hits, CB cb) {
    LinerBroker lis = LinerBroker::createSqlite(lisName, lisTopic, addr, db);
    LinerBroker snd = LinerBroker::createSqlite("wrap_snd7", "wrap_s7", "127.0.0.1:0", db);
    const bool sent = lis.isValid() && lis.run(std::move(cb)) && lis.subscribe("wrap_s7") &&
                      snd.isValid() && snd.run(&onRecvNoop) && snd.sendTo(lisTopic, msg);
    return sent && waitUntil([&hits] { return hits.load() > 0; }, 5000);
}

std::atomic<bool> g_blockEntered{false};
std::atomic<bool> g_blockReleased{false};

// Scene 2: keeps the listener thread inside its callback until the test lets it go.
void onRecvBlock(std::string_view, std::string_view, std::string_view) {
    g_blockEntered = true;
    waitUntil([] { return g_blockReleased.load(); }, 30000);
}

void onRecvSetStatus(std::string_view, std::string_view, std::string_view) {
    if (g_received.fetch_add(1) != 0) {
        return;
    }
    LinerBroker* changer = g_changer;
    if (changer) {
        g_setResult = changer->setStatusCallback(&onStatusNew) ? 1 : 0;
    }
}

std::atomic<bool> g_deleteReturned{false};
std::atomic<int> g_deleteHits{0};

void onRecvDelete(std::string_view, std::string_view, std::string_view) {
    if (g_deleteReturned.load()) {
        ++g_deleteHits;  // the leaked client still delivers
        return;
    }
    LinerBroker* doomed = g_doomed;
    g_doomed = nullptr;
    delete doomed;  // refused inside the callback: reported on stderr, the client is leaked
    g_deleteReturned = true;
}

// Scene 3, run in the child process: the client receives one message and deletes its broker
// inside the callback. Ends from the main thread once the callback has returned.
int deathChild(const std::string& addr, const std::string& db) {
    g_doomed = new LinerBroker(LinerBroker::createSqlite("wrap_lis3", "wrap_t3", addr, db));
    LinerBroker snd = LinerBroker::createSqlite("wrap_snd3", "wrap_s3", "127.0.0.1:0", db);
    if (!g_doomed->isValid() || !g_doomed->run(&onRecvDelete) || !snd.run(&onRecvNoop)
        || !snd.sendTo("wrap_t3", "m1")) {
        return 4;  // the scene did not start
    }
    while (!g_deleteReturned.load()) {
        sleepMs(50);
    }
    sleepMs(200);  // the callback returns to the library
    // The leaked client goes on delivering, into the callback that was not freed.
    if (!snd.sendTo("wrap_t3", "m2")) {
        return 5;
    }
    for (int i = 0; i < 100 && g_deleteHits.load() < 1; ++i) {
        sleepMs(50);
    }
    return g_deleteHits.load() == 1 ? 0 : 6;
}

// Runs `deathChild` in a child process; true when it ended with code 0. `output` gets its stderr.
bool deathTest(const std::string& addr, const std::string& db, std::string* output) {
    int fds[2];
    if (pipe(fds) != 0) {
        return false;
    }
    std::fflush(stdout);
    std::fflush(stderr);
    const pid_t pid = fork();
    if (pid == 0) {
        dup2(fds[1], STDERR_FILENO);
        close(fds[0]);
        close(fds[1]);
        struct rlimit noCore;
        noCore.rlim_cur = 0;
        noCore.rlim_max = 0;
        setrlimit(RLIMIT_CORE, &noCore);
        _exit(deathChild(addr, db));
    }
    close(fds[1]);
    int status = 0;
    bool exited = false;
    for (int i = 0; i < 1000 && !(exited = waitpid(pid, &status, WNOHANG) == pid); ++i) {
        sleepMs(10);
    }
    if (!exited) {
        kill(pid, SIGKILL);
        waitpid(pid, &status, 0);
    }
    char buf[512];
    ssize_t n;
    while ((n = read(fds[0], buf, sizeof buf)) > 0) {
        output->append(buf, static_cast<std::size_t>(n));
    }
    close(fds[0]);
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: wrapper_lifecycle <listen_addr> <sqlite_db>\n");
        return 2;
    }
    const std::string addr = argv[1];
    const std::string db = argv[2];

    // 1) setStatusCallback is init-only before the first run() and refused inside receive callback.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis1", "wrap_t1", addr, db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd1", "wrap_s1", "127.0.0.1:0", db);
        g_received = 0;
        g_setResult = -1;
        g_oldHits = 0;
        g_newHits = 0;
        g_changer = &lis;
        check(lis.isValid() && lis.setStatusCallback(&onStatusOld), "1: old status callback installed before run");
        check(lis.run(&onRecvSetStatus), "1: listener started");
        check(lis.subscribe("wrap_s1"), "1: sender topic subscribed");
        check(snd.isValid() && snd.run(&onRecvNoop), "1: sender started");
        check(snd.sendTo("wrap_t1", "m1"), "1: message sent");
        check(waitUntil([] { return g_setResult.load() >= 0; }, 5000),
              "1: setStatusCallback called from inside the receive callback");
        check(g_setResult.load() == 0, "1: it is refused");
        snd.stop();  // the peer goes away
        check(waitUntil([] { return g_oldHits.load() > 0; }, 5000),
              "1: the next status still goes to the old callback");
        sleepMs(300);
        check(g_newHits.load() == 0, "1: the refused callback got nothing");
        check(!lis.setStatusCallback(&onStatusNew) && lis.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "1: repeat/late setStatusCallback is refused outside a callback too");
        check(snd.run(&onRecvNoop), "1: sender restarted");
        check(snd.sendTo("wrap_t1", "m2"), "1: second message sent");
        sleepMs(300);
        check(g_newHits.load() == 0, "1: statuses still do not go to the refused callback");
        g_changer = nullptr;
        lis.stop();
        snd.stop();
    }

    // 2) Another call on the same handle is in flight. The receive callback of the listener
    //    blocks, so the stop() that gets the library first waits in the join of the listener
    //    thread; the library answers LNR_ERR_BUSY to any other call until then.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis2", "wrap_t2", "127.0.0.1:0", db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd2", "wrap_s2", "127.0.0.1:0", db);
        std::atomic<int> first{-1};   // 1: succeeded, 0: refused, -1: the call has not returned
        std::atomic<int> second{-1};
        std::atomic<int> setStatus{-1};
        std::atomic<int> stopError{0};
        std::atomic<int> setError{0};
        std::atomic<long long> stopMs{-1};
        std::atomic<long long> setMs{-1};
        g_blockEntered = false;
        g_blockReleased = false;
        g_oldHits = 0;
        g_newHits = 0;
        check(lis.isValid() && lis.setStatusCallback(&onStatusOld), "2: old status callback installed before run");
        check(lis.run(&onRecvBlock), "2: listener started");
        check(lis.subscribe("wrap_s2"), "2: sender topic subscribed");
        check(snd.isValid() && snd.run(&onRecvNoop), "2: sender started");
        check(snd.sendTo("wrap_t2", "m"), "2: message sent");
        check(waitUntil([] { return g_blockEntered.load(); }, 5000), "2: receive callback started");

        std::thread stopThread([&] { first = lis.stop() ? 1 : 0; });
        sleepMs(300);  // the stop is in flight until the receive callback returns
        std::thread secondThread([&] {
            const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
            second = lis.stop() ? 1 : 0;
            stopError = lis.lastErrorCode();
            stopMs = elapsedMs(t0);
        });
        std::thread setThread([&] {
            const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
            setStatus = lis.setStatusCallback(&onStatusNew) ? 1 : 0;
            setError = lis.lastErrorCode();
            setMs = elapsedMs(t0);
        });
        secondThread.join();
        setThread.join();
        check(second.load() == 0 && stopError.load() == LNR_ERR_BUSY,
              "2: the second stop() is refused at once with LNR_ERR_BUSY");
        check(setStatus.load() == 0 && setError.load() == LNR_ERR_INVALID_ARG,
              "2: setStatusCallback is refused at once with LNR_ERR_INVALID_ARG (init-only)");
        check(stopMs.load() >= 0 && stopMs.load() < 1500 && setMs.load() >= 0 && setMs.load() < 1500,
              "2: neither call waited for the call in flight");
        check(first.load() == -1, "2: the first stop() is still in flight");
        g_blockReleased = true;
        stopThread.join();
        check(first.load() == 1 && !lis.isRunning(), "2: the first stop() succeeded once the call in flight returned");

        // The refused change left the old callback in place, and remains refused after stop().
        check(lis.run(&onRecvNoop), "2: listener restarted");
        snd.stop();  // the peer goes away
        check(waitUntil([] { return g_oldHits.load() > 0; }, 5000), "2: the next status goes to the old callback");
        sleepMs(300);
        check(g_newHits.load() == 0, "2: the refused callback got nothing");
        check(!lis.setStatusCallback(&onStatusNew) && lis.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "2: setStatusCallback remains refused after stop()");
        check(snd.run(&onRecvNoop), "2: sender restarted");
        check(snd.sendTo("wrap_t2", "m2"), "2: second message sent");
        sleepMs(300);
        check(g_newHits.load() == 0, "2: refused callback still got nothing");
        lis.stop();
        snd.stop();
    }

    // 3) Deleted from inside its receive callback: the library refuses the delete; the wrapper
    //    reports it and keeps the callbacks the client's threads may still call, the process goes on.
    {
        std::string output;
        const bool survived = deathTest(addr, db, &output);
        check(survived, "3: the broker deleted inside its receive callback does not end the process");
        check(output.find("lnr_delete_client refused, error 8") != std::string::npos,
              "3: the reason is reported on stderr");
        if (!(survived && output.find("lnr_delete_client refused, error 8") != std::string::npos)) {
            std::fprintf(stderr, "3: child process stderr:\n%s\n", output.c_str());
        }
    }

    // 4) Attempts to replace or clear the status callback while statuses arrive are refused
    //    (init-only) and leave the first callback in place.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis4", "wrap_t4", "127.0.0.1:0", db);
        LinerBroker peer = LinerBroker::createSqlite("wrap_peer4", "wrap_s4", "127.0.0.1:0", db);
        const std::shared_ptr<std::atomic<int>> hitsA(new std::atomic<int>(0));
        const std::shared_ptr<std::atomic<int>> hitsB(new std::atomic<int>(0));
        const LinerBroker::StatusCBack cbA = [hitsA](int, std::string_view, std::string_view, std::string_view) {
            ++*hitsA;
        };
        const LinerBroker::StatusCBack cbB = [hitsB](int, std::string_view, std::string_view, std::string_view) {
            ++*hitsB;
        };
        check(lis.isValid() && lis.setStatusCallback(cbA), "4: first status callback installed before run");
        check(lis.run(&onRecvNoop), "4: client started");
        check(lis.subscribe("wrap_s4"), "4: peer topic subscribed");
        std::atomic<bool> done{false};
        std::atomic<int> changes{0};
        std::atomic<int> refused{0};
        std::thread changer([&] {
            int step = 0;
            while (!done.load()) {
                const bool ok = step == 1 ? lis.setStatusCallback(LinerBroker::StatusCBack{})
                                          : lis.setStatusCallback(step == 0 ? cbB : cbA);
                if (ok) {
                    ++changes;
                } else {
                    ++refused;
                }
                step = (step + 1) % 3;
                sleepMs(1);
            }
        });
        for (int i = 0; i < 40 && !done.load(); ++i) {
            if (peer.run(&onRecvNoop)) {
                sleepMs(20);
                peer.stop();
            }
            sleepMs(20);
        }
        done = true;
        changer.join();
        check(lis.stop(), "4: stopped after the refused attempts");
        check(hitsA->load() > 0 && hitsB->load() == 0, "4: statuses went only to the first callback");
        check(changes.load() == 0 && refused.load() > 10, "4: every replace/clear attempt was refused");
        check(lis.run(&onRecvNoop) && !lis.setStatusCallback(cbA), "4: setStatusCallback stays refused after stop()");
        lis.stop();
        check(!lis.run(LinerBroker::ReceiveCBack{}) && !lis.isRunning(),
              "4: an empty receive callback is refused");
    }

    // 5) One thread of the client died during its start. The sender of the client needs
    //    descriptors its listener does not: started with a few free descriptors, it fails
    //    after the listener is up. run() answers true, the client is not running, and the
    //    listener thread keeps calling the receive callback it was given; a sanitizer reports
    //    a callback freed by the second run().
    {
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd5", "wrap_s5", "127.0.0.1:0", db);
        check(snd.isValid() && snd.run(&onRecvNoop), "5: sender started");
        struct rlimit origFd{};
        if (getrlimit(RLIMIT_NOFILE, &origFd) != 0) {
            std::perror("getrlimit");
            origFd.rlim_cur = 0;
        }
        bool met = false;  // a client whose run() answered true with one thread dead
        for (int freeSlots = 1; freeSlots <= 12 && !met && origFd.rlim_cur > 0; ++freeSlots) {
            const std::string suffix = std::to_string(freeSlots);
            const std::string topic = "wrap_t5_" + suffix;
            LinerBroker rcv = LinerBroker::createSqlite(
                "wrap_lis5_" + suffix, topic, "127.0.0.1:0", db);
            if (!rcv.isValid()) {
                continue;
            }
            // Few descriptors free: a little above what is open now, then filled up.
            const int nextFd = open("/dev/null", O_RDONLY);
            if (nextFd >= 0) {
                close(nextFd);
            }
            struct rlimit tight = origFd;
            tight.rlim_cur = static_cast<rlim_t>(nextFd + 64);
            std::vector<int> held;
            if (nextFd >= 0 && setrlimit(RLIMIT_NOFILE, &tight) == 0) {
                for (int fd = open("/dev/null", O_RDONLY); fd >= 0;
                     fd = open("/dev/null", O_RDONLY)) {
                    held.push_back(fd);
                }
                for (int i = 0; i < freeSlots && !held.empty(); ++i) {
                    close(held.back());
                    held.pop_back();
                }
            }
            const std::shared_ptr<std::atomic<int>> first(new std::atomic<int>(0));
            const std::shared_ptr<std::atomic<int>> second(new std::atomic<int>(0));
            const LinerBroker::ReceiveCBack cb1 =
                [first](std::string_view, std::string_view, std::string_view) { ++*first; };
            const LinerBroker::ReceiveCBack cb2 =
                [second](std::string_view, std::string_view, std::string_view) { ++*second; };
            const bool started = rcv.run(cb1);
            const bool running = rcv.isRunning();
            for (std::size_t i = 0; i < held.size(); ++i) {
                close(held[i]);
            }
            setrlimit(RLIMIT_NOFILE, &origFd);
            if (!started) {
                continue;
            }
            if (running) {
                rcv.stop();
                continue;
            }
            met = true;
            check(rcv.run(cb2), "5: the second run() is answered true by the library");
            check(!rcv.isRunning(), "5: the client is still not running");
            check(!rcv.run(LinerBroker::ReceiveCBack{}), "5: an empty receive callback is refused");
            check(snd.refresh_address_topic(topic), "5: address of the client refreshed");
            for (int i = 0; i < 5; ++i) {
                snd.sendTo(topic, "m");
            }
            sleepMs(500);
            check(first->load() > 0, "5: the thread still alive calls the first callback: it was kept");
            rcv.stop();
        }
        check(met, "5: a client with one thread dead was met");
        snd.stop();
    }

    // 6) run() on a stopped client from several threads at once, each with its own callback
    //    (heap-allocated: a freed one is reported by the sanitizers). The library keeps the
    //    callback of the thread that started the client and answers the others "already
    //    running": none of them may free the callback the listener thread uses.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis6", "wrap_t6", "127.0.0.1:0", db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd6", "wrap_s6", "127.0.0.1:0", db);
        check(lis.isValid() && lis.run(&onRecvNoop), "6: listener started");
        check(lis.subscribe("wrap_s6"), "6: sender topic subscribed");
        check(snd.isValid() && snd.run(&onRecvNoop), "6: sender started");
        const int threads = 4;
        const int rounds = 12;
        int starts = 0;     // rounds in which a run() answered true
        int delivered = 0;  // rounds in which the message came to one callback only
        for (int round = 0; round < rounds; ++round) {
            lis.stop();
            std::vector<std::shared_ptr<std::atomic<int>>> hits;
            std::vector<LinerBroker::ReceiveCBack> cbs;
            for (int i = 0; i < threads; ++i) {
                const std::shared_ptr<std::atomic<int>> hit(new std::atomic<int>(0));
                hits.push_back(hit);
                cbs.push_back([hit](std::string_view, std::string_view, std::string_view) {
                    ++*hit;
                });
            }
            std::atomic<int> go{0};
            std::atomic<int> ok{0};
            std::vector<std::thread> callers;
            for (int i = 0; i < threads; ++i) {
                callers.push_back(std::thread([&, i] {
                    while (go.load() == 0) {
                    }
                    if (lis.run(cbs[i])) {
                        ++ok;
                    }
                }));
            }
            go = 1;
            for (std::size_t i = 0; i < callers.size(); ++i) {
                callers[i].join();
            }
            starts += ok.load() > 0 ? 1 : 0;
            const auto total = [&hits] {
                int n = 0;
                for (const auto& hit : hits) {
                    n += hit->load();
                }
                return n;
            };
            check(snd.sendTo("wrap_t6", "m"), "6: message sent");
            if (waitUntil([&total] { return total() > 0; }, 5000)) {
                int used = 0;
                for (const auto& hit : hits) {
                    used += hit->load() > 0 ? 1 : 0;
                }
                delivered += used == 1 ? 1 : 0;
            }
        }
        check(starts == rounds, "6: the listener was started in every round");
        check(delivered == rounds,
              "6: every message came to the one callback the library kept");
        lis.stop();
        snd.stop();
    }


    // 7) The receive callback gets the whole message, with a zero byte inside, and both topics
    //    as std::string_view; every kind of a callable given to `run` is accepted. An empty
    //    callback and a null function pointer are refused.
    {
        const std::string msg = [] {
            std::string s(30000, 'x');
            s[10] = '\0';
            s[29999] = 'y';
            return s;
        }();
        // What a callback must see: the whole message, sent to `topic` of the listener from
        // the sender's topic.
        const auto expect = [&](std::atomic<int>& hits, std::atomic<bool>& ok, const char* topic) {
            return [&hits, &ok, topic, &msg](std::string_view to, std::string_view from,
                                             std::string_view data) {
                ++hits;
                ok = ok.load() && to == topic && from == "wrap_s7" && data.size() == msg.size() &&
                     data == msg;
            };
        };
        {
            std::atomic<int> hits{0};
            std::atomic<bool> ok{true};
            const LinerBroker::ReceiveCBack onView = expect(hits, ok, "wrap_t7a");
            check(receiveRound("wrap_lis7a", "wrap_t7a", addr, db, msg, hits, onView) && ok.load(),
                  "7: the ReceiveCBack alias got the whole message with both topics");
        }
        {
            std::atomic<int> hits{0};
            std::atomic<bool> ok{true};
            check(receiveRound("wrap_lis7b", "wrap_t7b", addr, db, msg, hits,
                               expect(hits, ok, "wrap_t7b")) && ok.load(),
                  "7: a lambda given to run directly got the whole message with both topics");
        }
        {
            std::atomic<int> hits{0};
            std::atomic<bool> ok{true};
            // Returning int.
            const auto onInt = expect(hits, ok, "wrap_t7c");
            check(receiveRound("wrap_lis7c", "wrap_t7c", addr, db, msg, hits,
                               [&onInt](std::string_view to, std::string_view from,
                                        std::string_view data) {
                                   onInt(to, from, data);
                                   return 0;
                               }) && ok.load(),
                  "7: a lambda returning int got the whole message");
        }
        {
            g_recvHits = 0;
            g_recvOk = true;
            g_recvTopic = "wrap_t7d";
            g_recvMsg = msg;
            const std::function<int(std::string_view, std::string_view, std::string_view)> onStd =
                [](std::string_view to, std::string_view from, std::string_view data) {
                    onRecvView(to, from, data);
                    return 0;
                };
            check(receiveRound("wrap_lis7d", "wrap_t7d", addr, db, msg, g_recvHits, onStd) &&
                      g_recvOk.load(),
                  "7: a std::function returning int got the whole message");
        }
        {
            g_recvHits = 0;
            g_recvOk = true;
            g_recvTopic = "wrap_t7e";
            g_recvMsg = msg;
            check(receiveRound("wrap_lis7e", "wrap_t7e", addr, db, msg, g_recvHits, &onRecvView) &&
                      g_recvOk.load(),
                  "7: a function pointer got the whole message with both topics");
        }
        {
            g_recvHits = 0;
            g_recvOk = true;
            g_recvTopic = "wrap_t7f";
            g_recvMsg = msg;
            // Named without `&`.
            check(receiveRound("wrap_lis7f", "wrap_t7f", addr, db, msg, g_recvHits,
                               onRecvViewNoexcept) &&
                      g_recvOk.load(),
                  "7: a noexcept function pointer got the whole message with both topics");
        }
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis7h", "wrap_t7h", addr, db);
        // An invalid client answers every check below with "refused" without looking at `cb`.
        check(lis.isValid(), "7: the client for the refusals is created");
        using Fn = void (*)(std::string_view, std::string_view, std::string_view);
        using FnNoexcept = void (*)(std::string_view, std::string_view, std::string_view) noexcept;
        Fn fn = nullptr;
        FnNoexcept fnNoexcept = nullptr;
        check(!lis.run(LinerBroker::ReceiveCBack{}) && !lis.isRunning(),
              "7: an empty callback is refused");
        check(!lis.run(nullptr) && !lis.isRunning(), "7: a null callback is refused");
        check(!lis.run(fn) && !lis.isRunning(), "7: a null function pointer is refused");
        check(!lis.run(fnNoexcept) && !lis.isRunning(),
              "7: a null noexcept function pointer is refused");
    }

    // 8) sendTo and sendAll take std::string_view without copying or needing a NUL terminator;
    //    empty default-constructed string_view (data() == nullptr) is refused cleanly.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis8", "wrap_t8", addr, db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd8", "wrap_s8", "127.0.0.1:0", db);
        std::mutex rxMu;
        std::vector<std::string> got;
        check(lis.isValid() && lis.subscribe("wrap_s8") &&
                  lis.run([&](std::string_view to, std::string_view from, std::string_view data) {
                      if (to == "wrap_t8" && from == "wrap_s8") {
                          std::lock_guard<std::mutex> lock(rxMu);
                          got.emplace_back(data.data(), data.size());
                      }
                  }),
              "8: listener started");
        check(snd.isValid() && snd.run(&onRecvNoop), "8: sender started");

        const std::string backing = std::string("XX\0ab\0cYY", 9);
        const std::string_view slice(backing.data() + 2, 5);  // "\0ab\0c", not NUL-terminated
        const std::string expectedSlice(slice.data(), slice.size());
        const char* cstr = "from_cstr";
        const std::string expectedStr = "from_std_string";
        const std::string_view emptyView{};

        check(!snd.sendTo("wrap_t8", emptyView) && snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendTo rejects empty string_view without crashing");
        check(!snd.sendAll("wrap_t8", emptyView) && snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendAll rejects empty string_view without crashing");
        check(!snd.sendTo(static_cast<const char*>(nullptr), slice) &&
                  snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendTo rejects null const char* topic cleanly");
        check(!snd.sendAll(static_cast<const char*>(nullptr), slice) &&
                  snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendAll rejects null const char* topic cleanly");
        const char* longTopicLiteral = "wrap_t8_long_topic_over_sso_limit";
        const std::string longTopicStr(longTopicLiteral);
        check(!snd.sendTo(longTopicLiteral, emptyView) && snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendTo const char* overload resolves for literal > SSO");
        check(!snd.sendAll(longTopicStr, emptyView) && snd.lastErrorCode() == LNR_ERR_INVALID_ARG,
              "8: sendAll std::string overload resolves cleanly");
        check(snd.sendTo("wrap_t8", slice), "8: sendTo accepts non-terminated string_view slice");
        check(snd.sendTo("wrap_t8", cstr), "8: sendTo accepts const char*");
        check(snd.sendAll("wrap_t8", slice), "8: sendAll accepts non-terminated string_view slice");
        check(snd.sendAll("wrap_t8", expectedStr), "8: sendAll accepts std::string");
        check(waitUntil([&] {
                  std::lock_guard<std::mutex> lock(rxMu);
                  return got.size() == 4;
              }, 5000),
              "8: all four messages delivered");
        std::lock_guard<std::mutex> lock(rxMu);
        check(got.size() == 4 && got[0] == expectedSlice && got[1] == cstr &&
                  got[2] == expectedSlice && got[3] == expectedStr,
              "8: delivered bytes match slices exactly including embedded NULs");
        lis.stop();
        snd.stop();
    }

    std::printf("%s\n", g_failures == 0 ? "TOTAL OK" : "FAILED");
    return g_failures == 0 ? 0 : 1;
}
