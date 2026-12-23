// Regression tests for cpp/liner_broker.h, run by test/sqlite/integration_cpp_wrapper_lifecycle.py:
// 1. A delete the library refuses inside a receive callback keeps the handle and callback state.
// 2. setStatusCallback refused inside a receive callback keeps the current callback.
// 3. Move-assignment over such a client keeps the old callback state as well.

#include "liner_broker.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <string>
#include <thread>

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

std::atomic<int> g_received{0};
std::atomic<bool> g_destroyed{false};
std::atomic<bool> g_moved{false};
std::atomic<int> g_setResult{-1};
std::atomic<int> g_oldHits{0};
std::atomic<int> g_newHits{0};

LinerBroker* g_doomed = nullptr;   // scene 1
LinerBroker* g_changer = nullptr;  // scene 2
LinerBroker* g_target = nullptr;   // scene 3
LinerBroker* g_fresh = nullptr;    // scene 3

void onStatusOld(int, const std::string&, const std::string&, const std::string&) {
    ++g_oldHits;
}

void onStatusNew(int, const std::string&, const std::string&, const std::string&) {
    ++g_newHits;
}

void onRecvNoop(const std::string&, const std::string&, const std::string&) {}

void onRecvDestroy(const std::string&, const std::string&, const std::string&) {
    if (g_received.fetch_add(1) + 1 != 1) {
        return;
    }
    LinerBroker* doomed = g_doomed;
    g_doomed = nullptr;
    delete doomed;  // lnr_delete_client is refused here
    g_destroyed = true;
}

void onRecvSetStatus(const std::string&, const std::string&, const std::string&) {
    if (g_received.fetch_add(1) != 0) {
        return;
    }
    LinerBroker* changer = g_changer;
    if (changer) {
        g_setResult = changer->setStatusCallback(&onStatusNew) ? 1 : 0;
    }
}

void onRecvMove(const std::string&, const std::string&, const std::string&) {
    if (g_received.fetch_add(1) != 0) {
        return;
    }
    LinerBroker* target = g_target;
    LinerBroker* fresh = g_fresh;
    if (target && fresh) {
        *target = std::move(*fresh);  // the delete of the old handle is refused here
        g_moved = true;
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: wrapper_lifecycle <listen_addr> <sqlite_db>\n");
        return 2;
    }
    const std::string addr = argv[1];
    const std::string db = argv[2];

    // 1) Destroyed from inside its receive callback.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis1", "wrap_t1", addr, db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd1", "wrap_s1", "127.0.0.1:0", db);
        g_received = 0;
        g_doomed = new LinerBroker(std::move(lis));
        check(g_doomed->isValid() && g_doomed->run(&onRecvDestroy), "1: listener started");
        check(snd.isValid() && snd.run(&onRecvNoop), "1: sender started");
        check(snd.sendTo("wrap_t1", "m1"), "1: first message sent");
        check(waitUntil([] { return g_destroyed.load(); }, 5000), "1: broker destroyed inside its receive callback");
        sleepMs(200);
        snd.sendTo("wrap_t1", "m2");
        sleepMs(500);
        check(g_received.load() == 1, "1: the refused client is stopped, nothing is delivered after the destructor");
        check(LinerBroker::deferredDeleteCount() == 1, "1: the refused handle and its callback state are kept");
        snd.stop();
        {
            LinerBroker trigger = LinerBroker::createSqlite("wrap_tmp1", "wrap_tmp1_t", "127.0.0.1:0", db);
        }
        check(LinerBroker::deferredDeleteCount() == 0, "1: the deferred delete completed outside the callback");
    }

    // 2) setStatusCallback from inside the receive callback.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis2", "wrap_t2", addr, db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd2", "wrap_s2", "127.0.0.1:0", db);
        g_received = 0;
        g_setResult = -1;
        g_oldHits = 0;
        g_newHits = 0;
        g_changer = &lis;
        check(lis.isValid() && lis.run(&onRecvSetStatus), "2: listener started");
        check(lis.setStatusCallback(&onStatusOld), "2: old status callback installed");
        check(lis.subscribe("wrap_s2"), "2: sender topic subscribed");
        check(snd.isValid() && snd.run(&onRecvNoop), "2: sender started");
        check(snd.sendTo("wrap_t2", "m1"), "2: message sent");
        check(waitUntil([] { return g_setResult.load() >= 0; }, 5000), "2: setStatusCallback called from inside the receive callback");
        check(g_setResult.load() == 0, "2: it is refused");
        snd.stop();  // the peer goes away
        check(waitUntil([] { return g_oldHits.load() > 0; }, 5000), "2: the next status still goes to the old callback");
        sleepMs(300);
        check(g_newHits.load() == 0, "2: the refused callback got nothing");
        check(lis.setStatusCallback(&onStatusNew), "2: outside a callback the change is accepted");
        check(snd.run(&onRecvNoop), "2: sender restarted");
        check(snd.sendTo("wrap_t2", "m2"), "2: second message sent");
        check(waitUntil([] { return g_newHits.load() > 0; }, 5000), "2: later statuses go to the new callback");
        g_changer = nullptr;
        lis.stop();
        snd.stop();
    }

    // 3) Move-assigned over from inside the old client's receive callback.
    {
        LinerBroker lis = LinerBroker::createSqlite("wrap_lis3", "wrap_t3", addr, db);
        LinerBroker snd = LinerBroker::createSqlite("wrap_snd3", "wrap_s3", "127.0.0.1:0", db);
        g_received = 0;
        g_target = new LinerBroker(std::move(lis));
        g_fresh = new LinerBroker(LinerBroker::createSqlite("wrap_lis3b", "wrap_t3b", "127.0.0.1:0", db));
        check(g_target->isValid() && g_target->run(&onRecvMove), "3: listener started");
        check(snd.isValid() && snd.run(&onRecvNoop), "3: sender started");
        check(snd.sendTo("wrap_t3", "m1"), "3: message sent");
        check(waitUntil([] { return g_moved.load(); }, 5000), "3: move-assigned inside the receive callback");
        check(g_target->isValid() && !g_target->isRunning(), "3: the target now holds the moved-in idle client");
        check(LinerBroker::deferredDeleteCount() == 1, "3: the refused handle and its callback state are kept");
        sleepMs(200);
        snd.sendTo("wrap_t3", "m2");
        sleepMs(300);
        check(g_received.load() == 1, "3: nothing is delivered to the old client after the move");
        delete g_fresh;  // any later destructor retries the deferred delete
        g_fresh = nullptr;
        check(LinerBroker::deferredDeleteCount() == 0, "3: the deferred delete completed outside the callback");
        delete g_target;
        g_target = nullptr;
        snd.stop();
    }

    std::printf("%s\n", g_failures == 0 ? "TOTAL OK" : "FAILED");
    return g_failures == 0 ? 0 : 1;
}
