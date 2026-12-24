#pragma once

#include "../include/liner.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <functional>
#include <memory>
#include <cstddef>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

class LinerBroker {

public:
    
  LinerBroker(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& redisAddr){
      m_hClient = lnr_new_client_redis(clientName.c_str(), topic.c_str(), addr.c_str(), redisAddr.c_str());
  }
  static LinerBroker createRedis(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& redisAddr){
      return LinerBroker(lnr_new_client_redis(clientName.c_str(), topic.c_str(), addr.c_str(), redisAddr.c_str()));
  }
  static LinerBroker createSqlite(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& sqlitePath){
      return LinerBroker(lnr_new_client_sqlite(
          clientName.c_str(),
          topic.c_str(),
          addr.c_str(),
          sqlitePath.c_str()));
  }
  static LinerBroker createPostgres(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& postgresUrl){
      return LinerBroker(lnr_new_client_postgres(clientName.c_str(), topic.c_str(), addr.c_str(), postgresUrl.c_str()));
  }
  bool isValid() const {
      return m_hClient != nullptr;
  }
  // Owns m_hClient: non-copyable, movable (callback state lives at a stable heap address).
  LinerBroker(const LinerBroker&) = delete;
  LinerBroker& operator=(const LinerBroker&) = delete;
  LinerBroker(LinerBroker&& other) noexcept
      : m_hClient(other.m_hClient), m_state(std::move(other.m_state)) {
      other.m_hClient = nullptr;
  }
  LinerBroker& operator=(LinerBroker&& other) noexcept {
      if (this != &other) {
          releaseHandle(m_hClient, std::move(m_state));
          m_hClient = other.m_hClient;
          m_state = std::move(other.m_state);
          other.m_hClient = nullptr;
      }
      return *this;
  }
  // Deletes the client: waits up to 2 seconds while the library answers `LNR_ERR_BUSY` (another
  // call on the handle is in flight). When the delete is still refused (from inside a user
  // callback, or because that call outlasted the wait), the client is stopped and its callbacks
  // are cleared at once — except from inside a callback, where the library refuses the stop as
  // well and the client keeps running until the handle is released. Its handle and callback
  // state stay alive until a later LinerBroker is destroyed or overwritten and retries; nothing
  // is delivered to a destroyed object.
  ~LinerBroker(){
      releaseHandle(m_hClient, std::move(m_state));
  }
  /// Handles whose delete the library refused; they wait for a retry (see the destructor).
  static std::size_t deferredDeleteCount(){
      std::lock_guard<std::mutex> lock(deferredMutex());
      return deferredDeletes().size();
  }
  using ReceiveCBack = std::function<void(const std::string& to, const std::string& from, const std::string& data)>;
  using StatusCBack = std::function<void(int kind, const std::string& topic, const std::string& peer, const std::string& message)>;
  
  /// Start listener/sender threads. Exceptions thrown by `cb` are caught at the FFI boundary.
  /// Idempotent while already running (keeps the existing callback).
  bool run(ReceiveCBack cb){
      if (!m_hClient || !m_state){
          return false;
      }
      std::lock_guard<std::mutex> apiLock(m_state->runApiMtx);
      if (isRunning()){
          return lnr_run(m_hClient, receiveCb, m_state.get());
      }
      ReceiveCBack prev;
      {
          std::lock_guard<std::mutex> lock(m_state->recvMtx);
          prev = std::move(m_state->receiveCBack);
          m_state->receiveCBack = std::move(cb);
      }
      if (!lnr_run(m_hClient, receiveCb, m_state.get())){
          std::lock_guard<std::mutex> lock(m_state->recvMtx);
          m_state->receiveCBack = std::move(prev);
          return false;
      }
      return true;
  }

  /// Stop listener/sender; `clear*` and `run` are allowed again afterwards.
  /// Not allowed from inside a user callback (also one of another client): the library answers
  /// `LNR_ERR_INVALID_ARG`, the call returns `false` and the client keeps running. While another
  /// call on the same handle is in flight the library answers `LNR_ERR_BUSY`: the call waits and
  /// retries for up to 2 seconds, then returns `false` and keeps the client running.
  bool stop(){
      if (m_hClient){
          return stopRetryingBusy(m_hClient, std::chrono::steady_clock::now() + busyWait());
      }
      return false;
  }

  /// Address (host:port) of a peer kept in another database (isolated SQLite files).
  /// The address is saved in the client's store under its `unique_name` and survives the
  /// process: `run` registers them, and a send or a refresh that finds no known address for a
  /// topic greets them with hello.
  /// Call before `run`. Fails while the client is running, for an empty address, one longer
  /// than 64 bytes or not a `host:port` with a port of 1..=65535 (the host is not resolved
  /// here), and when the store fails.
  bool addPeerAddr(const std::string& addr){
      if (m_hClient){
          return lnr_add_peer_addr(m_hClient, addr.c_str());
      }
      return false;
  }

  /// Remove a peer address saved by `addPeerAddr` (false if it was not saved). Call before `run`.
  bool delPeerAddr(const std::string& addr){
      if (m_hClient){
          return lnr_del_peer_addr(m_hClient, addr.c_str());
      }
      return false;
  }

  /// Peer addresses saved by `addPeerAddr` for this client's `unique_name` (any process),
  /// appended as `(addr, unique_name)` to `out`. False when the client is null or the store fails.
  bool listPeerAddrs(std::vector<std::pair<std::string, std::string>>* out, lnr_uData udata = nullptr){
      if (!m_hClient){
          return false;
      }
      lnr_addr_cb cb = nullptr;
      if (out){
          cb = [](const char* addr, const char* name, lnr_uData ud){
              static_cast<std::vector<std::pair<std::string, std::string>>*>(ud)->
                  emplace_back(addr ? addr : "", name ? name : "");
          };
      }
      return lnr_list_peer_addrs(m_hClient, cb, out ? static_cast<lnr_uData>(out) : udata);
  }

  bool isRunning() const {
      if (m_hClient){
          return lnr_is_running(m_hClient);
      }
      return false;
  }

  int lastErrorCode() const {
      if (!m_hClient){
          return 0;
      }
      return lnr_last_error_code(m_hClient);
  }

  std::string lastErrorMessage() const {
      if (!m_hClient){
          return std::string();
      }
      const char* msg = lnr_last_error_message(m_hClient);
      return msg ? std::string(msg) : std::string();
  }

  /// Status / background-error callback. Pass empty function to clear.
  /// Exceptions thrown by `cb` are caught at the FFI boundary.
  bool setStatusCallback(StatusCBack cb){
      if (!m_hClient || !m_state){
          return false;
      }
      std::lock_guard<std::mutex> apiLock(m_state->statusApiMtx);
      // The library goes first: it refuses the change inside a user callback and while another
      // call on the handle is in flight. The stored callback follows only when it accepts.
      if (cb){
          if (!lnr_set_status_cb(m_hClient, statusCb, m_state.get())){
              return false;
          }
          std::lock_guard<std::mutex> lock(m_state->statusMtx);
          m_state->statusCBack = std::move(cb);
          return true;
      }
      bool ok = lnr_set_status_cb(m_hClient, nullptr, nullptr);
      if (ok){
          std::lock_guard<std::mutex> lock(m_state->statusMtx);
          m_state->statusCBack = nullptr;
      }
      return ok;
  }

  /// Matches C `lnr_send_to` last argument. Default `true` (at-least-once). Use `false` when peers
  /// use different SQLite files so acks are not shared (see docs/using-sqlite.md).
  bool sendTo(const std::string& topic, const std::string& data, bool at_least_once_delivery = true){
      if (m_hClient){
          return lnr_send_to(m_hClient, topic.c_str(), data.data(), data.size(),
                             at_least_once_delivery ? TRUE : FALSE);
      }
      return false;
  }

  bool sendAll(const std::string& topic, const std::string& data, bool at_least_once_delivery = true){
      if (m_hClient){
          return lnr_send_all(m_hClient, topic.c_str(), data.data(), data.size(),
                              at_least_once_delivery ? TRUE : FALSE);
      }
      return false;
  }

  bool subscribe(const std::string& topic){
      if (m_hClient){
          return lnr_subscribe(m_hClient, topic.c_str());
      }
      return false;
  }

  bool unsubscribe(const std::string& topic){
      if (m_hClient){
          return lnr_unsubscribe(m_hClient, topic.c_str());
      }
      return false;
  }

  bool refresh_address_topic(const std::string& topic){
      if (m_hClient){
          return lnr_refresh_address_topic(m_hClient, topic.c_str());
      }
      return false;
  }

  bool clear_addresses_of_topic(){
      if (m_hClient){
          return lnr_clear_addresses_of_topic(m_hClient);
      }
      return false;
  }

  bool clear_stored_messages(){
      if (m_hClient){
          return lnr_clear_stored_messages(m_hClient);
      }
      return false;
  }

  private:
    struct CallbackState {
        std::mutex runApiMtx;
        std::mutex recvMtx;
        ReceiveCBack receiveCBack;
        std::mutex statusApiMtx;
        std::mutex statusMtx;
        StatusCBack statusCBack;
    };
    /// Deletes `handle` unless the library refuses the delete (see the destructor).
    /// `state` is only moved out when the handle is kept.
    static void releaseHandle(lnr_hClient handle, std::unique_ptr<CallbackState>&& state){
        // Runs for a moved-from object too: its destructor is another retry point.
        drainDeferredDeletes();
        if (!handle){
            return;
        }
        const std::chrono::steady_clock::time_point deadline =
            std::chrono::steady_clock::now() + busyWait();
        if (deleteRetryingBusy(handle, deadline)){
            return;
        }
        // `LNR_ERR_INVALID_ARG`: called from inside a user callback, where the library refuses
        // the stop as well — the client keeps running until the deferred delete.
        if (lnr_last_error_code(handle) != LNR_ERR_INVALID_ARG){
            // A wait of its own: the delete above may have used the whole of its own.
            stopRetryingBusy(handle, std::chrono::steady_clock::now() + busyWait());
        }
        // Nothing may reach the callbacks of a destroyed object from here on.
        if (lnr_is_running(handle) && state){
            std::lock_guard<std::mutex> recvLock(state->recvMtx);
            state->receiveCBack = nullptr;
            std::lock_guard<std::mutex> statusLock(state->statusMtx);
            state->statusCBack = nullptr;
        }
        std::lock_guard<std::mutex> lock(deferredMutex());
        deferredDeletes().push_back(DeferredDelete{handle, std::move(state)});
    }
    /// Retries the deferred deletes; the handles still refused stay deferred.
    static void drainDeferredDeletes(){
        std::vector<DeferredDelete> pending;
        {
            std::lock_guard<std::mutex> lock(deferredMutex());
            pending.swap(deferredDeletes());
        }
        // Deleted without the lock held: `lnr_delete_client` may report to the user's log
        // callback, which is free to destroy other LinerBroker objects.
        for (std::size_t i = 0; i < pending.size();){
            if (deleteRetryingBusy(pending[i].handle,
                                   std::chrono::steady_clock::now() + busyWait())){
                pending.erase(pending.begin() + static_cast<std::ptrdiff_t>(i));
            } else {
                ++i;
            }
        }
        if (!pending.empty()){
            std::lock_guard<std::mutex> lock(deferredMutex());
            deferredDeletes().insert(deferredDeletes().end(),
                                     std::make_move_iterator(pending.begin()),
                                     std::make_move_iterator(pending.end()));
        }
    }
    struct DeferredDelete {
        lnr_hClient handle;
        std::unique_ptr<CallbackState> state;
    };
    /// How long one call keeps retrying while the library answers `LNR_ERR_BUSY`.
    static std::chrono::milliseconds busyWait(){
        return std::chrono::milliseconds(2000);
    }
    /// Calls `fn(handle)`; while the library answers `LNR_ERR_BUSY` (another call on the handle
    /// is in flight) sleeps and retries, not past `deadline`. `ERR_BUSY` is never raised inside
    /// a user callback, so the wait holds no callback.
    template <typename Fn>
    static bool retryWhileBusy(lnr_hClient handle, Fn fn, std::chrono::steady_clock::time_point deadline){
        std::chrono::milliseconds pause(1);
        while (true) {
            if (fn(handle)){
                return true;
            }
            if (lnr_last_error_code(handle) != LNR_ERR_BUSY){
                return false;
            }
            const std::chrono::steady_clock::duration remaining =
                deadline - std::chrono::steady_clock::now();
            if (remaining <= std::chrono::steady_clock::duration::zero()){
                return false;
            }
            std::this_thread::sleep_for(pause < remaining ? pause : remaining);
            pause = std::min(pause * 2, std::chrono::milliseconds(50));
        }
    }
    static bool deleteRetryingBusy(lnr_hClient handle, std::chrono::steady_clock::time_point deadline){
        return retryWhileBusy(handle, [](lnr_hClient h) { return lnr_delete_client(h); }, deadline);
    }
    static bool stopRetryingBusy(lnr_hClient handle, std::chrono::steady_clock::time_point deadline){
        return retryWhileBusy(handle, [](lnr_hClient h) { return lnr_stop(h); }, deadline);
    }
    // Never destroyed: a handle that is still refused at process exit keeps its callback state.
    static std::vector<DeferredDelete>& deferredDeletes(){
        static std::vector<DeferredDelete>* list = new std::vector<DeferredDelete>();
        return *list;
    }
    static std::mutex& deferredMutex(){
        static std::mutex* mutex = new std::mutex();
        return *mutex;
    }
    explicit LinerBroker(lnr_hClient h) : m_hClient(h) {}
    static void receiveCb(const char* to, const char* from,  const char* data, size_t data_size, void* udata){
        if (udata){
            try {
                auto state = static_cast<CallbackState*>(udata);
                ReceiveCBack cb;
                {
                    std::lock_guard<std::mutex> lock(state->recvMtx);
                    cb = state->receiveCBack;
                }
                if (cb){
                    cb(to ? to : "", from ? from : "", std::string(data, data_size));
                }
            } catch (...) {
            }
        }   
    }
    static void statusCb(int kind, const char* topic, const char* peer, const char* message, void* udata){
        if (udata){
            try {
                auto state = static_cast<CallbackState*>(udata);
                StatusCBack cb;
                {
                    std::lock_guard<std::mutex> lock(state->statusMtx);
                    cb = state->statusCBack;
                }
                if (cb){
                    cb(
                        kind,
                        topic ? topic : "",
                        peer ? peer : "",
                        message ? message : "");
                }
            } catch (...) {
            }
        }
    }
    lnr_hClient m_hClient{};
    std::unique_ptr<CallbackState> m_state{new CallbackState()};

};