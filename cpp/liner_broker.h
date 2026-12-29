#pragma once

#include "../include/liner.h"

#include <string>
#include <string_view>
#include <functional>
#include <memory>
#include <mutex>
#include <cstddef>
#include <cstdio>
#include <exception>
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
  // Owns m_hClient: non-copyable, movable.
  LinerBroker(const LinerBroker&) = delete;
  LinerBroker& operator=(const LinerBroker&) = delete;
  LinerBroker(LinerBroker&& other) noexcept
      : m_hClient(other.m_hClient),
        m_receiveCb(std::move(other.m_receiveCb)),
        m_statusCb(std::move(other.m_statusCb)),
        m_retiredReceiveCbs(std::move(other.m_retiredReceiveCbs)),
        m_retiredStatusCbs(std::move(other.m_retiredStatusCbs)) {
      other.m_hClient = nullptr;
  }
  LinerBroker& operator=(LinerBroker&& other) noexcept {
      if (this != &other) {
          deleteClient();
          m_hClient = other.m_hClient;
          m_receiveCb = std::move(other.m_receiveCb);
          m_statusCb = std::move(other.m_statusCb);
          m_retiredReceiveCbs = std::move(other.m_retiredReceiveCbs);
          m_retiredStatusCbs = std::move(other.m_retiredStatusCbs);
          other.m_hClient = nullptr;
      }
      return *this;
  }
  // Deletes the client; its threads are joined, so no callback runs after it. The library
  // refuses the delete while another call on the same handle is in flight (`LNR_ERR_BUSY`) or
  // from inside a user callback, also one of another client (`LNR_ERR_INVALID_ARG`). There is
  // no safe moment to wait for: the error code and message go to stderr and the process goes on
  // alive: the client and the callbacks stored by this object are not freed, they are leaked.
  ~LinerBroker(){
      deleteClient();
  }

public:
  /// The receive callback, called as `cb(to, from, data)`: the topics and the message as views
  /// of the library's buffers, valid until the callback returns. `data` is not copied, keeps
  /// embedded NULs (its size is the byte count) and is not terminated with a NUL: copy it into
  /// a `std::string` to keep it. Needs C++17.
  using ReceiveCBack = std::function<void(std::string_view to, std::string_view from, std::string_view data)>;
  /// The status callback: its texts are views too, valid until the callback returns.
  using StatusCBack = std::function<void(int kind, std::string_view topic, std::string_view peer, std::string_view message)>;
  
  /// Start listener/sender threads. Exceptions thrown by `cb` are caught at the FFI boundary.
  /// Idempotent while already running (keeps the existing callback). False when the client is
  /// null, `cb` is empty or the library refuses; `cb` is not kept then. Also false at once,
  /// without a library call (the last error stays as it was), while another `run` or
  /// `setStatusCallback` of this object is in flight on any thread, this one included: a log
  /// callback raised by that call.
  /// An empty `cb` is an empty `std::function`, a null function pointer included. Its parameters must be `std::string_view`; a callable
  /// taking `const std::string&` does not compile: copy `data` into a `std::string` inside the callback to keep it.
  bool run(ReceiveCBack cb){
      if (!m_hClient || !cb){
          return false;
      }
      return startReceive(std::move(cb));
  }

private:
  bool startReceive(ReceiveCBack cb){
      // Taken without waiting and held through the library call and its bookkeeping: two
      // starts on one object would otherwise both take the library's "already running"
      // answer for a replacement and free the callback its listener thread still uses.
      std::unique_lock<std::mutex> lock(m_cbMutex, std::try_to_lock);
      if (!lock.owns_lock()){
          return false;
      }
      // Already running: the library keeps its callback, so none is allocated here (the
      // threads of the client still use the stored one). No library call either: one that
      // met a stop() in between would restart the client with the stored callback, not `cb`.
      if (isRunning()){
          return true;
      }
      // The library is given the address of the new callback before the call: it is kept only
      // when the call succeeds.
      std::unique_ptr<ReceiveCBack> next(new ReceiveCBack(std::move(cb)));
      if (!lnr_run(m_hClient, receiveCb, next.get())){
          return false;
      }
      // The client is running: the library replaced its callback and no thread of an earlier
      // run is left, the old one is freed at once. Not running after a start answered TRUE
      // means one of its threads died: `lnr_run` may have kept the callback it had, and the
      // thread still alive may still call it. That one is kept until `stop`, like a replaced
      // status callback.
      const bool running = isRunning();
      if (!running && m_receiveCb){
          m_retiredReceiveCbs.push_back(std::move(m_receiveCb));
      }
      m_receiveCb = std::move(next);
      return true;
  }

public:
  /// Stop listener/sender; `clear*` and `run` are allowed again afterwards.
  /// One call, no wait: false at once when the client is null, when the library refuses the
  /// call from inside a user callback (also one of another client, `LNR_ERR_INVALID_ARG`) or
  /// while another call on the same handle is in flight (`LNR_ERR_BUSY`); the client keeps
  /// running then.
  bool stop(){
      if (!m_hClient){
          return false;
      }
      const bool ok = lnr_stop(m_hClient) != FALSE;
      if (ok){
          std::lock_guard<std::mutex> lock(m_cbMutex);
          m_retiredReceiveCbs.clear();
          m_retiredStatusCbs.clear();
      }
      return ok;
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
  /// One call, no wait: false at once when the client is null, when the library refuses the
  /// call from inside a user callback (also one of another client, `LNR_ERR_INVALID_ARG`) or
  /// while another call on the same handle is in flight (`LNR_ERR_BUSY`); the callback is
  /// unchanged then and the new one is never called. Also false at once, without a library
  /// call (the last error stays as it was), while another `run` or `setStatusCallback` of this
  /// object is in flight on any thread, this one included.
  bool setStatusCallback(StatusCBack cb){
      if (!m_hClient){
          return false;
      }
      // Taken without waiting and held through the library call and its bookkeeping, so that
      // of two changes the bookkeeping keeps the order of the library calls: the callback
      // left stored is the one the library holds, the other one is retired.
      std::unique_lock<std::mutex> lock(m_cbMutex, std::try_to_lock);
      if (!lock.owns_lock()){
          return false;
      }
      if (!cb){
          const bool ok = lnr_set_status_cb(m_hClient, nullptr, nullptr) != FALSE;
          if (ok){
              // The cleared callback may still be running its last call on the status thread.
              if (m_statusCb){
                  m_retiredStatusCbs.push_back(std::move(m_statusCb));
              }
          }
          return ok;
      }
      // The library is given the address of the new callback before the call: it is kept only
      // when the call succeeds.
      std::unique_ptr<StatusCBack> next(new StatusCBack(std::move(cb)));
      if (!lnr_set_status_cb(m_hClient, statusCb, next.get())){
          return false;
      }
      // The replaced callback may still be running its last call on the status thread.
      if (m_statusCb){
          m_retiredStatusCbs.push_back(std::move(m_statusCb));
      }
      m_statusCb = std::move(next);
      return true;
  }

  /// Matches C `lnr_send_to` last argument. Default `true` (at-least-once). Use `false` when peers
  /// use different SQLite files so acks are not shared (see docs/using-sqlite.md).
  /// `data` is passed as a view without copying (embedded NULs preserved; no NUL terminator needed).
  bool sendTo(const std::string& topic, std::string_view data, bool at_least_once_delivery = true){
      if (m_hClient){
          return lnr_send_to(m_hClient, topic.c_str(), data.data(), data.size(),
                             at_least_once_delivery ? TRUE : FALSE);
      }
      return false;
  }

  bool sendAll(const std::string& topic, std::string_view data, bool at_least_once_delivery = true){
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
    /// Deletes the client, unless the library refuses (see the destructor): the error code and
    /// message go to stderr, the client stays alive and the receive and status callbacks are
    /// let go instead of freed. True when the client is deleted.
    bool deleteClient(){
        if (!m_hClient){
            return true;
        }
        if (lnr_delete_client(m_hClient)){
            return true;
        }
        const char* message = lnr_last_error_message(m_hClient);
        std::fprintf(stderr, "LinerBroker: lnr_delete_client refused, error %d (%s): the client and its callbacks stay alive, not freed\n",
                     lnr_last_error_code(m_hClient), message ? message : "");
        std::fflush(stderr);
        m_receiveCb.release();
        m_statusCb.release();
        return false;
    }
    explicit LinerBroker(lnr_hClient h) : m_hClient(h) {}
    // `udata` is the address of the stored callback. It outlives its use by the library: a
    // replaced callback is freed by a successful `stop` or with the client, never while a
    // thread of the client may still call it.
    static void receiveCb(const char* to, const char* from, const char* data, size_t data_size, void* udata){
        if (udata){
            try {
                (*static_cast<ReceiveCBack*>(udata))(
                    to ? to : "", from ? from : "",
                    data ? std::string_view(data, data_size) : std::string_view());
            } catch (...) {
            }
        }
    }
    static void statusCb(int kind, const char* topic, const char* peer, const char* message, void* udata){
        if (udata){
            try {
                (*static_cast<StatusCBack*>(udata))(kind, topic ? topic : "", peer ? peer : "",
                                                    message ? message : "");
            } catch (...) {
            }
        }
    }
    lnr_hClient m_hClient{};
    /// Guards the stored callbacks. `run` and `setStatusCallback` take it without waiting
    /// (`false` at once when it is taken) and hold it through their library call;
    /// `stop` takes it after its own. Calls of several threads on one object do not wait.
    std::mutex m_cbMutex;
    std::unique_ptr<ReceiveCBack> m_receiveCb;
    std::unique_ptr<StatusCBack> m_statusCb;
    /// Callbacks replaced or cleared by `run` / `setStatusCallback` while a thread of the
    /// client could still be calling them; freed by a successful `stop` or with the client.
    std::vector<std::unique_ptr<ReceiveCBack>> m_retiredReceiveCbs;
    std::vector<std::unique_ptr<StatusCBack>> m_retiredStatusCbs;
};
