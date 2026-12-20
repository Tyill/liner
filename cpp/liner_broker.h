#pragma once

#include "../include/liner.h"

#include <string>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>

class LinerBroker {

public:
    
  LinerBroker(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& redisAddr){
      m_hClient = lnr_new_client_redis(clientName.c_str(), topic.c_str(), addr.c_str(), redisAddr.c_str());
  }
  static LinerBroker createRedis(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& redisAddr){
      return LinerBroker(lnr_new_client_redis(clientName.c_str(), topic.c_str(), addr.c_str(), redisAddr.c_str()));
  }
  static LinerBroker createSqlite(const std::string& clientName, const std::string& topic, const std::string& addr, const std::string& sqlitePath, const std::string& receiversJson = ""){
      return LinerBroker(lnr_new_client_sqlite(
          clientName.c_str(),
          topic.c_str(),
          addr.c_str(),
          sqlitePath.c_str(),
          receiversJson.empty() ? nullptr : receiversJson.c_str()));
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
          if (m_hClient) {
              lnr_delete_client(m_hClient);
          }
          m_hClient = other.m_hClient;
          m_state = std::move(other.m_state);
          other.m_hClient = nullptr;
      }
      return *this;
  }
  ~LinerBroker(){
      if (m_hClient){
          lnr_delete_client(m_hClient);
      }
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

  bool stop(){
      if (m_hClient){
          return lnr_stop(m_hClient);
      }
      return false;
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
      if (cb){
          {
              std::lock_guard<std::mutex> lock(m_state->statusMtx);
              m_state->statusCBack = std::move(cb);
          }
          return lnr_set_status_cb(m_hClient, statusCb, m_state.get());
      }
      bool ok = lnr_set_status_cb(m_hClient, nullptr, nullptr);
      {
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