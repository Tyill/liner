//
// Liner project
// Copyright (C) 2024 by Contributors <https://github.com/Tyill/liner>
//
// This code is licensed under the MIT License.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files(the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and / or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions :
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.
//

#ifndef LINER_C_API_H_
#define LINER_C_API_H_

#define LINER_API

#include <stddef.h>

#if defined(__cplusplus)
extern "C" {
#endif /* __cplusplus */

/// 1-byte boolean matching Rust `bool` FFI ABI (and Python `ctypes.c_bool`).
typedef unsigned char BOOL;
#ifndef FALSE
#define FALSE ((BOOL)0)
#endif
#ifndef TRUE
#define TRUE ((BOOL)1)
#endif

typedef void* lnr_uData;
typedef void(*lnr_receive_cb)(const char* to, const char* from, const char* data, size_t data_size, lnr_uData);

typedef void* lnr_hClient;

/// Crate / shared-library version string (e.g. "1.4.0"), static storage.
LINER_API const char* lnr_version(void);

/// Create new client backed by Redis.
/// Available when liner_broker is built with Cargo feature `redis` (default).
/// @param unique_name
/// @param topic - current topic
/// @param localhost - bind address (host:port)
/// @param redis_url - Redis connection URL (e.g. redis://127.0.0.1/)
/// @return lnr_hClient
LINER_API lnr_hClient lnr_new_client_redis(const char* unique_name, const char* topic, const char* localhost, const char* redis_url);

/// Create new client backed by SQLite (single database file).
/// Available when liner_broker is built with Cargo feature `sqlite` (default).
/// @param unique_name
/// @param topic - current topic
/// @param localhost - bind address (host:port)
/// @param sqlite_path - path to SQLite database file
/// @return lnr_hClient
LINER_API lnr_hClient lnr_new_client_sqlite(const char* unique_name, const char* topic, const char* localhost, const char* sqlite_path);

/// Create new client backed by PostgreSQL (libpq URL, e.g. postgresql://user:pass@127.0.0.1/liner).
/// Available only when liner_broker was built with Cargo feature `postgres` (`--features postgres`).
LINER_API lnr_hClient lnr_new_client_postgres(const char* unique_name, const char* topic, const char* localhost, const char* postgres_url);

#if defined(__GNUC__) || defined(__clang__)
#define LINER_DEPRECATED __attribute__((deprecated))
#elif defined(_MSC_VER)
#define LINER_DEPRECATED __declspec(deprecated)
#else
#define LINER_DEPRECATED
#endif

/// Deprecated: use lnr_new_client_redis (same behavior).
/// @param unique_name
/// @param topic - current topic
/// @param localhost - bind address (host:port)
/// @param redis_path - Redis connection URL
/// @return lnr_hClient
LINER_API LINER_DEPRECATED lnr_hClient lnr_new_client(const char* unique_name, const char* topic, const char* localhost, const char* redis_path);

/// Sync API last-error codes (`lnr_last_error_code`). Detail text still goes to stderr / log hook / `lnr_last_error_message`.
enum {
    LNR_OK = 0,
    LNR_ERR_NOT_RUNNING = 1,
    LNR_ERR_ALREADY_RUNNING = 2,
    LNR_ERR_SELF_TOPIC = 3,
    LNR_ERR_INTERNAL_TOPIC = 4,
    LNR_ERR_NO_ADDR = 5,
    LNR_ERR_BIND = 6,
    LNR_ERR_STORE = 7,
    LNR_ERR_INVALID_ARG = 8,
    LNR_ERR_CLEAR_WHILE_RUNNING = 9,
    /** Listener startup after TCP bind (mio / topic_key). */
    LNR_ERR_STARTUP = 10,
    /** Sender in-memory queue full for a peer. */
    LNR_ERR_BUSY = 11,
    /** Internal error (e.g. a panic caught at the C FFI boundary). */
    LNR_ERR_INTERNAL = 12
};

/// Last sync-API error code for this client on the current thread (`LNR_OK` after success). See `LNR_ERR_*`.
LINER_API int lnr_last_error_code(lnr_hClient client);

/// Detail for last sync failure on the current thread. Empty when OK. NULL if bad handle.
/// Returned pointer is valid until the next `lnr_last_error_message` call on the same thread.
LINER_API const char* lnr_last_error_message(lnr_hClient client);

/// Run transfer data
/// @param lnr_hClient
/// @param receive_cb - non-NULL callback for receive data from other topics
/// @return true - ok
LINER_API BOOL lnr_run(lnr_hClient client, lnr_receive_cb receive_cb, lnr_uData);

/// Stop listener/sender and unregister from the store (idempotent). Allows `clear_*` / `run` again.
/// Not allowed inside a user callback (`lnr_receive_cb`, `lnr_status_cb`, log callback, or the
/// enumeration callbacks of `lnr_list_addresses` / `lnr_pending_by_peer`): returns FALSE, sets
/// `LNR_ERR_INVALID_ARG` and changes nothing — stop the client from outside any callback.
/// Outside a callback, while another call on the same handle is in flight, returns FALSE and sets
/// `LNR_ERR_BUSY` without changing anything: retry after that call returns.
/// @param lnr_hClient
/// @return true - ok
LINER_API BOOL lnr_stop(lnr_hClient client);

/// Whether the client is currently running (`lnr_run` succeeded, not yet stopped, and worker threads are alive).
LINER_API BOOL lnr_is_running(lnr_hClient client);

/// Send data to other topic - only to one
/// @param lnr_hClient
/// @param topic - other topic
/// @param data
/// @param data_size
/// @param at_least_once_delivery - if TRUE, requires a shared store (e.g. one Redis URL or one SQLite path) so listener acks and sender reads the same conn_mess_number; with a different SQLite file per process, prefer FALSE
/// @return true - ok
LINER_API BOOL lnr_send_to(lnr_hClient client,
                          const char* topic,
                          const char* data, size_t data_size,
                          BOOL at_least_once_delivery);

/// Send data to other topics - broadcast
/// @param lnr_hClient
/// @param topic - other topic
/// @param data
/// @param data_size
/// @param at_least_once_delivery - same semantics as lnr_send_to
/// @return true - ok
LINER_API BOOL lnr_send_all(lnr_hClient client,
                          const char* topic,
                          const char* data, size_t data_size,
                          BOOL at_least_once_delivery);

/// Subscribe on topic for broadcast
/// @param lnr_hClient
/// @param topic
/// @return true - ok
LINER_API BOOL lnr_subscribe(lnr_hClient client, const char* topic);

/// Unsubscribe on topic for broadcast
/// @param lnr_hClient
/// @param topic
/// @return true - ok
LINER_API BOOL lnr_unsubscribe(lnr_hClient client, const char* topic);

/// Refresh address of topic (actual for new clients)
/// @param lnr_hClient
/// @param topic
/// @return true - ok
LINER_API BOOL lnr_refresh_address_topic(lnr_hClient client, const char* topic);

/// Clear stored messages
/// @param lnr_hClient
/// @return true - ok
LINER_API BOOL lnr_clear_stored_messages(lnr_hClient client);

/// Clear addresses of topic
/// @param lnr_hClient
/// @return true - ok
LINER_API BOOL lnr_clear_addresses_of_topic(lnr_hClient client);

/// Delete client: unregisters the handle, stops the client and joins its background threads.
/// Not allowed inside a user callback (`lnr_receive_cb`, `lnr_status_cb`, log callback, or the
/// enumeration callbacks of `lnr_list_addresses` / `lnr_pending_by_peer` / `lnr_list_peer_addrs`): the call returns FALSE,
/// sets `LNR_ERR_INVALID_ARG` and changes nothing. `lnr_stop` is not allowed there either:
/// stop and delete the client from outside any callback.
/// Outside a callback, while another call on the same handle is in flight, returns FALSE and sets `LNR_ERR_BUSY`
/// without changing anything: retry after that call returns. Once it returns TRUE, no
/// callback is running, so callbacks and `udata` may be freed.
/// @param lnr_hClient
/// @return true - ok
LINER_API BOOL lnr_delete_client(lnr_hClient client);


/// Extended API

/// Status / background-error callback kinds (passed as `kind` to `lnr_status_cb`).
enum {
    LNR_PEER_CONNECTED = 1,
    LNR_PEER_DISCONNECTED = 2,
    LNR_PEER_SUBSCRIBED = 3,
    LNR_PEER_UNSUBSCRIBED = 4,
    /** Sender: TCP connect fail or stream close. */
    LNR_SENDER_ROUTE_LOST = 5,
    /** Sender: background store error (reconnect / persist). */
    LNR_SENDER_STORE_ERROR = 6,
    /** Sender: write/flush failure after an accepted send, or sender worker panic. */
    LNR_SENDER_SEND_ERROR = 7,
    /** Listener: background store error (ack / lookup), poll.poll failure, dropped frame (oversized / decode error), or listener worker panic. */
    LNR_LISTENER_STORE_ERROR = 8,
    /** Sender: in-memory send queue full for a peer (`max_send_queue`). */
    LNR_SENDER_BUSY = 9
};

/// Asynchronous status and background errors. Pointers are valid only for the duration of the call.
/// May be invoked concurrently from multiple background threads (sender, listener, internal channel);
/// the callback and `udata` must be thread-safe.
/// Peer events are filtered to topics this client has sent to, subscribed to, or refreshed.
/// A status raised on another thread while `cb` is running is queued and delivered after `cb`
/// returns: the callback never runs on two threads at once and no status is lost.
/// A status raised on the same thread while `cb` is running (e.g. `lnr_send_to` called from
/// the callback and rejected because the queue is full) does not invoke `cb` again; it goes
/// to the error log.
typedef void(*lnr_status_cb)(int kind, const char* topic, const char* peer, const char* message, lnr_uData);

/// Set or clear the status / background-error callback (additive; does not change `lnr_run`).
/// Pass `cb == NULL` to clear. Safe before or after `lnr_run`.
/// Not allowed inside a user callback: returns FALSE, sets `LNR_ERR_INVALID_ARG` and keeps the
/// current callback.
/// While another call on the same handle is in flight, returns FALSE, sets `LNR_ERR_BUSY` and
/// keeps the current callback: retry after that call returns.
/// While the status callback is still running on another thread, returns FALSE, sets
/// `LNR_ERR_BUSY` and keeps the current callback: retry once it returned — only then may the
/// memory the previous `udata` points to be freed.
/// @return true - ok
LINER_API BOOL lnr_set_status_cb(lnr_hClient client, lnr_status_cb cb, lnr_uData);

/// Process-global error log callback. Pass `cb == NULL` to restore stderr. Not per-client.
/// Not allowed inside a user callback and while another call of the library is still in flight:
/// returns FALSE and keeps the current hook.
/// Re-entrant error logs emitted from inside `cb` on the same thread bypass `cb` and go to stderr.
/// Like `lnr_status_cb`, it never runs on two threads at once: while it runs on one thread,
/// lines raised on other threads are queued and delivered by that thread after `cb` returns,
/// so `cb` must return promptly and may be called for lines of any thread, in any order.
/// While the log callback is running on another thread, queued lines included, `lnr_set_log_cb`
/// returns FALSE and keeps the current hook: retry once it returned — only then may the memory
/// the previous `udata` points to be freed.
/// Rust `extern "C"` callbacks must not unwind/panic (on rustc >= 1.81 a panic across `extern "C"` aborts).
typedef void(*lnr_log_cb)(const char* message, lnr_uData);
LINER_API BOOL lnr_set_log_cb(lnr_log_cb cb, lnr_uData);

/// Callback for [`lnr_list_addresses`]: one call per (addr, unique_name) row.
typedef void(*lnr_addr_cb)(const char* addr, const char* unique_name, lnr_uData);

/// List topic directory from the store (empty topic → success with zero callbacks).
LINER_API BOOL lnr_list_addresses(lnr_hClient client, const char* topic, lnr_addr_cb cb, lnr_uData);

/// Sum of offline queued messages across all known peer routes for this sender identity.
/// Returns `-1` on error (see `lnr_last_error_code`).
LINER_API long long lnr_pending_count(lnr_hClient client);

/// Per-peer offline queue rows for this sender. Empty → success with zero callbacks.
typedef void(*lnr_pending_cb)(const char* addr, const char* topic, const char* unique_name, long long count, lnr_uData);
LINER_API BOOL lnr_pending_by_peer(lnr_hClient client, lnr_pending_cb cb, lnr_uData);

/// Max framed TCP message size in bytes (default 1GiB). Prefer before `lnr_run`.
LINER_API BOOL lnr_set_max_message_size(size_t bytes);
LINER_API size_t lnr_get_max_message_size(void);

/// Min payload size (bytes) before zstd is attempted (default 1MiB). Prefer before `lnr_run`.
LINER_API BOOL lnr_set_compress_threshold(size_t bytes);
LINER_API size_t lnr_get_compress_threshold(void);

/// Max in-memory sender messages per peer (`0` = unlimited, default). Prefer before `lnr_run`.
LINER_API BOOL lnr_set_max_send_queue(size_t n);
LINER_API size_t lnr_get_max_send_queue(void);

/// Optional address published to the store catalog instead of the bind string.
/// Call before `lnr_run`. `NULL` or `""` clears. Fails with `LNR_ERR_ALREADY_RUNNING` while running.
LINER_API BOOL lnr_set_advertise_addr(lnr_hClient client, const char* addr);

/// Add the address (host:port) of a peer kept in another database (isolated SQLite files).
/// The address is saved in the client's store under its `unique_name` and survives the process:
/// `lnr_run` registers them: a send or a refresh that finds no known address for a topic greets
/// them with hello, and their topics become routable.
/// Call before `lnr_run`. Fails with `LNR_ERR_ALREADY_RUNNING` while running; empty, longer than
/// 64 bytes, invalid UTF-8 or not a `host:port` with a port of 1..=65535 (the host is not
/// resolved here) - `LNR_ERR_INVALID_ARG`; a store failure - `LNR_ERR_STORE`.
LINER_API BOOL lnr_add_peer_addr(lnr_hClient client, const char* addr);

/// Remove a peer address saved by `lnr_add_peer_addr`. Returns FALSE without an error code when
/// the address was not saved.
/// Call before `lnr_run`: `LNR_ERR_ALREADY_RUNNING` while running, `LNR_ERR_INVALID_ARG` for an
/// invalid address, `LNR_ERR_STORE` if the store fails.
LINER_API BOOL lnr_del_peer_addr(lnr_hClient client, const char* addr);

/// List the peer addresses saved by `lnr_add_peer_addr` for this client's `unique_name`, whatever
/// process added them: `cb` gets one call per address (`addr`, `unique_name`); `cb` may be NULL
/// (then only the store is read). Allowed while running. `LNR_ERR_STORE` if the store fails.
LINER_API BOOL lnr_list_peer_addrs(lnr_hClient client, lnr_addr_cb cb, lnr_uData);

/// Configured advertise string; NULL if never set / cleared. Independent of `lnr_published_addr`.
/// Returned pointer is valid until the next `lnr_advertise_addr` call on the same thread.
LINER_API const char* lnr_advertise_addr(lnr_hClient client);

/// Last successful bind address (kept after `lnr_stop`); NULL if never run.
/// Returned pointer is valid until the next `lnr_bound_listen_addr` call on the same thread.
LINER_API const char* lnr_bound_listen_addr(lnr_hClient client);

/// Address currently in the store catalog; NULL after `lnr_stop` / before first successful `lnr_run`.
/// Returned pointer is valid until the next `lnr_published_addr` call on the same thread.
LINER_API const char* lnr_published_addr(lnr_hClient client);


#if defined(__cplusplus)
}
#endif /* __cplusplus */

#endif /* LINER_C_API_H_ */