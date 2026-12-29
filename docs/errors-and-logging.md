# Errors and logging

This document explains how liner reports failures: stderr / log hook text, per-client sync error codes, C and Rust return values, and how those relate to the optional status callback.

For lifecycle and when to call each API, see [using-the-api.md](using-the-api.md). For listener startup failures inside `run`, see [store-startup-failure-semantics.md](store-startup-failure-semantics.md).

---

## Where human-readable messages go

Failures in the Rust core are often logged with the `print_error!` macro. Each line looks like:

```text
Error <file>:<line>: <message>
```

**Default sink:** standard error (`eprintln!`).

**Optional sink:** a **process-global** log hook.

| Binding | Install (init-only) |
|---------|---------------------|
| C | `lnr_set_log_cb(lnr_log_cb cb, lnr_uData)` — install once; `cb == NULL` returns `FALSE` (stderr stays the default until set) |
| Rust | `liner_broker::set_log_cb` / `Liner::set_log_callback` |
| Python | `set_log_callback` |

Notes:

- The hook is **one per process**, not per client, and is **init-only**: install it once at startup before spawning activity.
- `lnr_set_log_cb` returns **`TRUE`** only on the first non-null call outside a user callback.
- Passing `cb == NULL` or calling `lnr_set_log_cb` again returns **`FALSE`**, logs the refusal, and keeps the current sink (stderr if unset). Once installed, `udata` must stay valid until the process exits.
- `lnr_set_log_cb` is not allowed inside a user callback: it returns **`FALSE`**, logs the refusal, and keeps the current sink (without occupying the init-only slot if it is still unset).
- Re-entrant error logs emitted from inside the log callback on the same thread bypass the callback and write directly to `stderr` (preventing infinite recursion). Rust `extern "C"` log callbacks **must not panic**: on `rustc >= 1.81`, unwinding out of an `extern "C"` function aborts the process before the caller's `catch_unwind` can run.
- There is a public **`lnr_last_error_message`** / `Client::last_error_message` snapshot of the **bare** detail string (no `Error file:line:` prefix). Empty when `LNR_OK`. The returned C pointer is valid until the next call to `lnr_last_error_message` **on the same thread**. Stderr / log hook still get the prefixed line.

---

## Sync error codes (`LNR_OK` / `LNR_ERR_*`)

Each client keeps a **last error code** updated by synchronous API calls. Successful calls set **`LNR_OK`**.

| Code | Name | Typical case |
|------|------|----------------|
| 0 | `LNR_OK` | Success, or cleared after a successful call. Also set by an idempotent **`run`** while already running. |
| 1 | `LNR_ERR_NOT_RUNNING` | `send_to` / `send_all` before `run`, after `stop`, or after a worker thread dies (when `lnr_is_running` is false). |
| 2 | `LNR_ERR_ALREADY_RUNNING` | `set_advertise_addr` while the client is running. |
| 3 | `LNR_ERR_SELF_TOPIC` | Send or subscribe/unsubscribe targeting your own source topic. |
| 4 | `LNR_ERR_INTERNAL_TOPIC` | Public subscribe/unsubscribe of `__#internal_channel`. |
| 5 | `LNR_ERR_NO_ADDR` | Destination topic has no addresses in cache/store. |
| 6 | `LNR_ERR_BIND` | Bind string could not be resolved, or TCP `bind` failed. |
| 7 | `LNR_ERR_STORE` | Redis / SQLite / PostgreSQL operation failed. |
| 8 | `LNR_ERR_INVALID_ARG` | Invalid advertise address; empty send payload; or send payload whose uncompressed framed body would exceed `max_message_size` |
| 9 | `LNR_ERR_CLEAR_WHILE_RUNNING` | `clear_stored_messages` / `clear_addresses_of_topic` while running. |
| 10 | `LNR_ERR_STARTUP` | Listener startup failed after TCP bind and catalog registration (mio poll/register/waker, or `get_topic_key`). |
| 11 | `LNR_ERR_BUSY` | Sender in-memory queue for a peer is at `max_send_queue` (backpressure). Also `lnr_stop` and `lnr_delete_client` called while another call on the same handle is in flight: retry after that call returned. |
| 12 | `LNR_ERR_INTERNAL` | Internal error (e.g. a Rust panic caught at the C FFI boundary). |

**Accessors**

- C: `lnr_last_error_code` / `lnr_last_error_message` — code `LNR_OK` and empty message for a null handle (`message` returns `NULL`)
- Rust: `Client::last_error()` / `Client::last_error_message()`
- Python: `last_error_code()` / `last_error_message()`

---

## C API outcomes (`include/liner.h`)

| Situation | Typical outcome |
|-----------|------------------|
| Invalid client handle (`NULL`) on any function that takes `lnr_hClient` | `FALSE` / `0` / `NULL` as appropriate; may log `client was not created` |
| `lnr_new_client_redis` / `lnr_new_client` | `NULL` on failure: null/invalid UTF-8 pointers, empty `unique_name`, `topic`, `localhost`, or store string, or **store could not be opened** (Redis unreachable, etc.) |
| `lnr_new_client_sqlite` | `NULL` for the same pointer/empty-string rules or **SQLite open failure**. |
| `lnr_new_client_postgres` | `NULL` on failure (requires build with **`postgres`** feature): null/invalid pointers, empty strings, or **PostgreSQL connection / schema errors** |
| `lnr_run` | `TRUE` if started, or already running (`LNR_OK`). `FALSE` + `LNR_ERR_BIND` / `LNR_ERR_STORE` on bind or registration failure. `FALSE` + **`LNR_ERR_STARTUP`** if listener setup fails after bind (no panic). |
| `lnr_stop` | `TRUE` (idempotent) outside a user callback, `FALSE` inside one (`LNR_ERR_INVALID_ARG`). Clears `published_addr`, keeps `bound_listen_addr`. Sets `LNR_OK`. |
| `lnr_set_advertise_addr` | `TRUE` before `run` (including clear with `NULL`/`""`). `FALSE` + `LNR_ERR_ALREADY_RUNNING` while running; `FALSE` + `LNR_ERR_INVALID_ARG` for a bad address. |
| `lnr_last_error_code` | Last sync code for that client; `LNR_OK` for null handle. |
| `lnr_last_error_message` | Bare detail string; empty when OK; `NULL` for bad handle. |
| `lnr_version` | Static `"x.y.z"` from the linked crate. |
| `lnr_set_log_cb` | `TRUE` only on the first non-null install outside a user callback. `FALSE` on `cb == NULL`, subsequent calls, or from inside a user callback (refusal is logged); nothing changes. |
| `lnr_list_addresses` | `TRUE` and zero or more `lnr_addr_cb` invocations (empty topic ⇒ no callbacks). `FALSE` + `LNR_ERR_STORE` on DB error. |
| `lnr_pending_count` | Non-negative depth of this sender’s offline blobs; `0` if none; `-1` on error (then check `lnr_last_error_code`). |
| `lnr_pending_by_peer` | `TRUE` + zero or more `lnr_pending_cb` rows; `FALSE` + `STORE` on DB error. |
| `lnr_set_max_message_size` / `lnr_set_compress_threshold` | Process-global. `FALSE` if `bytes == 0`. Prefer set before `run`. |
| `lnr_set_max_send_queue` | Process-global per-peer in-memory queue cap; **`0` = unlimited** (default). |
| `lnr_set_status_cb` | `TRUE` on the first non-null call before the first `run` on a valid handle outside a user callback (init-only; cannot be replaced or cleared). `FALSE` (`LNR_ERR_INVALID_ARG`) on null/unknown handle, null `cb`, repeat call, during/after the first `run` (even after `stop`), or inside a user callback: nothing changes. |
| `lnr_send_to`, `lnr_send_all`, subscribe, refresh, clear, … | `FALSE` on logical or I/O errors (including **`LNR_ERR_BUSY`**); inspect **`lnr_last_error_code`** / message and stderr/log hook. |

### Sync return vs status callback

These channels answer different questions:

| Concern | Where it surfaces |
|---------|-------------------|
| Create / `run` / `send_*` / subscribe validation / clear / advertise | Immediate **`NULL` / `FALSE`** + **`lnr_last_error_code`**, often plus stderr / log hook |
| Peer connect / disconnect / subscribe / unsubscribe (related topics only) | Status callback `LNR_PEER_*` |
| TCP connect fail / stream close / write flush fail / sender worker panic (**sender**) | Status callback `LNR_SENDER_ROUTE_LOST` / `LNR_SENDER_SEND_ERROR` (also a queued message whose topic is missing from the peer’s hello-ack: `message #N dropped: its topic is not in the peer's hello-ack`), plus stderr / log hook |
| Sync enqueue rejected because peer send queue is full | Sync **`LNR_ERR_BUSY`** and status **`LNR_SENDER_BUSY`** (when a status cb is set) |
| `lnr_stop` / `lnr_delete_client` / `lnr_set_status_cb` called from inside a user callback; `lnr_stop` / `lnr_delete_client` called while another call on the same handle is in flight; `lnr_set_status_cb` with `NULL`, repeated, or during/after the first `run` | Sync **`LNR_ERR_INVALID_ARG`** (from a callback, or invalid/late/repeat `lnr_set_status_cb`) or **`LNR_ERR_BUSY`** (call in flight on `lnr_stop`/`lnr_delete_client`), no status; nothing is changed. `lnr_set_log_cb` called from inside a user callback, with `NULL`, or after the first install returns **`FALSE`** and logs the refusal (no handle for an error code). The `LNR_ERR_BUSY` refusal of `lnr_stop` and `lnr_delete_client` is not written to the log — it is the caller's signal to retry |
| Background store errors on reconnect/persist (**sender**) | Status callback `LNR_SENDER_STORE_ERROR`, plus stderr / log hook |
| Background store errors on ack/lookup, `poll.poll` failure, dropped frame (oversized / decode error), or listener worker panic (**listener**) | Status callback `LNR_LISTENER_STORE_ERROR`, plus stderr / log hook |

The status callback does **not** replace sync return codes. See [using-the-api.md](using-the-api.md) (*Status / background-error callback*) for kinds and the related-topic filter.

---

## Rust `Client` (`liner_broker::client::Client`)

| API | Success | Failure |
|-----|---------|---------|
| `Client::new_redis` / `Client::new` | `Some(Client)` | `None` if the store cannot be opened — **silent** (no `print_error!` from this path); check `None` |
| `Client::new_sqlite` | `Some(Client)` | `None` if the store cannot be opened (silent) |
| `Client::new_postgres` | `Some(Client)` | `None` if PostgreSQL cannot be opened (**`postgres`** feature required at compile time) |
| `run` | `true` if the event loop starts, or already running (`ErrorCode::Ok`) | `false` + `Bind` / `Store` / **`Startup`** / … |
| `stop` | `true` (idempotent) | N/A for a live client |
| `set_advertise_addr` | `true` when not running | `false` + `AlreadyRunning` / `InvalidArg` |
| `set_status_cb` | `true` on the first `Some(cb)` before the first `run` outside a user callback (init-only; cannot be replaced or cleared). `false` (`InvalidArg`), nothing changes: `None`, repeat call, during/after the first `run` (even after `stop`), or inside a user callback | N/A (invalid handle only via C `lnr_set_status_cb`) |
| `list_addresses` | `Some(rows)` including empty | `None` + `Store` |
| `pending_count` | `Some(n)` (`0` if none) | `None` + `Store` |
| `send_to` / `send_all` | `true` if the send path reports success | `false` + last error (`NotRunning`, `SelfTopic`, `InvalidArg` if payload exceeds max framed size, `NoAddr`, `Store`, …) |
| `subscribe` / `unsubscribe` | `true` | `false` + last error |
| `refresh_address_topic` | `true` if addresses were found | `false` + `NoAddr` / `Store` |
| `clear_stored_messages` / `clear_addresses_of_topic` | `true` only when **not** running | `false` + `ClearWhileRunning` or `Store` |

Internal store errors are wrapped as `DbError` (string message from Redis or SQLite / `rusqlite`). They propagate as `false` / failed operations where the client checks `Result`; they do **not** automatically panic in the client layer.

---

## Rust `Liner` wrapper (`liner_broker::Liner`)

`Liner::new` / `Liner::new_sqlite` / `Liner::new_postgres` use the C constructors. Strings with an **embedded NUL** byte are turned into an empty C string (`cstring_or_empty`), so the C constructor returns null and the wrapper **`panic!`**s (`error create client`).

Prefer **`Client::new_*` directly** if you need non-panicking construction and typed `ErrorCode` after sync calls.

---

## Mutex poison

Production code paths do not call `Mutex::lock().unwrap()`. Critical paths (internal channel handling, session startup, offline queue persistence, client/store locks) recover from poisoned mutexes via `unwrap_or_else(|e| e.into_inner())` instead of panicking, while C FFI entry points, background worker roots, and callback wrappers catch panics with `catch_unwind` (logging the panic and, on client FFI calls other than `lnr_delete_client`, `lnr_last_error_code`, and `lnr_last_error_message`, setting `LNR_ERR_INTERNAL` / `lnr_last_error_message`).

If a mutex does become poisoned, it indicates an earlier panic in the process (unrelated to Redis/SQLite/Postgres being “busy”). Most critical locks recover in place so the client can be cleanly stopped and recreated; if an internal `Mempool` mutex is poisoned, that pool refuses further allocations/frees rather than risking corrupted free-list indices, so stopping and recreating the client is recommended.

---

## Summary for production

1. Treat **`NULL` / `None` / `FALSE`** as normal failure modes. Read **`lnr_last_error_code`** for the machine code and **stderr** (or the log hook) for the detail line. Optionally register **`lnr_set_status_cb`** for peer and background operational events.
2. **`lnr_run`** returning `FALSE` with **`LNR_ERR_STARTUP`** means listener setup failed after bind — the process stays alive; fix configuration / store / resources and retry.
3. For maximum control over construction errors, use **`Client::new_*` in Rust** instead of `Liner::new` / `Liner::new_sqlite`.
