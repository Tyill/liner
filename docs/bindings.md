# Python and C++ bindings (over the C API)

The **contract** for native code is **`include/liner.h`** plus the `cdylib` produced by **`cargo build --release`**. The shipped **Python** and **C++** layers are **examples**: they thin-wrap a subset of the C API. Treat them as a starting point, not a second source of truth for symbols.

For lifecycle semantics (`run`, `stop`, advertise, last error, introspection, limits), prefer [using-the-api.md](using-the-api.md) and [errors-and-logging.md](errors-and-logging.md) over guessing from wrapper method names.

## Build the shared library first

See [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md). After a release build, the library lives under **`target/release/`** (name depends on the OS, e.g. `libliner_broker.so` on Linux GNU targets).

## C++

- **Header:** compile against **`include/liner.h`**. The sample class includes it via **`cpp/liner_broker.h`** (`#include "../include/liner.h"`).
- **Link line (Unix sample):** the **`cpp/Makefile`** uses  
  `-L ../target/release -lliner_broker`  
  and builds each `*.cpp` next to the Makefile. Run **`make`** from **`cpp/`** after `cargo build --release`.
- **Windows:** use your toolchain’s rules for linking the **`liner_broker`** DLL / import library from `target/release` (flags differ from `g++` on Linux); see the compatibility doc.
- **Strings:** `std::string` passed as `.c_str()` must not contain embedded **NUL** bytes; topics and addresses are C strings.
- **Stores:** `LinerBroker` provides **`createRedis`** (`lnr_new_client_redis`), **`createSqlite`** (`lnr_new_client_sqlite`, with optional `receiversJson`, default empty string / `NULL`), and **`createPostgres`** (`lnr_new_client_postgres`). Pass an empty string or **`"[]"`** for `receiversJson` when the catalog is already in the SQLite database file. Full walkthrough: [using-sqlite.md](using-sqlite.md), [using-postgres.md](using-postgres.md).
- **`sendTo` / `sendAll`:** the wrapper passes **`at_least_once_delivery`** through to the C API (optional third C++ argument, default **`true`**). Use **`false`** when each process has its own SQLite file and acks are not shared — see [using-sqlite.md](using-sqlite.md) (*Shared SQLite file vs isolated files*).
- **Lifecycle:** `LinerBroker` owns `lnr_hClient` (non-copyable, movable) and calls **`lnr_delete_client`** in the destructor and on move-assignment. No wait and no retry: when the library refuses the delete — another call on the handle is in flight (`LNR_ERR_BUSY`), or the call comes from inside any user callback on that thread, also one of another client (`LNR_ERR_INVALID_ARG`) — the destructor prints the error code and message to stderr and ends the process with `std::terminate()`. Do not destroy, move-assign or overwrite the object from inside a user callback or while another call on it is in flight. Prefer an explicit **`stop`** / **`lnr_stop`** before destroy if you need to clear state / restart on the same handle. Do not destroy the object while **`lnr_run`** is still logically active on another thread unless you have coordinated shutdown. **`run`** and **`setStatusCallback`** of one object take the same mutex without waiting and hold it through their library call: while another of the two is in flight on any thread, the call returns `false` at once without calling the library (the last error stays as it was). Call **`run`** / **`lnr_run`** before **`sendTo`** / **`sendAll`**; see [using-the-api.md](using-the-api.md).
- **Additive C helpers (1.4.0):** if the sample class does not wrap them yet, call them directly from `liner.h`: `lnr_last_error_code`, `lnr_set_advertise_addr`, `lnr_stop`, `lnr_is_running`, getters (`lnr_bound_listen_addr`, `lnr_published_addr`), `lnr_set_log_cb`, `lnr_list_addresses`, `lnr_pending_count`, size setters/getters. Symbol list: [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md).

## Python

- **Load the library once:** `liner.loadLib(path)` must run before creating **`liner.Client`**. `path` is the full path to the shared library (`.so` / `.dylib` / `.dll`), not the Rust crate name.
- **Shipped `python/liner.py`:** **`Client`** / **`new_redis`** use **`lnr_new_client_redis`**; **`new_sqlite`** calls **`lnr_new_client_sqlite`** (four strings: name, topic, bind address, database path); **`new_postgres`** calls **`lnr_new_client_postgres`** (four strings, shared URL — library must be built with **`--features postgres`**). See [using-sqlite.md](using-sqlite.md) and [using-postgres.md](using-postgres.md).
- **Shutdown:** **`Client.close()`** calls **`lnr_delete_client`** once, without waiting: from inside a user callback, or while another call on the handle is in flight (`ERR_BUSY`), the delete is refused and `close()` returns at once. It then keeps the handle and the `ctypes` trampolines for a later `close()` of any client or for interpreter exit, which try the delete once more; until then the client keeps running, but its callbacks are detached and nothing is delivered to the closed object. Prefer **`with Client(...) as c:`**, so `close` runs deterministically on exit. `close()` is also safe from a log callback raised on the thread of `run()`. Use **`stop()`** when you want to unregister and join threads without destroying the handle (then `clear_*` / `run` again are allowed). `stop()` is not allowed from inside a user callback: it returns `False` with `last_error_code() == ERR_INVALID_ARG` and the client keeps running. While another call on the handle is in flight, `stop()` and `set_status_callback()` return `False` at once with `last_error_code() == ERR_BUSY`, and the current status callback is kept; nothing waits or retries. As a safety net against dangling callbacks if a client is dropped without `close()`, `python/liner.py` also closes handles in `__del__` (a handle whose delete is refused — from inside any user callback, `receive_cb`, `status_cb` or the log callback, or while another call on it is in flight — is put away for a later `close()` or interpreter exit) and on interpreter exit via `atexit`.
- **New helpers on the sample `Client`:** `last_error_code`, `set_advertise_addr`, `add_peer_addr` (peer on another database file, before `run`; the address is saved in the store under the client's `unique_name`), `del_peer_addr`, `list_peer_addrs`, `stop`, `is_running`, `bound_listen_addr`, `published_addr`, `list_addresses`, `pending_count`. Module-level: `set_log_callback`, `set_max_message_size` / `get_max_message_size`, `set_compress_threshold` / `get_compress_threshold`.
- **Callbacks:** `run` installs a **`CFUNCTYPE`** callback stored on **`self.recvCBack_`** so it is not garbage-collected while Rust may call it. `loadLib` configures ctypes `argtypes`/`restype` once under a lock, and per-client callback registration (`run`, `set_status_callback`, `stop`, `close`) is serialized by an internal lock. Keep callbacks **short**; heavy work can delay I/O inside the library. The same applies to status and log callbacks.
- **Threading:** the library runs listener/sender work on its own threads; receive callbacks may be invoked from those paths. Avoid calling back into the same **`Client`** from the callback in a way that could **deadlock** with your own locks. Prefer queuing work to another thread if needed.
- **Data:** `send_to` / `send_all` use **`bytearray`** in the sample; other buffer types may need copying into a form ctypes can pin for the duration of the call.
- **`at_least_once_delivery`:** optional third argument on **`send_to`** / **`send_all`** (default **`True`**). Set **`False`** for cross-peer sends when each process uses a **different** SQLite path; otherwise the sender may retain unacked traffic in RAM (same rule as C / Rust — [using-sqlite.md](using-sqlite.md)).

## Keeping bindings in sync

When upgrading **`liner_broker`**, rebuild the `cdylib`, refresh **`include/liner.h`** in your tree, and re-run your tests. See [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md) for ABI expectations and the additive symbol list for **1.4.0**.

## Related

- [using-the-api.md](using-the-api.md) — `run` / `stop` order, advertise, introspection, threading notes.
- [errors-and-logging.md](errors-and-logging.md) — `NULL` / `FALSE`, last-error codes, log hook.
- [troubleshooting.md](troubleshooting.md) — quick symptom index.
