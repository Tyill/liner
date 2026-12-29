# C API compatibility and building

## Stability of symbols and layout

The C surface is defined by **`include/liner.h`** and **`#[no_mangle] pub extern "C"`** entry points in the Rust crate (see `src/api/ffi.rs`). **`lnr_hClient`** is an **opaque pointer** to the Rust `Client`; its internal layout is **not** part of the C contract, so changes inside `Client` do not by themselves break the pointer ABI.

The project **does not currently publish a separate ABI stability policy** (for example “patch-only symbol compatibility”). **Semantic versioning of the Rust crate** (`Cargo.toml` / crates.io) tracks the **library as a whole**, not a formally tested C ABI matrix. In practice:

- **Additive** changes (new functions and enums) are backward compatible for callers that only use older symbols.
- **Renames, signature changes, or removals** of C functions, or **behavioral changes** documented in release notes, require **rebuilding and retesting** all native bindings.
- Changes to **`liner.h`** (types, callbacks, constants) should be treated as **potentially breaking** for C/C++ consumers until you verify otherwise.

**Recommendation:** pin the **exact crate / git tag** you ship, vendor **`liner.h`** next to your binding, and run your integration tests when upgrading.

### Additive symbols in crate 1.4.0

The following symbols were added without changing existing function signatures. Callers that never reference them keep working against the same shared library:

**Status and logging**

- `lnr_set_status_cb`, `lnr_status_cb`, status kind constants (`LNR_PEER_*`, `LNR_SENDER_*`, `LNR_LISTENER_*`)
- `lnr_set_log_cb`, `lnr_log_cb`

**Errors and lifecycle**

- `LNR_OK` / `LNR_ERR_*` (including **`LNR_ERR_STARTUP`**, **`LNR_ERR_BUSY`**)
- `lnr_last_error_code`, `lnr_last_error_message`
- `lnr_version`
- `lnr_set_advertise_addr`
- `lnr_stop`, `lnr_is_running`
- `lnr_advertise_addr`, `lnr_bound_listen_addr`, `lnr_published_addr`

**Introspection and limits**

- `lnr_list_addresses`, `lnr_addr_cb`
- `lnr_pending_count`, `lnr_pending_by_peer`, `lnr_pending_cb`
- `lnr_set_max_message_size`, `lnr_get_max_message_size`
- `lnr_set_compress_threshold`, `lnr_get_compress_threshold`
- `lnr_set_max_send_queue`, `lnr_get_max_send_queue`

**Status**

- Status kinds include **`LNR_SENDER_BUSY`**

Existing constructors (`lnr_new_client_*`), `lnr_run`, and `lnr_send_*` signatures are unchanged.

### Additive symbols after 1.4.0 (crate 1.5.0)

- **Peer addresses (isolated stores):** `lnr_add_peer_addr`, `lnr_del_peer_addr`, `lnr_list_peer_addrs` (declared in `include/liner.h`, exported in default and feature builds).
- **PostgreSQL build marker:** `lnr_postgres_enabled` (`uint8_t`, returns `1`; compiled with `--features postgres`, not declared in `include/liner.h`).
- **Error codes:** `LNR_ERR_INTERNAL` (`12`, caught panic at the C FFI boundary).

---

## Canonical header

Ship and compile against **`include/liner.h`** (the C++ examples include it via `cpp/liner_broker.h`). Keep the header **in lockstep** with the `liner_broker` artifact you link.

---

## Building the shared library (Linux and Windows)

The root [README](../README.md) describes **cross-platform** use (Linux, Windows) and the standard Rust build:

```bash
cargo build --release
```

Artifacts land under **`target/release/`**. The crate is built as a **`cdylib`** (`Cargo.toml`), so you get a **native shared library** whose base name follows Cargo’s rules (for example **`libliner_broker.so`** on typical Linux GNU targets, **`liner_broker.dll`** on Windows MSVC—confirm the exact filename in your `target/release` after the first build). Link that library from C/C++ the same way you would any other Rust `cdylib` produced on your target triple.

The sample **`cpp/Makefile`** assumes a Unix-like linker line (`-L ../target/release -lliner_broker`). On **Windows**, point your toolchain at the **`.lib` import library / `.dll` pair** (or your environment’s equivalent) produced for your MSVC or GNU target; the flags differ from `g++` on Linux—follow MSVC or MinGW documentation for linking Rust DLLs.

---

## Runtime dependencies

- **Redis backend:** optional; on by default. Omit the crate with **`--no-default-features --features sqlite`** (and/or `postgres`). Requires a reachable **Redis** server when the backend is enabled. See [operations-redis-sqlite.md](operations-redis-sqlite.md).
- **SQLite backend:** optional; on by default (bundled SQLite). Omit the crate with **`--no-default-features --features redis`** (and/or `postgres`).
- **PostgreSQL backend:** optional; build with **`cargo build --features postgres`**. Requires a reachable **PostgreSQL** server and **`lnr_new_client_postgres`** in the linked artifact. See [using-postgres.md](using-postgres.md).
- **Platform:** the Rust standard library and **libc** (on Unix) apply as for any other `cdylib`; Windows builds use the usual MSVC or GNU runtime for your Rust toolchain.

---

## Related

- [errors-and-logging.md](errors-and-logging.md) — C return values, error codes, and `NULL` handles.
- [using-the-api.md](using-the-api.md) — lifecycle and threading cautions for FFI.
- [bindings.md](bindings.md) — Python and C++ example wrappers over this API.
