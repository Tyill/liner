use super::*;

#[cfg(any(feature = "redis", feature = "sqlite"))]
pub(super) unsafe fn new_client_inner(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    store_path: *const i8,
    sqlite: bool,
) -> *mut Client {
    if unique_name.is_null() || topic.is_null() || localhost.is_null() || store_path.is_null() {
        print_error!("null pointer argument");
        return std::ptr::null_mut();
    }
    let Ok(unique_name) = CStr::from_ptr(unique_name).to_str() else { return std::ptr::null_mut(); };
    let Ok(topic) = CStr::from_ptr(topic).to_str() else { return std::ptr::null_mut(); };
    let Ok(localhost) = CStr::from_ptr(localhost).to_str() else { return std::ptr::null_mut(); };
    let Ok(store_path) = CStr::from_ptr(store_path).to_str() else { return std::ptr::null_mut(); };

    if unique_name.is_empty() {
        print_error!("unique_name empty");
        return std::ptr::null_mut();
    }
    if topic.is_empty() {
        print_error!("topic empty");
        return std::ptr::null_mut();
    }
    if localhost.is_empty() {
        print_error!("localhost empty");
        return std::ptr::null_mut();
    }
    if store_path.is_empty() {
        print_error!("store_path empty");
        return std::ptr::null_mut();
    }
    let client_opt = if sqlite {
        #[cfg(feature = "sqlite")]
        {
            Client::new_sqlite(unique_name, topic, localhost, store_path)
        }
        #[cfg(not(feature = "sqlite"))]
        {
            print_error!("SQLite backend disabled (rebuild with --features sqlite)");
            None
        }
    } else {
        #[cfg(feature = "redis")]
        {
            Client::new_redis(unique_name, topic, localhost, store_path)
        }
        #[cfg(not(feature = "redis"))]
        {
            print_error!("Redis backend disabled (rebuild with --features redis)");
            None
        }
    };
    if let Some(c) = client_opt {
        register_live_client(c)
    } else {
        std::ptr::null_mut()
    }
}

/// Create new client (Redis URL).
///
/// # Safety
#[cfg(feature = "redis")]
#[no_mangle]
pub unsafe extern "C" fn lnr_new_client_redis(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    redis_url: *const i8,
) -> *mut Client {
    ffi_catch("lnr_new_client_redis", std::ptr::null_mut(), || {
        new_client_inner(unique_name, topic, localhost, redis_url, false)
    })
}

/// Create new client (SQLite database file path).
///
/// # Safety
#[cfg(feature = "sqlite")]
#[no_mangle]
pub unsafe extern "C" fn lnr_new_client_sqlite(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    sqlite_path: *const i8,
) -> *mut Client {
    ffi_catch("lnr_new_client_sqlite", std::ptr::null_mut(), || {
        new_client_inner(unique_name, topic, localhost, sqlite_path, true)
    })
}

/// Build marker so Python can detect a postgres-enabled `cdylib` (kept by `lnr_new_client`).
#[cfg(feature = "postgres")]
#[no_mangle]
pub extern "C" fn lnr_postgres_enabled() -> u8 {
    ffi_catch("lnr_postgres_enabled", 0, || 1)
}

/// Create new client backed by PostgreSQL (requires build with feature **`postgres`**).
///
/// # Safety
#[cfg(feature = "postgres")]
#[no_mangle]
pub unsafe extern "C" fn lnr_new_client_postgres(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    postgres_url: *const i8,
) -> *mut Client {
    ffi_catch("lnr_new_client_postgres", std::ptr::null_mut(), || {
        if unique_name.is_null() || topic.is_null() || localhost.is_null() || postgres_url.is_null() {
            print_error!("null pointer argument");
            return std::ptr::null_mut();
        }
        let Ok(unique_name) = CStr::from_ptr(unique_name).to_str() else { return std::ptr::null_mut(); };
        let Ok(topic) = CStr::from_ptr(topic).to_str() else { return std::ptr::null_mut(); };
        let Ok(localhost) = CStr::from_ptr(localhost).to_str() else { return std::ptr::null_mut(); };
        let Ok(postgres_url) = CStr::from_ptr(postgres_url).to_str() else { return std::ptr::null_mut(); };

        if unique_name.is_empty() {
            print_error!("unique_name empty");
            return std::ptr::null_mut();
        }
        if topic.is_empty() {
            print_error!("topic empty");
            return std::ptr::null_mut();
        }
        if localhost.is_empty() {
            print_error!("localhost empty");
            return std::ptr::null_mut();
        }
        if postgres_url.is_empty() {
            print_error!("postgres_url empty");
            return std::ptr::null_mut();
        }

        if let Some(c) = Client::new_postgres(unique_name, topic, localhost, postgres_url) {
            register_live_client(c)
        } else {
            std::ptr::null_mut()
        }
    })
}

/// Deprecated: use `lnr_new_client_redis`. Same behavior as `lnr_new_client_redis`.
///
/// # Safety
#[cfg(feature = "redis")]
#[no_mangle]
pub unsafe extern "C" fn lnr_new_client(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    redis_path: *const i8,
) -> *mut Client {
    ffi_catch("lnr_new_client", std::ptr::null_mut(), || {
        keep_c_exports_live();
        lnr_new_client_redis(unique_name, topic, localhost, redis_path)
    })
}

fn keep_c_exports_live() {
    // Keep additive C symbols in the cdylib export table (linker GC otherwise drops them).
    #[cfg(feature = "redis")]
    std::hint::black_box(lnr_new_client_redis);
    #[cfg(feature = "sqlite")]
    std::hint::black_box(lnr_new_client_sqlite);
    std::hint::black_box(lnr_set_status_cb);
    std::hint::black_box(lnr_set_log_cb);
    std::hint::black_box(lnr_list_addresses);
    std::hint::black_box(lnr_pending_count);
    std::hint::black_box(lnr_pending_by_peer);
    std::hint::black_box(lnr_set_max_message_size);
    std::hint::black_box(lnr_get_max_message_size);
    std::hint::black_box(lnr_set_compress_threshold);
    std::hint::black_box(lnr_get_compress_threshold);
    std::hint::black_box(lnr_set_max_send_queue);
    std::hint::black_box(lnr_get_max_send_queue);
    std::hint::black_box(lnr_last_error_code);
    std::hint::black_box(lnr_last_error_message);
    std::hint::black_box(lnr_set_advertise_addr);
    std::hint::black_box(lnr_stop);
    std::hint::black_box(lnr_is_running);
    std::hint::black_box(lnr_advertise_addr);
    std::hint::black_box(lnr_bound_listen_addr);
    std::hint::black_box(lnr_published_addr);
    std::hint::black_box(lnr_add_peer_addr);
    std::hint::black_box(lnr_del_peer_addr);
    std::hint::black_box(lnr_list_peer_addrs);
    #[cfg(feature = "postgres")]
    {
        std::hint::black_box(lnr_new_client_postgres);
        std::hint::black_box(lnr_postgres_enabled);
    }
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_list_addresses(
    client: *mut Client,
    topic: *const i8,
    cb: AddrCbackC,
    udata: *mut libc::c_void,
) -> bool {
    ffi_catch_client("lnr_list_addresses", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        let Some(rows) = client.list_addresses(topic) else {
            return false;
        };
        if let Some(cb) = cb {
            for (addr, name) in rows {
                let Ok(a) = CString::new(addr) else { continue };
                let Ok(n) = CString::new(name) else { continue };
                let _in_user_cb = crate::status::enter_user_callback();
                cb(a.as_ptr(), n.as_ptr(), udata);
            }
        }
        true
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_pending_count(client: *mut Client) -> i64 {
    ffi_catch_client("lnr_pending_count", client, -1, || {
        let Some(client) = get_live_client(client) else {
            return -1;
        };
        match client.pending_count() {
            Some(n) => i64::try_from(n).unwrap_or(i64::MAX),
            None => -1,
        }
    })
}

pub type PendingCbackC = Option<
    extern "C" fn(
        addr: *const i8,
        topic: *const i8,
        unique_name: *const i8,
        count: i64,
        udata: *mut libc::c_void,
    ),
>;

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_pending_by_peer(
    client: *mut Client,
    cb: PendingCbackC,
    udata: *mut libc::c_void,
) -> bool {
    ffi_catch_client("lnr_pending_by_peer", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        let Some(rows) = client.pending_by_peer() else {
            return false;
        };
        if let Some(cb) = cb {
            for (addr, topic, name, count) in rows {
                let Ok(a) = CString::new(addr) else { continue };
                let Ok(t) = CString::new(topic) else { continue };
                let Ok(n) = CString::new(name) else { continue };
                let _in_user_cb = crate::status::enter_user_callback();
                cb(
                    a.as_ptr(),
                    t.as_ptr(),
                    n.as_ptr(),
                    i64::try_from(count).unwrap_or(i64::MAX),
                    udata,
                );
            }
        }
        true
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_max_message_size(bytes: usize) -> bool {
    ffi_catch("lnr_set_max_message_size", false, || {
        settings::set_max_message_size(bytes)
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_get_max_message_size() -> usize {
    ffi_catch("lnr_get_max_message_size", 0, settings::max_message_size)
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_compress_threshold(bytes: usize) -> bool {
    ffi_catch("lnr_set_compress_threshold", false, || {
        settings::set_compress_threshold(bytes)
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_get_compress_threshold() -> usize {
    ffi_catch(
        "lnr_get_compress_threshold",
        0,
        settings::compress_threshold,
    )
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_max_send_queue(n: usize) -> bool {
    ffi_catch("lnr_set_max_send_queue", false, || {
        settings::set_max_send_queue(n)
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_get_max_send_queue() -> usize {
    ffi_catch("lnr_get_max_send_queue", 0, settings::max_send_queue)
}

/// Last sync-API error code (`LNR_OK` / `LNR_ERR_*`). Returns `LNR_OK` for a null handle.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_last_error_code(client: *mut Client) -> i32 {
    ffi_catch("lnr_last_error_code", ErrorCode::Internal.as_i32(), || {
        let Some(client) = get_live_client(client) else {
            return ErrorCode::Ok.as_i32();
        };
        client.last_error().as_i32()
    })
}

thread_local! {
    static FFI_STR_LAST_ERROR: std::cell::RefCell<CString> =
        std::cell::RefCell::new(CString::default());
    static FFI_STR_ADVERTISE: std::cell::RefCell<CString> =
        std::cell::RefCell::new(CString::default());
    static FFI_STR_BOUND_LISTEN: std::cell::RefCell<CString> =
        std::cell::RefCell::new(CString::default());
    static FFI_STR_PUBLISHED: std::cell::RefCell<CString> =
        std::cell::RefCell::new(CString::default());
}

fn store_tls_cstr(
    slot: &'static std::thread::LocalKey<std::cell::RefCell<CString>>,
    s: &str,
) -> *const i8 {
    let c = CString::new(s).unwrap_or_else(|_| {
        let cleaned: Vec<u8> = s.bytes().filter(|&b| b != 0).collect();
        CString::new(cleaned).unwrap_or_default()
    });
    slot.with(|cell| {
        let mut guard = cell.borrow_mut();
        *guard = c;
        guard.as_ptr()
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_last_error_message(client: *mut Client) -> *const i8 {
    ffi_catch("lnr_last_error_message", std::ptr::null(), || {
        let Some(client) = get_live_client(client) else {
            return std::ptr::null();
        };
        let msg = client.last_error_message();
        store_tls_cstr(&FFI_STR_LAST_ERROR, &msg)
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_version() -> *const i8 {
    ffi_catch("lnr_version", std::ptr::null(), || {
        keep_c_exports_live();
        static VER: OnceLock<CString> = OnceLock::new();
        VER.get_or_init(|| CString::new(env!("CARGO_PKG_VERSION")).unwrap_or_default())
            .as_ptr()
    })
}

/// Set advertise address before `lnr_run`. `addr == NULL` or empty clears.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_advertise_addr(client: *mut Client, addr: *const i8) -> bool {
    ffi_catch_client("lnr_set_advertise_addr", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if addr.is_null() {
            return client.set_advertise_addr(None);
        }
        let Ok(addr) = CStr::from_ptr(addr).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        client.set_advertise_addr(Some(addr))
    })
}

/// Add the address (`host:port`) of a peer kept in another database (isolated SQLite files).
/// The address is saved in the client's store under its `unique_name` and survives the process:
/// `lnr_run` registers them: a send or a refresh that finds no known address for a topic greets
/// them with hello, and their topics become routable.
/// Call before `lnr_run`. Fails with `LNR_ERR_ALREADY_RUNNING` while running; empty, longer
/// than 64 bytes, invalid UTF-8 or not a `host:port` with a port of 1..=65535 (the host is
/// not resolved here) — `LNR_ERR_INVALID_ARG`; a store failure — `LNR_ERR_STORE`.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_add_peer_addr(client: *mut Client, addr: *const i8) -> bool {
    ffi_catch_client("lnr_add_peer_addr", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        let addr = if addr.is_null() {
            ""
        } else {
            match CStr::from_ptr(addr).to_str() {
                Ok(s) => s,
                Err(_) => {
                    client.set_ffi_invalid_arg("invalid UTF-8 argument");
                    return false;
                }
            }
        };
        client.add_peer_addr(addr)
    })
}

/// Remove a peer address saved by [`lnr_add_peer_addr`]. Returns FALSE with
/// `LNR_ERR_ALREADY_RUNNING` while running, with `LNR_ERR_INVALID_ARG` for an invalid address,
/// with `LNR_ERR_STORE` if the store fails, and FALSE without an error code when the address
/// was not saved.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_del_peer_addr(client: *mut Client, addr: *const i8) -> bool {
    ffi_catch_client("lnr_del_peer_addr", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if addr.is_null() {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(addr) = CStr::from_ptr(addr).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        client.del_peer_addr(addr)
    })
}

/// List the peer addresses saved by [`lnr_add_peer_addr`] for this client's `unique_name`,
/// whatever process added them: `cb` is called once per address, `unique_name` being the second
/// argument. `cb` may be NULL: then only the store is read. Allowed while running.
/// Fails with `LNR_ERR_STORE` if the store fails.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_list_peer_addrs(
    client: *mut Client,
    cb: AddrCbackC,
    udata: *mut libc::c_void,
) -> bool {
    ffi_catch_client("lnr_list_peer_addrs", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        let Some(rows) = client.list_peer_addrs() else {
            return false;
        };
        if let Some(cb) = cb {
            for addr in rows {
                let Ok(a) = CString::new(addr) else { continue };
                let Ok(n) = CString::new(client.unique_name()) else { continue };
                let _in_user_cb = crate::status::enter_user_callback();
                cb(a.as_ptr(), n.as_ptr(), udata);
            }
        }
        true
    })
}

/// Stop the client (unregister + join threads). Idempotent.
///
/// Inside a user callback (`lnr_receive_cb`, `lnr_status_cb`, log callback, or the callback
/// of `lnr_list_addresses` / `lnr_pending_by_peer` / `lnr_list_peer_addrs`): `FALSE`, `LNR_ERR_INVALID_ARG`, nothing
/// changes. Like `lnr_delete_client` and `lnr_set_status_cb`, `lnr_stop` is not allowed
/// there: call it outside any callback.
///
/// While another call on the same handle is in flight: `FALSE`, `LNR_ERR_BUSY`, nothing
/// changes — retry after that call returns.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_stop(client: *mut Client) -> bool {
    ffi_catch_client("lnr_stop", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if crate::status::in_user_callback() {
            client.set_ffi_invalid_arg("lnr_stop is not allowed inside a user callback");
            return false;
        }
        // `client` is this call's own guard: more than one means another call is in flight.
        if client.in_flight_calls() > 1 {
            client.set_ffi_busy(
                "lnr_stop: another call on this client is still in flight; retry after it returns",
            );
            return false;
        }
        client.stop()
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_is_running(client: *mut Client) -> bool {
    ffi_catch_client("lnr_is_running", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        client.is_running()
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_advertise_addr(client: *mut Client) -> *const i8 {
    ffi_catch_client("lnr_advertise_addr", client, std::ptr::null(), || {
        let Some(client) = get_live_client(client) else {
            return std::ptr::null();
        };
        match client.advertise_addr() {
            Some(s) => store_tls_cstr(&FFI_STR_ADVERTISE, &s),
            None => std::ptr::null(),
        }
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_bound_listen_addr(client: *mut Client) -> *const i8 {
    ffi_catch_client("lnr_bound_listen_addr", client, std::ptr::null(), || {
        let Some(client) = get_live_client(client) else {
            return std::ptr::null();
        };
        match client.bound_listen_addr() {
            Some(s) => store_tls_cstr(&FFI_STR_BOUND_LISTEN, &s),
            None => std::ptr::null(),
        }
    })
}

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_published_addr(client: *mut Client) -> *const i8 {
    ffi_catch_client("lnr_published_addr", client, std::ptr::null(), || {
        let Some(client) = get_live_client(client) else {
            return std::ptr::null();
        };
        match client.published_addr() {
            Some(s) => store_tls_cstr(&FFI_STR_PUBLISHED, &s),
            None => std::ptr::null(),
        }
    })
}

/// Launching a client to send messages and listen for incoming messages. 
/// 
/// Possible errors when launching a client:
/// - no connection to redis
/// - the address for the client is busy
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_run(client: *mut Client, receive_cb: Option<UCbackIntern>, udata: *mut libc::c_void)->bool{
    ffi_catch_client("lnr_run", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        let Some(receive_cb) = receive_cb else {
            client.set_ffi_invalid_arg("receive_cb is null");
            return false;
        };
        let udata: UData = UData(udata);
        client.run(receive_cb, udata)
    })
}

/// Send message to other client.
/// Call only when the client is already running. 
/// 
/// Possible errors:
/// - no connection to redis
/// - no other client with this topic
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_send_to(client: *mut Client,
                          topic: *const i8,
                          data: *const u8, data_size: usize,
                          at_least_once_delivery: bool)->bool{
    ffi_catch_client("lnr_send_to", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() || (data_size > 0 && data.is_null()) {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        // Empty topic and empty payload are rejected inside Client (`LNR_ERR_INVALID_ARG`);
        // allow null `data` when size is 0.
        let data = if data_size == 0 {
            &[][..]
        } else {
            std::slice::from_raw_parts(data, data_size)
        };
        client.send_to(topic, data, at_least_once_delivery)
    })
}

/// Send message to other clients. 
/// Call only when the client is already running.
/// 
/// Possible errors:
/// - no connection to redis
/// - no other client with this topic
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_send_all(client: *mut Client,
                          topic: *const i8,
                          data: *const u8, data_size: usize,
                          at_least_once_delivery: bool)->bool{
    ffi_catch_client("lnr_send_all", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() || (data_size > 0 && data.is_null()) {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        let data = if data_size == 0 {
            &[][..]
        } else {
            std::slice::from_raw_parts(data, data_size)
        };
        client.send_all(topic, data, at_least_once_delivery)
    })
}

/// Subscribe to the topic and receive messages from other clients.
/// 
/// Possible errors:
/// - no connection to redis
/// - no other client with this topic
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_subscribe(client: *mut Client,
                          topic: *const i8)->bool{
    ffi_catch_client("lnr_subscribe", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        client.subscribe(topic)
    })
}

/// Unsubscribe from the topic and do not receive messages from other clients.
/// 
/// Possible errors:
/// - no connection to redis
/// - no other client with this topic
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_unsubscribe(client: *mut Client,
                          topic: *const i8)->bool{
    ffi_catch_client("lnr_unsubscribe", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        client.unsubscribe(topic)
    })
}

/// Refresh address of topic (actual for new clients)
/// 
/// Possible errors:
/// - no connection to redis
/// - no other client with this topic
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_refresh_address_topic(client: *mut Client,
                                                   topic: *const i8)->bool{
    ffi_catch_client("lnr_refresh_address_topic", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if topic.is_null() {
            client.set_ffi_invalid_arg("null pointer argument");
            return false;
        }
        let Ok(topic) = CStr::from_ptr(topic).to_str() else {
            client.set_ffi_invalid_arg("invalid UTF-8 argument");
            return false;
        };
        client.refresh_address_topic(topic)
    })
}
/// Clearing messages that were not previously sent for some reason.
/// Call only when the client is not running yet.
/// 
/// Possible errors:
/// - no connection to redis
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_clear_stored_messages(client: *mut Client)->bool{
    ffi_catch_client("lnr_clear_stored_messages", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        client.clear_stored_messages()
    })
}

/// Cleaning client addresses.
/// Call only when the client is not running yet.
/// 
/// Possible errors:
/// - no connection to redis
/// 
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_clear_addresses_of_topic(client: *mut Client)->bool{
    ffi_catch_client("lnr_clear_addresses_of_topic", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        client.clear_addresses_of_topic()
    })
}

/// Deleting a client.
///
/// # Safety
/// `client` must be a valid pointer returned from `lnr_new_client_*`, or null.
#[no_mangle]
pub unsafe extern "C" fn lnr_delete_client(client: *mut Client)->bool{
    ffi_catch("lnr_delete_client", false, || {
        if client.is_null() {
            print_error!("client was not created");
            return false;
        }
        if crate::status::in_user_callback() {
            match get_live_client(client) {
                Some(client) => client.set_ffi_invalid_arg(
                    "lnr_delete_client is not allowed inside a user callback",
                ),
                None => print_error!("client already deleted or unknown"),
            }
            return false;
        }
        let taken = match take_live_client(client) {
            TakeLive::Taken(client) => client,
            TakeLive::Busy(client) => {
                client.set_ffi_busy(
                    "lnr_delete_client: another call on this client is still in flight; retry after it returns",
                );
                return false;
            }
            TakeLive::Unknown => {
                print_error!("client already deleted or unknown");
                return false;
            }
        };
        let _ = taken.stop();
        drop(taken);
        true
    })
}
