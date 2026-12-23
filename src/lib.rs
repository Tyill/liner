//! # liner_broker
//!
//! `liner_broker` is a simple and fast redis based message serverless broker.  
//! Data transfer via TCP.
//! 
//! # Examples
//!
//! ```no_run
//! # #[cfg(feature = "redis")] {
//! use liner_broker::Liner;
//!
//! fn  main() {
//!
//!     let mut client1 = Liner::new("client1", "topic_client1", "localhost:2255", "redis://localhost/");
//!     let mut client2 = Liner::new("client2", "topic_client2", "localhost:2256", "redis://localhost/");
//!
//!     client1.run(Box::new(|_to: &str, _from: &str, _data: &[u8]|{
//!         println!("receive_from {}", _from);
//!     }));
//!     client2.run(Box::new(|_to: &str, _from: &str, _data: &[u8]|{
//!         println!("receive_from {}", _from);
//!     }));
//!
//!     let array = [0; 100];
//!     for _ in 0..10{
//!         client1.send_to("topic_client2", array.as_slice(), true);
//!         println!("send_to client2");
//!     }
//! }
//! # }
//! ```

mod store;
pub use store::{open_store, open_store_mutex, Store, StoreBackend};
#[cfg(feature = "redis")]
pub use store::redis;

mod status;
pub use status::{
    StatusCbackIntern, StatusEmitter, StatusMsg, LNR_LISTENER_STORE_ERROR, LNR_PEER_CONNECTED,
    LNR_PEER_DISCONNECTED, LNR_PEER_SUBSCRIBED, LNR_PEER_UNSUBSCRIBED, LNR_SENDER_BUSY,
    LNR_SENDER_ROUTE_LOST, LNR_SENDER_SEND_ERROR, LNR_SENDER_STORE_ERROR,
};

mod error;
pub use error::ErrorCode;

/// Crate version string (same as `lnr_version` / `CARGO_PKG_VERSION`).
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

mod log;
pub use log::set_log_cb;

mod client;
pub use client::Client;
mod hello;
mod message;
mod mempool;
mod bytestream;
mod listener;
mod sender;
mod settings;
mod common;

use std::ffi::CStr;
use std::ffi::CString;
use std::sync::{Mutex, OnceLock};

type UCback = Box<dyn FnMut(&str, &str, &[u8]) + Send>;
type StatusUCback = Box<dyn FnMut(i32, &str, &str, &str) + Send>;

/// Live FFI handles, keyed by address. An address is in the set from
/// `register_live_client` until `lnr_delete_client` takes it, so a lookup that
/// succeeds never points to freed memory.
fn live_clients() -> &'static Mutex<std::collections::HashSet<usize>> {
    static LIVE_CLIENTS: OnceLock<Mutex<std::collections::HashSet<usize>>> = OnceLock::new();
    LIVE_CLIENTS.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

fn register_live_client(c: Client) -> *mut Client {
    let ptr = c.into_raw();
    live_clients()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(ptr as usize);
    ptr
}

/// Borrowed live handle for one FFI call. Counts as an in-flight call until dropped.
struct LiveClient<'a>(&'a client::ClientRepr);

impl std::ops::Deref for LiveClient<'_> {
    type Target = client::ClientRepr;

    fn deref(&self) -> &client::ClientRepr {
        self.0
    }
}

impl Drop for LiveClient<'_> {
    fn drop(&mut self) {
        self.0.leave_ffi_call();
    }
}

/// Borrows a live handle for the duration of one FFI call.
///
/// The handle is not freed while the returned guard is alive: `lnr_delete_client`
/// refuses while any call is in flight, and it is refused inside user callbacks.
fn get_live_client(ptr: *mut Client) -> Option<LiveClient<'static>> {
    if ptr.is_null() {
        print_error!("client was not created");
        return None;
    }
    let live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    if !live.contains(&(ptr as usize)) {
        return None;
    }
    // SAFETY: the address is still registered, so the `Client` behind it has not been freed.
    let repr = unsafe { client::Client::repr(ptr) };
    // Under the registry lock: a delete that takes the handle afterwards sees this call.
    repr.enter_ffi_call();
    Some(LiveClient(repr))
}

/// Outcome of [`take_live_client`].
enum TakeLive {
    /// The handle is unregistered and owned by the caller.
    Taken(Box<Client>),
    /// At least one FFI call on the handle has not returned; the handle stays registered.
    Busy(LiveClient<'static>),
    /// Null, already deleted or unknown.
    Unknown,
}

fn take_live_client(ptr: *mut Client) -> TakeLive {
    if ptr.is_null() {
        return TakeLive::Unknown;
    }
    let mut live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    if !live.contains(&(ptr as usize)) {
        return TakeLive::Unknown;
    }
    // SAFETY: the address is still registered, so the `Client` behind it has not been freed.
    let repr = unsafe { client::Client::repr(ptr) };
    if repr.in_flight_calls() != 0 {
        repr.enter_ffi_call();
        return TakeLive::Busy(LiveClient(repr));
    }
    live.remove(&(ptr as usize));
    // SAFETY: the address was registered by `register_live_client` and is taken here exactly once.
    TakeLive::Taken(unsafe { client::Client::from_raw(ptr) })
}

fn cstring_or_empty(s: &str) -> CString {
    CString::new(s).unwrap_or_else(|_| CString::new("").unwrap_or_default())
}

fn panic_payload_str(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    }
}

fn ffi_catch<T, F: FnOnce() -> T>(op: &str, default: T, f: F) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(payload) => {
            let msg = panic_payload_str(payload.as_ref());
            print_error!(&format!("{op}: panicked: {msg}"));
            default
        }
    }
}

unsafe fn ffi_catch_client<T, F: FnOnce() -> T>(
    op: &str,
    client: *mut Client,
    default: T,
    f: F,
) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(payload) => {
            let msg = panic_payload_str(payload.as_ref());
            let detail = format!("{op}: panicked: {msg}");
            print_error!(&detail);
            if let Some(c) = get_live_client(client) {
                c.set_panic_error(&detail);
            }
            default
        }
    }
}

struct LinerCallbacks {
    recv: Mutex<Option<UCback>>,
    status: Mutex<Option<StatusUCback>>,
}

extern "C" fn cb_(to: *const i8, from: *const i8,  data: *const u8, dsize: usize, udata: *mut libc::c_void){
    ffi_catch("cb_", (), || unsafe {
        if let Some(cbs) = udata.cast::<LinerCallbacks>().as_ref(){
            let mut guard = cbs.recv.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ucback) = guard.as_mut(){
                let Ok(to) = CStr::from_ptr(to).to_str() else { return; };
                let Ok(from) = CStr::from_ptr(from).to_str() else { return; };
                (ucback)(to, from, std::slice::from_raw_parts(data, dsize));
            }
        }
    });
}

extern "C" fn status_cb_(
    kind: i32,
    topic: *const i8,
    peer: *const i8,
    message: *const i8,
    udata: *mut libc::c_void,
) {
    ffi_catch("status_cb_", (), || unsafe {
        if let Some(cbs) = udata.cast::<LinerCallbacks>().as_ref() {
            let mut guard = cbs.status.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cb) = guard.as_mut() {
                let topic = if topic.is_null() {
                    ""
                } else {
                    CStr::from_ptr(topic).to_str().unwrap_or("")
                };
                let peer = if peer.is_null() {
                    ""
                } else {
                    CStr::from_ptr(peer).to_str().unwrap_or("")
                };
                let message = if message.is_null() {
                    ""
                } else {
                    CStr::from_ptr(message).to_str().unwrap_or("")
                };
                (cb)(kind, topic, peer, message);
            }
        }
    });
}

pub struct Liner{
    hclient: *mut Client,
    callbacks: Box<LinerCallbacks>,
}

impl Liner {
    /// Creates a client backed by **Redis** (`redis_path` is a Redis URL, e.g. `redis://127.0.0.1/`).
    #[cfg(feature = "redis")]
    pub fn new(unique_name: &str, topic: &str, localhost: &str, redis_path: &str) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let dbpath = cstring_or_empty(redis_path);
            let localhost = cstring_or_empty(localhost);
            let topic_client = cstring_or_empty(topic);
            let hclient = lnr_new_client_redis(
                unique.as_ptr(),
                topic_client.as_ptr(),
                localhost.as_ptr(),
                dbpath.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    /// Creates a client backed by **SQLite** (`sqlite_path` is the database file path).
    /// Peers on other database files are added with [`Liner::add_peer_addr`] before `run`
    /// (peers sharing the file come from the store).
    #[cfg(feature = "sqlite")]
    pub fn new_sqlite(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        sqlite_path: &str,
    ) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let path = cstring_or_empty(sqlite_path);
            let localhost = cstring_or_empty(localhost);
            let topic_c = cstring_or_empty(topic);
            let hclient = lnr_new_client_sqlite(
                unique.as_ptr(),
                topic_c.as_ptr(),
                localhost.as_ptr(),
                path.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    /// Creates a client backed by **PostgreSQL** (requires library built with feature **`postgres`**).
    #[cfg(feature = "postgres")]
    pub fn new_postgres(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        postgres_url: &str,
    ) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let url = cstring_or_empty(postgres_url);
            let localhost = cstring_or_empty(localhost);
            let topic_c = cstring_or_empty(topic);
            let hclient = lnr_new_client_postgres(
                unique.as_ptr(),
                topic_c.as_ptr(),
                localhost.as_ptr(),
                url.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    fn from_raw_handle(hclient: *mut Client) -> Self {
        if hclient.is_null() {
            panic!("error create client");
        }
        Self {
            hclient,
            callbacks: Box::new(LinerCallbacks {
                recv: Mutex::new(None),
                status: Mutex::new(None),
            }),
        }
    }

    /// Register a status / background-error callback. Pass `None` to clear.
    /// Peer events are filtered to topics this client has sent to, subscribed to, or refreshed.
    ///
    /// Returns `false` and keeps the current callback when called from inside a callback:
    /// `lnr_set_status_cb` is refused there.
    pub fn set_status_callback(&mut self, cb: Option<Box<dyn FnMut(i32, &str, &str, &str) + Send>>) -> bool {
        // FFI first: inside a callback it is refused there, and the callback trampoline
        // holds the slot lock, so the slot must not be touched beforehand.
        let installed = unsafe {
            if cb.is_some() {
                let ud = (&*self.callbacks as *const LinerCallbacks) as *mut libc::c_void;
                lnr_set_status_cb(self.hclient, Some(status_cb_), ud)
            } else {
                lnr_set_status_cb(self.hclient, None, std::ptr::null_mut())
            }
        };
        if installed {
            let mut guard = self.callbacks.status.lock().unwrap_or_else(|e| e.into_inner());
            *guard = cb;
        }
        installed
    }

    pub fn last_error_code(&self) -> i32 {
        unsafe { lnr_last_error_code(self.hclient) }
    }

    pub fn last_error_message(&self) -> String {
        unsafe {
            let p = lnr_last_error_message(self.hclient);
            if p.is_null() {
                return String::new();
            }
            CStr::from_ptr(p).to_string_lossy().into_owned()
        }
    }

    pub fn version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    #[allow(clippy::not_unsafe_ptr_arg_deref)]
    pub fn set_log_callback(cb: Option<extern "C" fn(*const i8, *mut libc::c_void)>, udata: *mut libc::c_void) {
        unsafe {
            lnr_set_log_cb(cb, udata);
        }
    }

    pub fn set_max_message_size(bytes: usize) -> bool {
        unsafe { lnr_set_max_message_size(bytes) }
    }

    pub fn max_message_size() -> usize {
        unsafe { lnr_get_max_message_size() }
    }

    pub fn set_compress_threshold(bytes: usize) -> bool {
        unsafe { lnr_set_compress_threshold(bytes) }
    }

    pub fn compress_threshold() -> usize {
        unsafe { lnr_get_compress_threshold() }
    }

    pub fn set_max_send_queue(n: usize) -> bool {
        unsafe { lnr_set_max_send_queue(n) }
    }

    pub fn max_send_queue() -> usize {
        unsafe { lnr_get_max_send_queue() }
    }

    pub fn list_addresses(&mut self, topic: &str) -> Option<Vec<(String, String)>> {
        unsafe { (*self.hclient).list_addresses(topic) }
    }

    pub fn pending_count(&mut self) -> Option<u64> {
        unsafe { (*self.hclient).pending_count() }
    }

    pub fn pending_by_peer(&mut self) -> Option<Vec<(String, String, String, u64)>> {
        unsafe { (*self.hclient).pending_by_peer() }
    }

    /// Address published to the store instead of the bind string. `None` clears.
    pub fn set_advertise_addr(&mut self, addr: Option<&str>) -> bool {
        unsafe {
            match addr {
                None => lnr_set_advertise_addr(self.hclient, std::ptr::null()),
                Some(s) => {
                    let c = cstring_or_empty(s);
                    lnr_set_advertise_addr(self.hclient, c.as_ptr())
                }
            }
        }
    }

    /// Add the address (`host:port`) of a peer kept in another database (isolated SQLite
    /// files). Call before `run`: the peer is greeted at start and its topics become routable.
    pub fn add_peer_addr(&self, addr: &str) -> bool {
        unsafe {
            let c = cstring_or_empty(addr);
            lnr_add_peer_addr(self.hclient, c.as_ptr())
        }
    }

    /// Remove a peer address saved by [`Liner::add_peer_addr`]. Allowed before `run()` only.
    /// Returns whether the address was saved.
    pub fn del_peer_addr(&self, addr: &str) -> bool {
        unsafe {
            let c = cstring_or_empty(addr);
            lnr_del_peer_addr(self.hclient, c.as_ptr())
        }
    }

    /// Peer addresses saved by [`Liner::add_peer_addr`] for this client's `unique_name`
    /// in any process. `None` when the store fails.
    pub fn list_peer_addrs(&mut self) -> Option<Vec<String>> {
        unsafe { (*self.hclient).list_peer_addrs() }
    }

    pub fn stop(&mut self) -> bool {
        unsafe { lnr_stop(self.hclient) }
    }

    pub fn is_running(&self) -> bool {
        unsafe { lnr_is_running(self.hclient) }
    }

    /// Start the client and register the receive callback.
    ///
    /// Calling `run` again while [`Liner::is_running`] is `true` is idempotent:
    /// it returns `true` and keeps the existing receive callback unchanged.
    pub fn run(&mut self, ucback: UCback)->bool{
        unsafe{
            let ud = (&*self.callbacks as *const LinerCallbacks) as *mut libc::c_void;
            if self.is_running() {
                return lnr_run(self.hclient, Some(cb_), ud);
            }
            {
                let mut guard = self.callbacks.recv.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(ucback);
            }
            lnr_run(self.hclient, Some(cb_), ud)
        }
    }
    /// Send to a single peer subscribed on `topic`. `at_least_once_delivery` matches C `lnr_send_to`
    /// (persist / retry semantics; use `false` when peers use different SQLite files — see `docs/using-sqlite.md`).
    pub fn send_to(&mut self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        unsafe {
            let topic = cstring_or_empty(topic);
            lnr_send_to(
                self.hclient,
                topic.as_ptr(),
                data.as_ptr(),
                data.len(),
                at_least_once_delivery,
            )
        }
    }
    /// Broadcast to all peers on `topic`. Same `at_least_once_delivery` semantics as [`Liner::send_to`].
    pub fn send_all(&mut self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        unsafe {
            let topic = cstring_or_empty(topic);
            lnr_send_all(
                self.hclient,
                topic.as_ptr(),
                data.as_ptr(),
                data.len(),
                at_least_once_delivery,
            )
        }
    }
    pub fn subscribe(&mut self, topic: &str)->bool{
        unsafe{
            let topic = cstring_or_empty(topic);
            lnr_subscribe(self.hclient, topic.as_ptr())
        }
    }
    pub fn unsubscribe(&mut self, topic: &str)->bool{
        unsafe{
            let topic = cstring_or_empty(topic);
            lnr_unsubscribe(self.hclient, topic.as_ptr())
        }
    }
    pub fn refresh_address_topic(&mut self, topic: &str)->bool{
        unsafe{
            let topic = cstring_or_empty(topic);
            lnr_refresh_address_topic(self.hclient, topic.as_ptr())
        }
    }
    pub fn clear_stored_messages(&mut self)->bool{
        unsafe{
            lnr_clear_stored_messages(self.hclient)
        }
    }
    pub fn clear_addresses_of_topic(&mut self)->bool{
        unsafe{
            lnr_clear_addresses_of_topic(self.hclient)
        }
    }

    /// After a successful [`Liner::run`], the resolved bind address (e.g. when `localhost` used port `0`).
    /// Kept after [`Liner::stop`].
    pub fn bound_listen_addr(&self) -> Option<String> {
        unsafe { (*self.hclient).bound_listen_addr() }
    }

    /// Catalog address while registered; `None` after stop.
    pub fn published_addr(&self) -> Option<String> {
        unsafe { (*self.hclient).published_addr() }
    }

    pub fn advertise_addr(&self) -> Option<String> {
        unsafe { (*self.hclient).advertise_addr() }
    }
}

impl Drop for Liner {
    /// Deletes the client. Like `lnr_delete_client`, this is refused inside a user callback:
    /// dropping a `Liner` from its own `receive` / status callback is **not supported** — keep it
    /// alive until the callback returns (e.g. `stop` it and drop it elsewhere).
    ///
    /// On a refusal the client stays alive with trampolines pointing at `self.callbacks`, so
    /// the client is stopped and the callbacks are leaked rather than freed under it.
    fn drop(&mut self) {
        unsafe {
            if lnr_delete_client(self.hclient) {
                return;
            }
            lnr_stop(self.hclient);
            let fresh = Box::new(LinerCallbacks {
                recv: Mutex::new(None),
                status: Mutex::new(None),
            });
            std::mem::forget(std::mem::replace(&mut self.callbacks, fresh));
        }
    }
}

#[cfg(any(feature = "redis", feature = "sqlite"))]
unsafe fn new_client_inner(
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
    #[cfg(feature = "postgres")]
    {
        std::hint::black_box(lnr_new_client_postgres);
        std::hint::black_box(lnr_postgres_enabled);
    }
}

pub struct UData(*mut libc::c_void);
type UCbackIntern = extern "C" fn(to: *const i8, from: *const i8, data: *const u8, dsize: usize, udata: *mut libc::c_void);

unsafe impl Send for UData {}

impl UData {
    pub fn new(ptr: *mut libc::c_void) -> Self {
        UData(ptr)
    }

    pub fn null() -> Self {
        UData(std::ptr::null_mut())
    }
}

/// Set or clear the status / background-error callback.
///
/// Peer events (`LNR_PEER_*`) are delivered only for topics this client has previously
/// sent to, subscribed to, or refreshed via `lnr_refresh_address_topic`.
/// Local `LNR_SENDER_ROUTE_LOST` / `LNR_SENDER_SEND_ERROR` / `LNR_SENDER_STORE_ERROR` and
/// `LNR_LISTENER_STORE_ERROR` are not filtered that way.
///
/// Pass `cb == NULL` to clear. Safe before or after `lnr_run`.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_status_cb(
    client: *mut Client,
    cb: Option<StatusCbackIntern>,
    udata: *mut libc::c_void,
) -> bool {
    ffi_catch_client("lnr_set_status_cb", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if crate::status::in_user_callback() {
            client.set_ffi_invalid_arg("lnr_set_status_cb is not allowed inside a user callback");
            return false;
        }
        // `client` is this call's own guard: more than one means another call is in flight.
        if client.in_flight_calls() > 1 {
            client.set_ffi_busy(
                "lnr_set_status_cb: another call on this client is still in flight; retry after it returns",
            );
            return false;
        }
        client.set_status_cb(cb, UData(udata));
        true
    })
}

pub type LogCbackC = Option<extern "C" fn(message: *const i8, udata: *mut libc::c_void)>;
pub type AddrCbackC =
    Option<extern "C" fn(addr: *const i8, unique_name: *const i8, udata: *mut libc::c_void)>;

/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_log_cb(cb: LogCbackC, udata: *mut libc::c_void) -> bool {
    ffi_catch("lnr_set_log_cb", false, || {
        set_log_cb(cb, UData(udata));
        true
    })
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
/// than 64 bytes or invalid UTF-8 — `LNR_ERR_INVALID_ARG`; a store failure — `LNR_ERR_STORE`.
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
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_stop(client: *mut Client) -> bool {
    ffi_catch_client("lnr_stop", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn fns_return_false_on_null_client_without_derefing_args() {
        unsafe {
            assert!(!lnr_send_to(ptr::null_mut(), ptr::null(), ptr::null(), 0, true));
            assert!(!lnr_send_all(ptr::null_mut(), ptr::null(), ptr::null(), 0, true));
            assert!(!lnr_subscribe(ptr::null_mut(), ptr::null()));
            assert!(!lnr_unsubscribe(ptr::null_mut(), ptr::null()));
            assert!(!lnr_refresh_address_topic(ptr::null_mut(), ptr::null()));
            assert!(!lnr_clear_stored_messages(ptr::null_mut()));
            assert!(!lnr_clear_addresses_of_topic(ptr::null_mut()));
            assert!(!lnr_delete_client(ptr::null_mut()));
            assert!(!lnr_set_status_cb(ptr::null_mut(), None, ptr::null_mut()));
            assert_eq!(lnr_last_error_code(ptr::null_mut()), 0);
            assert!(!lnr_set_advertise_addr(ptr::null_mut(), ptr::null()));
            assert!(!lnr_stop(ptr::null_mut()));
            assert!(!lnr_is_running(ptr::null_mut()));
            assert!(lnr_advertise_addr(ptr::null_mut()).is_null());
            assert!(lnr_bound_listen_addr(ptr::null_mut()).is_null());
            assert!(lnr_published_addr(ptr::null_mut()).is_null());
            assert!(!lnr_list_addresses(ptr::null_mut(), ptr::null(), None, ptr::null_mut()));
            assert_eq!(lnr_pending_count(ptr::null_mut()), -1);
            assert!(!lnr_pending_by_peer(ptr::null_mut(), None, ptr::null_mut()));
            assert!(lnr_last_error_message(ptr::null_mut()).is_null());
            assert!(!lnr_version().is_null());
        }
    }

    #[test]
    fn send_to_rejects_zero_data_size_without_ub() {
        unsafe {
            // With null client, we must not dereference pointers at all.
            assert!(!lnr_send_to(ptr::null_mut(), ptr::null(), ptr::null(), 0, true));
        }
    }

    extern "C" fn log_hook_sets_flag(msg: *const i8, udata: *mut libc::c_void) {
        if udata.is_null() || msg.is_null() {
            return;
        }
        let s = unsafe { std::ffi::CStr::from_ptr(msg) };
        if s.to_bytes().windows(b"Error".len()).any(|w| w == b"Error") {
            unsafe {
                (*(udata as *const AtomicBool)).store(true, Ordering::SeqCst);
            }
        }
    }

    #[test]
    fn log_hook_receives_print_error_from_null_client() {
        let _lock = crate::log::test_log_hook_lock();
        let seen = AtomicBool::new(false);
        unsafe {
            assert!(lnr_set_log_cb(
                Some(log_hook_sets_flag),
                &seen as *const AtomicBool as *mut libc::c_void,
            ));
            assert!(!lnr_delete_client(ptr::null_mut()));
            assert!(lnr_set_log_cb(None, ptr::null_mut()));
        }
        assert!(seen.load(Ordering::SeqCst));
    }

    #[test]
    fn runtime_limits_reject_zero_and_roundtrip() {
        let _lock = settings::test_limits_lock();
        let prev_max = unsafe { lnr_get_max_message_size() };
        let prev_thr = unsafe { lnr_get_compress_threshold() };
        let prev_q = unsafe { lnr_get_max_send_queue() };
        unsafe {
            assert!(!lnr_set_max_message_size(0));
            assert!(!lnr_set_compress_threshold(0));
            assert!(lnr_set_max_message_size(12345));
            assert_eq!(lnr_get_max_message_size(), 12345);
            assert!(lnr_set_compress_threshold(6789));
            assert_eq!(lnr_get_compress_threshold(), 6789);
            assert!(lnr_set_max_send_queue(42));
            assert_eq!(lnr_get_max_send_queue(), 42);
            assert!(lnr_set_max_send_queue(0)); // unlimited allowed
            assert_eq!(lnr_get_max_send_queue(), 0);
            assert!(lnr_set_max_message_size(prev_max));
            assert!(lnr_set_compress_threshold(prev_thr));
            assert!(lnr_set_max_send_queue(prev_q));
        }
    }

    #[test]
    fn version_matches_cargo_pkg() {
        unsafe {
            let p = lnr_version();
            assert!(!p.is_null());
            let s = std::ffi::CStr::from_ptr(p).to_str().unwrap();
            assert_eq!(s, env!("CARGO_PKG_VERSION"));
        }
    }

    #[test]
    fn ffi_catch_returns_value_or_default_on_panic() {
        assert_eq!(ffi_catch("ok_op", 0, || 42), 42);
        assert!(!ffi_catch("str_panic", false, || -> bool {
            panic!("boom str");
        }));
        assert_eq!(
            ffi_catch("string_panic", -1i64, || -> i64 {
                panic!("{}", "boom string");
            }),
            -1
        );
        let p: *const i8 = ffi_catch("any_panic", std::ptr::null(), || -> *const i8 {
            std::panic::panic_any(7u8);
        });
        assert!(p.is_null());
    }

    #[test]
    fn ffi_callbacks_contain_rust_closure_panics() {
        let liner = Liner {
            hclient: std::ptr::null_mut(),
            callbacks: Box::new(LinerCallbacks {
                recv: Mutex::new(Some(Box::new(|_, _, _| panic!("cb panic")))),
                status: Mutex::new(Some(Box::new(|_, _, _, _| panic!("status panic")))),
            }),
        };
        let to = CString::new("topic_to").unwrap();
        let from = CString::new("topic_from").unwrap();
        let msg = CString::new("event").unwrap();
        let payload = b"hello";
        let udata = (&*liner.callbacks as *const LinerCallbacks) as *mut libc::c_void;

        cb_(to.as_ptr(), from.as_ptr(), payload.as_ptr(), payload.len(), udata);
        status_cb_(1, to.as_ptr(), from.as_ptr(), msg.as_ptr(), udata);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ffi_catch_client_sets_internal_last_error_on_panic() {
        let db_path = std::env::temp_dir().join(format!(
            "liner_ffi_catch_client_{}_{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let uname = CString::new("ffi_panic_node").unwrap();
        let topic = CString::new("ffi_panic_topic").unwrap();
        let host = CString::new("127.0.0.1:0").unwrap();
        let path_c = CString::new(db_path.to_str().unwrap()).unwrap();

        unsafe {
            assert!(!ffi_catch_client(
                "lnr_null_op",
                std::ptr::null_mut(),
                false,
                || -> bool { panic!("null boom") }
            ));

            let client = lnr_new_client_sqlite(
                uname.as_ptr(),
                topic.as_ptr(),
                host.as_ptr(),
                path_c.as_ptr(),
            );
            assert!(!client.is_null());
            assert_eq!(lnr_last_error_code(client), ErrorCode::Ok.as_i32());

            let ok = ffi_catch_client("lnr_test_op", client, false, || -> bool {
                panic!("client boom");
            });
            assert!(!ok);
            assert_eq!(lnr_last_error_code(client), ErrorCode::Internal.as_i32());
            let msg_ptr = lnr_last_error_message(client);
            assert!(!msg_ptr.is_null());
            let msg = CStr::from_ptr(msg_ptr).to_str().unwrap();
            assert!(msg.contains("lnr_test_op: panicked: client boom"), "got: {msg}");

            assert!(lnr_delete_client(client));
        }
        let _ = std::fs::remove_file(&db_path);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn liner_run_is_idempotent_and_preserves_first_callback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let db_path = std::env::temp_dir().join(format!(
            "liner_run_idemp_{}_{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db_str = db_path.to_str().unwrap();

        let first_hits = Arc::new(AtomicUsize::new(0));
        let second_hits = Arc::new(AtomicUsize::new(0));
        let f_clone = Arc::clone(&first_hits);
        let s_clone = Arc::clone(&second_hits);

        let mut rx = Liner::new_sqlite("rx_idemp_c", "rx_idemp_t", "127.0.0.1:0", db_str);
        assert!(rx.run(Box::new(move |_to, _from, _data| {
            f_clone.fetch_add(1, Ordering::SeqCst);
        })));
        assert!(rx.is_running());
        // Second run() while running must return true and keep the first callback.
        assert!(rx.run(Box::new(move |_to, _from, _data| {
            s_clone.fetch_add(1, Ordering::SeqCst);
        })));
        assert!(rx.subscribe("idemp_topic"));

        let mut tx = Liner::new_sqlite("tx_idemp_c", "tx_idemp_t", "127.0.0.1:0", db_str);
        assert!(tx.run(Box::new(|_to, _from, _data| {})));
        assert!(tx.send_to("idemp_topic", b"ping", false));

        let deadline = Instant::now() + Duration::from_secs(5);
        while first_hits.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(first_hits.load(Ordering::SeqCst), 1);
        assert_eq!(second_hits.load(Ordering::SeqCst), 0);

        assert!(tx.stop());
        assert!(rx.stop());
        drop(tx);
        drop(rx);
        let _ = std::fs::remove_file(&db_path);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ffi_early_rejects_set_invalid_arg_last_error() {
        use std::ffi::CString;

        let db_path = std::env::temp_dir().join(format!(
            "liner_ffi_early_err_{}_{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cname = CString::new("ffi_err_c").unwrap();
        let topic = CString::new("ffi_err_t").unwrap();
        let addr = CString::new("127.0.0.1:0").unwrap();
        let db = CString::new(db_path.to_str().unwrap()).unwrap();
        let empty = CString::new("").unwrap();
        let valid_topic = CString::new("other_t").unwrap();
        let bad_utf8: [i8; 2] = [-1i8, 0];
        let payload = b"abc";

        unsafe {
            let client = lnr_new_client_sqlite(
                cname.as_ptr(),
                topic.as_ptr(),
                addr.as_ptr(),
                db.as_ptr(),
            );
            assert!(!client.is_null());

            let invalid = ErrorCode::InvalidArg as i32;

            assert!(!lnr_subscribe(client, std::ptr::null()));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_subscribe(client, empty.as_ptr()));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_unsubscribe(client, bad_utf8.as_ptr()));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_send_to(
                client,
                std::ptr::null(),
                payload.as_ptr(),
                payload.len(),
                false
            ));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_send_to(
                client,
                valid_topic.as_ptr(),
                std::ptr::null(),
                payload.len(),
                false
            ));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_send_to(
                client,
                empty.as_ptr(),
                payload.as_ptr(),
                payload.len(),
                false
            ));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_send_all(
                client,
                valid_topic.as_ptr(),
                std::ptr::null(),
                payload.len(),
                false
            ));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(!lnr_set_advertise_addr(client, bad_utf8.as_ptr()));
            assert_eq!(lnr_last_error_code(client), invalid);

            assert!(lnr_delete_client(client));
        }

        let _ = std::fs::remove_file(&db_path);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn r6_null_receive_cb_and_empty_native_args_rejected() {
        use std::ffi::CString;

        assert!(Client::new_sqlite("", "topic", "127.0.0.1:0", ":memory:").is_none());
        assert!(Client::new_sqlite("name", "", "127.0.0.1:0", ":memory:").is_none());
        assert!(Client::new_sqlite("name", "topic", "", ":memory:").is_none());
        assert!(Client::new_sqlite("name", "topic", "127.0.0.1:0", "").is_none());

        unsafe {
            let name = CString::new("r6_null_cb").unwrap();
            let topic = CString::new("r6_topic").unwrap();
            let addr = CString::new("127.0.0.1:0").unwrap();
            let db = CString::new(":memory:").unwrap();
            let c = lnr_new_client_sqlite(
                name.as_ptr(),
                topic.as_ptr(),
                addr.as_ptr(),
                db.as_ptr(),
            );
            assert!(!c.is_null());
            assert!(!lnr_run(c, None, std::ptr::null_mut()));
            assert_eq!(lnr_last_error_code(c), crate::error::ErrorCode::InvalidArg as i32);
            lnr_delete_client(c);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ffi_delete_client_and_set_status_cb_are_refused_while_a_call_is_in_flight() {
        use crate::error::ErrorCode;
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        use std::time::{Duration, Instant};

        /// Keeps the enumeration callback running until the test releases it.
        struct Hold {
            entered: AtomicBool,
            release: AtomicBool,
        }

        extern "C" fn hold_cb(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
            // No assertions inside callbacks: a panic in an `extern "C"` function aborts.
            let hold = unsafe { &*(ud as *const Hold) };
            hold.entered.store(true, SeqCst);
            while !hold.release.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        extern "C" fn noop_recv(
            _: *const i8,
            _: *const i8,
            _: *const u8,
            _: usize,
            _: *mut libc::c_void,
        ) {
        }

        extern "C" fn noop_status(
            _: i32,
            _: *const i8,
            _: *const i8,
            _: *const i8,
            _: *mut libc::c_void,
        ) {
        }

        let db_path = std::env::temp_dir().join(format!(
            "liner_ffi_delete_busy_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
        let name_c = CString::new("delete_busy").unwrap();
        let topic_c = CString::new("delete_busy_t").unwrap();
        let host_c = CString::new("127.0.0.1:0").unwrap();

        unsafe {
            let c = lnr_new_client_sqlite(
                name_c.as_ptr(),
                topic_c.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            assert!(!c.is_null());
            assert!(lnr_run(c, Some(noop_recv), std::ptr::null_mut()));

            let hold = Box::new(Hold {
                entered: AtomicBool::new(false),
                release: AtomicBool::new(false),
            });
            let hold_addr = (&*hold as *const Hold) as usize;
            // Raw pointers are not `Send`: pass the handle and the context as integers.
            let c_addr = c as usize;
            let list_thread = std::thread::spawn(move || {
                lnr_list_addresses(
                    c_addr as *mut Client,
                    topic_c.as_ptr(),
                    Some(hold_cb),
                    hold_addr as *mut libc::c_void,
                )
            });

            let deadline = Instant::now() + Duration::from_secs(3);
            while !hold.entered.load(SeqCst) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(hold.entered.load(SeqCst), "enumeration callback did not start");

            assert!(!lnr_delete_client(c), "delete must be refused while a call is in flight");
            assert_eq!(lnr_last_error_code(c), ErrorCode::Busy as i32);
            assert!(lnr_is_running(c), "refused delete leaves the client registered and running");

            assert!(
                !lnr_set_status_cb(c, Some(noop_status), std::ptr::null_mut()),
                "set_status_cb must be refused while a call is in flight"
            );
            assert_eq!(lnr_last_error_code(c), ErrorCode::Busy as i32);

            hold.release.store(true, SeqCst);
            assert!(list_thread.join().unwrap(), "the enumeration call itself completes");
            assert!(lnr_set_status_cb(c, Some(noop_status), std::ptr::null_mut()));
            assert!(lnr_delete_client(c), "delete succeeds once the call has returned");
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ffi_delete_client_and_set_status_cb_are_refused_inside_callbacks() {
        use crate::error::ErrorCode;
        use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering::SeqCst};
        use std::time::{Duration, Instant};

        /// Records what the two forbidden calls returned when made from inside a callback.
        /// No assertions inside callbacks: a panic in an `extern "C"` function aborts the process.
        struct Probe {
            handle: *mut Client,
            delete_res: AtomicI32,
            set_cb_res: AtomicI32,
            last_err: AtomicI32,
            calls: AtomicUsize,
        }

        impl Probe {
            fn new(handle: *mut Client) -> Self {
                Self {
                    handle,
                    delete_res: AtomicI32::new(-1),
                    set_cb_res: AtomicI32::new(-1),
                    last_err: AtomicI32::new(0),
                    calls: AtomicUsize::new(0),
                }
            }

            /// Both calls, made from inside a user callback.
            unsafe fn run(&self) {
                self.calls.fetch_add(1, SeqCst);
                self.delete_res
                    .store(lnr_delete_client(self.handle) as i32, SeqCst);
                self.last_err
                    .store(lnr_last_error_code(self.handle), SeqCst);
                self.set_cb_res
                    .store(lnr_set_status_cb(self.handle, None, std::ptr::null_mut()) as i32, SeqCst);
            }

            fn assert_refused(&self) {
                assert!(self.calls.load(SeqCst) >= 1, "callback did not run");
                assert_eq!(self.delete_res.load(SeqCst), 0, "lnr_delete_client must be refused");
                assert_eq!(self.set_cb_res.load(SeqCst), 0, "lnr_set_status_cb must be refused");
                assert_eq!(self.last_err.load(SeqCst), ErrorCode::InvalidArg as i32);
            }
        }

        extern "C" fn noop_recv(
            _: *const i8,
            _: *const i8,
            _: *const u8,
            _: usize,
            _: *mut libc::c_void,
        ) {
        }
        extern "C" fn probe_list(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
            let probe = unsafe { &*(ud as *const Probe) };
            unsafe { probe.run() };
        }
        extern "C" fn probe_recv(
            _: *const i8,
            _: *const i8,
            _: *const u8,
            _: usize,
            ud: *mut libc::c_void,
        ) {
            let probe = unsafe { &*(ud as *const Probe) };
            unsafe { probe.run() };
        }
        extern "C" fn probe_status(
            _: i32,
            _: *const i8,
            _: *const i8,
            _: *const i8,
            ud: *mut libc::c_void,
        ) {
            let probe = unsafe { &*(ud as *const Probe) };
            unsafe { probe.run() };
        }

        fn wait_calls(probe: &Probe) {
            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline && probe.calls.load(SeqCst) == 0 {
                std::thread::sleep(Duration::from_millis(10));
            }
            probe.assert_refused();
        }

        let db_path = std::env::temp_dir().join(format!(
            "liner_ffi_refused_in_cb_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
        let host_c = CString::new("127.0.0.1:0").unwrap();

        // A) Enumeration callback of lnr_list_addresses.
        unsafe {
            let n1 = CString::new("refuse_list").unwrap();
            let t1 = CString::new("refuse_list_t").unwrap();
            let c1 = lnr_new_client_sqlite(
                n1.as_ptr(),
                t1.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            assert!(!c1.is_null());
            assert!(lnr_run(c1, Some(noop_recv), std::ptr::null_mut()));

            let probe = Probe::new(c1);
            let ud = (&probe as *const Probe) as *mut libc::c_void;
            assert!(lnr_list_addresses(c1, t1.as_ptr(), Some(probe_list), ud));
            probe.assert_refused();
            assert!(lnr_is_running(c1), "refused delete must leave the client running");
            assert!(lnr_delete_client(c1), "outside a callback delete works");
        }

        // B) receive_cb on the listener's receive thread.
        unsafe {
            let nl = CString::new("refuse_rx_lis").unwrap();
            let tl = CString::new("refuse_rx_t").unwrap();
            let ns = CString::new("refuse_rx_snd").unwrap();
            let ts = CString::new("refuse_rx_snd_t").unwrap();
            let lis = lnr_new_client_sqlite(
                nl.as_ptr(),
                tl.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            let snd = lnr_new_client_sqlite(
                ns.as_ptr(),
                ts.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            assert!(!lis.is_null() && !snd.is_null());

            let probe = Probe::new(lis);
            let ud = (&probe as *const Probe) as *mut libc::c_void;
            assert!(lnr_run(lis, Some(probe_recv), ud));
            assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

            let payload = b"refuse-me";
            assert!(lnr_send_to(
                snd,
                tl.as_ptr(),
                payload.as_ptr(),
                payload.len(),
                false
            ));
            wait_calls(&probe);
            assert!(lnr_is_running(lis), "refused delete must leave the client running");
            assert!(lnr_delete_client(lis));
            assert!(lnr_delete_client(snd));
        }

        // C) status_cb on the sender's background thread.
        unsafe {
            let nl = CString::new("refuse_st_lis").unwrap();
            let tl = CString::new("refuse_st_t").unwrap();
            let ns = CString::new("refuse_st_snd").unwrap();
            let ts = CString::new("refuse_st_snd_t").unwrap();
            let lis = lnr_new_client_sqlite(
                nl.as_ptr(),
                tl.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            let snd = lnr_new_client_sqlite(
                ns.as_ptr(),
                ts.as_ptr(),
                host_c.as_ptr(),
                db_c.as_ptr(),
            );
            assert!(!lis.is_null() && !snd.is_null());

            let probe = Probe::new(snd);
            let ud = (&probe as *const Probe) as *mut libc::c_void;
            assert!(lnr_set_status_cb(snd, Some(probe_status), ud));
            assert!(lnr_run(lis, Some(noop_recv), std::ptr::null_mut()));
            assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

            let payload = b"trigger-status";
            assert!(lnr_send_to(
                snd,
                tl.as_ptr(),
                payload.as_ptr(),
                payload.len(),
                false
            ));
            assert!(lnr_stop(lis));
            wait_calls(&probe);
            assert!(lnr_is_running(snd), "refused delete must leave the client running");
            assert!(lnr_delete_client(snd));
            assert!(lnr_delete_client(lis));
        }

        // D) Log callback, on the thread that emits the line.
        {
            /// Restores stderr-only logging when the block ends.
            struct Unhook;
            impl Drop for Unhook {
                fn drop(&mut self) {
                    unsafe { lnr_set_log_cb(None, std::ptr::null_mut()) };
                }
            }
            extern "C" fn probe_log(msg: *const i8, ud: *mut libc::c_void) {
                // Only the line this case emits: `Probe::run` reports its own refusals to the hook.
                let is_probe =
                    unsafe { std::ffi::CStr::from_ptr(msg) }.to_bytes().ends_with(b"log-probe");
                if is_probe {
                    let probe = unsafe { &*(ud as *const Probe) };
                    unsafe { probe.run() };
                }
            }
            let _hook_lock = crate::log::test_log_hook_lock();
            let _unhook = Unhook;
            unsafe {
                let n = CString::new("refuse_log").unwrap();
                let t = CString::new("refuse_log_t").unwrap();
                let c = lnr_new_client_sqlite(
                    n.as_ptr(),
                    t.as_ptr(),
                    host_c.as_ptr(),
                    db_c.as_ptr(),
                );
                assert!(!c.is_null());
                assert!(lnr_run(c, Some(noop_recv), std::ptr::null_mut()));
                let probe = Probe::new(c);
                let ud = (&probe as *const Probe) as *mut libc::c_void;
                assert!(lnr_set_log_cb(Some(probe_log), ud));
                crate::log::emit_error_line("log-probe");
                probe.assert_refused();
                assert!(lnr_is_running(c), "refused delete must leave the client running");
                assert!(lnr_delete_client(c), "outside a callback delete works");
            }
        }

        let _ = std::fs::remove_file(&db_path);
    }

    /// The Rust wrapper inside its own `receive` callback: the library refuses both the status
    /// callback change and the delete behind `Drop`, so the callbacks must stay alive.
    #[cfg(feature = "sqlite")]
    #[test]
    // The slot crosses threads only inside `SharedLiner`, whose unsafe impls are explained below.
    #[allow(clippy::arc_with_non_send_sync)]
    fn liner_wrapper_inside_own_callback_keeps_status_cb_and_leaks_callbacks() {
        use std::sync::atomic::Ordering::SeqCst;
        use std::sync::atomic::{AtomicI32, AtomicUsize};
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        /// Sets the flag when the closure that owns it is dropped.
        #[derive(Clone)]
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, SeqCst);
            }
        }

        /// `Liner` holds a raw pointer and is not `Send`; the client behind it is, and the
        /// receive callback runs on the listener thread.
        struct SharedLiner(Arc<Mutex<Option<Liner>>>);
        unsafe impl Send for SharedLiner {}
        unsafe impl Sync for SharedLiner {}
        impl SharedLiner {
            /// Reached through a method so the closure captures the wrapper, not its field.
            fn with<R>(&self, f: impl FnOnce(&mut Option<Liner>) -> R) -> R {
                let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
                f(&mut guard)
            }
        }

        let db_path = std::env::temp_dir().join(format!(
            "liner_wrapper_own_callback_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db = db_path.to_str().unwrap();
        let host = "127.0.0.1:0";

        let slot = Arc::new(Mutex::new(None));
        let recv_dropped = DropFlag(Arc::new(AtomicBool::new(false)));
        let status_dropped = DropFlag(Arc::new(AtomicBool::new(false)));
        let set_result = Arc::new(AtomicI32::new(-1));
        let handle_out = Arc::new(AtomicUsize::new(0));
        let called = Arc::new(AtomicBool::new(false));

        let mut lis = Liner::new_sqlite("wrap_lis", "wrap_t", host, db);
        {
            let flag = status_dropped.clone();
            assert!(lis.set_status_callback(Some(Box::new(
                move |_: i32, _: &str, _: &str, _: &str| {
                    let _ = &flag;
                },
            ))));
        }
        {
            let shared = SharedLiner(Arc::clone(&slot));
            let flag = recv_dropped.clone();
            let set_result = Arc::clone(&set_result);
            let handle_out = Arc::clone(&handle_out);
            let called = Arc::clone(&called);
            assert!(lis.run(Box::new(move |_: &str, _: &str, _: &[u8]| {
                let _ = &flag;
                called.store(true, SeqCst);
                // Both are refused by the library inside the receive callback: the change leaves
                // the status callback in place, and dropping the wrapper must not free the
                // callbacks the still registered client points at.
                let taken = shared.with(|slot| {
                    let liner = slot.as_mut().expect("the wrapper must be in the slot");
                    handle_out.store(liner.hclient as usize, SeqCst);
                    set_result.store(liner.set_status_callback(None) as i32, SeqCst);
                    slot.take()
                });
                drop(taken);
            })));
        }
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(lis);

        let mut snd = Liner::new_sqlite("wrap_snd", "wrap_snd_t", host, db);
        assert!(snd.run(Box::new(|_: &str, _: &str, _: &[u8]| {})));
        assert!(snd.send_to("wrap_t", b"own-callback", false));

        let deadline = Instant::now() + Duration::from_secs(5);
        while !called.load(SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(called.load(SeqCst), "receive callback did not run");

        let handle = handle_out.load(SeqCst) as *mut Client;
        assert!(!handle.is_null());
        // The refused drop stops the client from inside the callback: wait for that to finish.
        let deadline = Instant::now() + Duration::from_secs(5);
        while unsafe { lnr_is_running(handle) } && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(set_result.load(SeqCst), 0, "set_status_callback must be refused inside a callback");
        assert!(
            !recv_dropped.0.load(SeqCst) && !status_dropped.0.load(SeqCst),
            "callbacks must outlive the refused drop"
        );
        // `called` is set before the callback returns: until it has returned, the call is still
        // in flight and the library answers `LNR_ERR_BUSY` (11). Retry until the callback is over.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut deleted = false;
        while !(deleted) && Instant::now() < deadline {
            unsafe {
                assert!(!lnr_is_running(handle), "the refused drop must leave the client stopped");
                deleted = lnr_delete_client(handle);
            }
            if !deleted {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(deleted, "outside a callback delete works");
        // The refused drop keeps the callbacks alive for the still registered client; they belong
        // to the wrapper, not to the handle, so the later delete does not free them either.
        assert!(
            !recv_dropped.0.load(SeqCst) && !status_dropped.0.load(SeqCst),
            "the leaked callbacks stay alive after the delete"
        );
        drop(snd);
        let _ = std::fs::remove_file(&db_path);
    }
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

#[macro_export]
macro_rules! print_error {
    ($arg:expr) => {{
        let line = format!("Error {}:{}: {}", file!(), line!(), $arg);
        $crate::log::emit_error_line(&line);
    }}
}

// The debug version
#[cfg(feature = "liner_debug")]
#[macro_export]
macro_rules! print_debug {
    ($arg:expr) => {
        println!("Debug {}:{}: {}", file!(), line!(), $arg)
    };
    ($fmt:expr, $( $args:expr ),+ $(,)?) => {
        println!("Debug {}:{}: {}", file!(), line!(), format!($fmt, $( $args ),+))
    };
}

// Non-debug version
#[cfg(not(feature = "liner_debug"))]
#[macro_export]
macro_rules! print_debug {
    ($( $args:expr ),*) => {}
}