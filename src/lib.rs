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
pub use store::{open_store, open_store_mutex, ReceiverSeedEntry, Store, StoreBackend};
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
mod message;
mod mempool;
mod bytestream;
mod listener;
mod sender;
mod settings;
mod common;

use std::collections::HashMap;
use std::ffi::CStr;
use std::ffi::CString;
use std::sync::{Arc, Mutex, OnceLock};

type UCback = Box<dyn FnMut(&str, &str, &[u8])>;
type StatusUCback = Box<dyn FnMut(i32, &str, &str, &str)>;

fn live_clients() -> &'static Mutex<HashMap<usize, Arc<client::ClientRepr>>> {
    static LIVE_CLIENTS: OnceLock<Mutex<HashMap<usize, Arc<client::ClientRepr>>>> = OnceLock::new();
    LIVE_CLIENTS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn register_live_client(c: Client) -> *mut Client {
    let arc = c.into_arc();
    let ptr = Arc::as_ptr(&arc) as *mut Client;
    let mut live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    live.insert(ptr as usize, arc);
    ptr
}

fn get_live_client(ptr: *mut Client) -> Option<Arc<client::ClientRepr>> {
    if ptr.is_null() {
        print_error!("client was not created");
        return None;
    }
    let live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    live.get(&(ptr as usize)).cloned()
}

fn take_live_client(ptr: *mut Client) -> Option<Arc<client::ClientRepr>> {
    if ptr.is_null() {
        return None;
    }
    let mut live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    live.remove(&(ptr as usize))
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
    /// Use empty `receivers_json` (`""` / `[]`) when sharing one DB file so the catalog and
    /// `conn_sender` come from the store; with isolated empty files, pass JSON per `docs/using-sqlite.md`.
    #[cfg(feature = "sqlite")]
    pub fn new_sqlite(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        sqlite_path: &str,
        receivers_json: &str,
    ) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let path = cstring_or_empty(sqlite_path);
            let localhost = cstring_or_empty(localhost);
            let topic_c = cstring_or_empty(topic);
            let recv = cstring_or_empty(receivers_json);
            let hclient = lnr_new_client_sqlite(
                unique.as_ptr(),
                topic_c.as_ptr(),
                localhost.as_ptr(),
                path.as_ptr(),
                recv.as_ptr(),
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
    pub fn set_status_callback(&mut self, cb: Option<Box<dyn FnMut(i32, &str, &str, &str)>>) {
        unsafe {
            if cb.is_some() {
                {
                    let mut guard = self.callbacks.status.lock().unwrap_or_else(|e| e.into_inner());
                    *guard = cb;
                }
                let ud = (&*self.callbacks as *const LinerCallbacks) as *mut libc::c_void;
                lnr_set_status_cb(self.hclient, Some(status_cb_), ud);
            } else {
                lnr_set_status_cb(self.hclient, None, std::ptr::null_mut());
                let mut guard = self.callbacks.status.lock().unwrap_or_else(|e| e.into_inner());
                *guard = None;
            }
        }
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
    fn drop(&mut self) {
        unsafe {
            lnr_delete_client(self.hclient);
        }
    }
}

#[cfg(any(feature = "redis", feature = "sqlite"))]
unsafe fn new_client_inner(
    unique_name: *const i8,
    topic: *const i8,
    localhost: *const i8,
    store_path: *const i8,
    receivers_json: *const i8,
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
    let receivers_ref: &str = if sqlite {
        if receivers_json.is_null() {
            ""
        } else {
            match CStr::from_ptr(receivers_json).to_str() {
                Ok(s) => s,
                Err(_) => {
                    print_error!("receivers_json invalid UTF-8");
                    return std::ptr::null_mut();
                }
            }
        }
    } else {
        ""
    };

    let client_opt = if sqlite {
        #[cfg(feature = "sqlite")]
        {
            Client::new_sqlite(unique_name, topic, localhost, store_path, receivers_ref)
        }
        #[cfg(not(feature = "sqlite"))]
        {
            let _ = receivers_ref;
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
        new_client_inner(unique_name, topic, localhost, redis_url, std::ptr::null(), false)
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
    receivers_json: *const i8,
) -> *mut Client {
    ffi_catch("lnr_new_client_sqlite", std::ptr::null_mut(), || {
        new_client_inner(unique_name, topic, localhost, sqlite_path, receivers_json, true)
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
                std::ptr::null(),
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

        let mut rx = Liner::new_sqlite("rx_idemp_c", "rx_idemp_t", "127.0.0.1:0", db_str, "");
        assert!(rx.run(Box::new(move |_to, _from, _data| {
            f_clone.fetch_add(1, Ordering::SeqCst);
        })));
        assert!(rx.is_running());
        // Second run() while running must return true and keep the first callback.
        assert!(rx.run(Box::new(move |_to, _from, _data| {
            s_clone.fetch_add(1, Ordering::SeqCst);
        })));
        assert!(rx.subscribe("idemp_topic"));

        let mut tx = Liner::new_sqlite("tx_idemp_c", "tx_idemp_t", "127.0.0.1:0", db_str, "");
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
                empty.as_ptr(),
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

        assert!(Client::new_sqlite("", "topic", "127.0.0.1:0", ":memory:", "").is_none());
        assert!(Client::new_sqlite("name", "", "127.0.0.1:0", ":memory:", "").is_none());
        assert!(Client::new_sqlite("name", "topic", "", ":memory:", "").is_none());
        assert!(Client::new_sqlite("name", "topic", "127.0.0.1:0", "", "").is_none());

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
                std::ptr::null(),
            );
            assert!(!c.is_null());
            assert!(!lnr_run(c, None, std::ptr::null_mut()));
            assert_eq!(lnr_last_error_code(c), crate::error::ErrorCode::InvalidArg as i32);
            lnr_delete_client(c);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ffi_reentrant_delete_client_from_callbacks_is_safe() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let db_path = std::env::temp_dir().join(format!(
            "liner_ffi_reentrant_delete_{}_{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
        let host_c = CString::new("127.0.0.1:0").unwrap();
        let recv_json = std::ptr::null();

        // A) Re-entrant lnr_delete_client from lnr_list_addresses callback.
        unsafe {
            let n1 = CString::new("reent_list_1").unwrap();
            let t1 = CString::new("reent_list_t").unwrap();
            let c1 = lnr_new_client_sqlite(n1.as_ptr(), t1.as_ptr(), host_c.as_ptr(), db_c.as_ptr(), recv_json);
            assert!(!c1.is_null());

            extern "C" fn noop_recv(_: *const i8, _: *const i8, _: *const u8, _: usize, _: *mut libc::c_void) {}
            assert!(lnr_run(c1, Some(noop_recv), std::ptr::null_mut()));

            struct ListCtx {
                handle: *mut Client,
                deleted: AtomicBool,
            }
            extern "C" fn list_cb(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
                let ctx = unsafe { &*(ud as *const ListCtx) };
                if !ctx.deleted.swap(true, Ordering::SeqCst) {
                    assert!(unsafe { lnr_delete_client(ctx.handle) });
                }
            }
            let ctx = ListCtx { handle: c1, deleted: AtomicBool::new(false) };
            assert!(lnr_list_addresses(
                c1,
                t1.as_ptr(),
                Some(list_cb),
                (&ctx as *const ListCtx) as *mut libc::c_void,
            ));
            assert!(ctx.deleted.load(Ordering::SeqCst));
            assert!(!lnr_is_running(c1));
            assert!(!lnr_delete_client(c1));
        }

        // B) Re-entrant lnr_delete_client from receive_cb.
        unsafe {
            let nl = CString::new("reent_rx_lis").unwrap();
            let tl = CString::new("reent_rx_t").unwrap();
            let ns = CString::new("reent_rx_snd").unwrap();
            let ts = CString::new("reent_rx_snd_t").unwrap();
            let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr(), recv_json);
            let snd = lnr_new_client_sqlite(ns.as_ptr(), ts.as_ptr(), host_c.as_ptr(), db_c.as_ptr(), recv_json);
            assert!(!lis.is_null() && !snd.is_null());

            struct RecvCtx {
                handle: *mut Client,
                calls: AtomicUsize,
                deleted: AtomicBool,
            }
            extern "C" fn del_on_recv(_: *const i8, _: *const i8, _: *const u8, _: usize, ud: *mut libc::c_void) {
                let ctx = unsafe { &*(ud as *const RecvCtx) };
                ctx.calls.fetch_add(1, Ordering::SeqCst);
                if !ctx.deleted.swap(true, Ordering::SeqCst) {
                    assert!(unsafe { lnr_delete_client(ctx.handle) });
                }
            }
            extern "C" fn noop_recv(_: *const i8, _: *const i8, _: *const u8, _: usize, _: *mut libc::c_void) {}

            let rctx = RecvCtx {
                handle: lis,
                calls: AtomicUsize::new(0),
                deleted: AtomicBool::new(false),
            };
            assert!(lnr_run(lis, Some(del_on_recv), (&rctx as *const RecvCtx) as *mut libc::c_void));
            assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

            let payload = b"hello-reentrant";
            assert!(lnr_send_to(snd, tl.as_ptr(), payload.as_ptr(), payload.len(), false));

            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline && !rctx.deleted.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(rctx.deleted.load(Ordering::SeqCst));
            assert!(!lnr_is_running(lis));
            assert!(!lnr_delete_client(lis));
            assert!(lnr_delete_client(snd));
        }

        // C) Re-entrant lnr_delete_client from status_cb.
        unsafe {
            let nl = CString::new("reent_st_lis").unwrap();
            let tl = CString::new("reent_st_t").unwrap();
            let ns = CString::new("reent_st_snd").unwrap();
            let ts = CString::new("reent_st_snd_t").unwrap();
            let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr(), recv_json);
            let snd = lnr_new_client_sqlite(ns.as_ptr(), ts.as_ptr(), host_c.as_ptr(), db_c.as_ptr(), recv_json);
            assert!(!lis.is_null() && !snd.is_null());

            struct StatusCtx {
                handle: *mut Client,
                deleted: AtomicBool,
            }
            extern "C" fn del_on_status(_: i32, _: *const i8, _: *const i8, _: *const i8, ud: *mut libc::c_void) {
                let ctx = unsafe { &*(ud as *const StatusCtx) };
                if !ctx.deleted.swap(true, Ordering::SeqCst) {
                    assert!(unsafe { lnr_delete_client(ctx.handle) });
                }
            }
            extern "C" fn noop_recv(_: *const i8, _: *const i8, _: *const u8, _: usize, _: *mut libc::c_void) {}

            let sctx = StatusCtx { handle: snd, deleted: AtomicBool::new(false) };
            assert!(lnr_set_status_cb(snd, Some(del_on_status), (&sctx as *const StatusCtx) as *mut libc::c_void));
            assert!(lnr_run(lis, Some(noop_recv), std::ptr::null_mut()));
            assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

            let payload = b"trigger-status";
            assert!(lnr_send_to(snd, tl.as_ptr(), payload.as_ptr(), payload.len(), false));
            std::thread::sleep(Duration::from_millis(50));
            assert!(lnr_stop(lis));

            let deadline = Instant::now() + Duration::from_secs(3);
            while Instant::now() < deadline && !sctx.deleted.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(sctx.deleted.load(Ordering::SeqCst));
            assert!(!lnr_is_running(snd));
            assert!(!lnr_delete_client(snd));
            assert!(lnr_delete_client(lis));
        }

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
        let Some(arc) = take_live_client(client) else {
            print_error!("client already deleted or unknown");
            return false;
        };
        let _ = arc.stop();
        drop(arc);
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