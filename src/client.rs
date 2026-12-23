use crate::store::Store;
use crate::{UCbackIntern, UData};
use crate::error::ErrorCode;
use crate::listener::Listener;
use crate::message;
use crate::sender::{EnqueueResult, Sender};
use crate::print_error;
use crate::settings::INTERNAL_CHANNEL_TOPIC;
use crate::status::{
    StatusCbackIntern, StatusEmitter, StatusMsg, LNR_PEER_CONNECTED, LNR_PEER_DISCONNECTED,
    LNR_PEER_SUBSCRIBED, LNR_PEER_UNSUBSCRIBED, LNR_SENDER_BUSY,
};

use std::net::{SocketAddr, ToSocketAddrs};
use std::ffi::CStr;
use mio::net::TcpListener;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::collections::{HashMap, HashSet};

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);
static LIVE_CLIENTS: OnceLock<Mutex<HashSet<u64>>> = OnceLock::new();

fn live_clients() -> &'static Mutex<HashSet<u64>> {
    LIVE_CLIENTS.get_or_init(|| Mutex::new(HashSet::new()))
}

const TLS_LAST_ERROR_CAP: usize = 64;

thread_local! {
    static TLS_LAST_ERROR: std::cell::RefCell<HashMap<u64, (ErrorCode, String)>> =
        std::cell::RefCell::new(HashMap::new());
}

fn tls_set_last_error(client_id: u64, code: ErrorCode, msg: &str) {
    TLS_LAST_ERROR.with(|cell| {
        let mut map = cell.borrow_mut();
        if !map.contains_key(&client_id) && map.len() >= TLS_LAST_ERROR_CAP {
            let live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
            map.retain(|id, _| live.contains(id));
        }
        match map.get_mut(&client_id) {
            Some(entry) => {
                entry.0 = code;
                entry.1.clear();
                entry.1.push_str(msg);
            }
            None => {
                map.insert(client_id, (code, msg.to_string()));
            }
        }
    });
}

fn tls_get_last_error_code(client_id: u64) -> Option<ErrorCode> {
    TLS_LAST_ERROR.with(|cell| cell.borrow().get(&client_id).map(|(code, _)| *code))
}

fn tls_get_last_error_msg(client_id: u64) -> Option<String> {
    TLS_LAST_ERROR.with(|cell| cell.borrow().get(&client_id).map(|(_, msg)| msg.clone()))
}

fn tls_remove_last_error(client_id: u64) {
    TLS_LAST_ERROR.with(|cell| {
        cell.borrow_mut().remove(&client_id);
    });
}

struct ClientState {
    client_id: u64,
    /// Optional address published to the store catalog (see [`Client::set_advertise_addr`]).
    advertise: Option<String>,
    listener: Option<Listener>,
    sender: Option<Sender>,
    last_send_index: HashMap<String, usize>,
    is_run: bool,
    /// True while `stop()` or `run()`-rollback is joining background workers outside `state`.
    stopping: bool,
    /// ThreadIds of active background workers (`stream_thread`, `receive_thread`, `wdelay_thread`).
    worker_threads: Vec<std::thread::ThreadId>,
    address_topic: HashMap<String, Vec<String>>,
    /// Per topic: listeners dropped from `address_topic` by a failed connect while other
    /// listeners of the topic stayed ([`apply_failed_routes`]). `send_all` still queues their
    /// copy: a failed connect does not unsubscribe the peer.
    lost_routes: HashMap<String, Vec<String>>,
    /// Peers known by address only (isolated stores), greeted with a hello at `run()`.
    bootstrap_addrs: Vec<String>,
    /// Topics this client has sent to, subscribed to, or explicitly refreshed (status filter).
    related_topics: HashSet<String>,
    subscriptions: HashMap<i32, String>,
    /// Actual `SocketAddr` after `run` binds `localhost` (e.g. when port is `0`). Kept after `stop`.
    bound_listen_addr: Option<String>,
    /// Address written to the store while registered; cleared on `stop`.
    published_addr: Option<String>,
}

impl ClientState {
    fn workers_alive(&self) -> bool {
        self.listener.as_ref().is_some_and(|l| l.is_alive())
            && self.sender.as_ref().is_some_and(|s| s.is_alive())
    }

    fn is_running(&self) -> bool {
        self.is_run && self.workers_alive()
    }
}

/// Heap-stable state. `Client` is a thin `Box` wrapper so moving the handle
/// after `run` does not invalidate references held by background threads or FFI.
/// All mutable fields live behind interior mutability (`Mutex`) so FFI and
/// background threads only ever form shared `&ClientRepr` references.
#[doc(hidden)]
pub struct ClientRepr {
    client_id: u64,
    unique_name: String,
    source_topic: String,
    /// TCP bind string from the constructor (not overwritten by advertise / ephemeral port).
    localhost: String,
    db: Arc<Mutex<dyn Store>>,
    state: Mutex<ClientState>,
    lifecycle_cvar: Condvar,
    /// Lock-independent liveness snapshot updated only at `run()` / `stop()` boundaries
    /// (never held across store I/O or worker join), so `is_running()` never blocks on slow store calls.
    liveness: Mutex<Option<(Arc<std::sync::atomic::AtomicBool>, Arc<std::sync::atomic::AtomicBool>)>>,
    receive_cb: Mutex<(Option<UCbackIntern>, UData)>,
    status_emitter: StatusEmitter,
    /// FFI calls currently in flight on this handle; `lnr_delete_client` refuses while non-zero.
    active_calls: AtomicUsize,
}

struct StopFinishGuard<'a> {
    client: &'a ClientRepr,
    clear_caches: bool,
}

impl Drop for StopFinishGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.client.lock_state();
        if self.clear_caches {
            state.address_topic.clear();
            state.lost_routes.clear();
            state.last_send_index.clear();
            self.client
                .db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_topic_cache(None);
        }
        state.worker_threads.clear();
        state.stopping = false;
        self.client.lifecycle_cvar.notify_all();
    }
}

/// Public client handle. A thin owner of a heap-allocated `ClientRepr`, which keeps
/// a stable address for background threads and FFI; moving this handle does not
/// move that state.
pub struct Client {
    inner: Box<ClientRepr>,
}

impl Client {
    /// Hands the handle to FFI: the returned pointer owns this `Client`.
    pub(crate) fn into_raw(self) -> *mut Client {
        Box::into_raw(Box::new(self))
    }

    /// Takes the ownership back from a handle.
    ///
    /// # Safety
    /// `ptr` must come from [`Self::into_raw`], and the `Client` behind it must not be freed
    /// or taken a second time before the returned box is dropped.
    pub(crate) unsafe fn from_raw(ptr: *mut Client) -> Box<Client> {
        // SAFETY: the caller guarantees `ptr` is a live, not yet taken handle.
        unsafe { Box::from_raw(ptr) }
    }

    /// Borrows the heap-stable [`ClientRepr`] behind a handle.
    ///
    /// # Safety
    /// `ptr` must come from [`Self::into_raw`], and the `Client` behind it must stay alive
    /// and be left untouched by `from_raw` for the lifetime `'a`.
    pub(crate) unsafe fn repr<'a>(ptr: *const Client) -> &'a ClientRepr {
        // SAFETY: the caller guarantees the pointee is alive; only a shared reference is formed.
        unsafe { &*ptr }
    }
}

impl std::ops::Deref for Client {
    type Target = ClientRepr;
    fn deref(&self) -> &ClientRepr {
        &self.inner
    }
}

fn client_fields(
    unique_name: String,
    source_topic: String,
    localhost: String,
    db: Arc<Mutex<dyn Store>>,
) -> Client {
    let client_id = NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed);
    live_clients()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(client_id);
    Client {
        inner: Box::new(ClientRepr {
            client_id,
            unique_name,
            source_topic,
            localhost,
            db,
            state: Mutex::new(ClientState {
                client_id,
                advertise: None,
                listener: None,
                sender: None,
                last_send_index: HashMap::new(),
                is_run: false,
                stopping: false,
                worker_threads: Vec::new(),
                address_topic: HashMap::new(),
                lost_routes: HashMap::new(),
                bootstrap_addrs: Vec::new(),
                related_topics: HashSet::new(),
                subscriptions: HashMap::new(),
                bound_listen_addr: None,
                published_addr: None,
            }),
            lifecycle_cvar: Condvar::new(),
            liveness: Mutex::new(None),
            receive_cb: Mutex::new((None, UData::null())),
            status_emitter: StatusEmitter::new(),
            active_calls: AtomicUsize::new(0),
        }),
    }
}

fn set_ok(client_id: u64) {
    tls_set_last_error(client_id, ErrorCode::Ok, "");
}

fn set_fail(client_id: u64, code: ErrorCode, msg: &str) -> bool {
    tls_set_last_error(client_id, code, msg);
    print_error!(msg);
    false
}

macro_rules! client_ok {
    ($self:expr) => {
        set_ok($self.client_id)
    };
}

macro_rules! client_fail {
    ($self:expr, $code:expr, $msg:expr $(,)?) => {
        set_fail($self.client_id, $code, $msg)
    };
}

impl Client {
    #[cfg(feature = "redis")]
    pub fn new_redis(unique_name: &str, topic: &str, localhost: &str, redis_url: &str) -> Option<Client> {
        if unique_name.is_empty() || topic.is_empty() || localhost.is_empty() || redis_url.is_empty() {
            print_error!("Client::new_redis: empty argument");
            return None;
        }
        let store_backend = crate::store::StoreBackend::Redis {
            url: redis_url.to_string(),
        };
        let db = crate::store::open_store_mutex(unique_name, store_backend).ok()?;
        {
            let mut db = db.lock().ok()?;
            db.set_source_topic(topic);
            db.set_source_localhost(localhost);
        }
        Some(client_fields(
            unique_name.to_string(),
            topic.to_string(),
            localhost.to_string(),
            db,
        ))
    }

    #[cfg(feature = "sqlite")]
    pub fn new_sqlite(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        sqlite_path: &str,
    ) -> Option<Client> {
        if unique_name.is_empty() || topic.is_empty() || localhost.is_empty() || sqlite_path.is_empty() {
            print_error!("Client::new_sqlite: empty argument");
            return None;
        }
        let store_backend = crate::store::StoreBackend::Sqlite {
            path: sqlite_path.to_string(),
        };
        let db = crate::store::open_store_mutex(unique_name, store_backend).ok()?;
        {
            let mut db = db.lock().ok()?;
            db.set_source_topic(topic);
            db.set_source_localhost(localhost);
        }
        Some(client_fields(
            unique_name.to_string(),
            topic.to_string(),
            localhost.to_string(),
            db,
        ))
    }

    /// PostgreSQL-backed client (requires Cargo feature **`postgres`**).
    ///
    /// `postgres_url` is a libpq connection string (e.g. `postgresql://user:pass@127.0.0.1/liner`).
    /// Peers share one database; the catalog comes from the store (like Redis), not JSON seeding.
    #[cfg(feature = "postgres")]
    pub fn new_postgres(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        postgres_url: &str,
    ) -> Option<Client> {
        if unique_name.is_empty() || topic.is_empty() || localhost.is_empty() || postgres_url.is_empty() {
            print_error!("Client::new_postgres: empty argument");
            return None;
        }
        let store_backend = crate::store::StoreBackend::Postgres {
            url: postgres_url.to_string(),
        };
        let db = crate::store::open_store_mutex(unique_name, store_backend).ok()?;
        {
            let mut db = db.lock().ok()?;
            db.set_source_topic(topic);
            db.set_source_localhost(localhost);
        }
        Some(client_fields(
            unique_name.to_string(),
            topic.to_string(),
            localhost.to_string(),
            db,
        ))
    }

    #[cfg(feature = "redis")]
    pub fn new(unique_name: &str, topic: &str, localhost: &str, redis_path: &str) -> Option<Client> {
        Client::new_redis(unique_name, topic, localhost, redis_path)
    }
}

impl ClientRepr {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, ClientState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Wait until any in-flight `stop()` / `run()`-rollback finishes.
    /// Returns `(guard, true)` if the caller is one of the stopping worker threads
    /// (must not wait on `lifecycle_cvar` to avoid deadlocking with `join()`).
    fn lock_state_wait_stopping(&self) -> (std::sync::MutexGuard<'_, ClientState>, bool) {
        let mut guard = self.lock_state();
        let me = std::thread::current().id();
        while guard.stopping {
            if guard.worker_threads.contains(&me) {
                return (guard, true);
            }
            guard = self
                .lifecycle_cvar
                .wait(guard)
                .unwrap_or_else(|e| e.into_inner());
        }
        (guard, false)
    }

    pub fn last_error(&self) -> ErrorCode {
        tls_get_last_error_code(self.client_id).unwrap_or(ErrorCode::Ok)
    }

    /// Bare detail string for the last sync failure (empty when OK).
    pub fn last_error_message(&self) -> String {
        tls_get_last_error_msg(self.client_id).unwrap_or_default()
    }

    /// Record an internal error caught at the FFI boundary without re-logging.
    pub(crate) fn set_panic_error(&self, msg: &str) {
        tls_set_last_error(self.client_id, ErrorCode::Internal, msg);
    }

    /// Record an invalid-argument error at the C FFI boundary before entering `ClientRepr`.
    pub(crate) fn set_ffi_invalid_arg(&self, msg: &str) {
        tls_set_last_error(self.client_id, ErrorCode::InvalidArg, msg);
        print_error!(msg);
    }

    /// Records a `Busy` refusal at the C FFI boundary: a call on this handle is still in flight.
    /// Not logged: `Busy` is the caller's signal to retry and is reported through the return
    /// value and the last error — a retrying caller would get a log line per attempt.
    pub(crate) fn set_ffi_busy(&self, msg: &str) {
        tls_set_last_error(self.client_id, ErrorCode::Busy, msg);
    }

    /// Registers an FFI call in flight. Called with the live-client registry locked, so
    /// `lnr_delete_client` either sees this call or no longer finds the handle.
    pub(crate) fn enter_ffi_call(&self) {
        self.active_calls.fetch_add(1, Ordering::SeqCst);
    }

    /// Number of FFI calls in flight on this handle.
    pub(crate) fn in_flight_calls(&self) -> usize {
        self.active_calls.load(Ordering::SeqCst)
    }

    /// Unregisters a call registered by [`Self::enter_ffi_call`].
    pub(crate) fn leave_ffi_call(&self) {
        self.active_calls.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn unique_name(&self) -> &str {
        &self.unique_name
    }

    /// Source topic from the constructor (registration / self-topic).
    pub fn topic(&self) -> &str {
        &self.source_topic
    }

    /// Constructor TCP bind string (`localhost` argument). Not rewritten by ephemeral bind.
    pub fn bind_addr(&self) -> &str {
        &self.localhost
    }

    /// Configured advertise string, if any (`None` when cleared / never set).
    pub fn advertise_addr(&self) -> Option<String> {
        self.lock_state().advertise.clone()
    }

    /// After [`Client::run`], the resolved bind address if `localhost` used port `0`. Kept after [`Client::stop`].
    pub fn bound_listen_addr(&self) -> Option<String> {
        self.lock_state().bound_listen_addr.clone()
    }

    /// Catalog address while registered; `None` after [`Client::stop`] or before the first successful `run`.
    pub fn published_addr(&self) -> Option<String> {
        self.lock_state().published_addr.clone()
    }

    pub fn is_running(&self) -> bool {
        let guard = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
        guard.as_ref().is_some_and(|(l, s)| {
            l.load(std::sync::atomic::Ordering::Acquire)
                && s.load(std::sync::atomic::Ordering::Acquire)
        })
    }

    /// Address published to the store instead of the bind string. Call before [`Client::run`].
    /// `None` or empty clears advertise (publish bind / bound address again).
    pub fn set_advertise_addr(&self, addr: Option<&str>) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(state,
                ErrorCode::AlreadyRunning,
                "you can't set_advertise_addr from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(state,
                ErrorCode::AlreadyRunning,
                "you can't set_advertise_addr because client already is running",
            );
        }
        match addr {
            None => {
                state.advertise = None;
                client_ok!(state);
                true
            }
            Some(s) if s.is_empty() => {
                state.advertise = None;
                client_ok!(state);
                true
            }
            Some(s) => {
                if str_to_socket_addr(s).is_none() {
                    return client_fail!(state, 
                        ErrorCode::InvalidArg,
                        &format!("invalid advertise address: {}", s),
                    );
                }
                state.advertise = Some(s.to_string());
                client_ok!(state);
                true
            }
        }
    }

    /// Set or clear the status / background-error callback. Pass `None` to clear.
    pub fn set_status_cb(&self, cb: Option<StatusCbackIntern>, udata: UData) {
        self.status_emitter.set_callback(cb, udata);
    }

    pub fn run(&self, receive_cb: UCbackIntern, udata: UData) -> bool {
        let client_ptr = std::ptr::from_ref(self);
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(state,
                ErrorCode::AlreadyRunning,
                "you can't run client from a worker callback while stopping",
            );
        }
        if state.is_run {
            client_ok!(state);
            return true;
        }
        let sa = match str_to_socket_addr(&self.localhost) {
            Some(sa) => sa,
            None => {
                return client_fail!(state, 
                    ErrorCode::Bind,
                    &format!("invalid bind address: {}", self.localhost),
                );
            }
        };
        let tcp_listener = match TcpListener::bind(sa) {
            Ok(l) => l,
            Err(err) => {
                return client_fail!(state, ErrorCode::Bind, &format!("{}", err));
            }
        };
        let bound = tcp_listener.local_addr().ok().map(|a| a.to_string());
        state.bound_listen_addr = bound;

        let published = match compute_published_addr(
            state.advertise.as_deref(),
            state.bound_listen_addr.as_deref(),
            &self.localhost,
        ) {
            Ok(p) => p,
            Err(msg) => {
                return client_fail!(state, ErrorCode::InvalidArg, &msg);
            }
        };
        state.published_addr = Some(published.clone());

        // Register only after bind so port-0 peers never see `host:0`.
        let mut registered_extra: Vec<String> = Vec::new();
        {
            let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
            db.set_source_localhost(&published);
            if let Err(err) = db.regist_topic(&self.source_topic) {
                state.published_addr = None;
                return client_fail!(state, ErrorCode::Store, &format!("{}", err));
            }
            // The internal channel is subscribed before the listener starts: the listener takes
            // its topic table from `subscriptions`, and that table is what a hello-ack lists.
            // Subscribed after the start, it left a window in which a peer's hello was answered
            // without the channel; the peer then refused our internal events until it said hello
            // again, and missed subscribe and unsubscribe notices in between.
            if !subscribe_inner(
                INTERNAL_CHANNEL_TOPIC,
                &self.source_topic,
                &mut *db,
                false,
                &mut state.listener,
                &mut state.subscriptions,
            ) {
                rollback_run_catalog(&mut *db, &self.source_topic, &registered_extra, &mut state.subscriptions);
                state.published_addr = None;
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    "failed to subscribe to internal channel",
                );
            }
            for topic in state.subscriptions.values() {
                if let Err(err) = db.regist_topic(topic) {
                    rollback_run_catalog(&mut *db, &self.source_topic, &registered_extra, &mut state.subscriptions);
                    state.published_addr = None;
                    return client_fail!(state, ErrorCode::Store, &format!("{}", err));
                }
                registered_extra.push(topic.clone());
            }
        }
        // Peers configured with `add_peer_addr` (in any process) are kept in the store under
        // this client's `unique_name`: nothing is known about them until they answer a hello.
        // They are only registered here: hello goes to them on demand, when a send or a
        // refresh finds no known address for a topic (`Client::greet_unknown_topic`).
        // A failed read stops the start: without the list the client would run deaf to the
        // peers it was configured with.
        // The guard is dropped before the rollback: the branch below takes the lock again.
        let saved = {
            let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
            db.get_peer_addrs()
        };
        let mut peers = match saved {
            Ok(saved) => saved,
            Err(err) => {
                state.published_addr = None;
                rollback_run_catalog(
                    &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
                    &self.source_topic,
                    &registered_extra,
                    &mut state.subscriptions,
                );
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    &format!("cannot read the saved peer addresses: {}", err),
                );
            }
        };
        {
            let mut cb_guard = self.receive_cb.lock().unwrap_or_else(|e| e.into_inner());
            *cb_guard = (Some(receive_cb), udata);
        }
        let listener = match Listener::new(
            tcp_listener,
            self.db.clone(),
            &self.source_topic,
            &state.subscriptions,
            client_receive_wrapper,
            UData(client_ptr as *mut libc::c_void),
            self.status_emitter.clone(),
        ) {
            Ok(l) => l,
            Err(err) => {
                state.published_addr = None;
                rollback_run_catalog(
                    &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
                    &self.source_topic,
                    &registered_extra,
                    &mut state.subscriptions,
                );
                return client_fail!(state, ErrorCode::Startup, &err);
            }
        };
        let mut worker_ids = listener.worker_thread_ids();
        let sender = Sender::new(
            self.db.clone(),
            &self.source_topic,
            self.status_emitter.clone(),
        );
        worker_ids.extend(sender.worker_thread_ids());
        state.worker_threads = worker_ids;
        state.listener = Some(listener);
        state.sender = Some(sender);
        if let Some(sender) = state.sender.as_mut() {
            sender.load_prev_connects(&mut *self.db.lock().unwrap_or_else(|e| e.into_inner()));
        }
        for addr in state.bootstrap_addrs.drain(..) {
            if !peers.iter().any(|p| *p == addr) {
                peers.push(addr);
            }
        }
        if let Some(sender) = state.sender.as_mut() {
            for addr in peers {
                sender.add_pending_peer(&addr);
            }
        }
        state.is_run = true;
        if let (Some(l), Some(s)) = (state.listener.as_ref(), state.sender.as_ref()) {
            *self.liveness.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((l.alive_flag(), s.alive_flag()));
        }
        emit_internal_event(
            state.is_run,
            &self.unique_name,
            &self.source_topic,
            state.published_addr.as_deref(),
            &mut state.address_topic,
            &self.db,
            state.sender.as_mut().unwrap(),
            "client_connected",
            None,
        );

        client_ok!(state);
        true
    }

    /// Stop listener/sender threads and unregister from the store. Idempotent.
    /// Keeps [`Client::bound_listen_addr`]; clears [`Client::published_addr`].
    pub fn stop(&self) -> bool {
        let (listener, sender) = {
            let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
            let state = &mut *guard;
            if is_stopping_worker || !state.is_run {
                client_ok!(state);
                return true;
            }
            // Drop the catalog registrations: the subscribe topics, the source topic and the
            // internal channel. Do not call `remove_listener_routes_for_topic` or emit
            // "unsubscribed" here — crash/teardown must keep sender_listener so at-least-once
            // offline delivery still works; only explicit `unsubscribe` clears those routes.
            // The listener's topic table is left as it is until the listener is dropped:
            // hellos are answered until then, and an ack that lists none of the topics makes
            // the peer drop our routes with an error.
            {
                let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
                for topic in state.subscriptions.values() {
                    if topic.as_str() != INTERNAL_CHANNEL_TOPIC {
                        if let Err(err) = db.unregist_topic(topic) {
                            print_error!(&format!("{}", err));
                        }
                    }
                }
                // Unregister before announcing disconnect so peers refresh a catalog without us.
                if let Err(err) = db.unregist_topic(&self.source_topic) {
                    print_error!(&format!("{}", err));
                }
                if let Err(err) = db.unregist_topic(INTERNAL_CHANNEL_TOPIC) {
                    print_error!(&format!("{}", err));
                }
            }
            state.subscriptions.clear();
            if let Some(self_addr) = state.published_addr.as_deref() {
                if let Some(addrs) = state.address_topic.get_mut(INTERNAL_CHANNEL_TOPIC) {
                    addrs.retain(|a| a != self_addr);
                }
            }
            if let Some(sender) = state.sender.as_mut() {
                if sender.is_alive() {
                    emit_internal_event(
                        state.is_run,
                        &self.unique_name,
                        &self.source_topic,
                        state.published_addr.as_deref(),
                        &mut state.address_topic,
                        &self.db,
                        sender,
                        "client_disconnected",
                        None,
                    );
                }
            }
            state.is_run = false;
            state.stopping = true;
            *self.liveness.lock().unwrap_or_else(|e| e.into_inner()) = None;
            state.published_addr = None;
            client_ok!(state);
            (state.listener.take(), state.sender.take())
        };
        let _finish = StopFinishGuard {
            client: self,
            clear_caches: true,
        };
        // Join threads outside ClientRepr.state — receive path also takes that lock.
        drop(listener);
        drop(sender);
        true
    }

    pub fn send_to(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        // Hold state lock for route + ensure + enqueue so concurrent FFI calls stay serialized
        // (see docs/using-the-api.md). Store is still only locked briefly in ensure_send_route.
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(state, 
                ErrorCode::NotRunning,
                "you can't send_to because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(state, ErrorCode::SelfTopic, "you can't send on your own topic");
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg,
                "payload empty",
            );
        }
        if message::payload_exceeds_max_message_size(data.len()) {
            return client_fail!(state, ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    crate::settings::max_message_size()
                ),
            );
        }
        // Greet on demand: a peer added by address may have come up since the previous call.
        self.greet_unknown_topic(
            state.address_topic.get(topic).is_some_and(|a| !a.is_empty()),
            state.sender.as_mut(),
        );
        apply_failed_routes(&mut state.address_topic, &mut state.lost_routes, state.sender.as_mut());
        // Resolve routes first so round-robin can borrow the address without cloning.
        if state
            .address_topic
            .get(topic)
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            match resolve_send_addresses(
                topic,
                at_least_once_delivery,
                &mut state.address_topic,
                &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            ) {
                ResolveAddrs::Ok(_) => {}
                ResolveAddrs::NoAddr => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, 
                        ErrorCode::NoAddr,
                        &format!("not found addr for topic {}", topic),
                    );
                }
                ResolveAddrs::Store(err) => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::Store, &err);
                }
            }
        }
        let addr_len = state.address_topic.get(topic).map(|a| a.len()).unwrap_or(0);
        if addr_len == 0 {
            return client_fail!(state, 
                ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            );
        }
        mark_related_topic(&mut state.related_topics, topic);
        let index = if let Some(slot) = state.last_send_index.get_mut(topic) {
            let i = *slot % addr_len;
            *slot = (i + 1) % addr_len;
            i
        } else {
            state.last_send_index.insert(topic.to_owned(), if addr_len > 1 { 1 } else { 0 });
            0
        };
        let addr = state.address_topic.get(topic).unwrap()[index].as_str();
        let sender = state.sender.as_mut().unwrap();
        macro_rules! dispatch_prepared {
            ($addr:expr) => {
                match state.sender.as_mut().unwrap().send_to($addr, topic, data, at_least_once_delivery) {
                    EnqueueResult::Ok => {
                        client_ok!(state);
                        true
                    }
                    EnqueueResult::Busy => {
                        let busy_addr = $addr.to_owned();
                        let res = client_fail!(state, ErrorCode::Busy, "send queue full");
                        drop(guard);
                        self.status_emitter.emit_msg(
                            LNR_SENDER_BUSY,
                            topic,
                            &busy_addr,
                            StatusMsg::SendQueueFull,
                            &[],
                        );
                        res
                    }
                    EnqueueResult::TooLarge => client_fail!(
                        state,
                        ErrorCode::InvalidArg,
                        "encoded payload exceeds max_message_size"
                    ),
                    EnqueueResult::Fail => client_fail!(state, ErrorCode::Store, "send_to failed"),
                }
            };
        }
        if !sender.needs_store_for_send(addr, topic) {
            return dispatch_prepared!(addr);
        }
        // Slow path: the route is not warmed, or the peer has not listed the topic in its
        // hello-ack. Addresses are taken until one serves the topic; one that refused the topic
        // or left the store catalog is dropped from the route cache.
        let mut tried: HashSet<String> = HashSet::new();
        let mut refused_by: Option<String> = None;
        let mut unreachable: Option<String> = None;
        let mut picked: Option<String> = None;
        loop {
            let Some(addr) = state
                .address_topic
                .get(topic)
                .and_then(|addrs| addrs.iter().find(|a| !tried.contains(*a)))
                .cloned()
            else {
                break;
            };
            tried.insert(addr.clone());
            let sender = state.sender.as_mut().unwrap();
            let check = if sender.needs_store_for_send(&addr, topic) {
                ensure_peer_route(sender, &self.db, &mut state.address_topic, topic, &addr)
            } else {
                crate::sender::RouteCheck::Ready
            };
            if matches!(
                check,
                crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
            ) {
                if let Some(addrs) = state.address_topic.get_mut(topic) {
                    addrs.retain(|a| *a != addr);
                    state.last_send_index.remove(topic);
                }
            }
            match check {
                crate::sender::RouteCheck::Ready => {
                    picked = Some(addr);
                    break;
                }
                crate::sender::RouteCheck::Refused => refused_by = Some(addr),
                crate::sender::RouteCheck::UnknownAddr => {}
                crate::sender::RouteCheck::Unreachable => {
                    unreachable = Some(addr);
                    break;
                }
                crate::sender::RouteCheck::Error => {
                    return client_fail!(state, ErrorCode::Store, "ensure_send_route failed");
                }
            }
        }
        if let Some(addr) = unreachable {
            return client_fail!(
                state,
                ErrorCode::NoAddr,
                &format!("peer {} did not answer a hello for topic {}", addr, topic),
            );
        }
        let Some(addr) = picked else {
            if state.address_topic.get(topic).is_some_and(|a| !a.is_empty()) {
                return client_fail!(state, ErrorCode::Store, "ensure_send_route failed");
            }
            state.address_topic.remove(topic);
            state.last_send_index.remove(topic);
            return match refused_by {
                Some(peer) => client_fail!(
                    state,
                    ErrorCode::NoAddr,
                    &format!("not found addr for topic {}: peer {} does not accept it", topic, peer),
                ),
                None => client_fail!(
                    state,
                    ErrorCode::NoAddr,
                    &format!("not found addr for topic {}", topic),
                ),
            };
        };
        let addr = addr.as_str();
        dispatch_prepared!(addr)
    }

    pub fn send_all(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(state, 
                ErrorCode::NotRunning,
                "you can't send_all because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(state, ErrorCode::SelfTopic, "you can't send on your own topic");
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg,
                "payload empty",
            );
        }
        if message::payload_exceeds_max_message_size(data.len()) {
            return client_fail!(state, ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    crate::settings::max_message_size()
                ),
            );
        }
        // Greet on demand: a peer added by address may have come up since the previous call.
        self.greet_unknown_topic(
            state.address_topic.get(topic).is_some_and(|a| !a.is_empty()),
            state.sender.as_mut(),
        );
        apply_failed_routes(&mut state.address_topic, &mut state.lost_routes, state.sender.as_mut());
        // Populate cache without retaining a borrow across the sender loop.
        if !state
            .address_topic
            .get(topic)
            .is_some_and(|a| !a.is_empty())
        {
            match resolve_send_addresses(
                topic,
                at_least_once_delivery,
                &mut state.address_topic,
                &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            ) {
                ResolveAddrs::Ok(_) => {}
                ResolveAddrs::NoAddr => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::NoAddr,
                        &format!("not found addr for topic {}", topic),
                    );
                }
                ResolveAddrs::Store(err) => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::Store, &err);
                }
            }
        }
        let addr_len = state.address_topic.get(topic).map(|a| a.len()).unwrap_or(0);
        if addr_len == 0 {
            return client_fail!(state, ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            );
        }
        mark_related_topic(&mut state.related_topics, topic);
        // Own list: addresses that refuse the topic or left the catalog are dropped from the cache.
        let mut addrs: Vec<String> = state.address_topic.get(topic).map(|a| a.as_slice()).unwrap_or(&[]).to_vec();
        // Listeners dropped from the cache by a failed connect are listeners of the topic still:
        // their copy goes to the sender slot under its own `connection_key` and waits there for
        // the reconnect (the peer's next hello-ack decides whether it takes the topic). Only a
        // slot still bound to that address counts; an address back in the cache is not lost.
        let mut lost_kept: Vec<String> = Vec::new();
        {
            let sender = state.sender.as_mut().unwrap();
            if let Some(lost) = state.lost_routes.get_mut(topic) {
                let mut kept = Vec::new();
                for addr in lost.drain(..) {
                    if !addrs.contains(&addr) {
                        if sender.routes_address(&addr) {
                            lost_kept.push(addr.clone());
                            addrs.push(addr.clone());
                        }
                        kept.push(addr);
                    }
                }
                *lost = kept;
            }
        }
        let mut route_cache_changed = false;
        // `None`: warm route, no check needed.
        let checks: Vec<Option<crate::sender::RouteCheck>> = {
            let sender = state.sender.as_mut().unwrap();
            addrs
                .iter()
                .map(|addr| {
                    if lost_kept.contains(addr) || !sender.needs_store_for_send(addr, topic) {
                        return None;
                    }
                    let check = ensure_peer_route(sender, &self.db, &mut state.address_topic, topic, addr);
                    if matches!(
                        check,
                        crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
                    ) {
                        if let Some(list) = state.address_topic.get_mut(topic) {
                            list.retain(|a| a != addr);
                        }
                        route_cache_changed = true;
                    }
                    Some(check)
                })
                .collect()
        };
        if route_cache_changed {
            state.last_send_index.remove(topic);
        }
        let mut ok = true;
        let mut saw_busy = false;
        let mut busy_addrs: Vec<String> = Vec::new();
        let mut saw_too_large = false;
        let mut enqueued = 0usize;
        let mut unreachable = 0usize;
        let mut unreachable_addrs: Vec<String> = Vec::new();
        for (i, addr) in addrs.iter().enumerate() {
            match checks[i] {
                None | Some(crate::sender::RouteCheck::Ready) => {}
                // The peer does not accept the topic (any more): not a delivery to it.
                Some(crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr) => continue,
                Some(crate::sender::RouteCheck::Unreachable) => {
                    unreachable += 1;
                    unreachable_addrs.push(addr.clone());
                    ok = false;
                    continue;
                }
                Some(crate::sender::RouteCheck::Error) => {
                    ok = false;
                    continue;
                }
            }
            enqueued += 1;
            match state.sender.as_mut().unwrap().send_to(addr, topic, data, at_least_once_delivery) {
                EnqueueResult::Ok => {}
                EnqueueResult::Busy => {
                    ok = false;
                    saw_busy = true;
                    busy_addrs.push(addr.clone());
                }
                EnqueueResult::TooLarge => {
                    ok = false;
                    saw_too_large = true;
                }
                EnqueueResult::Fail => {
                    ok = false;
                }
            }
        }
        let res = if ok && enqueued == 0 {
            client_fail!(
                state,
                ErrorCode::NoAddr,
                &format!("no peer accepts topic {}", topic),
            )
        } else if ok {
            client_ok!(state);
            true
        } else if saw_busy {
            client_fail!(state, ErrorCode::Busy, "send queue full")
        } else if enqueued == 0 && unreachable > 0 {
            client_fail!(
                state,
                ErrorCode::NoAddr,
                &format!("no peer of topic {} answered a hello", topic),
            )
        } else if saw_too_large {
            client_fail!(
                state,
                ErrorCode::InvalidArg,
                "encoded payload exceeds max_message_size"
            )
        } else {
            client_fail!(state, ErrorCode::Store, "send_all failed for one or more peers")
        };
        drop(guard);
        // A listener of the topic that got nothing is reported, like a full queue.
        for addr in &unreachable_addrs {
            self.status_emitter.emit_msg(
                crate::LNR_SENDER_ROUTE_LOST,
                topic,
                addr,
                StatusMsg::TcpConnectFailed,
                &["hello not answered", addr],
            );
        }
        for addr in &busy_addrs {
            self.status_emitter.emit_msg(
                LNR_SENDER_BUSY,
                topic,
                addr,
                StatusMsg::SendQueueFull,
                &[],
            );
        }
        res
    }

    pub fn subscribe(&self, topic: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "you can't subscribe from a worker callback while stopping",
            );
        }
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if topic == self.source_topic {
            return client_fail!(state, 
                ErrorCode::SelfTopic,
                "you can't subscribe on your own topic",
            );
        }
        if topic == INTERNAL_CHANNEL_TOPIC {
            return client_fail!(state, 
                ErrorCode::InternalTopic,
                "you can't subscribe on internal channel topic",
            );
        }
        if !subscribe_inner(
            topic,
            &self.source_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            state.is_run,
            &mut state.listener,
            &mut state.subscriptions,
        ) {
            return client_fail!(state, ErrorCode::Store, "subscribe failed");
        }
        mark_related_topic(&mut state.related_topics, topic);
        if state.is_run {
            emit_internal_event(
                state.is_run,
                &self.unique_name,
                &self.source_topic,
                state.published_addr.as_deref(),
                &mut state.address_topic,
                &self.db,
                state.sender.as_mut().unwrap(),
                "subscribed",
                Some(topic),
            );
        }
        client_ok!(state);
        true
    }

    pub fn unsubscribe(&self, topic: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "you can't unsubscribe from a worker callback while stopping",
            );
        }
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if topic == self.source_topic {
            return client_fail!(state, 
                ErrorCode::SelfTopic,
                "you can't unsubscribe on your own topic",
            );
        }
        if topic == INTERNAL_CHANNEL_TOPIC {
            return client_fail!(state, 
                ErrorCode::InternalTopic,
                "you can't unsubscribe on internal channel topic",
            );
        }
        if !unsubscribe_inner(
            topic,
            &self.source_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            state.is_run,
            &mut state.listener,
            &mut state.subscriptions,
        ) {
            return client_fail!(state, ErrorCode::Store, "unsubscribe failed");
        }
        let routes_err = self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_listener_routes_for_topic(topic)
            .err();
        if state.is_run {
            emit_internal_event(
                state.is_run,
                &self.unique_name,
                &self.source_topic,
                state.published_addr.as_deref(),
                &mut state.address_topic,
                &self.db,
                state.sender.as_mut().unwrap(),
                "unsubscribed",
                Some(topic),
            );
        }
        if let Some(err) = routes_err {
            return client_fail!(
                state,
                ErrorCode::Store,
                &format!("remove_listener_routes_for_topic: {}", err),
            );
        }
        client_ok!(state);
        true
    }

    pub fn refresh_address_topic(&self, topic: &str) -> bool {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        // Greet on demand: topics of a peer added by address are learned from its hello-ack.
        self.greet_unknown_topic(
            state.address_topic.get(topic).is_some_and(|a| !a.is_empty()),
            state.sender.as_mut(),
        );
        match refresh_address_topic_cache(
            &mut state.address_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            topic,
        ) {
            RefreshResult::Ok => {
                mark_related_topic(&mut state.related_topics, topic);
                client_ok!(state);
                true
            }
            RefreshResult::NoAddr => client_fail!(state, 
                ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            ),
            RefreshResult::Store(err) => client_fail!(state, ErrorCode::Store, &err),
        }
    }

    pub fn clear_stored_messages(&self) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_stored_messages from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_stored_messages because client already is running",
            );
        }
        if let Err(err) = self.db.lock().unwrap_or_else(|e| e.into_inner()).clear_stored_messages() {
            return client_fail!(state, ErrorCode::Store, &format!("{}", err));
        }
        client_ok!(state);
        true
    }
    pub fn clear_addresses_of_topic(&self) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_addresses_of_topic from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_addresses_of_topic because client already is running",
            );
        }
        if let Err(err) = self.db.lock().unwrap_or_else(|e| e.into_inner()).clear_addresses_of_topic() {
            return client_fail!(state, ErrorCode::Store, &format!("{}", err));
        }
        state.address_topic.clear();
        state.lost_routes.clear();
        state.last_send_index.clear();
        self.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_topic_cache(None);
        client_ok!(state);
        true
    }

    /// Topic directory from the store: `(addr, unique_name)` pairs (empty vec is success).
    /// Peer known by address only (isolated stores): the first send to a topic nobody knows
    /// greets it with a hello and opens routes to every topic it lists. Call before `run`; not needed on a shared
    /// store, where the catalog already names the peer.
    /// A topic with no known address: greet the peers that are known by address only and have
    /// not answered yet. Their hello-ack gives their topics, which then resolve from the store
    /// as usual. Called with the state lock held; takes the store only to apply the answers.
    fn greet_unknown_topic(&self, topic_known: bool, sender: Option<&mut crate::sender::Sender>) {
        let Some(sender) = sender else { return };
        if topic_known || !sender.has_pending_peers() {
            return;
        }
        let sender = sender;
        let acks = sender.greet_pending_peers();
        if acks.is_empty() {
            return;
        }
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        sender.apply_peer_acks(&mut *db, acks);
    }

    pub fn add_peer_addr(&self, addr: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(state,
                ErrorCode::AlreadyRunning,
                "you can't add_peer_addr from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(state,
                ErrorCode::AlreadyRunning,
                "you can't add_peer_addr because client already is running",
            );
        }
        let peer = addr.trim();
        if peer.is_empty() || peer.len() > crate::hello::HELLO_ADDR_LEN {
            return client_fail!(state,
                ErrorCode::InvalidArg,
                "peer address must be 1..=64 bytes",
            );
        }
        if let Err(err) = self.db.lock().unwrap_or_else(|e| e.into_inner()).save_peer_addr(peer) {
            return client_fail!(
                state,
                ErrorCode::Store,
                &format!("add_peer_addr: store failed: {}", err)
            );
        }
        if !state.bootstrap_addrs.iter().any(|a| a == peer) {
            state.bootstrap_addrs.push(peer.to_string());
        }
        true
    }

    /// Forget a peer address saved by [`Client::add_peer_addr`] for this client's `unique_name`.
    /// Allowed before `run()` only (`LNR_ERR_ALREADY_RUNNING`); a store failure is `LNR_ERR_STORE`.
    /// Returns whether the address was saved.
    pub fn del_peer_addr(&self, addr: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't del_peer_addr from a worker callback while stopping"
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't del_peer_addr because client already is running"
            );
        }
        let peer = addr.trim();
        if peer.is_empty() || peer.len() > crate::hello::HELLO_ADDR_LEN {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "peer address must be 1..=64 bytes"
            );
        }
        let removed = match self.db.lock().unwrap_or_else(|e| e.into_inner()).remove_peer_addr(peer) {
            Ok(removed) => removed,
            Err(err) => {
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    &format!("del_peer_addr: store failed: {}", err)
                )
            }
        };
        state.bootstrap_addrs.retain(|a| a != peer);
        client_ok!(state);
        removed
    }

    /// Peer addresses saved for this client's `unique_name` by `add_peer_addr` in any process,
    /// in a stable order. `None` with `LNR_ERR_STORE` when the store fails.
    pub fn list_peer_addrs(&self) -> Option<Vec<String>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        match self.db.lock().unwrap_or_else(|e| e.into_inner()).get_peer_addrs() {
            Ok(rows) => {
                client_ok!(state);
                Some(rows)
            }
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                None
            }
        }
    }

    pub fn list_addresses(&self, topic: &str) -> Option<Vec<(String, String)>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        match self.db.lock().unwrap_or_else(|e| e.into_inner()).get_topic_directory(topic) {
            Ok(rows) => {
                let addrs: Vec<String> = rows.iter().map(|(a, _)| a.clone()).collect();
                if addrs.is_empty() {
                    state.address_topic.remove(topic);
                } else {
                    state.address_topic.insert(topic.to_string(), addrs);
                }
                client_ok!(state);
                Some(rows)
            }
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                None
            }
        }
    }

    /// Sum of offline queued message blobs for this sender identity.
    pub fn pending_count(&self) -> Option<u64> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        let listeners = match db.get_listeners_of_sender() {
            Ok(l) => l,
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                return None;
            }
        };
        let mut total: u64 = 0;
        let mut seen = HashSet::new();
        for (addr, listener_topic) in listeners {
            let name = match db.get_listener_unique_name(&listener_topic, &addr) {
                Ok(n) => n,
                Err(_) => continue,
            };
            let Some(ck) = (match db.find_connection_key_for_sender(&name) {
                Ok(v) => v,
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }) else {
                continue;
            };
            // A peer has one queue however many topics route to it.
            if !seen.insert(ck) {
                continue;
            }
            match db.count_pending_messages(ck) {
                Ok(n) => total = total.saturating_add(n as u64),
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }
        }
        client_ok!(state);
        Some(total)
    }

    /// App-facing subscriptions (excludes `__#internal_channel`).
    #[cfg(test)]
    pub(crate) fn list_subscriptions(&self) -> Vec<String> {
        let state = self.lock_state();
        state
            .subscriptions
            .values()
            .filter(|t| t.as_str() != INTERNAL_CHANNEL_TOPIC)
            .cloned()
            .collect()
    }

    /// Topics this client has sent to, subscribed to, or refreshed (status peer filter).
    #[cfg(test)]
    pub(crate) fn list_related_topics(&self) -> Vec<String> {
        let state = self.lock_state();
        state.related_topics.iter().cloned().collect()
    }

    /// Per-peer offline queue depths for this sender (`sender_listener` routes).
    pub fn pending_by_peer(&self) -> Option<Vec<(String, String, String, u64)>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        let listeners = match db.get_listeners_of_sender() {
            Ok(l) => l,
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                return None;
            }
        };
        let mut listeners = listeners;
        // One row per peer queue, labelled with a user topic when there is one.
        listeners.sort_by_key(|(_, topic)| topic == INTERNAL_CHANNEL_TOPIC);
        let mut seen = HashSet::new();
        let mut rows = Vec::new();
        for (addr, listener_topic) in listeners {
            let name = match db.get_listener_unique_name(&listener_topic, &addr) {
                Ok(n) => n,
                Err(_) => continue,
            };
            let Some(ck) = (match db.find_connection_key_for_sender(&name) {
                Ok(v) => v,
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }) else {
                continue;
            };
            if !seen.insert(ck) {
                continue;
            }
            match db.count_pending_messages(ck) {
                Ok(n) => rows.push((addr, listener_topic, name, n as u64)),
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }
        }
        client_ok!(state);
        Some(rows)
    }

    /// Total in-memory sender queue depth (not store/offline). `0` if not running.
    #[cfg(test)]
    pub(crate) fn send_queue_depth(&self) -> u64 {
        let state = self.lock_state();
        match &state.sender {
            Some(s) => s.send_queue_depth(),
            None => 0,
        }
    }

    /// Per-peer in-memory sender queue depths for known routes. Empty if not running.
    #[cfg(test)]
    pub(crate) fn send_queue_depth_by_peer(&self) -> Vec<(String, u64)> {
        let state = self.lock_state();
        match &state.sender {
            Some(s) => s.send_queue_depth_by_peer(),
            None => Vec::new(),
        }
    }
}

/// Undo the catalog part of a failed `run()`: the source topic and the topics registered
/// with it (the internal channel among them, see [`Client::run`]) leave the catalog, and
/// `subscriptions` is left as it was before `run`.
/// Must run while `source_localhost` on the store still matches the catalog row
/// (before clearing [`ClientRepr::published_addr`] is fine — store keeps the addr).
fn rollback_run_catalog(
    db: &mut dyn Store,
    source_topic: &str,
    registered: &[String],
    subscriptions: &mut HashMap<i32, String>,
) {
    let _ = db.unregist_topic(source_topic);
    for topic in registered {
        let _ = db.unregist_topic(topic);
    }
    subscriptions.retain(|_, topic| topic.as_str() != INTERNAL_CHANNEL_TOPIC);
}

// Thread-local on purpose: `run` subscribes the internal channel on the thread that calls it,
// so the flag cannot reach a `run` of another test, with or without the run test lock.
#[cfg(test)]
thread_local! {
    static FORCE_INTERNAL_SUBSCRIBE_ERR: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn test_force_internal_subscribe_error_load() -> bool {
    FORCE_INTERNAL_SUBSCRIBE_ERR.with(|flag| flag.get())
}

/// Clears the inject flag on drop.
#[cfg(test)]
pub struct ForceInternalSubscribeErrorGuard;

#[cfg(test)]
impl Drop for ForceInternalSubscribeErrorGuard {
    fn drop(&mut self) {
        FORCE_INTERNAL_SUBSCRIBE_ERR.with(|flag| flag.set(false));
    }
}

/// Test-only: force internal-channel `subscribe_inner` to fail until the guard is dropped.
#[cfg(test)]
pub fn test_force_internal_subscribe_error() -> ForceInternalSubscribeErrorGuard {
    FORCE_INTERNAL_SUBSCRIBE_ERR.with(|flag| flag.set(true));
    ForceInternalSubscribeErrorGuard
}

fn subscribe_inner(
    topic: &str,
    source_topic: &str,
    db: &mut dyn Store,
    is_run: bool,
    listener: &mut Option<Listener>,
    subscriptions: &mut HashMap<i32, String>,
) -> bool {
    #[cfg(test)]
    if test_force_internal_subscribe_error_load() && topic == INTERNAL_CHANNEL_TOPIC {
        print_error!("test inject: internal subscribe failed");
        return false;
    }
    if topic == source_topic {
        print_error!("you can't subscribe on your own topic");
        return false;
    }
    let topic_key = match db.get_topic_key(topic) {
        Ok(k) => k,
        Err(err) => {
            print_error!(&format!("{}", err));
            return false;
        }
    };
    if is_run {
        if let Err(err) = db.regist_topic(topic) {
            print_error!(&format!("{}", err));
            return false;
        }
        listener.as_mut().unwrap().subscribe(topic, topic_key);
    }
    subscriptions.insert(topic_key, topic.to_owned());
    true
}

fn unsubscribe_inner(
    topic: &str,
    source_topic: &str,
    db: &mut dyn Store,
    is_run: bool,
    listener: &mut Option<Listener>,
    subscriptions: &mut HashMap<i32, String>,
) -> bool {
    if topic == source_topic {
        print_error!("you can't unsubscribe on your own topic");
        return false;
    }
    let topic_key = match db.get_topic_key(topic) {
        Ok(topic_key) => topic_key,
        Err(err) => {
            print_error!(&format!("{}", err));
            return false;
        }
    };
    if is_run {
        if let Err(err) = db.unregist_topic(topic) {
            print_error!(&format!("{}", err));
            return false;
        }
        listener.as_mut().unwrap().unsubscribe(topic_key);
    }
    subscriptions.remove(&topic_key);
    true
}

fn emit_internal_event(
    is_run: bool,
    unique_name: &str,
    source_topic: &str,
    // Must be the published (advertised) listen address stored in topic_addr / sender_listener.
    published_listen_addr: Option<&str>,
    address_topic: &mut HashMap<String, Vec<String>>,
    db: &Arc<Mutex<dyn Store>>,
    sender: &mut Sender,
    event: &str,
    subscription_topic: Option<&str>,
) {
    if !is_run {
        return;
    }
    let topic_field = subscription_topic.unwrap_or(source_topic);
    let mut value = serde_json::json!({
        "event": event,
        "client": unique_name,
        "topic": topic_field,
    });
    if matches!(event, "client_connected" | "unsubscribed") {
        let addr = published_listen_addr.unwrap_or("");
        value["addr"] = serde_json::Value::String(addr.to_string());
    }
    let Ok(bytes) = serde_json::to_vec(&value) else {
        return;
    };
    let address = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        // Always reload peers from the store — a fresh process may emit
        // subscribe/unsubscribe before its in-memory route cache is warm.
        if let Ok(Some(addr)) = get_address_topic(INTERNAL_CHANNEL_TOPIC, &mut *db, true) {
            address_topic.insert(INTERNAL_CHANNEL_TOPIC.to_string(), addr);
        }
        match resolve_send_addresses(
            INTERNAL_CHANNEL_TOPIC,
            false,
            address_topic,
            &mut *db,
        ) {
            ResolveAddrs::Ok(address) => address.to_vec(),
            _ => {
                address_topic.remove(INTERNAL_CHANNEL_TOPIC);
                return;
            }
        }
    };
    for addr in address {
        {
            let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
            if let Ok(name) = db.get_listener_unique_name(INTERNAL_CHANNEL_TOPIC, &addr) {
                if name == unique_name {
                    continue;
                }
            }
            if !sender.ensure_send_route(&mut *db, &addr, INTERNAL_CHANNEL_TOPIC).is_ready() {
                continue;
            }
        }
        // Durable for subscribe/unsubscribe: a fresh process may emit before TCP is up,
        // and peers must clear sender_listener from "unsubscribed". Connect/disconnect
        // stay best-effort to avoid filling the offline queue on teardown races.
        let durable = matches!(event, "subscribed" | "unsubscribed");
        let _ = sender.send_to(&addr, INTERNAL_CHANNEL_TOPIC, &bytes, durable);
    }
}

extern "C" fn client_receive_wrapper(
    to: *const i8,
    from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
) {
    let client = udata as *const ClientRepr;
    if client.is_null() {
        return;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        let client: &ClientRepr = &*client;
        if let Ok(to_str) = CStr::from_ptr(to).to_str() {
            if to_str == INTERNAL_CHANNEL_TOPIC {
                let slice = std::slice::from_raw_parts(data, dsize);
                apply_internal_channel_event(client, slice);
                return;
            }
        }
        let (user_cb, user_udata) = {
            let cb_guard = client.receive_cb.lock().unwrap_or_else(|e| e.into_inner());
            (cb_guard.0, cb_guard.1 .0)
        };
        if let Some(user_cb) = user_cb {
            let _in_user_cb = crate::status::enter_user_callback();
            user_cb(to, from, data, dsize, user_udata);
        }
    }));
    if result.is_err() {
        print_error!("client_receive_wrapper panicked");
    }
}

fn apply_internal_channel_event(client: &ClientRepr, data: &[u8]) {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(data) else {
        return;
    };
    let Some(event) = value.get("event").and_then(|v| v.as_str()) else {
        return;
    };
    let topic = value
        .get("topic")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let peer = value
        .get("client")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let peer_addr = value
        .get("addr")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let pending_kind = {
        let mut guard = client.lock_state();
        let state = &mut *guard;
        let related = is_related_topic(topic, &state.related_topics);
        if !topic.is_empty() && topic != INTERNAL_CHANNEL_TOPIC {
            let _ = refresh_address_topic_cache(
                &mut state.address_topic,
                &mut *client.db.lock().unwrap_or_else(|e| e.into_inner()),
                topic,
            );
            // Only the unsubscribing peer's route: other subscribers keep offline delivery.
            if event == "unsubscribed" && !peer.is_empty() {
                let _ = client
                    .db
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove_sender_listener(topic, peer, peer_addr);
                // Remaining subscribers are saved again on the next send to the topic.
                if let Some(sender) = state.sender.as_mut() {
                    sender.forget_routes_of_topic(topic);
                }
            } else if event == "subscribed" {
                // A peer that subscribes again accepts the topic again: ask those that refused it.
                if let Some(sender) = state.sender.as_mut() {
                    sender.topic_subscribed(topic);
                }
            } else if event == "client_connected" && !peer_addr.is_empty() {
                if let Some(sender) = state.sender.as_mut() {
                    let mut db = client.db.lock().unwrap_or_else(|e| e.into_inner());
                    sender.ensure_peer_route(&mut *db, peer_addr, topic, peer);
                }
            }
        }
        if matches!(event, "client_connected" | "client_disconnected") {
            let _ = refresh_address_topic_cache(
                &mut state.address_topic,
                &mut *client.db.lock().unwrap_or_else(|e| e.into_inner()),
                INTERNAL_CHANNEL_TOPIC,
            );
        }
        if related {
            match event {
                "client_connected" => Some(LNR_PEER_CONNECTED),
                "client_disconnected" => Some(LNR_PEER_DISCONNECTED),
                "subscribed" => Some(LNR_PEER_SUBSCRIBED),
                "unsubscribed" => Some(LNR_PEER_UNSUBSCRIBED),
                _ => None,
            }
        } else {
            None
        }
    };
    if let Some(kind) = pending_kind {
        client.status_emitter.emit(kind, topic, peer, event);
    }
}

fn is_related_topic(topic: &str, related_topics: &HashSet<String>) -> bool {
    !topic.is_empty()
        && topic != INTERNAL_CHANNEL_TOPIC
        && related_topics.contains(topic)
}

/// Mark topic as related for status filtering. No alloc when already present.
#[inline]
fn mark_related_topic(related_topics: &mut HashSet<String>, topic: &str) {
    if !related_topics.contains(topic) {
        related_topics.insert(topic.to_owned());
    }
}

fn refresh_address_topic_cache(
    address_topic: &mut HashMap<String, Vec<String>>,
    db: &mut dyn Store,
    topic: &str,
) -> RefreshResult {
    match get_address_topic(topic, db, true) {
        Ok(Some(addr)) => {
            address_topic.insert(topic.to_string(), addr);
            RefreshResult::Ok
        }
        Ok(None) => {
            address_topic.remove(topic);
            RefreshResult::NoAddr
        }
        Err(err) => {
            address_topic.remove(topic);
            RefreshResult::Store(err)
        }
    }
}

enum RefreshResult {
    Ok,
    NoAddr,
    Store(String),
}

/// Drop the addresses whose connect just failed ([`Sender::drain_failed_addrs`]) from the
/// topic cache. A listener that stays in the cache of a topic with other listeners is written
/// to `lost_routes`: `send_all` keeps queueing its copy.
fn apply_failed_routes(
    address_topic: &mut HashMap<String, Vec<String>>,
    lost_routes: &mut HashMap<String, Vec<String>>,
    sender: Option<&mut Sender>,
) {
    let Some(sender) = sender else {
        return;
    };
    let failed = sender.drain_failed_addrs();
    if failed.is_empty() {
        return;
    }
    let mut topics_to_refresh = Vec::new();
    for (topic, addrs) in address_topic.iter_mut() {
        let before = addrs.len();
        let mut lost = Vec::new();
        addrs.retain(|a| {
            if failed.contains(a) {
                lost.push(a.clone());
                false
            } else {
                true
            }
        });
        if addrs.len() != before {
            if !addrs.is_empty() {
                let entry = lost_routes.entry(topic.clone()).or_default();
                for addr in lost {
                    if !entry.contains(&addr) {
                        entry.push(addr);
                    }
                }
            }
            topics_to_refresh.push(topic.clone());
        }
    }
    for topic in topics_to_refresh {
        if address_topic.get(&topic).is_some_and(|a| a.is_empty()) {
            address_topic.remove(&topic);
        }
    }
}

fn get_address_topic(
    topic: &str,
    db: &mut dyn Store,
    without_cache: bool,
) -> Result<Option<Vec<String>>, String> {
    match db.get_addresses_of_topic(without_cache, topic) {
        Ok(addresses) => {
            if addresses.is_empty() {
                Ok(None)
            } else {
                Ok(Some(addresses))
            }
        }
        Err(err) => Err(format!("{}", err)),
    }
}

/// [`Sender::ensure_send_route`] for one route. An address the store no longer knows under the
/// topic means the route cache is stale (the peer re-registered under another address, which
/// replaces its catalog rows): the topic's addresses are re-read into `address_topic` and the
/// route is checked once more.
fn ensure_peer_route(
    sender: &mut Sender,
    db: &Arc<Mutex<dyn Store>>,
    address_topic: &mut HashMap<String, Vec<String>>,
    topic: &str,
    addr: &str,
) -> crate::sender::RouteCheck {
    let check = sender.ensure_send_route(&mut *db.lock().unwrap_or_else(|e| e.into_inner()), addr, topic);
    if check != crate::sender::RouteCheck::UnknownAddr {
        return check;
    }
    match refresh_address_topic_cache(
        address_topic,
        &mut *db.lock().unwrap_or_else(|e| e.into_inner()),
        topic,
    ) {
        RefreshResult::Ok => {}
        RefreshResult::NoAddr => return crate::sender::RouteCheck::UnknownAddr,
        RefreshResult::Store(err) => {
            print_error!(&format!("couldn't read the addresses of topic {}: {}", topic, err));
            return crate::sender::RouteCheck::Error;
        }
    }
    sender.ensure_send_route(&mut *db.lock().unwrap_or_else(|e| e.into_inner()), addr, topic)
}

enum ResolveAddrs<'a> {
    Ok(&'a [String]),
    NoAddr,
    Store(String),
}

/// Prefer the in-memory route cache (kept fresh by the internal channel / `refresh_address_topic`).
/// On miss, resolve from the store catalog and populate the cache. With `at_least_once_delivery`,
/// fall back to `sender_listener` so offline queueing still works after the listener drops from
/// the catalog on `Drop` (distinct from `unsubscribe`, which clears routes via refresh/internal events).
fn resolve_send_addresses<'a>(
    topic: &str,
    at_least_once_delivery: bool,
    address_topic: &'a mut HashMap<String, Vec<String>>,
    db: &mut dyn Store,
) -> ResolveAddrs<'a> {
    if address_topic.get(topic).is_some_and(|a| !a.is_empty()) {
        return ResolveAddrs::Ok(address_topic[topic].as_slice());
    }
    address_topic.remove(topic);
    let addrs = match get_address_topic(topic, db, true) {
        Ok(Some(addr)) => addr,
        Ok(None) => {
            if at_least_once_delivery {
                let listeners = match db.get_listeners_of_sender() {
                    Ok(l) => l,
                    Err(err) => return ResolveAddrs::Store(format!("{}", err)),
                };
                let mut from_listeners = Vec::new();
                for (addr, listener_topic) in listeners {
                    if listener_topic == topic {
                        from_listeners.push(addr);
                    }
                }
                if from_listeners.is_empty() {
                    return ResolveAddrs::NoAddr;
                }
                from_listeners
            } else {
                return ResolveAddrs::NoAddr;
            }
        }
        Err(err) => return ResolveAddrs::Store(err),
    };
    let slot = address_topic.entry(topic.to_string()).or_insert(addrs);
    ResolveAddrs::Ok(slot.as_slice())
}

/// Bind stays `bind`; catalog gets advertise (with port-0 rewritten from `bound`) or bound/bind.
fn compute_published_addr(
    advertise: Option<&str>,
    bound: Option<&str>,
    bind: &str,
) -> Result<String, String> {
    if let Some(adv) = advertise {
        let mut adv_sa = str_to_socket_addr(adv)
            .ok_or_else(|| format!("invalid advertise address: {}", adv))?;
        if adv_sa.port() == 0 {
            let bound = bound.ok_or_else(|| {
                "advertise port is 0 but bind did not produce a local address".to_string()
            })?;
            let bound_sa = str_to_socket_addr(bound)
                .ok_or_else(|| format!("invalid bound address: {}", bound))?;
            adv_sa.set_port(bound_sa.port());
        }
        Ok(adv_sa.to_string())
    } else {
        Ok(bound.unwrap_or(bind).to_string())
    }
}

fn str_to_socket_addr(localhost: &str) -> Option<SocketAddr> {
    match localhost.to_socket_addrs() {
        Ok(mut sa_) => sa_.next(),
        Err(err) => {
            print_error!(&format!("{}", err));
            None
        }
    }
}

impl Drop for ClientRepr {
    fn drop(&mut self) {
        let _ = self.stop();
        debug_assert_eq!(
            self.active_calls.load(Ordering::SeqCst),
            0,
            "FFI call still in flight on a freed client"
        );
        live_clients()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.client_id);
        tls_remove_last_error(self.client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UData;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    /// Serializes tests that start listener/sender threads against a shared Redis/Postgres,
    /// and keeps the process-wide panic and poll-error inject flags inside the test that set
    /// them: a test that calls `run` on a client holds it for its whole body.
    static CLIENT_RUN_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn client_run_test_lock() -> std::sync::MutexGuard<'static, ()> {
        CLIENT_RUN_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    extern "C" fn recv_ping_flag(
        _to: *const i8,
        _from: *const i8,
        data: *const u8,
        dsize: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            if udata.is_null() {
                return;
            }
            let flag = &*(udata as *const AtomicBool);
            let slice = std::slice::from_raw_parts(data, dsize);
            if slice == b"ping" {
                flag.store(true, Ordering::SeqCst);
            }
        }
    }

    extern "C" fn recv_noop(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    #[test]
    fn str_to_socket_addr_rejects_invalid() {
        assert!(str_to_socket_addr("not-a-socket-addr").is_none());
    }

    #[test]
    fn str_to_socket_addr_accepts_localhost_port() {
        assert!(str_to_socket_addr("127.0.0.1:0").is_some());
        assert!(str_to_socket_addr("localhost:0").is_some());
    }

    #[test]
    fn compute_published_rewrites_advertise_port_zero() {
        let published = compute_published_addr(
            Some("127.0.0.1:0"),
            Some("127.0.0.1:34567"),
            "0.0.0.0:0",
        )
        .unwrap();
        assert_eq!(published, "127.0.0.1:34567");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn run_maps_listener_startup_err_to_startup_code() {
        let _run_lock = client_run_test_lock();
        let c = Client::new_sqlite("u_startup", "t_startup", "127.0.0.1:0", ":memory:")
            .expect("sqlite client");
        let _force = crate::listener::test_force_listener_new_error();
        let ok = c.run(recv_noop, UData::null());
        assert!(!ok);
        assert_eq!(c.last_error(), ErrorCode::Startup);
        assert!(!c.is_running());
        let rows = c.list_addresses("t_startup").expect("list");
        assert!(rows.is_empty(), "startup fail must unregist catalog, got {rows:?}");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn run_internal_subscribe_fail_unregisters_catalog() {
        let _run_lock = client_run_test_lock();
        let path = format!(
            "{}/liner_int_sub_fail_{}_{}.sqlite",
            std::env::temp_dir().display(),
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let _ = std::fs::remove_file(&path);
        let topic = "t_int_sub_fail";
        let name = "u_int_sub_fail";
        let c = Client::new_sqlite(name, topic, "127.0.0.1:0", &path)
            .expect("sqlite client");
        {
            let _force = test_force_internal_subscribe_error();
            assert!(!c.run(recv_noop, UData::null()));
        }
        assert_eq!(c.last_error(), ErrorCode::Store);
        assert!(!c.is_running());
        assert!(c.published_addr().is_none());
        let rows = c.list_addresses(topic).expect("list");
        assert!(
            rows.is_empty(),
            "failed run must not leave a catalog row, got {rows:?}"
        );
        assert!(c.stop());
        assert!(c.run(recv_noop, UData::null()));
        assert!(c.is_running());
        let rows = c.list_addresses(topic).expect("list after retry");
        assert!(
            rows.iter().any(|(_, n)| n == name),
            "retry run should register, got {rows:?}"
        );
        assert!(c.stop());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    /// The internal channel is in the listener's topic table from the first hello: it is
    /// subscribed before the listener starts, so with both failures injected the start fails
    /// on the channel. A failed start keeps the subscriptions made before `run`.
    #[cfg(feature = "sqlite")]
    #[test]
    fn run_subscribes_internal_channel_before_listener_start() {
        let _run_lock = client_run_test_lock();
        let path = format!(
            "{}/liner_int_sub_first_{}_{}.sqlite",
            std::env::temp_dir().display(),
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let _ = std::fs::remove_file(&path);
        let topic = "t_int_sub_first";
        let name = "u_int_sub_first";
        let other = "t_int_sub_other";
        let c = Client::new_sqlite(name, topic, "127.0.0.1:0", &path)
            .expect("sqlite client");
        assert!(c.subscribe(other), "subscribe before run");
        {
            let _internal = test_force_internal_subscribe_error();
            let _listener = crate::listener::test_force_listener_new_error();
            assert!(!c.run(recv_noop, UData::null()));
        }
        assert_eq!(
            c.last_error(),
            ErrorCode::Store,
            "the internal channel is subscribed before the listener starts"
        );
        assert!(c.published_addr().is_none());
        for t in [topic, other] {
            let rows = c.list_addresses(t).expect("list");
            assert!(rows.is_empty(), "failed start left a catalog row for {t}: {rows:?}");
        }
        assert!(c.stop());
        assert!(c.run(recv_noop, UData::null()), "start without the injections");
        let rows = c.list_addresses(other).expect("list other after the start");
        assert!(
            rows.iter().any(|(_, n)| n == name),
            "the subscription made before the failed start is kept, got {rows:?}"
        );
        assert!(c.stop());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    /// The inject flag is thread-local: it does not reach a `run` on another thread.
    #[cfg(feature = "sqlite")]
    #[test]
    fn internal_subscribe_injection_stays_on_its_thread() {
        let _run_lock = client_run_test_lock();
        let path = format!(
            "{}/liner_int_sub_thread_{}_{}.sqlite",
            std::env::temp_dir().display(),
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let _ = std::fs::remove_file(&path);
        let c = &Client::new_sqlite("u_int_sub_thread", "t_int_sub_thread", "127.0.0.1:0", &path)
            .expect("sqlite client");
        let _force = test_force_internal_subscribe_error();
        std::thread::scope(|scope| {
            let (release, held) = std::sync::mpsc::channel::<()>();
            let worker = scope.spawn(move || {
                let started = c.run(recv_noop, UData::null());
                let _ = held.recv_timeout(std::time::Duration::from_secs(10));
                c.stop();
                started
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !c.is_running() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let running = c.is_running();
            let _ = release.send(());
            let started = worker.join().expect("the worker thread panicked");
            assert!(running, "the client of another thread never started");
            assert!(started, "the injection reached a `run` on another thread");
        });
        drop(_force);
        assert!(!c.is_running());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn send_to_not_running_sets_last_error() {
        let c = Client::new_sqlite("u_err", "t", "127.0.0.1:0", ":memory:")
            .expect("sqlite client");
        assert!(!c.send_to("other", b"x", false));
        assert_eq!(c.last_error(), ErrorCode::NotRunning);
        assert!(!c.last_error_message().is_empty());
        assert!(c.last_error_message().contains("not is running") || c.last_error_message().contains("not running"));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn send_rejects_empty_or_oversized_payload() {
        let _run_lock = client_run_test_lock();
        let _limits = crate::settings::test_limits_lock();
        let c = Client::new_sqlite("u_max", "t_max", "127.0.0.1:0", ":memory:")
            .expect("sqlite client");
        assert!(c.run(recv_noop, UData::null()));
        assert!(!c.send_to("other", b"", false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(!c.send_all("other", b"", false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        let prev = crate::settings::max_message_size();
        assert!(crate::settings::set_max_message_size(64));
        let too_big = vec![0u8; 128];
        assert!(!c.send_to("other", &too_big, false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(!c.send_all("other", &too_big, false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(crate::settings::set_max_message_size(prev));
        assert!(c.stop());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn advertise_while_running_sets_already_running() {
        let _run_lock = client_run_test_lock();
        let c = Client::new_sqlite("u_adv", "t_adv", "127.0.0.1:0", ":memory:")
            .expect("sqlite client");
        assert!(c.run(recv_noop, UData::null()));
        assert!(!c.set_advertise_addr(Some("127.0.0.1:1")));
        assert_eq!(c.last_error(), ErrorCode::AlreadyRunning);
        assert!(c.stop());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn run_idempotent_clears_last_error_to_ok() {
        let _run_lock = client_run_test_lock();
        let c = Client::new_sqlite("u_idemp", "t_idemp", "127.0.0.1:0", ":memory:")
            .expect("sqlite client");
        assert!(c.run(recv_noop, UData::null()));
        let _ = c.send_to("missing", b"x", false);
        assert_ne!(c.last_error(), ErrorCode::Ok);
        assert!(c.run(recv_noop, UData::null()));
        assert_eq!(c.last_error(), ErrorCode::Ok);
        assert!(c.stop());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn stop_clears_published_keeps_bound_allows_clear_and_rerun() {
        let _run_lock = client_run_test_lock();
        let path = format!(
            "{}/liner_stop_test_{}.sqlite",
            std::env::temp_dir().display(),
            std::process::id()
        );
        let _ = std::fs::remove_file(&path);
        let c = Client::new_sqlite("u_stop", "t_stop", "127.0.0.1:0", &path)
            .expect("sqlite client");
        assert!(c.set_advertise_addr(Some("127.0.0.1:0")));
        assert!(c.run(recv_noop, UData::null()));
        assert!(c.is_running());
        let bound = c.bound_listen_addr();
        assert!(bound.is_some());
        assert!(c.published_addr().is_some());
        assert_eq!(c.published_addr(), bound);
        assert!(c.stop());
        assert!(!c.is_running());
        assert_eq!(c.bound_listen_addr(), bound);
        assert!(c.published_addr().is_none());
        assert!(c.clear_stored_messages());
        assert_eq!(c.last_error(), ErrorCode::Ok);
        assert!(c.run(recv_noop, UData::null()));
        assert!(c.is_running());
        assert!(c.published_addr().is_some());
        assert!(c.stop());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn advertise_host_with_ephemeral_port_published() {
        let _run_lock = client_run_test_lock();
        let path = format!(
            "{}/liner_adv_test_{}.sqlite",
            std::env::temp_dir().display(),
            std::process::id()
        );
        let _ = std::fs::remove_file(&path);
        let c = Client::new_sqlite("u_adv2", "t_adv2", "0.0.0.0:0", &path)
            .expect("sqlite client");
        assert!(c.set_advertise_addr(Some("127.0.0.1:0")));
        assert!(c.run(recv_noop, UData::null()));
        let published = c.published_addr().unwrap().to_string();
        assert!(published.starts_with("127.0.0.1:"), "{published}");
        assert!(!published.ends_with(":0"));
        let bound = c.bound_listen_addr().unwrap();
        let bound_port = bound.rsplit(':').next().unwrap();
        assert!(published.ends_with(&format!(":{bound_port}")));
        assert!(c.stop());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn shared_postgres_two_clients_send_to() {
        let _run_lock = client_run_test_lock();
        let Some(url) = std::env::var("LINER_TEST_POSTGRES_URL").ok() else {
            eprintln!("skip shared_postgres_two_clients_send_to: LINER_TEST_POSTGRES_URL unset");
            return;
        };
        let _pg_lock = crate::store::postgres::test_db_lock();
        crate::store::postgres::test_reset_tables_inner(&url);

        let topic_a = format!("topic_pg_a_{}", std::process::id());
        let topic_b = format!("topic_pg_b_{}", std::process::id());
        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);

        let client_a = Client::new_postgres(
            &format!("pg_a_{}", std::process::id()),
            &topic_a,
            "127.0.0.1:0",
            &url,
        )
        .expect("client_a");
        assert!(client_a.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));
        assert!(client_a.bound_listen_addr().is_some());

        let client_b = Client::new_postgres(
            &format!("pg_b_{}", std::process::id()),
            &topic_b,
            "127.0.0.1:0",
            &url,
        )
        .expect("client_b");
        assert!(client_b.run(recv_noop, UData::null()));
        assert!(client_b.refresh_address_topic(&topic_a));

        let mut sent = false;
        for _ in 0..400 {
            if client_b.send_to(&topic_a, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "send_to should succeed once routes connect");

        for _ in 0..500 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "peer A should receive ping"
        );

        drop(client_b);
        drop(client_a);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
        crate::store::postgres::test_reset_tables_inner(&url);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn isolated_sqlite_peer_addr_opens_routes_from_hello_ack() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_peer_addr_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_a = dir.join("a.sqlite");
        let db_b = dir.join("b.sqlite");
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_a = format!("127.0.0.1:{}", free_port());
        let addr_b = format!("127.0.0.1:{}", free_port());
        let topic_a = "topic_a_peer_addr";

        // A knows nothing about B; B knows A by address only.
        let client_a = Client::new_sqlite(
            "unique_a_peer_addr",
            topic_a,
            &addr_a,
            db_a.to_str().unwrap(),
        )
        .expect("client_a");
        let flag_a = Box::into_raw(Box::new(AtomicBool::new(false)));
        assert!(client_a.run(
            recv_ping_flag,
            UData(flag_a as *mut libc::c_void),
        ));

        let client_b = Client::new_sqlite(
            "unique_b_peer_addr",
            "topic_b_peer_addr",
            &addr_b,
            db_b.to_str().unwrap(),
        )
        .expect("client_b");
        assert!(!client_b.add_peer_addr(""), "empty peer address");
        assert!(client_b.add_peer_addr(&addr_a));
        assert!(client_b.add_peer_addr(&addr_a), "a repeated address is accepted");
        let flag_b = Box::into_raw(Box::new(AtomicBool::new(false)));
        assert!(client_b.run(
            recv_ping_flag,
            UData(flag_b as *mut libc::c_void),
        ));
        assert!(!client_b.add_peer_addr(&addr_a), "peer address after run");

        let mut sent = false;
        for _ in 0..400 {
            // Isolated files: A's acks never reach B's store, so at-most-once only.
            if client_b.send_to(topic_a, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "route to the peer address was not opened");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !unsafe { &*flag_a }.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "ping over the peer address was not delivered"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(unsafe { Box::from_raw(flag_a) });

        // Reverse: A learned B (name, address, topics) from B's hello.
        let mut sent_back = false;
        for _ in 0..400 {
            if client_a.send_to("topic_b_peer_addr", b"ping", false) {
                sent_back = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent_back, "reverse route from the peer's hello was not opened");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !unsafe { &*flag_b }.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "reverse ping was not delivered"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(unsafe { Box::from_raw(flag_b) });
        client_a.stop();
        client_b.stop();
    }

    #[cfg(feature = "sqlite")]
    #[test]
    /// The sender starts while its peer is down. Nothing is known about the peer then; the
    /// first send after the peer comes up greets it itself and goes through.
    fn isolated_sqlite_peer_up_after_sender_run() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_late_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let db_l = dir.join("l.sqlite");
        let topic_l = "topic_iso_late";
        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_s = format!("127.0.0.1:{}", free_port());
        let addr_l = format!("127.0.0.1:{}", free_port());

        let sender = Client::new_sqlite("unique_s_late", "topic_iso_late_s", &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&addr_l));
        assert!(sender.run(recv_noop, UData::null()));
        assert!(
            !sender.send_to(topic_l, b"ping", false),
            "the peer is down: its topics are unknown, nothing to send to"
        );

        let listener = Client::new_sqlite("unique_l_late", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener");
        assert!(listener.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));

        let mut sent = false;
        for _ in 0..400 {
            // Isolated DB paths: the listener's acks live in its own file; at_least_once is not used.
            if sender.send_to(topic_l, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "send_to should greet the peer and succeed once it is up");

        for _ in 0..500 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "the peer should receive"
        );

        drop(listener);
        drop(sender);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn isolated_sqlite_two_clients_via_peer_addr() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_a = dir.join("a.sqlite");
        let db_b = dir.join("b.sqlite");

        let topic_a = "topic_iso_a";
        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);

        // Separate database files: each side knows only the other's address (`add_peer_addr`
        // before `run`); names, topics and keys come from the hello-ack. Both addresses are
        // picked up front, as a deployment configures them.
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_a = format!("127.0.0.1:{}", free_port());
        let addr_b = format!("127.0.0.1:{}", free_port());

        let client_a = Client::new_sqlite("unique_a_iso", topic_a, &addr_a, db_a.to_str().unwrap())
            .expect("client_a");
        assert!(client_a.add_peer_addr(&addr_b));

        assert!(client_a.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));

        let client_b = Client::new_sqlite("unique_b_iso", "topic_iso_b", &addr_b, db_b.to_str().unwrap())
            .expect("client_b");
        assert!(client_b.add_peer_addr(&addr_a));
        assert!(client_b.run(recv_noop, UData::null()));

        let mut sent = false;
        for _ in 0..400 {
            // Isolated DB paths: listener acks live in A's file; B's sender must not use at_least_once.
            if client_b.send_to(topic_a, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "send_to should succeed once routes connect");

        for _ in 0..500 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "peer A should receive"
        );

        drop(client_b);
        drop(client_a);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A peer address added with `add_peer_addr` is kept in the store under the client's
    /// `unique_name`: the next client with the same name and file greets it without a new
    /// `add_peer_addr`, the list is readable and an address can be forgotten before `run()`.
    #[cfg(feature = "sqlite")]
    #[test]
    fn saved_peer_addr_survives_the_client_and_is_listed_and_deleted() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_saved_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_a = dir.join("a.sqlite");
        let db_b = dir.join("b.sqlite");
        let topic_a = "topic_iso_saved_a";

        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);

        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_a = format!("127.0.0.1:{}", free_port());
        let addr_b = format!("127.0.0.1:{}", free_port());
        let name_b = "unique_b_saved";

        let client_a = Client::new_sqlite("unique_a_saved", topic_a, &addr_a, db_a.to_str().unwrap())
            .expect("client_a");
        assert!(client_a.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void)));

        // The first process configures the peer once.
        {
            let client_b =
                Client::new_sqlite(name_b, "topic_iso_saved_b", &addr_b, db_b.to_str().unwrap())
                    .expect("client_b");
            assert_eq!(client_b.list_peer_addrs(), Some(Vec::<String>::new()));
            assert!(!client_b.del_peer_addr(""), "empty peer address");
            assert!(client_b.add_peer_addr(&addr_a));
            assert!(client_b.add_peer_addr(&addr_a), "a repeated address is accepted");
            assert_eq!(client_b.list_peer_addrs(), Some(vec![addr_a.clone()]));
            assert!(client_b.del_peer_addr(&addr_a));
            assert!(!client_b.del_peer_addr(&addr_a), "it is not saved any more");
            assert_eq!(client_b.list_peer_addrs(), Some(Vec::<String>::new()));
            assert!(client_b.add_peer_addr(&addr_a));
        }

        // The next process: the same name and file, no `add_peer_addr`.
        let client_b = Client::new_sqlite(name_b, "topic_iso_saved_b", &addr_b, db_b.to_str().unwrap())
            .expect("client_b again");
        assert_eq!(client_b.list_peer_addrs(), Some(vec![addr_a.clone()]));
        assert!(client_b.run(recv_noop, UData::null()));
        assert!(!client_b.del_peer_addr(&addr_a), "del_peer_addr after run");
        assert_eq!(client_b.last_error(), ErrorCode::AlreadyRunning);
        assert_eq!(client_b.list_peer_addrs(), Some(vec![addr_a.clone()]), "listed while running");

        let mut sent = false;
        for _ in 0..400 {
            if client_b.send_to(topic_a, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "the saved peer is greeted on demand");
        for _ in 0..500 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(unsafe { (*raw_flag).load(Ordering::SeqCst) }, "peer A should receive");

        // The list belongs to the client's `unique_name`, not to the file.
        drop(client_b);
        let client_c = Client::new_sqlite(
            "unique_c_saved",
            "topic_iso_saved_c",
            &format!("127.0.0.1:{}", free_port()),
            db_b.to_str().unwrap(),
        )
        .expect("client_c");
        assert_eq!(client_c.list_peer_addrs(), Some(Vec::<String>::new()));

        drop(client_c);
        drop(client_a);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn isolated_sqlite_listener_restart_without_subscription_refuses_the_topic() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_restart_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let db_l = dir.join("l.sqlite");
        let topic_s = "topic_iso_rs_s";
        let topic_l = "topic_iso_rs_l";
        let t_a = "iso_rs_a";
        let t_b = "iso_rs_b";
        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = Box::into_raw(delivered);
        let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_s = format!("127.0.0.1:{}", free_port());
        let addr_l = format!("127.0.0.1:{}", free_port());

        let listener = Client::new_sqlite("unique_l_rs", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener");
        assert!(listener.subscribe(t_a));
        assert!(listener.subscribe(t_b));
        assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
        let sender = Client::new_sqlite("unique_s_rs", topic_s, &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&addr_l));
        assert!(sender.run(recv_noop, UData::null()));
        let send_until = |client: &Client, topic: &str, payload: &[u8]| {
            (0..400).any(|_| {
                if client.send_to(topic, payload, false) {
                    return true;
                }
                std::thread::sleep(Duration::from_millis(25));
                false
            })
        };
        assert!(send_until(&sender, t_a, b"a1"));
        assert!(send_until(&sender, t_b, b"b1"));
        assert!(wait_for_cond(Duration::from_secs(5), || {
            let got = delivered();
            got.iter().any(|m| m == "a1") && got.iter().any(|m| m == "b1")
        }));

        // The listener restarts without `t_b`; the sender keeps running.
        drop(listener);
        let listener = Client::new_sqlite("unique_l_rs", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener again");
        assert!(listener.subscribe(t_a));
        assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));

        // At most once: a send that raced the old connection's close is lost with it, so the
        // send is repeated until the reconnected route serves it.
        let served = (0..400).any(|_| {
            let _ = sender.send_to(t_a, b"a2", false);
            if delivered().iter().any(|m| m == "a2") {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        });
        assert!(served, "the topic kept by the listener is served again");

        // A send that raced the reconnect may be accepted and then dropped by the writer; the
        // route is refused for good once the new hello-ack is in.
        let refused = (0..400).any(|_| {
            if !sender.send_to(t_b, b"b2", false) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        });
        assert!(refused, "send_to must refuse the topic the listener no longer lists");
        assert_eq!(sender.last_error(), ErrorCode::NoAddr);
        std::thread::sleep(Duration::from_millis(300));
        let got = delivered();
        assert!(!got.iter().any(|m| m == "b2"), "nothing may reach the peer under another topic: {:?}", got);

        drop(sender);
        drop(listener);
        unsafe {
            drop(Box::from_raw(delivered_ptr));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A listener of a topic shared with another one goes away. The reconnect that follows the
    /// closed connection is refused, and the listener leaves the topic cache. `send_all` still
    /// queues a copy for it under its own `connection_key`, and the listener gets it soon after
    /// it is back: the attempts follow the growing pause, not the 10 s round.
    #[cfg(feature = "sqlite")]
    #[test]
    fn isolated_sqlite_send_all_keeps_the_listener_whose_reconnect_was_refused() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_send_all_lost_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let db_l1 = dir.join("l1.sqlite");
        let db_l2 = dir.join("l2.sqlite");
        let topic_s = "topic_sal_s";
        let topic_l1 = "topic_sal_l1";
        let topic_l2 = "topic_sal_l2";
        let t = "sal_topic";
        let got1 = Box::new(Mutex::new(Vec::<String>::new()));
        let got2 = Box::new(Mutex::new(Vec::<String>::new()));
        let got1_ptr = Box::into_raw(got1);
        let got2_ptr = Box::into_raw(got2);
        let got1 = || unsafe { (*got1_ptr).lock().unwrap().clone() };
        let got2 = || unsafe { (*got2_ptr).lock().unwrap().clone() };
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_s = format!("127.0.0.1:{}", free_port());
        // Fixed ports: the first listener comes back under the address it left.
        let addr_l1 = format!("127.0.0.1:{}", free_port());
        let addr_l2 = format!("127.0.0.1:{}", free_port());
        let start_l1 = || {
            let l1 = Client::new_sqlite("unique_sal_l1", topic_l1, &addr_l1, db_l1.to_str().unwrap())
                .expect("l1");
            assert!(l1.subscribe(t));
            assert!(l1.run(collect_msgs_cb, UData(got1_ptr as *mut libc::c_void)));
            l1
        };

        let l2 = Client::new_sqlite("unique_sal_l2", topic_l2, &addr_l2, db_l2.to_str().unwrap())
            .expect("l2");
        assert!(l2.subscribe(t));
        assert!(l2.run(collect_msgs_cb, UData(got2_ptr as *mut libc::c_void)));
        let l1 = start_l1();
        let sender = Client::new_sqlite("unique_sal_s", topic_s, &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&addr_l1));
        assert!(sender.add_peer_addr(&addr_l2));
        assert!(sender.run(recv_noop, UData::null()));
        assert!(sender.send_all(t, b"warm", true));
        assert!(wait_for_cond(Duration::from_secs(5), || {
            got1().iter().any(|m| m == "warm") && got2().iter().any(|m| m == "warm")
        }));

        // The write to the closed connection is what notices the restart; the reconnect that
        // follows it finds no listener and drops l1 from the cache of the topic (l2 stays).
        drop(l1);
        assert!(sender.send_all(t, b"first", true));
        std::thread::sleep(Duration::from_millis(400));
        assert!(sender.send_all(t, b"second", true));

        let l1 = start_l1();
        let restarted = std::time::Instant::now();
        assert!(
            wait_for_cond(Duration::from_secs(10), || {
                let got = got1();
                got.iter().any(|m| m == "first") && got.iter().any(|m| m == "second")
            }),
            "both copies reach the restarted listener, got {:?}",
            got1()
        );
        assert!(
            restarted.elapsed() < Duration::from_secs(6),
            "delivered by the backoff retries, not by the 10 s round: took {:?}",
            restarted.elapsed()
        );
        assert!(wait_for_cond(Duration::from_secs(5), || {
            let got = got2();
            got.iter().any(|m| m == "first") && got.iter().any(|m| m == "second")
        }));

        drop(sender);
        drop(l1);
        drop(l2);
        unsafe {
            drop(Box::from_raw(got1_ptr));
            drop(Box::from_raw(got2_ptr));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A peer that answers the hello and drops the connection a little later — later than the
    /// first pause, so that each of its connections used to start the schedule over — is
    /// reconnected by the growing pause: a few times in the first seconds, then once per
    /// periodic round; not several times a second for as long as it goes on.
    #[cfg(feature = "sqlite")]
    #[test]
    fn sender_backs_off_from_a_peer_that_drops_its_connection_shortly_after_hello() {
        use std::io::{Read, Write};
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_flap_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let addr_s = format!(
            "127.0.0.1:{}",
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        );
        // The peer: a hello-ack with `t_flap`, then the socket is closed after a short life.
        const LIFE: Duration = Duration::from_millis(150);
        let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer_addr = peer.local_addr().unwrap().to_string();
        let accepted = Arc::new(Mutex::new(Vec::<std::time::Instant>::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let peer_thread = {
            let (stop, accepted, peer_addr) = (stop.clone(), accepted.clone(), peer_addr.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok((mut tcp, _)) = peer.accept() else {
                        continue;
                    };
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    accepted
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(std::time::Instant::now());
                    tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                    if tcp.read_exact(&mut hello).is_err() {
                        continue;
                    }
                    let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                    assert!(ack.push_topic(70, "t_flap"));
                    let mut wire = Vec::new();
                    ack.encode(&mut wire);
                    if tcp.write_all(&wire).is_err() {
                        continue;
                    }
                    std::thread::sleep(LIFE);
                    drop(tcp);
                }
            })
        };
        let sender = Client::new_sqlite("unique_flap_s", "topic_flap_s", &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&peer_addr));
        assert!(sender.run(recv_noop, UData::null()));
        // An at-least-once message that waits for its ack: it is what makes the sender notice
        // the closed connection and reconnect, again after every reconnect.
        let taken = (0..40).any(|_| {
            if sender.send_to("t_flap", b"alo", true) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        });
        assert!(taken, "the peer takes the route");
        let t0 = accepted.lock().unwrap_or_else(|e| e.into_inner())[0];
        const WINDOW: Duration = Duration::from_secs(3);
        // Traffic while the peer flaps: a close is noticed by the next write (an idle connection
        // is looked at once a second only), so every close of the peer is handled at once.
        while std::time::Instant::now() < t0 + WINDOW {
            let _ = sender.send_to("t_flap", b"m", false);
            std::thread::sleep(Duration::from_millis(10));
        }
        let times: Vec<std::time::Instant> = {
            let times = accepted.lock().unwrap_or_else(|e| e.into_inner());
            times
                .iter()
                .copied()
                .take_while(|t| *t - t0 < WINDOW)
                .collect()
        };

        // The first entry is the hello on demand; the connection of the stream follows it (the
        // peer serves one connection at a time). Then the closes of the peer, 150 ms apart, get
        // 100, 200, 400 ms, ... between the close and the reconnect: about 0.4, 0.75, 1.3, 2.1 s
        // on this peer, the next one behind the window. Without the pause across these
        // connections: every 150 ms, about 18.
        assert!(
            times.len() <= 7,
            "{} connections in {:?}, at {:?} from the first one",
            times.len(),
            WINDOW,
            times.iter().map(|t| (*t - t0).as_millis()).collect::<Vec<_>>()
        );
        let first = Duration::from_millis(crate::settings::SENDER_RECONNECT_BACKOFF_MS);
        for (i, gap) in times.windows(2).map(|w| w[1] - w[0]).skip(1).take(5).enumerate() {
            let pause = first * (1u32 << i).min(16);
            assert!(
                gap >= LIFE + pause,
                "connection {} came {:?} after the one before: its life {:?} and pause {:?}",
                i + 3,
                gap,
                LIFE,
                pause
            );
        }

        drop(sender);
        stop.store(true, Ordering::SeqCst);
        let _ = std::net::TcpStream::connect(&peer_addr);
        peer_thread.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Messages taken while the peer is away reach its new session only under the topics it
    /// lists now: the others are dropped with one status each, under the topic of the message,
    /// and nothing of them stays in the queue.
    #[cfg(feature = "sqlite")]
    #[test]
    fn messages_taken_while_the_peer_is_away_are_dropped_under_their_own_topic() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_drop_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let db_l = dir.join("l.sqlite");
        let topic_s = "topic_iso_drop_s";
        let topic_l = "topic_iso_drop_l";
        let t_a = "iso_drop_a";
        let t_b = "iso_drop_b";
        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = Box::into_raw(delivered);
        let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = Box::into_raw(statuses);
        let statuses = || unsafe { (*statuses_ptr).lock().unwrap().clone() };
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_s = format!("127.0.0.1:{}", free_port());
        let addr_l = format!("127.0.0.1:{}", free_port());

        let listener = Client::new_sqlite("unique_l_drop", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener");
        assert!(listener.subscribe(t_a));
        assert!(listener.subscribe(t_b));
        assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
        let sender = Client::new_sqlite("unique_s_drop", topic_s, &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&addr_l));
        sender.set_status_cb(Some(collect_status_cb), UData(statuses_ptr as *mut libc::c_void));
        assert!(sender.run(recv_noop, UData::null()));
        let send_until = |client: &Client, topic: &str, payload: &[u8]| {
            (0..400).any(|_| {
                if client.send_to(topic, payload, false) {
                    return true;
                }
                std::thread::sleep(Duration::from_millis(25));
                false
            })
        };
        assert!(send_until(&sender, t_a, b"a1"));
        assert!(send_until(&sender, t_b, b"b1"));
        assert!(wait_for_cond(Duration::from_secs(5), || {
            let got = delivered();
            got.iter().any(|m| m == "a1") && got.iter().any(|m| m == "b1")
        }));

        // The listener is gone from its address. An idle connection is not polled: the sender
        // notices the loss on its next write, closes the stream and fails to reconnect. Until a
        // hello-ack decides, the route takes messages again.
        drop(listener);
        let route_lost =
            || statuses().iter().filter(|s| s.0 == crate::status::LNR_SENDER_ROUTE_LOST).count();
        let before = route_lost();
        assert!(send_until(&sender, t_b, b"probe"), "the dead stream still takes a message");
        assert!(
            wait_for_cond(Duration::from_secs(5), || route_lost() > before),
            "the closed connection is reported: {:?}",
            statuses()
        );
        std::thread::sleep(Duration::from_millis(500));
        const QUEUED: usize = 20;
        for i in 0..QUEUED {
            assert!(
                sender.send_to(t_b, format!("drop{}", i).as_bytes(), false),
                "taken while the peer is away"
            );
        }
        assert!(
            sender.send_to(t_b, b"drop_once", true),
            "an at-least-once message is taken as well"
        );

        // The listener is back without `t_b`: every queued message is dropped under its own topic.
        let listener = Client::new_sqlite("unique_l_drop", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener again");
        assert!(listener.subscribe(t_a));
        assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
        let drops = || -> Vec<(String, String)> {
            statuses()
                .into_iter()
                .filter(|s| s.0 == crate::status::LNR_SENDER_SEND_ERROR)
                .map(|s| (s.1.clone(), s.2.clone()))
                .collect()
        };
        assert!(
            wait_for_cond(Duration::from_secs(15), || drops().len() >= QUEUED + 1),
            "one status per dropped message: {:?}",
            statuses()
        );
        std::thread::sleep(Duration::from_millis(300));
        let taken = drops();
        assert_eq!(taken.len(), QUEUED + 1, "{:?}", taken);
        assert!(
            taken.iter().all(|(topic, _)| topic == t_b),
            "every status is under the topic of its message: {:?}",
            taken
        );
        // A status names its message by number: the queued messages form one unbroken run.
        let mut numbers: Vec<u64> = taken
            .iter()
            .map(|(_, msg)| {
                msg.strip_prefix("message #")
                    .and_then(|rest| rest.split(' ').next())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or_else(|| panic!("unexpected status text: {:?}", msg))
            })
            .collect();
        numbers.sort_unstable();
        assert_eq!(
            numbers.iter().collect::<std::collections::HashSet<_>>().len(),
            QUEUED + 1,
            "one status per message: {:?}",
            taken
        );
        assert!(
            numbers.windows(2).all(|w| w[1] == w[0] + 1),
            "the queued messages in a row: {:?}",
            numbers
        );
        assert!(
            !delivered().iter().any(|m| m.starts_with("drop")),
            "nothing reaches the peer: {:?}",
            delivered()
        );

        // `t_b` is accepted again: a new message goes through, the dropped ones are not resent.
        assert!(listener.subscribe(t_b));
        assert!(send_until(&sender, t_b, b"after"));
        assert!(wait_for_cond(Duration::from_secs(5), || delivered().iter().any(|m| m == "after")));
        std::thread::sleep(Duration::from_millis(300));
        let got = delivered();
        assert!(
            !got.iter().any(|m| m.starts_with("drop")),
            "the queue kept nothing of the dropped messages: {:?}",
            got
        );
        assert_eq!(drops().len(), taken.len(), "no message is dropped twice");

        drop(sender);
        drop(listener);
        unsafe {
            drop(Box::from_raw(delivered_ptr));
            drop(Box::from_raw(statuses_ptr));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `run()` does not start while the saved peer addresses cannot be read: the client would
    /// run without the peers it was configured with. The catalog entry is released, and the
    /// same client starts once the store is repaired.
    #[cfg(feature = "sqlite")]
    #[test]
    fn run_does_not_start_while_saved_peer_addresses_cannot_be_read() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_run_peers_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("c.sqlite");
        let topic = "topic_run_peers";
        let client = Client::new_sqlite("unique_run_peers", topic, "127.0.0.1:0", db.to_str().unwrap())
            .expect("client");
        assert!(client.add_peer_addr("127.0.0.1:1"));
        // A neighbour on the same file sees the catalog of the client under test.
        let probe = Client::new_sqlite("unique_run_probe", "topic_run_probe", "127.0.0.1:0", db.to_str().unwrap())
            .expect("probe");
        assert!(probe.run(recv_noop, UData::null()));
        assert!(!probe.refresh_address_topic(topic), "not registered before `run`");

        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("DROP TABLE peer_addr").unwrap();
        drop(conn);
        assert!(!client.run(recv_noop, UData::null()));
        assert_eq!(client.last_error(), ErrorCode::Store);
        assert!(
            client.last_error_message().contains("saved peer addresses"),
            "{}",
            client.last_error_message()
        );
        assert!(!client.is_running());
        assert_eq!(client.published_addr(), None);
        assert!(
            !probe.refresh_address_topic(topic),
            "a start that did not happen leaves the client out of the catalog"
        );

        // The store is repaired: the same client starts.
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE peer_addr (client_name TEXT NOT NULL, addr TEXT NOT NULL, \
             PRIMARY KEY (client_name, addr))",
        )
        .unwrap();
        drop(conn);
        assert!(client.add_peer_addr("127.0.0.1:1"));
        assert!(client.run(recv_noop, UData::null()), "{}", client.last_error_message());
        assert!(client.is_running());
        assert!(client.published_addr().is_some());
        assert!(probe.refresh_address_topic(topic), "registered once running");

        drop(client);
        drop(probe);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// More topics than the old fixed hello-ack could carry, and one subscribed after the
    /// sender first learned the peer: a sender that starts later routes to all of them.
    #[cfg(feature = "sqlite")]
    #[test]
    fn isolated_sqlite_sender_sees_topic_subscribed_after_its_first_hello() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_fly_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let db_l = dir.join("l.sqlite");
        let topic_s = "topic_iso_fly_s";
        let topic_l = "topic_iso_fly_l";
        let topics: Vec<String> = (0..20).map(|i| format!("iso_fly_{}", i)).collect();
        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = Box::into_raw(delivered);
        let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let addr_s = format!("127.0.0.1:{}", free_port());
        let addr_l = format!("127.0.0.1:{}", free_port());

        let listener = Client::new_sqlite("unique_l_fly", topic_l, &addr_l, db_l.to_str().unwrap())
            .expect("listener");
        for topic in &topics[..19] {
            assert!(listener.subscribe(topic));
        }
        assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
        // `t19` is subscribed on the fly, after the peer is up.
        assert!(listener.subscribe(&topics[19]));

        let sender = Client::new_sqlite("unique_s_fly", topic_s, &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&addr_l));
        assert!(sender.run(recv_noop, UData::null()));
        for (i, topic) in topics.iter().enumerate() {
            let sent = (0..400).any(|_| {
                if sender.send_to(topic, format!("m{}", i).as_bytes(), false) {
                    return true;
                }
                std::thread::sleep(Duration::from_millis(25));
                false
            });
            assert!(sent, "topic {} must be routable", topic);
        }
        let expected = topics.len();
        assert!(
            wait_for_cond(Duration::from_secs(10), || delivered().len() >= expected),
            "expected {} messages, got {:?}",
            expected,
            delivered()
        );
        for i in 0..expected {
            assert!(delivered().iter().any(|m| *m == format!("m{}", i)), "m{} is missing", i);
        }

        drop(sender);
        drop(listener);
        unsafe {
            drop(Box::from_raw(delivered_ptr));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A peer that takes the connection but never answers costs its hello timeouts once;
    /// the next ask for an unknown topic does not wait for them again.
    #[cfg(feature = "sqlite")]
    #[test]
    fn hello_to_a_peer_that_never_answers_is_throttled() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_iso_slow_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        // Accepted by the backlog, never read: no hello-ack.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr_s = {
            let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            format!("127.0.0.1:{}", bound.local_addr().unwrap().port())
        };
        let sender = Client::new_sqlite("unique_s_slow", "topic_slow_s", &addr_s, db_s.to_str().unwrap())
            .expect("sender");
        assert!(sender.add_peer_addr(&silent.local_addr().unwrap().to_string()));
        assert!(sender.run(recv_noop, UData::null()));

        let started = std::time::Instant::now();
        assert!(!sender.send_to("topic_nobody_lists", b"x", false));
        let first = started.elapsed();
        let started = std::time::Instant::now();
        assert!(!sender.send_to("topic_nobody_lists", b"x", false));
        let second = started.elapsed();
        assert_eq!(sender.last_error(), ErrorCode::NoAddr);
        assert!(first >= Duration::from_millis(500), "the first ask waits the hello timeouts: {:?}", first);
        assert!(second < Duration::from_millis(500), "the second ask does not: {:?}", second);

        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "redis")]
    fn liner_test_redis_url() -> Option<String> {
        let url = std::env::var("LINER_TEST_REDIS_URL")
            .unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
        let pid = std::process::id();
        let topic = format!("__redis_probe_{pid}");
        let client = Client::new_redis(
            &format!("__redis_probe_{pid}"),
            &topic,
            "127.0.0.1:0",
            &url,
        )?;
        if !client.run(recv_noop, UData::null()) {
            return None;
        }
        drop(client);
        Some(url)
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_send_to_fails_after_runtime_unsubscribe() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_unsub_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let sub_topic = format!("topic_sub_rt_{}", std::process::id());

        let listener = Client::new_sqlite(
            &format!("listener_{}", std::process::id()),
            &format!("topic_l_{}", std::process::id()),
            "127.0.0.1:0",
            db,
        )
        .expect("listener");
        assert!(listener.run(recv_noop, UData::null()));
        assert!(listener.subscribe(&sub_topic));

        let sender = Client::new_sqlite(
            &format!("sender_{}", std::process::id()),
            &format!("topic_s_{}", std::process::id()),
            "127.0.0.1:0",
            db,
        )
        .expect("sender");
        assert!(sender.run(recv_noop, UData::null()));
        assert!(sender.refresh_address_topic(&sub_topic));
        assert!(sender.send_to(&sub_topic, b"one", true));

        assert!(listener.unsubscribe(&sub_topic));
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !sender.refresh_address_topic(&sub_topic),
            "store should have no subscribers after unsubscribe"
        );
        assert!(
            !sender.send_to(&sub_topic, b"two", true),
            "send_to should fail when topic has no subscribers"
        );

        drop(listener);
        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_unsubscribe_clears_offline_sender_routes() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_unsub_off_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let pid = std::process::id();
        let sub_topic = format!("topic_sub_off_{pid}");
        let sender_name = format!("sender_off_{pid}");
        let sender_topic = format!("topic_s_off_{pid}");

        let listener = Client::new_sqlite(
            &format!("listener_off_{pid}"),
            &format!("topic_l_off_{pid}"),
            "127.0.0.1:0",
            db,
        )
        .expect("listener");
        assert!(listener.run(recv_noop, UData::null()));
        assert!(listener.subscribe(&sub_topic));

        let sender = Client::new_sqlite(&sender_name, &sender_topic, "127.0.0.1:0", db)
            .expect("sender");
        assert!(sender.run(recv_noop, UData::null()));
        assert!(sender.refresh_address_topic(&sub_topic));
        assert!(sender.send_to(&sub_topic, b"one", true));

        // Sender goes offline before listener unsubscribes, so it misses the internal event.
        assert!(sender.stop());
        assert!(listener.unsubscribe(&sub_topic));

        // Store route for the offline sender must already be cleared.
        let mut inspect = crate::store::sqlite::Sqlite::new(&sender_name, db).unwrap();
        inspect.set_source_topic(&sender_topic);
        let routes = inspect.get_listeners_of_sender().unwrap();
        assert!(
            !routes.iter().any(|(_, t)| t == &sub_topic),
            "offline sender still has unsubscribed route: {:?}",
            routes
        );

        drop(inspect);
        drop(listener);
        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_send_after_listener_restart_delivers() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_reconn_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let pid = std::process::id();
        let listener_topic = format!("re_l_{pid}");
        let sender_topic = format!("re_s_{pid}");
        let name_l = format!("re_listener_{pid}");

        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);

        let listener = Client::new_sqlite(&name_l, &listener_topic, "127.0.0.1:0", db)
            .expect("listener");
        assert!(listener.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));

        let sender = Client::new_sqlite(
            &format!("re_sender_{pid}"),
            &sender_topic,
            "127.0.0.1:0",
            db,
        )
        .expect("sender");
        assert!(sender.run(recv_noop, UData::null()));
        assert!(sender.refresh_address_topic(&listener_topic));
        assert!(sender.send_to(&listener_topic, b"ping", true));
        for _ in 0..80 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "first delivery before restart"
        );

        drop(listener);
        unsafe {
            (*raw_flag).store(false, Ordering::SeqCst);
        }

        let listener = Client::new_sqlite(&name_l, &listener_topic, "127.0.0.1:0", db)
            .expect("listener restart");
        assert!(listener.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));
        assert!(sender.refresh_address_topic(&listener_topic));
        let mut sent = false;
        for _ in 0..80 {
            if sender.send_to(&listener_topic, b"ping", true) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(sent, "send after listener restart");
        for _ in 0..80 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "delivery after listener restart (handshake CString / topic_from)"
        );

        drop(listener);
        drop(sender);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn apply_internal_channel_event_ignores_invalid_json() {
        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let topic = format!("int_invalid_{pid}");
        let client = Client::new_sqlite(
            &format!("int_invalid_{pid}"),
            &topic,
            "127.0.0.1:0",
            ":memory:",
        )
        .expect("client");
        assert!(client.run(recv_noop, UData::null()));
        apply_internal_channel_event(&client, b"not-json");
        apply_internal_channel_event(&client, br#"{"topic":"x"}"#);
        drop(client);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn apply_internal_channel_event_unsubscribed_passes_peer_addr_to_store() {
        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let topic = format!("int_unsub_{pid}");
        let client = Client::new_sqlite(
            &format!("int_unsub_{pid}"),
            &topic,
            "127.0.0.1:0",
            ":memory:",
        )
        .expect("client");
        assert!(client.run(recv_noop, UData::null()));

        {
            let mut db = client.db.lock().unwrap();
            db.save_listener_for_sender("127.0.0.1:1001", "news", "").unwrap();
            db.save_listener_for_sender("127.0.0.1:1002", "news", "").unwrap();
            db.save_listener_for_sender("127.0.0.1:1003", "news", "peer2").unwrap();
        }

        // Event with addr removes only the matching peer's unnamed row.
        apply_internal_channel_event(
            &client,
            br#"{"event":"unsubscribed","client":"peer1","topic":"news","addr":"127.0.0.1:1001"}"#,
        );
        let after_first = client.db.lock().unwrap().get_listeners_of_sender().unwrap();
        assert_eq!(
            after_first,
            vec![
                ("127.0.0.1:1002".to_string(), "news".to_string()),
                ("127.0.0.1:1003".to_string(), "news".to_string()),
            ]
        );

        // Older peer event without addr removes named rows only and preserves unnamed rows.
        apply_internal_channel_event(
            &client,
            br#"{"event":"unsubscribed","client":"peer2","topic":"news"}"#,
        );
        let after_second = client.db.lock().unwrap().get_listeners_of_sender().unwrap();
        assert_eq!(
            after_second,
            vec![("127.0.0.1:1002".to_string(), "news".to_string())]
        );

        drop(client);
    }

    extern "C" fn recv_track_user_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            if !udata.is_null() {
                (*(udata as *const AtomicBool)).store(true, Ordering::SeqCst);
            }
        }
    }

    #[cfg(feature = "redis")]
    #[test]
    fn client_receive_wrapper_routes_internal_channel_without_user_cb() {
        let _run_lock = client_run_test_lock();
        let Some(url) = liner_test_redis_url() else {
            eprintln!("skip client_receive_wrapper_routes_internal_channel_without_user_cb: redis unavailable");
            return;
        };
        let pid = std::process::id();
        let topic = format!("int_wrap_{pid}");
        let client = Client::new_redis(
            &format!("int_wrap_{pid}"),
            &topic,
            "127.0.0.1:0",
            &url,
        )
        .expect("client");
        let called = Box::new(AtomicBool::new(false));
        let raw_called = Box::into_raw(called);
        assert!(client.run(
            recv_track_user_cb,
            UData(raw_called as *mut libc::c_void),
        ));

        let client_ptr = &*client as *const ClientRepr as *mut libc::c_void;
        let internal_to = std::ffi::CString::new(INTERNAL_CHANNEL_TOPIC).unwrap();
        let app_to = std::ffi::CString::new(topic.as_str()).unwrap();
        let from = std::ffi::CString::new("peer").unwrap();
        let internal_data =
            br#"{"event":"subscribed","client":"peer","topic":"some_topic"}"#;

        unsafe {
            (*raw_called).store(false, Ordering::SeqCst);
        }
        client_receive_wrapper(
            internal_to.as_ptr(),
            from.as_ptr(),
            internal_data.as_ptr(),
            internal_data.len(),
            client_ptr,
        );
        assert!(
            !unsafe { (*raw_called).load(Ordering::SeqCst) },
            "internal channel must not invoke user callback"
        );

        unsafe {
            (*raw_called).store(false, Ordering::SeqCst);
        }
        let app_data = b"hi";
        client_receive_wrapper(
            app_to.as_ptr(),
            from.as_ptr(),
            app_data.as_ptr(),
            app_data.len(),
            client_ptr,
        );
        assert!(
            unsafe { (*raw_called).load(Ordering::SeqCst) },
            "regular messages must still invoke user callback"
        );

        drop(client);
        unsafe {
            drop(Box::from_raw(raw_called));
        }
    }

    #[cfg(feature = "redis")]
    #[test]
    fn internal_client_connected_not_delivered_to_self() {
        let _run_lock = client_run_test_lock();
        let Some(url) = liner_test_redis_url() else {
            eprintln!("skip internal_client_connected_not_delivered_to_self: redis unavailable");
            return;
        };
        let pid = std::process::id();
        let topic = format!("int_solo_{pid}");
        let called = Box::new(AtomicBool::new(false));
        let raw_called = Box::into_raw(called);

        let client = Client::new_redis(
            &format!("int_solo_{pid}"),
            &topic,
            "127.0.0.1:0",
            &url,
        )
        .expect("client");
        assert!(client.run(
            recv_track_user_cb,
            UData(raw_called as *mut libc::c_void),
        ));

        for _ in 0..50 {
            if unsafe { (*raw_called).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !unsafe { (*raw_called).load(Ordering::SeqCst) },
            "client_connected on run must not reach own user callback"
        );

        drop(client);
        unsafe {
            drop(Box::from_raw(raw_called));
        }
    }

    #[cfg(feature = "redis")]
    #[test]
    fn redis_internal_channel_peer_address_without_manual_refresh() {
        let _run_lock = client_run_test_lock();
        let Some(url) = liner_test_redis_url() else {
            eprintln!("skip redis_internal_channel_peer_address_without_manual_refresh: redis unavailable");
            return;
        };
        let pid = std::process::id();
        let topic_a = format!("int_peer_a_{pid}");
        let topic_b = format!("int_peer_b_{pid}");
        let flag = Box::new(AtomicBool::new(false));
        let raw_flag = Box::into_raw(flag);

        let client_a = Client::new_redis(
            &format!("int_peer_a_{pid}"),
            &topic_a,
            "127.0.0.1:0",
            &url,
        )
        .expect("client_a");
        assert!(client_a.run(recv_noop, UData::null()));

        let client_b = Client::new_redis(
            &format!("int_peer_b_{pid}"),
            &topic_b,
            "127.0.0.1:0",
            &url,
        )
        .expect("client_b");
        assert!(client_b.run(
            recv_ping_flag,
            UData(raw_flag as *mut libc::c_void),
        ));

        let mut sent = false;
        for _ in 0..400 {
            if client_a.send_to(&topic_b, b"ping", false) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(
            sent,
            "client_a should reach client_b via address cache updated from internal channel"
        );

        for _ in 0..500 {
            if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            unsafe { (*raw_flag).load(Ordering::SeqCst) },
            "client_b should receive ping"
        );

        drop(client_b);
        drop(client_a);
        unsafe {
            drop(Box::from_raw(raw_flag));
        }
    }

    struct StatusCapture {
        kinds: Mutex<Vec<(i32, String, String)>>,
    }

    extern "C" fn status_capture_cb(
        kind: i32,
        topic: *const i8,
        peer: *const i8,
        _message: *const i8,
        udata: *mut libc::c_void,
    ) {
        if udata.is_null() {
            return;
        }
        let topic = if topic.is_null() {
            String::new()
        } else {
            unsafe { CStr::from_ptr(topic).to_string_lossy().into_owned() }
        };
        let peer = if peer.is_null() {
            String::new()
        } else {
            unsafe { CStr::from_ptr(peer).to_string_lossy().into_owned() }
        };
        let cap = unsafe { &*(udata as *const StatusCapture) };
        if let Ok(mut g) = cap.kinds.lock() {
            g.push((kind, topic, peer));
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_cb_skips_unrelated_peer_events() {
        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let topic = format!("st_unrel_{pid}");
        let client = Client::new_sqlite(
            &format!("st_unrel_{pid}"),
            &topic,
            "127.0.0.1:0",
            ":memory:",
        )
        .expect("client");
        let capture = Box::new(StatusCapture {
            kinds: Mutex::new(Vec::new()),
        });
        let raw = Box::into_raw(capture);
        client.set_status_cb(
            Some(status_capture_cb),
            UData(raw as *mut libc::c_void),
        );
        assert!(client.run(recv_noop, UData::null()));

        let payload = br#"{"event":"client_disconnected","client":"other","topic":"not_related_topic"}"#;
        apply_internal_channel_event(&client, payload);
        assert!(
            unsafe { (*raw).kinds.lock().unwrap().is_empty() },
            "unrelated peer events must not reach status callback"
        );

        drop(client);
        unsafe {
            drop(Box::from_raw(raw));
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_cb_emits_related_peer_disconnect() {
        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let topic = format!("st_rel_{pid}");
        let peer_topic = format!("st_peer_{pid}");
        let client = Client::new_sqlite(
            &format!("st_rel_{pid}"),
            &topic,
            "127.0.0.1:0",
            ":memory:",
        )
        .expect("client");
        let capture = Box::new(StatusCapture {
            kinds: Mutex::new(Vec::new()),
        });
        let raw = Box::into_raw(capture);
        client.set_status_cb(
            Some(status_capture_cb),
            UData(raw as *mut libc::c_void),
        );
        assert!(client.run(recv_noop, UData::null()));
        client.lock_state().related_topics.insert(peer_topic.clone());

        let payload = format!(
            r#"{{"event":"client_disconnected","client":"peer_x","topic":"{peer_topic}"}}"#
        );
        apply_internal_channel_event(&client, payload.as_bytes());
        let events = unsafe { (*raw).kinds.lock().unwrap().clone() };
        assert!(
            events.iter().any(|(k, t, p)| {
                *k == crate::LNR_PEER_DISCONNECTED && t == &peer_topic && p == "peer_x"
            }),
            "expected PEER_DISCONNECTED for related topic, got {:?}",
            events
        );

        drop(client);
        unsafe {
            drop(Box::from_raw(raw));
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_cb_route_lost_on_unreachable_peer() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_route_lost_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let pid = std::process::id();
        let listener_topic = format!("rl_l_{pid}");
        let sender_topic = format!("rl_s_{pid}");

        let listener = Client::new_sqlite(
            &format!("rl_listener_{pid}"),
            &listener_topic,
            "127.0.0.1:0",
            db,
        )
        .expect("listener");
        assert!(listener.run(recv_noop, UData::null()));
        let peer_addr = listener.bound_listen_addr().unwrap().to_string();

        let sender = Client::new_sqlite(
            &format!("rl_sender_{pid}"),
            &sender_topic,
            "127.0.0.1:0",
            db,
        )
        .expect("sender");
        let capture = Box::new(StatusCapture {
            kinds: Mutex::new(Vec::new()),
        });
        let raw = Box::into_raw(capture);
        sender.set_status_cb(
            Some(status_capture_cb),
            UData(raw as *mut libc::c_void),
        );
        assert!(sender.run(recv_noop, UData::null()));

        assert!(sender.refresh_address_topic(&listener_topic));
        assert!(sender.send_to(&listener_topic, b"hi", false));
        // Let the TCP stream establish before killing the peer.
        std::thread::sleep(Duration::from_millis(50));

        drop(listener);
        // Keep a cached route so send still enqueues to the dead TCP peer (Drop clears the store
        // catalog; without this, send_to fails before any write/reconnect → no SENDER_ROUTE_LOST).
        {
            let mut state = sender.lock_state();
            state
                .address_topic
                .insert(listener_topic.clone(), vec![peer_addr.clone()]);
            mark_related_topic(&mut state.related_topics, &listener_topic);
        }

        for _ in 0..160 {
            let _ = sender.send_to(&listener_topic, b"again", false);
            let hit = unsafe {
                (*raw).kinds.lock().unwrap().iter().any(|(k, _, _)| {
                    *k == crate::LNR_SENDER_ROUTE_LOST || *k == crate::LNR_SENDER_SEND_ERROR
                })
            };
            if hit {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let events = unsafe { (*raw).kinds.lock().unwrap().clone() };
        assert!(
            events.iter().any(|(k, _, _)| {
                *k == crate::LNR_SENDER_ROUTE_LOST || *k == crate::LNR_SENDER_SEND_ERROR
            }),
            "expected SENDER_ROUTE_LOST/SENDER_SEND_ERROR after peer drop, got {:?}; peer was {}",
            events,
            peer_addr
        );

        drop(sender);
        unsafe {
            drop(Box::from_raw(raw));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_list_addresses_sees_peer() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_list_addr_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let pid = std::process::id();
        let topic_a = format!("list_a_{pid}");
        let topic_b = format!("list_b_{pid}");
        let name_a = format!("list_peer_a_{pid}");

        let a = Client::new_sqlite(&name_a, &topic_a, "127.0.0.1:0", db).expect("a");
        assert!(a.run(recv_noop, UData::null()));

        let b = Client::new_sqlite(
            &format!("list_peer_b_{pid}"),
            &topic_b,
            "127.0.0.1:0",
            db,
        )
        .expect("b");
        assert!(b.run(recv_noop, UData::null()));

        let rows = b.list_addresses(&topic_a).expect("list");
        assert!(
            rows.iter().any(|(addr, name)| name == &name_a && !addr.is_empty()),
            "expected peer in directory, got {:?}",
            rows
        );
        assert_eq!(b.last_error(), ErrorCode::Ok);
        let empty = b.list_addresses("topic_does_not_exist_xyz").expect("empty ok");
        assert!(empty.is_empty());

        drop(b);
        drop(a);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_pending_count_after_offline_enqueue() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_pending_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let pid = std::process::id();
        let listener_topic = format!("pend_l_{pid}");
        let sender_topic = format!("pend_s_{pid}");

        let listener = Client::new_sqlite(
            &format!("pend_listener_{pid}"),
            &listener_topic,
            "127.0.0.1:0",
            db,
        )
        .expect("listener");
        assert!(listener.run(recv_noop, UData::null()));
        let peer_addr = listener.bound_listen_addr().unwrap().to_string();

        let sender = Client::new_sqlite(
            &format!("pend_sender_{pid}"),
            &sender_topic,
            "127.0.0.1:0",
            db,
        )
        .expect("sender");
        assert!(sender.run(recv_noop, UData::null()));
        assert!(sender.refresh_address_topic(&listener_topic));
        assert!(sender.send_to(&listener_topic, b"warm", true));
        std::thread::sleep(Duration::from_millis(80));

        drop(listener);
        sender
            .lock_state()
            .address_topic
            .insert(listener_topic.clone(), vec![peer_addr]);
        assert!(sender.send_to(&listener_topic, b"offline-1", true));
        assert!(sender.send_to(&listener_topic, b"offline-2", true));
        // Flush in-memory at-least-once queues into the store (Sender Drop → save_mess_to_db).
        assert!(sender.stop());

        let pending = sender.pending_count().expect("pending");
        assert!(
            pending > 0,
            "expected offline queue depth > 0 after stop flush, got {pending}"
        );
        assert_eq!(sender.last_error(), ErrorCode::Ok);

        let rows = sender.pending_by_peer().expect("by peer");
        assert!(
            rows.iter().any(|(_, _, _, c)| *c > 0),
            "expected a peer row with count > 0, got {:?}",
            rows
        );
        let sum: u64 = rows.iter().map(|(_, _, _, c)| *c).sum();
        assert_eq!(sum, pending);

        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Listener runs first, so the sender's `client_connected` creates the internal route to
    /// it before the user send: the user topic must still be persisted and reported.
    #[cfg(feature = "sqlite")]
    #[test]
    fn shared_sqlite_user_route_saved_after_internal_route() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_route_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db = db_path.to_str().unwrap();
        let pid = std::process::id();
        let listener_topic = format!("route_l_{pid}");

        let listener =
            Client::new_sqlite(&format!("route_listener_{pid}"), &listener_topic, "127.0.0.1:0", db)
                .expect("listener");
        assert!(listener.run(recv_noop, UData::null()));
        let peer_addr = listener.bound_listen_addr().unwrap().to_string();

        let sender =
            Client::new_sqlite(&format!("route_sender_{pid}"), &format!("route_s_{pid}"), "127.0.0.1:0", db)
                .expect("sender");
        assert!(sender.run(recv_noop, UData::null()));
        let routes = sender.db.lock().unwrap().get_listeners_of_sender().unwrap();
        assert!(
            routes.contains(&(peer_addr.clone(), INTERNAL_CHANNEL_TOPIC.to_string())),
            "internal route first, got {routes:?}"
        );
        assert!(sender.send_to(&listener_topic, b"warm", true));
        let routes = sender.db.lock().unwrap().get_listeners_of_sender().unwrap();
        assert!(
            routes.contains(&(peer_addr.clone(), listener_topic.clone())),
            "user route saved next to internal, got {routes:?}"
        );
        std::thread::sleep(Duration::from_millis(80));

        drop(listener);
        sender.lock_state().address_topic.remove(&listener_topic);
        // Catalog has no address any more: the at-least-once fallback finds the saved route.
        assert!(sender.send_to(&listener_topic, b"offline", true));
        assert!(sender.stop());

        let rows = sender.pending_by_peer().expect("by peer");
        assert_eq!(rows.len(), 1, "one row per peer queue, got {rows:?}");
        assert_eq!(rows[0].1, listener_topic);
        assert!(rows[0].3 > 0, "offline message queued, got {rows:?}");
        assert_eq!(sender.pending_count(), Some(rows[0].3));

        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn list_subscriptions_excludes_internal_and_related_tracks_send() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_list_sub_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let pid = std::process::id();
        let topic_a = format!("ls_a_{pid}");
        let topic_b = format!("ls_b_{pid}");
        let sub = format!("ls_sub_{pid}");

        let a = Client::new_sqlite(
            &format!("ls_a_{pid}"),
            &topic_a,
            "127.0.0.1:0",
            db,
        )
        .expect("a");
        assert!(a.run(recv_noop, UData::null()));
        assert!(a.subscribe(&sub));
        let subs = a.list_subscriptions();
        assert!(subs.contains(&sub));
        assert!(!subs.iter().any(|t| t == INTERNAL_CHANNEL_TOPIC));

        let b = Client::new_sqlite(
            &format!("ls_b_{pid}"),
            &topic_b,
            "127.0.0.1:0",
            db,
        )
        .expect("b");
        assert!(b.run(recv_noop, UData::null()));
        assert!(b.refresh_address_topic(&topic_a));
        assert!(b.send_to(&topic_a, b"x", false));
        let related = b.list_related_topics();
        assert!(related.contains(&topic_a));

        drop(b);
        drop(a);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn max_send_queue_busy_is_per_peer() {
        let _run_lock = client_run_test_lock();
        let _limits = crate::settings::test_limits_lock();
        let prev = crate::settings::max_send_queue();
        struct RestoreQueue(usize);
        impl Drop for RestoreQueue {
            fn drop(&mut self) {
                let _ = crate::settings::set_max_send_queue(self.0);
            }
        }
        let _restore = RestoreQueue(prev);

        let dir = std::env::temp_dir().join(format!(
            "liner_busy_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let pid = std::process::id();
        let topic_a = format!("busy_a_{pid}");
        let topic_b = format!("busy_b_{pid}");
        let topic_s = format!("busy_s_{pid}");

        let a = Client::new_sqlite(&format!("busy_a_{pid}"), &topic_a, "127.0.0.1:0", db)
            .expect("a");
        let b = Client::new_sqlite(&format!("busy_b_{pid}"), &topic_b, "127.0.0.1:0", db)
            .expect("b");

        assert!(a.run(recv_noop, UData::null()));
        assert!(b.run(recv_noop, UData::null()));
        let addr_a = a.bound_listen_addr().unwrap().to_string();
        let addr_b = b.bound_listen_addr().unwrap().to_string();
        let s = Client::new_sqlite(&format!("busy_s_{pid}"), &topic_s, "127.0.0.1:0", db)
            .expect("s");
        assert!(s.run(recv_noop, UData::null()));
        assert!(s.refresh_address_topic(&topic_a));
        assert!(s.refresh_address_topic(&topic_b));
        // Warm up routes while A and B are alive so `addrs_for` / `saved_routes` are populated
        // and no in-flight `client_connected` frame remains queued when we cap the queue at 1.
        assert!(s.send_to(&topic_a, b"warm_a", false));
        assert!(s.send_to(&topic_b, b"warm_b", false));
        assert!(wait_for_cond(Duration::from_secs(3), || s.send_queue_depth() == 0));

        // Keep A and B alive so no `client_disconnected` events race with the test,
        // and pause writer tasks for A and B so queued messages stay in memory.
        let _pause_write = crate::sender::test_pause_write_stream_addrs(&[&addr_a, &addr_b]);
        assert!(crate::settings::set_max_send_queue(1));

        assert!(s.send_to(&topic_a, b"q1", false), "first enqueue to A");
        assert_eq!(s.send_queue_depth(), 1);
        assert_eq!(
            s.send_queue_depth_by_peer()
                .into_iter()
                .find(|(a, _)| a == &addr_a)
                .map(|(_, n)| n),
            Some(1)
        );
        assert!(!s.send_to(&topic_a, b"q2", false), "second to A should be busy");
        assert_eq!(s.last_error(), ErrorCode::Busy);
        assert_eq!(s.send_queue_depth(), 1, "busy must not grow A's queue");
        assert!(
            s.send_to(&topic_b, b"qb", false),
            "peer B must accept while A is at cap"
        );

        drop(_pause_write);
        drop(s);
        drop(a);
        drop(b);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn topic_bind_advertise_getters() {
        let dir = std::env::temp_dir().join(format!(
            "liner_getters_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("g.sqlite");
        let db = db.to_str().unwrap();
        let topic = format!("g_topic_{}", std::process::id());
        let c = Client::new_sqlite("g_client", &topic, "127.0.0.1:0", db).expect("c");
        assert_eq!(c.topic(), topic.as_str());
        assert_eq!(c.bind_addr(), "127.0.0.1:0");
        assert!(c.advertise_addr().is_none());
        assert!(c.set_advertise_addr(Some("127.0.0.1:9")));
        assert_eq!(c.advertise_addr().as_deref(), Some("127.0.0.1:9"));
        assert!(c.set_advertise_addr(None));
        assert!(c.advertise_addr().is_none());
        assert_eq!(c.send_queue_depth(), 0);
        assert!(c.send_queue_depth_by_peer().is_empty());
        drop(c);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    extern "C" fn collect_msgs_cb(
        _to: *const i8,
        _from: *const i8,
        data: *const u8,
        dsize: usize,
        udata: *mut libc::c_void,
    ) {
        if udata.is_null() || data.is_null() {
            return;
        }
        let log = unsafe { &*(udata as *const Mutex<Vec<String>>) };
        let bytes = unsafe { std::slice::from_raw_parts(data, dsize) };
        if let Ok(s) = std::str::from_utf8(bytes) {
            log.lock().unwrap().push(s.to_string());
        }
    }

    #[cfg(feature = "sqlite")]
    extern "C" fn collect_status_cb(
        kind: i32,
        topic: *const i8,
        _peer: *const i8,
        message: *const i8,
        udata: *mut libc::c_void,
    ) {
        if udata.is_null() {
            return;
        }
        let log = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String)>>) };
        let topic_s = if topic.is_null() {
            String::new()
        } else {
            unsafe { std::ffi::CStr::from_ptr(topic) }
                .to_string_lossy()
                .into_owned()
        };
        let msg_s = if message.is_null() {
            String::new()
        } else {
            unsafe { std::ffi::CStr::from_ptr(message) }
                .to_string_lossy()
                .into_owned()
        };
        log.lock().unwrap_or_else(|e| e.into_inner()).push((kind, topic_s, msg_s));
    }

    #[cfg(feature = "sqlite")]
    fn wait_for_cond(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if pred() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        pred()
    }

    #[cfg(feature = "sqlite")]
    fn panic_test_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "liner_panic_{}_{}_{}",
            tag,
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_wdelay_persists_queued_messages_and_marks_not_running() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("wdelay");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_wd_rx";
        let tx_topic = "p_wd_tx";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite("p_wd_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite("p_wd_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
        tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"warmup", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "warmup")
        }));
        delivered.lock().unwrap().clear();

        let _inject = crate::sender::test_inject_wdelay_panic();
        let mut accepted = Vec::new();
        for i in 0..3 {
            let payload = format!("m{i}");
            if tx.send_to(rx_topic, payload.as_bytes(), true) {
                accepted.push(payload);
            }
        }
        assert!(!accepted.is_empty(), "at least one message must be accepted before panic");

        assert!(
            wait_for_cond(Duration::from_secs(3), || {
                !tx.is_running()
                    && statuses
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(k, _, m)| *k == crate::status::LNR_SENDER_SEND_ERROR && m.contains("panicked"))
            }),
            "expected wdelay panic status and is_running == false"
        );
        assert!(!tx.send_to(rx_topic, b"after_panic", true));
        assert_eq!(tx.last_error(), ErrorCode::NotRunning);

        drop(tx);
        drop(rx);

        // Second pair on the same SQLite store must deliver every accepted message.
        let rx2 = Client::new_sqlite("p_wd_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
        let tx2 = Client::new_sqlite("p_wd_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx2");
        assert!(tx2.run(recv_noop, UData::null()));
        assert!(tx2.refresh_address_topic(rx_topic));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                let got = delivered.lock().unwrap();
                accepted.iter().all(|m| got.contains(m))
            }),
            "expected all accepted messages {:?}, got {:?}",
            accepted,
            *delivered.lock().unwrap()
        );

        drop(tx2);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    fn run_write_task_panic_scenario(
        tag: &str,
        inject: fn() -> crate::sender::SenderPanicInjectGuard,
    ) {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir(tag);
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = format!("p_{tag}_rx");
        let tx_topic = format!("p_{tag}_tx");
        let rx_name = format!("p_{tag}_rx_c");
        let tx_name = format!("p_{tag}_tx_c");

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx");
        tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(&rx_topic));
        assert!(tx.send_to(&rx_topic, b"warmup", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "warmup")
        }));
        delivered.lock().unwrap().clear();

        let _inject = inject();
        let expected: Vec<String> = (0..5).map(|i| format!("m{i}")).collect();
        for payload in &expected {
            assert!(tx.send_to(&rx_topic, payload.as_bytes(), true));
        }

        assert!(
            wait_for_cond(Duration::from_secs(3), || {
                let st = statuses.lock().unwrap();
                let has_panic = st.iter().any(|(k, t, m)| {
                    *k == crate::status::LNR_SENDER_SEND_ERROR
                        && t == &rx_topic
                        && m.contains("panicked")
                });
                let has_closed = st.iter().any(|(k, t, _)| {
                    *k == crate::status::LNR_SENDER_ROUTE_LOST && t == &rx_topic
                });
                has_panic && has_closed
            }),
            "expected panic status (with topic) and route-lost status, got {:?}",
            *statuses.lock().unwrap()
        );

        assert!(
            tx.is_running(),
            "isolated write task panic must keep sender client running"
        );

        // Wait for the reconnect (the first retry comes after the backoff pause of
        // `SENDER_RECONNECT_BACKOFF_MS`, then 10 s rounds) in the SAME
        // client life: exercises append_streams loading from store and write_stream draining
        // the queue even when stream/messages mutexes are poisoned.
        assert!(
            wait_for_cond(Duration::from_secs(15), || {
                let got = delivered.lock().unwrap();
                expected.iter().all(|m| got.contains(m))
            }),
            "expected all pre-panic messages {:?} delivered after reconnect in first life, got {:?}",
            expected,
            *delivered.lock().unwrap()
        );

        // Send another batch after poisoning to verify send_mess_notify + write_stream
        // keep working on the live client.
        let after: Vec<String> = (0..5).map(|i| format!("after{i}")).collect();
        for payload in &after {
            assert!(
                tx.send_to(&rx_topic, payload.as_bytes(), true),
                "send_to after write task panic must succeed for {payload}"
            );
        }
        assert!(
            wait_for_cond(Duration::from_secs(15), || {
                let got = delivered.lock().unwrap();
                after.iter().all(|m| got.contains(m))
            }),
            "expected all post-panic messages {:?} delivered in first life, got {:?}",
            after,
            *delivered.lock().unwrap()
        );
        assert!(
            tx.is_running(),
            "sender client must remain running after post-panic delivery"
        );

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_write_task_requeues_batch_without_loss() {
        run_write_task_panic_scenario("wtask", crate::sender::test_inject_write_task_panic);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_write_lock_recovers_poisoned_stream_without_loss() {
        run_write_task_panic_scenario("wlock", crate::sender::test_inject_write_lock_panic);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_write_messages_lock_recovers_poisoned_queue_without_loss() {
        run_write_task_panic_scenario("wmsg", crate::sender::test_inject_write_messages_panic);
    }

    #[cfg(feature = "sqlite")]
    fn run_listener_panic_scenario(tag: &str, inject_recv: bool) {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir(tag);
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = format!("p_{tag}_rx");
        let tx_topic = format!("p_{tag}_tx");
        let rx_name = format!("p_{tag}_rx_c");
        let tx_name = format!("p_{tag}_tx_c");

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx");
        rx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(&rx_topic));
        assert!(tx.send_to(&rx_topic, b"warmup", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "warmup")
        }));
        delivered.lock().unwrap().clear();

        let _inject = if inject_recv {
            crate::listener::test_inject_listener_recv_panic()
        } else {
            crate::listener::test_inject_listener_stream_panic()
        };
        let expected: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
        for payload in &expected {
            assert!(tx.send_to(&rx_topic, payload.as_bytes(), true));
        }

        assert!(
            wait_for_cond(Duration::from_secs(3), || {
                !rx.is_running()
                    && statuses
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(k, _, m)| *k == crate::status::LNR_LISTENER_STORE_ERROR && m.contains("panicked"))
            }),
            "expected listener panic status and rx.is_running == false, got {:?}",
            *statuses.lock().unwrap()
        );
        assert!(!rx.send_to(&tx_topic, b"after_panic", false));
        assert_eq!(rx.last_error(), ErrorCode::NotRunning);

        drop(tx);
        drop(rx);

        let rx2 = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
        let tx2 = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx2");
        assert!(tx2.run(recv_noop, UData::null()));
        assert!(tx2.refresh_address_topic(&rx_topic));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                let got = delivered.lock().unwrap();
                expected.iter().all(|m| got.contains(m))
            }),
            "expected all messages {:?}, got {:?}",
            expected,
            *delivered.lock().unwrap()
        );

        drop(tx2);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_listener_stream_marks_not_running_and_preserves_messages() {
        run_listener_panic_scenario("lstream", false);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_listener_recv_marks_not_running_and_preserves_messages() {
        run_listener_panic_scenario("lrecv", true);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_listener_poll_error_emits_status_and_preserves_messages() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("lpoll_err");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_lpoll_rx";
        let tx_topic = "p_lpoll_tx";
        let rx_name = "p_lpoll_rx_c";
        let tx_name = "p_lpoll_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        rx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"warmup", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "warmup")
        }));
        delivered.lock().unwrap().clear();

        let _inject = crate::listener::test_inject_listener_poll_err();
        let expected: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
        for payload in &expected {
            assert!(tx.send_to(rx_topic, payload.as_bytes(), true));
        }

        assert!(
            wait_for_cond(Duration::from_secs(3), || {
                !rx.is_running()
                    && statuses
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(k, _, m)| *k == crate::status::LNR_LISTENER_STORE_ERROR && m.contains("couldn't poll.poll"))
            }),
            "expected listener poll error status and rx.is_running == false, got {:?}",
            *statuses.lock().unwrap()
        );
        assert!(!rx.send_to(tx_topic, b"after_poll_err", false));
        assert_eq!(rx.last_error(), ErrorCode::NotRunning);

        drop(tx);
        drop(rx);

        let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
        let tx2 = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx2");
        assert!(tx2.run(recv_noop, UData::null()));
        assert!(tx2.refresh_address_topic(rx_topic));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                let got = delivered.lock().unwrap();
                expected.iter().all(|m| got.contains(m))
            }),
            "expected all messages {:?}, got {:?}",
            expected,
            *delivered.lock().unwrap()
        );

        drop(tx2);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_sender_poisoned_db_saves_offline_messages_on_stop() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("tx_poison_db");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_txpdb_rx";
        let tx_topic = "p_txpdb_tx";
        let rx_name = "p_txpdb_rx_c";
        let tx_name = "p_txpdb_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr = (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"before", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "before")
        }));
        delivered.lock().unwrap().clear();

        // Take receiver offline, then poison sender's db mutex.
        rx.stop();
        drop(rx);

        let poisoned_db = tx.db.clone();
        let res = std::thread::spawn(move || {
            let _lock = poisoned_db.lock().unwrap();
            panic!("injected panic under sender db lock");
        })
        .join();
        assert!(res.is_err());
        assert!(tx.db.is_poisoned());

        let expected: Vec<String> = (0..5).map(|i| format!("off{i}")).collect();
        for payload in &expected {
            assert!(
                tx.send_to(rx_topic, payload.as_bytes(), true),
                "send_to under poisoned db must accept {payload}"
            );
        }

        // Stop sender: flush_unsent_to_store -> save_mess_to_db must recover the poisoned
        // db lock instead of panicking and losing queued at-least-once messages.
        tx.stop();
        assert!(!tx.is_running());
        drop(tx);

        let st = statuses.lock().unwrap();
        assert!(
            !st.iter().any(|(_, _, m)| m.contains("panicked")),
            "sender stop under poisoned db must not panic, got statuses {:?}",
            *st
        );
        drop(st);

        let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
        let tx2 = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx2");
        assert!(tx2.run(recv_noop, UData::null()));
        assert!(tx2.refresh_address_topic(rx_topic));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                let got = delivered.lock().unwrap();
                expected.iter().all(|m| got.contains(m))
            }),
            "expected all offline messages {:?} delivered after restart, got {:?}",
            expected,
            *delivered.lock().unwrap()
        );

        drop(tx2);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_db_receives_peer_restart_and_delivers_without_manual_refresh() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_db_restart");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_pdbr_rx";
        let tx_topic = "p_pdbr_tx";
        let rx_name = "p_pdbr_rx_c";
        let tx_name = "p_pdbr_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr =
            (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"before", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "before")
        }));
        delivered.lock().unwrap().clear();
        statuses.lock().unwrap().clear();

        // Poison sender's db lock, then restart receiver on a new ephemeral port.
        let poisoned_db = tx.db.clone();
        let res = std::thread::spawn(move || {
            let _lock = poisoned_db.lock().unwrap();
            panic!("injected panic under sender db lock");
        })
        .join();
        assert!(res.is_err());
        assert!(tx.db.is_poisoned());

        rx.stop();
        drop(rx);

        let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));

        // Internal channel event must be accepted by start_session and processed by
        // apply_internal_channel_event despite poisoned db.
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(kind, topic, _)| *kind == LNR_PEER_CONNECTED && topic == rx_topic)
            }),
            "expected LNR_PEER_CONNECTED under poisoned db, got statuses {:?}",
            *statuses.lock().unwrap()
        );

        // Deliver without manual refresh_address_topic.
        assert!(tx.send_to(rx_topic, b"after_restart", true));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                delivered.lock().unwrap().iter().any(|m| m == "after_restart")
            }),
            "expected after_restart delivered without manual refresh, got {:?}",
            *delivered.lock().unwrap()
        );

        // Verify unsubscribed branch under poisoned db removes the offline route and emits status.
        let extra_topic = "p_pdbr_extra";
        assert!(rx2.subscribe(extra_topic));
        assert!(tx.refresh_address_topic(extra_topic));
        assert!(tx.send_to(extra_topic, b"extra_msg", true));
        assert!(wait_for_cond(Duration::from_secs(5), || {
            delivered.lock().unwrap().iter().any(|m| m == "extra_msg")
        }));
        assert!(
            tx.db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_listeners_of_sender()
                .unwrap()
                .iter()
                .any(|(_, topic)| topic == extra_topic),
            "expected extra_topic route saved before unsubscribe"
        );

        assert!(rx2.unsubscribe(extra_topic));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(kind, topic, _)| *kind == LNR_PEER_UNSUBSCRIBED && topic == extra_topic)
            }),
            "expected LNR_PEER_UNSUBSCRIBED under poisoned db, got statuses {:?}",
            *statuses.lock().unwrap()
        );
        assert!(
            !tx.db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_listeners_of_sender()
                .unwrap()
                .iter()
                .any(|(_, topic)| topic == extra_topic),
            "expected extra_topic route removed after unsubscribe under poisoned db"
        );

        drop(tx);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_db_accepts_fresh_sender_at_most_and_at_least_once() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_db_fresh_tx");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_pdbf_rx";
        let tx_topic = "p_pdbf_tx";
        let rx_name = "p_pdbf_rx_c";
        let tx_name = "p_pdbf_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        // Poison receiver's db before any sender connects.
        let poisoned_db = rx.db.clone();
        let res = std::thread::spawn(move || {
            let _lock = poisoned_db.lock().unwrap();
            panic!("injected panic under receiver db lock");
        })
        .join();
        assert!(res.is_err());
        assert!(rx.db.is_poisoned());

        // Fresh sender establishes a brand-new session to receiver with poisoned db.
        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));

        assert!(tx.send_to(rx_topic, b"amo_msg", false));
        assert!(tx.send_to(rx_topic, b"alo_msg", true));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                let got = delivered.lock().unwrap();
                got.iter().any(|m| m == "amo_msg") && got.iter().any(|m| m == "alo_msg")
            }),
            "expected both at-most-once and at-least-once delivered to poisoned-db rx, got {:?}",
            *delivered.lock().unwrap()
        );
        assert!(rx.is_running());

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_client_mtx_still_processes_internal_channel_events() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_client_mtx");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_pmtx_rx";
        let tx_topic = "p_pmtx_tx";
        let rx_name = "p_pmtx_rx_c";
        let tx_name = "p_pmtx_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
        let statuses_ptr =
            (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"before", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "before")
        }));
        statuses.lock().unwrap().clear();

        // Poison tx.state so client_receive_wrapper must recover via into_inner().
        let state = &tx.state;
        let res = std::thread::scope(|s| {
            s.spawn(|| {
                let _lock = state.lock().unwrap();
                panic!("injected panic under client.state");
            })
            .join()
        });
        assert!(res.is_err());
        assert!(tx.state.is_poisoned());

        rx.stop();
        drop(rx);

        let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                statuses
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(kind, topic, _)| *kind == LNR_PEER_CONNECTED && topic == rx_topic)
            }),
            "expected LNR_PEER_CONNECTED under poisoned client.mtx, got statuses {:?}",
            *statuses.lock().unwrap()
        );

        drop(tx);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_panic_poisoned_db_allows_stop_and_recreate() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_db");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_pdb_rx";
        let tx_topic = "p_pdb_tx";
        let rx_name = "p_pdb_rx_c";
        let tx_name = "p_pdb_tx_c";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

        let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"before", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "before")
        }));
        delivered.lock().unwrap().clear();

        let poisoned_db = rx.db.clone();
        let res = std::thread::spawn(move || {
            let _lock = poisoned_db.lock().unwrap();
            panic!("injected panic under db lock");
        })
        .join();
        assert!(res.is_err());
        assert!(rx.db.is_poisoned());

        rx.stop();
        assert!(!rx.is_running());
        drop(rx);

        let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
        assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"after_recreate", true));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                delivered.lock().unwrap().iter().any(|m| m == "after_recreate")
            }),
            "expected after_recreate delivery, got {:?}",
            *delivered.lock().unwrap()
        );

        drop(tx);
        drop(rx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_db_allows_stop_and_rerun_same_client() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_db_rerun");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_rerun_rx";
        let tx_topic = "p_rerun_tx";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

        let rx = Client::new_sqlite("p_rerun_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite("p_rerun_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"before", true));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            delivered.lock().unwrap().iter().any(|m| m == "before")
        }));
        delivered.lock().unwrap().clear();

        let poisoned_db = rx.db.clone();
        let res = std::thread::spawn(move || {
            let _lock = poisoned_db.lock().unwrap();
            panic!("injected panic under db lock before rerun");
        })
        .join();
        assert!(res.is_err());
        assert!(rx.db.is_poisoned());

        assert!(rx.stop());
        assert!(!rx.is_running());
        assert!(
            rx.run(collect_msgs_cb, UData(delivered_ptr)),
            "rerun on poisoned db failed: {:?}",
            rx.last_error()
        );
        assert!(rx.db.is_poisoned());
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"after_rerun", true));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                delivered.lock().unwrap().iter().any(|m| m == "after_rerun")
            }),
            "expected after_rerun delivery, got {:?}",
            *delivered.lock().unwrap()
        );

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_client_mtx_allows_stop_and_rerun() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("poison_client_mtx_stop");
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let rx_topic = "p_mtx_stop_rx";
        let tx_topic = "p_mtx_stop_tx";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

        let rx = Client::new_sqlite("p_mtx_stop_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

        let tx = Client::new_sqlite("p_mtx_stop_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.refresh_address_topic(rx_topic));

        // Poison `rx.state`.
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _lock = rx.state.lock().unwrap();
            panic!("injected panic under client.state");
        }));
        assert!(res.is_err());
        assert!(rx.state.is_poisoned());

        assert!(rx.stop(), "stop must succeed on poisoned client.state");
        assert!(!rx.is_running());
        assert!(rx.state.is_poisoned());

        assert!(
            rx.run(collect_msgs_cb, UData(delivered_ptr)),
            "rerun after stop on poisoned mtx failed: {:?}",
            rx.last_error()
        );
        assert!(tx.refresh_address_topic(rx_topic));
        assert!(tx.send_to(rx_topic, b"after_mtx_stop", true));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                delivered.lock().unwrap().iter().any(|m| m == "after_mtx_stop")
            }),
            "expected after_mtx_stop delivery, got {:?}",
            *delivered.lock().unwrap()
        );

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn stop_and_rerun_does_not_resurrect_unsubscribed_route() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("stop_rerun_unsub");
        let db = dir.join("shared.sqlite");
        let db_str = db.to_str().unwrap();
        let sub_topic = "unsub_topic_rerun";

        let delivered = Box::new(Mutex::new(Vec::<String>::new()));
        let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

        let rx = Client::new_sqlite("rx_unsub_c", "rx_unsub_t", "127.0.0.1:0", db_str).expect("rx");
        assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));
        assert!(rx.subscribe(sub_topic));

        let tx = Client::new_sqlite("tx_unsub_c", "tx_unsub_t", "127.0.0.1:0", db_str).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));
        assert!(tx.send_to(sub_topic, b"before_unsub", true));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                delivered.lock().unwrap().iter().any(|m| m == "before_unsub")
            }),
            "expected before_unsub delivery, got {:?}",
            *delivered.lock().unwrap()
        );

        // Stop sender while keeping the same handle; listener unsubscribes while sender is stopped.
        assert!(tx.stop());
        assert!(rx.unsubscribe(sub_topic));
        assert!(tx.clear_stored_messages());

        // Restart sender on the same handle: stale address_topic and unique_name_cache must be gone.
        assert!(tx.run(recv_noop, UData::null()));
        assert!(
            !tx.send_to(sub_topic, b"after_unsub", true),
            "send_to must fail with NoAddr after listener unsubscribed while sender was stopped"
        );
        assert_eq!(tx.last_error(), ErrorCode::NoAddr);
        assert_eq!(tx.pending_count(), Some(0));
        let listeners = tx
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_listeners_of_sender()
            .unwrap();
        assert!(
            !listeners.iter().any(|(_, t)| t == sub_topic),
            "sender_listener must not resurrect unsubscribed topic: {:?}",
            listeners
        );

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn stop_under_internal_channel_load_clears_caches_after_join() {
        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("stop_race_cache");
        let db = dir.join("shared.sqlite");
        let db_str = db.to_str().unwrap();

        let rx = Client::new_sqlite("rx_race_c", "rx_race_t", "127.0.0.1:0", db_str).expect("rx");
        assert!(rx.run(recv_noop, UData::null()));

        let tx = Client::new_sqlite("tx_race_c", "tx_race_t", "127.0.0.1:0", db_str).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));

        for round in 0..200 {
            let sub_topic = format!("race_topic_{round}");
            assert!(rx.subscribe(&sub_topic));
            for i in 0..40 {
                let payload = format!("msg_{round}_{i}");
                let _ = tx.send_to(&sub_topic, payload.as_bytes(), false);
            }
            // Stop immediately without waiting for internal-channel events to drain.
            assert!(tx.stop());
            {
                let state = tx.lock_state();
                assert!(
                    state.address_topic.is_empty(),
                    "round {round}: address_topic repopulated during stop(): {:?}",
                    state.address_topic
                );
            }
            assert!(rx.unsubscribe(&sub_topic));
            assert!(tx.run(recv_noop, UData::null()));
            assert!(
                !tx.send_to(&sub_topic, b"after_unsub", false),
                "round {round}: send_to must fail with NoAddr after stop+unsubscribe"
            );
            assert_eq!(tx.last_error(), ErrorCode::NoAddr);
        }

        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn client_interior_mutability_supports_concurrent_shared_calls() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Client>();
        assert_send_sync::<ClientRepr>();

        let _run_lock = client_run_test_lock();
        let dir = panic_test_dir("shared_ref_concurrency");
        let db = dir.join("shared.sqlite");
        let db_str = db.to_str().unwrap();

        let rx = Client::new_sqlite("rx_sync_c", "rx_sync_t", "127.0.0.1:0", db_str).expect("rx");
        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        extern "C" fn count_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let cnt = unsafe { &*(udata as *const std::sync::atomic::AtomicUsize) };
            cnt.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let cnt_ptr = Arc::as_ptr(&received) as *mut libc::c_void;
        assert!(rx.run(count_cb, UData(cnt_ptr)));

        let tx = Client::new_sqlite("tx_sync_c", "tx_sync_t", "127.0.0.1:0", db_str).expect("tx");
        assert!(tx.run(recv_noop, UData::null()));

        // Exercise shared &Client across multiple threads concurrently.
        let tx_ref: &Client = &tx;
        std::thread::scope(|s| {
            for worker in 0..4 {
                s.spawn(move || {
                    for i in 0..25 {
                        let payload = format!("w{worker}_{i}");
                        assert!(tx_ref.send_to("rx_sync_t", payload.as_bytes(), true));
                        assert!(tx_ref.is_running());
                        let _ = tx_ref.published_addr();
                        let _ = tx_ref.last_error();
                    }
                });
            }
            s.spawn(move || {
                for _ in 0..20 {
                    let rows = tx_ref.list_addresses("rx_sync_t").expect("list_addresses");
                    assert!(!rows.is_empty());
                }
            });
        });

        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                received.load(std::sync::atomic::Ordering::Relaxed) >= 100
            }),
            "expected 100 delivered messages under concurrent &Client calls, got {}",
            received.load(std::sync::atomic::Ordering::Relaxed)
        );

        assert!(tx.stop());
        assert!(rx.stop());
        drop(tx);
        drop(rx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_callback_can_call_client_getters_without_deadlock() {
        let _run_lock = client_run_test_lock();
        struct Ctx {
            client: *const ClientRepr,
            hits: std::sync::atomic::AtomicUsize,
            saw_running: std::sync::atomic::AtomicBool,
        }
        unsafe impl Sync for Ctx {}

        extern "C" fn cb(
            kind: i32,
            _topic: *const libc::c_char,
            _peer: *const libc::c_char,
            _detail: *const libc::c_char,
            udata: *mut libc::c_void,
        ) {
            if kind != LNR_PEER_SUBSCRIBED && kind != LNR_PEER_UNSUBSCRIBED {
                return;
            }
            let ctx = unsafe { &*(udata as *const Ctx) };
            let client = unsafe { &*ctx.client };
            if client.is_running() {
                ctx.saw_running
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let _ = client.last_error();
            let _ = client.last_error_message();
            let _ = client.published_addr();
            let _ = client.bound_listen_addr();
            ctx.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        let dir = std::env::temp_dir().join(format!(
            "liner_status_cb_getters_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("test.sqlite");
        let db_str = db.to_str().unwrap();

        let rx = Client::new_sqlite("st_rx_c", "st_rx_t", "127.0.0.1:0", db_str).expect("rx");
        let tx = Client::new_sqlite("st_tx_c", "st_tx_t", "127.0.0.1:0", db_str).expect("tx");
        let ctx = Box::new(Ctx {
            client: &*tx as *const ClientRepr,
            hits: std::sync::atomic::AtomicUsize::new(0),
            saw_running: std::sync::atomic::AtomicBool::new(false),
        });
        tx.set_status_cb(Some(cb), UData((&*ctx as *const Ctx) as *mut libc::c_void));

        extern "C" fn noop_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        assert!(rx.run(noop_cb, UData::null()));
        assert!(tx.run(noop_cb, UData::null()));

        let topic = "status_cb_getters_topic";
        assert!(tx.subscribe(topic));
        assert!(rx.subscribe(topic));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                ctx.hits.load(std::sync::atomic::Ordering::SeqCst) >= 1
            }),
            "expected LNR_PEER_SUBSCRIBED status callback without deadlock"
        );
        assert!(rx.unsubscribe(topic));
        assert!(
            wait_for_cond(Duration::from_secs(5), || {
                ctx.hits.load(std::sync::atomic::Ordering::SeqCst) >= 2
            }),
            "expected LNR_PEER_UNSUBSCRIBED status callback without deadlock"
        );
        assert!(ctx.saw_running.load(std::sync::atomic::Ordering::SeqCst));

        assert!(tx.stop());
        assert!(rx.stop());
        tx.set_status_cb(None, UData::null());
        drop(tx);
        drop(rx);
        drop(ctx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn is_running_does_not_block_while_state_lock_is_held() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_is_running_nonblock_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("test.sqlite");
        let db_str = db.to_str().unwrap();

        extern "C" fn noop_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        let client =
            Client::new_sqlite("nonblock_c", "nonblock_t", "127.0.0.1:0", db_str).expect("c");
        assert!(!client.is_running());
        assert!(client.run(noop_cb, UData::null()));
        assert!(client.is_running());

        let guard = client.lock_state();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let res = std::thread::scope(|s| {
            s.spawn(|| {
                let running = client.is_running();
                let _ = done_tx.send(running);
            });
            let res = done_rx.recv_timeout(Duration::from_secs(5));
            drop(guard);
            res
        });
        assert_eq!(
            res,
            Ok(true),
            "is_running() must not block while state mutex is held"
        );

        assert!(client.stop());
        assert!(!client.is_running());
        drop(client);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    fn assert_busy_status_cb_getters_without_deadlock(via_send_all: bool) {
        struct Ctx {
            client: *const ClientRepr,
            hits: std::sync::atomic::AtomicUsize,
            saw_running: std::sync::atomic::AtomicBool,
        }
        unsafe impl Sync for Ctx {}

        extern "C" fn cb(
            kind: i32,
            _topic: *const libc::c_char,
            _peer: *const libc::c_char,
            _detail: *const libc::c_char,
            udata: *mut libc::c_void,
        ) {
            if kind != LNR_SENDER_BUSY {
                return;
            }
            let ctx = unsafe { &*(udata as *const Ctx) };
            let client = unsafe { &*ctx.client };
            if client.is_running() {
                ctx.saw_running
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let _ = client.last_error();
            let _ = client.last_error_message();
            let _ = client.send_queue_depth();
            ctx.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        let _run_lock = client_run_test_lock();
        let _limits = crate::settings::test_limits_lock();
        let prev = crate::settings::max_send_queue();
        struct RestoreQueue(usize);
        impl Drop for RestoreQueue {
            fn drop(&mut self) {
                let _ = crate::settings::set_max_send_queue(self.0);
            }
        }
        let _restore = RestoreQueue(prev);

        let pid = std::process::id();
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("liner_busy_cb_getters_{pid}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let topic_a = format!("pbusy_a_{pid}_{nanos}");
        let topic_s = format!("pbusy_s_{pid}_{nanos}");

        let a = Client::new_sqlite(&format!("pbusy_a_{pid}"), &topic_a, "127.0.0.1:0", db)
            .expect("a");
        assert!(a.run(recv_noop, UData::null()));
        let addr_a = a.bound_listen_addr().unwrap();

        let s = Client::new_sqlite(&format!("pbusy_s_{pid}"), &topic_s, "127.0.0.1:0", db)
            .expect("s");
        let ctx = Box::new(Ctx {
            client: &*s as *const ClientRepr,
            hits: std::sync::atomic::AtomicUsize::new(0),
            saw_running: std::sync::atomic::AtomicBool::new(false),
        });
        s.set_status_cb(Some(cb), UData((&*ctx as *const Ctx) as *mut libc::c_void));
        assert!(s.run(recv_noop, UData::null()));
        assert!(s.refresh_address_topic(&topic_a));

        // Warm up the route while A is alive so no `client_connected` frame is queued
        // when we cap the queue at 1.
        assert!(s.send_to(&topic_a, b"warm_a", false));
        assert!(wait_for_cond(Duration::from_secs(3), || {
            s.send_queue_depth() == 0
        }));

        let _pause_write = crate::sender::test_pause_write_stream_addrs(&[&addr_a]);
        assert!(crate::settings::set_max_send_queue(1));

        assert!(s.send_to(&topic_a, b"q1", false), "first enqueue to A");
        if !via_send_all {
            assert!(
                !s.send_to(&topic_a, b"q2", false),
                "second to A should be busy"
            );
            assert_eq!(s.last_error(), ErrorCode::Busy);
        } else {
            let _ = s.send_all(&topic_a, b"q2", false);
        }
        assert_eq!(
            ctx.hits.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "LNR_SENDER_BUSY must reach the status callback (via_send_all={via_send_all})"
        );
        assert!(
            ctx.saw_running.load(std::sync::atomic::Ordering::SeqCst),
            "is_running() from the Busy callback (via_send_all={via_send_all})"
        );

        drop(_pause_write);
        s.set_status_cb(None, UData::null());
        drop(s);
        drop(a);
        drop(ctx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_callback_busy_send_to_can_call_client_getters_without_deadlock() {
        assert_busy_status_cb_getters_without_deadlock(false);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn status_callback_busy_send_all_can_call_client_getters_without_deadlock() {
        assert_busy_status_cb_getters_without_deadlock(true);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn concurrent_stop_waits_for_active_receive_cb() {
        struct Ctx {
            entered: (Mutex<bool>, Condvar),
            release: (Mutex<bool>, Condvar),
            exited: AtomicBool,
        }

        extern "C" fn slow_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _size: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            {
                let (lock, cv) = &ctx.entered;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            let (lock, cv) = &ctx.release;
            let mut released = lock.lock().unwrap();
            while !*released {
                let (g, res) = cv.wait_timeout(released, Duration::from_secs(5)).unwrap();
                released = g;
                if res.timed_out() {
                    break;
                }
            }
            ctx.exited.store(true, Ordering::SeqCst);
        }

        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("liner_conc_stop_{pid}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let topic_r = format!("cstop_r_{pid}_{nanos}");
        let topic_s = format!("cstop_s_{pid}_{nanos}");

        let ctx = Box::new(Ctx {
            entered: (Mutex::new(false), Condvar::new()),
            release: (Mutex::new(false), Condvar::new()),
            exited: AtomicBool::new(false),
        });
        let recv = Client::new_sqlite(&format!("cstop_r_{pid}"), &topic_r, "127.0.0.1:0", db)
            .expect("recv");
        let send = Client::new_sqlite(&format!("cstop_s_{pid}"), &topic_s, "127.0.0.1:0", db)
            .expect("send");
        assert!(recv.run(slow_cb, UData((&*ctx as *const Ctx) as *mut libc::c_void)));
        assert!(send.run(recv_ping_flag, UData::null()));
        assert!(send.refresh_address_topic(&topic_r));
        assert!(send.send_to(&topic_r, b"hello", false));

        {
            let (lock, cv) = &ctx.entered;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                assert!(!res.timed_out(), "receive_cb did not start in time");
            }
        }

        let (stop1_tx, stop1_rx) = std::sync::mpsc::channel();
        let (stop2_tx, stop2_rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| {
                let ok = recv.stop();
                let exited = ctx.exited.load(Ordering::SeqCst);
                let _ = stop1_tx.send((ok, exited));
            });
            std::thread::sleep(Duration::from_millis(40));
            s.spawn(|| {
                let ok = recv.stop();
                let exited = ctx.exited.load(Ordering::SeqCst);
                let _ = stop2_tx.send((ok, exited));
            });

            // Second stop() must NOT return while receive_cb is still executing.
            assert!(
                stop2_rx.recv_timeout(Duration::from_millis(120)).is_err(),
                "second concurrent stop() returned before receive_cb finished"
            );

            {
                let (lock, cv) = &ctx.release;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }

            let (ok1, ex1) = stop1_rx.recv_timeout(Duration::from_secs(5)).expect("stop1");
            let (ok2, ex2) = stop2_rx.recv_timeout(Duration::from_secs(5)).expect("stop2");
            assert!(ok1 && ex1, "stop1 must finish only after receive_cb exits");
            assert!(ok2 && ex2, "stop2 must finish only after receive_cb exits");
        });

        drop(send);
        drop(recv);
        drop(ctx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn reentrant_stop_from_receive_cb_with_external_stop_no_deadlock() {
        struct Ctx {
            client: *const ClientRepr,
            entered: (Mutex<bool>, Condvar),
            go_stop: (Mutex<bool>, Condvar),
            cb_stop_ok: AtomicBool,
        }
        unsafe impl Sync for Ctx {}

        extern "C" fn reentrant_stop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _size: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            {
                let (lock, cv) = &ctx.entered;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            {
                let (lock, cv) = &ctx.go_stop;
                let mut g = lock.lock().unwrap();
                while !*g {
                    let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                    g = ng;
                    if res.timed_out() {
                        break;
                    }
                }
            }
            let client = unsafe { &*ctx.client };
            let ok = client.stop();
            ctx.cb_stop_ok.store(ok, Ordering::SeqCst);
        }

        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("liner_reent_stop_{pid}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let topic_r = format!("rstop_r_{pid}_{nanos}");
        let topic_s = format!("rstop_s_{pid}_{nanos}");

        let recv = Client::new_sqlite(&format!("rstop_r_{pid}"), &topic_r, "127.0.0.1:0", db)
            .expect("recv");
        let send = Client::new_sqlite(&format!("rstop_s_{pid}"), &topic_s, "127.0.0.1:0", db)
            .expect("send");
        let ctx = Box::new(Ctx {
            client: std::ptr::from_ref(&*recv),
            entered: (Mutex::new(false), Condvar::new()),
            go_stop: (Mutex::new(false), Condvar::new()),
            cb_stop_ok: AtomicBool::new(false),
        });

        assert!(recv.run(
            reentrant_stop_cb,
            UData((&*ctx as *const Ctx) as *mut libc::c_void)
        ));
        assert!(send.run(recv_ping_flag, UData::null()));
        assert!(send.refresh_address_topic(&topic_r));
        assert!(send.send_to(&topic_r, b"trigger", false));

        {
            let (lock, cv) = &ctx.entered;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                assert!(!res.timed_out(), "receive_cb did not start in time");
            }
        }

        let (ext_tx, ext_rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| {
                let ok = recv.stop();
                let _ = ext_tx.send(ok);
            });
            std::thread::sleep(Duration::from_millis(40));
            {
                let (lock, cv) = &ctx.go_stop;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            let ext_ok = ext_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("external stop deadlocked with reentrant stop");
            assert!(ext_ok);
        });
        assert!(ctx.cb_stop_ok.load(Ordering::SeqCst));

        drop(send);
        drop(recv);
        drop(ctx);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn concurrent_stop_serializes_with_run_and_clear() {
        struct Ctx {
            entered: (Mutex<bool>, Condvar),
            release: (Mutex<bool>, Condvar),
        }

        extern "C" fn gate_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _size: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            {
                let (lock, cv) = &ctx.entered;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            let (lock, cv) = &ctx.release;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                if res.timed_out() {
                    break;
                }
            }
        }

        let _run_lock = client_run_test_lock();
        let pid = std::process::id();
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("liner_stop_ser_{pid}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();
        let topic_r = format!("sser_r_{pid}_{nanos}");
        let topic_s = format!("sser_s_{pid}_{nanos}");

        let recv = Client::new_sqlite(&format!("sser_r_{pid}"), &topic_r, "127.0.0.1:0", db)
            .expect("recv");
        let send = Client::new_sqlite(&format!("sser_s_{pid}"), &topic_s, "127.0.0.1:0", db)
            .expect("send");
        assert!(send.run(recv_ping_flag, UData::null()));

        // Phase 1: stop() vs clear_stored_messages()
        let ctx1 = Box::new(Ctx {
            entered: (Mutex::new(false), Condvar::new()),
            release: (Mutex::new(false), Condvar::new()),
        });
        assert!(recv.run(gate_cb, UData((&*ctx1 as *const Ctx) as *mut libc::c_void)));
        assert!(send.refresh_address_topic(&topic_r));
        assert!(send.send_to(&topic_r, b"p1", false));
        {
            let (lock, cv) = &ctx1.entered;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                assert!(!res.timed_out());
            }
        }
        let (clr_tx, clr_rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| {
                assert!(recv.stop());
            });
            std::thread::sleep(Duration::from_millis(40));
            s.spawn(|| {
                let ok = recv.clear_stored_messages();
                let _ = clr_tx.send(ok);
            });
            assert!(
                clr_rx.recv_timeout(Duration::from_millis(120)).is_err(),
                "clear_stored_messages() must wait until stop() finishes"
            );
            {
                let (lock, cv) = &ctx1.release;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            assert_eq!(clr_rx.recv_timeout(Duration::from_secs(5)), Ok(true));
        });
        drop(ctx1);

        // Phase 2: stop() vs run() — new session must not lose its route cache after stop() finishes.
        let ctx2 = Box::new(Ctx {
            entered: (Mutex::new(false), Condvar::new()),
            release: (Mutex::new(false), Condvar::new()),
        });
        // The new session listens on a new port. Until the sender has switched the peer's slot
        // from the connection the stopped session closed to the new one, a best-effort message
        // queued for that peer is lost with the old connection, as on any connection that dies
        // under a send: written into the closed socket, or freed with the old connection's queue
        // when the sender gets to closing it. That takes the sender up to about 100 ms, whether
        // it notices the closed socket itself or learns the new address from the listener's
        // `client_connected`. So the message is sent again until the new session gets it; a copy
        // that arrives late finds the gate open.
        assert!(recv.run(gate_cb, UData((&*ctx2 as *const Ctx) as *mut libc::c_void)));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut delivered = false;
        while !delivered && std::time::Instant::now() < deadline {
            assert!(send.refresh_address_topic(&topic_r));
            assert!(send.send_to(&topic_r, b"p2", false));
            let (lock, cv) = &ctx2.entered;
            let mut g = lock.lock().unwrap();
            while !*g && std::time::Instant::now() < deadline {
                let (ng, res) = cv.wait_timeout(g, Duration::from_millis(300)).unwrap();
                g = ng;
                if res.timed_out() {
                    break;
                }
            }
            delivered = *g;
        }
        assert!(
            delivered,
            "the new session got no copy of the best-effort message in 5 s"
        );
        let (run_tx, run_rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| {
                assert!(recv.stop());
            });
            std::thread::sleep(Duration::from_millis(40));
            s.spawn(|| {
                let ok = recv.run(recv_ping_flag, UData::null());
                let refreshed = recv.refresh_address_topic(&topic_s);
                let _ = run_tx.send((ok, refreshed));
            });
            assert!(
                run_rx.recv_timeout(Duration::from_millis(120)).is_err(),
                "run() must wait until stop() finishes"
            );
            {
                let (lock, cv) = &ctx2.release;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
            assert_eq!(run_rx.recv_timeout(Duration::from_secs(5)), Ok((true, true)));
        });
        assert!(recv.is_running());
        assert!(
            !recv.lock_state().address_topic.is_empty(),
            "new session route cache must not be wiped by finishing stop()"
        );

        assert!(recv.stop());
        assert!(send.stop());
        drop(send);
        drop(recv);
        drop(ctx2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The sender's loop keeps its idle data connections alive. A peer that holds its connection
    /// and says nothing gets a ping once the interval of silence has passed, then one after every
    /// next interval. Nothing else makes the loop look at this connection (it carries no message
    /// that waits for an ack): without the ping step in the loop the peer would see no ping.
    #[cfg(feature = "sqlite")]
    #[test]
    fn sender_pings_an_idle_data_connection_from_its_loop() {
        use std::io::{Read, Write};
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_ping_{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_s = dir.join("s.sqlite");
        let addr_s = format!(
            "127.0.0.1:{}",
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        );
        // The peer: a hello-ack with `t_ping` on every connection, then only reading. Each ping
        // is recorded with the time the connection it came on was accepted.
        let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer_addr = peer.local_addr().unwrap().to_string();
        peer.set_nonblocking(true).unwrap();
        let pings = Arc::new(Mutex::new(
            Vec::<(std::time::Instant, std::time::Instant)>::new(),
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let peer_thread = {
            let (stop, pings, peer_addr) = (stop.clone(), pings.clone(), peer_addr.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok((mut tcp, _)) = peer.accept() else {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    // Blocking with a limit: a sender that went away is not waited for.
                    tcp.set_read_timeout(Some(Duration::from_millis(500)))
                        .unwrap();
                    let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                    if tcp.read_exact(&mut hello).is_err() {
                        continue;
                    }
                    let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                    assert!(ack.push_topic(70, "t_ping"));
                    let mut wire = Vec::new();
                    ack.encode(&mut wire);
                    if tcp.write_all(&wire).is_err() {
                        continue;
                    }
                    let connected_at = std::time::Instant::now();
                    let _ = tcp.set_nonblocking(true);
                    let mut buf = Vec::new();
                    loop {
                        if buf.len() >= 4 {
                            let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
                            if buf.len() >= 4 + len {
                                let is_ping = buf[..4 + len] == *crate::hello::ping_frame();
                                buf.drain(..4 + len);
                                if is_ping {
                                    pings
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push((connected_at, std::time::Instant::now()));
                                }
                                continue;
                            }
                        }
                        if stop.load(Ordering::SeqCst) {
                            break;
                        }
                        let mut chunk = [0u8; 4096];
                        match tcp.read(&mut chunk) {
                            Ok(0) => break,
                            Ok(len) => buf.extend_from_slice(&chunk[..len]),
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                                std::thread::sleep(Duration::from_millis(2));
                            }
                            Err(_) => break,
                        }
                    }
                }
            })
        };
        let sender = Client::new_sqlite(
            "unique_ping_s",
            "topic_ping_s",
            &addr_s,
            db_s.to_str().unwrap(),
        )
        .expect("sender");
        assert!(sender.add_peer_addr(&peer_addr));
        assert!(sender.run(recv_noop, UData::null()));
        // One best-effort message opens the data connection; nothing on it waits for an ack.
        let taken = (0..200).any(|_| {
            if sender.send_to("t_ping", b"alo", false) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
            false
        });
        assert!(taken, "the peer takes the route");

        fn wait_for(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
            let deadline = std::time::Instant::now() + limit;
            while !done() {
                if std::time::Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            true
        }
        let interval = Duration::from_millis(crate::settings::SENDER_PING_INTERVAL_MS);
        let first_by = interval + Duration::from_secs(2);
        assert!(
            wait_for(first_by, || {
                !pings.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
            }),
            "no ping in {:?} after the message: an idle connection is not pinged",
            first_by
        );
        let (connected_at, first) = pings.lock().unwrap_or_else(|e| e.into_inner())[0];
        assert!(
            first - connected_at >= interval,
            "the ping came {:?} after the connection opened: before the interval of silence",
            first - connected_at
        );
        assert!(
            wait_for(Duration::from_secs(2), || {
                pings.lock().unwrap_or_else(|e| e.into_inner()).len() >= 2
            }),
            "one ping, then none: the ping is not repeated on a connection that stays idle"
        );
        let (_, second) = pings.lock().unwrap_or_else(|e| e.into_inner())[1];
        let gap = second - first;
        assert!(
            gap >= interval && gap < 2 * interval,
            "the pings are {:?} apart: about one interval each",
            gap
        );

        drop(sender);
        stop.store(true, Ordering::SeqCst);
        peer_thread.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn last_error_is_thread_isolated_and_ffi_cstr_ptrs_survive_peer_thread_mutation() {
        use std::ffi::CString;

        let pid = std::process::id();
        let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("liner_tls_err_{pid}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("shared.sqlite");
        let db = db.to_str().unwrap();

        let c_name = CString::new(format!("tlserr_{pid}")).unwrap();
        let c_topic = CString::new(format!("tlserr_t_{pid}_{nanos}")).unwrap();
        let c_host = CString::new("127.0.0.1:0").unwrap();
        let c_db = CString::new(db).unwrap();
        let c_adv = CString::new("127.0.0.1:23456").unwrap();
        let c_other = CString::new("other").unwrap();

        let client_ptr = unsafe {
            crate::lnr_new_client_sqlite(
                c_name.as_ptr(),
                c_topic.as_ptr(),
                c_host.as_ptr(),
                c_db.as_ptr(),
            )
        };
        assert!(!client_ptr.is_null());
        let client_addr = client_ptr as usize;

        assert!(unsafe { crate::lnr_set_advertise_addr(client_ptr, c_adv.as_ptr()) });
        assert!(!unsafe {
            crate::lnr_send_to(client_ptr, c_other.as_ptr(), b"hi".as_ptr(), 2, false)
        });
        assert_eq!(
            unsafe { crate::lnr_last_error_code(client_ptr) },
            ErrorCode::NotRunning.as_i32()
        );

        let p_err = unsafe { crate::lnr_last_error_message(client_ptr) };
        let p_adv = unsafe { crate::lnr_advertise_addr(client_ptr) };
        assert!(!p_err.is_null());
        assert!(!p_adv.is_null());
        let err_msg_a = unsafe { CStr::from_ptr(p_err).to_str().unwrap().to_string() };
        assert!(!err_msg_a.is_empty());

        std::thread::scope(|s| {
            s.spawn(|| {
                let ptr = client_addr as *mut Client;
                // Mutate advertise_addr and reset client-wide last_error to Ok on another thread.
                assert!(unsafe { crate::lnr_set_advertise_addr(ptr, std::ptr::null()) });
                assert_eq!(
                    unsafe { crate::lnr_last_error_code(ptr) },
                    ErrorCode::Ok.as_i32()
                );
                let p_b = unsafe { crate::lnr_last_error_message(ptr) };
                assert!(!p_b.is_null());
                assert_eq!(unsafe { CStr::from_ptr(p_b).to_str().unwrap() }, "");
            });
        });

        // Thread A's last_error and TLS C-string pointers must remain intact.
        assert_eq!(
            unsafe { crate::lnr_last_error_code(client_ptr) },
            ErrorCode::NotRunning.as_i32()
        );
        let s_err = unsafe { CStr::from_ptr(p_err).to_str().unwrap() };
        let s_adv = unsafe { CStr::from_ptr(p_adv).to_str().unwrap() };
        assert_eq!(s_err, err_msg_a);
        assert_eq!(s_adv, "127.0.0.1:23456");

        assert!(unsafe { crate::lnr_delete_client(client_ptr) });
        // TLS pointers remain valid even after client deletion on the same thread.
        assert_eq!(unsafe { CStr::from_ptr(p_err).to_str().unwrap() }, err_msg_a);
        assert_eq!(
            unsafe { CStr::from_ptr(p_adv).to_str().unwrap() },
            "127.0.0.1:23456"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn worker_cb_during_external_stop_rejects_run_clear_and_set_advertise() {
        let _run_lock = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_worker_stop_guards_{}_{}",
            std::process::id(),
            NEXT_CLIENT_ID.load(Ordering::Relaxed)
        ));
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("store.sqlite");
        let db_str = db_path.to_str().unwrap().to_string();

        let srv = Arc::new(
            Client::new_sqlite("srv_guards", "t_guard", "127.0.0.1:0", &db_str).unwrap(),
        );
        let cli =
            Client::new_sqlite("cli_guards", "t_cli", "127.0.0.1:0", &db_str).unwrap();

        struct GuardCtx {
            srv: Arc<Client>,
            entered: (Mutex<bool>, Condvar),
            allow_proceed: (Mutex<bool>, Condvar),
            run_res: Mutex<Option<(bool, ErrorCode)>>,
            clear_msg_res: Mutex<Option<(bool, ErrorCode)>>,
            clear_addr_res: Mutex<Option<(bool, ErrorCode)>>,
            set_adv_res: Mutex<Option<(bool, ErrorCode)>>,
        }

        let ctx = Arc::new(GuardCtx {
            srv: Arc::clone(&srv),
            entered: (Mutex::new(false), Condvar::new()),
            allow_proceed: (Mutex::new(false), Condvar::new()),
            run_res: Mutex::new(None),
            clear_msg_res: Mutex::new(None),
            clear_addr_res: Mutex::new(None),
            set_adv_res: Mutex::new(None),
        });

        extern "C" fn noop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _dsize: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        extern "C" fn guard_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const GuardCtx) };
            {
                let (m, cv) = &ctx.entered;
                *m.lock().unwrap() = true;
                cv.notify_all();
            }
            {
                let (m, cv) = &ctx.allow_proceed;
                let mut g = m.lock().unwrap();
                while !*g {
                    g = cv.wait(g).unwrap();
                }
            }
            let r_run = ctx.srv.run(noop_cb, UData::null());
            *ctx.run_res.lock().unwrap() = Some((r_run, ctx.srv.last_error()));

            let r_cm = ctx.srv.clear_stored_messages();
            *ctx.clear_msg_res.lock().unwrap() = Some((r_cm, ctx.srv.last_error()));

            let r_ca = ctx.srv.clear_addresses_of_topic();
            *ctx.clear_addr_res.lock().unwrap() = Some((r_ca, ctx.srv.last_error()));

            let r_adv = ctx.srv.set_advertise_addr(Some("127.0.0.1:29999"));
            *ctx.set_adv_res.lock().unwrap() = Some((r_adv, ctx.srv.last_error()));
        }

        assert!(srv.run(
            guard_cb,
            UData(Arc::as_ptr(&ctx) as *mut libc::c_void)
        ));
        assert!(cli.run(noop_cb, UData::null()));
        assert!(cli.send_to("t_guard", b"ping", false));

        {
            let (m, cv) = &ctx.entered;
            let mut g = m.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                assert!(!res.timed_out(), "guard_cb was not invoked");
                g = ng;
            }
        }

        let srv_for_stop = Arc::clone(&srv);
        let stop_handle = std::thread::spawn(move || {
            srv_for_stop.stop();
        });

        // Wait until the external stop() has set state.stopping = true.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if srv.lock_state().stopping {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "external stop did not enter stopping state"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        {
            let (m, cv) = &ctx.allow_proceed;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }

        stop_handle.join().unwrap();
        cli.stop();

        assert_eq!(
            *ctx.run_res.lock().unwrap(),
            Some((false, ErrorCode::AlreadyRunning))
        );
        assert_eq!(
            *ctx.clear_msg_res.lock().unwrap(),
            Some((false, ErrorCode::ClearWhileRunning))
        );
        assert_eq!(
            *ctx.clear_addr_res.lock().unwrap(),
            Some((false, ErrorCode::ClearWhileRunning))
        );
        assert_eq!(
            *ctx.set_adv_res.lock().unwrap(),
            Some((false, ErrorCode::AlreadyRunning))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn subscribe_before_run_publishes_bound_and_advertised_addrs_and_survives_restart() {
        let _guard = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_sub_before_run_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db_str = db_path.to_str().unwrap();

        let received: Arc<Mutex<Vec<(String, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));

        extern "C" fn noop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _len: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        extern "C" fn collect_cb(
            to: *const i8,
            _from: *const i8,
            data: *const u8,
            len: usize,
            udata: *mut libc::c_void,
        ) {
            unsafe {
                let to_s = std::ffi::CStr::from_ptr(to).to_string_lossy().into_owned();
                let bytes = std::slice::from_raw_parts(data, len).to_vec();
                let rec = &*(udata as *const Mutex<Vec<(String, Vec<u8>)>>);
                rec.lock().unwrap().push((to_s, bytes));
            }
        }

        // Case A: 127.0.0.1:0 — subscribe before run must not publish :0, then publish bound addr on run.
        let lis = Client::new_sqlite("lis_1_1", "lis_1_1_t", "127.0.0.1:0", db_str).unwrap();
        assert!(lis.subscribe("pre_t"));
        assert!(
            lis.list_addresses("pre_t").unwrap_or_default().is_empty(),
            "subscribe before run on :0 must not publish placeholder addr"
        );
        assert!(lis.run(
            collect_cb,
            UData(Arc::as_ptr(&received) as *mut libc::c_void)
        ));
        let bound = lis.bound_listen_addr().unwrap();
        assert!(!bound.ends_with(":0"), "bound addr must have real port: {bound}");
        let addrs_a = lis.list_addresses("pre_t").unwrap();
        assert!(
            addrs_a.iter().any(|(a, n)| a == &bound && n == "lis_1_1"),
            "expected bound addr {bound} in pre_t: {addrs_a:?}"
        );
        assert!(
            !addrs_a.iter().any(|(a, _)| a.ends_with(":0")),
            "placeholder :0 leaked into pre_t: {addrs_a:?}"
        );

        let snd = Client::new_sqlite("snd_1_1", "snd_1_1_t", "127.0.0.1:0", db_str).unwrap();
        assert!(snd.run(noop_cb, UData::null()));
        assert!(snd.send_to("pre_t", b"hello_pre", false));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !received
            .lock()
            .unwrap()
            .iter()
            .any(|(t, b)| t == "pre_t" && b == b"hello_pre")
        {
            assert!(std::time::Instant::now() < deadline, "pre_t message not delivered");
            std::thread::sleep(Duration::from_millis(20));
        }

        // Case B: 0.0.0.0:0 + set_advertise_addr + subscribe before run.
        let lis_adv = Client::new_sqlite("lis_adv", "lis_adv_t", "0.0.0.0:0", db_str).unwrap();
        assert!(lis_adv.set_advertise_addr(Some("127.0.0.1:45678")));
        assert!(lis_adv.subscribe("adv_t"));
        assert!(lis_adv.run(noop_cb, UData::null()));
        let addrs_b = lis_adv.list_addresses("adv_t").unwrap();
        assert!(
            addrs_b.iter().any(|(a, n)| a == "127.0.0.1:45678" && n == "lis_adv"),
            "expected advertised addr in adv_t: {addrs_b:?}"
        );
        assert!(
            !addrs_b.iter().any(|(a, _)| a.starts_with("0.0.0.0:")),
            "wildcard addr leaked into adv_t: {addrs_b:?}"
        );

        // Case C: run -> stop -> subscribe -> run on :0.
        lis.stop();
        assert!(lis.subscribe("post_stop_t"));
        assert!(lis.run(
            collect_cb,
            UData(Arc::as_ptr(&received) as *mut libc::c_void)
        ));
        let new_bound = lis.bound_listen_addr().unwrap();
        assert!(!new_bound.ends_with(":0"));
        let addrs_c = lis.list_addresses("post_stop_t").unwrap();
        assert!(
            addrs_c.iter().any(|(a, n)| a == &new_bound && n == "lis_1_1"),
            "expected new bound addr {new_bound} in post_stop_t: {addrs_c:?}"
        );
        assert!(snd.send_to("post_stop_t", b"hello_post_stop", false));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !received
            .lock()
            .unwrap()
            .iter()
            .any(|(t, b)| t == "post_stop_t" && b == b"hello_post_stop")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "post_stop_t message not delivered"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        snd.stop();
        lis.stop();
        lis_adv.stop();
        drop(snd);
        drop(lis);
        drop(lis_adv);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn empty_topic_returns_invalid_arg() {
        let dir = std::env::temp_dir().join(format!(
            "liner_empty_topic_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db_str = db_path.to_str().unwrap();

        let c = Client::new_sqlite("empty_t_c", "main_t", "127.0.0.1:0", db_str).unwrap();
        assert!(!c.subscribe(""));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(!c.unsubscribe(""));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(!c.send_to("", b"x", false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);
        assert!(!c.send_all("", b"x", false));
        assert_eq!(c.last_error(), ErrorCode::InvalidArg);

        drop(c);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn at_least_once_delivers_after_listener_restarts_on_new_port_without_new_sends() {
        let _guard = client_run_test_lock();
        let dir = std::env::temp_dir().join(format!(
            "liner_rebind_2_2_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db_str = db_path.to_str().unwrap();

        let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

        extern "C" fn noop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _len: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        extern "C" fn collect_cb(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            len: usize,
            udata: *mut libc::c_void,
        ) {
            unsafe {
                let bytes = std::slice::from_raw_parts(data, len).to_vec();
                let rec = &*(udata as *const Mutex<Vec<Vec<u8>>>);
                rec.lock().unwrap().push(bytes);
            }
        }

        let lis = Client::new_sqlite("lis_2_2", "topic_2_2", "127.0.0.1:0", db_str).unwrap();
        let snd = Client::new_sqlite("snd_2_2", "snd_2_2_t", "127.0.0.1:0", db_str).unwrap();
        assert!(lis.run(
            collect_cb,
            UData(Arc::as_ptr(&received) as *mut libc::c_void)
        ));
        assert!(snd.run(noop_cb, UData::null()));

        let old_addr = lis.bound_listen_addr().unwrap();
        assert!(snd.send_to("topic_2_2", b"warmup", true));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !received.lock().unwrap().iter().any(|b| b == b"warmup") {
            assert!(std::time::Instant::now() < deadline, "warmup not delivered");
            std::thread::sleep(Duration::from_millis(20));
        }

        // Stop listener, hold old_addr briefly so restart gets a different port.
        lis.stop();
        let port_holder = std::net::TcpListener::bind(&old_addr).ok();

        assert!(snd.send_to("topic_2_2", b"offline_1", true));
        assert!(snd.send_to("topic_2_2", b"offline_2", true));

        // Restart listener on a new ephemeral port without any further send_to calls.
        assert!(lis.run(
            collect_cb,
            UData(Arc::as_ptr(&received) as *mut libc::c_void)
        ));
        let new_addr = lis.bound_listen_addr().unwrap();
        drop(port_holder);
        assert_ne!(new_addr, old_addr, "listener must bind a new port");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let guard = received.lock().unwrap();
            let got1 = guard.iter().any(|b| b == b"offline_1");
            let got2 = guard.iter().any(|b| b == b"offline_2");
            if got1 && got2 {
                break;
            }
            drop(guard);
            assert!(
                std::time::Instant::now() < deadline,
                "offline messages not delivered after port change (old={old_addr}, new={new_addr}, got={:?})",
                received.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(30));
        }

        let addrs = snd.list_addresses("topic_2_2").unwrap();
        assert!(
            addrs.iter().any(|(a, _)| a == &new_addr),
            "expected new_addr {new_addr} in topic_2_2: {addrs:?}"
        );
        assert!(
            !addrs.iter().any(|(a, _)| a == &old_addr),
            "stale old_addr {old_addr} remained in topic_2_2: {addrs:?}"
        );

        snd.stop();
        lis.stop();
        drop(snd);
        drop(lis);

        let con = rusqlite::Connection::open(&db_path).unwrap();
        let mut stmt = con
            .prepare("SELECT addr FROM sender_listener WHERE listener_topic = 'topic_2_2'")
            .unwrap();
        let rows: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            rows.contains(&new_addr),
            "sender_listener missing new_addr {new_addr}: {rows:?}"
        );
        assert!(
            !rows.contains(&old_addr),
            "sender_listener still has old_addr {old_addr}: {rows:?}"
        );
        drop(stmt);
        drop(con);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn incompressible_payload_boundary_and_oversize_keeps_connection_alive() {
        let _guard = client_run_test_lock();

        struct SettingsRestore {
            prev_max: usize,
            prev_thr: usize,
        }
        impl Drop for SettingsRestore {
            fn drop(&mut self) {
                let _ = crate::settings::set_max_message_size(self.prev_max);
                let _ = crate::settings::set_compress_threshold(self.prev_thr);
            }
        }
        let _restore = SettingsRestore {
            prev_max: crate::settings::max_message_size(),
            prev_thr: crate::settings::compress_threshold(),
        };
        assert!(crate::settings::set_max_message_size(65536));
        assert!(crate::settings::set_compress_threshold(512));

        let dir = std::env::temp_dir().join(format!(
            "liner_payload_limit_2_3_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("shared.sqlite");
        let db_str = db_path.to_str().unwrap();

        let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

        extern "C" fn noop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _len: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        extern "C" fn collect_cb(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            len: usize,
            udata: *mut libc::c_void,
        ) {
            unsafe {
                let bytes = std::slice::from_raw_parts(data, len).to_vec();
                let rec = &*(udata as *const Mutex<Vec<Vec<u8>>>);
                rec.lock().unwrap().push(bytes);
            }
        }

        let lis = Client::new_sqlite("lis_2_3", "topic_2_3", "127.0.0.1:0", db_str).unwrap();
        let snd = Client::new_sqlite("snd_2_3", "snd_2_3_t", "127.0.0.1:0", db_str).unwrap();
        assert!(lis.run(
            collect_cb,
            UData(Arc::as_ptr(&received) as *mut libc::c_void)
        ));
        assert!(snd.run(noop_cb, UData::null()));

        // Deterministic incompressible bytes via xorshift64.
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut gen_bytes = |n: usize| -> Vec<u8> {
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                out.push((state & 0xff) as u8);
            }
            out
        };
        let exact_max = gen_bytes(65515);
        let too_big = gen_bytes(65516);

        assert!(snd.send_to("topic_2_3", &exact_max, true));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !received.lock().unwrap().iter().any(|b| b == &exact_max) {
            assert!(
                std::time::Instant::now() < deadline,
                "65515-byte incompressible message was not delivered"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        assert!(!snd.send_to("topic_2_3", &too_big, true));
        assert_eq!(snd.last_error(), ErrorCode::InvalidArg);

        assert!(snd.send_to("topic_2_3", b"after_oversize", true));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !received
            .lock()
            .unwrap()
            .iter()
            .any(|b| b == b"after_oversize")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "connection did not stay alive after oversize rejection"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        snd.stop();
        lis.stop();
        drop(snd);
        drop(lis);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
