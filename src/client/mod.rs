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

#[macro_use]
mod macros;

mod internal_channel;
mod lifecycle;
mod peers;
mod send;

use self::internal_channel::*;
use self::peers::*;
use self::send::*;

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(1);
static LIVE_CLIENTS: OnceLock<Mutex<Vec<u64>>> = OnceLock::new();

fn live_clients() -> &'static Mutex<Vec<u64>> {
    LIVE_CLIENTS.get_or_init(|| Mutex::new(Vec::new()))
}

const TLS_LAST_ERROR_CAP: usize = 64;

type LastError = (u64, ErrorCode, String);

thread_local! {
    /// `(client_id, code, message)`, at most [`TLS_LAST_ERROR_CAP`] of them. A list, not a
    /// map: a thread works with a few clients, found in a couple of comparisons.
    static TLS_LAST_ERROR: std::cell::RefCell<Vec<LastError>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn tls_set_last_error(client_id: u64, code: ErrorCode, msg: &str) {
    TLS_LAST_ERROR.with(|cell| {
        let mut errors = cell.borrow_mut();
        if let Some((_, c, m)) = errors.iter_mut().find(|(id, _, _)| *id == client_id) {
            // Left as is when it says this already: the `Ok` after every send.
            if *c != code || m.as_str() != msg {
                *c = code;
                m.clear();
                m.push_str(msg);
            }
            return;
        }
        if errors.len() >= TLS_LAST_ERROR_CAP {
            let live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
            errors.retain(|(id, _, _)| live.contains(id));
        }
        errors.push((client_id, code, msg.to_string()));
    });
}

fn tls_get_last_error_code(client_id: u64) -> Option<ErrorCode> {
    TLS_LAST_ERROR.with(|cell| {
        cell.borrow()
            .iter()
            .find(|(id, _, _)| *id == client_id)
            .map(|(_, code, _)| *code)
    })
}

fn tls_get_last_error_msg(client_id: u64) -> Option<String> {
    TLS_LAST_ERROR.with(|cell| {
        cell.borrow()
            .iter()
            .find(|(id, _, _)| *id == client_id)
            .map(|(_, _, msg)| msg.clone())
    })
}

fn tls_remove_last_error(client_id: u64) {
    TLS_LAST_ERROR.with(|cell| {
        cell.borrow_mut().retain(|(id, _, _)| *id != client_id);
    });
}

/// Listener addresses of a topic as last taken from the store, with the turn of `send_to`:
/// the index of the address its next call takes, and the cached `Sender` route for each
/// address (validated by `Sender::route_gen` and `Sender::listed_gen`).
#[derive(Debug, Default, Clone)]
struct TopicRoute {
    addrs: Vec<String>,
    next: usize,
    /// The topic is in `ClientState.related_topics` already (a send through this entry put
    /// it there): that lookup is skipped. A new entry starts with `false`.
    related: bool,
    topic_key: Option<i32>,
    route_gen: u64,
    listed_gen: u64,
    cached_ix: Vec<Option<usize>>,
    cached_listed: Vec<Option<bool>>,
}

impl TopicRoute {
    fn new(addrs: Vec<String>) -> Self {
        let len = addrs.len();
        Self {
            addrs,
            next: 0,
            related: false,
            topic_key: None,
            route_gen: 0,
            listed_gen: 0,
            cached_ix: vec![None; len],
            cached_listed: vec![None; len],
        }
    }

    /// Index of the address for this `send_to`; the next call takes the following one,
    /// round robin. Taken modulo the current length: a listener may have left the list.
    fn take_turn(&mut self) -> usize {
        let index = self.next % self.addrs.len();
        self.next = (index + 1) % self.addrs.len();
        index
    }

    /// Compact `addrs`, `cached_ix`, and `cached_listed` in place, preserving order.
    /// Returns `true` when at least one address was removed.
    fn retain_addrs(&mut self, mut keep: impl FnMut(&str) -> bool) -> bool {
        let before = self.addrs.len();
        let mut write = 0;
        for read in 0..before {
            if keep(&self.addrs[read]) {
                if write != read {
                    self.addrs.swap(write, read);
                    self.cached_ix.swap(write, read);
                    self.cached_listed.swap(write, read);
                }
                write += 1;
            }
        }
        if write != before {
            self.addrs.truncate(write);
            self.cached_ix.truncate(write);
            self.cached_listed.truncate(write);
            true
        } else {
            false
        }
    }

    fn sync_cache_gens(&mut self, route_gen: u64, listed_gen: u64) {
        if self.route_gen != route_gen {
            self.cached_ix.fill(None);
            self.cached_listed.fill(None);
            self.route_gen = route_gen;
            self.listed_gen = listed_gen;
        } else if self.listed_gen != listed_gen {
            self.cached_listed.fill(None);
            self.listed_gen = listed_gen;
        }
    }

    fn cached_route_at(
        &mut self,
        idx: usize,
        route_gen: u64,
        listed_gen: u64,
    ) -> Option<crate::sender::PreparedRoute> {
        self.sync_cache_gens(route_gen, listed_gen);
        let topic_key = self.topic_key?;
        let ix = (*self.cached_ix.get(idx)?)?;
        let listed = (*self.cached_listed.get(idx)?)?;
        Some(crate::sender::PreparedRoute::new(ix, topic_key, listed))
    }

    fn store_route_at(
        &mut self,
        idx: usize,
        route: crate::sender::PreparedRoute,
        route_gen: u64,
        listed_gen: u64,
    ) {
        self.sync_cache_gens(route_gen, listed_gen);
        if self.topic_key != Some(route.listener_topic_key()) {
            self.cached_ix.fill(None);
            self.cached_listed.fill(None);
            self.topic_key = Some(route.listener_topic_key());
        }
        if let (Some(ix_slot), Some(listed_slot)) =
            (self.cached_ix.get_mut(idx), self.cached_listed.get_mut(idx))
        {
            *ix_slot = Some(route.ix());
            *listed_slot = Some(route.listed);
        }
    }

    fn fill_cached_routes(
        &mut self,
        route_gen: u64,
        listed_gen: u64,
        out: &mut Vec<crate::sender::PreparedRoute>,
    ) -> bool {
        self.sync_cache_gens(route_gen, listed_gen);
        out.clear();
        let Some(topic_key) = self.topic_key else {
            return false;
        };
        let len = self.addrs.len();
        if self.cached_ix.len() != len || self.cached_listed.len() != len {
            return false;
        }
        out.reserve(len);
        for (&ix, &listed) in self.cached_ix.iter().zip(self.cached_listed.iter()) {
            match (ix, listed) {
                (Some(ix), Some(true)) => {
                    out.push(crate::sender::PreparedRoute::new(ix, topic_key, true));
                }
                _ => {
                    out.clear();
                    return false;
                }
            }
        }
        true
    }

    fn store_routes(
        &mut self,
        routes: &[crate::sender::PreparedRoute],
        route_gen: u64,
        listed_gen: u64,
    ) {
        if routes.len() != self.addrs.len() {
            return;
        }
        self.sync_cache_gens(route_gen, listed_gen);
        if let Some(first) = routes.first() {
            self.topic_key = Some(first.listener_topic_key());
        }
        for ((ix_slot, listed_slot), route) in self
            .cached_ix
            .iter_mut()
            .zip(self.cached_listed.iter_mut())
            .zip(routes.iter())
        {
            *ix_slot = Some(route.ix());
            *listed_slot = Some(route.listed);
        }
    }
}

struct ClientState {
    client_id: u64,
    /// Optional address published to the store catalog (see [`Client::set_advertise_addr`]).
    advertise: Option<String>,
    listener: Option<Listener>,
    sender: Option<Sender>,
    is_run: bool,
    /// Latches `true` on the first `run()` and stays `true` after `stop()`.
    /// `set_status_cb` is allowed only while both `is_run` and `has_run` are `false`.
    has_run: bool,
    /// True while `stop()` or `run()`-rollback is joining background workers outside `state`.
    stopping: bool,
    /// ThreadIds of active background workers (`stream_thread`, `receive_thread`, the sender thread).
    worker_threads: Vec<std::thread::ThreadId>,
    address_topic: HashMap<String, TopicRoute>,
    /// Per topic: listeners dropped from `address_topic` by a failed connect while other
    /// listeners of the topic stayed ([`apply_failed_routes`]). `send_all` still queues their
    /// copy: a failed connect does not unsubscribe the peer.
    lost_routes: HashMap<String, Vec<String>>,
    /// Routes resolved by the previous `send_all` on its warm path; reused, never read across calls.
    route_scratch: Vec<crate::sender::PreparedRoute>,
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

/// Guard of `ClientRepr::state`: the lock, and with it the deferral of the status events and
/// log lines raised on this thread. The fields drop in order: the lock goes first, then the
/// queued statuses are delivered, the log lines last. Neither `status_cb` nor a log callback
/// that answers an error with a call on this client (`client_fail!` logs under this guard)
/// meets the lock held; and a log callback runs after the status deferral of this client has
/// ended, so a status it raises on another client is delivered at once, not queued for a
/// thread that never drains it.
struct StateGuard<'a> {
    lock: std::sync::MutexGuard<'a, ClientState>,
    _status: crate::status::Defer<'a>,
    _log: crate::log::Deferring,
}

impl std::ops::Deref for StateGuard<'_> {
    type Target = ClientState;

    fn deref(&self) -> &ClientState {
        &self.lock
    }
}

impl std::ops::DerefMut for StateGuard<'_> {
    fn deref_mut(&mut self) -> &mut ClientState {
        &mut self.lock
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
///
/// Dropping the client inside its own callback (`receive` / status callback, log callback) is
/// not supported: [`ClientRepr::stop`] is refused there, and the stop that frees the client
/// would join the calling thread.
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
        .push(client_id);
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
                is_run: false,
                has_run: false,
                stopping: false,
                worker_threads: Vec::new(),
                address_topic: HashMap::new(),
                lost_routes: HashMap::new(),
                route_scratch: Vec::new(),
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
    fn lock_state(&self) -> StateGuard<'_> {
        StateGuard {
            lock: self.state.lock().unwrap_or_else(|e| e.into_inner()),
            _status: self.status_emitter.defer(),
            _log: crate::log::Deferring::enter(),
        }
    }

    /// Wait until any in-flight `stop()` / `run()`-rollback finishes.
    /// Returns `(guard, true)` if the caller is one of the stopping worker threads
    /// (must not wait on `lifecycle_cvar` to avoid deadlocking with `join()`).
    fn lock_state_wait_stopping(&self) -> (StateGuard<'_>, bool) {
        let mut guard = self.lock_state();
        let me = std::thread::current().id();
        while guard.stopping {
            if guard.worker_threads.contains(&me) {
                return (guard, true);
            }
            guard.lock = self
                .lifecycle_cvar
                .wait(guard.lock)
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
    /// `lnr_delete_client` either sees this call (ordered by the registry mutex) or no longer
    /// finds the handle.
    pub(crate) fn enter_ffi_call(&self) {
        self.active_calls.fetch_add(1, Ordering::Relaxed);
    }

    /// Number of FFI calls in flight on this handle. `Acquire` pairs with `Release` in
    /// [`Self::leave_ffi_call`] (via the RMW release sequence) so work done before a call
    /// left happens-before `lnr_delete_client` drops the client after observing `0`.
    pub(crate) fn in_flight_calls(&self) -> usize {
        self.active_calls.load(Ordering::Acquire)
    }

    /// Unregisters a call registered by [`Self::enter_ffi_call`].
    pub(crate) fn leave_ffi_call(&self) {
        self.active_calls.fetch_sub(1, Ordering::Release);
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

    /// Set the status / background-error callback once before the first `run` (init-only).
    ///
    /// Passing `None`, calling again after a successful call, calling during or after the first
    /// `run` (including after `stop`), or calling inside a user callback returns `false` with
    /// `InvalidArg` and leaves the slot unchanged.
    pub fn set_status_cb(&self, cb: Option<StatusCbackIntern>, udata: UData) -> bool {
        if crate::status::in_user_callback() {
            return set_fail(
                self.client_id,
                ErrorCode::InvalidArg,
                "set_status_cb is not allowed inside a user callback",
            );
        }
        if cb.is_none() {
            return set_fail(
                self.client_id,
                ErrorCode::InvalidArg,
                "set_status_cb: callback must not be null",
            );
        }
        let installed = {
            let state = self.lock_state();
            if state.is_run || state.has_run {
                drop(state);
                return set_fail(
                    self.client_id,
                    ErrorCode::InvalidArg,
                    "set_status_cb is allowed only before the first run",
                );
            }
            self.status_emitter.set_callback(cb, udata)
        };
        if !installed {
            return set_fail(
                self.client_id,
                ErrorCode::InvalidArg,
                "set_status_cb: status callback is already set",
            );
        }
        tls_set_last_error(self.client_id, ErrorCode::Ok, "");
        true
    }

    /// For the tests of the C API: to raise a status on a thread of the test, where no call
    /// of the library is in flight.
    #[cfg(test)]
    pub(crate) fn status_emitter(&self) -> &StatusEmitter {
        &self.status_emitter
    }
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


#[cfg(test)]
mod tests;
