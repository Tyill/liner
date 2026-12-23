use crate::mempool::Mempool;
use crate::message::Message;
use crate::store::Store;
use crate::{print_error, print_debug};
use crate::settings;
use crate::common;
use crate::hello::{self, Hello, HelloAck, HelloResult};
use crate::status::{
    StatusEmitter, StatusMsg, LNR_SENDER_ROUTE_LOST, LNR_SENDER_SEND_ERROR, LNR_SENDER_STORE_ERROR,
};

use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::sync::{Arc, Mutex, Condvar};
use std::sync::atomic::{AtomicBool, Ordering};
use std::collections::{HashMap, HashSet, VecDeque};
use std::thread;
use std::io::{BufWriter, Read, Write};
use std::net::TcpStream;

mod enqueue;
mod peers;
mod routes;
mod write;

use self::write::*;

/// Topic reported in status callbacks for a peer slot. Shared by the slot's `Address` /
/// `WriteStream` so a later user route can replace the internal one (see `ensure_send_route`).
type RouteTopic = Arc<Mutex<String>>;

fn route_topic(topic: &str) -> RouteTopic {
    Arc::new(Mutex::new(topic.to_string()))
}

fn route_label(topic: &RouteTopic) -> String {
    topic.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Peer keys on the wire, learned from its hello-ack. Messages are created and stored under
/// the sender's local keys; on a shared store both sets coincide, on isolated files they do not.
/// A topic the peer did not list has no wire key ([`PeerWire::topic_key`] is `None`): such a
/// message is never written, under a local key it would reach the peer as another topic.
/// Cheap to clone (table and maps are shared), so the writer takes a snapshot per batch.
#[derive(Clone)]
struct PeerWire{
    connection_key: i32,
    topics: Arc<HashMap<String, i32>>, // topic -> key in the listener's store
    topic_keys: Arc<Mutex<HashMap<String, i32>>>, // topic -> key in the sender's store
    topic_map: Arc<Mutex<HashMap<i32, i32>>>, // sender's key -> listener's key, rebuilt when `topic_keys` grows
    topic_keys_len: Arc<std::sync::atomic::AtomicUsize>,
}
impl PeerWire{
    fn new(ack: &HelloAck, topic_keys: Arc<Mutex<HashMap<String, i32>>>) -> PeerWire{
        PeerWire{
            connection_key: ack.key,
            topics: Arc::new(ack.topics.iter().map(|(key, topic)| (topic.clone(), *key)).collect()),
            topic_keys,
            topic_map: Arc::new(Mutex::new(HashMap::new())),
            topic_keys_len: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Whether the peer listed `topic` in the hello-ack this wire comes from.
    fn has_topic(&self, topic: &str) -> bool{
        self.topics.contains_key(topic)
    }

    /// The peer's key of the topic stored locally under `local_key`; `None` for a topic the
    /// peer did not list.
    fn topic_key(&self, local_key: i32) -> Option<i32>{
        let local = self.topic_keys.lock().unwrap_or_else(|e| e.into_inner());
        if self.topic_keys_len.load(Ordering::Relaxed) != local.len(){
            *self.topic_map.lock().unwrap_or_else(|e| e.into_inner()) = local
                .iter()
                .filter_map(|(topic, key)| self.topics.get(topic).map(|peer| (*key, *peer)))
                .collect();
            self.topic_keys_len.store(local.len(), Ordering::Relaxed);
        }
        self.topic_map.lock().unwrap_or_else(|e| e.into_inner()).get(&local_key).copied()
    }

    /// The local name of the topic stored under `local_key`; `None` for a key that is not a
    /// topic of this store.
    fn topic_name(&self, local_key: i32) -> Option<String> {
        self.topic_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|(_, key)| **key == local_key)
            .map(|(topic, _)| topic.clone())
    }
}

/// Hello-acks of the connected peers, shared between the API thread ([`Sender::ensure_send_route`])
/// and the writer thread ([`append_streams`]): a route is used only for a topic the peer listed.
#[derive(Default)]
struct PeerTables{
    /// By peer slot: the wire keys of its current connection.
    wires: Mutex<HashMap<usize, Arc<Mutex<PeerWire>>>>,
    /// `(slot, topic)`: the peer's hello-ack did not list the topic, with the wire that refused it
    /// (a later hello-ack decides again).
    refused: Mutex<HashMap<(usize, String), Arc<Mutex<PeerWire>>>>,
    /// `(slot, topic)`: routes used before the connection answered; its hello-ack decides them.
    unverified: Mutex<HashSet<(usize, String)>>,
}

impl PeerTables{
    /// The connection of slot `ix` answered its hello with `ack` and writes through `wire`.
    fn connected(&self, ix: usize, addr: &str, ack: &HelloAck, wire: &Arc<Mutex<PeerWire>>){
        if ack.truncated{
            print_error!(&format!(
                "peer {} lists {} topics and cuts its table: topics beyond that are not reachable",
                addr, ack.len()
            ));
        }
        let pending: Vec<String> = self
            .unverified
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(slot, _)| *slot == ix)
            .map(|(_, topic)| topic.clone())
            .collect();
        self.unverified.lock().unwrap_or_else(|e| e.into_inner()).retain(|(slot, _)| *slot != ix);
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        refused.retain(|(slot, _), _| *slot != ix);
        for topic in pending{
            if !ack.topics.iter().any(|(_, t)| t == &topic){
                print_error!(&format!("peer {} does not accept topic {}, route dropped", addr, topic));
                refused.insert((ix, topic), wire.clone());
            }
        }
        self.wires.lock().unwrap_or_else(|e| e.into_inner()).insert(ix, wire.clone());
    }

    fn wire_of(&self, ix: usize) -> Option<Arc<Mutex<PeerWire>>>{
        self.wires.lock().unwrap_or_else(|e| e.into_inner()).get(&ix).cloned()
    }

    /// Whether `wire` refused `topic` for slot `ix`.
    fn is_refused(&self, ix: usize, topic: &str, wire: &Arc<Mutex<PeerWire>>) -> bool{
        self.refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(ix, topic.to_owned()))
            .is_some_and(|w| Arc::ptr_eq(w, wire))
    }

    /// The peer subscribed to `topic` again: an earlier refusal is void.
    fn topic_subscribed(&self, topic: &str){
        self.refused.lock().unwrap_or_else(|e| e.into_inner()).retain(|(_, t), _| t != topic);
    }
}

struct WriteStream{
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    stream: Arc<Option<TcpStream>>,
    last_send_mess_number: u64,
    last_mess_number: u64,
    is_active: bool,
    has_close_request: bool,
    is_closed: bool,
    /// At-least-once messages already written to TCP, waiting for the listener ACK
    /// (`last_mess_number`). Ascending `number_mess`. Kept out of the send slot so each
    /// write does not rescan them; counted toward `max_send_queue` via `unacked_count`.
    unacked: VecDeque<Message>,
    unacked_count: Arc<std::sync::atomic::AtomicUsize>,
    /// `None` until the connection's hello-ack is read (see `connect_hello`). Shared with
    /// [`Sender::peers`]: replaced in place when a later hello-ack lists more topics.
    wire: Option<Arc<Mutex<PeerWire>>>,
    /// Failures in a row before this connection opened: a connection that does not outlive
    /// the longest pause ([`settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS`]) counts as the next of them.
    backoff: ReconnectBackoff,
    opened_at: Instant,
    /// Last write through the socket, data or ping: a connection silent for
    /// [`settings::SENDER_PING_INTERVAL_MS`] is pinged (`ping_idle_streams`).
    last_write: Instant,
    /// When the oldest ping without a pong was written; `None` while no ping is unanswered. One
    /// unanswered for [`settings::SENDER_PONG_TIMEOUT_MS`] costs the connection.
    pong_wait_since: Option<Instant>,
}
impl WriteStream {
    pub fn new() -> WriteStream {
        Self{
            ix: 0,
            connection_key: 0,
            address: "".to_string(),
            topic: route_topic(""),
            listener_name: String::new(),
            stream: Arc::new(None),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: true,
            is_closed: true,
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now(),
            last_write: Instant::now(),
            pong_wait_since: None,
            wire: None,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
    fn sync_unacked_count(&self) {
        self.unacked_count.store(self.unacked.len(), Ordering::Release);
    }
    /// Record the listener ACK; returns the unacked messages it covers (caller frees them).
    fn apply_ack(&mut self, last_mess_number: u64) -> Vec<Message> {
        self.last_mess_number = last_mess_number;
        let acked = self.unacked.partition_point(|m| m.number_mess <= last_mess_number);
        let drained = self.unacked.drain(..acked).collect();
        self.sync_unacked_count();
        drained
    }
}

/// Reconnect schedule of one address of the connect queue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReconnectBackoff{
    /// Attempts in a row that did not give a lasting connection.
    failures: u32,
    /// Earliest time of the next attempt. `None`: connect on the next turn of the sender loop
    /// (a new address, a connection that just closed).
    retry_at: Option<Instant>,
}

impl ReconnectBackoff{
    /// Pause after `failures` attempts in a row: 100, 200, 400 ms, ... up to the periodic round.
    fn pause(failures: u32) -> Duration{
        let step = 1u64 << failures.saturating_sub(1).min(16);
        Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS.saturating_mul(step))
            .min(Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS))
    }

    /// The attempt did not give a lasting connection: one more failure, the next pause.
    fn failed(self, now: Instant) -> Self{
        let failures = self.failures.saturating_add(1);
        Self{ failures, retry_at: Some(now + Self::pause(failures)) }
    }

    /// The same failures with no pause: for a connection that opened after them.
    fn connected(self) -> Self{
        Self{ failures: self.failures, retry_at: None }
    }
}

#[derive(Clone)]
struct Address{
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    unacked_count: Arc<std::sync::atomic::AtomicUsize>,
    backoff: ReconnectBackoff,
}

type MempoolList = Vec<Arc<Mutex<Mempool>>>;
type MessList = Vec<Option<Vec<Message>>>; 
type WriteStreamList = Vec<Arc<Mutex<WriteStream>>>; 

pub struct Sender{
    addrs_for: HashMap<String, usize>, // key addr, value addr_index
    slot_addrs: Vec<String>,           // by addr_index
    slot_listener_names: Vec<String>,  // by addr_index
    route_topics: Vec<RouteTopic>, // by addr_index
    saved_routes: HashSet<(String, String)>, // (addr, listener_topic) in sender_listener
    addrs_new: Arc<Mutex<Vec<Address>>>,
    messages: Arc<Mutex<MessList>>, 
    mempools: Arc<Mutex<MempoolList>>, 
    last_mess_number: Vec<u64>,
    connection_key: Vec<i32>,
    slot_connection_keys: Arc<Mutex<Vec<i32>>>,
    peer_mempools: Vec<Arc<Mutex<Mempool>>>,
    unacked_counts: Vec<Arc<std::sync::atomic::AtomicUsize>>,
    topic_keys: Arc<Mutex<HashMap<String, i32>>>, // listener_topic -> key in the sender's store
    hello_frame: Arc<Vec<u8>>,
    failed_addrs: Arc<Mutex<HashSet<String>>>,
    has_failed_addrs: Arc<AtomicBool>,
    rebound_addrs: Arc<Mutex<Vec<(usize, String, String)>>>,
    has_rebound_addrs: Arc<AtomicBool>,
    is_new_addr: Arc<AtomicBool>,
    is_close: Arc<AtomicBool>,
    is_alive: Arc<AtomicBool>,
    delay_write_cvar: Arc<(Mutex<bool>, Condvar)>,
    wdelay_thread: Option<JoinHandle<()>>,
    /// Peers known by address only (`add_peer_addr`) that have not answered a hello yet.
    pending_peers: Vec<String>,
    /// Subset of `pending_peers` whose failed greeting was already reported.
    reported_peers: HashSet<String>,
    /// Earliest next hello of a peer that failed slowly (timeouts, not a refused connection):
    /// one such attempt costs its connect and hello timeouts, so it is not repeated per call.
    hello_retry_at: HashMap<String, Instant>,
    /// Hello-acks of the connected peers; a route serves only a topic its peer listed.
    peers: Arc<PeerTables>,
    status_emitter: StatusEmitter,
}

/// Outcome of [`Sender::ensure_send_route`] for one (address, topic) route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteCheck {
    /// Enqueue: the peer listed the topic in its hello-ack (or has not answered yet, which its
    /// hello-ack then decides, see [`PeerTables::connected`]).
    Ready,
    /// The peer answered a hello without this topic: it does not accept it (any more).
    Refused,
    /// The address is gone from the store catalog: the route cache is stale.
    UnknownAddr,
    /// The peer could not be asked (down, not answering, hello throttled).
    Unreachable,
    /// The store failed.
    Error,
}

impl RouteCheck {
    pub(crate) fn is_ready(self) -> bool {
        self == RouteCheck::Ready
    }
}

/// Result of enqueueing a message on the sender worklist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnqueueResult {
    Ok,
    Busy,
    TooLarge,
    Fail,
}

impl Sender {
    pub fn new(db: Arc<Mutex<dyn Store>>, source_topic: &str, status_emitter: StatusEmitter)->Sender{
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(Vec::new()));
        let messages_ = messages.clone();
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(Vec::new()));
        let mempools_ = mempools.clone();
        let addrs_for: HashMap<String, usize> = HashMap::new();
        let topic_keys: Arc<Mutex<HashMap<String, i32>>> = Arc::new(Mutex::new(HashMap::new()));
        let topic_keys_thread = topic_keys.clone();
        // Every connection opens with this hello; the listener answers with the wire keys.
        let hello_frame: Arc<Vec<u8>> = {
            let db_guard = db.lock().unwrap_or_else(|e| e.into_inner());
            let frame = Hello::new(db_guard.unique_name(), source_topic, db_guard.source_localhost(), 0)
                .map(|hello| {
                    let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
                    hello.encode(&mut frame);
                    frame
                })
                .inspect_err(|err| {
                    print_error!(&format!(
                        "hello (unique name {}, source topic {}): {:?}",
                        db_guard.unique_name(), source_topic, err
                    ));
                })
                .unwrap_or_default();
            Arc::new(frame)
        };
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let mut addrs_new_ = addrs_new.clone();
        db.lock().unwrap_or_else(|e| e.into_inner()).set_source_topic(source_topic);
        let db_thread = db.clone();
        let status_emitter_thread = status_emitter.clone();
        
        let delay_write_cvar = Arc::new((Mutex::new(false), Condvar::new()));
        let delay_write_cvar_ = delay_write_cvar.clone();
        let is_new_addr = Arc::new(AtomicBool::new(false));
        let is_new_addr_ = is_new_addr.clone();
        let is_close = Arc::new(AtomicBool::new(false));
        let is_close_ = is_close.clone();
        let is_alive = Arc::new(AtomicBool::new(true));
        let is_alive_thread = is_alive.clone();
        let slot_connection_keys: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
        let slot_connection_keys_thread = slot_connection_keys.clone();
        let failed_addrs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let failed_addrs_ = failed_addrs.clone();
        let has_failed_addrs = Arc::new(AtomicBool::new(false));
        let has_failed_addrs_ = has_failed_addrs.clone();
        let rebound_addrs: Arc<Mutex<Vec<(usize, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let rebound_addrs_ = rebound_addrs.clone();
        let has_rebound_addrs = Arc::new(AtomicBool::new(false));
        let has_rebound_addrs_ = has_rebound_addrs.clone();
        let hello_frame_sender = hello_frame.clone();
        let peers: Arc<PeerTables> = Arc::new(PeerTables::default());
        let peers_thread = peers.clone();
        let wdelay_thread = thread::spawn(move||{
            let status_on_panic = status_emitter_thread.clone();
            let is_close_on_panic = is_close_.clone();
            let mut streams: WriteStreamList = Vec::new();
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut prev_time: [u64; 2] = [common::current_time_ms(); 2];
                let mut ppl_wait = false;
                // Earliest retry of an address in reconnect backoff (see [`ReconnectBackoff`]).
                let mut retry_at: Option<Instant> = None;
                // The ping step runs at most once per maintenance period: under load every send wakes
                // this loop, and the step costs a read on every open connection.
                let mut ping_turn_at = Instant::now();
                while !is_close_.load(Ordering::Acquire) {
                    // write delay cycle
                    let (lock, cvar) = &*delay_write_cvar_;
                    let mut can_write;
                    {
                        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
                        // Only start a write when a stream is free. If messages are pending but
                        // the writer is busy, wait for write-complete notify — do not busy-spin
                        // on this lock (that stalls every send_to).
                        can_write = check_writable_messages(&streams, &messages_);
                        if !can_write && !ppl_wait && !is_new_addr_.load(Ordering::Relaxed){
                            *_started = false;
                            // Wake-on-work via cvar; long timeout only for periodic maintenance
                            // and until the next attempt of an address in backoff.
                            let maintenance = Duration::from_millis(settings::SENDER_THREAD_WAIT_TIMEOUT_MS);
                            let until_retry = retry_at
                                .map_or(maintenance, |at| at.saturating_duration_since(Instant::now()));
                            _started = cvar
                                .wait_timeout(_started, maintenance.min(until_retry))
                                .unwrap_or_else(|e| e.into_inner())
                                .0;
                            can_write = check_writable_messages(&streams, &messages_);
                        }
                    }
                    let ctime = common::current_time_ms();
                    if check_available_stream(&is_new_addr_, ctime, &mut prev_time[0])
                        || retry_at.is_some_and(|at| at <= Instant::now())
                    {
                        retry_at = append_streams(
                            &mut streams,
                            &mut addrs_new_,
                            &db_thread,
                            &messages_,
                            &mempools_,
                            &failed_addrs_,
                            &has_failed_addrs_,
                            &rebound_addrs_,
                            &has_rebound_addrs_,
                            &is_new_addr_,
                            &hello_frame,
                            &topic_keys_thread,
                            &peers_thread,
                            &status_emitter_thread,
                        );
                        can_write = check_writable_messages(&streams, &messages_);
                    }
                    if settings::SENDER_THREAD_IDLE_BACKOFF_MS > 0 && !can_write {
                        std::thread::sleep(Duration::from_millis(settings::SENDER_THREAD_IDLE_BACKOFF_MS));
                        can_write = check_writable_messages(&streams, &messages_);
                    }
                    ppl_wait = can_write;
                    if can_write{
                        if test_take_panic_wdelay() {
                            panic!("injected wdelay panic");
                        }
                        send_mess_to_listener(
                            &streams,
                            &messages_,
                            &mempools_,
                            &delay_write_cvar_,
                            &status_emitter_thread,
                        );
                    }
                    if timeout_update_last_mess_number(ctime, &mut prev_time[1]){
                        update_last_mess_number(
                            &mut streams,
                            &db_thread,
                            &messages_,
                            &mempools_,
                            &status_emitter_thread,
                        );
                    }
                    check_streams_close(
                        &mut streams,
                        &addrs_new_,
                        &db_thread,
                        &messages_,
                        &mempools_,
                        &status_emitter_thread,
                        &is_new_addr_,
                    );
                    if ping_turn_at.elapsed()
                        >= Duration::from_millis(settings::SENDER_THREAD_WAIT_TIMEOUT_MS)
                    {
                        ping_turn_at = Instant::now();
                        ping_idle_streams(&streams, ping_turn_at);
                    }
                }
            })) {
                is_alive_thread.store(false, Ordering::Release);
                let msg = format!(
                    "sender thread panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
                if !is_close_on_panic.load(Ordering::Acquire) {
                    status_on_panic.emit(LNR_SENDER_SEND_ERROR, "", "", &msg);
                }
            }
            is_alive_thread.store(false, Ordering::Release);
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                close_streams(
                    &streams,
                    &addrs_new_,
                    &slot_connection_keys_thread,
                    &db_thread,
                    &messages_,
                    &mempools_,
                    &status_emitter_thread,
                );
            })) {
                let msg = format!(
                    "sender thread close_streams panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
            }
        });
        Self{
            addrs_for,
            slot_addrs: Vec::new(),
            slot_listener_names: Vec::new(),
            route_topics: Vec::new(),
            saved_routes: HashSet::new(),
            addrs_new,
            messages,
            mempools,
            last_mess_number: Vec::new(),
            connection_key: Vec::new(),
            slot_connection_keys,
            peer_mempools: Vec::new(),
            topic_keys,
            hello_frame: hello_frame_sender,
            unacked_counts: Vec::new(),
            failed_addrs,
            has_failed_addrs,
            rebound_addrs,
            has_rebound_addrs,
            is_new_addr,
            is_close,
            is_alive,
            delay_write_cvar,
            wdelay_thread: Some(wdelay_thread),
            pending_peers: Vec::new(),
            reported_peers: HashSet::new(),
            hello_retry_at: HashMap::new(),
            peers,
            status_emitter,
        }
    }

    pub fn is_alive(&self) -> bool {
        self.is_alive.load(Ordering::Acquire)
    }

    pub fn alive_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.is_alive)
    }

    pub fn worker_thread_ids(&self) -> Vec<std::thread::ThreadId> {
        let mut ids = Vec::with_capacity(1);
        if let Some(ref h) = self.wdelay_thread {
            ids.push(h.thread().id());
        }
        ids
    }

}

#[cfg(test)]
static INJECT_WDELAY_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_TASK_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_LOCK_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_MESSAGES_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PAUSED_WRITE_ADDRS: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();

#[cfg(test)]
fn test_take_panic_wdelay() -> bool {
    INJECT_WDELAY_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_wdelay() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_task() -> bool {
    INJECT_WRITE_TASK_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_task() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_lock() -> bool {
    INJECT_WRITE_LOCK_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_lock() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_messages() -> bool {
    INJECT_WRITE_MESSAGES_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_messages() -> bool {
    false
}

#[cfg(test)]
fn test_write_stream_paused(addr: &str) -> bool {
    PAUSED_WRITE_ADDRS
        .get()
        .map(|m| m.lock().unwrap_or_else(|e| e.into_inner()).contains(addr))
        .unwrap_or(false)
}
#[cfg(not(test))]
#[inline]
fn test_write_stream_paused(_addr: &str) -> bool {
    false
}

#[cfg(test)]
mod tests;
// Test hooks for other modules' tests; without the `sqlite` feature some stay unused.
#[cfg(test)]
#[cfg_attr(not(feature = "sqlite"), allow(unused_imports))]
pub(crate) use tests::{
    SenderPanicInjectGuard, test_inject_wdelay_panic, test_inject_write_lock_panic,
    test_inject_write_messages_panic, test_inject_write_task_panic, test_pause_write_stream_addrs,
};
