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

    /// The peer subscribed to `topic`: a route refused earlier is asked for again.
    pub fn topic_subscribed(&mut self, topic: &str) {
        self.peers.topic_subscribed(topic);
    }

    /// Whether a slow failed hello of `addr` is still throttled.
    fn hello_throttled(&self, addr: &str) -> bool {
        self.hello_retry_at.get(addr).is_some_and(|at| Instant::now() < *at)
    }

    fn apply_rebound_addrs(&mut self) {
        if !self.has_rebound_addrs.load(Ordering::Acquire) {
            return;
        }
        let entries = self
            .rebound_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        if let Ok(g) = self.rebound_addrs.lock() {
            if g.is_empty() {
                self.has_rebound_addrs.store(false, Ordering::Release);
            }
        }
        for (ix, old_addr, new_addr) in entries {
            if self.addrs_for.get(&old_addr) == Some(&ix) {
                self.addrs_for.remove(&old_addr);
            }
            self.addrs_for.insert(new_addr.clone(), ix);
            if let Some(slot) = self.slot_addrs.get_mut(ix) {
                *slot = new_addr.clone();
            }
            let topics: Vec<String> = self
                .saved_routes
                .iter()
                .filter(|(a, _)| a == &old_addr)
                .map(|(_, t)| t.clone())
                .collect();
            for topic in topics {
                self.saved_routes.remove(&(old_addr.clone(), topic.clone()));
                self.saved_routes.insert((new_addr.clone(), topic));
            }
        }
    }

    /// Greet, one by one, the peers known by address only that have not answered yet. A peer
    /// that is down costs its connect and hello timeouts and is reported once. The answers go
    /// to [`Self::apply_peer_acks`], which needs the store; takes no store lock.
    pub fn greet_pending_peers(&mut self) -> Vec<(String, HelloAck)> {
        let mut acks = Vec::new();
        let pending = std::mem::take(&mut self.pending_peers);
        for addr in pending {
            if self.hello_throttled(&addr) {
                // A peer that did not answer last time: the call does not wait its timeouts again.
                self.pending_peers.push(addr);
                continue;
            }
            let reported = self.reported_peers.contains(&addr);
            match self.probe_peer_quiet(&addr, reported) {
                Some(ack) => {
                    self.reported_peers.remove(&addr);
                    acks.push((addr, ack));
                }
                None => self.pending_peers.push(addr),
            }
        }
        acks
    }

    /// Apply hello-acks of [`Self::greet_pending_peers`] exactly as a peer that answered at
    /// start: catalog, routes and the lasting connection. Returns true when a route was opened.
    pub fn apply_peer_acks(&mut self, db: &mut dyn Store, acks: Vec<(String, HelloAck)>) -> bool {
        let mut opened = false;
        for (addr, ack) in acks {
            opened |= self.apply_peer_ack(db, &addr, &ack);
        }
        opened
    }

    /// Open a route to a probed peer for every topic its hello-ack lists (its source topic,
    /// the internal channel, subscriptions). The first route creates the peer slot and the
    /// connection, the rest attach to it. Returns false when no route could be opened.
    pub fn apply_peer_ack(&mut self, db: &mut dyn Store, addr: &str, ack: &HelloAck) -> bool {
        let mut opened = false;
        for (_, topic) in &ack.topics {
            if let Err(err) = db.publish_peer_addr(topic, addr, ack.name()) {
                print_error!(&format!("db.publish_peer_addr {}", err));
                continue;
            }
            if let Err(err) = db.save_listener_for_sender(addr, topic, ack.name()) {
                print_error!(&format!("db.save_listener_for_sender {}", err));
                continue;
            }
            if self.ensure_send_route(db, addr, topic).is_ready() {
                opened = true;
            }
        }
        if opened {
            wdelay_thread_notify(&self.delay_write_cvar);
        }
        opened
    }

    /// A peer known by address only that did not answer at start: the background retry
    /// greets it again until it does.
    /// A peer known by address only. It is greeted on the first send to a topic that is not
    /// known yet (see [`Sender::greet_pending_peers`]).
    pub fn add_pending_peer(&mut self, addr: &str) {
        if !self.pending_peers.iter().any(|known| known == addr) {
            self.pending_peers.push(addr.to_string());
        }
    }

    pub fn has_pending_peers(&self) -> bool {
        !self.pending_peers.is_empty()
    }

    /// [`Self::probe_peer`] with the failure report optional: a peer that stays down is
    /// reported once per address, not on every send.
    fn probe_peer_quiet(&mut self, addr: &str, reported: bool) -> Option<HelloAck> {
        match self.probe_peer(addr) {
            Ok(ack) => Some(ack),
            Err(err) => {
                if !reported {
                    print_error!(&format!("peer addr {}, {}", addr, err));
                }
                None
            }
        }
    }

    /// Open a throwaway connection to `addr`, send the hello, read the hello-ack, drop the
    /// socket. A failure that took its timeouts (unreachable host, a peer that accepts TCP and
    /// does not answer) throttles the next hello of this address for
    /// [`settings::SENDER_HELLO_RETRY_THROTTLE_MS`]; a refused connection is cheap and is retried
    /// on the next call.
    fn probe_peer(&mut self, addr: &str) -> Result<HelloAck, String> {
        let started = Instant::now();
        let timeout = Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
        let result = connect_with_timeout(addr, timeout).and_then(|mut stream| {
            let _ = stream.set_nodelay(true);
            hello_handshake(&mut stream, &self.hello_frame)
        });
        let slow = started.elapsed() >= Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
        if result.is_err() && slow {
            self.hello_retry_at
                .insert(addr.to_owned(), Instant::now() + Duration::from_millis(settings::SENDER_HELLO_RETRY_THROTTLE_MS));
        } else {
            self.hello_retry_at.remove(addr);
        }
        result.map_err(|err| err.to_string())
    }

    fn rebind_slot(
        &mut self,
        db: &mut dyn Store,
        ix: usize,
        new_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) {
        let old_addr = self.slot_addrs.get(ix).cloned().unwrap_or_default();
        if let Some(name_slot) = self.slot_listener_names.get_mut(ix) {
            if name_slot.is_empty() && !listener_name.is_empty() {
                *name_slot = listener_name.to_string();
            }
        }
        let peer_name = self
            .slot_listener_names
            .get(ix)
            .cloned()
            .unwrap_or_else(|| listener_name.to_string());
        if old_addr == new_addr {
            if !listener_topic.is_empty()
                && !self
                    .saved_routes
                    .contains(&(new_addr.to_string(), listener_topic.to_string()))
            {
                if db
                    .save_listener_for_sender(new_addr, listener_topic, &peer_name)
                    .is_ok()
                {
                    self.note_route(ix, new_addr, listener_topic);
                }
            }
            return;
        }
        if self.addrs_for.get(&old_addr) == Some(&ix) {
            self.addrs_for.remove(&old_addr);
        }
        self.addrs_for.insert(new_addr.to_string(), ix);
        if let Some(slot) = self.slot_addrs.get_mut(ix) {
            *slot = new_addr.to_string();
        }
        let mut topics: HashSet<String> = self
            .saved_routes
            .iter()
            .filter(|(a, _)| a == &old_addr)
            .map(|(_, t)| t.clone())
            .collect();
        if !listener_topic.is_empty() {
            topics.insert(listener_topic.to_string());
        }
        self.saved_routes.retain(|(a, _)| a != &old_addr);
        for topic in topics {
            if !old_addr.is_empty() {
                let _ = db.remove_sender_listener(&topic, &peer_name, &old_addr);
            }
            match db.save_listener_for_sender(new_addr, &topic, &peer_name) {
                Ok(()) => self.note_route(ix, new_addr, &topic),
                Err(err) => print_error!(&format!("db.save_listener_for_sender {}", err)),
            }
        }
        let (Some(&connection_key), Some(topic), Some(unacked_count)) = (
            self.connection_key.get(ix),
            self.route_topics.get(ix),
            self.unacked_counts.get(ix),
        ) else {
            return;
        };
        {
            let mut q = self.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
            q.retain(|a| a.ix != ix);
            q.push(Address {
                ix,
                connection_key,
                address: new_addr.to_string(),
                topic: topic.clone(),
                listener_name: peer_name,
                unacked_count: unacked_count.clone(),
                backoff: ReconnectBackoff::default(),
            });
        }
        self.is_new_addr.store(true, Ordering::Relaxed);
        wdelay_thread_notify(&self.delay_write_cvar);
    }

    /// Rebind an existing peer slot (or open one if pending messages exist in the store)
    /// when a listener announces a new address via `client_connected`.
    pub fn ensure_peer_route(
        &mut self,
        db: &mut dyn Store,
        new_addr: &str,
        listener_topic: &str,
        peer_name: &str,
    ) {
        self.apply_rebound_addrs();
        if peer_name.is_empty() || new_addr.is_empty() {
            return;
        }
        let ck = match db.find_connection_key_for_sender(peer_name) {
            Ok(Some(ck)) => ck,
            _ => return,
        };
        if let Some(ix) = self.connection_key.iter().position(|&k| k == ck) {
            self.rebind_slot(db, ix, new_addr, listener_topic, peer_name);
            return;
        }
        if db.count_pending_messages(ck).unwrap_or(0) > 0
            && self.ensure_send_route(db, new_addr, listener_topic).is_ready()
        {
            wdelay_thread_notify(&self.delay_write_cvar);
        }
    }

    pub fn drain_failed_addrs(&mut self) -> HashSet<String> {
        self.apply_rebound_addrs();
        if !self.has_failed_addrs.load(Ordering::Relaxed) {
            return HashSet::new();
        }
        let taken = self
            .failed_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        // Only clear the flag if nothing new arrived during the take.
        if let Ok(g) = self.failed_addrs.lock() {
            if g.is_empty() {
                self.has_failed_addrs.store(false, Ordering::Relaxed);
            }
        }
        taken
    }

    /// Total in-memory messages waiting to send (all peer slots). Not store/offline depth.
    #[cfg(test)]
    pub(crate) fn send_queue_depth(&self) -> u64 {
        let Ok(mess) = self.messages.lock() else {
            return 0;
        };
        mess.iter()
            .map(|slot| slot.as_ref().map(|v| v.len() as u64).unwrap_or(0))
            .sum()
    }

    /// Per-peer in-memory send queue depth for known routes (`addrs_for`).
    #[cfg(test)]
    pub(crate) fn send_queue_depth_by_peer(&self) -> Vec<(String, u64)> {
        let Ok(mess) = self.messages.lock() else {
            return Vec::new();
        };
        let mut rows = Vec::with_capacity(self.addrs_for.len());
        for (addr, &ix) in &self.addrs_for {
            let n = mess
                .get(ix)
                .and_then(|s| s.as_ref())
                .map(|v| v.len() as u64)
                .unwrap_or(0);
            rows.push((addr.clone(), n));
        }
        rows
    }

    /// Whether `addr_to` is the address of a peer slot of this sender (the slot was not rebound
    /// to another address since).
    pub fn routes_address(&mut self, addr_to: &str) -> bool {
        self.apply_rebound_addrs();
        self.addrs_for.contains_key(addr_to)
    }

    /// True when enqueue needs the store (unknown addr and/or topic_key), or the peer has not
    /// listed the topic in its hello-ack (so the route is verified again).
    pub fn needs_store_for_send(&self, addr_to: &str, listener_topic: &str) -> bool {
        if !self.addrs_for.contains_key(addr_to)
            || !self.topic_keys.lock().unwrap_or_else(|e| e.into_inner()).contains_key(listener_topic)
        {
            return true;
        }
        let verified = match self.addrs_for.get(addr_to).and_then(|ix| self.peers.wire_of(*ix)) {
            Some(wire) => wire.lock().unwrap_or_else(|e| e.into_inner()).has_topic(listener_topic),
            None => false,
        };
        !verified
    }

    /// Warm `addrs_for` / `topic_keys` (and kick connect for new addr) and make sure the peer
    /// listed `listener_topic` in its hello-ack (see [`Self::verify_topic`]). Hold store only
    /// here — not across `Message::new` / compress.
    pub fn ensure_send_route(
        &mut self,
        db: &mut dyn Store,
        addr_to: &str,
        listener_topic: &str,
    ) -> RouteCheck {
        self.apply_rebound_addrs();
        if let Some(&ix) = self.addrs_for.get(addr_to) {
            // Known peer reached under another topic (e.g. internal events came first):
            // persist this topic too, otherwise the offline fallback cannot find it.
            if !self.saved_routes.contains(&(addr_to.to_string(), listener_topic.to_string())) {
                match db.get_listener_unique_name(listener_topic, addr_to) {
                    Ok(name) => match db.save_listener_for_sender(addr_to, listener_topic, &name) {
                        Ok(()) => self.note_route(ix, addr_to, listener_topic),
                        Err(err) => print_error!(&format!("db.save_listener_for_sender {}", err)),
                    },
                    Err(_) => print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to)),
                }
            }
        } else {
            // If this logical peer already has a slot under an older address, rebind in place.
            let existing_slot = db
                .get_listener_unique_name(listener_topic, addr_to)
                .ok()
                .and_then(|name| {
                    let ck = db.find_connection_key_for_sender(&name).ok().flatten()?;
                    let ix = self.connection_key.iter().position(|&k| k == ck)?;
                    Some((ix, name))
                });
            if let Some((ix, name)) = existing_slot {
                self.rebind_slot(db, ix, addr_to, listener_topic, &name);
            } else {
                if !self.append_new_state(db, addr_to, listener_topic) {
                    // No listener of this topic under this address in the catalog any more (it
                    // may have re-registered under another address): the caller re-reads the catalog.
                    return RouteCheck::UnknownAddr;
                }
                let ix = self.connection_key.len() - 1;
                let (connection_key, topic, listener_name) = match (
                    self.connection_key.get(ix),
                    self.route_topics.get(ix),
                    self.slot_listener_names.get(ix),
                ) {
                    (Some(&ck), Some(topic), Some(name)) => (ck, topic.clone(), name.clone()),
                    _ => {
                        print_error!(&format!(
                            "ensure_send_route: connection_key missing after append, addr={}",
                            addr_to
                        ));
                        return RouteCheck::Error;
                    }
                };
                self.addrs_for.insert(addr_to.to_string(), ix);
                self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).push(Address {
                    ix,
                    connection_key,
                    address: addr_to.to_string(),
                    topic,
                    listener_name,
                    unacked_count: self.unacked_counts[ix].clone(),
                    backoff: ReconnectBackoff::default(),
                });
                self.is_new_addr.store(true, Ordering::Relaxed);
            }
        }
        if !self.topic_keys.lock().unwrap_or_else(|e| e.into_inner()).contains_key(listener_topic) {
            match db.get_topic_key(listener_topic) {
                Ok(key) => {
                    self.topic_keys.lock().unwrap_or_else(|e| e.into_inner()).insert(listener_topic.to_owned(), key);
                }
                Err(err) => {
                    print_error!(format!(
                        "couldn't db.get_topic_key {}, err {}",
                        listener_topic, err
                    ));
                    return RouteCheck::Error;
                }
            }
        }
        match self.addrs_for.get(addr_to) {
            Some(&ix) => self.verify_topic(addr_to, ix, listener_topic),
            None => RouteCheck::UnknownAddr,
        }
    }

    /// A message goes to a peer only under a topic key of its own hello-ack, so a route counts
    /// only for a topic the peer listed. No connection yet: the route waits as unverified and
    /// the connection's hello-ack decides ([`PeerTables::connected`]). The peer did not list the
    /// topic: a stale route (the peer restarted without this subscription) is refused for good,
    /// and the peer is asked once more, because the route may be newer than the hello-ack
    /// (a subscription added on the fly): a fresh hello-ack that lists the topic replaces the
    /// wire keys of the live connection.
    fn verify_topic(&mut self, addr: &str, ix: usize, topic: &str) -> RouteCheck {
        let Some(wire) = self.peers.wire_of(ix) else {
            self.peers.unverified.lock().unwrap_or_else(|e| e.into_inner()).insert((ix, topic.to_owned()));
            return RouteCheck::Ready;
        };
        let peer_key = wire.lock().unwrap_or_else(|e| e.into_inner()).connection_key;
        if wire.lock().unwrap_or_else(|e| e.into_inner()).has_topic(topic) {
            self.peers.refused.lock().unwrap_or_else(|e| e.into_inner()).remove(&(ix, topic.to_owned()));
            return RouteCheck::Ready;
        }
        if self.peers.is_refused(ix, topic, &wire) {
            return RouteCheck::Refused;
        }
        if self.hello_throttled(addr) {
            return RouteCheck::Unreachable;
        }
        match self.probe_peer(addr) {
            Ok(ack) => {
                let listed = ack.topics.iter().any(|(_, t)| t == topic);
                if !listed {
                    print_error!(&format!(
                        "peer {} does not accept topic {}, route dropped",
                        addr, topic
                    ));
                    self.peers.refused.lock().unwrap_or_else(|e| e.into_inner()).insert((ix, topic.to_owned()), wire);
                    return RouteCheck::Refused;
                }
                if ack.key != peer_key {
                    // Another session of the peer (its store was reset): this connection is
                    // stale and is replaced by its own reconnect.
                    return RouteCheck::Unreachable;
                }
                *wire.lock().unwrap_or_else(|e| e.into_inner()) = PeerWire::new(&ack, self.topic_keys.clone());
                self.peers.refused.lock().unwrap_or_else(|e| e.into_inner()).retain(|(slot, _), _| *slot != ix);
                RouteCheck::Ready
            }
            Err(err) => {
                print_error!(&format!("peer addr {}, {}", addr, err));
                RouteCheck::Unreachable
            }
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

    /// Enqueue message. Caller must have warm route (`ensure_send_route` or prior sends).
    pub fn send_to(
        &mut self,
        addr_to: &str,
        listener_topic: &str,
        data: &[u8],
        at_least_once_delivery: bool,
    ) -> EnqueueResult {
        self.apply_rebound_addrs();
        if !self.is_alive.load(Ordering::Acquire) {
            print_error!("send_to: sender thread is not alive");
            return EnqueueResult::Fail;
        }
        let Some(&ix) = self.addrs_for.get(addr_to) else {
            print_error!(&format!("send_to: address not prepared: {}", addr_to));
            return EnqueueResult::Fail;
        };
        let connection_key = match self.connection_key.get(ix) {
            Some(v) => *v,
            None => {
                print_error!(&format!(
                    "send_to: connection_key index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(&listener_topic_key) = self.topic_keys.lock().unwrap_or_else(|e| e.into_inner()).get(listener_topic) else {
            print_error!(&format!(
                "send_to: topic_key not prepared: {}",
                listener_topic
            ));
            return EnqueueResult::Fail;
        };
        let number_mess = match self.last_mess_number.get(ix) {
            Some(slot) => {
                // u64 wrap is effectively unreachable; checked fail would permanently
                // wedge this connection_key with no recovery short of peer restart.
                slot.wrapping_add(1)
            }
            None => {
                print_error!(&format!(
                    "send_to: last_mess_number index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };

        let cap = settings::max_send_queue();
        let mempool = match self.peer_mempools.get(ix) {
            Some(mp) => mp.clone(),
            None => {
                print_error!(&format!(
                    "send_to: mempool index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(mess) = Message::new(
            mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            data,
            at_least_once_delivery,
        ) else {
            return EnqueueResult::Fail;
        };
        if mess.wire_body_len() > settings::max_message_size() {
            print_error!(&format!(
                "send_to: encoded message body {} exceeds max_message_size {}",
                mess.wire_body_len(),
                settings::max_message_size()
            ));
            drop(mess);
            return EnqueueResult::TooLarge;
        }
        match self.send_mess_notify(mess, ix, cap) {
            EnqueueResult::Ok => {
                // Commit sequence only after enqueue succeeded.
                self.last_mess_number[ix] = number_mess;
                EnqueueResult::Ok
            }
            other => other,
        }
    }
    
    fn send_mess_notify(&mut self, mess: Message, ix: usize, cap: usize) -> EnqueueResult {
        let (lock, cvar) = &*self.delay_write_cvar;
        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut mess_lock = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(ix) {
            let unacked = self
                .unacked_counts
                .get(ix)
                .map(|c| c.load(Ordering::Acquire))
                .unwrap_or(0);
            let depth = slot.as_ref().map(|v| v.len()).unwrap_or(0) + unacked;
            if cap > 0 && depth >= cap {
                drop(mess);
                return EnqueueResult::Busy;
            }
            if let Some(mbuff) = slot.as_mut() {
                mbuff.push(mess);
            } else {
                *slot = Some(vec![mess]);
            }
        } else {
            print_error!(&format!(
                "send_mess_notify: messages index out of bounds: {}",
                ix
            ));
            drop(mess); // Drop → free_inner
            return EnqueueResult::Fail;
        }
        drop(mess_lock);
        // Skip notify when the writer is already awake/running: 10k notify_one calls
        // per batch stall send_to on this lock. write_stream still notifies on completion
        // so messages queued while is_active are not stranded.
        if !*_started {
            *_started = true;
            cvar.notify_one();
        }
        EnqueueResult::Ok
    }
     
    fn append_new_state(&mut self, db: &mut dyn Store, addr_to: &str, listener_topic: &str)->bool{
        let listener_name = match db.get_listener_unique_name(listener_topic, addr_to) {
            Ok(name) => name,
            Err(_) => {
                print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to));
                return false;
            }
        };
        let connection_key = match db.get_connection_key_for_sender(&listener_name) {
            Ok(ck) => ck,
            Err(err) => {
                print_error!(&format!("get_connection_key_for_sender from db: {}", err));
                return false;
            }
        };
        let mut last_mess_num = match db.get_last_mess_number_for_sender(connection_key) {
            Ok(n) => n,
            Err(err) => {
                print_error!(&format!(
                    "get_last_mess_number_for_sender from db (connection_key {}): {}",
                    connection_key, err
                ));
                return false;
            }
        };

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        match db.load_last_message_for_sender(&mempool, connection_key) {
            Ok(Some(mess)) => {
                if mess.number_mess > last_mess_num {
                    last_mess_num = mess.number_mess;
                }
                mess.free(&mempool);
            }
            Ok(None) => {}
            Err(err) => {
                print_error!(&format!("db.load_last_message_for_sender: {}", err));
                let ck_s = connection_key.to_string();
                let err_s = err.to_string();
                self.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    listener_topic,
                    addr_to,
                    StatusMsg::LoadLastMessageForSender,
                    &[&ck_s, &err_s],
                );
            }
        }
        let is_saved = match db.save_listener_for_sender(addr_to, listener_topic, &listener_name) {
            Ok(()) => true,
            Err(err) => {
                print_error!(&format!("db.save_listener_for_sender {}", err));
                false
            }
        };
        if let Err(err) = db.set_sender_topic_by_connection_key_from_sender(connection_key) {
            print_error!(&format!("db.set_sender_topic_by_connection_key_from_sender {}", err));
            // A listener closes a handshake whose connection_key has no row in the store, so
            // connecting now would only be refused. The peer is not added: the next send (or
            // the next start, via `load_prev_connects`) runs this registration again.
            let ck_s = connection_key.to_string();
            let err_s = err.to_string();
            self.status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                listener_topic,
                addr_to,
                StatusMsg::SetSenderTopicByConnectionKey,
                &[&ck_s, &err_s],
            );
            return false;
        }

        // Commit related index vectors together so a mid-function Err cannot leave them desynced.
        self.connection_key.push(connection_key);
        self.last_mess_number.push(last_mess_num);
        self.slot_addrs.push(addr_to.to_string());
        self.slot_listener_names.push(listener_name);
        self.peer_mempools.push(mempool.clone());
        self.unacked_counts.push(Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        self.mempools.lock().unwrap_or_else(|e| e.into_inner()).push(mempool);
        {
            let mut messages = self.messages.lock().unwrap_or_else(|e| e.into_inner());
            messages.push(Some(Vec::new()));
            self.slot_connection_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(connection_key);
        }
        self.route_topics.push(route_topic(listener_topic));
        if is_saved {
            self.saved_routes.insert((addr_to.to_string(), listener_topic.to_string()));
        }
        true
    }

    /// Record a persisted (addr, topic) route of slot `ix`; a user topic replaces the internal
    /// one in status labels.
    fn note_route(&mut self, ix: usize, addr: &str, listener_topic: &str) {
        self.saved_routes.insert((addr.to_string(), listener_topic.to_string()));
        if listener_topic == settings::INTERNAL_CHANNEL_TOPIC {
            return;
        }
        if let Some(topic) = self.route_topics.get(ix) {
            if let Ok(mut topic) = topic.lock() {
                if topic.as_str() == settings::INTERNAL_CHANNEL_TOPIC {
                    *topic = listener_topic.to_string();
                }
            }
        }
    }

    /// After rows of `listener_topic` were removed from sender_listener.
    pub fn forget_routes_of_topic(&mut self, listener_topic: &str) {
        self.saved_routes.retain(|(_, topic)| topic != listener_topic);
    }

    pub fn load_prev_connects(&mut self, db: &mut dyn Store){
        match db.get_listeners_of_sender() {
            Ok(addr_topic) => {
                // One row per (addr, topic): the peer gets one slot, other topics are routes.
                for t in addr_topic{
                    // Messages restored from the store go under this route: its local topic key
                    // must resolve, or the writer cannot name the topic for the peer's table.
                    if let Ok(key) = db.get_topic_key(&t.1) {
                        self.topic_keys
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .entry(t.1.clone())
                            .or_insert(key);
                    }
                    if let Some(&ix) = self.addrs_for.get(&t.0) {
                        self.note_route(ix, &t.0, &t.1);
                    } else if self.append_new_state(db, &t.0, &t.1){
                        let ix = self.connection_key.len() - 1;
                        let connection_key = self.connection_key[ix];
                        self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).push(Address{ix,
                                                                    connection_key,
                                                                    address: t.0.clone(),
                                                                    topic: self.route_topics[ix].clone(),
                                                                    listener_name: self.slot_listener_names[ix].clone(),
                                                                    unacked_count: self.unacked_counts[ix].clone(),
                                                                    backoff: ReconnectBackoff::default()});
                        self.addrs_for.insert(t.0, ix);
                    }
                }
            },
            Err(err)=>{
                print_error!(&format!("db.get_listeners_of_sender {}", err));
            }
        }       
        if !self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).is_empty(){
            self.is_new_addr.store(true, Ordering::Relaxed);            
        }   
    }    
}

fn wdelay_thread_notify(delay_write_cvar: &Arc<(Mutex<bool>, Condvar)>) {
    let (lock, cvar) = &**delay_write_cvar;
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
    cvar.notify_one();
}

fn send_mess_to_listener(streams: &WriteStreamList, 
                         messages: &Arc<Mutex<MessList>>,
                         mempools: &Arc<Mutex<MempoolList>>,
                         delay_write_cvar: &Arc<(Mutex<bool>, Condvar)>,
                         status_emitter: &StatusEmitter){
    // Snapshot writable indices under the messages lock, then spawn writes without
    // holding it (enqueue / other peers must not stall on this).
    let to_write: Vec<usize> = {
        let mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for (ix, mess) in mess_lock.iter().enumerate() {
            if let Some(stream) = streams.get(ix) {
                if let Some(mess) = mess.as_ref() {
                    if let Some(last) = mess.last() {
                        if let Ok(stream) = stream.lock() {
                            if !stream.is_active
                                && !stream.has_close_request
                                && last.number_mess > stream.last_send_mess_number
                            {
                                out.push(ix);
                            }
                        }
                    }
                }
            }
        }
        out
    };
    for ix in to_write {
        if let Some(stream) = streams.get(ix) {
            write_stream(stream, messages, mempools, delay_write_cvar.clone(), status_emitter.clone());
        }
    }
}

fn check_writable_messages(streams: &WriteStreamList, messages: &Arc<Mutex<MessList>>)->bool{
    let mut has_mess = false;
    for (ix, mess) in messages.lock().unwrap_or_else(|e| e.into_inner()).iter().enumerate(){
        if let Some(stream) = streams.get(ix){            
            if let Some(mess) = mess.as_ref(){
                let Some(last) = mess.last() else {
                    continue;
                };
                if let Ok(stream) = stream.lock(){
                    has_mess = !stream.is_active
                        && !stream.has_close_request
                        && last.number_mess > stream.last_send_mess_number;
                    if has_mess{
                        break;
                    }
                }
            }
        }
    }
    has_mess
}

fn check_available_stream(is_new_addr: &Arc<AtomicBool>, ctime: u64, prev_time: &mut u64)->bool{
    if is_new_addr.load(Ordering::Relaxed)
        || (ctime - *prev_time) > settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS
    {
        is_new_addr.store(false, Ordering::Relaxed);
        *prev_time = ctime;
        true
    }else{
        false
    }
}

fn timeout_update_last_mess_number(ctime: u64, prev_time: &mut u64)->bool{
    if ctime - *prev_time > settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS{
        *prev_time = ctime;
        true
    }else{
        false
    }
}

fn update_last_mess_number(streams: &mut WriteStreamList,
                           db: &Arc<Mutex<dyn Store>>,
                           messages: &Arc<Mutex<MessList>>,
                           mempools: &Arc<Mutex<MempoolList>>,
                           status_emitter: &StatusEmitter){
    // A peer that closed after its write, or between the check before the write and the write
    // itself, is noticed here. Checked for streams that wait for an ack and only while nobody
    // writes through the socket. A pong read here is taken off the socket, so it clears the
    // ping wait here as well.
    for stream_lock in streams.iter() {
        if let Ok(mut stream) = stream_lock.lock() {
            if !stream.is_active && !stream.is_closed && !stream.has_close_request && !stream.unacked.is_empty() {
                if let Some(tcp) = stream.stream.as_ref() {
                    match read_pongs(tcp) {
                        SocketRead::Closed => stream.has_close_request = true,
                        SocketRead::Pong => stream.pong_wait_since = None,
                        SocketRead::Silent => {}
                    }
                }
            }
        }
    }
    let mut connection_keys: Vec<(usize, i32)> = Vec::new();
    for (ix, stream_lock) in streams.iter().enumerate() {
        if let Ok(stream) = stream_lock.lock() {
            connection_keys.push((ix, stream.connection_key));
        }
    }
    let last_numbers: Vec<(usize, Result<u64, String>)> = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        connection_keys
            .iter()
            .map(|(ix, ck)| {
                (
                    *ix,
                    db.get_last_mess_number_for_sender(*ck)
                        .map_err(|err| err.to_string()),
                )
            })
            .collect()
    };
    for (ix, result) in last_numbers {
        match result{
            Ok(last_mess_number)=>{
                let mut mess_for_free = Vec::new();
                if let Some(stream_lock) = streams.get_mut(ix) {
                    if let Ok(mut s) = stream_lock.lock() {
                        mess_for_free = s.apply_ack(last_mess_number);
                    }
                } else {
                    print_error!(&format!("update_last_mess_number: stream index out of bounds {}", ix));
                    continue;
                }

                {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(ix) {
                        if let Some(mess) = slot.take() {
                            let mut mess_for_send = Vec::new();
                            for m in mess {
                                if last_mess_number < m.number_mess {
                                    mess_for_send.push(m);
                                } else {
                                    mess_for_free.push(m);
                                }
                            }
                            if !mess_for_send.is_empty() {
                                *slot = Some(mess_for_send);
                            }
                        }
                    }
                }
                if !mess_for_free.is_empty(){
                    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
                        Some(mp) => mp.clone(),
                        None => {
                            print_error!(&format!("update_last_mess_number: mempool index out of bounds {}", ix));
                            continue;
                        }
                    };
                    for m in mess_for_free {
                        m.free(&mempool);
                    }                    
                }
            },
            Err(err)=>{
                print_error!(&format!("get_last_mess_number_for_sender from db, {}", err));
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::GetLastMessNumber,
                    &[&err],
                );
            }
        }
    }
}

fn connect_with_timeout(addr: &str, timeout: Duration) -> std::io::Result<TcpStream> {
    use std::io::{Error, ErrorKind};
    use std::net::ToSocketAddrs;
    use std::time::Instant;

    if timeout.is_zero() {
        return Err(Error::new(ErrorKind::TimedOut, "connect timeout"));
    }
    let deadline = Instant::now() + timeout;
    let mut last_err: Option<Error> = None;
    for sock_addr in addr.to_socket_addrs()? {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::TimedOut, "connect timeout")));
        }
        match TcpStream::connect_timeout(&sock_addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::InvalidInput, "could not resolve address")))
}

/// Write the hello on a connected stream and read the listener's hello-ack. `Ok` only for a
/// successful ack; the stream stays blocking without a read timeout afterwards.
fn hello_handshake(stream: &mut TcpStream, hello_frame: &[u8]) -> std::io::Result<HelloAck>{
    use std::io::{Error, ErrorKind};
    if hello_frame.len() != hello::HELLO_FRAME_LEN{
        return Err(Error::new(ErrorKind::InvalidData, "hello frame is not built"));
    }
    // The ack carries the peer's topic table, so its length varies: the length prefix must be
    // one of a hello-ack (checked before anything is read or allocated for the rest).
    let mut prefix = [0u8; std::mem::size_of::<u32>()];
    stream.set_read_timeout(Some(Duration::from_millis(settings::SENDER_HELLO_TIMEOUT_MS)))?;
    stream.write_all(hello_frame)?;
    stream.read_exact(&mut prefix)?;
    let count = hello::ack_topics_count(u32::from_be_bytes(prefix) as usize).ok_or_else(|| {
        Error::new(ErrorKind::InvalidData, format!("hello-ack: unexpected frame length {}", u32::from_be_bytes(prefix)))
    })?;
    let mut frame: Vec<u8> = vec![0; hello::ack_frame_len(count)];
    frame[..std::mem::size_of::<u32>()].copy_from_slice(&prefix);
    if let Err(err) = stream.read_exact(&mut frame[std::mem::size_of::<u32>()..]){
        return Err(err);
    }
    let _ = stream.set_read_timeout(None);
    let ack = HelloAck::decode(&frame)
        .map_err(|err| Error::new(ErrorKind::InvalidData, format!("hello-ack: {:?}", err)))?;
    if ack.result != HelloResult::Ok{
        return Err(Error::new(ErrorKind::Other, format!("hello-ack: {:?}", ack.result)));
    }
    Ok(ack)
}

/// Connect and run the hello handshake. `Ok` only when the listener answered with a
/// successful hello-ack; anything else is a failed connect for the caller.
fn connect_hello(addr: &str, hello_frame: &[u8], connect_timeout: Duration)
    -> std::io::Result<(TcpStream, HelloAck)>{
    let mut stream = connect_with_timeout(addr, connect_timeout)?;
    // Use blocking sockets for the sender side.
    // Our bytestream writer expects blocking semantics (no WouldBlock on write/flush).
    let _ = stream.set_nonblocking(false);
    // Avoid Nagle + delayed-ACK ~40ms stalls on small end-of-batch writes.
    let _ = stream.set_nodelay(true);
    let ack = hello_handshake(&mut stream, hello_frame)?;
    Ok((stream, ack))
}

fn append_streams(streams: &mut WriteStreamList,
                  addrs: &mut Arc<Mutex<Vec<Address>>>,
                  db: &Arc<Mutex<dyn Store>>,
                  messages: &Arc<Mutex<MessList>>,
                  mempools: &Arc<Mutex<MempoolList>>,
                  failed_addrs: &Arc<Mutex<HashSet<String>>>,
                  has_failed_addrs: &Arc<AtomicBool>,
                  rebound_addrs: &Arc<Mutex<Vec<(usize, String, String)>>>,
                  has_rebound_addrs: &Arc<AtomicBool>,
                  is_new_addr: &Arc<AtomicBool>,
                  hello_frame: &[u8],
                  topic_keys: &Arc<Mutex<HashMap<String, i32>>>,
                  peers: &PeerTables,
                  status_emitter: &StatusEmitter) -> Option<Instant>{
    // Take the queue so we don't hold `addrs` across connect/db (ensure_send_route also pushes here).
    let pending: Vec<Address> = std::mem::take(&mut *addrs.lock().unwrap_or_else(|e| e.into_inner()));
    let mut addrs_lost: Vec<Address> = Vec::new();
    let connect_timeout = Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
    let now = Instant::now();
    for mut addr in pending {
        // In backoff after a failed attempt: waits for its time, no connect.
        if addr.backoff.retry_at.is_some_and(|at| at > now){
            addrs_lost.push(addr);
            continue;
        }
        match connect_hello(&addr.address, hello_frame, connect_timeout){
            Ok((stream, ack))=>{
                let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(addr.ix) {
                    Some(mp) => mp.clone(),
                    None => {
                        print_error!(&format!("append_streams: mempool index out of bounds {}", addr.ix));
                        addrs_lost.push(addr);
                        continue;
                    }
                };
                // If an older live WriteStream exists for this slot (e.g. listener restarted on a
                // new port before the old socket observed EOF), shut it down and preserve its
                // unacked messages so nothing is lost on rebind.
                let mut prev_unacked: Vec<Message> = Vec::new();
                if let Some(old_arc) = streams.get(addr.ix) {
                    let mut old = old_arc.lock().unwrap_or_else(|e| e.into_inner());
                    if !old.is_closed {
                        if let Some(tcp) = old.stream.as_ref() {
                            let _ = tcp.shutdown(std::net::Shutdown::Both);
                        }
                        old.stream = Arc::new(None);
                        prev_unacked = old.unacked.drain(..).collect();
                        old.sync_unacked_count();
                        old.has_close_request = true;
                        old.is_closed = true;
                    }
                }
                match db.lock().unwrap_or_else(|e| e.into_inner()).load_messages_for_sender(&mempool, addr.connection_key){
                    Ok(mut mess_from_db) => {
                        let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(slot) = mess_lock.get_mut(addr.ix) {
                            mess_from_db.append(&mut prev_unacked);
                            if let Some(mut mess_for_send) = slot.take() {
                                mess_from_db.append(&mut mess_for_send);
                            }
                            *slot = Some(mess_from_db);
                        } else {
                            for m in prev_unacked {
                                m.free(&mempool);
                            }
                            print_error!(&format!("append_streams: messages index out of bounds {}", addr.ix));
                        }
                    },
                    Err(err)=>{
                        if !prev_unacked.is_empty() {
                            let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(slot) = mess_lock.get_mut(addr.ix) {
                                if let Some(mut mess_for_send) = slot.take() {
                                    prev_unacked.append(&mut mess_for_send);
                                }
                                *slot = Some(prev_unacked);
                            } else {
                                for m in prev_unacked {
                                    m.free(&mempool);
                                }
                            }
                        }
                        print_error!(&format!("db.load_messages_for_sender, {} {}", addr.address, err));
                        if status_emitter.is_enabled() {
                            let err_s = err.to_string();
                            status_emitter.emit_msg(
                                LNR_SENDER_STORE_ERROR,
                                &route_label(&addr.topic),
                                "",
                                StatusMsg::LoadMessagesForSender,
                                &[&addr.address, &err_s],
                            );
                        }
                    }
                }
                let mut last_ack_mess_number: u64 = 0;
                if let Ok(num) = db.lock().unwrap_or_else(|e| e.into_inner()).get_last_mess_number_for_sender(addr.connection_key){
                    last_ack_mess_number = num;
                }else{
                    print_error!(format!("couldn't db.get_last_mess_number_for_sender {}", addr.address));
                }
                // Drop already-ACKed messages loaded from the store so reconnect cannot
                // re-inflate the mempool with persisted at-least-once payloads.
                if last_ack_mess_number > 0 {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(addr.ix) {
                        if let Some(mut queued) = slot.take() {
                            let mut keep = Vec::new();
                            for m in queued.drain(..) {
                                if last_ack_mess_number < m.number_mess {
                                    keep.push(m);
                                } else {
                                    m.free(&mempool);
                                }
                            }
                            if !keep.is_empty() {
                                *slot = Some(keep);
                            }
                        }
                    }
                }
                let wire = Arc::new(Mutex::new(PeerWire::new(&ack, topic_keys.clone())));
                peers.connected(addr.ix, &addr.address, &ack, &wire);
                let wstream = WriteStream {
                    ix: addr.ix,
                    connection_key: addr.connection_key,
                    address: addr.address.clone(),
                    topic: addr.topic.clone(),
                    listener_name: addr.listener_name.clone(),
                    stream: Arc::new(Some(stream)),
                    last_send_mess_number: last_ack_mess_number,
                    last_mess_number: last_ack_mess_number,
                    is_active: false,
                    has_close_request: false,
                    is_closed: false,
                    unacked: VecDeque::new(),
                    unacked_count: addr.unacked_count.clone(),
                    backoff: addr.backoff.connected(),
                    opened_at: Instant::now(),
                    wire: Some(wire),
                    last_write: Instant::now(),
                    pong_wait_since: None,
                };
                while addr.ix >= streams.len() {
                    streams.push(Arc::new(Mutex::new(WriteStream::new())));
                }
                streams[addr.ix] = Arc::new(Mutex::new(wstream));                
            },
            Err(_err)=>{
                // Fallback if `client_connected` was missed: check if the peer registered a new
                // address in the store catalog under the same listener_name.
                let mut rebound_to: Option<String> = None;
                if !addr.listener_name.is_empty() {
                    let topic = route_label(&addr.topic);
                    let mut db_guard = db.lock().unwrap_or_else(|e| e.into_inner());
                    if let Ok(dir) = db_guard.get_topic_directory(&topic) {
                        if let Some((new_addr, _)) = dir
                            .into_iter()
                            .find(|(a, name)| name == &addr.listener_name && a != &addr.address)
                        {
                            let _ = db_guard.remove_sender_listener(&topic, &addr.listener_name, &addr.address);
                            let _ = db_guard.save_listener_for_sender(&new_addr, &topic, &addr.listener_name);
                            rebound_to = Some(new_addr);
                        }
                    }
                }
                if let Some(new_addr) = rebound_to {
                    let old_addr = std::mem::replace(&mut addr.address, new_addr.clone());
                    rebound_addrs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((addr.ix, old_addr, new_addr));
                    has_rebound_addrs.store(true, Ordering::Release);
                    is_new_addr.store(true, Ordering::Relaxed);
                    addr.backoff = ReconnectBackoff::default();
                    addrs_lost.push(addr);
                    continue;
                }
                if let Ok(mut failed) = failed_addrs.lock() {
                    failed.insert(addr.address.clone());
                }
                has_failed_addrs.store(true, Ordering::Relaxed);
                print_debug!(&format!("tcp connect, {} {}", _err, addr.address));
                if status_emitter.is_enabled() {
                    let err_s = _err.to_string();
                    status_emitter.emit_msg(
                        LNR_SENDER_ROUTE_LOST,
                        &route_label(&addr.topic),
                        "",
                        StatusMsg::TcpConnectFailed,
                        &[&err_s, &addr.address],
                    );
                }
                {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(addr.ix) {
                        if let Some(mess) = slot.take() {
                            // Release messages before db — append_new_state/emit hold db then messages.
                            drop(mess_lock);
                            save_mess_to_db(mess, db, addr.ix, addr.connection_key, mempools, status_emitter);
                        }
                    } else {
                        print_error!(&format!("append_streams: messages index out of bounds on connect fail {}", addr.ix));
                    }
                }
                // Next attempt after a growing pause, not on the next turn and not in 10 s.
                addr.backoff = addr.backoff.failed(Instant::now());
                addrs_lost.push(addr);
            }
        }
    }
    // Earliest retry of the addresses left in backoff: the loop wakes for it.
    let next_retry = addrs_lost.iter().filter_map(|a| a.backoff.retry_at).min();
    // Re-queue failures; keep any addresses pushed by ensure_send_route / rebind_slot while we were connecting.
    if !addrs_lost.is_empty() {
        let mut q = addrs.lock().unwrap_or_else(|e| e.into_inner());
        for lost in addrs_lost {
            if !q.iter().any(|a| a.ix == lost.ix) {
                q.push(lost);
            }
        }
    }
    next_retry
}

struct WriteBatchGuard {
    ix: usize,
    messages: Arc<Mutex<MessList>>,
    mempool: Arc<Mutex<Mempool>>,
    to_requeue: Vec<Message>,
    buff: VecDeque<Message>,
    in_flight: std::vec::IntoIter<Message>,
}

impl Drop for WriteBatchGuard {
    fn drop(&mut self) {
        let mut recovered = std::mem::take(&mut self.to_requeue);
        recovered.extend(self.buff.drain(..));
        recovered.extend(self.in_flight.by_ref());
        if recovered.is_empty() {
            return;
        }
        let mut ml = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            if let Some(mut queued) = slot.take() {
                recovered.append(&mut queued);
            }
            *slot = Some(recovered);
        } else {
            print_error!(&format!("write_stream: messages index out of bounds {}", self.ix));
            for m in recovered {
                m.free(&self.mempool);
            }
        }
    }
}

fn write_stream(stream: &Arc<Mutex<WriteStream>>,
                messages: &Arc<Mutex<MessList>>,
                mempools: &Arc<Mutex<MempoolList>>,
                delay_write_cvar: Arc<(Mutex<bool>, Condvar)>,
                status_emitter: StatusEmitter){
    if let Ok(mut stream) = stream.lock(){
        if test_write_stream_paused(&stream.address) {
            return;
        }
        if !stream.is_active && !stream.has_close_request{
            stream.is_active = true;
        }else{
            return;
        }
    }else{
        return;
    }
    let stream = stream.clone();
    let messages = messages.clone();
    let mempools = mempools.clone();
    
    rayon::spawn(move || {
        let stream_on_panic = stream.clone();
        let cvar_on_panic = delay_write_cvar.clone();
        let status_on_panic = status_emitter.clone();
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let mut is_shutdown = false;
            let mut got_pong = false;
            let (ix, mut last_send_mess_number, arc_stream, wire) = match stream.lock() {
                Ok(s) => (s.ix, s.last_send_mess_number, s.stream.clone(), s.wire.clone()),
                Err(_) => {
                    wdelay_thread_notify(&delay_write_cvar);
                    return;
                }
            };
            if let Some(tcp_stream) = arc_stream.as_ref(){
                let mut writer = BufWriter::with_capacity(settings::WRITE_BUFFER_CAPASITY, tcp_stream); 
                let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
                    Some(mp) => mp.clone(),
                    None => {
                        print_error!(&format!("write_stream: mempool index out of bounds {}", ix));
                        if let Ok(mut s) = stream.lock() {
                            s.is_active = false;
                            s.has_close_request = true;
                        }
                        // Wake loop: stream is free again for retries / close handling.
                        wdelay_thread_notify(&delay_write_cvar);
                        return;
                    }
                };
                // The peer may have closed while this stream was idle. Without a read that is
                // seen only when a write fails, and the first write after the peer's close
                // succeeds: one at-least-once message would wait for its ack on a dead socket
                // until the next one is sent. The pongs sent meanwhile are read off first, or
                // they would hide the close.
                match read_pongs(tcp_stream) {
                    SocketRead::Closed => is_shutdown = true,
                    SocketRead::Pong => got_pong = true,
                    SocketRead::Silent => {}
                }
                // Holds every message drained from the slot so an unwind returns them in order.
                let mut guard = WriteBatchGuard {
                    ix,
                    messages: messages.clone(),
                    mempool: mempool.clone(),
                    to_requeue: Vec::new(),
                    buff: VecDeque::new(),
                    in_flight: Vec::new().into_iter(),
                };
                loop{
                    let mess_for_send = {
                        let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                        if test_take_panic_write_messages() {
                            panic!("injected write_messages panic");
                        }
                        ml.get_mut(ix).and_then(|s| s.take())
                    };
                    let Some(batch) = mess_for_send else {
                        break;
                    };
                    if is_shutdown {
                        guard.buff.extend(batch);
                        break;
                    }
                    // Taken after the batch: at least the hello-ack every message of the batch
                    // was admitted by (`ensure_send_route`).
                    let peer_wire = match wire.as_ref(){
                        Some(wire) => Some(wire.lock().unwrap_or_else(|e| e.into_inner()).clone()),
                        None => None,
                    };
                    guard.in_flight = batch.into_iter();
                    for mess in guard.in_flight.by_ref() {
                        let num_mess = mess.number_mess;
                        let topic_key = match peer_wire.as_ref(){
                            Some(wire) => match wire.topic_key(mess.listener_topic_key){
                                Some(key) => Some((wire.connection_key, key)),
                                // The peer did not list this topic in any hello-ack: the message
                                // is dropped here, never sent under a key of our own numbering.
                                None => {
                                    last_send_mess_number = num_mess;
                                    let (route_topic, address) = write_stream_route_labels(&stream);
                                    // The status names the topic of the message: one stream
                                    // carries every topic of the peer, the route's label is only
                                    // the first of them.
                                    let topic = wire
                                        .topic_name(mess.listener_topic_key)
                                        .unwrap_or(route_topic);
                                    print_error!(&format!(
                                        "message #{} to {} dropped: topic {} is not in the peer's hello-ack",
                                        num_mess, address, topic
                                    ));
                                    status_emitter.emit_msg(
                                        LNR_SENDER_SEND_ERROR,
                                        &topic,
                                        &address,
                                        StatusMsg::TopicNotListedByPeer,
                                        &[&num_mess.to_string()],
                                    );
                                    mess.free(&mempool);
                                    continue;
                                }
                            },
                            None => None,
                        };
                        guard.buff.push_back(mess);
                        if !is_shutdown && last_send_mess_number < num_mess{
                            last_send_mess_number = num_mess;
                            if test_take_panic_write_task() {
                                panic!("injected write_task panic");
                            }
                            let sent = match topic_key{
                                Some((connection_key, topic_key)) => guard.buff.back().unwrap().to_stream_with_keys(&mempool, &mut writer, connection_key, topic_key),
                                None => guard.buff.back().unwrap().to_stream(&mempool, &mut writer),
                            };
                            if !sent{
                                is_shutdown = true;
                                let (topic, address) = write_stream_route_labels(&stream);
                                status_emitter.emit_msg(
                                    LNR_SENDER_SEND_ERROR,
                                    &topic,
                                    "",
                                    StatusMsg::WriteFailed,
                                    &[&address],
                                );
                            }
                        }
                    }                
                }
                while let Err(err) = writer.flush() {
                    print_error!(&format!("writer.flush, {}, {}", err, err.kind()));
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    if status_emitter.is_enabled() {
                        let err_s = err.to_string();
                        let kind_s = err.kind().to_string();
                        let (topic, address) = write_stream_route_labels(&stream);
                        status_emitter.emit_msg(
                            LNR_SENDER_SEND_ERROR,
                            &topic,
                            "",
                            StatusMsg::FlushFailed,
                            &[&address, &err_s, &kind_s],
                        );
                    }
                    is_shutdown = true;
                    break;
                }
                let mut mess_for_free: Vec<Message> = Vec::new();
                if let Ok(mut stream) = stream.lock(){
                    if test_take_panic_write_lock() {
                        panic!("injected write_lock panic");
                    }
                    let last_mess_number = stream.last_mess_number;
                    if is_shutdown && !stream.unacked.is_empty() {
                        guard.to_requeue.extend(stream.unacked.drain(..));
                    }
                    while let Some(mess) = guard.buff.pop_front() {
                        let num_mess = mess.number_mess;
                        if last_mess_number >= num_mess {
                            mess_for_free.push(mess);
                        }else if is_shutdown {
                            // Back to the send slot: check_streams_close persists at-least-once ones.
                            guard.to_requeue.push(mess);
                        }else if mess.at_least_once_delivery() {
                            stream.unacked.push_back(mess);
                        }else{
                            mess_for_free.push(mess);
                        }
                    }
                    stream.sync_unacked_count();
                }else{
                    // Poisoned: ACK state unknown — keep what may still need delivery in the slot.
                    while let Some(mess) = guard.buff.pop_front() {
                        if is_shutdown || mess.at_least_once_delivery() {
                            guard.to_requeue.push(mess);
                        } else {
                            mess_for_free.push(mess);
                        }
                    }
                }
                if !mess_for_free.is_empty(){
                    for mess in mess_for_free{
                        mess.free(&mempool);
                    }
                }
                drop(guard);
            }
            if let Ok(mut stream) = stream.lock(){
                stream.last_send_mess_number = last_send_mess_number;
                stream.is_active = false;
                stream.last_write = Instant::now();
                if got_pong {
                    stream.pong_wait_since = None;
                }
                if is_shutdown {
                    stream.has_close_request = true;
                }
            }
            // Messages may have been enqueued while is_active==true (check_writable_messages
            // then returns false). Wake the sender loop immediately instead of waiting
            // for SENDER_THREAD_WAIT_TIMEOUT_MS.
            wdelay_thread_notify(&delay_write_cvar);
        })) {
            let msg = format!(
                "sender write task panicked: {}",
                crate::status::panic_payload_message(payload.as_ref())
            );
            print_error!(&msg);
            let topic = {
                let mut s = stream_on_panic.lock().unwrap_or_else(|e| e.into_inner());
                s.is_active = false;
                s.has_close_request = true;
                route_label(&s.topic)
            };
            status_on_panic.emit(LNR_SENDER_SEND_ERROR, &topic, "", &msg);
            wdelay_thread_notify(&cvar_on_panic);
        }
    });
}

/// What reading a data socket finds. After the hello-ack the listener writes pongs only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SocketRead {
    /// Nothing to read, and the peer has not closed.
    Silent,
    /// Bytes from the listener: a pong.
    Pong,
    /// EOF, a reset or another hard error: the peer is gone.
    Closed,
}

/// Reads the pongs off a data socket without blocking and leaves it blocking again. Every byte
/// is taken, so the peer's close behind a pong is seen in the same call.
fn read_pongs(mut tcp_stream: &TcpStream) -> SocketRead {
    let _ = tcp_stream.set_nonblocking(true);
    let mut buf = [0u8; 256];
    let mut read = SocketRead::Silent;
    loop {
        match tcp_stream.read(&mut buf) {
            Ok(0) => {
                read = SocketRead::Closed;
                break;
            }
            Ok(_) => read = SocketRead::Pong,
            Err(err) => {
                if !matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) {
                    read = SocketRead::Closed;
                }
                break;
            }
        }
    }
    let _ = tcp_stream.set_nonblocking(false);
    read
}

/// Keeps every idle data connection alive and tells a silent peer from a gone one:
/// a connection silent for [`settings::SENDER_PING_INTERVAL_MS`] gets a ping, the listener answers
/// with a pong, and the oldest ping left unanswered for [`settings::SENDER_PONG_TIMEOUT_MS`]
/// costs the connection (`has_close_request`, then the usual close path). Called while no write
/// task is on the stream, so the socket is not shared. `now` is the loop's clock.
fn ping_idle_streams(streams: &WriteStreamList, now: Instant) {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
    for stream_lock in streams.iter() {
        let mut stream = stream_lock.lock().unwrap_or_else(|e| e.into_inner());
        if stream.is_active || stream.has_close_request || stream.is_closed {
            continue;
        }
        // The socket on its own handle: the stream is written to below while it is used.
        let handle = stream.stream.clone();
        let Some(tcp) = handle.as_ref() else {
            continue;
        };
        match read_pongs(tcp) {
            SocketRead::Closed => {
                stream.has_close_request = true;
                continue;
            }
            SocketRead::Pong => stream.pong_wait_since = None,
            SocketRead::Silent => {}
        }
        if stream
            .pong_wait_since
            .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
        {
            stream.has_close_request = true;
            continue;
        }
        if now.saturating_duration_since(stream.last_write) < interval {
            continue;
        }
        // `WouldBlock` is the peer not reading: nothing was written, the next turn tries again.
        match write_ping(tcp) {
            Ok(true) => {
                stream.last_write = now;
                stream.pong_wait_since.get_or_insert(now);
            }
            Ok(false) => {}
            Err(_) => stream.has_close_request = true,
        }
    }
}

/// Writes one ping without blocking: `Ok(false)` when the socket had no room and nothing was
/// written. The socket is blocking again when this returns.
fn write_ping(mut tcp_stream: &TcpStream) -> std::io::Result<bool> {
    let _ = tcp_stream.set_nonblocking(true);
    let frame = hello::ping_frame();
    let mut written = 0;
    let sent = loop {
        match tcp_stream.write(&frame[written..]) {
            // Not with this socket, but a partial ping would be worse than a closed connection.
            Ok(0) => break Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "ping")),
            Ok(len) => {
                written += len;
                if written == frame.len() {
                    break Ok(true);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                break if written == 0 { Ok(false) } else { Err(err) };
            }
            Err(err) => break Err(err),
        }
    };
    let _ = tcp_stream.set_nonblocking(false);
    sent
}

fn write_stream_route_labels(stream: &Arc<Mutex<WriteStream>>) -> (String, String) {
    let s = stream.lock().unwrap_or_else(|e| e.into_inner());
    (route_label(&s.topic), s.address.clone())
}

fn check_streams_close(streams: &mut WriteStreamList,
                       addrs_new: &Arc<Mutex<Vec<Address>>>,
                       db: &Arc<Mutex<dyn Store>>,
                       messages: &Arc<Mutex<MessList>>,
                       mempools: &Arc<Mutex<MempoolList>>,
                       status_emitter: &StatusEmitter,
                       is_new_addr: &Arc<AtomicBool>){
    for stream in streams.iter(){
        let mut stream = stream.lock().unwrap_or_else(|e| e.into_inner());
        if stream.has_close_request && !stream.is_closed && !stream.is_active {
            if let Some(tcp) = stream.stream.as_ref(){
                let _ = tcp.shutdown(std::net::Shutdown::Both);
            }
            stream.stream = Arc::new(None);
            let ix = stream.ix;
            let connection_key = stream.connection_key;
            let address = stream.address.clone();
            let topic = stream.topic.clone();
            // Unacked numbers precede everything still queued in the slot.
            let mut mess: Vec<Message> = stream.unacked.drain(..).collect();
            stream.sync_unacked_count();
            {
                let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = ml.get_mut(ix) {
                    if let Some(mut queued) = slot.take() {
                        mess.append(&mut queued);
                    }
                } else {
                    print_error!(&format!("check_streams_close: messages index out of bounds {}", ix));
                }
            }
            if !mess.is_empty() {
                save_mess_to_db(mess, db, ix, connection_key, mempools, status_emitter);
            }
            status_emitter.emit_msg(
                LNR_SENDER_ROUTE_LOST,
                &route_label(&topic),
                "",
                StatusMsg::StreamClosed,
                &[&address],
            );
            let listener_name = stream.listener_name.clone();
            // A connection that did not last counts as a failed attempt: a peer that takes the
            // hello and drops the socket is not reconnected in a tight loop. To last, a connection
            // has to outlive the longest pause of the schedule: a peer that drops its connections
            // a little later would start the schedule over on every one of them. A connection
            // that lasted starts the schedule over.
            let backoff = if stream.opened_at.elapsed() >= Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS){
                ReconnectBackoff::default()
            }else{
                stream.backoff.failed(Instant::now())
            };
            {
                let mut q = addrs_new.lock().unwrap_or_else(|e| e.into_inner());
                if !q.iter().any(|a| a.ix == ix) {
                    q.push(Address{
                        ix,
                        connection_key,
                        address,
                        topic,
                        listener_name,
                        unacked_count: stream.unacked_count.clone(),
                        backoff,
                    });
                }
            }
        
            // The address is back in the queue: outside backoff it reconnects on the next turn
            // of the loop, not on the next 10 s round. Until the new hello-ack is in, the route counts as ready and
            // takes messages that the ack may refuse.
            is_new_addr.store(true, Ordering::Relaxed);
            stream.is_closed = true;
        }
    }
}

fn save_mess_to_db(mess: Vec<Message>, db: &Arc<Mutex<dyn Store>>,
                   ix: usize, connection_key: i32, mempools: &Arc<Mutex<MempoolList>>,
                   status_emitter: &StatusEmitter){                    
    let mut last_send_mess_number: u64 = 0;
    if let Ok(num) = db.lock().unwrap_or_else(|e| e.into_inner()).get_last_mess_number_for_sender(connection_key){
        last_send_mess_number = num;
    }else{
        print_error!(format!("couldn't db.get_last_mess_number_for_sender, connection_key {}", connection_key));
        if status_emitter.is_enabled() {
            let ck = connection_key.to_string();
            status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                "",
                "",
                StatusMsg::GetLastMessNumberConnKey,
                &[&ck],
            );
        }
    }
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!("save_mess_to_db: mempool index out of bounds {}", ix));
            return;
        }
    };

    // Important: free messages we are not going to persist. The remaining ones are freed by
    // `save_messages_from_sender` on the store (frees encoded messages internally).
    let mut to_save: Vec<Message> = Vec::new();
    let mut to_free: Vec<Message> = Vec::new();
    for m in mess {
        if m.at_least_once_delivery() && m.number_mess > last_send_mess_number {
            to_save.push(m);
        } else {
            to_free.push(m);
        }
    }

    if !to_save.is_empty() {
        if let Err(err) = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .save_messages_from_sender(&mempool, connection_key, to_save)
        {
            print_error!(&format!(
                "db.save_messages_from_sender, connection_key {}, err {}",
                connection_key, err
            ));
            if status_emitter.is_enabled() {
                let ck = connection_key.to_string();
                let err_s = err.to_string();
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::SaveMessagesFromSender,
                    &[&ck, &err_s],
                );
            }
        }
    }

    for m in to_free {
        m.free(&mempool);
    }
}

fn close_streams(streams: &WriteStreamList,
                 addrs_new: &Arc<Mutex<Vec<Address>>>,
                 slot_connection_keys: &Arc<Mutex<Vec<i32>>>,
                 db: &Arc<Mutex<dyn Store>>,
                 messages: &Arc<Mutex<MessList>>,
                 mempools: &Arc<Mutex<MempoolList>>,
                 status_emitter: &StatusEmitter){
    for stream in streams.iter(){
        stream.lock().unwrap_or_else(|e| e.into_inner()).has_close_request = true;
    }
    wait_streams_idle(streams);
    let mut pending: Vec<(usize, i32, Vec<Message>)> = Vec::new();
    {
        let mut messages = messages.lock().unwrap_or_else(|e| e.into_inner());
        for (ix, mess) in messages.iter_mut().enumerate() {
            let mut mess_for_send: Vec<Message> = streams
                .get(ix)
                .map(|s| {
                    let mut st = s.lock().unwrap_or_else(|e| e.into_inner());
                    let drained = st.unacked.drain(..).collect();
                    st.sync_unacked_count();
                    drained
                })
                .unwrap_or_default();
            if let Some(mut queued) = mess.take() {
                mess_for_send.append(&mut queued);
            }
            if mess_for_send.is_empty() {
                continue;
            }
            let connection_key = streams
                .get(ix)
                .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).connection_key)
                .or_else(|| {
                    addrs_new
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .find(|a| a.ix == ix)
                        .map(|a| a.connection_key)
                })
                .or_else(|| {
                    slot_connection_keys
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(ix)
                        .copied()
                });
            if let Some(connection_key) = connection_key {
                pending.push((ix, connection_key, mess_for_send));
            }
        }
    }
    for (ix, connection_key, mess_for_send) in pending {
        save_mess_to_db(mess_for_send, db, ix, connection_key, mempools, status_emitter);
    }
}

/// Wait for in-flight `write_stream` tasks (`has_close_request` already blocks new ones).
/// A running task holds messages taken from the slot and puts them back (slot / `unacked`)
/// only when it ends; draining before that loses them. A write blocked on a stalled peer
/// (blocking socket, no write timeout) is cut by `shutdown` after `SENDER_CLOSE_WAIT_MS`.
fn wait_streams_idle(streams: &WriteStreamList) {
    let wait = Duration::from_millis(settings::SENDER_CLOSE_WAIT_MS);
    let mut deadline = Instant::now() + wait;
    let mut is_cut = false;
    loop {
        let active: Vec<&Arc<Mutex<WriteStream>>> = streams
            .iter()
            .filter(|s| s.lock().unwrap_or_else(|e| e.into_inner()).is_active)
            .collect();
        if active.is_empty() {
            return;
        }
        if Instant::now() >= deadline {
            if is_cut {
                print_error!(&format!("close_streams: {} write task(s) still active, their messages are lost", active.len()));
                return;
            }
            for stream in active {
                let stream = stream.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(tcp) = stream.stream.as_ref() {
                    let _ = tcp.shutdown(std::net::Shutdown::Both);
                }
            }
            is_cut = true;
            deadline = Instant::now() + wait;
        }
        thread::sleep(Duration::from_millis(1));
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
pub(crate) struct SenderPanicInjectGuard(&'static AtomicBool);

#[cfg(test)]
impl Drop for SenderPanicInjectGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
pub(crate) fn test_inject_wdelay_panic() -> SenderPanicInjectGuard {
    INJECT_WDELAY_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WDELAY_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_task_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_TASK_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_TASK_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_lock_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_LOCK_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_LOCK_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_messages_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_MESSAGES_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_MESSAGES_PANIC)
}

#[cfg(test)]
pub(crate) struct PauseWriteStreamGuard(Vec<String>);

#[cfg(test)]
impl Drop for PauseWriteStreamGuard {
    fn drop(&mut self) {
        if let Some(m) = PAUSED_WRITE_ADDRS.get() {
            let mut set = m.lock().unwrap_or_else(|e| e.into_inner());
            for addr in &self.0 {
                set.remove(addr);
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn test_pause_write_stream_addrs(addrs: &[&str]) -> PauseWriteStreamGuard {
    let set = PAUSED_WRITE_ADDRS.get_or_init(|| Mutex::new(HashSet::new()));
    let mut guard = set.lock().unwrap_or_else(|e| e.into_inner());
    let owned: Vec<String> = addrs.iter().map(|s| (*s).to_string()).collect();
    for addr in &owned {
        guard.insert(addr.clone());
    }
    PauseWriteStreamGuard(owned)
}

impl Drop for Sender {
    fn drop(&mut self) {                
        self.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&self.delay_write_cvar);
        if let Some(handle) = self.wdelay_thread.take() {
            // Skip self-join if dropped from within the writer thread itself.
            if handle.thread().id() != thread::current().id() {
                if let Err(err) = handle.join() {
                    print_error!(&format!("wdelay_thread.join, {:?}", err));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    #[test]
    fn write_stream_sends_message_and_clears_queue_for_at_most_once() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 777, 42, 1, b"hello", false).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 777,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        assert!(
            wait_until(Duration::from_secs(1), || {
                stream.lock().unwrap().last_send_mess_number >= 1
            }),
            "write_stream didn't update last_send_mess_number in time"
        );

        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received = Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
            .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);
        assert_eq!(received.listener_topic_key, 42);
        assert_eq!(received.connection_key(&recv_mempool), 777);

        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let len = received.get_data(&recv_mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..len], b"hello");

        // For "at most once" we should not requeue the message after successful send.
        assert!(
            messages.lock().unwrap()[0].is_none(),
            "expected queue to be empty after send"
        );
    }

    #[test]
    fn write_stream_keeps_message_in_queue_for_at_least_once_until_confirmed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 888, 123, 1, b"payload", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 888,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            // Not yet confirmed by receiver (db update would set this later).
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        assert!(
            wait_until(Duration::from_secs(1), || {
                stream.lock().unwrap().last_send_mess_number >= 1
            }),
            "write_stream didn't update last_send_mess_number in time"
        );

        // The data is actually sent over the wire.
        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received = Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
            .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);

        // But for at-least-once delivery, the message is held as unacked until confirmed,
        // outside the send slot.
        assert!(messages.lock().unwrap()[0].is_none(), "send slot holds only unsent messages");
        assert_eq!(stream.lock().unwrap().unacked.len(), 1, "expected message held until ACK");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn max_send_queue_counts_unacked_messages() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mut raw_db = crate::store::sqlite::Sqlite::new("tx_unacked", ":memory:").unwrap();
        raw_db.set_source_topic("tx_unacked");
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(raw_db));
        let mut sender = Sender::new(db, "tx_unacked", StatusEmitter::new());

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let unacked_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        sender.messages.lock().unwrap().push(None);
        sender.mempools.lock().unwrap().push(mempool.clone());
        sender.peer_mempools.push(mempool.clone());
        sender.unacked_counts.push(unacked_count.clone());

        let m1 = Message::new(mempool.clone(), 999, 7, 1, b"ack-1", true).unwrap();
        assert_eq!(sender.send_mess_notify(m1, 0, 1), EnqueueResult::Ok);

        let ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 999,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: unacked_count.clone(),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &sender.messages, &sender.mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 1 && !s.is_active
            }),
            "write_stream did not finish in time"
        );
        // Unsent slot is drained, but 1 at-least-once message is still unacked.
        assert!(sender.messages.lock().unwrap()[0].is_none());
        assert_eq!(unacked_count.load(Ordering::Acquire), 1);

        let m2 = Message::new(mempool.clone(), 999, 7, 2, b"blocked", true).unwrap();
        assert_eq!(
            sender.send_mess_notify(m2, 0, 1),
            EnqueueResult::Busy,
            "unacked message must count toward max_send_queue"
        );

        let freed = stream.lock().unwrap().apply_ack(1);
        assert_eq!(freed.len(), 1);
        drop(freed);
        assert_eq!(unacked_count.load(Ordering::Acquire), 0);

        let m3 = Message::new(mempool.clone(), 999, 7, 2, b"accepted", true).unwrap();
        assert_eq!(
            sender.send_mess_notify(m3, 0, 1),
            EnqueueResult::Ok,
            "enqueue must succeed again after ACK drains unacked"
        );
    }

    #[test]
    fn write_stream_clears_at_least_once_after_confirmed_last_mess_number() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 999, 7, 1, b"ack-me", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 999,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        // First attempt sends the message but keeps it queued (at-least-once, not yet confirmed).
        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 1 && !s.is_active
            }),
            "first write_stream didn't finish in time"
        );

        // Drain the sent message from the client side (not strictly necessary for the queue logic,
        // but keeps the TCP socket state clean).
        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received =
            Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
                .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);

        // Second message: the write must not rescan the unacked one.
        let mess = Message::new(mempool.clone(), 999, 7, 2, b"ack-me-2", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);
        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 2 && !s.is_active
            }),
            "second write_stream didn't finish in time"
        );
        assert!(messages.lock().unwrap()[0].is_none());
        let unacked: Vec<u64> = stream.lock().unwrap().unacked.iter().map(|m| m.number_mess).collect();
        assert_eq!(unacked, vec![1, 2]);

        // Simulate confirmation from receiver (store update) covering only the first message.
        let freed = stream.lock().unwrap().apply_ack(1);
        assert_eq!(freed.iter().map(|m| m.number_mess).collect::<Vec<_>>(), vec![1]);
        drop(freed);
        let s = stream.lock().unwrap();
        assert_eq!(s.last_mess_number, 1);
        assert_eq!(s.unacked.iter().map(|m| m.number_mess).collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn write_failure_returns_unacked_to_send_slot_in_order() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.shutdown(std::net::Shutdown::Write).unwrap();
        drop(client);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mut ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 5,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 1,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        ws.unacked.push_back(Message::new(mempool.clone(), 5, 7, 1, b"sent", true).unwrap());
        let stream = Arc::new(Mutex::new(ws));
        messages.lock().unwrap()[0] =
            Some(vec![Message::new(mempool.clone(), 5, 7, 2, b"queued", true).unwrap()]);

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(2), || {
                let s = stream.lock().unwrap();
                !s.is_active && s.has_close_request
            }),
            "write to a shut-down socket should request close"
        );
        assert!(stream.lock().unwrap().unacked.is_empty());
        let slot: Vec<u64> = messages.lock().unwrap()[0]
            .as_ref()
            .map(|v| v.iter().map(|m| m.number_mess).collect())
            .unwrap_or_default();
        assert_eq!(slot, vec![1, 2], "unacked go back ahead of unsent for check_streams_close");
    }

    /// Both ends of an open TCP connection: `0` the sender's socket, `1` the listener's.
    fn connected_sockets() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (client, server)
    }

    /// An open data connection in a stream list, as `append_streams` leaves it: idle, just written to.
    fn idle_streams(socket: TcpStream) -> WriteStreamList {
        let mut ws = WriteStream::new();
        ws.connection_key = 7;
        ws.stream = Arc::new(Some(socket));
        ws.has_close_request = false;
        ws.is_closed = false;
        vec![Arc::new(Mutex::new(ws))]
    }

    /// Everything the peer can read right now.
    fn read_all(socket: &mut TcpStream) -> Vec<u8> {
        let _ = socket.set_nonblocking(true);
        let mut out = Vec::new();
        let mut buf = [0u8; 256];
        while let Ok(len) = std::io::Read::read(socket, &mut buf) {
            if len == 0 {
                break;
            }
            out.extend_from_slice(&buf[..len]);
        }
        let _ = socket.set_nonblocking(false);
        out
    }

    fn close_requested(streams: &WriteStreamList) -> bool {
        streams.iter().any(|s| s.lock().unwrap().has_close_request)
    }

    /// A connection is pinged once it has been silent for the interval, not sooner; the ping is
    /// a write, and the wait for its pong starts with it.
    #[test]
    fn ping_is_written_once_the_connection_has_been_silent_for_the_interval() {
        let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
        let (socket, mut peer) = connected_sockets();
        let streams = idle_streams(socket);
        let now = Instant::now();
        ping_idle_streams(&streams, now);
        assert!(
            read_all(&mut peer).is_empty(),
            "a connection just written to is not pinged"
        );

        streams[0].lock().unwrap().last_write = now - (interval - Duration::from_millis(1));
        ping_idle_streams(&streams, now);
        assert!(
            read_all(&mut peer).is_empty(),
            "1 ms short of the interval: no ping"
        );

        streams[0].lock().unwrap().last_write = now - interval;
        ping_idle_streams(&streams, now);
        assert_eq!(read_all(&mut peer), hello::ping_frame(), "one ping frame");
        let stream = streams[0].lock().unwrap();
        assert_eq!(
            stream.last_write, now,
            "the silence starts over with the ping"
        );
        assert_eq!(stream.pong_wait_since, Some(now));
        assert!(!stream.has_close_request);
    }

    /// A pong ends the wait for it; the oldest ping left unanswered for the pong timeout costs
    /// the connection.
    #[test]
    fn pong_clears_the_wait_and_a_missing_one_closes_the_connection() {
        let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
        let (socket, mut peer) = connected_sockets();
        let streams = idle_streams(socket);
        let now = Instant::now();
        {
            let mut stream = streams[0].lock().unwrap();
            stream.last_write = now;
            stream.pong_wait_since = Some(now - (timeout - Duration::from_millis(1)));
        }
        ping_idle_streams(&streams, now);
        assert!(
            !close_requested(&streams),
            "1 ms short of the timeout: the peer may still answer"
        );

        std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();
        ping_idle_streams(&streams, now);
        assert_eq!(
            streams[0].lock().unwrap().pong_wait_since,
            None,
            "the pong ends the wait"
        );
        assert!(
            read_all(&mut peer).is_empty(),
            "no ping: the silence is under the interval"
        );

        streams[0].lock().unwrap().pong_wait_since = Some(now - timeout);
        ping_idle_streams(&streams, now);
        assert!(
            close_requested(&streams),
            "no pong for the pong timeout: the connection is redone"
        );
    }

    /// A ping sent while an older one is still unanswered does not start a new wait: the pong
    /// timeout counts from the oldest ping without an answer.
    #[test]
    fn second_ping_keeps_the_wait_of_the_first_unanswered_one() {
        let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
        let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
        let (socket, mut peer) = connected_sockets();
        let streams = idle_streams(socket);
        let now = Instant::now();
        let first_ping = now - Duration::from_secs(2);
        {
            let mut stream = streams[0].lock().unwrap();
            stream.last_write = now - interval;
            stream.pong_wait_since = Some(first_ping);
        }
        ping_idle_streams(&streams, now);
        assert_eq!(
            read_all(&mut peer),
            hello::ping_frame(),
            "the interval passed since the last write: a ping goes out"
        );
        assert_eq!(
            streams[0].lock().unwrap().pong_wait_since,
            Some(first_ping),
            "the wait stays dated by the first ping that is still unanswered"
        );
        assert!(
            !close_requested(&streams),
            "2 s without a pong is under the pong timeout"
        );

        ping_idle_streams(&streams, first_ping + timeout);
        assert!(
            close_requested(&streams),
            "the pong timeout counts from the first unanswered ping, not from the last one"
        );
    }

    /// A data connection in the state the update reads sockets in: the stream (`0` of the list)
    /// has an unacked message and waits for a pong. The peer's end of the socket comes first.
    #[cfg(feature = "sqlite")]
    fn unacked_stream_waiting_for_a_pong() -> (
        TcpStream,
        WriteStreamList,
        Arc<Mutex<dyn Store>>,
        Arc<Mutex<MessList>>,
        Arc<Mutex<MempoolList>>,
    ) {
        let live = TcpListener::bind("127.0.0.1:0").unwrap();
        let live_client = TcpStream::connect(live.local_addr().unwrap()).unwrap();
        let (live_server, _) = live.accept().unwrap();
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_pong_update_test", ":memory:").unwrap(),
        ));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut ws_live = WriteStream::new();
        ws_live.ix = 0;
        ws_live.connection_key = 33;
        ws_live.stream = Arc::new(Some(live_server));
        ws_live.is_closed = false;
        ws_live.has_close_request = false;
        ws_live
            .unacked
            .push_back(Message::new(mempool.clone(), 33, 1, 5, b"sent", true).unwrap());
        ws_live.sync_unacked_count();
        ws_live.pong_wait_since = Some(Instant::now());
        let streams: WriteStreamList = vec![Arc::new(Mutex::new(ws_live))];
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));
        (live_client, streams, db, messages, mempools)
    }

    /// The update reads idle sockets of streams with unacked messages and takes a pong off
    /// there. It ends the ping wait as well: after a slow loop turn the update runs before
    /// the ping step, which would time out a healthy connection on a pong it never saw.
    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_ends_the_ping_wait_with_the_pong_it_reads() {
        let (mut live_client, mut streams, db, messages, mempools) =
            unacked_stream_waiting_for_a_pong();

        std::io::Write::write_all(&mut live_client, hello::ping_frame()).unwrap();
        update_last_mess_number(
            &mut streams,
            &db,
            &messages,
            &mempools,
            &StatusEmitter::new(),
        );
        let stream = streams[0].lock().unwrap();
        assert_eq!(
            stream.pong_wait_since, None,
            "the pong is consumed here, so the wait ends here"
        );
        assert!(
            !stream.has_close_request,
            "the peer is alive and has answered"
        );
    }

    /// The twin of the test above without the pong: a silent socket ends nothing. A wait cleared
    /// here on every turn could never time out, and a peer that stopped answering but keeps its
    /// connection open would hold it for good.
    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_keeps_the_ping_wait_while_the_socket_is_silent() {
        let (silent_peer, mut streams, db, messages, mempools) =
            unacked_stream_waiting_for_a_pong();
        let since = streams[0]
            .lock()
            .unwrap()
            .pong_wait_since
            .expect("the stream waits for a pong");
        update_last_mess_number(
            &mut streams,
            &db,
            &messages,
            &mempools,
            &StatusEmitter::new(),
        );
        let stream = streams[0].lock().unwrap();
        assert_eq!(
            stream.pong_wait_since,
            Some(since),
            "nothing was read off the socket, so the wait goes on"
        );
        assert!(
            !stream.has_close_request,
            "the peer closed nothing: its end of the connection is open"
        );
        assert_eq!(
            stream.unacked.len(),
            1,
            "the message is still unacknowledged"
        );
        drop(silent_peer);
    }

    /// After the pong timeout the connection takes the usual close path: the route is reported
    /// lost and the address is back in the connect queue for an immediate reconnect.
    #[cfg(feature = "sqlite")]
    #[test]
    fn missing_pong_loses_the_route_and_queues_a_reconnect() {
        use crate::UData;
        use std::ffi::CStr;

        #[derive(Default)]
        struct StatusLog(Mutex<Vec<(i32, String)>>);

        extern "C" fn status_log_cb(
            kind: i32,
            _topic: *const i8,
            _peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            if udata.is_null() {
                return;
            }
            let message = if message.is_null() {
                String::new()
            } else {
                unsafe { CStr::from_ptr(message).to_string_lossy().into_owned() }
            };
            let log = unsafe { &*udata.cast::<StatusLog>() };
            log.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((kind, message));
        }

        let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
        let (socket, peer) = connected_sockets();
        let addr = peer.local_addr().unwrap().to_string();
        let mut streams = idle_streams(socket);
        streams[0].lock().unwrap().address = addr.clone();
        streams[0].lock().unwrap().pong_wait_since = Some(Instant::now() - timeout);
        ping_idle_streams(&streams, Instant::now());
        assert!(close_requested(&streams), "no pong for the pong timeout");

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_ping_pong_test", ":memory:").unwrap(),
        ));
        let log = StatusLog::default();
        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(status_log_cb),
            UData((&log as *const StatusLog) as *mut libc::c_void),
        );
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let is_new_addr = Arc::new(AtomicBool::new(false));

        check_streams_close(
            &mut streams,
            &addrs_new,
            &db,
            &messages,
            &mempools,
            &emitter,
            &is_new_addr,
        );

        assert!(streams[0].lock().unwrap().is_closed);
        assert!(
            is_new_addr.load(Ordering::Relaxed),
            "the reconnect is not left to the 10 s round"
        );
        let queued = addrs_new.lock().unwrap();
        assert_eq!(queued.len(), 1, "the address is back in the connect queue");
        assert_eq!(queued[0].address, addr);
        drop(queued);
        let log = log.0.lock().unwrap();
        assert_eq!(log.len(), 1, "one status: {:?}", *log);
        assert_eq!(log[0].0, LNR_SENDER_ROUTE_LOST);
        assert!(
            log[0].1.contains(&addr),
            "the status names the address: {}",
            log[0].1
        );
    }

    /// A stream a write task is on is left alone: the socket is the task's, whatever became of
    /// the peer and of the wait for a pong.
    #[test]
    fn ping_leaves_a_stream_that_is_being_written_alone() {
        let (socket, peer) = connected_sockets();
        let streams = idle_streams(socket);
        {
            let mut stream = streams[0].lock().unwrap();
            stream.is_active = true;
            stream.last_write -= Duration::from_secs(10);
            stream.pong_wait_since = Some(Instant::now() - Duration::from_secs(10));
        }
        drop(peer);
        ping_idle_streams(&streams, Instant::now());
        let stream = streams[0].lock().unwrap();
        assert!(
            !stream.has_close_request,
            "no verdict while the write task holds the stream"
        );
        assert!(stream.pong_wait_since.is_some());
    }

    /// An idle connection sees its peer close without any write: after nothing, and right behind
    /// the pong the peer sent last.
    #[cfg(unix)]
    #[test]
    fn idle_connection_sees_the_peer_gone() {
        let (socket, peer) = connected_sockets();
        let streams = idle_streams(socket);
        drop(peer);
        assert!(
            wait_until(Duration::from_secs(2), || {
                ping_idle_streams(&streams, Instant::now());
                close_requested(&streams)
            }),
            "the peer's close is seen without a write"
        );

        let (socket, mut peer) = connected_sockets();
        let streams = idle_streams(socket);
        std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();
        drop(peer);
        assert!(
            wait_until(Duration::from_secs(2), || {
                ping_idle_streams(&streams, Instant::now());
                close_requested(&streams)
            }),
            "the close behind the last pong is seen: the pong is read off first"
        );
    }

    /// A write task dates the connection from its write and takes the pong the peer sent before it.
    #[test]
    fn write_task_renews_the_silence_timer_and_takes_the_pong() {
        let (socket, mut peer) = connected_sockets();
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));
        let mess = Message::new(mempool.clone(), 777, 42, 1, b"hello", false).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);
        let streams = idle_streams(socket);
        let old_write = {
            let mut stream = streams[0].lock().unwrap();
            stream.last_write -= Duration::from_secs(10);
            stream.pong_wait_since = Some(Instant::now());
            stream.last_write
        };
        std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(
            &streams[0],
            &messages,
            &mempools,
            cvar,
            StatusEmitter::new(),
        );
        assert!(
            wait_until(Duration::from_secs(1), || {
                let stream = streams[0].lock().unwrap();
                stream.last_send_mess_number >= 1 && !stream.is_active
            }),
            "write_stream didn't finish in time"
        );
        {
            let stream = streams[0].lock().unwrap();
            assert!(
                stream.last_write > old_write,
                "the write is the start of the silence"
            );
            assert_eq!(
                stream.pong_wait_since, None,
                "the pong is taken by the write task"
            );
            assert!(!stream.has_close_request);
        }
        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received =
            Message::from_stream(&recv_mempool, &mut peer.try_clone().unwrap(), &mut shutdown)
                .expect("the message");
        assert_eq!(received.number_mess, 1);
        assert!(
            read_all(&mut peer).is_empty(),
            "and no ping after it: the connection was just written to"
        );
    }

    /// The peer sets `SO_LINGER 0` and closes: its RST, not a FIN, is what the socket reports.
    #[cfg(unix)]
    #[test]
    fn peer_closed_sees_a_reset_connection() {
        use std::os::fd::AsRawFd;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let linger = libc::linger { l_onoff: 1, l_linger: 0 };
        let rc = unsafe {
            libc::setsockopt(
                client.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                &linger as *const libc::linger as *const libc::c_void,
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "SO_LINGER 0");
        drop(client);
        assert!(
            wait_until(Duration::from_secs(2), || read_pongs(&server)
                == SocketRead::Closed),
            "an RST from the peer is seen as a closed connection"
        );
    }

    /// Close is requested only for a stream that waits for an ack of at-least-once messages
    /// and is not being written through: a stream mid-write and one with nothing unacked are
    /// left alone, although their peer is gone.
    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_spares_active_and_fully_acked_streams() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        drop(client);
        assert!(wait_until(Duration::from_secs(2), || read_pongs(&server)
            == SocketRead::Closed));
        let idle = server.try_clone().unwrap();
        let writing = server.try_clone().unwrap();

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_close_guards_test", ":memory:").unwrap(),
        ));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let make = |ix: usize, key: i32, tcp: TcpStream, unacked: bool| {
            let mut ws = WriteStream::new();
            ws.ix = ix;
            ws.connection_key = key;
            ws.stream = Arc::new(Some(tcp));
            ws.is_closed = false;
            ws.has_close_request = false;
            if unacked {
                ws.unacked.push_back(Message::new(mempool.clone(), key, 1, 5, b"sent", true).unwrap());
                ws.sync_unacked_count();
            }
            Arc::new(Mutex::new(ws))
        };
        let idle = make(0, 11, idle, true);
        let writing = make(1, 22, writing, true);
        let fully_acked = make(2, 33, server.try_clone().unwrap(), false);
        writing.lock().unwrap().is_active = true;
        let mut streams: WriteStreamList = vec![idle.clone(), writing.clone(), fully_acked.clone()];
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None, None, None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new((0..3).map(|_| mempool.clone()).collect()));

        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());
        assert!(idle.lock().unwrap().has_close_request, "idle, ack pending, peer gone: close");
        assert!(
            !writing.lock().unwrap().has_close_request,
            "a write is in flight through the socket: the failed write decides"
        );
        assert!(
            !fully_acked.lock().unwrap().has_close_request,
            "nothing waits for an ack: the peer's close is not the writer's business"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_requests_close_of_idle_stream_whose_peer_closed() {
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let live = TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_client = TcpStream::connect(closed.local_addr().unwrap()).unwrap();
        let _live_client = TcpStream::connect(live.local_addr().unwrap()).unwrap();
        let (closed_server, _) = closed.accept().unwrap();
        let (live_server, _) = live.accept().unwrap();
        // The peer closed after the write: no write fails, only its FIN tells.
        drop(closed_client);
        assert!(
            wait_until(Duration::from_secs(2), || read_pongs(&closed_server)
                == SocketRead::Closed),
            "the peer's FIN should be seen"
        );

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_idle_close_test", ":memory:").unwrap(),
        ));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut ws_closed = WriteStream::new();
        ws_closed.ix = 0;
        ws_closed.connection_key = 11;
        ws_closed.stream = Arc::new(Some(closed_server));
        ws_closed.is_closed = false;
        ws_closed.has_close_request = false;
        ws_closed.unacked.push_back(Message::new(mempool.clone(), 11, 1, 5, b"sent", true).unwrap());
        ws_closed.sync_unacked_count();
        let mut ws_live = WriteStream::new();
        ws_live.ix = 1;
        ws_live.connection_key = 22;
        ws_live.stream = Arc::new(Some(live_server));
        ws_live.is_closed = false;
        ws_live.has_close_request = false;
        ws_live.unacked.push_back(Message::new(mempool.clone(), 22, 1, 5, b"sent", true).unwrap());
        ws_live.sync_unacked_count();
        let mut streams: WriteStreamList = vec![Arc::new(Mutex::new(ws_closed)), Arc::new(Mutex::new(ws_live))];
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None, None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));

        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());
        assert!(
            streams[0].lock().unwrap().has_close_request,
            "a stream whose peer closed while its messages wait for an ack should request close"
        );
        assert!(
            !streams[1].lock().unwrap().has_close_request,
            "a stream whose peer is alive is left alone, however long the ack takes"
        );
    }

    #[test]
    fn idle_stream_closed_by_peer_requests_close_before_writing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        // The peer closes while the stream is idle: only its FIN tells, no write fails yet.
        drop(client);
        assert!(
            wait_until(Duration::from_secs(2), || read_pongs(&server)
                == SocketRead::Closed),
            "the peer's FIN should be seen"
        );

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mut ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 5,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 1,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        ws.unacked.push_back(Message::new(mempool.clone(), 5, 7, 1, b"sent", true).unwrap());
        let stream = Arc::new(Mutex::new(ws));
        messages.lock().unwrap()[0] =
            Some(vec![Message::new(mempool.clone(), 5, 7, 2, b"queued", true).unwrap()]);

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(2), || {
                let s = stream.lock().unwrap();
                !s.is_active && s.has_close_request
            }),
            "a stream the peer closed while idle should request close"
        );
        assert!(
            stream.lock().unwrap().unacked.is_empty(),
            "nothing may wait for an ack on a socket the peer closed"
        );
        let slot: Vec<u64> = messages.lock().unwrap()[0]
            .as_ref()
            .map(|v| v.iter().map(|m| m.number_mess).collect())
            .unwrap_or_default();
        assert_eq!(slot, vec![1, 2], "unacked go back ahead of unsent for check_streams_close");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn close_streams_waits_for_blocked_write_and_saves_its_messages() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // Peer never reads: a big write fills the socket buffers and blocks.
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_close_test", ":memory:").unwrap()));

        let mut ws = WriteStream::new();
        ws.connection_key = 5;
        ws.address = addr.to_string();
        ws.stream = Arc::new(Some(server));
        ws.has_close_request = false;
        ws.is_closed = false;
        let stream = Arc::new(Mutex::new(ws));
        // Below MIN_SIZE_DATA_FOR_COMPRESS_BYTE, so ~20 MB really hit the socket.
        let payload = vec![7u8; settings::MIN_SIZE_DATA_FOR_COMPRESS_BYTE - 1];
        messages.lock().unwrap()[0] = Some(
            (1..=20u64)
                .map(|n| Message::new(mempool.clone(), 5, 7, n, &payload, true).unwrap())
                .collect(),
        );

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(2), || messages.lock().unwrap()[0].is_none()),
            "write task should take the message from the slot"
        );
        assert!(stream.lock().unwrap().is_active);

        let streams: WriteStreamList = vec![stream.clone()];
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let slot_keys: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(vec![5]));
        close_streams(&streams, &addrs_new, &slot_keys, &db, &messages, &mempools, &StatusEmitter::new());

        assert!(!stream.lock().unwrap().is_active, "close_streams returns after the task ends");
        let saved = db.lock().unwrap().load_messages_for_sender(&mempool, 5).unwrap();
        let nums: Vec<u64> = saved.iter().map(|m| m.number_mess).collect();
        assert_eq!(nums, (1..=20).collect::<Vec<u64>>(), "messages held by the write task reach the store");
    }

    #[test]
    fn check_writable_messages_does_not_panic_on_empty_message_vec() {
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(Vec::new())]));

        let ws = WriteStream {
            backoff: ReconnectBackoff::default(),
            opened_at: Instant::now() - Duration::from_secs(1),
            wire: None,
            ix: 0,
            connection_key: 0,
            address: "127.0.0.1:0".to_string(),
            topic: route_topic(""),
            listener_name: String::new(),
            stream: Arc::new(None),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            last_write: Instant::now(),
            pong_wait_since: None,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let streams: WriteStreamList = vec![Arc::new(Mutex::new(ws))];

        assert!(!check_writable_messages(&streams, &messages));
    }

    #[test]
    fn check_writable_messages_skips_closing_stream() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mempool, 1, 1, 1, b"hello", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(vec![msg])]));

        let mut ws = WriteStream::new();
        ws.has_close_request = true;
        let stream = Arc::new(Mutex::new(ws));
        let streams: WriteStreamList = vec![stream.clone()];

        assert!(!check_writable_messages(&streams, &messages));

        stream.lock().unwrap().has_close_request = false;
        assert!(check_writable_messages(&streams, &messages));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn check_streams_close_drops_tcp_stream() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_drop_fd_test", ":memory:").unwrap(),
        ));

        let mut ws = WriteStream::new();
        ws.connection_key = 7;
        ws.address = addr.to_string();
        ws.stream = Arc::new(Some(server));
        ws.has_close_request = true;
        ws.is_closed = false;
        ws.is_active = false;
        let stream = Arc::new(Mutex::new(ws));
        let mut streams: WriteStreamList = vec![stream.clone()];
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));

        let is_new_addr = Arc::new(AtomicBool::new(false));
        check_streams_close(&mut streams, &addrs_new, &db, &messages, &mempools, &StatusEmitter::new(), &is_new_addr);

        let s = stream.lock().unwrap();
        assert!(s.is_closed);
        assert!(s.stream.is_none(), "closed WriteStream must release TcpStream FD");
        drop(s);
        assert!(
            is_new_addr.load(Ordering::Relaxed),
            "a closed stream hands its address back to the sender loop, not to the 10 s round alone"
        );
        let queued = addrs_new.lock().unwrap();
        assert_eq!(queued.len(), 1, "the address is back in the connect queue");
        assert_eq!((queued[0].ix, queued[0].address.as_str()), (0, addr.to_string().as_str()));
    }

    /// The pause after a failed attempt grows 100, 200, 400 ms, ... up to the periodic round;
    /// a new address and a connection that opened are not paused.
    #[test]
    fn reconnect_backoff_grows_up_to_the_periodic_round() {
        let now = Instant::now();
        let cap = Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS);
        let mut pause = Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS);
        let mut expected = Vec::new();
        while pause < cap {
            expected.push(pause);
            pause *= 2;
        }
        expected.push(cap);

        let mut backoff = ReconnectBackoff::default();
        assert_eq!(backoff.retry_at, None, "a new address connects without a pause");
        let mut pauses = Vec::new();
        for _ in 0..(expected.len() + 3) {
            backoff = backoff.failed(now);
            pauses.push(backoff.retry_at.expect("a failed attempt waits") - now);
            assert_eq!(backoff.failures as usize, pauses.len());
        }
        assert_eq!(&pauses[..expected.len()], expected.as_slice(), "100, 200, 400 ms, ... then the cap");
        assert!(
            pauses[expected.len()..].iter().all(|p| *p == cap),
            "the pause stays at the periodic round: {:?}",
            pauses
        );

        let connected = backoff.connected();
        assert_eq!(connected.retry_at, None, "a connection that opened is not paused");
        assert_eq!(connected.failures, backoff.failures, "its failures stay counted until it lasts");
    }

    /// A connection that lasted reconnects on the next turn of the loop. One that closed earlier
    /// counts as a failed attempt: the next one waits for the growing pause. Closing after the
    /// first pause is not lasting: a peer that drops its connections 150 ms after the hello
    /// would be reconnected several times a second for as long as it goes on.
    #[cfg(feature = "sqlite")]
    #[test]
    fn check_streams_close_backs_off_short_lived_connections() {
        let close_after = |opened_ago: Duration, backoff: ReconnectBackoff| -> ReconnectBackoff {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let _client = TcpStream::connect(addr).unwrap();
            let (server, _) = listener.accept().unwrap();
            let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
                crate::store::sqlite::Sqlite::new("sender_backoff_close", ":memory:").unwrap(),
            ));
            let mempool = Arc::new(Mutex::new(Mempool::new()));
            let mut ws = WriteStream::new();
            ws.stream = Arc::new(Some(server));
            ws.has_close_request = true;
            ws.is_closed = false;
            ws.opened_at = Instant::now() - opened_ago;
            ws.backoff = backoff;
            let mut streams: WriteStreamList = vec![Arc::new(Mutex::new(ws))];
            let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
            let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
            let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));
            check_streams_close(&mut streams, &addrs_new, &db, &messages, &mempools, &StatusEmitter::new(), &Arc::new(AtomicBool::new(false)));
            let queued = addrs_new.lock().unwrap()[0].backoff;
            queued
        };
        let first = Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS);

        let cap = Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS);
        let lasted = close_after(cap, ReconnectBackoff { failures: 3, retry_at: None });
        assert_eq!(lasted, ReconnectBackoff::default(), "a connection that lasted starts over");

        let outlived_first = close_after(first * 4, ReconnectBackoff { failures: 3, retry_at: None });
        assert_eq!(outlived_first.failures, 4, "a connection that outlived the first pause only is a failed attempt");
        assert!(
            outlived_first.retry_at.is_some_and(|at| at > Instant::now() + first * 7),
            "paused for the next pause of the schedule: {:?}",
            outlived_first
        );

        let dropped = close_after(Duration::from_millis(1), ReconnectBackoff::default());
        assert_eq!(dropped.failures, 1, "a connection dropped at once is a failed attempt");
        assert!(dropped.retry_at.is_some_and(|at| at > Instant::now() + first / 2), "paused: {:?}", dropped);

        let dropped_again = close_after(Duration::from_millis(1), dropped);
        assert_eq!(dropped_again.failures, 2, "a peer that keeps dropping the socket backs off further");
    }

    /// An address whose connect failed is not tried again on the next turn: it waits out its
    /// pause, and the failed attempt after it counts as the next one.
    #[cfg(feature = "sqlite")]
    #[test]
    fn append_streams_waits_out_the_backoff_before_the_next_attempt() {
        // Nothing listens here any more: the connect is refused at once.
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_backoff_connect", ":memory:").unwrap(),
        ));
        let mut addrs: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(Vec::new())]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]));
        let failed_addrs = Arc::new(Mutex::new(HashSet::new()));
        let hello_frame: Vec<u8> = {
            let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
            Hello::new("sender_backoff_connect", "rx_backoff", &addr, 55)
                .unwrap()
                .encode(&mut frame);
            frame
        };
        let rebound: std::sync::Arc<std::sync::Mutex<Vec<(usize, String, String)>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let noop_flag = || std::sync::Arc::new(AtomicBool::new(false));
        let (has_failed, has_rebound, is_new_addr) = (noop_flag(), noop_flag(), noop_flag());
        let topic_keys = std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
        let run = |streams: &mut WriteStreamList,
                   addrs: &mut Arc<Mutex<Vec<Address>>>,
                   backoff: ReconnectBackoff|
         -> Option<Instant> {
            *addrs.lock().unwrap() = vec![Address {
                ix: 0,
                connection_key: 55,
                address: addr.clone(),
                topic: route_topic("rx_backoff"),
                listener_name: String::new(),
                unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                backoff,
            }];
            append_streams(
                streams,
                addrs,
                &db,
                &messages,
                &mempools,
                &failed_addrs,
                &has_failed,
                &rebound,
                &has_rebound,
                &is_new_addr,
                &hello_frame,
                &topic_keys,
                &PeerTables::default(),
                &StatusEmitter::new(),
            )
        };
        let first = Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS);

        let mut streams: WriteStreamList = Vec::new();
        let started = Instant::now();
        let retry_at = run(&mut streams, &mut addrs, ReconnectBackoff::default())
            .expect("the failed address is in backoff");
        assert!(streams.is_empty(), "nothing listens there");
        assert_eq!(failed_addrs.lock().unwrap().len(), 1, "the failure is reported once");
        assert!(
            retry_at >= started + first && retry_at <= Instant::now() + first,
            "the next attempt comes after the first pause: {:?}",
            retry_at
        );
        let after_first = addrs.lock().unwrap()[0].backoff;
        assert_eq!((after_first.failures, after_first.retry_at), (1, Some(retry_at)));

        // Not due yet: no attempt (still one failure), the same time is kept.
        assert_eq!(run(&mut streams, &mut addrs, after_first), Some(retry_at));
        assert_eq!(addrs.lock().unwrap()[0].backoff, after_first);
        assert_eq!(failed_addrs.lock().unwrap().len(), 1);

        std::thread::sleep(retry_at.saturating_duration_since(Instant::now()) + Duration::from_millis(20));
        let second = run(&mut streams, &mut addrs, after_first).expect("still in backoff");
        let after_second = addrs.lock().unwrap()[0].backoff;
        assert_eq!(after_second.failures, 2, "the attempt after the pause failed and counts");
        assert!(
            second > retry_at && second <= Instant::now() + first * 2,
            "the pause doubled: {:?}",
            second
        );
    }

    /// A hello-ack naming another `connection_key` than the live connection of the peer comes
    /// from another session of that peer: the keys of the live connection are not replaced by
    /// it, and the route is not taken on their strength.
    #[cfg(feature = "sqlite")]
    #[test]
    fn hello_ack_of_another_session_leaves_the_live_connection_alone() {
        let mut raw_db = crate::store::sqlite::Sqlite::new("tx_other_session", ":memory:").unwrap();
        raw_db.set_source_topic("tx_other_session");
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(raw_db));
        let mut sender = Sender::new(db, "tx_other_session", StatusEmitter::new());

        // The peer answers the next hello as its other session: key 8, and it lists `new`.
        let peer = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = peer.local_addr().unwrap().to_string();
        let answer = std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut tcp, _) = peer.accept().unwrap();
            let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
            tcp.read_exact(&mut hello).unwrap();
            let mut ack = crate::hello::HelloAck::ok(8, "peer", "127.0.0.1:1").unwrap();
            assert!(ack.push_topic(80, "new"));
            let mut wire = Vec::new();
            ack.encode(&mut wire);
            tcp.write_all(&wire).unwrap();
        });
        // The live connection is of the session with key 7; it never listed `new`.
        let mut old = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
        assert!(old.push_topic(70, "old"));
        let live = Arc::new(Mutex::new(PeerWire::new(&old, sender.topic_keys.clone())));
        sender.peers.connected(0, &addr, &old, &live);
        sender.addrs_for.insert(addr.clone(), 0);

        let check = sender.verify_topic(&addr, 0, "new");
        answer.join().unwrap();

        assert_eq!(check, RouteCheck::Unreachable);
        let live = sender.peers.wire_of(0).expect("the connection stays until the peer closes it");
        let live = live.lock().unwrap();
        assert_eq!(live.connection_key, 7, "the wire keys are not replaced by another session's");
        assert!(!live.has_topic("new"));
        assert!(live.has_topic("old"));
        assert!(
            !sender.peers.is_refused(0, "new", &sender.peers.wire_of(0).unwrap()),
            "not a refusal: the next ask meets the peer's new session"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_preserves_indices_on_poisoned_lock() {
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_ix_test", ":memory:").unwrap(),
        ));
        assert!(db.lock().unwrap().set_last_mess_number_from_listener(22, 0, 10).unwrap());

        let mp0 = Arc::new(Mutex::new(Mempool::new()));
        let mp1 = Arc::new(Mutex::new(Mempool::new()));
        let m0 = Message::new(mp0.clone(), 11, 1, 5, b"keep", true).unwrap();
        let m1_acked = Message::new(mp1.clone(), 22, 1, 10, b"acked", true).unwrap();
        let m1_pending = Message::new(mp1.clone(), 22, 1, 11, b"pending", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![
            Some(vec![m0]),
            Some(vec![m1_acked, m1_pending]),
        ]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mp0, mp1]));

        let mut ws0 = WriteStream::new();
        ws0.ix = 0;
        ws0.connection_key = 11;
        let s0 = Arc::new(Mutex::new(ws0));
        let s0_poison = s0.clone();
        let _ = thread::spawn(move || {
            let _guard = s0_poison.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(s0.lock().is_err());

        let mut ws1 = WriteStream::new();
        ws1.ix = 1;
        ws1.connection_key = 22;
        let s1 = Arc::new(Mutex::new(ws1));

        let mut streams: WriteStreamList = vec![s0, s1.clone()];
        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());

        assert_eq!(s1.lock().unwrap().last_mess_number, 10);
        let ml = messages.lock().unwrap();
        assert_eq!(ml[0].as_ref().unwrap().len(), 1, "slot 0 must not be touched by slot 1 ack");
        let nums1: Vec<u64> = ml[1].as_ref().unwrap().iter().map(|m| m.number_mess).collect();
        assert_eq!(nums1, vec![11]);
    }

    #[test]
    fn connect_with_timeout_succeeds_and_rejects_zero_or_bad_addr() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let stream = connect_with_timeout(&addr, Duration::from_millis(500)).unwrap();
        drop(stream);

        let err_zero = connect_with_timeout(&addr, Duration::ZERO).unwrap_err();
        assert_eq!(err_zero.kind(), std::io::ErrorKind::TimedOut);

        assert!(connect_with_timeout("not-a-valid-addr", Duration::from_millis(100)).is_err());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_mempools_recovers_in_write_stream_and_ack() {
        use std::io::Read;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client_tcp = TcpStream::connect(addr).unwrap();
        let (mut server_tcp, _) = listener.accept().unwrap();
        server_tcp
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();

        let mp = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mp.clone(), 77, 1, 1, b"poison_mp_payload", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(vec![msg])]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mp]));

        // Poison `mempools`.
        let mp_p = mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_p.lock().unwrap();
            panic!("poison mempools");
        })
        .join()
        .is_err());
        assert!(mempools.is_poisoned());

        let mut ws = WriteStream::new();
        ws.ix = 0;
        ws.connection_key = 77;
        ws.has_close_request = false;
        ws.is_closed = false;
        ws.stream = Arc::new(Some(client_tcp));
        let stream = Arc::new(Mutex::new(ws));
        let cvar = Arc::new((Mutex::new(false), Condvar::new()));

        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        let mut buf = [0u8; 64];
        let n = server_tcp.read(&mut buf).expect("write_stream must send despite poisoned mempools");
        assert!(n > 0);

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while stream.lock().unwrap().is_active && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!stream.lock().unwrap().is_active);
        assert_eq!(stream.lock().unwrap().last_send_mess_number, 1);
        assert_eq!(stream.lock().unwrap().unacked.len(), 1);

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_mp_ack", ":memory:").unwrap(),
        ));
        assert!(db
            .lock()
            .unwrap()
            .set_last_mess_number_from_listener(77, 0, 1)
            .unwrap());

        let mut streams: WriteStreamList = vec![stream.clone()];
        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());
        assert!(
            stream.lock().unwrap().unacked.is_empty(),
            "update_last_mess_number must drain confirmed message despite poisoned mempools"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_mempools_and_cvar_recover_in_sender_helpers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_helpers", ":memory:").unwrap(),
        ));
        {
            let mut guard = db.lock().unwrap();
            guard.set_source_localhost(&addr);
            guard.regist_topic("rx_poison").unwrap();
        }

        // 1. append_streams with poisoned mempools
        let mempools: Arc<Mutex<MempoolList>> =
            Arc::new(Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]));
        let mp_p = mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_p.lock().unwrap();
            panic!("poison mempools for append_streams");
        })
        .join()
        .is_err());
        assert!(mempools.is_poisoned());

        let mut streams: WriteStreamList = Vec::new();
        let mut addrs = Arc::new(Mutex::new(vec![Address {
            ix: 0,
            connection_key: 55,
            address: addr.clone(),
            topic: Arc::new(Mutex::new("rx_poison".to_string())),
            listener_name: String::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            backoff: ReconnectBackoff::default(),
        }]));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(Vec::new())]));
        let failed_addrs = Arc::new(Mutex::new(HashSet::new()));
        let has_failed = Arc::new(AtomicBool::new(false));

        let rebound = Arc::new(Mutex::new(Vec::new()));
        let has_rebound = Arc::new(AtomicBool::new(false));
        let is_new_addr = Arc::new(AtomicBool::new(false));
        let hello_frame: Vec<u8> = {
            let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
            Hello::new("sender_poison_helpers", "rx_poison", &addr, 55)
                .unwrap()
                .encode(&mut frame);
            frame
        };
        let topic_keys = Arc::new(Mutex::new(HashMap::new()));
        thread::scope(|scope| {
            // Every connection opens with a hello; the raw peer answers with a hello-ack.
            scope.spawn(move || {
                let (mut tcp, _) = listener.accept().unwrap();
                let mut hello_bytes = vec![0u8; hello::HELLO_FRAME_LEN];
                tcp.read_exact(&mut hello_bytes).unwrap();
                let mut ack = Vec::with_capacity(hello::ack_frame_len(0));
                HelloAck::ok(55, "peer", "").unwrap().encode(&mut ack);
                tcp.write_all(&mut ack).unwrap();
            });
            append_streams(
                &mut streams,
                &mut addrs,
                &db,
                &messages,
                &mempools,
                &failed_addrs,
                &has_failed,
                &rebound,
                &has_rebound,
                &is_new_addr,
                &hello_frame,
                &topic_keys,
                &PeerTables::default(),
                &StatusEmitter::new(),
            );
        });
        assert_eq!(
            streams.len(),
            1,
            "append_streams must create WriteStream despite poisoned mempools"
        );

        // 2. Sender::append_new_state with poisoned mempools + wdelay_thread with poisoned delay_write_cvar
        let mut sender = Sender::new(db.clone(), "tx_poison", StatusEmitter::new());

        let mp_s = sender.mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_s.lock().unwrap();
            panic!("poison sender.mempools");
        })
        .join()
        .is_err());
        assert!(sender.mempools.is_poisoned());

        let cvar_p = sender.delay_write_cvar.clone();
        assert!(thread::spawn(move || {
            let _g = cvar_p.0.lock().unwrap();
            panic!("poison delay_write_cvar");
        })
        .join()
        .is_err());
        assert!(sender.delay_write_cvar.0.is_poisoned());

        {
            let mut db_guard = db.lock().unwrap();
            assert!(sender.append_new_state(&mut *db_guard, &addr, "rx_poison"));
        }
        assert_eq!(
            sender
                .mempools
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1,
            "append_new_state must push mempool despite poisoned mempools"
        );

        // Wake wdelay_thread and wait past one timeout cycle so it runs both lock() and wait_timeout() on poisoned cvar.
        wdelay_thread_notify(&sender.delay_write_cvar);
        thread::sleep(Duration::from_millis(
            settings::SENDER_THREAD_WAIT_TIMEOUT_MS + 30,
        ));
        assert!(
            sender.is_alive.load(Ordering::Acquire),
            "wdelay_thread must stay alive with poisoned delay_write_cvar"
        );

        sender.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&sender.delay_write_cvar);
        let handle = sender.wdelay_thread.take().expect("wdelay_thread");
        assert!(
            handle.join().is_ok(),
            "wdelay_thread must exit cleanly without panicking"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn append_new_state_refuses_peer_when_key_registration_fails() {
        use std::ffi::CStr;
        use crate::UData;
        use crate::store::sqlite::Sqlite;

        let dir = std::env::temp_dir().join(format!("liner_sender_reg_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("store.db");
        let db_path_str = db_path.to_str().unwrap();

        let mut lis_db = Sqlite::new("lis_reg", db_path_str).unwrap();
        lis_db.set_source_topic("rx_reg");
        lis_db.set_source_localhost("127.0.0.1:19997");
        lis_db.regist_topic("rx_reg").unwrap();
        drop(lis_db);

        let mut snd_db = Sqlite::new("snd_reg", db_path_str).unwrap();
        snd_db.set_source_topic("src_reg");
        snd_db.set_source_localhost("127.0.0.1:19996");
        let ck = snd_db.get_connection_key_for_sender("lis_reg").unwrap();
        // The registration write fails: its table is gone.
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute_batch("DROP TABLE conn_sender").unwrap();
        }

        let events = Box::new(Mutex::new(Vec::<(i32, String, String, String)>::new()));
        let events_ptr = &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

        extern "C" fn status_collect(
            kind: i32,
            topic: *const i8,
            peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let t = unsafe { CStr::from_ptr(topic) }.to_string_lossy().into_owned();
            let p = unsafe { CStr::from_ptr(peer) }.to_string_lossy().into_owned();
            let m = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String, String)>>) };
            list.lock().unwrap().push((kind, t, p, m));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(status_collect), UData(events_ptr));

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(snd_db));
        let mut sender = Sender::new(db.clone(), "src_reg", emitter);
        {
            let mut db_guard = db.lock().unwrap();
            assert!(!sender.append_new_state(&mut *db_guard, "127.0.0.1:19997", "rx_reg"));
        }
        assert!(sender.connection_key.is_empty(), "a peer without a registered key must not be added");

        {
            let ev = events.lock().unwrap();
            assert_eq!(ev.len(), 1, "expected one LNR_SENDER_STORE_ERROR event, got {:?}", *ev);
            assert_eq!(ev[0].0, LNR_SENDER_STORE_ERROR);
            assert_eq!(ev[0].1, "rx_reg");
            assert_eq!(ev[0].2, "127.0.0.1:19997");
            assert!(
                ev[0].3.contains("set_sender_topic") && ev[0].3.contains(&ck.to_string()),
                "unexpected status message: {}",
                ev[0].3
            );
        }
        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn append_new_state_emits_store_error_on_corrupt_last_message() {
        use std::ffi::CStr;
        use crate::UData;

        let dir = std::env::temp_dir().join(format!(
            "liner_sender_r13_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("store.db");
        let db_path_str = db_path.to_str().unwrap();

        let mut lis_db = crate::store::sqlite::Sqlite::new("lis_r13", db_path_str).unwrap();
        lis_db.set_source_topic("rx_r13");
        lis_db.set_source_localhost("127.0.0.1:19999");
        lis_db.regist_topic("rx_r13").unwrap();
        drop(lis_db);

        let mut snd_db = crate::store::sqlite::Sqlite::new("snd_r13", db_path_str).unwrap();
        snd_db.set_source_topic("src_r13");
        snd_db.set_source_localhost("127.0.0.1:19998");
        let ck = snd_db.get_connection_key_for_sender("lis_r13").unwrap();

        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute(
                "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
                rusqlite::params![ck, b"corrupt-non-bincode-payload".as_slice()],
            )
            .unwrap();
        }

        let events = Box::new(Mutex::new(Vec::<(i32, String, String, String)>::new()));
        let events_ptr = &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

        extern "C" fn status_collect(
            kind: i32,
            topic: *const i8,
            peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let t = unsafe { CStr::from_ptr(topic) }.to_string_lossy().into_owned();
            let p = unsafe { CStr::from_ptr(peer) }.to_string_lossy().into_owned();
            let m = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String, String)>>) };
            list.lock().unwrap().push((kind, t, p, m));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(status_collect), UData(events_ptr));

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(snd_db));
        let mut sender = Sender::new(db.clone(), "src_r13", emitter);
        {
            let mut db_guard = db.lock().unwrap();
            assert!(sender.append_new_state(&mut *db_guard, "127.0.0.1:19999", "rx_r13"));
        }

        {
            let ev = events.lock().unwrap();
            assert_eq!(ev.len(), 1, "expected LNR_SENDER_STORE_ERROR event, got {:?}", *ev);
            assert_eq!(ev[0].0, LNR_SENDER_STORE_ERROR);
            assert_eq!(ev[0].1, "rx_r13");
            assert_eq!(ev[0].2, "127.0.0.1:19999");
            assert!(
                ev[0].3.contains("load_last_message_for_sender"),
                "unexpected status message: {}",
                ev[0].3
            );
        }

        sender.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&sender.delay_write_cvar);
        let handle = sender.wdelay_thread.take().expect("wdelay_thread");
        assert!(handle.join().is_ok());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}