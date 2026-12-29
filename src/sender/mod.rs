use crate::hello::{self, Hello, HelloAck, HelloResult};
use crate::mempool::Mempool;
use crate::message::Message;
use crate::settings;
use crate::status::{
    StatusEmitter, StatusMsg, LNR_SENDER_ROUTE_LOST, LNR_SENDER_SEND_ERROR, LNR_SENDER_STORE_ERROR,
};
use crate::store::Store;
use crate::{print_debug, print_error};

use mio::net::TcpStream;
use mio::{Interest, Token, Waker};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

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
/// A topic the peer did not list has no wire key ([`PeerWire::topic_map`] has no entry for
/// its local key): such a message is never written, under a local key it would reach the peer
/// as another topic.
struct PeerWire {
    connection_key: i32,
    topics: HashMap<String, i32>, // topic -> key in the listener's store
    /// sender's key -> listener's key, rebuilt when `topic_keys` grows. Kept behind the
    /// wire's own lock: a batch reads a snapshot of it ([`PeerWire::topic_map`]).
    topic_map: TopicMap,
}

/// Topic keys of the sender's store: topic -> key. The length is published without the lock,
/// so the writer sees a new topic with one atomic load.
#[derive(Default)]
struct TopicKeys {
    map: Mutex<HashMap<String, i32>>,
    len: std::sync::atomic::AtomicUsize,
}

impl TopicKeys {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, i32>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The key of `topic`: the known one, else `key`. The new length is published.
    fn get_or_insert(&self, topic: &str, key: i32) {
        let mut map = self.lock();
        map.entry(topic.to_owned()).or_insert(key);
        self.len.store(map.len(), Ordering::Release);
    }

    /// The local name of the topic stored under `local_key`; `None` for a key that is not a
    /// topic of this store.
    fn topic_name(&self, local_key: i32) -> Option<String> {
        self.lock()
            .iter()
            .find(|(_, key)| **key == local_key)
            .map(|(topic, _)| topic.clone())
    }
}

/// The key map of [`PeerWire`] at one point in time: handed out per batch, read without a lock.
#[derive(Clone)]
struct TopicMap {
    /// Length of `topic_keys` the map was built for.
    built_for: usize,
    /// `(sender's key, peer's key)`, ascending by the sender's key. By position, not in a
    /// table indexed by the key: topic keys are ids of the store's counter (the same one as
    /// connection keys in the sqlite store), so they spread as the store grows.
    map: Arc<[(i32, i32)]>,
}

impl TopicMap {
    /// The peer's key of the topic stored locally under `local_key`; `None` for a topic the
    /// peer did not list.
    fn get(&self, local_key: i32) -> Option<i32> {
        self.map
            .binary_search_by_key(&local_key, |(local, _)| *local)
            .ok()
            .map(|at| self.map[at].1)
    }
}

impl PeerWire {
    fn new(ack: &HelloAck) -> PeerWire {
        PeerWire {
            connection_key: ack.key,
            topics: ack
                .topics
                .iter()
                .map(|(key, topic)| (topic.clone(), *key))
                .collect(),
            topic_map: TopicMap {
                built_for: 0,
                map: Arc::from(Vec::new()),
            },
        }
    }

    /// Whether the peer listed `topic` in the hello-ack this wire comes from.
    fn has_topic(&self, topic: &str) -> bool {
        self.topics.contains_key(topic)
    }

    /// The peer's key of the topic stored locally under `local_key`; `None` for a topic the
    /// peer did not list. Sender's key -> the peer's key, for the topics the peer listed.
    /// Rebuilt when a topic was added to `topic_keys` since the previous take. A snapshot:
    /// the caller holds the wire only to take it, and reads it for the whole batch.
    fn topic_map(&mut self, topic_keys: &TopicKeys) -> TopicMap {
        let keys_len = topic_keys.len.load(Ordering::Acquire);
        if self.topic_map.built_for != keys_len {
            let local = topic_keys.lock();
            let mut map: Vec<(i32, i32)> = local
                .iter()
                .filter_map(|(topic, key)| self.topics.get(topic).map(|peer| (*key, *peer)))
                .collect();
            map.sort_unstable();
            self.topic_map.map = Arc::from(map);
            // The length under the lock: a topic added since `keys_len` was read is in the
            // map already, no rebuild for it next time.
            self.topic_map.built_for = local.len();
        }
        self.topic_map.clone()
    }
}

/// Hello-acks of the connected peers, shared between the API thread ([`Sender::ensure_send_route`])
/// and the writer thread ([`write::Connects::start`]): a route is used only for a topic the peer listed.
#[derive(Default)]
struct PeerTables {
    /// By peer slot: the wire keys of its current connection.
    wires: Mutex<Vec<Option<Arc<Mutex<PeerWire>>>>>,
    /// `(slot, topic)`: the peer's hello-ack did not list the topic, with the wire that refused it
    /// (a later hello-ack decides again).
    #[allow(clippy::type_complexity)]
    refused: Mutex<HashMap<(usize, String), Arc<Mutex<PeerWire>>>>,
    /// `(slot, topic)`: routes used before the connection answered; its hello-ack decides them.
    unverified: Mutex<HashSet<(usize, String)>>,
    /// Changes whenever a slot got the wire of a new connection or a fresh hello-ack replaced
    /// that wire in place: what [`Self::listed`] answered holds until this changes.
    gen: std::sync::atomic::AtomicU64,
}

impl PeerTables {
    /// The connection of slot `ix` answered its hello with `ack` and writes through `wire`.
    fn connected(&self, ix: usize, addr: &str, ack: &HelloAck, wire: &Arc<Mutex<PeerWire>>) {
        if ack.truncated {
            print_error!(&format!(
                "peer {} lists {} topics and cuts its table: topics beyond that are not reachable",
                addr,
                ack.len()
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
        self.unverified
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(slot, _)| *slot != ix);
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        refused.retain(|(slot, _), _| *slot != ix);
        // The lines are logged after the lock: `log_cb` may call back into the library and
        // take `refused` itself.
        let mut dropped = Vec::new();
        for topic in pending {
            if !ack.topics.iter().any(|(_, t)| t == &topic) {
                dropped.push(format!(
                    "peer {} does not accept topic {}, route dropped",
                    addr, topic
                ));
                refused.insert((ix, topic), wire.clone());
            }
        }
        drop(refused);
        for line in dropped {
            print_error!(&line);
        }
        {
            let mut wires = self.wires.lock().unwrap_or_else(|e| e.into_inner());
            if wires.len() <= ix {
                wires.resize_with(ix + 1, || None);
            }
            wires[ix] = Some(wire.clone());
        }
        // After the wire is in place and its lock is gone: whoever sees the new generation
        // gets the new wire from `listed`.
        self.wire_changed();
    }

    /// The wire of a slot was put in place or replaced in place by a fresh hello-ack
    /// ([`super::Sender::verify_topic`]): what [`Self::listed`] answered before holds no
    /// longer. Called after the lock of that wire is gone.
    fn wire_changed(&self) {
        self.gen.fetch_add(1, Ordering::Release);
    }

    fn wire_of(&self, ix: usize) -> Option<Arc<Mutex<PeerWire>>> {
        self.wires
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(ix)
            .cloned()
            .flatten()
    }

    /// Whether the connection of slot `ix` listed `topic` in its hello-ack.
    fn listed(&self, ix: usize, topic: &str) -> bool {
        self.wire_of(ix).is_some_and(|wire| {
            wire.lock()
                .unwrap_or_else(|e| e.into_inner())
                .has_topic(topic)
        })
    }

    /// Whether `wire` refused `topic` for slot `ix`.
    fn is_refused(&self, ix: usize, topic: &str, wire: &Arc<Mutex<PeerWire>>) -> bool {
        self.refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(ix, topic.to_owned()))
            .is_some_and(|w| Arc::ptr_eq(w, wire))
    }

    /// The peer subscribed to `topic` again: an earlier refusal is void.
    fn topic_subscribed(&self, topic: &str) {
        self.refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(_, t), _| t != topic);
    }
}

struct WriteStream {
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    /// `None` while the slot has no connection. The socket is non-blocking: every write to it
    /// is one step of the sender thread.
    stream: Option<TcpStream>,
    /// Outbound wire buffer for the data socket: coalesces frames up to
    /// [`settings::WRITE_BUFFER_CAPACITY`] per write and holds any unsent tail on `WouldBlock`.
    write_buf: WriteBuffer,
    /// At-least-once messages that went back to the store when this connection dropped. The
    /// listener writes its ack on its way down, often after that: the end of the sender thread
    /// takes what the ack covers out of the store again (`ack_stored_messages`).
    unacked_stored: bool,
    last_send_mess_number: u64,
    last_mess_number: u64,
    /// A frame is pending: the next step of writing goes on with it.
    is_active: bool,
    has_close_request: bool,
    is_closed: bool,
    /// At-least-once messages already written to TCP, waiting for the listener ACK
    /// (`last_mess_number`). Ascending `number_mess`. Kept out of the send slot so each
    /// write does not rescan them; counted toward `max_send_queue` via `unacked_count`.
    unacked: VecDeque<Message>,
    /// Depth of this slot outside the queue lock: written ([`slot_count_written`]) and queued
    /// ([`slot_count_queued`]).
    unacked_count: Arc<SlotCount>,
    /// `None` until the connection's hello-ack is read (see `Connects`). Shared with
    /// [`WriteCtx::peers`]: replaced in place when a later hello-ack lists more topics.
    wire: Option<Arc<Mutex<PeerWire>>>,
    /// [`Self::wire`] as the last batch took it, `connection_key` and the topic map, with the
    /// generation of [`PeerTables`] it is good for (see `write::peer_keys`).
    wire_gen: u64,
    peer_keys: Option<(i32, TopicMap)>,
    /// The pool of the slot's messages, kept from the first write step of a connection on:
    /// [`WriteCtx::mempools`] only grows, so a step takes neither its lock nor a reference.
    mempool: Option<Arc<Mutex<Mempool>>>,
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
        Self {
            ix: 0,
            connection_key: 0,
            address: "".to_string(),
            topic: route_topic(""),
            listener_name: String::new(),
            stream: None,
            write_buf: WriteBuffer::default(),
            unacked_stored: false,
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
            wire_gen: 0,
            peer_keys: None,
            mempool: None,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(SlotCount::default()),
        }
    }
    fn sync_unacked_count(&self) {
        let written = self.unacked.len() + self.write_buf.message_count();
        self.unacked_count.written.store(written, Ordering::Release);
    }
    /// Record the listener ACK; appends covered unacked messages to `out` (caller frees them).
    fn apply_ack(&mut self, last_mess_number: u64, out: &mut Vec<Message>) {
        self.last_mess_number = last_mess_number;
        let acked = self
            .unacked
            .partition_point(|m| m.number_mess <= last_mess_number);
        out.extend(self.unacked.drain(..acked));
        self.sync_unacked_count();
    }
}

/// Reusable outbound wire buffer for a non-blocking data socket. Frames are appended into `buf`
/// and flushed once buffered bytes reach [`settings::WRITE_BUFFER_CAPACITY`] or at the end of a
/// write step. If the socket returns `WouldBlock`, the unsent tail `buf[sent..]` and the frames
/// not yet fully written stay here until the socket is writable again.
/// Frames an idle buffer keeps room for after a burst of small ones.
const IDLE_FRAMES: usize = 64;

#[derive(Default)]
struct WriteBuffer {
    buf: Vec<u8>,
    sent: usize,
    /// `(end_offset_in_buf, mess)` in write order; `None` for a ping frame.
    /// A frame is completely written once `sent >= end_offset`.
    frames: VecDeque<(usize, Option<Message>)>,
    /// Frames of `frames` that carry a message: [`WriteBuffer::message_count`] and
    /// [`WriteBuffer::has_messages`] without a walk over the frames.
    messages: usize,
}

impl WriteBuffer {
    fn is_empty(&self) -> bool {
        self.sent >= self.buf.len() && self.frames.is_empty()
    }

    fn unsent_len(&self) -> usize {
        self.buf.len().saturating_sub(self.sent)
    }

    fn has_messages(&self) -> bool {
        self.messages != 0
    }

    fn message_count(&self) -> usize {
        self.messages
    }

    fn push_ping_tail(&mut self, wire: &[u8], sent: usize) {
        self.buf.clear();
        self.sent = 0;
        self.buf.extend_from_slice(&wire[sent..]);
        self.frames.push_back((self.buf.len(), None));
    }

    /// A frame that ends at `end_offset_in_buf`; `None` for a ping.
    fn push_frame(&mut self, end_offset_in_buf: usize, mess: Option<Message>) {
        self.messages += usize::from(mess.is_some());
        self.frames.push_back((end_offset_in_buf, mess));
    }

    fn collect_completed(
        &mut self,
        completed: &mut VecDeque<Message>,
        pong_wait_since: &mut Option<Instant>,
    ) {
        while self
            .frames
            .front()
            .is_some_and(|(end, _)| *end <= self.sent)
        {
            if let Some((_, mess)) = self.frames.pop_front() {
                match mess {
                    Some(m) => {
                        self.messages -= 1;
                        completed.push_back(m);
                    }
                    None => {
                        pong_wait_since.get_or_insert_with(Instant::now);
                    }
                }
            }
        }
    }

    fn reset_after_drain(&mut self) {
        self.buf.clear();
        self.sent = 0;
        self.messages = 0;
    }

    /// Gives back what a burst of big frames grew. Not after a drain: while frames keep coming
    /// the buffer is kept, a shrink would be regrown (and copied into) by the next big frame.
    /// An idle connection hands it back ([`write::ping_idle_streams`]).
    fn shrink(&mut self) {
        if self.buf.capacity() > settings::WRITE_BUFFER_CAPACITY {
            self.buf.shrink_to(settings::WRITE_BUFFER_CAPACITY);
        }
        if self.frames.capacity() > IDLE_FRAMES {
            self.frames.shrink_to(IDLE_FRAMES);
        }
    }

    /// Writes `buf[sent..]` to `tcp_stream` until drained (`Ok(true)`) or `WouldBlock` (`Ok(false)`).
    fn flush(
        &mut self,
        tcp_stream: &mut TcpStream,
        completed: &mut VecDeque<Message>,
        pong_wait_since: &mut Option<Instant>,
    ) -> std::io::Result<bool> {
        while self.sent < self.buf.len() {
            match tcp_stream.write(&self.buf[self.sent..]) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::WriteZero,
                        "socket closed",
                    ));
                }
                Ok(len) => {
                    self.sent += len;
                    self.collect_completed(completed, pong_wait_since);
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
                Err(err) => return Err(err),
            }
        }
        self.collect_completed(completed, pong_wait_since);
        self.reset_after_drain();
        Ok(true)
    }

    fn drain_messages_into(&mut self, dst: &mut VecDeque<Message>) {
        for (_, mess) in self.frames.drain(..) {
            if let Some(m) = mess {
                dst.push_back(m);
            }
        }
        self.reset_after_drain();
    }

    fn take_messages(&mut self) -> Vec<Message> {
        let mut out = Vec::with_capacity(self.frames.len());
        for (_, mess) in self.frames.drain(..) {
            if let Some(m) = mess {
                out.push(m);
            }
        }
        self.reset_after_drain();
        out
    }
}

/// Reconnect schedule of one address of the connect queue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReconnectBackoff {
    /// Attempts in a row that did not give a lasting connection.
    failures: u32,
    /// Earliest time of the next attempt. `None`: connect on the next turn of the sender loop
    /// (a new address, a connection that just closed).
    retry_at: Option<Instant>,
}

impl ReconnectBackoff {
    /// Pause after `failures` attempts in a row: 100, 200, 400 ms, ... up to the periodic round.
    fn pause(failures: u32) -> Duration {
        let step = 1u64 << failures.saturating_sub(1).min(16);
        Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS.saturating_mul(step)).min(
            Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS),
        )
    }

    /// The attempt did not give a lasting connection: one more failure, the next pause.
    fn failed(self, now: Instant) -> Self {
        let failures = self.failures.saturating_add(1);
        Self {
            failures,
            retry_at: Some(now + Self::pause(failures)),
        }
    }

    /// The same failures with no pause: for a connection that opened after them.
    fn connected(self) -> Self {
        Self {
            failures: self.failures,
            retry_at: None,
        }
    }
}

#[derive(Clone)]
struct Address {
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    unacked_count: Arc<SlotCount>,
    backoff: ReconnectBackoff,
}

type MempoolList = Vec<Arc<Mutex<Mempool>>>;
/// The send slots, by peer slot: the messages queued for the peer, ascending. A slot keeps
/// its allocation: a write step swaps its content out.
type MessList = Vec<VecDeque<Message>>;

/// Messages of a connection that is gone go back ahead of what the slot holds; the slot
/// keeps its allocation.
fn slot_prepend(slot: &mut VecDeque<Message>, front: Vec<Message>) {
    for mess in front.into_iter().rev() {
        slot.push_front(mess);
    }
}

/// Messages of a slot outside the queue lock, for `max_send_queue` and for the sender thread
/// to know whether a slot is worth a take of the queue. Each count has one writing side: the
/// sender thread stores `written` ([`WriteStream::sync_unacked_count`]), whoever changed the
/// slot stores `queued` under the queue lock ([`slot_count_set_queued`]).
pub(super) struct SlotCount {
    /// Written and not ACKed yet.
    written: std::sync::atomic::AtomicUsize,
    /// Waiting in the send slot as the last change of the slot left them; zero when it was
    /// left empty.
    queued: std::sync::atomic::AtomicUsize,
}

impl Default for SlotCount {
    fn default() -> Self {
        SlotCount {
            written: std::sync::atomic::AtomicUsize::new(0),
            queued: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

/// Messages of the slot written and not ACKed yet, as the last step left them.
fn slot_count_written(count: &SlotCount) -> usize {
    count.written.load(Ordering::Acquire)
}

/// Messages waiting in the send slot as the last change of the slot left them; zero when it
/// was left empty.
fn slot_count_queued(count: &SlotCount) -> usize {
    count.queued.load(Ordering::Acquire)
}

/// After the slot changed, under the queue lock.
fn slot_count_set_queued(count: &SlotCount, queued: usize) {
    count.queued.store(queued, Ordering::Release);
}
/// The sender thread's own: nothing outside it holds a stream, so the entries are not locked.
type WriteStreamList = Vec<WriteStream>;

/// What the API thread and the sender thread share, as `listener::ReadCtx` does for
/// the listener: the queues, the connect queue and the flags between the two. The API thread
/// queues and calls [`WriteCtx::wake`]; everything else is the sender thread's.
struct WriteCtx {
    db: Arc<Mutex<dyn Store>>,
    messages: Mutex<MessList>,
    mempools: Mutex<MempoolList>,
    /// Addresses to connect to.
    addrs_new: Mutex<Vec<Address>>,
    slot_connection_keys: Mutex<Vec<i32>>,
    failed_addrs: Mutex<HashSet<String>>,
    has_failed_addrs: AtomicBool,
    rebound_addrs: Mutex<Vec<(usize, String, String)>>,
    has_rebound_addrs: AtomicBool,
    is_new_addr: AtomicBool,
    /// The sender is dropped: the thread ends after its turn.
    is_close: AtomicBool,
    /// The thread is down (panicked, or never started): sends are refused.
    is_alive: Arc<AtomicBool>,
    /// listener_topic -> key in the sender's store.
    topic_keys: TopicKeys,
    /// Every connection opens with this hello; the listener answers with the wire keys.
    hello_frame: Vec<u8>,
    /// Hello-acks of the connected peers; a route serves only a topic its peer listed.
    peers: PeerTables,
    status_emitter: StatusEmitter,
    /// Wakes the thread's poll; `None` when there is no thread.
    waker: Option<Waker>,
    /// A wake was asked for since the thread's last `poll` returned...
    wake_pending: AtomicBool,
    thread: Mutex<Option<JoinHandle<()>>>,
    #[cfg(test)]
    test_name: String,
}

impl WriteCtx {
    fn new(
        db: Arc<Mutex<dyn Store>>,
        hello_frame: Vec<u8>,
        status_emitter: StatusEmitter,
    ) -> WriteCtx {
        #[cfg(test)]
        let test_name = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unique_name()
            .to_owned();
        WriteCtx {
            messages: Mutex::new(Vec::new()),
            mempools: Mutex::new(Vec::new()),
            addrs_new: Mutex::new(Vec::new()),
            slot_connection_keys: Mutex::new(Vec::new()),
            failed_addrs: Mutex::new(HashSet::new()),
            has_failed_addrs: AtomicBool::new(false),
            rebound_addrs: Mutex::new(Vec::new()),
            has_rebound_addrs: AtomicBool::new(false),
            is_new_addr: AtomicBool::new(false),
            is_close: AtomicBool::new(false),
            is_alive: Arc::new(AtomicBool::new(true)),
            topic_keys: TopicKeys::default(),
            hello_frame,
            peers: PeerTables::default(),
            status_emitter,
            db,
            waker: None,
            wake_pending: AtomicBool::new(false),
            thread: Mutex::new(None),
            #[cfg(test)]
            test_name,
        }
    }

    /// Tells the sender thread there is work: a message queued, an address to connect to.
    /// Cheap enough to call per send: one flag, and a syscall only when the thread is not
    /// already woken.
    fn wake(&self) {
        if self.wake_pending.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(waker) = &self.waker {
            if let Err(err) = waker.wake() {
                print_error!(&format!("sender waker, {}", err));
                self.wake_pending.store(false, Ordering::SeqCst);
            }
        }
    }
}

pub struct Sender {
    addrs_for: HashMap<String, usize>, // key addr, value addr_index
    slot_addrs: Vec<String>,           // by addr_index
    slot_listener_names: Vec<String>,  // by addr_index
    route_topics: Vec<RouteTopic>,     // by addr_index
    saved_routes: HashSet<(String, String)>, // (addr, listener_topic) in sender_listener
    last_mess_number: Vec<u64>,
    connection_key: Vec<i32>,
    peer_mempools: Vec<Arc<Mutex<Mempool>>>,
    unacked_counts: Vec<Arc<SlotCount>>,
    /// Peers known by address only (`add_peer_addr`) that have not answered a hello yet.
    pending_peers: Vec<String>,
    /// Subset of `pending_peers` whose failed greeting was already reported.
    reported_peers: HashSet<String>,
    /// Earliest next hello of a peer that failed slowly (timeouts, not a refused connection):
    /// one such attempt costs its connect and hello timeouts, so it is not repeated per call.
    hello_retry_at: HashMap<String, Instant>,
    /// This thread's copy of `ctx.topic_keys`: a warm route takes the key with no lock. Grows
    /// where `ctx.topic_keys` does.
    topic_keys: HashMap<String, i32>,
    /// By slot: the local keys of the topics sent through it with what [`PeerTables::listed`]
    /// answered ([`Sender::listed_cached`]). Good while `listed_gen` is the tables' generation.
    listed: Vec<Vec<(i32, bool)>>,
    listed_gen: u64,
    /// Bumped whenever `addrs_for` changes so cached `TopicRoute` slots are invalidated.
    route_gen: u64,
    /// Messages of the `send_all` in progress before they go on the queue, and its results
    /// by address ([`Sender::send_prepared_each`]): no allocation per call.
    unqueued: Vec<(usize, usize, u64, Message)>,
    unqueued_results: Vec<EnqueueResult>,
    /// What this thread shares with the sender thread.
    ctx: Arc<WriteCtx>,
}

/// A route resolved for enqueue by [`Sender::prepare_route`]: the peer slot, the local key
/// of the topic and whether the peer listed the topic in its hello-ack (a verified route).
/// Good for [`Sender::send_prepared`] on the same `Sender` until it is changed.
#[derive(Clone, Copy, Debug)]
pub struct PreparedRoute {
    ix: usize,
    listener_topic_key: i32,
    pub listed: bool,
}

#[cfg(test)]
impl PreparedRoute {
    pub(crate) fn new(ix: usize, listener_topic_key: i32, listed: bool) -> Self {
        Self {
            ix,
            listener_topic_key,
            listed,
        }
    }

    pub(crate) fn ix(self) -> usize {
        self.ix
    }

    pub(crate) fn listener_topic_key(self) -> i32 {
        self.listener_topic_key
    }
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
    pub fn new(
        db: Arc<Mutex<dyn Store>>,
        source_topic: &str,
        status_emitter: StatusEmitter,
    ) -> Sender {
        // Every connection opens with this hello; the listener answers with the wire keys.
        let (hello_frame, hello_err): (Vec<u8>, Option<String>) = {
            let db_guard = db.lock().unwrap_or_else(|e| e.into_inner());
            let unique_name = db_guard.unique_name();
            match Hello::new(unique_name, source_topic, db_guard.source_localhost(), 0) {
                Ok(hello) => {
                    let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
                    hello.encode(&mut frame);
                    (frame, None)
                }
                Err(err) => (
                    Vec::new(),
                    Some(format!(
                        "hello (unique name {}, source topic {}): {:?}",
                        unique_name, source_topic, err
                    )),
                ),
            }
        };
        if let Some(msg) = hello_err {
            print_error!(&msg);
        }
        db.lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_source_topic(source_topic);
        let mut ctx = WriteCtx::new(db, hello_frame, status_emitter.clone());
        // The thread polls its sockets and a waker the API thread signals. Without them there
        // is no thread, and `is_alive` refuses every send.
        let io = mio::Poll::new().and_then(|poll| {
            let waker = Waker::new(poll.registry(), WAKE_TOKEN)?;
            Ok((poll, waker))
        });
        let thread = match io {
            Ok((poll, waker)) => {
                ctx.waker = Some(waker);
                let ctx = Arc::new(ctx);
                let ctx_thread = Arc::clone(&ctx);
                let handle = thread::spawn(move || sender_thread(ctx_thread, poll));
                *ctx.thread.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
                ctx
            }
            Err(err) => {
                let msg = format!("sender thread not started: {}", err);
                print_error!(&msg);
                ctx.is_alive.store(false, Ordering::Release);
                ctx.status_emitter.emit(LNR_SENDER_SEND_ERROR, "", "", &msg);
                Arc::new(ctx)
            }
        };
        Sender {
            addrs_for: HashMap::new(),
            slot_addrs: Vec::new(),
            slot_listener_names: Vec::new(),
            route_topics: Vec::new(),
            saved_routes: HashSet::new(),
            last_mess_number: Vec::new(),
            connection_key: Vec::new(),
            peer_mempools: Vec::new(),
            unacked_counts: Vec::new(),
            pending_peers: Vec::new(),
            reported_peers: HashSet::new(),
            hello_retry_at: HashMap::new(),
            topic_keys: HashMap::new(),
            listed: Vec::new(),
            listed_gen: 0,
            route_gen: 0,
            unqueued: Vec::new(),
            unqueued_results: Vec::new(),
            ctx: thread,
        }
    }

    /// Stops the sender thread and waits for it: what is queued for the peers is persisted
    /// before it ends. `Drop` does the same; tests call it to look at the result.
    pub(crate) fn stop(&mut self) -> Option<thread::Result<()>> {
        self.ctx.is_close.store(true, Ordering::Release);
        self.ctx.wake();
        let handle = self
            .ctx
            .thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()?;
        // Skip self-join if called from within the sender thread itself.
        if handle.thread().id() == thread::current().id() {
            None
        } else {
            Some(handle.join())
        }
    }

    pub fn is_alive(&self) -> bool {
        self.ctx.is_alive.load(Ordering::Acquire)
    }

    pub fn alive_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.ctx.is_alive)
    }

    pub fn worker_thread_ids(&self) -> Vec<std::thread::ThreadId> {
        let mut ids = Vec::with_capacity(1);
        if let Some(ref h) = *self.ctx.thread.lock().unwrap_or_else(|e| e.into_inner()) {
            ids.push(h.thread().id());
        }
        ids
    }
}

#[cfg(test)]
type InjectSet = std::sync::OnceLock<Mutex<HashSet<String>>>;

#[cfg(test)]
static INJECT_WDELAY_PANIC: InjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static INJECT_WRITE_TASK_PANIC: InjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static INJECT_WRITE_LOCK_PANIC: InjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static INJECT_WRITE_MESSAGES_PANIC: InjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static PAUSED_WRITE_ADDRS: InjectSet = std::sync::OnceLock::new();

#[cfg(test)]
fn test_take_injected(set: &InjectSet, name: &str) -> bool {
    set.get()
        .map(|m| m.lock().unwrap_or_else(|e| e.into_inner()).remove(name))
        .unwrap_or(false)
}

#[cfg(test)]
fn test_take_panic_wdelay(ctx: &WriteCtx) -> bool {
    test_take_injected(&INJECT_WDELAY_PANIC, &ctx.test_name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_wdelay(_ctx: &WriteCtx) -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_task(name: &str) -> bool {
    test_take_injected(&INJECT_WRITE_TASK_PANIC, name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_task(_name: &str) -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_lock(name: &str) -> bool {
    test_take_injected(&INJECT_WRITE_LOCK_PANIC, name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_lock(_name: &str) -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_messages(name: &str) -> bool {
    test_take_injected(&INJECT_WRITE_MESSAGES_PANIC, name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_messages(_name: &str) -> bool {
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
    test_inject_wdelay_panic, test_inject_write_lock_panic, test_inject_write_messages_panic,
    test_inject_write_task_panic, test_pause_write_stream_addrs, SenderPanicInjectGuard,
};
