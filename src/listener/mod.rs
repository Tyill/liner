use crate::bytestream::{FeedOutcome, FrameReadState};
use crate::common;
use crate::hello::{self, Hello, HelloAck, HelloResult};
use crate::mempool::Mempool;
#[cfg(test)]
use crate::message::Message;
use crate::message::{FrameDropReason, AT_LEAST_ONCE_DELIVERY};
use crate::settings::{self, INTERNAL_CHANNEL_TOPIC};
use crate::status::{StatusEmitter, StatusMsg, LNR_LISTENER_STORE_ERROR};
use crate::store::Store;
use crate::{print_debug, print_error};
use crate::{UCbackIntern, UData};

use std::collections::HashMap;
use std::ffi::CString;
use std::io;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};

mod deliver;
mod handshake;
mod read;

use self::deliver::*;
use self::handshake::*;
use self::read::*;

/// State of one logical sender (`connection_key`), shared between `stream_thread`
/// and `receive_thread`. Created once on first frame and kept across reconnects.
struct PeerSlot {
    connection_key: i32,
    /// The topic of the sender's hello: the `from` of its frames and of the listener's reports
    /// on it. Set once, on first sight of the key.
    sender_topic: CString,
    mempool: Mutex<Mempool>,
    state: Mutex<PeerState>,
    /// The queue under `state` is not empty. Set and cleared under that lock, read without
    /// it: a slot with nothing queued costs the receive thread a load, not a take of the lock.
    has_messages: std::sync::atomic::AtomicBool,
    /// Replay filter for this peer: the highest number accepted from any of its TCPs, so a
    /// resend on a new TCP is not delivered twice while the stored ack lags. Lowered only by
    /// a store reset. Written and read by the stream thread alone; atomic only because the
    /// slot is shared, so a frame costs no lock for it.
    cursor: std::sync::atomic::AtomicU64,
}

enum QueuedFrame {
    Message(QueuedMessage),
    DroppedOversized { number_mess: u64 },
}

/// A frame of its slot's pool on its way to the receive thread: the header the frame reader
/// read, and the place of the frame's bytes. The pool is the slot's, known on both sides of the
/// hand-over, so no handle of it goes with the frame: whoever lets go of a frame gives it back
/// through `slot.mempool`, under that lock.
struct QueuedMessage {
    number_mess: u64,
    listener_topic_key: i32,
    flags: u8,
    payload_len: u32,
    mem_pos: usize,
    mem_len: usize,
}

impl QueuedMessage {
    fn at_least_once_delivery(&self) -> bool {
        self.flags & AT_LEAST_ONCE_DELIVERY > 0
    }

    /// [`Message::free`]: the frame goes back to its pool, once.
    fn free(&self, mempool: &Mutex<Mempool>) {
        if let Ok(mut mp) = mempool.lock() {
            mp.free(self.mem_pos, self.mem_len);
        }
    }

    /// [`Message::take_data_result`] for a frame of `mempool`: the payload in `out`, the frame
    /// back in the pool under the one take of it, which ends before the payload is unpacked or
    /// a refusal is reported.
    fn take_data_result(
        &self,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        let (pos, len) = (self.mem_pos, self.mem_len);
        let place = crate::message::FramePlace {
            mem_alloc_pos: pos,
            mem_alloc_length: len,
            flags: self.flags,
            payload_len: self.payload_len,
        };
        crate::message::Message::decode_in_pool(
            mempool,
            place,
            Some(&mut |mp| mp.free(pos, len)),
            out,
            scratch,
        )
    }

    /// The payload of the frame, which stays queued: [`Message::get_data_result`] for it (tests).
    #[cfg(test)]
    fn get_data(
        &self,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        let place = crate::message::FramePlace {
            mem_alloc_pos: self.mem_pos,
            mem_alloc_length: self.mem_len,
            flags: self.flags,
            payload_len: self.payload_len,
        };
        crate::message::Message::decode_in_pool(mempool, place, None, out, scratch)
    }

    /// A frame as a sender makes one: what the tests of the receive path queue.
    #[cfg(test)]
    fn new(
        mempool: &Mutex<Mempool>,
        listener_topic_key: i32,
        number_mess: u64,
        data: &[u8],
        at_least_once: bool,
    ) -> Option<Self> {
        let message = Message::new(
            mempool,
            0,
            listener_topic_key,
            number_mess,
            data,
            at_least_once,
        )?;
        let (flags, mem_pos, mem_len, payload_len) = message.frame_place();
        std::mem::forget(message);
        Some(Self {
            number_mess,
            listener_topic_key,
            flags,
            payload_len,
            mem_pos,
            mem_len,
        })
    }
}

struct PeerState {
    /// Queued frames waiting for `receive_thread`.
    messages: Vec<QueuedFrame>,
    /// Highest number delivered to the callback: the ack to save.
    last_mess_num: u64,
    last_mess_num_saved: u64,
    /// Bumped on a store reset: a batch taken before it no longer moves `last_mess_num`.
    epoch: u64,
    /// The ack write found the stored number gone or lowered; the next session resets the slot.
    store_reset: bool,
}

impl PeerSlot {
    fn new(connection_key: i32, topic: &str) -> Arc<Self> {
        Arc::new(Self {
            connection_key,
            sender_topic: topic_cstring_owned(topic),
            mempool: Mutex::new(Mempool::new()),
            has_messages: std::sync::atomic::AtomicBool::new(false),
            state: Mutex::new(PeerState {
                messages: Vec::new(),
                last_mess_num: 0,
                last_mess_num_saved: 0,
                epoch: 0,
                store_reset: false,
            }),
            cursor: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Queue `frame` for the receive thread, as a flush of the stream thread does (tests).
    #[cfg(test)]
    fn queue(&self, frame: QueuedFrame) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.queue_locked(&mut state, frame);
    }

    /// [`Self::queue`] on a queue the caller has locked (tests).
    #[cfg(test)]
    fn queue_locked(&self, state: &mut PeerState, frame: QueuedFrame) {
        if state.messages.is_empty() {
            self.has_messages.store(true, Ordering::Release);
        }
        state.messages.push(frame);
    }
}

/// Slots of the peers seen so far. Only ever appended to (`Slots::attach`), so a slot keeps its
/// index for the life of the listener. The receive thread works on a snapshot of the list: one
/// take of the lock per pass, none per slot and none while `receive_cb` runs.
struct PeerSlots {
    /// Bumped under `list` after every append so `receive_thread` can keep a cached prefix
    /// without locking `list` or cloning/dropping `Arc`s when the peer list has not changed.
    gen: std::sync::atomic::AtomicU64,
    list: Mutex<Vec<Arc<PeerSlot>>>,
    /// Slots with frames queued for `receive_thread`: the thread asks this before it sleeps,
    /// instead of walking every slot. A queue counts once, however many flushes went into it
    /// before it was taken.
    pending: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
type PeerList = Arc<PeerSlots>;

impl Default for PeerSlots {
    fn default() -> Self {
        Self::from_slots([])
    }
}

impl PeerSlots {
    fn from_slots(slots: impl IntoIterator<Item = Arc<PeerSlot>>) -> Self {
        let slots: Vec<Arc<PeerSlot>> = slots.into_iter().collect();
        Self {
            gen: std::sync::atomic::AtomicU64::new(0),
            list: Mutex::new(slots),
            pending: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn lock(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, Vec<Arc<PeerSlot>>>> {
        self.list.lock()
    }

    #[cfg(test)]
    fn is_poisoned(&self) -> bool {
        self.list.is_poisoned()
    }

    /// Appends a slot in place; readers keep their own cached prefix.
    fn push(&self, slot: Arc<PeerSlot>) {
        let mut list = self.lock().unwrap_or_else(|e| e.into_inner());
        list.push(slot);
        // Release after appending to `*list` so an Acquire load seeing this generation observes
        // the appended slot when `snapshot_if_stale` skips locking.
        self.gen.fetch_add(1, Ordering::Release);
    }

    #[cfg(test)]
    fn snapshot(&self) -> Vec<Arc<PeerSlot>> {
        self.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn snapshot_with_gen(&self) -> (Vec<Arc<PeerSlot>>, u64) {
        let list = self.lock().unwrap_or_else(|e| e.into_inner());
        (list.clone(), self.gen.load(Ordering::Acquire))
    }

    fn snapshot_if_stale<'a>(
        &self,
        cache: &'a mut (Vec<Arc<PeerSlot>>, u64),
    ) -> &'a [Arc<PeerSlot>] {
        if self.gen.load(Ordering::Acquire) != cache.1 {
            let list = self.lock().unwrap_or_else(|e| e.into_inner());
            if list.len() > cache.0.len() {
                cache.0.extend(list[cache.0.len()..].iter().cloned());
            }
            cache.1 = self.gen.load(Ordering::Acquire);
        }
        &cache.0
    }

    fn has_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire) > 0
    }

    fn has_pending_seq_cst(&self) -> bool {
        self.pending.load(Ordering::SeqCst) > 0
    }

    /// Called under the slot's `state` lock when its queue goes from empty to non-empty. The
    /// lock is what keeps the count with the queue: the receive thread cannot take the queue
    /// between the count and the frames.
    /// `SeqCst` pairs with `ReceiveWake::sleeping` in the Dekker check before sleeping.
    fn queued(&self) {
        self.pending.fetch_add(1, Ordering::SeqCst);
    }

    /// Called under the slot's `state` lock when a non-empty queue is taken or dropped.
    /// Saturating: a queue filled without [`Self::queued`] (tests do) is not subtracted from
    /// another slot's.
    fn dequeued(&self) {
        self.pending
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |n| {
                Some(n.saturating_sub(1))
            })
            .ok();
    }
}

/// Topics this listener accepts, with their keys: sent back in every hello-ack. Changed in
/// place; `gen` tells a reader that its copy is stale. The receive thread works on a copy, so
/// it holds no table lock while `receive_cb` runs and copies the table only after a change.
#[derive(Default)]
struct TopicTable {
    /// Bumped under the lock with every change.
    gen: std::sync::atomic::AtomicU64,
    map: Mutex<HashMap<i32, Arc<CString>>>,
}

impl TopicTable {
    /// The table for reading, or for filling an empty one; a change goes through
    /// [`Self::insert`] / [`Self::remove`], which mark the copies stale.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<i32, Arc<CString>>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn insert(&self, topic_key: i32, topic: &str) {
        let mut map = self.lock();
        map.insert(topic_key, topic_cstring(topic));
        self.gen.fetch_add(1, Ordering::Relaxed);
    }

    fn remove(&self, topic_key: i32) {
        let mut map = self.lock();
        map.remove(&topic_key);
        self.gen.fetch_add(1, Ordering::Relaxed);
    }

    /// `true` when the table changed since the copy marked `seen` was taken.
    fn is_stale(&self, seen: u64) -> bool {
        self.gen.load(Ordering::Acquire) != seen
    }

    /// A copy of the table and the `gen` it goes with: both taken under the lock, so the copy
    /// is never marked as newer than it is. Key and topic, by key.
    fn copy(&self) -> (TopicCopy, u64) {
        let map = self.lock();
        let mut topics: Vec<(i32, Arc<CString>)> = map
            .iter()
            .map(|(key, topic)| (*key, topic.clone()))
            .collect();
        topics.sort_unstable_by_key(|(key, _)| *key);
        (topics, self.gen.load(Ordering::Relaxed))
    }
}

/// The receive thread's copy of [`TopicTable`], by key. A copy goes stale while an earlier
/// `receive_cb` runs, and the slots appended since are visited by the same `do_receive_cb` call: a key
/// missing from the copy is looked up in the table itself before its frame is dropped.
type TopicCopy = Vec<(i32, Arc<CString>)>;

struct TopicCache {
    /// The copy, by key: looked up by halving, and a topic is borrowed, not cloned per frame.
    topics: TopicCopy,
    gen: u64,
}

impl TopicCache {
    fn new(table: &TopicTable) -> Self {
        let (topics, gen) = table.copy();
        Self { topics, gen }
    }

    /// `true` when the table changed since this copy was taken.
    fn is_stale(&self, table: &TopicTable) -> bool {
        table.is_stale(self.gen)
    }

    /// Index of `key` in the current copy, without touching or refreshing the table.
    fn lookup_cached_index(&self, key: i32) -> Option<usize> {
        self.topics.binary_search_by_key(&key, |(k, _)| *k).ok()
    }

    /// The topic of `key`, as subscribed now. The copy is read without a lock; a key it lacks
    /// costs one take of the table, as every lookup cost before the copy existed.
    fn topic(&mut self, table: &TopicTable, key: i32) -> Option<&Arc<CString>> {
        if let Ok(ix) = self.topics.binary_search_by_key(&key, |(key, _)| *key) {
            return Some(&self.topics[ix].1);
        }
        // Not in the copy. Not in the table either: nobody subscribed to it.
        let live = table.lock();
        if !live.contains_key(&key) {
            return None;
        }
        // Subscribed since the copy was taken: the copy is brought up to date, so that it
        // forgets the topics unsubscribed in the same time.
        drop(live);
        (self.topics, self.gen) = table.copy();
        let ix = self
            .topics
            .binary_search_by_key(&key, |(key, _)| *key)
            .ok()?;
        Some(&self.topics[ix].1)
    }
}

const SERVER: Token = Token(usize::MAX);
const WAKER: Token = Token(usize::MAX - 1);

/// One accepted TCP. Opens with the peer's hello frame (always the first bytes of a
/// connection: who connects), so it starts in `AwaitingHello` until that frame is in and the
/// sender is registered, then is `Bound` to its slot.
/// Several TCPs may be bound to the same `PeerSlot`: after a reconnect the old TCP
/// keeps draining to EOF next to the new one.
enum Conn {
    AwaitingHello {
        tcp: TcpStream,
        accepted_at: std::time::Instant,
        /// Hello frame under reading: `buf[..filled]` is what arrived so far.
        /// Outside the enum: of its three kinds this is the wide one, and every readiness
        /// of a bound TCP moved a copy of the widest through the stack.
        buf: Box<[u8; hello::HELLO_FRAME_LEN]>,
        filled: usize,
    },
    Bound {
        tcp: TcpStream,
        slot: Arc<PeerSlot>,
        frame: FrameReadState,
    },
    /// Hello accepted, but its ack did not fit the socket buffers: `wire[sent..]` goes out on
    /// writability, the poll thread is not held. `slot` is `None` for a refusal.
    WritingAck {
        tcp: TcpStream,
        slot: Option<Arc<PeerSlot>>,
        wire: Vec<u8>,
        sent: usize,
        /// Counted from the hello; the connection is closed when it passes.
        deadline: std::time::Instant,
    },
}

enum SessionStart {
    /// Session synced with the store.
    Ready,
    /// Store was reset under this peer: drop stale TCPs bound to its slot.
    StoreReset,
    /// Transient store error: do not bind this TCP so the sender reconnects and retries.
    StoreError,
}

/// Open TCPs by poll token: `Token(i)` is `slots[i]`. The index of a closed TCP goes to the
/// next accepted one once the events of its poll are worked through ([`Conns::end_of_events`]).
struct Conns {
    slots: Vec<Option<Conn>>,
    /// Indices of closed TCPs, free for the next accepted one.
    free: Vec<usize>,
    /// Indices closed since the end of the previous poll: a stale event of this batch may
    /// still name the closed TCP and must not read as readiness of a new one on its index.
    freed: Vec<usize>,
    #[cfg(test)]
    /// TCPs accepted so far.
    accepted: usize,
    awaiting_count: usize,
    /// Connections in `Conn::WritingAck`.
    writing_acks: usize,
    /// The half-open connections by index, both kinds, in no order: a hello frame still
    /// awaited, an ack still going out. In once, from `accept` to bound or closed. The
    /// handshake timeouts are looked for here, not through every connection of the listener.
    half_open: Vec<usize>,
    /// Socket read buffer of `read_conn`: taken once per poll event, not zeroed on the stack.
    read_scratch: Vec<u8>,
    /// Frames of one `read_conn` on their way to the receive thread.
    read_queue: Vec<QueuedFrame>,
}

impl Default for Conns {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            freed: Vec::new(),
            #[cfg(test)]
            accepted: 0,
            awaiting_count: 0,
            writing_acks: 0,
            half_open: Vec::new(),
            read_scratch: vec![0; settings::LISTENER_READ_BUFFER_SIZE],
            read_queue: Vec::with_capacity(settings::LISTENER_RECEIVE_FLUSH_BATCH),
        }
    }
}

impl Conns {
    /// An index for the next accepted TCP: one a closed TCP left, or a new one. `None` when
    /// every token below `WAKER` is taken. The index is empty: [`Self::put_back`] fills it,
    /// [`Self::release`] gives it back if the TCP is not registered after all.
    fn next_index(&mut self) -> Option<usize> {
        match self.free.pop() {
            Some(ix) => Some(ix),
            None if self.slots.len() < WAKER.0 => {
                let ix = self.slots.len();
                self.slots.push(None);
                Some(ix)
            }
            None => None,
        }
    }

    /// A TCP taken by [`Self::on_ready`] that stays open is put back on its token.
    fn put_back(&mut self, token: Token, conn: Conn) {
        self.slots[token.0] = Some(conn);
    }

    /// The index of a TCP taken by [`Self::on_ready`] and closed since.
    fn release(&mut self, token: Token) {
        debug_assert!(self.slots[token.0].is_none());
        self.freed.push(token.0);
    }

    /// `ix` is bound or closed: no longer half-open.
    fn forget_half_open(&mut self, ix: usize) {
        if let Some(k) = self.half_open.iter().position(|&i| i == ix) {
            self.half_open.swap_remove(k);
        }
    }

    /// The open TCPs.
    #[cfg(test)]
    fn live(&self) -> impl Iterator<Item = &Conn> {
        self.slots.iter().flatten()
    }

    /// After the events of a poll are worked through: the indices closed meanwhile can be
    /// given to new TCPs.
    pub(super) fn end_of_events(&mut self) {
        self.free.append(&mut self.freed);
        debug_assert_eq!(
            self.awaiting_count + self.writing_acks,
            self.half_open.len(),
            "half-open connections: the list and the counts went apart"
        );
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.live().count()
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }

    #[cfg(test)]
    fn live_mut(&mut self) -> impl Iterator<Item = &mut Conn> {
        self.slots.iter_mut().flatten()
    }
}

/// Stream-thread side of the peer slots, keyed by `connection_key`.
/// Entries are sticky across TCP close so reconnect reuses the same `PeerSlot`
/// (mempool, ack state, replay cursor).
#[derive(Default)]
struct Slots {
    entries: HashMap<i32, Arc<PeerSlot>>,
}

/// Handler for frames routed to `INTERNAL_CHANNEL_TOPIC`, bypassing user `receive_cb`
/// and `enter_user_callback()`.
pub(crate) type InternalReceiveCb = fn(&[u8], *mut libc::c_void);

/// Wake-up coordination between reader flushes and `receive_thread`.
///
/// Dekker ordering (`SeqCst` on `sleeping` and `PeerSlots::pending`) lets a flush skip
/// `lock` + `notify_one` while `receive_thread` is awake, without risking a lost wake-up:
/// - `receive_thread` stores `sleeping = true` (`SeqCst`), then loads `pending` (`SeqCst`).
/// - A flush calls `peers.queued()` (`fetch_add(1, SeqCst)`), releases `slot.state`, then
///   loads `sleeping` (`SeqCst`).
///
/// By total `SeqCst` order, either the thread sees `pending > 0` or the flush sees
/// `sleeping == true` and calls `notify()`.
pub(crate) struct ReceiveWake {
    lock: Mutex<bool>,
    cvar: Condvar,
    sleeping: AtomicBool,
}

impl ReceiveWake {
    pub(crate) fn new_raw() -> Self {
        Self {
            lock: Mutex::new(false),
            cvar: Condvar::new(),
            sleeping: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::new_raw())
    }

    pub(crate) fn notify(&self) {
        *self.lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.cvar.notify_one();
    }

    pub(crate) fn wake_if_sleeping(&self) {
        if self.sleeping.load(Ordering::SeqCst) {
            self.notify();
        }
    }
}

/// State shared between `Listener`, its stream thread, and its receive thread.
struct ListenerShared {
    peers: PeerSlots,
    receive_thread_cvar: ReceiveWake,
    /// Topics this listener accepts, with their keys: sent back in every hello-ack.
    listener_topic: TopicTable,
    internal_topic_key: AtomicI32,
    is_close: AtomicBool,
    is_stream_close: AtomicBool,
    #[cfg(test)]
    test_name: String,
}

/// Shared state the stream thread delivers into.
struct ReadCtx {
    shared: Arc<ListenerShared>,
    db: Arc<Mutex<dyn Store>>,
    status_emitter: StatusEmitter,
}

/// Each `connection_key` owns one `PeerSlot` for the life of the listener.
/// The sender connects from an ephemeral port, so a reconnect is recognised by the
/// `connection_key` the store binds to its hello frame (see [`Conns::on_ready`]), not by `SocketAddr`.
pub struct Listener {
    stream_thread: Option<JoinHandle<()>>,
    receive_thread: Option<JoinHandle<()>>,
    shared: Arc<ListenerShared>,
    is_alive: Arc<AtomicBool>,
    waker: Waker,
}

fn topic_cstring_owned(topic: &str) -> CString {
    CString::new(topic.as_bytes()).unwrap_or_else(|_| CString::new("").unwrap())
}

fn topic_cstring(topic: &str) -> Arc<CString> {
    Arc::new(topic_cstring_owned(topic))
}

impl Listener {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mut listener: TcpListener,
        db: Arc<Mutex<dyn Store>>,
        source_topic: &str,
        subscriptions: &HashMap<i32, String>,
        receive_cb: UCbackIntern,
        udata: UData,
        internal_handler: Option<(InternalReceiveCb, UData)>,
        status_emitter: StatusEmitter,
    ) -> Result<Listener, String> {
        #[cfg(test)]
        if test_force_listener_new_error_load() {
            return Err("test inject: listener new failed".to_string());
        }
        let mut poll = Poll::new().map_err(|e| format!("couldn't create poll queue: {}", e))?;
        db.lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_source_topic(source_topic);
        let db_ = db.clone();
        let status_emitter_stream = status_emitter.clone();
        let status_emitter_recv = status_emitter;

        #[cfg(test)]
        let test_name = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unique_name()
            .to_owned();
        let shared = Arc::new(ListenerShared {
            peers: PeerSlots::default(),
            receive_thread_cvar: ReceiveWake::new_raw(),
            listener_topic: TopicTable::default(),
            internal_topic_key: AtomicI32::new(-1),
            is_close: AtomicBool::new(false),
            is_stream_close: AtomicBool::new(false),
            #[cfg(test)]
            test_name,
        });
        let topic_key = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_topic_key(source_topic)
            .map_err(|e| format!("couldn't db.get_topic_key: {}", e))?;
        {
            let mut lr = shared.listener_topic.lock();
            lr.insert(topic_key, topic_cstring(source_topic));
            if source_topic == INTERNAL_CHANNEL_TOPIC {
                shared
                    .internal_topic_key
                    .store(topic_key, Ordering::Relaxed);
            }
            for s in subscriptions.iter() {
                lr.insert(*s.0, topic_cstring(s.1));
                if s.1.as_str() == INTERNAL_CHANNEL_TOPIC {
                    shared.internal_topic_key.store(*s.0, Ordering::Relaxed);
                }
            }
        }

        poll.registry()
            .register(&mut listener, SERVER, Interest::READABLE)
            .map_err(|e| format!("couldn't register listener: {}", e))?;
        let waker = Waker::new(poll.registry(), WAKER)
            .map_err(|e| format!("couldn't create Waker: {}", e))?;
        let shared_stream = shared.clone();
        let is_alive = Arc::new(AtomicBool::new(true));
        let is_alive_stream = is_alive.clone();
        let stream_thread = thread::spawn(move || {
            let status_on_panic = status_emitter_stream.clone();
            let shared_on_panic = shared_stream.clone();
            let stream_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let ctx = ReadCtx {
                    shared: shared_stream,
                    db,
                    status_emitter: status_emitter_stream,
                };
                let mut conns = Conns::default();
                let mut slots = Slots::default();
                let mut events = Events::with_capacity(settings::EPOLL_LISTEN_EVENTS_COUNT);
                let mut poll_err_msg: Option<String> = None;
                loop {
                    let poll_res = if test_take_err_listener_poll(&ctx.shared) {
                        Err(std::io::Error::other("injected poll.poll error"))
                    } else {
                        poll.poll(&mut events, conns.next_handshake_timeout())
                    };
                    if let Err(err) = poll_res {
                        if err.kind() != std::io::ErrorKind::Interrupted {
                            let msg = format!("couldn't poll.poll: {}", err);
                            print_error!(&msg);
                            poll_err_msg = Some(msg);
                            break;
                        }
                    }
                    let mut should_exit = false;
                    for ev in &events {
                        match ev.token() {
                            SERVER => {
                                if test_take_panic_listener_stream(&ctx.shared) {
                                    panic!("injected listener stream panic");
                                }
                                conns.accept(&poll, &listener);
                            }
                            WAKER => {
                                if ctx.shared.is_stream_close.load(Ordering::Acquire) {
                                    should_exit = true;
                                    break;
                                }
                            }
                            token => {
                                if test_take_panic_listener_stream(&ctx.shared) {
                                    panic!("injected listener stream panic");
                                }
                                conns.on_ready(&poll, token, ev.is_read_closed(), &ctx, &mut slots);
                            }
                        }
                    }
                    if should_exit || ctx.shared.is_stream_close.load(Ordering::Acquire) {
                        break;
                    }
                    conns.evict_expired_handshakes(&poll);
                    conns.end_of_events();
                }
                poll_err_msg
            }));
            match stream_res {
                Ok(Some(msg)) => {
                    is_alive_stream.store(false, Ordering::Release);
                    if !shared_on_panic.is_close.load(Ordering::Acquire) {
                        status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                    }
                }
                Ok(None) => {
                    if !shared_on_panic.is_close.load(Ordering::Acquire) {
                        is_alive_stream.store(false, Ordering::Release);
                    }
                }
                Err(payload) => {
                    is_alive_stream.store(false, Ordering::Release);
                    let msg = format!(
                        "listener stream thread panicked: {}",
                        crate::status::panic_payload_message(payload.as_ref())
                    );
                    print_error!(&msg);
                    if !shared_on_panic.is_close.load(Ordering::Acquire) {
                        status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                    }
                }
            }
        });

        let shared_recv = shared.clone();
        let is_alive_recv = is_alive.clone();
        let receive_thread = thread::spawn(move || {
            let status_on_panic = status_emitter_recv.clone();
            let shared_on_panic = shared_recv.clone();
            if let Err(payload) =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    let mut prev_time: [u64; 1] = [common::current_time_ms(); 1];
                    let mut buff_data: Vec<u8> = vec![0; 4096];
                    let mut decomp_scratch: Vec<u8> = Vec::new();
                    // Frames of one slot, on their way from its queue to `receive_cb`.
                    let mut batch: Vec<QueuedFrame> = Vec::new();
                    // Metadata/offsets for consecutive small uncompressed frames copied under one pool lock.
                    let mut ready: Vec<ReadyFrame> = Vec::new();
                    // Copy of the topic table, taken again after a subscribe or an unsubscribe.
                    let mut topic_cache = TopicCache::new(&shared_recv.listener_topic);
                    // Copy of the peer slot list, taken again only when `PeerSlots::gen` changes.
                    let mut peer_cache = shared_recv.peers.snapshot_with_gen();
                    while !shared_recv.is_close.load(Ordering::Acquire) {
                        let wake = &shared_recv.receive_thread_cvar;
                        // Frames waiting: the pass starts at once, without the lock of the wake-up.
                        let mut has_new_mess = shared_recv.peers.has_pending();
                        let mut idle_timed_out = false;
                        if !has_new_mess {
                            let mut _started = wake.lock.lock().unwrap_or_else(|e| e.into_inner());
                            wake.sleeping.store(true, Ordering::SeqCst);
                            // A flush ends with its queue and `peers.queued()` (`SeqCst`) before
                            // checking `sleeping` (`SeqCst`): either this load sees the pending
                            // frame or the flush sees `sleeping == true` and notifies.
                            has_new_mess = shared_recv.peers.has_pending_seq_cst();
                            if !has_new_mess {
                                *_started = false;
                                let (guard, wait_res) = wake
                                    .cvar
                                    .wait_timeout(
                                        _started,
                                        Duration::from_millis(
                                            settings::LISTENER_THREAD_WAIT_TIMEOUT_MS,
                                        ),
                                    )
                                    .unwrap_or_else(|e| e.into_inner());
                                _started = guard;
                                has_new_mess = *_started || shared_recv.peers.has_pending();
                                idle_timed_out = !has_new_mess && wait_res.timed_out();
                            }
                            wake.sleeping.store(false, Ordering::SeqCst);
                        }
                        if has_new_mess && !shared_recv.is_close.load(Ordering::Acquire) {
                            if test_take_panic_listener_recv(&shared_recv) {
                                panic!("injected listener recv panic");
                            }
                            if topic_cache.is_stale(&shared_recv.listener_topic) {
                                topic_cache = TopicCache::new(&shared_recv.listener_topic);
                            }
                            do_receive_cb_batched(
                                &shared_recv.peers,
                                &mut peer_cache,
                                &shared_recv.listener_topic,
                                &mut topic_cache,
                                &shared_recv.internal_topic_key,
                                &shared_recv.is_close,
                                Some(&db_),
                                Some(&status_emitter_recv),
                                receive_cb,
                                &mut buff_data,
                                &mut decomp_scratch,
                                &udata,
                                internal_handler.as_ref().map(|(cb, u)| (*cb, u.0)),
                                &mut batch,
                                &mut ready,
                            );
                        } else if idle_timed_out && !shared_recv.is_close.load(Ordering::Acquire) {
                            // Release only after a full idle wait timeout: on a steady stream of
                            // messages > 1 MiB, shrinking after every caught-up pass would reallocate
                            // and fault pages on every frame (and force decompress_into to double from
                            // 1 MiB each time). Symmetric with WriteBuffer::shrink / shrink_idle.
                            release_large_buffers(
                                &mut [&mut buff_data, &mut decomp_scratch],
                                settings::LISTENER_DECODE_BUFFER_KEEP,
                            );
                            release_large_buffers(
                                &mut [&mut batch],
                                settings::LISTENER_RECEIVE_FLUSH_BATCH,
                            );
                            release_large_buffers(
                                &mut [&mut ready],
                                settings::LISTENER_RECEIVE_FLUSH_BATCH,
                            );
                        }
                        let ctime = common::current_time_ms();
                        if !shared_recv.is_close.load(Ordering::Acquire)
                            && timeout_update_last_mess_number(ctime, &mut prev_time[0])
                        {
                            update_last_mess_number(
                                &shared_recv.peers,
                                &mut peer_cache,
                                &db_,
                                &status_emitter_recv,
                                &shared_recv.is_close,
                            );
                        }
                    }
                    // Persist acks for batches already delivered to `receive_cb`; unread frames
                    // stay unacked and are resent on reconnect for at-least-once deliveries.
                    // `is_close` is true here, so store errors won't invoke a possibly-freed status callback.
                    update_last_mess_number(
                        &shared_recv.peers,
                        &mut peer_cache,
                        &db_,
                        &status_emitter_recv,
                        &shared_recv.is_close,
                    );
                }))
            {
                is_alive_recv.store(false, Ordering::Release);
                let msg = format!(
                    "listener receive thread panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
                if !shared_on_panic.is_close.load(Ordering::Acquire) {
                    status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                }
            }
            if !shared_on_panic.is_close.load(Ordering::Acquire) {
                is_alive_recv.store(false, Ordering::Release);
            }
        });
        Ok(Self {
            stream_thread: Some(stream_thread),
            receive_thread: Some(receive_thread),
            shared,
            is_alive,
            waker,
        })
    }
    pub fn is_alive(&self) -> bool {
        self.is_alive.load(Ordering::Acquire)
    }
    pub fn alive_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.is_alive)
    }
    pub fn worker_thread_ids(&self) -> Vec<std::thread::ThreadId> {
        let mut ids = Vec::with_capacity(2);
        if let Some(ref h) = self.stream_thread {
            ids.push(h.thread().id());
        }
        if let Some(ref h) = self.receive_thread {
            ids.push(h.thread().id());
        }
        ids
    }
    pub fn subscribe(&mut self, topic: &str, topic_key: i32) {
        self.shared.listener_topic.insert(topic_key, topic);
        if topic == INTERNAL_CHANNEL_TOPIC {
            self.shared
                .internal_topic_key
                .store(topic_key, Ordering::Relaxed);
        }
    }
    pub fn unsubscribe(&mut self, topic_key: i32) {
        if self.shared.internal_topic_key.load(Ordering::Relaxed) == topic_key {
            self.shared.internal_topic_key.store(-1, Ordering::Relaxed);
        }
        self.shared.listener_topic.remove(topic_key);
    }
}

// Thread-local on purpose: `Listener::new` runs on the thread that calls `run`, so the flag
// cannot reach a `run` of another test, with or without the run test lock.
#[cfg(test)]
thread_local! {
    static FORCE_LISTENER_NEW_ERR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
#[cfg(test)]
type ListenerInjectSet = std::sync::OnceLock<Mutex<std::collections::HashSet<String>>>;

#[cfg(test)]
static INJECT_LISTENER_STREAM_PANIC: ListenerInjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static INJECT_LISTENER_RECV_PANIC: ListenerInjectSet = std::sync::OnceLock::new();
#[cfg(test)]
static INJECT_LISTENER_POLL_ERR: ListenerInjectSet = std::sync::OnceLock::new();

#[cfg(test)]
fn test_take_listener_injected(set: &ListenerInjectSet, name: &str) -> bool {
    set.get()
        .map(|m| m.lock().unwrap_or_else(|e| e.into_inner()).remove(name))
        .unwrap_or(false)
}

#[cfg(test)]
fn test_take_panic_listener_stream(shared: &ListenerShared) -> bool {
    test_take_listener_injected(&INJECT_LISTENER_STREAM_PANIC, &shared.test_name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_listener_stream(_shared: &ListenerShared) -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_listener_recv(shared: &ListenerShared) -> bool {
    test_take_listener_injected(&INJECT_LISTENER_RECV_PANIC, &shared.test_name)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_listener_recv(_shared: &ListenerShared) -> bool {
    false
}

#[cfg(test)]
fn test_take_err_listener_poll(shared: &ListenerShared) -> bool {
    test_take_listener_injected(&INJECT_LISTENER_POLL_ERR, &shared.test_name)
}
#[cfg(not(test))]
#[inline]
fn test_take_err_listener_poll(_shared: &ListenerShared) -> bool {
    false
}

#[cfg(test)]
fn test_force_listener_new_error_load() -> bool {
    FORCE_LISTENER_NEW_ERR.with(|flag| flag.get())
}

impl Drop for Listener {
    fn drop(&mut self) {
        // Stop socket reads first so no new frames arrive after receive_thread exits.
        self.shared.is_stream_close.store(true, Ordering::Release);
        if let Err(err) = self.waker.wake() {
            print_error!(&format!("unable to wake stream thread: {}", err));
        }
        if let Some(handle) = self.stream_thread.take() {
            // Skip self-join if dropped from within the thread itself.
            if handle.thread().id() != thread::current().id() {
                if let Err(err) = handle.join() {
                    print_error!(&format!("stream_thread.join, {:?}", err));
                }
            }
        }
        self.shared.is_close.store(true, Ordering::Release);
        receive_thread_notify(&self.shared.receive_thread_cvar);
        if let Some(handle) = self.receive_thread.take() {
            // Skip self-join if stopped/dropped from inside `receive_cb`.
            if handle.thread().id() != thread::current().id() {
                if let Err(err) = handle.join() {
                    print_error!(&format!("receive_thread.join, {:?}", err));
                }
            }
        }
    }
}

fn flush_received_messages(
    slot: &PeerSlot,
    mess_buff: &mut Vec<QueuedFrame>,
    receive_thread_cvar: &ReceiveWake,
    peers: &PeerSlots,
) {
    if mess_buff.is_empty() {
        return;
    }
    let became_non_empty = {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        // Counted with the queue, under its lock: a second flush into a queue not taken yet
        // adds nothing, and the receive thread takes the queue and uncounts it as one.
        if state.messages.is_empty() {
            slot.has_messages.store(true, Ordering::Release);
            peers.queued();
            // An empty queue takes the frames with the buffer they are in: its allocation
            // goes to the receive thread with them and comes back with the next pass, instead
            // of being copied into flush by flush.
            std::mem::swap(&mut state.messages, mess_buff);
            true
        } else {
            state.messages.append(mess_buff);
            false
        }
    };
    // The queue is let go first: the lock of the wake-up is not held over a slot's.
    // Only the empty->non-empty transition called `peers.queued()` and needs to wake a
    // sleeping `receive_thread`; if it is awake, `sleeping` is false and the lock is skipped.
    if became_non_empty {
        receive_thread_cvar.wake_if_sleeping();
    }
}

/// The receive thread's buffers after an idle timeout, emptied first: each one is filled from
/// an empty one, so what it still holds is the last message, and [`Vec::shrink_to`] alone would
/// keep it.
fn release_large_buffers<T>(bufs: &mut [&mut Vec<T>], keep: usize) {
    for buf in bufs.iter_mut() {
        let buf: &mut Vec<T> = buf;
        if buf.capacity() > keep {
            buf.clear();
            buf.shrink_to(keep);
        }
    }
}

fn receive_thread_notify(receive_thread_cvar: &ReceiveWake) {
    receive_thread_cvar.notify();
}

#[cfg(test)]
mod tests;
// Test hooks for other modules' tests; without the `sqlite` feature some stay unused.
#[cfg(test)]
#[cfg_attr(not(feature = "sqlite"), allow(unused_imports))]
pub(crate) use tests::{
    test_force_listener_new_error, test_inject_listener_poll_err, test_inject_listener_recv_panic,
    test_inject_listener_stream_panic,
};
