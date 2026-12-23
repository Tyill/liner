use crate::bytestream::{FeedOutcome, FrameReadState};
use crate::hello::{self, Hello, HelloAck, HelloResult};
use crate::message::{FrameDropReason, Message};
use crate::mempool::Mempool;
use crate::store::Store;
use crate::settings::{self, INTERNAL_CHANNEL_TOPIC};
use crate::common;
use crate::{UCbackIntern, UData};
use crate::{print_error, print_debug};
use crate::status::{StatusEmitter, StatusMsg, LNR_LISTENER_STORE_ERROR};

use std::collections::HashMap;
use std::io::{Read, Write};
use std::thread::JoinHandle;
use std::thread;
use std::time::Duration;
use std::sync::{ Arc, Mutex, Condvar};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::io;
use std::ffi::CString;

use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token, Waker};

/// State of one logical sender (`connection_key`), shared between `stream_thread`
/// and `receive_thread`. Created once on first frame and kept across reconnects.
struct PeerSlot {
    connection_key: i32,
    mempool: Arc<Mutex<Mempool>>,
    state: Mutex<PeerState>,
}

enum QueuedFrame {
    Message(Message),
    DroppedOversized { number_mess: u64 },
}

struct PeerState {
    sender_topic: Arc<CString>,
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
    fn new(connection_key: i32) -> Arc<Self> {
        Arc::new(Self {
            connection_key,
            mempool: Arc::new(Mutex::new(Mempool::new())),
            state: Mutex::new(PeerState {
                sender_topic: topic_cstring(""),
                messages: Vec::new(),
                last_mess_num: 0,
                last_mess_num_saved: 0,
                epoch: 0,
                store_reset: false,
            }),
        })
    }
}

type PeerList = Arc<Mutex<Vec<Arc<PeerSlot>>>>;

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
        buf: [u8; hello::HELLO_FRAME_LEN],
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

/// Open TCPs by poll token (`0..WAKER`).
#[derive(Default)]
struct Conns {
    map: HashMap<Token, Conn>,
    seq: usize,
    awaiting_count: usize,
    /// Connections in `Conn::WritingAck`.
    writing_acks: usize,
}

struct SlotEntry {
    slot: Arc<PeerSlot>,
    /// Replay filter for this peer: the highest number accepted from any of its TCPs,
    /// so a resend on a new TCP is not delivered twice while the stored ack lags.
    /// Lowered only by a store reset.
    cursor: u64,
}

/// Stream-thread side of the peer slots, keyed by `connection_key`.
/// Entries are sticky across TCP close so reconnect reuses the same `PeerSlot`
/// (mempool, ack state, replay cursor).
#[derive(Default)]
struct Slots {
    entries: HashMap<i32, SlotEntry>,
}

/// Shared state the stream thread delivers into.
struct ReadCtx {
    peers: PeerList,
    db: Arc<Mutex<dyn Store>>,
    receive_thread_cvar: Arc<(Mutex<bool>, Condvar)>,
    internal_topic_key: Arc<AtomicI32>,
    /// Topics this listener accepts, with their keys: sent back in every hello-ack.
    listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>>,
    status_emitter: StatusEmitter,
}

/// Each `connection_key` owns one `PeerSlot` for the life of the listener.
/// The sender connects from an ephemeral port, so a reconnect is recognised by the
/// `connection_key` the store binds to its hello frame (see [`Conns::on_ready`]), not by `SocketAddr`.
pub struct Listener{
    stream_thread: Option<JoinHandle<()>>,
    receive_thread: Option<JoinHandle<()>>,
    receive_thread_cvar: Arc<(Mutex<bool>, Condvar)>,
    listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>>,
    internal_topic_key: Arc<AtomicI32>,
    is_close: Arc<AtomicBool>,
    is_stream_close: Arc<AtomicBool>,
    is_alive: Arc<AtomicBool>,
    waker: Arc<Waker>,
}

fn topic_cstring(topic: &str) -> Arc<CString> {
    Arc::new(CString::new(topic.as_bytes()).unwrap_or_else(|_| CString::new("").unwrap()))
}

impl Listener {
    pub fn new(mut listener: TcpListener,
               db: Arc<Mutex<dyn Store>>, source_topic: &str, subscriptions: &HashMap<i32, String>, receive_cb: UCbackIntern, udata: UData,
               status_emitter: StatusEmitter)->Result<Listener, String>{
        #[cfg(test)]
        if test_force_listener_new_error_load() {
            return Err("test inject: listener new failed".to_string());
        }
        let mut poll = Poll::new().map_err(|e| format!("couldn't create poll queue: {}", e))?;
        let peers: PeerList = Arc::new(Mutex::new(Vec::new()));
        let peers_recv = peers.clone();
        db.lock().unwrap_or_else(|e| e.into_inner()).set_source_topic(source_topic);
        let db_ = db.clone();
        let status_emitter_stream = status_emitter.clone();
        let status_emitter_recv = status_emitter;
      
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> = Arc::new(Mutex::new(HashMap::new()));
        let internal_topic_key = Arc::new(AtomicI32::new(-1));
        let topic_key = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_topic_key(source_topic)
            .map_err(|e| format!("couldn't db.get_topic_key: {}", e))?;
        {
            let mut lr = listener_topic.lock().unwrap_or_else(|e| e.into_inner());
            lr.insert(topic_key, topic_cstring(source_topic));
            if source_topic == INTERNAL_CHANNEL_TOPIC {
                internal_topic_key.store(topic_key, Ordering::Relaxed);
            }
            for s in subscriptions.iter(){
                lr.insert(*s.0, topic_cstring(s.1));
                if s.1.as_str() == INTERNAL_CHANNEL_TOPIC {
                    internal_topic_key.store(*s.0, Ordering::Relaxed);
                }
            }
        }

        let receive_thread_cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        let receive_thread_cvar_ = receive_thread_cvar.clone();

        poll.registry()
            .register(&mut listener, SERVER, Interest::READABLE)
            .map_err(|e| format!("couldn't register listener: {}", e))?;
        let waker = Arc::new(
            Waker::new(poll.registry(), WAKER).map_err(|e| format!("couldn't create Waker: {}", e))?,
        );
        let internal_topic_key_stream = internal_topic_key.clone();
        let listener_topic_for_stream = listener_topic.clone();
        let internal_topic_key_recv = internal_topic_key.clone();
        let is_close = Arc::new(AtomicBool::new(false));
        let is_stream_close = Arc::new(AtomicBool::new(false));
        let is_stream_close_loop = is_stream_close.clone();
        let is_close_stream = is_close.clone();
        let is_alive = Arc::new(AtomicBool::new(true));
        let is_alive_stream = is_alive.clone();
        let stream_thread = thread::spawn(move|| {
            let status_on_panic = status_emitter_stream.clone();
            let is_close_on_panic = is_close_stream.clone();
            let stream_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let ctx = ReadCtx {
                    peers,
                    db,
                    receive_thread_cvar: receive_thread_cvar_,
                    internal_topic_key: internal_topic_key_stream,
                    listener_topic: listener_topic_for_stream,
                    status_emitter: status_emitter_stream,
                };
                let mut conns = Conns::default();
                let mut slots = Slots::default();
                let mut events = Events::with_capacity(settings::EPOLL_LISTEN_EVENTS_COUNT);
                let mut poll_err_msg: Option<String> = None;
                loop{ 
                    let poll_res = if test_take_err_listener_poll() {
                        Err(std::io::Error::other("injected poll.poll error"))
                    } else {
                        poll.poll(&mut events, conns.next_handshake_timeout())
                    };
                    if let Err(err) = poll_res{
                        if err.kind() != std::io::ErrorKind::Interrupted{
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
                                if test_take_panic_listener_stream() {
                                    panic!("injected listener stream panic");
                                }
                                conns.accept(&poll, &listener);
                            }
                            WAKER => {
                                if is_stream_close_loop.load(Ordering::Acquire) {
                                    should_exit = true;
                                    break;
                                }
                            }
                            token => {
                                if test_take_panic_listener_stream() {
                                    panic!("injected listener stream panic");
                                }
                                conns.on_ready(&poll, token, ev.is_read_closed(), &ctx, &mut slots);
                            }
                        }
                    }
                    if should_exit || is_stream_close_loop.load(Ordering::Acquire) {
                        break;
                    }
                    conns.evict_expired_handshakes(&poll);
                }
                poll_err_msg
            }));
            match stream_res {
                Ok(Some(msg)) => {
                    is_alive_stream.store(false, Ordering::Release);
                    if !is_close_on_panic.load(Ordering::Acquire) {
                        status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                    }
                }
                Ok(None) => {
                    if !is_close_on_panic.load(Ordering::Acquire) {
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
                    if !is_close_on_panic.load(Ordering::Acquire) {
                        status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                    }
                }
            }
        });

        let receive_thread_cvar_ = receive_thread_cvar.clone();
        let is_close_ = is_close.clone();
        let is_alive_recv = is_alive.clone();
        let listener_topic_ = listener_topic.clone();
        let receive_thread = thread::spawn(move|| {
            let status_on_panic = status_emitter_recv.clone();
            let is_close_on_panic = is_close_.clone();
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let mut prev_time: [u64; 1] = [common::current_time_ms(); 1];
                let mut buff_data: Vec<u8> = vec![0; 4086];
                let mut decomp_scratch: Vec<u8> = Vec::new();
                while !is_close_.load(Ordering::Acquire){
                    let (lock, cvar) = &*receive_thread_cvar_;
                    let mut has_new_mess;
                    {
                        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
                        has_new_mess = has_pending_messages(&peers_recv);
                        if !has_new_mess{
                            *_started = false;
                            _started = cvar
                                .wait_timeout(
                                    _started,
                                    Duration::from_millis(settings::LISTENER_THREAD_WAIT_TIMEOUT_MS),
                                )
                                .unwrap_or_else(|e| e.into_inner())
                                .0;
                            has_new_mess = *_started || has_pending_messages(&peers_recv);
                        }
                    }
                    if has_new_mess && !is_close_.load(Ordering::Acquire){
                        if test_take_panic_listener_recv() {
                            panic!("injected listener recv panic");
                        }
                        do_receive_cb(&peers_recv, &listener_topic_, &internal_topic_key_recv, &is_close_, Some(&db_), Some(&status_emitter_recv), receive_cb, &mut buff_data, &mut decomp_scratch, &udata);
                    } 
                    let ctime = common::current_time_ms();
                    if !is_close_.load(Ordering::Acquire) && timeout_update_last_mess_number(ctime, &mut prev_time[0]){                    
                        update_last_mess_number(&peers_recv, &db_, &status_emitter_recv, &is_close_);
                    }
                }
                // Persist acks for batches already delivered to `receive_cb`; unread frames
                // stay unacked and are resent on reconnect for at-least-once deliveries.
                // `is_close_` is true here, so store errors won't invoke a possibly-freed status callback.
                update_last_mess_number(&peers_recv, &db_, &status_emitter_recv, &is_close_);
            })) {
                is_alive_recv.store(false, Ordering::Release);
                let msg = format!(
                    "listener receive thread panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
                if !is_close_on_panic.load(Ordering::Acquire) {
                    status_on_panic.emit(LNR_LISTENER_STORE_ERROR, "", "", &msg);
                }
            }
            if !is_close_on_panic.load(Ordering::Acquire) {
                is_alive_recv.store(false, Ordering::Release);
            }
        });        
        Ok(Self{            
            stream_thread: Some(stream_thread),
            receive_thread: Some(receive_thread),
            receive_thread_cvar,
            listener_topic,
            internal_topic_key,
            is_close,
            is_stream_close,
            is_alive,
            waker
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
    pub fn subscribe(&mut self, topic: &str, topic_key: i32){
        self.listener_topic.lock().unwrap_or_else(|e| e.into_inner()).insert(topic_key, topic_cstring(topic));
        if topic == INTERNAL_CHANNEL_TOPIC {
            self.internal_topic_key.store(topic_key, Ordering::Relaxed);
        }
    }   
    pub fn unsubscribe(&mut self, topic_key: i32){
        if self.internal_topic_key.load(Ordering::Relaxed) == topic_key {
            self.internal_topic_key.store(-1, Ordering::Relaxed);
        }
        self.listener_topic.lock().unwrap_or_else(|e| e.into_inner()).remove(&topic_key);
    }
}

// Thread-local on purpose: `Listener::new` runs on the thread that calls `run`, so the flag
// cannot reach a `run` of another test, with or without the run test lock.
#[cfg(test)]
thread_local! {
    static FORCE_LISTENER_NEW_ERR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
#[cfg(test)]
static INJECT_LISTENER_STREAM_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_LISTENER_RECV_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_LISTENER_POLL_ERR: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
fn test_take_panic_listener_stream() -> bool {
    INJECT_LISTENER_STREAM_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_listener_stream() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_listener_recv() -> bool {
    INJECT_LISTENER_RECV_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_listener_recv() -> bool {
    false
}

#[cfg(test)]
fn test_take_err_listener_poll() -> bool {
    INJECT_LISTENER_POLL_ERR.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_err_listener_poll() -> bool {
    false
}

#[cfg(test)]
pub(crate) struct ListenerPanicInjectGuard(&'static AtomicBool);

#[cfg(test)]
impl Drop for ListenerPanicInjectGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
pub(crate) fn test_inject_listener_stream_panic() -> ListenerPanicInjectGuard {
    INJECT_LISTENER_STREAM_PANIC.store(true, Ordering::Release);
    ListenerPanicInjectGuard(&INJECT_LISTENER_STREAM_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_listener_recv_panic() -> ListenerPanicInjectGuard {
    INJECT_LISTENER_RECV_PANIC.store(true, Ordering::Release);
    ListenerPanicInjectGuard(&INJECT_LISTENER_RECV_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_listener_poll_err() -> ListenerPanicInjectGuard {
    INJECT_LISTENER_POLL_ERR.store(true, Ordering::Release);
    ListenerPanicInjectGuard(&INJECT_LISTENER_POLL_ERR)
}

#[cfg(test)]
fn test_force_listener_new_error_load() -> bool {
    FORCE_LISTENER_NEW_ERR.with(|flag| flag.get())
}

/// Clears the inject flag on drop.
#[cfg(test)]
pub struct ForceListenerNewErrorGuard;

#[cfg(test)]
impl Drop for ForceListenerNewErrorGuard {
    fn drop(&mut self) {
        FORCE_LISTENER_NEW_ERR.with(|flag| flag.set(false));
    }
}

/// Test-only: force [`Listener::new`] to return `Err` until the guard is dropped.
#[cfg(test)]
pub fn test_force_listener_new_error() -> ForceListenerNewErrorGuard {
    FORCE_LISTENER_NEW_ERR.with(|flag| flag.set(true));
    ForceListenerNewErrorGuard
}

fn has_pending_messages(peers: &PeerList) -> bool {
    let list = peers.lock().unwrap_or_else(|e| e.into_inner());
    list.iter()
        .any(|slot| !slot.state.lock().unwrap_or_else(|e| e.into_inner()).messages.is_empty())
}

#[inline]
fn is_internal_message(mess: &Message, internal_topic_key: &Arc<AtomicI32>) -> bool {
    let ik = internal_topic_key.load(Ordering::Relaxed);
    ik >= 0 && mess.listener_topic_key == ik
}

/// Best-effort internal events do not advance the peer's ack cursor, whereas
/// durable internal events (`at_least_once_delivery() == true`, e.g.
/// `subscribed`/`unsubscribed`) must advance it so the sender can ack and
/// evict them from `unacked` / persistent store.
#[inline]
fn advances_ack_cursor(mess: &Message, internal_topic_key: &Arc<AtomicI32>) -> bool {
    !is_internal_message(mess, internal_topic_key) || mess.at_least_once_delivery()
}

#[allow(clippy::too_many_arguments)]
fn do_receive_cb(peers: &PeerList,
                 listener_topic: &Arc<Mutex<HashMap<i32, Arc<CString>>>>,
                 internal_topic_key: &Arc<AtomicI32>,
                 is_close: &Arc<AtomicBool>,
                 db: Option<&Arc<Mutex<dyn Store>>>,
                 status_emitter: Option<&StatusEmitter>,
                 receive_cb: UCbackIntern,
                 buff_data: &mut Vec<u8>,
                 decomp_scratch: &mut Vec<u8>,
                 udata: &UData){
    if is_close.load(Ordering::Acquire) {
        return;
    }
    let snapshot: Vec<Arc<PeerSlot>> = peers.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut topic_cstr_cache: HashMap<i32, Arc<CString>> = HashMap::new();
    for slot in snapshot {
        if is_close.load(Ordering::Acquire) {
            break;
        }
        let (mess, epoch, topic_from) = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.messages.is_empty() {
                continue;
            }
            (
                std::mem::take(&mut state.messages),
                state.epoch,
                state.sender_topic.clone(),
            )
        };
        let mut last_mess_num = 0;
        for frame in mess {
            // Stop delivering remaining frames if a prior callback stopped or dropped
            // the listener/client, while still freeing their mempool allocations.
            if is_close.load(Ordering::Acquire) {
                if let QueuedFrame::Message(m) = frame {
                    m.free(&slot.mempool);
                }
                continue;
            }
            match frame {
                QueuedFrame::Message(m) => {
                    let should_advance = advances_ack_cursor(&m, internal_topic_key);
                    let m_num = m.number_mess;
                    // Important: don't hold the `listener_topic` lock while calling `receive_cb`:
                    // callback can be slow, and we don't want to block subscribe/unsubscribe.
                    if !topic_cstr_cache.contains_key(&m.listener_topic_key) {
                        let topic = listener_topic
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get(&m.listener_topic_key)
                            .cloned();
                        if let Some(topic) = topic {
                            topic_cstr_cache.insert(m.listener_topic_key, topic);
                        }
                    }
                    if let Some(topic_to) = topic_cstr_cache.get(&m.listener_topic_key) {
                        let decoded = m.get_data_result(&slot.mempool, buff_data, decomp_scratch);
                        m.free(&slot.mempool);
                        match decoded {
                            Ok(mlen) => {
                                receive_cb(
                                    topic_to.as_c_str().as_ptr(),
                                    topic_from.as_c_str().as_ptr(),
                                    buff_data[..mlen].as_ptr(),
                                    mlen,
                                    udata.0,
                                );
                            }
                            Err(reason) => {
                                print_error!(&format!(
                                    "listener dropped frame #{} (connection_key {}): {}",
                                    m_num,
                                    slot.connection_key,
                                    reason.as_str()
                                ));
                                if let Some(emitter) = status_emitter {
                                    if emitter.is_enabled() && !is_close.load(Ordering::Acquire) {
                                        let num_s = m_num.to_string();
                                        let ck_s = slot.connection_key.to_string();
                                        let topic_s = topic_to.to_string_lossy();
                                        let peer_s = topic_from.to_string_lossy();
                                        emitter.emit_msg(
                                            LNR_LISTENER_STORE_ERROR,
                                            &topic_s,
                                            &peer_s,
                                            StatusMsg::ListenerFrameDropped,
                                            &[&num_s, &ck_s, reason.as_str()],
                                        );
                                    }
                                }
                            }
                        }
                    } else {
                        // Kept in memory by a subscriber that is gone: reported, the ack cursor
                        // still moves past it.
                        print_error!(&format!(
                            "frame #{} (connection_key {}) dropped: topic_key {} is not subscribed",
                            m_num,
                            slot.connection_key,
                            m.listener_topic_key
                        ));
                        // Important: always free the message, even if it won't be delivered.
                        m.free(&slot.mempool);
                    }
                    if should_advance && m_num > last_mess_num {
                        last_mess_num = m_num;
                    }
                }
                QueuedFrame::DroppedOversized { number_mess } => {
                    if number_mess > last_mess_num {
                        last_mess_num = number_mess;
                    }
                    drop_oversized_frame(
                        &slot,
                        epoch,
                        last_mess_num,
                        number_mess,
                        db,
                        status_emitter,
                        is_close,
                    );
                }
            }
        }
        // `topic_from` must live until after `for frame in mess` (as_ptr in receive_cb).
        drop(topic_from);
        {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.epoch == epoch && state.last_mess_num < last_mess_num {
                state.last_mess_num = last_mess_num;
            }
        }
    }
}

/// Advance the peer slot's ack cursor past an oversized wire frame and persist it
/// to the store so the sender stops replaying the undeliverable at-least-once frame after
/// reconnect, while logging and reporting the drop via `status_cb`.
/// Runs on `receive_thread` in frame order so earlier frames are delivered before ack moves.
fn drop_oversized_frame(
    slot: &PeerSlot,
    epoch: u64,
    ack_num: u64,
    number_mess: u64,
    db: Option<&Arc<Mutex<dyn Store>>>,
    status_emitter: Option<&StatusEmitter>,
    is_close: &Arc<AtomicBool>,
) {
    let ck = slot.connection_key;
    print_error!(&format!(
        "listener dropped oversized wire frame #{} (connection_key {}): {}",
        number_mess,
        ck,
        FrameDropReason::TooLarge.as_str()
    ));
    // Lock order: db, then slot.state (matches start_session / update_last_mess_number).
    let (sender_topic, write_err) = if let Some(db) = db {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        let (should_write, saved, target, topic) = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            let topic = state.sender_topic.to_string_lossy().into_owned();
            if state.epoch != epoch {
                (false, 0, 0, topic)
            } else {
                if state.last_mess_num < ack_num {
                    state.last_mess_num = ack_num;
                }
                let do_write = ck >= 0
                    && !state.store_reset
                    && state.last_mess_num_saved < state.last_mess_num;
                (do_write, state.last_mess_num_saved, state.last_mess_num, topic)
            }
        };
        let err = if should_write {
            match db.set_last_mess_number_from_listener(ck, saved, target) {
                Ok(true) => {
                    let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.epoch == epoch && state.last_mess_num_saved < target {
                        state.last_mess_num_saved = target;
                    }
                    None
                }
                Ok(false) => {
                    let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.epoch == epoch {
                        state.store_reset = true;
                    }
                    None
                }
                Err(e) => Some(e.to_string()),
            }
        } else {
            None
        };
        (topic, err)
    } else {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.epoch == epoch && state.last_mess_num < ack_num {
            state.last_mess_num = ack_num;
        }
        (state.sender_topic.to_string_lossy().into_owned(), None)
    };
    if let Some(err) = write_err {
        print_error!(&format!("couldn't db.set_last_mess_number: {}", err));
    }
    if let Some(emitter) = status_emitter {
        if emitter.is_enabled() && !is_close.load(Ordering::Acquire) {
            let num_s = number_mess.to_string();
            let ck_s = ck.to_string();
            emitter.emit_msg(
                LNR_LISTENER_STORE_ERROR,
                "",
                &sender_topic,
                StatusMsg::ListenerFrameDropped,
                &[&num_s, &ck_s, FrameDropReason::TooLarge.as_str()],
            );
        }
    }
}

/// Result of reading on an unbound TCP.
enum HelloRead {
    /// Hello frame not complete yet.
    Wait,
    /// The whole hello frame is in.
    Done,
    /// EOF, error or a frame that is not a hello.
    Drop,
}

/// Read the hello frame: a fixed [`hello::HELLO_FRAME_LEN`] bytes that open every connection.
/// Nothing past the frame is consumed. The frame size is checked as soon as its 4-byte length
/// prefix is in, so a connection that is not a liner sender (e.g. an HTTP probe) is dropped
/// without waiting for the rest.
/// `read_closed` comes from the poll event: a peer that closes after a partial frame
/// is never readable again.
fn read_hello(
    tcp: &mut TcpStream,
    buf: &mut [u8; hello::HELLO_FRAME_LEN],
    filled: &mut usize,
    read_closed: bool,
) -> HelloRead {
    while *filled < buf.len() {
        match tcp.read(&mut buf[*filled..]) {
            Ok(0) => return HelloRead::Drop,
            Ok(n) => {
                *filled += n;
                if *filled >= 4 && hello::body_len_prefix(buf) != hello::HELLO_BODY_LEN {
                    print_error!("hello frame: unexpected frame length");
                    return HelloRead::Drop;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                return if read_closed { HelloRead::Drop } else { HelloRead::Wait };
            }
            Err(err) => {
                print_error!(&format!("hello read: {}", err));
                return HelloRead::Drop;
            }
        }
    }
    HelloRead::Done
}

/// Answer for an accepted hello: the sender's `connection_key`, this listener's name and
/// published address, and the topic table its data frames must use. The internal channel goes
/// first, then the topics by key: the order is the same for every connection, and the table is
/// cut at its end ([`hello::HELLO_ACK_TOPICS_MAX`]), never at its start.
fn hello_ack(key: i32, ctx: &ReadCtx) -> HelloAck {
    let (name, addr) = {
        let db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
        (db.unique_name().to_string(), db.source_localhost().to_string())
    };
    let mut ack = HelloAck::ok(key, &name, &addr)
        .unwrap_or_else(|_| HelloAck::new(HelloResult::Rejected));
    let internal = ctx.internal_topic_key.load(Ordering::Relaxed);
    let mut topics: Vec<(i32, Arc<CString>)> = ctx
        .listener_topic
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(topic_key, topic)| (*topic_key, topic.clone()))
        .collect();
    topics.sort_by_key(|(topic_key, _)| (*topic_key != internal, *topic_key));
    for (topic_key, topic) in topics {
        ack.push_topic(topic_key, topic.to_str().unwrap_or(""));
    }
    ack
}

/// Write `wire[sent..]` to the non-blocking `tcp` (mio leaves it so): a hello-ack, or a pong
/// written whole in one call.
/// `Ok(true)`: the whole frame is out. `Ok(false)`: the socket is full, the rest goes out on
/// writability ([`Conn::WritingAck`]). `Err(())`: the peer is gone.
fn push_hello_ack(tcp: &mut TcpStream, wire: &[u8], sent: &mut usize) -> Result<bool, ()> {
    while *sent < wire.len() {
        match tcp.write(&wire[*sent..]) {
            Ok(0) => return Err(()),
            Ok(n) => *sent += n,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return Err(()),
        }
    }
    Ok(true)
}

/// Hello-ack deadline of a connection answered now.
fn hello_ack_deadline() -> std::time::Instant {
    std::time::Instant::now() + Duration::from_millis(settings::HELLO_ACK_WRITE_TIMEOUT_MS)
}

impl Conns {
    fn accept(&mut self, poll: &Poll, listener: &TcpListener) {
        loop {
            match listener.accept() {
                Ok((mut tcp, _addr)) => {
                    let _ = tcp.set_nodelay(true);
                    // Skip tokens still held by live TCPs once `seq` wraps.
                    let mut token = Token(self.seq % WAKER.0);
                    self.seq = self.seq.wrapping_add(1);
                    while self.map.contains_key(&token) {
                        token = Token(self.seq % WAKER.0);
                        self.seq = self.seq.wrapping_add(1);
                    }
                    if let Ok(()) = poll.registry().register(&mut tcp, token, Interest::READABLE){
                        const MAX_AWAITING_HANDSHAKES: usize = 256;
                        if self.awaiting_count >= MAX_AWAITING_HANDSHAKES {
                            let mut oldest: Option<(Token, std::time::Instant)> = None;
                            for (tok, c) in &self.map {
                                if let Conn::AwaitingHello { accepted_at, .. } = c {
                                    if oldest.is_none_or(|(_, t)| *accepted_at < t) {
                                        oldest = Some((*tok, *accepted_at));
                                    }
                                }
                            }
                            if let Some((evict_tok, _)) = oldest {
                                if let Some(Conn::AwaitingHello { mut tcp, .. }) = self.map.remove(&evict_tok) {
                                    let _ = poll.registry().deregister(&mut tcp);
                                    self.awaiting_count -= 1;
                                }
                            }
                        }
                        self.map.insert(
                            token,
                            Conn::AwaitingHello {
                                tcp,
                                accepted_at: std::time::Instant::now(),
                                buf: [0; hello::HELLO_FRAME_LEN],
                                filled: 0,
                            },
                        );
                        self.awaiting_count += 1;
                    }else{
                        print_error!(format!("couldn't poll.registry() stream"));
                    }
                }
                Err(err) => {
                    if err.kind() != io::ErrorKind::WouldBlock && err.kind() != std::io::ErrorKind::Interrupted {
                        print_error!(&format!("couldn't listener accept: {}", err));
                    }
                    if err.kind() != std::io::ErrorKind::Interrupted{
                        break;
                    }
                }
            }
        }
    }

    /// A TCP with its hello-ack not out yet: write what the peer's socket takes. Bound to its
    /// slot once the whole ack is out; closed when the peer is gone or its deadline passed.
    fn continue_hello_ack(&mut self, poll: &Poll, token: Token, conn: Conn) {
        let Conn::WritingAck { mut tcp, slot, wire, mut sent, deadline } = conn else {
            unreachable!();
        };
        let expired = std::time::Instant::now() >= deadline;
        let written = if expired { Err(()) } else { push_hello_ack(&mut tcp, &wire, &mut sent) };
        match written {
            Ok(true) => {
                self.writing_acks -= 1;
                self.bind_after_hello(poll, token, tcp, slot);
            }
            Ok(false) => {
                self.map.insert(token, Conn::WritingAck { tcp, slot, wire, sent, deadline });
            }
            Err(()) => {
                self.writing_acks -= 1;
                print_error!("hello ack write: the peer is gone or did not drain its ack in time");
                let _ = poll.registry().deregister(&mut tcp);
            }
        }
    }

    /// The hello-ack of `tcp` is out: read the frames of the connection, or close it when the
    /// hello was refused (`slot` is `None`).
    fn bind_after_hello(&mut self, poll: &Poll, token: Token, mut tcp: TcpStream, slot: Option<Arc<PeerSlot>>) {
        let Some(slot) = slot else {
            let _ = poll.registry().deregister(&mut tcp);
            return;
        };
        if poll.registry().reregister(&mut tcp, token, Interest::READABLE).is_err() {
            let _ = poll.registry().deregister(&mut tcp);
            return;
        }
        self.map.insert(token, Conn::Bound { tcp, slot, frame: FrameReadState::new() });
    }

    /// Readiness on a TCP: once its hello frame is in, register the sender, answer with its
    /// `connection_key` and bind the TCP to its slot, then read what arrived.
    /// A finished TCP is dropped; its slot stays. An ack larger than the socket buffers is
    /// finished on writability ([`Conn::WritingAck`]), the poll thread is never held by it.
    fn on_ready(&mut self,
                poll: &Poll,
                token: Token,
                read_closed: bool,
                ctx: &ReadCtx,
                slots: &mut Slots) {
        let Some(conn) = self.map.remove(&token) else {
            return;
        };
        if let Conn::WritingAck { .. } = conn {
            self.continue_hello_ack(poll, token, conn);
            return;
        }
        if let Conn::AwaitingHello { mut tcp, accepted_at, mut buf, mut filled } = conn {
            let answer: Option<(HelloAck, Option<Arc<PeerSlot>>)> =
                match read_hello(&mut tcp, &mut buf, &mut filled, read_closed) {
                HelloRead::Wait => {
                    self.map.insert(token, Conn::AwaitingHello { tcp, accepted_at, buf, filled });
                    return;
                }
                HelloRead::Drop => None,
                HelloRead::Done => match Hello::decode(&buf) {
                Err(err) => {
                    print_error!(&format!("hello rejected: {}", err));
                    let result = match err {
                        hello::HelloError::UnsupportedVersion(_) => HelloResult::BadVersion,
                        _ => HelloResult::Rejected,
                    };
                    Some((HelloAck::new(result), None))
                }
                Ok(hello) => match slots.attach(&hello, ctx) {
                    // The store failed: the sender is told so, then reconnects and retries.
                    None | Some((_, SessionStart::StoreError)) => {
                        Some((HelloAck::new(HelloResult::StoreError), None))
                    }
                    Some((slot, start)) => {
                        if let SessionStart::StoreReset = start {
                            // The sender cleared its store: TCPs of its old session are stale.
                            self.close_slot(poll, slot.connection_key);
                        }
                        Some((hello_ack(slot.connection_key, ctx), Some(slot)))
                    }
                },
            },
            };
            self.awaiting_count -= 1;
            let Some((ack, slot)) = answer else {
                let _ = poll.registry().deregister(&mut tcp);
                return;
            };
            let mut wire = Vec::with_capacity(hello::ack_frame_len(ack.len()));
            ack.encode(&mut wire);
            let mut sent = 0usize;
            match push_hello_ack(&mut tcp, &wire, &mut sent) {
                Ok(true) => self.bind_after_hello(poll, token, tcp, slot),
                // The ack outgrew the socket buffers of a peer that reads it slowly or not at
                // all: the rest goes out on writability.
                Ok(false) => {
                    if let Err(err) = poll.registry().reregister(&mut tcp, token, Interest::WRITABLE) {
                        print_error!(&format!("hello ack write: couldn't wait for writability: {}", err));
                        let _ = poll.registry().deregister(&mut tcp);
                        return;
                    }
                    self.writing_acks += 1;
                    self.map.insert(token, Conn::WritingAck { tcp, slot, wire, sent, deadline: hello_ack_deadline() });
                }
                Err(()) => {
                    print_error!("hello ack write: the peer is gone");
                    let _ = poll.registry().deregister(&mut tcp);
                }
            }
            return;
        }
        let Conn::Bound { mut tcp, slot, mut frame } = conn else {
            unreachable!();
        };
        let cursor = slots.cursor_mut(slot.connection_key);
        let is_open = read_conn(&mut tcp, &slot, &mut frame, cursor, ctx);
        if is_open {
            self.map.insert(token, Conn::Bound { tcp, slot, frame });
        } else {
            frame.abort(&slot.mempool);
            let _ = poll.registry().deregister(&mut tcp);
        }
    }

    /// Remaining time until the oldest half-open connection times out: one waiting for its
    /// hello frame ([`settings::LISTENER_HANDSHAKE_TIMEOUT_MS`]) or one whose hello-ack is
    /// still going out ([`settings::HELLO_ACK_WRITE_TIMEOUT_MS`]); `None` if there is none.
    fn next_handshake_timeout(&self) -> Option<Duration> {
        if self.awaiting_count == 0 && self.writing_acks == 0 {
            return None;
        }
        let limit = Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS);
        let now = std::time::Instant::now();
        self.map
            .values()
            .filter_map(|conn| match conn {
                Conn::AwaitingHello { accepted_at, .. } => {
                    Some(limit.saturating_sub(now.saturating_duration_since(*accepted_at)))
                }
                Conn::WritingAck { deadline, .. } => Some(deadline.saturating_duration_since(now)),
                Conn::Bound { .. } => None,
            })
            .min()
    }

    /// Close and deregister the half-open connections that ran out of time: `AwaitingHello`
    /// past the handshake timeout, `WritingAck` past its ack deadline.
    fn evict_expired_handshakes(&mut self, poll: &Poll) {
        if self.awaiting_count == 0 && self.writing_acks == 0 {
            return;
        }
        let limit = Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS);
        let now = std::time::Instant::now();
        let (mut evicted_awaiting, mut evicted_writing) = (0usize, 0usize);
        self.map.retain(|_, conn| {
            let tcp = match conn {
                Conn::AwaitingHello { tcp, accepted_at, .. } => {
                    if now.saturating_duration_since(*accepted_at) < limit {
                        return true;
                    }
                    evicted_awaiting += 1;
                    tcp
                }
                Conn::WritingAck { tcp, deadline, .. } => {
                    if now < *deadline {
                        return true;
                    }
                    print_error!("hello ack write: the peer did not drain its ack in time, closed");
                    evicted_writing += 1;
                    tcp
                }
                Conn::Bound { .. } => return true,
            };
            let _ = poll.registry().deregister(tcp);
            false
        });
        self.awaiting_count = self.awaiting_count.saturating_sub(evicted_awaiting);
        self.writing_acks = self.writing_acks.saturating_sub(evicted_writing);
    }

    /// Drop every TCP bound to `connection_key`, one still receiving its hello-ack included.
    fn close_slot(&mut self, poll: &Poll, connection_key: i32) {
        let mut closed_acks = 0usize;
        self.map.retain(|_, conn| {
            match conn {
                Conn::Bound { tcp, slot, frame } => {
                    if slot.connection_key != connection_key {
                        return true;
                    }
                    frame.abort(&slot.mempool);
                    let _ = poll.registry().deregister(tcp);
                    false
                }
                Conn::WritingAck { tcp, slot: Some(slot), .. } => {
                    if slot.connection_key != connection_key {
                        return true;
                    }
                    closed_acks += 1;
                    let _ = poll.registry().deregister(tcp);
                    false
                }
                _ => true,
            }
        });
        self.writing_acks = self.writing_acks.saturating_sub(closed_acks);
    }
}

impl Slots {
    /// Bind the sender of `hello` to its slot. The store registers the sender and returns the
    /// `connection_key` its data frames carry (the same one on every reconnect); the sticky slot
    /// for that key is reused (created on first sight) and synced with the store.
    ///
    /// `None` when the store fails: a key that cannot be registered is not trusted, and a store
    /// failing here fails again in `start_session` right after.
    fn attach(&mut self, hello: &Hello, ctx: &ReadCtx) -> Option<(Arc<PeerSlot>, SessionStart)> {
        let connection_key = {
            let mut db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
            match db.register_sender_hello(hello.name(), hello.topic(), hello.addr()) {
                Ok(key) => key,
                Err(err) => {
                    print_error!(&format!("couldn't register sender {}: {}", hello.name(), err));
                    if ctx.status_emitter.is_enabled() {
                        let err_s = err.to_string();
                        ctx.status_emitter.emit_msg(
                            LNR_LISTENER_STORE_ERROR,
                            hello.topic(),
                            "",
                            StatusMsg::RegisterSenderHello,
                            &[hello.name(), &err_s],
                        );
                    }
                    return None;
                }
            }
        };
        let entry = self.entries.entry(connection_key).or_insert_with(|| {
            let slot = PeerSlot::new(connection_key);
            slot.state.lock().unwrap_or_else(|e| e.into_inner()).sender_topic =
                topic_cstring(hello.topic());
            ctx.peers.lock().unwrap_or_else(|e| e.into_inner()).push(slot.clone());
            SlotEntry { slot, cursor: 0 }
        });
        let start = start_session(&entry.slot, &mut entry.cursor, ctx);
        Some((entry.slot.clone(), start))
    }

    fn cursor_mut(&mut self, connection_key: i32) -> &mut u64 {
        &mut self
            .entries
            .get_mut(&connection_key)
            .expect("bound connection always has a slot entry")
            .cursor
    }
}

/// Read everything available on a bound TCP into its slot. Returns `false` once the TCP is done.
/// `last_mess_num` is the slot's replay cursor (`SlotEntry::cursor`).
fn read_conn(tcp: &mut TcpStream,
             slot: &Arc<PeerSlot>,
             frame: &mut FrameReadState,
             last_mess_num: &mut u64,
             ctx: &ReadCtx) -> bool {
    let ReadCtx { receive_thread_cvar, internal_topic_key, .. } = ctx;
    let mempool = &slot.mempool;
    let mut mess_buff: Vec<QueuedFrame> = Vec::with_capacity(settings::LISTENER_RECEIVE_FLUSH_BATCH);
    let mut is_shutdown = false;
    let mut scratch = [0u8; settings::BYTESTREAM_READ_BUFFER_SIZE];
    loop {
        let n = match tcp.read(&mut scratch) {
            Ok(0) => {
                is_shutdown = true;
                break;
            }
            Ok(n) => n,
            Err(err) => {
                let k = err.kind();
                if k == io::ErrorKind::Interrupted {
                    continue;
                }
                if k == io::ErrorKind::WouldBlock {
                    break;
                }
                print_error!(&format!("read_conn: {}", k));
                is_shutdown = true;
                break;
            }
        };
        let mut off = 0;
        while off < n {
            let (used, outcome) = frame.feed(&scratch[off..n], mempool);
            if used == 0 {
                break;
            }
            off += used;
            match outcome {
                FeedOutcome::NeedMore => break,
                FeedOutcome::Ping => {
                    // The sender keeps the connection from idling; the same frame back proves the
                    // listener is there. A pong that does not fit the socket is lost: the next
                    // ping gets its own.
                    let mut sent = 0;
                    let _ = push_hello_ack(tcp, hello::ping_frame(), &mut sent);
                }
                FeedOutcome::Shutdown => {
                    is_shutdown = true;
                    break;
                }
                FeedOutcome::TooLarge { number_mess } => {
                    if number_mess > *last_mess_num {
                        *last_mess_num = number_mess;
                    }
                    mess_buff.push(QueuedFrame::DroppedOversized { number_mess });
                    flush_received_messages(slot, &mut mess_buff, receive_thread_cvar);
                }
                FeedOutcome::Frame { mem_pos, mem_len } => {
                    let Some(mess) = Message::from_alloc(mempool, mem_pos, mem_len) else {
                        is_shutdown = true;
                        break;
                    };
                    // Every frame of a connection carries the `connection_key` of its hello-ack.
                    // One with another key is not this sender's: it is not delivered and does
                    // not move the ack cursor, and the connection is closed so the sender
                    // reconnects and gets its key again.
                    if mess.connection_key(mempool) != slot.connection_key {
                        print_error!(&format!(
                            "frame #{} with connection_key {} on the connection of connection_key {}: closed",
                            mess.number_mess,
                            mess.connection_key(mempool),
                            slot.connection_key
                        ));
                        mess.free(mempool);
                        is_shutdown = true;
                        break;
                    }
                    let internal = is_internal_message(&mess, internal_topic_key);
                    // Replay filter is for application payloads. Internal subscribe/unsubscribe
                    // events must still run after a peer restarts (message numbers reset to 1)
                    // or the same peer reconnects with a new TCP session.
                    if internal || mess.number_mess > *last_mess_num {
                        if advances_ack_cursor(&mess, internal_topic_key) && mess.number_mess > *last_mess_num {
                            *last_mess_num = mess.number_mess;
                        }
                        mess_buff.push(QueuedFrame::Message(mess));
                        if mess_buff.len() >= settings::LISTENER_RECEIVE_FLUSH_BATCH {
                            flush_received_messages(slot, &mut mess_buff, receive_thread_cvar);
                        }
                    } else {
                        mess.free(mempool);
                    }
                }
            }
        }
        if is_shutdown {
            break;
        }
    }
    flush_received_messages(slot, &mut mess_buff, receive_thread_cvar);
    !is_shutdown
}

/// A new TCP on `slot`: re-read the stored ack and lift the replay `cursor` to it.
/// A stored ack below the one this listener saved (or a failed ack write) means the sender ran
/// `clear_stored_messages` and numbers from the stored ack again: the slot restarts from it,
/// queued messages are dropped and batches already taken by the receive thread no longer move
/// the ack.
fn start_session(slot: &PeerSlot, cursor: &mut u64, ctx: &ReadCtx) -> SessionStart {
    // Lock order: db, then slot.state. The db stays locked through the compare: an ack
    // written in between would otherwise look like a reset.
    let mut db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
    let Some(stored) = get_last_mess_number(&mut *db, slot, ctx) else {
        return SessionStart::StoreError;
    };
    let is_reset = {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        let is_reset = state.store_reset || stored < state.last_mess_num_saved;
        if !is_reset {
            state.last_mess_num_saved = stored;
            state.last_mess_num = state.last_mess_num.max(stored);
            *cursor = (*cursor).max(stored);
        } else {
            print_debug!(&format!(
                "store reset for connection_key {}: ack {} -> {}",
                slot.connection_key, state.last_mess_num_saved, stored
            ));
            for f in state.messages.drain(..) {
                if let QueuedFrame::Message(m) = f {
                    m.free(&slot.mempool);
                }
            }
            state.epoch += 1;
            state.store_reset = false;
            state.last_mess_num = stored;
            state.last_mess_num_saved = stored;
            *cursor = stored;
        }
        is_reset
    };
    if is_reset {
        SessionStart::StoreReset
    } else {
        SessionStart::Ready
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

fn update_last_mess_number(peers: &PeerList,
                           db: &Arc<Mutex<dyn Store>>,
                           status_emitter: &StatusEmitter,
                           is_close: &Arc<AtomicBool>){
    let snapshot: Vec<Arc<PeerSlot>> = peers.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut updates: Vec<(Arc<PeerSlot>, u64, u64, u64, Arc<CString>)> = Vec::new();
    for slot in snapshot {
        let state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if slot.connection_key >= 0
            && !state.store_reset
            && state.last_mess_num_saved < state.last_mess_num
        {
            updates.push((
                slot.clone(),
                state.last_mess_num_saved,
                state.last_mess_num,
                state.epoch,
                state.sender_topic.clone(),
            ));
        }
    }
    if updates.is_empty() {
        return;
    }
    // (slot, epoch, written ack or `None` when the store was reset under us)
    let mut succeeded: Vec<(Arc<PeerSlot>, u64, Option<u64>)> = Vec::with_capacity(updates.len());
    {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        for (slot, saved, last_mess_num, epoch, sender_topic) in updates {
            let connection_key = slot.connection_key;
            match db.set_last_mess_number_from_listener(connection_key, saved, last_mess_num) {
                Ok(written) => succeeded.push((slot, epoch, written.then_some(last_mess_num))),
                Err(err) => {
                    print_error!(&format!("couldn't db.set_last_mess_number: {}", err));
                    if !is_close.load(Ordering::Acquire) && status_emitter.is_enabled() {
                        let ck = connection_key.to_string();
                        let err_s = err.to_string();
                        status_emitter.emit_msg(
                            LNR_LISTENER_STORE_ERROR,
                            sender_topic.to_str().unwrap_or(""),
                            "",
                            StatusMsg::SetLastMessNumberFromListener,
                            &[&ck, &err_s],
                        );
                    }
                }
            }
        }
    }
    for (slot, epoch, written) in succeeded {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.epoch != epoch {
            continue;
        }
        match written {
            Some(last_mess_num) => {
                if state.last_mess_num_saved < last_mess_num {
                    state.last_mess_num_saved = last_mess_num;
                }
            }
            None => state.store_reset = true,
        }
    }
}

/// Stored ack of `slot`, `None` on a store error (reported).
fn get_last_mess_number(db: &mut dyn Store, slot: &PeerSlot, ctx: &ReadCtx) -> Option<u64> {
    let sender_topic = slot.state.lock().unwrap_or_else(|e| e.into_inner()).sender_topic.clone();
    match db.get_last_mess_number_for_listener(slot.connection_key){
        Ok(num)=>{
            Some(num)
        },
        Err(err)=>{
            print_error!(&format!("couldn't get_last_mess_number_for_listener: {}", err));
            if ctx.status_emitter.is_enabled() {
                let err_s = err.to_string();
                ctx.status_emitter.emit_msg(
                    LNR_LISTENER_STORE_ERROR,
                    sender_topic.to_str().unwrap_or(""),
                    "",
                    StatusMsg::GetLastMessNumberForListener,
                    &[&err_s],
                );
            }
            None
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        // Stop socket reads first so no new frames arrive after receive_thread exits.
        self.is_stream_close.store(true, Ordering::Release);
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
        self.is_close.store(true, Ordering::Release);
        receive_thread_notify(&self.receive_thread_cvar);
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
    receive_thread_cvar: &Arc<(Mutex<bool>, Condvar)>,
) {
    if mess_buff.is_empty() {
        return;
    }
    let (lock, cvar) = &**receive_thread_cvar;
    let mut started = lock.lock().unwrap_or_else(|e| e.into_inner());
    slot.state.lock().unwrap_or_else(|e| e.into_inner()).messages.append(mess_buff);
    // Always wake: skipping notify when *started is already true can miss
    // the receive thread entering wait_timeout → ~LISTENER wait spikes.
    *started = true;
    cvar.notify_one();
}

fn receive_thread_notify(receive_thread_cvar: &Arc<(Mutex<bool>, Condvar)>){
    let (lock, cvar) = &**receive_thread_cvar;
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
    cvar.notify_one();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;
    use std::sync::OnceLock;

    #[test]
    fn timeout_update_last_mess_number_updates_only_after_timeout() {
        let mut prev = 1_000u64;
        let timeout = settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS;

        // exactly equal => no update (function uses strict `>`).
        assert!(!timeout_update_last_mess_number(prev + timeout, &mut prev));
        assert_eq!(prev, 1_000u64);

        // greater => update and prev changes.
        assert!(timeout_update_last_mess_number(1_000u64 + timeout + 1, &mut prev));
        assert_eq!(prev, 1_000u64 + timeout + 1);
    }

    #[test]
    fn receive_thread_notify_sets_flag_and_wakes_waiter() {
        let pair: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        let pair_waiter = pair.clone();

        let jh = std::thread::spawn(move || {
            let (lock, cvar) = &*pair_waiter;
            let started = lock.lock().unwrap();
            let (started, _timeout) = cvar
                .wait_timeout(started, Duration::from_millis(250))
                .unwrap();
            *started
        });

        // Let the waiter get to the wait point.
        std::thread::sleep(Duration::from_millis(20));
        receive_thread_notify(&pair);

        let observed = jh.join().unwrap();
        assert!(observed);
    }

    type CbRecord = (String, String, Vec<u8>);
    static CB_RECORDS: OnceLock<Mutex<Vec<CbRecord>>> = OnceLock::new();

    extern "C" fn test_receive_cb(
        to: *const i8,
        from: *const i8,
        data: *const u8,
        dsize: usize,
        udata: *mut libc::c_void,
    ) {
        let to = unsafe { CStr::from_ptr(to) }.to_string_lossy().to_string();
        let from = unsafe { CStr::from_ptr(from) }.to_string_lossy().to_string();
        let data = unsafe { std::slice::from_raw_parts(data, dsize) }.to_vec();

        // Prefer the passed udata storage (more isolated per-test).
        if !udata.is_null() {
            let storage = unsafe { &*(udata as *const Mutex<Vec<CbRecord>>) };
            storage.lock().unwrap().push((to, from, data));
            return;
        }

        CB_RECORDS
            .get_or_init(|| Mutex::new(Vec::new()))
            .lock()
            .unwrap()
            .push((to, from, data));
    }

    fn make_udata_ptr() -> (*mut libc::c_void, *mut Mutex<Vec<CbRecord>>) {
        let bx: Box<Mutex<Vec<CbRecord>>> = Box::new(Mutex::new(Vec::new()));
        let raw_mutex: *mut Mutex<Vec<CbRecord>> = Box::into_raw(bx);
        (raw_mutex as *mut libc::c_void, raw_mutex)
    }

    unsafe fn udata_from_ptr(ptr: *mut libc::c_void) -> UData {
        // UData's inner field is private; transmute is fine for tests.
        std::mem::transmute::<*mut libc::c_void, UData>(ptr)
    }

    fn test_peer_slot(topic: &str) -> Arc<PeerSlot> {
        let slot = PeerSlot::new(1);
        slot.state.lock().unwrap().sender_topic = topic_cstring(topic);
        slot
    }

    fn call_do_receive_cb(
        peers: &PeerList,
        listener_topic: &Arc<Mutex<HashMap<i32, Arc<CString>>>>,
        buff: &mut Vec<u8>,
        udata: &UData,
    ) {
        let mut scratch = Vec::new();
        let no_internal = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));
        do_receive_cb(
            peers,
            listener_topic,
            &no_internal,
            &is_close,
            None,
            None,
            test_receive_cb,
            buff,
            &mut scratch,
            udata,
        );
    }

    #[test]
    fn do_receive_cb_calls_callback_for_subscribed_topic() {
        let slot = test_peer_slot("from_topic");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("to_topic"))])));

        let data = b"hello";
        let msg = Message::new(slot.mempool.clone(), 1, 7, 1, data, false).unwrap();
        slot.state.lock().unwrap().messages.push(QueuedFrame::Message(msg));

        let (udata_ptr, raw_mutex) = make_udata_ptr();
        let udata = unsafe { udata_from_ptr(udata_ptr) };
        let mut buff = vec![0u8; 16];

        call_do_receive_cb(&peers, &listener_topic, &mut buff, &udata);

        let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
        unsafe { drop(Box::from_raw(raw_mutex)); }

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, "to_topic");
        assert_eq!(records[0].1, "from_topic");
        assert_eq!(records[0].2, data);
    }

    #[test]
    fn do_receive_cb_does_not_call_callback_for_unsubscribed_topic() {
        let slot = test_peer_slot("from_topic");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let msg = Message::new(slot.mempool.clone(), 1, 123, 1, b"hello", false).unwrap();
        slot.state.lock().unwrap().messages.push(QueuedFrame::Message(msg));

        let (udata_ptr, raw_mutex) = make_udata_ptr();
        let udata = unsafe { udata_from_ptr(udata_ptr) };
        let mut buff = vec![0u8; 16];

        call_do_receive_cb(&peers, &listener_topic, &mut buff, &udata);

        let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
        unsafe { drop(Box::from_raw(raw_mutex)); }

        assert!(records.is_empty());
    }

    #[test]
    fn do_receive_cb_does_not_panic_on_nul_in_topics() {
        let slot = test_peer_slot("from\0topic");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("to\0topic"))])));

        let msg = Message::new(slot.mempool.clone(), 1, 7, 1, b"hello", false).unwrap();
        slot.state.lock().unwrap().messages.push(QueuedFrame::Message(msg));

        let (udata_ptr, raw_mutex) = make_udata_ptr();
        let udata = unsafe { udata_from_ptr(udata_ptr) };
        let mut buff = vec![0u8; 16];

        call_do_receive_cb(&peers, &listener_topic, &mut buff, &udata);

        let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
        unsafe { drop(Box::from_raw(raw_mutex)); }

        assert_eq!(records.len(), 1);
        // we fall back to empty strings on NUL
        assert_eq!(records[0].0, "");
        assert_eq!(records[0].1, "");
    }

    #[test]
    fn concurrent_producers_and_consumer_do_not_deadlock_and_deliver_all() {
        let slot = test_peer_slot("from_topic");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("to_topic"))])));

        let receive_thread_cvar: Arc<(Mutex<bool>, Condvar)> =
            Arc::new((Mutex::new(false), Condvar::new()));

        let (udata_ptr, raw_mutex) = make_udata_ptr();
        let udata = unsafe { udata_from_ptr(udata_ptr) };
        let raw_mutex_addr = raw_mutex as usize;

        let producers = 4usize;
        let per_producer = 100usize;
        let expected = producers * per_producer;

        // Consumer thread: wait for notifications and drain via do_receive_cb.
        let peers_c = peers.clone();
        let listener_topic_c = listener_topic.clone();
        let cvar_c = receive_thread_cvar.clone();
        let consumer = std::thread::spawn(move || {
            let mut buff = vec![0u8; 64];
            let mut scratch = Vec::new();
            let start = std::time::Instant::now();
            loop {
                let raw_mutex = raw_mutex_addr as *const Mutex<Vec<CbRecord>>;
                let delivered = unsafe { &*raw_mutex }.lock().unwrap().len();
                if delivered >= expected {
                    break;
                }
                if start.elapsed() > Duration::from_secs(2) {
                    break;
                }

                // Wait until we likely have new messages.
                let (lock, cvar) = &*cvar_c;
                let mut started = lock.lock().unwrap();
                let has_pending = has_pending_messages(&peers_c);
                if !*started && !has_pending {
                    let (s, _timeout) = cvar.wait_timeout(started, Duration::from_millis(50)).unwrap();
                    started = s;
                }
                *started = false;
                drop(started);

                let no_internal = Arc::new(AtomicI32::new(-1));
                let is_close = Arc::new(AtomicBool::new(false));
                do_receive_cb(
                    &peers_c,
                    &listener_topic_c,
                    &no_internal,
                    &is_close,
                    None,
                    None,
                    test_receive_cb,
                    &mut buff,
                    &mut scratch,
                    &udata,
                );
            }
        });

        // Producers: push messages concurrently and notify consumer.
        let mut joins = Vec::new();
        for p in 0..producers {
            let slot_p = slot.clone();
            let cvar_p = receive_thread_cvar.clone();
            joins.push(std::thread::spawn(move || {
                for i in 0..per_producer {
                    let number = (p * per_producer + i) as u64 + 1;
                    let msg = Message::new(slot_p.mempool.clone(), 1, 7, number, b"x", false).unwrap();
                    slot_p.state.lock().unwrap().messages.push(QueuedFrame::Message(msg));

                    // Notify consumer.
                    let (lock, cvar) = &*cvar_p;
                    let mut started = lock.lock().unwrap();
                    *started = true;
                    cvar.notify_one();
                }
            }));
        }
        for j in joins {
            j.join().unwrap();
        }

        consumer.join().unwrap();

        let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
        unsafe { drop(Box::from_raw(raw_mutex)); }

        assert_eq!(records.len(), expected);
    }

    #[test]
    fn tcp_split_frame_does_not_spin_on_wouldblock() {
        use std::io::{ErrorKind, Write};
        use std::net::TcpListener;
        use std::time::Instant;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server.set_nonblocking(true).unwrap();
        let _ = server.set_nodelay(true);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mempool.clone(), 1, 7, 1, b"split-tcp", false).unwrap();
        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        assert!(wire.len() > 4);

        client.write_all(&wire[..2]).unwrap();
        client.flush().unwrap();

        let mut frame = FrameReadState::new();
        let mut scratch = [0u8; settings::BYTESTREAM_READ_BUFFER_SIZE];
        let mut got_partial = false;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            match server.read(&mut scratch) {
                Ok(0) => panic!("peer closed before split header"),
                Ok(n) => match frame.feed(&scratch[..n], &mempool).1 {
                    FeedOutcome::NeedMore => got_partial = true,
                    FeedOutcome::Frame { .. } => panic!("complete frame from header fragment"),
                    FeedOutcome::Shutdown => panic!("shutdown on header fragment"),
                    FeedOutcome::TooLarge { .. } => panic!("too large on header fragment"),
                    FeedOutcome::Ping => panic!("ping from a header fragment"),
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    if got_partial {
                        break;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => panic!("{err}"),
            }
        }
        assert!(got_partial, "expected 2-byte header to reach feed");
        let spin_start = Instant::now();
        match server.read(&mut scratch) {
            Err(err) if err.kind() == ErrorKind::WouldBlock => {}
            Ok(0) => panic!("eof while waiting for rest of frame"),
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => panic!("{err}"),
        }
        assert!(
            spin_start.elapsed() < Duration::from_millis(200),
            "WouldBlock after partial header spun {:?}",
            spin_start.elapsed()
        );

        client.write_all(&wire[2..]).unwrap();
        client.flush().unwrap();

        let mut decoded = None;
        let rest_start = Instant::now();
        while rest_start.elapsed() < Duration::from_secs(2) {
            match server.read(&mut scratch) {
                Ok(0) => panic!("eof before complete frame"),
                Ok(n) => {
                    match frame.feed(&scratch[..n], &mempool).1 {
                        FeedOutcome::Frame { mem_pos, mem_len } => {
                            decoded = Message::from_alloc(&mempool, mem_pos, mem_len);
                        }
                        FeedOutcome::NeedMore => {}
                        FeedOutcome::Shutdown => panic!("shutdown finishing split frame"),
                        FeedOutcome::TooLarge { .. } => panic!("too large finishing split frame"),
                        FeedOutcome::Ping => panic!("ping while finishing a split frame"),
                    }
                    if decoded.is_some() {
                        break;
                    }
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => panic!("{err}"),
            }
        }
        let decoded = decoded.expect("split TCP frame should complete without 10s spin");
        assert!(rest_start.elapsed() < Duration::from_secs(2));
        let mut out = Vec::new();
        let mut decomp = Vec::new();
        let n = decoded.get_data(&mempool, &mut out, &mut decomp).unwrap();
        assert_eq!(&out[..n], b"split-tcp");
    }

    /// Name of the sender that [`register_sender`] binds to `connection_key` (and whose hello
    /// [`hello_frame`] carries).
    #[cfg(feature = "sqlite")]
    fn sender_name(connection_key: i32) -> String {
        format!("s{connection_key}")
    }

    /// Bind sender channels until the store hands out `connection_key`: keys come from the
    /// store sequence, one per channel, and the last one goes to the sender [`sender_name`].
    /// That is what a sender has in the store before it connects.
    #[cfg(feature = "sqlite")]
    fn register_sender_db(db: &Mutex<dyn Store>, connection_key: i32) {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        for i in 1..=connection_key {
            let key = db.register_sender_hello(&sender_name(i), "sender_under_test", "").unwrap();
            assert_eq!(key, i, "keys must follow the store sequence");
        }
    }

    #[cfg(feature = "sqlite")]
    fn register_sender(ctx: &ReadCtx, connection_key: i32) {
        register_sender_db(&ctx.db, connection_key);
    }

    #[cfg(feature = "sqlite")]
    fn test_ctx() -> ReadCtx {
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("listener_conns_test", ":memory:").unwrap()));
        ReadCtx {
            peers: Arc::new(Mutex::new(Vec::new())),
            db,
            receive_thread_cvar: Arc::new((Mutex::new(false), Condvar::new())),
            internal_topic_key: Arc::new(AtomicI32::new(-1)),
            listener_topic: Arc::new(Mutex::new(HashMap::new())),
            status_emitter: StatusEmitter::new(),
        }
    }

    #[cfg(feature = "sqlite")]
    fn wire_frame(connection_key: i32, number: u64) -> Vec<u8> {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mempool.clone(), connection_key, 7, number, b"slot", false).unwrap();
        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        wire
    }

    /// Hello frame of the sender [`register_sender`] bound to `connection_key`.
    #[cfg(feature = "sqlite")]
    fn hello_frame(connection_key: i32) -> Vec<u8> {
        let hello = crate::hello::Hello::new(
            &sender_name(connection_key),
            "sender_under_test",
            "",
            connection_key,
        )
        .unwrap();
        let mut wire = Vec::new();
        hello.encode(&mut wire);
        assert_eq!(wire.len(), crate::hello::HELLO_FRAME_LEN);
        wire
    }

    /// Read the listener's hello-ack from `peer`.
    #[cfg(feature = "sqlite")]
    fn read_hello_ack(peer: &mut std::net::TcpStream) -> crate::hello::HelloAck {
        use std::io::Read;
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut prefix = [0u8; 4];
        peer.read_exact(&mut prefix).expect("hello-ack length");
        let count = crate::hello::ack_topics_count(u32::from_be_bytes(prefix) as usize)
            .expect("hello-ack length");
        let mut wire = vec![0u8; crate::hello::ack_frame_len(count)];
        wire[..4].copy_from_slice(&prefix);
        peer.read_exact(&mut wire[4..]).expect("hello-ack");
        crate::hello::HelloAck::decode(&wire).expect("hello-ack decodes")
    }

    /// Connect, open the connection with the hello of `connection_key`, then send one frame.
    #[cfg(feature = "sqlite")]
    fn connect_and_send(addr: std::net::SocketAddr, connection_key: i32, number: u64) -> std::net::TcpStream {
        use std::io::Write;
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        client.write_all(&hello_frame(connection_key)).unwrap();
        client.write_all(&wire_frame(connection_key, number)).unwrap();
        client
    }

    /// Test harness for the stream thread's poll loop.
    #[cfg(feature = "sqlite")]
    struct Harness {
        poll: Poll,
        listener: TcpListener,
        conns: Conns,
        slots: Slots,
        ctx: ReadCtx,
    }

    #[cfg(feature = "sqlite")]
    impl Harness {
        fn new() -> Self {
            Self::with_senders(&[])
        }

        /// `keys` name senders that already have a key in the store (see [`register_sender`]).
        fn with_senders(keys: &[i32]) -> Self {
            let poll = Poll::new().unwrap();
            let mut listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            poll.registry().register(&mut listener, SERVER, Interest::READABLE).unwrap();
            let ctx = test_ctx();
            for key in keys {
                register_sender(&ctx, *key);
            }
            Self::from_ctx(ctx)
        }

        fn from_ctx(ctx: ReadCtx) -> Self {
            let poll = Poll::new().unwrap();
            let mut listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            poll.registry().register(&mut listener, SERVER, Interest::READABLE).unwrap();
            Harness { poll, listener, conns: Conns::default(), slots: Slots::default(), ctx }
        }

        fn addr(&self) -> std::net::SocketAddr {
            self.listener.local_addr().unwrap()
        }

        /// Run the poll loop until `done` holds (panics after `budget`).
        fn pump_until_within(&mut self, budget: Duration, done: impl Fn(&Harness) -> bool) {
            let mut events = Events::with_capacity(16);
            let start = std::time::Instant::now();
            while !done(self) {
                assert!(start.elapsed() < budget, "pump_until timed out");
                self.poll.poll(&mut events, Some(Duration::from_millis(20))).unwrap();
                for ev in &events {
                    match ev.token() {
                        SERVER => self.conns.accept(&self.poll, &self.listener),
                        token => self.conns.on_ready(&self.poll, token, ev.is_read_closed(),
                                                     &self.ctx, &mut self.slots),
                    }
                }
                // Same as the stream thread: after the events, the timed-out handshakes go.
                self.conns.evict_expired_handshakes(&self.poll);
            }
        }

        /// Run the poll loop until `done` holds (panics after 2 s).
        fn pump_until(&mut self, done: impl Fn(&Harness) -> bool) {
            self.pump_until_within(Duration::from_secs(2), done);
        }

        fn received(&self, connection_key: i32) -> Vec<u64> {
            self.slots
                .entries
                .get(&connection_key)
                .map(|e| {
                    e.slot
                        .state
                        .lock()
                        .unwrap()
                        .messages
                        .iter()
                        .map(|f| match f {
                            QueuedFrame::Message(m) => m.number_mess,
                            QueuedFrame::DroppedOversized { number_mess } => *number_mess,
                        })
                        .collect()
                })
                .unwrap_or_default()
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn reconnect_shares_slot_while_old_tcp_drains() {
        use std::io::Write;
        let mut h = Harness::with_senders(&[7, 42]);
        let addr = h.addr();

        let mut first = connect_and_send(addr, 42, 1);
        h.pump_until(|h| h.received(42).len() == 1);

        // Reconnect from a new ephemeral port: same slot, both TCPs stay open. The resend of 1
        // is a duplicate even though the stored ack (0) lags.
        let mut second = connect_and_send(addr, 42, 1);
        assert_ne!(second.local_addr().unwrap().port(), first.local_addr().unwrap().port());
        h.pump_until(|h| {
            h.conns.map.len() == 2
                && h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. }))
        });
        second.write_all(&wire_frame(42, 2)).unwrap();
        h.pump_until(|h| h.received(42).len() == 2);

        // Tail written to the old TCP after the new one is bound: the slot cursor filters
        // what the new TCP already delivered.
        first.write_all(&wire_frame(42, 2)).unwrap();
        first.write_all(&wire_frame(42, 3)).unwrap();
        h.pump_until(|h| h.received(42).last() == Some(&3));
        assert_eq!(h.received(42), vec![1, 2, 3]);
        assert_eq!(h.ctx.peers.lock().unwrap().len(), 1);

        // Old TCP closes; the slot and the new TCP stay.
        drop(first);
        h.pump_until(|h| h.conns.map.len() == 1);

        let _other = connect_and_send(addr, 7, 1);
        h.pump_until(|h| h.received(7).len() == 1);
        let p = h.ctx.peers.lock().unwrap();
        assert_eq!((p[0].connection_key, p[1].connection_key), (42, 7));
        assert_eq!(h.slots.entries.len(), 2);
    }

    /// A frame that names another slot is not the sender's: the connection is closed and the
    /// slot cursor does not move.
    #[cfg(feature = "sqlite")]
    #[test]
    fn frame_under_foreign_connection_key_closes_the_connection() {
        use std::io::{Read, Write};
        let mut h = Harness::with_senders(&[42]);
        let mut peer = connect_and_send(h.addr(), 42, 1);
        h.pump_until(|h| h.received(42).len() == 1);
        // The ack is written by the same pass that binds the connection: take it, or its
        // first byte would be read as the answer to the foreign frame below.
        read_hello_ack(&mut peer);
        h.pump_until(|h| h.received(42).len() == 1);

        peer.write_all(&wire_frame(7, 2)).unwrap();
        h.pump_until(|h| h.conns.map.is_empty());
        assert_eq!(h.received(42), vec![1], "the foreign frame is not queued");
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(peer.read(&mut byte).expect("EOF"), 0, "the connection is closed by the listener");

        // The cursor stayed at 1: the next frame of the right slot is 3, 2 was never taken.
        let mut again = connect_and_send(h.addr(), 42, 1);
        h.pump_until(|h| h.conns.map.len() == 1 && h.received(42).len() >= 1);
        again.write_all(&wire_frame(42, 3)).unwrap();
        h.pump_until(|h| h.received(42).len() == 2);
        assert_eq!(h.received(42), vec![1, 3]);
    }

    /// A hello of another version is answered `BadVersion`, and the connection is not bound.
    #[cfg(feature = "sqlite")]
    #[test]
    fn hello_of_another_version_gets_bad_version() {
        use std::io::Write;
        let mut h = Harness::with_senders(&[42]);
        let mut wire = hello_frame(42);
        // The version is the `u16` that follows the magic in the body.
        wire[8..10].copy_from_slice(&(crate::hello::HELLO_VERSION + 1).to_be_bytes());
        let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
        peer.write_all(&wire).unwrap();
        let mut events = Events::with_capacity(16);
        for _ in 0..4 {
            h.poll.poll(&mut events, Some(Duration::from_millis(50))).unwrap();
            for ev in &events {
                match ev.token() {
                    SERVER => h.conns.accept(&h.poll, &h.listener),
                    token => h.conns.on_ready(&h.poll, token, ev.is_read_closed(), &h.ctx, &mut h.slots),
                }
            }
        }
        assert_eq!(read_hello_ack(&mut peer).result, HelloResult::BadVersion);
        assert!(h.conns.map.is_empty());
    }

    /// The table is not cut below its capacity, lists the internal channel first and then the
    /// topics by key; a table larger than the socket buffers is written whole.
    #[cfg(feature = "sqlite")]
    #[test]
    fn hello_ack_lists_internal_channel_first_and_is_written_whole() {
        const INTERNAL: i32 = 2506;
        let mut ctx = test_ctx();
        ctx.internal_topic_key = Arc::new(AtomicI32::new(INTERNAL));
        {
            let mut topics = ctx.listener_topic.lock().unwrap();
            for key in (100..100 + crate::hello::HELLO_ACK_TOPICS_MAX as i32).rev() {
                topics.insert(key, Arc::new(CString::new(format!("topic_{}", key)).unwrap()));
            }
        }
        let ack = hello_ack(77, &ctx);
        assert_eq!(ack.len(), crate::hello::HELLO_ACK_TOPICS_MAX);
        assert!(!ack.truncated);
        assert_eq!(ack.topics[0].0, INTERNAL, "the internal channel comes first");
        let rest: Vec<i32> = ack.topics[1..].iter().map(|(key, _)| *key).collect();
        assert!(rest.windows(2).all(|pair| pair[0] < pair[1]), "the rest is sorted by key");
        assert!(!rest.contains(&INTERNAL));

        let server = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut peer = std::net::TcpStream::connect(server.local_addr().unwrap()).unwrap();
        // `push_hello_ack` writes what the non-blocking socket takes; the reader takes its part
        // while the writer is asked again for the rest.
        let (mut tcp, _) = server.accept().unwrap();
        let mut wire = Vec::new();
        ack.encode(&mut wire);
        // The table outgrows the socket buffers: the reader takes its part while the writer
        // is asked again for the rest.
        let reader = std::thread::spawn(move || read_hello_ack(&mut peer));
        let mut sent = 0usize;
        let start = std::time::Instant::now();
        while !push_hello_ack(&mut tcp, &wire, &mut sent).expect("the peer reads the whole ack") {
            assert!(start.elapsed() < Duration::from_secs(2), "the ack is not drained");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(reader.join().unwrap(), ack);
    }

    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    fn set_socket_int(fd: std::os::unix::io::RawFd, option: libc::c_int, value: libc::c_int) {
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                option,
                &value as *const libc::c_int as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "setsockopt");
    }

    /// A peer socket with the smallest receive buffer (set before the connect), so that a
    /// hello-ack of many topics does not fit the buffers of both ends.
    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    fn connect_with_tiny_rcvbuf(addr: std::net::SocketAddr) -> std::net::TcpStream {
        use std::os::unix::io::FromRawFd;
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
        assert!(fd >= 0, "socket");
        set_socket_int(fd, libc::SO_RCVBUF, 4096);
        let peer = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: addr.port().to_be(),
            sin_addr: libc::in_addr { s_addr: u32::from_be_bytes([127, 0, 0, 1]).to_be() },
            ..unsafe { std::mem::zeroed() }
        };
        let rc = unsafe {
            libc::connect(fd, &peer as *const libc::sockaddr_in as *const libc::sockaddr,
                          std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t)
        };
        assert_eq!(rc, 0, "connect");
        unsafe { std::net::TcpStream::from_raw_fd(fd) }
    }

    /// A listener whose hello-acks carry `topics` topics, on sockets too small for such an ack.
    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    fn harness_with_big_ack(topics: usize) -> Harness {
        use std::os::unix::io::AsRawFd;
        let h = Harness::with_senders(&[42]);
        // Accepted sockets inherit the send buffer of the listener.
        set_socket_int(h.listener.as_raw_fd(), libc::SO_SNDBUF, 4096);
        for key in 0..topics {
            h.ctx.listener_topic.lock().unwrap().insert(1000 + key as i32, topic_cstring(&format!("topic_{}", key)));
        }
        h
    }

    /// Expired half-open connections leave the counters of the other kind alone: otherwise the
    /// zeroed counter ends the deadline calculation and the rest is never closed.
    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    #[test]
    fn evicting_expired_handshakes_counts_each_kind_separately() {
        use std::io::Write;
        let mut h = harness_with_big_ack(400);
        let mut peer = connect_with_tiny_rcvbuf(h.addr());
        peer.write_all(&hello_frame(42)).unwrap();
        let mut silent = Vec::new();
        for _ in 0..2 {
            let mut conn = std::net::TcpStream::connect(h.addr()).unwrap();
            conn.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
            conn.write_all(&[0, 0, 0]).unwrap();
            silent.push(conn);
        }
        h.pump_until(|h| h.conns.writing_acks == 1 && h.conns.awaiting_count == 2);
        assert_eq!(h.conns.map.len(), 3);

        let past = std::time::Instant::now()
            - Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS + 100);
        let expire = |h: &mut Harness, hellos: usize, acks: usize| {
            let (mut seen_hello, mut seen_ack) = (0usize, 0usize);
            for conn in h.conns.map.values_mut() {
                match conn {
                    Conn::AwaitingHello { accepted_at, .. } => {
                        if seen_hello < hellos {
                            *accepted_at = past;
                        }
                        seen_hello += 1;
                    }
                    Conn::WritingAck { deadline, .. } => {
                        if seen_ack < acks {
                            *deadline = past;
                        }
                        seen_ack += 1;
                    }
                    Conn::Bound { .. } => {}
                }
            }
            h.conns.evict_expired_handshakes(&h.poll);
        };

        // One hello times out: the other hello and the ack being written keep their counters.
        expire(&mut h, 1, 0);
        assert_eq!(h.conns.map.len(), 2);
        assert_eq!(h.conns.awaiting_count, 1, "one hello still waits");
        assert_eq!(h.conns.writing_acks, 1, "the ack being written is not a timed-out hello");
        assert!(h.conns.next_handshake_timeout().is_some(), "the rest still has its deadline");

        expire(&mut h, 2, 0);
        assert_eq!(h.conns.map.len(), 1);
        assert_eq!((h.conns.awaiting_count, h.conns.writing_acks), (0, 1));
        assert!(matches!(h.conns.map.values().next(), Some(Conn::WritingAck { .. })));
        assert!(h.conns.next_handshake_timeout().is_some(), "the ack deadline is kept");

        expire(&mut h, 2, 1);
        assert!(h.conns.map.is_empty());
        assert_eq!((h.conns.awaiting_count, h.conns.writing_acks), (0, 0));
        assert!(h.conns.next_handshake_timeout().is_none());

        // The peers see the closed connections.
        let mut buf = [0u8; 16];
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        for conn in silent.iter_mut().chain(std::iter::once(&mut peer)) {
            // The part of the ack already in the socket buffers may still come out; the end of
            // the stream is what counts (the read timeout keeps the wait bounded).
            loop {
                match conn.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => assert!(n > 0),
                    Err(e) if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                    ) => break,
                    other => panic!("expected a closed connection, got {:?}", other),
                }
            }
        }
    }

    /// A hello-ack larger than the socket buffers does not hold the poll thread: the connection
    /// waits for writability, the ack is finished as the peer reads, and the frames that follow
    /// the ack are taken as on any other connection.
    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    #[test]
    fn hello_ack_larger_than_the_socket_buffers_does_not_block_the_poll_thread() {
        use crate::hello::HelloResult;
        use std::io::Write;
        let mut h = harness_with_big_ack(400);
        let mut peer = connect_with_tiny_rcvbuf(h.addr());
        peer.write_all(&hello_frame(42)).unwrap();

        // The peer does not read: the ack stops at the buffers and the loop is back at once.
        let started = std::time::Instant::now();
        h.pump_until(|h| h.conns.writing_acks == 1);
        assert!(started.elapsed() < Duration::from_millis(500), "the poll thread is not held by the ack");
        assert!(h.conns.map.values().all(|c| matches!(c, Conn::WritingAck { .. })));
        assert_eq!(h.received(42).len(), 0);
        assert!(h.conns.next_handshake_timeout().is_some_and(|t| t <= Duration::from_millis(settings::HELLO_ACK_WRITE_TIMEOUT_MS)));

        // The peer drains the ack while the loop answers its writability: the connection is
        // bound once the whole table is out, then it reads what comes next.
        let mut writer = peer.try_clone().unwrap();
        let reader = std::thread::spawn(move || read_hello_ack(&mut peer));
        h.pump_until(|h| h.conns.map.len() == 1
            && h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. })));
        let ack = reader.join().unwrap();
        assert_eq!(ack.result, HelloResult::Ok);
        assert_eq!(ack.len(), 400, "the topic table is whole");
        assert_eq!(h.conns.writing_acks, 0);
        assert!(h.conns.next_handshake_timeout().is_none());
        writer.write_all(&wire_frame(42, 1)).unwrap();
        h.pump_until(|h| h.received(42).len() == 1);
    }

    /// A peer that never reads its oversized ack holds its connection only for
    /// [`settings::HELLO_ACK_WRITE_TIMEOUT_MS`], then the connection is closed.
    #[cfg(all(target_os = "linux", feature = "sqlite"))]
    #[test]
    fn hello_ack_nobody_drains_closes_the_connection_after_the_timeout() {
        use std::io::{Read, Write};
        let mut h = harness_with_big_ack(400);
        let mut peer = connect_with_tiny_rcvbuf(h.addr());
        peer.write_all(&hello_frame(42)).unwrap();
        h.pump_until(|h| h.conns.writing_acks == 1);

        let limit = Duration::from_millis(settings::HELLO_ACK_WRITE_TIMEOUT_MS);
        // Nothing else wakes the poll thread for this connection: the stuck ack itself is the
        // nearest handshake deadline, so the poll does not sleep past it.
        let deadline = h.conns
            .next_handshake_timeout()
            .expect("a stuck hello-ack arms the poll timeout");
        assert!(
            deadline > Duration::ZERO && deadline <= limit,
            "the stuck ack is the nearest handshake deadline, got {:?}",
            deadline
        );
        let started = std::time::Instant::now();
        h.pump_until_within(limit + Duration::from_secs(3), |h| h.conns.map.is_empty());
        assert!(started.elapsed() >= limit, "the connection is given the whole timeout");
        assert_eq!(h.conns.writing_acks, 0);
        assert!(h.conns.next_handshake_timeout().is_none());
        // What reached the buffers before the close comes first, then the end of the connection.
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut rest = [0u8; 4096];
        let mut taken = 0usize;
        loop {
            let n = match peer.read(&mut rest) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ) => break,
                other => panic!("expected a closed connection, got {:?}", other),
            };
            taken += n;
        }
        let whole = crate::hello::ack_frame_len(400);
        assert!(taken < whole, "the ack was cut: {} bytes of {}", taken, whole);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn store_reset_restarts_slot() {
        use std::io::Write;
        let mut h = Harness::with_senders(&[42]);
        let mut old = connect_and_send(h.addr(), 42, 1);
        old.write_all(&wire_frame(42, 2)).unwrap();
        h.pump_until(|h| h.received(42).len() == 2);
        // The listener saved ack 2, then the sender cleared its store (stored ack is 0 again).
        {
            let mut s = h.slots.entries[&42].slot.state.lock().unwrap();
            s.last_mess_num = 2;
            s.last_mess_num_saved = 2;
        }

        // Restarted sender numbers from 1: the old session's TCP and queue are dropped.
        let _new = connect_and_send(h.addr(), 42, 1);
        h.pump_until(|h| h.received(42) == vec![1]);
        assert_eq!(h.conns.map.len(), 1);
        let s = h.slots.entries[&42].slot.state.lock().unwrap();
        assert_eq!((s.epoch, s.last_mess_num, s.last_mess_num_saved), (1, 0, 0));
        assert_eq!(h.slots.entries[&42].cursor, 1);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ack_write_detects_store_reset() {
        let ctx = test_ctx();
        let mut db = ctx.db.lock().unwrap();
        // No row yet (bind-time read failed): counts as 0 for the first save only.
        assert!(!db.set_last_mess_number_from_listener(41, 2, 4).unwrap());
        assert!(db.set_last_mess_number_from_listener(41, 0, 4).unwrap());
        assert_eq!(db.get_last_mess_number_for_listener(41).unwrap(), 4);
        assert_eq!(db.get_last_mess_number_for_listener(42).unwrap(), 0);
        assert!(db.set_last_mess_number_from_listener(42, 0, 3).unwrap());
        assert_eq!(db.get_last_mess_number_for_listener(42).unwrap(), 3);
        drop(db);

        // Saved 5 but the store holds 3: a reset, nothing written.
        let slot = PeerSlot::new(42);
        {
            let mut s = slot.state.lock().unwrap();
            s.sender_topic = topic_cstring("s");
            s.last_mess_num = 7;
            s.last_mess_num_saved = 5;
        }
        ctx.peers.lock().unwrap().push(slot.clone());
        let is_close = Arc::new(AtomicBool::new(false));
        update_last_mess_number(&ctx.peers, &ctx.db, &ctx.status_emitter, &is_close);
        assert!(slot.state.lock().unwrap().store_reset);
        assert_eq!(ctx.db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap(), 3);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn replay_is_dropped() {
        use std::io::Write;
        let mut h = Harness::with_senders(&[42]);
        let mut tcp = connect_and_send(h.addr(), 42, 1);
        // Replay of 1 on the same TCP is dropped; frames arrive in order, so 2 marks the end.
        tcp.write_all(&wire_frame(42, 1)).unwrap();
        tcp.write_all(&wire_frame(42, 2)).unwrap();
        h.pump_until(|h| h.received(42).last() == Some(&2));
        assert_eq!(h.received(42), vec![1, 2]);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn connection_closed_mid_header_is_dropped() {
        use std::io::Write;
        let mut h = Harness::new();
        let mut client = std::net::TcpStream::connect(h.addr()).unwrap();
        client.write_all(&[0, 0, 0]).unwrap();
        h.pump_until(|h| h.conns.map.len() == 1);
        assert!(
            h.conns.map.values().all(|c| matches!(c, Conn::AwaitingHello { .. })),
            "partial hello frame waits unbound"
        );

        drop(client);
        h.pump_until(|h| h.conns.map.is_empty());
        assert!(h.ctx.peers.lock().unwrap().is_empty(), "no slot for an unidentified peer");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn malformed_hello_is_rejected_and_closed() {
        use crate::hello::HelloResult;
        use std::io::{Read, Write};
        let mut h = Harness::new();
        let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
        let mut frame = hello_frame(1);
        frame[4] ^= 0xFF; // right size, but not a hello
        peer.write_all(&frame).unwrap();
        // The ack is written before the connection is closed.
        h.pump_until(|h| h.conns.seq == 1 && h.conns.map.is_empty());
        let ack = read_hello_ack(&mut peer);
        assert_eq!(ack.result, HelloResult::Rejected);
        let mut rest = [0u8; 8];
        let closed = match peer.read(&mut rest) {
            Ok(0) => true,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
            other => panic!("expected EOF after the rejected ack, got {:?}", other),
        };
        assert!(closed, "connection is closed after a rejected hello");
        assert!(h.slots.entries.is_empty(), "no slot for a rejected hello");
        assert!(h.ctx.peers.lock().unwrap().is_empty(), "no peer for a rejected hello");
        assert_eq!(h.conns.awaiting_count, 0);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn hello_registers_an_unknown_sender_and_answers_with_its_key() {
        use crate::hello::HelloResult;
        use std::ffi::CString;
        use std::io::Write;
        let mut h = Harness::new();
        h.ctx.listener_topic.lock().unwrap().insert(7, Arc::new(CString::new("topic7").unwrap()));

        // Nothing is known about this sender: its hello is what registers it.
        let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
        peer.write_all(&hello_frame(1)).unwrap();
        h.pump_until(|h| {
            h.conns.map.len() == 1 && h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. }))
        });

        let key = h.ctx.db.lock().unwrap_or_else(|e| e.into_inner())
            .register_sender_hello(&sender_name(1), "sender_under_test", "")
            .unwrap();
        assert_eq!(h.slots.entries.len(), 1, "one slot for the sender");
        assert!(h.slots.entries.contains_key(&key));
        assert_eq!(h.ctx.peers.lock().unwrap().len(), 1);
        let ack = read_hello_ack(&mut peer);
        assert_eq!(ack.result, HelloResult::Ok);
        assert_eq!(ack.key, key, "the ack names the key the slot is bound to");
        assert_eq!(ack.name(), "listener_conns_test");
        assert_eq!(ack.topics, vec![(7, "topic7".to_string())]);

        // Reconnect from another port: same sender, same key, same slot.
        let mut again = std::net::TcpStream::connect(h.addr()).unwrap();
        again.write_all(&hello_frame(1)).unwrap();
        h.pump_until(|h| {
            h.conns.map.len() == 2 && h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. }))
        });
        assert_eq!(read_hello_ack(&mut again).key, key);
        assert_eq!(h.slots.entries.len(), 1, "a reconnect reuses the slot");
        assert_eq!(h.ctx.peers.lock().unwrap().len(), 1);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn store_error_on_hello_registration_closes_connection_without_slot() {
        use std::io::Read;
        let dir = std::env::temp_dir().join(format!(
            "liner_listener_hello_err_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("store.db");
        let ctx = ReadCtx {
            peers: Arc::new(Mutex::new(Vec::new())),
            db: Arc::new(Mutex::new(
                crate::store::sqlite::Sqlite::new("listener_conns_test", db_path.to_str().unwrap())
                    .unwrap(),
            )),
            receive_thread_cvar: Arc::new((Mutex::new(false), Condvar::new())),
            internal_topic_key: Arc::new(AtomicI32::new(-1)),
            listener_topic: Arc::new(Mutex::new(HashMap::new())),
            status_emitter: StatusEmitter::new(),
        };
        // A file DB (so a second connection can reach it), with the registration's table gone.
        rusqlite::Connection::open(&db_path)
            .unwrap()
            .execute_batch("DROP TABLE conn_sender")
            .unwrap();

        let mut h = Harness::from_ctx(ctx);
        let mut peer = connect_and_send(h.addr(), 43, 1);

        // The failure is reported on the socket, then the connection is closed.
        h.pump_until(|h| h.conns.seq == 1 && h.conns.map.is_empty());
        assert_eq!(read_hello_ack(&mut peer).result, crate::hello::HelloResult::StoreError);
        peer.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
        let mut buf = [0u8; 16];
        let closed = match peer.read(&mut buf[..]) {
            Ok(0) => true,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
            other => panic!("expected EOF after the store-error ack, got {:?}", other),
        };
        assert!(closed);

        assert!(h.slots.entries.is_empty(), "no slot when the hello registration fails");
        assert!(h.ctx.peers.lock().unwrap().is_empty(), "no peer when the hello registration fails");
        assert_eq!(h.conns.awaiting_count, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn awaiting_key_connection_evicted_after_handshake_timeout() {
        use std::io::{Read, Write};
        let mut h = Harness::with_senders(&[42]);

        // One bound connection (must survive eviction) and one silent awaiting-key connection.
        let _bound = connect_and_send(h.addr(), 42, 1);
        h.pump_until(|h| h.received(42) == vec![1]);
        assert!(
            h.conns.next_handshake_timeout().is_none(),
            "bound connections do not arm handshake timeout"
        );

        let mut silent = std::net::TcpStream::connect(h.addr()).unwrap();
        silent.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        silent.write_all(&[0, 0, 0]).unwrap();
        h.pump_until(|h| h.conns.map.len() == 2);
        assert_eq!(h.conns.awaiting_count, 1);

        let timeout = h.conns.next_handshake_timeout().expect("awaiting-key timeout");
        assert!(timeout <= Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS));

        // Backdate accepted_at past the handshake limit to avoid a 10 s wall-clock wait.
        let expired = std::time::Instant::now()
            - Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS + 100);
        for conn in h.conns.map.values_mut() {
            if let Conn::AwaitingHello { accepted_at, .. } = conn {
                *accepted_at = expired;
            }
        }
        assert_eq!(h.conns.next_handshake_timeout(), Some(Duration::ZERO));

        h.conns.evict_expired_handshakes(&h.poll);

        assert_eq!(h.conns.map.len(), 1, "only the bound connection should remain");
        assert_eq!(h.conns.awaiting_count, 0, "evicted handshakes must decrement awaiting_count");
        assert!(h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. })));
        assert!(h.conns.next_handshake_timeout().is_none());

        let mut buf = [0u8; 8];
        let closed = match silent.read(&mut buf) {
            Ok(0) => true,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
            other => panic!("expected EOF or ConnectionReset for evicted peer, got {:?}", other),
        };
        assert!(closed);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn frame_of_wrong_size_drops_awaiting_hello_connection() {
        use std::io::{Read, Write};
        let mut h = Harness::with_senders(&[42]);

        let _bound = connect_and_send(h.addr(), 42, 1);
        h.pump_until(|h| h.received(42) == vec![1]);

        // Header whose length field is `'GET '` (~1.1 GiB): an HTTP request, not a hello.
        let mut probe = std::net::TcpStream::connect(h.addr()).unwrap();
        probe.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        probe.write_all(b"GET").unwrap();
        h.pump_until(|h| h.conns.map.len() == 2);
        assert_eq!(h.conns.awaiting_count, 1);

        probe.write_all(b" / HTTP/1.1KEY!").unwrap();
        h.pump_until(|h| h.conns.map.len() == 1);

        assert!(h.conns.map.values().all(|c| matches!(c, Conn::Bound { .. })));
        assert_eq!(h.conns.awaiting_count, 0, "dropped handshake must release its slot");
        assert!(
            h.conns.next_handshake_timeout().is_none(),
            "dropped handshake must not arm handshake timeout"
        );

        let mut buf = [0u8; 8];
        let closed = match probe.read(&mut buf) {
            Ok(0) => true,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
            other => panic!("expected EOF or ConnectionReset for a wrong-size first frame, got {:?}", other),
        };
        assert!(closed);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn awaiting_key_handshakes_capped_at_limit() {
        use std::io::{Read, Write};
        let mut h = Harness::with_senders(&[42]);

        let total = 260usize;
        let mut clients: Vec<std::net::TcpStream> = Vec::with_capacity(total);
        for i in 0..total {
            let s = std::net::TcpStream::connect(h.addr()).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            clients.push(s);
            // The listener is pumped by hand here, so take each connection in as it comes:
            // once the kernel's listen queue is full it drops new connects, and they time out
            // (CI runners) instead of waiting in the queue.
            let accepted = i + 1;
            h.pump_until(|h| h.conns.seq >= accepted);
        }
        assert_eq!(h.conns.map.len(), 256, "awaiting-key connections must be capped at 256");
        assert_eq!(h.conns.awaiting_count, 256);

        // The 4 oldest silent connections must have been evicted and closed.
        let mut buf = [0u8; 8];
        for (i, c) in clients.iter_mut().take(4).enumerate() {
            let closed = match c.read(&mut buf) {
                Ok(0) => true,
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
                other => panic!("expected evicted client #{} closed, got {:?}", i, other),
            };
            assert!(closed);
        }

        // The newest connection must still be accepted and able to complete its handshake.
        let mut hello_then_frame = hello_frame(42);
        hello_then_frame.extend_from_slice(&wire_frame(42, 1));
        clients.last_mut().unwrap().write_all(&hello_then_frame).unwrap();
        h.pump_until(|h| h.received(42) == vec![1]);
        assert_eq!(h.conns.awaiting_count, 255);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn awaiting_key_count_decrements_on_peer_drop() {
        let mut h = Harness::new();
        let peer = std::net::TcpStream::connect(h.addr()).unwrap();
        h.pump_until(|h| h.conns.map.len() == 1);
        assert_eq!(h.conns.awaiting_count, 1);

        // Close before the hello frame is complete: the drop must decrement awaiting_count.
        drop(peer);
        h.pump_until(|h| h.conns.map.is_empty());
        assert_eq!(h.conns.awaiting_count, 0);
        assert!(h.conns.next_handshake_timeout().is_none());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn read_conn_oversized_frame_defers_cursor_until_receive_thread() {
        use std::io::Write;
        use std::sync::atomic::AtomicUsize;

        struct MaxSizeGuard(usize);
        impl Drop for MaxSizeGuard {
            fn drop(&mut self) {
                settings::set_max_message_size(self.0);
            }
        }

        fn raw_wire_frame(number_mess: u64, connection_key: i32, key: i32, payload: &[u8]) -> Vec<u8> {
            let body_len = (8 + 4 + 4 + 1 + 4 + payload.len()) as u32;
            let mut out = Vec::with_capacity(4 + body_len as usize);
            out.extend_from_slice(&body_len.to_be_bytes());
            out.extend_from_slice(&number_mess.to_be_bytes());
            out.extend_from_slice(&connection_key.to_be_bytes());
            out.extend_from_slice(&key.to_be_bytes());
            out.push(0u8);
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(payload);
            out
        }

        struct StopCtx {
            is_close: Arc<AtomicBool>,
            received: Mutex<Vec<String>>,
            calls: AtomicUsize,
        }

        extern "C" fn stop_on_first_cb(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            size: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const StopCtx) };
            let s = String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(data, size) }).into_owned();
            ctx.received.lock().unwrap().push(s);
            if ctx.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                ctx.is_close.store(true, Ordering::Release);
            }
        }

        let _limit_lock = settings::test_limits_lock();
        let _guard = MaxSizeGuard(settings::max_message_size());
        assert!(settings::set_max_message_size(1024));

        let mut h = Harness::with_senders(&[42]);
        let mut s = std::net::TcpStream::connect(h.addr()).unwrap();
        s.write_all(&hello_frame(42)).unwrap();
        s.write_all(&raw_wire_frame(1, 42, 7, b"m1")).unwrap();
        s.write_all(&raw_wire_frame(2, 42, 7, b"m2")).unwrap();
        s.write_all(&raw_wire_frame(3, 42, 7, b"m3")).unwrap();
        s.write_all(&raw_wire_frame(4, 42, 7, &vec![b'X'; 2048])).unwrap();

        h.pump_until(|h| {
            let peers = h.ctx.peers.lock().unwrap();
            peers.iter().any(|p| p.connection_key == 42 && p.state.lock().unwrap().messages.len() >= 4)
        });

        // read_conn must have queued DroppedOversized(#4) without advancing DB/slot cursor yet.
        assert_eq!(
            h.ctx.db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap_or(0),
            0,
            "read_conn must not advance DB cursor before receive_thread delivers #1..#3"
        );
        let slot = h.ctx.peers.lock().unwrap().iter().find(|p| p.connection_key == 42).unwrap().clone();
        {
            let st = slot.state.lock().unwrap();
            assert_eq!(st.last_mess_num, 0);
            assert_eq!(st.messages.len(), 4);
            assert!(matches!(st.messages[3], QueuedFrame::DroppedOversized { number_mess: 4 }));
        }

        // Now run do_receive_cb stopping right after #1: DB cursor must stay at #1, not #4.
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("rx_topic"))])));
        let no_internal = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));
        let stop_ctx = StopCtx {
            is_close: is_close.clone(),
            received: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        };
        let udata = UData((&stop_ctx as *const StopCtx) as *mut libc::c_void);
        let mut buff = Vec::new();
        let mut scratch = Vec::new();

        do_receive_cb(
            &h.ctx.peers,
            &listener_topic,
            &no_internal,
            &is_close,
            Some(&h.ctx.db),
            None,
            stop_on_first_cb,
            &mut buff,
            &mut scratch,
            &udata,
        );

        assert_eq!(*stop_ctx.received.lock().unwrap(), vec!["m1".to_string()]);
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 1);
        assert!(
            h.ctx.db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap_or(0) <= 1,
            "DB cursor must not jump to #4 on mid-batch stop after read_conn"
        );
        drop(s);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn internal_channel_messages_do_not_advance_last_mess_num() {
        use std::io::Write;
        let mut h = Harness::with_senders(&[10]);
        let internal_key = 99;
        h.ctx.internal_topic_key.store(internal_key, Ordering::Relaxed);

        let make_frame = |ck: i32, topic_key: i32, number: u64, at_least_once: bool| {
            let mempool = Arc::new(Mutex::new(Mempool::new()));
            let msg = Message::new(mempool.clone(), ck, topic_key, number, b"p", at_least_once).unwrap();
            let mut wire = Vec::new();
            assert!(msg.to_stream(&mempool, &mut wire));
            wire
        };

        let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
        // Best-effort internal event with a high number must not advance the ack cursor
        // or cause a subsequent lower-numbered app message to be dropped.
        peer.write_all(&hello_frame(10)).unwrap();
        peer.write_all(&make_frame(10, internal_key, 100, false)).unwrap();
        peer.write_all(&make_frame(10, 1, 5, false)).unwrap();
        h.pump_until(|h| h.received(10) == vec![100, 5]);

        let mut topics: HashMap<i32, Arc<CString>> = HashMap::new();
        topics.insert(internal_key, Arc::new(CString::new("__#internal_channel").unwrap()));
        topics.insert(1, Arc::new(CString::new("app").unwrap()));
        let listener_topic = Arc::new(Mutex::new(topics));

        extern "C" fn noop_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            _udata: *mut libc::c_void,
        ) {}

        let is_close = Arc::new(AtomicBool::new(false));
        let mut buff_data = Vec::new();
        let mut decomp_scratch = Vec::new();
        do_receive_cb(
            &h.ctx.peers,
            &listener_topic,
            &h.ctx.internal_topic_key,
            &is_close,
            None,
            None,
            noop_cb,
            &mut buff_data,
            &mut decomp_scratch,
            &UData::null(),
        );

        let slot = h.ctx.peers.lock().unwrap()[0].clone();
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 5);

        // Durable internal event (e.g. subscribed/unsubscribed, at_least_once = true)
        // must advance the ack cursor in both read_conn (replay filter) and do_receive_cb.
        peer.write_all(&make_frame(10, internal_key, 100, true)).unwrap();
        h.pump_until(|h| h.received(10) == vec![100]);
        do_receive_cb(
            &h.ctx.peers,
            &listener_topic,
            &h.ctx.internal_topic_key,
            &is_close,
            None,
            None,
            noop_cb,
            &mut buff_data,
            &mut decomp_scratch,
            &UData::null(),
        );
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 100);

        // Verify read_conn's replay cursor also advanced to 100: #50 is dropped, #101 passes.
        peer.write_all(&make_frame(10, 1, 50, false)).unwrap();
        peer.write_all(&make_frame(10, 1, 101, false)).unwrap();
        h.pump_until(|h| h.received(10) == vec![101]);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn ping_between_data_frames_is_answered_with_the_same_frame() {
        use std::io::{Read, Write};
        let mut h = Harness::with_senders(&[10]);
        let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        peer.write_all(&hello_frame(10)).unwrap();
        // The harness pumps the poll loop by hand: nothing answers the hello until it runs.
        h.pump_until(|h| h.slots.entries.contains_key(&10));
        read_hello_ack(&mut peer);
        let ping = crate::hello::ping_frame().to_vec();

        // Cut in the middle, as a TCP may deliver it, between two data frames.
        peer.write_all(&wire_frame(10, 1)).unwrap();
        peer.write_all(&ping[..1]).unwrap();
        h.pump_until(|h| h.received(10) == vec![1]);
        peer.write_all(&ping[1..]).unwrap();
        peer.write_all(&wire_frame(10, 2)).unwrap();
        h.pump_until(|h| h.received(10) == vec![1, 2]);

        let mut pong = vec![0u8; ping.len()];
        peer.read_exact(&mut pong)
            .expect("the pong follows the ping");
        assert_eq!(pong, ping);
        assert_eq!(
            h.slots.entries[&10].cursor, 2,
            "a ping is no message: the replay cursor belongs to the data frames alone"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_skips_status_callback_when_closed() {
        use std::sync::atomic::AtomicUsize;
        use crate::store::sqlite::Sqlite;

        extern "C" fn count_status_cb(
            _kind: libc::c_int,
            _topic: *const libc::c_char,
            _peer: *const libc::c_char,
            _message: *const libc::c_char,
            udata: *mut libc::c_void,
        ) {
            let calls = unsafe { &*(udata as *const AtomicUsize) };
            calls.fetch_add(1, Ordering::SeqCst);
        }

        let db_path = std::env::temp_dir().join(format!(
            "liner_status_close_test_{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);
        let db_str = db_path.to_str().unwrap().to_string();
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            Sqlite::new("status_close_test", &db_str).unwrap(),
        ));
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute("DROP TABLE conn_mess_number", []).unwrap();
        }

        let slot = PeerSlot::new(42);
        {
            let mut s = slot.state.lock().unwrap();
            s.sender_topic = topic_cstring("s");
            s.last_mess_num = 7;
            s.last_mess_num_saved = 5;
        }
        let peers: PeerList = Arc::new(Mutex::new(vec![slot]));

        let calls = AtomicUsize::new(0);
        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(count_status_cb),
            UData(&calls as *const AtomicUsize as *mut libc::c_void),
        );

        let closed = Arc::new(AtomicBool::new(true));
        update_last_mess_number(&peers, &db, &emitter, &closed);
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        let open = Arc::new(AtomicBool::new(false));
        update_last_mess_number(&peers, &db, &emitter, &open);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(format!("{}-wal", db_str));
        let _ = std::fs::remove_file(format!("{}-shm", db_str));
    }

    #[test]
    fn do_receive_cb_stops_mid_batch_when_closed_in_callback() {
        use std::sync::atomic::AtomicUsize;

        struct StopCtx {
            is_close: Arc<AtomicBool>,
            calls: AtomicUsize,
        }

        extern "C" fn stop_on_first_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const StopCtx) };
            ctx.calls.fetch_add(1, Ordering::SeqCst);
            ctx.is_close.store(true, Ordering::Release);
        }

        let slot = test_peer_slot("peer");
        {
            let mut st = slot.state.lock().unwrap();
            for num in 1..=3 {
                let m = Message::new(slot.mempool.clone(), 1, 7, num, b"payload", true).unwrap();
                st.messages.push(QueuedFrame::Message(m));
            }
        }
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let mut topics = HashMap::new();
        topics.insert(7, topic_cstring("app"));
        let listener_topic = Arc::new(Mutex::new(topics));
        let no_internal = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));
        let ctx = StopCtx {
            is_close: is_close.clone(),
            calls: AtomicUsize::new(0),
        };
        let udata = unsafe { udata_from_ptr(&ctx as *const StopCtx as *mut libc::c_void) };
        let mut buff = Vec::new();
        let mut scratch = Vec::new();

        do_receive_cb(
            &peers,
            &listener_topic,
            &no_internal,
            &is_close,
            None,
            None,
            stop_on_first_cb,
            &mut buff,
            &mut scratch,
            &udata,
        );

        assert_eq!(ctx.calls.load(Ordering::SeqCst), 1);
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 1);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn listener_drop_from_receive_cb_does_not_panic_self_join() {
        use std::io::Write;
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use crate::store::sqlite::Sqlite;

        struct Ctx {
            listener: Mutex<Option<Listener>>,
            done: AtomicBool,
            calls: AtomicUsize,
        }

        extern "C" fn drop_self_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            ctx.calls.fetch_add(1, Ordering::SeqCst);
            let l = ctx.listener.lock().unwrap().take();
            drop(l);
            ctx.done.store(true, Ordering::SeqCst);
        }

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            Sqlite::new("drop_self_test", ":memory:").unwrap(),
        ));
        register_sender_db(&db, 77);
        let topic_key = db.lock().unwrap().get_topic_key("app").unwrap();
        let mut subs = HashMap::new();
        subs.insert(topic_key, "app".to_string());

        let tcp_listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = tcp_listener.local_addr().unwrap();

        let ctx = Arc::new(Ctx {
            listener: Mutex::new(None),
            done: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        });
        let udata = UData(Arc::as_ptr(&ctx) as *mut libc::c_void);
        let listener = Listener::new(
            tcp_listener,
            db,
            "drop_self_src",
            &subs,
            drop_self_cb,
            udata,
            StatusEmitter::new(),
        )
        .unwrap();
        *ctx.listener.lock().unwrap() = Some(listener);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut wire = hello_frame(77);
        for num in 1..=3 {
            let msg = Message::new(mempool.clone(), 77, topic_key, num, b"hi", false).unwrap();
            assert!(msg.to_stream(&mempool, &mut wire));
        }
        let mut peer = std::net::TcpStream::connect(addr).unwrap();
        peer.write_all(&wire).unwrap();

        let start = std::time::Instant::now();
        while !ctx.done.load(Ordering::SeqCst) && start.elapsed() < Duration::from_secs(3) {
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(50));
        assert!(ctx.done.load(Ordering::SeqCst), "receive_cb should complete without self-join panic");
        assert_eq!(ctx.calls.load(Ordering::SeqCst), 1, "remaining frames in batch must not be delivered after drop");
        assert!(ctx.listener.lock().unwrap().is_none());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn listener_drop_from_callback_skips_status_callback_on_final_flush_error() {
        use std::io::Write;
        use std::sync::atomic::AtomicUsize;
        use crate::store::sqlite::Sqlite;

        struct TempDbGuard(String);
        impl Drop for TempDbGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
                let _ = std::fs::remove_file(format!("{}-wal", self.0));
                let _ = std::fs::remove_file(format!("{}-shm", self.0));
            }
        }

        struct Ctx {
            listener: Mutex<Option<Listener>>,
            status_after_close: AtomicUsize,
            receive: AtomicUsize,
            closing: AtomicBool,
            done: AtomicBool,
            db_path: String,
        }

        extern "C" fn status_cb(
            _kind: libc::c_int,
            _topic: *const libc::c_char,
            _peer: *const libc::c_char,
            _message: *const libc::c_char,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            if ctx.closing.load(Ordering::SeqCst) {
                ctx.status_after_close.fetch_add(1, Ordering::SeqCst);
            }
        }

        extern "C" fn receive_cb(
            _to: *const libc::c_char,
            _from: *const libc::c_char,
            _data: *const u8,
            _dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const Ctx) };
            ctx.receive.fetch_add(1, Ordering::SeqCst);
            if let Ok(conn) = rusqlite::Connection::open(&ctx.db_path) {
                let _ = conn.execute("DROP TABLE conn_mess_number", []);
            }
            ctx.closing.store(true, Ordering::SeqCst);
            let l = ctx.listener.lock().unwrap().take();
            drop(l);
            ctx.done.store(true, Ordering::SeqCst);
        }

        let db_path = std::env::temp_dir().join(format!(
            "liner_listener_drop_final_flush_status_{}.sqlite",
            std::process::id()
        ));
        let db_str = db_path.to_str().unwrap().to_string();
        let _cleanup = TempDbGuard(db_str.clone());
        let _ = std::fs::remove_file(&db_path);

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            Sqlite::new("drop_flush_status", &db_str).unwrap(),
        ));
        register_sender_db(&db, 77);
        let topic_key = db.lock().unwrap().get_topic_key("app").unwrap();
        let mut subs = HashMap::new();
        subs.insert(topic_key, "app".to_string());

        let tcp_listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = tcp_listener.local_addr().unwrap();

        let ctx = Arc::new(Ctx {
            listener: Mutex::new(None),
            status_after_close: AtomicUsize::new(0),
            receive: AtomicUsize::new(0),
            closing: AtomicBool::new(false),
            done: AtomicBool::new(false),
            db_path: db_str,
        });
        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(status_cb),
            UData(Arc::as_ptr(&ctx) as *mut libc::c_void),
        );
        let listener = Listener::new(
            tcp_listener,
            db.clone(),
            "drop_flush_status_src",
            &subs,
            receive_cb,
            UData(Arc::as_ptr(&ctx) as *mut libc::c_void),
            emitter,
        )
        .unwrap();
        *ctx.listener.lock().unwrap() = Some(listener);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mempool.clone(), 77, topic_key, 1, b"hi", true).unwrap();
        let mut wire = hello_frame(77);
        assert!(msg.to_stream(&mempool, &mut wire));
        let mut peer = std::net::TcpStream::connect(addr).unwrap();
        peer.write_all(&wire).unwrap();

        let start = std::time::Instant::now();
        while !ctx.done.load(Ordering::SeqCst) && start.elapsed() < Duration::from_secs(3) {
            thread::sleep(Duration::from_millis(10));
        }
        // Allow the listener thread to complete its final ack flush and exit.
        thread::sleep(Duration::from_millis(200));

        assert!(ctx.done.load(Ordering::SeqCst));
        assert_eq!(ctx.receive.load(Ordering::SeqCst), 1);
        assert!(ctx.listener.lock().unwrap().is_none());
        assert!(
            db.lock()
                .unwrap()
                .set_last_mess_number_from_listener(77, 0, 1)
                .is_err(),
            "conn_mess_number should be dropped so final flush hits a store error"
        );
        assert_eq!(
            ctx.status_after_close.load(Ordering::SeqCst),
            0,
            "final flush error after drop must not invoke status callback"
        );
    }

    #[test]
    fn poisoned_peers_and_slot_state_recover_delivery() {
        let slot = PeerSlot::new(42);
        slot.state.lock().unwrap().sender_topic = topic_cstring("tx_topic");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));

        // Poison both `peers` and `slot.state`.
        let peers_p = peers.clone();
        assert!(thread::spawn(move || {
            let _g = peers_p.lock().unwrap();
            panic!("poison peers");
        })
        .join()
        .is_err());
        let slot_p = slot.clone();
        assert!(thread::spawn(move || {
            let _g = slot_p.state.lock().unwrap();
            panic!("poison slot.state");
        })
        .join()
        .is_err());
        assert!(peers.is_poisoned());
        assert!(slot.state.is_poisoned());

        let cvar = Arc::new((Mutex::new(false), Condvar::new()));
        let mut batch = vec![
            QueuedFrame::Message(Message::new(slot.mempool.clone(), 42, 7, 1, b"m1", true).unwrap()),
            QueuedFrame::Message(Message::new(slot.mempool.clone(), 42, 7, 2, b"m2", true).unwrap()),
        ];
        flush_received_messages(&slot, &mut batch, &cvar);
        assert!(has_pending_messages(&peers));

        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("rx_topic"))])));
        let internal_key = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));
        let seen = Mutex::new(Vec::<String>::new());

        extern "C" fn cb_collect(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let payload = unsafe { std::slice::from_raw_parts(data, dsize) };
            let text = String::from_utf8_lossy(payload).into_owned();
            let seen = unsafe { &*(udata as *const Mutex<Vec<String>>) };
            seen.lock().unwrap().push(text);
        }

        let mut buff = vec![0u8; 256];
        let mut decomp = Vec::new();
        do_receive_cb(
            &peers,
            &listener_topic,
            &internal_key,
            &is_close,
            None,
            None,
            cb_collect,
            &mut buff,
            &mut decomp,
            &UData((&seen as *const Mutex<Vec<String>>) as *mut libc::c_void),
        );

        assert_eq!(*seen.lock().unwrap(), vec!["m1".to_string(), "m2".to_string()]);
        assert_eq!(
            slot.state.lock().unwrap_or_else(|e| e.into_inner()).last_mess_num,
            2
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_peers_and_slot_state_recover_session_and_ack() {
        let ctx = test_ctx();
        register_sender(&ctx, 42);
        let peers_p = ctx.peers.clone();
        assert!(thread::spawn(move || {
            let _g = peers_p.lock().unwrap();
            panic!("poison peers");
        })
        .join()
        .is_err());
        let db_p = ctx.db.clone();
        assert!(thread::spawn(move || {
            let _g = db_p.lock().unwrap();
            panic!("poison db");
        })
        .join()
        .is_err());
        assert!(ctx.peers.is_poisoned());
        assert!(ctx.db.is_poisoned());

        let mut slots = Slots::default();
        let hello = crate::hello::Hello::new(&sender_name(42), "sender_under_test", "", 42).unwrap();
        let (slot, start) = slots.attach(&hello, &ctx).expect("registered sender");
        assert!(matches!(start, SessionStart::Ready));
        assert_eq!(
            ctx.peers.lock().unwrap_or_else(|e| e.into_inner()).len(),
            1
        );

        let slot_p = slot.clone();
        assert!(thread::spawn(move || {
            let _g = slot_p.state.lock().unwrap();
            panic!("poison slot.state");
        })
        .join()
        .is_err());
        assert!(slot.state.is_poisoned());

        let mut cursor = 0;
        let start2 = start_session(&slot, &mut cursor, &ctx);
        assert!(matches!(start2, SessionStart::Ready));

        {
            let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            st.last_mess_num = 5;
        }
        let is_close = Arc::new(AtomicBool::new(false));
        update_last_mess_number(&ctx.peers, &ctx.db, &ctx.status_emitter, &is_close);
        assert_eq!(
            slot.state.lock().unwrap_or_else(|e| e.into_inner()).last_mess_num_saved,
            5
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_receive_thread_cvar_stays_alive_and_exits_cleanly() {
        extern "C" fn noop_cb(
            _to: *const i8,
            _from: *const i8,
            _data: *const u8,
            _dsize: usize,
            _udata: *mut libc::c_void,
        ) {
        }

        let ctx = test_ctx();
        let tcp = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut listener = Listener::new(
            tcp,
            ctx.db,
            "rx_cvar_poison",
            &HashMap::new(),
            noop_cb,
            UData::null(),
            StatusEmitter::new(),
        )
        .expect("Listener::new");

        let cvar_p = listener.receive_thread_cvar.clone();
        assert!(thread::spawn(move || {
            let _g = cvar_p.0.lock().unwrap();
            panic!("poison receive_thread_cvar");
        })
        .join()
        .is_err());
        assert!(listener.receive_thread_cvar.0.is_poisoned());

        receive_thread_notify(&listener.receive_thread_cvar);
        thread::sleep(Duration::from_millis(80));
        assert!(
            listener.is_alive.load(Ordering::Acquire),
            "receive_thread must stay alive with poisoned receive_thread_cvar"
        );

        listener.is_close.store(true, Ordering::Release);
        receive_thread_notify(&listener.receive_thread_cvar);
        let handle = listener.receive_thread.take().expect("receive_thread");
        assert!(
            handle.join().is_ok(),
            "receive_thread must exit cleanly without panicking"
        );
    }

    #[test]
    fn do_receive_cb_drops_oversized_zstd_advances_cursor_and_emits_status() {
        use std::ffi::{CStr, CString};
        use crate::status::LNR_LISTENER_STORE_ERROR;

        struct MaxSizeGuard(usize);
        impl Drop for MaxSizeGuard {
            fn drop(&mut self) {
                settings::set_max_message_size(self.0);
            }
        }

        let _limit_lock = settings::test_limits_lock();
        let _guard = MaxSizeGuard(settings::max_message_size());

        // Compress a payload larger than compress_threshold while limit is still large; wire size is tiny.
        let slot = PeerSlot::new(11);
        let m1 = Message::new(slot.mempool.clone(), 11, 7, 1, b"ok1", false).unwrap();
        let big = vec![0u8; settings::compress_threshold() + 2048];
        let m2 = Message::new(slot.mempool.clone(), 11, 7, 2, &big, true).unwrap();
        let m3 = Message::new(slot.mempool.clone(), 11, 7, 3, b"ok3", false).unwrap();
        // Trailing dropped frame ensures the cursor advances on the dropped frame itself,
        // not merely because of a following valid message.
        let m4 = Message::new(slot.mempool.clone(), 11, 7, 4, &big, true).unwrap();
        {
            let mut st = slot.state.lock().unwrap();
            st.messages.push(QueuedFrame::Message(m1));
            st.messages.push(QueuedFrame::Message(m2));
            st.messages.push(QueuedFrame::Message(m3));
            st.messages.push(QueuedFrame::Message(m4));
        }

        // Now lower max_message_size below decompressed length of m2.
        assert!(settings::set_max_message_size(1024));

        let peers: Arc<Mutex<Vec<Arc<PeerSlot>>>> = Arc::new(Mutex::new(vec![slot.clone()]));
        let mut topic_map = HashMap::new();
        topic_map.insert(7, Arc::new(CString::new("listener_drop_zstd").unwrap()));
        let listener_topic = Arc::new(Mutex::new(topic_map));
        let internal_key = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));

        let received = Mutex::new(Vec::<String>::new());
        let statuses = Mutex::new(Vec::<(i32, String)>::new());

        extern "C" fn cb_collect(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let payload = unsafe { std::slice::from_raw_parts(data, dsize) };
            let text = String::from_utf8_lossy(payload).into_owned();
            let seen = unsafe { &*(udata as *const Mutex<Vec<String>>) };
            seen.lock().unwrap().push(text);
        }

        extern "C" fn status_collect(
            kind: i32,
            _topic: *const i8,
            _peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let msg = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String)>>) };
            list.lock().unwrap().push((kind, msg));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(status_collect),
            UData((&statuses as *const Mutex<Vec<(i32, String)>>) as *mut libc::c_void),
        );

        let mut buff = vec![0u8; 256];
        let mut decomp = Vec::new();
        do_receive_cb(
            &peers,
            &listener_topic,
            &internal_key,
            &is_close,
            None,
            Some(&emitter),
            cb_collect,
            &mut buff,
            &mut decomp,
            &UData((&received as *const Mutex<Vec<String>>) as *mut libc::c_void),
        );

        assert_eq!(*received.lock().unwrap(), vec!["ok1".to_string(), "ok3".to_string()]);
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 4);
        let st_list = statuses.lock().unwrap();
        assert_eq!(st_list.len(), 2, "expected 2 dropped-frame statuses, got {:?}", *st_list);
        assert_eq!(st_list[0].0, LNR_LISTENER_STORE_ERROR);
        assert!(st_list[0].1.contains("#2"), "unexpected status msg: {}", st_list[0].1);
        assert_eq!(st_list[1].0, LNR_LISTENER_STORE_ERROR);
        assert!(st_list[1].1.contains("#4"), "unexpected status msg: {}", st_list[1].1);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn oversized_wire_frame_advances_cursor_emits_status_and_allows_subsequent_delivery() {
        use std::ffi::CStr;
        use std::io::Write;
        use std::net::TcpStream;
        use crate::status::LNR_LISTENER_STORE_ERROR;

        struct MaxSizeGuard(usize);
        impl Drop for MaxSizeGuard {
            fn drop(&mut self) {
                settings::set_max_message_size(self.0);
            }
        }

        fn raw_wire_frame(number_mess: u64, connection_key: i32, key: i32, payload: &[u8]) -> Vec<u8> {
            let body_len = (8 + 4 + 4 + 1 + 4 + payload.len()) as u32;
            let mut out = Vec::with_capacity(4 + body_len as usize);
            out.extend_from_slice(&body_len.to_be_bytes());
            out.extend_from_slice(&number_mess.to_be_bytes());
            out.extend_from_slice(&connection_key.to_be_bytes());
            out.extend_from_slice(&key.to_be_bytes());
            out.push(0u8);
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(payload);
            out
        }

        let _limit_lock = settings::test_limits_lock();
        let _guard = MaxSizeGuard(settings::max_message_size());
        assert!(settings::set_max_message_size(1024));

        let ctx = test_ctx();
        register_sender(&ctx, 42);
        let db = ctx.db.clone();
        let tcp = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = tcp.local_addr().unwrap();

        let received = Box::new(Mutex::new(Vec::<String>::new()));
        let received_ptr = &*received as *const Mutex<Vec<String>> as *mut libc::c_void;
        let statuses = Box::new(Mutex::new(Vec::<(i32, String)>::new()));
        let statuses_ptr = &*statuses as *const Mutex<Vec<(i32, String)>> as *mut libc::c_void;

        extern "C" fn cb_collect(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            dsize: usize,
            udata: *mut libc::c_void,
        ) {
            let payload = unsafe { std::slice::from_raw_parts(data, dsize) };
            let text = String::from_utf8_lossy(payload).into_owned();
            let seen = unsafe { &*(udata as *const Mutex<Vec<String>>) };
            seen.lock().unwrap().push(text);
        }

        extern "C" fn status_collect(
            kind: i32,
            _topic: *const i8,
            _peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let msg = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String)>>) };
            list.lock().unwrap().push((kind, msg));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(status_collect), UData(statuses_ptr));

        let mut keys = HashMap::new();
        keys.insert(7i32, "sender_oversize".to_string());

        let listener = Listener::new(
            tcp,
            db.clone(),
            "listener_oversize",
            &keys,
            cb_collect,
            UData(received_ptr),
            emitter,
        )
        .expect("Listener::new");

        // Case A: a frame that is not a hello as the FIRST frame of a new connection is not a
        // liner handshake: the listener drops the connection without binding a slot, so #2 and
        // the trailing #3 are both discarded and no status or cursor advance happens.
        {
            let oversized2 = raw_wire_frame(2, 42, 7, &vec![b'A'; 2048]);
            let ok3 = raw_wire_frame(3, 42, 7, b"same_tcp_after_first");
            let mut bad = TcpStream::connect(addr).unwrap();
            bad.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
            bad.write_all(&oversized2).unwrap();
            bad.write_all(&ok3).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            let closed = loop {
                match bad.read(&mut [0u8; 64]) {
                    Ok(0) => break true,
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break true,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) => {}
                    Ok(_) => {}
                    other => panic!("unexpected read on a dropped connection: {:?}", other),
                }
                if std::time::Instant::now() >= deadline {
                    break false;
                }
            };
            assert!(closed, "a first frame that is not a hello must close the connection");
        }
        assert!(received.lock().unwrap().is_empty(), "nothing may be delivered");
        assert!(statuses.lock().unwrap().is_empty(), "no status for a dropped handshake");
        assert!(db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap_or(0) < 2);

        // Bind a fresh connection with a valid #1: from now on an oversized frame belongs
        // to an established session. Case A': #2 exceeds max_message_size; listener drains
        // and drops #2 and delivers #3 on the SAME TCP connection.
        let mut s = TcpStream::connect(addr).unwrap();
        s.write_all(&hello_frame(42)).unwrap();
        s.write_all(&raw_wire_frame(1, 42, 7, b"bind")).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if received.lock().unwrap().len() == 1 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        {
            let oversized2 = raw_wire_frame(2, 42, 7, &vec![b'A'; 2048]);
            let ok3 = raw_wire_frame(3, 42, 7, b"same_tcp_after_first");
            s.write_all(&oversized2).unwrap();
            s.write_all(&ok3).unwrap();
        }

        // Case B: mid-stream oversized frame (#4, larger than BYTESTREAM_READ_BUFFER_SIZE so
        // it spans multiple reads) followed immediately by valid #5 on the SAME TCP stream,
        // then a trailing oversized frame (#6) to verify cursor persistence on the dropped frame.
        {
            let oversized4 = raw_wire_frame(4, 42, 7, &vec![b'B'; 20 * 1024]);
            let ok5 = raw_wire_frame(5, 42, 7, b"same_tcp_after_mid");
            let oversized6 = raw_wire_frame(6, 42, 7, &vec![b'C'; 2048]);
            s.write_all(&oversized4).unwrap();
            s.write_all(&ok5).unwrap();
            s.write_all(&oversized6).unwrap();
        }

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            let saved = db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap_or(0);
            if saved >= 6
                && received.lock().unwrap().len() >= 2
                && statuses.lock().unwrap().len() >= 3
            {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            *received.lock().unwrap(),
            vec![
                "bind".to_string(),
                "same_tcp_after_first".to_string(),
                "same_tcp_after_mid".to_string()
            ]
        );
        assert_eq!(db.lock().unwrap().get_last_mess_number_for_listener(42).unwrap(), 6);
        {
            let st = statuses.lock().unwrap();
            assert_eq!(st.len(), 3, "expected 3 dropped-frame statuses, got {:?}", *st);
            assert_eq!(st[1].0, LNR_LISTENER_STORE_ERROR);
            assert!(st[1].1.contains("#4"), "unexpected status msg: {}", st[1].1);
            assert_eq!(st[2].0, LNR_LISTENER_STORE_ERROR);
            assert!(st[2].1.contains("#6"), "unexpected status msg: {}", st[2].1);
        }
        drop(s);

        drop(listener);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn oversized_frame_after_valid_does_not_advance_cursor_on_mid_batch_stop() {
        use std::sync::atomic::AtomicUsize;

        struct StopCtx {
            is_close: Arc<AtomicBool>,
            received: Mutex<Vec<String>>,
            calls: AtomicUsize,
        }

        extern "C" fn stop_on_first_cb(
            _to: *const i8,
            _from: *const i8,
            data: *const u8,
            size: usize,
            udata: *mut libc::c_void,
        ) {
            let ctx = unsafe { &*(udata as *const StopCtx) };
            let s = String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(data, size) }).into_owned();
            ctx.received.lock().unwrap().push(s);
            let n = ctx.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                ctx.is_close.store(true, Ordering::Release);
            }
        }

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("oversized_mid_stop", ":memory:").unwrap(),
        ));
        let slot = test_peer_slot("peer_mid");
        let peers: PeerList = Arc::new(Mutex::new(vec![slot.clone()]));
        let listener_topic: Arc<Mutex<HashMap<i32, Arc<CString>>>> =
            Arc::new(Mutex::new(HashMap::from([(7, topic_cstring("rx_topic"))])));
        let no_internal = Arc::new(AtomicI32::new(-1));
        let is_close = Arc::new(AtomicBool::new(false));
        let ctx = StopCtx {
            is_close: is_close.clone(),
            received: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        };
        let udata = UData((&ctx as *const StopCtx) as *mut libc::c_void);
        let mut buff = Vec::new();
        let mut scratch = Vec::new();

        // Batch: valid #1, #2, #3 followed by oversized #4 in FIFO order.
        let initial_epoch = {
            let mut st = slot.state.lock().unwrap();
            st.messages.push(QueuedFrame::Message(
                Message::new(slot.mempool.clone(), 42, 7, 1, b"m1", true).unwrap(),
            ));
            st.messages.push(QueuedFrame::Message(
                Message::new(slot.mempool.clone(), 42, 7, 2, b"m2", true).unwrap(),
            ));
            st.messages.push(QueuedFrame::Message(
                Message::new(slot.mempool.clone(), 42, 7, 3, b"m3", true).unwrap(),
            ));
            st.messages.push(QueuedFrame::DroppedOversized { number_mess: 4 });
            st.epoch
        };

        do_receive_cb(
            &peers,
            &listener_topic,
            &no_internal,
            &is_close,
            Some(&db),
            None,
            stop_on_first_cb,
            &mut buff,
            &mut scratch,
            &udata,
        );

        assert_eq!(*ctx.received.lock().unwrap(), vec!["m1".to_string()]);
        {
            let st = slot.state.lock().unwrap();
            assert_eq!(st.last_mess_num, 1, "cursor must not jump to #4 on mid-batch stop");
            assert!(st.messages.is_empty(), "remaining queued frames must be drained");
        }
        let saved_after_stop = db
            .lock()
            .unwrap()
            .get_last_mess_number_for_listener(slot.connection_key)
            .unwrap_or(0);
        assert!(
            saved_after_stop <= 1,
            "DB cursor must not advance past #1 on mid-batch stop, got {}",
            saved_after_stop
        );

        // Resume and replay #2, #3, and oversized #4.
        is_close.store(false, Ordering::Release);
        {
            let mut st = slot.state.lock().unwrap();
            st.messages.push(QueuedFrame::Message(
                Message::new(slot.mempool.clone(), 42, 7, 2, b"m2", true).unwrap(),
            ));
            st.messages.push(QueuedFrame::Message(
                Message::new(slot.mempool.clone(), 42, 7, 3, b"m3", true).unwrap(),
            ));
            st.messages.push(QueuedFrame::DroppedOversized { number_mess: 4 });
        }

        do_receive_cb(
            &peers,
            &listener_topic,
            &no_internal,
            &is_close,
            Some(&db),
            None,
            stop_on_first_cb,
            &mut buff,
            &mut scratch,
            &udata,
        );

        assert_eq!(
            *ctx.received.lock().unwrap(),
            vec!["m1".to_string(), "m2".to_string(), "m3".to_string()]
        );
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 4);
        assert_eq!(
            db.lock()
                .unwrap()
                .get_last_mess_number_for_listener(slot.connection_key)
                .unwrap(),
            4
        );

        // Stale epoch must not mutate cursor or DB.
        slot.state.lock().unwrap().epoch = initial_epoch + 1;
        drop_oversized_frame(&slot, initial_epoch, 99, 4, Some(&db), None, &is_close);
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 4);
        assert_eq!(
            db.lock()
                .unwrap()
                .get_last_mess_number_for_listener(slot.connection_key)
                .unwrap(),
            4
        );
    }
}
