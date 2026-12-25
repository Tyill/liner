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
fn test_force_listener_new_error_load() -> bool {
    FORCE_LISTENER_NEW_ERR.with(|flag| flag.get())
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
mod tests;
// Test hooks for other modules' tests; without the `sqlite` feature some stay unused.
#[cfg(test)]
#[cfg_attr(not(feature = "sqlite"), allow(unused_imports))]
pub(crate) use tests::{
    test_force_listener_new_error, test_inject_listener_poll_err, test_inject_listener_recv_panic,
    test_inject_listener_stream_panic,
};
