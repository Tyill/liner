//! Status / error callback kinds and a thread-safe emitter for FFI callbacks.

use crate::UData;
use std::ffi::{CStr, CString};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// Peer registered / `run` (internal `client_connected`), related topic only.
pub const LNR_PEER_CONNECTED: i32 = 1;
/// Peer teardown (internal `client_disconnected`), related topic only.
pub const LNR_PEER_DISCONNECTED: i32 = 2;
/// Peer `subscribe` (internal `subscribed`), related topic only.
pub const LNR_PEER_SUBSCRIBED: i32 = 3;
/// Peer `unsubscribe` (internal `unsubscribed`), related topic only.
pub const LNR_PEER_UNSUBSCRIBED: i32 = 4;
/// Sender: TCP connect fail or stream close for a local route.
pub const LNR_SENDER_ROUTE_LOST: i32 = 5;
/// Sender: background store / DB error on send-reconnect / persist paths.
pub const LNR_SENDER_STORE_ERROR: i32 = 6;
/// Sender: background write/flush failure after an accepted send.
pub const LNR_SENDER_SEND_ERROR: i32 = 7;
/// Listener: background store / DB error on ack / lookup paths.
pub const LNR_LISTENER_STORE_ERROR: i32 = 8;
/// Sender: sync enqueue rejected because peer send queue is full (`max_send_queue`).
pub const LNR_SENDER_BUSY: i32 = 9;

/// Keys into the status detail message templates ([`status_msg_template`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StatusMsg {
    GetLastMessNumber,
    LoadMessagesForSender,
    LoadLastMessageForSender,
    TcpConnectFailed,
    WriteFailed,
    FlushFailed,
    StreamClosed,
    GetLastMessNumberConnKey,
    SaveMessagesFromSender,
    SetLastMessNumberFromListener,
    GetLastMessNumberForListener,
    RegisterSenderHello,
    SetSenderTopicByConnectionKey,
    SendQueueFull,
    ListenerFrameDropped,
    /// A message was dropped on the sender: the peer's hello-ack does not list its topic.
    TopicNotListedByPeer,
}

/// Template string for [`StatusMsg`]. Placeholders are `{}` in order of `args`.
fn status_msg_template(msg: StatusMsg) -> &'static str {
    match msg {
        StatusMsg::GetLastMessNumber => "get_last_mess_number_for_sender: {}",
        StatusMsg::LoadMessagesForSender => "load_messages_for_sender {}: {}",
        StatusMsg::LoadLastMessageForSender => "load_last_message_for_sender connection_key {}: {}",
        StatusMsg::TcpConnectFailed => "tcp connect failed: {} {}",
        StatusMsg::TopicNotListedByPeer => {
            "message #{} dropped: its topic is not in the peer's hello-ack"
        }
        StatusMsg::WriteFailed => "write failed: {}",
        StatusMsg::FlushFailed => "flush failed: {} {} {}",
        StatusMsg::StreamClosed => "stream closed: {}",
        StatusMsg::GetLastMessNumberConnKey => "get_last_mess_number_for_sender connection_key {}",
        StatusMsg::SaveMessagesFromSender => "save_messages_from_sender connection_key {}: {}",
        StatusMsg::SetLastMessNumberFromListener => {
            "set_last_mess_number_from_listener connection_key {}: {}"
        }
        StatusMsg::GetLastMessNumberForListener => "get_last_mess_number_for_listener: {}",
        StatusMsg::RegisterSenderHello => "register sender hello {}: {}",
        StatusMsg::SetSenderTopicByConnectionKey => "set_sender_topic conn_key {}: {}",
        StatusMsg::SendQueueFull => "send queue full",
        StatusMsg::ListenerFrameDropped => "dropped invalid frame #{} (connection_key {}): {}",
    }
}

fn render_status_msg(msg: StatusMsg, args: &[&str]) -> String {
    let mut template = status_msg_template(msg);
    let mut out = String::with_capacity(template.len().saturating_add(32));
    for arg in args {
        if let Some(i) = template.find("{}") {
            out.push_str(&template[..i]);
            out.push_str(arg);
            template = &template[i + 2..];
        } else {
            break;
        }
    }
    out.push_str(template);
    out
}

pub type StatusCbackIntern = extern "C" fn(
    kind: i32,
    topic: *const i8,
    peer: *const i8,
    message: *const i8,
    udata: *mut libc::c_void,
);

struct StatusCbEntry {
    cb: StatusCbackIntern,
    udata: UData,
}

// SAFETY: `StatusCbackIntern` is a function pointer; `UData` is required by the FFI
// contract (`include/liner.h`) to be safe to pass across threads (`status_cb` calls
// are serialized by `in_status_cb`).
unsafe impl Sync for StatusCbEntry {}

struct StatusEmitterShared {
    /// Init-only callback installed at most once before the first `Client::run`.
    cb: OnceLock<StatusCbEntry>,
    /// `true` from entering `status_cb` until the last status queued meanwhile is delivered:
    /// the callback of one client never runs on two threads at once. One flag per client.
    in_status_cb: AtomicBool,
    /// Statuses raised on other threads while the callback was running or the flag was held.
    /// Drained by the thread that holds the flag; no thread ever waits for another.
    pending: Mutex<Vec<PendingStatus>>,
    /// Statuses pushed to `pending` and not yet taken by a drain: whether a drain can have
    /// anything to deliver. The end of a deferral skips the drain while this is zero.
    queued: std::sync::atomic::AtomicUsize,
}

/// A status that waits for the running `status_cb` to return.
struct PendingStatus {
    kind: i32,
    topic: String,
    peer: String,
    message: String,
}

/// Shared between `Client` and background sender threads.
///
/// [`Clone`] is a single `Arc` bump (not a deep copy).
#[derive(Clone)]
pub struct StatusEmitter {
    shared: Arc<StatusEmitterShared>,
}

impl StatusEmitter {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(StatusEmitterShared {
                cb: OnceLock::new(),
                in_status_cb: AtomicBool::new(false),
                pending: Mutex::new(Vec::new()),
                queued: std::sync::atomic::AtomicUsize::new(0),
            }),
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.shared.cb.get().is_some()
    }

    /// Install the status callback once (init-only). Returns `false` if `cb` is `None`
    /// or a callback is already installed.
    pub fn set_callback(&self, cb: Option<StatusCbackIntern>, udata: UData) -> bool {
        let Some(cb) = cb else {
            return false;
        };
        self.shared.cb.set(StatusCbEntry { cb, udata }).is_ok()
    }

    /// Emit with a raw detail string (e.g. internal-channel event name).
    pub fn emit(&self, kind: i32, topic: &str, peer: &str, message: &str) {
        if !self.is_enabled() {
            return;
        }
        self.emit_locked(kind, topic, peer, message);
    }

    /// Emit using a mapped template ([`StatusMsg`]); formats only when a callback is set.
    pub fn emit_msg(&self, kind: i32, topic: &str, peer: &str, msg: StatusMsg, args: &[&str]) {
        if !self.is_enabled() {
            return;
        }
        if args.is_empty() {
            self.emit_locked(kind, topic, peer, status_msg_template(msg));
        } else {
            let message = render_status_msg(msg, args);
            self.emit_locked(kind, topic, peer, &message);
        }
    }

    fn emit_locked(&self, kind: i32, topic: &str, peer: &str, message: &str) {
        if in_status_cb() {
            // Raised inside the callback on this thread (e.g. `send_to` called from the callback
            // reports a full queue). Delivered after the callback, it would start a new callback
            // that retries and raises it again, for as long as the callback retries. So this
            // status goes to the error log instead.
            crate::print_error!(&format!(
                "status suppressed: raised inside status_cb on the same thread: kind {kind} topic {topic:?} peer {peer:?}: {message}"
            ));
            return;
        }
        // This thread holds a lock of the client that the callback may need (see `defer`).
        // Queued here, the status is delivered when the last `Defer` of this thread ends.
        if self.is_deferred() {
            self.queue_status(kind, topic, peer, message);
            return;
        }
        // Another thread holds the flag: this thread neither calls the callback nor waits.
        let Some(flag) = self.enter_status_cb() else {
            self.defer_status(kind, topic, peer, message);
            return;
        };
        self.deliver_status(kind, topic, peer, message);
        self.drain_pending(flag);
    }

    /// Calls the user's `status_cb` once, with the callback registered at this moment. A panic
    /// inside it is logged and does not reach the caller.
    fn deliver_status(&self, kind: i32, topic: &str, peer: &str, message: &str) {
        let Some(entry) = self.shared.cb.get() else {
            return;
        };
        let (cb, udata) = (entry.cb, entry.udata.0);
        // Short fields (including typical topics, `host:port`, and `"send queue full"`) go into
        // uninitialized stack buffers with no heap allocation; longer fields fall back to CString.
        let mut topic_buf = MaybeUninit::<[u8; STATUS_CSTR_STACK_CAP]>::uninit();
        let mut peer_buf = MaybeUninit::<[u8; STATUS_CSTR_STACK_CAP]>::uninit();
        let mut message_buf = MaybeUninit::<[u8; STATUS_CSTR_STACK_CAP]>::uninit();
        let mut topic_heap = None;
        let mut peer_heap = None;
        let mut message_heap = None;
        let topic_p = cstr_ptr(topic, &mut topic_buf, &mut topic_heap);
        let peer_p = cstr_ptr(peer, &mut peer_buf, &mut peer_heap);
        let message_p = cstr_ptr(message, &mut message_buf, &mut message_heap);
        let _in_user_cb = enter_user_callback();
        let _in_status_cb = StatusCbGuard::enter();
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cb(kind, topic_p, peer_p, message_p, udata);
        })) {
            let detail = panic_payload_message(payload.as_ref());
            crate::print_error!(&format!("panic in status callback: {detail}"));
        }
    }
    /// Keep the status for whoever holds or takes the "callback is running" flag.
    fn queue_status(&self, kind: i32, topic: &str, peer: &str, message: &str) {
        #[cfg(test)]
        junction_hooks::before_push(self.key());
        // Counted before the push: the count can run ahead of the queue, never behind it.
        self.shared.queued.fetch_add(1, Ordering::Relaxed);
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(PendingStatus {
                kind,
                topic: topic.to_owned(),
                peer: peer.to_owned(),
                message: message.to_owned(),
            });
    }

    /// Another thread holds the flag: keep the status for the drain.
    fn defer_status(&self, kind: i32, topic: &str, peer: &str, message: &str) {
        self.queue_status(kind, topic, peer, message);
        // The holder may have released the flag between our attempt and the push. Take it over,
        // otherwise this status would wait for the next emit on any thread.
        if let Some(flag) = self.enter_status_cb() {
            self.drain_pending(flag);
        }
    }

    /// Delivers what other threads queued while the flag was held. The thread keeps the flag,
    /// so a status raised meanwhile is queued again and picked up by the next iteration.
    fn drain_pending(&self, flag: StatusCbFlag<'_>) {
        let mut flag = flag;
        loop {
            let batch = std::mem::take(
                &mut *self
                    .shared
                    .pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            );
            if !batch.is_empty() {
                self.shared.queued.fetch_sub(batch.len(), Ordering::Relaxed);
            }
            if batch.is_empty() {
                #[cfg(test)]
                junction_hooks::after_empty_take(self.key());
                // Nothing queued. Release the flag, then look once more: a status pushed in
                // between by a thread that saw the flag taken must not wait for the next emit.
                drop(flag);
                let is_empty = self
                    .shared
                    .pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
                if is_empty {
                    return;
                }
                let Some(again) = self.enter_status_cb() else {
                    // Another thread took it over and drains.
                    return;
                };
                flag = again;
                continue;
            }
            for status in batch {
                self.deliver_status(status.kind, &status.topic, &status.peer, &status.message);
            }
        }
    }

    /// Identifies this emitter: the address of its shared state. The key of its deferral
    /// depth, and of the test-only `junction_hooks`.
    fn key(&self) -> usize {
        Arc::as_ptr(&self.shared) as usize
    }

    /// While the returned guard lives, a status this emitter raises on this thread is queued,
    /// not delivered: the thread holds a lock of the client (state or store) that the user's
    /// `status_cb` may need for a call of its own. The end of the outermost guard of this
    /// emitter delivers the queue.
    pub fn defer(&self) -> Defer<'_> {
        let key = self.key();
        DEFER_SLOT.with(|slot| {
            let (slot_key, depth) = slot.get();
            if slot_key == key {
                slot.set((key, depth + 1));
            } else if slot_key == 0 && DEFER_LEN.with(|len| len.get() == 0) {
                slot.set((key, 1));
            } else {
                self.defer_beyond_slot(key);
            }
        });
        Defer { emitter: self }
    }

    /// A second emitter is deferred on this thread while the first fills [`DEFER_SLOT`].
    fn defer_beyond_slot(&self, key: usize) {
        DEFER_DEPTH.with(|depth| {
            let mut depth = depth.borrow_mut();
            match depth.iter_mut().find(|(k, _)| *k == key) {
                Some((_, n)) => *n += 1,
                None => depth.push((key, 1)),
            }
            DEFER_LEN.set(depth.len());
        });
    }

    /// [`Self::defer_beyond_slot`] undone by one guard: whether that was the outermost one.
    fn undefer_beyond_slot(&self, key: usize) -> bool {
        DEFER_DEPTH.with(|depth| {
            let mut depth = depth.borrow_mut();
            let outermost = match depth.iter().position(|(k, _)| *k == key) {
                Some(i) if depth[i].1 > 1 => {
                    depth[i].1 -= 1;
                    false
                }
                Some(i) => {
                    depth.swap_remove(i);
                    true
                }
                None => false,
            };
            DEFER_LEN.set(depth.len());
            outermost
        })
    }

    /// Per emitter, not per thread: another client's status raised on this thread (from the
    /// log callback of the client that holds the guard) is not delayed by it. That client
    /// would never drain a queue of its own that nobody delivers to.
    fn is_deferred(&self) -> bool {
        let key = self.key();
        DEFER_SLOT.with(|slot| {
            let (slot_key, depth) = slot.get();
            slot_key == key && depth != 0
        }) || (DEFER_LEN.with(|len| len.get() != 0)
            && DEFER_DEPTH.with(|depth| depth.borrow().iter().any(|(k, n)| *k == key && *n != 0)))
    }

    /// Whether a status may be waiting in the queue. Only errs towards `true`: the end of a
    /// deferral skips the drain, and with it the flag and the queue lock, only on `false`.
    fn may_have_queued(&self) -> bool {
        self.shared.queued.load(Ordering::Relaxed) != 0
    }
}

/// Ends the deferral of this emitter on this thread. The outermost guard delivers the queued
/// statuses; the lock that required the deferral is released by then (the guard is dropped
/// after it). A status queued by another thread in the meantime is delivered with them.
impl Drop for Defer<'_> {
    fn drop(&mut self) {
        let key = self.emitter.key();
        let outermost = DEFER_SLOT.with(|slot| {
            let (slot_key, depth) = slot.get();
            if slot_key != key {
                return self.emitter.undefer_beyond_slot(key);
            }
            if depth > 1 {
                slot.set((key, depth - 1));
                false
            } else {
                slot.set((0, 0));
                true
            }
        });
        if !outermost || !self.emitter.may_have_queued() {
            return;
        }
        if let Some(flag) = self.emitter.enter_status_cb() {
            self.emitter.drain_pending(flag);
        }
    }
}

thread_local! {
    /// Deferral depth of this thread, per emitter (`StatusEmitter::key`). A short list: a
    /// thread holds a few emitters' guards at a time.
    static DEFER_DEPTH: std::cell::RefCell<Vec<(usize, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// Length of `DEFER_DEPTH`, kept apart from the list: `defer` reads it without a borrow flag.
    static DEFER_LEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The one emitter a thread defers at a time, `(key, depth)`; the key is `0` while none.
    /// Read and written in place: no borrow flag and no list to search.
    static DEFER_SLOT: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// See [`StatusEmitter::defer`].
pub struct Defer<'a> {
    emitter: &'a StatusEmitter,
}

impl StatusEmitter {
    /// Takes this client's "callback is running" flag, shared by all threads.
    /// `None` while another thread holds it: the caller queues its status instead.
    fn enter_status_cb(&self) -> Option<StatusCbFlag<'_>> {
        self.shared
            .in_status_cb
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| StatusCbFlag(&self.shared.in_status_cb))
    }
}

/// Keeps the flag of [`StatusEmitter::enter_status_cb`] set until dropped (normal return and
/// unwind): with it, the callback of one client never runs on two threads at once.
struct StatusCbFlag<'a>(&'a AtomicBool);

impl Drop for StatusCbFlag<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

thread_local! {
    /// Nesting depth of user callbacks running on this thread.
    static USER_CALLBACK_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// `true` while the user's `status_cb` is running on this thread.
    static IN_STATUS_CB: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// `true` while the user's `status_cb` is running on the current thread.
fn in_status_cb() -> bool {
    IN_STATUS_CB.with(|flag| flag.get())
}

/// Keeps [`in_status_cb`] set until dropped, so a status raised on the same thread while the
/// callback runs goes to the error log instead of starting a new callback after it returns.
/// Restores the previous value: the callback of another client can run nested on this thread
/// (the end of its status deferral, reached from this callback); its return must not report
/// this callback as ended.
struct StatusCbGuard(bool);

impl StatusCbGuard {
    fn enter() -> Self {
        Self(IN_STATUS_CB.with(|flag| flag.replace(true)))
    }
}

impl Drop for StatusCbGuard {
    fn drop(&mut self) {
        IN_STATUS_CB.with(|flag| flag.set(self.0));
    }
}

/// `true` while a user callback (`receive_cb`, `status_cb`, log callback) is running on the
/// current thread.
pub fn in_user_callback() -> bool {
    USER_CALLBACK_DEPTH.with(|depth| depth.get() != 0)
}

/// Marks the current thread as executing a user callback until the returned guard is dropped.
/// Functions that must not run inside a user callback check [`in_user_callback`] first.
pub fn enter_user_callback() -> UserCallbackGuard {
    USER_CALLBACK_DEPTH.with(|depth| depth.set(depth.get() + 1));
    UserCallbackGuard(())
}

/// RAII guard of [`enter_user_callback`]: leaves the callback on normal return and on unwind.
pub struct UserCallbackGuard(());

impl Drop for UserCallbackGuard {
    fn drop(&mut self) {
        USER_CALLBACK_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// Extract a readable message from a `std::panic::catch_unwind` payload.
pub fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Stack buffer size for one NUL-terminated status field (`topic`, `peer`, or `message`).
/// Covers typical topics, `host:port` / IPv6 peers, and `"send queue full"` without heap alloc.
const STATUS_CSTR_STACK_CAP: usize = 128;

/// Converts `s` to a NUL-terminated `*const i8` valid while `buf` and `heap` live.
/// Empty strings and strings containing an interior NUL return `empty_cstr()` (matching
/// `CString::new(s).unwrap_or_default()`). Strings shorter than `STATUS_CSTR_STACK_CAP` are
/// copied into `buf` without heap allocation; longer strings fall back to `heap`.
fn cstr_ptr(
    s: &str,
    buf: &mut MaybeUninit<[u8; STATUS_CSTR_STACK_CAP]>,
    heap: &mut Option<CString>,
) -> *const i8 {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.contains(&0) {
        return empty_cstr().as_ptr();
    }
    if bytes.len() < STATUS_CSTR_STACK_CAP {
        let dst = buf.as_mut_ptr().cast::<u8>();
        // SAFETY: `bytes.len() < STATUS_CSTR_STACK_CAP`, so `bytes.len() + 1` bytes fit in
        // `buf`, and `bytes` cannot overlap the caller's local stack buffer `buf`.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), dst, bytes.len());
            dst.add(bytes.len()).write(0);
        }
        return dst.cast();
    }
    let owned = heap.insert(CString::new(s).unwrap_or_default());
    owned.as_ptr().cast()
}

fn empty_cstr() -> &'static CStr {
    // SAFETY: single trailing NUL, no interior NUL.
    unsafe { CStr::from_bytes_with_nul_unchecked(b"\0") }
}

impl Default for StatusEmitter {
    fn default() -> Self {
        Self::new()
    }
}

/// Test-only schedule control for the two junctions between `StatusEmitter::defer_status` and
/// `StatusEmitter::drain_pending`: "the queue is empty → the flag is released". Both safeguards of
/// the drain can be removed with every other test still green — the stress test reaches these
/// points rarely, and a status left in the queue is picked up by the next emit — so the junction
/// tests stop one emitter's thread at the point and move the other thread themselves.
#[cfg(test)]
mod junction_hooks {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::{channel, Receiver, Sender};
    use std::sync::{Mutex, OnceLock};
    use std::time::Duration;

    /// Bound of every handshake: a wrong schedule must fail the test, not hang it.
    const WAIT: Duration = Duration::from_secs(5);

    /// A place of this file where the thread of an emitter can be stopped.
    #[derive(Clone, Copy)]
    pub(super) enum Junction {
        /// `drain_pending`: the batch just taken is empty, the flag is still held.
        EmptyTake,
        /// `defer_status`: the flag is taken, the status is not queued yet.
        BeforePush,
    }

    /// The emitter to pause (the address of its `StatusEmitterShared`, `0` for none) and the
    /// handshake with the test.
    struct Hook {
        armed: AtomicUsize,
        reached_tx: Sender<()>,
        reached_rx: Mutex<Receiver<()>>,
        resume_tx: Sender<()>,
        resume_rx: Mutex<Receiver<()>>,
    }

    impl Hook {
        fn new() -> Self {
            let (reached_tx, reached_rx) = channel();
            let (resume_tx, resume_rx) = channel();
            Hook {
                armed: AtomicUsize::new(0),
                reached_tx,
                reached_rx: Mutex::new(reached_rx),
                resume_tx,
                resume_rx: Mutex::new(resume_rx),
            }
        }
    }

    static EMPTY_TAKE: OnceLock<Hook> = OnceLock::new();
    static BEFORE_PUSH: OnceLock<Hook> = OnceLock::new();

    fn hook_at(junction: Junction) -> &'static Hook {
        match junction {
            Junction::EmptyTake => EMPTY_TAKE.get_or_init(Hook::new),
            Junction::BeforePush => BEFORE_PUSH.get_or_init(Hook::new),
        }
    }

    /// Pauses the thread of the armed emitter once, until the test resumes it. Threads of other
    /// emitters pass on.
    fn pause(junction: Junction, key: usize) {
        if key == 0 {
            return;
        }
        let hook = hook_at(junction);
        let paused = hook
            .armed
            .compare_exchange(key, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        if !paused {
            return;
        }
        let _ = hook.reached_tx.send(());
        let _ = hook
            .resume_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recv_timeout(WAIT);
    }

    /// `drain_pending`: the batch just taken is empty, the flag is still held.
    pub(super) fn after_empty_take(key: usize) {
        pause(Junction::EmptyTake, key);
    }

    /// `defer_status`: the flag is taken, the status is not queued yet.
    pub(super) fn before_push(key: usize) {
        pause(Junction::BeforePush, key);
    }

    /// The next thread of this emitter that reaches the junction pauses there.
    pub(super) fn arm(junction: Junction, key: usize) {
        hook_at(junction).armed.store(key, Ordering::SeqCst);
    }

    /// Waits until the thread of the armed emitter reports that it is paused at the junction.
    pub(super) fn wait_paused(junction: Junction) {
        hook_at(junction)
            .reached_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recv_timeout(WAIT)
            .expect("the thread did not reach the junction");
    }

    /// Lets the paused thread go on.
    pub(super) fn resume(junction: Junction) {
        let _ = hook_at(junction).resume_tx.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_callback_is_init_only() {
        struct Gate {
            entered: AtomicBool,
            go: AtomicBool,
        }
        extern "C" fn gated_cb(
            _kind: i32,
            _topic: *const i8,
            _peer: *const i8,
            _message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let gate = unsafe { &*(udata as *const Gate) };
            gate.entered.store(true, Ordering::SeqCst);
            while !gate.go.load(Ordering::SeqCst) {
                std::hint::spin_loop();
            }
        }
        struct Release<'a>(&'a AtomicBool);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        struct Join(Option<std::thread::JoinHandle<()>>);
        impl Drop for Join {
            fn drop(&mut self) {
                if let Some(worker) = self.0.take() {
                    let _ = worker.join();
                }
            }
        }

        let emitter = StatusEmitter::new();
        assert!(!emitter.set_callback(None, UData::null()));
        assert!(!emitter.is_enabled());
        let gate = Box::new(Gate {
            entered: AtomicBool::new(false),
            go: AtomicBool::new(false),
        });
        assert!(emitter.set_callback(
            Some(gated_cb),
            UData(&*gate as *const Gate as *mut libc::c_void)
        ));
        // Below `gate`, so on unwind the worker is released and joined before `gate` is freed.
        let worker_emitter = emitter.clone();
        let worker = Join(Some(std::thread::spawn(move || {
            worker_emitter.emit(1, "topic", "peer", "message")
        })));
        while !gate.entered.load(Ordering::SeqCst) {
            std::hint::spin_loop();
        }
        let release = Release(&gate.go);

        // The callback runs on the worker until `release` is dropped.
        assert!(!emitter.set_callback(None, UData::null()));
        assert!(!emitter.set_callback(Some(gated_cb), UData::null()));
        assert!(
            emitter.is_enabled(),
            "a refused clear leaves the callback in place"
        );

        drop(release);
        drop(worker);
        assert!(!emitter.set_callback(None, UData::null()));
        assert!(!emitter.set_callback(Some(gated_cb), UData::null()));
        assert!(emitter.is_enabled());
    }

    #[test]
    fn render_replaces_placeholders_in_order() {
        assert_eq!(
            render_status_msg(StatusMsg::SaveMessagesFromSender, &["7", "busy"]),
            "save_messages_from_sender connection_key 7: busy"
        );
        assert_eq!(
            render_status_msg(StatusMsg::StreamClosed, &["127.0.0.1:1"]),
            "stream closed: 127.0.0.1:1"
        );
    }

    /// Bits set by `flag_cb`: `1 << kind` when the flag is seen inside the callback.
    static FLAGS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

    extern "C" fn flag_cb(
        kind: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        _: *mut libc::c_void,
    ) {
        if in_user_callback() {
            FLAGS.fetch_or(1 << kind, Ordering::SeqCst);
        }
    }

    #[test]
    fn user_callback_flag_is_nestable_and_raii() {
        assert!(!in_user_callback());
        let outer = enter_user_callback();
        assert!(in_user_callback());
        let inner = enter_user_callback();
        assert!(in_user_callback());
        drop(inner);
        assert!(
            in_user_callback(),
            "inner guard dropped, outer still running"
        );
        drop(outer);
        assert!(!in_user_callback());
    }

    #[test]
    fn user_callback_flag_resets_after_unwind() {
        let result = std::panic::catch_unwind(|| {
            let _guard = enter_user_callback();
            panic!("boom");
        });
        assert!(result.is_err());
        assert!(!in_user_callback());
    }

    #[test]
    fn user_callback_flag_is_set_while_status_cb_runs() {
        assert!(!in_user_callback());
        FLAGS.store(0, Ordering::SeqCst);
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(flag_cb), UData::null());
        emitter.emit(1, "topic", "peer", "message");
        assert!(!in_user_callback());
        assert_eq!(FLAGS.load(Ordering::SeqCst), 1 << 1);
    }

    static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// Counts its calls and re-emits a status through the emitter passed as `udata`,
    /// the way `send_to` with a full queue does when called from a callback.
    extern "C" fn reentrant_cb(
        kind: i32,
        topic: *const i8,
        peer: *const i8,
        message: *const i8,
        udata: *mut libc::c_void,
    ) {
        CALLS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: `udata` is a `*const StatusEmitter` to a live local of the test.
        let emitter = unsafe { &*(udata as *const StatusEmitter) };
        let topic = unsafe { CStr::from_ptr(topic) }
            .to_string_lossy()
            .into_owned();
        let peer = unsafe { CStr::from_ptr(peer) }
            .to_string_lossy()
            .into_owned();
        let message = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
        emitter.emit(kind + 1, &topic, &peer, &message);
    }

    #[test]
    fn status_raised_inside_status_cb_does_not_reenter_it() {
        CALLS.store(0, Ordering::SeqCst);
        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(reentrant_cb),
            UData((&emitter as *const StatusEmitter) as *mut libc::c_void),
        );

        emitter.emit(1, "topic", "peer", "message");
        assert_eq!(
            CALLS.load(Ordering::SeqCst),
            1,
            "nested emit must not re-enter status_cb"
        );
        assert!(!in_user_callback());

        emitter.emit(1, "topic", "peer", "message");
        assert_eq!(
            CALLS.load(Ordering::SeqCst),
            2,
            "guard is released after the callback returns"
        );
    }

    /// Kinds delivered to `noting_cb`, in delivery order. One per test, passed as the `UData`
    /// of its emitters: with one shared, two such tests running in parallel read each other's
    /// statuses.
    type Noted = std::sync::Mutex<Vec<i32>>;

    fn udata_of(noted: &Noted) -> UData {
        UData(noted as *const Noted as *mut libc::c_void)
    }

    fn noted_kinds(noted: &Noted) -> Vec<i32> {
        noted.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    extern "C" fn noting_cb(
        kind: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        udata: *mut libc::c_void,
    ) {
        // The `UData` is the test's `Noted`, which the test declares before its emitters.
        let noted = unsafe { &*udata.cast::<Noted>() };
        noted.lock().unwrap_or_else(|e| e.into_inner()).push(kind);
    }

    /// The statuses an emitter raises under its `Defer` are delivered when the outermost one
    /// on the thread ends — also for an emitter whose queue was empty until then, the case
    /// the end of the deferral tells apart without taking the flag or the queue lock. The
    /// deferral of another emitter on the same thread does not delay them.
    #[test]
    fn status_raised_under_a_deferral_is_delivered_when_the_outermost_one_ends() {
        let noted = Noted::default();
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(noting_cb), udata_of(&noted));
        let other = StatusEmitter::new();
        other.set_callback(Some(noting_cb), udata_of(&noted));

        let outer = emitter.defer();
        let inner = emitter.defer();
        let other_guard = other.defer();
        emitter.emit(1, "topic", "peer", "message");
        other.emit(2, "topic", "peer", "message");

        // Not the outermost deferral of `emitter`: its status keeps waiting.
        drop(inner);
        assert_eq!(noted_kinds(&noted), Vec::<i32>::new());
        // The outermost one of `other`, though `emitter` is still deferred.
        drop(other_guard);
        assert_eq!(noted_kinds(&noted), vec![2]);
        drop(outer);
        assert_eq!(noted_kinds(&noted), vec![2, 1]);

        // Nothing is queued: the next deferral ends without a callback.
        let again = emitter.defer();
        drop(again);
        assert_eq!(noted_kinds(&noted), vec![2, 1]);
        assert!(!in_user_callback());
    }

    /// Guards of two emitters end in another order than they began: the emitter deferred
    /// second keeps waiting for its first guard, a free slot in between notwithstanding.
    #[test]
    fn status_raised_under_a_deferral_waits_while_guards_of_two_emitters_interleave() {
        let noted = Noted::default();
        let a = StatusEmitter::new();
        let b = StatusEmitter::new();
        a.set_callback(Some(noting_cb), udata_of(&noted));
        b.set_callback(Some(noting_cb), udata_of(&noted));

        let ga = a.defer();
        let gb1 = b.defer();
        b.emit(2, "topic", "peer", "message");
        drop(ga);
        let gb2 = b.defer();
        drop(gb2);
        assert_eq!(
            noted_kinds(&noted),
            Vec::<i32>::new(),
            "`gb1` is still held"
        );
        drop(gb1);
        assert_eq!(noted_kinds(&noted), vec![2]);
        assert!(!in_user_callback());
    }

    /// Handshake with `gated_cb`: kind 1 announces itself and waits for the answer.
    struct Gate {
        inside: std::sync::mpsc::Sender<()>,
        go: std::sync::mpsc::Receiver<()>,
    }

    /// Kinds delivered to `gated_cb`, in delivery order.
    static KINDS: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());

    fn delivered_kinds() -> Vec<i32> {
        KINDS.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Kind 1: tells the test thread it is inside the callback and waits for its answer.
    /// (It must not panic: an `extern "C"` fn aborts on unwind.)
    extern "C" fn gated_cb(
        kind: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        udata: *mut libc::c_void,
    ) {
        // SAFETY: `udata` is a `*const Gate` to a live local of the test.
        let gate = unsafe { &*(udata as *const Gate) };
        if kind == 1 {
            let _ = gate.inside.send(());
            let _ = gate.go.recv_timeout(std::time::Duration::from_secs(5));
        }
        KINDS.lock().unwrap_or_else(|e| e.into_inner()).push(kind);
    }

    #[test]
    fn status_raised_on_another_thread_while_status_cb_runs_is_delivered_after_it() {
        const WAIT: std::time::Duration = std::time::Duration::from_secs(5);
        delivered_kinds().clear();
        let (inside_tx, inside_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel();
        let gate = Gate {
            inside: inside_tx,
            go: go_rx,
        };
        let udata = UData((&gate as *const Gate) as *mut libc::c_void);
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(gated_cb), udata);
        // Another client: its callback is not affected by the first one running.
        let other = StatusEmitter::new();
        other.set_callback(
            Some(gated_cb),
            UData((&gate as *const Gate) as *mut libc::c_void),
        );

        // The copy a worker thread holds.
        let worker_emitter = emitter.clone();
        let worker = std::thread::spawn(move || worker_emitter.emit(1, "topic", "peer", "message"));
        inside_rx
            .recv_timeout(WAIT)
            .expect("status_cb must start on the worker thread");

        // Raised on the test thread while the callback runs on the worker: queued, the
        // callback is not entered a second time.
        emitter.emit(2, "topic", "peer", "message");
        emitter.emit(3, "topic", "peer", "message");
        assert!(
            delivered_kinds().is_empty(),
            "a status from another thread must not enter the running callback: {:?}",
            delivered_kinds()
        );
        other.emit(9, "topic", "peer", "message");
        assert_eq!(
            delivered_kinds(),
            vec![9],
            "another client's callback runs as usual"
        );

        go_tx.send(()).expect("worker is waiting for the answer");
        worker.join().expect("status_cb must not unwind");
        assert_eq!(
            delivered_kinds(),
            vec![9, 1, 2, 3],
            "the queued statuses are delivered by the thread that ran the callback, in queue order"
        );

        // The callback returned and the queue is empty: the flag is released.
        emitter.emit(4, "topic", "peer", "message");
        assert_eq!(
            delivered_kinds(),
            vec![9, 1, 2, 3, 4],
            "statuses are delivered as usual"
        );
    }

    use super::junction_hooks::{self, Junction};

    /// `gated_cb` with a record of its own: a junction test shares no state with the other tests
    /// and may run in parallel with them.
    struct Probe {
        inside: std::sync::mpsc::Sender<()>,
        go: std::sync::mpsc::Receiver<()>,
        delivered: std::sync::Mutex<Vec<i32>>,
    }

    impl Probe {
        /// Kinds delivered so far, in delivery order.
        fn kinds(&self) -> Vec<i32> {
            self.delivered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }

        fn record(&self, kind: i32) {
            self.delivered
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(kind);
        }
    }

    /// Kind 1: tells the test thread it is inside the callback and waits for its answer.
    /// (It must not panic: an `extern "C"` fn aborts on unwind.)
    extern "C" fn probe_cb(
        kind: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        udata: *mut libc::c_void,
    ) {
        // SAFETY: `udata` is a `*const Probe` to a live local of the test.
        let probe = unsafe { &*(udata as *const Probe) };
        if kind == 1 {
            let _ = probe.inside.send(());
            let _ = probe.go.recv_timeout(std::time::Duration::from_secs(5));
        }
        probe.record(kind);
    }

    /// Junction 1: the holder took an empty batch and still holds the flag when another thread
    /// queues a status. That thread saw the flag taken before and after its push, so only the
    /// holder's look after the release delivers the status.
    #[test]
    fn status_queued_before_the_flag_is_released_is_delivered_by_the_releasing_thread() {
        const WAIT: std::time::Duration = std::time::Duration::from_secs(5);
        let (inside_tx, inside_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel();
        let probe = Probe {
            inside: inside_tx,
            go: go_rx,
            delivered: std::sync::Mutex::new(Vec::new()),
        };
        let udata = UData((&probe as *const Probe) as *mut libc::c_void);
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(probe_cb), udata);

        // The holder thread enters status_cb and keeps the flag.
        let holder_emitter = emitter.clone();
        let holder = std::thread::spawn(move || holder_emitter.emit(1, "topic", "peer", "message"));
        inside_rx
            .recv_timeout(WAIT)
            .expect("status_cb must start on the holder thread");

        // From now on the holder pauses at the empty take, before it releases the flag.
        junction_hooks::arm(Junction::EmptyTake, emitter.key());
        go_tx.send(()).expect("the holder waits for the answer");
        junction_hooks::wait_paused(Junction::EmptyTake);
        // The holder: the queue is empty, the flag is still held.
        let queuer_emitter = emitter.clone();
        let queuer = std::thread::spawn(move || queuer_emitter.emit(2, "topic", "peer", "message"));
        queuer.join().expect("the queuing thread never waits");
        assert_eq!(
            probe.kinds(),
            vec![1],
            "the status waits in the queue while the flag is held"
        );
        junction_hooks::resume(Junction::EmptyTake);
        holder.join().expect("status_cb must not unwind");
        assert_eq!(
            probe.kinds(),
            vec![1, 2],
            "the status queued before the release must be delivered by the releasing thread"
        );
    }

    /// Junction 2: a thread saw the flag taken and has not queued its status yet when the holder
    /// releases the flag and finds the queue empty. Only that thread's own attempt after its
    /// push delivers the status.
    #[test]
    fn status_queued_after_the_release_found_nothing_is_delivered_by_the_queuing_thread() {
        const WAIT: std::time::Duration = std::time::Duration::from_secs(5);
        let (inside_tx, inside_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel();
        let probe = Probe {
            inside: inside_tx,
            go: go_rx,
            delivered: std::sync::Mutex::new(Vec::new()),
        };
        let udata = UData((&probe as *const Probe) as *mut libc::c_void);
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(probe_cb), udata);

        // The holder thread enters status_cb and keeps the flag.
        let holder_emitter = emitter.clone();
        let holder = std::thread::spawn(move || holder_emitter.emit(1, "topic", "peer", "message"));
        inside_rx
            .recv_timeout(WAIT)
            .expect("status_cb must start on the holder thread");

        // The queuing thread saw the flag taken (the holder is inside status_cb) and pauses
        // before the push.
        junction_hooks::arm(Junction::BeforePush, emitter.key());
        let queuer_emitter = emitter.clone();
        let queuer = std::thread::spawn(move || queuer_emitter.emit(2, "topic", "peer", "message"));
        junction_hooks::wait_paused(Junction::BeforePush);
        // The holder: inside status_cb, the flag is held. The queuing thread: nothing queued.
        go_tx.send(()).expect("the holder waits for the answer");
        holder.join().expect("status_cb must not unwind");
        assert_eq!(
            probe.kinds(),
            vec![1],
            "the holder released the flag and found nothing queued"
        );
        junction_hooks::resume(Junction::BeforePush);
        queuer.join().expect("the queuing thread never waits");
        assert_eq!(
            probe.kinds(),
            vec![1, 2],
            "the status queued after the release must be delivered by the thread that queued it"
        );
    }

    static INSIDE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static MAX_INSIDE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static PER_KIND: [std::sync::atomic::AtomicUsize; 4] = [
        std::sync::atomic::AtomicUsize::new(0),
        std::sync::atomic::AtomicUsize::new(0),
        std::sync::atomic::AtomicUsize::new(0),
        std::sync::atomic::AtomicUsize::new(0),
    ];

    /// Counts the callbacks running at once (must stay at 1) and the deliveries per kind.
    extern "C" fn counting_cb(
        kind: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        _: *mut libc::c_void,
    ) {
        let inside = INSIDE.fetch_add(1, Ordering::SeqCst) + 1;
        MAX_INSIDE.fetch_max(inside, Ordering::SeqCst);
        PER_KIND[(kind - 10) as usize].fetch_add(1, Ordering::SeqCst);
        INSIDE.fetch_sub(1, Ordering::SeqCst);
    }

    #[test]
    fn statuses_from_many_threads_are_all_delivered_and_never_concurrent() {
        const THREADS: usize = 4;
        const PER_THREAD: usize = 2_000;
        MAX_INSIDE.store(0, Ordering::SeqCst);
        for counter in &PER_KIND {
            counter.store(0, Ordering::SeqCst);
        }
        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(counting_cb), UData::null());
        let workers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let emitter = emitter.clone();
                std::thread::spawn(move || {
                    for _ in 0..PER_THREAD {
                        emitter.emit(10 + thread as i32, "topic", "peer", "message");
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().expect("a status thread must not unwind");
        }
        assert_eq!(
            MAX_INSIDE.load(Ordering::SeqCst),
            1,
            "status_cb ran on two threads at once"
        );
        for (thread, counter) in PER_KIND.iter().enumerate() {
            assert_eq!(
                counter.load(Ordering::SeqCst),
                PER_THREAD,
                "thread {thread}: a status was lost"
            );
        }
    }

    #[test]
    fn panic_payload_message_extracts_str_string_and_fallback() {
        let s: Box<dyn std::any::Any + Send> = Box::new("boom");
        assert_eq!(panic_payload_message(s.as_ref()), "boom");

        let owned: Box<dyn std::any::Any + Send> = Box::new(String::from("owned boom"));
        assert_eq!(panic_payload_message(owned.as_ref()), "owned boom");

        let other: Box<dyn std::any::Any + Send> = Box::new(42_i32);
        assert_eq!(panic_payload_message(other.as_ref()), "unknown panic");
    }

    #[test]
    fn cstr_ptr_handles_empty_stack_boundary_heap_and_nul() {
        let mut buf = MaybeUninit::<[u8; STATUS_CSTR_STACK_CAP]>::uninit();
        let mut heap = None;
        let buf_start = buf.as_ptr() as usize;
        let buf_end = buf_start + STATUS_CSTR_STACK_CAP;

        let p = cstr_ptr("", &mut buf, &mut heap);
        assert_eq!(p, empty_cstr().as_ptr());
        assert!(heap.is_none());

        let p = cstr_ptr("заказы.1", &mut buf, &mut heap);
        assert!((buf_start..buf_end).contains(&(p as usize)));
        assert_eq!(unsafe { CStr::from_ptr(p) }.to_str().unwrap(), "заказы.1");
        assert!(heap.is_none());

        let s127 = "a".repeat(STATUS_CSTR_STACK_CAP - 1);
        let p = cstr_ptr(&s127, &mut buf, &mut heap);
        assert!((buf_start..buf_end).contains(&(p as usize)));
        assert_eq!(unsafe { CStr::from_ptr(p) }.to_str().unwrap(), s127);
        assert!(heap.is_none());

        let s128 = "b".repeat(STATUS_CSTR_STACK_CAP);
        let p = cstr_ptr(&s128, &mut buf, &mut heap);
        assert!(!(buf_start..buf_end).contains(&(p as usize)));
        assert_eq!(unsafe { CStr::from_ptr(p) }.to_str().unwrap(), s128);
        assert!(heap.is_some());

        let mut heap = None;
        let p = cstr_ptr("a\0b", &mut buf, &mut heap);
        assert_eq!(p, empty_cstr().as_ptr());
        assert!(heap.is_none());

        let long_nul = format!("{}\0tail", "c".repeat(STATUS_CSTR_STACK_CAP));
        let p = cstr_ptr(&long_nul, &mut buf, &mut heap);
        assert_eq!(p, empty_cstr().as_ptr());
        assert!(heap.is_none());
    }

    #[test]
    fn emit_msg_send_queue_full_delivers_expected_fields() {
        type Captured = std::sync::Mutex<Vec<(i32, String, String, String)>>;
        extern "C" fn capture_cb(
            kind: i32,
            topic: *const i8,
            peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let captured = unsafe { &*(udata as *const Captured) };
            let to_str = |p: *const i8| {
                unsafe { CStr::from_ptr(p) }
                    .to_str()
                    .expect("utf-8 status field")
                    .to_owned()
            };
            captured
                .lock()
                .unwrap()
                .push((kind, to_str(topic), to_str(peer), to_str(message)));
        }

        let captured: Captured = std::sync::Mutex::new(Vec::new());
        let emitter = StatusEmitter::new();
        emitter.set_callback(
            Some(capture_cb),
            UData((&captured as *const Captured) as *mut libc::c_void),
        );

        let long_topic = "t".repeat(STATUS_CSTR_STACK_CAP + 32);
        emitter.emit_msg(
            LNR_SENDER_BUSY,
            "orders.created",
            "127.0.0.1:19881",
            StatusMsg::SendQueueFull,
            &[],
        );
        emitter.emit_msg(
            LNR_SENDER_BUSY,
            &long_topic,
            "127.0.0.1:19882",
            StatusMsg::SendQueueFull,
            &[],
        );
        emitter.emit_msg(
            LNR_SENDER_BUSY,
            "bad\0topic",
            "",
            StatusMsg::SendQueueFull,
            &[],
        );

        assert_eq!(
            *captured.lock().unwrap(),
            vec![
                (
                    LNR_SENDER_BUSY,
                    "orders.created".to_owned(),
                    "127.0.0.1:19881".to_owned(),
                    "send queue full".to_owned(),
                ),
                (
                    LNR_SENDER_BUSY,
                    long_topic,
                    "127.0.0.1:19882".to_owned(),
                    "send queue full".to_owned(),
                ),
                (
                    LNR_SENDER_BUSY,
                    String::new(),
                    String::new(),
                    "send queue full".to_owned(),
                ),
            ]
        );
    }
}
