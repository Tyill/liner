//! Process-global error log sink (optional). Default remains stderr via `eprintln!`.

use crate::UData;
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};

pub type LogCbackIntern = extern "C" fn(message: *const i8, udata: *mut libc::c_void);

struct LogSink {
    cb: LogCbackIntern,
    udata: UData,
}

// SAFETY: `cb` and `udata` are only dereferenced/invoked from `deliver_line`, which runs while
// `LogCbFlag` (`IN_LOG_CB_RUNNING`) is held, so at most one thread calls `cb` with `udata` at a
// time. Callers of `set_log_cb` must keep `udata` valid for the lifetime of the process
// (the production sink is init-only).
unsafe impl Sync for LogSink {}

#[cfg(not(test))]
static LOG_SINK: OnceLock<LogSink> = OnceLock::new();

/// Installs the callback into an init-only slot. Refuses inside a user callback, on `None`,
/// and once the slot is already set.
fn install_into(slot: &OnceLock<LogSink>, cb: Option<LogCbackIntern>, udata: UData) -> bool {
    if crate::status::in_user_callback() {
        crate::print_error!("set_log_cb is not allowed inside a user callback");
        return false;
    }
    let Some(cb) = cb else {
        crate::print_error!("set_log_cb: callback must not be null (init-only)");
        return false;
    };
    if slot.set(LogSink { cb, udata }).is_err() {
        crate::print_error!("set_log_cb: log callback is already set (init-only)");
        return false;
    }
    true
}

#[cfg(test)]
fn log_sink() -> &'static Mutex<Option<LogSink>> {
    static SINK: OnceLock<Mutex<Option<LogSink>>> = OnceLock::new();
    SINK.get_or_init(|| Mutex::new(None))
}

/// Serialize tests that install/clear the process-global log hook.
#[cfg(test)]
pub fn test_log_hook_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|p| p.into_inner())
}

thread_local! {
    static IN_LOG_CB: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// `true` from entering the log callback until the last line queued meanwhile is delivered:
/// the callback is process-global and never runs on two threads at once.
static IN_LOG_CB_RUNNING: AtomicBool = AtomicBool::new(false);

/// Lines raised on other threads while the callback was running or the flag was held.
/// Drained by the thread that holds the flag; no thread ever waits for another.
static PENDING_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Takes the process-global "callback is running" flag, shared by all threads.
/// `None` while another thread holds it: the caller queues its line instead.
struct LogCbFlag;

impl LogCbFlag {
    fn enter() -> Option<Self> {
        IN_LOG_CB_RUNNING
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Self)
    }
}

impl Drop for LogCbFlag {
    fn drop(&mut self) {
        IN_LOG_CB_RUNNING.store(false, Ordering::Release);
    }
}

struct LogCbGuard;

impl LogCbGuard {
    fn enter() -> Self {
        IN_LOG_CB.with(|flag| flag.set(true));
        Self
    }
}

fn in_log_cb() -> bool {
    IN_LOG_CB.with(|flag| flag.get())
}

impl Drop for LogCbGuard {
    fn drop(&mut self) {
        IN_LOG_CB.with(|flag| flag.set(false));
    }
}

thread_local! {
    static DEFERRAL_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DEFERRED_LINES: std::cell::RefCell<std::collections::VecDeque<String>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    /// A line is in `DEFERRED_LINES`: lets the outermost `Deferring` go without touching
    /// the queue when none was raised.
    static DEFERRED_ANY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn deferral_depth() -> usize {
    DEFERRAL_DEPTH.with(|depth| depth.get())
}

/// Defers the log lines raised on the current thread until dropped, and delivers them then,
/// oldest first. For code that logs while holding a lock the log callback may need itself:
/// a hook that answers an error with a call on the client must not meet the client's own
/// `state` lock. The last guard of a thread delivers.
pub struct Deferring;

impl Deferring {
    pub fn enter() -> Self {
        DEFERRAL_DEPTH.with(|depth| depth.set(depth.get() + 1));
        Self
    }
}

impl Drop for Deferring {
    fn drop(&mut self) {
        let outermost = DEFERRAL_DEPTH.with(|depth| {
            let remaining = depth.get().saturating_sub(1);
            depth.set(remaining);
            remaining == 0
        });
        // The flag is cleared only here, and the lines leave the queue only below: set means
        // the queue is not empty.
        if !outermost || !DEFERRED_ANY.with(|flag| flag.replace(false)) {
            return;
        }
        // The queue leaves the thread storage before the first line goes to the hook: the hook
        // may enter a nested `Deferring` (the client state lock), whose drop is then the
        // outermost one and would deliver the rest of this queue from inside the hook, to
        // stderr. One at a time: a line the hook itself raises goes through `emit_error_line`,
        // which sees no deferral anymore.
        let lines = DEFERRED_LINES.with(|lines| std::mem::take(&mut *lines.borrow_mut()));
        for line in lines {
            emit_error_line(&line);
        }
    }
}

/// Install the process-global log callback once (init-only). `None` and subsequent calls return
/// `false` and keep the current sink (stderr if unset).
/// Not allowed inside a user callback (receive, status or log): `false`, nothing changes.
/// `udata` must stay valid for the rest of the process lifetime.
#[cfg(not(test))]
pub fn set_log_cb(cb: Option<LogCbackIntern>, udata: UData) -> bool {
    install_into(&LOG_SINK, cb, udata)
}

/// Test-only replaceable hook so unit tests can install/clear the global sink under
/// [`test_log_hook_lock`] / [`clear_log_cb`]. Production builds use init-only `LOG_SINK` via
/// [`install_into`].
#[cfg(test)]
pub fn set_log_cb(cb: Option<LogCbackIntern>, udata: UData) -> bool {
    if crate::status::in_user_callback() {
        crate::print_error!("set_log_cb is not allowed inside a user callback");
        return false;
    }
    let mut sink = log_sink().lock().unwrap_or_else(|e| e.into_inner());
    // Checked under the lock of the pair. A delivery takes the pair under this lock only after
    // it has taken the flag, and keeps the flag until its last call returned: refused here, a
    // delivery holds the old pair right now.
    if IN_LOG_CB_RUNNING.load(Ordering::Acquire) {
        // `false` is the signal to retry: not logged, like the `Busy` of `set_status_cb`. A
        // line raised here would go to the queue of that callback, which a retry loop would
        // feed for as long as it asks.
        return false;
    }
    *sink = cb.map(|cb| LogSink { cb, udata });
    true
}

/// Clears the hook and asks again while a delivery of it runs on another thread, which
/// [`set_log_cb`] refuses: for the teardown of code that frees `udata` right after.
#[cfg(test)]
pub fn clear_log_cb() {
    while !set_log_cb(None, UData::null()) {
        std::thread::yield_now();
    }
}

/// Emit an error line: hook if set, otherwise `eprintln!`.
///
/// The hook runs on the calling thread, unless another thread is inside it: then this thread
/// queues the line and goes on, and that thread delivers it once its call returns. Lines
/// raised on a thread that defers its logs ([`Deferring`]) wait for the end of that.
pub fn emit_error_line(line: &str) {
    if deferral_depth() != 0 {
        DEFERRED_LINES.with(|lines| lines.borrow_mut().push_back(line.to_owned()));
        DEFERRED_ANY.with(|flag| flag.set(true));
        return;
    }
    if current_callback().is_none() {
        eprintln!("{}", line);
        return;
    }
    // Raised inside the hook on this thread. Delivered after the hook, the line would start a
    // new call for every line the hook itself logs: so this one goes to stderr instead.
    if in_log_cb() {
        eprintln!("{}", line);
        return;
    }
    // Another thread holds the flag: this thread neither calls the hook nor waits.
    let Some(flag) = LogCbFlag::enter() else {
        defer_line(line);
        return;
    };
    deliver_line(line);
    drain_pending(flag);
}

/// The user's hook as registered at this moment.
#[cfg(not(test))]
fn current_callback() -> Option<(LogCbackIntern, *mut libc::c_void)> {
    LOG_SINK.get().map(|sink| (sink.cb, sink.udata.0))
}

#[cfg(test)]
fn current_callback() -> Option<(LogCbackIntern, *mut libc::c_void)> {
    let sink = log_sink().lock().unwrap_or_else(|e| e.into_inner());
    sink.as_ref().map(|sink| (sink.cb, sink.udata.0))
}

/// Calls the user's hook once, with the hook registered at this moment. A panic inside it is
/// reported to stderr and does not reach the caller.
fn deliver_line(line: &str) {
    let Some((cb, udata)) = current_callback() else {
        // The hook was cleared while the line waited: the default sink.
        eprintln!("{}", line);
        return;
    };
    let delivered = match CString::new(line) {
        Ok(c) => {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _in_user_cb = crate::status::enter_user_callback();
                let _in_log_cb = LogCbGuard::enter();
                cb(c.as_ptr(), udata);
            })) {
                Ok(()) => true,
                Err(payload) => {
                    let detail = crate::status::panic_payload_message(payload.as_ref());
                    eprintln!("liner: panic in log callback: {}", detail);
                    false
                }
            }
        }
        Err(_) => false,
    };
    if !delivered {
        eprintln!("{}", line);
    }
}

/// Another thread holds the flag: keep the line for the drain.
fn defer_line(line: &str) {
    pending_lines()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(line.to_owned());
    // The holder may have released the flag between our attempt and the push. Take it over,
    // otherwise this line would wait for the next emit on any thread.
    if let Some(flag) = LogCbFlag::enter() {
        drain_pending(flag);
    }
}

/// Delivers what other threads queued while the flag was held. The thread keeps the flag, so
/// a line raised meanwhile is queued again and picked up by the next iteration.
fn drain_pending(flag: LogCbFlag) {
    let mut flag = flag;
    loop {
        let batch = std::mem::take(&mut *pending_lines().lock().unwrap_or_else(|e| e.into_inner()));
        if batch.is_empty() {
            // Nothing queued. Release the flag, then look once more: a line pushed in between
            // by a thread that saw the flag taken must not wait for the next emit.
            drop(flag);
            let is_empty = pending_lines()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty();
            if is_empty {
                return;
            }
            let Some(again) = LogCbFlag::enter() else {
                // Another thread took it over and drains.
                return;
            };
            flag = again;
            continue;
        }
        for line in batch {
            deliver_line(&line);
        }
    }
}

fn pending_lines() -> &'static Mutex<Vec<String>> {
    &PENDING_LINES
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    /// Declared after everything the `udata` of the hook points to: on return and on unwind the
    /// hook is cleared first (the clear asks again while a delivery runs), then they are freed.
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            clear_log_cb();
        }
    }

    /// A refusal of `set_log_cb` puts no line in the log: a retry loop (like the one of
    /// [`clear_log_cb`]) would queue that line for the running callback, which delivers it and
    /// is asked again, for as long as the loop retries.
    #[test]
    fn a_refused_set_log_cb_puts_no_line_in_the_queue_of_the_running_log_cb() {
        struct Probe {
            entered: AtomicBool,
            go: AtomicBool,
            /// Delivered lines that are this refusal.
            refusals: AtomicUsize,
        }
        extern "C" fn slow_cb(msg: *const i8, udata: *mut libc::c_void) {
            let probe = unsafe { &*(udata as *const Probe) };
            probe.entered.store(true, Ordering::SeqCst);
            while !probe.go.load(Ordering::SeqCst) {
                std::hint::spin_loop();
            }
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }.to_bytes();
            // By the reason of the refusal, not by its exact wording.
            let line = std::str::from_utf8(line).unwrap_or_default();
            if line.contains("set_log_cb") && line.contains("another thread") {
                probe.refusals.fetch_add(1, Ordering::SeqCst);
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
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

        let _lock = test_log_hook_lock();
        let probe = Box::new(Probe {
            entered: AtomicBool::new(false),
            go: AtomicBool::new(false),
            refusals: AtomicUsize::new(0),
        });
        set_log_cb(
            Some(slow_cb),
            UData(&*probe as *const Probe as *mut libc::c_void),
        );
        // Below `probe`, so on unwind the hook is cleared before it is freed. The callback is
        // released first, then its thread is joined: the clear waits for that callback.
        let _restore = RestoreLogCb;
        let emitter = Join(Some(std::thread::spawn(|| {
            emit_error_line("own-refusal-probe")
        })));
        let release = Release(&probe.go);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !probe.entered.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
        assert!(
            probe.entered.load(Ordering::SeqCst),
            "the hook did not start"
        );

        // What `clear_log_cb` does, a few times, while the hook runs on the emitter.
        for _ in 0..32 {
            assert!(!set_log_cb(None, UData::null()));
            std::thread::yield_now();
        }
        drop(release);
        drop(emitter);

        assert_eq!(
            probe.refusals.load(Ordering::SeqCst),
            0,
            "a refused set_log_cb put its line in the queue of the running callback"
        );
    }

    #[test]
    fn set_log_cb_is_refused_while_the_callback_runs_on_another_thread() {
        let _lock = test_log_hook_lock();

        struct Gate {
            entered: AtomicBool,
            go: AtomicBool,
        }
        extern "C" fn gated_cb(_msg: *const i8, udata: *mut libc::c_void) {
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

        let gate = Box::new(Gate {
            entered: AtomicBool::new(false),
            go: AtomicBool::new(false),
        });
        set_log_cb(
            Some(gated_cb),
            UData(&*gate as *const Gate as *mut libc::c_void),
        );
        let emitter = std::thread::spawn(|| emit_error_line("on another thread"));
        while !gate.entered.load(Ordering::SeqCst) {
            std::hint::spin_loop();
        }
        // Below `gate` and the emitter, so on unwind the callback is released first and the
        // hook is cleared before `gate` is freed.
        let _restore = RestoreLogCb;
        // The callback is inside `gated_cb` on another thread until `release` is dropped.
        let release = Release(&gate.go);

        assert!(!set_log_cb(None, UData::null()));
        assert!(!set_log_cb(Some(gated_cb), UData::null()));
        drop(release);
        emitter.join().unwrap();
    }

    #[test]
    fn log_cb_reentrancy_does_not_recurse_infinitely() {
        let _lock = test_log_hook_lock();
        let calls = AtomicUsize::new(0);
        let _restore = RestoreLogCb;
        extern "C" fn reentrant_cb(_msg: *const i8, udata: *mut libc::c_void) {
            let counter = unsafe { &*(udata as *const AtomicUsize) };
            counter.fetch_add(1, Ordering::SeqCst);
            emit_error_line("nested line");
        }

        set_log_cb(
            Some(reentrant_cb),
            UData(&calls as *const AtomicUsize as *mut libc::c_void),
        );
        emit_error_line("outer line");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        emit_error_line("after outer");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn log_cb_runs_inside_user_callback_flag() {
        let _lock = test_log_hook_lock();
        let inside = AtomicUsize::new(0);
        let _restore = RestoreLogCb;
        extern "C" fn probe_cb(_msg: *const i8, udata: *mut libc::c_void) {
            let inside = unsafe { &*(udata as *const AtomicUsize) };
            if crate::status::in_user_callback() {
                inside.fetch_add(1, Ordering::SeqCst);
            }
        }

        set_log_cb(
            Some(probe_cb),
            UData(&inside as *const AtomicUsize as *mut libc::c_void),
        );
        emit_error_line("probe line");
        assert_eq!(
            inside.load(Ordering::SeqCst),
            1,
            "log callback must run inside the user-callback flag"
        );
        assert!(
            !crate::status::in_user_callback(),
            "flag must be cleared after the callback returns"
        );
    }

    /// A hook may not replace itself: the call is refused and the hook stays.
    #[test]
    fn set_log_cb_is_refused_inside_the_log_cb() {
        let _lock = test_log_hook_lock();
        // (calls of the hook, "the nested set was refused")
        let seen = (AtomicUsize::new(0), AtomicBool::new(false));
        let _restore = RestoreLogCb;
        extern "C" fn probe_cb(_msg: *const i8, udata: *mut libc::c_void) {
            let seen = unsafe { &*(udata as *const (AtomicUsize, AtomicBool)) };
            if seen.0.fetch_add(1, Ordering::SeqCst) == 0 {
                seen.1
                    .store(!set_log_cb(None, UData::null()), Ordering::SeqCst);
            }
        }

        set_log_cb(
            Some(probe_cb),
            UData(&seen as *const (AtomicUsize, AtomicBool) as *mut libc::c_void),
        );
        emit_error_line("probe line");
        emit_error_line("probe line again");
        assert_eq!(
            seen.0.load(Ordering::SeqCst),
            2,
            "set_log_cb must be refused inside the log callback: the hook stays and gets the next line"
        );
        assert!(
            seen.1.load(Ordering::SeqCst),
            "set_log_cb must be refused inside the log callback"
        );
    }

    /// A burst of lines from several threads, then silence: every line reaches the hook,
    /// including one queued while the holder was already draining.
    #[test]
    fn log_burst_then_quiet_leaves_no_line_queued() {
        const THREADS: usize = 8;
        const LINES: usize = 200;
        const ROUNDS: usize = 500;

        let _lock = test_log_hook_lock();
        let counter = std::sync::Arc::new(AtomicUsize::new(0));
        let _restore = RestoreLogCb;
        extern "C" fn count_hook(msg: *const i8, udata: *mut libc::c_void) {
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }
                .to_bytes()
                .get(..10)
                .map_or(false, |prefix| prefix == b"own-burst-");
            if line {
                unsafe { &*(udata as *const AtomicUsize) }.fetch_add(1, Ordering::Relaxed);
            }
        }
        set_log_cb(
            Some(count_hook),
            UData(std::sync::Arc::as_ptr(&counter) as *mut libc::c_void),
        );

        let total = THREADS * LINES;
        let mut stuck: Vec<(usize, usize)> = Vec::new();
        for round in 0..ROUNDS {
            counter.store(0, Ordering::SeqCst);
            std::thread::scope(|s| {
                for t in 0..THREADS {
                    s.spawn(move || {
                        for i in 0..LINES {
                            emit_error_line(&format!("own-burst-{round}-{t}-{i}"));
                        }
                    });
                }
            });
            // No line is emitted here: a queued line is delivered by the drain alone.
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(50);
            while counter.load(Ordering::SeqCst) < total && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_micros(250));
            }
            let got = counter.load(Ordering::SeqCst);
            if got < total {
                stuck.push((round, got));
                if stuck.len() == 5 {
                    break;
                }
            }
        }
        assert!(
            stuck.is_empty(),
            "rounds (round, delivered of {total}) with lines left in the queue: {stuck:?}"
        );
    }

    /// A line raised while the thread defers its logs reaches the hook after the deferral
    /// ends, and in order.
    #[test]
    fn log_lines_raised_under_deferring_are_delivered_after_it() {
        let _lock = test_log_hook_lock();
        let seen = Mutex::new(Vec::<String>::new());
        let _restore = RestoreLogCb;
        extern "C" fn record_cb(msg: *const i8, udata: *mut libc::c_void) {
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }
                .to_str()
                .unwrap_or_default()
                .to_owned();
            if line.starts_with("own-deferred-") {
                unsafe { &*(udata as *mut Mutex<Vec<String>>) }
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(line);
            }
        }
        set_log_cb(
            Some(record_cb),
            UData(&seen as *const Mutex<Vec<String>> as *mut libc::c_void),
        );

        emit_error_line("own-deferred-before");
        {
            let _outer = Deferring::enter();
            emit_error_line("own-deferred-1");
            {
                let _inner = Deferring::enter();
                emit_error_line("own-deferred-2");
            }
            assert!(
                seen.lock().unwrap_or_else(|e| e.into_inner()).len() == 1,
                "nothing is delivered while the deferral is on"
            );
        }
        emit_error_line("own-deferred-after");
        let lines = seen.lock().unwrap_or_else(|e| e.into_inner());
        let tail: Vec<&str> = lines
            .iter()
            .map(|l| l.rsplit('-').next().unwrap_or_default())
            .collect();
        assert_eq!(tail, ["before", "1", "2", "after"]);
    }

    /// The hook called for the first deferred line may itself defer its logs (the client state
    /// lock does): that nested deferral must not take the remaining lines of the outer one.
    #[test]
    fn log_hook_called_for_a_deferred_line_does_not_take_the_remaining_lines() {
        let _lock = test_log_hook_lock();
        let seen = Mutex::new(Vec::<String>::new());
        let _restore = RestoreLogCb;
        extern "C" fn nested_deferring_cb(msg: *const i8, udata: *mut libc::c_void) {
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }
                .to_str()
                .unwrap_or_default()
                .to_owned();
            if !line.starts_with("own-nested-") {
                return;
            }
            let nested = line == "own-nested-1";
            unsafe { &*(udata as *mut Mutex<Vec<String>>) }
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(line);
            if nested {
                let _state_lock = Deferring::enter();
                emit_error_line("raised by the hook under a lock");
            }
        }
        set_log_cb(
            Some(nested_deferring_cb),
            UData(&seen as *const Mutex<Vec<String>> as *mut libc::c_void),
        );

        {
            let _outer = Deferring::enter();
            emit_error_line("own-nested-1");
            emit_error_line("own-nested-2");
        }
        let lines = seen.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(
            lines.iter().map(String::as_str).collect::<Vec<_>>(),
            ["own-nested-1", "own-nested-2"],
            "every deferred line must reach the hook after the nested deferral"
        );
    }

    #[test]
    fn log_lines_of_other_threads_wait_for_the_running_log_cb() {
        use std::sync::Arc;
        use std::sync::Condvar;
        use std::time::Duration;

        struct Gate {
            entered: (Mutex<bool>, Condvar),
            release: (Mutex<bool>, Condvar),
            passed: AtomicBool,
        }
        struct Probe {
            gate: Gate,
            /// Thread of each delivered line, in delivery order.
            calls: Mutex<Vec<(String, std::thread::ThreadId)>>,
        }

        /// The first line stays inside the hook until the test lets it go. Lines of other
        /// tests arrive here too while the hook is installed: only the test's own are recorded.
        extern "C" fn gating_cb(msg: *const i8, udata: *mut libc::c_void) {
            let probe = unsafe { &*(udata as *const Probe) };
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }
                .to_str()
                .unwrap_or_default()
                .to_owned();
            if !line.starts_with("own-") {
                return;
            }
            probe
                .calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((line, std::thread::current().id()));
            if !probe.gate.passed.swap(true, Ordering::SeqCst) {
                let (lock, cv) = &probe.gate.entered;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                cv.notify_all();
                let (lock, cv) = &probe.gate.release;
                let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
                while !*g {
                    let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                    g = ng;
                    if res.timed_out() {
                        break;
                    }
                }
            }
        }

        /// Raises a line on a new thread; the channel reports that the call returned.
        fn emit_on_thread(
            _probe: &Arc<Probe>,
            line: &'static str,
        ) -> std::sync::mpsc::Receiver<()> {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                emit_error_line(line);
                let _ = tx.send(());
            });
            rx
        }

        let _lock = test_log_hook_lock();

        let probe = Arc::new(Probe {
            gate: Gate {
                entered: (Mutex::new(false), Condvar::new()),
                release: (Mutex::new(false), Condvar::new()),
                passed: AtomicBool::new(false),
            },
            calls: Mutex::new(Vec::new()),
        });
        let _restore = RestoreLogCb;
        set_log_cb(
            Some(gating_cb),
            UData(Arc::as_ptr(&probe) as *mut libc::c_void),
        );
        let wait = Duration::from_secs(5);

        // The hook runs on another thread and stays inside its first call.
        let holder_done = emit_on_thread(&probe, "own-first");
        {
            let (lock, cv) = &probe.gate.entered;
            let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*g {
                let (ng, res) = cv.wait_timeout(g, wait).unwrap();
                g = ng;
                if res.timed_out() {
                    break;
                }
            }
            assert!(*g, "the hook did not start");
        }

        // Lines raised on other threads meanwhile: their threads do not wait for the hook.
        let queued: Vec<_> = ["own-1", "own-2", "own-3"]
            .iter()
            .map(|line| emit_on_thread(&probe, line))
            .collect();
        for done in &queued {
            done.recv_timeout(wait)
                .expect("a thread raising a line must not wait for the running hook");
        }
        {
            let calls = probe.calls.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(
                calls.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(),
                ["own-first"],
                "lines of other threads wait until the hook returns"
            );
        }

        {
            let (lock, cv) = &probe.gate.release;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
        holder_done
            .recv_timeout(wait)
            .expect("the hook must return once released");
        {
            let calls = probe.calls.lock().unwrap_or_else(|e| e.into_inner());
            let holder = calls[0].1;
            assert_eq!(calls.len(), 4, "every queued line is delivered, once");
            assert!(
                calls.iter().all(|c| c.1 == holder),
                "the thread that ran the hook delivers what was queued meanwhile"
            );
            let mut late: Vec<_> = calls[1..].iter().map(|c| c.0.as_str()).collect();
            late.sort_unstable();
            assert_eq!(late, ["own-1", "own-2", "own-3"]);
        }

        // The flag is released: the hook runs again on the thread that raises the line.
        emit_on_thread(&probe, "own-late")
            .recv_timeout(wait)
            .expect("a line raised after the hook returned is delivered right away");
        {
            let calls = probe.calls.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(calls.len(), 5);
            assert_eq!(calls[4].0, "own-late");
            assert_ne!(
                calls[4].1, calls[0].1,
                "the flag must be released after the drain"
            );
        }
    }

    #[test]
    fn log_sink_recovers_from_poisoned_mutex() {
        let _lock = test_log_hook_lock();

        let _ = std::thread::spawn(|| {
            let _g = log_sink().lock().unwrap();
            panic!("poison log_sink");
        })
        .join();
        assert!(log_sink().is_poisoned());

        let calls = AtomicUsize::new(0);
        let _restore = RestoreLogCb;
        extern "C" fn ok_cb(_msg: *const i8, udata: *mut libc::c_void) {
            let counter = unsafe { &*(udata as *const AtomicUsize) };
            counter.fetch_add(1, Ordering::SeqCst);
        }

        set_log_cb(
            Some(ok_cb),
            UData(&calls as *const AtomicUsize as *mut libc::c_void),
        );
        emit_error_line("after poison");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clear_log_cb();
        emit_error_line("after clear");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn install_into_is_init_only_and_rejects_null_and_user_callback() {
        extern "C" fn cb1(_msg: *const i8, _udata: *mut libc::c_void) {}
        extern "C" fn cb2(_msg: *const i8, _udata: *mut libc::c_void) {}

        let _lock = test_log_hook_lock();
        let slot: OnceLock<LogSink> = OnceLock::new();
        let u1 = 1usize as *mut libc::c_void;
        let u2 = 2usize as *mut libc::c_void;

        // `None` before the first install is rejected without occupying the slot.
        assert!(!install_into(&slot, None, UData::null()));
        assert!(slot.get().is_none());

        // Refused inside a user callback without occupying the slot.
        {
            let _guard = crate::status::enter_user_callback();
            assert!(!install_into(&slot, Some(cb1), UData(u1)));
        }
        assert!(slot.get().is_none());

        // First valid install succeeds; subsequent calls and `None` keep it unchanged.
        assert!(install_into(&slot, Some(cb1), UData(u1)));
        assert!(!install_into(&slot, Some(cb2), UData(u2)));
        assert!(!install_into(&slot, None, UData::null()));
        let installed = slot.get().expect("slot must remain initialized");
        assert_eq!(installed.cb as usize, cb1 as usize);
        assert_eq!(installed.udata.0, u1);

        // Concurrent first installs: exactly one wins, and the slot holds the winner's pair.
        let race_slot: OnceLock<LogSink> = OnceLock::new();
        let barrier = std::sync::Barrier::new(2);
        let (r1, r2) = std::thread::scope(|s| {
            let t1 = s.spawn(|| {
                barrier.wait();
                install_into(&race_slot, Some(cb1), UData(1usize as *mut libc::c_void))
            });
            let t2 = s.spawn(|| {
                barrier.wait();
                install_into(&race_slot, Some(cb2), UData(2usize as *mut libc::c_void))
            });
            (t1.join().unwrap(), t2.join().unwrap())
        });
        assert_eq!(r1 as u8 + r2 as u8, 1);
        let winner = race_slot.get().expect("race slot must be initialized");
        if r1 {
            assert_eq!(winner.cb as usize, cb1 as usize);
            assert_eq!(winner.udata.0, u1);
        } else {
            assert_eq!(winner.cb as usize, cb2 as usize);
            assert_eq!(winner.udata.0, u2);
        }
    }
}
