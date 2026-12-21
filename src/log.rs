//! Process-global error log sink (optional). Default remains stderr via `eprintln!`.

use crate::UData;
use std::sync::{Mutex, OnceLock};

pub type LogCbackIntern =
    extern "C" fn(message: *const i8, udata: *mut libc::c_void);

struct LogSink {
    cb: Option<LogCbackIntern>,
    udata: UData,
}

fn log_sink() -> &'static Mutex<LogSink> {
    static SINK: OnceLock<Mutex<LogSink>> = OnceLock::new();
    SINK.get_or_init(|| {
        Mutex::new(LogSink {
            cb: None,
            udata: UData::null(),
        })
    })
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

struct LogCbGuard;

impl LogCbGuard {
    fn try_enter() -> Option<Self> {
        IN_LOG_CB.with(|flag| {
            if flag.get() {
                None
            } else {
                flag.set(true);
                Some(Self)
            }
        })
    }
}

impl Drop for LogCbGuard {
    fn drop(&mut self) {
        IN_LOG_CB.with(|flag| flag.set(false));
    }
}

/// Install or clear the global log callback. `None` restores stderr-only behavior.
pub fn set_log_cb(cb: Option<LogCbackIntern>, udata: UData) {
    let mut sink = log_sink().lock().unwrap_or_else(|e| e.into_inner());
    sink.cb = cb;
    sink.udata = udata;
}

/// Emit an error line: hook if set, otherwise `eprintln!`.
pub fn emit_error_line(line: &str) {
    let (cb, udata) = {
        let sink = log_sink().lock().unwrap_or_else(|e| e.into_inner());
        (sink.cb, sink.udata.0)
    };
    if let Some(cb) = cb {
        if let Some(_guard) = LogCbGuard::try_enter() {
            if let Ok(c) = std::ffi::CString::new(line) {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _in_user_cb = crate::status::enter_user_callback();
                    cb(c.as_ptr(), udata);
                })) {
                    Ok(()) => return,
                    Err(payload) => {
                        let detail = crate::status::panic_payload_message(payload.as_ref());
                        eprintln!("liner: panic in log callback: {}", detail);
                        eprintln!("{}", line);
                        return;
                    }
                }
            }
        }
    }
    eprintln!("{}", line);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            set_log_cb(None, UData::null());
        }
    }

    #[test]
    fn log_cb_reentrancy_does_not_recurse_infinitely() {
        let _lock = test_log_hook_lock();
        let _restore = RestoreLogCb;

        let calls = AtomicUsize::new(0);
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
        let _restore = RestoreLogCb;

        let inside = AtomicUsize::new(0);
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
        assert_eq!(inside.load(Ordering::SeqCst), 1, "log callback must run inside the user-callback flag");
        assert!(!crate::status::in_user_callback(), "flag must be cleared after the callback returns");
    }

    #[test]
    fn log_sink_recovers_from_poisoned_mutex() {
        let _lock = test_log_hook_lock();
        let _restore = RestoreLogCb;

        let _ = std::thread::spawn(|| {
            let _g = log_sink().lock().unwrap();
            panic!("poison log_sink");
        })
        .join();
        assert!(log_sink().is_poisoned());

        let calls = AtomicUsize::new(0);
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

        set_log_cb(None, UData::null());
        emit_error_line("after clear");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
