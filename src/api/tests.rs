use super::*;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn fns_return_false_on_null_client_without_derefing_args() {
    unsafe {
        assert!(!lnr_send_to(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            true
        ));
        assert!(!lnr_send_all(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            true
        ));
        assert!(!lnr_subscribe(ptr::null_mut(), ptr::null()));
        assert!(!lnr_unsubscribe(ptr::null_mut(), ptr::null()));
        assert!(!lnr_refresh_address_topic(ptr::null_mut(), ptr::null()));
        assert!(!lnr_clear_stored_messages(ptr::null_mut()));
        assert!(!lnr_clear_addresses_of_topic(ptr::null_mut()));
        assert!(!lnr_delete_client(ptr::null_mut()));
        assert!(!lnr_set_status_cb(ptr::null_mut(), None, ptr::null_mut()));
        assert_eq!(lnr_last_error_code(ptr::null_mut()), 0);
        assert!(!lnr_set_advertise_addr(ptr::null_mut(), ptr::null()));
        assert!(!lnr_stop(ptr::null_mut()));
        assert!(!lnr_is_running(ptr::null_mut()));
        assert!(lnr_advertise_addr(ptr::null_mut()).is_null());
        assert!(lnr_bound_listen_addr(ptr::null_mut()).is_null());
        assert!(lnr_published_addr(ptr::null_mut()).is_null());
        assert!(!lnr_list_addresses(
            ptr::null_mut(),
            ptr::null(),
            None,
            ptr::null_mut()
        ));
        assert_eq!(lnr_pending_count(ptr::null_mut()), -1);
        assert!(!lnr_pending_by_peer(ptr::null_mut(), None, ptr::null_mut()));
        assert!(lnr_last_error_message(ptr::null_mut()).is_null());
        assert!(!lnr_version().is_null());
    }
}

#[test]
fn send_to_rejects_zero_data_size_without_ub() {
    unsafe {
        // With null client, we must not dereference pointers at all.
        assert!(!lnr_send_to(
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
            0,
            true
        ));
    }
}

extern "C" fn log_hook_sets_flag(msg: *const i8, udata: *mut libc::c_void) {
    if udata.is_null() || msg.is_null() {
        return;
    }
    let s = unsafe { std::ffi::CStr::from_ptr(msg) };
    if s.to_bytes().windows(b"Error".len()).any(|w| w == b"Error") {
        unsafe {
            (*(udata as *const AtomicBool)).store(true, Ordering::SeqCst);
        }
    }
}

/// In unit tests `set_log_cb` stays replaceable so `test_log_hook_lock()` callers can install and
/// clear hooks, but it still refuses while the hook runs on another thread: retry briefly.
unsafe fn set_log_cb_when_quiet(cb: super::callbacks::LogCbackC, udata: *mut libc::c_void) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if lnr_set_log_cb(cb, udata) {
            return true;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "lnr_set_log_cb was not accepted in time"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[test]
fn log_hook_receives_print_error_from_null_client() {
    let _lock = crate::log::test_log_hook_lock();
    let seen = AtomicBool::new(false);
    unsafe {
        assert!(set_log_cb_when_quiet(
            Some(log_hook_sets_flag),
            &seen as *const AtomicBool as *mut libc::c_void,
        ));
        assert!(!lnr_delete_client(ptr::null_mut()));
        assert!(set_log_cb_when_quiet(None, ptr::null_mut()));
    }
    assert!(seen.load(Ordering::SeqCst));
}

#[test]
fn runtime_limits_reject_zero_and_roundtrip() {
    let _lock = settings::test_limits_lock();
    let prev_max = unsafe { lnr_get_max_message_size() };
    let prev_thr = unsafe { lnr_get_compress_threshold() };
    let prev_q = unsafe { lnr_get_max_send_queue() };
    unsafe {
        assert!(!lnr_set_max_message_size(0));
        assert!(!lnr_set_compress_threshold(0));
        assert!(lnr_set_max_message_size(12345));
        assert_eq!(lnr_get_max_message_size(), 12345);
        assert!(lnr_set_compress_threshold(6789));
        assert_eq!(lnr_get_compress_threshold(), 6789);
        assert!(lnr_set_max_send_queue(42));
        assert_eq!(lnr_get_max_send_queue(), 42);
        assert!(lnr_set_max_send_queue(0)); // unlimited allowed
        assert_eq!(lnr_get_max_send_queue(), 0);
        assert!(lnr_set_max_message_size(prev_max));
        assert!(lnr_set_compress_threshold(prev_thr));
        assert!(lnr_set_max_send_queue(prev_q));
    }
}

#[test]
fn version_matches_cargo_pkg() {
    unsafe {
        let p = lnr_version();
        assert!(!p.is_null());
        let s = std::ffi::CStr::from_ptr(p).to_str().unwrap();
        assert_eq!(s, env!("CARGO_PKG_VERSION"));
    }
}

#[test]
fn ffi_catch_returns_value_or_default_on_panic() {
    assert_eq!(ffi_catch("ok_op", 0, || 42), 42);
    assert!(!ffi_catch("str_panic", false, || -> bool {
        panic!("boom str");
    }));
    assert_eq!(
        ffi_catch("string_panic", -1i64, || -> i64 {
            panic!("{}", "boom string");
        }),
        -1
    );
    let p: *const i8 = ffi_catch("any_panic", std::ptr::null(), || -> *const i8 {
        std::panic::panic_any(7u8);
    });
    assert!(p.is_null());
}

#[test]
fn ffi_callbacks_contain_rust_closure_panics() {
    let liner = Liner {
        hclient: std::ptr::null_mut(),
        callbacks: Box::new(LinerCallbacks {
            recv: std::cell::UnsafeCell::new(Some(Box::new(|_, _, _| panic!("cb panic")))),
            status: std::cell::UnsafeCell::new(Some(Box::new(|_, _, _, _| panic!("status panic")))),
        }),
    };
    let to = CString::new("topic_to").unwrap();
    let from = CString::new("topic_from").unwrap();
    let msg = CString::new("event").unwrap();
    let payload = b"hello";
    let udata = (&*liner.callbacks as *const LinerCallbacks) as *mut libc::c_void;

    cb_(
        to.as_ptr(),
        from.as_ptr(),
        payload.as_ptr(),
        payload.len(),
        udata,
    );
    status_cb_(1, to.as_ptr(), from.as_ptr(), msg.as_ptr(), udata);
}

#[cfg(feature = "sqlite")]
#[test]
fn ffi_catch_client_sets_internal_last_error_on_panic() {
    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_catch_client_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let uname = CString::new("ffi_panic_node").unwrap();
    let topic = CString::new("ffi_panic_topic").unwrap();
    let host = CString::new("127.0.0.1:0").unwrap();
    let path_c = CString::new(db_path.to_str().unwrap()).unwrap();

    unsafe {
        assert!(!ffi_catch_client(
            "lnr_null_op",
            std::ptr::null_mut(),
            false,
            || -> bool { panic!("null boom") }
        ));

        let client = lnr_new_client_sqlite(
            uname.as_ptr(),
            topic.as_ptr(),
            host.as_ptr(),
            path_c.as_ptr(),
        );
        assert!(!client.is_null());
        assert_eq!(lnr_last_error_code(client), ErrorCode::Ok.as_i32());

        let ok = ffi_catch_client("lnr_test_op", client, false, || -> bool {
            panic!("client boom");
        });
        assert!(!ok);
        assert_eq!(lnr_last_error_code(client), ErrorCode::Internal.as_i32());
        let msg_ptr = lnr_last_error_message(client);
        assert!(!msg_ptr.is_null());
        let msg = CStr::from_ptr(msg_ptr).to_str().unwrap();
        assert!(
            msg.contains("lnr_test_op: panicked: client boom"),
            "got: {msg}"
        );

        assert!(lnr_delete_client(client));
    }
    let _ = std::fs::remove_file(&db_path);
}

/// `Liner::send_to` / `send_all` call the client without the C entry point; a topic with an
/// interior NUL is refused as it was through it: an empty topic, `LNR_ERR_INVALID_ARG`.
#[cfg(feature = "sqlite")]
#[test]
fn liner_send_refuses_a_topic_with_an_interior_nul_like_the_c_entry_point() {
    let db_path = std::env::temp_dir().join(format!(
        "liner_nul_topic_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut liner = Liner::new_sqlite(
        "liner_nul_node",
        "liner_nul_t",
        "127.0.0.1:0",
        db_path.to_str().unwrap(),
    );
    assert!(!liner.send_to("topic\0tail", b"x", false));
    assert_eq!(liner.last_error_code(), ErrorCode::InvalidArg.as_i32());
    assert_eq!(liner.last_error_message(), "topic name empty");
    assert!(!liner.send_all("topic\0tail", b"x", false));
    assert_eq!(liner.last_error_code(), ErrorCode::InvalidArg.as_i32());
    drop(liner);
    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn liner_run_is_idempotent_and_preserves_first_callback() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    let db_path = std::env::temp_dir().join(format!(
        "liner_run_idemp_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_str = db_path.to_str().unwrap();

    let first_hits = Arc::new(AtomicUsize::new(0));
    let second_hits = Arc::new(AtomicUsize::new(0));
    let f_clone = Arc::clone(&first_hits);
    let s_clone = Arc::clone(&second_hits);

    let mut rx = Liner::new_sqlite("rx_idemp_c", "rx_idemp_t", "127.0.0.1:0", db_str);
    assert!(rx.run(Box::new(move |_to, _from, _data| {
        f_clone.fetch_add(1, Ordering::SeqCst);
    })));
    assert!(rx.is_running());
    // Second run() while running must return true and keep the first callback.
    assert!(rx.run(Box::new(move |_to, _from, _data| {
        s_clone.fetch_add(1, Ordering::SeqCst);
    })));
    assert!(rx.subscribe("idemp_topic"));

    let mut tx = Liner::new_sqlite("tx_idemp_c", "tx_idemp_t", "127.0.0.1:0", db_str);
    assert!(tx.run(Box::new(|_to, _from, _data| {})));
    assert!(tx.send_to("idemp_topic", b"ping", false));

    let deadline = Instant::now() + Duration::from_secs(5);
    while first_hits.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(first_hits.load(Ordering::SeqCst), 1);
    assert_eq!(second_hits.load(Ordering::SeqCst), 0);

    assert!(tx.stop());
    assert!(rx.stop());
    drop(tx);
    drop(rx);
    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn liner_run_keeps_active_recv_callback_when_sender_dead() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    struct DropTracker {
        active: Arc<AtomicBool>,
        dropped_while_active: Arc<AtomicBool>,
    }

    impl Drop for DropTracker {
        fn drop(&mut self) {
            if self.active.load(Ordering::SeqCst) {
                self.dropped_while_active.store(true, Ordering::SeqCst);
            }
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_run_dead_snd_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_str = db_path.to_str().unwrap();

    let active = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let exited_before_release = Arc::new(AtomicBool::new(false));
    let dropped_while_active = Arc::new(AtomicBool::new(false));

    let tracker = DropTracker {
        active: Arc::clone(&active),
        dropped_while_active: Arc::clone(&dropped_while_active),
    };
    let active_cb = Arc::clone(&active);
    let entered_cb = Arc::clone(&entered);
    let release_cb = Arc::clone(&release);
    let exited_cb = Arc::clone(&exited_before_release);

    let mut rx = Liner::new_sqlite("rx_dead_snd_c", "rx_dead_snd_t", "127.0.0.1:0", db_str);
    let panic_guard = crate::sender::test_inject_wdelay_panic("rx_dead_snd_c");
    assert!(rx.run(Box::new(move |_to, _from, _data| {
        let _keep = &tracker;
        active_cb.store(true, Ordering::SeqCst);
        entered_cb.store(true, Ordering::SeqCst);
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while !release_cb.load(Ordering::SeqCst) && Instant::now() < wait_deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        if !release_cb.load(Ordering::SeqCst) {
            exited_cb.store(true, Ordering::SeqCst);
        }
        active_cb.store(false, Ordering::SeqCst);
    })));
    assert!(rx.subscribe("dead_snd_topic"));

    let dead_deadline = Instant::now() + Duration::from_secs(5);
    while rx.is_running() && Instant::now() < dead_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(panic_guard);
    assert!(
        !rx.is_running(),
        "sender_thread panic should flip is_running() to false"
    );

    let mut tx = Liner::new_sqlite("tx_dead_snd_c", "tx_dead_snd_t", "127.0.0.1:0", db_str);
    assert!(tx.run(Box::new(|_to, _from, _data| {})));
    assert!(tx.send_to("dead_snd_topic", b"hello", false));

    let cb_deadline = Instant::now() + Duration::from_secs(5);
    while !entered.load(Ordering::SeqCst) && Instant::now() < cb_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        entered.load(Ordering::SeqCst),
        "receive_thread must still deliver after sender death"
    );

    // Calling run() while is_running() == false but state.is_run == true must keep ucback1 alive.
    let second_called = Arc::new(AtomicBool::new(false));
    let second_cb = Arc::clone(&second_called);
    let run_ret = rx.run(Box::new(move |_to, _from, _data| {
        second_cb.store(true, Ordering::SeqCst);
    }));
    assert!(run_ret);
    assert!(
        !dropped_while_active.load(Ordering::SeqCst),
        "active recv callback was dropped during execution"
    );

    release.store(true, Ordering::SeqCst);
    let exit_deadline = Instant::now() + Duration::from_secs(5);
    while active.load(Ordering::SeqCst) && Instant::now() < exit_deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!exited_before_release.load(Ordering::SeqCst));
    assert!(!second_called.load(Ordering::SeqCst));

    assert!(tx.stop());
    assert!(rx.stop());
    drop(tx);
    drop(rx);
    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn ffi_early_rejects_set_invalid_arg_last_error() {
    use std::ffi::CString;

    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_early_err_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let cname = CString::new("ffi_err_c").unwrap();
    let topic = CString::new("ffi_err_t").unwrap();
    let addr = CString::new("127.0.0.1:0").unwrap();
    let db = CString::new(db_path.to_str().unwrap()).unwrap();
    let empty = CString::new("").unwrap();
    let valid_topic = CString::new("other_t").unwrap();
    let bad_utf8: [i8; 2] = [-1i8, 0];
    let payload = b"abc";

    unsafe {
        let client =
            lnr_new_client_sqlite(cname.as_ptr(), topic.as_ptr(), addr.as_ptr(), db.as_ptr());
        assert!(!client.is_null());

        let invalid = ErrorCode::InvalidArg as i32;

        assert!(!lnr_subscribe(client, std::ptr::null()));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_subscribe(client, empty.as_ptr()));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_unsubscribe(client, bad_utf8.as_ptr()));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_send_to(
            client,
            std::ptr::null(),
            payload.as_ptr(),
            payload.len(),
            false
        ));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_send_to(
            client,
            valid_topic.as_ptr(),
            std::ptr::null(),
            payload.len(),
            false
        ));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_send_to(
            client,
            empty.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            false
        ));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_send_all(
            client,
            valid_topic.as_ptr(),
            std::ptr::null(),
            payload.len(),
            false
        ));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(!lnr_set_advertise_addr(client, bad_utf8.as_ptr()));
        assert_eq!(lnr_last_error_code(client), invalid);

        assert!(lnr_delete_client(client));
    }

    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn r6_null_receive_cb_and_empty_native_args_rejected() {
    use std::ffi::CString;

    assert!(Client::new_sqlite("", "topic", "127.0.0.1:0", ":memory:").is_none());
    assert!(Client::new_sqlite("name", "", "127.0.0.1:0", ":memory:").is_none());
    assert!(Client::new_sqlite("name", "topic", "", ":memory:").is_none());
    assert!(Client::new_sqlite("name", "topic", "127.0.0.1:0", "").is_none());

    unsafe {
        let name = CString::new("r6_null_cb").unwrap();
        let topic = CString::new("r6_topic").unwrap();
        let addr = CString::new("127.0.0.1:0").unwrap();
        let db = CString::new(":memory:").unwrap();
        let c = lnr_new_client_sqlite(name.as_ptr(), topic.as_ptr(), addr.as_ptr(), db.as_ptr());
        assert!(!c.is_null());
        assert!(!lnr_run(c, None, std::ptr::null_mut()));
        assert_eq!(
            lnr_last_error_code(c),
            crate::error::ErrorCode::InvalidArg as i32
        );
        lnr_delete_client(c);
    }
}

/// `lnr_set_status_cb` is init-only (set once with a non-null callback before the first `run`):
/// `NULL` and repeat calls are refused with `LNR_ERR_INVALID_ARG` both while the callback runs
/// and after it returns, and the first callback stays in place.
#[cfg(feature = "sqlite")]
#[test]
fn ffi_set_status_cb_is_init_only() {
    use crate::error::ErrorCode;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};

    /// The callback runs on its thread until the test lets it go.
    struct Gate {
        entered: AtomicBool,
        go: AtomicBool,
        calls: AtomicUsize,
    }

    // No assertions inside callbacks: a panic in an `extern "C"` function aborts.
    extern "C" fn gated_cb(
        _: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        udata: *mut libc::c_void,
    ) {
        let gate = unsafe { &*(udata as *const Gate) };
        gate.calls.fetch_add(1, SeqCst);
        gate.entered.store(true, SeqCst);
        while !gate.go.load(SeqCst) {
            std::thread::sleep(Duration::from_micros(50));
        }
    }

    struct Release<'a>(&'a AtomicBool);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }

    /// Joins the thread on unwind too: its callback must return before `gate` is freed.
    struct Join(Option<std::thread::JoinHandle<()>>);
    impl Drop for Join {
        fn drop(&mut self) {
            if let Some(worker) = self.0.take() {
                let _ = worker.join();
            }
        }
    }

    /// Deletes the client on unwind too (init-only status callback cannot be cleared).
    struct Delete(*mut Client);
    unsafe impl Send for Delete {}
    impl Drop for Delete {
        fn drop(&mut self) {
            unsafe {
                lnr_delete_client(self.0);
            }
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_set_cb_busy_{}_{}.db",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
    let name_c = CString::new("set_cb_busy").unwrap();
    let topic_c = CString::new("set_cb_busy_t").unwrap();
    let host_c = CString::new("127.0.0.1:0").unwrap();

    unsafe {
        let c = lnr_new_client_sqlite(
            name_c.as_ptr(),
            topic_c.as_ptr(),
            host_c.as_ptr(),
            db_c.as_ptr(),
        );
        assert!(!c.is_null());
        let delete = Delete(c);
        let gate = Box::new(Gate {
            entered: AtomicBool::new(false),
            go: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        });
        assert!(
            !lnr_set_status_cb(c, None, std::ptr::null_mut()),
            "null status callback must be refused before first set"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);
        assert!(lnr_set_status_cb(
            c,
            Some(gated_cb),
            (&*gate as *const Gate) as *mut libc::c_void
        ));

        // Raises a status on a new thread; that thread makes no call of the library.
        let raise = |c_addr: usize| {
            Join(Some(std::thread::spawn(move || {
                (*(c_addr as *const Client))
                    .status_emitter()
                    .emit(1, "topic", "peer", "message");
            })))
        };
        let c_addr = c as usize;
        // Below `gate`, so on unwind the callback is released, then joined, before `gate`
        // is freed.
        let worker = raise(c_addr);
        let release = Release(&gate.go);
        let deadline = Instant::now() + Duration::from_secs(3);
        while !gate.entered.load(SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            gate.entered.load(SeqCst),
            "the status callback did not start on its thread"
        );

        assert!(
            !lnr_set_status_cb(c, None, std::ptr::null_mut()),
            "the clear must be refused while the status callback runs on another thread"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);
        assert!(
            !lnr_set_status_cb(c, Some(gated_cb), std::ptr::null_mut()),
            "replace must be refused while the status callback runs on another thread"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);

        drop(release);
        drop(worker);

        // The refused calls left the callback in place.
        drop(raise(c_addr));
        assert_eq!(
            gate.calls.load(SeqCst),
            2,
            "a refused call removed the callback"
        );

        // Init-only: still refused after the callback returned.
        assert!(!lnr_set_status_cb(c, None, std::ptr::null_mut()));
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);
        assert!(!lnr_set_status_cb(c, Some(gated_cb), std::ptr::null_mut()));
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);
        drop(raise(c_addr));
        assert_eq!(
            gate.calls.load(SeqCst),
            3,
            "the first callback stays installed"
        );
        drop(delete);
    }

    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn ffi_delete_client_busy_and_set_status_cb_refused_after_run() {
    use crate::error::ErrorCode;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::time::{Duration, Instant};

    /// Keeps the enumeration callback running until the test releases it.
    struct Hold {
        entered: AtomicBool,
        release: AtomicBool,
    }

    extern "C" fn hold_cb(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
        // No assertions inside callbacks: a panic in an `extern "C"` function aborts.
        let hold = unsafe { &*(ud as *const Hold) };
        hold.entered.store(true, SeqCst);
        while !hold.release.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    extern "C" fn noop_recv(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        _: *mut libc::c_void,
    ) {
    }

    extern "C" fn noop_status(
        _: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        _: *mut libc::c_void,
    ) {
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_delete_busy_{}_{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
    let name_c = CString::new("delete_busy").unwrap();
    let topic_c = CString::new("delete_busy_t").unwrap();
    let host_c = CString::new("127.0.0.1:0").unwrap();

    unsafe {
        let c = lnr_new_client_sqlite(
            name_c.as_ptr(),
            topic_c.as_ptr(),
            host_c.as_ptr(),
            db_c.as_ptr(),
        );
        assert!(!c.is_null());
        assert!(lnr_run(c, Some(noop_recv), std::ptr::null_mut()));

        let hold = Box::new(Hold {
            entered: AtomicBool::new(false),
            release: AtomicBool::new(false),
        });
        let hold_addr = (&*hold as *const Hold) as usize;
        // Raw pointers are not `Send`: pass the handle and the context as integers.
        let c_addr = c as usize;
        let list_thread = std::thread::spawn(move || {
            lnr_list_addresses(
                c_addr as *mut Client,
                topic_c.as_ptr(),
                Some(hold_cb),
                hold_addr as *mut libc::c_void,
            )
        });

        let deadline = Instant::now() + Duration::from_secs(3);
        while !hold.entered.load(SeqCst) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            hold.entered.load(SeqCst),
            "enumeration callback did not start"
        );

        assert!(
            !lnr_delete_client(c),
            "delete must be refused while a call is in flight"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::Busy as i32);
        assert!(
            lnr_is_running(c),
            "refused delete leaves the client registered and running"
        );

        assert!(
            !lnr_set_status_cb(c, Some(noop_status), std::ptr::null_mut()),
            "set_status_cb must be refused after the first run"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);

        hold.release.store(true, SeqCst);
        assert!(
            list_thread.join().unwrap(),
            "the enumeration call itself completes"
        );
        assert!(
            !lnr_set_status_cb(c, Some(noop_status), std::ptr::null_mut()),
            "set_status_cb stays refused after the call returns (already run)"
        );
        assert_eq!(lnr_last_error_code(c), ErrorCode::InvalidArg as i32);
        assert!(
            lnr_delete_client(c),
            "delete succeeds once the call has returned"
        );
    }
}

/// `lnr_stop` inside a user callback (the enumeration callback of `lnr_list_addresses`, the
/// log hook raised inside one, `receive_cb`) is refused with `LNR_ERR_INVALID_ARG` and
/// changes nothing: the client keeps running until it is stopped after the callback has
/// returned. `lnr_set_log_cb` is refused there too. While another call on the handle is in flight,
/// a stop from outside a callback is refused with `LNR_ERR_BUSY` and changes nothing.
#[cfg(feature = "sqlite")]
#[test]
fn ffi_stop_inside_callbacks_is_refused_and_is_busy_while_a_call_is_in_flight() {
    use crate::error::ErrorCode;
    use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering::SeqCst};
    use std::sync::{Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// Records what `lnr_stop` and `lnr_set_log_cb` returned when made from inside a
    /// callback. No assertions inside callbacks: a panic in an `extern "C"` function aborts
    /// the process.
    struct Probe {
        handle: usize,
        stop_res: AtomicI32,
        last_err: AtomicI32,
        running_after: AtomicI32,
        log_cb_res: AtomicI32,
        calls: AtomicUsize,
    }

    impl Probe {
        fn new(handle: *mut Client) -> Self {
            Self {
                handle: handle as usize,
                stop_res: AtomicI32::new(-1),
                last_err: AtomicI32::new(-1),
                running_after: AtomicI32::new(-1),
                log_cb_res: AtomicI32::new(-1),
                calls: AtomicUsize::new(0),
            }
        }

        /// `lnr_stop` and `lnr_set_log_cb` from inside a user callback.
        unsafe fn run(&self) {
            self.calls.fetch_add(1, SeqCst);
            let handle = self.handle as *mut Client;
            self.stop_res.store(lnr_stop(handle) as i32, SeqCst);
            self.last_err.store(lnr_last_error_code(handle), SeqCst);
            self.running_after
                .store(lnr_is_running(handle) as i32, SeqCst);
            self.log_cb_res
                .store(lnr_set_log_cb(None, std::ptr::null_mut()) as i32, SeqCst);
        }

        fn assert_refused(&self) {
            assert!(self.calls.load(SeqCst) >= 1, "callback did not run");
            assert_eq!(
                self.stop_res.load(SeqCst),
                0,
                "lnr_stop must be refused inside a callback"
            );
            assert_eq!(self.last_err.load(SeqCst), ErrorCode::InvalidArg as i32);
            assert_eq!(
                self.running_after.load(SeqCst),
                1,
                "a refused stop must leave the client running"
            );
            assert_eq!(
                self.log_cb_res.load(SeqCst),
                0,
                "lnr_set_log_cb must be refused inside a callback"
            );
        }
    }

    /// Enumeration callback that raises a log line: the hook runs nested inside it.
    extern "C" fn raising_list_cb(_: *const i8, _: *const i8, _: *mut libc::c_void) {
        crate::log::emit_error_line("probe: a log line raised inside an enumeration callback");
    }

    /// The log hook. It is process-global: lines of other tests arrive here too while it is
    /// installed, so only the line raised by this test inside a user callback counts.
    extern "C" fn probe_log(msg: *const i8, ud: *mut libc::c_void) {
        let own = unsafe { std::ffi::CStr::from_ptr(msg) }
            .to_string_lossy()
            .contains("probe: a log line raised inside an enumeration callback");
        if own && crate::status::in_user_callback() {
            unsafe { (&*(ud as *const Probe)).run() };
        }
    }

    extern "C" fn probe_recv(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        ud: *mut libc::c_void,
    ) {
        unsafe { (&*(ud as *const Probe)).run() };
    }

    extern "C" fn noop_recv(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        _: *mut libc::c_void,
    ) {
    }

    /// Keeps one `lnr_list_addresses` call in flight until the test releases it.
    struct Held {
        entered: (Mutex<bool>, Condvar),
        release: (Mutex<bool>, Condvar),
    }

    extern "C" fn holding_list_cb(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
        let held = unsafe { &*(ud as *const Held) };
        {
            let (lock, cv) = &held.entered;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
        let (lock, cv) = &held.release;
        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            g = ng;
            if res.timed_out() {
                break;
            }
        }
    }

    /// Puts the process-global hook back even when the test fails.
    struct ClearLogCb;

    impl Drop for ClearLogCb {
        fn drop(&mut self) {
            unsafe { set_log_cb_when_quiet(None, std::ptr::null_mut()) };
        }
    }

    /// Waits for the library to answer a call that it refuses `LNR_ERR_BUSY` while a callback
    /// has not returned.
    fn settles(mut try_call: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if try_call() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_stop_cb_{}_{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
    let host_c = CString::new("127.0.0.1:0").unwrap();

    // A) Enumeration callback of lnr_list_addresses, with the log hook raised inside it.
    unsafe {
        let n1 = CString::new("cb_stop_list").unwrap();
        let t1 = CString::new("cb_stop_list_t").unwrap();
        let c1 = lnr_new_client_sqlite(n1.as_ptr(), t1.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert_ne!(c1, std::ptr::null_mut(), "client must be created");
        assert!(lnr_run(c1, Some(noop_recv), std::ptr::null_mut()));

        let probe = Probe::new(c1);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        // The hook is process-global: under the test lock, and for one call only.
        let _hook_lock = crate::log::test_log_hook_lock();
        let clear = ClearLogCb;
        assert!(set_log_cb_when_quiet(Some(probe_log), ud));
        assert!(lnr_list_addresses(
            c1,
            t1.as_ptr(),
            Some(raising_list_cb),
            std::ptr::null_mut()
        ));
        // A thread of another test may be inside the process-global hook: then this line is
        // delivered by it once that call returns.
        assert!(
            settles(|| probe.calls.load(SeqCst) > 0),
            "the log hook was not called for the line raised inside the callback"
        );
        drop(clear);
        drop(_hook_lock);
        probe.assert_refused();
        assert!(lnr_is_running(c1), "the client keeps running");
        assert!(lnr_stop(c1), "outside a callback stop works");
        assert!(!lnr_is_running(c1));
        assert!(lnr_delete_client(c1), "outside a callback delete works");
    }

    // B) receive_cb on the listener's receive thread.
    let nl = CString::new("cb_stop_lis").unwrap();
    let tl = CString::new("cb_stop_rx_t").unwrap();
    let lis = unsafe {
        let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert_ne!(lis, std::ptr::null_mut(), "client must be created");
        lis
    };
    let probe = Probe::new(lis);
    let ud = (&probe as *const Probe) as *mut libc::c_void;
    assert!(unsafe { lnr_run(lis, Some(probe_recv), ud) });

    let mut snd = Liner::new_sqlite(
        "cb_stop_snd",
        "cb_stop_snd_t",
        "127.0.0.1:0",
        db_path.to_str().unwrap(),
    );
    assert!(snd.run(Box::new(|_: &str, _: &str, _: &[u8]| {})));
    assert!(snd.send_to("cb_stop_rx_t", b"probe", false));

    let deadline = Instant::now() + Duration::from_secs(3);
    while probe.calls.load(SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        settles(|| probe.running_after.load(SeqCst) >= 0),
        "receive_cb did not return in time"
    );
    probe.assert_refused();
    assert!(unsafe { lnr_is_running(lis) }, "the client keeps running");
    assert!(
        settles(|| unsafe { lnr_stop(lis) }),
        "outside a callback stop works"
    );
    assert!(!unsafe { lnr_is_running(lis) });
    assert!(
        settles(|| unsafe { lnr_delete_client(lis) }),
        "outside a callback delete works"
    );
    drop(snd);

    // C) Another call is in flight on another thread.
    let (c3, t3) = unsafe {
        let n3 = CString::new("cb_stop_held").unwrap();
        let t3 = CString::new("cb_stop_held_t").unwrap();
        let c3 = lnr_new_client_sqlite(n3.as_ptr(), t3.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert_ne!(c3, std::ptr::null_mut(), "client must be created");
        assert!(lnr_run(c3, Some(noop_recv), std::ptr::null_mut()));
        (c3, t3)
    };
    let held = Held {
        entered: (Mutex::new(false), Condvar::new()),
        release: (Mutex::new(false), Condvar::new()),
    };
    let c3_addr = c3 as usize;
    let refused = std::thread::scope(|s| {
        let worker = s.spawn(|| unsafe {
            lnr_list_addresses(
                c3_addr as *mut Client,
                t3.as_ptr(),
                Some(holding_list_cb),
                (&held as *const Held) as *mut libc::c_void,
            )
        });
        {
            let (lock, cv) = &held.entered;
            let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                if res.timed_out() {
                    break;
                }
            }
            assert!(*g, "lnr_list_addresses did not reach its callback");
        }
        let stop_res = unsafe { lnr_stop(c3) } as i32;
        let last_err = unsafe { lnr_last_error_code(c3) };
        let running = unsafe { lnr_is_running(c3) };
        {
            let (lock, cv) = &held.release;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
        (stop_res, last_err, running, worker.join().is_ok())
    });
    assert_eq!(
        refused.0, 0,
        "lnr_stop must be refused while another call is in flight"
    );
    assert_eq!(refused.1, ErrorCode::Busy as i32);
    assert!(refused.2, "a refused stop must leave the client running");
    assert!(refused.3, "lnr_list_addresses must return");
    assert!(
        unsafe { lnr_stop(c3) },
        "after that call returned, stop works"
    );
    assert!(!unsafe { lnr_is_running(c3) });
    assert!(unsafe { lnr_delete_client(c3) });

    let _ = std::fs::remove_file(&db_path);
}

/// A log line raised by a failed call while the client state is locked (`client_fail!`) is
/// delivered after the lock is released: the log hook can call back into the same client.
/// From inside the hook a stop is refused like from any other user callback.
#[cfg(feature = "sqlite")]
#[test]
fn log_hook_raised_under_the_client_state_lock_can_call_back_into_the_client() {
    use crate::error::ErrorCode;
    use std::sync::atomic::{AtomicBool, AtomicI32, Ordering::SeqCst};
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    /// What the hook did while it was armed. No assertions inside it: a panic in an
    /// `extern "C"` function aborts the process.
    struct Probe {
        liner: *mut Liner,
        armed: AtomicBool,
        lines: Mutex<Vec<String>>,
        done: AtomicBool,
        stop: AtomicI32,
        running_after: AtomicI32,
        err_after: AtomicI32,
    }
    unsafe impl Sync for Probe {}

    extern "C" fn probe_log(msg: *const i8, ud: *mut libc::c_void) {
        let probe = unsafe { &*(ud as *const Probe) };
        if !probe.armed.load(SeqCst) {
            return;
        }
        let line = unsafe { std::ffi::CStr::from_ptr(msg) }
            .to_string_lossy()
            .into_owned();
        // The hook is process-global: lines of other tests arrive here too while it is armed.
        if !line.contains("you can't add_peer_addr") {
            return;
        }
        probe
            .lines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(line);
        unsafe {
            let liner = &mut *probe.liner;
            // Each of them takes the client state lock.
            let _ = liner.pending_count();
            let _ = liner.bound_listen_addr();
            let _ = liner.send_to("t_x", b"x", false);
            probe.stop.store(liner.stop() as i32, SeqCst);
            let handle = liner.hclient;
            probe.err_after.store(lnr_last_error_code(handle), SeqCst);
            probe
                .running_after
                .store(lnr_is_running(handle) as i32, SeqCst);
        }
        probe.done.store(true, SeqCst);
    }

    /// Puts the process-global hook back even when the test fails.
    struct ClearLogCb;

    impl Drop for ClearLogCb {
        fn drop(&mut self) {
            unsafe { set_log_cb_when_quiet(None, std::ptr::null_mut()) };
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_logcb_getter_{}_{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut liner = Liner::new_sqlite(
        "logcb_getter",
        "t_x",
        "127.0.0.1:0",
        db_path.to_str().unwrap(),
    );
    assert!(liner.run(Box::new(|_: &str, _: &str, _: &[u8]| {})));
    let handle = liner.hclient;

    let probe = Probe {
        liner: (&mut liner as *mut Liner),
        armed: AtomicBool::new(false),
        lines: Mutex::new(Vec::new()),
        done: AtomicBool::new(false),
        stop: AtomicI32::new(-1),
        running_after: AtomicI32::new(-1),
        err_after: AtomicI32::new(-1),
    };
    let ud = (&probe as *const Probe) as *mut libc::c_void;
    // The hook is process-global: under the test lock.
    let _hook_lock = crate::log::test_log_hook_lock();
    let clear = ClearLogCb;
    assert!(unsafe { set_log_cb_when_quiet(Some(probe_log), ud) });

    // The failing call runs on a thread of its own: a deadlock in the hook fails the wait
    // below instead of hanging the test.
    probe.armed.store(true, SeqCst);
    let liner_addr = &mut liner as *mut Liner as usize;
    let (tx, rx) = std::sync::mpsc::channel::<bool>();
    std::thread::spawn(move || {
        // SAFETY: the wrapper outlives this thread; the test thread only reads its handle.
        let ok = unsafe { (&mut *(liner_addr as *mut Liner)).add_peer_addr("") };
        let _ = tx.send(ok);
    });
    let ok = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the call must return: its log line is not delivered under the client state lock");
    probe.armed.store(false, SeqCst);
    assert!(!ok, "an empty peer address is rejected");
    // A thread of another test may be inside the process-global hook: then this line is
    // delivered by it once that call returns.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !probe.done.load(SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(clear);
    drop(_hook_lock);

    assert!(
        probe.done.load(SeqCst),
        "the hook was called for the line of the failed call and returned"
    );
    assert!(
        !probe
            .lines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty(),
        "the failed call raises a log line"
    );
    assert_eq!(
        probe.stop.load(SeqCst),
        0,
        "stop is refused inside the log hook"
    );
    assert_eq!(probe.err_after.load(SeqCst), ErrorCode::InvalidArg as i32);
    assert_eq!(
        probe.running_after.load(SeqCst),
        1,
        "a refused stop must leave the client running"
    );
    assert!(
        unsafe { lnr_is_running(handle) },
        "the client keeps running"
    );
    drop(liner);

    let _ = std::fs::remove_file(&db_path);
}

#[cfg(feature = "sqlite")]
#[test]
fn ffi_delete_client_and_set_status_cb_are_refused_inside_callbacks() {
    use crate::error::ErrorCode;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};

    /// Records what the two forbidden calls returned when made from inside a callback.
    /// No assertions inside callbacks: a panic in an `extern "C"` function aborts the process.
    struct Probe {
        handle: *mut Client,
        delete_res: AtomicI32,
        set_cb_res: AtomicI32,
        last_err: AtomicI32,
        calls: AtomicUsize,
        /// Whether `lnr_set_log_cb` is tried from the callback too.
        probe_log_cb: bool,
        log_cb_res: AtomicI32,
        /// The callback has returned from `run`: its refusals are all recorded by then.
        done: AtomicBool,
    }

    impl Probe {
        fn new(handle: *mut Client, probe_log_cb: bool) -> Self {
            Self {
                handle,
                delete_res: AtomicI32::new(-1),
                set_cb_res: AtomicI32::new(-1),
                last_err: AtomicI32::new(0),
                calls: AtomicUsize::new(0),
                probe_log_cb,
                log_cb_res: AtomicI32::new(-1),
                done: AtomicBool::new(false),
            }
        }

        /// Both calls, made from inside a user callback.
        unsafe fn run(&self) {
            self.calls.fetch_add(1, SeqCst);
            self.delete_res
                .store(lnr_delete_client(self.handle) as i32, SeqCst);
            self.last_err
                .store(lnr_last_error_code(self.handle), SeqCst);
            self.set_cb_res.store(
                lnr_set_status_cb(self.handle, None, std::ptr::null_mut()) as i32,
                SeqCst,
            );
            if self.probe_log_cb {
                self.log_cb_res
                    .store(lnr_set_log_cb(None, std::ptr::null_mut()) as i32, SeqCst);
            }
            self.done.store(true, SeqCst);
        }

        /// Waits for the callback to return from `run`.
        fn wait_done(&self) {
            let deadline = Instant::now() + Duration::from_secs(6);
            while !self.done.load(SeqCst) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                self.done.load(SeqCst),
                "the callback did not return in time"
            );
        }

        fn assert_refused(&self) {
            assert!(self.calls.load(SeqCst) >= 1, "callback did not run");
            assert_eq!(
                self.delete_res.load(SeqCst),
                0,
                "lnr_delete_client must be refused"
            );
            assert_eq!(
                self.set_cb_res.load(SeqCst),
                0,
                "lnr_set_status_cb must be refused"
            );
            assert_eq!(self.last_err.load(SeqCst), ErrorCode::InvalidArg as i32);
        }

        fn assert_log_cb_refused(&self) {
            assert_eq!(
                self.log_cb_res.load(SeqCst),
                0,
                "lnr_set_log_cb must be refused inside a callback"
            );
        }
    }

    extern "C" fn probe_pending(
        _: *const i8,
        _: *const i8,
        _: *const i8,
        _: i64,
        ud: *mut libc::c_void,
    ) {
        let probe = unsafe { &*(ud as *const Probe) };
        unsafe { probe.run() };
    }

    extern "C" fn noop_recv(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        _: *mut libc::c_void,
    ) {
    }
    extern "C" fn probe_list(_: *const i8, _: *const i8, ud: *mut libc::c_void) {
        let probe = unsafe { &*(ud as *const Probe) };
        unsafe { probe.run() };
    }
    extern "C" fn probe_recv(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        ud: *mut libc::c_void,
    ) {
        let probe = unsafe { &*(ud as *const Probe) };
        unsafe { probe.run() };
    }
    extern "C" fn probe_status(
        _: i32,
        _: *const i8,
        _: *const i8,
        _: *const i8,
        ud: *mut libc::c_void,
    ) {
        let probe = unsafe { &*(ud as *const Probe) };
        unsafe { probe.run() };
    }

    fn wait_calls(probe: &Probe) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && probe.calls.load(SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(10));
        }
        probe.wait_done();
        probe.assert_refused();
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_ffi_refused_in_cb_{}_{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db_c = CString::new(db_path.to_str().unwrap()).unwrap();
    let host_c = CString::new("127.0.0.1:0").unwrap();

    // A) Enumeration callback of lnr_list_addresses.
    unsafe {
        let n1 = CString::new("refuse_list").unwrap();
        let t1 = CString::new("refuse_list_t").unwrap();
        let c1 = lnr_new_client_sqlite(n1.as_ptr(), t1.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert!(!c1.is_null());
        assert!(lnr_run(c1, Some(noop_recv), std::ptr::null_mut()));

        let probe = Probe::new(c1, false);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        assert!(lnr_list_addresses(c1, t1.as_ptr(), Some(probe_list), ud));
        probe.assert_refused();
        assert!(
            lnr_is_running(c1),
            "refused delete must leave the client running"
        );
        assert!(lnr_delete_client(c1), "outside a callback delete works");
    }

    // B) receive_cb on the listener's receive thread.
    unsafe {
        let nl = CString::new("refuse_rx_lis").unwrap();
        let tl = CString::new("refuse_rx_t").unwrap();
        let ns = CString::new("refuse_rx_snd").unwrap();
        let ts = CString::new("refuse_rx_snd_t").unwrap();
        let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        let snd = lnr_new_client_sqlite(ns.as_ptr(), ts.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert!(!lis.is_null() && !snd.is_null());

        let probe = Probe::new(lis, true);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        assert!(lnr_run(lis, Some(probe_recv), ud));
        assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

        let payload = b"refuse-me";
        assert!(lnr_send_to(
            snd,
            tl.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            false
        ));
        wait_calls(&probe);
        // `lnr_set_log_cb` is refused inside the callback.
        probe.wait_done();
        probe.assert_log_cb_refused();
        assert!(
            lnr_is_running(lis),
            "refused delete must leave the client running"
        );
        assert!(lnr_delete_client(lis));
        assert!(lnr_delete_client(snd));
    }

    // C) status_cb on the sender's background thread.
    unsafe {
        let nl = CString::new("refuse_st_lis").unwrap();
        let tl = CString::new("refuse_st_t").unwrap();
        let ns = CString::new("refuse_st_snd").unwrap();
        let ts = CString::new("refuse_st_snd_t").unwrap();
        let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        let snd = lnr_new_client_sqlite(ns.as_ptr(), ts.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert!(!lis.is_null() && !snd.is_null());

        let probe = Probe::new(snd, true);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        assert!(lnr_set_status_cb(snd, Some(probe_status), ud));
        assert!(lnr_run(lis, Some(noop_recv), std::ptr::null_mut()));
        assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

        let payload = b"trigger-status";
        assert!(lnr_send_to(
            snd,
            tl.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            false
        ));
        assert!(lnr_stop(lis));
        wait_calls(&probe);
        // No call of the library is in flight on the sender's background thread either.
        probe.wait_done();
        probe.assert_log_cb_refused();
        assert!(
            lnr_is_running(snd),
            "refused delete must leave the client running"
        );
        assert!(lnr_delete_client(snd));
        assert!(lnr_delete_client(lis));
    }

    // D) Log callback, on the thread that emits the line.
    {
        /// Restores stderr-only logging when the block ends.
        struct Unhook;
        impl Drop for Unhook {
            fn drop(&mut self) {
                unsafe { set_log_cb_when_quiet(None, std::ptr::null_mut()) };
            }
        }
        extern "C" fn probe_log(msg: *const i8, ud: *mut libc::c_void) {
            // Only the line this case emits: `Probe::run` reports its own refusals to the hook.
            let is_probe = unsafe { std::ffi::CStr::from_ptr(msg) }
                .to_bytes()
                .ends_with(b"log-probe");
            if is_probe {
                let probe = unsafe { &*(ud as *const Probe) };
                unsafe { probe.run() };
            }
        }
        let _hook_lock = crate::log::test_log_hook_lock();
        let _unhook = Unhook;
        unsafe {
            let n = CString::new("refuse_log").unwrap();
            let t = CString::new("refuse_log_t").unwrap();
            let c = lnr_new_client_sqlite(n.as_ptr(), t.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
            assert!(!c.is_null());
            assert!(lnr_run(c, Some(noop_recv), std::ptr::null_mut()));
            let probe = Probe::new(c, false);
            let ud = (&probe as *const Probe) as *mut libc::c_void;
            assert!(set_log_cb_when_quiet(Some(probe_log), ud));
            crate::log::emit_error_line("log-probe");
            probe.assert_refused();
            assert!(
                lnr_is_running(c),
                "refused delete must leave the client running"
            );
            assert!(lnr_delete_client(c), "outside a callback delete works");
        }
    }

    // E) Enumeration callback of lnr_list_peer_addrs.
    unsafe {
        let n = CString::new("refuse_peers").unwrap();
        let t = CString::new("refuse_peers_t").unwrap();
        let addr = CString::new("127.0.0.1:1").unwrap();
        let c = lnr_new_client_sqlite(n.as_ptr(), t.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert!(!c.is_null());
        assert!(
            lnr_add_peer_addr(c, addr.as_ptr()),
            "a peer address is saved before run"
        );
        assert!(lnr_run(c, Some(noop_recv), std::ptr::null_mut()));

        let probe = Probe::new(c, false);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        assert!(lnr_list_peer_addrs(c, Some(probe_list), ud));
        probe.assert_refused();
        assert!(
            lnr_is_running(c),
            "refused delete must leave the client running"
        );
        assert!(lnr_delete_client(c), "outside a callback delete works");
    }

    // F) Enumeration callback of lnr_pending_by_peer: the stopped sender has an offline queue.
    unsafe {
        let nl = CString::new("refuse_pd_lis").unwrap();
        let tl = CString::new("refuse_pd_t").unwrap();
        let ns = CString::new("refuse_pd_snd").unwrap();
        let ts = CString::new("refuse_pd_snd_t").unwrap();
        let lis = lnr_new_client_sqlite(nl.as_ptr(), tl.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        let snd = lnr_new_client_sqlite(ns.as_ptr(), ts.as_ptr(), host_c.as_ptr(), db_c.as_ptr());
        assert!(!lis.is_null() && !snd.is_null());
        assert!(lnr_run(lis, Some(noop_recv), std::ptr::null_mut()));
        assert!(lnr_run(snd, Some(noop_recv), std::ptr::null_mut()));

        let payload = b"offline";
        assert!(lnr_send_to(
            snd,
            tl.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            true
        ));
        std::thread::sleep(Duration::from_millis(80));
        assert!(lnr_stop(lis));
        // The route to the peer is known, the peer is down: the at-least-once message waits,
        // and the stop flushes it into the store.
        assert!(lnr_send_to(
            snd,
            tl.as_ptr(),
            payload.as_ptr(),
            payload.len(),
            true
        ));
        assert!(lnr_stop(snd));

        let probe = Probe::new(snd, false);
        let ud = (&probe as *const Probe) as *mut libc::c_void;
        assert!(lnr_pending_by_peer(snd, Some(probe_pending), ud));
        probe.assert_refused();
        assert!(lnr_delete_client(snd), "outside a callback delete works");
        assert!(lnr_delete_client(lis));
    }

    let _ = std::fs::remove_file(&db_path);
}

/// The Rust wrapper dropped inside its own `receive` callback: the delete and the stop are
/// refused there, so the client keeps running and the callbacks are leaked, not freed under
/// the callback. The status callback change is still refused there. From outside the callback
/// the client is stopped and deleted by hand.
#[cfg(feature = "sqlite")]
#[test]
// The slot crosses threads only inside `SharedLiner`, whose unsafe impls are explained below.
#[allow(clippy::arc_with_non_send_sync)]
fn liner_wrapper_dropped_inside_own_callback_leaks_its_callbacks_and_keeps_the_client_running() {
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Sets the flag when the closure that owns it is dropped.
    #[derive(Clone)]
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }

    /// `Liner` holds a raw pointer and is not `Send`; the client behind it is, and the
    /// receive callback runs on the listener thread.
    struct SharedLiner(Arc<Mutex<Option<Liner>>>);
    unsafe impl Send for SharedLiner {}
    unsafe impl Sync for SharedLiner {}
    impl SharedLiner {
        /// Reached through a method so the closure captures the wrapper, not its field.
        fn with<R>(&self, f: impl FnOnce(&mut Option<Liner>) -> R) -> R {
            let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
            f(&mut guard)
        }
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_wrapper_own_callback_{}_{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let db = db_path.to_str().unwrap();
    let host = "127.0.0.1:0";

    let slot = Arc::new(Mutex::new(None));
    let recv_dropped = DropFlag(Arc::new(AtomicBool::new(false)));
    let status_dropped = DropFlag(Arc::new(AtomicBool::new(false)));
    let set_result = Arc::new(AtomicI32::new(-1));
    let handle_out = Arc::new(AtomicUsize::new(0));
    let called = Arc::new(AtomicBool::new(false));
    // Whether both callbacks were still alive when the drop from the callback had returned.
    let alive_after_drop = Arc::new(AtomicBool::new(false));

    let mut lis = Liner::new_sqlite("wrap_lis", "wrap_t", host, db);
    {
        let flag = status_dropped.clone();
        assert!(lis.set_status_callback(Some(Box::new(
            move |_: i32, _: &str, _: &str, _: &str| {
                let _ = &flag;
            },
        ))));
    }
    {
        let shared = SharedLiner(Arc::clone(&slot));
        let flag = recv_dropped.clone();
        let set_result = Arc::clone(&set_result);
        let handle_out = Arc::clone(&handle_out);
        let called = Arc::clone(&called);
        let alive_after_drop = Arc::clone(&alive_after_drop);
        let recv_alive = Arc::clone(&recv_dropped.0);
        let status_alive = Arc::clone(&status_dropped.0);
        assert!(lis.run(Box::new(move |_: &str, _: &str, _: &[u8]| {
            let _ = &flag;
            called.store(true, SeqCst);
            // The status callback change is refused by the library inside a callback.
            let taken = shared.with(|slot| {
                let liner = slot.as_mut().expect("the wrapper must be in the slot");
                handle_out.store(liner.hclient as usize, SeqCst);
                set_result.store(liner.set_status_callback(None) as i32, SeqCst);
                slot.take()
            });
            drop(taken);
            alive_after_drop.store(
                !recv_alive.load(SeqCst) && !status_alive.load(SeqCst),
                SeqCst,
            );
        })));
    }
    *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(lis);

    let mut snd = Liner::new_sqlite("wrap_snd", "wrap_snd_t", host, db);
    assert!(snd.run(Box::new(|_: &str, _: &str, _: &[u8]| {})));
    assert!(snd.send_to("wrap_t", b"own-callback", false));

    let deadline = Instant::now() + Duration::from_secs(5);
    while !called.load(SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(called.load(SeqCst), "receive callback did not run");

    let handle = handle_out.load(SeqCst) as *mut Client;
    assert!(!handle.is_null());
    drop(snd);
    assert_eq!(
        set_result.load(SeqCst),
        0,
        "set_status_callback must be refused inside a callback"
    );
    assert!(
        alive_after_drop.load(SeqCst),
        "the callbacks must not be freed under the callback that dropped the wrapper"
    );
    // Inside the callback both the delete and the stop of the dropped wrapper are refused:
    // the client keeps running. It is stopped and deleted from outside; the callbacks stay
    // leaked — nothing frees them, and nothing points at them any more.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !unsafe { lnr_stop(handle) } && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !unsafe { lnr_is_running(handle) },
        "stopped from outside the callback, the wrapper dropped inside it leaves a stopped client"
    );
    assert!(unsafe { lnr_delete_client(handle) });
    assert!(
        !recv_dropped.0.load(SeqCst) && !status_dropped.0.load(SeqCst),
        "the callbacks of a wrapper dropped inside its callback are leaked, not freed"
    );

    let _ = std::fs::remove_file(&db_path);
}

/// The getters of the wrapper take the live-handle guard, like the C API: a client deleted by
/// its raw handle is refused with `None` instead of being read through freed memory.
#[cfg(feature = "sqlite")]
#[test]
fn liner_getters_refuse_a_client_deleted_by_its_raw_handle() {
    let db_path = std::env::temp_dir().join("liner_rx_deleted_getters.db");
    let mut liner = Liner::new_sqlite(
        "rx_deleted_getters",
        "rx_deleted_t",
        "127.0.0.1:0",
        db_path.to_str().unwrap(),
    );
    assert!(
        liner.list_addresses("rx_deleted_t").is_some(),
        "a live client is read"
    );
    // SAFETY: the handle was created by `new_sqlite` and is deleted once, here.
    assert!(
        unsafe { lnr_delete_client(liner.hclient) },
        "a client that never ran is deleted"
    );
    assert!(liner.list_addresses("rx_deleted_t").is_none());
    assert!(liner.pending_count().is_none());
    assert!(liner.pending_by_peer().is_none());
    assert!(liner.list_peer_addrs().is_none());
    assert!(liner.bound_listen_addr().is_none());
    assert!(liner.published_addr().is_none());
    assert!(liner.advertise_addr().is_none());

    let _ = std::fs::remove_file(&db_path);
}
