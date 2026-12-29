use super::*;
use crate::UData;
use std::ffi::CStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

/// Serializes tests that start listener/sender threads against a shared Redis/Postgres,
/// and keeps the process-wide panic and poll-error inject flags inside the test that set
/// them: a test that calls `run` on a client holds it for its whole body.
static CLIENT_RUN_TEST_LOCK: Mutex<()> = Mutex::new(());

fn client_run_test_lock() -> std::sync::MutexGuard<'static, ()> {
    CLIENT_RUN_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

extern "C" fn recv_ping_flag(
    _to: *const i8,
    _from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
) {
    unsafe {
        if udata.is_null() {
            return;
        }
        let flag = &*(udata as *const AtomicBool);
        let slice = std::slice::from_raw_parts(data, dsize);
        if slice == b"ping" {
            flag.store(true, Ordering::SeqCst);
        }
    }
}

extern "C" fn recv_noop(
    _to: *const i8,
    _from: *const i8,
    _data: *const u8,
    _dsize: usize,
    _udata: *mut libc::c_void,
) {
}

#[test]
fn str_to_socket_addr_rejects_invalid() {
    assert!(str_to_socket_addr("not-a-socket-addr").is_none());
}

#[test]
fn str_to_socket_addr_accepts_localhost_port() {
    assert!(str_to_socket_addr("127.0.0.1:0").is_some());
    assert!(str_to_socket_addr("localhost:0").is_some());
}

#[test]
fn is_peer_addr_valid_checks_host_and_port() {
    for good in [
        "127.0.0.1:2255",
        "localhost:2255",
        "[::1]:2255",
        "host-name:65535",
    ] {
        assert!(is_peer_addr_valid(good), "{}", good);
    }
    for bad in [
        "not_a_host_port",
        ":2255",
        "127.0.0.1:",
        "127.0.0.1:0",
        "127.0.0.1:70000",
        "127.0.0.1:2255x",
        "a b:2255",
    ] {
        assert!(!is_peer_addr_valid(bad), "{}", bad);
    }
}

/// A success clears the thread's last error like every other method, and a malformed address
/// is refused before the store (`10.md`, 3.3).
#[cfg(feature = "sqlite")]
#[test]
fn add_peer_addr_clears_last_error_and_refuses_malformed_address() {
    let dir =
        std::env::temp_dir().join(format!("liner_peer_addr_last_error_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let client = Client::new_sqlite(
        "unique_peer_addr_last_error",
        "topic_peer_addr_last_error",
        "127.0.0.1:0",
        dir.join("client.sqlite").to_str().unwrap(),
    )
    .expect("client");

    for bad in ["not_a_host_port", "127.0.0.1:0", "127.0.0.1:70000"] {
        assert!(!client.add_peer_addr(bad), "{}", bad);
        assert_eq!(client.last_error(), ErrorCode::InvalidArg, "{}", bad);
    }

    // No other method in between: every success sets the last error to Ok itself, so only
    // the call under test can have cleared it.
    assert!(client.add_peer_addr("localhost:2255"));
    assert_eq!(
        client.last_error(),
        ErrorCode::Ok,
        "{}",
        client.last_error_message()
    );
    assert_eq!(
        client.list_peer_addrs().as_deref(),
        Some(["localhost:2255".to_string()].as_slice()),
        "a refused address is not saved"
    );
}

#[test]
fn compute_published_rewrites_advertise_port_zero() {
    let published =
        compute_published_addr(Some("127.0.0.1:0"), Some("127.0.0.1:34567"), "0.0.0.0:0").unwrap();
    assert_eq!(published, "127.0.0.1:34567");
}

#[cfg(feature = "sqlite")]
#[test]
fn run_maps_listener_startup_err_to_startup_code() {
    let _run_lock = client_run_test_lock();
    let c = Client::new_sqlite("u_startup", "t_startup", "127.0.0.1:0", ":memory:")
        .expect("sqlite client");
    let _force = crate::listener::test_force_listener_new_error();
    let ok = c.run(recv_noop, UData::null());
    assert!(!ok);
    assert_eq!(c.last_error(), ErrorCode::Startup);
    assert!(!c.is_running());
    let rows = c.list_addresses("t_startup").expect("list");
    assert!(
        rows.is_empty(),
        "startup fail must unregist catalog, got {rows:?}"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn run_internal_subscribe_fail_unregisters_catalog() {
    let _run_lock = client_run_test_lock();
    let path = format!(
        "{}/liner_int_sub_fail_{}_{}.sqlite",
        std::env::temp_dir().display(),
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let _ = std::fs::remove_file(&path);
    let topic = "t_int_sub_fail";
    let name = "u_int_sub_fail";
    let c = Client::new_sqlite(name, topic, "127.0.0.1:0", &path).expect("sqlite client");
    {
        let _force = test_force_internal_subscribe_error();
        assert!(!c.run(recv_noop, UData::null()));
    }
    assert_eq!(c.last_error(), ErrorCode::Store);
    assert!(!c.is_running());
    assert!(c.published_addr().is_none());
    let rows = c.list_addresses(topic).expect("list");
    assert!(
        rows.is_empty(),
        "failed run must not leave a catalog row, got {rows:?}"
    );
    assert!(c.stop());
    assert!(c.run(recv_noop, UData::null()));
    assert!(c.is_running());
    let rows = c.list_addresses(topic).expect("list after retry");
    assert!(
        rows.iter().any(|(_, n)| n == name),
        "retry run should register, got {rows:?}"
    );
    assert!(c.stop());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
}

/// The internal channel is in the listener's topic table from the first hello: it is
/// subscribed before the listener starts, so with both failures injected the start fails
/// on the channel. A failed start keeps the subscriptions made before `run`.
#[cfg(feature = "sqlite")]
#[test]
fn run_subscribes_internal_channel_before_listener_start() {
    let _run_lock = client_run_test_lock();
    let path = format!(
        "{}/liner_int_sub_first_{}_{}.sqlite",
        std::env::temp_dir().display(),
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let _ = std::fs::remove_file(&path);
    let topic = "t_int_sub_first";
    let name = "u_int_sub_first";
    let other = "t_int_sub_other";
    let c = Client::new_sqlite(name, topic, "127.0.0.1:0", &path).expect("sqlite client");
    assert!(c.subscribe(other), "subscribe before run");
    {
        let _internal = test_force_internal_subscribe_error();
        let _listener = crate::listener::test_force_listener_new_error();
        assert!(!c.run(recv_noop, UData::null()));
    }
    assert_eq!(
        c.last_error(),
        ErrorCode::Store,
        "the internal channel is subscribed before the listener starts"
    );
    assert!(c.published_addr().is_none());
    for t in [topic, other] {
        let rows = c.list_addresses(t).expect("list");
        assert!(
            rows.is_empty(),
            "failed start left a catalog row for {t}: {rows:?}"
        );
    }
    assert!(c.stop());
    assert!(
        c.run(recv_noop, UData::null()),
        "start without the injections"
    );
    let rows = c.list_addresses(other).expect("list other after the start");
    assert!(
        rows.iter().any(|(_, n)| n == name),
        "the subscription made before the failed start is kept, got {rows:?}"
    );
    assert!(c.stop());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
}

/// The inject flag is thread-local: it does not reach a `run` on another thread.
#[cfg(feature = "sqlite")]
#[test]
fn internal_subscribe_injection_stays_on_its_thread() {
    let _run_lock = client_run_test_lock();
    let path = format!(
        "{}/liner_int_sub_thread_{}_{}.sqlite",
        std::env::temp_dir().display(),
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let _ = std::fs::remove_file(&path);
    let c = &Client::new_sqlite("u_int_sub_thread", "t_int_sub_thread", "127.0.0.1:0", &path)
        .expect("sqlite client");
    let _force = test_force_internal_subscribe_error();
    std::thread::scope(|scope| {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let worker = scope.spawn(move || {
            let started = c.run(recv_noop, UData::null());
            let _ = held.recv_timeout(std::time::Duration::from_secs(10));
            c.stop();
            started
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !c.is_running() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let running = c.is_running();
        let _ = release.send(());
        let started = worker.join().expect("the worker thread panicked");
        assert!(running, "the client of another thread never started");
        assert!(started, "the injection reached a `run` on another thread");
    });
    drop(_force);
    assert!(!c.is_running());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
}

#[cfg(feature = "sqlite")]
#[test]
fn send_to_not_running_sets_last_error() {
    let c = Client::new_sqlite("u_err", "t", "127.0.0.1:0", ":memory:").expect("sqlite client");
    assert!(!c.send_to("other", b"x", false));
    assert_eq!(c.last_error(), ErrorCode::NotRunning);
    assert!(!c.last_error_message().is_empty());
    assert!(
        c.last_error_message().contains("not is running")
            || c.last_error_message().contains("not running")
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn send_rejects_empty_or_oversized_payload() {
    let _run_lock = client_run_test_lock();
    let _limits = crate::settings::test_limits_lock();
    let c = Client::new_sqlite("u_max", "t_max", "127.0.0.1:0", ":memory:").expect("sqlite client");
    assert!(c.run(recv_noop, UData::null()));
    assert!(!c.send_to("other", b"", false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(!c.send_all("other", b"", false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    let prev = crate::settings::max_message_size();
    assert!(crate::settings::set_max_message_size(64));
    let too_big = vec![0u8; 128];
    assert!(!c.send_to("other", &too_big, false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(!c.send_all("other", &too_big, false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(crate::settings::set_max_message_size(prev));
    assert!(c.stop());
}

#[cfg(feature = "sqlite")]
#[test]
fn advertise_while_running_sets_already_running() {
    let _run_lock = client_run_test_lock();
    let c = Client::new_sqlite("u_adv", "t_adv", "127.0.0.1:0", ":memory:").expect("sqlite client");
    assert!(c.run(recv_noop, UData::null()));
    assert!(!c.set_advertise_addr(Some("127.0.0.1:1")));
    assert_eq!(c.last_error(), ErrorCode::AlreadyRunning);
    assert!(c.stop());
}

#[cfg(feature = "sqlite")]
#[test]
fn run_idempotent_clears_last_error_to_ok() {
    let _run_lock = client_run_test_lock();
    let c =
        Client::new_sqlite("u_idemp", "t_idemp", "127.0.0.1:0", ":memory:").expect("sqlite client");
    assert!(c.run(recv_noop, UData::null()));
    let _ = c.send_to("missing", b"x", false);
    assert_ne!(c.last_error(), ErrorCode::Ok);
    assert!(c.run(recv_noop, UData::null()));
    assert_eq!(c.last_error(), ErrorCode::Ok);
    assert!(c.stop());
}

#[cfg(feature = "sqlite")]
#[test]
fn stop_clears_published_keeps_bound_allows_clear_and_rerun() {
    let _run_lock = client_run_test_lock();
    let path = format!(
        "{}/liner_stop_test_{}.sqlite",
        std::env::temp_dir().display(),
        std::process::id()
    );
    let _ = std::fs::remove_file(&path);
    let c = Client::new_sqlite("u_stop", "t_stop", "127.0.0.1:0", &path).expect("sqlite client");
    assert!(c.set_advertise_addr(Some("127.0.0.1:0")));
    assert!(c.run(recv_noop, UData::null()));
    assert!(c.is_running());
    let bound = c.bound_listen_addr();
    assert!(bound.is_some());
    assert!(c.published_addr().is_some());
    assert_eq!(c.published_addr(), bound);
    assert!(c.stop());
    assert!(!c.is_running());
    assert_eq!(c.bound_listen_addr(), bound);
    assert!(c.published_addr().is_none());
    assert!(c.clear_stored_messages());
    assert_eq!(c.last_error(), ErrorCode::Ok);
    assert!(c.run(recv_noop, UData::null()));
    assert!(c.is_running());
    assert!(c.published_addr().is_some());
    assert!(c.stop());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
}

#[cfg(feature = "sqlite")]
#[test]
fn advertise_host_with_ephemeral_port_published() {
    let _run_lock = client_run_test_lock();
    let path = format!(
        "{}/liner_adv_test_{}.sqlite",
        std::env::temp_dir().display(),
        std::process::id()
    );
    let _ = std::fs::remove_file(&path);
    let c = Client::new_sqlite("u_adv2", "t_adv2", "0.0.0.0:0", &path).expect("sqlite client");
    assert!(c.set_advertise_addr(Some("127.0.0.1:0")));
    assert!(c.run(recv_noop, UData::null()));
    let published = c.published_addr().unwrap().to_string();
    assert!(published.starts_with("127.0.0.1:"), "{published}");
    assert!(!published.ends_with(":0"));
    let bound = c.bound_listen_addr().unwrap();
    let bound_port = bound.rsplit(':').next().unwrap();
    assert!(published.ends_with(&format!(":{bound_port}")));
    assert!(c.stop());
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{path}-wal"));
    let _ = std::fs::remove_file(format!("{path}-shm"));
}

#[cfg(feature = "postgres")]
#[test]
fn shared_postgres_two_clients_send_to() {
    let _run_lock = client_run_test_lock();
    let Some(url) = std::env::var("LINER_TEST_POSTGRES_URL").ok() else {
        eprintln!("skip shared_postgres_two_clients_send_to: LINER_TEST_POSTGRES_URL unset");
        return;
    };
    let _pg_lock = crate::store::postgres::test_db_lock();
    crate::store::postgres::test_reset_tables_inner(&url);

    let topic_a = format!("topic_pg_a_{}", std::process::id());
    let topic_b = format!("topic_pg_b_{}", std::process::id());
    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);

    let client_a = Client::new_postgres(
        &format!("pg_a_{}", std::process::id()),
        &topic_a,
        "127.0.0.1:0",
        &url,
    )
    .expect("client_a");
    assert!(client_a.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));
    assert!(client_a.bound_listen_addr().is_some());

    let client_b = Client::new_postgres(
        &format!("pg_b_{}", std::process::id()),
        &topic_b,
        "127.0.0.1:0",
        &url,
    )
    .expect("client_b");
    assert!(client_b.run(recv_noop, UData::null()));
    assert!(client_b.refresh_address_topic(&topic_a));

    let mut sent = false;
    for _ in 0..400 {
        if client_b.send_to(&topic_a, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sent, "send_to should succeed once routes connect");

    for _ in 0..500 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "peer A should receive ping"
    );

    drop(client_b);
    drop(client_a);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
    crate::store::postgres::test_reset_tables_inner(&url);
}

#[cfg(feature = "sqlite")]
#[test]
fn isolated_sqlite_peer_addr_opens_routes_from_hello_ack() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_peer_addr_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_a = dir.join("a.sqlite");
    let db_b = dir.join("b.sqlite");
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_a = format!("127.0.0.1:{}", free_port());
    let addr_b = format!("127.0.0.1:{}", free_port());
    let topic_a = "topic_a_peer_addr";

    // A knows nothing about B; B knows A by address only.
    let client_a = Client::new_sqlite(
        "unique_a_peer_addr",
        topic_a,
        &addr_a,
        db_a.to_str().unwrap(),
    )
    .expect("client_a");
    let flag_a = Box::into_raw(Box::new(AtomicBool::new(false)));
    assert!(client_a.run(recv_ping_flag, UData(flag_a as *mut libc::c_void),));

    let client_b = Client::new_sqlite(
        "unique_b_peer_addr",
        "topic_b_peer_addr",
        &addr_b,
        db_b.to_str().unwrap(),
    )
    .expect("client_b");
    assert!(!client_b.add_peer_addr(""), "empty peer address");
    assert!(client_b.add_peer_addr(&addr_a));
    assert!(
        client_b.add_peer_addr(&addr_a),
        "a repeated address is accepted"
    );
    let flag_b = Box::into_raw(Box::new(AtomicBool::new(false)));
    assert!(client_b.run(recv_ping_flag, UData(flag_b as *mut libc::c_void),));
    assert!(!client_b.add_peer_addr(&addr_a), "peer address after run");

    let mut sent = false;
    for _ in 0..400 {
        // Isolated files: A's acks never reach B's store, so at-most-once only.
        if client_b.send_to(topic_a, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sent, "route to the peer address was not opened");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !unsafe { &*flag_a }.load(Ordering::Acquire) {
        assert!(
            std::time::Instant::now() < deadline,
            "ping over the peer address was not delivered"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(unsafe { Box::from_raw(flag_a) });

    // Reverse: A learned B (name, address, topics) from B's hello.
    let mut sent_back = false;
    for _ in 0..400 {
        if client_a.send_to("topic_b_peer_addr", b"ping", false) {
            sent_back = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        sent_back,
        "reverse route from the peer's hello was not opened"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !unsafe { &*flag_b }.load(Ordering::Acquire) {
        assert!(
            std::time::Instant::now() < deadline,
            "reverse ping was not delivered"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(unsafe { Box::from_raw(flag_b) });
    client_a.stop();
    client_b.stop();
}

#[cfg(feature = "sqlite")]
#[test]
/// The sender starts while its peer is down. Nothing is known about the peer then; the
/// first send after the peer comes up greets it itself and goes through.
fn isolated_sqlite_peer_up_after_sender_run() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_late_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let db_l = dir.join("l.sqlite");
    let topic_l = "topic_iso_late";
    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_s = format!("127.0.0.1:{}", free_port());
    let addr_l = format!("127.0.0.1:{}", free_port());

    let sender = Client::new_sqlite(
        "unique_s_late",
        "topic_iso_late_s",
        &addr_s,
        db_s.to_str().unwrap(),
    )
    .expect("sender");
    assert!(sender.add_peer_addr(&addr_l));
    assert!(sender.run(recv_noop, UData::null()));
    assert!(
        !sender.send_to(topic_l, b"ping", false),
        "the peer is down: its topics are unknown, nothing to send to"
    );

    let listener = Client::new_sqlite("unique_l_late", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener");
    assert!(listener.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));

    let mut sent = false;
    for _ in 0..400 {
        // Isolated DB paths: the listener's acks live in its own file; at_least_once is not used.
        if sender.send_to(topic_l, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        sent,
        "send_to should greet the peer and succeed once it is up"
    );

    for _ in 0..500 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "the peer should receive"
    );

    drop(listener);
    drop(sender);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn isolated_sqlite_two_clients_via_peer_addr() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_a = dir.join("a.sqlite");
    let db_b = dir.join("b.sqlite");

    let topic_a = "topic_iso_a";
    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);

    // Separate database files: each side knows only the other's address (`add_peer_addr`
    // before `run`); names, topics and keys come from the hello-ack. Both addresses are
    // picked up front, as a deployment configures them.
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_a = format!("127.0.0.1:{}", free_port());
    let addr_b = format!("127.0.0.1:{}", free_port());

    let client_a = Client::new_sqlite("unique_a_iso", topic_a, &addr_a, db_a.to_str().unwrap())
        .expect("client_a");
    assert!(client_a.add_peer_addr(&addr_b));

    assert!(client_a.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));

    let client_b = Client::new_sqlite(
        "unique_b_iso",
        "topic_iso_b",
        &addr_b,
        db_b.to_str().unwrap(),
    )
    .expect("client_b");
    assert!(client_b.add_peer_addr(&addr_a));
    assert!(client_b.run(recv_noop, UData::null()));

    let mut sent = false;
    for _ in 0..400 {
        // Isolated DB paths: listener acks live in A's file; B's sender must not use at_least_once.
        if client_b.send_to(topic_a, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sent, "send_to should succeed once routes connect");

    for _ in 0..500 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "peer A should receive"
    );

    drop(client_b);
    drop(client_a);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A peer address added with `add_peer_addr` is kept in the store under the client's
/// `unique_name`: the next client with the same name and file greets it without a new
/// `add_peer_addr`, the list is readable and an address can be forgotten before `run()`.
#[cfg(feature = "sqlite")]
#[test]
fn saved_peer_addr_survives_the_client_and_is_listed_and_deleted() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_saved_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_a = dir.join("a.sqlite");
    let db_b = dir.join("b.sqlite");
    let topic_a = "topic_iso_saved_a";

    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);

    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_a = format!("127.0.0.1:{}", free_port());
    let addr_b = format!("127.0.0.1:{}", free_port());
    let name_b = "unique_b_saved";

    let client_a = Client::new_sqlite("unique_a_saved", topic_a, &addr_a, db_a.to_str().unwrap())
        .expect("client_a");
    assert!(client_a.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void)));

    // The first process configures the peer once.
    {
        let client_b =
            Client::new_sqlite(name_b, "topic_iso_saved_b", &addr_b, db_b.to_str().unwrap())
                .expect("client_b");
        assert_eq!(client_b.list_peer_addrs(), Some(Vec::<String>::new()));
        assert!(!client_b.del_peer_addr(""), "empty peer address");
        assert!(client_b.add_peer_addr(&addr_a));
        assert!(
            client_b.add_peer_addr(&addr_a),
            "a repeated address is accepted"
        );
        assert_eq!(client_b.list_peer_addrs(), Some(vec![addr_a.clone()]));
        assert!(client_b.del_peer_addr(&addr_a));
        assert!(!client_b.del_peer_addr(&addr_a), "it is not saved any more");
        assert_eq!(client_b.list_peer_addrs(), Some(Vec::<String>::new()));
        assert!(client_b.add_peer_addr(&addr_a));
    }

    // The next process: the same name and file, no `add_peer_addr`.
    let client_b = Client::new_sqlite(name_b, "topic_iso_saved_b", &addr_b, db_b.to_str().unwrap())
        .expect("client_b again");
    assert_eq!(client_b.list_peer_addrs(), Some(vec![addr_a.clone()]));
    assert!(client_b.run(recv_noop, UData::null()));
    assert!(!client_b.del_peer_addr(&addr_a), "del_peer_addr after run");
    assert_eq!(client_b.last_error(), ErrorCode::AlreadyRunning);
    assert_eq!(
        client_b.list_peer_addrs(),
        Some(vec![addr_a.clone()]),
        "listed while running"
    );

    let mut sent = false;
    for _ in 0..400 {
        if client_b.send_to(topic_a, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sent, "the saved peer is greeted on demand");
    for _ in 0..500 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "peer A should receive"
    );

    // The list belongs to the client's `unique_name`, not to the file.
    drop(client_b);
    let client_c = Client::new_sqlite(
        "unique_c_saved",
        "topic_iso_saved_c",
        &format!("127.0.0.1:{}", free_port()),
        db_b.to_str().unwrap(),
    )
    .expect("client_c");
    assert_eq!(client_c.list_peer_addrs(), Some(Vec::<String>::new()));

    drop(client_c);
    drop(client_a);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn isolated_sqlite_listener_restart_without_subscription_refuses_the_topic() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_restart_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let db_l = dir.join("l.sqlite");
    let topic_s = "topic_iso_rs_s";
    let topic_l = "topic_iso_rs_l";
    let t_a = "iso_rs_a";
    let t_b = "iso_rs_b";
    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = Box::into_raw(delivered);
    let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_s = format!("127.0.0.1:{}", free_port());
    let addr_l = format!("127.0.0.1:{}", free_port());

    let listener = Client::new_sqlite("unique_l_rs", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener");
    assert!(listener.subscribe(t_a));
    assert!(listener.subscribe(t_b));
    assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
    let sender = Client::new_sqlite("unique_s_rs", topic_s, &addr_s, db_s.to_str().unwrap())
        .expect("sender");
    assert!(sender.add_peer_addr(&addr_l));
    assert!(sender.run(recv_noop, UData::null()));
    let send_until = |client: &Client, topic: &str, payload: &[u8]| {
        (0..400).any(|_| {
            if client.send_to(topic, payload, false) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        })
    };
    assert!(send_until(&sender, t_a, b"a1"));
    assert!(send_until(&sender, t_b, b"b1"));
    assert!(wait_for_cond(Duration::from_secs(5), || {
        let got = delivered();
        got.iter().any(|m| m == "a1") && got.iter().any(|m| m == "b1")
    }));

    // The listener restarts without `t_b`; the sender keeps running.
    drop(listener);
    let listener = Client::new_sqlite("unique_l_rs", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener again");
    assert!(listener.subscribe(t_a));
    assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));

    // At most once: a send that raced the old connection's close is lost with it, so the
    // send is repeated until the reconnected route serves it.
    let served = (0..400).any(|_| {
        let _ = sender.send_to(t_a, b"a2", false);
        if delivered().iter().any(|m| m == "a2") {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
        false
    });
    assert!(served, "the topic kept by the listener is served again");

    // `send_all` too: the listener is still in the cache of the topic, but its new hello-ack
    // does not list the topic. A warm path that went by the address alone would queue the
    // copy as taken and answer `true`.
    let refused_all = (0..400).any(|_| {
        if !sender.send_all(t_b, b"b3", false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
        false
    });
    assert!(
        refused_all,
        "send_all must refuse the topic the listener no longer lists"
    );
    assert_eq!(sender.last_error(), ErrorCode::NoAddr);

    // A send that raced the reconnect may be accepted and then dropped by the writer; the
    // route is refused for good once the new hello-ack is in.
    let refused = (0..400).any(|_| {
        if !sender.send_to(t_b, b"b2", false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
        false
    });
    assert!(
        refused,
        "send_to must refuse the topic the listener no longer lists"
    );
    assert_eq!(sender.last_error(), ErrorCode::NoAddr);
    std::thread::sleep(Duration::from_millis(300));
    let got = delivered();
    assert!(
        !got.iter().any(|m| m == "b2" || m == "b3"),
        "nothing may reach the peer under another topic: {:?}",
        got
    );

    drop(sender);
    drop(listener);
    unsafe {
        drop(Box::from_raw(delivered_ptr));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A listener of a topic shared with another one goes away. The reconnect that follows the
/// closed connection is refused, and the listener leaves the topic cache. `send_all` still
/// queues a copy for it under its own `connection_key`, and the listener gets it soon after
/// it is back: the attempts follow the growing pause, not the 10 s round. Once its address is
/// in the cache of the topic again, nothing is lost and `send_all` is off the slow path.
#[cfg(feature = "sqlite")]
#[test]
fn isolated_sqlite_send_all_keeps_the_listener_whose_reconnect_was_refused() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_send_all_lost_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let db_l1 = dir.join("l1.sqlite");
    let db_l2 = dir.join("l2.sqlite");
    let topic_s = "topic_sal_s";
    let topic_l1 = "topic_sal_l1";
    let topic_l2 = "topic_sal_l2";
    let t = "sal_topic";
    let got1 = Box::new(Mutex::new(Vec::<String>::new()));
    let got2 = Box::new(Mutex::new(Vec::<String>::new()));
    let got1_ptr = Box::into_raw(got1);
    let got2_ptr = Box::into_raw(got2);
    let got1 = || unsafe { (*got1_ptr).lock().unwrap().clone() };
    let got2 = || unsafe { (*got2_ptr).lock().unwrap().clone() };
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_s = format!("127.0.0.1:{}", free_port());
    // Fixed ports: the first listener comes back under the address it left.
    let addr_l1 = format!("127.0.0.1:{}", free_port());
    let addr_l2 = format!("127.0.0.1:{}", free_port());
    let start_l1 = || {
        let l1 = Client::new_sqlite("unique_sal_l1", topic_l1, &addr_l1, db_l1.to_str().unwrap())
            .expect("l1");
        assert!(l1.subscribe(t));
        assert!(l1.run(collect_msgs_cb, UData(got1_ptr as *mut libc::c_void)));
        l1
    };

    let l2 = Client::new_sqlite("unique_sal_l2", topic_l2, &addr_l2, db_l2.to_str().unwrap())
        .expect("l2");
    assert!(l2.subscribe(t));
    assert!(l2.run(collect_msgs_cb, UData(got2_ptr as *mut libc::c_void)));
    let l1 = start_l1();
    let sender = Client::new_sqlite("unique_sal_s", topic_s, &addr_s, db_s.to_str().unwrap())
        .expect("sender");
    assert!(sender.add_peer_addr(&addr_l1));
    assert!(sender.add_peer_addr(&addr_l2));
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.send_all(t, b"warm", true));
    assert!(wait_for_cond(Duration::from_secs(5), || {
        got1().iter().any(|m| m == "warm") && got2().iter().any(|m| m == "warm")
    }));

    // The write to the closed connection is what notices the restart; the reconnect that
    // follows it finds no listener and drops l1 from the cache of the topic (l2 stays).
    drop(l1);
    assert!(sender.send_all(t, b"first", true));
    std::thread::sleep(Duration::from_millis(400));
    assert!(sender.send_all(t, b"second", true));

    // A send is what moves the address that failed to connect from the cache to the lost
    // routes of the topic (the second listener stays in the cache).
    let lost = |client: &Client| {
        client
            .inner
            .state
            .lock()
            .unwrap()
            .lost_routes
            .get(t)
            .cloned()
    };
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let _ = sender.send_all(t, b"probe", true);
            lost(&sender).is_some_and(|lost| lost.as_slice() == [addr_l1.as_str()])
        }),
        "the listener that is down is a lost route of the topic: {:?}",
        lost(&sender)
    );

    let l1 = start_l1();
    let restarted = std::time::Instant::now();
    assert!(
        wait_for_cond(Duration::from_secs(10), || {
            let got = got1();
            got.iter().any(|m| m == "first") && got.iter().any(|m| m == "second")
        }),
        "both copies reach the restarted listener, got {:?}",
        got1()
    );
    assert!(
        restarted.elapsed() < Duration::from_secs(6),
        "delivered by the backoff retries, not by the 10 s round: took {:?}",
        restarted.elapsed()
    );
    assert!(wait_for_cond(Duration::from_secs(5), || {
        let got = got2();
        got.iter().any(|m| m == "first") && got.iter().any(|m| m == "second")
    }));

    // Back in the cache of the topic: nothing is lost any more, and the next `send_all`
    // does not leave the topic on the slow path for good.
    let in_cache = |client: &Client| {
        client
            .inner
            .state
            .lock()
            .unwrap()
            .address_topic
            .get(t)
            .is_some_and(|route| route.addrs.contains(&addr_l1))
    };
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let _ = sender.refresh_address_topic(t);
            in_cache(&sender)
        }),
        "the listener that is back is in the cache of the topic"
    );
    assert!(sender.send_all(t, b"third", true));
    assert!(
        lost(&sender).is_none(),
        "a topic without lost routes leaves `lost_routes`: {:?}",
        lost(&sender)
    );
    assert!(wait_for_cond(Duration::from_secs(5), || {
        got1().iter().any(|m| m == "third") && got2().iter().any(|m| m == "third")
    }));

    drop(sender);
    drop(l1);
    drop(l2);
    unsafe {
        drop(Box::from_raw(got1_ptr));
        drop(Box::from_raw(got2_ptr));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A peer that answers the hello and drops the connection a little later — later than the
/// first pause, so that each of its connections used to start the schedule over — is
/// reconnected by the growing pause: a few times in the first seconds, then once per
/// periodic round; not several times a second for as long as it goes on.
#[cfg(feature = "sqlite")]
#[test]
fn sender_backs_off_from_a_peer_that_drops_its_connection_shortly_after_hello() {
    use std::io::{Read, Write};
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_flap_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let addr_s = format!(
        "127.0.0.1:{}",
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    );
    // The peer: a hello-ack with `t_flap`, then the socket is closed after a short life.
    const LIFE: Duration = Duration::from_millis(150);
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer.local_addr().unwrap().to_string();
    let accepted = Arc::new(Mutex::new(Vec::<std::time::Instant>::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let peer_thread = {
        let (stop, accepted, peer_addr) = (stop.clone(), accepted.clone(), peer_addr.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let Ok((mut tcp, _)) = peer.accept() else {
                    continue;
                };
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                accepted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(std::time::Instant::now());
                tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                if tcp.read_exact(&mut hello).is_err() {
                    continue;
                }
                let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                assert!(ack.push_topic(70, "t_flap"));
                let mut wire = Vec::new();
                ack.encode(&mut wire);
                if tcp.write_all(&wire).is_err() {
                    continue;
                }
                std::thread::sleep(LIFE);
                drop(tcp);
            }
        })
    };
    let sender = Client::new_sqlite(
        "unique_flap_s",
        "topic_flap_s",
        &addr_s,
        db_s.to_str().unwrap(),
    )
    .expect("sender");
    assert!(sender.add_peer_addr(&peer_addr));
    assert!(sender.run(recv_noop, UData::null()));
    // An at-least-once message that waits for its ack: it is what makes the sender notice
    // the closed connection and reconnect, again after every reconnect.
    let taken = (0..40).any(|_| {
        if sender.send_to("t_flap", b"alo", true) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(25));
        false
    });
    assert!(taken, "the peer takes the route");
    let t0 = accepted.lock().unwrap_or_else(|e| e.into_inner())[0];
    const WINDOW: Duration = Duration::from_secs(3);
    // Traffic while the peer flaps: a close is noticed by the next write (an idle connection
    // is looked at once a second only), so every close of the peer is handled at once.
    while std::time::Instant::now() < t0 + WINDOW {
        let _ = sender.send_to("t_flap", b"m", false);
        std::thread::sleep(Duration::from_millis(10));
    }
    let times: Vec<std::time::Instant> = {
        let times = accepted.lock().unwrap_or_else(|e| e.into_inner());
        times
            .iter()
            .copied()
            .take_while(|t| *t - t0 < WINDOW)
            .collect()
    };

    // The first entry is the hello on demand; the connection of the stream follows it (the
    // peer serves one connection at a time). Then the closes of the peer, 150 ms apart, get
    // 100, 200, 400 ms, ... between the close and the reconnect: about 0.4, 0.75, 1.3, 2.1 s
    // on this peer, the next one behind the window. Without the pause across these
    // connections: every 150 ms, about 18.
    assert!(
        times.len() <= 7,
        "{} connections in {:?}, at {:?} from the first one",
        times.len(),
        WINDOW,
        times
            .iter()
            .map(|t| (*t - t0).as_millis())
            .collect::<Vec<_>>()
    );
    let first = Duration::from_millis(crate::settings::SENDER_RECONNECT_BACKOFF_MS);
    for (i, gap) in times
        .windows(2)
        .map(|w| w[1] - w[0])
        .skip(1)
        .take(5)
        .enumerate()
    {
        let pause = first * (1u32 << i).min(16);
        assert!(
            gap >= LIFE + pause,
            "connection {} came {:?} after the one before: its life {:?} and pause {:?}",
            i + 3,
            gap,
            LIFE,
            pause
        );
    }

    drop(sender);
    stop.store(true, Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(&peer_addr);
    peer_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Messages taken while the peer is away reach its new session only under the topics it
/// lists now: the others are dropped with one status each, under the topic of the message,
/// and nothing of them stays in the queue.
#[cfg(feature = "sqlite")]
#[test]
fn messages_taken_while_the_peer_is_away_are_dropped_under_their_own_topic() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_drop_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let db_l = dir.join("l.sqlite");
    let topic_s = "topic_iso_drop_s";
    let topic_l = "topic_iso_drop_l";
    let t_a = "iso_drop_a";
    let t_b = "iso_drop_b";
    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = Box::into_raw(delivered);
    let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr = Box::into_raw(statuses);
    let statuses = || unsafe { (*statuses_ptr).lock().unwrap().clone() };
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_s = format!("127.0.0.1:{}", free_port());
    let addr_l = format!("127.0.0.1:{}", free_port());

    let listener = Client::new_sqlite("unique_l_drop", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener");
    assert!(listener.subscribe(t_a));
    assert!(listener.subscribe(t_b));
    assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
    let sender = Client::new_sqlite("unique_s_drop", topic_s, &addr_s, db_s.to_str().unwrap())
        .expect("sender");
    assert!(sender.add_peer_addr(&addr_l));
    sender.set_status_cb(
        Some(collect_status_cb),
        UData(statuses_ptr as *mut libc::c_void),
    );
    assert!(sender.run(recv_noop, UData::null()));
    let send_until = |client: &Client, topic: &str, payload: &[u8]| {
        (0..400).any(|_| {
            if client.send_to(topic, payload, false) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        })
    };
    assert!(send_until(&sender, t_a, b"a1"));
    assert!(send_until(&sender, t_b, b"b1"));
    assert!(wait_for_cond(Duration::from_secs(5), || {
        let got = delivered();
        got.iter().any(|m| m == "a1") && got.iter().any(|m| m == "b1")
    }));

    // The listener is gone from its address. An idle connection is not polled: the sender
    // notices the loss on its next write, closes the stream and fails to reconnect. Until a
    // hello-ack decides, the route takes messages again.
    drop(listener);
    let route_lost = || {
        statuses()
            .iter()
            .filter(|s| s.0 == crate::status::LNR_SENDER_ROUTE_LOST)
            .count()
    };
    let before = route_lost();
    assert!(
        send_until(&sender, t_b, b"probe"),
        "the dead stream still takes a message"
    );
    assert!(
        wait_for_cond(Duration::from_secs(5), || route_lost() > before),
        "the closed connection is reported: {:?}",
        statuses()
    );
    std::thread::sleep(Duration::from_millis(500));
    const QUEUED: usize = 20;
    for i in 0..QUEUED {
        assert!(
            sender.send_to(t_b, format!("drop{}", i).as_bytes(), false),
            "taken while the peer is away"
        );
    }
    assert!(
        sender.send_to(t_b, b"drop_once", true),
        "an at-least-once message is taken as well"
    );

    // The listener is back without `t_b`: every queued message is dropped under its own topic.
    let listener = Client::new_sqlite("unique_l_drop", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener again");
    assert!(listener.subscribe(t_a));
    assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
    let drops = || -> Vec<(String, String)> {
        statuses()
            .into_iter()
            .filter(|s| s.0 == crate::status::LNR_SENDER_SEND_ERROR)
            .map(|s| (s.1.clone(), s.2.clone()))
            .collect()
    };
    assert!(
        wait_for_cond(Duration::from_secs(15), || drops().len() > QUEUED),
        "one status per dropped message: {:?}",
        statuses()
    );
    std::thread::sleep(Duration::from_millis(300));
    let taken = drops();
    assert_eq!(taken.len(), QUEUED + 1, "{:?}", taken);
    assert!(
        taken.iter().all(|(topic, _)| topic == t_b),
        "every status is under the topic of its message: {:?}",
        taken
    );
    // A status names its message by number: the queued messages form one unbroken run.
    let mut numbers: Vec<u64> = taken
        .iter()
        .map(|(_, msg)| {
            msg.strip_prefix("message #")
                .and_then(|rest| rest.split(' ').next())
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("unexpected status text: {:?}", msg))
        })
        .collect();
    numbers.sort_unstable();
    assert_eq!(
        numbers
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        QUEUED + 1,
        "one status per message: {:?}",
        taken
    );
    assert!(
        numbers.windows(2).all(|w| w[1] == w[0] + 1),
        "the queued messages in a row: {:?}",
        numbers
    );
    assert!(
        !delivered().iter().any(|m| m.starts_with("drop")),
        "nothing reaches the peer: {:?}",
        delivered()
    );

    // `t_b` is accepted again: a new message goes through, the dropped ones are not resent.
    assert!(listener.subscribe(t_b));
    assert!(send_until(&sender, t_b, b"after"));
    assert!(wait_for_cond(Duration::from_secs(5), || delivered()
        .iter()
        .any(|m| m == "after")));
    std::thread::sleep(Duration::from_millis(300));
    let got = delivered();
    assert!(
        !got.iter().any(|m| m.starts_with("drop")),
        "the queue kept nothing of the dropped messages: {:?}",
        got
    );
    assert_eq!(drops().len(), taken.len(), "no message is dropped twice");

    drop(sender);
    drop(listener);
    unsafe {
        drop(Box::from_raw(delivered_ptr));
        drop(Box::from_raw(statuses_ptr));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// `run()` does not start while the saved peer addresses cannot be read: the client would
/// run without the peers it was configured with. The catalog entry is released, and the
/// same client starts once the store is repaired.
#[cfg(feature = "sqlite")]
#[test]
fn run_does_not_start_while_saved_peer_addresses_cannot_be_read() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_run_peers_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("c.sqlite");
    let topic = "topic_run_peers";
    let client = Client::new_sqlite(
        "unique_run_peers",
        topic,
        "127.0.0.1:0",
        db.to_str().unwrap(),
    )
    .expect("client");
    assert!(client.add_peer_addr("127.0.0.1:1"));
    // A neighbour on the same file sees the catalog of the client under test.
    let probe = Client::new_sqlite(
        "unique_run_probe",
        "topic_run_probe",
        "127.0.0.1:0",
        db.to_str().unwrap(),
    )
    .expect("probe");
    assert!(probe.run(recv_noop, UData::null()));
    assert!(
        !probe.refresh_address_topic(topic),
        "not registered before `run`"
    );

    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch("DROP TABLE peer_addr").unwrap();
    drop(conn);
    assert!(!client.run(recv_noop, UData::null()));
    assert_eq!(client.last_error(), ErrorCode::Store);
    assert!(
        client.last_error_message().contains("saved peer addresses"),
        "{}",
        client.last_error_message()
    );
    assert!(!client.is_running());
    assert_eq!(client.published_addr(), None);
    assert!(
        !probe.refresh_address_topic(topic),
        "a start that did not happen leaves the client out of the catalog"
    );

    // The store is repaired: the same client starts.
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch(
        "CREATE TABLE peer_addr (client_name TEXT NOT NULL, addr TEXT NOT NULL, \
             PRIMARY KEY (client_name, addr))",
    )
    .unwrap();
    drop(conn);
    assert!(client.add_peer_addr("127.0.0.1:1"));
    assert!(
        client.run(recv_noop, UData::null()),
        "{}",
        client.last_error_message()
    );
    assert!(client.is_running());
    assert!(client.published_addr().is_some());
    assert!(
        probe.refresh_address_topic(topic),
        "registered once running"
    );

    drop(client);
    drop(probe);
    let _ = std::fs::remove_dir_all(&dir);
}

/// More topics than the old fixed hello-ack could carry, and one subscribed after the
/// sender first learned the peer: a sender that starts later routes to all of them.
#[cfg(feature = "sqlite")]
#[test]
fn isolated_sqlite_sender_sees_topic_subscribed_after_its_first_hello() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_fly_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let db_l = dir.join("l.sqlite");
    let topic_s = "topic_iso_fly_s";
    let topic_l = "topic_iso_fly_l";
    let topics: Vec<String> = (0..20).map(|i| format!("iso_fly_{}", i)).collect();
    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = Box::into_raw(delivered);
    let delivered = || unsafe { (*delivered_ptr).lock().unwrap().clone() };
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let addr_s = format!("127.0.0.1:{}", free_port());
    let addr_l = format!("127.0.0.1:{}", free_port());

    let listener = Client::new_sqlite("unique_l_fly", topic_l, &addr_l, db_l.to_str().unwrap())
        .expect("listener");
    for topic in &topics[..19] {
        assert!(listener.subscribe(topic));
    }
    assert!(listener.run(collect_msgs_cb, UData(delivered_ptr as *mut libc::c_void)));
    // `t19` is subscribed on the fly, after the peer is up.
    assert!(listener.subscribe(&topics[19]));

    let sender = Client::new_sqlite("unique_s_fly", topic_s, &addr_s, db_s.to_str().unwrap())
        .expect("sender");
    assert!(sender.add_peer_addr(&addr_l));
    assert!(sender.run(recv_noop, UData::null()));
    for (i, topic) in topics.iter().enumerate() {
        let sent = (0..400).any(|_| {
            if sender.send_to(topic, format!("m{}", i).as_bytes(), false) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(25));
            false
        });
        assert!(sent, "topic {} must be routable", topic);
    }
    let expected = topics.len();
    assert!(
        wait_for_cond(Duration::from_secs(10), || delivered().len() >= expected),
        "expected {} messages, got {:?}",
        expected,
        delivered()
    );
    for i in 0..expected {
        assert!(
            delivered().iter().any(|m| *m == format!("m{}", i)),
            "m{} is missing",
            i
        );
    }

    drop(sender);
    drop(listener);
    unsafe {
        drop(Box::from_raw(delivered_ptr));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A peer that takes the connection but never answers costs its hello timeouts once;
/// the next ask for an unknown topic does not wait for them again.
#[cfg(feature = "sqlite")]
#[test]
fn hello_to_a_peer_that_never_answers_is_throttled() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_iso_slow_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    // Accepted by the backlog, never read: no hello-ack.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr_s = {
        let bound = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("127.0.0.1:{}", bound.local_addr().unwrap().port())
    };
    let sender = Client::new_sqlite(
        "unique_s_slow",
        "topic_slow_s",
        &addr_s,
        db_s.to_str().unwrap(),
    )
    .expect("sender");
    assert!(sender.add_peer_addr(&silent.local_addr().unwrap().to_string()));
    assert!(sender.run(recv_noop, UData::null()));

    let started = std::time::Instant::now();
    assert!(!sender.send_to("topic_nobody_lists", b"x", false));
    let first = started.elapsed();
    let started = std::time::Instant::now();
    assert!(!sender.send_to("topic_nobody_lists", b"x", false));
    let second = started.elapsed();
    assert_eq!(sender.last_error(), ErrorCode::NoAddr);
    assert!(
        first >= Duration::from_millis(500),
        "the first ask waits the hello timeouts: {:?}",
        first
    );
    assert!(
        second < Duration::from_millis(500),
        "the second ask does not: {:?}",
        second
    );

    drop(sender);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "redis")]
fn liner_test_redis_url() -> Option<String> {
    let url =
        std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let pid = std::process::id();
    let topic = format!("__redis_probe_{pid}");
    let client = Client::new_redis(&format!("__redis_probe_{pid}"), &topic, "127.0.0.1:0", &url)?;
    if !client.run(recv_noop, UData::null()) {
        return None;
    }
    drop(client);
    Some(url)
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_send_to_fails_after_runtime_unsubscribe() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_unsub_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let sub_topic = format!("topic_sub_rt_{}", std::process::id());

    let listener = Client::new_sqlite(
        &format!("listener_{}", std::process::id()),
        &format!("topic_l_{}", std::process::id()),
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_noop, UData::null()));
    assert!(listener.subscribe(&sub_topic));

    let sender = Client::new_sqlite(
        &format!("sender_{}", std::process::id()),
        &format!("topic_s_{}", std::process::id()),
        "127.0.0.1:0",
        db,
    )
    .expect("sender");
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.refresh_address_topic(&sub_topic));
    assert!(sender.send_to(&sub_topic, b"one", true));

    assert!(listener.unsubscribe(&sub_topic));
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !sender.refresh_address_topic(&sub_topic),
        "store should have no subscribers after unsubscribe"
    );
    assert!(
        !sender.send_to(&sub_topic, b"two", true),
        "send_to should fail when topic has no subscribers"
    );

    drop(listener);
    drop(sender);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_unsubscribe_clears_offline_sender_routes() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_unsub_off_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let sub_topic = format!("topic_sub_off_{pid}");
    let sender_name = format!("sender_off_{pid}");
    let sender_topic = format!("topic_s_off_{pid}");

    let listener = Client::new_sqlite(
        &format!("listener_off_{pid}"),
        &format!("topic_l_off_{pid}"),
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_noop, UData::null()));
    assert!(listener.subscribe(&sub_topic));

    let sender =
        Client::new_sqlite(&sender_name, &sender_topic, "127.0.0.1:0", db).expect("sender");
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.refresh_address_topic(&sub_topic));
    assert!(sender.send_to(&sub_topic, b"one", true));

    // Sender goes offline before listener unsubscribes, so it misses the internal event.
    assert!(sender.stop());
    assert!(listener.unsubscribe(&sub_topic));

    // Store route for the offline sender must already be cleared.
    let mut inspect = crate::store::sqlite::Sqlite::new(&sender_name, db).unwrap();
    inspect.set_source_topic(&sender_topic);
    let routes = inspect.get_listeners_of_sender().unwrap();
    assert!(
        !routes.iter().any(|(_, t)| t == &sub_topic),
        "offline sender still has unsubscribed route: {:?}",
        routes
    );

    drop(inspect);
    drop(listener);
    drop(sender);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_unsubscribe_rollback_preserves_state_and_route() {
    extern "C" fn recv_count(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            if !udata.is_null() {
                (*(udata as *const std::sync::atomic::AtomicUsize)).fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_unsub_rb_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let sub_topic = format!("topic_sub_rb_{pid}");
    let sender_name = format!("sender_rb_{pid}");
    let sender_topic = format!("topic_s_rb_{pid}");

    let received = Box::new(std::sync::atomic::AtomicUsize::new(0));
    let raw_received = Box::into_raw(received);
    let listener = Client::new_sqlite(
        &format!("listener_rb_{pid}"),
        &format!("topic_l_rb_{pid}"),
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_count, UData(raw_received as *mut libc::c_void)));
    assert!(listener.subscribe(&sub_topic));

    let capture = Box::new(StatusCapture {
        kinds: Mutex::new(Vec::new()),
    });
    let raw_capture = Box::into_raw(capture);
    let sender =
        Client::new_sqlite(&sender_name, &sender_topic, "127.0.0.1:0", db).expect("sender");
    sender.set_status_cb(
        Some(status_capture_cb),
        UData(raw_capture as *mut libc::c_void),
    );
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.refresh_address_topic(&sub_topic));
    assert!(sender.send_to(&sub_topic, b"before", true));
    for _ in 0..200 {
        if unsafe { (*raw_received).load(Ordering::SeqCst) } >= 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(unsafe { (*raw_received).load(Ordering::SeqCst) }, 1);
    unsafe {
        (*raw_capture).kinds.lock().unwrap().clear();
    }

    let conn = rusqlite::Connection::open(db).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_sender_listener_delete
         BEFORE DELETE ON sender_listener
         BEGIN
             SELECT RAISE(ABORT, 'injected delete failure');
         END;",
    )
    .unwrap();

    assert!(!listener.unsubscribe(&sub_topic));
    assert_eq!(listener.last_error(), ErrorCode::Store);
    assert!(
        listener.list_subscriptions().contains(&sub_topic),
        "subscription must remain after rollback"
    );

    assert!(sender.send_to(&sub_topic, b"during", true));
    for _ in 0..200 {
        if unsafe { (*raw_received).load(Ordering::SeqCst) } >= 2 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        unsafe { (*raw_received).load(Ordering::SeqCst) },
        2,
        "listener must keep receiving after failed unsubscribe"
    );
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !unsafe { (*raw_capture).kinds.lock().unwrap() }
            .iter()
            .any(|(kind, topic, _)| *kind == LNR_PEER_UNSUBSCRIBED && topic == &sub_topic),
        "LNR_PEER_UNSUBSCRIBED must not be emitted on rollback"
    );

    assert_eq!(
        listener
            .db
            .lock()
            .unwrap()
            .get_addresses_of_topic(false, &sub_topic)
            .unwrap()
            .len(),
        1,
        "listener topic_addr cache must stay intact after rollback"
    );
    let mut inspect = crate::store::sqlite::Sqlite::new(&sender_name, db).unwrap();
    inspect.set_source_topic(&sender_topic);
    assert_eq!(
        inspect
            .get_addresses_of_topic(true, &sub_topic)
            .unwrap()
            .len(),
        1,
        "topic_addr row must stay intact after rollback"
    );
    assert!(
        inspect
            .get_listeners_of_sender()
            .unwrap()
            .iter()
            .any(|(_, t)| t == &sub_topic),
        "sender_listener route must stay intact after rollback"
    );

    conn.execute_batch("DROP TRIGGER fail_sender_listener_delete;")
        .unwrap();
    assert!(listener.unsubscribe(&sub_topic));
    assert!(!listener.list_subscriptions().contains(&sub_topic));
    let mut got_unsub = false;
    for _ in 0..200 {
        got_unsub = unsafe { (*raw_capture).kinds.lock().unwrap() }
            .iter()
            .any(|(kind, topic, _)| *kind == LNR_PEER_UNSUBSCRIBED && topic == &sub_topic);
        if got_unsub {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        got_unsub,
        "expected LNR_PEER_UNSUBSCRIBED after successful unsubscribe"
    );
    assert!(inspect
        .get_addresses_of_topic(true, &sub_topic)
        .unwrap()
        .is_empty());
    assert!(!inspect
        .get_listeners_of_sender()
        .unwrap()
        .iter()
        .any(|(_, t)| t == &sub_topic));

    drop(inspect);
    drop(conn);
    drop(sender);
    drop(listener);
    unsafe {
        drop(Box::from_raw(raw_capture));
        drop(Box::from_raw(raw_received));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_send_after_listener_restart_delivers() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_reconn_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let listener_topic = format!("re_l_{pid}");
    let sender_topic = format!("re_s_{pid}");
    let name_l = format!("re_listener_{pid}");

    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);

    let listener =
        Client::new_sqlite(&name_l, &listener_topic, "127.0.0.1:0", db).expect("listener");
    assert!(listener.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));

    let sender = Client::new_sqlite(
        &format!("re_sender_{pid}"),
        &sender_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("sender");
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.refresh_address_topic(&listener_topic));
    assert!(sender.send_to(&listener_topic, b"ping", true));
    for _ in 0..80 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "first delivery before restart"
    );

    drop(listener);
    unsafe {
        (*raw_flag).store(false, Ordering::SeqCst);
    }

    let listener =
        Client::new_sqlite(&name_l, &listener_topic, "127.0.0.1:0", db).expect("listener restart");
    assert!(listener.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));
    assert!(sender.refresh_address_topic(&listener_topic));
    let mut sent = false;
    for _ in 0..80 {
        if sender.send_to(&listener_topic, b"ping", true) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sent, "send after listener restart");
    for _ in 0..80 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "delivery after listener restart (handshake CString / topic_from)"
    );

    drop(listener);
    drop(sender);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn internal_channel_event_binary_roundtrip_and_rejects_malformed() {
    for kind in [
        InternalEventKind::ClientConnected,
        InternalEventKind::ClientDisconnected,
        InternalEventKind::Subscribed,
        InternalEventKind::Unsubscribed,
    ] {
        let encoded =
            encode_internal_event(kind, "peer_a", "topic_x", "127.0.0.1:9001").expect("encode");
        let decoded = decode_internal_event(&encoded).expect("decode");
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.client, "peer_a");
        assert_eq!(decoded.topic, "topic_x");
        if matches!(
            kind,
            InternalEventKind::ClientConnected | InternalEventKind::Unsubscribed
        ) {
            assert_eq!(decoded.addr, "127.0.0.1:9001");
        } else {
            assert_eq!(decoded.addr, "");
        }

        // Truncated payload is rejected.
        assert!(decode_internal_event(&encoded[..encoded.len() - 1]).is_none());
        // Trailing garbage byte is rejected.
        let mut with_tail = encoded.clone();
        with_tail.push(0);
        assert!(decode_internal_event(&with_tail).is_none());
    }

    let valid = encode_internal_event(InternalEventKind::Subscribed, "peer_a", "topic_x", "")
        .expect("encode");
    // Bad magic.
    let mut bad_magic = valid.clone();
    bad_magic[0] ^= 0xff;
    assert!(decode_internal_event(&bad_magic).is_none());
    // Bad version.
    let mut bad_version = valid.clone();
    bad_version[4] = 99;
    assert!(decode_internal_event(&bad_version).is_none());
    // Unknown kind.
    let mut bad_kind = valid.clone();
    bad_kind[5] = 0;
    assert!(decode_internal_event(&bad_kind).is_none());
    // Invalid UTF-8 in client field.
    let mut bad_utf8 = valid;
    let first_str_offset = 6 + 4;
    bad_utf8[first_str_offset] = 0xff;
    assert!(decode_internal_event(&bad_utf8).is_none());
}

#[cfg(feature = "sqlite")]
#[test]
fn apply_internal_channel_event_ignores_invalid_payload() {
    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let topic = format!("int_invalid_{pid}");
    let client = Client::new_sqlite(
        &format!("int_invalid_{pid}"),
        &topic,
        "127.0.0.1:0",
        ":memory:",
    )
    .expect("client");
    assert!(client.run(recv_noop, UData::null()));
    apply_internal_channel_event(&client, b"not-a-valid-frame");
    apply_internal_channel_event(&client, br#"{"event":"subscribed","topic":"x"}"#);
    apply_internal_channel_event(&client, b"LNIC\x01\x09");
    drop(client);
}

#[cfg(feature = "sqlite")]
#[test]
fn apply_internal_channel_event_unsubscribed_passes_peer_addr_to_store() {
    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let topic = format!("int_unsub_{pid}");
    let client = Client::new_sqlite(
        &format!("int_unsub_{pid}"),
        &topic,
        "127.0.0.1:0",
        ":memory:",
    )
    .expect("client");
    assert!(client.run(recv_noop, UData::null()));

    {
        let mut db = client.db.lock().unwrap();
        db.save_listener_for_sender("127.0.0.1:1001", "news", "")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:1002", "news", "")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:1003", "news", "peer2")
            .unwrap();
    }

    // Event with addr removes only the matching peer's unnamed row.
    let ev_with_addr = encode_internal_event(
        InternalEventKind::Unsubscribed,
        "peer1",
        "news",
        "127.0.0.1:1001",
    )
    .unwrap();
    apply_internal_channel_event(&client, &ev_with_addr);
    let after_first = client.db.lock().unwrap().get_listeners_of_sender().unwrap();
    assert_eq!(
        after_first,
        vec![
            ("127.0.0.1:1002".to_string(), "news".to_string()),
            ("127.0.0.1:1003".to_string(), "news".to_string()),
        ]
    );

    // Event without addr removes named rows only and preserves unnamed rows.
    let ev_without_addr =
        encode_internal_event(InternalEventKind::Unsubscribed, "peer2", "news", "").unwrap();
    apply_internal_channel_event(&client, &ev_without_addr);
    let after_second = client.db.lock().unwrap().get_listeners_of_sender().unwrap();
    assert_eq!(
        after_second,
        vec![("127.0.0.1:1002".to_string(), "news".to_string())]
    );

    drop(client);
}

#[cfg(feature = "redis")]
extern "C" fn recv_track_user_cb(
    _to: *const i8,
    _from: *const i8,
    _data: *const u8,
    _dsize: usize,
    udata: *mut libc::c_void,
) {
    unsafe {
        if !udata.is_null() {
            (*(udata as *const AtomicBool)).store(true, Ordering::SeqCst);
        }
    }
}

#[cfg(feature = "redis")]
#[test]
fn client_internal_receive_applies_event_without_user_cb() {
    let _run_lock = client_run_test_lock();
    let Some(url) = liner_test_redis_url() else {
        eprintln!("skip client_internal_receive_applies_event_without_user_cb: redis unavailable");
        return;
    };
    let pid = std::process::id();
    let topic = format!("int_wrap_{pid}");
    let client =
        Client::new_redis(&format!("int_wrap_{pid}"), &topic, "127.0.0.1:0", &url).expect("client");
    let capture = Box::new(StatusCapture {
        kinds: Mutex::new(Vec::new()),
    });
    let raw_capture = Box::into_raw(capture);
    client.set_status_cb(
        Some(status_capture_cb),
        UData(raw_capture as *mut libc::c_void),
    );
    let called = Box::new(AtomicBool::new(false));
    let raw_called = Box::into_raw(called);
    assert!(client.run(recv_track_user_cb, UData(raw_called as *mut libc::c_void),));
    client
        .lock_state()
        .related_topics
        .insert("some_topic".to_string());

    let client_ptr = &*client as *const ClientRepr as *mut libc::c_void;
    let internal_data =
        encode_internal_event(InternalEventKind::Subscribed, "peer", "some_topic", "").unwrap();

    // Null udata must be ignored safely.
    unsafe {
        (*raw_capture).kinds.lock().unwrap().clear();
    }
    client_internal_receive(&internal_data, std::ptr::null_mut());
    assert!(
        !unsafe { (*raw_capture).kinds.lock().unwrap() }
            .iter()
            .any(|(k, t, p)| { *k == LNR_PEER_SUBSCRIBED && t == "some_topic" && p == "peer" }),
        "null udata must not apply internal channel event"
    );

    unsafe {
        (*raw_called).store(false, Ordering::SeqCst);
    }
    client_internal_receive(&internal_data, client_ptr);
    let events = unsafe { (*raw_capture).kinds.lock().unwrap().clone() };
    assert!(
        events
            .iter()
            .any(|(k, t, p)| { *k == LNR_PEER_SUBSCRIBED && t == "some_topic" && p == "peer" }),
        "expected LNR_PEER_SUBSCRIBED from client_internal_receive, got {:?}",
        events
    );
    assert!(
        !unsafe { (*raw_called).load(Ordering::SeqCst) },
        "internal channel must not invoke user callback"
    );
    assert!(
        !crate::status::in_user_callback(),
        "internal channel must not leave user-callback guard active"
    );

    drop(client);
    unsafe {
        drop(Box::from_raw(raw_called));
        drop(Box::from_raw(raw_capture));
    }
}

#[cfg(feature = "redis")]
#[test]
fn internal_client_connected_not_delivered_to_self() {
    let _run_lock = client_run_test_lock();
    let Some(url) = liner_test_redis_url() else {
        eprintln!("skip internal_client_connected_not_delivered_to_self: redis unavailable");
        return;
    };
    let pid = std::process::id();
    let topic = format!("int_solo_{pid}");
    let called = Box::new(AtomicBool::new(false));
    let raw_called = Box::into_raw(called);

    let client =
        Client::new_redis(&format!("int_solo_{pid}"), &topic, "127.0.0.1:0", &url).expect("client");
    assert!(client.run(recv_track_user_cb, UData(raw_called as *mut libc::c_void),));

    for _ in 0..50 {
        if unsafe { (*raw_called).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !unsafe { (*raw_called).load(Ordering::SeqCst) },
        "client_connected on run must not reach own user callback"
    );

    drop(client);
    unsafe {
        drop(Box::from_raw(raw_called));
    }
}

#[cfg(feature = "redis")]
#[test]
fn redis_internal_channel_peer_address_without_manual_refresh() {
    let _run_lock = client_run_test_lock();
    let Some(url) = liner_test_redis_url() else {
        eprintln!(
            "skip redis_internal_channel_peer_address_without_manual_refresh: redis unavailable"
        );
        return;
    };
    let pid = std::process::id();
    let topic_a = format!("int_peer_a_{pid}");
    let topic_b = format!("int_peer_b_{pid}");
    let flag = Box::new(AtomicBool::new(false));
    let raw_flag = Box::into_raw(flag);

    let client_a = Client::new_redis(&format!("int_peer_a_{pid}"), &topic_a, "127.0.0.1:0", &url)
        .expect("client_a");
    assert!(client_a.run(recv_noop, UData::null()));

    let client_b = Client::new_redis(&format!("int_peer_b_{pid}"), &topic_b, "127.0.0.1:0", &url)
        .expect("client_b");
    assert!(client_b.run(recv_ping_flag, UData(raw_flag as *mut libc::c_void),));

    let mut sent = false;
    for _ in 0..400 {
        if client_a.send_to(&topic_b, b"ping", false) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        sent,
        "client_a should reach client_b via address cache updated from internal channel"
    );

    for _ in 0..500 {
        if unsafe { (*raw_flag).load(Ordering::SeqCst) } {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        unsafe { (*raw_flag).load(Ordering::SeqCst) },
        "client_b should receive ping"
    );

    drop(client_b);
    drop(client_a);
    unsafe {
        drop(Box::from_raw(raw_flag));
    }
}

struct StatusCapture {
    kinds: Mutex<Vec<(i32, String, String)>>,
}

extern "C" fn status_capture_cb(
    kind: i32,
    topic: *const i8,
    peer: *const i8,
    _message: *const i8,
    udata: *mut libc::c_void,
) {
    if udata.is_null() {
        return;
    }
    let topic = if topic.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(topic).to_string_lossy().into_owned() }
    };
    let peer = if peer.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(peer).to_string_lossy().into_owned() }
    };
    let cap = unsafe { &*(udata as *const StatusCapture) };
    if let Ok(mut g) = cap.kinds.lock() {
        g.push((kind, topic, peer));
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn status_cb_skips_unrelated_peer_events() {
    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let topic = format!("st_unrel_{pid}");
    let client = Client::new_sqlite(
        &format!("st_unrel_{pid}"),
        &topic,
        "127.0.0.1:0",
        ":memory:",
    )
    .expect("client");
    let capture = Box::new(StatusCapture {
        kinds: Mutex::new(Vec::new()),
    });
    let raw = Box::into_raw(capture);
    client.set_status_cb(Some(status_capture_cb), UData(raw as *mut libc::c_void));
    assert!(client.run(recv_noop, UData::null()));

    let payload = encode_internal_event(
        InternalEventKind::ClientDisconnected,
        "other",
        "not_related_topic",
        "",
    )
    .unwrap();
    apply_internal_channel_event(&client, &payload);
    assert!(
        unsafe { (*raw).kinds.lock().unwrap().is_empty() },
        "unrelated peer events must not reach status callback"
    );

    drop(client);
    unsafe {
        drop(Box::from_raw(raw));
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn status_cb_emits_related_peer_disconnect() {
    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let topic = format!("st_rel_{pid}");
    let peer_topic = format!("st_peer_{pid}");
    let client = Client::new_sqlite(&format!("st_rel_{pid}"), &topic, "127.0.0.1:0", ":memory:")
        .expect("client");
    let capture = Box::new(StatusCapture {
        kinds: Mutex::new(Vec::new()),
    });
    let raw = Box::into_raw(capture);
    client.set_status_cb(Some(status_capture_cb), UData(raw as *mut libc::c_void));
    assert!(client.run(recv_noop, UData::null()));
    client
        .lock_state()
        .related_topics
        .insert(peer_topic.clone());

    let payload = encode_internal_event(
        InternalEventKind::ClientDisconnected,
        "peer_x",
        &peer_topic,
        "",
    )
    .unwrap();
    apply_internal_channel_event(&client, &payload);
    let events = unsafe { (*raw).kinds.lock().unwrap().clone() };
    assert!(
        events.iter().any(|(k, t, p)| {
            *k == crate::LNR_PEER_DISCONNECTED && t == &peer_topic && p == "peer_x"
        }),
        "expected PEER_DISCONNECTED for related topic, got {:?}",
        events
    );

    drop(client);
    unsafe {
        drop(Box::from_raw(raw));
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn status_cb_route_lost_on_unreachable_peer() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_route_lost_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let listener_topic = format!("rl_l_{pid}");
    let sender_topic = format!("rl_s_{pid}");

    let listener = Client::new_sqlite(
        &format!("rl_listener_{pid}"),
        &listener_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_noop, UData::null()));
    let peer_addr = listener.bound_listen_addr().unwrap().to_string();

    let sender = Client::new_sqlite(
        &format!("rl_sender_{pid}"),
        &sender_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("sender");
    let capture = Box::new(StatusCapture {
        kinds: Mutex::new(Vec::new()),
    });
    let raw = Box::into_raw(capture);
    sender.set_status_cb(Some(status_capture_cb), UData(raw as *mut libc::c_void));
    assert!(sender.run(recv_noop, UData::null()));

    assert!(sender.refresh_address_topic(&listener_topic));
    assert!(sender.send_to(&listener_topic, b"hi", false));
    // Let the TCP stream establish before killing the peer.
    std::thread::sleep(Duration::from_millis(50));

    drop(listener);
    // Keep a cached route so send still enqueues to the dead TCP peer (Drop clears the store
    // catalog; without this, send_to fails before any write/reconnect → no SENDER_ROUTE_LOST).
    {
        let mut state = sender.lock_state();
        state.address_topic.insert(
            listener_topic.clone(),
            TopicRoute::new(vec![peer_addr.clone()]),
        );
        mark_related_topic(&mut state.related_topics, &listener_topic);
    }

    for _ in 0..160 {
        let _ = sender.send_to(&listener_topic, b"again", false);
        let hit = unsafe {
            (*raw).kinds.lock().unwrap().iter().any(|(k, _, _)| {
                *k == crate::LNR_SENDER_ROUTE_LOST || *k == crate::LNR_SENDER_SEND_ERROR
            })
        };
        if hit {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let events = unsafe { (*raw).kinds.lock().unwrap().clone() };
    assert!(
        events.iter().any(|(k, _, _)| {
            *k == crate::LNR_SENDER_ROUTE_LOST || *k == crate::LNR_SENDER_SEND_ERROR
        }),
        "expected SENDER_ROUTE_LOST/SENDER_SEND_ERROR after peer drop, got {:?}; peer was {}",
        events,
        peer_addr
    );

    drop(sender);
    unsafe {
        drop(Box::from_raw(raw));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_list_addresses_sees_peer() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_list_addr_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let pid = std::process::id();
    let topic_a = format!("list_a_{pid}");
    let topic_b = format!("list_b_{pid}");
    let name_a = format!("list_peer_a_{pid}");

    let a = Client::new_sqlite(&name_a, &topic_a, "127.0.0.1:0", db).expect("a");
    assert!(a.run(recv_noop, UData::null()));

    let b =
        Client::new_sqlite(&format!("list_peer_b_{pid}"), &topic_b, "127.0.0.1:0", db).expect("b");
    assert!(b.run(recv_noop, UData::null()));

    let rows = b.list_addresses(&topic_a).expect("list");
    assert!(
        rows.iter()
            .any(|(addr, name)| name == &name_a && !addr.is_empty()),
        "expected peer in directory, got {:?}",
        rows
    );
    assert_eq!(b.last_error(), ErrorCode::Ok);
    let empty = b
        .list_addresses("topic_does_not_exist_xyz")
        .expect("empty ok");
    assert!(empty.is_empty());

    drop(b);
    drop(a);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_pending_count_after_offline_enqueue() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_pending_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let listener_topic = format!("pend_l_{pid}");
    let sender_topic = format!("pend_s_{pid}");

    let listener = Client::new_sqlite(
        &format!("pend_listener_{pid}"),
        &listener_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_noop, UData::null()));
    let peer_addr = listener.bound_listen_addr().unwrap().to_string();

    let sender = Client::new_sqlite(
        &format!("pend_sender_{pid}"),
        &sender_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("sender");
    assert!(sender.run(recv_noop, UData::null()));
    assert!(sender.refresh_address_topic(&listener_topic));
    assert!(sender.send_to(&listener_topic, b"warm", true));
    std::thread::sleep(Duration::from_millis(80));

    drop(listener);
    sender
        .lock_state()
        .address_topic
        .insert(listener_topic.clone(), TopicRoute::new(vec![peer_addr]));
    assert!(sender.send_to(&listener_topic, b"offline-1", true));
    assert!(sender.send_to(&listener_topic, b"offline-2", true));
    // Flush in-memory at-least-once queues into the store (Sender Drop → save_mess_to_db).
    assert!(sender.stop());

    let pending = sender.pending_count().expect("pending");
    assert!(
        pending > 0,
        "expected offline queue depth > 0 after stop flush, got {pending}"
    );
    assert_eq!(sender.last_error(), ErrorCode::Ok);

    let rows = sender.pending_by_peer().expect("by peer");
    assert!(
        rows.iter().any(|(_, _, _, c)| *c > 0),
        "expected a peer row with count > 0, got {:?}",
        rows
    );
    let sum: u64 = rows.iter().map(|(_, _, _, c)| *c).sum();
    assert_eq!(sum, pending);

    drop(sender);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Listener runs first, so the sender's `client_connected` creates the internal route to
/// it before the user send: the user topic must still be persisted and reported.
#[cfg(feature = "sqlite")]
#[test]
fn shared_sqlite_user_route_saved_after_internal_route() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_route_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db = db_path.to_str().unwrap();
    let pid = std::process::id();
    let listener_topic = format!("route_l_{pid}");

    let listener = Client::new_sqlite(
        &format!("route_listener_{pid}"),
        &listener_topic,
        "127.0.0.1:0",
        db,
    )
    .expect("listener");
    assert!(listener.run(recv_noop, UData::null()));
    let peer_addr = listener.bound_listen_addr().unwrap().to_string();

    let sender = Client::new_sqlite(
        &format!("route_sender_{pid}"),
        &format!("route_s_{pid}"),
        "127.0.0.1:0",
        db,
    )
    .expect("sender");
    assert!(sender.run(recv_noop, UData::null()));
    let routes = sender.db.lock().unwrap().get_listeners_of_sender().unwrap();
    assert!(
        routes.contains(&(peer_addr.clone(), INTERNAL_CHANNEL_TOPIC.to_string())),
        "internal route first, got {routes:?}"
    );
    assert!(sender.send_to(&listener_topic, b"warm", true));
    let routes = sender.db.lock().unwrap().get_listeners_of_sender().unwrap();
    assert!(
        routes.contains(&(peer_addr.clone(), listener_topic.clone())),
        "user route saved next to internal, got {routes:?}"
    );
    std::thread::sleep(Duration::from_millis(80));

    drop(listener);
    sender.lock_state().address_topic.remove(&listener_topic);
    // Catalog has no address any more: the at-least-once fallback finds the saved route.
    assert!(sender.send_to(&listener_topic, b"offline", true));
    assert!(sender.stop());

    let rows = sender.pending_by_peer().expect("by peer");
    assert_eq!(rows.len(), 1, "one row per peer queue, got {rows:?}");
    assert_eq!(rows[0].1, listener_topic);
    assert!(rows[0].3 > 0, "offline message queued, got {rows:?}");
    assert_eq!(sender.pending_count(), Some(rows[0].3));

    drop(sender);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn list_subscriptions_excludes_internal_and_related_tracks_send() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_list_sub_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let pid = std::process::id();
    let topic_a = format!("ls_a_{pid}");
    let topic_b = format!("ls_b_{pid}");
    let sub = format!("ls_sub_{pid}");

    let a = Client::new_sqlite(&format!("ls_a_{pid}"), &topic_a, "127.0.0.1:0", db).expect("a");
    assert!(a.run(recv_noop, UData::null()));
    assert!(a.subscribe(&sub));
    let subs = a.list_subscriptions();
    assert!(subs.contains(&sub));
    assert!(!subs.iter().any(|t| t == INTERNAL_CHANNEL_TOPIC));

    let b = Client::new_sqlite(&format!("ls_b_{pid}"), &topic_b, "127.0.0.1:0", db).expect("b");
    assert!(b.run(recv_noop, UData::null()));
    assert!(b.refresh_address_topic(&topic_a));
    assert!(b.send_to(&topic_a, b"x", false));
    let related = b.list_related_topics();
    assert!(related.contains(&topic_a));

    drop(b);
    drop(a);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn max_send_queue_busy_is_per_peer() {
    let _run_lock = client_run_test_lock();
    let _limits = crate::settings::test_limits_lock();
    let prev = crate::settings::max_send_queue();
    struct RestoreQueue(usize);
    impl Drop for RestoreQueue {
        fn drop(&mut self) {
            let _ = crate::settings::set_max_send_queue(self.0);
        }
    }
    let _restore = RestoreQueue(prev);

    let dir = std::env::temp_dir().join(format!(
        "liner_busy_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let pid = std::process::id();
    let topic_a = format!("busy_a_{pid}");
    let topic_b = format!("busy_b_{pid}");
    let topic_s = format!("busy_s_{pid}");

    let a = Client::new_sqlite(&format!("busy_a_{pid}"), &topic_a, "127.0.0.1:0", db).expect("a");
    let b = Client::new_sqlite(&format!("busy_b_{pid}"), &topic_b, "127.0.0.1:0", db).expect("b");

    assert!(a.run(recv_noop, UData::null()));
    assert!(b.run(recv_noop, UData::null()));
    let addr_a = a.bound_listen_addr().unwrap().to_string();
    let addr_b = b.bound_listen_addr().unwrap().to_string();
    let s = Client::new_sqlite(&format!("busy_s_{pid}"), &topic_s, "127.0.0.1:0", db).expect("s");
    assert!(s.run(recv_noop, UData::null()));
    assert!(s.refresh_address_topic(&topic_a));
    assert!(s.refresh_address_topic(&topic_b));
    // Warm up routes while A and B are alive so `addrs_for` / `saved_routes` are populated
    // and no in-flight `client_connected` frame remains queued when we cap the queue at 1.
    assert!(s.send_to(&topic_a, b"warm_a", false));
    assert!(s.send_to(&topic_b, b"warm_b", false));
    assert!(wait_for_cond(Duration::from_secs(3), || s
        .send_queue_depth()
        == 0));

    // Keep A and B alive so no `client_disconnected` events race with the test,
    // and pause writer tasks for A and B so queued messages stay in memory.
    let _pause_write = crate::sender::test_pause_write_stream_addrs(&[&addr_a, &addr_b]);
    assert!(crate::settings::set_max_send_queue(1));

    assert!(s.send_to(&topic_a, b"q1", false), "first enqueue to A");
    assert_eq!(s.send_queue_depth(), 1);
    assert_eq!(
        s.send_queue_depth_by_peer()
            .into_iter()
            .find(|(a, _)| a == &addr_a)
            .map(|(_, n)| n),
        Some(1)
    );
    assert!(
        !s.send_to(&topic_a, b"q2", false),
        "second to A should be busy"
    );
    assert_eq!(s.last_error(), ErrorCode::Busy);
    assert!(
        !s.send_all(&topic_a, b"q3", false),
        "send_all to full peer A without status_cb should be busy"
    );
    assert_eq!(s.last_error(), ErrorCode::Busy);
    assert_eq!(s.send_queue_depth(), 1, "busy must not grow A's queue");
    assert!(
        s.send_to(&topic_b, b"qb", false),
        "peer B must accept while A is at cap"
    );

    drop(_pause_write);
    drop(s);
    drop(a);
    drop(b);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn topic_bind_advertise_getters() {
    let dir = std::env::temp_dir().join(format!(
        "liner_getters_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("g.sqlite");
    let db = db.to_str().unwrap();
    let topic = format!("g_topic_{}", std::process::id());
    let c = Client::new_sqlite("g_client", &topic, "127.0.0.1:0", db).expect("c");
    assert_eq!(c.topic(), topic.as_str());
    assert_eq!(c.bind_addr(), "127.0.0.1:0");
    assert!(c.advertise_addr().is_none());
    assert!(c.set_advertise_addr(Some("127.0.0.1:9")));
    assert_eq!(c.advertise_addr().as_deref(), Some("127.0.0.1:9"));
    assert!(c.set_advertise_addr(None));
    assert!(c.advertise_addr().is_none());
    assert_eq!(c.send_queue_depth(), 0);
    assert!(c.send_queue_depth_by_peer().is_empty());
    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
extern "C" fn collect_msgs_cb(
    _to: *const i8,
    _from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
) {
    if udata.is_null() || data.is_null() {
        return;
    }
    let log = unsafe { &*(udata as *const Mutex<Vec<String>>) };
    let bytes = unsafe { std::slice::from_raw_parts(data, dsize) };
    if let Ok(s) = std::str::from_utf8(bytes) {
        log.lock().unwrap().push(s.to_string());
    }
}

#[cfg(feature = "sqlite")]
extern "C" fn collect_status_cb(
    kind: i32,
    topic: *const i8,
    _peer: *const i8,
    message: *const i8,
    udata: *mut libc::c_void,
) {
    if udata.is_null() {
        return;
    }
    let log = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String)>>) };
    let topic_s = if topic.is_null() {
        String::new()
    } else {
        unsafe { std::ffi::CStr::from_ptr(topic) }
            .to_string_lossy()
            .into_owned()
    };
    let msg_s = if message.is_null() {
        String::new()
    } else {
        unsafe { std::ffi::CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned()
    };
    log.lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((kind, topic_s, msg_s));
}

#[cfg(feature = "sqlite")]
fn wait_for_cond(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if pred() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    pred()
}

#[cfg(feature = "sqlite")]
fn panic_test_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "liner_panic_{}_{}_{}",
        tag,
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_wdelay_persists_queued_messages_and_marks_not_running() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("wdelay");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_wd_rx";
    let tx_topic = "p_wd_tx";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite("p_wd_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite("p_wd_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
    tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"warmup", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "warmup")
    }));
    delivered.lock().unwrap().clear();

    let _inject = crate::sender::test_inject_wdelay_panic("p_wd_tx_c");
    let mut accepted = Vec::new();
    for i in 0..3 {
        let payload = format!("m{i}");
        if tx.send_to(rx_topic, payload.as_bytes(), true) {
            accepted.push(payload);
        }
    }
    assert!(
        !accepted.is_empty(),
        "at least one message must be accepted before panic"
    );

    assert!(
        wait_for_cond(Duration::from_secs(3), || {
            !tx.is_running()
                && statuses.lock().unwrap().iter().any(|(k, _, m)| {
                    *k == crate::status::LNR_SENDER_SEND_ERROR && m.contains("panicked")
                })
        }),
        "expected wdelay panic status and is_running == false"
    );
    assert!(!tx.send_to(rx_topic, b"after_panic", true));
    assert_eq!(tx.last_error(), ErrorCode::NotRunning);

    drop(tx);
    drop(rx);

    // Second pair on the same SQLite store must deliver every accepted message.
    let rx2 = Client::new_sqlite("p_wd_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
    let tx2 = Client::new_sqlite("p_wd_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx2");
    assert!(tx2.run(recv_noop, UData::null()));
    assert!(tx2.refresh_address_topic(rx_topic));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let got = delivered.lock().unwrap();
            accepted.iter().all(|m| got.contains(m))
        }),
        "expected all accepted messages {:?}, got {:?}",
        accepted,
        *delivered.lock().unwrap()
    );

    drop(tx2);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
fn run_write_task_panic_scenario(
    tag: &str,
    inject: fn(&str) -> crate::sender::SenderPanicInjectGuard,
) {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir(tag);
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = format!("p_{tag}_rx");
    let tx_topic = format!("p_{tag}_tx");
    let rx_name = format!("p_{tag}_rx_c");
    let tx_name = format!("p_{tag}_tx_c");

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx");
    tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(&rx_topic));
    assert!(tx.send_to(&rx_topic, b"warmup", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "warmup")
    }));
    delivered.lock().unwrap().clear();

    let _inject = inject(&tx_name);
    let expected: Vec<String> = (0..5).map(|i| format!("m{i}")).collect();
    for payload in &expected {
        assert!(tx.send_to(&rx_topic, payload.as_bytes(), true));
    }

    assert!(
        wait_for_cond(Duration::from_secs(3), || {
            let st = statuses.lock().unwrap();
            let has_panic = st.iter().any(|(k, t, m)| {
                *k == crate::status::LNR_SENDER_SEND_ERROR
                    && t == &rx_topic
                    && m.contains("panicked")
            });
            let has_closed = st
                .iter()
                .any(|(k, t, _)| *k == crate::status::LNR_SENDER_ROUTE_LOST && t == &rx_topic);
            has_panic && has_closed
        }),
        "expected panic status (with topic) and route-lost status, got {:?}",
        *statuses.lock().unwrap()
    );

    assert!(
        tx.is_running(),
        "isolated write task panic must keep sender client running"
    );

    // Wait for the reconnect (the first retry comes after the backoff pause of
    // `SENDER_RECONNECT_BACKOFF_MS`, then 10 s rounds) in the SAME
    // client life: exercises `Connects::start` loading the streams from the store and
    // write_stream draining the queue even when stream/messages mutexes are poisoned.
    assert!(
        wait_for_cond(Duration::from_secs(15), || {
            let got = delivered.lock().unwrap();
            expected.iter().all(|m| got.contains(m))
        }),
        "expected all pre-panic messages {:?} delivered after reconnect in first life, got {:?}",
        expected,
        *delivered.lock().unwrap()
    );

    // Send another batch after poisoning to verify send_mess_notify + write_stream
    // keep working on the live client.
    let after: Vec<String> = (0..5).map(|i| format!("after{i}")).collect();
    for payload in &after {
        assert!(
            tx.send_to(&rx_topic, payload.as_bytes(), true),
            "send_to after write task panic must succeed for {payload}"
        );
    }
    assert!(
        wait_for_cond(Duration::from_secs(15), || {
            let got = delivered.lock().unwrap();
            after.iter().all(|m| got.contains(m))
        }),
        "expected all post-panic messages {:?} delivered in first life, got {:?}",
        after,
        *delivered.lock().unwrap()
    );
    assert!(
        tx.is_running(),
        "sender client must remain running after post-panic delivery"
    );

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_write_task_requeues_batch_without_loss() {
    run_write_task_panic_scenario("wtask", crate::sender::test_inject_write_task_panic);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_write_lock_recovers_poisoned_stream_without_loss() {
    run_write_task_panic_scenario("wlock", crate::sender::test_inject_write_lock_panic);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_write_messages_lock_recovers_poisoned_queue_without_loss() {
    run_write_task_panic_scenario("wmsg", crate::sender::test_inject_write_messages_panic);
}

#[cfg(feature = "sqlite")]
fn run_listener_panic_scenario(tag: &str, inject_recv: bool) {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir(tag);
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = format!("p_{tag}_rx");
    let tx_topic = format!("p_{tag}_tx");
    let rx_name = format!("p_{tag}_rx_c");
    let tx_name = format!("p_{tag}_tx_c");

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx");
    rx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(&rx_topic));
    assert!(tx.send_to(&rx_topic, b"warmup", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "warmup")
    }));
    delivered.lock().unwrap().clear();

    let _inject = if inject_recv {
        crate::listener::test_inject_listener_recv_panic(&rx_name)
    } else {
        crate::listener::test_inject_listener_stream_panic(&rx_name)
    };
    let expected: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
    for payload in &expected {
        assert!(tx.send_to(&rx_topic, payload.as_bytes(), true));
    }

    assert!(
        wait_for_cond(Duration::from_secs(3), || {
            !rx.is_running()
                && statuses.lock().unwrap().iter().any(|(k, _, m)| {
                    *k == crate::status::LNR_LISTENER_STORE_ERROR && m.contains("panicked")
                })
        }),
        "expected listener panic status and rx.is_running == false, got {:?}",
        *statuses.lock().unwrap()
    );
    assert!(!rx.send_to(&tx_topic, b"after_panic", false));
    assert_eq!(rx.last_error(), ErrorCode::NotRunning);

    drop(tx);
    drop(rx);

    let rx2 = Client::new_sqlite(&rx_name, &rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
    let tx2 = Client::new_sqlite(&tx_name, &tx_topic, "127.0.0.1:0", db).expect("tx2");
    assert!(tx2.run(recv_noop, UData::null()));
    assert!(tx2.refresh_address_topic(&rx_topic));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let got = delivered.lock().unwrap();
            expected.iter().all(|m| got.contains(m))
        }),
        "expected all messages {:?}, got {:?}",
        expected,
        *delivered.lock().unwrap()
    );

    drop(tx2);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_listener_stream_marks_not_running_and_preserves_messages() {
    run_listener_panic_scenario("lstream", false);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_listener_recv_marks_not_running_and_preserves_messages() {
    run_listener_panic_scenario("lrecv", true);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_listener_poll_error_emits_status_and_preserves_messages() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("lpoll_err");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_lpoll_rx";
    let tx_topic = "p_lpoll_tx";
    let rx_name = "p_lpoll_rx_c";
    let tx_name = "p_lpoll_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    rx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"warmup", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "warmup")
    }));
    delivered.lock().unwrap().clear();

    let _inject = crate::listener::test_inject_listener_poll_err(rx_name);
    let expected: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
    for payload in &expected {
        assert!(tx.send_to(rx_topic, payload.as_bytes(), true));
    }

    assert!(
        wait_for_cond(Duration::from_secs(3), || {
            !rx.is_running()
                && statuses.lock().unwrap().iter().any(|(k, _, m)| {
                    *k == crate::status::LNR_LISTENER_STORE_ERROR
                        && m.contains("couldn't poll.poll")
                })
        }),
        "expected listener poll error status and rx.is_running == false, got {:?}",
        *statuses.lock().unwrap()
    );
    assert!(!rx.send_to(tx_topic, b"after_poll_err", false));
    assert_eq!(rx.last_error(), ErrorCode::NotRunning);

    drop(tx);
    drop(rx);

    let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
    let tx2 = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx2");
    assert!(tx2.run(recv_noop, UData::null()));
    assert!(tx2.refresh_address_topic(rx_topic));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let got = delivered.lock().unwrap();
            expected.iter().all(|m| got.contains(m))
        }),
        "expected all messages {:?}, got {:?}",
        expected,
        *delivered.lock().unwrap()
    );

    drop(tx2);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_sender_poisoned_db_saves_offline_messages_on_stop() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("tx_poison_db");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_txpdb_rx";
    let tx_topic = "p_txpdb_tx";
    let rx_name = "p_txpdb_rx_c";
    let tx_name = "p_txpdb_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"before", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "before")
    }));
    delivered.lock().unwrap().clear();

    // Take receiver offline, then poison sender's db mutex.
    rx.stop();
    drop(rx);

    let poisoned_db = tx.db.clone();
    let res = std::thread::spawn(move || {
        let _lock = poisoned_db.lock().unwrap();
        panic!("injected panic under sender db lock");
    })
    .join();
    assert!(res.is_err());
    assert!(tx.db.is_poisoned());

    let expected: Vec<String> = (0..5).map(|i| format!("off{i}")).collect();
    for payload in &expected {
        assert!(
            tx.send_to(rx_topic, payload.as_bytes(), true),
            "send_to under poisoned db must accept {payload}"
        );
    }

    // Stop sender: flush_unsent_to_store -> save_mess_to_db must recover the poisoned
    // db lock instead of panicking and losing queued at-least-once messages.
    tx.stop();
    assert!(!tx.is_running());
    drop(tx);

    let st = statuses.lock().unwrap();
    assert!(
        !st.iter().any(|(_, _, m)| m.contains("panicked")),
        "sender stop under poisoned db must not panic, got statuses {:?}",
        *st
    );
    drop(st);

    let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
    let tx2 = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx2");
    assert!(tx2.run(recv_noop, UData::null()));
    assert!(tx2.refresh_address_topic(rx_topic));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let got = delivered.lock().unwrap();
            expected.iter().all(|m| got.contains(m))
        }),
        "expected all offline messages {:?} delivered after restart, got {:?}",
        expected,
        *delivered.lock().unwrap()
    );

    drop(tx2);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_db_receives_peer_restart_and_delivers_without_manual_refresh() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_db_restart");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_pdbr_rx";
    let tx_topic = "p_pdbr_tx";
    let rx_name = "p_pdbr_rx_c";
    let tx_name = "p_pdbr_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"before", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "before")
    }));
    delivered.lock().unwrap().clear();
    statuses.lock().unwrap().clear();

    // Poison sender's db lock, then restart receiver on a new ephemeral port.
    let poisoned_db = tx.db.clone();
    let res = std::thread::spawn(move || {
        let _lock = poisoned_db.lock().unwrap();
        panic!("injected panic under sender db lock");
    })
    .join();
    assert!(res.is_err());
    assert!(tx.db.is_poisoned());

    rx.stop();
    drop(rx);

    let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));

    // Internal channel event must be accepted by start_session and processed by
    // apply_internal_channel_event despite poisoned db.
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            statuses
                .lock()
                .unwrap()
                .iter()
                .any(|(kind, topic, _)| *kind == LNR_PEER_CONNECTED && topic == rx_topic)
        }),
        "expected LNR_PEER_CONNECTED under poisoned db, got statuses {:?}",
        *statuses.lock().unwrap()
    );

    // Deliver without manual refresh_address_topic.
    assert!(tx.send_to(rx_topic, b"after_restart", true));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            delivered
                .lock()
                .unwrap()
                .iter()
                .any(|m| m == "after_restart")
        }),
        "expected after_restart delivered without manual refresh, got {:?}",
        *delivered.lock().unwrap()
    );

    // Verify unsubscribed branch under poisoned db removes the offline route and emits status.
    let extra_topic = "p_pdbr_extra";
    assert!(rx2.subscribe(extra_topic));
    assert!(tx.refresh_address_topic(extra_topic));
    assert!(tx.send_to(extra_topic, b"extra_msg", true));
    assert!(wait_for_cond(Duration::from_secs(5), || {
        delivered.lock().unwrap().iter().any(|m| m == "extra_msg")
    }));
    assert!(
        tx.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_listeners_of_sender()
            .unwrap()
            .iter()
            .any(|(_, topic)| topic == extra_topic),
        "expected extra_topic route saved before unsubscribe"
    );

    assert!(rx2.unsubscribe(extra_topic));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            statuses
                .lock()
                .unwrap()
                .iter()
                .any(|(kind, topic, _)| *kind == LNR_PEER_UNSUBSCRIBED && topic == extra_topic)
        }),
        "expected LNR_PEER_UNSUBSCRIBED under poisoned db, got statuses {:?}",
        *statuses.lock().unwrap()
    );
    assert!(
        !tx.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_listeners_of_sender()
            .unwrap()
            .iter()
            .any(|(_, topic)| topic == extra_topic),
        "expected extra_topic route removed after unsubscribe under poisoned db"
    );

    drop(tx);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_db_accepts_fresh_sender_at_most_and_at_least_once() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_db_fresh_tx");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_pdbf_rx";
    let tx_topic = "p_pdbf_tx";
    let rx_name = "p_pdbf_rx_c";
    let tx_name = "p_pdbf_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    // Poison receiver's db before any sender connects.
    let poisoned_db = rx.db.clone();
    let res = std::thread::spawn(move || {
        let _lock = poisoned_db.lock().unwrap();
        panic!("injected panic under receiver db lock");
    })
    .join();
    assert!(res.is_err());
    assert!(rx.db.is_poisoned());

    // Fresh sender establishes a brand-new session to receiver with poisoned db.
    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));

    assert!(tx.send_to(rx_topic, b"amo_msg", false));
    assert!(tx.send_to(rx_topic, b"alo_msg", true));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            let got = delivered.lock().unwrap();
            got.iter().any(|m| m == "amo_msg") && got.iter().any(|m| m == "alo_msg")
        }),
        "expected both at-most-once and at-least-once delivered to poisoned-db rx, got {:?}",
        *delivered.lock().unwrap()
    );
    assert!(rx.is_running());

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_client_mtx_still_processes_internal_channel_events() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_client_mtx");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_pmtx_rx";
    let tx_topic = "p_pmtx_tx";
    let rx_name = "p_pmtx_rx_c";
    let tx_name = "p_pmtx_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;
    let statuses = Box::new(Mutex::new(Vec::<(i32, String, String)>::new()));
    let statuses_ptr =
        (&*statuses as *const Mutex<Vec<(i32, String, String)>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    tx.set_status_cb(Some(collect_status_cb), UData(statuses_ptr));
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"before", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "before")
    }));
    statuses.lock().unwrap().clear();

    // Poison tx.state so client_internal_receive must recover via into_inner().
    let state = &tx.state;
    let res = std::thread::scope(|s| {
        s.spawn(|| {
            let _lock = state.lock().unwrap();
            panic!("injected panic under client.state");
        })
        .join()
    });
    assert!(res.is_err());
    assert!(tx.state.is_poisoned());

    rx.stop();
    drop(rx);

    let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            statuses
                .lock()
                .unwrap()
                .iter()
                .any(|(kind, topic, _)| *kind == LNR_PEER_CONNECTED && topic == rx_topic)
        }),
        "expected LNR_PEER_CONNECTED under poisoned client.mtx, got statuses {:?}",
        *statuses.lock().unwrap()
    );

    drop(tx);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_panic_poisoned_db_allows_stop_and_recreate() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_db");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_pdb_rx";
    let tx_topic = "p_pdb_tx";
    let rx_name = "p_pdb_rx_c";
    let tx_name = "p_pdb_tx_c";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

    let rx = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite(tx_name, tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"before", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "before")
    }));
    delivered.lock().unwrap().clear();

    let poisoned_db = rx.db.clone();
    let res = std::thread::spawn(move || {
        let _lock = poisoned_db.lock().unwrap();
        panic!("injected panic under db lock");
    })
    .join();
    assert!(res.is_err());
    assert!(rx.db.is_poisoned());

    rx.stop();
    assert!(!rx.is_running());
    drop(rx);

    let rx2 = Client::new_sqlite(rx_name, rx_topic, "127.0.0.1:0", db).expect("rx2");
    assert!(rx2.run(collect_msgs_cb, UData(delivered_ptr)));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"after_recreate", true));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            delivered
                .lock()
                .unwrap()
                .iter()
                .any(|m| m == "after_recreate")
        }),
        "expected after_recreate delivery, got {:?}",
        *delivered.lock().unwrap()
    );

    drop(tx);
    drop(rx2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_db_allows_stop_and_rerun_same_client() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_db_rerun");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_rerun_rx";
    let tx_topic = "p_rerun_tx";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

    let rx = Client::new_sqlite("p_rerun_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite("p_rerun_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"before", true));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        delivered.lock().unwrap().iter().any(|m| m == "before")
    }));
    delivered.lock().unwrap().clear();

    let poisoned_db = rx.db.clone();
    let res = std::thread::spawn(move || {
        let _lock = poisoned_db.lock().unwrap();
        panic!("injected panic under db lock before rerun");
    })
    .join();
    assert!(res.is_err());
    assert!(rx.db.is_poisoned());

    assert!(rx.stop());
    assert!(!rx.is_running());
    assert!(
        rx.run(collect_msgs_cb, UData(delivered_ptr)),
        "rerun on poisoned db failed: {:?}",
        rx.last_error()
    );
    assert!(rx.db.is_poisoned());
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"after_rerun", true));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            delivered.lock().unwrap().iter().any(|m| m == "after_rerun")
        }),
        "expected after_rerun delivery, got {:?}",
        *delivered.lock().unwrap()
    );

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_client_mtx_allows_stop_and_rerun() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("poison_client_mtx_stop");
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let rx_topic = "p_mtx_stop_rx";
    let tx_topic = "p_mtx_stop_tx";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

    let rx = Client::new_sqlite("p_mtx_stop_rx_c", rx_topic, "127.0.0.1:0", db).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));

    let tx = Client::new_sqlite("p_mtx_stop_tx_c", tx_topic, "127.0.0.1:0", db).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.refresh_address_topic(rx_topic));

    // Poison `rx.state`.
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lock = rx.state.lock().unwrap();
        panic!("injected panic under client.state");
    }));
    assert!(res.is_err());
    assert!(rx.state.is_poisoned());

    assert!(rx.stop(), "stop must succeed on poisoned client.state");
    assert!(!rx.is_running());
    assert!(rx.state.is_poisoned());

    assert!(
        rx.run(collect_msgs_cb, UData(delivered_ptr)),
        "rerun after stop on poisoned mtx failed: {:?}",
        rx.last_error()
    );
    assert!(tx.refresh_address_topic(rx_topic));
    assert!(tx.send_to(rx_topic, b"after_mtx_stop", true));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            delivered
                .lock()
                .unwrap()
                .iter()
                .any(|m| m == "after_mtx_stop")
        }),
        "expected after_mtx_stop delivery, got {:?}",
        *delivered.lock().unwrap()
    );

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn stop_and_rerun_does_not_resurrect_unsubscribed_route() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("stop_rerun_unsub");
    let db = dir.join("shared.sqlite");
    let db_str = db.to_str().unwrap();
    let sub_topic = "unsub_topic_rerun";

    let delivered = Box::new(Mutex::new(Vec::<String>::new()));
    let delivered_ptr = (&*delivered as *const Mutex<Vec<String>>) as *mut libc::c_void;

    let rx = Client::new_sqlite("rx_unsub_c", "rx_unsub_t", "127.0.0.1:0", db_str).expect("rx");
    assert!(rx.run(collect_msgs_cb, UData(delivered_ptr)));
    assert!(rx.subscribe(sub_topic));

    let tx = Client::new_sqlite("tx_unsub_c", "tx_unsub_t", "127.0.0.1:0", db_str).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));
    assert!(tx.send_to(sub_topic, b"before_unsub", true));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            delivered
                .lock()
                .unwrap()
                .iter()
                .any(|m| m == "before_unsub")
        }),
        "expected before_unsub delivery, got {:?}",
        *delivered.lock().unwrap()
    );

    // Stop sender while keeping the same handle; listener unsubscribes while sender is stopped.
    assert!(tx.stop());
    assert!(rx.unsubscribe(sub_topic));
    assert!(tx.clear_stored_messages());

    // Restart sender on the same handle: stale address_topic and unique_name_cache must be gone.
    assert!(tx.run(recv_noop, UData::null()));
    assert!(
        !tx.send_to(sub_topic, b"after_unsub", true),
        "send_to must fail with NoAddr after listener unsubscribed while sender was stopped"
    );
    assert_eq!(tx.last_error(), ErrorCode::NoAddr);
    assert_eq!(tx.pending_count(), Some(0));
    let listeners = tx
        .db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_listeners_of_sender()
        .unwrap();
    assert!(
        !listeners.iter().any(|(_, t)| t == sub_topic),
        "sender_listener must not resurrect unsubscribed topic: {:?}",
        listeners
    );

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn stop_under_internal_channel_load_clears_caches_after_join() {
    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("stop_race_cache");
    let db = dir.join("shared.sqlite");
    let db_str = db.to_str().unwrap();

    let rx = Client::new_sqlite("rx_race_c", "rx_race_t", "127.0.0.1:0", db_str).expect("rx");
    assert!(rx.run(recv_noop, UData::null()));

    let tx = Client::new_sqlite("tx_race_c", "tx_race_t", "127.0.0.1:0", db_str).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));

    for round in 0..200 {
        let sub_topic = format!("race_topic_{round}");
        assert!(rx.subscribe(&sub_topic));
        for i in 0..40 {
            let payload = format!("msg_{round}_{i}");
            let _ = tx.send_to(&sub_topic, payload.as_bytes(), false);
        }
        // Stop immediately without waiting for internal-channel events to drain.
        assert!(tx.stop());
        {
            let state = tx.lock_state();
            assert!(
                state.address_topic.is_empty(),
                "round {round}: address_topic repopulated during stop(): {:?}",
                state.address_topic
            );
        }
        assert!(rx.unsubscribe(&sub_topic));
        assert!(tx.run(recv_noop, UData::null()));
        assert!(
            !tx.send_to(&sub_topic, b"after_unsub", false),
            "round {round}: send_to must fail with NoAddr after stop+unsubscribe"
        );
        assert_eq!(tx.last_error(), ErrorCode::NoAddr);
    }

    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn client_interior_mutability_supports_concurrent_shared_calls() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
    assert_send_sync::<ClientRepr>();

    let _run_lock = client_run_test_lock();
    let dir = panic_test_dir("shared_ref_concurrency");
    let db = dir.join("shared.sqlite");
    let db_str = db.to_str().unwrap();

    let rx = Client::new_sqlite("rx_sync_c", "rx_sync_t", "127.0.0.1:0", db_str).expect("rx");
    let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    extern "C" fn count_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        udata: *mut libc::c_void,
    ) {
        let cnt = unsafe { &*(udata as *const std::sync::atomic::AtomicUsize) };
        cnt.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let cnt_ptr = Arc::as_ptr(&received) as *mut libc::c_void;
    assert!(rx.run(count_cb, UData(cnt_ptr)));

    let tx = Client::new_sqlite("tx_sync_c", "tx_sync_t", "127.0.0.1:0", db_str).expect("tx");
    assert!(tx.run(recv_noop, UData::null()));

    // Exercise shared &Client across multiple threads concurrently.
    let tx_ref: &Client = &tx;
    std::thread::scope(|s| {
        for worker in 0..4 {
            s.spawn(move || {
                for i in 0..25 {
                    let payload = format!("w{worker}_{i}");
                    assert!(tx_ref.send_to("rx_sync_t", payload.as_bytes(), true));
                    assert!(tx_ref.is_running());
                    let _ = tx_ref.published_addr();
                    let _ = tx_ref.last_error();
                }
            });
        }
        s.spawn(move || {
            for _ in 0..20 {
                let rows = tx_ref.list_addresses("rx_sync_t").expect("list_addresses");
                assert!(!rows.is_empty());
            }
        });
    });

    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            received.load(std::sync::atomic::Ordering::Relaxed) >= 100
        }),
        "expected 100 delivered messages under concurrent &Client calls, got {}",
        received.load(std::sync::atomic::Ordering::Relaxed)
    );

    assert!(tx.stop());
    assert!(rx.stop());
    drop(tx);
    drop(rx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn status_callback_can_call_client_getters_without_deadlock() {
    let _run_lock = client_run_test_lock();
    struct Ctx {
        client: *const ClientRepr,
        hits: std::sync::atomic::AtomicUsize,
        saw_running: std::sync::atomic::AtomicBool,
    }
    unsafe impl Sync for Ctx {}

    extern "C" fn cb(
        kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _detail: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        if kind != LNR_PEER_SUBSCRIBED && kind != LNR_PEER_UNSUBSCRIBED {
            return;
        }
        let ctx = unsafe { &*(udata as *const Ctx) };
        let client = unsafe { &*ctx.client };
        if client.is_running() {
            ctx.saw_running
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let _ = client.last_error();
        let _ = client.last_error_message();
        let _ = client.published_addr();
        let _ = client.bound_listen_addr();
        ctx.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    let dir = std::env::temp_dir().join(format!(
        "liner_status_cb_getters_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("test.sqlite");
    let db_str = db.to_str().unwrap();

    let rx = Client::new_sqlite("st_rx_c", "st_rx_t", "127.0.0.1:0", db_str).expect("rx");
    let tx = Client::new_sqlite("st_tx_c", "st_tx_t", "127.0.0.1:0", db_str).expect("tx");
    let ctx = Box::new(Ctx {
        client: &*tx as *const ClientRepr,
        hits: std::sync::atomic::AtomicUsize::new(0),
        saw_running: std::sync::atomic::AtomicBool::new(false),
    });
    tx.set_status_cb(Some(cb), UData((&*ctx as *const Ctx) as *mut libc::c_void));

    extern "C" fn noop_cb(
        _to: *const libc::c_char,
        _from: *const libc::c_char,
        _data: *const u8,
        _dsize: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    assert!(rx.run(noop_cb, UData::null()));
    assert!(tx.run(noop_cb, UData::null()));

    let topic = "status_cb_getters_topic";
    assert!(tx.subscribe(topic));
    assert!(rx.subscribe(topic));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            ctx.hits.load(std::sync::atomic::Ordering::SeqCst) >= 1
        }),
        "expected LNR_PEER_SUBSCRIBED status callback without deadlock"
    );
    assert!(rx.unsubscribe(topic));
    assert!(
        wait_for_cond(Duration::from_secs(5), || {
            ctx.hits.load(std::sync::atomic::Ordering::SeqCst) >= 2
        }),
        "expected LNR_PEER_UNSUBSCRIBED status callback without deadlock"
    );
    assert!(ctx.saw_running.load(std::sync::atomic::Ordering::SeqCst));

    assert!(tx.stop());
    assert!(rx.stop());
    drop(tx);
    drop(rx);
    drop(ctx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn is_running_does_not_block_while_state_lock_is_held() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_is_running_nonblock_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("test.sqlite");
    let db_str = db.to_str().unwrap();

    extern "C" fn noop_cb(
        _to: *const libc::c_char,
        _from: *const libc::c_char,
        _data: *const u8,
        _dsize: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    let client = Client::new_sqlite("nonblock_c", "nonblock_t", "127.0.0.1:0", db_str).expect("c");
    assert!(!client.is_running());
    assert!(client.run(noop_cb, UData::null()));
    assert!(client.is_running());

    let guard = client.lock_state();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let res = std::thread::scope(|s| {
        s.spawn(|| {
            let running = client.is_running();
            let _ = done_tx.send(running);
        });
        let res = done_rx.recv_timeout(Duration::from_secs(5));
        drop(guard);
        res
    });
    assert_eq!(
        res,
        Ok(true),
        "is_running() must not block while state mutex is held"
    );

    assert!(client.stop());
    assert!(!client.is_running());
    drop(client);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
fn assert_busy_status_cb_getters_without_deadlock(via_send_all: bool) {
    struct Ctx {
        client: *const ClientRepr,
        hits: std::sync::atomic::AtomicUsize,
        saw_running: std::sync::atomic::AtomicBool,
    }
    unsafe impl Sync for Ctx {}

    extern "C" fn cb(
        kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _detail: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        if kind != LNR_SENDER_BUSY {
            return;
        }
        let ctx = unsafe { &*(udata as *const Ctx) };
        let client = unsafe { &*ctx.client };
        if client.is_running() {
            ctx.saw_running
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let _ = client.last_error();
        let _ = client.last_error_message();
        let _ = client.send_queue_depth();
        ctx.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    let _run_lock = client_run_test_lock();
    let _limits = crate::settings::test_limits_lock();
    let prev = crate::settings::max_send_queue();
    struct RestoreQueue(usize);
    impl Drop for RestoreQueue {
        fn drop(&mut self) {
            let _ = crate::settings::set_max_send_queue(self.0);
        }
    }
    let _restore = RestoreQueue(prev);

    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_busy_cb_getters_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_a = format!("pbusy_a_{pid}_{nanos}");
    let topic_s = format!("pbusy_s_{pid}_{nanos}");

    let a = Client::new_sqlite(&format!("pbusy_a_{pid}"), &topic_a, "127.0.0.1:0", db).expect("a");
    assert!(a.run(recv_noop, UData::null()));
    let addr_a = a.bound_listen_addr().unwrap();

    let s = Client::new_sqlite(&format!("pbusy_s_{pid}"), &topic_s, "127.0.0.1:0", db).expect("s");
    let ctx = Box::new(Ctx {
        client: &*s as *const ClientRepr,
        hits: std::sync::atomic::AtomicUsize::new(0),
        saw_running: std::sync::atomic::AtomicBool::new(false),
    });
    s.set_status_cb(Some(cb), UData((&*ctx as *const Ctx) as *mut libc::c_void));
    assert!(s.run(recv_noop, UData::null()));
    assert!(s.refresh_address_topic(&topic_a));

    // Warm up the route while A is alive so no `client_connected` frame is queued
    // when we cap the queue at 1.
    assert!(s.send_to(&topic_a, b"warm_a", false));
    assert!(wait_for_cond(Duration::from_secs(3), || {
        s.send_queue_depth() == 0
    }));

    let _pause_write = crate::sender::test_pause_write_stream_addrs(&[&addr_a]);
    assert!(crate::settings::set_max_send_queue(1));

    assert!(s.send_to(&topic_a, b"q1", false), "first enqueue to A");
    if !via_send_all {
        assert!(
            !s.send_to(&topic_a, b"q2", false),
            "second to A should be busy"
        );
        assert_eq!(s.last_error(), ErrorCode::Busy);
    } else {
        let _ = s.send_all(&topic_a, b"q2", false);
    }
    assert_eq!(
        ctx.hits.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "LNR_SENDER_BUSY must reach the status callback (via_send_all={via_send_all})"
    );
    if via_send_all {
        // Non-empty `lost_routes` forces `send_all` onto its slow path while `addr_a` stays full.
        s.inner
            .state
            .lock()
            .unwrap()
            .lost_routes
            .entry(topic_a.clone())
            .or_default()
            .push("127.0.0.1:1".to_string());
        assert!(
            !s.send_all(&topic_a, b"q3", false),
            "slow-path send_all to full peer A should be busy"
        );
        assert_eq!(s.last_error(), ErrorCode::Busy);
        assert_eq!(
            ctx.hits.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "slow-path send_all LNR_SENDER_BUSY must reach the status callback"
        );
    }
    assert!(
        ctx.saw_running.load(std::sync::atomic::Ordering::SeqCst),
        "is_running() from the Busy callback (via_send_all={via_send_all})"
    );

    drop(_pause_write);
    drop(s);
    drop(a);
    drop(ctx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn status_callback_busy_send_to_can_call_client_getters_without_deadlock() {
    assert_busy_status_cb_getters_without_deadlock(false);
}

#[cfg(feature = "sqlite")]
#[test]
fn status_callback_busy_send_all_can_call_client_getters_without_deadlock() {
    assert_busy_status_cb_getters_without_deadlock(true);
}

#[cfg(feature = "sqlite")]
#[test]
fn concurrent_stop_waits_for_active_receive_cb() {
    struct Ctx {
        entered: (Mutex<bool>, Condvar),
        release: (Mutex<bool>, Condvar),
        exited: AtomicBool,
    }

    extern "C" fn slow_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _size: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        {
            let (lock, cv) = &ctx.entered;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        let (lock, cv) = &ctx.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            let (g, res) = cv.wait_timeout(released, Duration::from_secs(5)).unwrap();
            released = g;
            if res.timed_out() {
                break;
            }
        }
        ctx.exited.store(true, Ordering::SeqCst);
    }

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_conc_stop_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_r = format!("cstop_r_{pid}_{nanos}");
    let topic_s = format!("cstop_s_{pid}_{nanos}");

    let ctx = Box::new(Ctx {
        entered: (Mutex::new(false), Condvar::new()),
        release: (Mutex::new(false), Condvar::new()),
        exited: AtomicBool::new(false),
    });
    let recv =
        Client::new_sqlite(&format!("cstop_r_{pid}"), &topic_r, "127.0.0.1:0", db).expect("recv");
    let send =
        Client::new_sqlite(&format!("cstop_s_{pid}"), &topic_s, "127.0.0.1:0", db).expect("send");
    assert!(recv.run(slow_cb, UData((&*ctx as *const Ctx) as *mut libc::c_void)));
    assert!(send.run(recv_ping_flag, UData::null()));
    assert!(send.refresh_address_topic(&topic_r));
    assert!(send.send_to(&topic_r, b"hello", false));

    {
        let (lock, cv) = &ctx.entered;
        let mut g = lock.lock().unwrap();
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            g = ng;
            assert!(!res.timed_out(), "receive_cb did not start in time");
        }
    }

    let (stop1_tx, stop1_rx) = std::sync::mpsc::channel();
    let (stop2_tx, stop2_rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(|| {
            let ok = recv.stop();
            let exited = ctx.exited.load(Ordering::SeqCst);
            let _ = stop1_tx.send((ok, exited));
        });
        std::thread::sleep(Duration::from_millis(40));
        s.spawn(|| {
            let ok = recv.stop();
            let exited = ctx.exited.load(Ordering::SeqCst);
            let _ = stop2_tx.send((ok, exited));
        });

        // Second stop() must NOT return while receive_cb is still executing.
        assert!(
            stop2_rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "second concurrent stop() returned before receive_cb finished"
        );

        {
            let (lock, cv) = &ctx.release;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }

        let (ok1, ex1) = stop1_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("stop1");
        let (ok2, ex2) = stop2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("stop2");
        assert!(ok1 && ex1, "stop1 must finish only after receive_cb exits");
        assert!(ok2 && ex2, "stop2 must finish only after receive_cb exits");
    });

    drop(send);
    drop(recv);
    drop(ctx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
/// A log line raised under the state lock of a client reaches `log_cb` after the lock and
/// after the status deferral of that client ended: a status the log callback raises, on the
/// same client or on another one, is delivered at once. With a deferral shared by the whole
/// thread, the status of the other client was queued for a thread that never delivers it.
fn status_raised_by_log_cb_under_a_state_lock_is_delivered_at_once() {
    use std::sync::atomic::AtomicUsize;
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    struct Ctx {
        guarded: *const Client,
        other: *const Client,
        own_statuses: AtomicUsize,
        other_statuses: AtomicUsize,
        /// Both statuses were delivered before the log callback returned.
        at_once: AtomicBool,
    }
    // The clients are not run: only their emitters are used.
    unsafe impl Sync for Ctx {}

    extern "C" fn status_counter(
        _kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        unsafe { &*(udata as *const AtomicUsize) }.fetch_add(1, Ordering::SeqCst);
    }

    extern "C" fn emit_from_log_cb(_msg: *const i8, udata: *mut libc::c_void) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        unsafe {
            (*ctx.guarded)
                .inner
                .status_emitter
                .emit(0, "t", "", "from log_cb: guarded");
            (*ctx.other)
                .inner
                .status_emitter
                .emit(0, "t", "", "from log_cb: other");
        }
        ctx.at_once.store(
            ctx.own_statuses.load(Ordering::SeqCst) == 1
                && ctx.other_statuses.load(Ordering::SeqCst) == 1,
            Ordering::SeqCst,
        );
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    let _run_lock = client_run_test_lock();

    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_log_cb_status_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let guarded = Client::new_sqlite(
        &format!("lstat_g_{pid}_{nanos}"),
        "lstat_g",
        "127.0.0.1:0",
        db,
    )
    .expect("guarded");
    let other = Client::new_sqlite(
        &format!("lstat_o_{pid}_{nanos}"),
        "lstat_o",
        "127.0.0.1:0",
        db,
    )
    .expect("other");
    let ctx = Box::new(Ctx {
        guarded: std::ptr::from_ref(&guarded),
        other: std::ptr::from_ref(&other),
        own_statuses: AtomicUsize::new(0),
        other_statuses: AtomicUsize::new(0),
        at_once: AtomicBool::new(false),
    });
    // Declared after everything the hook's `udata` points to: on return and on unwind the hook
    // is cleared first (the clear asks again while a delivery runs), then they are freed.
    let _restore = RestoreLogCb;
    for (client, counter) in [(&guarded, &ctx.own_statuses), (&other, &ctx.other_statuses)] {
        assert!(client.set_status_cb(
            Some(status_counter),
            UData(counter as *const AtomicUsize as *mut libc::c_void)
        ));
    }
    crate::log::set_log_cb(
        Some(emit_from_log_cb),
        UData((&*ctx as *const Ctx) as *mut libc::c_void),
    );

    {
        let _state = guarded.inner.lock_state();
        crate::log::emit_error_line("under the state lock");
        assert_eq!(
            ctx.own_statuses.load(Ordering::SeqCst) + ctx.other_statuses.load(Ordering::SeqCst),
            0,
            "the log callback ran while the state lock was held"
        );
    }
    assert!(
        ctx.at_once.load(Ordering::SeqCst),
        "a status raised by log_cb was not delivered at once (own {}, other {})",
        ctx.own_statuses.load(Ordering::SeqCst),
        ctx.other_statuses.load(Ordering::SeqCst)
    );

    crate::log::clear_log_cb();
    drop(ctx);
    drop(other);
    drop(guarded);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The store error of a connect (`load_messages_for_sender`) reaches `status_cb` and the log
/// callback after the store lock is released: a getter of the client called from the callback
/// (`pending_count`) returns at once instead of waiting for the lock of the thread that
/// reports the error.
#[cfg(feature = "sqlite")]
#[test]
fn store_error_of_connect_reaches_callbacks_without_the_store_lock() {
    use std::sync::atomic::AtomicUsize;
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    static DELIVERED: AtomicBool = AtomicBool::new(false);
    static STATUSES: AtomicUsize = AtomicUsize::new(0);
    static STORE_FREE: AtomicBool = AtomicBool::new(false);
    static LOG_LINES: AtomicUsize = AtomicUsize::new(0);
    static LOG_STORE_FREE: AtomicBool = AtomicBool::new(true);

    extern "C" fn recv_flag(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _size: usize,
        _udata: *mut libc::c_void,
    ) {
        DELIVERED.store(true, Ordering::SeqCst);
    }

    // What a getter of the client does from `status_cb`: `pending_count` takes the store
    // lock. Called on this thread, it would never return while the lock is held here; the
    // thread only checks that the lock is free.
    extern "C" fn on_status(
        kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        if kind != crate::status::LNR_SENDER_STORE_ERROR {
            return;
        }
        let message = unsafe { std::ffi::CStr::from_ptr(message) }.to_string_lossy();
        if !message.contains("load_messages_for_sender") {
            return;
        }
        STATUSES.fetch_add(1, Ordering::SeqCst);
        let client = unsafe { &*(udata as *const Client) };
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let _ = client.pending_count();
            let _ = done_tx.send(());
        });
        STORE_FREE.store(
            done_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            Ordering::SeqCst,
        );
    }

    extern "C" fn on_log_line(msg: *const i8, udata: *mut libc::c_void) {
        // Any line counts: the ones the store raises while it holds its own lock are checked
        // like the one the sender raises after it.
        let _line = unsafe { std::ffi::CStr::from_ptr(msg) }.to_string_lossy();
        LOG_LINES.fetch_add(1, Ordering::SeqCst);
        let db = unsafe { &*(udata as *const Arc<Mutex<dyn Store>>) };
        // Held by another thread, the lock comes free at once; held by this one, never.
        let mut free = false;
        for _ in 0..100 {
            if db.try_lock().is_ok() {
                free = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        if !free {
            LOG_STORE_FREE.store(false, Ordering::SeqCst);
        }
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_connect_status_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_r = format!("cstat_r_{pid}_{nanos}");

    let recv =
        Client::new_sqlite(&format!("cstat_r_{pid}"), &topic_r, "127.0.0.1:0", db).expect("recv");
    let send = Client::new_sqlite(
        &format!("cstat_s_{pid}"),
        &format!("cstat_s_{pid}_{nanos}"),
        "127.0.0.1:0",
        db,
    )
    .expect("send");
    assert!(send.set_status_cb(
        Some(on_status),
        UData(std::ptr::from_ref(&send) as *mut libc::c_void)
    ));
    let store: &Arc<Mutex<dyn Store>> = &send.inner.db;
    // Declared after everything the `udata` of the callbacks points to, like in the test above.
    let _restore = RestoreLogCb;
    crate::log::set_log_cb(
        Some(on_log_line),
        UData(std::ptr::from_ref(store) as *mut libc::c_void),
    );
    assert!(recv.run(recv_flag, UData::null()));
    assert!(send.run(recv_noop, UData::null()));
    assert!(send.refresh_address_topic(&topic_r));
    assert!(send.send_to(&topic_r, b"payload", false));
    // The listener got the message: its route is stored for the sender.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !DELIVERED.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        DELIVERED.load(Ordering::SeqCst),
        "the message was not delivered"
    );
    assert!(send.stop());

    // The store keeps a message of the stored route that cannot be read: the next connect
    // reports a store error.
    let key = {
        let mut store = send.db.lock().unwrap();
        crate::store::Store::get_connection_key_for_sender(&mut *store, recv.unique_name())
            .expect("connection key")
    };
    rusqlite::Connection::open(db)
        .unwrap()
        .execute(
            "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
            rusqlite::params![key, b"corrupt-non-bincode-payload".as_slice()],
        )
        .unwrap();

    assert!(send.run(recv_noop, UData::null()));
    // The thread reports the log lines of the error first and the status last.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while STATUSES.load(Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the store error of the connect was not reported (statuses {}, log lines {})",
            STATUSES.load(Ordering::SeqCst),
            LOG_LINES.load(Ordering::SeqCst)
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        STATUSES.load(Ordering::SeqCst) > 0,
        "the store error of the connect did not reach status_cb"
    );
    assert!(
        STORE_FREE.load(Ordering::SeqCst),
        "status_cb ran while the thread reporting the store error held the store lock"
    );
    assert!(
        LOG_STORE_FREE.load(Ordering::SeqCst),
        "log_cb ran while the thread reporting the store error held the store lock"
    );

    crate::log::clear_log_cb();
    assert!(send.stop());
    assert!(recv.stop());
    drop(send);
    drop(recv);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store error met while the routes of the sender are restored is raised under the state
/// and store locks of the client. `status_cb` may take the state lock (a getter, `send_to`):
/// the status reaches it only after the call has released it.
#[cfg(feature = "sqlite")]
#[test]
fn store_error_of_a_new_route_reaches_status_cb_after_the_state_lock() {
    static DELIVERED: AtomicBool = AtomicBool::new(false);
    static STATUSES: AtomicUsize = AtomicUsize::new(0);
    static STATE_FREE: AtomicBool = AtomicBool::new(false);

    extern "C" fn recv_flag(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _size: usize,
        _udata: *mut libc::c_void,
    ) {
        DELIVERED.store(true, Ordering::SeqCst);
    }

    extern "C" fn on_status(
        kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        if kind != crate::status::LNR_SENDER_STORE_ERROR {
            return;
        }
        STATUSES.fetch_add(1, Ordering::SeqCst);
        // A getter of another thread returns at once unless somebody holds the state lock here.
        let client = unsafe { &*(udata as *const Client) };
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let _ = client.bound_listen_addr();
            let _ = done_tx.send(());
        });
        STATE_FREE.store(
            done_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            Ordering::SeqCst,
        );
    }

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_store_status_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_r = format!("sstat_r_{pid}_{nanos}");

    let recv =
        Client::new_sqlite(&format!("sstat_r_{pid}"), &topic_r, "127.0.0.1:0", db).expect("recv");
    let send = Client::new_sqlite(
        &format!("sstat_s_{pid}"),
        &format!("sstat_s_{pid}_{nanos}"),
        "127.0.0.1:0",
        db,
    )
    .expect("send");
    assert!(send.set_status_cb(
        Some(on_status),
        UData(std::ptr::from_ref(&send) as *mut libc::c_void)
    ));
    assert!(recv.run(recv_flag, UData::null()));
    assert!(send.run(recv_noop, UData::null()));
    assert!(send.refresh_address_topic(&topic_r));
    assert!(send.send_to(&topic_r, b"payload", false));
    // The listener got the message: its route is stored for the sender.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !DELIVERED.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        DELIVERED.load(Ordering::SeqCst),
        "the message was not delivered"
    );
    assert!(send.stop());

    // The store keeps a message of the stored route that cannot be read: the next run reports
    // a store error while the route is restored.
    let key = {
        let mut store = send.db.lock().unwrap();
        crate::store::Store::get_connection_key_for_sender(&mut *store, recv.unique_name())
            .expect("connection key")
    };
    rusqlite::Connection::open(db)
        .unwrap()
        .execute(
            "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
            rusqlite::params![key, b"corrupt-non-bincode-payload".as_slice()],
        )
        .unwrap();

    assert!(send.run(recv_noop, UData::null()));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while STATUSES.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }

    assert!(
        STATUSES.load(Ordering::SeqCst) > 0,
        "the store error of the new route was not reported"
    );
    assert!(
        STATE_FREE.load(Ordering::SeqCst),
        "status_cb ran under the state lock of the client"
    );

    assert!(send.stop());
    assert!(recv.stop());
    drop(send);
    drop(recv);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn stop_from_receive_cb_is_refused_inside_the_callback() {
    struct Ctx {
        client: *const Client,
        entered: (Mutex<bool>, Condvar),
        go_stop: (Mutex<bool>, Condvar),
        cb_stop_ok: AtomicBool,
        /// `is_running()` right after the refused stop inside the callback.
        cb_running_after: AtomicBool,
        /// `set_status_cb` inside the same callback: `false`.
        cb_set_status_ok: AtomicBool,
        /// `last_error` after that refusal.
        cb_set_status_last_error: std::sync::atomic::AtomicI32,
    }
    unsafe impl Sync for Ctx {}

    extern "C" fn reentrant_stop_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _size: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        {
            let (lock, cv) = &ctx.entered;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        {
            let (lock, cv) = &ctx.go_stop;
            let mut g = lock.lock().unwrap();
            while !*g {
                let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
                g = ng;
                if res.timed_out() {
                    break;
                }
            }
        }
        let client = unsafe { &*ctx.client };
        // First, before `stop()`: its refusal reports its own error in the same slot.
        let set_ok = client.set_status_cb(None, UData::null());
        ctx.cb_set_status_ok.store(set_ok, Ordering::SeqCst);
        ctx.cb_set_status_last_error
            .store(client.inner.last_error() as i32, Ordering::SeqCst);
        let ok = client.stop();
        ctx.cb_stop_ok.store(ok, Ordering::SeqCst);
        ctx.cb_running_after
            .store(client.is_running(), Ordering::SeqCst);
    }

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_reent_stop_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_r = format!("rstop_r_{pid}_{nanos}");
    let topic_s = format!("rstop_s_{pid}_{nanos}");

    let recv =
        Client::new_sqlite(&format!("rstop_r_{pid}"), &topic_r, "127.0.0.1:0", db).expect("recv");
    let send =
        Client::new_sqlite(&format!("rstop_s_{pid}"), &topic_s, "127.0.0.1:0", db).expect("send");
    let ctx = Box::new(Ctx {
        client: std::ptr::from_ref(&recv),
        entered: (Mutex::new(false), Condvar::new()),
        go_stop: (Mutex::new(false), Condvar::new()),
        cb_stop_ok: AtomicBool::new(false),
        cb_running_after: AtomicBool::new(false),
        cb_set_status_ok: AtomicBool::new(true),
        cb_set_status_last_error: std::sync::atomic::AtomicI32::new(0),
    });

    assert!(recv.run(
        reentrant_stop_cb,
        UData((&*ctx as *const Ctx) as *mut libc::c_void)
    ));
    assert!(send.run(recv_ping_flag, UData::null()));
    assert!(send.refresh_address_topic(&topic_r));
    assert!(send.send_to(&topic_r, b"trigger", false));

    {
        let (lock, cv) = &ctx.entered;
        let mut g = lock.lock().unwrap();
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            g = ng;
            assert!(!res.timed_out(), "receive_cb did not start in time");
        }
    }

    {
        let (lock, cv) = &ctx.go_stop;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while recv.is_running() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        recv.is_running(),
        "a stop refused inside receive_cb must leave the client running"
    );
    assert!(
        !ctx.cb_stop_ok.load(Ordering::SeqCst),
        "stop is refused inside a user callback"
    );
    assert!(
        ctx.cb_running_after.load(Ordering::SeqCst),
        "the client keeps running after the refused stop"
    );
    assert!(
        !ctx.cb_set_status_ok.load(Ordering::SeqCst),
        "set_status_cb is refused inside a user callback"
    );
    assert_eq!(
        ctx.cb_set_status_last_error.load(Ordering::SeqCst),
        ErrorCode::InvalidArg as i32,
        "the refused set_status_cb must report LNR_ERR_INVALID_ARG"
    );
    assert!(recv.stop(), "a stop from outside the callback works");
    assert!(!recv.is_running());

    drop(send);
    drop(recv);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn concurrent_stop_serializes_with_run_and_clear() {
    struct Ctx {
        entered: (Mutex<bool>, Condvar),
        release: (Mutex<bool>, Condvar),
    }

    extern "C" fn gate_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _size: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        {
            let (lock, cv) = &ctx.entered;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        let (lock, cv) = &ctx.release;
        let mut g = lock.lock().unwrap();
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            g = ng;
            if res.timed_out() {
                break;
            }
        }
    }

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_stop_ser_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();
    let topic_r = format!("sser_r_{pid}_{nanos}");
    let topic_s = format!("sser_s_{pid}_{nanos}");

    let recv =
        Client::new_sqlite(&format!("sser_r_{pid}"), &topic_r, "127.0.0.1:0", db).expect("recv");
    let send =
        Client::new_sqlite(&format!("sser_s_{pid}"), &topic_s, "127.0.0.1:0", db).expect("send");
    assert!(send.run(recv_ping_flag, UData::null()));

    // Phase 1: stop() vs clear_stored_messages()
    let ctx1 = Box::new(Ctx {
        entered: (Mutex::new(false), Condvar::new()),
        release: (Mutex::new(false), Condvar::new()),
    });
    assert!(recv.run(gate_cb, UData((&*ctx1 as *const Ctx) as *mut libc::c_void)));
    assert!(send.refresh_address_topic(&topic_r));
    assert!(send.send_to(&topic_r, b"p1", false));
    {
        let (lock, cv) = &ctx1.entered;
        let mut g = lock.lock().unwrap();
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            g = ng;
            assert!(!res.timed_out());
        }
    }
    let (clr_tx, clr_rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(|| {
            assert!(recv.stop());
        });
        std::thread::sleep(Duration::from_millis(40));
        s.spawn(|| {
            let ok = recv.clear_stored_messages();
            let _ = clr_tx.send(ok);
        });
        assert!(
            clr_rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "clear_stored_messages() must wait until stop() finishes"
        );
        {
            let (lock, cv) = &ctx1.release;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        assert_eq!(clr_rx.recv_timeout(Duration::from_secs(5)), Ok(true));
    });
    drop(ctx1);

    // Phase 2: stop() vs run() — new session must not lose its route cache after stop() finishes.
    let ctx2 = Box::new(Ctx {
        entered: (Mutex::new(false), Condvar::new()),
        release: (Mutex::new(false), Condvar::new()),
    });
    // The new session listens on a new port. Until the sender has switched the peer's slot
    // from the connection the stopped session closed to the new one, a best-effort message
    // queued for that peer is lost with the old connection, as on any connection that dies
    // under a send: written into the closed socket, or freed with the old connection's queue
    // when the sender gets to closing it. That takes the sender up to about 100 ms, whether
    // it notices the closed socket itself or learns the new address from the listener's
    // `client_connected`. So the message is sent again until the new session gets it; a copy
    // that arrives late finds the gate open.
    assert!(recv.run(gate_cb, UData((&*ctx2 as *const Ctx) as *mut libc::c_void)));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut delivered = false;
    while !delivered && std::time::Instant::now() < deadline {
        assert!(send.refresh_address_topic(&topic_r));
        assert!(send.send_to(&topic_r, b"p2", false));
        let (lock, cv) = &ctx2.entered;
        let mut g = lock.lock().unwrap();
        while !*g && std::time::Instant::now() < deadline {
            let (ng, res) = cv.wait_timeout(g, Duration::from_millis(300)).unwrap();
            g = ng;
            if res.timed_out() {
                break;
            }
        }
        delivered = *g;
    }
    assert!(
        delivered,
        "the new session got no copy of the best-effort message in 5 s"
    );
    let (run_tx, run_rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(|| {
            assert!(recv.stop());
        });
        std::thread::sleep(Duration::from_millis(40));
        s.spawn(|| {
            let ok = recv.run(recv_ping_flag, UData::null());
            let refreshed = recv.refresh_address_topic(&topic_s);
            let _ = run_tx.send((ok, refreshed));
        });
        assert!(
            run_rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "run() must wait until stop() finishes"
        );
        {
            let (lock, cv) = &ctx2.release;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        assert_eq!(
            run_rx.recv_timeout(Duration::from_secs(5)),
            Ok((true, true))
        );
    });
    assert!(recv.is_running());
    assert!(
        !recv.lock_state().address_topic.is_empty(),
        "new session route cache must not be wiped by finishing stop()"
    );

    assert!(recv.stop());
    assert!(send.stop());
    drop(send);
    drop(recv);
    drop(ctx2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The sender's loop keeps its idle data connections alive. A peer that holds its connection
/// and says nothing gets a ping once the interval of silence has passed, then one after every
/// next interval. Nothing else makes the loop look at this connection (it carries no message
/// that waits for an ack): without the ping step in the loop the peer would see no ping.
#[cfg(feature = "sqlite")]
#[test]
fn sender_pings_an_idle_data_connection_from_its_loop() {
    use std::io::{Read, Write};
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_ping_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let addr_s = format!(
        "127.0.0.1:{}",
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    );
    // The peer: a hello-ack with `t_ping` on every connection, then only reading. Each ping
    // is recorded with the time the connection it came on was accepted.
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer.local_addr().unwrap().to_string();
    peer.set_nonblocking(true).unwrap();
    let pings = Arc::new(Mutex::new(
        Vec::<(std::time::Instant, std::time::Instant)>::new(),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let peer_thread = {
        let (stop, pings, peer_addr) = (stop.clone(), pings.clone(), peer_addr.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let Ok((mut tcp, _)) = peer.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                // Blocking with a limit: a sender that went away is not waited for.
                tcp.set_read_timeout(Some(Duration::from_millis(500)))
                    .unwrap();
                let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                if tcp.read_exact(&mut hello).is_err() {
                    continue;
                }
                let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                assert!(ack.push_topic(70, "t_ping"));
                let mut wire = Vec::new();
                ack.encode(&mut wire);
                if tcp.write_all(&wire).is_err() {
                    continue;
                }
                let connected_at = std::time::Instant::now();
                let _ = tcp.set_nonblocking(true);
                let mut buf = Vec::new();
                loop {
                    if buf.len() >= 4 {
                        let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
                        if buf.len() >= 4 + len {
                            let is_ping = buf[..4 + len] == *crate::hello::ping_frame();
                            buf.drain(..4 + len);
                            if is_ping {
                                pings
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push((connected_at, std::time::Instant::now()));
                            }
                            continue;
                        }
                    }
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let mut chunk = [0u8; 4096];
                    match tcp.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(len) => buf.extend_from_slice(&chunk[..len]),
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            }
        })
    };
    let sender = Client::new_sqlite(
        "unique_ping_s",
        "topic_ping_s",
        &addr_s,
        db_s.to_str().unwrap(),
    )
    .expect("sender");
    assert!(sender.add_peer_addr(&peer_addr));
    assert!(sender.run(recv_noop, UData::null()));
    // One best-effort message opens the data connection; nothing on it waits for an ack.
    let taken = (0..200).any(|_| {
        if sender.send_to("t_ping", b"alo", false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
        false
    });
    assert!(taken, "the peer takes the route");

    fn wait_for(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + limit;
        while !done() {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }
    let interval = Duration::from_millis(crate::settings::SENDER_PING_INTERVAL_MS);
    let first_by = interval + Duration::from_secs(2);
    assert!(
        wait_for(first_by, || {
            !pings.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
        }),
        "no ping in {:?} after the message: an idle connection is not pinged",
        first_by
    );
    let (connected_at, first) = pings.lock().unwrap_or_else(|e| e.into_inner())[0];
    assert!(
        first - connected_at >= interval,
        "the ping came {:?} after the connection opened: before the interval of silence",
        first - connected_at
    );
    assert!(
        wait_for(Duration::from_secs(2), || {
            pings.lock().unwrap_or_else(|e| e.into_inner()).len() >= 2
        }),
        "one ping, then none: the ping is not repeated on a connection that stays idle"
    );
    let (_, second) = pings.lock().unwrap_or_else(|e| e.into_inner())[1];
    let gap = second - first;
    assert!(
        gap >= interval && gap < 2 * interval,
        "the pings are {:?} apart: about one interval each",
        gap
    );

    drop(sender);
    stop.store(true, Ordering::SeqCst);
    peer_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn last_error_is_thread_isolated_and_ffi_cstr_ptrs_survive_peer_thread_mutation() {
    use std::ffi::CString;

    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_tls_err_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();

    let c_name = CString::new(format!("tlserr_{pid}")).unwrap();
    let c_topic = CString::new(format!("tlserr_t_{pid}_{nanos}")).unwrap();
    let c_host = CString::new("127.0.0.1:0").unwrap();
    let c_db = CString::new(db).unwrap();
    let c_adv = CString::new("127.0.0.1:23456").unwrap();
    let c_other = CString::new("other").unwrap();

    let client_ptr = unsafe {
        crate::lnr_new_client_sqlite(
            c_name.as_ptr(),
            c_topic.as_ptr(),
            c_host.as_ptr(),
            c_db.as_ptr(),
        )
    };
    assert!(!client_ptr.is_null());
    let client_addr = client_ptr as usize;

    assert!(unsafe { crate::lnr_set_advertise_addr(client_ptr, c_adv.as_ptr()) });
    assert!(!unsafe { crate::lnr_send_to(client_ptr, c_other.as_ptr(), b"hi".as_ptr(), 2, false) });
    assert_eq!(
        unsafe { crate::lnr_last_error_code(client_ptr) },
        ErrorCode::NotRunning.as_i32()
    );

    let p_err = unsafe { crate::lnr_last_error_message(client_ptr) };
    let p_adv = unsafe { crate::lnr_advertise_addr(client_ptr) };
    assert!(!p_err.is_null());
    assert!(!p_adv.is_null());
    let err_msg_a = unsafe { CStr::from_ptr(p_err).to_str().unwrap().to_string() };
    assert!(!err_msg_a.is_empty());

    std::thread::scope(|s| {
        s.spawn(|| {
            let ptr = client_addr as *mut Client;
            // Mutate advertise_addr and reset client-wide last_error to Ok on another thread.
            assert!(unsafe { crate::lnr_set_advertise_addr(ptr, std::ptr::null()) });
            assert_eq!(
                unsafe { crate::lnr_last_error_code(ptr) },
                ErrorCode::Ok.as_i32()
            );
            let p_b = unsafe { crate::lnr_last_error_message(ptr) };
            assert!(!p_b.is_null());
            assert_eq!(unsafe { CStr::from_ptr(p_b).to_str().unwrap() }, "");
        });
    });

    // Thread A's last_error and TLS C-string pointers must remain intact.
    assert_eq!(
        unsafe { crate::lnr_last_error_code(client_ptr) },
        ErrorCode::NotRunning.as_i32()
    );
    let s_err = unsafe { CStr::from_ptr(p_err).to_str().unwrap() };
    let s_adv = unsafe { CStr::from_ptr(p_adv).to_str().unwrap() };
    assert_eq!(s_err, err_msg_a);
    assert_eq!(s_adv, "127.0.0.1:23456");

    assert!(unsafe { crate::lnr_delete_client(client_ptr) });
    // TLS pointers remain valid even after client deletion on the same thread.
    assert_eq!(
        unsafe { CStr::from_ptr(p_err).to_str().unwrap() },
        err_msg_a
    );
    assert_eq!(
        unsafe { CStr::from_ptr(p_adv).to_str().unwrap() },
        "127.0.0.1:23456"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn worker_cb_during_external_stop_rejects_run_clear_and_set_advertise() {
    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_worker_stop_guards_{}_{}",
        std::process::id(),
        NEXT_CLIENT_ID.load(Ordering::Relaxed)
    ));
    let _ = std::fs::create_dir_all(&dir);
    let db_path = dir.join("store.sqlite");
    let db_str = db_path.to_str().unwrap().to_string();

    let srv =
        Arc::new(Client::new_sqlite("srv_guards", "t_guard", "127.0.0.1:0", &db_str).unwrap());
    let cli = Client::new_sqlite("cli_guards", "t_cli", "127.0.0.1:0", &db_str).unwrap();

    struct GuardCtx {
        srv: Arc<Client>,
        entered: (Mutex<bool>, Condvar),
        allow_proceed: (Mutex<bool>, Condvar),
        run_res: Mutex<Option<(bool, ErrorCode)>>,
        clear_msg_res: Mutex<Option<(bool, ErrorCode)>>,
        clear_addr_res: Mutex<Option<(bool, ErrorCode)>>,
        set_adv_res: Mutex<Option<(bool, ErrorCode)>>,
    }

    let ctx = Arc::new(GuardCtx {
        srv: Arc::clone(&srv),
        entered: (Mutex::new(false), Condvar::new()),
        allow_proceed: (Mutex::new(false), Condvar::new()),
        run_res: Mutex::new(None),
        clear_msg_res: Mutex::new(None),
        clear_addr_res: Mutex::new(None),
        set_adv_res: Mutex::new(None),
    });

    extern "C" fn noop_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    extern "C" fn guard_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _dsize: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const GuardCtx) };
        {
            let (m, cv) = &ctx.entered;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
        {
            let (m, cv) = &ctx.allow_proceed;
            let mut g = m.lock().unwrap();
            while !*g {
                g = cv.wait(g).unwrap();
            }
        }
        let r_run = ctx.srv.run(noop_cb, UData::null());
        *ctx.run_res.lock().unwrap() = Some((r_run, ctx.srv.last_error()));

        let r_cm = ctx.srv.clear_stored_messages();
        *ctx.clear_msg_res.lock().unwrap() = Some((r_cm, ctx.srv.last_error()));

        let r_ca = ctx.srv.clear_addresses_of_topic();
        *ctx.clear_addr_res.lock().unwrap() = Some((r_ca, ctx.srv.last_error()));

        let r_adv = ctx.srv.set_advertise_addr(Some("127.0.0.1:29999"));
        *ctx.set_adv_res.lock().unwrap() = Some((r_adv, ctx.srv.last_error()));
    }

    assert!(srv.run(guard_cb, UData(Arc::as_ptr(&ctx) as *mut libc::c_void)));
    assert!(cli.run(noop_cb, UData::null()));
    assert!(cli.send_to("t_guard", b"ping", false));

    {
        let (m, cv) = &ctx.entered;
        let mut g = m.lock().unwrap();
        while !*g {
            let (ng, res) = cv.wait_timeout(g, Duration::from_secs(5)).unwrap();
            assert!(!res.timed_out(), "guard_cb was not invoked");
            g = ng;
        }
    }

    let srv_for_stop = Arc::clone(&srv);
    let stop_handle = std::thread::spawn(move || {
        srv_for_stop.stop();
    });

    // Wait until the external stop() has set state.stopping = true.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if srv.lock_state().stopping {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "external stop did not enter stopping state"
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    {
        let (m, cv) = &ctx.allow_proceed;
        *m.lock().unwrap() = true;
        cv.notify_all();
    }

    stop_handle.join().unwrap();
    cli.stop();

    assert_eq!(
        *ctx.run_res.lock().unwrap(),
        Some((false, ErrorCode::AlreadyRunning))
    );
    assert_eq!(
        *ctx.clear_msg_res.lock().unwrap(),
        Some((false, ErrorCode::ClearWhileRunning))
    );
    assert_eq!(
        *ctx.clear_addr_res.lock().unwrap(),
        Some((false, ErrorCode::ClearWhileRunning))
    );
    assert_eq!(
        *ctx.set_adv_res.lock().unwrap(),
        Some((false, ErrorCode::AlreadyRunning))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn subscribe_before_run_publishes_bound_and_advertised_addrs_and_survives_restart() {
    let _guard = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_sub_before_run_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db_str = db_path.to_str().unwrap();

    let received = Arc::new(Mutex::new(Vec::<(String, Vec<u8>)>::new()));

    extern "C" fn noop_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _len: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    extern "C" fn collect_cb(
        to: *const i8,
        _from: *const i8,
        data: *const u8,
        len: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            let to_s = std::ffi::CStr::from_ptr(to).to_string_lossy().into_owned();
            let bytes = std::slice::from_raw_parts(data, len).to_vec();
            let rec = &*(udata as *const Mutex<Vec<(String, Vec<u8>)>>);
            rec.lock().unwrap().push((to_s, bytes));
        }
    }

    // Case A: 127.0.0.1:0 — subscribe before run must not publish :0, then publish bound addr on run.
    let lis = Client::new_sqlite("lis_1_1", "lis_1_1_t", "127.0.0.1:0", db_str).unwrap();
    assert!(lis.subscribe("pre_t"));
    assert!(
        lis.list_addresses("pre_t").unwrap_or_default().is_empty(),
        "subscribe before run on :0 must not publish placeholder addr"
    );
    assert!(lis.run(
        collect_cb,
        UData(Arc::as_ptr(&received) as *mut libc::c_void)
    ));
    let bound = lis.bound_listen_addr().unwrap();
    assert!(
        !bound.ends_with(":0"),
        "bound addr must have real port: {bound}"
    );
    let addrs_a = lis.list_addresses("pre_t").unwrap();
    assert!(
        addrs_a.iter().any(|(a, n)| a == &bound && n == "lis_1_1"),
        "expected bound addr {bound} in pre_t: {addrs_a:?}"
    );
    assert!(
        !addrs_a.iter().any(|(a, _)| a.ends_with(":0")),
        "placeholder :0 leaked into pre_t: {addrs_a:?}"
    );

    let snd = Client::new_sqlite("snd_1_1", "snd_1_1_t", "127.0.0.1:0", db_str).unwrap();
    assert!(snd.run(noop_cb, UData::null()));
    assert!(snd.send_to("pre_t", b"hello_pre", false));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !received
        .lock()
        .unwrap()
        .iter()
        .any(|(t, b)| t == "pre_t" && b == b"hello_pre")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "pre_t message not delivered"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Case B: 0.0.0.0:0 + set_advertise_addr + subscribe before run.
    let lis_adv = Client::new_sqlite("lis_adv", "lis_adv_t", "0.0.0.0:0", db_str).unwrap();
    assert!(lis_adv.set_advertise_addr(Some("127.0.0.1:45678")));
    assert!(lis_adv.subscribe("adv_t"));
    assert!(lis_adv.run(noop_cb, UData::null()));
    let addrs_b = lis_adv.list_addresses("adv_t").unwrap();
    assert!(
        addrs_b
            .iter()
            .any(|(a, n)| a == "127.0.0.1:45678" && n == "lis_adv"),
        "expected advertised addr in adv_t: {addrs_b:?}"
    );
    assert!(
        !addrs_b.iter().any(|(a, _)| a.starts_with("0.0.0.0:")),
        "wildcard addr leaked into adv_t: {addrs_b:?}"
    );

    // Case C: run -> stop -> subscribe -> run on :0.
    lis.stop();
    assert!(lis.subscribe("post_stop_t"));
    assert!(lis.run(
        collect_cb,
        UData(Arc::as_ptr(&received) as *mut libc::c_void)
    ));
    let new_bound = lis.bound_listen_addr().unwrap();
    assert!(!new_bound.ends_with(":0"));
    let addrs_c = lis.list_addresses("post_stop_t").unwrap();
    assert!(
        addrs_c
            .iter()
            .any(|(a, n)| a == &new_bound && n == "lis_1_1"),
        "expected new bound addr {new_bound} in post_stop_t: {addrs_c:?}"
    );
    assert!(snd.send_to("post_stop_t", b"hello_post_stop", false));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !received
        .lock()
        .unwrap()
        .iter()
        .any(|(t, b)| t == "post_stop_t" && b == b"hello_post_stop")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "post_stop_t message not delivered"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    snd.stop();
    lis.stop();
    lis_adv.stop();
    drop(snd);
    drop(lis);
    drop(lis_adv);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn topic_route_takes_turns_over_its_addresses() {
    let mut route = TopicRoute::new(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
    let turns: Vec<String> = (0..4)
        .map(|_| {
            let i = route.take_turn();
            route.addrs[i].clone()
        })
        .collect();
    assert_eq!(turns, ["a", "b", "c", "a"]);

    // A listener left the list: the index of the next turn wraps over the shorter list.
    route.retain_addrs(|addr| addr != "b");
    let i = route.take_turn();
    assert_eq!(route.addrs[i], "c");
    let i = route.take_turn();
    assert_eq!(route.addrs[i], "a");

    route.addrs.truncate(1);
    let i = route.take_turn();
    assert_eq!(route.addrs[i], "a");
    let i = route.take_turn();
    assert_eq!(route.addrs[i], "a");
}

#[test]
fn topic_route_cache_follows_gens_and_retain_addrs() {
    let mut route = TopicRoute::new(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
    assert!(route.cached_routes.is_empty());
    assert!(!route.routes_valid);
    assert!(!route.all_listed);
    assert!(route.cached_route_at(0, 1, 2).is_none());

    route.cached_routes = vec![
        crate::sender::PreparedRoute::new(10, 7, true),
        crate::sender::PreparedRoute::new(20, 7, false),
        crate::sender::PreparedRoute::new(30, 7, true),
    ];
    route.finish_routes_fill(true, 1, 2);
    assert!(route.has_valid_routes(1, 2));
    assert!(!route.all_listed);

    // Same generations: cache hit for every slot.
    let hit1 = route.cached_route_at(1, 1, 2).expect("cache hit");
    assert_eq!(
        (hit1.ix(), hit1.listener_topic_key(), hit1.listed),
        (20, 7, false)
    );

    // retain_addrs drops index 0 ("a"): b->0, c->1, keeping cached routes aligned.
    assert!(route.retain_addrs(|addr| addr != "a"));
    assert_eq!(route.addrs, ["b", "c"]);
    assert!(!route.all_listed);
    let hit_b = route.cached_route_at(0, 1, 2).expect("b aligned");
    let hit_c = route.cached_route_at(1, 1, 2).expect("c aligned");
    assert_eq!((hit_b.ix(), hit_b.listed), (20, false));
    assert_eq!((hit_c.ix(), hit_c.listed), (30, true));

    // Dropping the unlisted entry recomputes `all_listed` to true.
    assert!(route.retain_addrs(|addr| addr != "b"));
    assert_eq!(route.addrs, ["c"]);
    assert!(route.all_listed);
    assert_eq!(route.cached_route_at(0, 1, 2).unwrap().ix(), 30);

    // listed_gen or route_gen bump invalidates the cached routes.
    assert!(!route.has_valid_routes(1, 3));
    assert!(route.cached_route_at(0, 1, 3).is_none());
    assert!(!route.has_valid_routes(2, 2));
    assert!(route.cached_route_at(0, 2, 2).is_none());

    // Failed fill leaves `routes_valid` and `all_listed` false; retain_addrs still works.
    route.addrs.push("d".to_string());
    route.finish_routes_fill(false, 2, 3);
    assert!(!route.routes_valid);
    assert!(!route.all_listed);
    assert!(route.retain_addrs(|addr| addr != "d"));
    assert!(!route.routes_valid);
    assert!(!route.all_listed);
}

#[cfg(feature = "sqlite")]
#[test]
fn empty_topic_returns_invalid_arg() {
    let dir = std::env::temp_dir().join(format!(
        "liner_empty_topic_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db_str = db_path.to_str().unwrap();

    let c = Client::new_sqlite("empty_t_c", "main_t", "127.0.0.1:0", db_str).unwrap();
    assert!(!c.subscribe(""));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(!c.unsubscribe(""));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(!c.send_to("", b"x", false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);
    assert!(!c.send_all("", b"x", false));
    assert_eq!(c.last_error(), ErrorCode::InvalidArg);

    drop(c);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn at_least_once_delivers_after_listener_restarts_on_new_port_without_new_sends() {
    let _guard = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_rebind_2_2_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db_str = db_path.to_str().unwrap();

    let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

    extern "C" fn noop_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _len: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    extern "C" fn collect_cb(
        _to: *const i8,
        _from: *const i8,
        data: *const u8,
        len: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            let bytes = std::slice::from_raw_parts(data, len).to_vec();
            let rec = &*(udata as *const Mutex<Vec<Vec<u8>>>);
            rec.lock().unwrap().push(bytes);
        }
    }

    let lis = Client::new_sqlite("lis_2_2", "topic_2_2", "127.0.0.1:0", db_str).unwrap();
    let snd = Client::new_sqlite("snd_2_2", "snd_2_2_t", "127.0.0.1:0", db_str).unwrap();
    assert!(lis.run(
        collect_cb,
        UData(Arc::as_ptr(&received) as *mut libc::c_void)
    ));
    assert!(snd.run(noop_cb, UData::null()));

    let old_addr = lis.bound_listen_addr().unwrap();
    assert!(snd.send_to("topic_2_2", b"warmup", true));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !received.lock().unwrap().iter().any(|b| b == b"warmup") {
        assert!(std::time::Instant::now() < deadline, "warmup not delivered");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Stop listener, hold old_addr briefly so restart gets a different port.
    lis.stop();
    let port_holder = std::net::TcpListener::bind(&old_addr).ok();

    assert!(snd.send_to("topic_2_2", b"offline_1", true));
    assert!(snd.send_to("topic_2_2", b"offline_2", true));

    // Restart listener on a new ephemeral port without any further send_to calls.
    assert!(lis.run(
        collect_cb,
        UData(Arc::as_ptr(&received) as *mut libc::c_void)
    ));
    let new_addr = lis.bound_listen_addr().unwrap();
    drop(port_holder);
    assert_ne!(new_addr, old_addr, "listener must bind a new port");

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let guard = received.lock().unwrap();
        let got1 = guard.iter().any(|b| b == b"offline_1");
        let got2 = guard.iter().any(|b| b == b"offline_2");
        if got1 && got2 {
            break;
        }
        drop(guard);
        assert!(
            std::time::Instant::now() < deadline,
                "offline messages not delivered after port change (old={old_addr}, new={new_addr}, got={:?})",
            received.lock().unwrap()
        );
        std::thread::sleep(Duration::from_millis(30));
    }

    let addrs = snd.list_addresses("topic_2_2").unwrap();
    assert!(
        addrs.iter().any(|(a, _)| a == &new_addr),
        "expected new_addr {new_addr} in topic_2_2: {addrs:?}"
    );
    assert!(
        !addrs.iter().any(|(a, _)| a == &old_addr),
        "stale old_addr {old_addr} remained in topic_2_2: {addrs:?}"
    );

    snd.stop();
    lis.stop();
    drop(snd);
    drop(lis);

    let con = rusqlite::Connection::open(&db_path).unwrap();
    let mut stmt = con
        .prepare("SELECT addr FROM sender_listener WHERE listener_topic = 'topic_2_2'")
        .unwrap();
    let rows: Vec<String> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert!(
        rows.contains(&new_addr),
        "sender_listener missing new_addr {new_addr}: {rows:?}"
    );
    assert!(
        !rows.contains(&old_addr),
        "sender_listener still has old_addr {old_addr}: {rows:?}"
    );
    drop(stmt);
    drop(con);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn incompressible_payload_boundary_and_oversize_keeps_connection_alive() {
    let _guard = client_run_test_lock();

    struct SettingsRestore {
        prev_max: usize,
        prev_thr: usize,
    }
    impl Drop for SettingsRestore {
        fn drop(&mut self) {
            let _ = crate::settings::set_max_message_size(self.prev_max);
            let _ = crate::settings::set_compress_threshold(self.prev_thr);
        }
    }
    let _restore = SettingsRestore {
        prev_max: crate::settings::max_message_size(),
        prev_thr: crate::settings::compress_threshold(),
    };
    assert!(crate::settings::set_max_message_size(65536));
    assert!(crate::settings::set_compress_threshold(512));

    let dir = std::env::temp_dir().join(format!(
        "liner_payload_limit_2_3_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("shared.sqlite");
    let db_str = db_path.to_str().unwrap();

    let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));

    extern "C" fn noop_cb(
        _to: *const i8,
        _from: *const i8,
        _data: *const u8,
        _len: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    extern "C" fn collect_cb(
        _to: *const i8,
        _from: *const i8,
        data: *const u8,
        len: usize,
        udata: *mut libc::c_void,
    ) {
        unsafe {
            let bytes = std::slice::from_raw_parts(data, len).to_vec();
            let rec = &*(udata as *const Mutex<Vec<Vec<u8>>>);
            rec.lock().unwrap().push(bytes);
        }
    }

    let lis = Client::new_sqlite("lis_2_3", "topic_2_3", "127.0.0.1:0", db_str).unwrap();
    let snd = Client::new_sqlite("snd_2_3", "snd_2_3_t", "127.0.0.1:0", db_str).unwrap();
    assert!(lis.run(
        collect_cb,
        UData(Arc::as_ptr(&received) as *mut libc::c_void)
    ));
    assert!(snd.run(noop_cb, UData::null()));

    // Deterministic incompressible bytes via xorshift64.
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut gen_bytes = |n: usize| -> Vec<u8> {
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            out.push((state & 0xff) as u8);
        }
        out
    };
    let exact_max = gen_bytes(65515);
    let too_big = gen_bytes(65516);

    assert!(snd.send_to("topic_2_3", &exact_max, true));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !received.lock().unwrap().iter().any(|b| b == &exact_max) {
        assert!(
            std::time::Instant::now() < deadline,
            "65515-byte incompressible message was not delivered"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    assert!(!snd.send_to("topic_2_3", &too_big, true));
    assert_eq!(snd.last_error(), ErrorCode::InvalidArg);

    assert!(snd.send_to("topic_2_3", b"after_oversize", true));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !received
        .lock()
        .unwrap()
        .iter()
        .any(|b| b == b"after_oversize")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "connection did not stay alive after oversize rejection"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    snd.stop();
    lis.stop();
    drop(snd);
    drop(lis);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Clears the inject flag on drop.
#[cfg(test)]
pub struct ForceInternalSubscribeErrorGuard;

#[cfg(test)]
impl Drop for ForceInternalSubscribeErrorGuard {
    fn drop(&mut self) {
        FORCE_INTERNAL_SUBSCRIBE_ERR.with(|flag| flag.set(false));
    }
}

/// Test-only: force internal-channel `subscribe_inner` to fail until the guard is dropped.
#[cfg(test)]
pub fn test_force_internal_subscribe_error() -> ForceInternalSubscribeErrorGuard {
    FORCE_INTERNAL_SUBSCRIBE_ERR.with(|flag| flag.set(true));
    ForceInternalSubscribeErrorGuard
}
#[cfg(feature = "sqlite")]
#[test]
/// A status of another client is delivered nested in the `status_cb` of this one: a getter
/// of that client taken here ends its status deferral. The nested callback must not report
/// this one as ended: a self-emit after it is still suppressed (it goes to the log, no second
/// callback starts), and `in_user_callback` stays set.
fn status_cb_of_another_client_nested_in_this_one_does_not_end_it() {
    use std::sync::atomic::AtomicUsize;

    struct Ctx {
        a: *const Client,
        b: *const Client,
        in_a: AtomicBool,
        a_calls: AtomicUsize,
        a_calls_after_first_self: AtomicUsize,
        b_calls: AtomicUsize,
        b_nested_in_a: AtomicBool,
        in_cb_before_b: AtomicBool,
        in_cb_after_b: AtomicBool,
    }
    unsafe impl Sync for Ctx {}

    extern "C" fn on_status_a(
        _kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        let prev = ctx.a_calls.fetch_add(1, Ordering::SeqCst);
        if prev > 0 {
            return;
        }
        ctx.in_a.store(true, Ordering::SeqCst);
        ctx.in_cb_before_b
            .store(crate::status::in_user_callback(), Ordering::SeqCst);
        // Control: reentrant self-emit while IN_STATUS_CB == true must be suppressed.
        unsafe {
            (*ctx.a)
                .inner
                .status_emitter
                .emit(1, "t_a", "", "self_before_b")
        };
        ctx.a_calls_after_first_self
            .store(ctx.a_calls.load(Ordering::SeqCst), Ordering::SeqCst);
        // Normal public getter on another client B takes lock_state() -> Defer::drop drains B's pending.
        let _ = unsafe { (*ctx.b).bound_listen_addr() };
        ctx.in_cb_after_b
            .store(crate::status::in_user_callback(), Ordering::SeqCst);
        // A self-emit after the nested callback of B: still suppressed.
        unsafe {
            (*ctx.a)
                .inner
                .status_emitter
                .emit(1, "t_a", "", "self_after_b")
        };
        ctx.in_a.store(false, Ordering::SeqCst);
    }

    extern "C" fn on_status_b(
        _kind: i32,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        ctx.b_calls.fetch_add(1, Ordering::SeqCst);
        if ctx.in_a.load(Ordering::SeqCst) {
            ctx.b_nested_in_a.store(true, Ordering::SeqCst);
        }
    }

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_nested_status_{pid}_{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shared.sqlite");
    let db = db.to_str().unwrap();

    let client_a = Client::new_sqlite(&format!("p2_a_{pid}_{nanos}"), "p2_a", "127.0.0.1:0", db)
        .expect("client_a");
    let client_b = Client::new_sqlite(&format!("p2_b_{pid}_{nanos}"), "p2_b", "127.0.0.1:0", db)
        .expect("client_b");

    let ctx = Box::new(Ctx {
        a: std::ptr::from_ref(&client_a),
        b: std::ptr::from_ref(&client_b),
        in_a: AtomicBool::new(false),
        a_calls: AtomicUsize::new(0),
        a_calls_after_first_self: AtomicUsize::new(0),
        b_calls: AtomicUsize::new(0),
        b_nested_in_a: AtomicBool::new(false),
        in_cb_before_b: AtomicBool::new(false),
        in_cb_after_b: AtomicBool::new(false),
    });
    assert!(client_a.set_status_cb(
        Some(on_status_a),
        UData((&*ctx as *const Ctx) as *mut libc::c_void)
    ));
    assert!(client_b.set_status_cb(
        Some(on_status_b),
        UData((&*ctx as *const Ctx) as *mut libc::c_void)
    ));

    let emitter_b = client_b.inner.status_emitter.clone();
    let (queued_tx, queued_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let t2 = std::thread::spawn(move || {
        let _defer_b = emitter_b.defer();
        emitter_b.emit(1, "t_b", "", "queued_on_b");
        queued_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    queued_rx.recv().unwrap();

    client_a.inner.status_emitter.emit(1, "t_a", "", "outer_a");
    release_tx.send(()).unwrap();
    t2.join().unwrap();

    assert!(
        ctx.in_cb_before_b.load(Ordering::SeqCst),
        "the callback of A runs in a user callback"
    );
    assert_eq!(
        ctx.a_calls_after_first_self.load(Ordering::SeqCst),
        1,
        "a self-emit is suppressed"
    );
    assert!(
        ctx.b_nested_in_a.load(Ordering::SeqCst),
        "the status_cb of B runs nested in the one of A"
    );
    assert!(
        ctx.in_cb_after_b.load(Ordering::SeqCst),
        "the nested callback of B must not report the callback of A as ended"
    );
    assert_eq!(
        ctx.a_calls.load(Ordering::SeqCst),
        1,
        "a self-emit after the nested callback must stay suppressed: no second callback of A"
    );

    drop(ctx);
    drop(client_b);
    drop(client_a);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn set_status_cb_refused_after_run_and_stop_without_prior_install() {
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

    let _run_lock = client_run_test_lock();
    let pid = std::process::id();
    let client = Client::new_sqlite(
        &format!("st_has_run_{pid}"),
        &format!("st_has_run_{pid}"),
        "127.0.0.1:0",
        ":memory:",
    )
    .expect("client");
    assert!(client.run(noop_recv, UData::null()));
    assert!(client.stop());
    assert!(
        !client.set_status_cb(Some(noop_status), UData::null()),
        "set_status_cb must be refused after the first run even once stopped"
    );
    assert_eq!(client.last_error(), crate::error::ErrorCode::InvalidArg);
}

#[cfg(feature = "sqlite")]
#[test]
fn sender_resumes_promptly_after_would_block_backpressure() {
    use std::io::{Read, Write};
    use std::sync::mpsc;

    const ROUNDS: usize = 8;
    const FRAMES_PER_ROUND: usize = 48; // 48 * 512 KiB = 24 MiB > loopback TCP buffers
    const PAYLOAD_LEN: usize = 512 * 1024;
    const PAUSE_BEFORE_DRAIN: Duration = Duration::from_millis(20);
    const MAX_TOTAL_GAP: Duration = Duration::from_millis(250);

    struct RoundDone {
        total_gap: Duration,
        stalls: usize,
    }

    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_bp_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let addr_s = format!(
        "127.0.0.1:{}",
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    );
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer.local_addr().unwrap().to_string();
    peer.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (ready_tx, ready_rx) = mpsc::channel::<()>();
    let (cmd_tx, cmd_rx) = mpsc::channel::<usize>();
    let (done_tx, done_rx) = mpsc::channel::<RoundDone>();

    let peer_thread = {
        let (peer_addr, stop) = (peer_addr.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut tcp = loop {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let Ok((mut tcp, _)) = peer.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                if tcp.read_exact(&mut hello).is_err() {
                    continue;
                }
                let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                assert!(ack.push_topic(70, "t_bp"));
                let mut wire = Vec::new();
                ack.encode(&mut wire);
                if tcp.write_all(&wire).is_err() {
                    continue;
                }
                // `probe_peer` closes right after HelloAck; skip it and wait for the data stream.
                let mut hdr = [0u8; 4];
                if tcp.read_exact(&mut hdr).is_err() {
                    continue;
                }
                let warmup_len = u32::from_be_bytes(hdr) as usize;
                let mut warmup_body = vec![0u8; warmup_len];
                tcp.read_exact(&mut warmup_body).unwrap();
                tcp.set_nonblocking(true).unwrap();
                break tcp;
            };
            ready_tx.send(()).unwrap();

            let mut hdr = [0u8; 4];
            let mut scratch = vec![0u8; 256 * 1024];
            let mut hdr_pos = 0usize;
            let mut rem = 0usize;
            let mut cur_is_data = false;

            while let Ok(expected_frames) = cmd_rx.recv() {
                let mut got_frames = 0usize;
                let mut stalls = 0usize;
                let mut gap_start: Option<std::time::Instant> = None;
                let mut round_gap = Duration::ZERO;
                let deadline = std::time::Instant::now() + Duration::from_secs(10);

                while got_frames < expected_frames {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "timed out draining backpressured frames ({got_frames}/{expected_frames})"
                    );
                    match tcp.read(&mut scratch) {
                        Ok(0) => panic!("sender closed socket mid-drain"),
                        Ok(n) => {
                            if let Some(start) = gap_start.take() {
                                round_gap += start.elapsed();
                            }
                            let mut off = 0usize;
                            while off < n {
                                if rem == 0 {
                                    let need = 4 - hdr_pos;
                                    let take = need.min(n - off);
                                    hdr[hdr_pos..hdr_pos + take]
                                        .copy_from_slice(&scratch[off..off + take]);
                                    hdr_pos += take;
                                    off += take;
                                    if hdr_pos == 4 {
                                        let len = u32::from_be_bytes(hdr) as usize;
                                        hdr_pos = 0;
                                        rem = len;
                                        // Ping frames are tiny; data frames carry 512 KiB payloads.
                                        cur_is_data = len > 64;
                                    }
                                } else {
                                    let take = rem.min(n - off);
                                    rem -= take;
                                    off += take;
                                    if rem == 0 && cur_is_data {
                                        got_frames += 1;
                                    }
                                }
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            if gap_start.is_none() {
                                stalls += 1;
                                gap_start = Some(std::time::Instant::now());
                            }
                            std::thread::sleep(Duration::from_micros(200));
                        }
                        Err(err) => panic!("peer read failed: {err}"),
                    }
                }
                done_tx
                    .send(RoundDone {
                        total_gap: round_gap,
                        stalls,
                    })
                    .unwrap();
            }
        })
    };

    let sender = Client::new_sqlite("unique_bp_s", "topic_bp_s", &addr_s, db_s.to_str().unwrap())
        .expect("sender");
    assert!(sender.add_peer_addr(&peer_addr));
    assert!(sender.run(recv_noop, UData::null()));

    let warmup_sent = (0..200).any(|_| {
        if sender.send_to("t_bp", b"init", false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
        false
    });
    assert!(warmup_sent, "the peer takes the route");
    ready_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("warmup frame received");

    let payload = vec![0xABu8; PAYLOAD_LEN];
    let mut total_gap = Duration::ZERO;
    let mut total_stalls = 0usize;
    for _ in 0..ROUNDS {
        for _ in 0..FRAMES_PER_ROUND {
            assert!(sender.send_to("t_bp", &payload, false));
        }
        // Let the sender finish its current write turn and park in poll before draining.
        std::thread::sleep(PAUSE_BEFORE_DRAIN);
        cmd_tx.send(FRAMES_PER_ROUND).unwrap();
        let res = done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("round drained");
        total_stalls += res.stalls;
        total_gap += res.total_gap;
    }

    drop(cmd_tx);
    stop.store(true, Ordering::SeqCst);
    drop(sender);
    peer_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        total_gap < MAX_TOTAL_GAP,
        "sender waited {total_gap:?} across {total_stalls} read stalls in {ROUNDS} rounds (expected < {MAX_TOTAL_GAP:?}; WRITABLE interest missing?)"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn sender_closes_connection_when_pong_times_out() {
    use std::io::{Read, Write};

    let _run_lock = client_run_test_lock();
    let dir = std::env::temp_dir().join(format!(
        "liner_nopong_{}_{}",
        std::process::id(),
        std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_s = dir.join("s.sqlite");
    let addr_s = format!(
        "127.0.0.1:{}",
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    );
    let peer = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let peer_addr = peer.local_addr().unwrap().to_string();
    peer.set_nonblocking(true).unwrap();
    let data_closed = Arc::new(Mutex::new(None::<(usize, Duration)>));
    let stop = Arc::new(AtomicBool::new(false));
    let peer_thread = {
        let (data_closed, stop, peer_addr) = (data_closed.clone(), stop.clone(), peer_addr.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let Ok((mut tcp, _)) = peer.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                tcp.set_read_timeout(Some(Duration::from_millis(500)))
                    .unwrap();
                let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
                if tcp.read_exact(&mut hello).is_err() {
                    continue;
                }
                let mut ack = crate::hello::HelloAck::ok(7, "peer", &peer_addr).unwrap();
                assert!(ack.push_topic(70, "t_nopong"));
                let mut wire = Vec::new();
                ack.encode(&mut wire);
                if tcp.write_all(&wire).is_err() {
                    continue;
                }
                let _ = tcp.set_nonblocking(true);
                let accepted_at = std::time::Instant::now();
                let mut total_bytes = 0usize;
                let mut pings = 0usize;
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                // Never reply to pings: sender must close the data connection on pong timeout.
                while !stop.load(Ordering::SeqCst) {
                    if buf.len() >= 4 {
                        let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
                        if buf.len() >= 4 + len {
                            if buf[..4 + len] == *crate::hello::ping_frame() {
                                pings += 1;
                            }
                            buf.drain(..4 + len);
                            continue;
                        }
                    }
                    match tcp.read(&mut chunk) {
                        Ok(0) => {
                            // `probe_peer` closes with 0 bytes right after HelloAck.
                            if total_bytes > 0 {
                                let mut slot =
                                    data_closed.lock().unwrap_or_else(|e| e.into_inner());
                                if slot.is_none() {
                                    *slot = Some((pings, accepted_at.elapsed()));
                                }
                            }
                            break;
                        }
                        Ok(n) => {
                            total_bytes += n;
                            buf.extend_from_slice(&chunk[..n]);
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            }
        })
    };

    let sender = Client::new_sqlite(
        "unique_nopong_s",
        "topic_nopong_s",
        &addr_s,
        db_s.to_str().unwrap(),
    )
    .expect("sender");
    assert!(sender.add_peer_addr(&peer_addr));
    assert!(sender.run(recv_noop, UData::null()));

    let taken = (0..200).any(|_| {
        if sender.send_to("t_nopong", b"alo", false) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
        false
    });
    assert!(taken, "the peer takes the route");

    let limit = Duration::from_millis(
        crate::settings::SENDER_PING_INTERVAL_MS + crate::settings::SENDER_PONG_TIMEOUT_MS,
    ) + Duration::from_secs(3);
    let deadline = std::time::Instant::now() + limit;
    while data_closed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_none()
        && std::time::Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let closed = *data_closed.lock().unwrap_or_else(|e| e.into_inner());

    stop.store(true, Ordering::SeqCst);
    drop(sender);
    peer_thread.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);

    let (pings, closed_after) = closed.unwrap_or_else(|| {
        panic!("sender did not close the data connection within {limit:?} despite missing pongs")
    });
    assert!(
        pings >= 1,
        "data connection closed after {closed_after:?} before any ping was sent"
    );
    let min_timeout = Duration::from_millis(crate::settings::SENDER_PONG_TIMEOUT_MS);
    assert!(
        closed_after >= min_timeout,
        "data connection closed after {closed_after:?} (< {min_timeout:?} pong timeout)"
    );
}

#[test]
fn tls_last_error_non_ok_counter_tracks_entries_and_skips_clean_threads() {
    std::thread::spawn(|| {
        let non_ok = || TLS_LAST_ERROR_NON_OK.with(|c| c.get());
        let len_cap = || TLS_LAST_ERROR.with(|c| (c.borrow().len(), c.borrow().capacity()));

        assert_eq!(non_ok(), 0);
        set_ok(u64::MAX - 10);
        assert_eq!(tls_get_last_error_code(u64::MAX - 10), None);
        assert_eq!(tls_get_last_error_msg(u64::MAX - 10), None);
        tls_remove_last_error(u64::MAX - 10);
        tls_set_last_error(u64::MAX - 10, ErrorCode::Ok, "");
        assert_eq!(non_ok(), 0);
        assert_eq!(len_cap(), (0, 0));

        let id1 = u64::MAX - 1;
        let id2 = u64::MAX - 2;
        tls_set_last_error(id1, ErrorCode::Busy, "busy-1");
        assert_eq!(non_ok(), 1);
        assert_eq!(tls_get_last_error_code(id1), Some(ErrorCode::Busy));
        assert_eq!(tls_get_last_error_msg(id1).as_deref(), Some("busy-1"));

        set_ok(id2);
        assert_eq!(non_ok(), 1);
        assert_eq!(tls_get_last_error_code(id1), Some(ErrorCode::Busy));

        set_ok(id1);
        assert_eq!(non_ok(), 0);
        assert_eq!(tls_get_last_error_code(id1), None);

        tls_set_last_error(id1, ErrorCode::Internal, "e1");
        tls_set_last_error(id2, ErrorCode::InvalidArg, "e2");
        assert_eq!(non_ok(), 2);
        tls_remove_last_error(id1);
        assert_eq!(non_ok(), 1);
        assert_eq!(tls_get_last_error_code(id1), None);
        assert_eq!(tls_get_last_error_code(id2), Some(ErrorCode::InvalidArg));
        tls_remove_last_error(id2);
        assert_eq!(non_ok(), 0);

        for i in 0..TLS_LAST_ERROR_CAP {
            tls_set_last_error(u64::MAX - 100 - i as u64, ErrorCode::Internal, "dead");
        }
        assert_eq!(non_ok(), TLS_LAST_ERROR_CAP);
        assert_eq!(len_cap().0, TLS_LAST_ERROR_CAP);

        let newest = u64::MAX - 500;
        tls_set_last_error(newest, ErrorCode::Busy, "newest");
        assert_eq!(non_ok(), 1);
        assert_eq!(len_cap().0, 1);
        assert_eq!(tls_get_last_error_code(newest), Some(ErrorCode::Busy));
        assert_eq!(tls_get_last_error_msg(newest).as_deref(), Some("newest"));
    })
    .join()
    .unwrap();
}
