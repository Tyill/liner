use super::write::{shrink_idle, writable_streams, write_slot, WriteScratch};
use super::*;
use std::net::TcpListener;
use std::net::TcpStream as StdTcpStream;
use std::time::{Duration, Instant};

/// A test's socket as the sender thread holds it: non-blocking.
fn registered(tcp: StdTcpStream) -> TcpStream {
    tcp.set_nonblocking(true).unwrap();
    TcpStream::from_std(tcp)
}

/// A context for a step the test calls itself, on the queues the test made.
#[cfg(feature = "sqlite")]
fn test_ctx(
    db: Arc<Mutex<dyn Store>>,
    messages: Mutex<MessList>,
    mempools: Mutex<MempoolList>,
    status_emitter: StatusEmitter,
) -> WriteCtx {
    let mut ctx = WriteCtx::new(db, Vec::new(), status_emitter);
    ctx.messages = messages;
    ctx.mempools = mempools;
    ctx
}

/// A context for a step the test calls on no queues but one empty slot.
#[cfg(feature = "sqlite")]
fn idle_ctx(name: &str) -> WriteCtx {
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new(name, ":memory:").unwrap(),
    ));
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool]);
    test_ctx(db, messages, mempools, StatusEmitter::new())
}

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

/// The store errors of `save_mess_to_db` reach `status_cb` and the log callback after the
/// store lock is released: a getter of the client called from either callback (`pending_count`
/// and the like) takes the same lock.
#[cfg(feature = "sqlite")]
#[test]
fn save_mess_to_db_reports_store_errors_without_the_store_lock() {
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    static STORE_FREE: AtomicBool = AtomicBool::new(true);
    static STATUSES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static LOG_LINES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    fn note(lock: std::sync::TryLockResult<std::sync::MutexGuard<'_, dyn Store>>) {
        if lock.is_err() {
            STORE_FREE.store(false, Ordering::SeqCst);
        }
    }

    extern "C" fn lock_store_from_status_cb(
        _kind: i32,
        _topic: *const i8,
        _peer: *const i8,
        _message: *const i8,
        udata: *mut libc::c_void,
    ) {
        let db = unsafe { &*(udata as *const Arc<Mutex<dyn Store>>) };
        STATUSES.fetch_add(1, Ordering::SeqCst);
        note(db.try_lock());
    }

    thread_local! {
        // The log callback is global: lines of other tests come here from their threads. Only
        // the lines of this thread are about this store; they are written by `save_mess_to_db`.
        static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
            const { std::cell::Cell::new(None) };
    }

    extern "C" fn lock_store_from_log_cb(_msg: *const i8, udata: *mut libc::c_void) {
        if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
            return;
        }
        let db = unsafe { &*(udata as *const Arc<Mutex<dyn Store>>) };
        LOG_LINES.fetch_add(1, Ordering::SeqCst);
        note(db.try_lock());
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));

    let pid = std::process::id();
    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let db_path = std::env::temp_dir().join(format!("liner_save_mess_lock_{pid}_{nanos}.sqlite"));
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("save_mess_lock_test", db_path.to_str().unwrap())
            .unwrap(),
    ));
    // Declared after `db`, the `udata` of both callbacks: on unwind they are cleared first.
    let _restore = RestoreLogCb;
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));
    let emitter = StatusEmitter::new();
    let db_ptr = || crate::UData((&db as *const Arc<Mutex<dyn Store>>) as *mut libc::c_void);
    emitter.set_callback(Some(lock_store_from_status_cb), db_ptr());
    crate::log::set_log_cb(Some(lock_store_from_log_cb), db_ptr());
    let save = || {
        let mess = vec![Message::new(&mempool, 5, 7, 1, b"store me", true).unwrap()];
        super::write::save_mess_to_db(mess, &db, 0, 5, &mempools, &emitter);
    };

    // The stored ack cannot be read: reported, the save itself goes on.
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute("DROP TABLE conn_mess_number", [])
        .unwrap();
    save();
    assert_eq!(
        STATUSES.load(Ordering::SeqCst),
        1,
        "the unreadable ack is not reported"
    );
    assert!(
        LOG_LINES.load(Ordering::SeqCst) >= 1,
        "the unreadable ack is not logged"
    );
    assert!(
        STORE_FREE.load(Ordering::SeqCst),
        "a callback ran while the thread reporting the store error held the store lock"
    );

    // The save fails (the ack is still unreadable: two reports this time).
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute_batch("DROP TABLE conn_messages")
        .unwrap();
    save();
    assert_eq!(
        STATUSES.load(Ordering::SeqCst),
        3,
        "the failed save is not reported"
    );
    assert!(
        LOG_LINES.load(Ordering::SeqCst) >= 3,
        "the failed save is not logged"
    );
    assert!(
        STORE_FREE.load(Ordering::SeqCst),
        "a callback ran while the thread reporting the store error held the store lock"
    );

    let _ = std::fs::remove_file(&db_path);
}

fn free_slot_messages(messages: &Mutex<MessList>, mempools: &Mutex<MempoolList>) {
    let mut ml = messages.lock().unwrap();
    let mpl = mempools.lock().unwrap();
    for (slot, mp) in ml.iter_mut().zip(mpl.iter()) {
        for m in slot.drain(..) {
            m.free(mp);
        }
    }
}

fn free_write_stream(stream: &mut WriteStream, mp: &Arc<Mutex<Mempool>>) {
    for m in stream.unacked.drain(..) {
        m.free(mp);
    }
    for (_, msg) in stream.write_buf.frames.drain(..) {
        if let Some(m) = msg {
            m.free(mp);
        }
    }
}

/// A slot that lost its connection while it waited for room in the socket buffer keeps no
/// writability interest. With the stale flag the next connection of the slot is taken for
/// already registered for writing and creeps until something else wakes the poll
/// (`refact_todo.md`, R18).
#[test]
fn write_interest_of_slot_without_socket_is_cleared() {
    let mut stream = WriteStream::new();
    stream.stream = None;
    stream.is_active = false;
    let mut streams = vec![stream];

    let mut poll = mio::Poll::new().unwrap();
    let mut io = super::write::Io {
        poll: &mut poll,
        write_interest: vec![true],
    };
    super::write::sync_write_interest(&mut io, &mut streams);

    assert!(!io.write_interest[0]);
}

/// A connect that replaces a live connection armed for writing leaves the new connection armed
/// too. The new socket is registered for reading only, so the flag of the replaced connection
/// has to go with it: a connection that gets a frame in the same turn is taken by the sync at
/// the end of it for already registered, and the frame waiting in it stays until something
/// else changes the slot (`refact_todo.md`, R18).
#[cfg(feature = "sqlite")]
#[test]
fn replaced_live_connection_is_armed_for_writing_again() {
    use std::io::{Read, Write};
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = peer.local_addr().unwrap().to_string();
    let (hold_tx, hold_rx) = std::sync::mpsc::channel::<()>();
    let answer = std::thread::spawn(move || {
        let (mut tcp, _) = peer.accept().unwrap();
        let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
        tcp.read_exact(&mut hello).unwrap();
        let ack = crate::hello::HelloAck::ok(55, "peer", "127.0.0.1:1").unwrap();
        let mut wire = Vec::new();
        ack.encode(&mut wire);
        tcp.write_all(&wire).unwrap();
        // Keeps the connection open until the test is through with it.
        let _ = hold_rx.recv();
    });
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_replaced_stream", ":memory:").unwrap(),
    ));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    let hello_frame: Vec<u8> = {
        let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
        Hello::new("sender_replaced_stream", "rx_replaced_stream", &addr, 55)
            .unwrap()
            .encode(&mut frame);
        frame
    };
    let mut ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    ctx.hello_frame = hello_frame;

    // The slot holds a live connection with a frame waiting for room: armed for writing.
    let (old, _old_peer) = connected_sockets();
    let mut old_ws = WriteStream::new();
    old_ws.ix = 0;
    old_ws.connection_key = 55;
    old_ws.stream = Some(old);
    old_ws.is_active = true;
    let mut streams: WriteStreamList = vec![old_ws];
    let mut poll = mio::Poll::new().unwrap();
    {
        let s = &mut streams[0];
        poll.registry()
            .register(
                s.stream.as_mut().unwrap(),
                mio::Token(0),
                mio::Interest::READABLE | mio::Interest::WRITABLE,
            )
            .unwrap();
    }
    *ctx.addrs_new.lock().unwrap() = vec![Address {
        ix: 0,
        connection_key: 55,
        address: addr.clone(),
        topic: route_topic("rx_replaced_stream"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    }];

    // The connect replaces the live connection; in the same turn the new one gets a frame.
    // One sync for both, as at the end of a turn of the sender thread.
    {
        let mut io = super::write::Io {
            poll: &mut poll,
            write_interest: vec![true],
        };
        super::write::drive_connects(&mut io, &mut streams, &ctx, Duration::from_secs(5));
        assert!(
            ctx.failed_addrs.lock().unwrap().is_empty(),
            "the connect failed"
        );
        {
            let s = &streams[0];
            let now = s.stream.as_ref().unwrap().peer_addr().unwrap().to_string();
            assert_eq!(now, addr, "the live connection was not replaced");
        }
        streams[0].is_active = true;
        super::write::sync_write_interest(&mut io, &mut streams);
    }

    let mut events = mio::Events::with_capacity(64);
    poll.poll(&mut events, Some(Duration::from_millis(300)))
        .unwrap();
    drop(hold_tx);
    answer.join().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.token() == mio::Token(0) && e.is_writable()),
        "the new connection is not armed for writing: the flag of the replaced one is still set; events={events:?}"
    );
}

#[test]
fn write_stream_sends_message_and_clears_queue_for_at_most_once() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let client = StdTcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let (server, _) = listener.accept().unwrap();
    server
        .set_write_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mess = Message::new(&mempool, 777, 42, 1, b"hello", false).unwrap();
    messages.lock().unwrap()[0] = VecDeque::from(vec![mess]);

    let ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 777,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(registered(server)),
        last_send_mess_number: 0,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    let mut stream = ws;

    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );

    assert!(
        wait_until(Duration::from_secs(1), || {
            stream.last_send_mess_number >= 1
        }),
        "write_stream didn't update last_send_mess_number in time"
    );

    let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut shutdown = false;
    let received = Message::from_stream(
        &recv_mempool,
        &mut client.try_clone().unwrap(),
        &mut shutdown,
    )
    .expect("expected one message");
    assert!(!shutdown);
    assert_eq!(received.number_mess, 1);
    assert_eq!(received.listener_topic_key, 42);
    assert_eq!(received.connection_key(&recv_mempool), 777);

    let mut out = Vec::new();
    let mut scratch = Vec::new();
    let len = received
        .get_data(&recv_mempool, &mut out, &mut scratch)
        .unwrap();
    assert_eq!(&out[..len], b"hello");

    // For "at most once" we should not requeue the message after successful send.
    assert!(
        messages.lock().unwrap()[0].is_empty(),
        "expected queue to be empty after send"
    );
    received.free(&recv_mempool);
}

#[test]
fn write_stream_keeps_message_in_queue_for_at_least_once_until_confirmed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let client = StdTcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let (server, _) = listener.accept().unwrap();
    server
        .set_write_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mess = Message::new(&mempool, 888, 123, 1, b"payload", true).unwrap();
    messages.lock().unwrap()[0] = VecDeque::from(vec![mess]);

    let ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 888,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(registered(server)),
        last_send_mess_number: 0,
        // Not yet confirmed by receiver (db update would set this later).
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    let mut stream = ws;

    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );

    assert!(
        wait_until(Duration::from_secs(1), || {
            stream.last_send_mess_number >= 1
        }),
        "write_stream didn't update last_send_mess_number in time"
    );

    // The data is actually sent over the wire.
    let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut shutdown = false;
    let received = Message::from_stream(
        &recv_mempool,
        &mut client.try_clone().unwrap(),
        &mut shutdown,
    )
    .expect("expected one message");
    assert!(!shutdown);
    assert_eq!(received.number_mess, 1);

    // But for at-least-once delivery, the message is held as unacked until confirmed,
    // outside the send slot.
    assert!(
        messages.lock().unwrap()[0].is_empty(),
        "send slot holds only unsent messages"
    );
    assert_eq!(stream.unacked.len(), 1, "expected message held until ACK");
    received.free(&recv_mempool);
    free_write_stream(&mut stream, &mempool);
}

#[cfg(feature = "sqlite")]
#[test]
fn max_send_queue_counts_unacked_messages() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let _client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    server
        .set_write_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let mut raw_db = crate::store::sqlite::Sqlite::new("tx_unacked", ":memory:").unwrap();
    raw_db.set_source_topic("tx_unacked");
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(raw_db));
    let mut sender = Sender::new(db, "tx_unacked", StatusEmitter::new());

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let unacked_count = Arc::new(SlotCount::default());
    sender.ctx.messages.lock().unwrap().push(VecDeque::new());
    sender.ctx.mempools.lock().unwrap().push(mempool.clone());
    sender.peer_mempools.push(mempool.clone());
    sender.unacked_counts.push(unacked_count.clone());

    let m1 = Message::new(&mempool, 999, 7, 1, b"ack-1", true).unwrap();
    assert_eq!(sender.send_mess_notify(m1, 0, 1), EnqueueResult::Ok);

    let ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 999,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(registered(server)),
        last_send_mess_number: 0,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: unacked_count.clone(),
    };
    let mut stream = ws;

    write_stream(&mut stream, &sender.ctx, &mut Vec::new());
    assert!(
        wait_until(Duration::from_secs(1), || {
            let s = &stream;
            s.last_send_mess_number >= 1 && !s.is_active
        }),
        "write_stream did not finish in time"
    );
    // Unsent slot is drained, but 1 at-least-once message is still unacked.
    assert!(sender.ctx.messages.lock().unwrap()[0].is_empty());
    assert_eq!(slot_count_written(&unacked_count), 1);

    let m2 = Message::new(&mempool, 999, 7, 2, b"blocked", true).unwrap();
    assert_eq!(
        sender.send_mess_notify(m2, 0, 1),
        EnqueueResult::Busy,
        "unacked message must count toward max_send_queue"
    );

    let mut freed = Vec::new();
    stream.apply_ack(1, &mut freed);
    assert_eq!(freed.len(), 1);
    Message::free_all(&mut freed, &mempool);
    assert_eq!(slot_count_written(&unacked_count), 0);

    let m3 = Message::new(&mempool, 999, 7, 2, b"accepted", true).unwrap();
    assert_eq!(
        sender.send_mess_notify(m3, 0, 1),
        EnqueueResult::Ok,
        "enqueue must succeed again after ACK drains unacked"
    );
    free_slot_messages(&sender.ctx.messages, &sender.ctx.mempools);
}

#[test]
fn write_stream_clears_at_least_once_after_confirmed_last_mess_number() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let client = StdTcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let (server, _) = listener.accept().unwrap();
    server
        .set_write_timeout(Some(Duration::from_millis(500)))
        .unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mess = Message::new(&mempool, 999, 7, 1, b"ack-me", true).unwrap();
    messages.lock().unwrap()[0] = VecDeque::from(vec![mess]);

    let ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 999,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(registered(server)),
        last_send_mess_number: 0,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    let mut stream = ws;

    // First attempt sends the message but keeps it queued (at-least-once, not yet confirmed).
    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );
    assert!(
        wait_until(Duration::from_secs(1), || {
            let s = &stream;
            s.last_send_mess_number >= 1 && !s.is_active
        }),
        "first write_stream didn't finish in time"
    );

    // Drain the sent message from the client side (not strictly necessary for the queue logic,
    // but keeps the TCP socket state clean).
    let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut shutdown = false;
    let received = Message::from_stream(
        &recv_mempool,
        &mut client.try_clone().unwrap(),
        &mut shutdown,
    )
    .expect("expected one message");
    assert!(!shutdown);
    assert_eq!(received.number_mess, 1);
    received.free(&recv_mempool);

    // Second message: the write must not rescan the unacked one.
    let mess = Message::new(&mempool, 999, 7, 2, b"ack-me-2", true).unwrap();
    messages.lock().unwrap()[0] = VecDeque::from(vec![mess]);
    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );
    assert!(
        wait_until(Duration::from_secs(1), || {
            let s = &stream;
            s.last_send_mess_number >= 2 && !s.is_active
        }),
        "second write_stream didn't finish in time"
    );
    assert!(messages.lock().unwrap()[0].is_empty());
    let unacked: Vec<u64> = stream.unacked.iter().map(|m| m.number_mess).collect();
    assert_eq!(unacked, vec![1, 2]);

    // Simulate confirmation from receiver (store update) covering only the first message.
    let mut freed = Vec::new();
    stream.apply_ack(1, &mut freed);
    assert_eq!(
        freed.iter().map(|m| m.number_mess).collect::<Vec<_>>(),
        vec![1]
    );
    Message::free_all(&mut freed, &mempool);
    let s = &stream;
    assert_eq!(s.last_mess_number, 1);
    assert_eq!(
        s.unacked.iter().map(|m| m.number_mess).collect::<Vec<_>>(),
        vec![2]
    );
    free_write_stream(&mut stream, &mempool);
}

#[test]
fn write_failure_returns_unacked_to_send_slot_in_order() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    server.shutdown(std::net::Shutdown::Write).unwrap();
    drop(client);

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mut ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 5,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(registered(server)),
        last_send_mess_number: 1,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    ws.unacked
        .push_back(Message::new(&mempool, 5, 7, 1, b"sent", true).unwrap());
    let mut stream = ws;
    messages.lock().unwrap()[0] =
        VecDeque::from(vec![
            Message::new(&mempool, 5, 7, 2, b"queued", true).unwrap()
        ]);

    // The peer's close is seen by a read, or by the write after it: both end in a close.
    assert!(
        wait_until(Duration::from_secs(2), || {
            write_step(
                &mut stream,
                &messages,
                &mempools,
                &StatusEmitter::new(),
                &mut Vec::new(),
            );
            let s = &stream;
            !s.is_active && s.has_close_request
        }),
        "write to a shut-down socket should request close"
    );
    assert!(stream.unacked.is_empty());
    let slot: Vec<u64> = messages.lock().unwrap()[0]
        .iter()
        .map(|m| m.number_mess)
        .collect();
    assert_eq!(
        slot,
        vec![1, 2],
        "unacked go back ahead of unsent for check_streams_close"
    );
    free_slot_messages(&messages, &mempools);
}

/// Both ends of an open TCP connection: `0` the sender's socket, `1` the listener's.
fn connected_sockets() -> (TcpStream, StdTcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    (registered(client), server)
}

/// An open data connection in a stream list, as `append_streams` leaves it: idle, just written to.
fn idle_streams(socket: TcpStream) -> WriteStreamList {
    let mut ws = WriteStream::new();
    ws.connection_key = 7;
    ws.stream = Some(socket);
    ws.has_close_request = false;
    ws.is_closed = false;
    vec![ws]
}

/// Everything the peer can read right now.
fn read_all(socket: &mut StdTcpStream) -> Vec<u8> {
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
    streams.iter().any(|s| s.has_close_request)
}

/// A connection is pinged once it has been silent for the interval, not sooner; the ping is
/// a write, and the wait for its pong starts with it.
#[test]
fn ping_is_written_once_the_connection_has_been_silent_for_the_interval() {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let (socket, mut peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    let now = Instant::now();
    ping_idle_streams(&mut streams, now);
    assert!(
        read_all(&mut peer).is_empty(),
        "a connection just written to is not pinged"
    );

    streams[0].last_write = now - (interval - Duration::from_millis(1));
    ping_idle_streams(&mut streams, now);
    assert!(
        read_all(&mut peer).is_empty(),
        "1 ms short of the interval: no ping"
    );

    streams[0].last_write = now - interval;
    ping_idle_streams(&mut streams, now);
    assert_eq!(read_all(&mut peer), hello::ping_frame(), "one ping frame");
    let stream = &streams[0];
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
    let (socket, peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    let now = Instant::now();
    {
        let stream = &mut streams[0];
        stream.last_write = now;
        stream.pong_wait_since = Some(now - (timeout - Duration::from_millis(1)));
    }
    ping_idle_streams(&mut streams, now);
    assert!(
        !close_requested(&streams),
        "1 ms short of the timeout: the peer may still answer"
    );

    // A pong that came is read by the poll: `a_pong_reported_by_the_poll_ends_the_wait`.
    streams[0].pong_wait_since = Some(now - timeout);
    ping_idle_streams(&mut streams, now);
    assert!(
        close_requested(&streams),
        "no pong for the pong timeout: the connection is redone"
    );
    drop(peer);
}

/// A pong is read by the poll (`peer_readable`). The ping step reads the socket only before
/// its verdict on a wait that ran out: a pong that came within the turn is not lost.
#[cfg(feature = "sqlite")]
#[test]
fn a_pong_reported_by_the_poll_ends_the_wait() {
    let (socket, mut peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    let now = Instant::now();
    streams[0].pong_wait_since = Some(now);
    std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();
    let ctx = idle_ctx("sender_pong_poll_test");

    peer_readable(&mut streams[0], &ctx);
    assert_eq!(streams[0].pong_wait_since, None, "the pong ends the wait");

    // With the wait still young the step reads nothing: the pong is the poll's to take.
    std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();
    streams[0].pong_wait_since = Some(now);
    ping_idle_streams(&mut streams, now);
    assert_eq!(
        streams[0].pong_wait_since,
        Some(now),
        "the step does not read the socket"
    );

    // The wait ran out: one look before the verdict.
    ping_idle_streams(&mut streams, now + Duration::from_secs(30));
    assert_eq!(streams[0].pong_wait_since, None, "that pong ends the wait");
    assert!(!close_requested(&streams), "the connection is healthy");
}

/// A ping sent while an older one is still unanswered does not start a new wait: the pong
/// timeout counts from the oldest ping without an answer.
#[test]
fn second_ping_keeps_the_wait_of_the_first_unanswered_one() {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
    let (socket, mut peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    let now = Instant::now();
    let first_ping = now - Duration::from_secs(2);
    {
        let stream = &mut streams[0];
        stream.last_write = now - interval;
        stream.pong_wait_since = Some(first_ping);
    }
    ping_idle_streams(&mut streams, now);
    assert_eq!(
        read_all(&mut peer),
        hello::ping_frame(),
        "the interval passed since the last write: a ping goes out"
    );
    assert_eq!(
        streams[0].pong_wait_since,
        Some(first_ping),
        "the wait stays dated by the first ping that is still unanswered"
    );
    assert!(
        !close_requested(&streams),
        "2 s without a pong is under the pong timeout"
    );

    ping_idle_streams(&mut streams, first_ping + timeout);
    assert!(
        close_requested(&streams),
        "the pong timeout counts from the first unanswered ping, not from the last one"
    );
}

/// A data connection in the state the update reads sockets in: the stream (`0` of the list)
/// has an unacked message and waits for a pong. The peer's end of the socket comes first.
#[cfg(feature = "sqlite")]
#[allow(clippy::type_complexity)]
fn unacked_stream_waiting_for_a_pong() -> (
    StdTcpStream,
    WriteStreamList,
    Arc<Mutex<dyn Store>>,
    Mutex<MessList>,
    Mutex<MempoolList>,
) {
    let live = TcpListener::bind("127.0.0.1:0").unwrap();
    let live_client = StdTcpStream::connect(live.local_addr().unwrap()).unwrap();
    let (live_server, _) = live.accept().unwrap();
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_pong_update_test", ":memory:").unwrap(),
    ));
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut ws_live = WriteStream::new();
    ws_live.ix = 0;
    ws_live.connection_key = 33;
    ws_live.stream = Some(registered(live_server));
    ws_live.is_closed = false;
    ws_live.has_close_request = false;
    ws_live
        .unacked
        .push_back(Message::new(&mempool, 33, 1, 5, b"sent", true).unwrap());
    ws_live.sync_unacked_count();
    ws_live.pong_wait_since = Some(Instant::now());
    let streams: WriteStreamList = vec![ws_live];
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool]);
    (live_client, streams, db, messages, mempools)
}

/// The poll takes the pong off a socket of a stream with unacked messages, and ends the ping
/// wait. The update before it reads nothing: a pong of a slow loop turn is not its to see, the
/// ping step looks once before its verdict (`a_pong_reported_by_the_poll_ends_the_wait`).
#[cfg(feature = "sqlite")]
#[test]
fn pong_of_a_stream_with_unacked_is_read_by_the_poll_not_by_the_update() {
    let (mut live_client, mut streams, db, messages, mempools) =
        unacked_stream_waiting_for_a_pong();
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());

    std::io::Write::write_all(&mut live_client, hello::ping_frame()).unwrap();
    let was_waiting = streams[0].pong_wait_since;
    update_last_mess_number(&mut streams, &ctx, &mut Vec::new());
    assert_eq!(
        streams[0].pong_wait_since, was_waiting,
        "the update takes no socket: the pong is still in it"
    );

    peer_readable(&mut streams[0], &ctx);
    let stream = &streams[0];
    assert_eq!(
        stream.pong_wait_since, None,
        "the poll takes the pong, so the wait ends"
    );
    assert!(
        !stream.has_close_request,
        "the peer is alive and has answered"
    );
    let mp = ctx.mempools.lock().unwrap()[0].clone();
    free_write_stream(&mut streams[0], &mp);
}

/// The twin of the test above without the pong: a silent socket ends nothing. A wait cleared
/// here on every turn could never time out, and a peer that stopped answering but keeps its
/// connection open would hold it for good.
#[cfg(feature = "sqlite")]
#[test]
fn update_last_mess_number_keeps_the_ping_wait_while_the_socket_is_silent() {
    let (silent_peer, mut streams, db, messages, mempools) = unacked_stream_waiting_for_a_pong();
    let since = streams[0]
        .pong_wait_since
        .expect("the stream waits for a pong");
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    update_last_mess_number(&mut streams, &ctx, &mut Vec::new());
    let stream = &streams[0];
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
    let mp = ctx.mempools.lock().unwrap()[0].clone();
    free_write_stream(&mut streams[0], &mp);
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
    streams[0].address = addr.clone();
    streams[0].pong_wait_since = Some(Instant::now() - timeout);
    ping_idle_streams(&mut streams, Instant::now());
    assert!(close_requested(&streams), "no pong for the pong timeout");

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_ping_pong_test", ":memory:").unwrap(),
    ));
    let log = StatusLog::default();
    let emitter = StatusEmitter::new();
    emitter.set_callback(
        Some(status_log_cb),
        UData((&log as *const StatusLog) as *mut libc::c_void),
    );
    let ctx = test_ctx(db, messages, mempools, emitter);
    check_streams_close(&mut streams, &ctx);

    assert!(streams[0].is_closed);
    assert!(
        ctx.is_new_addr.load(Ordering::Relaxed),
        "the reconnect is not left to the 10 s round"
    );
    let queued = ctx.addrs_new.lock().unwrap();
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
    let mut streams = idle_streams(socket);
    {
        let stream = &mut streams[0];
        stream.is_active = true;
        stream.last_write -= Duration::from_secs(10);
        stream.pong_wait_since = Some(Instant::now() - Duration::from_secs(10));
    }
    drop(peer);
    ping_idle_streams(&mut streams, Instant::now());
    let stream = &streams[0];
    assert!(
        !stream.has_close_request,
        "no verdict while the write task holds the stream"
    );
    assert!(stream.pong_wait_since.is_some());
}

/// An idle connection sees its peer close without any write: after nothing, and right behind
/// the pong the peer sent last.
#[cfg(all(unix, feature = "sqlite"))]
#[test]
fn idle_connection_sees_the_peer_gone() {
    // Read by the poll's readable event (`peer_readable`), as the loop does.
    let ctx = idle_ctx("sender_peer_gone_test");
    let (socket, peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    drop(peer);
    assert!(
        wait_until(Duration::from_secs(2), || {
            peer_readable(&mut streams[0], &ctx);
            close_requested(&streams)
        }),
        "the peer's close is seen without a write"
    );

    let (socket, mut peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();
    drop(peer);
    assert!(
        wait_until(Duration::from_secs(2), || {
            peer_readable(&mut streams[0], &ctx);
            close_requested(&streams)
        }),
        "the close behind the last pong is seen: the pong is read off first"
    );
}

/// A write task dates the connection from its write and reads no socket: the pong the peer
/// sent before it is the poll's to take.
#[test]
fn write_task_renews_the_silence_timer_and_leaves_the_pong_to_the_poll() {
    let (socket, mut peer) = connected_sockets();
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let mess = Message::new(&mempool, 777, 42, 1, b"hello", false).unwrap();
    messages.lock().unwrap()[0] = VecDeque::from(vec![mess]);
    let mut streams = idle_streams(socket);
    let old_write = {
        let stream = &mut streams[0];
        stream.last_write -= Duration::from_secs(10);
        stream.pong_wait_since = Some(Instant::now());
        stream.last_write
    };
    std::io::Write::write_all(&mut peer, hello::ping_frame()).unwrap();

    // `free` is the caller's, one for the thread: the step itself returns to the pool what it
    // is through with (here the at-most-once message).
    let mut free = Vec::new();
    write_step(
        &mut streams[0],
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut free,
    );
    assert!(
        free.is_empty(),
        "the step leaves nothing in the caller's `free`"
    );
    assert!(
        wait_until(Duration::from_secs(1), || {
            let stream = &streams[0];
            stream.last_send_mess_number >= 1 && !stream.is_active
        }),
        "write_stream didn't finish in time"
    );
    {
        let stream = &streams[0];
        assert!(
            stream.last_write > old_write,
            "the write is the start of the silence"
        );
        assert!(
            stream.pong_wait_since.is_some(),
            "the write step takes no socket: the pong is the poll's to take"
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
    received.free(&recv_mempool);
    free_write_stream(&mut streams[0], &mempool);
}

/// The peer sets `SO_LINGER 0` and closes: its RST, not a FIN, is what the socket reports.
#[cfg(unix)]
#[test]
fn peer_closed_sees_a_reset_connection() {
    use std::os::fd::AsRawFd;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    let mut server = registered(server);
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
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
        wait_until(Duration::from_secs(2), || read_pongs(&mut server)
            == SocketRead::Closed),
        "an RST from the peer is seen as a closed connection"
    );
}

/// A closed peer is the poll's to report, for every stream alike: one idle with unacked, one
/// mid-write, one with nothing unacked. The update before it sees none of them.
#[cfg(feature = "sqlite")]
#[test]
fn closed_peer_is_reported_by_the_poll_for_every_stream_and_not_by_the_update() {
    // A socket the peer closed, as the sender thread holds it: non-blocking, the FIN read off.
    let closed_socket = || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        drop(client);
        let mut server = registered(server);
        assert!(wait_until(Duration::from_secs(2), || read_pongs(
            &mut server
        )
            == SocketRead::Closed));
        server
    };
    let idle = closed_socket();
    let writing = closed_socket();
    let fully_acked = closed_socket();

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_close_guards_test", ":memory:").unwrap(),
    ));
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let make = |ix: usize, key: i32, tcp: TcpStream, unacked: bool| {
        let mut ws = WriteStream::new();
        ws.ix = ix;
        ws.connection_key = key;
        ws.stream = Some(tcp);
        ws.is_closed = false;
        ws.has_close_request = false;
        if unacked {
            ws.unacked
                .push_back(Message::new(&mempool, key, 1, 5, b"sent", true).unwrap());
            ws.sync_unacked_count();
        }
        ws
    };
    let mut streams: WriteStreamList = vec![
        make(0, 11, idle, true),
        make(1, 22, writing, true),
        make(2, 33, fully_acked, false),
    ];
    streams[1].is_active = true;
    let messages = Mutex::new((0..3).map(|_| VecDeque::new()).collect::<Vec<_>>());
    let mempools = Mutex::new((0..3).map(|_| mempool.clone()).collect());

    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());

    // The update takes no socket: a closed peer is not its to see.
    update_last_mess_number(&mut streams, &ctx, &mut Vec::new());
    assert!(
        streams.iter().all(|s| !s.has_close_request),
        "the update does not see the peer's close"
    );

    // The readable event sees it, whatever the stream was doing.
    for stream in streams.iter_mut() {
        peer_readable(stream, &ctx);
    }
    assert!(
        streams.iter().all(|s| s.has_close_request && !s.is_active),
        "every stream whose peer is gone requests close, the one mid-write included"
    );
    for s in &mut streams {
        free_write_stream(s, &mempool);
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn peer_readable_requests_close_of_an_idle_stream_whose_peer_closed() {
    let closed = TcpListener::bind("127.0.0.1:0").unwrap();
    let live = TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_client = StdTcpStream::connect(closed.local_addr().unwrap()).unwrap();
    let _live_client = StdTcpStream::connect(live.local_addr().unwrap()).unwrap();
    let (closed_server, _) = closed.accept().unwrap();
    let (live_server, _) = live.accept().unwrap();
    // The peer closed after the write: no write fails, only its FIN tells.
    drop(closed_client);
    let mut closed_server = registered(closed_server);
    assert!(
        wait_until(Duration::from_secs(2), || read_pongs(&mut closed_server)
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
    ws_closed.stream = Some(closed_server);
    ws_closed.is_closed = false;
    ws_closed.has_close_request = false;
    ws_closed
        .unacked
        .push_back(Message::new(&mempool, 11, 1, 5, b"sent", true).unwrap());
    ws_closed.sync_unacked_count();
    let mut ws_live = WriteStream::new();
    ws_live.ix = 1;
    ws_live.connection_key = 22;
    ws_live.stream = Some(registered(live_server));
    ws_live.is_closed = false;
    ws_live.has_close_request = false;
    ws_live
        .unacked
        .push_back(Message::new(&mempool, 22, 1, 5, b"sent", true).unwrap());
    ws_live.sync_unacked_count();
    let mut streams: WriteStreamList = vec![ws_closed, ws_live];
    let messages = Mutex::new((0..2).map(|_| VecDeque::new()).collect::<Vec<_>>());
    let mempools = Mutex::new(vec![mempool]);

    // The ack step reads no socket: a close is the poll's to report.
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    update_last_mess_number(&mut streams, &ctx, &mut Vec::new());
    assert!(
        !streams[0].has_close_request,
        "the ack step does not see the peer's close: it takes no socket"
    );
    peer_readable(&mut streams[0], &ctx);
    assert!(
        streams[0].has_close_request,
        "a stream whose peer closed while its messages wait for an ack requests close"
    );
    assert!(
        !streams[1].has_close_request,
        "a stream whose peer is alive is left alone, however long the ack takes"
    );
    let mp = ctx.mempools.lock().unwrap()[0].clone();
    for s in &mut streams {
        free_write_stream(s, &mp);
    }
}

/// The write step reads no socket: a close the poll has not reported is not seen by it, the
/// messages go out and wait for their ack. The FIN is the poll's to report (`peer_readable`):
/// after the event no step goes to that socket, and the close saves what waits for an ack.
#[cfg(feature = "sqlite")]
#[test]
fn peer_readable_closes_an_idle_stream_whose_peer_closed_before_writing() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    // The peer closes while the stream is idle: only its FIN tells, no write fails yet.
    drop(client);
    let mut server = registered(server);
    assert!(
        wait_until(Duration::from_secs(2), || read_pongs(&mut server)
            == SocketRead::Closed),
        "the peer's FIN should be seen"
    );

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mut ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 5,
        address: addr.to_string(),
        topic: route_topic("test_topic"),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: Some(server),
        last_send_mess_number: 1,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    ws.unacked
        .push_back(Message::new(&mempool, 5, 7, 1, b"sent", true).unwrap());
    let ws = ws;
    messages.lock().unwrap()[0] =
        VecDeque::from(vec![
            Message::new(&mempool, 5, 7, 2, b"queued", true).unwrap()
        ]);
    let mut streams: WriteStreamList = vec![ws];
    write_step(
        &mut streams[0],
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );
    assert!(
        !streams[0].has_close_request,
        "the write step does not see the peer's close: it takes no socket"
    );

    let ctx = test_ctx(
        Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_idle_close_step_test", ":memory:").unwrap(),
        )),
        messages,
        mempools,
        StatusEmitter::new(),
    );
    peer_readable(&mut streams[0], &ctx);
    assert!(
        !streams[0].is_active && streams[0].has_close_request,
        "a stream the peer closed while idle requests close"
    );
    let mut work = Vec::new();
    writable_streams(&streams, &mut work);
    assert!(work.is_empty(), "no write step on a stream the peer closed");
    check_streams_close(&mut streams, &ctx);
    assert!(streams[0].is_closed);
    assert!(
        streams[0].unacked.is_empty(),
        "nothing may wait for an ack on a socket the peer closed"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn close_streams_saves_the_frame_a_blocked_write_left_and_the_rest() {
    // Frames past the limit a test of the receive path sets while it holds this lock.
    let _limits = crate::settings::test_limits_lock();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // Peer never reads: a big write fills the socket buffers and has no room.
    let _client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_close_test", ":memory:").unwrap(),
    ));

    let mut ws = WriteStream::new();
    ws.connection_key = 5;
    ws.address = addr.to_string();
    ws.stream = Some(registered(server));
    ws.has_close_request = false;
    ws.is_closed = false;
    let mut streams: WriteStreamList = vec![ws];
    // Below MIN_SIZE_DATA_FOR_COMPRESS_BYTE, so ~20 MB really hit the socket.
    let payload = vec![7u8; settings::MIN_SIZE_DATA_FOR_COMPRESS_BYTE - 1];
    messages.lock().unwrap()[0] = VecDeque::from(
        (1..=20u64)
            .map(|n| Message::new(&mempool, 5, 7, n, &payload, true).unwrap())
            .collect::<Vec<_>>(),
    );

    let mut ctx = test_ctx(db.clone(), messages, mempools, StatusEmitter::new());
    // Steps go on until the buffers of both ends are full: then a frame waits for room.
    assert!(
        wait_until(Duration::from_secs(5), || {
            write_step(
                &mut streams[0],
                &ctx.messages,
                &ctx.mempools,
                &StatusEmitter::new(),
                &mut Vec::new(),
            );
            streams[0].is_active || ctx.messages.lock().unwrap()[0].is_empty()
        }),
        "write_step ran out of time"
    );
    {
        let s = &streams[0];
        assert!(
            s.is_active,
            "a frame the socket took in part waits with the connection"
        );
        assert!(!s.write_buf.is_empty());
    }
    let slot: Vec<u64> = ctx.messages.lock().unwrap()[0]
        .iter()
        .map(|m| m.number_mess)
        .collect();
    assert!(
        !slot.is_empty(),
        "the messages the step did not reach are back in the slot"
    );

    ctx.slot_connection_keys = Mutex::new(vec![5]);
    close_streams(&mut streams, &ctx);

    let s = &streams[0];
    assert!(!s.is_active, "nothing is left in flight");
    assert!(
        s.write_buf.is_empty(),
        "the frame in part is void with the connection"
    );
    let _ = s;
    let mut saved = db
        .lock()
        .unwrap()
        .load_messages_for_sender(&mempool, 5)
        .unwrap();
    let nums: Vec<u64> = saved.iter().map(|m| m.number_mess).collect();
    assert_eq!(
        nums,
        (1..=20u64).collect::<Vec<_>>(),
        "the frame that waited for room and the slot reach the store, the frame first"
    );
    Message::free_all(&mut saved, &mempool);
}

/// A connection closing with a frame waiting for room: the messages of the frame go back to
/// the head of the slot, and the slot's count says so. The thread finds the slot again by
/// that count, the connection being no longer active.
#[cfg(feature = "sqlite")]
#[test]
fn abort_pending_gives_the_frame_back_and_publishes_the_slot_count() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    // The peer never reads: a big write fills the socket buffers and has no room.
    let _peer = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_abort_test", ":memory:").unwrap(),
    ));

    let mut ws = WriteStream::new();
    ws.connection_key = 5;
    ws.address = addr.to_string();
    ws.stream = Some(registered(server));
    ws.has_close_request = false;
    ws.is_closed = false;
    let mut streams: WriteStreamList = vec![ws];
    let payload = vec![7u8; settings::MIN_SIZE_DATA_FOR_COMPRESS_BYTE - 1];
    messages.lock().unwrap()[0] = VecDeque::from(
        (1..=20u64)
            .map(|n| Message::new(&mempool, 5, 7, n, &payload, true).unwrap())
            .collect::<Vec<_>>(),
    );
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    assert!(
        wait_until(Duration::from_secs(5), || {
            write_step(
                &mut streams[0],
                &ctx.messages,
                &ctx.mempools,
                &StatusEmitter::new(),
                &mut Vec::new(),
            );
            streams[0].is_active
        }),
        "the socket buffers did not fill in time"
    );
    // The burst is over: what the step did not reach is taken off the slot, which a step
    // leaves empty with its count at zero.
    let mut rest = Vec::new();
    {
        let mut ml = ctx.messages.lock().unwrap();
        rest.extend(ml[0].drain(..));
        slot_count_set_queued(&streams[0].unacked_count, 0);
    }
    Message::free_all(&mut rest, &mempool);
    let in_flight: Vec<u64> = streams[0]
        .write_buf
        .frames
        .iter()
        .filter_map(|(_, mess)| mess.as_ref().map(|m| m.number_mess))
        .collect();
    assert!(
        !in_flight.is_empty(),
        "messages wait for room with the connection"
    );
    assert_eq!(slot_count_queued(&streams[0].unacked_count), 0);

    streams[0].abort_pending(&ctx);

    let s = &streams[0];
    assert!(!s.is_active);
    assert!(s.write_buf.is_empty());
    let slot: Vec<u64> = ctx.messages.lock().unwrap()[0]
        .iter()
        .map(|m| m.number_mess)
        .collect();
    assert_eq!(slot, in_flight);
    assert_eq!(slot_count_queued(&s.unacked_count), slot.len());
    let mut ready = Vec::new();
    writable_streams(&streams, &mut ready);
    assert_eq!(ready, vec![0]);
    free_write_stream(&mut streams[0], &mempool);
    free_slot_messages(&ctx.messages, &ctx.mempools);
}

/// A step that panics after it took its batch gives the batch back, and the slot's count
/// follows: the thread goes on by the count, not by a message that happens to come later.
#[cfg(feature = "sqlite")]
#[test]
fn panicked_step_gives_its_batch_back_and_publishes_the_slot_count() {
    let (socket, _peer) = connected_sockets();
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_panic_count_test", ":memory:").unwrap(),
    ));
    let mut streams = idle_streams(socket);
    messages.lock().unwrap()[0] = VecDeque::from(
        (1..=3u64)
            .map(|n| Message::new(&mempool, 5, 7, n, b"hello", true).unwrap())
            .collect::<Vec<_>>(),
    );
    slot_count_set_queued(&streams[0].unacked_count, 3);
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());

    // The panic comes with the batch off the slot and written: what was written is the
    // step's to give back.
    let _inject = test_inject_write_lock_panic("sender_panic_count_test");
    write_slot(&mut streams[0], &ctx, &mut WriteScratch::default());

    let s = &streams[0];
    assert!(s.has_close_request);
    assert!(!s.is_active);
    let slot: Vec<u64> = ctx.messages.lock().unwrap()[0]
        .iter()
        .map(|m| m.number_mess)
        .collect();
    assert_eq!(slot, vec![1, 2, 3]);
    assert_eq!(slot_count_queued(&s.unacked_count), slot.len());
    assert_eq!(slot_count_written(&s.unacked_count), 0);
    free_slot_messages(&ctx.messages, &ctx.mempools);
}

/// A step that wrote its batch leaves the slot empty with its count at zero: until an ack
/// puts something back, the slot asks for neither the store nor the queue lock.
#[cfg(feature = "sqlite")]
#[test]
fn written_step_leaves_the_slot_empty_and_its_count_at_zero() {
    let (socket, _peer) = connected_sockets();
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_written_count_test", ":memory:").unwrap(),
    ));
    let mut streams = idle_streams(socket);
    messages.lock().unwrap()[0] = VecDeque::from(
        (1..=3u64)
            .map(|n| Message::new(&mempool, 5, 7, n, b"hello", true).unwrap())
            .collect::<Vec<_>>(),
    );
    slot_count_set_queued(&streams[0].unacked_count, 3);
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());

    write_slot(&mut streams[0], &ctx, &mut WriteScratch::default());

    assert!(ctx.messages.lock().unwrap()[0].is_empty());
    assert_eq!(slot_count_queued(&streams[0].unacked_count), 0);
    assert_eq!(slot_count_written(&streams[0].unacked_count), 3);
    assert!(!streams[0].has_close_request);
    free_write_stream(&mut streams[0], &mempool);
}

/// A turn without a write step gives back the room a burst grew: the queue of a slot left
/// empty and the vectors of the thread. A slot that still waits keeps its room: its messages
/// are not moved for the sake of a pause.
#[cfg(feature = "sqlite")]
#[test]
fn idle_turn_shrinks_the_queue_of_an_empty_slot_and_the_scratch() {
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new(), VecDeque::new(), VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_shrink_test", ":memory:").unwrap(),
    ));
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    let streams: WriteStreamList = vec![WriteStream::new(), WriteStream::new()];
    let burst = |mempool: &Arc<Mutex<Mempool>>| {
        (1..=1000u64)
            .map(|n| Message::new(mempool, 5, 7, n, b"x", false).unwrap())
            .collect::<Vec<_>>()
    };
    {
        let mut ml = ctx.messages.lock().unwrap();
        for slot in ml.iter_mut() {
            *slot = VecDeque::from(burst(&mempool));
        }
        // The burst is over for the first slot; the second went down to a short queue that
        // still waits. The third is empty and has no stream: its peer went away and what it
        // held went to the store.
        let mut gone0: Vec<_> = ml[0].drain(..).collect();
        Message::free_all(&mut gone0, &mempool);
        let mut gone2: Vec<_> = ml[2].drain(..).collect();
        Message::free_all(&mut gone2, &mempool);
        let mut gone = ml[1].drain(10..).collect::<Vec<_>>();
        Message::free_all(&mut gone, &mempool);
        slot_count_set_queued(&streams[0].unacked_count, 0);
        slot_count_set_queued(&streams[1].unacked_count, ml[1].len());
        assert!(ml.iter().all(|slot| slot.capacity() > 64));
    }
    let mut scratch = WriteScratch {
        free: burst(&mempool),
        buff: VecDeque::from(burst(&mempool)),
        batch: VecDeque::from(burst(&mempool)),
    };
    Message::free_all(&mut scratch.free, &mempool);
    for m in scratch.buff.drain(..) {
        m.free(&mempool);
    }
    for m in scratch.batch.drain(..) {
        m.free(&mempool);
    }
    assert!(scratch.free.capacity() > 64);
    assert!(scratch.buff.capacity() > 64 && scratch.batch.capacity() > 64);

    shrink_idle(&ctx, &mut scratch);

    // Given back, but not to nothing: the next message of the queue finds room there.
    let room = |cap: usize| (64..128).contains(&cap);
    let ml = ctx.messages.lock().unwrap();
    assert!(
        room(ml[0].capacity()),
        "an empty slot gives its room back: {}",
        ml[0].capacity()
    );
    assert!(
        room(ml[2].capacity()),
        "an empty slot without a stream is shrunk as well: {}",
        ml[2].capacity()
    );
    assert!(
        ml[1].capacity() > 64,
        "a slot that still waits keeps its room"
    );
    assert_eq!(ml[1].len(), 10);
    drop(ml);
    assert!(room(scratch.free.capacity()));
    assert!(room(scratch.buff.capacity()) && room(scratch.batch.capacity()));
    for slot in ctx.messages.lock().unwrap().iter_mut() {
        for m in slot.drain(..) {
            m.free(&mempool);
        }
    }
}

/// The peer goes down after it got an at-least-once message and writes its ack on its way
/// down, after the sender saw the drop and put the message back to the store: by the end of
/// the sender thread the store no longer holds what the ack covers.
#[cfg(feature = "sqlite")]
#[test]
fn close_streams_frees_unacked_covered_by_a_late_ack() {
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_late_ack", ":memory:").unwrap(),
    ));
    let mut ctx = test_ctx(db.clone(), messages, mempools, StatusEmitter::new());
    ctx.slot_connection_keys = Mutex::new(vec![5]);

    let mut ws = WriteStream::new();
    ws.connection_key = 5;
    ws.is_closed = false;
    ws.has_close_request = true;
    ws.unacked
        .push_back(Message::new(&mempool, 5, 7, 1, b"sent", true).unwrap());
    let mut streams: WriteStreamList = vec![ws];

    // The connection drops: the message in flight is in the store, its ack is not written yet.
    check_streams_close(&mut streams, &ctx);
    // The listener's ack, written when the listener goes down.
    assert!(db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(5, 0, 1)
        .unwrap());

    close_streams(&mut streams, &ctx);

    let saved = db
        .lock()
        .unwrap()
        .load_messages_for_sender(&mempool, 5)
        .unwrap();
    assert!(
        saved.iter().all(|m| m.number_mess > 1),
        "the message the late ack covers is out of the store: {:?}",
        saved.iter().map(|m| m.number_mess).collect::<Vec<_>>()
    );
}

#[test]
fn check_writable_messages_does_not_panic_on_empty_message_vec() {
    let ws = WriteStream {
        backoff: ReconnectBackoff::default(),
        opened_at: Instant::now() - Duration::from_secs(1),
        wire: None,
        wire_gen: 0,
        peer_keys: None,
        ix: 0,
        connection_key: 0,
        address: "127.0.0.1:0".to_string(),
        topic: route_topic(""),
        listener_name: String::new(),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        stream: None,
        last_send_mess_number: 0,
        last_mess_number: 0,
        is_active: false,
        has_close_request: false,
        last_write: Instant::now(),
        pong_wait_since: None,
        is_closed: false,
        unacked: VecDeque::new(),
        mempool: None,
        unacked_count: Arc::new(SlotCount::default()),
    };
    let streams: WriteStreamList = vec![ws];

    let mut ready = Vec::new();
    writable_streams(&streams, &mut ready);
    assert!(ready.is_empty());
}

#[test]
fn check_writable_messages_skips_closing_stream() {
    let mut ws = WriteStream::new();
    ws.has_close_request = true;
    let mut streams: WriteStreamList = vec![ws];

    let mut ready = Vec::new();
    writable_streams(&streams, &mut ready);
    assert!(ready.is_empty());

    streams[0].has_close_request = false;
    // A new stream starts closed; the slot here is an open one without a frame in flight.
    streams[0].is_closed = false;
    // The slot was filled by hand: its count is published the way a queued message does it.
    slot_count_set_queued(&streams[0].unacked_count, 1);
    writable_streams(&streams, &mut ready);
    assert_eq!(ready, vec![0]);
    // The same vector is good for the next turn: nothing of the previous one stays in it.
    streams[0].has_close_request = true;
    writable_streams(&streams, &mut ready);
    assert!(ready.is_empty());
}

#[cfg(feature = "sqlite")]
#[test]
fn check_streams_close_drops_tcp_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let _client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_drop_fd_test", ":memory:").unwrap(),
    ));

    let mut ws = WriteStream::new();
    ws.connection_key = 7;
    ws.address = addr.to_string();
    ws.stream = Some(registered(server));
    ws.has_close_request = true;
    ws.is_closed = false;
    ws.is_active = false;
    let mut streams: WriteStreamList = vec![ws];
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    check_streams_close(&mut streams, &ctx);

    let s = &streams[0];
    assert!(s.is_closed);
    assert!(
        s.stream.is_none(),
        "closed WriteStream must release TcpStream FD"
    );
    let _ = s;
    assert!(
        ctx.is_new_addr.load(Ordering::Relaxed),
        "a closed stream hands its address back to the sender loop, not to the 10 s round alone"
    );
    let queued = ctx.addrs_new.lock().unwrap();
    assert_eq!(queued.len(), 1, "the address is back in the connect queue");
    assert_eq!(
        (queued[0].ix, queued[0].address.as_str()),
        (0, addr.to_string().as_str())
    );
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
    assert_eq!(
        backoff.retry_at, None,
        "a new address connects without a pause"
    );
    let mut pauses = Vec::new();
    for _ in 0..(expected.len() + 3) {
        backoff = backoff.failed(now);
        pauses.push(backoff.retry_at.expect("a failed attempt waits") - now);
        assert_eq!(backoff.failures as usize, pauses.len());
    }
    assert_eq!(
        &pauses[..expected.len()],
        expected.as_slice(),
        "100, 200, 400 ms, ... then the cap"
    );
    assert!(
        pauses[expected.len()..].iter().all(|p| *p == cap),
        "the pause stays at the periodic round: {:?}",
        pauses
    );

    let connected = backoff.connected();
    assert_eq!(
        connected.retry_at, None,
        "a connection that opened is not paused"
    );
    assert_eq!(
        connected.failures, backoff.failures,
        "its failures stay counted until it lasts"
    );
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
        let _client = StdTcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_backoff_close", ":memory:").unwrap(),
        ));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut ws = WriteStream::new();
        ws.stream = Some(registered(server));
        ws.has_close_request = true;
        ws.is_closed = false;
        ws.opened_at = Instant::now() - opened_ago;
        ws.backoff = backoff;
        let mut streams: WriteStreamList = vec![ws];
        let messages = Mutex::new(vec![VecDeque::new()]);
        let mempools = Mutex::new(vec![mempool]);
        let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
        check_streams_close(&mut streams, &ctx);
        let queued = ctx.addrs_new.lock().unwrap()[0].backoff;
        queued
    };
    let first = Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS);

    let cap = Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS);
    let lasted = close_after(
        cap,
        ReconnectBackoff {
            failures: 3,
            retry_at: None,
        },
    );
    assert_eq!(
        lasted,
        ReconnectBackoff::default(),
        "a connection that lasted starts over"
    );

    let outlived_first = close_after(
        first * 4,
        ReconnectBackoff {
            failures: 3,
            retry_at: None,
        },
    );
    assert_eq!(
        outlived_first.failures, 4,
        "a connection that outlived the first pause only is a failed attempt"
    );
    assert!(
        outlived_first
            .retry_at
            .is_some_and(|at| at > Instant::now() + first * 7),
        "paused for the next pause of the schedule: {:?}",
        outlived_first
    );

    let dropped = close_after(Duration::from_millis(1), ReconnectBackoff::default());
    assert_eq!(
        dropped.failures, 1,
        "a connection dropped at once is a failed attempt"
    );
    assert!(
        dropped
            .retry_at
            .is_some_and(|at| at > Instant::now() + first / 2),
        "paused: {:?}",
        dropped
    );

    let dropped_again = close_after(Duration::from_millis(1), dropped);
    assert_eq!(
        dropped_again.failures, 2,
        "a peer that keeps dropping the socket backs off further"
    );
}

/// The sender thread retries a timed-out hello after its pause, not after the next
/// `CHECK_AVAILABLE_STREAM_TIMEOUT_MS` round: `Connects::expire` hands the retry time to the loop.
/// The peer accepts TCP and never answers the hello.
#[cfg(feature = "sqlite")]
#[test]
fn thread_retries_after_a_hello_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr0 = listener.local_addr().unwrap();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = accepted.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop2 = stop.clone();
    let peer = thread::spawn(move || {
        // The sockets are kept open: the peer goes silent, it does not close.
        let mut held = Vec::new();
        while !stop2.load(Ordering::Acquire) {
            if let Ok((s, _)) = listener.accept() {
                held.push(s);
                counter.fetch_add(1, Ordering::AcqRel);
            } else {
                thread::sleep(Duration::from_millis(2));
            }
        }
        held.len()
    });
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("thread_hello_timeout", ":memory:").unwrap(),
    ));
    let mut sender = Sender::new(db, "thread_hello_timeout", StatusEmitter::new());
    sender.ctx.messages.lock().unwrap().push(VecDeque::new());
    sender
        .ctx
        .mempools
        .lock()
        .unwrap()
        .push(Arc::new(Mutex::new(Mempool::new())));
    sender.ctx.addrs_new.lock().unwrap().push(Address {
        ix: 0,
        connection_key: 55,
        address: addr0.to_string(),
        topic: route_topic("rx_hello_timeout"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    });
    let t0 = Instant::now();
    // As `check_streams_close` / `ensure_send_route` do: the queued address is new.
    sender.ctx.is_new_addr.store(true, Ordering::Release);
    sender.ctx.wake();
    let mut stamps = Vec::new();
    let mut seen = 0;
    // Hello timeout 5 s + pause 100 ms + hello timeout 5 s + pause 200 ms: without the retry
    // time in the loop the second attempt itself waits ~10 s for the round, and the third
    // falls beyond this window.
    while t0.elapsed() < Duration::from_millis(12_500) {
        let n = accepted.load(Ordering::Acquire);
        while seen < n {
            seen += 1;
            stamps.push(t0.elapsed().as_millis());
        }
        thread::sleep(Duration::from_millis(2));
    }
    stop.store(true, Ordering::Release);
    let _ = peer.join().unwrap();
    assert!(sender.stop().expect("the sender thread").is_ok());
    assert!(
        stamps.len() >= 3,
        "3 attempts in 12.5 s (hello timeout, pause, hello timeout, pause), got {} at {:?} ms",
        stamps.len(),
        stamps
    );
    assert!(
        stamps[2] - stamps[1] < 9_000,
        "the third attempt does not wait for the 10 s round, attempts at {:?} ms",
        stamps
    );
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
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    let hello_frame: Vec<u8> = {
        let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
        Hello::new("sender_backoff_connect", "rx_backoff", &addr, 55)
            .unwrap()
            .encode(&mut frame);
        frame
    };
    let mut ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    ctx.hello_frame = hello_frame;
    let mut poll = mio::Poll::new().unwrap();
    let mut run = |streams: &mut WriteStreamList, backoff: ReconnectBackoff| -> Option<Instant> {
        *ctx.addrs_new.lock().unwrap() = vec![Address {
            ix: 0,
            connection_key: 55,
            address: addr.clone(),
            topic: route_topic("rx_backoff"),
            listener_name: String::new(),
            unacked_count: Arc::new(SlotCount::default()),
            backoff,
        }];
        append_streams(&mut poll, streams, &ctx, Duration::from_secs(5))
    };
    let first = Duration::from_millis(settings::SENDER_RECONNECT_BACKOFF_MS);

    let mut streams: WriteStreamList = Vec::new();
    let started = Instant::now();
    let retry_at =
        run(&mut streams, ReconnectBackoff::default()).expect("the failed address is in backoff");
    assert!(streams.is_empty(), "nothing listens there");
    assert_eq!(
        ctx.failed_addrs.lock().unwrap().len(),
        1,
        "the failure is reported once"
    );
    assert!(
        retry_at >= started + first && retry_at <= Instant::now() + first,
        "the next attempt comes after the first pause: {:?}",
        retry_at
    );
    let after_first = ctx.addrs_new.lock().unwrap()[0].backoff;
    assert_eq!(
        (after_first.failures, after_first.retry_at),
        (1, Some(retry_at))
    );

    // Not due yet: no attempt (still one failure), the same time is kept.
    assert_eq!(run(&mut streams, after_first), Some(retry_at));
    assert_eq!(ctx.addrs_new.lock().unwrap()[0].backoff, after_first);
    assert_eq!(ctx.failed_addrs.lock().unwrap().len(), 1);

    std::thread::sleep(
        retry_at.saturating_duration_since(Instant::now()) + Duration::from_millis(20),
    );
    let second = run(&mut streams, after_first).expect("still in backoff");
    let after_second = ctx.addrs_new.lock().unwrap()[0].backoff;
    assert_eq!(
        after_second.failures, 2,
        "the attempt after the pause failed and counts"
    );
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
    let live = Arc::new(Mutex::new(PeerWire::new(&old)));
    sender.ctx.peers.connected(0, &addr, &old, &live);
    sender.addrs_for.insert(addr.clone(), 0);

    let check = sender.verify_topic(&addr, 0, "new");
    answer.join().unwrap();

    assert_eq!(check, RouteCheck::Unreachable);
    let live = sender
        .ctx
        .peers
        .wire_of(0)
        .expect("the connection stays until the peer closes it");
    let live = live.lock().unwrap();
    assert_eq!(
        live.connection_key, 7,
        "the wire keys are not replaced by another session's"
    );
    assert!(!live.has_topic("new"));
    assert!(live.has_topic("old"));
    assert!(
        !sender
            .ctx
            .peers
            .is_refused(0, "new", &sender.ctx.peers.wire_of(0).unwrap()),
        "not a refusal: the next ask meets the peer's new session"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn prepare_routes_refuses_the_list_with_an_address_without_a_route() {
    let (mut sender, addrs) = sender_with_listed_peers("tx_prepare_routes", 2);
    let mut routes = Vec::new();
    assert!(sender.prepare_routes(&addrs, "t_peer", &mut routes));
    assert_eq!(
        routes.iter().map(|route| route.ix).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert!(routes.iter().all(|route| route.listed));

    let with_stranger = [addrs[0].clone(), "127.0.0.1:9".to_string()];
    assert!(
        !sender.prepare_routes(&with_stranger, "t_peer", &mut routes),
        "an address the sender knows no route of"
    );
    assert!(
        !sender.prepare_routes(&addrs, "t_nobody", &mut routes),
        "a topic without a key"
    );

    sender.ctx.is_alive.store(false, Ordering::Relaxed);
    assert!(
        !sender.prepare_routes(&addrs, "t_peer", &mut routes),
        "the sender thread is gone"
    );
}

/// A rebind the sender thread noted is applied by `prepare_routes` itself: the new address
/// has the route, the old one has none.
#[cfg(feature = "sqlite")]
#[test]
fn prepare_routes_applies_a_noted_rebind() {
    let (mut sender, addrs) = sender_with_listed_peers("tx_prepare_routes_rebind", 1);
    let new_addr = "127.0.0.2:1000".to_owned();
    sender
        .ctx
        .rebound_addrs
        .lock()
        .unwrap()
        .push((0, addrs[0].clone(), new_addr.clone()));
    sender.ctx.has_rebound_addrs.store(true, Ordering::Release);

    let gen_before = sender.route_gen;
    let mut routes = Vec::new();
    assert!(sender.prepare_routes(std::slice::from_ref(&new_addr), "t_peer", &mut routes));
    assert_eq!(
        sender.route_gen,
        gen_before.wrapping_add(1),
        "apply_rebound_addrs must bump route_gen so TopicRoute caches invalidate"
    );
    assert_eq!(routes.len(), 1);
    assert!(
        !sender.prepare_routes(&addrs, "t_peer", &mut routes),
        "the address before the rebind has no route"
    );
}

/// `send_prepared_each` queues to every peer and wakes the sender thread once when a queue
/// was empty; queues already holding messages wake nobody.
#[cfg(feature = "sqlite")]
#[test]
fn send_prepared_each_queues_to_every_peer_and_wakes_once() {
    let (mut sender, addrs) = sender_with_listed_peers("tx_send_prepared_each", 3);
    // The helper's `stop()` has woken the thread once: the flag starts set.
    sender.ctx.wake_pending.store(false, Ordering::SeqCst);
    let mut routes = Vec::new();
    let mut results: Vec<(String, EnqueueResult)> = Vec::new();
    let mut send =
        |sender: &mut Sender, addrs: &[String], results: &mut Vec<(String, EnqueueResult)>| {
            assert!(sender.prepare_routes(addrs, "t_peer", &mut routes));
            sender.send_prepared_each(addrs, &routes, b"payload", None, false, |addr, res| {
                results.push((addr.to_owned(), res))
            });
        };

    send(&mut sender, &addrs, &mut results);
    let expected: Vec<(String, EnqueueResult)> = addrs
        .iter()
        .map(|addr| (addr.clone(), EnqueueResult::Ok))
        .collect();
    assert_eq!(results, expected);
    assert!(
        sender.ctx.wake_pending.load(Ordering::SeqCst),
        "the queues were empty: the sender thread is to be woken"
    );
    let queued = |sender: &Sender| -> Vec<usize> {
        sender
            .ctx
            .messages
            .lock()
            .unwrap()
            .iter()
            .map(|slot| slot.len())
            .collect()
    };
    assert_eq!(queued(&sender), vec![1, 1, 1]);

    results.clear();
    sender.ctx.wake_pending.store(false, Ordering::SeqCst);
    send(&mut sender, &addrs[1..2], &mut results);
    assert_eq!(results, vec![(addrs[1].clone(), EnqueueResult::Ok)]);
    assert!(
        !sender.ctx.wake_pending.load(Ordering::SeqCst),
        "no queue was empty: nobody to wake"
    );
    // `prepare_routes` empties `routes` itself: else the route of the first call queues to
    // slot 0 once more.
    assert_eq!(queued(&sender), vec![1, 2, 1]);

    // The first queue is empty, the last one is not: the empty one needs the wake.
    results.clear();
    {
        let mut ml = sender.ctx.messages.lock().unwrap();
        for m in ml[0].drain(..) {
            m.free(&sender.peer_mempools[0]);
        }
        slot_count_set_queued(&sender.unacked_counts[0], 0);
    }
    sender.ctx.wake_pending.store(false, Ordering::SeqCst);
    send(&mut sender, &addrs, &mut results);
    assert_eq!(results, expected);
    assert!(
        sender.ctx.wake_pending.load(Ordering::SeqCst),
        "the first queue was empty: the sender thread is to be woken"
    );
    let mut ml = sender.ctx.messages.lock().unwrap();
    for (slot, mp) in ml.iter_mut().zip(sender.peer_mempools.iter()) {
        for m in slot.drain(..) {
            m.free(mp);
        }
    }
}

/// A `Sender` with `peers` connected slots that listed `t_peer` (key 70): `127.0.0.1:1000 + i`
/// is the address of slot `i`. Its thread is stopped: a live one clears `wake_pending` right
/// after every `poll`, and the tests read that flag.
#[cfg(feature = "sqlite")]
fn sender_with_listed_peers(name: &str, peers: usize) -> (Sender, Vec<String>) {
    let mut raw_db = crate::store::sqlite::Sqlite::new(name, ":memory:").unwrap();
    raw_db.set_source_topic(name);
    let mut sender = Sender::new(Arc::new(Mutex::new(raw_db)), name, StatusEmitter::new());
    // The thread's exit refuses every send; the routes are still to be prepared here.
    assert!(sender.stop().expect("the sender thread").is_ok());
    sender.ctx.is_alive.store(true, Ordering::Release);
    let mut ack = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
    assert!(ack.push_topic(70, "t_peer"));
    let mut addrs = Vec::new();
    for ix in 0..peers {
        let addr = format!("127.0.0.1:{}", 1000 + ix);
        sender.addrs_for.insert(addr.clone(), ix);
        sender.connection_key.push(11);
        sender.last_mess_number.push(0);
        sender.unacked_counts.push(Arc::new(SlotCount::default()));
        sender
            .peer_mempools
            .push(Arc::new(Mutex::new(Mempool::new())));
        sender.ctx.messages.lock().unwrap().push(VecDeque::new());
        sender.add_topic_key("t_peer", 70);
        let wire = Arc::new(Mutex::new(PeerWire::new(&ack)));
        sender.ctx.peers.connected(ix, &addr, &ack, &wire);
        addrs.push(addr);
    }
    (sender, addrs)
}

/// A peer that does not list a topic asked of it: the line about the dropped route reaches
/// `log_cb` after the lock of the refused routes is released. The callback may call back into
/// the library and take the lock itself.
#[cfg(feature = "sqlite")]
#[test]
fn a_dropped_route_is_logged_without_the_refused_lock() {
    use crate::UData;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    static UNDER_LOCK: AtomicBool = AtomicBool::new(false);
    static DROPPED_LINES: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        // The log callback is global: lines of other tests come here from their threads.
        static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
            const { std::cell::Cell::new(None) };
    }
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    extern "C" fn on_log(msg: *const i8, udata: *mut libc::c_void) {
        if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
            return;
        }
        let line = unsafe { std::ffi::CStr::from_ptr(msg) }
            .to_string_lossy()
            .into_owned();
        if !line.contains("route dropped") {
            return;
        }
        DROPPED_LINES.fetch_add(1, Ordering::SeqCst);
        let ctx = unsafe { &*(udata as *const WriteCtx) };
        // The line is logged on this thread: a lock still taken here is taken by `connected`.
        if ctx.peers.refused.try_lock().is_err() {
            UNDER_LOCK.store(true, Ordering::SeqCst);
        }
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));
    let ctx = idle_ctx("sender_route_dropped_outside_lock");
    let addr = "127.0.0.1:1000";
    ctx.peers
        .unverified
        .lock()
        .unwrap()
        .insert((0, "t_gone".to_owned()));
    // The peer lists `t_peer`, not `t_gone`.
    let mut ack = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
    assert!(ack.push_topic(70, "t_peer"));
    let wire = Arc::new(Mutex::new(PeerWire::new(&ack)));
    crate::log::set_log_cb(
        Some(on_log),
        UData(std::ptr::from_ref(&ctx) as *mut libc::c_void),
    );
    let _restore = RestoreLogCb;

    ctx.peers.connected(0, addr, &ack, &wire);

    assert_eq!(
        DROPPED_LINES.load(Ordering::SeqCst),
        1,
        "the dropped route is logged once"
    );
    assert!(
        !UNDER_LOCK.load(Ordering::SeqCst),
        "the line was logged with the lock of the refused routes taken"
    );
    assert!(ctx.peers.is_refused(0, "t_gone", &wire));
}

/// A warm route takes `listed` from the `Sender`'s own cache; a slot that connected again
/// (another hello-ack) voids it, and the answer follows the peer's new list of topics.
#[cfg(feature = "sqlite")]
#[test]
fn listed_cache_follows_a_new_connection_of_the_slot() {
    let (mut sender, addrs) = sender_with_listed_peers("sender_listed_cache", 2);
    let warm = sender
        .prepare_route(&addrs[1], "t_peer")
        .expect("the route is prepared");
    assert!(warm.listed);
    let before = sender
        .prepare_route(&addrs[0], "t_peer")
        .expect("the route is prepared");
    assert!(before.listed);

    // The peer of slot 0 comes back as another session: it lists `other`, not `t_peer`.
    let mut ack = crate::hello::HelloAck::ok(9, "peer", "127.0.0.1:1").unwrap();
    assert!(ack.push_topic(80, "other"));
    sender.add_topic_key("other", 80);
    let wire = Arc::new(Mutex::new(PeerWire::new(&ack)));
    sender.ctx.peers.connected(0, &addrs[0], &ack, &wire);

    let again = sender
        .prepare_route(&addrs[0], "t_peer")
        .expect("the route is prepared");
    assert!(
        !again.listed,
        "the answer of the connection that left is not served"
    );
    let other = sender
        .prepare_route(&addrs[0], "other")
        .expect("the route is prepared");
    assert!(other.listed);
    let kept = sender
        .prepare_route(&addrs[1], "t_peer")
        .expect("the route is prepared");
    assert!(kept.listed, "the connection of slot 1 did not change");
}

#[cfg(feature = "sqlite")]
#[test]
fn sync_listed_preserves_slot_vec_capacity() {
    let (mut sender, addrs) = sender_with_listed_peers("sender_sync_listed_cap", 2);
    let warm = sender
        .prepare_route(&addrs[0], "t_peer")
        .expect("route prepared");
    assert!(warm.listed);
    let cap_before = sender.listed[0].capacity();
    assert!(cap_before > 0);
    assert!(!sender.listed[0].is_empty());

    // Bump peers.gen and force sync_listed: inner Vec is cleared without freeing its buffer.
    sender
        .ctx
        .peers
        .gen
        .fetch_add(1, std::sync::atomic::Ordering::Release);
    sender.sync_listed();
    assert!(sender.listed[0].is_empty());
    assert_eq!(sender.listed[0].capacity(), cap_before);
}

/// The hello-ack of a peer lists a topic the sender learns only later: the key map taken for
/// an earlier batch has no entry for it, and the wire is the same. Taken again by the number
/// of topic keys, the message goes out; by the generation of the wire alone it would be
/// dropped as a topic the peer did not list.
#[cfg(feature = "sqlite")]
#[test]
fn peer_keys_are_taken_again_for_a_topic_key_added_after_the_first_batch() {
    use crate::UData;
    use std::ffi::CStr;

    let (mut sender, addrs) = sender_with_listed_peers("sender_peer_keys_late_topic", 1);
    let addr = &addrs[0];
    // The peer listed `other` under its own key all along.
    let mut ack = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
    assert!(ack.push_topic(70, "t_peer"));
    assert!(ack.push_topic(80, "other"));
    let wire = Arc::new(Mutex::new(PeerWire::new(&ack)));
    sender.ctx.peers.connected(0, addr, &ack, &wire);

    let events = Box::new(Mutex::new(Vec::<(i32, String, String, String)>::new()));
    let events_ptr =
        &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;
    extern "C" fn status_collect(
        kind: i32,
        topic: *const i8,
        peer: *const i8,
        message: *const i8,
        udata: *mut libc::c_void,
    ) {
        let t = unsafe { CStr::from_ptr(topic) }
            .to_string_lossy()
            .into_owned();
        let p = unsafe { CStr::from_ptr(peer) }
            .to_string_lossy()
            .into_owned();
        let m = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
        let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String, String)>>) };
        list.lock().unwrap().push((kind, t, p, m));
    }
    sender
        .ctx
        .status_emitter
        .set_callback(Some(status_collect), UData(events_ptr));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _peer = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    let mut stream = WriteStream::new();
    stream.ix = 0;
    stream.connection_key = 11;
    stream.address = addr.clone();
    stream.topic = route_topic("t_peer");
    stream.has_close_request = false;
    stream.is_closed = false;
    stream.stream = Some(registered(server));
    stream.wire = Some(wire);
    stream.unacked_count = sender.unacked_counts[0].clone();
    stream.mempool = Some(sender.peer_mempools[0].clone());
    let mut scratch = WriteScratch::default();

    // The first batch: its key map is taken while the sender knows `t_peer` only.
    let route = sender
        .prepare_route(addr, "t_peer")
        .expect("the route is prepared");
    assert!(route.listed);
    assert_eq!(
        sender.send_prepared(addr, route, b"first", None, false),
        EnqueueResult::Ok
    );
    write_slot(&mut stream, &sender.ctx, &mut scratch);
    assert_eq!(stream.last_send_mess_number, 1, "the first batch went out");
    let kept = stream.peer_keys.as_ref().map(|(_, map)| map.built_for);
    assert_eq!(
        kept,
        Some(1),
        "the key map of the first batch knows `t_peer` only"
    );

    // The sender learns `other`; the wire did not change.
    sender.add_topic_key("other", 80);
    let route = sender
        .prepare_route(addr, "other")
        .expect("the route is prepared");
    assert!(route.listed, "the peer listed it in its hello-ack");
    assert_eq!(
        sender.send_prepared(addr, route, b"second", None, false),
        EnqueueResult::Ok
    );
    write_slot(&mut stream, &sender.ctx, &mut scratch);

    let ev = events.lock().unwrap();
    assert!(
        ev.is_empty(),
        "the message to the new topic went out, got {:?}",
        *ev
    );
    drop(ev);
    assert_eq!(stream.last_send_mess_number, 2, "the second batch went out");
}

/// The peer subscribed on the fly and its fresh hello-ack replaces the keys of the live
/// connection ([`Sender::verify_topic`]): the cached `listed` of the slot follows both ways,
/// for the topic that came and for the topic that went.
#[cfg(feature = "sqlite")]
#[test]
fn listed_cache_follows_a_hello_ack_that_replaces_the_wire_of_the_slot() {
    let mut raw_db =
        crate::store::sqlite::Sqlite::new("tx_listed_after_verify", ":memory:").unwrap();
    raw_db.set_source_topic("tx_listed_after_verify");
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(raw_db));
    let mut sender = Sender::new(db, "tx_listed_after_verify", StatusEmitter::new());

    // The peer answers the next hello as the same session, now listing `new` and not `old`.
    let peer = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = peer.local_addr().unwrap().to_string();
    let answer = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut tcp, _) = peer.accept().unwrap();
        let mut hello = vec![0u8; crate::hello::HELLO_FRAME_LEN];
        tcp.read_exact(&mut hello).unwrap();
        let mut ack = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
        assert!(ack.push_topic(80, "new"));
        let mut wire = Vec::new();
        ack.encode(&mut wire);
        tcp.write_all(&wire).unwrap();
    });
    let mut old = crate::hello::HelloAck::ok(7, "peer", "127.0.0.1:1").unwrap();
    assert!(old.push_topic(70, "old"));
    let live = Arc::new(Mutex::new(PeerWire::new(&old)));
    sender.ctx.peers.connected(0, &addr, &old, &live);
    sender.addrs_for.insert(addr.clone(), 0);
    sender.add_topic_key("old", 70);
    sender.add_topic_key("new", 80);

    assert!(
        sender
            .prepare_route(&addr, "old")
            .expect("the route is prepared")
            .listed
    );
    assert!(
        !sender
            .prepare_route(&addr, "new")
            .expect("the route is prepared")
            .listed
    );

    let check = sender.verify_topic(&addr, 0, "new");
    answer.join().unwrap();

    assert_eq!(check, RouteCheck::Ready);
    assert!(
        sender
            .prepare_route(&addr, "new")
            .expect("the route is prepared")
            .listed,
        "the topic of the fresh hello-ack is served from the cache"
    );
    assert!(
        !sender
            .prepare_route(&addr, "old")
            .expect("the route is prepared")
            .listed,
        "the answer of the hello-ack that was replaced is not served"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn update_last_mess_number_applies_the_ack_of_a_slot_to_its_own_slot_only() {
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_poison_ix_test", ":memory:").unwrap(),
    ));
    assert!(db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(22, 0, 10)
        .unwrap());

    let mp0 = Arc::new(Mutex::new(Mempool::new()));
    let mp1 = Arc::new(Mutex::new(Mempool::new()));
    let m0 = Message::new(&mp0, 11, 1, 5, b"keep", true).unwrap();
    let m1_acked = Message::new(&mp1, 22, 1, 10, b"acked", true).unwrap();
    let m1_pending = Message::new(&mp1, 22, 1, 11, b"pending", true).unwrap();
    let messages = Mutex::new(vec![
        VecDeque::from(vec![m0]),
        VecDeque::from(vec![m1_acked, m1_pending]),
    ]);
    let mempools = Mutex::new(vec![mp0, mp1]);

    let mut ws0 = WriteStream::new();
    ws0.ix = 0;
    ws0.connection_key = 11;

    let mut ws1 = WriteStream::new();
    ws1.ix = 1;
    ws1.connection_key = 22;

    let mut streams: WriteStreamList = vec![ws0, ws1];
    // As the queue leaves them: every message of a slot is counted in the slot's count.
    slot_count_set_queued(&streams[0].unacked_count, 1);
    slot_count_set_queued(&streams[1].unacked_count, 2);
    let mut free = Vec::with_capacity(4);
    let cap_before = free.capacity();
    let ptr_before = free.as_ptr();
    let ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    assert!(update_last_mess_number(&mut streams, &ctx, &mut free));
    assert!(!update_last_mess_number(&mut streams, &ctx, &mut free));
    assert!(free.is_empty());
    assert_eq!(free.capacity(), cap_before);
    assert_eq!(free.as_ptr(), ptr_before);

    assert_eq!(streams[1].last_mess_number, 10);
    let ml = ctx.messages.lock().unwrap();
    assert_eq!(ml[0].len(), 1, "slot 0 must not be touched by slot 1 ack");
    let nums1: Vec<u64> = ml[1].iter().map(|m| m.number_mess).collect();
    assert_eq!(nums1, vec![11]);
    drop(ml);
    assert_eq!(
        slot_count_queued(&streams[1].unacked_count),
        1,
        "the count of the slot follows the queue the ack emptied part of"
    );
    free_slot_messages(&ctx.messages, &ctx.mempools);
}

/// A slot with nothing to ack — no unacked message, no frame in the write buffer, an empty
/// queue — costs no store read: the number of the connection stays where the last read left
/// it.
#[cfg(feature = "sqlite")]
#[test]
fn update_last_mess_number_spares_an_empty_slot_the_store_read() {
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_empty_slot_test", ":memory:").unwrap(),
    ));
    assert!(db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(22, 0, 10)
        .unwrap());

    let messages: Mutex<MessList> = Mutex::new(vec![VecDeque::new()]);
    let mempools: Mutex<MempoolList> = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    let mut ws = WriteStream::new();
    ws.ix = 0;
    ws.connection_key = 22;
    let mut streams: WriteStreamList = vec![ws];

    update_last_mess_number(
        &mut streams,
        &test_ctx(db, messages, mempools, StatusEmitter::new()),
        &mut Vec::new(),
    );

    assert_eq!(
        streams[0].last_mess_number, 0,
        "the store was not read for an empty slot"
    );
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
    let client_tcp = StdTcpStream::connect(addr).unwrap();
    let (mut server_tcp, _) = listener.accept().unwrap();
    server_tcp
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();

    let mp = Arc::new(Mutex::new(Mempool::new()));
    let msg = Message::new(&mp, 77, 1, 1, b"poison_mp_payload", true).unwrap();
    let messages = Mutex::new(vec![VecDeque::from(vec![msg])]);
    let mempools = Mutex::new(vec![mp]);

    // Poison `mempools`.
    assert!(thread::scope(|s| {
        s.spawn(|| {
            let _g = mempools.lock().unwrap();
            panic!("poison mempools");
        })
        .join()
    })
    .is_err());
    assert!(mempools.is_poisoned());

    let mut ws = WriteStream::new();
    ws.ix = 0;
    ws.connection_key = 77;
    ws.has_close_request = false;
    ws.is_closed = false;
    ws.stream = Some(registered(client_tcp));
    let mut stream = ws;

    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );

    let mut buf = [0u8; 64];
    let n = server_tcp
        .read(&mut buf)
        .expect("write_stream must send despite poisoned mempools");
    assert!(n > 0);

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while stream.is_active && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(!stream.is_active);
    assert_eq!(stream.last_send_mess_number, 1);
    assert_eq!(stream.unacked.len(), 1);

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_poison_mp_ack", ":memory:").unwrap(),
    ));
    assert!(db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(77, 0, 1)
        .unwrap());

    let mut streams: WriteStreamList = vec![stream];
    update_last_mess_number(
        &mut streams,
        &test_ctx(db, messages, mempools, StatusEmitter::new()),
        &mut Vec::new(),
    );
    assert!(
        streams[0].unacked.is_empty(),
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
    let mempools = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    assert!(thread::scope(|s| {
        s.spawn(|| {
            let _g = mempools.lock().unwrap();
            panic!("poison mempools for append_streams");
        })
        .join()
    })
    .is_err());
    assert!(mempools.is_poisoned());

    let mut streams: WriteStreamList = Vec::new();
    let addrs = Mutex::new(vec![Address {
        ix: 0,
        connection_key: 55,
        address: addr.clone(),
        topic: route_topic("rx_poison"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    }]);
    let messages = Mutex::new(vec![VecDeque::new()]);
    let hello_frame: Vec<u8> = {
        let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
        Hello::new("sender_poison_helpers", "rx_poison", &addr, 55)
            .unwrap()
            .encode(&mut frame);
        frame
    };
    let mut ctx = test_ctx(db.clone(), messages, mempools, StatusEmitter::new());
    ctx.hello_frame = hello_frame;
    ctx.addrs_new = addrs;
    let mut poll = mio::Poll::new().unwrap();
    thread::scope(|scope| {
        // Every connection opens with a hello; the raw peer answers with a hello-ack.
        scope.spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            let mut hello_bytes = vec![0u8; hello::HELLO_FRAME_LEN];
            tcp.read_exact(&mut hello_bytes).unwrap();
            let mut ack = Vec::with_capacity(hello::ack_frame_len(0));
            HelloAck::ok(55, "peer", "").unwrap().encode(&mut ack);
            tcp.write_all(&ack).unwrap();
        });
        append_streams(&mut poll, &mut streams, &ctx, Duration::from_secs(5));
    });
    assert_eq!(
        streams.len(),
        1,
        "append_streams must create WriteStream despite poisoned mempools"
    );

    // 2. Sender::append_new_state, then the sender thread's loop, with poisoned mempools
    let mut sender = Sender::new(db.clone(), "tx_poison", StatusEmitter::new());

    let ctx_p = Arc::clone(&sender.ctx);
    assert!(thread::spawn(move || {
        let _g = ctx_p.mempools.lock().unwrap();
        panic!("poison sender.mempools");
    })
    .join()
    .is_err());
    assert!(sender.ctx.mempools.is_poisoned());

    {
        let mut db_guard = db.lock().unwrap();
        assert!(sender.append_new_state(&mut *db_guard, &addr, "rx_poison"));
    }
    assert_eq!(
        sender
            .ctx
            .mempools
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1,
        "append_new_state must push mempool despite poisoned mempools"
    );

    // Wake the sender thread and wait past one turn of its loop: it runs on the poisoned mempools.
    sender.ctx.wake();
    thread::sleep(Duration::from_millis(
        settings::SENDER_THREAD_WAIT_TIMEOUT_MS + 30,
    ));
    assert!(
        sender.is_alive(),
        "the sender thread must stay alive with poisoned mempools"
    );

    assert!(
        sender.stop().expect("the sender thread").is_ok(),
        "the sender thread must exit cleanly without panicking"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn append_new_state_refuses_peer_when_key_registration_fails() {
    use crate::store::sqlite::Sqlite;
    use crate::UData;
    use std::ffi::CStr;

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
    let events_ptr =
        &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

    extern "C" fn status_collect(
        kind: i32,
        topic: *const i8,
        peer: *const i8,
        message: *const i8,
        udata: *mut libc::c_void,
    ) {
        let t = unsafe { CStr::from_ptr(topic) }
            .to_string_lossy()
            .into_owned();
        let p = unsafe { CStr::from_ptr(peer) }
            .to_string_lossy()
            .into_owned();
        let m = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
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
    assert!(
        sender.connection_key.is_empty(),
        "a peer without a registered key must not be added"
    );

    {
        let ev = events.lock().unwrap();
        assert_eq!(
            ev.len(),
            1,
            "expected one LNR_SENDER_STORE_ERROR event, got {:?}",
            *ev
        );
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
    use crate::UData;
    use std::ffi::CStr;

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
    let events_ptr =
        &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

    extern "C" fn status_collect(
        kind: i32,
        topic: *const i8,
        peer: *const i8,
        message: *const i8,
        udata: *mut libc::c_void,
    ) {
        let t = unsafe { CStr::from_ptr(topic) }
            .to_string_lossy()
            .into_owned();
        let p = unsafe { CStr::from_ptr(peer) }
            .to_string_lossy()
            .into_owned();
        let m = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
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
        assert_eq!(
            ev.len(),
            1,
            "expected LNR_SENDER_STORE_ERROR event, got {:?}",
            *ev
        );
        assert_eq!(ev[0].0, LNR_SENDER_STORE_ERROR);
        assert_eq!(ev[0].1, "rx_r13");
        assert_eq!(ev[0].2, "127.0.0.1:19999");
        assert!(
            ev[0].3.contains("load_last_message_for_sender"),
            "unexpected status message: {}",
            ev[0].3
        );
    }

    assert!(sender.stop().expect("the sender thread").is_ok());
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn write_buffer_coalesces_small_frames_and_resumes_after_would_block() {
    use std::io::{Read, Write};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = StdTcpStream::connect(addr).unwrap();
    let (mut server, _) = listener.accept().unwrap();

    // Fill the loopback socket buffers so the first WriteBuffer flush hits WouldBlock.
    server.set_nonblocking(true).unwrap();
    let filler = vec![0xEEu8; 64 * 1024];
    let mut prefix_len = 0usize;
    loop {
        match server.write(&filler) {
            Ok(0) => break,
            Ok(n) => prefix_len += n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => panic!("filler write failed: {e}"),
        }
    }

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);

    let mut ws = WriteStream::new();
    ws.connection_key = 5;
    ws.address = addr.to_string();
    ws.stream = Some(TcpStream::from_std(server));
    ws.has_close_request = false;
    ws.is_closed = false;
    let mut stream = ws;

    let count = 32usize;
    let payload = vec![0x5Au8; 4096];
    let msgs: Vec<Message> = (1..=count as u64)
        .map(|n| Message::new(&mempool, 5, 7, n, &payload, true).unwrap())
        .collect();
    let mut expected = Vec::new();
    for m in &msgs {
        assert!(m.append_wire_frame(&mempool, None, &mut expected));
    }
    messages.lock().unwrap()[0] = msgs.into();

    write_step(
        &mut stream,
        &messages,
        &mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );
    {
        let s = &stream;
        assert!(
            s.is_active,
            "blocked WriteBuffer must leave the stream active"
        );
        assert!(
            s.write_buf.message_count() > 1,
            "multiple small frames must coalesce into WriteBuffer (got {})",
            s.write_buf.message_count()
        );
        assert_eq!(
            slot_count_written(&s.unacked_count),
            s.unacked.len() + s.write_buf.message_count(),
            "unacked_count must cover both unacked and buffered at-least-once frames"
        );
    }
    assert!(
        !messages.lock().unwrap()[0].is_empty(),
        "frames past the blocked flush must stay queued in the slot"
    );

    let expected_len = expected.len();
    let reader = std::thread::spawn(move || {
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let skipped = std::io::copy(
            &mut (&mut client).take(prefix_len as u64),
            &mut std::io::sink(),
        )
        .unwrap();
        assert_eq!(skipped, prefix_len as u64);
        let mut received = vec![0u8; expected_len];
        client.read_exact(&mut received).unwrap();
        received
    });

    assert!(
        wait_until(Duration::from_secs(10), || {
            write_step(
                &mut stream,
                &messages,
                &mempools,
                &StatusEmitter::new(),
                &mut Vec::new(),
            );
            let s = &stream;
            !s.is_active && messages.lock().unwrap()[0].is_empty()
        }),
        "write_step did not drain all buffered and queued frames"
    );

    let received = reader.join().expect("reader thread");
    assert_eq!(received.len(), expected.len());
    assert!(
        received == expected,
        "wire byte stream mismatch after WouldBlock resume"
    );
    let s = &stream;
    assert!(s.write_buf.is_empty());
    assert_eq!(s.unacked.len(), count);
    assert_eq!(slot_count_written(&s.unacked_count), count);
    free_write_stream(&mut stream, &mempool);
}

#[cfg(feature = "sqlite")]
#[test]
fn write_buffer_abort_requeues_multiple_buffered_frames_in_order() {
    use std::io::Write;

    // Frames past the limit a test of the receive path sets while it holds this lock.
    let _limits = crate::settings::test_limits_lock();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let _client = StdTcpStream::connect(addr).unwrap();
    let (mut server, _) = listener.accept().unwrap();

    server.set_nonblocking(true).unwrap();
    let filler = vec![0xEEu8; 64 * 1024];
    loop {
        match server.write(&filler) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => panic!("filler write failed: {e}"),
        }
    }

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![mempool.clone()]);
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_write_buf_abort_test", ":memory:").unwrap(),
    ));

    let mut ws = WriteStream::new();
    ws.connection_key = 5;
    ws.address = addr.to_string();
    ws.stream = Some(TcpStream::from_std(server));
    ws.has_close_request = false;
    ws.is_closed = false;
    let mut streams: WriteStreamList = vec![ws];

    let count = 32usize;
    let payload = vec![0xA5u8; 4096];
    messages.lock().unwrap()[0] = VecDeque::from(
        (1..=count as u64)
            .map(|n| Message::new(&mempool, 5, 7, n, &payload, true).unwrap())
            .collect::<Vec<_>>(),
    );

    let mut ctx = test_ctx(db.clone(), messages, mempools, StatusEmitter::new());
    write_step(
        &mut streams[0],
        &ctx.messages,
        &ctx.mempools,
        &StatusEmitter::new(),
        &mut Vec::new(),
    );
    {
        let s = &streams[0];
        assert!(s.is_active);
        assert!(
            s.write_buf.message_count() > 1,
            "multiple frames must remain in WriteBuffer on blocked flush (got {})",
            s.write_buf.message_count()
        );
    }

    ctx.addrs_new = Mutex::new(Vec::new());
    ctx.slot_connection_keys = Mutex::new(vec![5]);
    close_streams(&mut streams, &ctx);

    let s = &streams[0];
    assert!(!s.is_active);
    assert!(s.write_buf.is_empty());
    assert_eq!(
        s.write_buf.message_count(),
        0,
        "an aborted buffer keeps no message in its count"
    );
    assert_eq!(slot_count_written(&s.unacked_count), 0);
    let _ = s;

    let mut saved = db
        .lock()
        .unwrap()
        .load_messages_for_sender(&mempool, 5)
        .unwrap();
    let nums: Vec<u64> = saved.iter().map(|m| m.number_mess).collect();
    assert_eq!(
        nums,
        (1..=count as u64).collect::<Vec<_>>(),
        "abort must persist buffered frames before queued frames in ascending order"
    );
    Message::free_all(&mut saved, &mempool);
}

/// `message_count` is a counter, not a walk over the frames: a write and a ping keep it exact.
#[test]
fn write_buffer_counts_its_message_frames_through_a_write_and_a_ping() {
    let (mut socket, _peer) = connected_sockets();
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut write_buf = WriteBuffer::default();
    for n in 1..=3u64 {
        let mess = Message::new(&mempool, 5, 7, n, b"x", true).unwrap();
        assert!(mess.append_wire_frame(&mempool, None, &mut write_buf.buf));
        write_buf.push_frame(write_buf.buf.len(), Some(mess));
        // A ping goes after every message frame: it is not a message frame.
        write_buf.push_frame(write_buf.buf.len(), None);
    }
    assert_eq!(write_buf.message_count(), 3);
    assert!(write_buf.has_messages());

    let mut completed = VecDeque::new();
    let mut pong_wait_since = None;
    assert!(write_buf
        .flush(&mut socket, &mut completed, &mut pong_wait_since)
        .unwrap());
    let nums: Vec<u64> = completed.iter().map(|m| m.number_mess).collect();
    assert_eq!(nums, vec![1, 2, 3], "the frames come out in write order");
    assert!(
        pong_wait_since.is_some(),
        "the ping frame is out: the wait for its pong starts"
    );
    assert_eq!(write_buf.message_count(), 0);
    assert!(!write_buf.has_messages());
    assert!(write_buf.is_empty());
    for m in completed.drain(..) {
        m.free(&mempool);
    }
}

/// A write that stopped at `WouldBlock` with its first frames out: their messages are sent,
/// the count keeps only what is still in the buffer.
#[test]
fn write_buffer_counts_only_the_frames_still_unsent() {
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut write_buf = WriteBuffer::default();
    for n in 1..=2u64 {
        let mess = Message::new(&mempool, 5, 7, n, b"x", true).unwrap();
        assert!(mess.append_wire_frame(&mempool, None, &mut write_buf.buf));
        write_buf.push_frame(write_buf.buf.len(), Some(mess));
    }
    // The socket took the first frame in full and nothing of the second.
    write_buf.sent = write_buf.frames.front().unwrap().0;
    let mut completed = VecDeque::new();
    let mut pong_wait_since = None;
    write_buf.collect_completed(&mut completed, &mut pong_wait_since);
    assert_eq!(completed.len(), 1);
    assert_eq!(
        write_buf.message_count(),
        1,
        "only the unsent message frame is counted"
    );
    assert!(write_buf.has_messages());
    for m in completed.drain(..) {
        m.free(&mempool);
    }
    for (_, msg) in write_buf.frames.drain(..) {
        if let Some(m) = msg {
            m.free(&mempool);
        }
    }
}

/// The buffer a big frame grew stays with an active connection: a shrink after every drain
/// would be regrown, and copied into, by the next big frame. An idle one gives it back.
#[test]
fn write_buffer_shrinks_once_the_connection_is_idle() {
    let (mut socket, _peer) = connected_sockets();
    let mut write_buf = WriteBuffer {
        buf: Vec::with_capacity(settings::WRITE_BUFFER_CAPACITY * 8),
        ..WriteBuffer::default()
    };
    write_buf.buf.extend_from_slice(&[0u8; 1024]);
    let mut completed = VecDeque::new();
    let mut pong_wait_since = None;
    assert!(write_buf
        .flush(&mut socket, &mut completed, &mut pong_wait_since)
        .unwrap());
    assert!(write_buf.is_empty());
    assert!(
        write_buf.buf.capacity() > settings::WRITE_BUFFER_CAPACITY * 4,
        "a drain right after a burst keeps what it grew: {}",
        write_buf.buf.capacity()
    );

    let (socket, peer) = connected_sockets();
    let mut streams = idle_streams(socket);
    streams[0].write_buf.buf = Vec::with_capacity(settings::WRITE_BUFFER_CAPACITY * 8);
    let now = Instant::now();
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    streams[0].last_write = now - interval + Duration::from_millis(100);
    ping_idle_streams(&mut streams, now);
    assert!(
        streams[0].write_buf.buf.capacity() > settings::WRITE_BUFFER_CAPACITY,
        "a connection still inside its silence keeps the buffer"
    );
    streams[0].last_write = now - interval;
    ping_idle_streams(&mut streams, now);
    assert_eq!(
        streams[0].write_buf.buf.capacity(),
        settings::WRITE_BUFFER_CAPACITY,
        "an idle connection gives the buffer back"
    );
    drop(peer);
}

/// The wire maps the sender's keys to the peer's by position: the keys are far apart (ids of
/// the store's counter), so a table indexed by the key would be as large as the largest. A
/// topic the peer did not list has no mapping; a new topic of the store rebuilds the map.
#[test]
fn peer_wire_maps_local_topic_keys_to_the_peer_keys() {
    let topic_keys = TopicKeys {
        map: Mutex::new(HashMap::new()),
        len: std::sync::atomic::AtomicUsize::new(0),
    };
    let listed = |step: i32| step % 2 == 0;
    let local_key = |step: i32| (step * 977) % 4099 + 1;
    for step in 0..64 {
        topic_keys.get_or_insert(&format!("t{step}"), local_key(step));
    }
    let topics: HashMap<String, i32> = (0..64)
        .filter(|step| listed(*step))
        .map(|step| (format!("t{step}"), 1000 + step))
        .collect();
    let mut wire = PeerWire {
        connection_key: 3,
        topics,
        topic_map: TopicMap {
            built_for: 0,
            map: Arc::from(Vec::new()),
        },
    };

    let map = wire.topic_map(&topic_keys);
    for step in 0..64 {
        assert_eq!(
            map.get(local_key(step)),
            listed(step).then_some(1000 + step),
            "t{step}"
        );
    }
    assert_eq!(
        map.get(4099),
        None,
        "a key that is not a topic of this store"
    );
    // Nothing was added to the store: the same snapshot, the table is not built again.
    assert!(Arc::ptr_eq(&map.map, &wire.topic_map(&topic_keys).map));
    topic_keys.get_or_insert("later", 4099);
    let rebuilt = wire.topic_map(&topic_keys);
    assert!(
        !Arc::ptr_eq(&map.map, &rebuilt.map) && rebuilt.get(4099).is_none(),
        "a new topic of the store rebuilds the map; the peer did not list this one"
    );
}

#[cfg(test)]
pub(crate) struct SenderPanicInjectGuard(&'static InjectSet, String);

#[cfg(test)]
impl Drop for SenderPanicInjectGuard {
    fn drop(&mut self) {
        if let Some(m) = self.0.get() {
            m.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.1);
        }
    }
}

#[cfg(test)]
fn inject_for(set: &'static InjectSet, name: &str) -> SenderPanicInjectGuard {
    let owned = name.to_owned();
    set.get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(owned.clone());
    SenderPanicInjectGuard(set, owned)
}

#[cfg(test)]
pub(crate) fn test_inject_wdelay_panic(name: &str) -> SenderPanicInjectGuard {
    inject_for(&INJECT_WDELAY_PANIC, name)
}

#[cfg(test)]
pub(crate) fn test_inject_write_task_panic(name: &str) -> SenderPanicInjectGuard {
    inject_for(&INJECT_WRITE_TASK_PANIC, name)
}

#[cfg(test)]
pub(crate) fn test_inject_write_lock_panic(name: &str) -> SenderPanicInjectGuard {
    inject_for(&INJECT_WRITE_LOCK_PANIC, name)
}

#[cfg(test)]
pub(crate) fn test_inject_write_messages_panic(name: &str) -> SenderPanicInjectGuard {
    inject_for(&INJECT_WRITE_MESSAGES_PANIC, name)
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

#[test]
fn write_batch_guard_drop_preserves_order_and_frees_deleted_slot() {
    use super::write::test_drop_write_batch_guard;

    let mempool = Mutex::new(Mempool::new());
    let mk = |num: u64| Message::new(&mempool, 5, 7, num, b"payload", true).unwrap();
    let drain_nums = |messages: &Mutex<MessList>, mempool: &Mutex<Mempool>| -> Vec<u64> {
        let mut ml = messages.lock().unwrap();
        let nums = ml[0].iter().map(|m| m.number_mess).collect();
        for m in ml[0].drain(..) {
            m.free(mempool);
        }
        nums
    };

    // (a) Empty slot + non-empty batch (swap fast path).
    {
        let messages = Mutex::new(vec![VecDeque::new()]);
        let count = SlotCount::default();
        let mut buff = VecDeque::new();
        let mut batch = VecDeque::from([mk(1), mk(2), mk(3)]);
        test_drop_write_batch_guard(
            0,
            &messages,
            &count,
            &mempool,
            Vec::new(),
            &mut buff,
            &mut batch,
            VecDeque::new(),
            None,
        );
        assert!(batch.is_empty());
        assert_eq!(slot_count_queued(&count), 3);
        assert_eq!(drain_nums(&messages, &mempool), vec![1, 2, 3]);
    }

    // (b) batch.len() > slot.len() (extend + swap fast path).
    {
        let messages = Mutex::new(vec![VecDeque::from([mk(4), mk(5)])]);
        let count = SlotCount::default();
        let mut buff = VecDeque::new();
        let mut batch = VecDeque::from([mk(1), mk(2), mk(3)]);
        test_drop_write_batch_guard(
            0,
            &messages,
            &count,
            &mempool,
            Vec::new(),
            &mut buff,
            &mut batch,
            VecDeque::new(),
            None,
        );
        assert!(batch.is_empty());
        assert_eq!(slot_count_queued(&count), 5);
        assert_eq!(drain_nums(&messages, &mempool), vec![1, 2, 3, 4, 5]);
    }

    // (c) batch.len() <= slot.len() (push_front fast path).
    {
        let messages = Mutex::new(vec![VecDeque::from([mk(3), mk(4), mk(5)])]);
        let count = SlotCount::default();
        let mut buff = VecDeque::new();
        let mut batch = VecDeque::from([mk(1), mk(2)]);
        test_drop_write_batch_guard(
            0,
            &messages,
            &count,
            &mempool,
            Vec::new(),
            &mut buff,
            &mut batch,
            VecDeque::new(),
            None,
        );
        assert!(batch.is_empty());
        assert_eq!(slot_count_queued(&count), 5);
        assert_eq!(drain_nums(&messages, &mempool), vec![1, 2, 3, 4, 5]);
    }

    // (d) General unwind path with all 5 containers (including a None ping frame) + non-empty slot.
    {
        let messages = Mutex::new(vec![VecDeque::from([mk(9), mk(10)])]);
        let count = SlotCount::default();
        let to_requeue = vec![mk(1)];
        let mut buff = VecDeque::from([mk(2), mk(3)]);
        let frames = VecDeque::from([(10, Some(mk(4))), (20, None), (30, Some(mk(5)))]);
        let current = Some(mk(6));
        let mut batch = VecDeque::from([mk(7), mk(8)]);
        test_drop_write_batch_guard(
            0, &messages, &count, &mempool, to_requeue, &mut buff, &mut batch, frames, current,
        );
        assert!(buff.is_empty());
        assert!(batch.is_empty());
        assert_eq!(slot_count_queued(&count), 10);
        assert_eq!(
            drain_nums(&messages, &mempool),
            (1..=10).collect::<Vec<_>>()
        );
    }

    // (e) Deleted slot (ix out of bounds): frees all 5 containers directly into mempool and clears them.
    {
        let mp = Mutex::new(Mempool::new());
        let mk_e = |num: u64| Message::new(&mp, 5, 7, num, b"deleted-slot-msg", true).unwrap();
        let to_requeue = vec![mk_e(1)];
        let mut buff = VecDeque::from([mk_e(2)]);
        let frames = VecDeque::from([(10, Some(mk_e(3))), (20, None)]);
        let current = Some(mk_e(4));
        let mut batch = VecDeque::from([mk_e(5), mk_e(6)]);

        let messages = Mutex::new(Vec::new());
        let count = SlotCount::default();
        test_drop_write_batch_guard(
            99, &messages, &count, &mp, to_requeue, &mut buff, &mut batch, frames, current,
        );
        assert!(buff.is_empty());
        assert!(batch.is_empty());
        let after_free = {
            let g = mp.lock().unwrap();
            (g.debug_free_len(), g.debug_free_count())
        };
        assert_eq!(after_free, (262_144, 6));
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn async_resolve_does_not_block_ip_attempt_and_times_out() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::Condvar;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let listener_addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_async_dns", ":memory:").unwrap(),
    ));
    let messages = Mutex::new(vec![VecDeque::new(), VecDeque::new()]);
    let mempools = Mutex::new(vec![
        Arc::new(Mutex::new(Mempool::new())),
        Arc::new(Mutex::new(Mempool::new())),
    ]);
    let mut ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
    Hello::new("sender_async_dns", "rx_dns", &listener_addr.to_string(), 77)
        .unwrap()
        .encode(&mut frame);
    ctx.hello_frame = frame;

    let mut poll = mio::Poll::new().unwrap();
    let mut io = Io {
        poll: &mut poll,
        write_interest: Vec::new(),
    };
    let mut streams: WriteStreamList = Vec::new();
    let mut connects = Connects::default();

    // IP-only fast path must not spawn the resolver thread.
    let mk_addr = |ix: usize, key: i32, address: String, backoff: ReconnectBackoff| Address {
        ix,
        connection_key: key,
        address,
        topic: route_topic("rx_dns"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff,
    };
    *ctx.addrs_new.lock().unwrap() = vec![mk_addr(
        0,
        77,
        listener_addr.to_string(),
        ReconnectBackoff::default(),
    )];
    let now = Instant::now();
    connects.start(&mut io, &mut streams, &ctx, now);
    assert!(
        !connects.has_resolver(),
        "numeric IP must not spawn liner-dns"
    );
    assert!(wait_until(Duration::from_secs(1), || listener
        .accept()
        .is_ok()));

    // Now test blocked hostname alongside a second numeric IP attempt.
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let listener2_addr = listener2.local_addr().unwrap();
    listener2.set_nonblocking(true).unwrap();

    let listener_dns = TcpListener::bind("127.0.0.1:0").unwrap();
    let listener_dns_addr = listener_dns.local_addr().unwrap();
    listener_dns.set_nonblocking(true).unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let calls_bg = Arc::clone(&calls);
    let gate_bg = Arc::clone(&gate);
    connects.set_resolver_for_test(move |_host| {
        calls_bg.fetch_add(1, Ordering::SeqCst);
        let (lock, cvar) = &*gate_bg;
        let mut open = lock.lock().unwrap();
        while !*open {
            open = cvar.wait(open).unwrap();
        }
        Ok(VecDeque::from([listener_dns_addr]))
    });

    *ctx.addrs_new.lock().unwrap() = vec![
        mk_addr(
            0,
            78,
            "slow.test:1234".to_owned(),
            ReconnectBackoff::default(),
        ),
        mk_addr(
            1,
            79,
            listener2_addr.to_string(),
            ReconnectBackoff::default(),
        ),
    ];
    let started = Instant::now();
    connects.start(&mut io, &mut streams, &ctx, started);
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "start() must not wait for DNS"
    );
    assert!(wait_until(Duration::from_secs(1), || listener2
        .accept()
        .is_ok()));
    assert_eq!(
        connects.in_flight_resolves(),
        vec!["slow.test:1234".to_owned()]
    );
    assert!(
        wait_until(Duration::from_secs(1), || calls.load(Ordering::SeqCst) == 1),
        "resolver worker did not start lookup in time"
    );

    // Expire slow DNS at SENDER_CONNECT_TIMEOUT_MS and requeue with backoff.
    let expired_at = started + Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
    let retry_at = connects
        .expire(&mut io, &mut streams, &ctx, expired_at)
        .expect("expired resolve must set retry backoff");
    // Retry while lookup is still blocked must not enqueue a duplicate request.
    connects.start(&mut io, &mut streams, &ctx, retry_at);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "in-flight host must not be queued twice"
    );

    // Unblock resolver: late result for expired token is discarded and clears in_flight.
    {
        let (lock, cvar) = &*gate;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }
    assert!(wait_until(Duration::from_secs(1), || {
        connects.poll_resolved(&mut io, &mut streams, &ctx, retry_at);
        connects.in_flight_resolves().is_empty()
    }));
    // Subsequent retry resolves cleanly and connects to listener_dns (separate from ix=1's listener2).
    let retry2 = ctx
        .addrs_new
        .lock()
        .unwrap()
        .iter()
        .find(|a| a.ix == 0)
        .and_then(|a| a.backoff.retry_at)
        .unwrap();
    connects.start(&mut io, &mut streams, &ctx, retry2);
    assert!(wait_until(Duration::from_secs(1), || {
        connects.poll_resolved(&mut io, &mut streams, &ctx, retry2);
        listener_dns.accept().is_ok()
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "sqlite")]
#[test]
fn async_resolve_localhost_wakes_and_connects() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_async_localhost", ":memory:").unwrap(),
    ));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    let mut ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
    Hello::new(
        "sender_async_localhost",
        "rx_local",
        &format!("localhost:{port}"),
        80,
    )
    .unwrap()
    .encode(&mut frame);
    ctx.hello_frame = frame;

    let mut poll = mio::Poll::new().unwrap();
    ctx.waker = Some(Waker::new(poll.registry(), super::write::WAKE_TOKEN).unwrap());
    let ctx = Arc::new(ctx);

    let mut io = Io {
        poll: &mut poll,
        write_interest: Vec::new(),
    };
    let mut streams: WriteStreamList = Vec::new();
    let mut connects = Connects::with_wake(Arc::downgrade(&ctx));
    *ctx.addrs_new.lock().unwrap() = vec![Address {
        ix: 0,
        connection_key: 80,
        address: format!("localhost:{port}"),
        topic: route_topic("rx_local"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    }];

    connects.start(&mut io, &mut streams, &ctx, Instant::now());
    assert!(connects.has_resolver());
    let mut events = mio::Events::with_capacity(8);
    let mut saw_wake = false;
    let mut accepted = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && !accepted {
        let left = deadline.saturating_duration_since(Instant::now());
        io.poll.poll(&mut events, Some(left)).unwrap();
        let now = Instant::now();
        for event in &events {
            if event.token() == super::write::WAKE_TOKEN {
                saw_wake = true;
            } else {
                connects.advance(event.token(), &mut io, &mut streams, &ctx, now);
            }
        }
        connects.poll_resolved(&mut io, &mut streams, &ctx, now);
        connects.expire(&mut io, &mut streams, &ctx, now);
        if listener.accept().is_ok() {
            accepted = true;
        }
    }
    assert!(saw_wake, "resolver thread must wake sender poll");
    assert!(accepted, "localhost connect did not reach listener");
}

#[cfg(feature = "sqlite")]
#[test]
fn sender_thread_resolves_localhost_and_handshakes() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let handshaked = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let handshaked_bg = Arc::clone(&handshaked);
    let stop_bg = Arc::clone(&stop);
    let peer = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(2);
        let tcp = loop {
            match listener.accept() {
                Ok((tcp, _)) => break tcp,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline || stop_bg.load(Ordering::Acquire) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(2));
                }
                Err(err) => panic!("accept failed: {err}"),
            }
        };
        tcp.set_nonblocking(false).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut tcp = tcp;
        let mut hello_bytes = vec![0u8; hello::HELLO_FRAME_LEN];
        tcp.read_exact(&mut hello_bytes).unwrap();
        let mut ack = Vec::with_capacity(hello::ack_frame_len(0));
        crate::hello::HelloAck::ok(81, "peer", "")
            .unwrap()
            .encode(&mut ack);
        tcp.write_all(&ack).unwrap();
        handshaked_bg.store(true, Ordering::Release);
        while !stop_bg.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(5));
        }
    });

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("sender_thread_localhost", ":memory:").unwrap(),
    ));
    let mut sender = Sender::new(db, "sender_thread_localhost", StatusEmitter::new());
    sender.ctx.messages.lock().unwrap().push(VecDeque::new());
    sender
        .ctx
        .mempools
        .lock()
        .unwrap()
        .push(Arc::new(Mutex::new(Mempool::new())));
    sender.ctx.addrs_new.lock().unwrap().push(Address {
        ix: 0,
        connection_key: 81,
        address: format!("localhost:{port}"),
        topic: route_topic("rx_local_thread"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    });
    sender.ctx.is_new_addr.store(true, Ordering::Release);
    sender.ctx.wake();

    let ok = wait_until(Duration::from_secs(2), || {
        handshaked.load(Ordering::Acquire)
    });
    stop.store(true, Ordering::Release);
    peer.join().unwrap();
    assert!(sender.stop().expect("sender thread").is_ok());
    assert!(
        ok,
        "sender_thread must resolve localhost and complete hello handshake"
    );
    assert!(sender.ctx.failed_addrs.lock().unwrap().is_empty());
}

#[cfg(feature = "sqlite")]
#[test]
fn drive_connects_resolves_localhost_without_full_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let peer = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(2);
        let tcp = loop {
            match listener.accept() {
                Ok((tcp, _)) => break tcp,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline || stop_bg.load(Ordering::Acquire) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(2));
                }
                Err(err) => panic!("accept failed: {err}"),
            }
        };
        tcp.set_nonblocking(false).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut tcp = tcp;
        let mut hello_bytes = vec![0u8; hello::HELLO_FRAME_LEN];
        tcp.read_exact(&mut hello_bytes).unwrap();
        let mut ack = Vec::with_capacity(hello::ack_frame_len(0));
        crate::hello::HelloAck::ok(82, "peer", "")
            .unwrap()
            .encode(&mut ack);
        tcp.write_all(&ack).unwrap();
        while !stop_bg.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(5));
        }
    });

    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        crate::store::sqlite::Sqlite::new("drive_connects_localhost", ":memory:").unwrap(),
    ));
    let messages = Mutex::new(vec![VecDeque::new()]);
    let mempools = Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]);
    let mut ctx = test_ctx(db, messages, mempools, StatusEmitter::new());
    let mut frame = Vec::with_capacity(hello::HELLO_FRAME_LEN);
    Hello::new(
        "drive_connects_localhost",
        "rx_local_drive",
        &format!("localhost:{port}"),
        82,
    )
    .unwrap()
    .encode(&mut frame);
    ctx.hello_frame = frame;
    *ctx.addrs_new.lock().unwrap() = vec![Address {
        ix: 0,
        connection_key: 82,
        address: format!("localhost:{port}"),
        topic: route_topic("rx_local_drive"),
        listener_name: String::new(),
        unacked_count: Arc::new(SlotCount::default()),
        backoff: ReconnectBackoff::default(),
    }];

    let mut poll = mio::Poll::new().unwrap();
    let mut io = Io {
        poll: &mut poll,
        write_interest: Vec::new(),
    };
    let mut streams: WriteStreamList = Vec::new();
    let started = Instant::now();
    super::write::drive_connects(&mut io, &mut streams, &ctx, Duration::from_millis(500));
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Release);
    peer.join().unwrap();

    assert_eq!(
        streams.len(),
        1,
        "drive_connects must connect via localhost within 500 ms"
    );
    assert!(
        elapsed < Duration::from_millis(400),
        "drive_connects waited too long for localhost DNS: {elapsed:?}"
    );
    assert!(ctx.failed_addrs.lock().unwrap().is_empty());
}
