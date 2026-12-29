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
    assert!(timeout_update_last_mess_number(
        1_000u64 + timeout + 1,
        &mut prev
    ));
    assert_eq!(prev, 1_000u64 + timeout + 1);
}

#[test]
fn receive_thread_notify_sets_flag_and_wakes_waiter() {
    let pair = ReceiveWake::new();
    let pair_waiter = pair.clone();

    let jh = std::thread::spawn(move || {
        let (lock, cvar) = (&pair_waiter.lock, &pair_waiter.cvar);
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
    let from = unsafe { CStr::from_ptr(from) }
        .to_string_lossy()
        .to_string();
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
    PeerSlot::new(1, topic)
}

/// A topic table holding the entries of `topics`.
fn topic_table(topics: HashMap<i32, Arc<CString>>) -> Arc<TopicTable> {
    let table = Arc::new(TopicTable::default());
    let mut map = table.map.lock().unwrap();
    for (topic_key, topic) in topics {
        map.insert(topic_key, topic);
    }
    drop(map);
    table
}

fn call_do_receive_cb(
    peers: &PeerList,
    listener_topic: &TopicTable,
    topic_cache: &mut TopicCache,
    buff: &mut Vec<u8>,
    udata: &UData,
) {
    let mut scratch = Vec::new();
    let no_internal = AtomicI32::new(-1);
    let is_close = AtomicBool::new(false);
    let mut peer_cache = peers.snapshot_with_gen();
    do_receive_cb(
        peers,
        &mut peer_cache,
        listener_topic,
        topic_cache,
        &no_internal,
        &is_close,
        None,
        None,
        test_receive_cb,
        buff,
        &mut scratch,
        udata,
        None,
        &mut Vec::new(),
    );
}

/// `call_do_receive_cb` with the buffers and the batch of one pass of the receive thread, on
/// a context with its store.
#[allow(clippy::too_many_arguments)]
#[cfg(feature = "sqlite")]
fn call_do_receive_cb_ctx(
    ctx: &ReadCtx,
    topic_cache: &mut TopicCache,
    udata: &UData,
    buff: &mut Vec<u8>,
    scratch: &mut Vec<u8>,
    batch: &mut Vec<QueuedFrame>,
) {
    let is_close = AtomicBool::new(false);
    let mut peer_cache = ctx.shared.peers.snapshot_with_gen();
    do_receive_cb(
        &ctx.shared.peers,
        &mut peer_cache,
        &ctx.shared.listener_topic,
        topic_cache,
        &ctx.shared.internal_topic_key,
        &is_close,
        Some(&ctx.db),
        None,
        test_receive_cb,
        buff,
        scratch,
        udata,
        None,
        batch,
    );
}

/// The receive thread copies the topic table only when `gen` moved: once per change, not once
/// per wake.
#[test]
fn topic_table_copy_is_marked_stale_only_by_a_change() {
    let table = TopicTable::default();
    table.insert(7, "seven");
    let (topics, seen) = table.copy();
    assert_eq!(topics[0].1.to_str(), Ok("seven"));
    assert_eq!(topics[0].0, 7);
    assert!(!table.is_stale(seen));

    table.insert(8, "eight");
    assert!(table.is_stale(seen));
    let (topics, seen) = table.copy();
    assert_eq!(topics.len(), 2);
    assert!(!table.is_stale(seen));

    table.remove(7);
    assert!(table.is_stale(seen));
    let (topics, seen) = table.copy();
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].1.to_str(), Ok("eight"));
    assert_eq!(topics[0].0, 8);
    assert!(!table.is_stale(seen));
}

#[test]
fn do_receive_cb_calls_callback_for_subscribed_topic() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);

    let data = b"hello";
    let msg = QueuedMessage::new(&slot.mempool, 7, 1, data, false).unwrap();
    slot.queue(QueuedFrame::Message(msg));

    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];

    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, "to_topic");
    assert_eq!(records[0].1, "from_topic");
    assert_eq!(records[0].2, data);
}

/// `pending` counts the queues the stream thread handed over and the receive thread has not
/// taken: one per queue, however many flushes went into it, one less per queue taken.
#[test]
fn pending_counts_the_queues_waiting_for_the_receive_thread() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let cvar = ReceiveWake::new();
    let frame =
        |n| QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, n, b"m", false).unwrap());
    let pending = || peers.pending.load(Ordering::SeqCst);

    flush_received_messages(&slot, &mut Vec::new(), &cvar, &peers);
    assert_eq!(pending(), 0, "an empty batch is not a queue to take");

    let mut batch = vec![frame(1), frame(2)];
    flush_received_messages(&slot, &mut batch, &cvar, &peers);
    assert!(batch.is_empty());
    assert_eq!(pending(), 1);
    assert!(peers.has_pending());

    // Flushed again before the pass takes it: still one queue to take. Counted per flush, it
    // would stay at one for good after the pass: the queue is empty, nothing uncounts it.
    flush_received_messages(&slot, &mut vec![frame(3)], &cvar, &peers);
    assert_eq!(pending(), 1);

    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
    assert!(
        !peers.has_pending(),
        "the taken queue is not waited for again"
    );
    assert_eq!(pending(), 0);
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
    assert_eq!(pending(), 0, "an empty queue is nothing to wait for");

    // A queue nobody counted (put there without a flush) is taken and does not push the
    // count below zero.
    slot.queue(frame(4));
    let mut buff = vec![0u8; 16];
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
    assert_eq!(slot.state.lock().unwrap().messages.len(), 0);
    assert_eq!(pending(), 0);
    assert!(!peers.has_pending());

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
    assert_eq!(records.len(), 4);
}

/// The queue's allocation moves to the receive thread's batch and comes back with the next
/// pass: from the third pass on, the stream thread appends to an allocated queue.
#[test]
fn receive_pass_leaves_the_queue_allocation_with_the_slot() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let (mut buff, mut scratch, mut batch) = (vec![0u8; 16], Vec::new(), Vec::new());
    let no_internal = Arc::new(AtomicI32::new(-1));
    let is_close = Arc::new(AtomicBool::new(false));
    let queue_capacity = || slot.state.lock().unwrap().messages.capacity();

    for pass in 0..3u64 {
        if pass < 2 {
            assert_eq!(
                queue_capacity(),
                0,
                "pass {}: the slot holds an empty batch",
                pass
            );
        }
        {
            let mut state = slot.state.lock().unwrap();
            for n in [pass * 2, pass * 2 + 1] {
                slot.queue_locked(
                    &mut state,
                    QueuedFrame::Message(
                        QueuedMessage::new(&slot.mempool, 7, n, b"m", false).unwrap(),
                    ),
                );
            }
        }
        do_receive_cb(
            &peers,
            &mut peers.snapshot_with_gen(),
            &listener_topic,
            &mut topic_cache,
            &no_internal,
            &is_close,
            None,
            None,
            test_receive_cb,
            &mut buff,
            &mut scratch,
            &udata,
            None,
            &mut batch,
        );
        assert!(batch.is_empty());
    }
    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
    assert_eq!(records.len(), 6);
    assert!(
        queue_capacity() >= 2,
        "the allocation of the first pass is back with the slot"
    );
}

/// After a pass the receive thread's buffers give back what they grew to, emptied first:
/// `shrink_to` alone would keep a buffer that still holds the last message.
#[test]
fn large_buffers_are_released_after_a_pass() {
    let mut big: Vec<u8> = Vec::with_capacity(4 << 20);
    big.push(1);
    let mut small: Vec<u8> = Vec::with_capacity(64);
    small.push(1);
    let mut held: Vec<u8> = vec![0u8; 3 << 20];
    let mut drained: Vec<u8> = Vec::with_capacity(1 << 20);
    let small_before = small.capacity();

    release_large_buffers(
        &mut [&mut big, &mut small, &mut held, &mut drained],
        1024 * 1024,
    );

    assert_eq!((big.capacity(), big.len()), (1024 * 1024, 0));
    assert_eq!((small.capacity(), small.len()), (small_before, 1));
    assert_eq!(
        held.capacity(),
        1024 * 1024,
        "a buffer with data still in it is emptied: the next message fills it from empty"
    );
    assert_eq!(
        drained.capacity(),
        1024 * 1024,
        "an empty buffer keeps room for what it takes next"
    );

    release_large_buffers(&mut [&mut big, &mut drained], 0);

    assert_eq!((big.capacity(), drained.capacity()), (0, 0));
}

/// A pass over a large message grows the decode buffers; right after it they give the memory
/// back, not after the first small message of the next pass.
#[test]
fn receive_pass_releases_what_a_large_message_grew() {
    let _limits = settings::test_limits_lock();
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    // Incompressible noise up to its half: the compressed frame is as long, so both buffers
    // of the pass (the decoded payload, the compressed payload) grow past the kept room.
    let mut noise = Vec::with_capacity(3 << 20);
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    while noise.len() < noise.capacity() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        noise.extend_from_slice(&x.to_le_bytes());
    }
    let half = noise.len() / 2;
    noise[half..].fill(0);
    let cvar = ReceiveWake::new();
    flush_received_messages(
        &slot,
        &mut vec![QueuedFrame::Message(
            QueuedMessage::new(&slot.mempool, 7, 1, &noise, false).unwrap(),
        )],
        &cvar,
        &peers,
    );

    let (mut buff, mut scratch, mut batch) = (vec![0u8; 4096], Vec::new(), Vec::new());
    do_receive_cb(
        &peers,
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut topic_cache,
        &Arc::new(AtomicI32::new(-1)),
        &Arc::new(AtomicBool::new(false)),
        None,
        None,
        test_receive_cb,
        &mut buff,
        &mut scratch,
        &udata,
        None,
        &mut batch,
    );

    let keep = settings::LISTENER_DECODE_BUFFER_KEEP;
    assert!(
        buff.capacity() > keep && scratch.capacity() > keep,
        "the message grew both buffers: {} {}",
        buff.capacity(),
        scratch.capacity()
    );
    release_large_buffers(&mut [&mut buff, &mut scratch], keep);
    assert!(
        buff.capacity() <= keep && scratch.capacity() <= keep,
        "released after the pass: {} {}",
        buff.capacity(),
        scratch.capacity()
    );

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].2, noise);
}

/// The receive thread's copy of the topic table is by key, so a topic is found by halving;
/// a key nobody subscribed to is not found and costs no second copy.
#[test]
fn topic_cache_finds_topics_in_a_sorted_copy() {
    let listener_topic = topic_table(HashMap::from([
        (30, topic_cstring("c")),
        (10, topic_cstring("a")),
        (20, topic_cstring("b")),
        (-5, topic_cstring("z")),
    ]));
    let mut cache = TopicCache::new(&listener_topic);
    let keys: Vec<i32> = cache.topics.iter().map(|(key, _)| *key).collect();
    assert_eq!(keys, vec![-5, 10, 20, 30]);

    for (key, name) in [(10, "a"), (20, "b"), (30, "c"), (-5, "z")] {
        assert_eq!(
            cache.topic(&listener_topic, key).unwrap().to_str(),
            Ok(name)
        );
    }
    assert!(cache.topic(&listener_topic, 99).is_none());
    assert!(!cache.is_stale(&listener_topic));
}

#[test]
fn do_receive_cb_does_not_call_callback_for_unsubscribed_topic() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = TopicTable::default();
    let mut topic_cache = TopicCache::new(&listener_topic);

    let msg = QueuedMessage::new(&slot.mempool, 123, 1, b"hello", false).unwrap();
    slot.queue(QueuedFrame::Message(msg));

    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];

    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }

    assert!(records.is_empty());
}

#[test]
fn do_receive_cb_does_not_panic_on_nul_in_topics() {
    let slot = test_peer_slot("from\0topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = TopicTable::default();
    listener_topic.insert(7, "to\0topic");
    let mut topic_cache = TopicCache::new(&listener_topic);

    let msg = QueuedMessage::new(&slot.mempool, 7, 1, b"hello", false).unwrap();
    slot.queue(QueuedFrame::Message(msg));

    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];

    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }

    assert_eq!(records.len(), 1);
    // we fall back to empty strings on NUL
    assert_eq!(records[0].0, "");
    assert_eq!(records[0].1, "");
}

/// A subscribe that ran while an earlier `receive_cb` was executing is not in the copy the wake
/// started with, and the slot appended since is visited by the same `do_receive_cb` call: its
/// frame still goes to the new subscriber instead of the "not subscribed" drop.
#[test]
fn do_receive_cb_delivers_to_a_topic_subscribed_after_its_copy_was_taken() {
    fn peer_slot(connection_key: i32, topic: &str) -> Arc<PeerSlot> {
        PeerSlot::new(connection_key, topic)
    }
    let listener_topic = TopicTable::default();
    listener_topic.insert(1, "topic_a");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![peer_slot(77, "first")]));
    // The wake starts with its copy of the table, then the first slot's `receive_cb` runs.
    let mut topic_cache = TopicCache::new(&listener_topic);
    // While it runs: `subscribe("topic_b")`, and a new peer with a frame for the new subscriber.
    listener_topic.insert(2, "topic_b");
    let second = peer_slot(88, "second");
    let msg = QueuedMessage::new(&second.mempool, 2, 1, b"for the new subscriber", false).unwrap();
    second.queue(QueuedFrame::Message(msg));
    peers.push(second.clone());

    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    assert_eq!(
        records.len(),
        1,
        "delivered, not dropped as \"is not subscribed\""
    );
    assert_eq!(records[0].0, "topic_b");
    assert_eq!(records[0].1, "second");
    assert_eq!(records[0].2, b"for the new subscriber");
    assert_eq!(second.state.lock().unwrap().last_mess_num, 1);
    assert!(
        !topic_cache.is_stale(&listener_topic),
        "the copy is brought up to date"
    );

    // A topic nobody subscribed to is still dropped, with the same copy.
    let msg =
        QueuedMessage::new(&second.mempool, 3, 2, b"nobody subscribed to this", false).unwrap();
    second.queue(QueuedFrame::Message(msg));
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
    assert_eq!(unsafe { &*raw_mutex }.lock().unwrap().len(), 1);
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
}

#[test]
fn concurrent_producers_and_consumer_do_not_deadlock_and_deliver_all() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));

    let receive_thread_cvar = ReceiveWake::new();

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
            let (lock, cvar) = (&cvar_c.lock, &cvar_c.cvar);
            let mut started = lock.lock().unwrap();
            let has_pending = peers_c.has_pending();
            if !*started && !has_pending {
                let (s, _timeout) = cvar
                    .wait_timeout(started, Duration::from_millis(50))
                    .unwrap();
                started = s;
            }
            *started = false;
            drop(started);

            let no_internal = Arc::new(AtomicI32::new(-1));
            let is_close = Arc::new(AtomicBool::new(false));
            do_receive_cb(
                &peers_c,
                &mut peers_c.snapshot_with_gen(),
                &listener_topic_c,
                &mut TopicCache::new(&listener_topic_c),
                &no_internal,
                &is_close,
                None,
                None,
                test_receive_cb,
                &mut buff,
                &mut scratch,
                &udata,
                None,
                &mut Vec::new(),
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
                let msg = QueuedMessage::new(&slot_p.mempool, 7, number, b"x", false).unwrap();
                slot_p.queue(QueuedFrame::Message(msg));

                // Notify consumer.
                let (lock, cvar) = (&cvar_p.lock, &cvar_p.cvar);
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
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }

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
    let msg = Message::new(&mempool, 1, 7, 1, b"split-tcp", false).unwrap();
    let mut wire = Vec::new();
    assert!(msg.to_stream(&mempool, &mut wire));
    msg.free(&mempool);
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
                    FeedOutcome::Frame {
                        mem_pos,
                        mem_len,
                        header,
                    } => {
                        decoded = Some(Message::from_header(mem_pos, mem_len, header));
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
    decoded.free(&mempool);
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
        let key = db
            .register_sender_hello(&sender_name(i), "sender_under_test", "")
            .unwrap();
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
        crate::store::sqlite::Sqlite::new("listener_conns_test", ":memory:").unwrap(),
    ));
    ReadCtx {
        shared: Arc::new(ListenerShared {
            peers: PeerSlots::default(),
            receive_thread_cvar: ReceiveWake::new_raw(),
            listener_topic: TopicTable::default(),
            internal_topic_key: AtomicI32::new(-1),
            is_close: AtomicBool::new(false),
            is_stream_close: AtomicBool::new(false),
            test_name: String::new(),
        }),
        db,
        status_emitter: StatusEmitter::new(),
    }
}

#[cfg(feature = "sqlite")]
fn wire_frame(connection_key: i32, number: u64) -> Vec<u8> {
    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let msg = Message::new(&mempool, connection_key, 7, number, b"slot", false).unwrap();
    let mut wire = Vec::new();
    assert!(msg.to_stream(&mempool, &mut wire));
    msg.free(&mempool);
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
fn connect_and_send(
    addr: std::net::SocketAddr,
    connection_key: i32,
    number: u64,
) -> std::net::TcpStream {
    use std::io::Write;
    let mut client = std::net::TcpStream::connect(addr).unwrap();
    client.write_all(&hello_frame(connection_key)).unwrap();
    client
        .write_all(&wire_frame(connection_key, number))
        .unwrap();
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
        poll.registry()
            .register(&mut listener, SERVER, Interest::READABLE)
            .unwrap();
        let ctx = test_ctx();
        for key in keys {
            register_sender(&ctx, *key);
        }
        Self::from_ctx(ctx)
    }

    fn from_ctx(ctx: ReadCtx) -> Self {
        let poll = Poll::new().unwrap();
        let mut listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        poll.registry()
            .register(&mut listener, SERVER, Interest::READABLE)
            .unwrap();
        Harness {
            poll,
            listener,
            conns: Conns::default(),
            slots: Slots::default(),
            ctx,
        }
    }

    fn addr(&self) -> std::net::SocketAddr {
        self.listener.local_addr().unwrap()
    }

    /// Run the poll loop until `done` holds (panics after `budget`).
    fn pump_until_within(&mut self, budget: Duration, done: impl Fn(&Harness) -> bool) {
        let start = std::time::Instant::now();
        while !done(self) {
            assert!(start.elapsed() < budget, "pump_until timed out");
            self.pump_once();
        }
    }

    /// One turn of the stream thread's loop.
    fn pump_once(&mut self) {
        self.pump_events();
        self.conns.end_of_events();
    }

    /// The events of one poll, then the timed-out handshakes: the stream thread's loop short
    /// of its last line, so the tokens closed meanwhile are still not free.
    fn pump_events(&mut self) {
        let mut events = Events::with_capacity(16);
        self.poll
            .poll(&mut events, Some(Duration::from_millis(20)))
            .unwrap();
        for ev in events.iter() {
            match ev.token() {
                SERVER => self.conns.accept(&self.poll, &self.listener),
                token => {
                    self.conns.on_ready(
                        &self.poll,
                        token,
                        ev.is_read_closed(),
                        &self.ctx,
                        &mut self.slots,
                    );
                }
            }
        }
        self.conns.evict_expired_handshakes(&self.poll);
        self.check_half_open();
    }

    /// The handshake timeouts are looked for in the list of half-open connections, not through
    /// every connection: each one waiting for its hello or writing its ack is in the list, once,
    /// and nothing else is.
    fn check_half_open(&self) {
        let mut listed = self.conns.half_open.clone();
        listed.sort_unstable();
        let mut live: Vec<usize> = self
            .conns
            .slots
            .iter()
            .enumerate()
            .filter(|(_, conn)| {
                matches!(
                    conn,
                    Some(Conn::AwaitingHello { .. }) | Some(Conn::WritingAck { .. })
                )
            })
            .map(|(ix, _)| ix)
            .collect();
        live.sort_unstable();
        live.dedup();
        assert_eq!(
            listed, live,
            "half-open connections: the list and the connections went apart"
        );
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
                e.state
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

/// The receive thread reads a slot's "queued" flag before it takes the slot's lock: the flag is
/// up exactly while the queue is not empty, through flushes and passes.
#[test]
fn queued_flag_follows_the_queue_through_flushes_and_passes() {
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];
    let cvar = ReceiveWake::new();
    let flagged = || slot.has_messages.load(Ordering::Acquire);
    let queued = || slot.state.lock().unwrap().messages.len();

    assert!(!flagged(), "a new slot has nothing queued");
    for frame_no in 1..=3u64 {
        let mut flush = vec![QueuedFrame::Message(
            QueuedMessage::new(&slot.mempool, 7, frame_no, b"m", false).unwrap(),
        )];
        flush_received_messages(&slot, &mut flush, &cvar, &peers);
        assert!(
            flush.is_empty(),
            "flush {}: the queue took the frames with their buffer",
            frame_no
        );
        assert_eq!(
            (queued(), flagged(), peers.has_pending()),
            (1, true, true),
            "flush {}",
            frame_no
        );
        call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
        assert_eq!(
            (queued(), flagged(), peers.has_pending()),
            (0, false, false),
            "pass {}",
            frame_no
        );
    }
    // A flag left up over an empty queue is let down by the pass that comes for it.
    slot.has_messages.store(true, Ordering::Release);
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);
    assert!(!flagged(), "a pass over an empty queue lets the flag down");
    unsafe {
        drop(Box::from_raw(raw_mutex));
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
    assert_ne!(
        second.local_addr().unwrap().port(),
        first.local_addr().unwrap().port()
    );
    h.pump_until(|h| h.conns.len() == 2 && h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));
    second.write_all(&wire_frame(42, 2)).unwrap();
    h.pump_until(|h| h.received(42).len() == 2);

    // Tail written to the old TCP after the new one is bound: the slot cursor filters
    // what the new TCP already delivered.
    first.write_all(&wire_frame(42, 2)).unwrap();
    first.write_all(&wire_frame(42, 3)).unwrap();
    h.pump_until(|h| h.received(42).last() == Some(&3));
    assert_eq!(h.received(42), vec![1, 2, 3]);
    assert_eq!(h.ctx.shared.peers.snapshot().len(), 1);

    // Old TCP closes; the slot and the new TCP stay.
    drop(first);
    h.pump_until(|h| h.conns.len() == 1);

    let _other = connect_and_send(addr, 7, 1);
    h.pump_until(|h| h.received(7).len() == 1);
    let p = h.ctx.shared.peers.lock().unwrap();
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
    h.pump_until(|h| h.conns.is_empty());
    assert_eq!(h.received(42), vec![1], "the foreign frame is not queued");
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut byte = [0u8; 1];
    assert_eq!(
        peer.read(&mut byte).expect("EOF"),
        0,
        "the connection is closed by the listener"
    );

    // The cursor stayed at 1: the next frame of the right slot is 3, 2 was never taken.
    let mut again = connect_and_send(h.addr(), 42, 1);
    h.pump_until(|h| h.conns.len() == 1 && !h.received(42).is_empty());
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
        h.poll
            .poll(&mut events, Some(Duration::from_millis(50)))
            .unwrap();
        for ev in &events {
            match ev.token() {
                SERVER => h.conns.accept(&h.poll, &h.listener),
                token => {
                    h.conns
                        .on_ready(&h.poll, token, ev.is_read_closed(), &h.ctx, &mut h.slots)
                }
            }
        }
    }
    assert_eq!(read_hello_ack(&mut peer).result, HelloResult::BadVersion);
    assert!(h.conns.is_empty());
}

/// The table is not cut below its capacity, lists the internal channel first and then the
/// topics by key; a table larger than the socket buffers is written whole.
#[cfg(feature = "sqlite")]
#[test]
fn hello_ack_lists_internal_channel_first_and_is_written_whole() {
    const INTERNAL: i32 = 2506;
    let ctx = test_ctx();
    ctx.shared
        .internal_topic_key
        .store(INTERNAL, Ordering::Relaxed);
    {
        let mut topics = ctx.shared.listener_topic.lock();
        for key in (100..100 + crate::hello::HELLO_ACK_TOPICS_MAX as i32).rev() {
            topics.insert(
                key,
                Arc::new(CString::new(format!("topic_{}", key)).unwrap()),
            );
        }
    }
    let ack = hello_ack(77, &ctx);
    assert_eq!(ack.len(), crate::hello::HELLO_ACK_TOPICS_MAX);
    assert!(!ack.truncated);
    assert_eq!(
        ack.topics[0].0, INTERNAL,
        "the internal channel comes first"
    );
    let rest: Vec<i32> = ack.topics[1..].iter().map(|(key, _)| *key).collect();
    assert!(
        rest.windows(2).all(|pair| pair[0] < pair[1]),
        "the rest is sorted by key"
    );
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
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "the ack is not drained"
        );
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
        sin_addr: libc::in_addr {
            s_addr: u32::from_be_bytes([127, 0, 0, 1]).to_be(),
        },
        ..unsafe { std::mem::zeroed() }
    };
    let rc = unsafe {
        libc::connect(
            fd,
            &peer as *const libc::sockaddr_in as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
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
        h.ctx
            .shared
            .listener_topic
            .lock()
            .insert(1000 + key as i32, topic_cstring(&format!("topic_{}", key)));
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
        conn.set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        conn.write_all(&[0, 0, 0]).unwrap();
        silent.push(conn);
    }
    h.pump_until(|h| h.conns.writing_acks == 1 && h.conns.awaiting_count == 2);
    assert_eq!(h.conns.len(), 3);

    let past = std::time::Instant::now()
        - Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS + 100);
    let expire = |h: &mut Harness, hellos: usize, acks: usize| {
        let (mut seen_hello, mut seen_ack) = (0usize, 0usize);
        for conn in h.conns.live_mut() {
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
    assert_eq!(h.conns.len(), 2);
    assert_eq!(h.conns.awaiting_count, 1, "one hello still waits");
    assert_eq!(
        h.conns.writing_acks, 1,
        "the ack being written is not a timed-out hello"
    );
    assert!(
        h.conns.next_handshake_timeout().is_some(),
        "the rest still has its deadline"
    );

    expire(&mut h, 2, 0);
    assert_eq!(h.conns.len(), 1);
    assert_eq!((h.conns.awaiting_count, h.conns.writing_acks), (0, 1));
    assert!(matches!(
        h.conns.live().next(),
        Some(Conn::WritingAck { .. })
    ));
    assert!(
        h.conns.next_handshake_timeout().is_some(),
        "the ack deadline is kept"
    );

    expire(&mut h, 2, 1);
    assert!(h.conns.is_empty());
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
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    break
                }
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
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the poll thread is not held by the ack"
    );
    assert!(h.conns.live().all(|c| matches!(c, Conn::WritingAck { .. })));
    assert_eq!(h.received(42).len(), 0);
    assert!(h
        .conns
        .next_handshake_timeout()
        .is_some_and(|t| t <= Duration::from_millis(settings::HELLO_ACK_WRITE_TIMEOUT_MS)));

    // The peer drains the ack while the loop answers its writability: the connection is
    // bound once the whole table is out, then it reads what comes next.
    let mut writer = peer.try_clone().unwrap();
    let reader = std::thread::spawn(move || read_hello_ack(&mut peer));
    h.pump_until(|h| h.conns.len() == 1 && h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));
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
    let deadline = h
        .conns
        .next_handshake_timeout()
        .expect("a stuck hello-ack arms the poll timeout");
    assert!(
        deadline > Duration::ZERO && deadline <= limit,
        "the stuck ack is the nearest handshake deadline, got {:?}",
        deadline
    );
    let started = std::time::Instant::now();
    h.pump_until_within(limit + Duration::from_secs(3), |h| h.conns.is_empty());
    assert!(
        started.elapsed() >= limit,
        "the connection is given the whole timeout"
    );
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
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ) =>
            {
                break
            }
            other => panic!("expected a closed connection, got {:?}", other),
        };
        taken += n;
    }
    let whole = crate::hello::ack_frame_len(400);
    assert!(
        taken < whole,
        "the ack was cut: {} bytes of {}",
        taken,
        whole
    );
}

/// A new session starts from the ack in the store, on a slot that has seen nothing yet.
#[cfg(feature = "sqlite")]
#[test]
fn start_session_lifts_a_fresh_cursor_to_the_stored_ack() {
    let ctx = test_ctx();
    let slot = PeerSlot::new(42, "s");
    assert!(ctx
        .db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(42, 0, 7)
        .unwrap());

    assert!(matches!(start_session(&slot, &ctx), SessionStart::Ready));

    assert_eq!(slot.cursor.load(Ordering::Relaxed), 7);
    let s = slot.state.lock().unwrap();
    assert_eq!((s.last_mess_num, s.last_mess_num_saved), (7, 7));
    drop(s);
    // The cursor only goes up on a ready session: a stored ack behind it is a reset, where
    // the slot follows the store.
    ctx.db
        .lock()
        .unwrap()
        .set_last_mess_number_from_listener(42, 0, 3)
        .unwrap();
    assert!(matches!(
        start_session(&slot, &ctx),
        SessionStart::StoreReset
    ));
    assert_eq!(slot.cursor.load(Ordering::Relaxed), 3);
    let s = slot.state.lock().unwrap();
    assert_eq!((s.last_mess_num, s.last_mess_num_saved), (3, 3));
}

/// A store reset drops the queued frames on the stream thread: the receive thread is not left
/// waiting for the queue that is gone.
#[cfg(feature = "sqlite")]
#[test]
fn store_reset_stops_waiting_for_the_dropped_queue() {
    let ctx = test_ctx();
    let slot = PeerSlot::new(42, "s");
    flush_received_messages(
        &slot,
        &mut vec![QueuedFrame::Message(
            QueuedMessage::new(&slot.mempool, 7, 1, b"m", false).unwrap(),
        )],
        &ctx.shared.receive_thread_cvar,
        &ctx.shared.peers,
    );
    assert!(ctx.shared.peers.has_pending());
    assert!(slot.has_messages.load(Ordering::Acquire));
    // The listener saved ack 2, then the sender cleared its store (stored ack is 0 again).
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 2;
        s.last_mess_num_saved = 2;
    }

    assert!(matches!(
        start_session(&slot, &ctx),
        SessionStart::StoreReset
    ));

    assert!(!ctx.shared.peers.has_pending());
    assert!(slot.state.lock().unwrap().messages.is_empty());
    assert!(
        !slot.has_messages.load(Ordering::Acquire),
        "the receive thread is not sent for the dropped queue"
    );
}

/// More frames than one flush, read in one event: the flushes into one queue are waited for
/// as one, and the pass that takes the queue leaves nothing to wait for.
#[cfg(feature = "sqlite")]
#[test]
fn burst_over_one_flush_is_waited_for_once() {
    use std::io::Write;
    let mut h = Harness::with_senders(&[42]);
    h.ctx.shared.listener_topic.insert(7, "to_topic");
    let mut peer = connect_and_send(h.addr(), 42, 1);
    let total = settings::LISTENER_RECEIVE_FLUSH_BATCH as u64 + 5;
    for n in 2..=total {
        peer.write_all(&wire_frame(42, n)).unwrap();
    }
    h.pump_until(|h| h.received(42).len() == total as usize);
    let pending = || h.ctx.shared.peers.pending.load(Ordering::SeqCst);
    assert_eq!(pending(), 1, "one queue, however many flushes filled it");

    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut topic_cache = TopicCache::new(&h.ctx.shared.listener_topic);
    let (mut buff, mut scratch, mut batch) = (vec![0u8; 16], Vec::new(), Vec::new());
    call_do_receive_cb_ctx(
        &h.ctx,
        &mut topic_cache,
        &udata,
        &mut buff,
        &mut scratch,
        &mut batch,
    );
    assert_eq!(h.received(42).len(), 0);
    assert!(!h.ctx.shared.peers.has_pending());
    call_do_receive_cb_ctx(
        &h.ctx,
        &mut topic_cache,
        &udata,
        &mut buff,
        &mut scratch,
        &mut batch,
    );
    assert_eq!(
        pending(),
        0,
        "the next pass over empty queues counts nothing"
    );

    let records = unsafe { &*raw_mutex }.lock().unwrap().clone();
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
    assert_eq!(records.len(), total as usize);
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
        let mut s = h.slots.entries[&42].state.lock().unwrap();
        s.last_mess_num = 2;
        s.last_mess_num_saved = 2;
    }

    // Restarted sender numbers from 1: the old session's TCP and queue are dropped.
    let _new = connect_and_send(h.addr(), 42, 1);
    h.pump_until(|h| h.received(42) == vec![1]);
    assert_eq!(h.conns.len(), 1);
    let s = h.slots.entries[&42].state.lock().unwrap();
    assert_eq!((s.epoch, s.last_mess_num, s.last_mess_num_saved), (1, 0, 0));
    assert_eq!(h.slots.entries[&42].cursor.load(Ordering::Relaxed), 1);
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
    let slot = PeerSlot::new(42, "s");
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 7;
        s.last_mess_num_saved = 5;
    }
    ctx.shared.peers.push(slot.clone());
    let is_close = Arc::new(AtomicBool::new(false));
    update_last_mess_number(
        &ctx.shared.peers,
        &mut ctx.shared.peers.snapshot_with_gen(),
        &ctx.db,
        &ctx.status_emitter,
        &is_close,
    );
    assert!(slot.state.lock().unwrap().store_reset);
    assert_eq!(
        ctx.db
            .lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap(),
        3
    );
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

/// A closed TCP's poll token goes to the next accepted TCP — only once the events of its
/// poll are worked through, so a stale event of that poll does not read as the new TCP's.
#[cfg(feature = "sqlite")]
#[test]
fn closed_connection_token_is_reused_after_the_events() {
    use std::io::Write;
    let mut h = Harness::with_senders(&[42, 43, 44]);
    let gone = connect_and_send(h.addr(), 42, 1);
    let _kept = connect_and_send(h.addr(), 43, 10);
    h.pump_until(|h| h.received(42) == vec![1] && h.received(43) == vec![10]);
    let gone_ix = h
        .conns
        .slots
        .iter()
        .position(|c| matches!(c, Some(Conn::Bound { slot, .. }) if slot.connection_key == 42))
        .unwrap();
    assert_eq!(h.conns.accepted, 2);

    drop(gone);
    let start = std::time::Instant::now();
    while h.conns.len() == 2 {
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "the closed TCP is still held"
        );
        h.pump_events();
    }
    assert_eq!(
        h.conns.freed,
        vec![gone_ix],
        "the closed TCP's token waits for the end of the events"
    );
    assert!(h.conns.free.is_empty());
    // A stale event of the same poll still names the closed TCP: nothing is on its token.
    h.conns
        .on_ready(&h.poll, mio::Token(gone_ix), true, &h.ctx, &mut h.slots);
    assert_eq!(h.conns.len(), 1);
    assert_eq!(
        h.conns.freed,
        vec![gone_ix],
        "the stale event does not free the token twice"
    );

    h.pump_once();
    assert_eq!(h.conns.free, vec![gone_ix]);
    let mut third = connect_and_send(h.addr(), 44, 5);
    h.pump_until(|h| h.received(44).last() == Some(&5));
    assert_eq!(h.conns.len(), 2);
    assert!(h.conns.free.is_empty());
    assert_eq!(h.conns.accepted, 3);
    third.write_all(&wire_frame(44, 6)).unwrap();
    h.pump_until(|h| h.received(44).last() == Some(&6));
    assert_eq!(h.received(44), vec![5, 6]);
    assert_eq!(
        h.conns.slots.len(),
        2,
        "the new TCP took the closed one's token, no new one"
    );

    drop((_kept, third));
    h.pump_until(|h| h.conns.is_empty());
    assert_eq!(h.conns.len(), 0);
    assert_eq!(
        (h.conns.free.len(), h.conns.freed.len()),
        (2, 0),
        "every token is free for the next TCP"
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn connection_closed_mid_header_is_dropped() {
    use std::io::Write;
    let mut h = Harness::new();
    let mut client = std::net::TcpStream::connect(h.addr()).unwrap();
    client.write_all(&[0, 0, 0]).unwrap();
    h.pump_until(|h| h.conns.len() == 1);
    assert!(
        h.conns
            .live()
            .all(|c| matches!(c, Conn::AwaitingHello { .. })),
        "partial hello frame waits unbound"
    );

    drop(client);
    h.pump_until(|h| h.conns.is_empty());
    assert!(
        h.ctx.shared.peers.snapshot().is_empty(),
        "no slot for an unidentified peer"
    );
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
    h.pump_until(|h| h.conns.accepted == 1 && h.conns.is_empty());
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
    assert!(
        h.ctx.shared.peers.snapshot().is_empty(),
        "no peer for a rejected hello"
    );
    assert_eq!(h.conns.awaiting_count, 0);
}

#[cfg(feature = "sqlite")]
#[test]
fn hello_registers_an_unknown_sender_and_answers_with_its_key() {
    use crate::hello::HelloResult;
    use std::ffi::CString;
    use std::io::Write;
    let mut h = Harness::new();
    h.ctx
        .shared
        .listener_topic
        .lock()
        .insert(7, Arc::new(CString::new("topic7").unwrap()));

    // Nothing is known about this sender: its hello is what registers it.
    let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
    peer.write_all(&hello_frame(1)).unwrap();
    h.pump_until(|h| h.conns.len() == 1 && h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));

    let key = h
        .ctx
        .db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .register_sender_hello(&sender_name(1), "sender_under_test", "")
        .unwrap();
    assert_eq!(h.slots.entries.len(), 1, "one slot for the sender");
    assert!(h.slots.entries.contains_key(&key));
    assert_eq!(h.ctx.shared.peers.snapshot().len(), 1);
    let ack = read_hello_ack(&mut peer);
    assert_eq!(ack.result, HelloResult::Ok);
    assert_eq!(ack.key, key, "the ack names the key the slot is bound to");
    assert_eq!(ack.name(), "listener_conns_test");
    assert_eq!(ack.topics, vec![(7, "topic7".to_string())]);

    // Reconnect from another port: same sender, same key, same slot.
    let mut again = std::net::TcpStream::connect(h.addr()).unwrap();
    again.write_all(&hello_frame(1)).unwrap();
    h.pump_until(|h| h.conns.len() == 2 && h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));
    assert_eq!(read_hello_ack(&mut again).key, key);
    assert_eq!(h.slots.entries.len(), 1, "a reconnect reuses the slot");
    assert_eq!(h.ctx.shared.peers.snapshot().len(), 1);
}

#[cfg(feature = "sqlite")]
#[test]
fn store_error_on_hello_registration_closes_connection_without_slot() {
    use std::io::Read;
    let dir = std::env::temp_dir().join(format!("liner_listener_hello_err_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("store.db");
    let ctx = ReadCtx {
        shared: Arc::new(ListenerShared {
            peers: PeerSlots::default(),
            receive_thread_cvar: ReceiveWake::new_raw(),
            listener_topic: TopicTable::default(),
            internal_topic_key: AtomicI32::new(-1),
            is_close: AtomicBool::new(false),
            is_stream_close: AtomicBool::new(false),
            test_name: String::new(),
        }),
        db: Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("listener_conns_test", db_path.to_str().unwrap())
                .unwrap(),
        )),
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
    h.pump_until(|h| h.conns.accepted == 1 && h.conns.is_empty());
    assert_eq!(
        read_hello_ack(&mut peer).result,
        crate::hello::HelloResult::StoreError
    );
    peer.set_read_timeout(Some(Duration::from_millis(20)))
        .unwrap();
    let mut buf = [0u8; 16];
    let closed = match peer.read(&mut buf[..]) {
        Ok(0) => true,
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
        other => panic!("expected EOF after the store-error ack, got {:?}", other),
    };
    assert!(closed);

    assert!(
        h.slots.entries.is_empty(),
        "no slot when the hello registration fails"
    );
    assert!(
        h.ctx.shared.peers.snapshot().is_empty(),
        "no peer when the hello registration fails"
    );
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
    silent
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    silent.write_all(&[0, 0, 0]).unwrap();
    h.pump_until(|h| h.conns.len() == 2);
    assert_eq!(h.conns.awaiting_count, 1);

    let timeout = h
        .conns
        .next_handshake_timeout()
        .expect("awaiting-key timeout");
    assert!(timeout <= Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS));

    // Backdate accepted_at past the handshake limit to avoid a 10 s wall-clock wait.
    let expired = std::time::Instant::now()
        - Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS + 100);
    for conn in h.conns.live_mut() {
        if let Conn::AwaitingHello { accepted_at, .. } = conn {
            *accepted_at = expired;
        }
    }
    assert_eq!(h.conns.next_handshake_timeout(), Some(Duration::ZERO));

    h.conns.evict_expired_handshakes(&h.poll);

    assert_eq!(h.conns.len(), 1, "only the bound connection should remain");
    assert_eq!(
        h.conns.awaiting_count, 0,
        "evicted handshakes must decrement awaiting_count"
    );
    assert!(h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));
    assert!(h.conns.next_handshake_timeout().is_none());

    let mut buf = [0u8; 8];
    let closed = match silent.read(&mut buf) {
        Ok(0) => true,
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
        other => panic!(
            "expected EOF or ConnectionReset for evicted peer, got {:?}",
            other
        ),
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
    probe
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    probe.write_all(b"GET").unwrap();
    h.pump_until(|h| h.conns.len() == 2);
    assert_eq!(h.conns.awaiting_count, 1);

    probe.write_all(b" / HTTP/1.1KEY!").unwrap();
    h.pump_until(|h| h.conns.len() == 1);

    assert!(h.conns.live().all(|c| matches!(c, Conn::Bound { .. })));
    assert_eq!(
        h.conns.awaiting_count, 0,
        "dropped handshake must release its slot"
    );
    assert!(
        h.conns.next_handshake_timeout().is_none(),
        "dropped handshake must not arm handshake timeout"
    );

    let mut buf = [0u8; 8];
    let closed = match probe.read(&mut buf) {
        Ok(0) => true,
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => true,
        other => panic!(
            "expected EOF or ConnectionReset for a wrong-size first frame, got {:?}",
            other
        ),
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
        h.pump_until(|h| h.conns.accepted >= accepted);
    }
    assert_eq!(
        h.conns.len(),
        256,
        "awaiting-key connections must be capped at 256"
    );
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
    clients
        .last_mut()
        .unwrap()
        .write_all(&hello_then_frame)
        .unwrap();
    h.pump_until(|h| h.received(42) == vec![1]);
    assert_eq!(h.conns.awaiting_count, 255);
}

#[cfg(feature = "sqlite")]
#[test]
fn awaiting_key_count_decrements_on_peer_drop() {
    let mut h = Harness::new();
    let peer = std::net::TcpStream::connect(h.addr()).unwrap();
    h.pump_until(|h| h.conns.len() == 1);
    assert_eq!(h.conns.awaiting_count, 1);

    // Close before the hello frame is complete: the drop must decrement awaiting_count.
    drop(peer);
    h.pump_until(|h| h.conns.is_empty());
    assert_eq!(h.conns.awaiting_count, 0);
    assert!(h.conns.next_handshake_timeout().is_none());
}

/// The stream thread reads through one buffer of `LISTENER_READ_BUFFER_SIZE`: a frame longer
/// than that arrives in several `read(2)` calls and is assembled whole, with the frames around
/// it intact.
#[cfg(feature = "sqlite")]
#[test]
fn read_conn_assembles_a_frame_longer_than_the_read_buffer() {
    use std::io::Write;
    // Neighbouring tests lower `max_message_size` for the whole process while they run.
    let _limits = settings::test_limits_lock();

    fn raw_wire_frame(number_mess: u64, payload: &[u8]) -> Vec<u8> {
        let body_len = (8 + 4 + 4 + 1 + 4 + payload.len()) as u32;
        let mut out = Vec::with_capacity(4 + body_len as usize);
        out.extend_from_slice(&body_len.to_be_bytes());
        out.extend_from_slice(&number_mess.to_be_bytes());
        out.extend_from_slice(&42i32.to_be_bytes());
        out.extend_from_slice(&7i32.to_be_bytes());
        out.push(0u8);
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    let big = vec![b'Z'; crate::settings::LISTENER_READ_BUFFER_SIZE * 3 + 123];
    assert!(settings::max_message_size() > big.len());
    let mut h = Harness::with_senders(&[42]);
    let mut s = std::net::TcpStream::connect(h.addr()).unwrap();
    s.write_all(&hello_frame(42)).unwrap();
    s.write_all(&raw_wire_frame(1, b"before")).unwrap();
    s.write_all(&raw_wire_frame(2, &big)).unwrap();
    s.write_all(&raw_wire_frame(3, b"after")).unwrap();

    h.pump_until(|h| h.received(42).len() == 3);
    assert_eq!(h.received(42), vec![1, 2, 3]);

    let slot = h
        .ctx
        .shared
        .peers
        .snapshot()
        .iter()
        .find(|p| p.connection_key == 42)
        .unwrap()
        .clone();
    let messages = &slot.state.lock().unwrap().messages;
    let QueuedFrame::Message(second) = &messages[1] else {
        panic!("frame 2 is a message")
    };
    let (mut out, mut scratch) = (Vec::new(), Vec::new());
    let len = second
        .get_data(&slot.mempool, &mut out, &mut scratch)
        .expect("payload");
    assert_eq!(len, big.len());
    assert_eq!(out, big);
}

/// A half-open connection leaves the list of them by every way it is closed: an ack that
/// cannot be written at once, an ack that fails on writability, the reset of its slot.
#[cfg(feature = "sqlite")]
#[test]
fn closed_half_open_connections_leave_the_list() {
    use std::os::fd::AsRawFd;

    /// Closing `peer` after this resets the connection instead of shutting it down.
    fn reset(peer: &mut std::net::TcpStream) {
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        let rc = unsafe {
            libc::setsockopt(
                peer.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                &linger as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::linger>() as u32,
            )
        };
        assert_eq!(rc, 0);
    }

    /// Connect and let the harness accept the connection: the peer's socket.
    fn accepted(h: &mut Harness) -> std::net::TcpStream {
        let peer = std::net::TcpStream::connect(h.addr()).unwrap();
        h.pump_until_within(Duration::from_secs(2), |h| !h.conns.half_open.is_empty());
        peer
    }

    fn awaiting_ix(h: &Harness) -> usize {
        (0..h.conns.slots.len())
            .find(|&ix| matches!(h.conns.slots[ix], Some(Conn::AwaitingHello { .. })))
            .expect("the connection is accepted")
    }

    /// Put the accepted connection back as one whose ack goes out on writability.
    fn to_writing_ack(h: &mut Harness, ix: usize, wire: Vec<u8>, slot: Option<Arc<PeerSlot>>) {
        let Some(Conn::AwaitingHello { tcp, .. }) = h.conns.slots[ix].take() else {
            panic!("awaiting hello")
        };
        h.conns.awaiting_count -= 1;
        h.conns.writing_acks += 1;
        h.conns.slots[ix] = Some(Conn::WritingAck {
            tcp,
            slot,
            wire,
            sent: 0,
            deadline: std::time::Instant::now() + Duration::from_secs(1),
        });
    }

    let mut h = Harness::with_senders(&[42]);
    let shared = h.ctx.shared.clone();
    let slot_of_42 = || {
        shared
            .peers
            .snapshot()
            .iter()
            .find(|p| p.connection_key == 42)
            .cloned()
    };

    // The hello is good, but the peer reset the connection before its ack was written.
    let mut peer = accepted(&mut h);
    let ix = awaiting_ix(&h);
    let Some(Conn::AwaitingHello {
        tcp,
        accepted_at,
        mut buf,
        ..
    }) = h.conns.slots[ix].take()
    else {
        panic!("awaiting hello")
    };
    buf[..].copy_from_slice(&hello_frame(42));
    h.conns.slots[ix] = Some(Conn::AwaitingHello {
        tcp,
        accepted_at,
        buf,
        filled: hello::HELLO_FRAME_LEN,
    });
    reset(&mut peer);
    drop(peer);
    std::thread::sleep(Duration::from_millis(50));
    h.conns
        .on_ready(&h.poll, Token(ix), false, &h.ctx, &mut h.slots);
    assert!(
        slot_of_42().is_some(),
        "the hello was accepted: its ack is what closed the connection"
    );
    assert!(h.conns.slots[ix].is_none() && h.conns.awaiting_count == 0);
    assert!(
        h.conns.half_open.is_empty(),
        "an ack that failed at once leaves the list"
    );
    h.conns.end_of_events();

    // An ack left for writability, and the peer reset the connection meanwhile.
    let mut peer = accepted(&mut h);
    let ix = awaiting_ix(&h);
    to_writing_ack(&mut h, ix, hello_frame(42), slot_of_42());
    assert_eq!(h.conns.half_open.len(), 1);
    reset(&mut peer);
    drop(peer);
    std::thread::sleep(Duration::from_millis(50));
    h.conns
        .on_ready(&h.poll, Token(ix), false, &h.ctx, &mut h.slots);
    let closed = h.conns.slots[ix].is_none() && h.conns.writing_acks == 0;
    assert!(
        closed && h.conns.half_open.is_empty(),
        "an ack that failed on writability leaves the list"
    );
    h.conns.end_of_events();

    // The sender's store was reset: its old connections are closed where they are.
    let _peer = accepted(&mut h);
    let ix = awaiting_ix(&h);
    to_writing_ack(&mut h, ix, hello_frame(42), slot_of_42());
    h.conns.close_slot(&h.poll, 42);
    let closed = h.conns.slots[ix].is_none() && h.conns.writing_acks == 0;
    assert!(
        closed && h.conns.half_open.is_empty(),
        "an ack closed with its slot leaves the list"
    );
    h.conns.end_of_events();
}

/// A frame of a length the wire does not allow, or a body of the ping length that is not a
/// ping, is reported by `read_conn` once per frame and outside the pool lock: the log callback
/// may go back into a sender that takes the same pool.
#[cfg(feature = "sqlite")]
#[test]
fn read_conn_reports_a_refused_length_once_without_the_pool_lock() {
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    static UNDER_LOCK: AtomicBool = AtomicBool::new(false);
    static ZERO_LENGTH_LINES: AtomicUsize = AtomicUsize::new(0);
    static TOO_SHORT_LINES: AtomicUsize = AtomicUsize::new(0);
    static OVERSIZED_LINES: AtomicUsize = AtomicUsize::new(0);
    static NOT_A_PING_LINES: AtomicUsize = AtomicUsize::new(0);
    static OVERRUN_LINES: AtomicUsize = AtomicUsize::new(0);
    static OTHER_LINES: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        // The log callback is global: lines of other tests come here from their threads.
        static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
            const { std::cell::Cell::new(None) };
    }

    extern "C" fn on_log(msg: *const i8, udata: *mut libc::c_void) {
        if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
            return;
        }
        let shared = unsafe { &*(udata as *const Arc<ListenerShared>) };
        let line = unsafe { std::ffi::CStr::from_ptr(msg) }
            .to_string_lossy()
            .into_owned();
        let counter = match line.as_str() {
            l if l.contains("invalid bytestream length: 0") => &ZERO_LENGTH_LINES,
            l if l.contains("invalid bytestream length: 20") => &TOO_SHORT_LINES,
            l if l.contains(&format!(
                "invalid bytestream length: {} ",
                crate::settings::max_message_size() + 1
            )) =>
            {
                &OVERSIZED_LINES
            }
            l if l.contains("message too short") => &NOT_A_PING_LINES,
            l if l.contains("message payload overruns alloc") => &OVERRUN_LINES,
            _ => &OTHER_LINES,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // The line is logged on this thread, so a pool still taken here is taken by `read_conn`.
        let pool_taken = shared
            .peers
            .snapshot()
            .iter()
            .any(|slot| slot.mempool.try_lock().is_err());
        if pool_taken {
            UNDER_LOCK.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));
    // Neighbouring tests read frames of the default size limit while they run.
    let _limits = settings::test_limits_lock();
    UNDER_LOCK.store(false, std::sync::atomic::Ordering::SeqCst);
    for counter in [
        &ZERO_LENGTH_LINES,
        &TOO_SHORT_LINES,
        &OVERSIZED_LINES,
        &NOT_A_PING_LINES,
        &OVERRUN_LINES,
        &OTHER_LINES,
    ] {
        counter.store(0, std::sync::atomic::Ordering::SeqCst);
    }
    struct MaxSizeGuard(usize);
    impl Drop for MaxSizeGuard {
        fn drop(&mut self) {
            settings::set_max_message_size(self.0);
        }
    }
    let max = settings::max_message_size();
    settings::set_max_message_size(1024);
    let _max = MaxSizeGuard(max);
    // A length past `max_message_size`.
    let oversized_len = (crate::settings::max_message_size() + 1) as u32;
    let mut h = Harness::with_senders(&[42, 43, 44, 45, 46, 47]);
    let shared = h.ctx.shared.clone();
    crate::log::set_log_cb(
        Some(on_log),
        UData(std::ptr::from_ref(&shared) as *mut libc::c_void),
    );
    let _restore = RestoreLogCb;

    let mut s = std::net::TcpStream::connect(h.addr()).unwrap();
    s.write_all(&hello_frame(42)).unwrap();
    s.write_all(&0u32.to_be_bytes()).unwrap();
    let mut short = (20u32).to_be_bytes().to_vec();
    short.extend_from_slice(&1u64.to_be_bytes());
    short.extend_from_slice(&43i32.to_be_bytes());
    short.extend_from_slice(&7i32.to_be_bytes());
    short.push(0u8);
    let mut s2 = std::net::TcpStream::connect(h.addr()).unwrap();
    s2.write_all(&hello_frame(43)).unwrap();
    s2.write_all(&short).unwrap();
    let mut s3 = std::net::TcpStream::connect(h.addr()).unwrap();
    s3.write_all(&hello_frame(44)).unwrap();
    // Its length arrives on its own, before any byte of its number.
    s3.write_all(&oversized_len.to_be_bytes()).unwrap();
    for _ in 0..5 {
        h.pump_once();
    }
    s3.write_all(&1u64.to_be_bytes()).unwrap();
    s3.write_all(&44i32.to_be_bytes()).unwrap();
    s3.write_all(&7i32.to_be_bytes()).unwrap();
    s3.write_all(&[0u8]).unwrap();
    // The same frame whole in one piece: reported by the read that took it to the end.
    let mut joined = oversized_len.to_be_bytes().to_vec();
    joined.extend_from_slice(&1u64.to_be_bytes());
    joined.resize(4 + oversized_len as usize, 0u8);
    let mut s4 = std::net::TcpStream::connect(h.addr()).unwrap();
    s4.write_all(&hello_frame(45)).unwrap();
    s4.write_all(&joined).unwrap();
    // A body of the ping length whose magic is not a ping's: a data frame is never that short.
    let mut s5 = std::net::TcpStream::connect(h.addr()).unwrap();
    s5.write_all(&hello_frame(46)).unwrap();
    let mut not_a_ping = (hello::PING_BODY_LEN as u32).to_be_bytes().to_vec();
    not_a_ping.resize(4 + hello::PING_BODY_LEN, 0u8);
    s5.write_all(&not_a_ping).unwrap();
    // The least frame a message has, its payload length pointing far past its end.
    let mut s6 = std::net::TcpStream::connect(h.addr()).unwrap();
    s6.write_all(&hello_frame(47)).unwrap();
    let mut overrun = (crate::message::HEADER_LEN as u32 + std::mem::size_of::<u32>() as u32)
        .to_be_bytes()
        .to_vec();
    overrun.extend_from_slice(&1u64.to_be_bytes());
    overrun.extend_from_slice(&47i32.to_be_bytes());
    overrun.extend_from_slice(&7i32.to_be_bytes());
    overrun.push(0u8);
    overrun.extend_from_slice(&9999u32.to_be_bytes());
    s6.write_all(&overrun).unwrap();

    h.pump_until_within(Duration::from_secs(5), |_| {
        ZERO_LENGTH_LINES.load(std::sync::atomic::Ordering::SeqCst) > 0
            && TOO_SHORT_LINES.load(std::sync::atomic::Ordering::SeqCst) > 0
            && OVERSIZED_LINES.load(std::sync::atomic::Ordering::SeqCst) >= 2
            && NOT_A_PING_LINES.load(std::sync::atomic::Ordering::SeqCst) > 0
            && OVERRUN_LINES.load(std::sync::atomic::Ordering::SeqCst) > 0
    });
    // More turns of the loop: a closed connection is reported no second time.
    for _ in 0..20 {
        h.pump_once();
    }
    let load = |c: &AtomicUsize| c.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        (
            load(&ZERO_LENGTH_LINES),
            load(&TOO_SHORT_LINES),
            load(&OVERSIZED_LINES),
            load(&NOT_A_PING_LINES),
            load(&OVERRUN_LINES)
        ),
        (1, 1, 2, 1, 1),
        "each refused frame is reported once"
    );
    assert_eq!(
        load(&OTHER_LINES),
        0,
        "a refused length raises no other line"
    );
    assert!(
        !UNDER_LOCK.load(std::sync::atomic::Ordering::SeqCst),
        "a line was logged while a pool was taken"
    );
}

/// The receive callback runs inside the user-callback flag, like `status_cb` and `log_cb`:
/// stop, delete and the callback setters are refused from it. The flag is cleared on return.
#[test]
fn do_receive_cb_runs_the_receive_callback_inside_the_user_callback_flag() {
    static INSIDE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    extern "C" fn flag_probe_cb(
        _: *const i8,
        _: *const i8,
        _: *const u8,
        _: usize,
        _: *mut libc::c_void,
    ) {
        if crate::status::in_user_callback() {
            INSIDE.fetch_add(1, Ordering::SeqCst);
        }
    }

    assert!(!crate::status::in_user_callback());
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let mut buff = vec![0u8; 16];
    let mut flush = vec![QueuedFrame::Message(
        QueuedMessage::new(&slot.mempool, 7, 1, b"a frame", false).unwrap(),
    )];
    let cvar = ReceiveWake::new();
    flush_received_messages(&slot, &mut flush, &cvar, &peers);

    let no_internal = Arc::new(AtomicI32::new(-1));
    let is_close = Arc::new(AtomicBool::new(false));
    let mut scratch = Vec::new();
    do_receive_cb(
        &peers,
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut topic_cache,
        &no_internal,
        &is_close,
        None,
        None,
        flag_probe_cb,
        &mut buff,
        &mut scratch,
        &UData::null(),
        None,
        &mut Vec::new(),
    );

    assert_eq!(
        INSIDE.load(Ordering::SeqCst),
        1,
        "the receive callback must run inside the flag"
    );
    assert!(
        !crate::status::in_user_callback(),
        "flag must be cleared after the callback returns"
    );
}

/// A frame of a slot's queue is unpacked and its refusal reported outside the pool lock: the
/// log callback may go back into a sender that takes the same pool.
#[test]
fn do_receive_cb_reports_a_damaged_frame_without_the_pool_lock() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    static UNDER_LOCK: AtomicBool = AtomicBool::new(false);
    static DECOMPRESS_LINES: AtomicUsize = AtomicUsize::new(0);
    static OVERRUN_LINES: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        // The log callback is global: lines of other tests come here from their threads.
        static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
            const { std::cell::Cell::new(None) };
    }

    extern "C" fn on_log(msg: *const i8, udata: *mut libc::c_void) {
        if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
            return;
        }
        let slot = unsafe { &*(udata as *const PeerSlot) };
        let line = unsafe { std::ffi::CStr::from_ptr(msg) }
            .to_string_lossy()
            .into_owned();
        if line.contains("decompress") {
            DECOMPRESS_LINES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        if line.contains("payload overruns alloc") {
            OVERRUN_LINES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        // The line is logged on this thread, so a pool still taken here is taken by the decode.
        if slot.mempool.try_lock().is_err() {
            UNDER_LOCK.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));
    let slot = test_peer_slot("from_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("to_topic"))]));
    let mut topic_cache = TopicCache::new(&listener_topic);
    let (udata_ptr, raw_mutex) = make_udata_ptr();
    let udata = unsafe { udata_from_ptr(udata_ptr) };
    let mut buff = vec![0u8; 16];
    let cvar = ReceiveWake::new();
    crate::log::set_log_cb(
        Some(on_log),
        UData(std::ptr::from_ref(&*slot) as *mut libc::c_void),
    );
    let _restore = RestoreLogCb;

    // Two plain frames made out to be damaged ones: the first with the compressed flag over
    // plain bytes, the second with a payload length past its frame.
    let mut not_zstd =
        QueuedMessage::new(&slot.mempool, 7, 1, b"not a zstd stream", false).unwrap();
    not_zstd.flags |= crate::message::COMPRESS;
    let mut overrun = QueuedMessage::new(&slot.mempool, 7, 2, b"another frame", false).unwrap();
    overrun.payload_len = u32::MAX;
    let mut flush = vec![
        QueuedFrame::Message(not_zstd),
        QueuedFrame::Message(overrun),
    ];
    flush_received_messages(&slot, &mut flush, &cvar, &peers);
    call_do_receive_cb(&peers, &listener_topic, &mut topic_cache, &mut buff, &udata);

    let load = |c: &AtomicUsize| c.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        (load(&DECOMPRESS_LINES), load(&OVERRUN_LINES)),
        (1, 1),
        "each damaged frame is reported once"
    );
    assert!(
        !UNDER_LOCK.load(std::sync::atomic::Ordering::SeqCst),
        "a line was logged while the pool was taken"
    );
    unsafe {
        drop(Box::from_raw(raw_mutex));
    }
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
        let s =
            String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(data, size) }).into_owned();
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
    s.write_all(&raw_wire_frame(4, 42, 7, &vec![b'X'; 2048]))
        .unwrap();

    h.pump_until(|h| {
        let peers = h.ctx.shared.peers.lock().unwrap();
        peers
            .iter()
            .any(|p| p.connection_key == 42 && p.state.lock().unwrap().messages.len() >= 4)
    });

    // read_conn must have queued DroppedOversized(#4) without advancing DB/slot cursor yet.
    assert_eq!(
        h.ctx
            .db
            .lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap_or(0),
        0,
        "read_conn must not advance DB cursor before receive_thread delivers #1..#3"
    );
    let slot = h
        .ctx
        .shared
        .peers
        .snapshot()
        .iter()
        .find(|p| p.connection_key == 42)
        .unwrap()
        .clone();
    {
        let st = slot.state.lock().unwrap();
        assert_eq!(st.last_mess_num, 0);
        assert_eq!(st.messages.len(), 4);
        assert!(matches!(
            st.messages[3],
            QueuedFrame::DroppedOversized { number_mess: 4 }
        ));
    }

    // Now run do_receive_cb stopping right after #1: DB cursor must stay at #1, not #4.
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("rx_topic"))]));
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
        &h.ctx.shared.peers,
        &mut h.ctx.shared.peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &no_internal,
        &is_close,
        Some(&h.ctx.db),
        None,
        stop_on_first_cb,
        &mut buff,
        &mut scratch,
        &udata,
        None,
        &mut Vec::new(),
    );

    assert_eq!(*stop_ctx.received.lock().unwrap(), vec!["m1".to_string()]);
    assert_eq!(slot.state.lock().unwrap().last_mess_num, 1);
    assert!(
        h.ctx
            .db
            .lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap_or(0)
            <= 1,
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
    h.ctx
        .shared
        .internal_topic_key
        .store(internal_key, Ordering::Relaxed);

    let make_frame = |ck: i32, topic_key: i32, number: u64, at_least_once: bool| {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, ck, topic_key, number, b"p", at_least_once).unwrap();
        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        msg.free(&mempool);
        wire
    };

    let mut peer = std::net::TcpStream::connect(h.addr()).unwrap();
    // Best-effort internal event with a high number must not advance the ack cursor
    // or cause a subsequent lower-numbered app message to be dropped.
    peer.write_all(&hello_frame(10)).unwrap();
    peer.write_all(&make_frame(10, internal_key, 100, false))
        .unwrap();
    peer.write_all(&make_frame(10, 1, 5, false)).unwrap();
    h.pump_until(|h| h.received(10) == vec![100, 5]);

    let mut topics: HashMap<i32, Arc<CString>> = HashMap::new();
    topics.insert(
        internal_key,
        Arc::new(CString::new("__#internal_channel").unwrap()),
    );
    topics.insert(1, Arc::new(CString::new("app").unwrap()));
    let listener_topic = topic_table(topics);

    extern "C" fn noop_cb(
        _to: *const libc::c_char,
        _from: *const libc::c_char,
        _data: *const u8,
        _dsize: usize,
        _udata: *mut libc::c_void,
    ) {
    }

    let is_close = Arc::new(AtomicBool::new(false));
    let mut buff_data = Vec::new();
    let mut decomp_scratch = Vec::new();
    do_receive_cb(
        &h.ctx.shared.peers,
        &mut h.ctx.shared.peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &h.ctx.shared.internal_topic_key,
        &is_close,
        None,
        None,
        noop_cb,
        &mut buff_data,
        &mut decomp_scratch,
        &UData::null(),
        None,
        &mut Vec::new(),
    );

    let slot = h.ctx.shared.peers.snapshot()[0].clone();
    assert_eq!(slot.state.lock().unwrap().last_mess_num, 5);

    // Durable internal event (e.g. subscribed/unsubscribed, at_least_once = true)
    // must advance the ack cursor in both read_conn (replay filter) and do_receive_cb.
    peer.write_all(&make_frame(10, internal_key, 100, true))
        .unwrap();
    h.pump_until(|h| h.received(10) == vec![100]);
    do_receive_cb(
        &h.ctx.shared.peers,
        &mut h.ctx.shared.peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &h.ctx.shared.internal_topic_key,
        &is_close,
        None,
        None,
        noop_cb,
        &mut buff_data,
        &mut decomp_scratch,
        &UData::null(),
        None,
        &mut Vec::new(),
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
        h.slots.entries[&10].cursor.load(Ordering::Relaxed),
        2,
        "a ping is no message: the replay cursor belongs to the data frames alone"
    );
}

/// The store errors of the listener reach the log callback after the store lock is released:
/// a getter of the client called from the callback (`pending_count` and the like) takes the
/// same lock, and held by the thread that reports the error it is never released.
#[cfg(feature = "sqlite")]
#[test]
fn listener_store_errors_reach_log_cb_without_the_store_lock() {
    use crate::store::sqlite::Sqlite;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    static STORE_FREE: AtomicBool = AtomicBool::new(true);
    static LOG_LINES: AtomicUsize = AtomicUsize::new(0);
    // The log callback is one for the whole process, and the tests run in parallel: a line of
    // another test's thread says nothing about this test's store.
    thread_local! {
        static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
            const { std::cell::Cell::new(None) };
    }

    extern "C" fn lock_store_from_log_cb(_msg: *const i8, udata: *mut libc::c_void) {
        if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
            return;
        }
        let db = unsafe { &*(udata as *const Arc<Mutex<dyn Store>>) };
        LOG_LINES.fetch_add(1, Ordering::SeqCst);
        if db.try_lock().is_err() {
            STORE_FREE.store(false, Ordering::SeqCst);
        }
    }

    let _hook_lock = crate::log::test_log_hook_lock();
    OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));

    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir =
        std::env::temp_dir().join(format!("liner_log_cb_lock_{}_{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("store.db");
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        Sqlite::new("log_cb_lock_test", db_path.to_str().unwrap()).unwrap(),
    ));
    // Declared after `db`, the `udata` of the hook: on unwind the hook is cleared first.
    let _restore = RestoreLogCb;
    let db_ptr = crate::UData((&db as *const Arc<Mutex<dyn Store>>) as *mut libc::c_void);
    crate::log::set_log_cb(Some(lock_store_from_log_cb), db_ptr);
    let ctx = ReadCtx {
        shared: Arc::new(ListenerShared {
            peers: PeerSlots::default(),
            receive_thread_cvar: ReceiveWake::new_raw(),
            listener_topic: TopicTable::default(),
            internal_topic_key: AtomicI32::new(-1),
            is_close: AtomicBool::new(false),
            is_stream_close: AtomicBool::new(false),
            test_name: String::new(),
        }),
        db: db.clone(),
        status_emitter: StatusEmitter::new(),
    };
    let lines = |step: &str| {
        assert!(
            STORE_FREE.load(Ordering::SeqCst),
            "log_cb ran while the thread reporting the store error held the store lock ({step})"
        );
    };

    // The stored ack cannot be written.
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute("DROP TABLE conn_mess_number", [])
        .unwrap();
    let slot = PeerSlot::new(42, "s");
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 7;
        s.last_mess_num_saved = 5;
    }
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot]));
    let open = Arc::new(AtomicBool::new(false));
    update_last_mess_number(
        &peers,
        &mut peers.snapshot_with_gen(),
        &db,
        &ctx.status_emitter,
        &open,
    );
    lines("update_last_mess_number");

    // The stored ack cannot be read at the start of a session.
    assert!(matches!(
        start_session(&PeerSlot::new(43, ""), &ctx),
        SessionStart::StoreError
    ));
    lines("start_session");

    // The sender cannot be registered by its hello.
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute_batch("DROP TABLE conn_sender")
        .unwrap();
    let mut h = Harness::from_ctx(ctx);
    let _peer = connect_and_send(h.addr(), 43, 1);
    h.pump_until(|h| h.conns.accepted == 1 && h.conns.is_empty());
    lines("attach");
    assert!(
        LOG_LINES.load(Ordering::SeqCst) >= 3,
        "the three store errors were not logged ({})",
        LOG_LINES.load(Ordering::SeqCst)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "sqlite")]
#[test]
fn update_last_mess_number_reports_a_store_error_without_the_store_lock() {
    use crate::store::sqlite::Sqlite;
    use std::sync::atomic::AtomicBool;

    static STORE_FREE: AtomicBool = AtomicBool::new(false);

    // What a getter of the client does from `status_cb` (`pending_count` and the like): it
    // takes the store lock. Held by the thread that reports the error, it is never released.
    extern "C" fn lock_store_from_status_cb(
        _kind: libc::c_int,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        let db = unsafe { &*(udata as *const Arc<Mutex<dyn Store>>) };
        STORE_FREE.store(db.try_lock().is_ok(), Ordering::SeqCst);
    }

    let db_path = std::env::temp_dir().join(format!(
        "liner_status_lock_test_{}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&db_path);
    let db_str = db_path.to_str().unwrap().to_string();
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        Sqlite::new("status_lock_test", &db_str).unwrap(),
    ));
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute("DROP TABLE conn_mess_number", []).unwrap();
    }

    let slot = PeerSlot::new(42, "s");
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 7;
        s.last_mess_num_saved = 5;
    }
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot]));

    let emitter = StatusEmitter::new();
    emitter.set_callback(
        Some(lock_store_from_status_cb),
        UData(&db as *const Arc<Mutex<dyn Store>> as *mut libc::c_void),
    );

    let open = Arc::new(AtomicBool::new(false));
    update_last_mess_number(&peers, &mut peers.snapshot_with_gen(), &db, &emitter, &open);
    assert!(
        STORE_FREE.load(Ordering::SeqCst),
        "status_cb ran while the thread reporting the store error held the store lock"
    );

    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_str));
    let _ = std::fs::remove_file(format!("{}-shm", db_str));
}

#[cfg(feature = "sqlite")]
#[test]
fn update_last_mess_number_skips_status_callback_when_closed() {
    use crate::store::sqlite::Sqlite;
    use std::sync::atomic::AtomicUsize;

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

    let slot = PeerSlot::new(42, "s");
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 7;
        s.last_mess_num_saved = 5;
    }
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot]));

    let calls = AtomicUsize::new(0);
    let emitter = StatusEmitter::new();
    emitter.set_callback(
        Some(count_status_cb),
        UData(&calls as *const AtomicUsize as *mut libc::c_void),
    );

    let closed = Arc::new(AtomicBool::new(true));
    update_last_mess_number(
        &peers,
        &mut peers.snapshot_with_gen(),
        &db,
        &emitter,
        &closed,
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let open = Arc::new(AtomicBool::new(false));
    update_last_mess_number(&peers, &mut peers.snapshot_with_gen(), &db, &emitter, &open);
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
            let m = QueuedMessage::new(&slot.mempool, 7, num, b"payload", true).unwrap();
            slot.queue_locked(&mut st, QueuedFrame::Message(m));
        }
    }
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let mut topics = HashMap::new();
    topics.insert(7, topic_cstring("app"));
    let listener_topic = topic_table(topics);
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
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &no_internal,
        &is_close,
        None,
        None,
        stop_on_first_cb,
        &mut buff,
        &mut scratch,
        &udata,
        None,
        &mut Vec::new(),
    );

    assert_eq!(ctx.calls.load(Ordering::SeqCst), 1);
    assert_eq!(slot.state.lock().unwrap().last_mess_num, 1);
}

#[cfg(feature = "sqlite")]
#[test]
fn listener_drop_from_receive_cb_does_not_panic_self_join() {
    use crate::store::sqlite::Sqlite;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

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
        None,
        StatusEmitter::new(),
    )
    .unwrap();
    *ctx.listener.lock().unwrap() = Some(listener);

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let mut wire = hello_frame(77);
    for num in 1..=3 {
        let msg = Message::new(&mempool, 77, topic_key, num, b"hi", false).unwrap();
        assert!(msg.to_stream(&mempool, &mut wire));
        msg.free(&mempool);
    }
    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    peer.write_all(&wire).unwrap();

    let start = std::time::Instant::now();
    while !ctx.done.load(Ordering::SeqCst) && start.elapsed() < Duration::from_secs(3) {
        thread::sleep(Duration::from_millis(10));
    }
    thread::sleep(Duration::from_millis(50));
    assert!(
        ctx.done.load(Ordering::SeqCst),
        "receive_cb should complete without self-join panic"
    );
    assert_eq!(
        ctx.calls.load(Ordering::SeqCst),
        1,
        "remaining frames in batch must not be delivered after drop"
    );
    assert!(ctx.listener.lock().unwrap().is_none());
}

#[cfg(feature = "sqlite")]
#[test]
fn listener_drop_from_callback_skips_status_callback_on_final_flush_error() {
    use crate::store::sqlite::Sqlite;
    use std::io::Write;
    use std::sync::atomic::AtomicUsize;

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
        None,
        emitter,
    )
    .unwrap();
    *ctx.listener.lock().unwrap() = Some(listener);

    let mempool = Arc::new(Mutex::new(Mempool::new()));
    let msg = Message::new(&mempool, 77, topic_key, 1, b"hi", true).unwrap();
    let mut wire = hello_frame(77);
    assert!(msg.to_stream(&mempool, &mut wire));
    msg.free(&mempool);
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
    let slot = PeerSlot::new(42, "tx_topic");
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));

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

    let cvar = ReceiveWake::new();
    let mut batch = vec![
        QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 1, b"m1", true).unwrap()),
        QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 2, b"m2", true).unwrap()),
    ];
    flush_received_messages(&slot, &mut batch, &cvar, &peers);
    assert!(peers.has_pending());

    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("rx_topic"))]));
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
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &internal_key,
        &is_close,
        None,
        None,
        cb_collect,
        &mut buff,
        &mut decomp,
        &UData((&seen as *const Mutex<Vec<String>>) as *mut libc::c_void),
        None,
        &mut Vec::new(),
    );

    assert_eq!(
        *seen.lock().unwrap(),
        vec!["m1".to_string(), "m2".to_string()]
    );
    assert_eq!(
        slot.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_mess_num,
        2
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn poisoned_peers_and_slot_state_recover_session_and_ack() {
    let ctx = test_ctx();
    register_sender(&ctx, 42);
    let peers_p = ctx.shared.clone();
    assert!(thread::spawn(move || {
        let _g = peers_p.peers.lock().unwrap();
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
    assert!(ctx.shared.peers.is_poisoned());
    assert!(ctx.db.is_poisoned());

    let mut slots = Slots::default();
    let hello = crate::hello::Hello::new(&sender_name(42), "sender_under_test", "", 42).unwrap();
    let (slot, start) = slots.attach(&hello, &ctx).expect("registered sender");
    assert!(matches!(start, SessionStart::Ready));
    assert_eq!(ctx.shared.peers.snapshot().len(), 1);

    let slot_p = slot.clone();
    assert!(thread::spawn(move || {
        let _g = slot_p.state.lock().unwrap();
        panic!("poison slot.state");
    })
    .join()
    .is_err());
    assert!(slot.state.is_poisoned());

    let start2 = start_session(&slot, &ctx);
    assert!(matches!(start2, SessionStart::Ready));

    {
        let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        st.last_mess_num = 5;
    }
    let is_close = Arc::new(AtomicBool::new(false));
    update_last_mess_number(
        &ctx.shared.peers,
        &mut ctx.shared.peers.snapshot_with_gen(),
        &ctx.db,
        &ctx.status_emitter,
        &is_close,
    );
    assert_eq!(
        slot.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_mess_num_saved,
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
        None,
        StatusEmitter::new(),
    )
    .expect("Listener::new");

    let cvar_p = listener.shared.clone();
    assert!(thread::spawn(move || {
        let _g = cvar_p.receive_thread_cvar.lock.lock().unwrap();
        panic!("poison receive_thread_cvar");
    })
    .join()
    .is_err());
    assert!(listener.shared.receive_thread_cvar.lock.is_poisoned());

    receive_thread_notify(&listener.shared.receive_thread_cvar);
    thread::sleep(Duration::from_millis(80));
    assert!(
        listener.is_alive.load(Ordering::Acquire),
        "receive_thread must stay alive with poisoned receive_thread_cvar"
    );

    listener.shared.is_close.store(true, Ordering::Release);
    receive_thread_notify(&listener.shared.receive_thread_cvar);
    let handle = listener.receive_thread.take().expect("receive_thread");
    assert!(
        handle.join().is_ok(),
        "receive_thread must exit cleanly without panicking"
    );
}

#[test]
fn do_receive_cb_drops_oversized_zstd_advances_cursor_and_emits_status() {
    use crate::status::LNR_LISTENER_STORE_ERROR;
    use std::ffi::{CStr, CString};

    struct MaxSizeGuard(usize);
    impl Drop for MaxSizeGuard {
        fn drop(&mut self) {
            settings::set_max_message_size(self.0);
        }
    }

    let _limit_lock = settings::test_limits_lock();
    let _guard = MaxSizeGuard(settings::max_message_size());

    // Compress a payload larger than compress_threshold while limit is still large; wire size is tiny.
    let slot = PeerSlot::new(11, "");
    let m1 = QueuedMessage::new(&slot.mempool, 7, 1, b"ok1", false).unwrap();
    let big = vec![0u8; settings::compress_threshold() + 2048];
    let m2 = QueuedMessage::new(&slot.mempool, 7, 2, &big, true).unwrap();
    let m3 = QueuedMessage::new(&slot.mempool, 7, 3, b"ok3", false).unwrap();
    // Trailing dropped frame ensures the cursor advances on the dropped frame itself,
    // not merely because of a following valid message.
    let m4 = QueuedMessage::new(&slot.mempool, 7, 4, &big, true).unwrap();
    {
        let mut st = slot.state.lock().unwrap();
        slot.queue_locked(&mut st, QueuedFrame::Message(m1));
        slot.queue_locked(&mut st, QueuedFrame::Message(m2));
        slot.queue_locked(&mut st, QueuedFrame::Message(m3));
        slot.queue_locked(&mut st, QueuedFrame::Message(m4));
    }

    // Now lower max_message_size below decompressed length of m2.
    assert!(settings::set_max_message_size(1024));

    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let mut topic_map = HashMap::new();
    topic_map.insert(7, Arc::new(CString::new("listener_drop_zstd").unwrap()));
    let listener_topic = topic_table(topic_map);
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
        let msg = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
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
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &internal_key,
        &is_close,
        None,
        Some(&emitter),
        cb_collect,
        &mut buff,
        &mut decomp,
        &UData((&received as *const Mutex<Vec<String>>) as *mut libc::c_void),
        None,
        &mut Vec::new(),
    );

    assert_eq!(
        *received.lock().unwrap(),
        vec!["ok1".to_string(), "ok3".to_string()]
    );
    assert_eq!(slot.state.lock().unwrap().last_mess_num, 4);
    let st_list = statuses.lock().unwrap();
    assert_eq!(
        st_list.len(),
        2,
        "expected 2 dropped-frame statuses, got {:?}",
        *st_list
    );
    assert_eq!(st_list[0].0, LNR_LISTENER_STORE_ERROR);
    assert!(
        st_list[0].1.contains("#2"),
        "unexpected status msg: {}",
        st_list[0].1
    );
    assert_eq!(st_list[1].0, LNR_LISTENER_STORE_ERROR);
    assert!(
        st_list[1].1.contains("#4"),
        "unexpected status msg: {}",
        st_list[1].1
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn oversized_wire_frame_advances_cursor_emits_status_and_allows_subsequent_delivery() {
    use crate::status::LNR_LISTENER_STORE_ERROR;
    use std::ffi::CStr;
    use std::io::Write;
    use std::net::TcpStream;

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
        let msg = unsafe { CStr::from_ptr(message) }
            .to_string_lossy()
            .into_owned();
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
        None,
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
        bad.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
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
        assert!(
            closed,
            "a first frame that is not a hello must close the connection"
        );
    }
    assert!(
        received.lock().unwrap().is_empty(),
        "nothing may be delivered"
    );
    assert!(
        statuses.lock().unwrap().is_empty(),
        "no status for a dropped handshake"
    );
    assert!(
        db.lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap_or(0)
            < 2
    );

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
        let saved = db
            .lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap_or(0);
        if saved >= 6 && received.lock().unwrap().len() >= 2 && statuses.lock().unwrap().len() >= 3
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
    assert_eq!(
        db.lock()
            .unwrap()
            .get_last_mess_number_for_listener(42)
            .unwrap(),
        6
    );
    {
        let st = statuses.lock().unwrap();
        assert_eq!(
            st.len(),
            3,
            "expected 3 dropped-frame statuses, got {:?}",
            *st
        );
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
        let s =
            String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(data, size) }).into_owned();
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
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot.clone()]));
    let listener_topic = topic_table(HashMap::from([(7, topic_cstring("rx_topic"))]));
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
        slot.queue_locked(
            &mut st,
            QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 1, b"m1", true).unwrap()),
        );
        slot.queue_locked(
            &mut st,
            QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 2, b"m2", true).unwrap()),
        );
        slot.queue_locked(
            &mut st,
            QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 3, b"m3", true).unwrap()),
        );
        slot.queue_locked(&mut st, QueuedFrame::DroppedOversized { number_mess: 4 });
        st.epoch
    };

    do_receive_cb(
        &peers,
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &no_internal,
        &is_close,
        Some(&db),
        None,
        stop_on_first_cb,
        &mut buff,
        &mut scratch,
        &udata,
        None,
        &mut Vec::new(),
    );

    assert_eq!(*ctx.received.lock().unwrap(), vec!["m1".to_string()]);
    {
        let st = slot.state.lock().unwrap();
        assert_eq!(
            st.last_mess_num, 1,
            "cursor must not jump to #4 on mid-batch stop"
        );
        assert!(
            st.messages.is_empty(),
            "remaining queued frames must be drained"
        );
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
        slot.queue_locked(
            &mut st,
            QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 2, b"m2", true).unwrap()),
        );
        slot.queue_locked(
            &mut st,
            QueuedFrame::Message(QueuedMessage::new(&slot.mempool, 7, 3, b"m3", true).unwrap()),
        );
        slot.queue_locked(&mut st, QueuedFrame::DroppedOversized { number_mess: 4 });
    }

    do_receive_cb(
        &peers,
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut TopicCache::new(&listener_topic),
        &no_internal,
        &is_close,
        Some(&db),
        None,
        stop_on_first_cb,
        &mut buff,
        &mut scratch,
        &udata,
        None,
        &mut Vec::new(),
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

#[cfg(test)]
pub(crate) struct ListenerPanicInjectGuard(&'static ListenerInjectSet, String);

#[cfg(test)]
impl Drop for ListenerPanicInjectGuard {
    fn drop(&mut self) {
        if let Some(m) = self.0.get() {
            m.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.1);
        }
    }
}

#[cfg(test)]
fn inject_listener_for(set: &'static ListenerInjectSet, name: &str) -> ListenerPanicInjectGuard {
    let owned = name.to_owned();
    set.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(owned.clone());
    ListenerPanicInjectGuard(set, owned)
}

#[cfg(test)]
pub(crate) fn test_inject_listener_stream_panic(name: &str) -> ListenerPanicInjectGuard {
    inject_listener_for(&INJECT_LISTENER_STREAM_PANIC, name)
}

#[cfg(test)]
pub(crate) fn test_inject_listener_recv_panic(name: &str) -> ListenerPanicInjectGuard {
    inject_listener_for(&INJECT_LISTENER_RECV_PANIC, name)
}

#[cfg(test)]
pub(crate) fn test_inject_listener_poll_err(name: &str) -> ListenerPanicInjectGuard {
    inject_listener_for(&INJECT_LISTENER_POLL_ERR, name)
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
#[cfg(feature = "sqlite")]
#[test]
/// A store error of the listener paths that write to the store reaches `log_cb` after the
/// store lock with no status deferral left on the thread: a status the log callback raises
/// is delivered at once, from inside the log callback, not queued for a deferral that may
/// belong to a thread which never drains it.
fn status_raised_by_log_cb_in_listener_store_errors_is_delivered_at_once() {
    use crate::store::sqlite::Sqlite;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct RestoreLogCb;
    impl Drop for RestoreLogCb {
        fn drop(&mut self) {
            crate::log::clear_log_cb();
        }
    }

    struct Ctx {
        emitter: StatusEmitter,
        in_log: AtomicBool,
        log_calls: AtomicUsize,
        status_total: AtomicUsize,
        status_during_log: AtomicUsize,
    }
    unsafe impl Sync for Ctx {}

    extern "C" fn on_status(
        kind: libc::c_int,
        _topic: *const libc::c_char,
        _peer: *const libc::c_char,
        _message: *const libc::c_char,
        udata: *mut libc::c_void,
    ) {
        if kind != 999 {
            return;
        }
        let ctx = unsafe { &*(udata as *const Ctx) };
        ctx.status_total.fetch_add(1, Ordering::SeqCst);
        if ctx.in_log.load(Ordering::SeqCst) {
            ctx.status_during_log.fetch_add(1, Ordering::SeqCst);
        }
    }

    extern "C" fn on_log(_msg: *const i8, udata: *mut libc::c_void) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        ctx.log_calls.fetch_add(1, Ordering::SeqCst);
        ctx.in_log.store(true, Ordering::SeqCst);
        ctx.emitter.emit(999, "probe4", "", "raised_from_log_cb");
        ctx.in_log.store(false, Ordering::SeqCst);
    }

    let _hook_lock = crate::log::test_log_hook_lock();

    let nanos = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("liner_probe4_{}_{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("store.db");
    let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
        Sqlite::new("probe4_test", db_path.to_str().unwrap()).unwrap(),
    ));

    let emitter = StatusEmitter::new();
    let state = Box::new(Ctx {
        emitter: emitter.clone(),
        in_log: AtomicBool::new(false),
        log_calls: AtomicUsize::new(0),
        status_total: AtomicUsize::new(0),
        status_during_log: AtomicUsize::new(0),
    });
    // Declared after `state`, the `udata` of both callbacks: on unwind they are cleared first.
    let _restore = RestoreLogCb;
    let udata_ptr = (&*state as *const Ctx) as *mut libc::c_void;
    emitter.set_callback(Some(on_status), UData(udata_ptr));
    crate::log::set_log_cb(Some(on_log), UData(udata_ptr));

    let read_ctx = ReadCtx {
        shared: Arc::new(ListenerShared {
            peers: PeerSlots::default(),
            receive_thread_cvar: ReceiveWake::new_raw(),
            listener_topic: TopicTable::default(),
            internal_topic_key: AtomicI32::new(-1),
            is_close: AtomicBool::new(false),
            is_stream_close: AtomicBool::new(false),
            test_name: String::new(),
        }),
        db: db.clone(),
        status_emitter: emitter.clone(),
    };

    let check_step = |step: &str, prev_logs: usize, prev_total: usize, prev_during: usize| {
        let d_logs = state.log_calls.load(Ordering::SeqCst) - prev_logs;
        let d_total = state.status_total.load(Ordering::SeqCst) - prev_total;
        let d_during = state.status_during_log.load(Ordering::SeqCst) - prev_during;
        assert!(d_logs >= 1, "{step}: log_cb was not invoked");
        assert_eq!(
            d_during, d_total,
            "{step}: every status raised in log_cb is delivered at once, inside it"
        );
        assert!(
            d_total >= 1,
            "{step}: status raised in log_cb was never delivered"
        );
    };

    // 1. update_last_mess_number
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute("DROP TABLE conn_mess_number", [])
        .unwrap();
    let slot = PeerSlot::new(42, "s");
    {
        let mut s = slot.state.lock().unwrap();
        s.last_mess_num = 7;
        s.last_mess_num_saved = 5;
    }
    let peers: PeerList = Arc::new(PeerSlots::from_slots(vec![slot]));
    let open = Arc::new(AtomicBool::new(false));
    let (pl, pt, pd) = (
        state.log_calls.load(Ordering::SeqCst),
        state.status_total.load(Ordering::SeqCst),
        state.status_during_log.load(Ordering::SeqCst),
    );
    update_last_mess_number(
        &peers,
        &mut peers.snapshot_with_gen(),
        &db,
        &read_ctx.status_emitter,
        &open,
    );
    check_step("update_last_mess_number", pl, pt, pd);

    // 2. start_session
    let (pl, pt, pd) = (
        state.log_calls.load(Ordering::SeqCst),
        state.status_total.load(Ordering::SeqCst),
        state.status_during_log.load(Ordering::SeqCst),
    );
    assert!(matches!(
        start_session(&PeerSlot::new(43, ""), &read_ctx),
        SessionStart::StoreError
    ));
    check_step("start_session", pl, pt, pd);

    // 3. attach
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute_batch("DROP TABLE conn_sender")
        .unwrap();
    let (pl, pt, pd) = (
        state.log_calls.load(Ordering::SeqCst),
        state.status_total.load(Ordering::SeqCst),
        state.status_during_log.load(Ordering::SeqCst),
    );
    let mut h = Harness::from_ctx(read_ctx);
    let _peer = connect_and_send(h.addr(), 43, 1);
    h.pump_until(|h| h.conns.accepted == 1 && h.conns.is_empty());
    check_step("attach", pl, pt, pd);

    crate::log::clear_log_cb();
    drop(h);
    drop(state);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn do_receive_cb_routes_internal_handler_without_user_cb_guard() {
    struct Ctx {
        internal_payloads: Mutex<Vec<Vec<u8>>>,
        internal_in_user_cb: Mutex<Vec<bool>>,
        user_payloads: Mutex<Vec<Vec<u8>>>,
        user_in_user_cb: Mutex<Vec<bool>>,
    }

    fn internal_cb(data: &[u8], udata: *mut libc::c_void) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        ctx.internal_in_user_cb
            .lock()
            .unwrap()
            .push(crate::status::in_user_callback());
        ctx.internal_payloads.lock().unwrap().push(data.to_vec());
    }

    extern "C" fn user_cb(
        _to: *const i8,
        _from: *const i8,
        data: *const u8,
        dsize: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Ctx) };
        ctx.user_in_user_cb
            .lock()
            .unwrap()
            .push(crate::status::in_user_callback());
        let bytes = unsafe { std::slice::from_raw_parts(data, dsize) }.to_vec();
        ctx.user_payloads.lock().unwrap().push(bytes);
    }

    let slot = PeerSlot::new(1, "peer");
    let peers: PeerList = Arc::new(PeerSlots::from_slots([slot.clone()]));
    let listener_topic = Arc::new(TopicTable::default());
    listener_topic.insert(7, "app");
    listener_topic.insert(9, settings::INTERNAL_CHANNEL_TOPIC);
    let mut topic_cache = TopicCache::new(&listener_topic);
    let internal_key = Arc::new(AtomicI32::new(9));
    let is_close = Arc::new(AtomicBool::new(false));

    let ctx = Box::new(Ctx {
        internal_payloads: Mutex::new(Vec::new()),
        internal_in_user_cb: Mutex::new(Vec::new()),
        user_payloads: Mutex::new(Vec::new()),
        user_in_user_cb: Mutex::new(Vec::new()),
    });
    let ctx_ptr = (&*ctx as *const Ctx) as *mut libc::c_void;
    let udata = unsafe { udata_from_ptr(ctx_ptr) };

    slot.queue(QueuedFrame::Message(
        QueuedMessage::new(&slot.mempool, 9, 1, b"int_ev", false).unwrap(),
    ));
    slot.queue(QueuedFrame::Message(
        QueuedMessage::new(&slot.mempool, 7, 2, b"m1", true).unwrap(),
    ));
    slot.queue(QueuedFrame::Message(
        QueuedMessage::new(&slot.mempool, 7, 3, b"m2", true).unwrap(),
    ));

    let mut buff = vec![0u8; 64];
    let mut scratch = Vec::new();
    let mut batch = Vec::new();
    do_receive_cb(
        &peers,
        &mut peers.snapshot_with_gen(),
        &listener_topic,
        &mut topic_cache,
        &internal_key,
        &is_close,
        None,
        None,
        user_cb,
        &mut buff,
        &mut scratch,
        &udata,
        Some((internal_cb, ctx_ptr)),
        &mut batch,
    );

    assert!(!crate::status::in_user_callback());
    assert_eq!(
        *ctx.internal_payloads.lock().unwrap(),
        vec![b"int_ev".to_vec()]
    );
    assert_eq!(*ctx.internal_in_user_cb.lock().unwrap(), vec![false]);
    assert_eq!(
        *ctx.user_payloads.lock().unwrap(),
        vec![b"m1".to_vec(), b"m2".to_vec()]
    );
    assert_eq!(*ctx.user_in_user_cb.lock().unwrap(), vec![true, true]);
    assert_eq!(slot.state.lock().unwrap().last_mess_num, 3);
}

#[test]
fn flush_received_messages_skips_lock_when_awake_and_wakes_when_sleeping() {
    let slot = PeerSlot::new(1, "peer");
    let peers: PeerList = Arc::new(PeerSlots::from_slots([slot.clone()]));
    let wake = ReceiveWake::new();

    // 1. While receive_thread is awake (sleeping == false), flush must not lock wake.lock.
    {
        let _hold = wake.lock.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let slot_t = slot.clone();
        let peers_t = peers.clone();
        let wake_t = wake.clone();
        let jh = thread::spawn(move || {
            let mut flush = vec![QueuedFrame::Message(
                QueuedMessage::new(&slot_t.mempool, 7, 1, b"a", true).unwrap(),
            )];
            flush_received_messages(&slot_t, &mut flush, &wake_t, &peers_t);
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(150)).is_ok(),
            "flush blocked on wake.lock while sleeping == false"
        );
        jh.join().unwrap();
    }
    assert!(peers.has_pending_seq_cst());

    // 2. While sleeping == true, a second flush into an already non-empty slot must also
    // skip wake.lock (only empty -> non-empty called peers.queued()).
    {
        let _hold = wake.lock.lock().unwrap();
        wake.sleeping.store(true, Ordering::SeqCst);
        let (tx, rx) = std::sync::mpsc::channel();
        let slot_t = slot.clone();
        let peers_t = peers.clone();
        let wake_t = wake.clone();
        let jh = thread::spawn(move || {
            let mut flush = vec![QueuedFrame::Message(
                QueuedMessage::new(&slot_t.mempool, 7, 2, b"b", true).unwrap(),
            )];
            flush_received_messages(&slot_t, &mut flush, &wake_t, &peers_t);
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(150)).is_ok(),
            "second flush into non-empty slot blocked on wake.lock"
        );
        jh.join().unwrap();
        wake.sleeping.store(false, Ordering::SeqCst);
    }

    // Drain slot so next flush transitions empty -> non-empty.
    {
        let mut state = slot.state.lock().unwrap();
        for frame in state.messages.drain(..) {
            if let QueuedFrame::Message(m) = frame {
                m.free(&slot.mempool);
            }
        }
        slot.has_messages.store(false, Ordering::Release);
        peers.dequeued();
    }
    assert!(!peers.has_pending_seq_cst());

    // 3. While receive_thread is sleeping, an empty -> non-empty flush must wake it promptly.
    let wake_w = wake.clone();
    let peers_w = peers.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let waiter = thread::spawn(move || {
        let mut started = wake_w.lock.lock().unwrap();
        wake_w.sleeping.store(true, Ordering::SeqCst);
        assert!(!peers_w.has_pending_seq_cst());
        *started = false;
        ready_tx.send(()).unwrap();
        let t0 = std::time::Instant::now();
        let (started, timeout) = wake_w
            .cvar
            .wait_timeout(started, Duration::from_millis(500))
            .unwrap();
        wake_w.sleeping.store(false, Ordering::SeqCst);
        (*started, timeout.timed_out(), t0.elapsed())
    });
    ready_rx.recv().unwrap();
    // Wait until the waiter has dropped wake.lock inside wait_timeout.
    thread::sleep(Duration::from_millis(20));

    let mut flush = vec![QueuedFrame::Message(
        QueuedMessage::new(&slot.mempool, 7, 3, b"c", true).unwrap(),
    )];
    flush_received_messages(&slot, &mut flush, &wake, &peers);

    let (started, timed_out, elapsed) = waiter.join().unwrap();
    assert!(
        started && !timed_out,
        "waiter was not woken (elapsed={elapsed:?})"
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "wake took {elapsed:?}"
    );

    // Free queued frame.
    let mut state = slot.state.lock().unwrap();
    for frame in state.messages.drain(..) {
        if let QueuedFrame::Message(m) = frame {
            m.free(&slot.mempool);
        }
    }
}

#[test]
fn peer_slots_snapshot_if_stale_skips_lock_and_refreshes_on_push() {
    let first = PeerSlot::new(1, "a");
    let peers = PeerSlots::from_slots(vec![first.clone()]);
    let mut cache = peers.snapshot_with_gen();
    let ptr1 = cache.0.as_ptr();

    // Holding list.lock() on this thread proves snapshot_if_stale does not acquire it
    // while gen is unchanged.
    {
        let _guard = peers.list.lock().unwrap();
        let snap = peers.snapshot_if_stale(&mut cache);
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].connection_key, 1);
        assert_eq!(cache.0.as_ptr(), ptr1);
    }

    peers.push(PeerSlot::new(2, "b"));
    let snap2 = peers.snapshot_if_stale(&mut cache);
    assert_eq!(snap2.len(), 2);
    assert_eq!((snap2[0].connection_key, snap2[1].connection_key), (1, 2));
    assert!(Arc::ptr_eq(&snap2[0], &first));
    let ptr2 = cache.0.as_ptr();

    let _guard = peers.list.lock().unwrap();
    let snap3 = peers.snapshot_if_stale(&mut cache);
    assert_eq!(snap3.len(), 2);
    assert_eq!(cache.0.as_ptr(), ptr2);
}

#[test]
fn do_receive_cb_batched_handles_mixed_split_close_and_internal_frames() {
    use std::sync::atomic::AtomicUsize;

    fn make_uncompressible(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect()
    }

    struct Capture {
        #[allow(clippy::type_complexity)]
        events: Mutex<Vec<(bool, String, bool, Vec<u8>)>>,
        is_close: Option<Arc<AtomicBool>>,
        calls: AtomicUsize,
    }

    extern "C" fn capture_cb(
        to: *const libc::c_char,
        _from: *const libc::c_char,
        data: *const u8,
        dsize: usize,
        udata: *mut libc::c_void,
    ) {
        let ctx = unsafe { &*(udata as *const Capture) };
        let topic = unsafe { std::ffi::CStr::from_ptr(to) }
            .to_string_lossy()
            .into_owned();
        let bytes = unsafe { std::slice::from_raw_parts(data, dsize) }.to_vec();
        let in_cb = crate::status::in_user_callback();
        ctx.events
            .lock()
            .unwrap()
            .push((false, topic, in_cb, bytes));
        ctx.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(flag) = &ctx.is_close {
            flag.store(true, Ordering::Release);
        }
    }

    fn capture_internal(data: &[u8], udata: *mut libc::c_void) {
        let ctx = unsafe { &*(udata as *const Capture) };
        let in_cb = crate::status::in_user_callback();
        ctx.events
            .lock()
            .unwrap()
            .push((true, "__internal".to_string(), in_cb, data.to_vec()));
        ctx.calls.fetch_add(1, Ordering::SeqCst);
    }

    let mut topics = HashMap::new();
    topics.insert(7, topic_cstring("app"));
    topics.insert(9, topic_cstring("__internal"));
    let listener_topic = topic_table(topics);
    let no_internal = Arc::new(AtomicI32::new(-1));

    // (a) Mixed sub-batch: small + small + compressed + unsubscribed + >64 KiB + damaged + small + small.
    {
        let slot = test_peer_slot("peer");
        let raw_comp = vec![b'z'; 1024];
        let zbuf = zstd::bulk::compress(&raw_comp, crate::settings::DATA_COMPRESS_LEVEL).unwrap();
        let big = make_uncompressible(crate::settings::WRITE_BUFFER_CAPACITY + 1024, 0x1234_5678);

        let mut comp_m = QueuedMessage::new(&slot.mempool, 7, 3, &raw_comp, true).unwrap();
        slot.mempool
            .lock()
            .unwrap()
            .write_data(comp_m.mem_pos + crate::message::FRAME_PREFIX_LEN, &zbuf);
        comp_m.flags = crate::message::COMPRESS | AT_LEAST_ONCE_DELIVERY;
        comp_m.payload_len = zbuf.len() as u32;

        let big_m = QueuedMessage::new(&slot.mempool, 7, 5, &big, true).unwrap();
        assert_eq!(big_m.flags & crate::message::COMPRESS, 0);

        let mut bad_m = QueuedMessage::new(&slot.mempool, 7, 6, b"bad", true).unwrap();
        bad_m.payload_len = bad_m.mem_len as u32;

        let frames = vec![
            QueuedMessage::new(&slot.mempool, 7, 1, b"one", true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 2, b"two", true).unwrap(),
            comp_m,
            QueuedMessage::new(&slot.mempool, 99, 4, b"unsub", true).unwrap(),
            big_m,
            bad_m,
            QueuedMessage::new(&slot.mempool, 7, 7, b"seven", true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 8, b"eight", true).unwrap(),
        ];
        {
            let mut st = slot.state.lock().unwrap();
            for m in frames {
                slot.queue_locked(&mut st, QueuedFrame::Message(m));
            }
        }
        let peers = PeerSlots::from_slots(vec![slot.clone()]);
        let is_close = Arc::new(AtomicBool::new(false));
        let cap = Capture {
            events: Mutex::new(Vec::new()),
            is_close: None,
            calls: AtomicUsize::new(0),
        };
        let udata = unsafe { udata_from_ptr(&cap as *const Capture as *mut libc::c_void) };
        let mut batch = Vec::new();
        let mut ready = Vec::new();
        do_receive_cb_batched(
            &peers,
            &mut peers.snapshot_with_gen(),
            &listener_topic,
            &mut TopicCache::new(&listener_topic),
            &no_internal,
            &is_close,
            None,
            None,
            capture_cb,
            &mut Vec::new(),
            &mut Vec::new(),
            &udata,
            None,
            &mut batch,
            &mut ready,
        );
        assert!(batch.is_empty());
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 8);
        let after_free = {
            let g = slot.mempool.lock().unwrap();
            (g.debug_free_len(), g.debug_free_count())
        };
        assert_eq!(after_free, (262_144, 8));
        let got: Vec<Vec<u8>> = cap
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.3.clone())
            .collect();
        assert_eq!(
            got,
            vec![
                b"one".to_vec(),
                b"two".to_vec(),
                raw_comp,
                big,
                b"seven".to_vec(),
                b"eight".to_vec()
            ]
        );
    }

    // (b) Split across WRITE_BUFFER_CAPACITY (two 40 KiB frames + 1 small frame).
    {
        let slot = test_peer_slot("peer");
        let p1 = make_uncompressible(40 * 1024, 1);
        let p2 = make_uncompressible(40 * 1024, 2);
        let p3 = b"tail".to_vec();
        let frames = vec![
            QueuedMessage::new(&slot.mempool, 7, 1, &p1, true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 2, &p2, true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 3, &p3, true).unwrap(),
        ];
        {
            let mut st = slot.state.lock().unwrap();
            for m in frames {
                slot.queue_locked(&mut st, QueuedFrame::Message(m));
            }
        }
        let peers = PeerSlots::from_slots(vec![slot.clone()]);
        let is_close = Arc::new(AtomicBool::new(false));
        let cap = Capture {
            events: Mutex::new(Vec::new()),
            is_close: None,
            calls: AtomicUsize::new(0),
        };
        let udata = unsafe { udata_from_ptr(&cap as *const Capture as *mut libc::c_void) };
        let mut batch = Vec::new();
        let mut ready = Vec::new();
        do_receive_cb_batched(
            &peers,
            &mut peers.snapshot_with_gen(),
            &listener_topic,
            &mut TopicCache::new(&listener_topic),
            &no_internal,
            &is_close,
            None,
            None,
            capture_cb,
            &mut Vec::new(),
            &mut Vec::new(),
            &udata,
            None,
            &mut batch,
            &mut ready,
        );
        assert!(batch.is_empty());
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 3);
        let after_free = {
            let g = slot.mempool.lock().unwrap();
            (g.debug_free_len(), g.debug_free_count())
        };
        assert_eq!(after_free, (262_144, 3));
        let got: Vec<Vec<u8>> = cap
            .events
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.3.clone())
            .collect();
        assert_eq!(got, vec![p1, p2, p3]);
    }

    // (c) is_close set in callback 1 with frames spanning 2 sub-batches: tail freed without leak.
    {
        let slot = test_peer_slot("peer");
        let p1 = make_uncompressible(40 * 1024, 11);
        let p2 = make_uncompressible(40 * 1024, 12);
        let p3 = b"tail-closed".to_vec();
        let frames = vec![
            QueuedMessage::new(&slot.mempool, 7, 1, &p1, true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 2, &p2, true).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 3, &p3, true).unwrap(),
        ];
        {
            let mut st = slot.state.lock().unwrap();
            for m in frames {
                slot.queue_locked(&mut st, QueuedFrame::Message(m));
            }
        }
        let peers = PeerSlots::from_slots(vec![slot.clone()]);
        let is_close = Arc::new(AtomicBool::new(false));
        let cap = Capture {
            events: Mutex::new(Vec::new()),
            is_close: Some(is_close.clone()),
            calls: AtomicUsize::new(0),
        };
        let udata = unsafe { udata_from_ptr(&cap as *const Capture as *mut libc::c_void) };
        let mut batch = Vec::new();
        let mut ready = Vec::new();
        do_receive_cb_batched(
            &peers,
            &mut peers.snapshot_with_gen(),
            &listener_topic,
            &mut TopicCache::new(&listener_topic),
            &no_internal,
            &is_close,
            None,
            None,
            capture_cb,
            &mut Vec::new(),
            &mut Vec::new(),
            &udata,
            None,
            &mut batch,
            &mut ready,
        );
        assert!(batch.is_empty());
        assert_eq!(cap.calls.load(Ordering::SeqCst), 1);
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 1);
        let after_free = {
            let g = slot.mempool.lock().unwrap();
            (g.debug_free_len(), g.debug_free_count())
        };
        assert_eq!(after_free, (262_144, 3));
    }

    // (d) Mixed internal + normal frames in same sub-batch: enter_user_callback and should_advance.
    {
        let slot = test_peer_slot("peer");
        let frames = vec![
            QueuedMessage::new(&slot.mempool, 9, 10, b"int-a", false).unwrap(),
            QueuedMessage::new(&slot.mempool, 7, 11, b"app-b", true).unwrap(),
            QueuedMessage::new(&slot.mempool, 9, 12, b"int-c", false).unwrap(),
        ];
        {
            let mut st = slot.state.lock().unwrap();
            for m in frames {
                slot.queue_locked(&mut st, QueuedFrame::Message(m));
            }
        }
        let peers = PeerSlots::from_slots(vec![slot.clone()]);
        let internal_key = Arc::new(AtomicI32::new(9));
        let is_close = Arc::new(AtomicBool::new(false));
        let cap = Capture {
            events: Mutex::new(Vec::new()),
            is_close: None,
            calls: AtomicUsize::new(0),
        };
        let cap_ptr = &cap as *const Capture as *mut libc::c_void;
        let udata = unsafe { udata_from_ptr(cap_ptr) };
        let mut batch = Vec::new();
        let mut ready = Vec::new();
        do_receive_cb_batched(
            &peers,
            &mut peers.snapshot_with_gen(),
            &listener_topic,
            &mut TopicCache::new(&listener_topic),
            &internal_key,
            &is_close,
            None,
            None,
            capture_cb,
            &mut Vec::new(),
            &mut Vec::new(),
            &udata,
            Some((capture_internal, cap_ptr)),
            &mut batch,
            &mut ready,
        );
        assert!(batch.is_empty());
        assert_eq!(slot.state.lock().unwrap().last_mess_num, 11);
        let after_free = {
            let g = slot.mempool.lock().unwrap();
            (g.debug_free_len(), g.debug_free_count())
        };
        assert_eq!(after_free, (262_144, 3));
        let events = cap.events.lock().unwrap().clone();
        assert_eq!(
            events,
            vec![
                (true, "__internal".to_string(), false, b"int-a".to_vec()),
                (false, "app".to_string(), true, b"app-b".to_vec()),
                (true, "__internal".to_string(), false, b"int-c".to_vec()),
            ]
        );
    }
}
