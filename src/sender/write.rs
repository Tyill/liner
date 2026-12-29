//! Sender thread: poll loop, data sockets, connect and hello. Nothing here blocks, so the
//! whole sender runs on one thread, like the listener; the API thread only queues and wakes it.
use super::*;

/// Wakes the thread: work queued, address added, close requested.
pub(super) const WAKE_TOKEN: Token = Token(usize::MAX);
/// Tokens of connect attempts are numbered from here; slot `ix` uses `Token(ix)`.
const CONNECT_TOKEN: usize = usize::MAX / 2;
const MAINTENANCE: Duration = Duration::from_millis(settings::SENDER_THREAD_WAIT_TIMEOUT_MS);

pub(super) fn sender_thread(ctx: Arc<WriteCtx>, mut poll: mio::Poll) {
    let mut io = Io {
        poll: &mut poll,
        write_interest: Vec::new(),
    };
    let mut streams: WriteStreamList = Vec::new();
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut events = mio::Events::with_capacity(64);
        let mut connects = Connects::with_wake(Arc::downgrade(&ctx));
        // When the periodic round of the connect queue is due, and the next read of the
        // listener's last acked numbers: on the clock of the loop.
        let mut round_at = Instant::now();
        let mut ack_read_at = Instant::now();
        // Earliest retry of an address in reconnect backoff (see [`ReconnectBackoff`]).
        let mut retry_at: Option<Instant> = None;
        // The ping step runs at most once per maintenance period: under load every send wakes
        // this loop, and the step costs a read on every open connection.
        let mut ping_turn_at = Instant::now();
        let mut ready_gen: Vec<u32> = Vec::new();
        let mut turn_gen: u32 = 0;
        let mut any_close_requested = false;
        let mut write_interest_dirty = false;
        let mut needs_shrink = false;
        let mut writable_work: Vec<usize> = Vec::new();
        // Messages for the pool after a write step: emptied by the step that has some, the
        // same vector for the whole run of the thread.
        let mut scratch = WriteScratch::default();
        while !ctx.is_close.load(Ordering::Acquire) {
            // The clock of the timeout: read only when the loop has a timer to wait for. In a
            // settled state (no retry, no connect pending) the turn keeps the one clock of
            // after the poll.
            let deadline = match (retry_at, connects.next_deadline()) {
                (Some(retry), Some(connect)) => Some(retry.min(connect)),
                (Some(at), None) | (None, Some(at)) => Some(at),
                (None, None) => None,
            };
            let timeout = deadline.map_or(MAINTENANCE, |at| {
                at.saturating_duration_since(Instant::now())
                    .min(MAINTENANCE)
            });
            if let Err(err) = io.poll.poll(&mut events, Some(timeout)) {
                if err.kind() != std::io::ErrorKind::Interrupted {
                    print_error!(&format!("sender poll, {}, {}", err, err.kind()));
                    thread::sleep(MAINTENANCE);
                }
                continue;
            }
            // Clear after `poll` returns and before inspecting queues/flags so a `wake()`
            // issued after we drain a queue cannot be coalesced into a stale `true` and lost
            // until the maintenance timeout.
            ctx.wake_pending.store(false, Ordering::SeqCst);
            // The clock of the turn: every timer of the loop.
            let now = Instant::now();
            turn_gen = turn_gen.wrapping_add(1);
            if turn_gen == 0 {
                ready_gen.fill(0);
                turn_gen = 1;
            }
            let mut did_connect_work = false;
            for event in &events {
                let token = event.token();
                if token == WAKE_TOKEN {
                    continue;
                }
                if token.0 >= CONNECT_TOKEN {
                    did_connect_work = true;
                    if let Some(at) = connects.advance(token, &mut io, &mut streams, &ctx, now) {
                        retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
                    }
                    continue;
                }
                if event.is_writable() && token.0 < streams.len() {
                    if token.0 >= ready_gen.len() {
                        ready_gen.resize(streams.len(), 0);
                    }
                    ready_gen[token.0] = turn_gen;
                }
                if event.is_readable() || event.is_read_closed() || event.is_error() {
                    if let Some(stream) = streams.get_mut(token.0) {
                        peer_readable(stream, &ctx);
                        if stream.has_close_request && !stream.is_closed {
                            any_close_requested = true;
                        }
                    }
                }
            }
            if connects.next_deadline().is_some() {
                did_connect_work = true;
            }
            if let Some(at) = connects.poll_resolved(&mut io, &mut streams, &ctx, now) {
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
            if let Some(at) = connects.expire(&mut io, &mut streams, &ctx, now) {
                // (`Option::min` is not it: it gives `None` when either side is `None`.)
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
            if check_available_stream(&ctx.is_new_addr, now, &mut round_at)
                || retry_at.is_some_and(|at| at <= now)
            {
                did_connect_work = true;
                // `start` returns the earliest retry left in the queue (the loop wakes for it);
                // an address the round takes out of backoff is no longer waited for.
                retry_at = connects.start(&mut io, &mut streams, &ctx, now);
            }
            if test_take_panic_wdelay(&ctx) {
                panic!("injected wdelay panic");
            }
            writable_streams(&streams, &mut writable_work);
            // Whether a write step ran in this turn: then the scratch of the thread is in use.
            let mut stepped = false;
            let turn_now = (!did_connect_work && writable_work.len() == 1).then_some(now);
            for n in 0..writable_work.len() {
                let ix = writable_work[n];
                let Some(stream) = streams.get_mut(ix) else {
                    continue;
                };
                // A socket waiting on `Interest::WRITABLE` (`is_active`) only retries when
                // the kernel reported it writable, avoiding EAGAIN spin on unrelated wakes.
                let waiting_for_room =
                    io.write_interest.get(ix).copied().unwrap_or(false) && stream.is_active;
                if waiting_for_room && ready_gen.get(ix).copied().unwrap_or(0) != turn_gen {
                    continue;
                }
                let was_active = stream.is_active;
                write_slot_at(stream, &ctx, &mut scratch, turn_now);
                if stream.is_active != was_active {
                    write_interest_dirty = true;
                }
                if stream.has_close_request && !stream.is_closed {
                    any_close_requested = true;
                }
                stepped = true;
            }
            if timeout_update_last_mess_number(now, &mut ack_read_at) {
                needs_shrink |= update_last_mess_number(&mut streams, &ctx, &mut scratch.free);
            }
            if stepped || did_connect_work {
                needs_shrink = true;
            }
            if any_close_requested {
                check_streams_close(&mut streams, &ctx);
                any_close_requested = false;
                write_interest_dirty = true;
            }
            if now.saturating_duration_since(ping_turn_at) >= MAINTENANCE {
                // When to run the step is decided on the clock of the turn. The step reads
                // the clock fresh: taken before the write steps and the store reads of the
                // turn, it would send the next ping that much earlier than an interval after
                // the last one.
                ping_turn_at = Instant::now();
                let (ping_close, ping_active) = ping_idle_streams(&mut streams, ping_turn_at);
                any_close_requested |= ping_close;
                write_interest_dirty |= ping_active;
                if !stepped && needs_shrink {
                    shrink_idle(&ctx, &mut scratch);
                    needs_shrink = false;
                }
            }
            if write_interest_dirty {
                write_interest_dirty = !sync_write_interest(&mut io, &mut streams);
            }
        }
    })) {
        ctx.is_alive.store(false, Ordering::Release);
        let msg = format!(
            "sender thread panicked: {}",
            crate::status::panic_payload_message(payload.as_ref())
        );
        print_error!(&msg);
        if !ctx.is_close.load(Ordering::Acquire) {
            ctx.status_emitter.emit(LNR_SENDER_SEND_ERROR, "", "", &msg);
        }
    }
    ctx.is_alive.store(false, Ordering::Release);
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        close_streams(&mut streams, &ctx);
    })) {
        let msg = format!(
            "sender thread close_streams panicked: {}",
            crate::status::panic_payload_message(payload.as_ref())
        );
        print_error!(&msg);
    }
}

/// The poll of the sender thread and, per slot, whether its socket is registered with a write
/// interest (a frame is waiting for room).
pub(super) struct Io<'a> {
    pub(super) poll: &'a mut mio::Poll,
    pub(super) write_interest: Vec<bool>,
}

impl Io<'_> {
    fn register(
        &self,
        stream: &mut TcpStream,
        token: Token,
        interest: Interest,
    ) -> std::io::Result<()> {
        self.poll.registry().register(stream, token, interest)
    }

    fn reregister(
        &self,
        stream: &mut TcpStream,
        token: Token,
        interest: Interest,
    ) -> std::io::Result<()> {
        self.poll.registry().reregister(stream, token, interest)
    }
}

/// Slots the next write step is for: a frame is waiting for room, or messages arrived for an
/// open connection. Indices only: the messages lock is not held across a write, and is not
/// taken here at all — a slot is looked at without it, by its count ([`slot_count_queued`]).
/// They go to `out`, cleared first: the thread hands the same vector in every turn.
pub(super) fn writable_streams(streams: &WriteStreamList, out: &mut Vec<usize>) {
    out.clear();
    for (ix, s) in streams.iter().enumerate() {
        if s.has_close_request || s.is_closed {
            continue;
        }
        if s.is_active || slot_count_queued(&s.unacked_count) != 0 {
            out.push(ix);
        }
    }
}

/// The only reader of a data socket: called on a readable event of the poll, never from
/// the write, ping or ack step — the socket is always registered for reading, so a pong
/// and the peer's close both wake the loop. A frame half-written by then is void
/// with the connection: its message goes back to the slot, to be persisted with the rest.
pub(super) fn peer_readable(s: &mut WriteStream, ctx: &WriteCtx) {
    let Some(tcp) = s.stream.as_mut() else {
        return;
    };
    match read_pongs(tcp) {
        SocketRead::Closed => {
            s.has_close_request = true;
            s.abort_pending(ctx);
        }
        SocketRead::Pong => s.pong_wait_since = None,
        SocketRead::Silent => {}
    }
}

impl WriteStream {
    /// A ping the socket took in part stays with the connection: written first, before
    /// anything else goes to the socket.
    fn hold_ping(&mut self, wire: &[u8], sent: usize) {
        self.is_active = true;
        self.write_buf.push_ping_tail(wire, sent);
    }

    /// The connection is closing with buffered frames unsent: the buffer is void, its messages
    /// go back to the head of the slot in order, to be persisted with the rest.
    pub(super) fn abort_pending(&mut self, ctx: &WriteCtx) {
        self.is_active = false;
        let mut pending_mess = self.write_buf.take_messages();
        self.sync_unacked_count();
        if pending_mess.is_empty() {
            return;
        }
        let mut ml = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            slot_prepend(slot, pending_mess);
            slot_count_set_queued(&self.unacked_count, slot.len());
        } else {
            drop(ml);
            print_error!(&format!(
                "abort_pending: messages index out of bounds {}",
                self.ix
            ));
            let mempool = ctx
                .mempools
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(self.ix)
                .cloned();
            match mempool {
                Some(mempool) => Message::free_all(&mut pending_mess, &mempool),
                None => print_error!(&format!(
                    "abort_pending: mempool index out of bounds {}",
                    self.ix
                )),
            }
        }
    }
}

/// Keeps the write interest of every socket equal to its state: a socket waits for room only
/// while a frame is pending, the rest of the time it waits for the peer only.
pub(super) fn sync_write_interest(io: &mut Io, streams: &mut WriteStreamList) -> bool {
    io.write_interest.resize(streams.len(), false);
    let mut all_synced = true;
    for (ix, stream) in streams.iter_mut().enumerate() {
        let want = stream.is_active;
        if want == io.write_interest[ix] {
            continue;
        }
        if let Some(tcp) = stream.stream.as_mut() {
            let interest = if want {
                Interest::READABLE | Interest::WRITABLE
            } else {
                Interest::READABLE
            };
            if io.reregister(tcp, Token(ix), interest).is_ok() {
                io.write_interest[ix] = want;
            } else {
                all_synced = false;
            }
        } else {
            // No socket: nothing is registered, so no writability interest either.
            io.write_interest[ix] = false;
        }
    }
    all_synced
}

pub(super) fn check_available_stream(
    is_new_addr: &AtomicBool,
    now: Instant,
    prev_time: &mut Instant,
) -> bool {
    if is_new_addr.load(Ordering::Relaxed)
        || now.saturating_duration_since(*prev_time)
            > Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS)
    {
        is_new_addr.store(false, Ordering::Relaxed);
        *prev_time = now;
        true
    } else {
        false
    }
}

pub(super) fn timeout_update_last_mess_number(now: Instant, prev_time: &mut Instant) -> bool {
    if now.saturating_duration_since(*prev_time)
        > Duration::from_millis(settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS)
    {
        *prev_time = now;
        true
    } else {
        false
    }
}

/// The listener's last acked number per connection, from the store: the messages it covers go
/// back to their pool, the rest stays unacked, or in the slot for a later send. Runs on its
/// own timeout ([`timeout_update_last_mess_number`]), not on the send path.
pub(super) fn update_last_mess_number(
    streams: &mut WriteStreamList,
    ctx: &WriteCtx,
    mess_for_free: &mut Vec<Message>,
) -> bool {
    debug_assert!(mess_for_free.is_empty());
    let mut drained = false;
    // No socket is read here: the poll reports the peer's close (`peer_readable`).
    for (ix, s) in streams.iter_mut().enumerate() {
        // Nothing of the slot waits for an ack: no store read and no queue lock. A message a
        // reconnect loaded from the store is back in the slot and counted there.
        if s.unacked.is_empty()
            && !s.write_buf.has_messages()
            && slot_count_queued(&s.unacked_count) == 0
        {
            continue;
        }
        // The store lock is released before the result is handled: the error goes to
        // `status_cb`, which may call back into the store.
        let last_number = {
            let mut db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
            db.get_last_mess_number_for_sender(s.connection_key)
        };
        let last_mess_number = match last_number {
            Ok(last_mess_number) => last_mess_number,
            Err(err) => {
                let err = err.to_string();
                print_error!(&format!("get_last_mess_number_for_sender from db, {}", err));
                ctx.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::GetLastMessNumber,
                    &[&err],
                );
                continue;
            }
        };
        s.apply_ack(last_mess_number, mess_for_free);
        // The queue is not taken while its count says nothing was put there.
        if slot_count_queued(&s.unacked_count) != 0 {
            let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = mess_lock.get_mut(ix) {
                // Numbers ascend in the slot: what the ack covers is its head. The slot
                // keeps its allocation.
                let covered = slot.partition_point(|m| m.number_mess <= last_mess_number);
                mess_for_free.extend(slot.drain(..covered));
                if covered > 0 {
                    drained = true;
                }
                slot_count_set_queued(&s.unacked_count, slot.len());
            }
        }
        if !mess_for_free.is_empty() {
            // The pool of the slot is the one its stream keeps, or a copy from the list. A `match`
            // on `ctx.mempools.lock()..` keeps its guard until the end of the whole `match`, so
            // the copy is taken in a statement of its own: `ctx.mempools` is not held over the
            // freeing.
            match s.mempool.as_ref() {
                Some(mempool) => Message::free_all(mess_for_free, mempool),
                None => {
                    let mempool = ctx
                        .mempools
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(ix)
                        .cloned();
                    match mempool {
                        Some(mempool) => Message::free_all(mess_for_free, &mempool),
                        None => {
                            print_error!(&format!(
                                "update_last_mess_number: mempool index out of bounds {}",
                                ix
                            ));
                            mess_for_free.clear();
                        }
                    }
                }
            }
        }
    }
    drained
}

pub(super) fn connect_with_timeout(
    addr: &str,
    timeout: Duration,
) -> std::io::Result<std::net::TcpStream> {
    use std::io::{Error, ErrorKind};
    use std::net::ToSocketAddrs;

    if timeout.is_zero() {
        return Err(Error::new(ErrorKind::TimedOut, "connect timeout"));
    }
    let deadline = Instant::now() + timeout;
    let mut last_err: Option<Error> = None;
    for sock_addr in addr.to_socket_addrs()? {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(
                last_err.unwrap_or_else(|| Error::new(ErrorKind::TimedOut, "connect timeout"))
            );
        }
        match std::net::TcpStream::connect_timeout(&sock_addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err
        .unwrap_or_else(|| Error::new(ErrorKind::InvalidInput, "could not resolve address")))
}

/// Write the hello on a connected stream and read the listener's hello-ack. `Ok` only for a
/// successful ack; the stream stays blocking without a read timeout afterwards. The blocking
/// form for the API thread (`probe_peer`); the sender thread runs the same exchange in
/// [`Connects`].
pub(super) fn hello_handshake(
    stream: &mut std::net::TcpStream,
    hello_frame: &[u8],
) -> std::io::Result<HelloAck> {
    use std::io::{Error, ErrorKind};
    if hello_frame.len() != hello::HELLO_FRAME_LEN {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "hello frame is not built",
        ));
    }
    // The ack carries the peer's topic table, so its length varies: the length prefix must be
    // one of a hello-ack (checked before anything is read or allocated for the rest).
    let mut prefix = [0u8; std::mem::size_of::<u32>()];
    stream.set_read_timeout(Some(Duration::from_millis(
        settings::SENDER_HELLO_TIMEOUT_MS,
    )))?;
    stream.write_all(hello_frame)?;
    stream.read_exact(&mut prefix)?;
    let count = hello::ack_topics_count(u32::from_be_bytes(prefix) as usize).ok_or_else(|| {
        Error::new(
            ErrorKind::InvalidData,
            format!(
                "hello-ack: unexpected frame length {}",
                u32::from_be_bytes(prefix)
            ),
        )
    })?;
    let mut frame: Vec<u8> = vec![0; hello::ack_frame_len(count)];
    frame[..std::mem::size_of::<u32>()].copy_from_slice(&prefix);
    if let Err(err) = stream.read_exact(&mut frame[std::mem::size_of::<u32>()..]) {
        return Err(err);
    }
    let _ = stream.set_read_timeout(None);
    let ack = HelloAck::decode(&frame)
        .map_err(|err| Error::new(ErrorKind::InvalidData, format!("hello-ack: {:?}", err)))?;
    if ack.result != HelloResult::Ok {
        return Err(Error::new(
            ErrorKind::Other,
            format!("hello-ack: {:?}", ack.result),
        ));
    }
    Ok(ack)
}

/// Connect and hello of the queued addresses, one step per event on the sender thread's poll.
/// Every address of the queue is attempted at once, and a dead peer costs the thread its
/// timeout ([`settings::SENDER_CONNECT_TIMEOUT_MS`], then
/// [`settings::SENDER_HELLO_TIMEOUT_MS`]), not a wait.
#[derive(Default)]
pub(super) struct Connects {
    attempts: Vec<Attempt>,
    by_token: HashMap<Token, usize>,
    next_token: usize,
    /// Spawned lazily on the first non-IP hostname so IP-only clients spawn no thread.
    resolver: Option<HostResolver>,
    /// Weak reference to wake `sender_thread` when background DNS completes.
    wake_ctx: Option<std::sync::Weak<WriteCtx>>,
}

struct ResolveReq {
    token: Token,
    address: String,
}

struct ResolveDone {
    token: Token,
    address: String,
    result: std::io::Result<VecDeque<SocketAddr>>,
}

struct HostResolver {
    tx: std::sync::mpsc::Sender<ResolveReq>,
    rx: std::sync::mpsc::Receiver<ResolveDone>,
    /// Hostnames queued or running in the worker; prevents duplicate lookups during backoff.
    in_flight: Vec<String>,
}

impl HostResolver {
    fn spawn(wake_ctx: Option<std::sync::Weak<WriteCtx>>) -> std::io::Result<Self> {
        Self::spawn_with(wake_ctx, |addr| {
            use std::net::ToSocketAddrs;
            addr.to_socket_addrs().map(|it| it.collect())
        })
    }

    fn spawn_with(
        wake_ctx: Option<std::sync::Weak<WriteCtx>>,
        resolve: impl Fn(&str) -> std::io::Result<VecDeque<SocketAddr>> + Send + 'static,
    ) -> std::io::Result<Self> {
        let (req_tx, req_rx) = std::sync::mpsc::channel::<ResolveReq>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<ResolveDone>();
        std::thread::Builder::new()
            .name("liner-dns".to_owned())
            .spawn(move || {
                while let Ok(req) = req_rx.recv() {
                    let result = resolve(&req.address);
                    if done_tx
                        .send(ResolveDone {
                            token: req.token,
                            address: req.address,
                            result,
                        })
                        .is_err()
                    {
                        break;
                    }
                    if let Some(ctx) = wake_ctx.as_ref().and_then(std::sync::Weak::upgrade) {
                        ctx.wake();
                    }
                }
            })?;
        Ok(Self {
            tx: req_tx,
            rx: done_rx,
            in_flight: Vec::new(),
        })
    }
}

struct Attempt {
    token: Token,
    addr: Address,
    deadline: Instant,
    step: Step,
}

/// Where one connect attempt is.
enum Step {
    /// Non-IP hostname is being resolved on the lazy `liner-dns` thread.
    Resolving,
    /// TCP connecting; the other addresses of the name are tried if this one refuses.
    Connecting {
        stream: TcpStream,
        rest: VecDeque<SocketAddr>,
        refused: Option<std::io::Error>,
    },
    /// The hello is written in part.
    Hello { stream: TcpStream, sent: usize },
    /// The hello-ack is read in part: the 4-byte length prefix, then the frame.
    Ack {
        stream: TcpStream,
        buf: Vec<u8>,
        got: usize,
    },
    /// The attempt is over; its stream was handed to the slot.
    Done,
}

impl Connects {
    #[cfg(all(test, feature = "sqlite"))]
    pub(super) fn set_resolver_for_test(
        &mut self,
        resolve: impl Fn(&str) -> std::io::Result<VecDeque<SocketAddr>> + Send + 'static,
    ) {
        self.resolver = Some(HostResolver::spawn_with(self.wake_ctx.clone(), resolve).unwrap());
    }

    #[cfg(all(test, feature = "sqlite"))]
    pub(super) fn has_resolver(&self) -> bool {
        self.resolver.is_some()
    }

    #[cfg(all(test, feature = "sqlite"))]
    pub(super) fn in_flight_resolves(&self) -> Vec<String> {
        self.resolver
            .as_ref()
            .map_or_else(Vec::new, |r| r.in_flight.clone())
    }

    pub(super) fn with_wake(wake_ctx: std::sync::Weak<WriteCtx>) -> Self {
        Self {
            wake_ctx: Some(wake_ctx),
            ..Self::default()
        }
    }

    /// Only the test driver asks: the thread keeps its attempts till its poll times out.
    #[cfg(all(test, feature = "sqlite"))]
    pub(super) fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    /// Earliest deadline of the attempts in flight.
    fn next_deadline(&self) -> Option<Instant> {
        self.attempts.iter().map(|a| a.deadline).min()
    }

    /// Start the queued addresses that are not in backoff (those go back to the queue) and
    /// return the earliest retry among the addresses left in backoff: the loop wakes for it.
    pub(super) fn start(
        &mut self,
        io: &mut Io,
        streams: &mut WriteStreamList,
        ctx: &WriteCtx,
        now: Instant,
    ) -> Option<Instant> {
        // Take the queue so we don't hold `addrs` across resolve/connect (ensure_send_route
        // also pushes here).
        let pending: Vec<Address> =
            std::mem::take(&mut *ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner()));
        for addr in pending {
            // In backoff after a failed attempt: waits for its time, no connect.
            if addr.backoff.retry_at.is_some_and(|at| at > now) {
                self.requeue(ctx, addr);
                continue;
            }
            if ctx.hello_frame.len() != hello::HELLO_FRAME_LEN {
                let err = std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "hello frame is not built",
                );
                let addr = connect_failed(addr, &err, streams, ctx);
                self.requeue(ctx, addr);
                continue;
            }
            let token = self.token();
            // Numeric IP fast path: no thread, no channel, no blocking DNS call.
            if let Ok(sock_addr) = addr.address.parse::<SocketAddr>() {
                let mut stream = match TcpStream::connect(sock_addr) {
                    Ok(stream) => stream,
                    Err(err) => {
                        let addr = connect_failed(addr, &err, streams, ctx);
                        self.requeue(ctx, addr);
                        continue;
                    }
                };
                if let Err(err) = io.register(&mut stream, token, Interest::WRITABLE) {
                    let addr = connect_failed(addr, &err, streams, ctx);
                    self.requeue(ctx, addr);
                    continue;
                }
                let attempt = Attempt {
                    token,
                    addr,
                    deadline: now + Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS),
                    step: Step::Connecting {
                        stream,
                        rest: VecDeque::new(),
                        refused: None,
                    },
                };
                self.by_token.insert(token, self.attempts.len());
                self.attempts.push(attempt);
                continue;
            }
            if self.resolver.is_none() {
                match HostResolver::spawn(self.wake_ctx.clone()) {
                    Ok(resolver) => self.resolver = Some(resolver),
                    Err(err) => {
                        let addr = connect_failed(addr, &err, streams, ctx);
                        self.requeue(ctx, addr);
                        continue;
                    }
                }
            }
            let resolver = self.resolver.as_mut().expect("resolver initialized");
            if resolver.in_flight.iter().any(|a| a == &addr.address) {
                let err = std::io::Error::new(std::io::ErrorKind::TimedOut, "resolve in progress");
                let addr = connect_failed(addr, &err, streams, ctx);
                self.requeue(ctx, addr);
                continue;
            }
            let address = addr.address.clone();
            if resolver
                .tx
                .send(ResolveReq {
                    token,
                    address: address.clone(),
                })
                .is_err()
            {
                self.resolver = None;
                let err =
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "resolver thread stopped");
                let addr = connect_failed(addr, &err, streams, ctx);
                self.requeue(ctx, addr);
                continue;
            }
            resolver.in_flight.push(address);
            let attempt = Attempt {
                token,
                addr,
                deadline: now + Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS),
                step: Step::Resolving,
            };
            self.by_token.insert(token, self.attempts.len());
            self.attempts.push(attempt);
        }
        ctx.addrs_new
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|a| a.backoff.retry_at)
            .min()
    }

    /// Consume finished background DNS lookups and transition live attempts to `Step::Connecting`.
    /// Late results for expired attempts are discarded.
    pub(super) fn poll_resolved(
        &mut self,
        io: &mut Io,
        streams: &mut WriteStreamList,
        ctx: &WriteCtx,
        now: Instant,
    ) -> Option<Instant> {
        let mut ready: Vec<ResolveDone> = Vec::new();
        if let Some(resolver) = self.resolver.as_mut() {
            while let Ok(done) = resolver.rx.try_recv() {
                if let Some(pos) = resolver.in_flight.iter().position(|a| a == &done.address) {
                    resolver.in_flight.swap_remove(pos);
                }
                ready.push(done);
            }
        }
        let mut retry_at: Option<Instant> = None;
        for done in ready {
            let Some(ix) = self.by_token.get(&done.token).copied() else {
                continue;
            };
            if !matches!(self.attempts[ix].step, Step::Resolving) {
                continue;
            }
            let next_step = done
                .result
                .and_then(|sock_addrs| start_connecting(sock_addrs, done.token, io));
            match next_step {
                Ok(step) => {
                    let attempt = &mut self.attempts[ix];
                    attempt.deadline =
                        now + Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
                    attempt.step = step;
                }
                Err(err) => {
                    let attempt = self.remove(ix);
                    let addr = connect_failed(attempt.addr, &err, streams, ctx);
                    if let Some(at) = addr.backoff.retry_at {
                        retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
                    }
                    self.requeue(ctx, addr);
                }
            }
        }
        retry_at
    }

    fn token(&mut self) -> Token {
        let token = Token(CONNECT_TOKEN + self.next_token);
        self.next_token += 1;
        token
    }

    /// Back to the queue, unless an attempt or an entry of the same slot is already there
    /// (the other one decides the slot).
    fn requeue(&self, ctx: &WriteCtx, addr: Address) {
        if self.attempts.iter().any(|a| a.addr.ix == addr.ix) {
            return;
        }
        let mut q = ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
        if !q.iter().any(|a| a.ix == addr.ix) {
            q.push(addr);
        }
    }

    fn remove(&mut self, ix: usize) -> Attempt {
        self.by_token.remove(&self.attempts[ix].token);
        let last = self.attempts.len() - 1;
        self.attempts.swap(ix, last);
        let attempt = self.attempts.pop().expect("attempt exists");
        if ix < self.attempts.len() {
            self.by_token.insert(self.attempts[ix].token, ix);
        }
        attempt
    }

    /// The socket of `token` made progress: as far as it goes without blocking. Returns the
    /// retry time of the address when the attempt failed.
    pub(super) fn advance(
        &mut self,
        token: Token,
        io: &mut Io,
        streams: &mut WriteStreamList,
        ctx: &WriteCtx,
        now: Instant,
    ) -> Option<Instant> {
        let ix = self.by_token.get(&token).copied()?;
        let Attempt {
            step,
            deadline,
            addr,
            ..
        } = &mut self.attempts[ix];
        let mut outcome: std::io::Result<Option<(TcpStream, HelloAck)>> = loop {
            match std::mem::replace(step, Step::Done) {
                Step::Done => break Ok(None),
                Step::Resolving => {
                    *step = Step::Resolving;
                    break Ok(None);
                }
                Step::Connecting {
                    stream,
                    rest,
                    refused,
                } => {
                    match stream.take_error().ok().flatten() {
                        None => {
                            // Avoid Nagle + delayed-ACK ~40ms stalls on small end-of-batch writes.
                            let _ = stream.set_nodelay(true);
                            *deadline =
                                now + Duration::from_millis(settings::SENDER_HELLO_TIMEOUT_MS);
                            *step = Step::Hello { stream, sent: 0 };
                            // The hello goes out in this same turn.
                        }
                        Some(_) => {
                            *step = Step::Connecting {
                                stream,
                                rest,
                                refused,
                            };
                            match next_socket(step, token, io) {
                                Ok(()) => break Ok(None),
                                Err(err) => break Err(err),
                            }
                        }
                    }
                }
                Step::Hello {
                    mut stream,
                    mut sent,
                } => {
                    let res = write_frame(&mut stream, &ctx.hello_frame, &mut sent);
                    match res {
                        Ok(true) => {
                            *step = Step::Ack {
                                stream,
                                buf: vec![0; std::mem::size_of::<u32>()],
                                got: 0,
                            }
                        }
                        Ok(false) => {
                            *step = Step::Hello { stream, sent };
                            break Ok(None);
                        }
                        Err(err) => break Err(err),
                    }
                }
                Step::Ack {
                    mut stream,
                    mut buf,
                    mut got,
                } => {
                    let res = read_up(&mut stream, &mut buf, &mut got).and_then(|done| {
                        if !done {
                            return Ok(None);
                        }
                        if buf.len() == std::mem::size_of::<u32>() {
                            // The length prefix must be one of a hello-ack before the rest is
                            // read or allocated.
                            open_ack(&mut buf, &mut got)?;
                            if !read_up(&mut stream, &mut buf, &mut got)? {
                                return Ok(None);
                            }
                        }
                        decode_ack(&buf).map(Some)
                    });
                    match res {
                        Ok(Some(ack)) => break Ok(Some((stream, ack))),
                        Ok(None) => {
                            *step = Step::Ack { stream, buf, got };
                            break Ok(None);
                        }
                        Err(err) => break Err(err),
                    }
                }
            }
        };
        // The handshake reads now: the socket waits for the peer, not for room.
        if let Step::Ack { stream, .. } = step {
            if let Err(err) = io.reregister(stream, token, Interest::READABLE) {
                print_error!(&format!(
                    "connect reregister {} failed: {}",
                    addr.address, err
                ));
                outcome = Err(err);
            }
        }
        match outcome {
            Ok(None) => None,
            Ok(Some((stream, ack))) => {
                let attempt = self.remove(ix);
                match connect_ok(attempt.addr, stream, ack, io, streams, ctx) {
                    None => None,
                    Some(addr) => {
                        let retry_at = addr.backoff.retry_at;
                        self.requeue(ctx, addr);
                        retry_at
                    }
                }
            }
            Err(err) => {
                let attempt = self.remove(ix);
                let addr = connect_failed(attempt.addr, &err, streams, ctx);
                let retry_at = addr.backoff.retry_at;
                self.requeue(ctx, addr);
                retry_at
            }
        }
    }

    /// Attempts whose connect or hello ran out of time: a failed connect.
    pub(super) fn expire(
        &mut self,
        _io: &mut Io,
        streams: &mut WriteStreamList,
        ctx: &WriteCtx,
        now: Instant,
    ) -> Option<Instant> {
        let mut retry_at: Option<Instant> = None;
        while let Some(ix) = self.attempts.iter().position(|a| a.deadline <= now) {
            let attempt = self.remove(ix);
            let what = match attempt.step {
                Step::Resolving => "resolve",
                Step::Connecting { .. } => "connect",
                _ => "hello",
            };
            let err =
                std::io::Error::new(std::io::ErrorKind::TimedOut, format!("{} timeout", what));
            let addr = connect_failed(attempt.addr, &err, streams, ctx);
            if let Some(at) = addr.backoff.retry_at {
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
            self.requeue(ctx, addr);
        }
        retry_at
    }
}

/// Open a non-blocking TCP connection to the first reachable resolved address and register it.
fn start_connecting(
    mut sock_addrs: VecDeque<SocketAddr>,
    token: Token,
    io: &Io,
) -> std::io::Result<Step> {
    let mut refused: Option<std::io::Error> = None;
    while let Some(sock_addr) = sock_addrs.pop_front() {
        let mut stream = match TcpStream::connect(sock_addr) {
            Ok(stream) => stream,
            Err(err) => {
                refused = Some(err);
                continue;
            }
        };
        if let Err(err) = io.register(&mut stream, token, Interest::WRITABLE) {
            refused = Some(err);
            continue;
        }
        return Ok(Step::Connecting {
            stream,
            rest: sock_addrs,
            refused,
        });
    }
    Err(refused.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "could not resolve address",
        )
    }))
}

/// The address refused or failed: the next one of the name, registered for the attempt.
fn next_socket(step: &mut Step, token: Token, io: &Io) -> std::io::Result<()> {
    let Step::Connecting {
        stream,
        rest,
        refused,
    } = step
    else {
        unreachable!("only a connecting attempt moves to the next address");
    };
    while let Some(sock_addr) = rest.pop_front() {
        let mut next = match TcpStream::connect(sock_addr) {
            Ok(next) => next,
            Err(err) => {
                *refused = Some(err);
                continue;
            }
        };
        if let Err(err) = io.register(&mut next, token, Interest::WRITABLE) {
            *refused = Some(err);
            continue;
        }
        *stream = next;
        return Ok(());
    }
    Err(refused
        .take()
        .unwrap_or_else(|| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout")))
}

/// The length prefix of a hello-ack is in: the rest of the frame is sized by it.
fn open_ack(buf: &mut Vec<u8>, got: &mut usize) -> std::io::Result<()> {
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let count = hello::ack_topics_count(len).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("hello-ack: unexpected frame length {}", len),
        )
    })?;
    buf.resize(hello::ack_frame_len(count), 0);
    *got = std::mem::size_of::<u32>();
    Ok(())
}

fn decode_ack(frame: &[u8]) -> std::io::Result<HelloAck> {
    let ack = HelloAck::decode(frame).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("hello-ack: {:?}", err),
        )
    })?;
    if ack.result != HelloResult::Ok {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("hello-ack: {:?}", ack.result),
        ));
    }
    Ok(ack)
}

/// A connect and hello that succeeded: slot `ix` writes through the new connection, loaded with
/// what the store kept for the peer. `Some(addr)`: the slot did not take the connection, the
/// address goes back to the queue.
fn connect_ok(
    addr: Address,
    mut stream: TcpStream,
    ack: HelloAck,
    io: &mut Io,
    streams: &mut WriteStreamList,
    ctx: &WriteCtx,
) -> Option<Address> {
    let ix = addr.ix;
    let _ = stream.set_nodelay(true);
    // Registered for the attempt under its connect token: the same socket only changes
    // its token and interest (`register` of a registered source fails).
    if let Err(err) = io.reregister(&mut stream, Token(ix), Interest::READABLE) {
        return Some(connect_failed(addr, &err, streams, ctx));
    }
    let mempool = match ctx
        .mempools
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(ix)
    {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!("connect: mempool index out of bounds {}", ix));
            return Some(addr);
        }
    };
    // If an older live WriteStream exists for this slot (e.g. listener restarted on a
    // new port before the old socket observed EOF), shut it down and preserve its
    // unacked messages so nothing is lost on rebind.
    let mut prev_unacked: Vec<Message> = Vec::new();
    if let Some(old) = streams.get_mut(ix) {
        if !old.is_closed {
            if let Some(tcp) = old.stream.as_ref() {
                let _ = tcp.shutdown(std::net::Shutdown::Both);
            }
            old.abort_pending(ctx);
            old.stream = None;
            prev_unacked = old.unacked.drain(..).collect();
            old.sync_unacked_count();
            old.has_close_request = true;
            old.is_closed = true;
        }
    }
    let connection_key = addr.connection_key;
    // The store lock is released before the result is handled: the error is reported to
    // `status_cb` and the log, and both may call back into the store. The lines the store
    // raises itself are deferred the same way, until the lock is released.
    let loaded = {
        let _log = crate::log::Deferring::enter();
        let mut store = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
        store.load_messages_for_sender(&mempool, connection_key)
    };
    match loaded {
        Ok(mut mess_from_db) => {
            let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = mess_lock.get_mut(ix) {
                mess_from_db.append(&mut prev_unacked);
                slot_prepend(slot, mess_from_db);
                slot_count_set_queued(&addr.unacked_count, slot.len());
            } else {
                drop(mess_lock);
                Message::free_all(&mut mess_from_db, &mempool);
                Message::free_all(&mut prev_unacked, &mempool);
                print_error!(&format!("connect: messages index out of bounds {}", ix));
            }
        }
        Err(err) => {
            if !prev_unacked.is_empty() {
                let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = mess_lock.get_mut(ix) {
                    slot_prepend(slot, prev_unacked);
                    slot_count_set_queued(&addr.unacked_count, slot.len());
                } else {
                    drop(mess_lock);
                    Message::free_all(&mut prev_unacked, &mempool);
                }
            }
            print_error!(&format!(
                "db.load_messages_for_sender, {} {}",
                addr.address, err
            ));
            if ctx.status_emitter.is_enabled() {
                let err_s = err.to_string();
                ctx.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    &route_label(&addr.topic),
                    "",
                    StatusMsg::LoadMessagesForSender,
                    &[&addr.address, &err_s],
                );
            }
        }
    }
    let mut last_ack_mess_number: u64 = 0;
    let last_number = ctx
        .db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_last_mess_number_for_sender(connection_key);
    if let Ok(num) = last_number {
        last_ack_mess_number = num;
    } else {
        print_error!(format!(
            "couldn't db.get_last_mess_number_for_sender {}",
            addr.address
        ));
    }
    // Drop already-ACKed messages loaded from the store so reconnect cannot
    // re-inflate the mempool with persisted at-least-once payloads.
    if last_ack_mess_number > 0 {
        let mut acked = Vec::new();
        let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(ix) {
            // Numbers ascend in the slot: what the ack covers is its head.
            let covered = slot.partition_point(|m| m.number_mess <= last_ack_mess_number);
            acked.extend(slot.drain(..covered));
            slot_count_set_queued(&addr.unacked_count, slot.len());
        }
        drop(mess_lock);
        Message::free_all(&mut acked, &mempool);
    }
    let wire = Arc::new(Mutex::new(PeerWire::new(&ack)));
    ctx.peers.connected(ix, &addr.address, &ack, &wire);
    let wstream = WriteStream {
        ix,
        connection_key,
        address: addr.address.clone(),
        topic: addr.topic.clone(),
        listener_name: addr.listener_name.clone(),
        stream: Some(stream),
        write_buf: WriteBuffer::default(),
        unacked_stored: false,
        last_send_mess_number: last_ack_mess_number,
        last_mess_number: last_ack_mess_number,
        is_active: false,
        has_close_request: false,
        is_closed: false,
        unacked: VecDeque::new(),
        unacked_count: addr.unacked_count.clone(),
        backoff: addr.backoff.connected(),
        opened_at: Instant::now(),
        wire: Some(wire),
        wire_gen: 0,
        peer_keys: None,
        last_write: Instant::now(),
        pong_wait_since: None,
        mempool: None,
    };
    while ix >= streams.len() {
        streams.push(WriteStream::new());
    }
    streams[ix] = wstream;
    // The new connection is registered for reading only. `sync_write_interest` reregisters a
    // socket only when the flag differs from the slot's state, so the flag of the connection
    // replaced here (it could have waited for room) must not outlive it.
    io.write_interest.resize(streams.len(), false);
    io.write_interest[ix] = false;
    None
}

/// A connect or hello that failed: the address comes back with its backoff set, for the queue.
fn connect_failed(
    mut addr: Address,
    err: &std::io::Error,
    _streams: &mut WriteStreamList,
    ctx: &WriteCtx,
) -> Address {
    // Fallback if `client_connected` was missed: check if the peer registered a new
    // address in the store catalog under the same listener_name.
    let mut rebound_to: Option<String> = None;
    if !addr.listener_name.is_empty() {
        let topic = route_label(&addr.topic);
        let mut db_guard = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
        if let Ok(dir) = db_guard.get_topic_directory(&topic) {
            if let Some((new_addr, _)) = dir
                .into_iter()
                .find(|(a, name)| name == &addr.listener_name && a != &addr.address)
            {
                let _ = db_guard.remove_sender_listener(&topic, &addr.listener_name, &addr.address);
                let _ = db_guard.save_listener_for_sender(&new_addr, &topic, &addr.listener_name);
                rebound_to = Some(new_addr);
            }
        }
    }
    if let Some(new_addr) = rebound_to {
        let old_addr = std::mem::replace(&mut addr.address, new_addr.clone());
        ctx.rebound_addrs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((addr.ix, old_addr, new_addr));
        ctx.has_rebound_addrs.store(true, Ordering::Release);
        ctx.is_new_addr.store(true, Ordering::Relaxed);
        addr.backoff = ReconnectBackoff::default();
        return addr;
    }
    if let Ok(mut failed) = ctx.failed_addrs.lock() {
        failed.insert(addr.address.clone());
    }
    ctx.has_failed_addrs.store(true, Ordering::Relaxed);
    print_debug!(&format!("tcp connect, {} {}", err, addr.address));
    if ctx.status_emitter.is_enabled() {
        let err_s = err.to_string();
        ctx.status_emitter.emit_msg(
            LNR_SENDER_ROUTE_LOST,
            &route_label(&addr.topic),
            "",
            StatusMsg::TcpConnectFailed,
            &[&err_s, &addr.address],
        );
    }
    {
        let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(addr.ix) {
            let mess: Vec<Message> = slot.drain(..).collect();
            slot_count_set_queued(&addr.unacked_count, 0);
            // Release messages before db — append_new_state/emit hold db then messages.
            drop(mess_lock);
            // An empty slot is not saved: the store would be asked for its last number for nothing.
            if !mess.is_empty() {
                save_mess_to_db(
                    mess,
                    &ctx.db,
                    addr.ix,
                    addr.connection_key,
                    &ctx.mempools,
                    &ctx.status_emitter,
                );
            }
        } else {
            print_error!(&format!(
                "connect: messages index out of bounds on connect fail {}",
                addr.ix
            ));
        }
    }
    // Next attempt after a growing pause, not on the next turn and not in 10 s.
    addr.backoff = addr.backoff.failed(Instant::now());
    addr
}

/// Scratch of the sender thread for its write steps, one for the whole run of the thread:
/// nothing is allocated for a step once the first ones have set the capacities.
#[derive(Default)]
pub(super) struct WriteScratch {
    /// Messages the steps are through with: emptied into the pool by the step that put some
    /// there.
    pub(super) free: Vec<Message>,
    /// Messages of a step that were written: classified as unacked, requeued or freed when
    /// the step is over.
    pub(super) buff: VecDeque<Message>,
    /// What a step took off the slot and has not looked at yet.
    pub(super) batch: VecDeque<Message>,
}

/// What a write step reads of the thread's context.
struct StepEnv<'a> {
    messages: &'a Mutex<MessList>,
    mempools: &'a Mutex<MempoolList>,
    status_emitter: &'a StatusEmitter,
    peers: &'a PeerTables,
    topic_keys: &'a TopicKeys,
    #[cfg(test)]
    test_name: &'a str,
}

impl StepEnv<'_> {
    #[cfg(test)]
    fn test_name(&self) -> &str {
        self.test_name
    }
    #[cfg(not(test))]
    #[inline]
    fn test_name(&self) -> &str {
        ""
    }
}

impl<'a> From<&'a WriteCtx> for StepEnv<'a> {
    fn from(ctx: &'a WriteCtx) -> Self {
        StepEnv {
            messages: &ctx.messages,
            mempools: &ctx.mempools,
            status_emitter: &ctx.status_emitter,
            peers: &ctx.peers,
            topic_keys: &ctx.topic_keys,
            #[cfg(test)]
            test_name: &ctx.test_name,
        }
    }
}

/// Holds every message of the step (the batch taken off the slot, the pending write buffer
/// and what was written) while a step writes, so an unwind returns them in exact ascending
/// order. Borrows the thread's vectors, the queue and the pool of the slot: nothing is
/// allocated or cloned for a step.
struct WriteBatchGuard<'a> {
    ix: usize,
    messages: &'a Mutex<MessList>,
    /// Messages of the slot, outside the queue lock.
    count: &'a SlotCount,
    mempool: &'a Mutex<Mempool>,
    to_requeue: Vec<Message>,
    buff: &'a mut VecDeque<Message>,
    batch: &'a mut VecDeque<Message>,
    write_buf: WriteBuffer,
    current: Option<Message>,
}

impl Drop for WriteBatchGuard<'_> {
    fn drop(&mut self) {
        if self.to_requeue.is_empty()
            && self.buff.is_empty()
            && self.write_buf.frames.is_empty()
            && self.current.is_none()
            && self.batch.is_empty()
        {
            return;
        }
        let mut ml = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            // Ahead of what the queue got meanwhile: these were taken earlier, their numbers
            // are lower, and a step sends a slot in ascending order only.
            if self.to_requeue.is_empty()
                && self.buff.is_empty()
                && self.write_buf.frames.is_empty()
                && self.current.is_none()
            {
                // Normal `WouldBlock` with an unsent tail in `batch`: no temporary `Vec`.
                if slot.is_empty() {
                    std::mem::swap(slot, self.batch);
                } else if self.batch.len() > slot.len() {
                    self.batch.extend(slot.drain(..));
                    std::mem::swap(slot, self.batch);
                } else {
                    for m in self.batch.drain(..).rev() {
                        slot.push_front(m);
                    }
                }
            } else {
                // General unwind / disconnect path: prepend directly in reverse FIFO order.
                for m in self.batch.drain(..).rev() {
                    slot.push_front(m);
                }
                if let Some(m) = self.current.take() {
                    slot.push_front(m);
                }
                for (_, mess) in self.write_buf.frames.drain(..).rev() {
                    if let Some(m) = mess {
                        slot.push_front(m);
                    }
                }
                for m in self.buff.drain(..).rev() {
                    slot.push_front(m);
                }
                for m in self.to_requeue.drain(..).rev() {
                    slot.push_front(m);
                }
            }
            slot_count_set_queued(self.count, slot.len());
        } else {
            drop(ml);
            print_error!(&format!(
                "write_stream: messages index out of bounds {}",
                self.ix
            ));
            if let Ok(mut mp) = self.mempool.lock() {
                for m in self.to_requeue.iter() {
                    m.free_locked(&mut mp);
                }
                for m in self.buff.iter() {
                    m.free_locked(&mut mp);
                }
                for (_, mess) in self.write_buf.frames.iter() {
                    if let Some(m) = mess {
                        m.free_locked(&mut mp);
                    }
                }
                if let Some(m) = self.current.as_ref() {
                    m.free_locked(&mut mp);
                }
                for m in self.batch.iter() {
                    m.free_locked(&mut mp);
                }
            }
            self.to_requeue.clear();
            self.buff.clear();
            self.write_buf.frames.clear();
            self.current = None;
            self.batch.clear();
        }
    }
}

/// One non-blocking step of writing through the data socket of a slot ([`step`]) on the
/// scratch of the thread, with the thread's errors reported.
#[cfg(test)]
pub(super) fn write_slot(s: &mut WriteStream, ctx: &WriteCtx, scratch: &mut WriteScratch) {
    write_slot_at(s, ctx, scratch, None);
}

fn write_slot_at(
    s: &mut WriteStream,
    ctx: &WriteCtx,
    scratch: &mut WriteScratch,
    turn_now: Option<Instant>,
) {
    let env = StepEnv::from(ctx);
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        step(
            s,
            &env,
            &mut scratch.free,
            &mut scratch.buff,
            &mut scratch.batch,
            turn_now,
        );
    }));
    if let Err(payload) = step {
        let msg = format!(
            "sender write task panicked: {}",
            crate::status::panic_payload_message(payload.as_ref())
        );
        print_error!(&msg);
        // What the step did not get to return to the pool is dropped, as it was before the
        // unwind: it must not go into the pool of the next step.
        scratch.free.clear();
        // Nothing stays in flight: the connection closes with its messages back in the slot.
        s.abort_pending(ctx);
        s.has_close_request = true;
        ctx.status_emitter
            .emit(LNR_SENDER_SEND_ERROR, &route_label(&s.topic), "", &msg);
    }
}

/// A step a test calls itself: vectors of its own, the wire keys never kept from the call
/// before, and the count of a slot the test filled by hand published as a queued message
/// does it.
#[cfg(test)]
pub(super) fn write_step(
    s: &mut WriteStream,
    messages: &Mutex<MessList>,
    mempools: &Mutex<MempoolList>,
    status_emitter: &StatusEmitter,
    free: &mut Vec<Message>,
) {
    publish_slot_count(s, messages);
    s.peer_keys = None;
    step(
        s,
        &StepEnv {
            messages,
            mempools,
            status_emitter,
            peers: &PeerTables::default(),
            topic_keys: &TopicKeys::default(),
            test_name: "",
        },
        free,
        &mut VecDeque::new(),
        &mut VecDeque::new(),
        None,
    );
}

/// A step a test calls itself with a context of its own ([`write_step`]).
#[cfg(test)]
pub(super) fn write_stream(s: &mut WriteStream, ctx: &WriteCtx, free: &mut Vec<Message>) {
    publish_slot_count(s, &ctx.messages);
    s.peer_keys = None;
    step(
        s,
        &StepEnv::from(ctx),
        free,
        &mut VecDeque::new(),
        &mut VecDeque::new(),
        None,
    );
}

#[cfg(test)]
fn publish_slot_count(s: &WriteStream, messages: &Mutex<MessList>) {
    let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(slot) = ml.get_mut(s.ix) {
        slot_count_set_queued(&s.unacked_count, slot.len());
    }
}

/// `connection_key` and the topic map of the wire for the batch at hand. From the stream's
/// copy `keys` while it is current (the generation of `peers` is the one it was taken under,
/// and the map was built with every topic key there is), else the wire is locked to take a
/// new one. `None` without a wire. Taken after the batch is off the slot: a message admitted
/// by a replaced wire comes with the generation already moved.
fn peer_keys<'a>(
    wire: &Option<Arc<Mutex<PeerWire>>>,
    gen: &mut u64,
    keys: &'a mut Option<(i32, TopicMap)>,
    peers: &PeerTables,
    topic_keys: &TopicKeys,
) -> Option<(i32, &'a TopicMap)> {
    let now_gen = peers.gen.load(Ordering::Acquire);
    let keys_len = topic_keys.len.load(Ordering::Acquire);
    if !keys
        .as_ref()
        .is_some_and(|(_, map)| *gen == now_gen && map.built_for >= keys_len)
    {
        *keys = wire.as_ref().map(|wire| {
            let mut w = wire.lock().unwrap_or_else(|e| e.into_inner());
            (w.connection_key, w.topic_map(topic_keys))
        });
        *gen = now_gen;
    }
    keys.as_ref().map(|(key, map)| (*key, map))
}

/// One non-blocking step of writing through the data socket of a slot: any unsent bytes left
/// from the last step, then everything queued for the peer, coalesced in the write buffer up
/// to [`settings::WRITE_BUFFER_CAPACITY`] per write. What the socket did not take stays with
/// the connection and the rest of the batch goes back to the slot: both are written by the
/// next step. The queue is taken once per batch and looked at without its lock in between;
/// the pool once per fill of the buffer. `free`, `buff` and `batch` are the thread's vectors
/// ([`WriteScratch`]).
fn step(
    s: &mut WriteStream,
    env: &StepEnv,
    free: &mut Vec<Message>,
    buff: &'_ mut VecDeque<Message>,
    batch: &'_ mut VecDeque<Message>,
    turn_now: Option<Instant>,
) {
    if s.has_close_request || test_write_stream_paused(&s.address) {
        return;
    }
    if s.stream.is_none() {
        s.has_close_request = true;
        return;
    }
    let ix = s.ix;
    let mut last_send_mess_number = s.last_send_mess_number;
    // The pool of the slot, kept from the first step of a connection on: the list only grows,
    // so a step takes neither its lock nor a reference.
    if s.mempool.is_none() {
        // A `match` on `mempools.lock()..` keeps its guard until the end of the whole `match`, so
        // the pool is taken in a statement of its own: the list is not held over the error report.
        let mempool = env
            .mempools
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(ix)
            .cloned();
        match mempool {
            Some(mempool) => s.mempool = Some(mempool),
            None => {
                print_error!(&format!("write_stream: mempool index out of bounds {}", ix));
                s.is_active = false;
                s.has_close_request = true;
                return;
            }
        }
    }
    let mempool = s
        .mempool
        .as_ref()
        .expect("the pool of the slot is set above");
    let tcp = s.stream.as_mut().expect("an open connection has a socket");
    let messages = env.messages;
    let status_emitter = env.status_emitter;
    // Holds every message of the step so an unwind returns them in exact ascending order.
    let mut guard = WriteBatchGuard {
        ix,
        messages,
        count: &s.unacked_count,
        mempool,
        to_requeue: Vec::new(),
        buff,
        batch,
        write_buf: std::mem::take(&mut s.write_buf),
        current: None,
    };
    let mut is_shutdown = false;
    'step: {
        // Any bytes the socket had no room for on the previous step go first.
        if !guard.write_buf.is_empty() {
            let had_messages = guard.write_buf.has_messages();
            match guard
                .write_buf
                .flush(tcp, guard.buff, &mut s.pong_wait_since)
            {
                Ok(true) => {}
                Ok(false) => break 'step,
                Err(err) => {
                    if had_messages && status_emitter.is_enabled() {
                        emit_flush_failed(status_emitter, &s.address, &err);
                    }
                    guard.write_buf.drain_messages_into(guard.buff);
                    is_shutdown = true;
                    break 'step;
                }
            }
        }
        // The socket is not read here: the poll reports a pong and the peer's close
        // (`peer_readable`) — the socket is always registered for reading.
        // Messages the peer did not list the topic of: freed together after the batch.
        let mut dropped = Vec::new();
        loop {
            // The queue is not taken again while its count says nothing was put there.
            if slot_count_queued(guard.count) == 0 {
                break;
            }
            {
                let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                if test_take_panic_write_messages(env.test_name()) {
                    panic!("injected write_messages panic");
                }
                if let Some(slot) = ml.get_mut(ix) {
                    // The slot keeps its allocation: the batch is the vector of the thread.
                    std::mem::swap(&mut *guard.batch, slot);
                    slot_count_set_queued(guard.count, 0);
                }
            }
            if guard.batch.is_empty() {
                break;
            }
            if is_shutdown {
                guard.buff.extend(guard.batch.drain(..));
                break;
            }
            // Taken after the batch: at least the hello-ack every message of the batch
            // was admitted by (`ensure_send_route`). The key map is a snapshot: it is a
            // lookup per message, without a lock.
            let peer_keys = peer_keys(
                &s.wire,
                &mut s.wire_gen,
                &mut s.peer_keys,
                env.peers,
                env.topic_keys,
            );
            // The pool for the frames of this batch: taken before the first one, let go
            // before a flush, an error report or the end of the batch. `None` taken and
            // refused (poisoned): the frame is not appended.
            let mut pool: Option<std::sync::MutexGuard<'_, Mempool>> = None;
            while let Some(mess) = guard.batch.pop_front() {
                let num_mess = mess.number_mess;
                let topic_key = match peer_keys.as_ref() {
                    Some((connection_key, map)) => match map.get(mess.listener_topic_key) {
                        Some(key) => Some((*connection_key, key)),
                        // The peer did not list this topic in any hello-ack: the message
                        // is dropped here, never sent under a key of our own numbering.
                        None => {
                            last_send_mess_number = num_mess;
                            let _ = pool.take();
                            // The status names the topic of the message: one stream
                            // carries every topic of the peer, the route's label is only
                            // the first of them.
                            let topic_name = env
                                .topic_keys
                                .topic_name(mess.listener_topic_key)
                                .unwrap_or_else(|| route_label(&s.topic));
                            print_error!(&format!(
                                "message #{} to {} dropped: topic {} is not in the peer's hello-ack",
                                num_mess, s.address, topic_name
                            ));
                            status_emitter.emit_msg(
                                LNR_SENDER_SEND_ERROR,
                                &topic_name,
                                &s.address,
                                StatusMsg::TopicNotListedByPeer,
                                &[&num_mess.to_string()],
                            );
                            dropped.push(mess);
                            continue;
                        }
                    },
                    None => None,
                };
                if !is_shutdown && last_send_mess_number < num_mess {
                    last_send_mess_number = num_mess;
                    guard.current = Some(mess);
                    if test_take_panic_write_task(env.test_name()) {
                        let _ = pool.take();
                        panic!("injected write task panic");
                    }
                    let frame = guard.current.as_ref().unwrap();
                    let ok = match pool.as_mut() {
                        Some(mp) => {
                            frame.append_wire_frame_locked(mp, topic_key, &mut guard.write_buf.buf)
                        }
                        None => match mempool.lock() {
                            Ok(mut mp) => {
                                let ok = frame.append_wire_frame_locked(
                                    &mut mp,
                                    topic_key,
                                    &mut guard.write_buf.buf,
                                );
                                pool = Some(mp);
                                ok
                            }
                            Err(_) => false,
                        },
                    };
                    if !ok {
                        let _ = pool.take();
                        is_shutdown = true;
                        guard.write_buf.drain_messages_into(guard.buff);
                        if let Some(m) = guard.current.take() {
                            guard.buff.push_back(m);
                        }
                        status_emitter.emit_msg(
                            LNR_SENDER_SEND_ERROR,
                            &route_label(&s.topic),
                            "",
                            StatusMsg::WriteFailed,
                            &[&s.address],
                        );
                        break 'step;
                    }
                    let end = guard.write_buf.buf.len();
                    guard.write_buf.push_frame(end, guard.current.take());
                    if guard.write_buf.unsent_len() >= settings::WRITE_BUFFER_CAPACITY {
                        let _ = pool.take();
                        match guard
                            .write_buf
                            .flush(tcp, guard.buff, &mut s.pong_wait_since)
                        {
                            Ok(true) => {}
                            Ok(false) => break 'step,
                            Err(err) => {
                                if status_emitter.is_enabled() {
                                    emit_flush_failed(status_emitter, &s.address, &err);
                                }
                                guard.write_buf.drain_messages_into(guard.buff);
                                is_shutdown = true;
                                break 'step;
                            }
                        }
                    }
                } else {
                    guard.buff.push_back(mess);
                }
            }
            drop(pool);
            Message::free_all(&mut dropped, mempool);
        }
        if !is_shutdown && !guard.write_buf.is_empty() {
            match guard
                .write_buf
                .flush(tcp, guard.buff, &mut s.pong_wait_since)
            {
                Ok(true) => {}
                Ok(false) => break 'step,
                Err(err) => {
                    if status_emitter.is_enabled() {
                        emit_flush_failed(status_emitter, &s.address, &err);
                    }
                    guard.write_buf.drain_messages_into(guard.buff);
                    is_shutdown = true;
                    break 'step;
                }
            }
        }
    }
    // What was written is final: freed, or kept for the listener's ACK, or (the connection
    // is lost) put back for `check_streams_close` to persist.
    if test_take_panic_write_lock(env.test_name()) {
        panic!("injected write_lock panic");
    }
    let last_mess_number = s.last_mess_number;
    if is_shutdown && !s.unacked.is_empty() {
        guard.to_requeue.extend(s.unacked.drain(..));
    }
    while let Some(mess) = guard.buff.pop_front() {
        let num_mess = mess.number_mess;
        if last_mess_number >= num_mess {
            free.push(mess);
        } else if is_shutdown {
            // Back to the send slot: check_streams_close persists at-least-once ones.
            guard.to_requeue.push(mess);
        } else if mess.at_least_once_delivery() {
            s.unacked.push_back(mess);
        } else {
            free.push(mess);
        }
    }
    if !is_shutdown {
        s.write_buf = std::mem::take(&mut guard.write_buf);
    }
    s.sync_unacked_count();
    s.last_send_mess_number = last_send_mess_number;
    // The clock of the turn is taken before the steps of the other slots: dated from it, the
    // first ping after a long turn would go out early by the length of the turn.
    s.last_write = turn_now.unwrap_or_else(Instant::now);
    s.is_active = !s.write_buf.is_empty();
    if is_shutdown {
        s.is_active = false;
        s.has_close_request = true;
    }
    Message::free_all(free, mempool);
}

/// The room an idle turn leaves a slot's queue and the vectors of the thread: what a queue of
/// this many messages needs. The room shrinks down to it, below it nothing is given back: a
/// small queue does not allocate again on its next message.
const IDLE_CAPACITY: usize = 64;

/// Gives back, on a turn without a write step, the room a burst grew: the queue of a slot
/// left empty ([`WriteScratch`] keeps the batch of a step, the slot keeps its allocation, so
/// neither allocates on a step) and the vectors of the thread, down to
/// [`IDLE_CAPACITY`]. A slot that still holds messages is left as it is. Whether a slot is
/// empty is seen in the slot itself, under the queue lock: a slot without a stream is
/// shrunk as well.
pub(super) fn shrink_idle(ctx: &WriteCtx, scratch: &mut WriteScratch) {
    {
        let mut ml = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        for slot in ml.iter_mut() {
            if slot.capacity() > IDLE_CAPACITY && slot.is_empty() {
                slot.shrink_to(IDLE_CAPACITY);
            }
        }
    }
    if scratch.free.capacity() > IDLE_CAPACITY {
        scratch.free.shrink_to(IDLE_CAPACITY);
    }
    for vec in [&mut scratch.buff, &mut scratch.batch] {
        if vec.capacity() > IDLE_CAPACITY {
            vec.shrink_to(IDLE_CAPACITY);
        }
    }
}

fn emit_flush_failed(status_emitter: &StatusEmitter, address: &str, err: &std::io::Error) {
    let err_s = err.to_string();
    let kind_s = err.kind().to_string();
    status_emitter.emit_msg(
        LNR_SENDER_SEND_ERROR,
        "",
        "",
        StatusMsg::FlushFailed,
        &[address, &err_s, &kind_s],
    );
}

/// What reading a data socket finds. After the hello-ack the listener writes pongs only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SocketRead {
    /// Nothing to read, and the peer has not closed.
    Silent,
    /// Bytes from the listener: a pong.
    Pong,
    /// EOF, a reset or another hard error: the peer is gone.
    Closed,
}

/// Reads the pongs off a data socket without blocking. Every byte is taken, so the peer's
/// close behind a pong is seen in the same call.
pub(super) fn read_pongs(tcp_stream: &mut TcpStream) -> SocketRead {
    let mut buf = [0u8; 256];
    let mut read = SocketRead::Silent;
    loop {
        match tcp_stream.read(&mut buf) {
            Ok(0) => {
                read = SocketRead::Closed;
                break;
            }
            Ok(_) => read = SocketRead::Pong,
            Err(err) => {
                if !matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) {
                    read = SocketRead::Closed;
                }
                break;
            }
        }
    }
    read
}

/// Reads up to the end of `buf`; `Ok(false)` when the socket ran dry before that.
fn read_up(tcp_stream: &mut TcpStream, buf: &mut [u8], got: &mut usize) -> std::io::Result<bool> {
    loop {
        match tcp_stream.read(&mut buf[*got..]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "hello-ack: connection closed",
                ));
            }
            Ok(len) => {
                *got += len;
                if *got == buf.len() {
                    return Ok(true);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
            Err(err) => return Err(err),
        }
    }
}

/// Writes a frame from `*sent` on. `Ok(true)` when all of it is out, `Ok(false)` when the
/// socket had no room and the rest waits for the next step.
fn write_frame(
    tcp_stream: &mut TcpStream,
    frame: &[u8],
    sent: &mut usize,
) -> std::io::Result<bool> {
    loop {
        match tcp_stream.write(&frame[*sent..]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "socket closed",
                ));
            }
            Ok(len) => {
                *sent += len;
                if *sent == frame.len() {
                    return Ok(true);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
            Err(err) => return Err(err),
        }
    }
}

/// Keeps every idle data connection alive and tells a silent peer from a gone one:
/// a connection silent for [`settings::SENDER_PING_INTERVAL_MS`] gets a ping, the listener answers
/// with a pong, and the oldest ping left unanswered for [`settings::SENDER_PONG_TIMEOUT_MS`]
/// costs the connection (`has_close_request`, then the usual close path). Called while no write
/// step is on the stream. `now` is the loop's clock.
/// A connection that wrote nothing for a ping interval is pinged; a pong that does not come in
/// time closes it. An idle one also gives back the buffer a burst of big frames grew.
pub(super) fn ping_idle_streams(streams: &mut WriteStreamList, now: Instant) -> (bool, bool) {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
    let mut close_requested = false;
    let mut activated = false;
    for stream in streams.iter_mut() {
        if stream.is_active || stream.has_close_request || stream.is_closed {
            continue;
        }
        if stream.stream.is_none() {
            continue;
        }
        // The socket is not read here on the common path: a pong and the peer's close come
        // from the poll (`peer_readable`), which clears the wait.
        if stream
            .pong_wait_since
            .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
        {
            // One look before the verdict: a pong that came within this turn, after the
            // events of the poll, is on the socket still. The only read of the step.
            if let Some(tcp) = stream.stream.as_mut() {
                match read_pongs(tcp) {
                    SocketRead::Closed => {}
                    SocketRead::Pong => {
                        stream.pong_wait_since = None;
                        continue;
                    }
                    SocketRead::Silent => {}
                }
            }
            stream.has_close_request = true;
            close_requested = true;
            continue;
        }
        if now.saturating_duration_since(stream.last_write) < interval {
            continue;
        }
        stream.write_buf.shrink();
        let ping = hello::ping_frame();
        let mut sent = 0;
        let res = stream
            .stream
            .as_mut()
            .map(|tcp| write_frame(tcp, &ping, &mut sent));
        match res {
            Some(Ok(true)) => {
                stream.last_write = now;
                stream.pong_wait_since.get_or_insert(now);
            }
            // The peer is not reading: a ping in part would corrupt the stream, so the rest
            // of it waits with the connection for room.
            Some(Ok(false)) => {
                stream.hold_ping(&ping, sent);
                activated = true;
            }
            Some(Err(_)) | None => {
                stream.has_close_request = true;
                close_requested = true;
            }
        }
    }
    (close_requested, activated)
}

pub(super) fn check_streams_close(streams: &mut WriteStreamList, ctx: &WriteCtx) {
    for stream in streams.iter_mut() {
        if stream.has_close_request && stream.is_active {
            stream.abort_pending(ctx);
        }
        if stream.has_close_request && !stream.is_closed && !stream.is_active {
            if let Some(tcp) = stream.stream.as_ref() {
                let _ = tcp.shutdown(std::net::Shutdown::Both);
            }
            stream.stream = None;
            let ix = stream.ix;
            let connection_key = stream.connection_key;
            let address = stream.address.clone();
            let topic = stream.topic.clone();
            // Unacked numbers precede everything still queued in the slot.
            let mut mess: Vec<Message> = stream.unacked.drain(..).collect();
            stream.sync_unacked_count();
            // What was in flight is persisted below: it may be acked after that.
            stream.unacked_stored = mess.iter().any(|m| m.at_least_once_delivery());
            {
                let mut ml = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = ml.get_mut(ix) {
                    mess.extend(slot.drain(..));
                    slot_count_set_queued(&stream.unacked_count, 0);
                } else {
                    print_error!(&format!(
                        "check_streams_close: messages index out of bounds {}",
                        ix
                    ));
                }
            }
            if !mess.is_empty() {
                save_mess_to_db(
                    mess,
                    &ctx.db,
                    ix,
                    connection_key,
                    &ctx.mempools,
                    &ctx.status_emitter,
                );
            }
            ctx.status_emitter.emit_msg(
                LNR_SENDER_ROUTE_LOST,
                &route_label(&topic),
                "",
                StatusMsg::StreamClosed,
                &[&address],
            );
            let listener_name = stream.listener_name.clone();
            // A connection that did not last counts as a failed attempt: a peer that takes the
            // hello and drops the socket is not reconnected in a tight loop. To last, a connection
            // has to outlive the longest pause of the schedule: a peer that drops its connections
            // a little later would start the schedule over on every one of them. A connection
            // that lasted starts the schedule over.
            let backoff = if stream.opened_at.elapsed()
                >= Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS)
            {
                ReconnectBackoff::default()
            } else {
                stream.backoff.failed(Instant::now())
            };
            {
                let mut q = ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
                if !q.iter().any(|a| a.ix == ix) {
                    q.push(Address {
                        ix,
                        connection_key,
                        address,
                        topic,
                        listener_name,
                        unacked_count: stream.unacked_count.clone(),
                        backoff,
                    });
                }
            }

            // The address is back in the queue: outside backoff it reconnects on the next turn
            // of the loop, not on the next 10 s round. Until the new hello-ack is in, the route counts as ready and
            // takes messages that the ack may refuse.
            ctx.is_new_addr.store(true, Ordering::Relaxed);
            stream.is_closed = true;
        }
    }
}

pub(super) fn save_mess_to_db(
    mess: Vec<Message>,
    db: &Mutex<dyn Store>,
    ix: usize,
    connection_key: i32,
    mempools: &Mutex<MempoolList>,
    status_emitter: &StatusEmitter,
) {
    let mut last_send_mess_number: u64 = 0;
    // Both store calls below end their lock before the error is reported: `status_cb` and the
    // log callback may call back into the store.
    let last_number = db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_last_mess_number_for_sender(connection_key);
    if let Ok(num) = last_number {
        last_send_mess_number = num;
    } else {
        print_error!(format!(
            "couldn't db.get_last_mess_number_for_sender, connection_key {}",
            connection_key
        ));
        if status_emitter.is_enabled() {
            let ck = connection_key.to_string();
            status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                "",
                "",
                StatusMsg::GetLastMessNumberConnKey,
                &[&ck],
            );
        }
    }
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!(
                "save_mess_to_db: mempool index out of bounds {}",
                ix
            ));
            return;
        }
    };

    // Important: free messages we are not going to persist. The remaining ones are freed by
    // `save_messages_from_sender` on the store (frees encoded messages internally).
    let mut to_save: Vec<Message> = Vec::new();
    let mut to_free: Vec<Message> = Vec::new();
    for m in mess {
        if m.at_least_once_delivery() && m.number_mess > last_send_mess_number {
            to_save.push(m);
        } else {
            to_free.push(m);
        }
    }

    if !to_save.is_empty() {
        let saved = {
            let _log = crate::log::Deferring::enter();
            let mut store = db.lock().unwrap_or_else(|e| e.into_inner());
            store.save_messages_from_sender(&mempool, connection_key, to_save)
        };
        if let Err(err) = saved {
            print_error!(&format!(
                "db.save_messages_from_sender, connection_key {}, err {}",
                connection_key, err
            ));
            if status_emitter.is_enabled() {
                let ck = connection_key.to_string();
                let err_s = err.to_string();
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::SaveMessagesFromSender,
                    &[&ck, &err_s],
                );
            }
        }
    }

    Message::free_all(&mut to_free, &mempool);
}

/// The store of a connection that dropped with messages in flight, against the listener's ack
/// of now: what the ack covers is freed, the rest is put back for the next connect.
fn ack_stored_messages(
    db: &Mutex<dyn Store>,
    mempools: &Mutex<MempoolList>,
    ix: usize,
    connection_key: i32,
    status_emitter: &StatusEmitter,
) {
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!(
                "ack_stored_messages: mempool index out of bounds {}",
                ix
            ));
            return;
        }
    };
    // The lines the store raises itself are deferred until its lock is released: the log
    // callback may call back into the store.
    let stored = {
        let _log = crate::log::Deferring::enter();
        let mut store = db.lock().unwrap_or_else(|e| e.into_inner());
        store.load_messages_for_sender(&mempool, connection_key)
    };
    match stored {
        Ok(stored) => save_mess_to_db(stored, db, ix, connection_key, mempools, status_emitter),
        Err(err) => {
            print_error!(&format!(
                "db.load_messages_for_sender, connection_key {}, err {}",
                connection_key, err
            ));
            if status_emitter.is_enabled() {
                let ck = connection_key.to_string();
                let err_s = err.to_string();
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::LoadMessagesForSender,
                    &[&ck, &err_s],
                );
            }
        }
    }
}

/// End of the sender thread: nothing is in flight (a step ends with the thread's turn), so
/// what is queued for the peers is persisted right away. The ack of a connection that dropped
/// may have come since: its store is read against it one last time.
/// Every connection is let go: what is in flight or queued goes to the store, to be sent
/// after a restart.
pub(super) fn close_streams(streams: &mut WriteStreamList, ctx: &WriteCtx) {
    for s in streams.iter_mut() {
        s.has_close_request = true;
        s.abort_pending(ctx);
    }
    for (ix, s) in streams.iter().enumerate() {
        if s.unacked_stored {
            ack_stored_messages(
                &ctx.db,
                &ctx.mempools,
                ix,
                s.connection_key,
                &ctx.status_emitter,
            );
        }
    }
    let mut pending: Vec<(usize, i32, Vec<Message>)> = Vec::new();
    {
        let mut messages = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        for (ix, mess) in messages.iter_mut().enumerate() {
            let mut mess_for_send: Vec<Message> = streams
                .get_mut(ix)
                .map(|st| {
                    let drained = st.unacked.drain(..).collect();
                    st.sync_unacked_count();
                    drained
                })
                .unwrap_or_default();
            mess_for_send.extend(mess.drain(..));
            if let Some(st) = streams.get_mut(ix) {
                slot_count_set_queued(&st.unacked_count, 0);
            }
            if mess_for_send.is_empty() {
                continue;
            }
            let connection_key = streams
                .get(ix)
                .map(|s| s.connection_key)
                .or_else(|| {
                    ctx.addrs_new
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .find(|a| a.ix == ix)
                        .map(|a| a.connection_key)
                })
                .or_else(|| {
                    ctx.slot_connection_keys
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(ix)
                        .copied()
                });
            if let Some(connection_key) = connection_key {
                pending.push((ix, connection_key, mess_for_send));
            }
        }
    }
    for (ix, connection_key, mess_for_send) in pending {
        save_mess_to_db(
            mess_for_send,
            &ctx.db,
            ix,
            connection_key,
            &ctx.mempools,
            &ctx.status_emitter,
        );
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// Test driver of the connect machine: runs it on the poll and writability flags of `io` until
/// no attempt is in flight or `wait` runs out. Returns what [`Connects::start`] does. The
/// `sync_write_interest` of the end of a turn is the caller's.
#[cfg(all(test, feature = "sqlite"))]
pub(super) fn drive_connects(
    io: &mut Io,
    streams: &mut WriteStreamList,
    ctx: &WriteCtx,
    wait: Duration,
) -> Option<Instant> {
    let mut connects = Connects::default();
    let mut events = mio::Events::with_capacity(64);
    let deadline = Instant::now() + wait;
    let mut retry_at = connects.start(io, streams, ctx, Instant::now());
    while !connects.is_empty() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let mut until = deadline.min(connects.next_deadline().unwrap_or(deadline));
        // `drive_connects` has no waker on `Connects`, so cap poll sleep while DNS is active.
        if connects
            .resolver
            .as_ref()
            .is_some_and(|r| !r.in_flight.is_empty())
        {
            until = until.min(now + Duration::from_millis(5));
        }
        if io
            .poll
            .poll(&mut events, Some(until.saturating_duration_since(now)))
            .is_err()
        {
            break;
        }
        for event in &events {
            let token = event.token();
            if token == WAKE_TOKEN || token.0 < CONNECT_TOKEN {
                continue;
            }
            if let Some(at) = connects.advance(token, io, streams, ctx, Instant::now()) {
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
        }
        if let Some(at) = connects.poll_resolved(io, streams, ctx, Instant::now()) {
            retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
        }
        if let Some(at) = connects.expire(io, streams, ctx, Instant::now()) {
            retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
        }
    }
    retry_at
}

/// [`drive_connects`] on a poll of its own, followed by the `sync_write_interest` of the end of
/// a turn. Returns what [`Connects::start`] does.
#[cfg(all(test, feature = "sqlite"))]
pub(super) fn append_streams(
    poll: &mut mio::Poll,
    streams: &mut WriteStreamList,
    ctx: &WriteCtx,
    wait: Duration,
) -> Option<Instant> {
    let mut io = Io {
        poll,
        write_interest: Vec::new(),
    };
    let retry_at = drive_connects(&mut io, streams, ctx, wait);
    sync_write_interest(&mut io, streams);
    retry_at
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn test_drop_write_batch_guard(
    ix: usize,
    messages: &Mutex<MessList>,
    count: &SlotCount,
    mempool: &Mutex<Mempool>,
    to_requeue: Vec<Message>,
    buff: &mut VecDeque<Message>,
    batch: &mut VecDeque<Message>,
    frames: VecDeque<(usize, Option<Message>)>,
    current: Option<Message>,
) {
    let write_buf = WriteBuffer {
        buf: Vec::new(),
        sent: 0,
        frames,
        messages: 0,
    };
    let guard = WriteBatchGuard {
        ix,
        messages,
        count,
        mempool,
        to_requeue,
        buff,
        batch,
        write_buf,
        current,
    };
    drop(guard);
}
