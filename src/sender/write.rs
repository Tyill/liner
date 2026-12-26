//! Sender thread: poll loop, data sockets, connect and hello. Nothing here blocks, so the
//! whole sender runs on one thread, like the listener; the API thread only queues and wakes it.
use super::*;

/// Wakes the thread: work queued, address added, close requested.
pub(super) const WAKE_TOKEN: Token = Token(usize::MAX);
/// Tokens of connect attempts are numbered from here; slot `ix` uses `Token(ix)`.
const CONNECT_TOKEN: usize = usize::MAX / 2;
const MAINTENANCE: Duration = Duration::from_millis(settings::SENDER_THREAD_WAIT_TIMEOUT_MS);

pub(super) fn sender_thread(ctx: Arc<WriteCtx>, mut poll: mio::Poll) {
    let mut io = Io { poll: &mut poll, write_interest: Vec::new() };
    let mut streams: WriteStreamList = Vec::new();
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut events = mio::Events::with_capacity(64);
        let mut connects = Connects::default();
        let mut prev_time: [u64; 2] = [common::current_time_ms(); 2];
        // Earliest retry of an address in reconnect backoff (see [`ReconnectBackoff`]).
        let mut retry_at: Option<Instant> = None;
        // The ping step runs at most once per maintenance period: under load every send wakes
        // this loop, and the step costs a read on every open connection.
        let mut ping_turn_at = Instant::now();
        let mut writable_ready: Vec<usize> = Vec::new();
        let mut writable_work: Vec<usize> = Vec::new();
        while !ctx.is_close.load(Ordering::Acquire) {
            let now = Instant::now();
            let mut timeout = MAINTENANCE;
            if let Some(at) = retry_at {
                timeout = timeout.min(at.saturating_duration_since(now));
            }
            if let Some(at) = connects.next_deadline() {
                timeout = timeout.min(at.saturating_duration_since(now));
            }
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
            writable_ready.clear();
            for event in &events {
                let token = event.token();
                if token == WAKE_TOKEN {
                    continue;
                }
                if token.0 >= CONNECT_TOKEN {
                    if let Some(at) = connects.advance(token, &mut io, &mut streams, &ctx, Instant::now()) {
                        retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
                    }
                    continue;
                }
                if event.is_writable() {
                    writable_ready.push(token.0);
                }
                if event.is_readable() || event.is_read_closed() || event.is_error() {
                    if let Some(stream) = streams.get(token.0) {
                        peer_readable(stream, &ctx);
                    }
                }
            }
            let now = Instant::now();
            if let Some(at) = connects.expire(&mut io, &mut streams, &ctx, now) {
                // (`Option::min` is not it: it gives `None` when either side is `None`.)
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
            let ctime = common::current_time_ms();
            if check_available_stream(&ctx.is_new_addr, ctime, &mut prev_time[0])
                || retry_at.is_some_and(|at| at <= now)
            {
                // `start` returns the earliest retry left in the queue (the loop wakes for it);
                // an address the round takes out of backoff is no longer waited for.
                retry_at = connects.start(&mut io, &mut streams, &ctx, now);
            }
            if test_take_panic_wdelay() {
                panic!("injected wdelay panic");
            }
            writable_streams(&streams, &ctx.messages, &mut writable_work);
            for n in 0..writable_work.len() {
                let ix = writable_work[n];
                if let Some(stream) = streams.get(ix) {
                    // A socket waiting on `Interest::WRITABLE` (`is_active`) only retries when
                    // the kernel reported it writable, avoiding EAGAIN spin on unrelated wakes.
                    let waiting_for_room = io.write_interest.get(ix).copied().unwrap_or(false)
                        && stream.lock().map(|s| s.is_active).unwrap_or(false);
                    if waiting_for_room && !writable_ready.contains(&ix) {
                        continue;
                    }
                    write_stream(stream, &ctx);
                }
            }
            if timeout_update_last_mess_number(ctime, &mut prev_time[1]){
                update_last_mess_number(&mut streams, &ctx);
            }
            check_streams_close(&streams, &ctx);
            if ping_turn_at.elapsed() >= MAINTENANCE {
                ping_turn_at = Instant::now();
                ping_idle_streams(&streams, ping_turn_at);
            }
            sync_write_interest(&mut io, &streams);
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
        close_streams(&streams, &ctx);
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
    fn register(&self, stream: &mut TcpStream, token: Token, interest: Interest) -> std::io::Result<()> {
        self.poll.registry().register(stream, token, interest)
    }

    fn reregister(&self, stream: &mut TcpStream, token: Token, interest: Interest) -> std::io::Result<()> {
        self.poll.registry().reregister(stream, token, interest)
    }
}

/// Slots the next write step is for: a frame is waiting for room, or messages arrived for an
/// open connection. Indices only: the messages lock is not held across a write. They go to
/// `out`, cleared first: the thread hands the same vector in every turn.
pub(super) fn writable_streams(streams: &WriteStreamList, messages: &Arc<Mutex<MessList>>, out: &mut Vec<usize>) {
    out.clear();
    let mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
    for (ix, mess) in mess_lock.iter().enumerate() {
        let Some(stream) = streams.get(ix) else {
            continue;
        };
        let Ok(s) = stream.lock() else {
            continue;
        };
        if s.has_close_request || s.is_closed {
            continue;
        }
        let fresh = mess
            .as_ref()
            .and_then(|m| m.last())
            .is_some_and(|last| last.number_mess > s.last_send_mess_number);
        if s.is_active || fresh {
            out.push(ix);
        }
    }
}

/// A data socket is readable: pongs, or the peer is gone. A frame half-written by then is void
/// with the connection: its message goes back to the slot, to be persisted with the rest.
fn peer_readable(stream: &Arc<Mutex<WriteStream>>, ctx: &WriteCtx) {
    let mut s = stream.lock().unwrap_or_else(|e| e.into_inner());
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

/// Keeps the write interest of every socket equal to its state: a socket waits for room only
/// while a frame is pending, the rest of the time it waits for the peer only.
pub(super) fn sync_write_interest(io: &mut Io, streams: &WriteStreamList) {
    io.write_interest.resize(streams.len(), false);
    for (ix, stream) in streams.iter().enumerate() {
        let want = match stream.lock() {
            Ok(s) => s.is_active,
            Err(_) => false,
        };
        if want == io.write_interest[ix] {
            continue;
        }
        let mut s = stream.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tcp) = s.stream.as_mut() {
            let interest = if want {
                Interest::READABLE | Interest::WRITABLE
            } else {
                Interest::READABLE
            };
            if io.reregister(tcp, Token(ix), interest).is_ok() {
                io.write_interest[ix] = want;
            }
        } else {
            // No socket: nothing is registered, so no writability interest either.
            io.write_interest[ix] = false;
        }
    }
}

pub(super) fn check_available_stream(is_new_addr: &Arc<AtomicBool>, ctime: u64, prev_time: &mut u64)->bool{
    if is_new_addr.load(Ordering::Relaxed)
        || (ctime - *prev_time) > settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS
    {
        is_new_addr.store(false, Ordering::Relaxed);
        *prev_time = ctime;
        true
    }else{
        false
    }
}

pub(super) fn timeout_update_last_mess_number(ctime: u64, prev_time: &mut u64)->bool{
    if ctime - *prev_time > settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS{
        *prev_time = ctime;
        true
    }else{
        false
    }
}

pub(super) fn update_last_mess_number(streams: &mut WriteStreamList, ctx: &WriteCtx){
    // A peer that closed after its write, or between the check before the write and the write
    // itself, is noticed here as well as by the poll (a pong read here is taken off the socket,
    // so it clears the ping wait too). Only for streams that wait for an ack.
    for stream_lock in streams.iter() {
        if let Ok(mut stream) = stream_lock.lock() {
            if !stream.is_active && !stream.is_closed && !stream.has_close_request && !stream.unacked.is_empty() {
                if let Some(tcp) = stream.stream.as_mut() {
                    match read_pongs(tcp) {
                        SocketRead::Closed => stream.has_close_request = true,
                        SocketRead::Pong => stream.pong_wait_since = None,
                        SocketRead::Silent => {}
                    }
                }
            }
        }
    }
    let mut connection_keys: Vec<(usize, i32)> = Vec::new();
    for (ix, stream_lock) in streams.iter().enumerate() {
        if let Ok(stream) = stream_lock.lock() {
            connection_keys.push((ix, stream.connection_key));
        }
    }
    let last_numbers: Vec<(usize, Result<u64, String>)> = {
        let mut db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
        connection_keys
            .iter()
            .map(|(ix, ck)| {
                (
                    *ix,
                    db.get_last_mess_number_for_sender(*ck)
                        .map_err(|err| err.to_string()),
                )
            })
            .collect()
    };
    for (ix, result) in last_numbers {
        match result{
            Ok(last_mess_number)=>{
                let mut mess_for_free = Vec::new();
                if let Some(stream_lock) = streams.get_mut(ix) {
                    if let Ok(mut s) = stream_lock.lock() {
                        mess_for_free = s.apply_ack(last_mess_number);
                    }
                } else {
                    print_error!(&format!("update_last_mess_number: stream index out of bounds {}", ix));
                    continue;
                }

                {
                    let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(ix) {
                        if let Some(mess) = slot.take() {
                            let mut mess_for_send = Vec::new();
                            for m in mess {
                                if last_mess_number < m.number_mess {
                                    mess_for_send.push(m);
                                } else {
                                    mess_for_free.push(m);
                                }
                            }
                            if !mess_for_send.is_empty() {
                                *slot = Some(mess_for_send);
                            }
                        }
                    }
                }
                if !mess_for_free.is_empty(){
                    let mempool = match ctx.mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
                        Some(mp) => mp.clone(),
                        None => {
                            print_error!(&format!("update_last_mess_number: mempool index out of bounds {}", ix));
                            continue;
                        }
                    };
                    Message::free_all(&mut mess_for_free, &mempool);
                }
            },
            Err(err)=>{
                print_error!(&format!("get_last_mess_number_for_sender from db, {}", err));
                ctx.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::GetLastMessNumber,
                    &[&err],
                );
            }
        }
    }
}

pub(super) fn connect_with_timeout(addr: &str, timeout: Duration) -> std::io::Result<std::net::TcpStream> {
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
            return Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::TimedOut, "connect timeout")));
        }
        match std::net::TcpStream::connect_timeout(&sock_addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::InvalidInput, "could not resolve address")))
}

/// Write the hello on a connected stream and read the listener's hello-ack. `Ok` only for a
/// successful ack; the stream stays blocking without a read timeout afterwards. The blocking
/// form for the API thread (`probe_peer`); the sender thread runs the same exchange in
/// [`Connects`].
pub(super) fn hello_handshake(stream: &mut std::net::TcpStream, hello_frame: &[u8]) -> std::io::Result<HelloAck>{
    use std::io::{Error, ErrorKind};
    if hello_frame.len() != hello::HELLO_FRAME_LEN{
        return Err(Error::new(ErrorKind::InvalidData, "hello frame is not built"));
    }
    // The ack carries the peer's topic table, so its length varies: the length prefix must be
    // one of a hello-ack (checked before anything is read or allocated for the rest).
    let mut prefix = [0u8; std::mem::size_of::<u32>()];
    stream.set_read_timeout(Some(Duration::from_millis(settings::SENDER_HELLO_TIMEOUT_MS)))?;
    stream.write_all(hello_frame)?;
    stream.read_exact(&mut prefix)?;
    let count = hello::ack_topics_count(u32::from_be_bytes(prefix) as usize).ok_or_else(|| {
        Error::new(ErrorKind::InvalidData, format!("hello-ack: unexpected frame length {}", u32::from_be_bytes(prefix)))
    })?;
    let mut frame: Vec<u8> = vec![0; hello::ack_frame_len(count)];
    frame[..std::mem::size_of::<u32>()].copy_from_slice(&prefix);
    if let Err(err) = stream.read_exact(&mut frame[std::mem::size_of::<u32>()..]){
        return Err(err);
    }
    let _ = stream.set_read_timeout(None);
    let ack = HelloAck::decode(&frame)
        .map_err(|err| Error::new(ErrorKind::InvalidData, format!("hello-ack: {:?}", err)))?;
    if ack.result != HelloResult::Ok{
        return Err(Error::new(ErrorKind::Other, format!("hello-ack: {:?}", ack.result)));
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
}

struct Attempt {
    token: Token,
    addr: Address,
    deadline: Instant,
    step: Step,
}

/// Where one connect attempt is.
enum Step {
    /// TCP connecting; the other addresses of the name are tried if this one refuses.
    Connecting {
        stream: TcpStream,
        rest: VecDeque<SocketAddr>,
        refused: Option<std::io::Error>,
    },
    /// The hello is written in part.
    Hello { stream: TcpStream, sent: usize },
    /// The hello-ack is read in part: the 4-byte length prefix, then the frame.
    Ack { stream: TcpStream, buf: Vec<u8>, got: usize },
    /// The attempt is over; its stream was handed to the slot.
    Done,
}

impl Connects {
    /// Only the test driver asks: the thread keeps its attempts till its poll times out.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    /// Earliest deadline of the attempts in flight.
    fn next_deadline(&self) -> Option<Instant> {
        self.attempts.iter().map(|a| a.deadline).min()
    }

    /// Start the queued addresses that are not in backoff (those go back to the queue) and
    /// return the earliest retry among the addresses left in backoff: the loop wakes for it.
    pub(super) fn start(&mut self, io: &mut Io, streams: &mut WriteStreamList, ctx: &WriteCtx, now: Instant) -> Option<Instant> {
        // Take the queue so we don't hold `addrs` across resolve/connect (ensure_send_route
        // also pushes here).
        let pending: Vec<Address> = std::mem::take(&mut *ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner()));
        for addr in pending {
            // In backoff after a failed attempt: waits for its time, no connect.
            if addr.backoff.retry_at.is_some_and(|at| at > now) {
                self.requeue(ctx, addr);
                continue;
            }
            let token = self.token();
            let mut attempt = match Attempt::begin(&addr, &ctx.hello_frame, token, now) {
                Ok(attempt) => attempt,
                Err(err) => {
                    let addr = connect_failed(addr, &err, streams, ctx);
                    self.requeue(ctx, addr);
                    continue;
                }
            };
            let Step::Connecting { stream, .. } = &mut attempt.step else {
                unreachable!("a new attempt connects");
            };
            if let Err(err) = io.register(stream, token, Interest::WRITABLE) {
                let addr = connect_failed(attempt.addr, &err, streams, ctx);
                self.requeue(ctx, addr);
                continue;
            }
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
    fn advance(&mut self, token: Token, io: &mut Io, streams: &mut WriteStreamList, ctx: &WriteCtx, now: Instant) -> Option<Instant> {
        let ix = self.by_token.get(&token).copied()?;
        let hello = ctx.hello_frame.clone();
        let Attempt { step, deadline, .. } = &mut self.attempts[ix];
        let outcome: std::io::Result<Option<(TcpStream, HelloAck)>> = loop {
            match std::mem::replace(step, Step::Done) {
                Step::Done => break Ok(None),
                Step::Connecting { stream, rest, refused } => {
                    match stream.take_error().ok().flatten() {
                        None => {
                            // Avoid Nagle + delayed-ACK ~40ms stalls on small end-of-batch writes.
                            let _ = stream.set_nodelay(true);
                            *deadline = now + Duration::from_millis(settings::SENDER_HELLO_TIMEOUT_MS);
                            *step = Step::Hello { stream, sent: 0 };
                            // The hello goes out in this same turn.
                        }
                        Some(_) => {
                            *step = Step::Connecting { stream, rest, refused };
                            match next_socket(step, token, io) {
                                Ok(()) => break Ok(None),
                                Err(err) => break Err(err),
                            }
                        }
                    }
                }
                Step::Hello { mut stream, mut sent } => {
                    let res = write_frame(&mut stream, &hello, &mut sent);
                    match res {
                        Ok(true) => *step = Step::Ack { stream, buf: vec![0; std::mem::size_of::<u32>()], got: 0 },
                        Ok(false) => {
                            *step = Step::Hello { stream, sent };
                            break Ok(None);
                        }
                        Err(err) => break Err(err),
                    }
                }
                Step::Ack { mut stream, mut buf, mut got } => {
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
            let _ = io.reregister(stream, token, Interest::READABLE);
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
    pub(super) fn expire(&mut self, _io: &mut Io,streams: &mut WriteStreamList, ctx: &WriteCtx, now: Instant) -> Option<Instant> {
        let mut retry_at: Option<Instant> = None;
        while let Some(ix) = self.attempts.iter().position(|a| a.deadline <= now) {
            let attempt = self.remove(ix);
            let what = match attempt.step {
                Step::Connecting { .. } => "connect",
                _ => "hello",
            };
            let err = std::io::Error::new(std::io::ErrorKind::TimedOut, format!("{} timeout", what));
            let addr = connect_failed(attempt.addr, &err, streams, ctx);
            if let Some(at) = addr.backoff.retry_at {
                retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
            }
            self.requeue(ctx, addr);
        }
        retry_at
    }
}

impl Attempt {
    fn begin(addr: &Address, hello: &[u8], token: Token, now: Instant) -> std::io::Result<Attempt> {
        use std::io::{Error, ErrorKind};
        use std::net::ToSocketAddrs;

        if hello.len() != hello::HELLO_FRAME_LEN {
            return Err(Error::new(ErrorKind::InvalidData, "hello frame is not built"));
        }
        let mut sock_addrs: VecDeque<SocketAddr> = addr.address.to_socket_addrs()?.collect();
        let sock_addr = sock_addrs
            .pop_front()
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "could not resolve address"))?;
        let stream = TcpStream::connect(sock_addr)?;
        Ok(Attempt {
            token,
            addr: addr.clone(),
            deadline: now + Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS),
            step: Step::Connecting { stream, rest: sock_addrs, refused: None },
        })
    }
}

/// The address refused or failed: the next one of the name, registered for the attempt.
fn next_socket(step: &mut Step, token: Token, io: &Io) -> std::io::Result<()> {
    let Step::Connecting { stream, rest, refused } = step else {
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
    Err(refused.take().unwrap_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout")
    }))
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
        std::io::Error::new(std::io::ErrorKind::InvalidData, format!("hello-ack: {:?}", err))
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
fn connect_ok(addr: Address, mut stream: TcpStream, ack: HelloAck, io: &mut Io, streams: &mut WriteStreamList, ctx: &WriteCtx) -> Option<Address> {
    let ix = addr.ix;
    let _ = stream.set_nodelay(true);
    // Registered for the attempt under its connect token: the same socket only changes
    // its token and interest (`register` of a registered source fails).
    if let Err(err) = io.reregister(&mut stream, Token(ix), Interest::READABLE) {
        return Some(connect_failed(addr, &err, streams, ctx));
    }
    let mempool = match ctx.mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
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
    if let Some(old_arc) = streams.get(ix) {
        let mut old = old_arc.lock().unwrap_or_else(|e| e.into_inner());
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
                if let Some(mut mess_for_send) = slot.take() {
                    mess_from_db.append(&mut mess_for_send);
                }
                *slot = Some(mess_from_db);
            } else {
                for m in prev_unacked {
                    m.free(&mempool);
                }
                print_error!(&format!("connect: messages index out of bounds {}", ix));
            }
        },
        Err(err)=>{
            if !prev_unacked.is_empty() {
                let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = mess_lock.get_mut(ix) {
                    if let Some(mut mess_for_send) = slot.take() {
                        prev_unacked.append(&mut mess_for_send);
                    }
                    *slot = Some(prev_unacked);
                } else {
                    for m in prev_unacked {
                        m.free(&mempool);
                    }
                }
            }
            print_error!(&format!("db.load_messages_for_sender, {} {}", addr.address, err));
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
    }else{
        print_error!(format!("couldn't db.get_last_mess_number_for_sender {}", addr.address));
    }
    // Drop already-ACKed messages loaded from the store so reconnect cannot
    // re-inflate the mempool with persisted at-least-once payloads.
    if last_ack_mess_number > 0 {
        let mut mess_lock = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(ix) {
            if let Some(mut queued) = slot.take() {
                let mut keep = Vec::new();
                for m in queued.drain(..) {
                    if last_ack_mess_number < m.number_mess {
                        keep.push(m);
                    } else {
                        m.free(&mempool);
                    }
                }
                if !keep.is_empty() {
                    *slot = Some(keep);
                }
            }
        }
    }
    let wire = Arc::new(Mutex::new(PeerWire::new(&ack, ctx.topic_keys.clone())));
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
        last_write: Instant::now(),
        pong_wait_since: None,
    };
    while ix >= streams.len() {
        streams.push(Arc::new(Mutex::new(WriteStream::new())));
    }
    streams[ix] = Arc::new(Mutex::new(wstream));
    // The new connection is registered for reading only. `sync_write_interest` reregisters a
    // socket only when the flag differs from the slot's state, so the flag of the connection
    // replaced here (it could have waited for room) must not outlive it.
    io.write_interest.resize(streams.len(), false);
    io.write_interest[ix] = false;
    None
}

/// A connect or hello that failed: the address comes back with its backoff set, for the queue.
fn connect_failed(mut addr: Address, err: &std::io::Error, _streams: &mut WriteStreamList, ctx: &WriteCtx) -> Address {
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
            if let Some(mess) = slot.take() {
                // Release messages before db — append_new_state/emit hold db then messages.
                drop(mess_lock);
                save_mess_to_db(mess, &ctx.db, addr.ix, addr.connection_key, &ctx.mempools, &ctx.status_emitter);
            }
        } else {
            print_error!(&format!("connect: messages index out of bounds on connect fail {}", addr.ix));
        }
    }
    // Next attempt after a growing pause, not on the next turn and not in 10 s.
    addr.backoff = addr.backoff.failed(Instant::now());
    addr
}

struct WriteBatchGuard {
    ix: usize,
    messages: Arc<Mutex<MessList>>,
    mempool: Arc<Mutex<Mempool>>,
    to_requeue: Vec<Message>,
    buff: VecDeque<Message>,
    write_buf: WriteBuffer,
    current: Option<Message>,
    in_flight: std::vec::IntoIter<Message>,
}

impl Drop for WriteBatchGuard {
    fn drop(&mut self) {
        let mut recovered = std::mem::take(&mut self.to_requeue);
        recovered.extend(self.buff.drain(..));
        for (_, mess) in self.write_buf.frames.drain(..) {
            if let Some(m) = mess {
                recovered.push(m);
            }
        }
        if let Some(m) = self.current.take() {
            recovered.push(m);
        }
        recovered.extend(self.in_flight.by_ref());
        if recovered.is_empty() {
            return;
        }
        let mut ml = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            if let Some(mut queued) = slot.take() {
                recovered.append(&mut queued);
            }
            *slot = Some(recovered);
        } else {
            print_error!(&format!("write_stream: messages index out of bounds {}", self.ix));
            for m in recovered {
                m.free(&self.mempool);
            }
        }
    }
}

impl WriteStream {
    /// A ping the socket took in part stays with the connection: written first, before
    /// anything else goes to the socket.
    fn hold_ping(&mut self, wire: &[u8], sent: usize) {
        self.is_active = true;
        self.write_buf.push_ping_tail(wire, sent);
    }

    fn socket(&mut self) -> &mut TcpStream {
        self.stream.as_mut().expect("an open connection has a socket")
    }

    /// The connection is closing with buffered frames unsent: the buffer is void, its messages
    /// go back to the head of the slot in order, to be persisted with the rest.
    fn abort_pending(&mut self, ctx: &WriteCtx) {
        self.is_active = false;
        let mut pending_mess = self.write_buf.take_messages();
        self.sync_unacked_count();
        if pending_mess.is_empty() {
            return;
        }
        let mut ml = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            if let Some(mut queued) = slot.take() {
                pending_mess.append(&mut queued);
            }
            *slot = Some(pending_mess);
        } else {
            print_error!(&format!("abort_pending: messages index out of bounds {}", self.ix));
            match ctx.mempools.lock().unwrap_or_else(|e| e.into_inner()).get(self.ix) {
                Some(mempool) => {
                    for mess in pending_mess {
                        mess.free(mempool);
                    }
                }
                None => print_error!(&format!("abort_pending: mempool index out of bounds {}", self.ix)),
            }
        }
    }
}

/// One non-blocking step of writing through the data socket of a slot: any unsent bytes left
/// from the last step, then everything queued for the peer, coalesced in [`WriteStream::write_buf`]
/// up to [`settings::WRITE_BUFFER_CAPACITY`] per write. What the socket did not take stays with
/// the connection and the rest of the batch goes back to the slot: both are written by the next step.
pub(super) fn write_stream(stream: &Arc<Mutex<WriteStream>>, ctx: &WriteCtx) {
    let (messages, mempools, status_emitter) = (&ctx.messages, &ctx.mempools, &ctx.status_emitter);
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        write_step(stream, messages, mempools, status_emitter);
    }));
    if let Err(payload) = step {
        let msg = format!(
            "sender write task panicked: {}",
            crate::status::panic_payload_message(payload.as_ref())
        );
        print_error!(&msg);
        let mut s = stream.lock().unwrap_or_else(|e| e.into_inner());
        // Nothing stays in flight: the connection closes with its messages back in the slot.
        s.abort_pending(ctx);
        s.has_close_request = true;
        status_emitter.emit(LNR_SENDER_SEND_ERROR, &route_label(&s.topic), "", &msg);
    }
}

pub(super) fn write_step(stream: &Arc<Mutex<WriteStream>>,
              messages: &Arc<Mutex<MessList>>,
              mempools: &Arc<Mutex<MempoolList>>,
              status_emitter: &StatusEmitter) {
    let mut s = stream.lock().unwrap_or_else(|e| e.into_inner());
    if s.has_close_request || test_write_stream_paused(&s.address) {
        return;
    }
    if s.stream.is_none() {
        s.has_close_request = true;
        return;
    }
    let ix = s.ix;
    let wire = s.wire.clone();
    let mut last_send_mess_number = s.last_send_mess_number;
    // The route's name: only an error path speaks it out.
    let topic = s.topic.clone();
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!("write_stream: mempool index out of bounds {}", ix));
            s.is_active = false;
            s.has_close_request = true;
            return;
        }
    };
    // Holds every message drained from the slot (and any pending write buffer) so an unwind
    // returns them in exact ascending order.
    let mut guard = WriteBatchGuard {
        ix,
        messages: messages.clone(),
        mempool: mempool.clone(),
        to_requeue: Vec::new(),
        buff: VecDeque::new(),
        write_buf: std::mem::take(&mut s.write_buf),
        current: None,
        in_flight: Vec::new().into_iter(),
    };
    let mut is_shutdown = false;
    'step: {
        // Any bytes the socket had no room for on the previous step go first.
        if !guard.write_buf.is_empty() {
            let had_messages = guard.write_buf.has_messages();
            let ws = &mut *s;
            let tcp = ws.stream.as_mut().expect("an open connection has a socket");
            match guard.write_buf.flush(tcp, &mut guard.buff, &mut ws.pong_wait_since) {
                Ok(true) => {}
                Ok(false) => break 'step,
                Err(err) => {
                    if had_messages && status_emitter.is_enabled() {
                        emit_flush_failed(status_emitter, &s.address, &err);
                    }
                    guard.write_buf.drain_messages_into(&mut guard.buff);
                    is_shutdown = true;
                    break 'step;
                }
            }
        }
        // The peer may have closed while this stream was idle. Without a read that is
        // seen only when a write fails, and the first write after the peer's close
        // succeeds: one at-least-once message would wait for its ack on a dead socket
        // until the next one is sent. The pongs sent meanwhile are read off first, or
        // they would hide the close.
        match read_pongs(s.socket()) {
            SocketRead::Closed => is_shutdown = true,
            SocketRead::Pong => s.pong_wait_since = None,
            SocketRead::Silent => {}
        }
        loop{
            let mess_for_send = {
                let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                if test_take_panic_write_messages() {
                    panic!("injected write_messages panic");
                }
                ml.get_mut(ix).and_then(|s| s.take())
            };
            let Some(batch) = mess_for_send else {
                break;
            };
            if is_shutdown {
                guard.buff.extend(batch);
                break;
            }
            // Taken after the batch: at least the hello-ack every message of the batch
            // was admitted by (`ensure_send_route`). The key map is a snapshot: one lock
            // and no more per message than a lookup in it.
            let peer_keys = wire.as_ref().map(|wire| {
                let w = wire.lock().unwrap_or_else(|e| e.into_inner());
                (w.connection_key, w.topic_map())
            });
            guard.in_flight = batch.into_iter();
            for mess in guard.in_flight.by_ref() {
                let num_mess = mess.number_mess;
                let topic_key = match peer_keys.as_ref(){
                    Some((connection_key, map)) => match map.get(&mess.listener_topic_key).copied(){
                        Some(key) => Some((*connection_key, key)),
                        // The peer did not list this topic in any hello-ack: the message
                        // is dropped here, never sent under a key of our own numbering.
                        None => {
                            last_send_mess_number = num_mess;
                            // The status names the topic of the message: one stream
                            // carries every topic of the peer, the route's label is only
                            // the first of them.
                            let topic_name = wire
                                .as_ref()
                                .and_then(|w| w.lock().ok())
                                .and_then(|w| w.topic_name(mess.listener_topic_key))
                                .unwrap_or_else(|| route_label(&topic));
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
                            mess.free(&mempool);
                            continue;
                        }
                    },
                    None => None,
                };
                if !is_shutdown && last_send_mess_number < num_mess{
                    last_send_mess_number = num_mess;
                    guard.current = Some(mess);
                    if test_take_panic_write_task() {
                        panic!("injected write task panic");
                    }
                    let ok = guard.current.as_ref().unwrap().append_wire_frame(
                        &mempool,
                        topic_key,
                        &mut guard.write_buf.buf,
                    );
                    if !ok {
                        is_shutdown = true;
                        guard.write_buf.drain_messages_into(&mut guard.buff);
                        if let Some(m) = guard.current.take() {
                            guard.buff.push_back(m);
                        }
                        status_emitter.emit_msg(
                            LNR_SENDER_SEND_ERROR,
                            &route_label(&topic),
                            "",
                            StatusMsg::WriteFailed,
                            &[&s.address],
                        );
                        break 'step;
                    }
                    let end = guard.write_buf.buf.len();
                    guard.write_buf.frames.push_back((end, guard.current.take()));
                    if guard.write_buf.unsent_len() >= settings::WRITE_BUFFER_CAPACITY {
                        let ws = &mut *s;
                        let tcp = ws.stream.as_mut().expect("an open connection has a socket");
                        match guard.write_buf.flush(tcp, &mut guard.buff, &mut ws.pong_wait_since) {
                            Ok(true) => {}
                            Ok(false) => break 'step,
                            Err(err) => {
                                if status_emitter.is_enabled() {
                                    emit_flush_failed(status_emitter, &s.address, &err);
                                }
                                guard.write_buf.drain_messages_into(&mut guard.buff);
                                is_shutdown = true;
                                break 'step;
                            }
                        }
                    }
                } else {
                    guard.buff.push_back(mess);
                }
            }
        }
        if !is_shutdown && !guard.write_buf.is_empty() {
            let ws = &mut *s;
            let tcp = ws.stream.as_mut().expect("an open connection has a socket");
            match guard.write_buf.flush(tcp, &mut guard.buff, &mut ws.pong_wait_since) {
                Ok(true) => {}
                Ok(false) => break 'step,
                Err(err) => {
                    if status_emitter.is_enabled() {
                        emit_flush_failed(status_emitter, &s.address, &err);
                    }
                    guard.write_buf.drain_messages_into(&mut guard.buff);
                    is_shutdown = true;
                    break 'step;
                }
            }
        }
    }
    // What was written is final: freed, or kept for the listener's ACK, or (the connection
    // is lost) put back for `check_streams_close` to persist.
    if test_take_panic_write_lock() {
        panic!("injected write_lock panic");
    }
    let last_mess_number = s.last_mess_number;
    if is_shutdown && !s.unacked.is_empty() {
        guard.to_requeue.extend(s.unacked.drain(..));
    }
    let mut mess_for_free: Vec<Message> = Vec::new();
    while let Some(mess) = guard.buff.pop_front() {
        let num_mess = mess.number_mess;
        if last_mess_number >= num_mess {
            mess_for_free.push(mess);
        }else if is_shutdown {
            // Back to the send slot: check_streams_close persists at-least-once ones.
            guard.to_requeue.push(mess);
        }else if mess.at_least_once_delivery() {
            s.unacked.push_back(mess);
        }else{
            mess_for_free.push(mess);
        }
    }
    if !is_shutdown {
        s.write_buf = std::mem::take(&mut guard.write_buf);
    }
    s.sync_unacked_count();
    s.last_send_mess_number = last_send_mess_number;
    s.last_write = Instant::now();
    s.is_active = !s.write_buf.is_empty();
    if is_shutdown {
        s.is_active = false;
        s.has_close_request = true;
    }
    drop(s);
    Message::free_all(&mut mess_for_free, &mempool);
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
fn write_frame(tcp_stream: &mut TcpStream, frame: &[u8], sent: &mut usize) -> std::io::Result<bool> {
    loop {
        match tcp_stream.write(&frame[*sent..]) {
            Ok(0) => {
                return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "socket closed"));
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
pub(super) fn ping_idle_streams(streams: &WriteStreamList, now: Instant) {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
    for stream_lock in streams.iter() {
        let mut stream = stream_lock.lock().unwrap_or_else(|e| e.into_inner());
        if stream.is_active || stream.has_close_request || stream.is_closed {
            continue;
        }
        let Some(tcp) = stream.stream.as_mut() else {
            continue;
        };
        let read = read_pongs(tcp);
        match read {
            SocketRead::Closed => {
                stream.has_close_request = true;
                continue;
            }
            SocketRead::Pong => stream.pong_wait_since = None,
            SocketRead::Silent => {}
        }
        if stream
            .pong_wait_since
            .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
        {
            stream.has_close_request = true;
            continue;
        }
        if now.saturating_duration_since(stream.last_write) < interval {
            continue;
        }
        let ping = hello::ping_frame();
        let mut sent = 0;
        let res = stream.stream.as_mut().map(|tcp| write_frame(tcp, &ping, &mut sent));
        match res {
            Some(Ok(true)) => {
                stream.last_write = now;
                stream.pong_wait_since.get_or_insert(now);
            }
            // The peer is not reading: a ping in part would corrupt the stream, so the rest
            // of it waits with the connection for room.
            Some(Ok(false)) => stream.hold_ping(&ping, sent),
            Some(Err(_)) | None => stream.has_close_request = true,
        }
    }
}

pub(super) fn check_streams_close(streams: &WriteStreamList, ctx: &WriteCtx){
    for stream in streams.iter(){
        let mut stream = stream.lock().unwrap_or_else(|e| e.into_inner());
        if stream.has_close_request && stream.is_active {
            stream.abort_pending(ctx);
        }
        if stream.has_close_request && !stream.is_closed && !stream.is_active {
            if let Some(tcp) = stream.stream.as_ref(){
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
                    if let Some(mut queued) = slot.take() {
                        mess.append(&mut queued);
                    }
                } else {
                    print_error!(&format!("check_streams_close: messages index out of bounds {}", ix));
                }
            }
            if !mess.is_empty() {
                save_mess_to_db(mess, &ctx.db, ix, connection_key, &ctx.mempools, &ctx.status_emitter);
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
            let backoff = if stream.opened_at.elapsed() >= Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS){
                ReconnectBackoff::default()
            }else{
                stream.backoff.failed(Instant::now())
            };
            {
                let mut q = ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
                if !q.iter().any(|a| a.ix == ix) {
                    q.push(Address{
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

pub(super) fn save_mess_to_db(mess: Vec<Message>, db: &Arc<Mutex<dyn Store>>,
                   ix: usize, connection_key: i32, mempools: &Arc<Mutex<MempoolList>>,
                   status_emitter: &StatusEmitter){
    let mut last_send_mess_number: u64 = 0;
    // Both store calls below end their lock before the error is reported: `status_cb` and the
    // log callback may call back into the store.
    let last_number = db
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get_last_mess_number_for_sender(connection_key);
    if let Ok(num) = last_number {
        last_send_mess_number = num;
    }else{
        print_error!(format!("couldn't db.get_last_mess_number_for_sender, connection_key {}", connection_key));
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
            print_error!(&format!("save_mess_to_db: mempool index out of bounds {}", ix));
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

    for m in to_free {
        m.free(&mempool);
    }
}

/// The store of a connection that dropped with messages in flight, against the listener's ack
/// of now: what the ack covers is freed, the rest is put back for the next connect.
fn ack_stored_messages(db: &Arc<Mutex<dyn Store>>, mempools: &Arc<Mutex<MempoolList>>,
                       ix: usize, connection_key: i32, status_emitter: &StatusEmitter) {
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!("ack_stored_messages: mempool index out of bounds {}", ix));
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
            print_error!(&format!("db.load_messages_for_sender, connection_key {}, err {}", connection_key, err));
            if status_emitter.is_enabled() {
                let ck = connection_key.to_string();
                let err_s = err.to_string();
                status_emitter.emit_msg(LNR_SENDER_STORE_ERROR, "", "", StatusMsg::LoadMessagesForSender, &[&ck, &err_s]);
            }
        }
    }
}

/// End of the sender thread: nothing is in flight (a step ends with the thread's turn), so
/// what is queued for the peers is persisted right away. The ack of a connection that dropped
/// may have come since: its store is read against it one last time.
pub(super) fn close_streams(streams: &WriteStreamList, ctx: &WriteCtx){
    for stream in streams.iter(){
        let mut s = stream.lock().unwrap_or_else(|e| e.into_inner());
        s.has_close_request = true;
        s.abort_pending(ctx);
    }
    for (ix, stream) in streams.iter().enumerate() {
        let s = stream.lock().unwrap_or_else(|e| e.into_inner());
        if s.unacked_stored {
            let connection_key = s.connection_key;
            drop(s);
            ack_stored_messages(&ctx.db, &ctx.mempools, ix, connection_key, &ctx.status_emitter);
        }
    }
    let mut pending: Vec<(usize, i32, Vec<Message>)> = Vec::new();
    {
        let mut messages = ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        for (ix, mess) in messages.iter_mut().enumerate() {
            let mut mess_for_send: Vec<Message> = streams
                .get(ix)
                .map(|s| {
                    let mut st = s.lock().unwrap_or_else(|e| e.into_inner());
                    let drained = st.unacked.drain(..).collect();
                    st.sync_unacked_count();
                    drained
                })
                .unwrap_or_default();
            if let Some(mut queued) = mess.take() {
                mess_for_send.append(&mut queued);
            }
            if mess_for_send.is_empty() {
                continue;
            }
            let connection_key = streams
                .get(ix)
                .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).connection_key)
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
        save_mess_to_db(mess_for_send, &ctx.db, ix, connection_key, &ctx.mempools, &ctx.status_emitter);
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
pub(super) fn drive_connects(io: &mut Io, streams: &mut WriteStreamList, ctx: &WriteCtx, wait: Duration) -> Option<Instant> {
    let mut connects = Connects::default();
    let mut events = mio::Events::with_capacity(64);
    let deadline = Instant::now() + wait;
    let mut retry_at = connects.start(io, streams, ctx, Instant::now());
    while !connects.is_empty() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let until = deadline.min(connects.next_deadline().unwrap_or(deadline));
        if io.poll.poll(&mut events, Some(until.saturating_duration_since(now))).is_err() {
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
        if let Some(at) = connects.expire(io, streams, ctx, Instant::now()) {
            retry_at = Some(retry_at.map_or(at, |r| r.min(at)));
        }
    }
    retry_at
}

/// [`drive_connects`] on a poll of its own, followed by the `sync_write_interest` of the end of
/// a turn. Returns what [`Connects::start`] does.
#[cfg(all(test, feature = "sqlite"))]
pub(super) fn append_streams(poll: &mut mio::Poll, streams: &mut WriteStreamList, ctx: &WriteCtx, wait: Duration) -> Option<Instant> {
    let mut io = Io { poll, write_interest: Vec::new() };
    let retry_at = drive_connects(&mut io, streams, ctx, wait);
    sync_write_interest(&mut io, streams);
    retry_at
}

