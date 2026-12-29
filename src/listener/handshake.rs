use super::*;

/// Result of reading on an unbound TCP.
enum HelloRead {
    /// Hello frame not complete yet.
    Wait,
    /// The whole hello frame is in.
    Done,
    /// EOF, error or a frame that is not a hello.
    Drop,
}

/// Read the hello frame: a fixed [`hello::HELLO_FRAME_LEN`] bytes that open every connection.
/// Nothing past the frame is consumed. The frame size is checked as soon as its 4-byte length
/// prefix is in, so a connection that is not a liner sender (e.g. an HTTP probe) is dropped
/// without waiting for the rest.
/// `read_closed` comes from the poll event: a peer that closes after a partial frame
/// is never readable again.
fn read_hello(
    tcp: &mut TcpStream,
    buf: &mut [u8; hello::HELLO_FRAME_LEN],
    filled: &mut usize,
    read_closed: bool,
) -> HelloRead {
    while *filled < buf.len() {
        match tcp.read(&mut buf[*filled..]) {
            Ok(0) => return HelloRead::Drop,
            Ok(n) => {
                *filled += n;
                if *filled >= 4 && hello::body_len_prefix(buf) != hello::HELLO_BODY_LEN {
                    print_error!("hello frame: unexpected frame length");
                    return HelloRead::Drop;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                return if read_closed {
                    HelloRead::Drop
                } else {
                    HelloRead::Wait
                };
            }
            Err(err) => {
                print_error!(&format!("hello read: {}", err));
                return HelloRead::Drop;
            }
        }
    }
    HelloRead::Done
}

/// Answer for an accepted hello: the sender's `connection_key`, this listener's name and
/// published address, and the topic table its data frames must use. The internal channel goes
/// first, then the topics by key: the order is the same for every connection, and the table is
/// cut at its end ([`hello::HELLO_ACK_TOPICS_MAX`]), never at its start.
pub(super) fn hello_ack(key: i32, ctx: &ReadCtx) -> HelloAck {
    let (name, addr) = {
        let db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
        (
            db.unique_name().to_string(),
            db.source_localhost().to_string(),
        )
    };
    let mut ack =
        HelloAck::ok(key, &name, &addr).unwrap_or_else(|_| HelloAck::new(HelloResult::Rejected));
    let internal = ctx.shared.internal_topic_key.load(Ordering::Relaxed);
    let mut topics: Vec<(i32, Arc<CString>)> = ctx
        .shared
        .listener_topic
        .lock()
        .iter()
        .map(|(topic_key, topic)| (*topic_key, topic.clone()))
        .collect();
    topics.sort_by_key(|(topic_key, _)| (*topic_key != internal, *topic_key));
    for (topic_key, topic) in topics {
        ack.push_topic(topic_key, topic.to_str().unwrap_or(""));
    }
    ack
}

/// Write `wire[sent..]` to the non-blocking `tcp` (mio leaves it so): a hello-ack, or a pong
/// written whole in one call.
/// `Ok(true)`: the whole frame is out. `Ok(false)`: the socket is full, the rest goes out on
/// writability ([`Conn::WritingAck`]). `Err(())`: the peer is gone.
pub(super) fn push_hello_ack(
    tcp: &mut TcpStream,
    wire: &[u8],
    sent: &mut usize,
) -> Result<bool, ()> {
    while *sent < wire.len() {
        match tcp.write(&wire[*sent..]) {
            Ok(0) => return Err(()),
            Ok(n) => *sent += n,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return Err(()),
        }
    }
    Ok(true)
}

/// Hello-ack deadline of a connection answered now.
fn hello_ack_deadline() -> std::time::Instant {
    std::time::Instant::now() + Duration::from_millis(settings::HELLO_ACK_WRITE_TIMEOUT_MS)
}

impl Conns {
    pub(super) fn accept(&mut self, poll: &Poll, listener: &TcpListener) {
        loop {
            match listener.accept() {
                Ok((mut tcp, _addr)) => {
                    let _ = tcp.set_nodelay(true);
                    let Some(ix) = self.next_index() else {
                        print_error!("listener accept: every poll token is taken");
                        break;
                    };
                    if let Ok(()) =
                        poll.registry()
                            .register(&mut tcp, Token(ix), Interest::READABLE)
                    {
                        const MAX_AWAITING_HANDSHAKES: usize = 256;
                        if self.awaiting_count >= MAX_AWAITING_HANDSHAKES {
                            let mut oldest: Option<(usize, std::time::Instant)> = None;
                            for &i in &self.half_open {
                                if let Some(Conn::AwaitingHello { accepted_at, .. }) = self.slots[i]
                                {
                                    if oldest.is_none_or(|(_, t)| accepted_at < t) {
                                        oldest = Some((i, accepted_at));
                                    }
                                }
                            }
                            if let Some(oldest_ix) = oldest.map(|(ix, _)| ix) {
                                if let Some(Conn::AwaitingHello { mut tcp, .. }) =
                                    self.slots[oldest_ix].take()
                                {
                                    let _ = poll.registry().deregister(&mut tcp);
                                    self.release(Token(oldest_ix));
                                    self.awaiting_count -= 1;
                                    self.forget_half_open(oldest_ix);
                                }
                            }
                        }
                        self.slots[ix] = Some(Conn::AwaitingHello {
                            tcp,
                            accepted_at: std::time::Instant::now(),
                            buf: Box::new([0; hello::HELLO_FRAME_LEN]),
                            filled: 0,
                        });
                        self.awaiting_count += 1;
                        self.half_open.push(ix);
                        #[cfg(test)]
                        {
                            self.accepted += 1;
                        }
                    } else {
                        self.release(Token(ix));
                        print_error!(format!("couldn't poll.registry() stream"));
                    }
                }
                Err(err) => {
                    if err.kind() != io::ErrorKind::WouldBlock
                        && err.kind() != std::io::ErrorKind::Interrupted
                    {
                        print_error!(&format!("couldn't listener accept: {}", err));
                    }
                    if err.kind() != std::io::ErrorKind::Interrupted {
                        break;
                    }
                }
            }
        }
    }

    /// A TCP with its hello-ack not out yet: write what the peer's socket takes. Bound to its
    /// slot once the whole ack is out; closed when the peer is gone or its deadline passed.
    fn continue_hello_ack(&mut self, poll: &Poll, token: Token, conn: Conn) {
        let Conn::WritingAck {
            mut tcp,
            slot,
            wire,
            mut sent,
            deadline,
        } = conn
        else {
            unreachable!();
        };
        let expired = std::time::Instant::now() >= deadline;
        let written = if expired {
            Err(())
        } else {
            push_hello_ack(&mut tcp, &wire, &mut sent)
        };
        match written {
            Ok(true) => {
                self.writing_acks -= 1;
                self.bind_after_hello(poll, token, tcp, slot);
            }
            Ok(false) => {
                self.put_back(
                    token,
                    Conn::WritingAck {
                        tcp,
                        slot,
                        wire,
                        sent,
                        deadline,
                    },
                );
            }
            Err(()) => {
                self.writing_acks -= 1;
                print_error!("hello ack write: the peer is gone or did not drain its ack in time");
                let _ = poll.registry().deregister(&mut tcp);
                self.release(token);
                self.forget_half_open(token.0);
            }
        }
    }

    /// The hello-ack of `tcp` is out: read the frames of the connection, or close it when the
    /// hello was refused (`slot` is `None`).
    fn bind_after_hello(
        &mut self,
        poll: &Poll,
        token: Token,
        mut tcp: TcpStream,
        slot: Option<Arc<PeerSlot>>,
    ) {
        // From here the connection is bound or closed, half-open no more.
        self.forget_half_open(token.0);
        let Some(slot) = slot else {
            let _ = poll.registry().deregister(&mut tcp);
            self.release(token);
            return;
        };
        if poll
            .registry()
            .reregister(&mut tcp, token, Interest::READABLE)
            .is_err()
        {
            let _ = poll.registry().deregister(&mut tcp);
            self.release(token);
            return;
        }
        self.put_back(
            token,
            Conn::Bound {
                tcp,
                slot,
                frame: FrameReadState::new(),
            },
        );
    }

    /// Readiness on a TCP: once its hello frame is in, register the sender, answer with its
    /// `connection_key` and bind the TCP to its slot, then read what arrived.
    /// A finished TCP is dropped; its slot stays. An ack larger than the socket buffers is
    /// finished on writability ([`Conn::WritingAck`]), the poll thread is never held by it.
    pub(super) fn on_ready(
        &mut self,
        poll: &Poll,
        token: Token,
        read_closed: bool,
        ctx: &ReadCtx,
        slots: &mut Slots,
    ) {
        // A bound TCP is read where it lies: it has a readiness per read, and moving a
        // `Conn` out and back for each costs a copy of the largest kind.
        if let Some(place @ Some(Conn::Bound { .. })) = self.slots.get_mut(token.0) {
            let Conn::Bound { tcp, slot, frame } = place.as_mut().unwrap() else {
                unreachable!();
            };
            if !read_conn(
                tcp,
                slot,
                frame,
                &mut self.read_scratch,
                &mut self.read_queue,
                ctx,
            ) {
                frame.abort(&slot.mempool);
                let _ = poll.registry().deregister(tcp);
                *place = None;
                self.release(token);
            }
            return;
        }
        let Some(conn) = self.slots.get_mut(token.0).and_then(|conn| conn.take()) else {
            return;
        };
        if let Conn::WritingAck { .. } = conn {
            self.continue_hello_ack(poll, token, conn);
            return;
        }
        if let Conn::AwaitingHello {
            mut tcp,
            accepted_at,
            mut buf,
            mut filled,
        } = conn
        {
            let answer: Option<(HelloAck, Option<Arc<PeerSlot>>)> =
                match read_hello(&mut tcp, &mut buf, &mut filled, read_closed) {
                    HelloRead::Wait => {
                        self.put_back(
                            token,
                            Conn::AwaitingHello {
                                tcp,
                                accepted_at,
                                buf,
                                filled,
                            },
                        );
                        return;
                    }
                    HelloRead::Drop => None,
                    HelloRead::Done => match Hello::decode(&buf[..]) {
                        Err(err) => {
                            print_error!(&format!("hello rejected: {}", err));
                            let result = match err {
                                hello::HelloError::UnsupportedVersion(_) => HelloResult::BadVersion,
                                _ => HelloResult::Rejected,
                            };
                            Some((HelloAck::new(result), None))
                        }
                        Ok(hello) => match slots.attach(&hello, ctx) {
                            // The store failed: the sender is told so, then reconnects and retries.
                            None | Some((_, SessionStart::StoreError)) => {
                                Some((HelloAck::new(HelloResult::StoreError), None))
                            }
                            Some((slot, start)) => {
                                if let SessionStart::StoreReset = start {
                                    // The sender cleared its store: TCPs of its old session are stale.
                                    self.close_slot(poll, slot.connection_key);
                                }
                                Some((hello_ack(slot.connection_key, ctx), Some(slot)))
                            }
                        },
                    },
                };
            self.awaiting_count -= 1;
            let Some((ack, slot)) = answer else {
                let _ = poll.registry().deregister(&mut tcp);
                self.release(token);
                self.forget_half_open(token.0);
                return;
            };
            let mut wire = Vec::with_capacity(hello::ack_frame_len(ack.len()));
            ack.encode(&mut wire);
            let mut sent = 0usize;
            match push_hello_ack(&mut tcp, &wire, &mut sent) {
                Ok(true) => self.bind_after_hello(poll, token, tcp, slot),
                // The ack outgrew the socket buffers of a peer that reads it slowly or not at
                // all: the rest goes out on writability.
                Ok(false) => {
                    if let Err(err) =
                        poll.registry()
                            .reregister(&mut tcp, token, Interest::WRITABLE)
                    {
                        print_error!(&format!(
                            "hello ack write: couldn't wait for writability: {}",
                            err
                        ));
                        let _ = poll.registry().deregister(&mut tcp);
                        self.release(token);
                        self.forget_half_open(token.0);
                        return;
                    }
                    self.writing_acks += 1;
                    self.put_back(
                        token,
                        Conn::WritingAck {
                            tcp,
                            slot,
                            wire,
                            sent,
                            deadline: hello_ack_deadline(),
                        },
                    );
                }
                Err(()) => {
                    print_error!("hello ack write: the peer is gone");
                    let _ = poll.registry().deregister(&mut tcp);
                    self.release(token);
                    self.forget_half_open(token.0);
                }
            }
        }
    }

    /// Remaining time until the oldest half-open connection times out: one waiting for its
    /// hello frame ([`settings::LISTENER_HANDSHAKE_TIMEOUT_MS`]) or one whose hello-ack is
    /// still going out ([`settings::HELLO_ACK_WRITE_TIMEOUT_MS`]); `None` if there is none.
    pub(super) fn next_handshake_timeout(&self) -> Option<Duration> {
        if self.awaiting_count == 0 && self.writing_acks == 0 {
            return None;
        }
        let limit = Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS);
        let now = std::time::Instant::now();
        self.half_open
            .iter()
            .filter_map(|&ix| match self.slots[ix] {
                Some(Conn::AwaitingHello { accepted_at, .. }) => {
                    Some(limit.saturating_sub(now.saturating_duration_since(accepted_at)))
                }
                Some(Conn::WritingAck { deadline, .. }) => {
                    Some(deadline.saturating_duration_since(now))
                }
                _ => None,
            })
            .min()
    }

    /// Close and deregister the half-open connections that ran out of time: `AwaitingHello`
    /// past the handshake timeout, `WritingAck` past its ack deadline.
    pub(super) fn evict_expired_handshakes(&mut self, poll: &Poll) {
        if self.awaiting_count == 0 && self.writing_acks == 0 {
            return;
        }
        let limit = Duration::from_millis(settings::LISTENER_HANDSHAKE_TIMEOUT_MS);
        let now = std::time::Instant::now();
        let (mut evicted_awaiting, mut evicted_writing) = (0usize, 0usize);
        // From the end of the list: an evicted index goes out by the swap with the last one,
        // which this order has looked at already. No index is collected first.
        let mut k = self.half_open.len();
        while k > 0 {
            k -= 1;
            let ix = self.half_open[k];
            let expired = match self.slots[ix] {
                Some(Conn::AwaitingHello { accepted_at, .. }) => {
                    if now.saturating_duration_since(accepted_at) < limit {
                        false
                    } else {
                        evicted_awaiting += 1;
                        true
                    }
                }
                Some(Conn::WritingAck { deadline, .. }) => {
                    if now < deadline {
                        false
                    } else {
                        print_error!(
                            "hello ack write: the peer did not drain its ack in time, closed"
                        );
                        evicted_writing += 1;
                        true
                    }
                }
                _ => false,
            };
            if !expired {
                continue;
            }
            self.half_open.swap_remove(k);
            match self.slots[ix].take() {
                Some(Conn::AwaitingHello { mut tcp, .. })
                | Some(Conn::WritingAck { mut tcp, .. }) => {
                    let _ = poll.registry().deregister(&mut tcp);
                }
                _ => {}
            }
            self.release(Token(ix));
        }
        self.awaiting_count -= evicted_awaiting;
        self.writing_acks -= evicted_writing;
    }

    /// Drop every TCP bound to `connection_key`, one still receiving its hello-ack included.
    pub(super) fn close_slot(&mut self, poll: &Poll, connection_key: i32) {
        let mut closed_acks = 0usize;
        for ix in 0..self.slots.len() {
            let Some(conn) = self.slots[ix].take() else {
                continue;
            };
            let is_bound = match &conn {
                Conn::Bound { slot, .. }
                | Conn::WritingAck {
                    slot: Some(slot), ..
                } => slot.connection_key == connection_key,
                _ => false,
            };
            if !is_bound {
                self.slots[ix] = Some(conn);
                continue;
            }
            match conn {
                Conn::Bound {
                    mut tcp,
                    slot,
                    mut frame,
                } => {
                    frame.abort(&slot.mempool);
                    let _ = poll.registry().deregister(&mut tcp);
                }
                Conn::WritingAck { mut tcp, .. } => {
                    closed_acks += 1;
                    self.forget_half_open(ix);
                    let _ = poll.registry().deregister(&mut tcp);
                }
                _ => {}
            }
            self.release(Token(ix));
        }
        self.writing_acks = self.writing_acks.saturating_sub(closed_acks);
    }
}
