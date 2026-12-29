use super::*;

impl Slots {
    /// Bind the sender of `hello` to its slot. The store registers the sender and returns the
    /// `connection_key` its data frames carry (the same one on every reconnect); the sticky slot
    /// for that key is reused (created on first sight) and synced with the store.
    ///
    /// `None` when the store fails: a key that cannot be registered is not trusted, and a store
    /// failing here fails again in `start_session` right after.
    pub(super) fn attach(
        &mut self,
        hello: &Hello,
        ctx: &ReadCtx,
    ) -> Option<(Arc<PeerSlot>, SessionStart)> {
        // The store error is reported once the store lock is released: the log callback may
        // call back into the store, and so may the `status_cb` raised by the log callback.
        // The status deferral ends here for the same reason: it is not held while `log_cb` runs.
        let registered = {
            let _defer = ctx.status_emitter.defer();
            ctx.db
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .register_sender_hello(hello.name(), hello.topic(), hello.addr())
        };
        let connection_key = match registered {
            Ok(key) => key,
            Err(err) => {
                print_error!(&format!(
                    "couldn't register sender {}: {}",
                    hello.name(),
                    err
                ));
                if ctx.status_emitter.is_enabled() {
                    let err_s = err.to_string();
                    ctx.status_emitter.emit_msg(
                        LNR_LISTENER_STORE_ERROR,
                        hello.topic(),
                        "",
                        StatusMsg::RegisterSenderHello,
                        &[hello.name(), &err_s],
                    );
                }
                return None;
            }
        };
        if let Some(slot) = self.entries.get(&connection_key) {
            return Some((slot.clone(), start_session(slot, ctx)));
        }
        let slot = PeerSlot::new(connection_key, hello.topic());
        ctx.shared.peers.push(slot.clone());
        let start = start_session(&slot, ctx);
        self.entries.insert(connection_key, slot.clone());
        Some((slot, start))
    }
}

/// Why `read_conn` let go of the slot's pool between two frames of one read.
enum PoolPause {
    /// The read is used up, or the frame reader waits for more bytes.
    Read,
    /// A ping came in: a pong is due.
    Pong,
    /// The queue of frames goes to the receive thread, full or ended by an oversized frame.
    /// The log line of a wire length that is no frame goes first, if the frame reader left one.
    Flush(Option<String>),
    /// The stream is to be closed. The log line says why, when the frame reader said.
    Close(Option<String>),
}

/// Read everything available on a bound TCP into its slot. Returns `false` once the TCP is done.
/// The slot's pool is taken for the frames of one read at a time and let go around everything
/// that is not the frame reader's own work: a log line, a pong, the hand-over to the receive
/// thread, which takes the slot's lock there and the pool when it decodes.
/// The slot's replay cursor (`PeerSlot::cursor`) is read here on the way in and written on the
/// way out; it is moved here and in `start_session`, both on the stream thread.
/// `scratch` and `mess_buff`
/// are the stream thread's buffers (`Conns`), reused event to event: `scratch` is the read buffer
/// of `LISTENER_READ_BUFFER_SIZE`, `mess_buff` the queue of frames, empty on entry and on exit.
pub(super) fn read_conn(
    tcp: &mut TcpStream,
    slot: &PeerSlot,
    frame: &mut FrameReadState,
    scratch: &mut [u8],
    mess_buff: &mut Vec<QueuedFrame>,
    ctx: &ReadCtx,
) -> bool {
    let receive_thread_cvar = &ctx.shared.receive_thread_cvar;
    let mempool = &slot.mempool;
    // Read once for the frames of this call, not once per frame: a change of the internal
    // topic takes effect on the next read.
    let internal_topic_key = ctx.shared.internal_topic_key.load(Ordering::Relaxed);
    // Only this thread moves the cursor: what it saw by the end of the call is stored once.
    let mut seen = slot.cursor.load(Ordering::Relaxed);
    let mut is_shutdown = false;
    loop {
        let n = match tcp.read(scratch) {
            Ok(0) => {
                is_shutdown = true;
                break;
            }
            Ok(n) => n,
            Err(err) => {
                let k = err.kind();
                if k == io::ErrorKind::Interrupted {
                    continue;
                }
                if k == io::ErrorKind::WouldBlock {
                    break;
                }
                print_error!(&format!("read_conn: {}", k));
                is_shutdown = true;
                break;
            }
        };
        let mut off = 0;
        while off < n && !is_shutdown {
            let pause = 'pool: {
                let Ok(mut mp) = mempool.lock() else {
                    print_error!("read_conn: mempool lock poisoned");
                    is_shutdown = true;
                    break 'pool PoolPause::Close(None);
                };
                loop {
                    let (used, outcome, refused) = frame.feed_locked(&scratch[off..n], &mut mp);
                    if used == 0 {
                        break 'pool PoolPause::Read;
                    }
                    off += used;
                    // Logged by the caller, once the pool is let go.
                    let log = refused.map(|refused| refused.log_line());
                    match outcome {
                        // An oversized frame is refused by its length alone, before its number
                        // arrives: the line goes out now, it is not reported a second time.
                        FeedOutcome::NeedMore => {
                            break 'pool match log {
                                Some(log) => PoolPause::Flush(Some(log)),
                                None => PoolPause::Read,
                            };
                        }
                        FeedOutcome::Ping => break 'pool PoolPause::Pong,
                        FeedOutcome::Shutdown => break 'pool PoolPause::Close(log),
                        FeedOutcome::TooLarge { number_mess } => {
                            seen = seen.max(number_mess);
                            mess_buff.push(QueuedFrame::DroppedOversized { number_mess });
                            break 'pool PoolPause::Flush(log);
                        }
                        // The header came with the frame, read under the take of the pool that
                        // wrote its last bytes. A frame that is no message (`Shutdown`) is
                        // freed and reported by the frame reader already.
                        FeedOutcome::Frame {
                            mem_pos,
                            mem_len,
                            header,
                        } => {
                            // Every frame of a connection carries the `connection_key` of its
                            // hello-ack. One with another key is not this sender's: it is not
                            // delivered and does not move the ack cursor, and the connection is
                            // closed so the sender reconnects and gets its key again.
                            if header.connection_key != slot.connection_key {
                                mp.free(mem_pos, mem_len);
                                break 'pool PoolPause::Close(Some(format!(
                                    "frame #{} with connection_key {} on the connection of connection_key {}: closed",
                                    header.number_mess,
                                    header.connection_key,
                                    slot.connection_key
                                )));
                            }
                            let internal =
                                is_internal_message(header.listener_topic_key, internal_topic_key);
                            // Replay filter is for application payloads. Internal subscribe/unsubscribe
                            // events must still run after a peer restarts (message numbers reset to 1)
                            // or the same peer reconnects with a new TCP session.
                            if !internal && header.number_mess <= seen {
                                mp.free(mem_pos, mem_len);
                                continue;
                            }
                            if advances_ack_cursor(
                                header.listener_topic_key,
                                internal_topic_key,
                                header.flags & AT_LEAST_ONCE_DELIVERY > 0,
                            ) && header.number_mess > seen
                            {
                                seen = header.number_mess;
                            }
                            mess_buff.push(QueuedFrame::Message(QueuedMessage {
                                number_mess: header.number_mess,
                                listener_topic_key: header.listener_topic_key,
                                flags: header.flags,
                                payload_len: header.payload_len,
                                mem_pos,
                                mem_len,
                            }));
                            if mess_buff.len() >= settings::LISTENER_RECEIVE_FLUSH_BATCH {
                                break 'pool PoolPause::Flush(None);
                            }
                        }
                    }
                }
            };
            match pause {
                PoolPause::Read => break,
                PoolPause::Pong => {
                    // The sender keeps the connection from idling; the same frame back proves the
                    // listener is there. A pong that does not fit the socket is lost: the next
                    // ping gets its own.
                    let mut sent = 0;
                    let _ = push_hello_ack(tcp, hello::ping_frame(), &mut sent);
                }
                PoolPause::Flush(log) => {
                    if let Some(line) = log {
                        print_error!(&line);
                    }
                    flush_received_messages(
                        slot,
                        mess_buff,
                        receive_thread_cvar,
                        &ctx.shared.peers,
                    );
                }
                PoolPause::Close(log) => {
                    if let Some(line) = log {
                        print_error!(&line);
                    }
                    is_shutdown = true;
                }
            }
        }
        if is_shutdown {
            break;
        }
    }
    slot.cursor.store(seen, Ordering::Relaxed);
    flush_received_messages(slot, mess_buff, receive_thread_cvar, &ctx.shared.peers);
    !is_shutdown
}

/// A new TCP on `slot`: re-read the stored ack and lift the replay `cursor` to it.
/// A stored ack below the one this listener saved (or a failed ack write) means the sender ran
/// `clear_stored_messages` and numbers from the stored ack again: the slot restarts from it,
/// queued messages are dropped and batches already taken by the receive thread no longer move
/// the ack.
pub(super) fn start_session(slot: &PeerSlot, ctx: &ReadCtx) -> SessionStart {
    // The log lines raised under the store lock (a store error, a reset) are delivered
    // after it is released: the log callback may call back into the store. The guards are
    // dropped in reverse order, so the log lines go last: `log_cb` does not run inside the
    // status deferral, and a status it raises is delivered at once.
    let _log = crate::log::Deferring::enter();
    let _defer = ctx.status_emitter.defer();
    let cursor = &slot.cursor;
    // Lock order: db, then slot.state. The db stays locked through the compare: an ack
    // written in between would otherwise look like a reset.
    let mut db = ctx.db.lock().unwrap_or_else(|e| e.into_inner());
    let Some(stored) = get_last_mess_number(&mut *db, slot, ctx) else {
        return SessionStart::StoreError;
    };
    let is_reset = {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        let is_reset = state.store_reset || stored < state.last_mess_num_saved;
        if !is_reset {
            state.last_mess_num_saved = stored;
            state.last_mess_num = state.last_mess_num.max(stored);
            cursor.fetch_max(stored, Ordering::Relaxed);
        } else {
            print_debug!(&format!(
                "store reset for connection_key {}: ack {} -> {}",
                slot.connection_key, state.last_mess_num_saved, stored
            ));
            if !state.messages.is_empty() {
                ctx.shared.peers.dequeued();
                slot.has_messages.store(false, Ordering::Release);
            }
            for f in state.messages.drain(..) {
                if let QueuedFrame::Message(m) = f {
                    m.free(&slot.mempool);
                }
            }
            state.epoch += 1;
            state.store_reset = false;
            state.last_mess_num = stored;
            state.last_mess_num_saved = stored;
            cursor.store(stored, Ordering::Relaxed);
        }
        is_reset
    };
    if is_reset {
        SessionStart::StoreReset
    } else {
        SessionStart::Ready
    }
}

pub(super) fn timeout_update_last_mess_number(ctime: u64, prev_time: &mut u64) -> bool {
    if ctime - *prev_time > settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS {
        *prev_time = ctime;
        true
    } else {
        false
    }
}

pub(super) fn update_last_mess_number(
    peers: &PeerSlots,
    peer_cache: &mut (Vec<Arc<PeerSlot>>, u64),
    db: &Mutex<dyn Store>,
    status_emitter: &StatusEmitter,
    is_close: &AtomicBool,
) {
    let snapshot = peers.snapshot_if_stale(peer_cache);
    // (slot, ack saved, ack to save, epoch)
    let mut updates: Vec<(&PeerSlot, u64, u64, u64)> = Vec::new();
    for slot in snapshot.iter() {
        let state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if slot.connection_key >= 0
            && !state.store_reset
            && state.last_mess_num_saved < state.last_mess_num
        {
            updates.push((
                slot.as_ref(),
                state.last_mess_num_saved,
                state.last_mess_num,
                state.epoch,
            ));
        }
    }
    if updates.is_empty() {
        return;
    }
    // (slot, epoch, written ack or `None` when the store was reset under us)
    let mut succeeded: Vec<(&PeerSlot, u64, Option<u64>)> = Vec::with_capacity(updates.len());
    // Store errors, reported after the store lock is released with no status deferral left on
    // this thread: the log callback may call back into the store, and a status it raises is
    // delivered at once.
    let mut failed: Vec<(&PeerSlot, String)> = Vec::new();
    {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        for (slot, saved, last_mess_num, epoch) in updates {
            let connection_key = slot.connection_key;
            match db.set_last_mess_number_from_listener(connection_key, saved, last_mess_num) {
                Ok(written) => succeeded.push((slot, epoch, written.then_some(last_mess_num))),
                Err(err) => failed.push((slot, err.to_string())),
            }
        }
    }
    for (slot, err_s) in failed {
        print_error!(&format!("couldn't db.set_last_mess_number: {}", err_s));
        if !is_close.load(Ordering::Acquire) && status_emitter.is_enabled() {
            let ck = slot.connection_key.to_string();
            status_emitter.emit_msg(
                LNR_LISTENER_STORE_ERROR,
                slot.sender_topic.to_str().unwrap_or(""),
                "",
                StatusMsg::SetLastMessNumberFromListener,
                &[&ck, &err_s],
            );
        }
    }
    for (slot, epoch, written) in succeeded {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.epoch != epoch {
            continue;
        }
        match written {
            Some(last_mess_num) => {
                if state.last_mess_num_saved < last_mess_num {
                    state.last_mess_num_saved = last_mess_num;
                }
            }
            None => state.store_reset = true,
        }
    }
}

/// Stored ack of `slot`, `None` on a store error (reported).
fn get_last_mess_number(db: &mut dyn Store, slot: &PeerSlot, ctx: &ReadCtx) -> Option<u64> {
    let sender_topic = &slot.sender_topic;
    match db.get_last_mess_number_for_listener(slot.connection_key) {
        Ok(num) => Some(num),
        Err(err) => {
            print_error!(&format!(
                "couldn't get_last_mess_number_for_listener: {}",
                err
            ));
            if ctx.status_emitter.is_enabled() {
                let err_s = err.to_string();
                ctx.status_emitter.emit_msg(
                    LNR_LISTENER_STORE_ERROR,
                    sender_topic.to_str().unwrap_or(""),
                    "",
                    StatusMsg::GetLastMessNumberForListener,
                    &[&err_s],
                );
            }
            None
        }
    }
}
