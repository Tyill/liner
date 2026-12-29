//! Putting messages on the sender worklist.
use super::*;

impl Sender {
    /// Enqueue message. Caller must have warm route (`ensure_send_route` or prior sends).
    pub fn send_to(
        &mut self,
        addr_to: &str,
        listener_topic: &str,
        data: &[u8],
        at_least_once_delivery: bool,
    ) -> EnqueueResult {
        let compressed = Message::compress_if_worth(data);
        self.send_to_compressed(
            addr_to,
            listener_topic,
            data,
            compressed.as_deref(),
            at_least_once_delivery,
        )
    }

    /// [`Self::send_to`] with the payload compressed by the caller ([`Message::compress_if_worth`]),
    /// so that no lock is held across the compression.
    pub fn send_to_compressed(
        &mut self,
        addr_to: &str,
        listener_topic: &str,
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
    ) -> EnqueueResult {
        let Some(route) = self.prepare_route(addr_to, listener_topic) else {
            if self.ctx.is_alive.load(Ordering::Acquire) {
                print_error!(&format!(
                    "send_to: route not prepared: {} {}",
                    addr_to, listener_topic
                ));
            } else {
                print_error!("send_to: sender thread is not alive");
            }
            return EnqueueResult::Fail;
        };
        self.send_prepared(addr_to, route, data, compressed, at_least_once_delivery)
    }

    /// Enqueue through a route of [`Self::prepare_route`], taken on this `Sender` since its
    /// last change: no lookup on the way.
    pub fn send_prepared(
        &mut self,
        addr_to: &str,
        route: PreparedRoute,
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
    ) -> EnqueueResult {
        self.send_prepared_with_max(
            addr_to,
            route,
            data,
            compressed,
            at_least_once_delivery,
            settings::max_message_size(),
        )
    }

    pub(crate) fn send_prepared_with_max(
        &mut self,
        addr_to: &str,
        route: PreparedRoute,
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
        max_msg_size: usize,
    ) -> EnqueueResult {
        let PreparedRoute { ix, .. } = route;
        let cap = settings::max_send_queue();
        if self.slot_is_full(ix, cap) {
            return EnqueueResult::Busy;
        }
        let (number_mess, mess) = match self.message_for(
            addr_to,
            route,
            data,
            compressed,
            at_least_once_delivery,
            max_msg_size,
        ) {
            Ok(made) => made,
            Err(res) => return res,
        };
        match self.send_mess_notify(mess, ix, cap) {
            EnqueueResult::Ok => {
                // Commit sequence only after enqueue succeeded.
                self.last_mess_number[ix] = number_mess;
                EnqueueResult::Ok
            }
            other => other,
        }
    }

    /// [`Self::send_prepared`] to every route of a `send_all`: the messages are made with
    /// no lock held, the queue is taken once to put them. Each result goes to `done` with
    /// its address, in the order of `addrs`.
    #[cfg(test)]
    pub fn send_prepared_each(
        &mut self,
        addrs: &[String],
        routes: &[PreparedRoute],
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
        done: impl FnMut(&str, EnqueueResult),
    ) {
        self.send_prepared_each_with_max(
            addrs,
            routes,
            data,
            compressed,
            at_least_once_delivery,
            settings::max_message_size(),
            done,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_prepared_each_with_max(
        &mut self,
        addrs: &[String],
        routes: &[PreparedRoute],
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
        max_msg_size: usize,
        mut done: impl FnMut(&str, EnqueueResult),
    ) {
        // The scratch of this `Sender`, out for the two loops: `message_for` takes the whole `self`.
        let mut made = std::mem::take(&mut self.unqueued);
        let mut results = std::mem::take(&mut self.unqueued_results);
        made.clear();
        results.clear();
        let cap = settings::max_send_queue();
        for (addr, route) in addrs.iter().zip(routes) {
            // A slot that looks full is left before its message is made: nothing is
            // allocated and copied for the queue to refuse.
            let res = if self.slot_is_full(route.ix, cap) {
                EnqueueResult::Busy
            } else {
                match self.message_for(
                    addr,
                    *route,
                    data,
                    compressed,
                    at_least_once_delivery,
                    max_msg_size,
                ) {
                    Ok((number_mess, mess)) => {
                        made.push((results.len(), route.ix, number_mess, mess));
                        EnqueueResult::Ok
                    }
                    Err(res) => res,
                }
            };
            results.push(res);
        }
        // The queue for the putting only: no pool lock and no copy under it.
        let mut wake = false;
        let mut rejected = Vec::new();
        {
            let mut queue = self.ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
            for (at, ix, number_mess, mess) in made.drain(..) {
                match queue_message(&mut queue, &self.unacked_counts, mess, ix, cap) {
                    Ok(was_empty) => {
                        wake |= was_empty;
                        self.last_mess_number[ix] = number_mess;
                    }
                    Err((res, mess)) => {
                        results[at] = res;
                        rejected.push((ix, mess));
                    }
                }
            }
        }
        // Free rejected messages after releasing the queue lock.
        for (ix, mess) in rejected {
            if let Some(mp) = self.peer_mempools.get(ix) {
                mess.free(mp);
            }
        }
        if wake {
            self.ctx.wake();
        }
        for (addr, res) in addrs.iter().zip(results.iter()) {
            done(addr, *res);
        }
        self.unqueued = made;
        self.unqueued_results = results;
    }

    /// The message of one send through `route` with its number: every check of
    /// [`Self::send_prepared`] short of the queue.
    fn message_for(
        &self,
        addr_to: &str,
        route: PreparedRoute,
        data: &[u8],
        compressed: Option<&[u8]>,
        at_least_once_delivery: bool,
        max_msg_size: usize,
    ) -> Result<(u64, Message), EnqueueResult> {
        let PreparedRoute {
            ix,
            listener_topic_key,
            listed: _,
        } = route;
        let connection_key = match self.connection_key.get(ix) {
            Some(v) => *v,
            None => {
                print_error!(&format!(
                    "send_to: connection_key index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return Err(EnqueueResult::Fail);
            }
        };
        let number_mess = match self.last_mess_number.get(ix) {
            Some(slot) => {
                // u64 wrap is effectively unreachable; checked fail would permanently
                // wedge this connection_key with no recovery short of peer restart.
                slot.wrapping_add(1)
            }
            None => {
                print_error!(&format!(
                    "send_to: last_mess_number index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return Err(EnqueueResult::Fail);
            }
        };

        let mempool = match self.peer_mempools.get(ix) {
            Some(mp) => mp,
            None => {
                print_error!(&format!(
                    "send_to: mempool index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return Err(EnqueueResult::Fail);
            }
        };
        let Some(mess) = Message::new_prepared(
            mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            data,
            compressed,
            at_least_once_delivery,
        ) else {
            return Err(EnqueueResult::Fail);
        };
        if mess.wire_body_len() > max_msg_size {
            print_error!(&format!(
                "send_to: encoded message body {} exceeds max_message_size {}",
                mess.wire_body_len(),
                max_msg_size
            ));
            mess.free(mempool);
            return Err(EnqueueResult::TooLarge);
        }
        Ok((number_mess, mess))
    }

    pub(super) fn send_mess_notify(
        &mut self,
        mess: Message,
        ix: usize,
        cap: usize,
    ) -> EnqueueResult {
        let mut mess_lock = self.ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
        let was_empty = match queue_message(&mut mess_lock, &self.unacked_counts, mess, ix, cap) {
            Ok(was_empty) => was_empty,
            Err((res, mess)) => {
                drop(mess_lock);
                if let Some(mp) = self.peer_mempools.get(ix) {
                    mess.free(mp);
                }
                return res;
            }
        };
        drop(mess_lock);
        if was_empty {
            self.ctx.wake();
        }
        EnqueueResult::Ok
    }

    /// Whether slot `ix` looks full: its message is then not made at all. A look without
    /// the queue lock, on the slot's count; [`queue_message`] checks again under it.
    fn slot_is_full(&self, ix: usize, cap: usize) -> bool {
        cap > 0
            && self
                .unacked_counts
                .get(ix)
                .is_some_and(|count| slot_count_written(count) + slot_count_queued(count) >= cap)
    }
}

/// Puts `mess` on the queue of slot `ix`; returns the message on refusal so the caller
/// frees it outside the queue lock.
/// `Ok(true)`: the queue was empty before, the sender thread is to be woken.
fn queue_message(
    queue: &mut MessList,
    unacked_counts: &[Arc<SlotCount>],
    mess: Message,
    ix: usize,
    cap: usize,
) -> Result<bool, (EnqueueResult, Message)> {
    let Some(slot) = queue.get_mut(ix) else {
        print_error!(&format!(
            "send_mess_notify: messages index out of bounds: {}",
            ix
        ));
        return Err((EnqueueResult::Fail, mess));
    };
    let depth = slot.len()
        + unacked_counts
            .get(ix)
            .map(|c| slot_count_written(c))
            .unwrap_or(0);
    if cap > 0 && depth >= cap {
        return Err((EnqueueResult::Busy, mess));
    }
    let was_empty = slot.is_empty();
    slot.push_back(mess);
    if let Some(count) = unacked_counts.get(ix) {
        slot_count_set_queued(count, slot.len());
    }
    Ok(was_empty)
}

impl Sender {
    pub(super) fn append_new_state(
        &mut self,
        db: &mut dyn Store,
        addr_to: &str,
        listener_topic: &str,
    ) -> bool {
        let listener_name = match db.get_listener_unique_name(listener_topic, addr_to) {
            Ok(name) => name,
            Err(_) => {
                print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to));
                return false;
            }
        };
        let connection_key = match db.get_connection_key_for_sender(&listener_name) {
            Ok(ck) => ck,
            Err(err) => {
                print_error!(&format!("get_connection_key_for_sender from db: {}", err));
                return false;
            }
        };
        let mut last_mess_num = match db.get_last_mess_number_for_sender(connection_key) {
            Ok(n) => n,
            Err(err) => {
                print_error!(&format!(
                    "get_last_mess_number_for_sender from db (connection_key {}): {}",
                    connection_key, err
                ));
                return false;
            }
        };

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        match db.load_last_message_for_sender(&mempool, connection_key) {
            Ok(Some(mess)) => {
                if mess.number_mess > last_mess_num {
                    last_mess_num = mess.number_mess;
                }
                mess.free(&mempool);
            }
            Ok(None) => {}
            Err(err) => {
                print_error!(&format!("db.load_last_message_for_sender: {}", err));
                let ck_s = connection_key.to_string();
                let err_s = err.to_string();
                self.ctx.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    listener_topic,
                    addr_to,
                    StatusMsg::LoadLastMessageForSender,
                    &[&ck_s, &err_s],
                );
            }
        }
        let is_saved = match db.save_listener_for_sender(addr_to, listener_topic, &listener_name) {
            Ok(()) => true,
            Err(err) => {
                print_error!(&format!("db.save_listener_for_sender {}", err));
                false
            }
        };
        if let Err(err) = db.set_sender_topic_by_connection_key_from_sender(connection_key) {
            print_error!(&format!(
                "db.set_sender_topic_by_connection_key_from_sender {}",
                err
            ));
            // A listener closes a handshake whose connection_key has no row in the store, so
            // connecting now would only be refused. The peer is not added: the next send (or
            // the next start, via `load_prev_connects`) runs this registration again.
            let ck_s = connection_key.to_string();
            let err_s = err.to_string();
            self.ctx.status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                listener_topic,
                addr_to,
                StatusMsg::SetSenderTopicByConnectionKey,
                &[&ck_s, &err_s],
            );
            return false;
        }

        // Commit related index vectors together so a mid-function Err cannot leave them desynced.
        self.connection_key.push(connection_key);
        self.last_mess_number.push(last_mess_num);
        self.slot_addrs.push(addr_to.to_string());
        self.slot_listener_names.push(listener_name);
        self.peer_mempools.push(mempool.clone());
        self.unacked_counts.push(Arc::new(SlotCount::default()));
        self.ctx
            .mempools
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(mempool);
        {
            let mut messages = self.ctx.messages.lock().unwrap_or_else(|e| e.into_inner());
            messages.push(VecDeque::new());
            self.ctx
                .slot_connection_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(connection_key);
        }
        self.route_topics.push(route_topic(listener_topic));
        if is_saved {
            self.saved_routes
                .insert((addr_to.to_string(), listener_topic.to_string()));
        }
        true
    }
}
