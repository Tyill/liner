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
        self.apply_rebound_addrs();
        if !self.is_alive.load(Ordering::Acquire) {
            print_error!("send_to: sender thread is not alive");
            return EnqueueResult::Fail;
        }
        let Some(&ix) = self.addrs_for.get(addr_to) else {
            print_error!(&format!("send_to: address not prepared: {}", addr_to));
            return EnqueueResult::Fail;
        };
        let connection_key = match self.connection_key.get(ix) {
            Some(v) => *v,
            None => {
                print_error!(&format!(
                    "send_to: connection_key index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(&listener_topic_key) = self.topic_keys.lock().unwrap_or_else(|e| e.into_inner()).get(listener_topic) else {
            print_error!(&format!(
                "send_to: topic_key not prepared: {}",
                listener_topic
            ));
            return EnqueueResult::Fail;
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
                return EnqueueResult::Fail;
            }
        };

        let cap = settings::max_send_queue();
        let mempool = match self.peer_mempools.get(ix) {
            Some(mp) => mp.clone(),
            None => {
                print_error!(&format!(
                    "send_to: mempool index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(mess) = Message::new(
            mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            data,
            at_least_once_delivery,
        ) else {
            return EnqueueResult::Fail;
        };
        if mess.wire_body_len() > settings::max_message_size() {
            print_error!(&format!(
                "send_to: encoded message body {} exceeds max_message_size {}",
                mess.wire_body_len(),
                settings::max_message_size()
            ));
            drop(mess);
            return EnqueueResult::TooLarge;
        }
        match self.send_mess_notify(mess, ix, cap) {
            EnqueueResult::Ok => {
                // Commit sequence only after enqueue succeeded.
                self.last_mess_number[ix] = number_mess;
                EnqueueResult::Ok
            }
            other => other,
        }
    }
    
    pub(super) fn send_mess_notify(&mut self, mess: Message, ix: usize, cap: usize) -> EnqueueResult {
        let (lock, cvar) = &*self.delay_write_cvar;
        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut mess_lock = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(ix) {
            let unacked = self
                .unacked_counts
                .get(ix)
                .map(|c| c.load(Ordering::Acquire))
                .unwrap_or(0);
            let depth = slot.as_ref().map(|v| v.len()).unwrap_or(0) + unacked;
            if cap > 0 && depth >= cap {
                drop(mess);
                return EnqueueResult::Busy;
            }
            if let Some(mbuff) = slot.as_mut() {
                mbuff.push(mess);
            } else {
                *slot = Some(vec![mess]);
            }
        } else {
            print_error!(&format!(
                "send_mess_notify: messages index out of bounds: {}",
                ix
            ));
            drop(mess); // Drop → free_inner
            return EnqueueResult::Fail;
        }
        drop(mess_lock);
        // Skip notify when the writer is already awake/running: 10k notify_one calls
        // per batch stall send_to on this lock. write_stream still notifies on completion
        // so messages queued while is_active are not stranded.
        if !*_started {
            *_started = true;
            cvar.notify_one();
        }
        EnqueueResult::Ok
    }
     
    pub(super) fn append_new_state(&mut self, db: &mut dyn Store, addr_to: &str, listener_topic: &str)->bool{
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
                self.status_emitter.emit_msg(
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
            print_error!(&format!("db.set_sender_topic_by_connection_key_from_sender {}", err));
            // A listener closes a handshake whose connection_key has no row in the store, so
            // connecting now would only be refused. The peer is not added: the next send (or
            // the next start, via `load_prev_connects`) runs this registration again.
            let ck_s = connection_key.to_string();
            let err_s = err.to_string();
            self.status_emitter.emit_msg(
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
        self.unacked_counts.push(Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        self.mempools.lock().unwrap_or_else(|e| e.into_inner()).push(mempool);
        {
            let mut messages = self.messages.lock().unwrap_or_else(|e| e.into_inner());
            messages.push(Some(Vec::new()));
            self.slot_connection_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(connection_key);
        }
        self.route_topics.push(route_topic(listener_topic));
        if is_saved {
            self.saved_routes.insert((addr_to.to_string(), listener_topic.to_string()));
        }
        true
    }

}
