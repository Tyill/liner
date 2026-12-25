use super::*;

pub(super) fn has_pending_messages(peers: &PeerList) -> bool {
    let list = peers.lock().unwrap_or_else(|e| e.into_inner());
    list.iter()
        .any(|slot| !slot.state.lock().unwrap_or_else(|e| e.into_inner()).messages.is_empty())
}

#[inline]
pub(super) fn is_internal_message(mess: &Message, internal_topic_key: &Arc<AtomicI32>) -> bool {
    let ik = internal_topic_key.load(Ordering::Relaxed);
    ik >= 0 && mess.listener_topic_key == ik
}

/// Best-effort internal events do not advance the peer's ack cursor, whereas
/// durable internal events (`at_least_once_delivery() == true`, e.g.
/// `subscribed`/`unsubscribed`) must advance it so the sender can ack and
/// evict them from `unacked` / persistent store.
#[inline]
pub(super) fn advances_ack_cursor(mess: &Message, internal_topic_key: &Arc<AtomicI32>) -> bool {
    !is_internal_message(mess, internal_topic_key) || mess.at_least_once_delivery()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn do_receive_cb(peers: &PeerList,
                 listener_topic: &Arc<Mutex<HashMap<i32, Arc<CString>>>>,
                 internal_topic_key: &Arc<AtomicI32>,
                 is_close: &Arc<AtomicBool>,
                 db: Option<&Arc<Mutex<dyn Store>>>,
                 status_emitter: Option<&StatusEmitter>,
                 receive_cb: UCbackIntern,
                 buff_data: &mut Vec<u8>,
                 decomp_scratch: &mut Vec<u8>,
                 udata: &UData){
    if is_close.load(Ordering::Acquire) {
        return;
    }
    let snapshot: Vec<Arc<PeerSlot>> = peers.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut topic_cstr_cache: HashMap<i32, Arc<CString>> = HashMap::new();
    for slot in snapshot {
        if is_close.load(Ordering::Acquire) {
            break;
        }
        let (mess, epoch, topic_from) = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.messages.is_empty() {
                continue;
            }
            (
                std::mem::take(&mut state.messages),
                state.epoch,
                state.sender_topic.clone(),
            )
        };
        let mut last_mess_num = 0;
        for frame in mess {
            // Stop delivering remaining frames if a prior callback stopped or dropped
            // the listener/client, while still freeing their mempool allocations.
            if is_close.load(Ordering::Acquire) {
                if let QueuedFrame::Message(m) = frame {
                    m.free(&slot.mempool);
                }
                continue;
            }
            match frame {
                QueuedFrame::Message(m) => {
                    let should_advance = advances_ack_cursor(&m, internal_topic_key);
                    let m_num = m.number_mess;
                    // Important: don't hold the `listener_topic` lock while calling `receive_cb`:
                    // callback can be slow, and we don't want to block subscribe/unsubscribe.
                    if !topic_cstr_cache.contains_key(&m.listener_topic_key) {
                        let topic = listener_topic
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get(&m.listener_topic_key)
                            .cloned();
                        if let Some(topic) = topic {
                            topic_cstr_cache.insert(m.listener_topic_key, topic);
                        }
                    }
                    if let Some(topic_to) = topic_cstr_cache.get(&m.listener_topic_key) {
                        let decoded = m.get_data_result(&slot.mempool, buff_data, decomp_scratch);
                        m.free(&slot.mempool);
                        match decoded {
                            Ok(mlen) => {
                                receive_cb(
                                    topic_to.as_c_str().as_ptr(),
                                    topic_from.as_c_str().as_ptr(),
                                    buff_data[..mlen].as_ptr(),
                                    mlen,
                                    udata.0,
                                );
                            }
                            Err(reason) => {
                                print_error!(&format!(
                                    "listener dropped frame #{} (connection_key {}): {}",
                                    m_num,
                                    slot.connection_key,
                                    reason.as_str()
                                ));
                                if let Some(emitter) = status_emitter {
                                    if emitter.is_enabled() && !is_close.load(Ordering::Acquire) {
                                        let num_s = m_num.to_string();
                                        let ck_s = slot.connection_key.to_string();
                                        let topic_s = topic_to.to_string_lossy();
                                        let peer_s = topic_from.to_string_lossy();
                                        emitter.emit_msg(
                                            LNR_LISTENER_STORE_ERROR,
                                            &topic_s,
                                            &peer_s,
                                            StatusMsg::ListenerFrameDropped,
                                            &[&num_s, &ck_s, reason.as_str()],
                                        );
                                    }
                                }
                            }
                        }
                    } else {
                        // Kept in memory by a subscriber that is gone: reported, the ack cursor
                        // still moves past it.
                        print_error!(&format!(
                            "frame #{} (connection_key {}) dropped: topic_key {} is not subscribed",
                            m_num,
                            slot.connection_key,
                            m.listener_topic_key
                        ));
                        // Important: always free the message, even if it won't be delivered.
                        m.free(&slot.mempool);
                    }
                    if should_advance && m_num > last_mess_num {
                        last_mess_num = m_num;
                    }
                }
                QueuedFrame::DroppedOversized { number_mess } => {
                    if number_mess > last_mess_num {
                        last_mess_num = number_mess;
                    }
                    drop_oversized_frame(
                        &slot,
                        epoch,
                        last_mess_num,
                        number_mess,
                        db,
                        status_emitter,
                        is_close,
                    );
                }
            }
        }
        // `topic_from` must live until after `for frame in mess` (as_ptr in receive_cb).
        drop(topic_from);
        {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.epoch == epoch && state.last_mess_num < last_mess_num {
                state.last_mess_num = last_mess_num;
            }
        }
    }
}

/// Advance the peer slot's ack cursor past an oversized wire frame and persist it
/// to the store so the sender stops replaying the undeliverable at-least-once frame after
/// reconnect, while logging and reporting the drop via `status_cb`.
/// Runs on `receive_thread` in frame order so earlier frames are delivered before ack moves.
pub(super) fn drop_oversized_frame(
    slot: &PeerSlot,
    epoch: u64,
    ack_num: u64,
    number_mess: u64,
    db: Option<&Arc<Mutex<dyn Store>>>,
    status_emitter: Option<&StatusEmitter>,
    is_close: &Arc<AtomicBool>,
) {
    let ck = slot.connection_key;
    print_error!(&format!(
        "listener dropped oversized wire frame #{} (connection_key {}): {}",
        number_mess,
        ck,
        FrameDropReason::TooLarge.as_str()
    ));
    // Lock order: db, then slot.state (matches start_session / update_last_mess_number).
    let (sender_topic, write_err) = if let Some(db) = db {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        let (should_write, saved, target, topic) = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            let topic = state.sender_topic.to_string_lossy().into_owned();
            if state.epoch != epoch {
                (false, 0, 0, topic)
            } else {
                if state.last_mess_num < ack_num {
                    state.last_mess_num = ack_num;
                }
                let do_write = ck >= 0
                    && !state.store_reset
                    && state.last_mess_num_saved < state.last_mess_num;
                (do_write, state.last_mess_num_saved, state.last_mess_num, topic)
            }
        };
        let err = if should_write {
            match db.set_last_mess_number_from_listener(ck, saved, target) {
                Ok(true) => {
                    let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.epoch == epoch && state.last_mess_num_saved < target {
                        state.last_mess_num_saved = target;
                    }
                    None
                }
                Ok(false) => {
                    let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.epoch == epoch {
                        state.store_reset = true;
                    }
                    None
                }
                Err(e) => Some(e.to_string()),
            }
        } else {
            None
        };
        (topic, err)
    } else {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.epoch == epoch && state.last_mess_num < ack_num {
            state.last_mess_num = ack_num;
        }
        (state.sender_topic.to_string_lossy().into_owned(), None)
    };
    if let Some(err) = write_err {
        print_error!(&format!("couldn't db.set_last_mess_number: {}", err));
    }
    if let Some(emitter) = status_emitter {
        if emitter.is_enabled() && !is_close.load(Ordering::Acquire) {
            let num_s = number_mess.to_string();
            let ck_s = ck.to_string();
            emitter.emit_msg(
                LNR_LISTENER_STORE_ERROR,
                "",
                &sender_topic,
                StatusMsg::ListenerFrameDropped,
                &[&num_s, &ck_s, FrameDropReason::TooLarge.as_str()],
            );
        }
    }
}

