use super::*;

/// Whether a frame's topic is the listener's internal one. `internal_topic_key` is the key of
/// that topic as read once for a pass or a read (`< 0`: there is none).
#[inline]
pub(super) fn is_internal_message(listener_topic_key: i32, internal_topic_key: i32) -> bool {
    internal_topic_key >= 0 && listener_topic_key == internal_topic_key
}

/// Best-effort internal events do not advance the peer's ack cursor, whereas
/// durable internal events (`at_least_once_delivery() == true`, e.g.
/// `subscribed`/`unsubscribed`) must advance it so the sender can ack and
/// evict them from `unacked` / persistent store.
#[inline]
pub(super) fn advances_ack_cursor(listener_topic_key: i32, internal_topic_key: i32, at_least_once: bool) -> bool {
    !is_internal_message(listener_topic_key, internal_topic_key) || at_least_once
}

#[allow(clippy::too_many_arguments)]
pub(super) fn do_receive_cb(peers: &PeerSlots,
                 peer_cache: &mut (Arc<[Arc<PeerSlot>]>, u64),
                 listener_topic: &super::TopicTable,
                 topic_cache: &mut super::TopicCache,
                 internal_topic_key: &AtomicI32,
                 is_close: &AtomicBool,
                 db: Option<&Arc<Mutex<dyn Store>>>,
                 status_emitter: Option<&StatusEmitter>,
                 receive_cb: UCbackIntern,
                 buff_data: &mut Vec<u8>,
                 decomp_scratch: &mut Vec<u8>,
                 udata: &UData,
                 internal_handler: Option<(InternalReceiveCb, *mut libc::c_void)>,
                 batch: &mut Vec<QueuedFrame>){
    if is_close.load(Ordering::Acquire) {
        return;
    }
    // The internal topic's key for the whole pass: not one atomic load per frame.
    let internal_topic_key = internal_topic_key.load(Ordering::Relaxed);
    // Cached snapshot refreshed only when `PeerSlots::gen` changes: no `list` lock or `Arc`
    // clone/drop on a steady peer list.
    // `batch` is empty here and on return: the frames of each slot are drained from it.
    for slot in peers.snapshot_if_stale(peer_cache).iter() {
        if is_close.load(Ordering::Acquire) {
            break;
        }
        // Read without the lock, cleared under it: a slot with nothing queued costs a load.
        if !slot.has_messages.load(Ordering::Acquire) {
            continue;
        }
        // The slot outlives the pass: the topic is borrowed, not cloned per pass.
        let topic_from = slot.sender_topic.as_c_str();
        let epoch = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.messages.is_empty() {
                slot.has_messages.store(false, Ordering::Release);
                continue;
            }
            // The queue's allocation goes with the frames; the batch is the receive thread's.
            std::mem::swap(&mut state.messages, batch);
            slot.has_messages.store(false, Ordering::Release);
            // Under the same lock as the count of the flush that filled the queue.
            peers.dequeued();
            state.epoch
        };
        let mut last_mess_num = 0;
        for frame in batch.drain(..) {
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
                    let is_internal = is_internal_message(m.listener_topic_key, internal_topic_key);
                    let should_advance = !is_internal || m.at_least_once_delivery();
                    let m_num = m.number_mess;
                    // No table lock is held while callbacks run: the topic comes from the
                    // receive thread's copy of the table. The callback can be slow, and
                    // subscribe/unsubscribe must not wait for it.
                    if let Some(topic_to) = topic_cache.topic(listener_topic, m.listener_topic_key) {
                        let decoded = m.take_data_result(&slot.mempool, buff_data, decomp_scratch);
                        match decoded {
                            Ok(mlen) => {
                                if let (true, Some((internal_cb, internal_udata))) =
                                    (is_internal, internal_handler)
                                {
                                    internal_cb(&buff_data[..mlen], internal_udata);
                                } else {
                                    // The same flag as for `status_cb` and `log_cb`: stop, delete and
                                    // callback setters are refused from the receive callback.
                                    let _in_user_cb = crate::status::enter_user_callback();
                                    receive_cb(
                                        topic_to.as_c_str().as_ptr(),
                                        topic_from.as_ptr(),
                                        buff_data[..mlen].as_ptr(),
                                        mlen,
                                        udata.0,
                                    );
                                }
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
        // One take of the lock for the pass over the slot. Nothing to move: no take at all.
        if last_mess_num > 0 {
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
    is_close: &AtomicBool,
) {
    let ck = slot.connection_key;
    let sender_topic = slot.sender_topic.to_string_lossy().into_owned();
    print_error!(&format!(
        "listener dropped oversized wire frame #{} (connection_key {}): {}",
        number_mess,
        ck,
        FrameDropReason::TooLarge.as_str()
    ));
    // Lock order: db, then slot.state (matches start_session / update_last_mess_number).
    let write_err = if let Some(db) = db {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        let (should_write, saved, target) = {
            let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.epoch != epoch {
                (false, 0, 0)
            } else {
                if state.last_mess_num < ack_num {
                    state.last_mess_num = ack_num;
                }
                let do_write = ck >= 0
                    && !state.store_reset
                    && state.last_mess_num_saved < state.last_mess_num;
                (do_write, state.last_mess_num_saved, state.last_mess_num)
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
        err
    } else {
        let mut state = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.epoch == epoch && state.last_mess_num < ack_num {
            state.last_mess_num = ack_num;
        }
        None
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

