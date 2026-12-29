use std::ffi::CStr;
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

/// Offset and dispatch metadata for one uncompressed frame copied into `buff_data`
/// during a batched `slot.mempool.lock()`.
#[derive(Clone, Copy)]
pub(super) struct ReadyFrame {
    start: usize,
    end: usize,
    topic_idx: usize,
    number_mess: u64,
    is_internal: bool,
    should_advance: bool,
}

fn free_remaining_frames(frames: &[QueuedFrame], mempool: &Mutex<Mempool>) {
    if !frames.iter().any(|f| matches!(f, QueuedFrame::Message(_))) {
        return;
    }
    if let Ok(mut mp) = mempool.lock() {
        for frame in frames {
            if let QueuedFrame::Message(m) = frame {
                mp.free(m.mem_pos, m.mem_len);
            }
        }
    }
}

fn report_dropped_frame(
    slot: &PeerSlot,
    topic_to: &CString,
    topic_from: &CStr,
    m_num: u64,
    reason: FrameDropReason,
    status_emitter: Option<&StatusEmitter>,
    is_close: &AtomicBool,
) {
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

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn do_receive_cb(peers: &PeerSlots,
                 peer_cache: &mut (Vec<Arc<PeerSlot>>, u64),
                 listener_topic: &super::TopicTable,
                 topic_cache: &mut super::TopicCache,
                 internal_topic_key: &AtomicI32,
                 is_close: &AtomicBool,
                 db: Option<&Mutex<dyn Store>>,
                 status_emitter: Option<&StatusEmitter>,
                 receive_cb: UCbackIntern,
                 buff_data: &mut Vec<u8>,
                 decomp_scratch: &mut Vec<u8>,
                 udata: &UData,
                 internal_handler: Option<(InternalReceiveCb, *mut libc::c_void)>,
                 batch: &mut Vec<QueuedFrame>) {
    let mut ready = Vec::new();
    do_receive_cb_batched(
        peers,
        peer_cache,
        listener_topic,
        topic_cache,
        internal_topic_key,
        is_close,
        db,
        status_emitter,
        receive_cb,
        buff_data,
        decomp_scratch,
        udata,
        internal_handler,
        batch,
        &mut ready,
    );
}

#[allow(clippy::too_many_arguments)]
pub(super) fn do_receive_cb_batched(peers: &PeerSlots,
                 peer_cache: &mut (Vec<Arc<PeerSlot>>, u64),
                 listener_topic: &super::TopicTable,
                 topic_cache: &mut super::TopicCache,
                 internal_topic_key: &AtomicI32,
                 is_close: &AtomicBool,
                 db: Option<&Mutex<dyn Store>>,
                 status_emitter: Option<&StatusEmitter>,
                 receive_cb: UCbackIntern,
                 buff_data: &mut Vec<u8>,
                 decomp_scratch: &mut Vec<u8>,
                 udata: &UData,
                 internal_handler: Option<(InternalReceiveCb, *mut libc::c_void)>,
                 batch: &mut Vec<QueuedFrame>,
                 ready: &mut Vec<ReadyFrame>){
    if is_close.load(Ordering::Acquire) {
        return;
    }
    // The internal topic's key for the whole pass: not one atomic load per frame.
    let internal_topic_key = internal_topic_key.load(Ordering::Relaxed);
    // Cached snapshot refreshed only when `PeerSlots::gen` changes: no `list` lock or `Arc`
    // clone/drop on a steady peer list.
    // `batch` is empty here and on return: the frames of each slot are cleared after the loop.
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
        let mut i = 0;
        while i < batch.len() {
            // Stop delivering remaining frames if a prior callback stopped or dropped
            // the listener/client, while freeing the remaining mempool allocations in one lock.
            if is_close.load(Ordering::Acquire) {
                free_remaining_frames(&batch[i..], &slot.mempool);
                break;
            }
            // Batch consecutive small uncompressed frames whose topics are already in
            // `topic_cache` into one `slot.mempool.lock()`, mirroring `WriteBuffer` in Sender.
            // Compressed, oversized, invalid, or uncached-topic frames break the sub-batch to
            // preserve exact FIFO order of callbacks and error logs.
            ready.clear();
            let mut sub_bytes = 0usize;
            let mut j = i;
            while j < batch.len() {
                let QueuedFrame::Message(m) = &batch[j] else {
                    break;
                };
                let data_len = m.payload_len as usize;
                let compressed = m.flags & crate::message::COMPRESS > 0;
                let invalid = m.mem_len < crate::message::FRAME_PREFIX_LEN
                    || crate::message::FRAME_PREFIX_LEN.saturating_add(data_len) > m.mem_len;
                if compressed || invalid || data_len > settings::WRITE_BUFFER_CAPACITY {
                    break;
                }
                if sub_bytes > 0
                    && sub_bytes.saturating_add(data_len) > settings::WRITE_BUFFER_CAPACITY
                {
                    break;
                }
                let Some(topic_idx) = topic_cache.lookup_cached_index(m.listener_topic_key) else {
                    break;
                };
                let is_internal = is_internal_message(m.listener_topic_key, internal_topic_key);
                let should_advance = !is_internal || m.at_least_once_delivery();
                let start = sub_bytes;
                sub_bytes += data_len;
                ready.push(ReadyFrame {
                    start,
                    end: sub_bytes,
                    topic_idx,
                    number_mess: m.number_mess,
                    is_internal,
                    should_advance,
                });
                j += 1;
            }
            if j > i {
                buff_data.clear();
                buff_data.reserve(sub_bytes);
                let locked_ok = if let Ok(mut mp) = slot.mempool.lock() {
                    for frame in &batch[i..j] {
                        if let QueuedFrame::Message(m) = frame {
                            mp.read_data_into(
                                m.mem_pos + crate::message::FRAME_PREFIX_LEN,
                                m.payload_len as usize,
                                buff_data,
                            );
                            mp.free(m.mem_pos, m.mem_len);
                        }
                    }
                    true
                } else {
                    false
                };
                debug_assert!(!locked_ok || buff_data.len() == sub_bytes);
                if locked_ok {
                    for r in ready.iter() {
                        if is_close.load(Ordering::Acquire) {
                            break;
                        }
                        let payload = &buff_data[r.start..r.end];
                        if let (true, Some((internal_cb, internal_udata))) =
                            (r.is_internal, internal_handler)
                        {
                            internal_cb(payload, internal_udata);
                        } else {
                            let topic_to = &topic_cache.topics[r.topic_idx].1;
                            // The same flag as for `status_cb` and `log_cb`: stop, delete and
                            // callback setters are refused from the receive callback.
                            let _in_user_cb = crate::status::enter_user_callback();
                            receive_cb(
                                topic_to.as_c_str().as_ptr(),
                                topic_from.as_ptr(),
                                payload.as_ptr(),
                                payload.len(),
                                udata.0,
                            );
                        }
                        if r.should_advance && r.number_mess > last_mess_num {
                            last_mess_num = r.number_mess;
                        }
                    }
                } else {
                    for r in ready.iter() {
                        if is_close.load(Ordering::Acquire) {
                            break;
                        }
                        let topic_to = &topic_cache.topics[r.topic_idx].1;
                        report_dropped_frame(
                            slot,
                            topic_to,
                            topic_from,
                            r.number_mess,
                            FrameDropReason::DecodeError,
                            status_emitter,
                            is_close,
                        );
                        if r.should_advance && r.number_mess > last_mess_num {
                            last_mess_num = r.number_mess;
                        }
                    }
                }
                i = j;
                continue;
            }
            match &batch[i] {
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
                                report_dropped_frame(
                                    slot,
                                    topic_to,
                                    topic_from,
                                    m_num,
                                    reason,
                                    status_emitter,
                                    is_close,
                                );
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
                    let number_mess = *number_mess;
                    if number_mess > last_mess_num {
                        last_mess_num = number_mess;
                    }
                    drop_oversized_frame(
                        slot,
                        epoch,
                        last_mess_num,
                        number_mess,
                        db,
                        status_emitter,
                        is_close,
                    );
                }
            }
            i += 1;
        }
        batch.clear();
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
    db: Option<&Mutex<dyn Store>>,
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

