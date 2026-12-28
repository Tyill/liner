use super::*;

pub(super) fn emit_internal_event(
    is_run: bool,
    unique_name: &str,
    source_topic: &str,
    // Must be the published (advertised) listen address stored in topic_addr / sender_listener.
    published_listen_addr: Option<&str>,
    address_topic: &mut HashMap<String, TopicRoute>,
    db: &Arc<Mutex<dyn Store>>,
    sender: &mut Sender,
    event: &str,
    subscription_topic: Option<&str>,
) {
    if !is_run {
        return;
    }
    let topic_field = subscription_topic.unwrap_or(source_topic);
    let mut value = serde_json::json!({
        "event": event,
        "client": unique_name,
        "topic": topic_field,
    });
    if matches!(event, "client_connected" | "unsubscribed") {
        let addr = published_listen_addr.unwrap_or("");
        value["addr"] = serde_json::Value::String(addr.to_string());
    }
    let Ok(bytes) = serde_json::to_vec(&value) else {
        return;
    };
    let address = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        // Always reload peers from the store — a fresh process may emit
        // subscribe/unsubscribe before its in-memory route cache is warm.
        if let Ok(Some(addr)) = get_address_topic(INTERNAL_CHANNEL_TOPIC, &mut *db, true) {
            address_topic.insert(INTERNAL_CHANNEL_TOPIC.to_string(), TopicRoute{ addrs: addr, next: 0, related: false });
        }
        match resolve_send_addresses(
            INTERNAL_CHANNEL_TOPIC,
            false,
            address_topic,
            &mut *db,
        ) {
            ResolveAddrs::Ok => address_topic[INTERNAL_CHANNEL_TOPIC].addrs.clone(),
            _ => {
                address_topic.remove(INTERNAL_CHANNEL_TOPIC);
                return;
            }
        }
    };
    for addr in address {
        {
            let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
            if let Ok(name) = db.get_listener_unique_name(INTERNAL_CHANNEL_TOPIC, &addr) {
                if name == unique_name {
                    continue;
                }
            }
            if !sender.ensure_send_route(&mut *db, &addr, INTERNAL_CHANNEL_TOPIC).is_ready() {
                continue;
            }
        }
        // Durable for subscribe/unsubscribe: a fresh process may emit before TCP is up,
        // and peers must clear sender_listener from "unsubscribed". Connect/disconnect
        // stay best-effort to avoid filling the offline queue on teardown races.
        let durable = matches!(event, "subscribed" | "unsubscribed");
        let _ = sender.send_to(&addr, INTERNAL_CHANNEL_TOPIC, &bytes, durable);
    }
}

pub(super) extern "C" fn client_receive_wrapper(
    to: *const i8,
    from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
) {
    let client = udata as *const ClientRepr;
    if client.is_null() {
        return;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        let client: &ClientRepr = &*client;
        // By bytes: the topic is only compared here, and a non-UTF-8 one is passed on as is.
        if CStr::from_ptr(to).to_bytes() == INTERNAL_CHANNEL_TOPIC.as_bytes() {
            let slice = std::slice::from_raw_parts(data, dsize);
            apply_internal_channel_event(client, slice);
            return;
        }
        let (user_cb, user_udata) = {
            let cb_guard = client.receive_cb.lock().unwrap_or_else(|e| e.into_inner());
            (cb_guard.0, cb_guard.1 .0)
        };
        if let Some(user_cb) = user_cb {
            let _in_user_cb = crate::status::enter_user_callback();
            user_cb(to, from, data, dsize, user_udata);
        }
    }));
    if result.is_err() {
        print_error!("client_receive_wrapper panicked");
    }
}

pub(super) fn apply_internal_channel_event(client: &ClientRepr, data: &[u8]) {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(data) else {
        return;
    };
    let Some(event) = value.get("event").and_then(|v| v.as_str()) else {
        return;
    };
    let topic = value
        .get("topic")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let peer = value
        .get("client")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let peer_addr = value
        .get("addr")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let pending_kind = {
        let mut guard = client.lock_state();
        let state = &mut *guard;
        let related = is_related_topic(topic, &state.related_topics);
        if !topic.is_empty() && topic != INTERNAL_CHANNEL_TOPIC {
            let _ = refresh_address_topic_cache(
                &mut state.address_topic,
                &mut *client.db.lock().unwrap_or_else(|e| e.into_inner()),
                topic,
            );
            // Only the unsubscribing peer's route: other subscribers keep offline delivery.
            if event == "unsubscribed" && !peer.is_empty() {
                let _ = client
                    .db
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove_sender_listener(topic, peer, peer_addr);
                // Remaining subscribers are saved again on the next send to the topic.
                if let Some(sender) = state.sender.as_mut() {
                    sender.forget_routes_of_topic(topic);
                }
            } else if event == "subscribed" {
                // A peer that subscribes again accepts the topic again: ask those that refused it.
                if let Some(sender) = state.sender.as_mut() {
                    sender.topic_subscribed(topic);
                }
            } else if event == "client_connected" && !peer_addr.is_empty() {
                if let Some(sender) = state.sender.as_mut() {
                    let mut db = client.db.lock().unwrap_or_else(|e| e.into_inner());
                    sender.ensure_peer_route(&mut *db, peer_addr, topic, peer);
                }
            }
        }
        if matches!(event, "client_connected" | "client_disconnected") {
            let _ = refresh_address_topic_cache(
                &mut state.address_topic,
                &mut *client.db.lock().unwrap_or_else(|e| e.into_inner()),
                INTERNAL_CHANNEL_TOPIC,
            );
        }
        if related {
            match event {
                "client_connected" => Some(LNR_PEER_CONNECTED),
                "client_disconnected" => Some(LNR_PEER_DISCONNECTED),
                "subscribed" => Some(LNR_PEER_SUBSCRIBED),
                "unsubscribed" => Some(LNR_PEER_UNSUBSCRIBED),
                _ => None,
            }
        } else {
            None
        }
    };
    if let Some(kind) = pending_kind {
        client.status_emitter.emit(kind, topic, peer, event);
    }
}

fn is_related_topic(topic: &str, related_topics: &HashSet<String>) -> bool {
    !topic.is_empty()
        && topic != INTERNAL_CHANNEL_TOPIC
        && related_topics.contains(topic)
}

/// Mark topic as related for status filtering. No alloc when already present.
#[inline]
pub(super) fn mark_related_topic(related_topics: &mut HashSet<String>, topic: &str) {
    if !related_topics.contains(topic) {
        related_topics.insert(topic.to_owned());
    }
}
