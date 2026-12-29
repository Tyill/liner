use super::*;

const INTERNAL_EVENT_MAGIC: [u8; 4] = *b"LNIC";
const INTERNAL_EVENT_VERSION: u8 = 1;
const INTERNAL_EVENT_HEADER_LEN: usize = 6; // magic (4) + version (1) + kind (1)

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum InternalEventKind {
    ClientConnected = 1,
    ClientDisconnected = 2,
    Subscribed = 3,
    Unsubscribed = 4,
}

impl InternalEventKind {
    fn from_u8(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::ClientConnected),
            2 => Some(Self::ClientDisconnected),
            3 => Some(Self::Subscribed),
            4 => Some(Self::Unsubscribed),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::ClientConnected => "client_connected",
            Self::ClientDisconnected => "client_disconnected",
            Self::Subscribed => "subscribed",
            Self::Unsubscribed => "unsubscribed",
        }
    }

    fn status_kind(self) -> i32 {
        match self {
            Self::ClientConnected => LNR_PEER_CONNECTED,
            Self::ClientDisconnected => LNR_PEER_DISCONNECTED,
            Self::Subscribed => LNR_PEER_SUBSCRIBED,
            Self::Unsubscribed => LNR_PEER_UNSUBSCRIBED,
        }
    }

    fn has_addr(self) -> bool {
        matches!(self, Self::ClientConnected | Self::Unsubscribed)
    }

    fn is_durable(self) -> bool {
        // Durable for subscribe/unsubscribe: a fresh process may emit before TCP is up,
        // and peers must clear sender_listener from "unsubscribed". Connect/disconnect
        // stay best-effort to avoid filling the offline queue on teardown races.
        matches!(self, Self::Subscribed | Self::Unsubscribed)
    }
}

pub(super) struct InternalEvent<'a> {
    pub(super) kind: InternalEventKind,
    pub(super) client: &'a str,
    pub(super) topic: &'a str,
    pub(super) addr: &'a str,
}

fn push_len_str(out: &mut Vec<u8>, value: &str) -> Option<()> {
    let len = u32::try_from(value.len()).ok()?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Some(())
}

fn read_len_str<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    if input.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes(input[..4].try_into().unwrap()) as usize;
    let rest = &input[4..];
    if rest.len() < len {
        return None;
    }
    let s = std::str::from_utf8(&rest[..len]).ok()?;
    *input = &rest[len..];
    Some(s)
}

/// Binary wire format for `__#internal_channel`:
/// `magic ("LNIC", 4B) | version (1u8) | kind (1u8) | client (u32 BE + UTF-8) | topic (u32 BE + UTF-8) | addr (u32 BE + UTF-8)`.
pub(super) fn encode_internal_event(
    kind: InternalEventKind,
    client: &str,
    topic: &str,
    addr: &str,
) -> Option<Vec<u8>> {
    let addr = if kind.has_addr() { addr } else { "" };
    let cap = INTERNAL_EVENT_HEADER_LEN + 12 + client.len() + topic.len() + addr.len();
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(&INTERNAL_EVENT_MAGIC);
    out.push(INTERNAL_EVENT_VERSION);
    out.push(kind as u8);
    push_len_str(&mut out, client)?;
    push_len_str(&mut out, topic)?;
    push_len_str(&mut out, addr)?;
    Some(out)
}

pub(super) fn decode_internal_event(data: &[u8]) -> Option<InternalEvent<'_>> {
    if data.len() < INTERNAL_EVENT_HEADER_LEN {
        return None;
    }
    if data[..4] != INTERNAL_EVENT_MAGIC || data[4] != INTERNAL_EVENT_VERSION {
        return None;
    }
    let kind = InternalEventKind::from_u8(data[5])?;
    let mut rest = &data[INTERNAL_EVENT_HEADER_LEN..];
    let client = read_len_str(&mut rest)?;
    let topic = read_len_str(&mut rest)?;
    let addr = read_len_str(&mut rest)?;
    if !rest.is_empty() {
        return None;
    }
    Some(InternalEvent {
        kind,
        client,
        topic,
        addr,
    })
}

pub(super) fn emit_internal_event(
    is_run: bool,
    unique_name: &str,
    source_topic: &str,
    // Must be the published (advertised) listen address stored in topic_addr / sender_listener.
    published_listen_addr: Option<&str>,
    address_topic: &mut HashMap<String, TopicRoute>,
    db: &Arc<Mutex<dyn Store>>,
    sender: &mut Sender,
    event: InternalEventKind,
    subscription_topic: Option<&str>,
) {
    if !is_run {
        return;
    }
    let topic_field = subscription_topic.unwrap_or(source_topic);
    let addr = published_listen_addr.unwrap_or("");
    let Some(bytes) = encode_internal_event(event, unique_name, topic_field, addr) else {
        return;
    };
    let address = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        // Always reload peers from the store — a fresh process may emit
        // subscribe/unsubscribe before its in-memory route cache is warm.
        if let Ok(Some(addr)) = get_address_topic(INTERNAL_CHANNEL_TOPIC, &mut *db, true) {
            address_topic.insert(INTERNAL_CHANNEL_TOPIC.to_string(), TopicRoute::new(addr));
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
        let durable = event.is_durable();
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
    let Some(ev) = decode_internal_event(data) else {
        return;
    };
    let event = ev.kind;
    let topic = ev.topic;
    let peer = ev.client;
    let peer_addr = ev.addr;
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
            if event == InternalEventKind::Unsubscribed && !peer.is_empty() {
                let _ = client
                    .db
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove_sender_listener(topic, peer, peer_addr);
                // Remaining subscribers are saved again on the next send to the topic.
                if let Some(sender) = state.sender.as_mut() {
                    sender.forget_routes_of_topic(topic);
                }
            } else if event == InternalEventKind::Subscribed {
                // A peer that subscribes again accepts the topic again: ask those that refused it.
                if let Some(sender) = state.sender.as_mut() {
                    sender.topic_subscribed(topic);
                }
            } else if event == InternalEventKind::ClientConnected && !peer_addr.is_empty() {
                if let Some(sender) = state.sender.as_mut() {
                    let mut db = client.db.lock().unwrap_or_else(|e| e.into_inner());
                    sender.ensure_peer_route(&mut *db, peer_addr, topic, peer);
                }
            }
        }
        if matches!(
            event,
            InternalEventKind::ClientConnected | InternalEventKind::ClientDisconnected
        ) {
            let _ = refresh_address_topic_cache(
                &mut state.address_topic,
                &mut *client.db.lock().unwrap_or_else(|e| e.into_inner()),
                INTERNAL_CHANNEL_TOPIC,
            );
        }
        if related {
            Some(event.status_kind())
        } else {
            None
        }
    };
    if let Some(kind) = pending_kind {
        client.status_emitter.emit(kind, topic, peer, event.as_str());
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
