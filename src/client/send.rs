use super::*;

/// `data` compressed for the peers, or `None` when the call is refused anyway (the cheap
/// checks of `send_to` / `send_all` under the state lock repeat this): the codec does not
/// run for a payload that is thrown away.
fn compress_for_send(topic: &str, source_topic: &str, data: &[u8]) -> Option<Vec<u8>> {
    if topic.is_empty()
        || topic == source_topic
        || data.is_empty()
        || message::payload_exceeds_max_message_size(data.len())
    {
        return None;
    }
    message::Message::compress_if_worth(data)
}

impl ClientRepr {
    pub fn send_to(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        // Compressed before any lock: the state lock is not held across the codec.
        let compressed = compress_for_send(topic, &self.source_topic, data);
        // Hold state lock for route + ensure + enqueue so concurrent FFI calls stay serialized
        // (see docs/using-the-api.md). Store is still only locked briefly in ensure_send_route.
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(state, 
                ErrorCode::NotRunning,
                "you can't send_to because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(state, ErrorCode::SelfTopic, "you can't send on your own topic");
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg,
                "payload empty",
            );
        }
        if message::payload_exceeds_max_message_size(data.len()) {
            return client_fail!(state, ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    crate::settings::max_message_size()
                ),
            );
        }
        // Greet on demand: a peer added by address may have come up since the previous call.
        self.greet_unknown_topic(
            state.address_topic.get(topic).is_some_and(|a| !a.is_empty()),
            state.sender.as_mut(),
        );
        apply_failed_routes(&mut state.address_topic, &mut state.lost_routes, state.sender.as_mut());
        // Resolve routes first so round-robin can borrow the address without cloning.
        if state
            .address_topic
            .get(topic)
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            match resolve_send_addresses(
                topic,
                at_least_once_delivery,
                &mut state.address_topic,
                &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            ) {
                ResolveAddrs::Ok(_) => {}
                ResolveAddrs::NoAddr => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, 
                        ErrorCode::NoAddr,
                        &format!("not found addr for topic {}", topic),
                    );
                }
                ResolveAddrs::Store(err) => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::Store, &err);
                }
            }
        }
        let addr_len = state.address_topic.get(topic).map(|a| a.len()).unwrap_or(0);
        if addr_len == 0 {
            return client_fail!(state, 
                ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            );
        }
        mark_related_topic(&mut state.related_topics, topic);
        let index = if let Some(slot) = state.last_send_index.get_mut(topic) {
            let i = *slot % addr_len;
            *slot = (i + 1) % addr_len;
            i
        } else {
            state.last_send_index.insert(topic.to_owned(), if addr_len > 1 { 1 } else { 0 });
            0
        };
        let addr = state.address_topic.get(topic).unwrap()[index].as_str();
        let sender = state.sender.as_mut().unwrap();
        macro_rules! dispatch_prepared {
            ($addr:expr, $send:expr) => {
                match $send {
                    EnqueueResult::Ok => {
                        client_ok!(state);
                        true
                    }
                    EnqueueResult::Busy => {
                        let busy_addr = $addr.to_owned();
                        let res = client_fail!(state, ErrorCode::Busy, "send queue full");
                        drop(guard);
                        self.status_emitter.emit_msg(
                            LNR_SENDER_BUSY,
                            topic,
                            &busy_addr,
                            StatusMsg::SendQueueFull,
                            &[],
                        );
                        res
                    }
                    EnqueueResult::TooLarge => client_fail!(
                        state,
                        ErrorCode::InvalidArg,
                        "encoded payload exceeds max_message_size"
                    ),
                    EnqueueResult::Fail => client_fail!(state, ErrorCode::Store, "send_to failed"),
                }
            };
        }
        if let Some(route) = sender.prepare_route(addr, topic).filter(|route| route.listed) {
            let sender = state.sender.as_mut().unwrap();
            return dispatch_prepared!(addr,
                sender.send_prepared(addr, route, data, compressed.as_deref(), at_least_once_delivery));
        }
        // Slow path: the route is not warmed, or the peer has not listed the topic in its
        // hello-ack. Addresses are taken until one serves the topic; one that refused the topic
        // or left the store catalog is dropped from the route cache.
        let mut tried: HashSet<String> = HashSet::new();
        let mut refused_by: Option<String> = None;
        let mut unreachable: Option<String> = None;
        let mut picked: Option<String> = None;
        loop {
            let Some(addr) = state
                .address_topic
                .get(topic)
                .and_then(|addrs| addrs.iter().find(|a| !tried.contains(*a)))
                .cloned()
            else {
                break;
            };
            tried.insert(addr.clone());
            let sender = state.sender.as_mut().unwrap();
            let check = if sender.prepare_route(&addr, topic).is_none_or(|route| !route.listed) {
                ensure_peer_route(sender, &self.db, &mut state.address_topic, topic, &addr)
            } else {
                crate::sender::RouteCheck::Ready
            };
            if matches!(
                check,
                crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
            ) {
                if let Some(addrs) = state.address_topic.get_mut(topic) {
                    addrs.retain(|a| *a != addr);
                    state.last_send_index.remove(topic);
                }
            }
            match check {
                crate::sender::RouteCheck::Ready => {
                    picked = Some(addr);
                    break;
                }
                crate::sender::RouteCheck::Refused => refused_by = Some(addr),
                crate::sender::RouteCheck::UnknownAddr => {}
                crate::sender::RouteCheck::Unreachable => {
                    unreachable = Some(addr);
                    break;
                }
                crate::sender::RouteCheck::Error => {
                    return client_fail!(state, ErrorCode::Store, "ensure_send_route failed");
                }
            }
        }
        if let Some(addr) = unreachable {
            return client_fail!(
                state,
                ErrorCode::NoAddr,
                &format!("peer {} did not answer a hello for topic {}", addr, topic),
            );
        }
        let Some(addr) = picked else {
            if state.address_topic.get(topic).is_some_and(|a| !a.is_empty()) {
                return client_fail!(state, ErrorCode::Store, "ensure_send_route failed");
            }
            state.address_topic.remove(topic);
            state.last_send_index.remove(topic);
            return match refused_by {
                Some(peer) => client_fail!(
                    state,
                    ErrorCode::NoAddr,
                    &format!("not found addr for topic {}: peer {} does not accept it", topic, peer),
                ),
                None => client_fail!(
                    state,
                    ErrorCode::NoAddr,
                    &format!("not found addr for topic {}", topic),
                ),
            };
        };
        let addr = addr.as_str();
        let sender = state.sender.as_mut().unwrap();
        dispatch_prepared!(addr, sender.send_to_compressed(addr, topic, data, compressed.as_deref(), at_least_once_delivery))
    }

    pub fn send_all(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        // Compressed once, before any lock: every peer gets the same bytes.
        let compressed = compress_for_send(topic, &self.source_topic, data);
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(state, 
                ErrorCode::NotRunning,
                "you can't send_all because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(state, ErrorCode::SelfTopic, "you can't send on your own topic");
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg,
                "payload empty",
            );
        }
        if message::payload_exceeds_max_message_size(data.len()) {
            return client_fail!(state, ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    crate::settings::max_message_size()
                ),
            );
        }
        // Greet on demand: a peer added by address may have come up since the previous call.
        self.greet_unknown_topic(
            state.address_topic.get(topic).is_some_and(|a| !a.is_empty()),
            state.sender.as_mut(),
        );
        apply_failed_routes(&mut state.address_topic, &mut state.lost_routes, state.sender.as_mut());
        // Populate cache without retaining a borrow across the sender loop.
        if state.address_topic.get(topic).is_none_or(|a| a.is_empty()) {
            match resolve_send_addresses(
                topic,
                at_least_once_delivery,
                &mut state.address_topic,
                &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            ) {
                ResolveAddrs::Ok(_) => {}
                ResolveAddrs::NoAddr => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::NoAddr,
                        &format!("not found addr for topic {}", topic),
                    );
                }
                ResolveAddrs::Store(err) => {
                    state.address_topic.remove(topic);
                    return client_fail!(state, ErrorCode::Store, &err);
                }
            }
        }
        let addr_len = state.address_topic.get(topic).map(|a| a.len()).unwrap_or(0);
        if addr_len == 0 {
            return client_fail!(state, ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            );
        }
        mark_related_topic(&mut state.related_topics, topic);
        let ClientState { address_topic, sender, lost_routes, route_scratch, .. } = state;
        // Warm path: no lost route (an empty list is none) and every address is a route
        // ready for enqueue. The list is read in place: nothing is cloned and the store is
        // not asked.
        let mut warm = lost_routes.get(topic).is_none_or(|lost| lost.is_empty());
        if warm {
            route_scratch.clear();
            let sender = sender.as_mut().unwrap();
            warm = match address_topic.get(topic) {
                Some(addrs) if !addrs.is_empty() => addrs.iter().all(|addr| {
                    sender.prepare_route(addr, topic).is_some_and(|route| { route_scratch.push(route); route.listed })
                }),
                _ => false,
            };
        }
        if warm {
            let mut outcome = SendOutcome::default();
            let sender = sender.as_mut().unwrap();
            let addrs = address_topic.get(topic).map(|a| a.as_slice()).unwrap_or(&[]);
            for (addr, route) in addrs.iter().zip(route_scratch.iter()) {
                outcome.record(addr, sender.send_prepared(addr, *route, data, compressed.as_deref(), at_least_once_delivery));
            }
            let res = send_all_result(state, topic, &outcome);
            drop(guard);
            self.report_send_all(topic, &outcome);
            return res;
        }
        // Own list: addresses that refuse the topic or left the catalog are dropped from the cache.
        let mut addrs: Vec<String> = address_topic.get(topic).map(|a| a.as_slice()).unwrap_or(&[]).to_vec();
        // Listeners dropped from the cache by a failed connect are listeners of the topic still:
        // their copy goes to the sender slot under its own `connection_key` and waits there for
        // the reconnect (the peer's next hello-ack decides whether it takes the topic). Only a
        // slot still bound to that address counts; an address back in the cache is not lost.
        let mut lost_kept: Vec<String> = Vec::new();
        {
            let sender = state.sender.as_mut().unwrap();
            if let Some(lost) = lost_routes.get_mut(topic) {
                let mut kept = Vec::new();
                for addr in lost.drain(..) {
                    if !addrs.contains(&addr) {
                        if sender.routes_address(&addr) {
                            lost_kept.push(addr.clone());
                            addrs.push(addr.clone());
                        }
                        kept.push(addr);
                    }
                }
                *lost = kept;
            }
            // Nothing lost any more: the topic is not kept on the slow path.
            if lost_routes.get(topic).is_some_and(|lost| lost.is_empty()) {
                lost_routes.remove(topic);
            }
        }
        let mut route_cache_changed = false;
        // `None`: warm route, no check needed.
        let checks: Vec<Option<crate::sender::RouteCheck>> = {
            let sender = state.sender.as_mut().unwrap();
            addrs
                .iter()
                .map(|addr| {
                    if lost_kept.contains(addr)
                        || sender.prepare_route(addr, topic).is_some_and(|route| route.listed)
                    {
                        return None;
                    }
                    let check = ensure_peer_route(sender, &self.db, &mut state.address_topic, topic, addr);
                    if matches!(
                        check,
                        crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
                    ) {
                        if let Some(list) = state.address_topic.get_mut(topic) {
                            list.retain(|a| a != addr);
                        }
                        route_cache_changed = true;
                    }
                    Some(check)
                })
                .collect()
        };
        if route_cache_changed {
            state.last_send_index.remove(topic);
        }
        let mut outcome = SendOutcome::default();
        for (i, addr) in addrs.iter().enumerate() {
            match checks[i] {
                None | Some(crate::sender::RouteCheck::Ready) => {}
                // The peer does not accept the topic (any more): not a delivery to it.
                Some(crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr) => continue,
                Some(crate::sender::RouteCheck::Unreachable) => {
                    outcome.unreachable(addr);
                    continue;
                }
                Some(crate::sender::RouteCheck::Error) => {
                    outcome.ok = false;
                    continue;
                }
            }
            outcome.record(addr, state.sender.as_mut().unwrap().send_to_compressed(
                addr, topic, data, compressed.as_deref(), at_least_once_delivery));
        }
        let res = send_all_result(state, topic, &outcome);
        drop(guard);
        self.report_send_all(topic, &outcome);
        res
    }

    /// Status lines of `send_all` for the listeners that got nothing; like a full queue, a
    /// listener of the topic that was not reached is reported.
    fn report_send_all(&self, topic: &str, outcome: &SendOutcome) {
        for addr in &outcome.unreachable_addrs {
            self.status_emitter.emit_msg(
                crate::LNR_SENDER_ROUTE_LOST,
                topic,
                addr,
                StatusMsg::TcpConnectFailed,
                &["hello not answered", addr],
            );
        }
        for addr in &outcome.busy_addrs {
            self.status_emitter.emit_msg(
                LNR_SENDER_BUSY,
                topic,
                addr,
                StatusMsg::SendQueueFull,
                &[],
            );
        }
    }

}

/// What `send_all` got from its peers; feeds its result and its status lines. Starts as
/// "nothing went wrong": a Default of `ok == false` would fail every send.
struct SendOutcome{
    ok: bool,
    saw_busy: bool,
    busy_addrs: Vec<String>,
    saw_too_large: bool,
    enqueued: usize,
    unreachable: usize,
    unreachable_addrs: Vec<String>,
}

impl Default for SendOutcome{
    fn default() -> Self {
        SendOutcome{ ok: true, saw_busy: false, busy_addrs: Vec::new(), saw_too_large: false, enqueued: 0, unreachable: 0, unreachable_addrs: Vec::new() }
    }
}

impl SendOutcome{
    /// The message went to the queue of `addr` (or did not, see `res`).
    fn record(&mut self, addr: &str, res: EnqueueResult) {
        self.enqueued += 1;
        match res {
            EnqueueResult::Ok => {}
            EnqueueResult::Busy => {
                self.ok = false;
                self.saw_busy = true;
                self.busy_addrs.push(addr.to_owned());
            }
            EnqueueResult::TooLarge => {
                self.ok = false;
                self.saw_too_large = true;
            }
            EnqueueResult::Fail => {
                self.ok = false;
            }
        }
    }

    /// The peer could not be asked whether it takes the topic: no copy goes to it.
    fn unreachable(&mut self, addr: &str) {
        self.unreachable += 1;
        self.unreachable_addrs.push(addr.to_owned());
        self.ok = false;
    }
}

/// The result of `send_all` for what its peers answered.
fn send_all_result(state: &ClientState, topic: &str, outcome: &SendOutcome) -> bool {
    let SendOutcome { ok, saw_busy, saw_too_large, enqueued, unreachable, .. } = outcome;
    if *ok && *enqueued == 0 {
        client_fail!(
            state,
            ErrorCode::NoAddr,
            &format!("no peer accepts topic {}", topic),
        )
    } else if *ok {
        client_ok!(state);
        true
    } else if *saw_busy {
        client_fail!(state, ErrorCode::Busy, "send queue full")
    } else if *enqueued == 0 && *unreachable > 0 {
        client_fail!(
            state,
            ErrorCode::NoAddr,
            &format!("no peer of topic {} answered a hello", topic),
        )
    } else if *saw_too_large {
        client_fail!(
            state,
            ErrorCode::InvalidArg,
            "encoded payload exceeds max_message_size"
        )
    } else {
        client_fail!(state, ErrorCode::Store, "send_all failed for one or more peers")
    }
}

pub(super) fn refresh_address_topic_cache(
    address_topic: &mut HashMap<String, Vec<String>>,
    db: &mut dyn Store,
    topic: &str,
) -> RefreshResult {
    match get_address_topic(topic, db, true) {
        Ok(Some(addr)) => {
            address_topic.insert(topic.to_string(), addr);
            RefreshResult::Ok
        }
        Ok(None) => {
            address_topic.remove(topic);
            RefreshResult::NoAddr
        }
        Err(err) => {
            address_topic.remove(topic);
            RefreshResult::Store(err)
        }
    }
}

pub(super) enum RefreshResult {
    Ok,
    NoAddr,
    Store(String),
}

/// Drop the addresses whose connect just failed ([`Sender::drain_failed_addrs`]) from the
/// topic cache. A listener that stays in the cache of a topic with other listeners is written
/// to `lost_routes`: `send_all` keeps queueing its copy.
fn apply_failed_routes(
    address_topic: &mut HashMap<String, Vec<String>>,
    lost_routes: &mut HashMap<String, Vec<String>>,
    sender: Option<&mut Sender>,
) {
    let Some(sender) = sender else {
        return;
    };
    let failed = sender.drain_failed_addrs();
    if failed.is_empty() {
        return;
    }
    let mut topics_to_refresh = Vec::new();
    for (topic, addrs) in address_topic.iter_mut() {
        let before = addrs.len();
        let mut lost = Vec::new();
        addrs.retain(|a| {
            if failed.contains(a) {
                lost.push(a.clone());
                false
            } else {
                true
            }
        });
        if addrs.len() != before {
            if !addrs.is_empty() {
                let entry = lost_routes.entry(topic.clone()).or_default();
                for addr in lost {
                    if !entry.contains(&addr) {
                        entry.push(addr);
                    }
                }
            }
            topics_to_refresh.push(topic.clone());
        }
    }
    for topic in topics_to_refresh {
        if address_topic.get(&topic).is_some_and(|a| a.is_empty()) {
            address_topic.remove(&topic);
        }
    }
}

pub(super) fn get_address_topic(
    topic: &str,
    db: &mut dyn Store,
    without_cache: bool,
) -> Result<Option<Vec<String>>, String> {
    match db.get_addresses_of_topic(without_cache, topic) {
        Ok(addresses) => {
            if addresses.is_empty() {
                Ok(None)
            } else {
                Ok(Some(addresses))
            }
        }
        Err(err) => Err(format!("{}", err)),
    }
}

/// [`Sender::ensure_send_route`] for one route. An address the store no longer knows under the
/// topic means the route cache is stale (the peer re-registered under another address, which
/// replaces its catalog rows): the topic's addresses are re-read into `address_topic` and the
/// route is checked once more.
pub(super) fn ensure_peer_route(
    sender: &mut Sender,
    db: &Arc<Mutex<dyn Store>>,
    address_topic: &mut HashMap<String, Vec<String>>,
    topic: &str,
    addr: &str,
) -> crate::sender::RouteCheck {
    let check = sender.ensure_send_route(&mut *db.lock().unwrap_or_else(|e| e.into_inner()), addr, topic);
    if check != crate::sender::RouteCheck::UnknownAddr {
        return check;
    }
    match refresh_address_topic_cache(
        address_topic,
        &mut *db.lock().unwrap_or_else(|e| e.into_inner()),
        topic,
    ) {
        RefreshResult::Ok => {}
        RefreshResult::NoAddr => return crate::sender::RouteCheck::UnknownAddr,
        RefreshResult::Store(err) => {
            print_error!(&format!("couldn't read the addresses of topic {}: {}", topic, err));
            return crate::sender::RouteCheck::Error;
        }
    }
    sender.ensure_send_route(&mut *db.lock().unwrap_or_else(|e| e.into_inner()), addr, topic)
}

pub(super) enum ResolveAddrs<'a> {
    Ok(&'a [String]),
    NoAddr,
    Store(String),
}

/// Prefer the in-memory route cache (kept fresh by the internal channel / `refresh_address_topic`).
/// On miss, resolve from the store catalog and populate the cache. With `at_least_once_delivery`,
/// fall back to `sender_listener` so offline queueing still works after the listener drops from
/// the catalog on `Drop` (distinct from `unsubscribe`, which clears routes via refresh/internal events).
pub(super) fn resolve_send_addresses<'a>(
    topic: &str,
    at_least_once_delivery: bool,
    address_topic: &'a mut HashMap<String, Vec<String>>,
    db: &mut dyn Store,
) -> ResolveAddrs<'a> {
    if address_topic.get(topic).is_some_and(|a| !a.is_empty()) {
        return ResolveAddrs::Ok(address_topic[topic].as_slice());
    }
    address_topic.remove(topic);
    let addrs = match get_address_topic(topic, db, true) {
        Ok(Some(addr)) => addr,
        Ok(None) => {
            if at_least_once_delivery {
                let listeners = match db.get_listeners_of_sender() {
                    Ok(l) => l,
                    Err(err) => return ResolveAddrs::Store(format!("{}", err)),
                };
                let mut from_listeners = Vec::new();
                for (addr, listener_topic) in listeners {
                    if listener_topic == topic {
                        from_listeners.push(addr);
                    }
                }
                if from_listeners.is_empty() {
                    return ResolveAddrs::NoAddr;
                }
                from_listeners
            } else {
                return ResolveAddrs::NoAddr;
            }
        }
        Err(err) => return ResolveAddrs::Store(err),
    };
    let slot = address_topic.entry(topic.to_string()).or_insert(addrs);
    ResolveAddrs::Ok(slot.as_slice())
}
