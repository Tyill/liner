use super::*;

/// `data` compressed for the peers, or `None` when the call is refused anyway (the cheap
/// checks of `send_to` / `send_all` under the state lock repeat this): the codec does not
/// run for a payload that is thrown away.
fn compress_for_send(
    topic: &str,
    source_topic: &str,
    data: &[u8],
    max_msg_size: usize,
) -> Option<message::CompressedBuf> {
    if topic.is_empty()
        || topic == source_topic
        || data.is_empty()
        || message::payload_exceeds_max_message_size_with(data.len(), max_msg_size)
    {
        return None;
    }
    message::Message::compress_if_worth(data)
}

impl ClientRepr {
    pub fn send_to(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        let max_msg_size = crate::settings::max_message_size();
        // Compressed before any lock: the state lock is not held across the codec.
        let compressed = compress_for_send(topic, &self.source_topic, data, max_msg_size);
        // Hold state lock for route + ensure + enqueue so concurrent FFI calls stay serialized
        // (see docs/using-the-api.md). Store is still only locked briefly in ensure_send_route.
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(
                state,
                ErrorCode::NotRunning,
                "you can't send_to because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(
                state,
                ErrorCode::SelfTopic,
                "you can't send on your own topic"
            );
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "payload empty",);
        }
        if message::payload_exceeds_max_message_size_with(data.len(), max_msg_size) {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    max_msg_size
                ),
            );
        }
        // Addresses whose connect just failed leave the cache first; then one lookup of it on
        // a warm send. On a miss the topic is greeted on demand (a peer added by address may
        // have come up since the previous call) and resolved from the store.
        let ClientState {
            address_topic,
            related_topics,
            sender,
            lost_routes,
            ..
        } = state;
        apply_failed_routes(address_topic, lost_routes, sender.as_mut());
        let route = match address_topic
            .get_mut(topic)
            .filter(|route| !route.addrs.is_empty())
        {
            Some(route) => route,
            None => {
                match resolve_send_route(self, address_topic, sender, topic, at_least_once_delivery)
                {
                    Ok(()) => match address_topic
                        .get_mut(topic)
                        .filter(|route| !route.addrs.is_empty())
                    {
                        Some(route) => route,
                        None => {
                            return client_fail!(
                                state,
                                ErrorCode::NoAddr,
                                &format!("not found addr for topic {}", topic)
                            )
                        }
                    },
                    Err((code, msg)) => return client_fail!(state, code, &msg),
                }
            }
        };
        if !route.related {
            mark_related_topic(related_topics, topic);
            route.related = true;
        }
        let idx = route.take_turn();
        let sender = sender.as_mut().unwrap();
        let (route_gen, listed_gen) = sender.route_and_listed_gens();
        let prepared = if route.has_valid_routes(route_gen, listed_gen) {
            route.cached_routes.get(idx).copied().filter(|r| r.listed)
        } else {
            let ok = sender.prepare_routes_synced(&route.addrs, topic, &mut route.cached_routes);
            route.finish_routes_fill(ok, route_gen, listed_gen);
            if ok {
                route.cached_routes.get(idx).copied().filter(|r| r.listed)
            } else {
                sender
                    .prepare_route_synced(&route.addrs[idx], topic)
                    .filter(|r| r.listed)
            }
        };
        macro_rules! dispatch_prepared {
            ($addr:expr, $send:expr) => {
                match $send {
                    EnqueueResult::Ok => {
                        client_ok!(state);
                        true
                    }
                    EnqueueResult::Busy => {
                        let busy_addr = self.status_emitter.is_enabled().then(|| $addr.to_owned());
                        let res = client_fail!(state, ErrorCode::Busy, "send queue full");
                        drop(compressed);
                        drop(guard);
                        if let Some(busy_addr) = busy_addr {
                            self.status_emitter.emit_msg(
                                LNR_SENDER_BUSY,
                                topic,
                                &busy_addr,
                                StatusMsg::SendQueueFull,
                                &[],
                            );
                        }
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
        if let Some(prepared) = prepared {
            let addr = route.addrs[idx].as_str();
            return dispatch_prepared!(
                addr,
                sender.send_prepared_with_max(
                    addr,
                    prepared,
                    data,
                    compressed.as_deref(),
                    at_least_once_delivery,
                    max_msg_size,
                )
            );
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
                .and_then(|route| route.addrs.iter().find(|a| !tried.contains(*a)))
                .cloned()
            else {
                break;
            };
            tried.insert(addr.clone());
            let sender = state.sender.as_mut().unwrap();
            let check = if sender
                .prepare_route(&addr, topic)
                .is_none_or(|route| !route.listed)
            {
                ensure_peer_route(sender, &self.db, &mut state.address_topic, topic, &addr)
            } else {
                crate::sender::RouteCheck::Ready
            };
            if matches!(
                check,
                crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
            ) {
                if let Some(route) = state.address_topic.get_mut(topic) {
                    route.retain_addrs(|a| *a != addr);
                    route.next = 0;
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
            if state
                .address_topic
                .get(topic)
                .is_some_and(|route| !route.addrs.is_empty())
            {
                return client_fail!(state, ErrorCode::Store, "ensure_send_route failed");
            }
            state.address_topic.remove(topic);
            return match refused_by {
                Some(peer) => client_fail!(
                    state,
                    ErrorCode::NoAddr,
                    &format!(
                        "not found addr for topic {}: peer {} does not accept it",
                        topic, peer
                    ),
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
        dispatch_prepared!(
            addr,
            sender.send_to_compressed(
                addr,
                topic,
                data,
                compressed.as_deref(),
                at_least_once_delivery
            )
        )
    }

    pub fn send_all(&self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        let max_msg_size = crate::settings::max_message_size();
        // Compressed once, before any lock: every peer gets the same bytes.
        let compressed = compress_for_send(topic, &self.source_topic, data, max_msg_size);
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if !state.is_running() {
            return client_fail!(
                state,
                ErrorCode::NotRunning,
                "you can't send_all because client not is running",
            );
        }
        if topic == self.source_topic {
            return client_fail!(
                state,
                ErrorCode::SelfTopic,
                "you can't send on your own topic"
            );
        }
        if data.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "payload empty",);
        }
        if message::payload_exceeds_max_message_size_with(data.len(), max_msg_size) {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                &format!(
                    "payload too large for max_message_size (payload {}, framed body {}, max {})",
                    data.len(),
                    message::framed_body_size_raw(data.len()),
                    max_msg_size
                ),
            );
        }
        let ClientState {
            address_topic,
            related_topics,
            sender,
            lost_routes,
            ..
        } = state;
        apply_failed_routes(address_topic, lost_routes, sender.as_mut());
        let route = match address_topic
            .get_mut(topic)
            .filter(|route| !route.addrs.is_empty())
        {
            Some(route) => route,
            None => {
                match resolve_send_route(self, address_topic, sender, topic, at_least_once_delivery)
                {
                    Ok(()) => match address_topic
                        .get_mut(topic)
                        .filter(|route| !route.addrs.is_empty())
                    {
                        Some(route) => route,
                        None => {
                            return client_fail!(
                                state,
                                ErrorCode::NoAddr,
                                &format!("not found addr for topic {}", topic)
                            )
                        }
                    },
                    Err((code, msg)) => return client_fail!(state, code, &msg),
                }
            }
        };
        if !route.related {
            mark_related_topic(related_topics, topic);
            route.related = true;
        }
        // Warm path: no lost route (an empty map or list is none) and every address is a
        // route ready for enqueue. Cached in `TopicRoute` by `(route_gen, listed_gen)`:
        // zero per-peer hash lookups or linear `listed` scans on warm sends.
        let mut warm =
            lost_routes.is_empty() || lost_routes.get(topic).is_none_or(|lost| lost.is_empty());
        if warm {
            let sender = sender.as_mut().unwrap();
            let (route_gen, listed_gen) = sender.route_and_listed_gens();
            if !route.has_valid_routes(route_gen, listed_gen) {
                let ok =
                    sender.prepare_routes_synced(&route.addrs, topic, &mut route.cached_routes);
                route.finish_routes_fill(ok, route_gen, listed_gen);
            }
            warm = route.all_listed;
        }
        if warm {
            let mut outcome = SendOutcome::default();
            let track_busy = self.status_emitter.is_enabled();
            let sender = sender.as_mut().unwrap();
            sender.send_prepared_each_with_max(
                route.addrs.as_slice(),
                &route.cached_routes,
                data,
                compressed.as_deref(),
                at_least_once_delivery,
                max_msg_size,
                |addr, res| outcome.record(addr, res, track_busy),
            );
            let res = send_all_result(state, topic, &outcome);
            drop(compressed);
            drop(guard);
            self.report_send_all(topic, &outcome);
            return res;
        }
        // Own list: addresses that refuse the topic or left the catalog are dropped from the cache.
        let mut addrs: Vec<String> = address_topic
            .get(topic)
            .map(|route| route.addrs.as_slice())
            .unwrap_or(&[])
            .to_vec();
        // Listeners dropped from the cache by a failed connect are listeners of the topic still:
        // their copy goes to the sender slot under its own `connection_key` and waits there for
        // the reconnect (the peer's next hello-ack decides whether it takes the topic). Only a
        // slot still bound to that address counts; an address back in the cache is not lost.
        let mut lost_kept: Vec<String> = Vec::new();
        {
            let sender = sender.as_mut().unwrap();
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
        // `None`: warm route, no check needed.
        let checks: Vec<Option<crate::sender::RouteCheck>> = {
            let sender = sender.as_mut().unwrap();
            addrs
                .iter()
                .map(|addr| {
                    if lost_kept.contains(addr)
                        || sender
                            .prepare_route(addr, topic)
                            .is_some_and(|route| route.listed)
                    {
                        return None;
                    }
                    let check =
                        ensure_peer_route(sender, &self.db, &mut *address_topic, topic, addr);
                    if matches!(
                        check,
                        crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr
                    ) {
                        if let Some(route) = address_topic.get_mut(topic) {
                            route.retain_addrs(|a| a != addr);
                            route.next = 0;
                        }
                    }
                    Some(check)
                })
                .collect()
        };
        let mut outcome = SendOutcome::default();
        let track_busy = self.status_emitter.is_enabled();
        for (i, addr) in addrs.iter().enumerate() {
            match checks[i] {
                None | Some(crate::sender::RouteCheck::Ready) => {}
                // The peer does not accept the topic (any more): not a delivery to it.
                Some(
                    crate::sender::RouteCheck::Refused | crate::sender::RouteCheck::UnknownAddr,
                ) => continue,
                Some(crate::sender::RouteCheck::Unreachable) => {
                    outcome.unreachable(addr);
                    continue;
                }
                Some(crate::sender::RouteCheck::Error) => {
                    outcome.ok = false;
                    continue;
                }
            }
            outcome.record(
                addr,
                sender.as_mut().unwrap().send_to_compressed(
                    addr,
                    topic,
                    data,
                    compressed.as_deref(),
                    at_least_once_delivery,
                ),
                track_busy,
            );
        }
        let res = send_all_result(state, topic, &outcome);
        drop(compressed);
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
struct SendOutcome {
    ok: bool,
    saw_busy: bool,
    busy_addrs: Vec<String>,
    saw_too_large: bool,
    enqueued: usize,
    unreachable: usize,
    unreachable_addrs: Vec<String>,
}

impl Default for SendOutcome {
    fn default() -> Self {
        SendOutcome {
            ok: true,
            saw_busy: false,
            busy_addrs: Vec::new(),
            saw_too_large: false,
            enqueued: 0,
            unreachable: 0,
            unreachable_addrs: Vec::new(),
        }
    }
}

impl SendOutcome {
    /// The message went to the queue of `addr` (or did not, see `res`).
    fn record(&mut self, addr: &str, res: EnqueueResult, track_busy: bool) {
        self.enqueued += 1;
        match res {
            EnqueueResult::Ok => {}
            EnqueueResult::Busy => {
                self.ok = false;
                self.saw_busy = true;
                if track_busy {
                    self.busy_addrs.push(addr.to_owned());
                }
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
    let SendOutcome {
        ok,
        saw_busy,
        saw_too_large,
        enqueued,
        unreachable,
        ..
    } = outcome;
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
        client_fail!(
            state,
            ErrorCode::Store,
            "send_all failed for one or more peers"
        )
    }
}

pub(super) fn refresh_address_topic_cache(
    address_topic: &mut HashMap<String, TopicRoute>,
    db: &mut dyn Store,
    topic: &str,
) -> RefreshResult {
    match get_address_topic(topic, db, true) {
        Ok(Some(addr)) => {
            address_topic.insert(topic.to_string(), TopicRoute::new(addr));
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

/// The cold half of a send's route lookup: the cache has no address for `topic`. A peer
/// known by address only is greeted (it may have come up since the previous call), then the
/// addresses come from the store ([`resolve_send_addresses`]) into the cache. `Err` is the
/// code and the text of the refusal. The caller reads the cache itself: once on a warm send.
fn resolve_send_route(
    client: &ClientRepr,
    address_topic: &mut HashMap<String, TopicRoute>,
    sender: &mut Option<Sender>,
    topic: &str,
    at_least_once_delivery: bool,
) -> Result<(), (ErrorCode, String)> {
    // Greet on demand: a peer added by address may have come up since the previous call.
    client.greet_unknown_topic(false, sender.as_mut());
    let resolved = {
        let mut db = client.db.lock().unwrap_or_else(|e| e.into_inner());
        resolve_send_addresses(topic, at_least_once_delivery, address_topic, &mut *db)
    };
    match resolved {
        ResolveAddrs::Ok => Ok(()),
        ResolveAddrs::NoAddr => Err((
            ErrorCode::NoAddr,
            format!("not found addr for topic {}", topic),
        )),
        ResolveAddrs::Store(err) => Err((ErrorCode::Store, err)),
    }
}

/// Drop the addresses whose connect just failed ([`Sender::drain_failed_addrs`]) from the
/// topic cache. A listener that stays in the cache of a topic with other listeners is written
/// to `lost_routes`: `send_all` keeps queueing its copy.
fn apply_failed_routes(
    address_topic: &mut HashMap<String, TopicRoute>,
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
    for (topic, route) in address_topic.iter_mut() {
        let before = route.addrs.len();
        let mut lost = Vec::new();
        route.retain_addrs(|a| {
            if failed.contains(a) {
                lost.push(a.to_owned());
                false
            } else {
                true
            }
        });
        if route.addrs.len() != before {
            if !route.addrs.is_empty() {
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
        if address_topic
            .get(&topic)
            .is_some_and(|route| route.addrs.is_empty())
        {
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
    db: &Mutex<dyn Store>,
    address_topic: &mut HashMap<String, TopicRoute>,
    topic: &str,
    addr: &str,
) -> crate::sender::RouteCheck {
    let check = sender.ensure_send_route(
        &mut *db.lock().unwrap_or_else(|e| e.into_inner()),
        addr,
        topic,
    );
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
            print_error!(&format!(
                "couldn't read the addresses of topic {}: {}",
                topic, err
            ));
            return crate::sender::RouteCheck::Error;
        }
    }
    sender.ensure_send_route(
        &mut *db.lock().unwrap_or_else(|e| e.into_inner()),
        addr,
        topic,
    )
}

/// Outcome of [`resolve_send_addresses`]: the route cache has the addresses of the topic (it
/// does not hand out the record: the caller takes it under its own borrow), or they could not
/// be had.
pub(super) enum ResolveAddrs {
    Ok,
    NoAddr,
    Store(String),
}

/// Prefer the in-memory route cache (kept fresh by the internal channel / `refresh_address_topic`).
/// On miss, resolve from the store catalog and populate the cache. With `at_least_once_delivery`,
/// fall back to `sender_listener` so offline queueing still works after the listener drops from
/// the catalog on `Drop` (distinct from `unsubscribe`, which clears routes via refresh/internal events).
pub(super) fn resolve_send_addresses(
    topic: &str,
    at_least_once_delivery: bool,
    address_topic: &mut HashMap<String, TopicRoute>,
    db: &mut dyn Store,
) -> ResolveAddrs {
    // The cache hit is answered without borrowing the record: a borrow tied to the result
    // would close the map for the miss below.
    if address_topic
        .get(topic)
        .is_some_and(|route| !route.addrs.is_empty())
    {
        return ResolveAddrs::Ok;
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
    address_topic
        .entry(topic.to_string())
        .or_insert_with(|| TopicRoute::new(addrs));
    ResolveAddrs::Ok
}
