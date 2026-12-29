use super::*;

impl ClientRepr {
    /// Address published to the store instead of the bind string. Call before [`Client::run`].
    /// `None` or empty clears advertise (publish bind / bound address again).
    pub fn set_advertise_addr(&self, addr: Option<&str>) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't set_advertise_addr from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't set_advertise_addr because client already is running",
            );
        }
        match addr {
            None => {
                state.advertise = None;
                client_ok!(state);
                true
            }
            Some(s) if s.is_empty() => {
                state.advertise = None;
                client_ok!(state);
                true
            }
            Some(s) => {
                if str_to_socket_addr(s).is_none() {
                    return client_fail!(
                        state,
                        ErrorCode::InvalidArg,
                        &format!("invalid advertise address: {}", s),
                    );
                }
                state.advertise = Some(s.to_string());
                client_ok!(state);
                true
            }
        }
    }

    pub fn refresh_address_topic(&self, topic: &str) -> bool {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        // Greet on demand: topics of a peer added by address are learned from its hello-ack.
        self.greet_unknown_topic(
            state
                .address_topic
                .get(topic)
                .is_some_and(|route| !route.addrs.is_empty()),
            state.sender.as_mut(),
        );
        match refresh_address_topic_cache(
            &mut state.address_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            topic,
        ) {
            RefreshResult::Ok => {
                mark_related_topic(&mut state.related_topics, topic);
                client_ok!(state);
                true
            }
            RefreshResult::NoAddr => client_fail!(
                state,
                ErrorCode::NoAddr,
                &format!("not found addr for topic {}", topic),
            ),
            RefreshResult::Store(err) => client_fail!(state, ErrorCode::Store, &err),
        }
    }

    pub fn clear_stored_messages(&self) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_stored_messages from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_stored_messages because client already is running",
            );
        }
        if let Err(err) = self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_stored_messages()
        {
            return client_fail!(state, ErrorCode::Store, &format!("{}", err));
        }
        client_ok!(state);
        true
    }
    pub fn clear_addresses_of_topic(&self) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_addresses_of_topic from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::ClearWhileRunning,
                "you can't clear_addresses_of_topic because client already is running",
            );
        }
        if let Err(err) = self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_addresses_of_topic()
        {
            return client_fail!(state, ErrorCode::Store, &format!("{}", err));
        }
        state.address_topic.clear();
        state.lost_routes.clear();
        self.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear_topic_cache(None);
        client_ok!(state);
        true
    }

    /// Topic directory from the store: `(addr, unique_name)` pairs (empty vec is success).
    /// Peer known by address only (isolated stores): the first send to a topic nobody knows
    /// greets it with a hello and opens routes to every topic it lists. Call before `run`; not needed on a shared
    /// store, where the catalog already names the peer.
    /// A topic with no known address: greet the peers that are known by address only and have
    /// not answered yet. Their hello-ack gives their topics, which then resolve from the store
    /// as usual. Called with the state lock held; takes the store only to apply the answers.
    pub(super) fn greet_unknown_topic(
        &self,
        topic_known: bool,
        sender: Option<&mut crate::sender::Sender>,
    ) {
        let Some(sender) = sender else { return };
        if topic_known || !sender.has_pending_peers() {
            return;
        }
        let sender = sender;
        let acks = sender.greet_pending_peers();
        if acks.is_empty() {
            return;
        }
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        sender.apply_peer_acks(&mut *db, acks);
    }

    pub fn add_peer_addr(&self, addr: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't add_peer_addr from a worker callback while stopping",
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't add_peer_addr because client already is running",
            );
        }
        let peer = addr.trim();
        if peer.is_empty() || peer.len() > crate::hello::HELLO_ADDR_LEN {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "peer address must be 1..=64 bytes",
            );
        }
        if !is_peer_addr_valid(peer) {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                &format!(
                    "peer address must be host:port with port 1..=65535: {}",
                    peer
                ),
            );
        }
        if let Err(err) = self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .save_peer_addr(peer)
        {
            return client_fail!(
                state,
                ErrorCode::Store,
                &format!("add_peer_addr: store failed: {}", err)
            );
        }
        if !state.bootstrap_addrs.iter().any(|a| a == peer) {
            state.bootstrap_addrs.push(peer.to_string());
        }
        client_ok!(state);
        true
    }

    /// Forget a peer address saved by [`Client::add_peer_addr`] for this client's `unique_name`.
    /// Allowed before `run()` only (`LNR_ERR_ALREADY_RUNNING`); a store failure is `LNR_ERR_STORE`.
    /// Returns whether the address was saved.
    pub fn del_peer_addr(&self, addr: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't del_peer_addr from a worker callback while stopping"
            );
        }
        if state.is_run {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't del_peer_addr because client already is running"
            );
        }
        let peer = addr.trim();
        if peer.is_empty() || peer.len() > crate::hello::HELLO_ADDR_LEN {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "peer address must be 1..=64 bytes"
            );
        }
        let removed = match self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_peer_addr(peer)
        {
            Ok(removed) => removed,
            Err(err) => {
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    &format!("del_peer_addr: store failed: {}", err)
                )
            }
        };
        state.bootstrap_addrs.retain(|a| a != peer);
        client_ok!(state);
        removed
    }

    /// Peer addresses saved for this client's `unique_name` by `add_peer_addr` in any process,
    /// in a stable order. `None` with `LNR_ERR_STORE` when the store fails.
    pub fn list_peer_addrs(&self) -> Option<Vec<String>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        match self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_peer_addrs()
        {
            Ok(rows) => {
                client_ok!(state);
                Some(rows)
            }
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                None
            }
        }
    }

    pub fn list_addresses(&self, topic: &str) -> Option<Vec<(String, String)>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        match self
            .db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_topic_directory(topic)
        {
            Ok(rows) => {
                let addrs: Vec<String> = rows.iter().map(|(a, _)| a.clone()).collect();
                if addrs.is_empty() {
                    state.address_topic.remove(topic);
                } else {
                    state
                        .address_topic
                        .insert(topic.to_string(), TopicRoute::new(addrs));
                }
                client_ok!(state);
                Some(rows)
            }
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                None
            }
        }
    }

    /// Sum of offline queued message blobs for this sender identity.
    pub fn pending_count(&self) -> Option<u64> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        let listeners = match db.get_listeners_of_sender() {
            Ok(l) => l,
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                return None;
            }
        };
        let mut total: u64 = 0;
        let mut seen = HashSet::new();
        for (addr, listener_topic) in listeners {
            let name = match db.get_listener_unique_name(&listener_topic, &addr) {
                Ok(n) => n,
                Err(_) => continue,
            };
            let Some(ck) = (match db.find_connection_key_for_sender(&name) {
                Ok(v) => v,
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }) else {
                continue;
            };
            // A peer has one queue however many topics route to it.
            if !seen.insert(ck) {
                continue;
            }
            match db.count_pending_messages(ck) {
                Ok(n) => total = total.saturating_add(n as u64),
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }
        }
        client_ok!(state);
        Some(total)
    }

    /// App-facing subscriptions (excludes `__#internal_channel`).
    #[cfg(test)]
    pub(crate) fn list_subscriptions(&self) -> Vec<String> {
        let state = self.lock_state();
        state
            .subscriptions
            .values()
            .filter(|t| t.as_str() != INTERNAL_CHANNEL_TOPIC)
            .cloned()
            .collect()
    }

    /// Topics this client has sent to, subscribed to, or refreshed (status peer filter).
    #[cfg(test)]
    pub(crate) fn list_related_topics(&self) -> Vec<String> {
        let state = self.lock_state();
        state.related_topics.iter().cloned().collect()
    }

    /// Per-peer offline queue depths for this sender (`sender_listener` routes).
    pub fn pending_by_peer(&self) -> Option<Vec<(String, String, String, u64)>> {
        let mut guard = self.lock_state();
        let state = &mut *guard;
        let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
        let listeners = match db.get_listeners_of_sender() {
            Ok(l) => l,
            Err(err) => {
                client_fail!(state, ErrorCode::Store, &format!("{}", err));
                return None;
            }
        };
        let mut listeners = listeners;
        // One row per peer queue, labelled with a user topic when there is one.
        listeners.sort_by_key(|(_, topic)| topic == INTERNAL_CHANNEL_TOPIC);
        let mut seen = HashSet::new();
        let mut rows = Vec::new();
        for (addr, listener_topic) in listeners {
            let name = match db.get_listener_unique_name(&listener_topic, &addr) {
                Ok(n) => n,
                Err(_) => continue,
            };
            let Some(ck) = (match db.find_connection_key_for_sender(&name) {
                Ok(v) => v,
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }) else {
                continue;
            };
            if !seen.insert(ck) {
                continue;
            }
            match db.count_pending_messages(ck) {
                Ok(n) => rows.push((addr, listener_topic, name, n as u64)),
                Err(err) => {
                    client_fail!(state, ErrorCode::Store, &format!("{}", err));
                    return None;
                }
            }
        }
        client_ok!(state);
        Some(rows)
    }

    /// Total in-memory sender queue depth (not store/offline). `0` if not running.
    #[cfg(test)]
    pub(crate) fn send_queue_depth(&self) -> u64 {
        let state = self.lock_state();
        match &state.sender {
            Some(s) => s.send_queue_depth(),
            None => 0,
        }
    }

    /// Per-peer in-memory sender queue depths for known routes. Empty if not running.
    #[cfg(test)]
    pub(crate) fn send_queue_depth_by_peer(&self) -> Vec<(String, u64)> {
        let state = self.lock_state();
        match &state.sender {
            Some(s) => s.send_queue_depth_by_peer(),
            None => Vec::new(),
        }
    }
}

/// Bind stays `bind`; catalog gets advertise (with port-0 rewritten from `bound`) or bound/bind.
pub(super) fn compute_published_addr(
    advertise: Option<&str>,
    bound: Option<&str>,
    bind: &str,
) -> Result<String, String> {
    if let Some(adv) = advertise {
        let mut adv_sa =
            str_to_socket_addr(adv).ok_or_else(|| format!("invalid advertise address: {}", adv))?;
        if adv_sa.port() == 0 {
            let bound = bound.ok_or_else(|| {
                "advertise port is 0 but bind did not produce a local address".to_string()
            })?;
            let bound_sa = str_to_socket_addr(bound)
                .ok_or_else(|| format!("invalid bound address: {}", bound))?;
            adv_sa.set_port(bound_sa.port());
        }
        Ok(adv_sa.to_string())
    } else {
        Ok(bound.unwrap_or(bind).to_string())
    }
}

pub(super) fn str_to_socket_addr(localhost: &str) -> Option<SocketAddr> {
    match localhost.to_socket_addrs() {
        Ok(mut sa_) => sa_.next(),
        Err(err) => {
            print_error!(&format!("{}", err));
            None
        }
    }
}

/// `host:port` of a peer as [`ClientRepr::add_peer_addr`] saves it: a non-empty host without
/// whitespace (an IPv6 host in brackets) and a port `1..=65535`. Syntax only; a host name is
/// resolved when the sender connects, never here.
pub(super) fn is_peer_addr_valid(addr: &str) -> bool {
    let Some((host, port)) = addr.rsplit_once(':') else {
        return false;
    };
    !host.is_empty()
        && !host.contains(char::is_whitespace)
        && matches!(port.parse::<u16>(), Ok(port) if port != 0)
}
