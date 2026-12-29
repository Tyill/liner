//! Peer routes: addresses, topics and topic keys of a route, rebinds and stored routes.
use super::*;

impl Sender {
    pub(super) fn apply_rebound_addrs(&mut self) {
        if !self.ctx.has_rebound_addrs.load(Ordering::Acquire) {
            return;
        }
        let entries = self
            .ctx
            .rebound_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        if let Ok(g) = self.ctx.rebound_addrs.lock() {
            if g.is_empty() {
                self.ctx.has_rebound_addrs.store(false, Ordering::Release);
            }
        }
        if !entries.is_empty() {
            self.route_gen = self.route_gen.wrapping_add(1);
        }
        for (ix, old_addr, new_addr) in entries {
            if self.addrs_for.get(&old_addr) == Some(&ix) {
                self.addrs_for.remove(&old_addr);
            }
            self.addrs_for.insert(new_addr.clone(), ix);
            if let Some(slot) = self.slot_addrs.get_mut(ix) {
                *slot = new_addr.clone();
            }
            let topics: Vec<String> = self
                .saved_routes
                .iter()
                .filter(|(a, _)| a == &old_addr)
                .map(|(_, t)| t.clone())
                .collect();
            for topic in topics {
                self.saved_routes.remove(&(old_addr.clone(), topic.clone()));
                self.saved_routes.insert((new_addr.clone(), topic));
            }
        }
    }

    fn rebind_slot(
        &mut self,
        db: &mut dyn Store,
        ix: usize,
        new_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) {
        let old_addr = self.slot_addrs.get(ix).cloned().unwrap_or_default();
        if let Some(name_slot) = self.slot_listener_names.get_mut(ix) {
            if name_slot.is_empty() && !listener_name.is_empty() {
                *name_slot = listener_name.to_string();
            }
        }
        let peer_name = self
            .slot_listener_names
            .get(ix)
            .cloned()
            .unwrap_or_else(|| listener_name.to_string());
        if old_addr == new_addr {
            if !listener_topic.is_empty()
                && !self
                    .saved_routes
                    .contains(&(new_addr.to_string(), listener_topic.to_string()))
            {
                if db
                    .save_listener_for_sender(new_addr, listener_topic, &peer_name)
                    .is_ok()
                {
                    self.note_route(ix, new_addr, listener_topic);
                }
            }
            return;
        }
        if self.addrs_for.get(&old_addr) == Some(&ix) {
            self.addrs_for.remove(&old_addr);
        }
        self.addrs_for.insert(new_addr.to_string(), ix);
        self.route_gen = self.route_gen.wrapping_add(1);
        if let Some(slot) = self.slot_addrs.get_mut(ix) {
            *slot = new_addr.to_string();
        }
        let mut topics: HashSet<String> = self
            .saved_routes
            .iter()
            .filter(|(a, _)| a == &old_addr)
            .map(|(_, t)| t.clone())
            .collect();
        if !listener_topic.is_empty() {
            topics.insert(listener_topic.to_string());
        }
        self.saved_routes.retain(|(a, _)| a != &old_addr);
        for topic in topics {
            if !old_addr.is_empty() {
                let _ = db.remove_sender_listener(&topic, &peer_name, &old_addr);
            }
            match db.save_listener_for_sender(new_addr, &topic, &peer_name) {
                Ok(()) => self.note_route(ix, new_addr, &topic),
                Err(err) => print_error!(&format!("db.save_listener_for_sender {}", err)),
            }
        }
        let (Some(&connection_key), Some(topic), Some(unacked_count)) = (
            self.connection_key.get(ix),
            self.route_topics.get(ix),
            self.unacked_counts.get(ix),
        ) else {
            return;
        };
        {
            let mut q = self.ctx.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
            q.retain(|a| a.ix != ix);
            q.push(Address {
                ix,
                connection_key,
                address: new_addr.to_string(),
                topic: topic.clone(),
                listener_name: peer_name,
                unacked_count: unacked_count.clone(),
                backoff: ReconnectBackoff::default(),
            });
        }
        self.ctx.is_new_addr.store(true, Ordering::Relaxed);
        self.ctx.wake();
    }

    /// Rebind an existing peer slot (or open one if pending messages exist in the store)
    /// when a listener announces a new address via `client_connected`.
    pub fn ensure_peer_route(
        &mut self,
        db: &mut dyn Store,
        new_addr: &str,
        listener_topic: &str,
        peer_name: &str,
    ) {
        self.apply_rebound_addrs();
        if peer_name.is_empty() || new_addr.is_empty() {
            return;
        }
        let ck = match db.find_connection_key_for_sender(peer_name) {
            Ok(Some(ck)) => ck,
            _ => return,
        };
        if let Some(ix) = self.connection_key.iter().position(|&k| k == ck) {
            self.rebind_slot(db, ix, new_addr, listener_topic, peer_name);
            return;
        }
        if db.count_pending_messages(ck).unwrap_or(0) > 0
            && self
                .ensure_send_route(db, new_addr, listener_topic)
                .is_ready()
        {
            self.ctx.wake();
        }
    }

    pub fn drain_failed_addrs(&mut self) -> HashSet<String> {
        self.apply_rebound_addrs();
        if !self.ctx.has_failed_addrs.load(Ordering::Relaxed) {
            return HashSet::new();
        }
        let taken = self
            .ctx
            .failed_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        // Only clear the flag if nothing new arrived during the take.
        if let Ok(g) = self.ctx.failed_addrs.lock() {
            if g.is_empty() {
                self.ctx.has_failed_addrs.store(false, Ordering::Relaxed);
            }
        }
        taken
    }

    /// Total in-memory messages waiting to send (all peer slots). Not store/offline depth.
    #[cfg(test)]
    pub(crate) fn send_queue_depth(&self) -> u64 {
        let Ok(mess) = self.ctx.messages.lock() else {
            return 0;
        };
        mess.iter().map(|slot| slot.len() as u64).sum()
    }

    /// Per-peer in-memory send queue depth for known routes (`addrs_for`).
    #[cfg(test)]
    pub(crate) fn send_queue_depth_by_peer(&self) -> Vec<(String, u64)> {
        let Ok(mess) = self.ctx.messages.lock() else {
            return Vec::new();
        };
        let mut rows = Vec::with_capacity(self.addrs_for.len());
        for (addr, &ix) in &self.addrs_for {
            let n = mess.get(ix).map(|v| v.len() as u64).unwrap_or(0);
            rows.push((addr.clone(), n));
        }
        rows
    }

    /// Whether `addr_to` is the address of a peer slot of this sender (the slot was not rebound
    /// to another address since).
    pub fn routes_address(&mut self, addr_to: &str) -> bool {
        self.apply_rebound_addrs();
        self.addrs_for.contains_key(addr_to)
    }

    /// Current route and hello-ack listed generations for [`TopicRoute`] caching.
    /// Calls [`Self::sync_listed`] first so the returned `listed_gen` matches the cache.
    pub(crate) fn route_and_listed_gens(&mut self) -> (u64, u64) {
        self.sync_listed();
        (self.route_gen, self.listed_gen)
    }

    /// The route of `(addr_to, listener_topic)` when enqueue needs no store: the address and
    /// the topic key are known and the sender thread is up. `PreparedRoute::listed` tells
    /// whether the peer listed the topic in its hello-ack: only then is the route verified,
    /// and `None` (or an unlisted route) sends the caller the [`Self::ensure_send_route`] way.
    pub fn prepare_route(&mut self, addr_to: &str, listener_topic: &str) -> Option<PreparedRoute> {
        self.apply_rebound_addrs();
        if !self.ctx.is_alive.load(Ordering::Acquire) {
            return None;
        }
        self.sync_listed();
        self.prepare_route_synced(addr_to, listener_topic)
    }

    /// [`Self::prepare_route`] assuming the caller already ran `apply_rebound_addrs` (e.g. via
    /// `drain_failed_addrs`), checked `state.is_running()` under the client state lock, and
    /// called [`Self::route_and_listed_gens`] (which calls [`Self::sync_listed`]).
    pub(crate) fn prepare_route_synced(
        &mut self,
        addr_to: &str,
        listener_topic: &str,
    ) -> Option<PreparedRoute> {
        let ix = *self.addrs_for.get(addr_to)?;
        let listener_topic_key = *self.topic_keys.get(listener_topic)?;
        let listed = self.listed_cached(ix, listener_topic, listener_topic_key);
        Some(PreparedRoute {
            ix,
            listener_topic_key,
            listed,
        })
    }

    /// [`Self::prepare_route`] for every address of a `send_all`, the topic key looked up
    /// once. `false` when any address has no route ready for enqueue (`routes` is not to be
    /// used then); else `routes` holds them in the order of `addrs`.
    #[cfg(test)]
    pub fn prepare_routes(
        &mut self,
        addrs: &[String],
        listener_topic: &str,
        routes: &mut Vec<PreparedRoute>,
    ) -> bool {
        self.apply_rebound_addrs();
        routes.clear();
        if !self.ctx.is_alive.load(Ordering::Acquire) {
            return false;
        }
        self.sync_listed();
        self.prepare_routes_synced(addrs, listener_topic, routes)
    }

    /// [`Self::prepare_routes`] with the same preconditions as [`Self::prepare_route_synced`].
    pub(crate) fn prepare_routes_synced(
        &mut self,
        addrs: &[String],
        listener_topic: &str,
        routes: &mut Vec<PreparedRoute>,
    ) -> bool {
        routes.clear();
        let Some(&listener_topic_key) = self.topic_keys.get(listener_topic) else {
            return false;
        };
        for addr in addrs {
            let Some(&ix) = self.addrs_for.get(addr) else {
                return false;
            };
            routes.push(PreparedRoute {
                ix,
                listener_topic_key,
                listed: self.listed_cached(ix, listener_topic, listener_topic_key),
            });
        }
        true
    }

    /// [`PeerTables::listed`] of `(ix, topic)`, kept on this `Sender` until a connection
    /// answers a hello: a warm route takes no lock of the peer tables. The generation is
    /// read before the table; an answer taken across a change is dropped with the rest.
    fn listed_cached(&mut self, ix: usize, topic: &str, topic_key: i32) -> bool {
        if let Some(&(_, listed)) = self
            .listed
            .get(ix)
            .and_then(|slot| slot.iter().find(|(key, _)| *key == topic_key))
        {
            return listed;
        }
        let listed = self.ctx.peers.listed(ix, topic);
        if self.listed.len() <= ix {
            self.listed.resize_with(ix + 1, Vec::new);
        }
        self.listed[ix].push((topic_key, listed));
        listed
    }

    /// [`Self::listed_cached`] without the read of the generation: one read serves every
    /// address of a `send_all`. It comes first, so no cached answer is older than this read.
    pub(super) fn sync_listed(&mut self) {
        let gen = self.ctx.peers.gen.load(Ordering::Acquire);
        if self.listed_gen != gen {
            for slot in &mut self.listed {
                slot.clear();
            }
            self.listed_gen = gen;
        }
    }

    /// Warm `addrs_for` / `topic_keys` (and kick connect for new addr) and make sure the peer
    /// listed `listener_topic` in its hello-ack (see [`Self::verify_topic`]). Hold store only
    /// here — not across `Message::new` / compress.
    pub fn ensure_send_route(
        &mut self,
        db: &mut dyn Store,
        addr_to: &str,
        listener_topic: &str,
    ) -> RouteCheck {
        self.apply_rebound_addrs();
        if let Some(&ix) = self.addrs_for.get(addr_to) {
            // Known peer reached under another topic (e.g. internal events came first):
            // persist this topic too, otherwise the offline fallback cannot find it.
            if !self
                .saved_routes
                .contains(&(addr_to.to_string(), listener_topic.to_string()))
            {
                match db.get_listener_unique_name(listener_topic, addr_to) {
                    Ok(name) => match db.save_listener_for_sender(addr_to, listener_topic, &name) {
                        Ok(()) => self.note_route(ix, addr_to, listener_topic),
                        Err(err) => print_error!(&format!("db.save_listener_for_sender {}", err)),
                    },
                    Err(_) => {
                        print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to))
                    }
                }
            }
        } else {
            // If this logical peer already has a slot under an older address, rebind in place.
            let existing_slot = db
                .get_listener_unique_name(listener_topic, addr_to)
                .ok()
                .and_then(|name| {
                    let ck = db.find_connection_key_for_sender(&name).ok().flatten()?;
                    let ix = self.connection_key.iter().position(|&k| k == ck)?;
                    Some((ix, name))
                });
            if let Some((ix, name)) = existing_slot {
                self.rebind_slot(db, ix, addr_to, listener_topic, &name);
            } else {
                if !self.append_new_state(db, addr_to, listener_topic) {
                    // No listener of this topic under this address in the catalog any more (it
                    // may have re-registered under another address): the caller re-reads the catalog.
                    return RouteCheck::UnknownAddr;
                }
                let ix = self.connection_key.len() - 1;
                let (connection_key, topic, listener_name) = match (
                    self.connection_key.get(ix),
                    self.route_topics.get(ix),
                    self.slot_listener_names.get(ix),
                ) {
                    (Some(&ck), Some(topic), Some(name)) => (ck, topic.clone(), name.clone()),
                    _ => {
                        print_error!(&format!(
                            "ensure_send_route: connection_key missing after append, addr={}",
                            addr_to
                        ));
                        return RouteCheck::Error;
                    }
                };
                self.addrs_for.insert(addr_to.to_string(), ix);
                self.route_gen = self.route_gen.wrapping_add(1);
                self.ctx
                    .addrs_new
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(Address {
                        ix,
                        connection_key,
                        address: addr_to.to_string(),
                        topic,
                        listener_name,
                        unacked_count: self.unacked_counts[ix].clone(),
                        backoff: ReconnectBackoff::default(),
                    });
                self.ctx.is_new_addr.store(true, Ordering::Relaxed);
            }
        }
        if !self.topic_keys.contains_key(listener_topic) {
            match db.get_topic_key(listener_topic) {
                Ok(key) => self.add_topic_key(listener_topic, key),
                Err(err) => {
                    print_error!(format!(
                        "couldn't db.get_topic_key {}, err {}",
                        listener_topic, err
                    ));
                    return RouteCheck::Error;
                }
            }
        }
        match self.addrs_for.get(addr_to) {
            Some(&ix) => self.verify_topic(addr_to, ix, listener_topic),
            None => RouteCheck::UnknownAddr,
        }
    }

    /// A message goes to a peer only under a topic key of its own hello-ack, so a route counts
    /// only for a topic the peer listed. No connection yet: the route waits as unverified and
    /// the connection's hello-ack decides ([`PeerTables::connected`]). The peer did not list the
    /// topic: a stale route (the peer restarted without this subscription) is refused for good,
    /// and the peer is asked once more, because the route may be newer than the hello-ack
    /// (a subscription added on the fly): a fresh hello-ack that lists the topic replaces the
    /// wire keys of the live connection.
    pub(super) fn verify_topic(&mut self, addr: &str, ix: usize, topic: &str) -> RouteCheck {
        let Some(wire) = self.ctx.peers.wire_of(ix) else {
            self.ctx
                .peers
                .unverified
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert((ix, topic.to_owned()));
            return RouteCheck::Ready;
        };
        let peer_key = wire
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .connection_key;
        if wire
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .has_topic(topic)
        {
            self.ctx
                .peers
                .refused
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&(ix, topic.to_owned()));
            return RouteCheck::Ready;
        }
        if self.ctx.peers.is_refused(ix, topic, &wire) {
            return RouteCheck::Refused;
        }
        if self.hello_throttled(addr) {
            return RouteCheck::Unreachable;
        }
        match self.probe_peer(addr) {
            Ok(ack) => {
                let listed = ack.topics.iter().any(|(_, t)| t == topic);
                if !listed {
                    print_error!(&format!(
                        "peer {} does not accept topic {}, route dropped",
                        addr, topic
                    ));
                    self.ctx
                        .peers
                        .refused
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert((ix, topic.to_owned()), wire);
                    return RouteCheck::Refused;
                }
                if ack.key != peer_key {
                    // Another session of the peer (its store was reset): this connection is
                    // stale and is replaced by its own reconnect.
                    return RouteCheck::Unreachable;
                }
                *wire.lock().unwrap_or_else(|e| e.into_inner()) = PeerWire::new(&ack);
                self.ctx.peers.wire_changed();
                self.ctx
                    .peers
                    .refused
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|(slot, _), _| *slot != ix);
                RouteCheck::Ready
            }
            Err(err) => {
                print_error!(&format!("peer addr {}, {}", addr, err));
                RouteCheck::Unreachable
            }
        }
    }

    /// Record a persisted (addr, topic) route of slot `ix`; a user topic replaces the internal
    /// one in status labels.
    fn note_route(&mut self, ix: usize, addr: &str, listener_topic: &str) {
        self.saved_routes
            .insert((addr.to_string(), listener_topic.to_string()));
        if listener_topic == settings::INTERNAL_CHANNEL_TOPIC {
            return;
        }
        if let Some(topic) = self.route_topics.get(ix) {
            if let Ok(mut topic) = topic.lock() {
                if topic.as_str() == settings::INTERNAL_CHANNEL_TOPIC {
                    *topic = listener_topic.to_string();
                }
            }
        }
    }

    /// After rows of `listener_topic` were removed from sender_listener.
    pub fn forget_routes_of_topic(&mut self, listener_topic: &str) {
        self.saved_routes
            .retain(|(_, topic)| topic != listener_topic);
    }

    /// A topic key of the sender's store, for this thread and the sender thread.
    pub(super) fn add_topic_key(&mut self, topic: &str, key: i32) {
        self.topic_keys.entry(topic.to_owned()).or_insert(key);
        self.ctx.topic_keys.get_or_insert(topic, key);
    }

    pub fn load_prev_connects(&mut self, db: &mut dyn Store) {
        match db.get_listeners_of_sender() {
            Ok(addr_topic) => {
                // One row per (addr, topic): the peer gets one slot, other topics are routes.
                for t in addr_topic {
                    // Messages restored from the store go under this route: its local topic key
                    // must resolve, or the writer cannot name the topic for the peer's table.
                    if let Ok(key) = db.get_topic_key(&t.1) {
                        self.add_topic_key(&t.1, key);
                    }
                    if let Some(&ix) = self.addrs_for.get(&t.0) {
                        self.note_route(ix, &t.0, &t.1);
                    } else if self.append_new_state(db, &t.0, &t.1) {
                        let ix = self.connection_key.len() - 1;
                        let connection_key = self.connection_key[ix];
                        self.ctx
                            .addrs_new
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(Address {
                                ix,
                                connection_key,
                                address: t.0.clone(),
                                topic: self.route_topics[ix].clone(),
                                listener_name: self.slot_listener_names[ix].clone(),
                                unacked_count: self.unacked_counts[ix].clone(),
                                backoff: ReconnectBackoff::default(),
                            });
                        self.addrs_for.insert(t.0, ix);
                        self.route_gen = self.route_gen.wrapping_add(1);
                    }
                }
            }
            Err(err) => {
                print_error!(&format!("db.get_listeners_of_sender {}", err));
            }
        }
        if !self
            .ctx
            .addrs_new
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
        {
            self.ctx.is_new_addr.store(true, Ordering::Relaxed);
        }
    }
}
