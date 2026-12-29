use super::*;

impl ClientRepr {
    pub fn run(&self, receive_cb: UCbackIntern, udata: UData) -> bool {
        let client_ptr = std::ptr::from_ref(self);
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::AlreadyRunning,
                "you can't run client from a worker callback while stopping",
            );
        }
        if state.is_run {
            client_ok!(state);
            return true;
        }
        let sa = match str_to_socket_addr(&self.localhost) {
            Some(sa) => sa,
            None => {
                return client_fail!(
                    state,
                    ErrorCode::Bind,
                    &format!("invalid bind address: {}", self.localhost),
                );
            }
        };
        let tcp_listener = match TcpListener::bind(sa) {
            Ok(l) => l,
            Err(err) => {
                return client_fail!(state, ErrorCode::Bind, &format!("{}", err));
            }
        };
        let bound = tcp_listener.local_addr().ok().map(|a| a.to_string());
        state.bound_listen_addr = bound;

        let published = match compute_published_addr(
            state.advertise.as_deref(),
            state.bound_listen_addr.as_deref(),
            &self.localhost,
        ) {
            Ok(p) => p,
            Err(msg) => {
                return client_fail!(state, ErrorCode::InvalidArg, &msg);
            }
        };
        state.published_addr = Some(published.clone());

        // Register only after bind so port-0 peers never see `host:0`.
        let mut registered_extra: Vec<String> = Vec::new();
        {
            let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
            db.set_source_localhost(&published);
            if let Err(err) = db.regist_topic(&self.source_topic) {
                state.published_addr = None;
                return client_fail!(state, ErrorCode::Store, &format!("{}", err));
            }
            // The internal channel is subscribed before the listener starts: the listener takes
            // its topic table from `subscriptions`, and that table is what a hello-ack lists.
            // Subscribed after the start, it left a window in which a peer's hello was answered
            // without the channel; the peer then refused our internal events until it said hello
            // again, and missed subscribe and unsubscribe notices in between.
            if !subscribe_inner(
                INTERNAL_CHANNEL_TOPIC,
                &self.source_topic,
                &mut *db,
                false,
                &mut state.listener,
                &mut state.subscriptions,
            ) {
                rollback_run_catalog(
                    &mut *db,
                    &self.source_topic,
                    &registered_extra,
                    &mut state.subscriptions,
                );
                state.published_addr = None;
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    "failed to subscribe to internal channel",
                );
            }
            for topic in state.subscriptions.values() {
                if let Err(err) = db.regist_topic(topic) {
                    rollback_run_catalog(
                        &mut *db,
                        &self.source_topic,
                        &registered_extra,
                        &mut state.subscriptions,
                    );
                    state.published_addr = None;
                    return client_fail!(state, ErrorCode::Store, &format!("{}", err));
                }
                registered_extra.push(topic.clone());
            }
        }
        // Peers configured with `add_peer_addr` (in any process) are kept in the store under
        // this client's `unique_name`: nothing is known about them until they answer a hello.
        // They are only registered here: hello goes to them on demand, when a send or a
        // refresh finds no known address for a topic (`Client::greet_unknown_topic`).
        // A failed read stops the start: without the list the client would run deaf to the
        // peers it was configured with.
        // The guard is dropped before the rollback: the branch below takes the lock again.
        let saved = {
            let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
            db.get_peer_addrs()
        };
        let mut peers = match saved {
            Ok(saved) => saved,
            Err(err) => {
                state.published_addr = None;
                rollback_run_catalog(
                    &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
                    &self.source_topic,
                    &registered_extra,
                    &mut state.subscriptions,
                );
                return client_fail!(
                    state,
                    ErrorCode::Store,
                    &format!("cannot read the saved peer addresses: {}", err),
                );
            }
        };
        let listener = match Listener::new(
            tcp_listener,
            self.db.clone(),
            &self.source_topic,
            &state.subscriptions,
            receive_cb,
            udata,
            Some((
                client_internal_receive,
                UData(client_ptr as *mut libc::c_void),
            )),
            self.status_emitter.clone(),
        ) {
            Ok(l) => l,
            Err(err) => {
                state.published_addr = None;
                rollback_run_catalog(
                    &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
                    &self.source_topic,
                    &registered_extra,
                    &mut state.subscriptions,
                );
                return client_fail!(state, ErrorCode::Startup, &err);
            }
        };
        let mut worker_ids = listener.worker_thread_ids();
        let sender = Sender::new(
            self.db.clone(),
            &self.source_topic,
            self.status_emitter.clone(),
        );
        worker_ids.extend(sender.worker_thread_ids());
        state.worker_threads = worker_ids;
        state.listener = Some(listener);
        state.sender = Some(sender);
        if let Some(sender) = state.sender.as_mut() {
            sender.load_prev_connects(&mut *self.db.lock().unwrap_or_else(|e| e.into_inner()));
        }
        for addr in state.bootstrap_addrs.drain(..) {
            if !peers.contains(&addr) {
                peers.push(addr);
            }
        }
        if let Some(sender) = state.sender.as_mut() {
            for addr in peers {
                sender.add_pending_peer(&addr);
            }
        }
        state.is_run = true;
        state.has_run = true;
        if let (Some(l), Some(s)) = (state.listener.as_ref(), state.sender.as_ref()) {
            *self.liveness.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((l.alive_flag(), s.alive_flag()));
        }
        emit_internal_event(
            state.is_run,
            &self.unique_name,
            &self.source_topic,
            state.published_addr.as_deref(),
            &mut state.address_topic,
            &self.db,
            state.sender.as_mut().unwrap(),
            InternalEventKind::ClientConnected,
            None,
        );

        client_ok!(state);
        true
    }

    /// Stop listener/sender threads and unregister from the store. Idempotent.
    /// Keeps [`Client::bound_listen_addr`]; clears [`Client::published_addr`].
    ///
    /// Inside a user callback (`receive` / status callback, log callback): refused — `false`,
    /// `InvalidArg`, nothing changes. The stop joins the worker threads, and the calling
    /// thread is one of them.
    pub fn stop(&self) -> bool {
        if crate::status::in_user_callback() {
            return set_fail(
                self.client_id,
                ErrorCode::InvalidArg,
                "stop is not allowed inside a user callback",
            );
        }
        self.stop_unchecked()
    }

    /// [`Self::stop`] without the user-callback check: for the drop, which stops anyway.
    fn stop_unchecked(&self) -> bool {
        let (listener, sender) = {
            let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
            let state = &mut *guard;
            if is_stopping_worker || !state.is_run {
                client_ok!(state);
                return true;
            }
            // Drop the catalog registrations: the subscribe topics, the source topic and the
            // internal channel. Do not call `remove_listener_routes_for_topic` or emit
            // "unsubscribed" here — crash/teardown must keep sender_listener so at-least-once
            // offline delivery still works; only explicit `unsubscribe` clears those routes.
            // The listener's topic table is left as it is until the listener is dropped:
            // hellos are answered until then, and an ack that lists none of the topics makes
            // the peer drop our routes with an error.
            {
                let mut db = self.db.lock().unwrap_or_else(|e| e.into_inner());
                for topic in state.subscriptions.values() {
                    if topic.as_str() != INTERNAL_CHANNEL_TOPIC {
                        if let Err(err) = db.unregist_topic(topic) {
                            print_error!(&format!("{}", err));
                        }
                    }
                }
                // Unregister before announcing disconnect so peers refresh a catalog without us.
                if let Err(err) = db.unregist_topic(&self.source_topic) {
                    print_error!(&format!("{}", err));
                }
                if let Err(err) = db.unregist_topic(INTERNAL_CHANNEL_TOPIC) {
                    print_error!(&format!("{}", err));
                }
            }
            state.subscriptions.clear();
            if let Some(self_addr) = state.published_addr.as_deref() {
                if let Some(route) = state.address_topic.get_mut(INTERNAL_CHANNEL_TOPIC) {
                    route.retain_addrs(|a| a != self_addr);
                }
            }
            if let Some(sender) = state.sender.as_mut() {
                if sender.is_alive() {
                    emit_internal_event(
                        state.is_run,
                        &self.unique_name,
                        &self.source_topic,
                        state.published_addr.as_deref(),
                        &mut state.address_topic,
                        &self.db,
                        sender,
                        InternalEventKind::ClientDisconnected,
                        None,
                    );
                }
            }
            state.is_run = false;
            state.stopping = true;
            *self.liveness.lock().unwrap_or_else(|e| e.into_inner()) = None;
            state.published_addr = None;
            client_ok!(state);
            (state.listener.take(), state.sender.take())
        };
        let _finish = StopFinishGuard {
            client: self,
            clear_caches: true,
        };
        // Join threads outside ClientRepr.state — receive path also takes that lock.
        drop(listener);
        drop(sender);
        true
    }

    pub fn subscribe(&self, topic: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "you can't subscribe from a worker callback while stopping",
            );
        }
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if topic == self.source_topic {
            return client_fail!(
                state,
                ErrorCode::SelfTopic,
                "you can't subscribe on your own topic",
            );
        }
        if topic == INTERNAL_CHANNEL_TOPIC {
            return client_fail!(
                state,
                ErrorCode::InternalTopic,
                "you can't subscribe on internal channel topic",
            );
        }
        if !subscribe_inner(
            topic,
            &self.source_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            state.is_run,
            &mut state.listener,
            &mut state.subscriptions,
        ) {
            return client_fail!(state, ErrorCode::Store, "subscribe failed");
        }
        mark_related_topic(&mut state.related_topics, topic);
        if state.is_run {
            emit_internal_event(
                state.is_run,
                &self.unique_name,
                &self.source_topic,
                state.published_addr.as_deref(),
                &mut state.address_topic,
                &self.db,
                state.sender.as_mut().unwrap(),
                InternalEventKind::Subscribed,
                Some(topic),
            );
        }
        client_ok!(state);
        true
    }

    pub fn unsubscribe(&self, topic: &str) -> bool {
        let (mut guard, is_stopping_worker) = self.lock_state_wait_stopping();
        let state = &mut *guard;
        if is_stopping_worker {
            return client_fail!(
                state,
                ErrorCode::InvalidArg,
                "you can't unsubscribe from a worker callback while stopping",
            );
        }
        if topic.is_empty() {
            return client_fail!(state, ErrorCode::InvalidArg, "topic name empty");
        }
        if topic == self.source_topic {
            return client_fail!(
                state,
                ErrorCode::SelfTopic,
                "you can't unsubscribe on your own topic",
            );
        }
        if topic == INTERNAL_CHANNEL_TOPIC {
            return client_fail!(
                state,
                ErrorCode::InternalTopic,
                "you can't unsubscribe on internal channel topic",
            );
        }
        let Some(routes_err) = unsubscribe_inner(
            topic,
            &self.source_topic,
            &mut *self.db.lock().unwrap_or_else(|e| e.into_inner()),
            state.is_run,
            &mut state.listener,
            &mut state.subscriptions,
        ) else {
            return client_fail!(state, ErrorCode::Store, "unsubscribe failed");
        };
        if state.is_run {
            emit_internal_event(
                state.is_run,
                &self.unique_name,
                &self.source_topic,
                state.published_addr.as_deref(),
                &mut state.address_topic,
                &self.db,
                state.sender.as_mut().unwrap(),
                InternalEventKind::Unsubscribed,
                Some(topic),
            );
        }
        if let Some(err) = routes_err {
            return client_fail!(
                state,
                ErrorCode::Store,
                &format!("remove_listener_routes_for_topic: {}", err),
            );
        }
        client_ok!(state);
        true
    }
}
/// Undo the catalog part of a failed `run()`: the source topic and the topics registered
/// with it (the internal channel among them, see [`Client::run`]) leave the catalog, and
/// `subscriptions` is left as it was before `run`.
/// Must run while `source_localhost` on the store still matches the catalog row
/// (before clearing [`ClientRepr::published_addr`] is fine — store keeps the addr).
fn rollback_run_catalog(
    db: &mut dyn Store,
    source_topic: &str,
    registered: &[String],
    subscriptions: &mut HashMap<i32, String>,
) {
    let _ = db.unregist_topic(source_topic);
    for topic in registered {
        let _ = db.unregist_topic(topic);
    }
    subscriptions.retain(|_, topic| topic.as_str() != INTERNAL_CHANNEL_TOPIC);
}

fn subscribe_inner(
    topic: &str,
    source_topic: &str,
    db: &mut dyn Store,
    is_run: bool,
    listener: &mut Option<Listener>,
    subscriptions: &mut HashMap<i32, String>,
) -> bool {
    #[cfg(test)]
    if test_force_internal_subscribe_error_load() && topic == INTERNAL_CHANNEL_TOPIC {
        print_error!("test inject: internal subscribe failed");
        return false;
    }
    if topic == source_topic {
        print_error!("you can't subscribe on your own topic");
        return false;
    }
    let topic_key = match db.get_topic_key(topic) {
        Ok(k) => k,
        Err(err) => {
            print_error!(&format!("{}", err));
            return false;
        }
    };
    if is_run {
        if let Err(err) = db.regist_topic(topic) {
            print_error!(&format!("{}", err));
            return false;
        }
        listener.as_mut().unwrap().subscribe(topic, topic_key);
    }
    subscriptions.insert(topic_key, topic.to_owned());
    true
}

fn unsubscribe_inner(
    topic: &str,
    source_topic: &str,
    db: &mut dyn Store,
    is_run: bool,
    listener: &mut Option<Listener>,
    subscriptions: &mut HashMap<i32, String>,
) -> Option<Option<String>> {
    if topic == source_topic {
        print_error!("you can't unsubscribe on your own topic");
        return None;
    }
    let topic_key = match db.get_topic_key(topic) {
        Ok(topic_key) => topic_key,
        Err(err) => {
            print_error!(&format!("{}", err));
            return None;
        }
    };
    let routes_err = if is_run {
        let err = match db.unregist_topic_and_remove_routes(topic) {
            Ok(err) => err,
            Err(err) => {
                print_error!(&format!("{}", err));
                return None;
            }
        };
        listener.as_mut().unwrap().unsubscribe(topic_key);
        err
    } else {
        db.remove_listener_routes_for_topic(topic).err()
    };
    subscriptions.remove(&topic_key);
    Some(routes_err.map(|err| err.to_string()))
}

impl Drop for ClientRepr {
    fn drop(&mut self) {
        let _ = self.stop_unchecked();
        debug_assert_eq!(
            self.active_calls.load(Ordering::Acquire),
            0,
            "FFI call still in flight on a freed client"
        );
        let mut live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = live.iter().position(|&id| id == self.client_id) {
            live.swap_remove(pos);
        }
        tls_remove_last_error(self.client_id);
    }
}
