//! Greeting peers known by address: hello on demand and applying their hello-acks.
use super::*;

impl Sender {
    /// The peer subscribed to `topic`: a route refused earlier is asked for again.
    pub fn topic_subscribed(&mut self, topic: &str) {
        self.ctx.peers.topic_subscribed(topic);
    }

    /// Whether a slow failed hello of `addr` is still throttled.
    pub(super) fn hello_throttled(&self, addr: &str) -> bool {
        self.hello_retry_at
            .get(addr)
            .is_some_and(|at| Instant::now() < *at)
    }
    /// Greet, one by one, the peers known by address only that have not answered yet. A peer
    /// that is down costs its connect and hello timeouts and is reported once. The answers go
    /// to [`Self::apply_peer_acks`], which needs the store; takes no store lock.
    pub fn greet_pending_peers(&mut self) -> Vec<(String, HelloAck)> {
        let mut acks = Vec::new();
        let pending = std::mem::take(&mut self.pending_peers);
        for addr in pending {
            if self.hello_throttled(&addr) {
                // A peer that did not answer last time: the call does not wait its timeouts again.
                self.pending_peers.push(addr);
                continue;
            }
            let reported = self.reported_peers.contains(&addr);
            match self.probe_peer_quiet(&addr, reported) {
                Some(ack) => {
                    self.reported_peers.remove(&addr);
                    acks.push((addr, ack));
                }
                None => self.pending_peers.push(addr),
            }
        }
        acks
    }

    /// Apply hello-acks of [`Self::greet_pending_peers`] exactly as a peer that answered at
    /// start: catalog, routes and the lasting connection. Returns true when a route was opened.
    pub fn apply_peer_acks(&mut self, db: &mut dyn Store, acks: Vec<(String, HelloAck)>) -> bool {
        let mut opened = false;
        for (addr, ack) in acks {
            opened |= self.apply_peer_ack(db, &addr, &ack);
        }
        opened
    }

    /// Open a route to a probed peer for every topic its hello-ack lists (its source topic,
    /// the internal channel, subscriptions). The first route creates the peer slot and the
    /// connection, the rest attach to it. Returns false when no route could be opened.
    pub fn apply_peer_ack(&mut self, db: &mut dyn Store, addr: &str, ack: &HelloAck) -> bool {
        let mut opened = false;
        for (_, topic) in &ack.topics {
            if let Err(err) = db.publish_peer_addr(topic, addr, ack.name()) {
                print_error!(&format!("db.publish_peer_addr {}", err));
                continue;
            }
            if let Err(err) = db.save_listener_for_sender(addr, topic, ack.name()) {
                print_error!(&format!("db.save_listener_for_sender {}", err));
                continue;
            }
            if self.ensure_send_route(db, addr, topic).is_ready() {
                opened = true;
            }
        }
        if opened {
            self.ctx.wake();
        }
        opened
    }

    /// A peer known by address only that did not answer at start: the background retry
    /// greets it again until it does.
    /// A peer known by address only. It is greeted on the first send to a topic that is not
    /// known yet (see [`Sender::greet_pending_peers`]).
    pub fn add_pending_peer(&mut self, addr: &str) {
        if !self.pending_peers.iter().any(|known| known == addr) {
            self.pending_peers.push(addr.to_string());
        }
    }

    pub fn has_pending_peers(&self) -> bool {
        !self.pending_peers.is_empty()
    }

    /// [`Self::probe_peer`] with the failure report optional: a peer that stays down is
    /// reported once per address, not on every send.
    fn probe_peer_quiet(&mut self, addr: &str, reported: bool) -> Option<HelloAck> {
        match self.probe_peer(addr) {
            Ok(ack) => Some(ack),
            Err(err) => {
                if !reported {
                    print_error!(&format!("peer addr {}, {}", addr, err));
                }
                None
            }
        }
    }

    /// Open a throwaway connection to `addr`, send the hello, read the hello-ack, drop the
    /// socket. A failure that took its timeouts (unreachable host, a peer that accepts TCP and
    /// does not answer) throttles the next hello of this address for
    /// [`settings::SENDER_HELLO_RETRY_THROTTLE_MS`]; a refused connection is cheap and is retried
    /// on the next call.
    pub(super) fn probe_peer(&mut self, addr: &str) -> Result<HelloAck, String> {
        let started = Instant::now();
        let timeout = Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
        let result = connect_with_timeout(addr, timeout).and_then(|mut stream| {
            let _ = stream.set_nodelay(true);
            hello_handshake(&mut stream, &self.ctx.hello_frame)
        });
        let slow = started.elapsed() >= Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
        if result.is_err() && slow {
            self.hello_retry_at.insert(
                addr.to_owned(),
                Instant::now() + Duration::from_millis(settings::SENDER_HELLO_RETRY_THROTTLE_MS),
            );
        } else {
            self.hello_retry_at.remove(addr);
        }
        result.map_err(|err| err.to_string())
    }
}
