use crate::mempool::Mempool;
use crate::message::Message;
use crate::store::Store;
use crate::{print_error, print_debug};
use crate::settings;
use crate::common;
use crate::status::{
    StatusEmitter, StatusMsg, LNR_SENDER_ROUTE_LOST, LNR_SENDER_SEND_ERROR, LNR_SENDER_STORE_ERROR,
};

use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use std::sync::{Arc, Mutex, Condvar};
use std::sync::atomic::{AtomicBool, Ordering};
use std::collections::{HashMap, HashSet, VecDeque};
use std::thread;
use std::io::{BufWriter, Write};
use std::net::TcpStream;

/// Topic reported in status callbacks for a peer slot. Shared by the slot's `Address` /
/// `WriteStream` so a later user route can replace the internal one (see `ensure_send_route`).
type RouteTopic = Arc<Mutex<String>>;

fn route_topic(topic: &str) -> RouteTopic {
    Arc::new(Mutex::new(topic.to_string()))
}

fn route_label(topic: &RouteTopic) -> String {
    topic.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

struct WriteStream{
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    stream: Arc<Option<TcpStream>>,
    last_send_mess_number: u64,
    last_mess_number: u64,
    is_active: bool,
    has_close_request: bool,
    is_closed: bool,
    /// At-least-once messages already written to TCP, waiting for the listener ACK
    /// (`last_mess_number`). Ascending `number_mess`. Kept out of the send slot so each
    /// write does not rescan them; counted toward `max_send_queue` via `unacked_count`.
    unacked: VecDeque<Message>,
    unacked_count: Arc<std::sync::atomic::AtomicUsize>,
}
impl WriteStream {
    pub fn new() -> WriteStream {          
        Self{
            ix: 0,
            connection_key: 0,
            address: "".to_string(),
            topic: route_topic(""),
            listener_name: String::new(),
            stream: Arc::new(None),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: true,
            is_closed: true,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
    fn sync_unacked_count(&self) {
        self.unacked_count.store(self.unacked.len(), Ordering::Release);
    }
    /// Record the listener ACK; returns the unacked messages it covers (caller frees them).
    fn apply_ack(&mut self, last_mess_number: u64) -> Vec<Message> {
        self.last_mess_number = last_mess_number;
        let acked = self.unacked.partition_point(|m| m.number_mess <= last_mess_number);
        let drained = self.unacked.drain(..acked).collect();
        self.sync_unacked_count();
        drained
    }
}

#[derive(Clone)]
struct Address{
    ix: usize,
    connection_key: i32,
    address: String,
    topic: RouteTopic,
    listener_name: String,
    unacked_count: Arc<std::sync::atomic::AtomicUsize>,
}

type MempoolList = Vec<Arc<Mutex<Mempool>>>;
type MessList = Vec<Option<Vec<Message>>>; 
type WriteStreamList = Vec<Arc<Mutex<WriteStream>>>; 

pub struct Sender{
    addrs_for: HashMap<String, usize>, // key addr, value addr_index
    slot_addrs: Vec<String>,           // by addr_index
    slot_listener_names: Vec<String>,  // by addr_index
    route_topics: Vec<RouteTopic>, // by addr_index
    saved_routes: HashSet<(String, String)>, // (addr, listener_topic) in sender_listener
    addrs_new: Arc<Mutex<Vec<Address>>>,
    messages: Arc<Mutex<MessList>>, 
    mempools: Arc<Mutex<MempoolList>>, 
    last_mess_number: Vec<u64>,
    connection_key: Vec<i32>,
    slot_connection_keys: Arc<Mutex<Vec<i32>>>,
    peer_mempools: Vec<Arc<Mutex<Mempool>>>,
    unacked_counts: Vec<Arc<std::sync::atomic::AtomicUsize>>,
    topic_keys: HashMap<String, i32>, // listener_topic -> wire topic_key
    failed_addrs: Arc<Mutex<HashSet<String>>>,
    has_failed_addrs: Arc<AtomicBool>,
    rebound_addrs: Arc<Mutex<Vec<(usize, String, String)>>>,
    has_rebound_addrs: Arc<AtomicBool>,
    is_new_addr: Arc<AtomicBool>,
    is_close: Arc<AtomicBool>,
    is_alive: Arc<AtomicBool>,
    delay_write_cvar: Arc<(Mutex<bool>, Condvar)>,
    wdelay_thread: Option<JoinHandle<()>>,
    status_emitter: StatusEmitter,
}

/// Result of enqueueing a message on the sender worklist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnqueueResult {
    Ok,
    Busy,
    TooLarge,
    Fail,
}

impl Sender {
    pub fn new(db: Arc<Mutex<dyn Store>>, source_topic: &str, status_emitter: StatusEmitter)->Sender{
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(Vec::new()));
        let messages_ = messages.clone();
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(Vec::new()));
        let mempools_ = mempools.clone();
        let addrs_for: HashMap<String, usize> = HashMap::new();
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let mut addrs_new_ = addrs_new.clone();
        db.lock().unwrap_or_else(|e| e.into_inner()).set_source_topic(source_topic);
        let db_thread = db.clone();
        let status_emitter_thread = status_emitter.clone();
        
        let delay_write_cvar = Arc::new((Mutex::new(false), Condvar::new()));
        let delay_write_cvar_ = delay_write_cvar.clone();
        let is_new_addr = Arc::new(AtomicBool::new(false));
        let is_new_addr_ = is_new_addr.clone();
        let is_close = Arc::new(AtomicBool::new(false));
        let is_close_ = is_close.clone();
        let is_alive = Arc::new(AtomicBool::new(true));
        let is_alive_thread = is_alive.clone();
        let slot_connection_keys: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
        let slot_connection_keys_thread = slot_connection_keys.clone();
        let failed_addrs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let failed_addrs_ = failed_addrs.clone();
        let has_failed_addrs = Arc::new(AtomicBool::new(false));
        let has_failed_addrs_ = has_failed_addrs.clone();
        let rebound_addrs: Arc<Mutex<Vec<(usize, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let rebound_addrs_ = rebound_addrs.clone();
        let has_rebound_addrs = Arc::new(AtomicBool::new(false));
        let has_rebound_addrs_ = has_rebound_addrs.clone();
        let wdelay_thread = thread::spawn(move||{
            let status_on_panic = status_emitter_thread.clone();
            let is_close_on_panic = is_close_.clone();
            let mut streams: WriteStreamList = Vec::new();
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut prev_time: [u64; 2] = [common::current_time_ms(); 2];
                let mut ppl_wait = false;
                while !is_close_.load(Ordering::Acquire){ // write delay cycle
                    let (lock, cvar) = &*delay_write_cvar_;
                    let mut can_write;
                    {
                        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
                        // Only start a write when a stream is free. If messages are pending but
                        // the writer is busy, wait for write-complete notify — do not busy-spin
                        // on this lock (that stalls every send_to).
                        can_write = check_writable_messages(&streams, &messages_);
                        if !can_write && !ppl_wait && !is_new_addr_.load(Ordering::Relaxed){
                            *_started = false;
                            // Wake-on-work via cvar; long timeout only for periodic maintenance.
                            _started = cvar
                                .wait_timeout(
                                    _started,
                                    Duration::from_millis(settings::SENDER_THREAD_WAIT_TIMEOUT_MS),
                                )
                                .unwrap_or_else(|e| e.into_inner())
                                .0;
                            can_write = check_writable_messages(&streams, &messages_);
                        }
                    }
                    let ctime = common::current_time_ms();
                    if check_available_stream(&is_new_addr_, ctime, &mut prev_time[0]) {
                        append_streams(
                            &mut streams,
                            &mut addrs_new_,
                            &db_thread,
                            &messages_,
                            &mempools_,
                            &failed_addrs_,
                            &has_failed_addrs_,
                            &rebound_addrs_,
                            &has_rebound_addrs_,
                            &is_new_addr_,
                            &status_emitter_thread,
                        );
                        can_write = check_writable_messages(&streams, &messages_);
                    }
                    if settings::SENDER_THREAD_IDLE_BACKOFF_MS > 0 && !can_write {
                        std::thread::sleep(Duration::from_millis(settings::SENDER_THREAD_IDLE_BACKOFF_MS));
                        can_write = check_writable_messages(&streams, &messages_);
                    }
                    ppl_wait = can_write;
                    if can_write{
                        if test_take_panic_wdelay() {
                            panic!("injected wdelay panic");
                        }
                        send_mess_to_listener(
                            &streams,
                            &messages_,
                            &mempools_,
                            &delay_write_cvar_,
                            &status_emitter_thread,
                        );
                    }
                    if timeout_update_last_mess_number(ctime, &mut prev_time[1]){
                        update_last_mess_number(
                            &mut streams,
                            &db_thread,
                            &messages_,
                            &mempools_,
                            &status_emitter_thread,
                        );
                    }
                    check_streams_close(
                        &mut streams,
                        &addrs_new_,
                        &db_thread,
                        &messages_,
                        &mempools_,
                        &status_emitter_thread,
                    );
                }
            })) {
                is_alive_thread.store(false, Ordering::Release);
                let msg = format!(
                    "sender thread panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
                if !is_close_on_panic.load(Ordering::Acquire) {
                    status_on_panic.emit(LNR_SENDER_SEND_ERROR, "", "", &msg);
                }
            }
            is_alive_thread.store(false, Ordering::Release);
            if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                close_streams(
                    &streams,
                    &addrs_new_,
                    &slot_connection_keys_thread,
                    &db_thread,
                    &messages_,
                    &mempools_,
                    &status_emitter_thread,
                );
            })) {
                let msg = format!(
                    "sender thread close_streams panicked: {}",
                    crate::status::panic_payload_message(payload.as_ref())
                );
                print_error!(&msg);
            }
        });
        Self{
            addrs_for,
            slot_addrs: Vec::new(),
            slot_listener_names: Vec::new(),
            route_topics: Vec::new(),
            saved_routes: HashSet::new(),
            addrs_new,
            messages,
            mempools,
            last_mess_number: Vec::new(),
            connection_key: Vec::new(),
            slot_connection_keys,
            peer_mempools: Vec::new(),
            topic_keys: HashMap::new(),
            unacked_counts: Vec::new(),
            failed_addrs,
            has_failed_addrs,
            rebound_addrs,
            has_rebound_addrs,
            is_new_addr,
            is_close,
            is_alive,
            delay_write_cvar,
            wdelay_thread: Some(wdelay_thread),
            status_emitter,
        }
    }

    fn apply_rebound_addrs(&mut self) {
        if !self.has_rebound_addrs.load(Ordering::Acquire) {
            return;
        }
        let entries = self
            .rebound_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        if let Ok(g) = self.rebound_addrs.lock() {
            if g.is_empty() {
                self.has_rebound_addrs.store(false, Ordering::Release);
            }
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
            let mut q = self.addrs_new.lock().unwrap_or_else(|e| e.into_inner());
            q.retain(|a| a.ix != ix);
            q.push(Address {
                ix,
                connection_key,
                address: new_addr.to_string(),
                topic: topic.clone(),
                listener_name: peer_name,
                unacked_count: unacked_count.clone(),
            });
        }
        self.is_new_addr.store(true, Ordering::Relaxed);
        wdelay_thread_notify(&self.delay_write_cvar);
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
            && self.ensure_send_route(db, new_addr, listener_topic)
        {
            wdelay_thread_notify(&self.delay_write_cvar);
        }
    }

    pub fn drain_failed_addrs(&mut self) -> HashSet<String> {
        self.apply_rebound_addrs();
        if !self.has_failed_addrs.load(Ordering::Relaxed) {
            return HashSet::new();
        }
        let taken = self
            .failed_addrs
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        // Only clear the flag if nothing new arrived during the take.
        if let Ok(g) = self.failed_addrs.lock() {
            if g.is_empty() {
                self.has_failed_addrs.store(false, Ordering::Relaxed);
            }
        }
        taken
    }

    /// Total in-memory messages waiting to send (all peer slots). Not store/offline depth.
    #[cfg(test)]
    pub(crate) fn send_queue_depth(&self) -> u64 {
        let Ok(mess) = self.messages.lock() else {
            return 0;
        };
        mess.iter()
            .map(|slot| slot.as_ref().map(|v| v.len() as u64).unwrap_or(0))
            .sum()
    }

    /// Per-peer in-memory send queue depth for known routes (`addrs_for`).
    #[cfg(test)]
    pub(crate) fn send_queue_depth_by_peer(&self) -> Vec<(String, u64)> {
        let Ok(mess) = self.messages.lock() else {
            return Vec::new();
        };
        let mut rows = Vec::with_capacity(self.addrs_for.len());
        for (addr, &ix) in &self.addrs_for {
            let n = mess
                .get(ix)
                .and_then(|s| s.as_ref())
                .map(|v| v.len() as u64)
                .unwrap_or(0);
            rows.push((addr.clone(), n));
        }
        rows
    }

    /// True when enqueue needs the shared store (unknown addr and/or topic_key).
    pub fn needs_store_for_send(&self, addr_to: &str, listener_topic: &str) -> bool {
        !self.addrs_for.contains_key(addr_to) || !self.topic_keys.contains_key(listener_topic)
    }

    /// Warm `addrs_for` / `topic_keys` (and kick connect for new addr). Hold store only here —
    /// not across `Message::new` / compress.
    pub fn ensure_send_route(
        &mut self,
        db: &mut dyn Store,
        addr_to: &str,
        listener_topic: &str,
    ) -> bool {
        self.apply_rebound_addrs();
        if let Some(&ix) = self.addrs_for.get(addr_to) {
            // Known peer reached under another topic (e.g. internal events came first):
            // persist this topic too, otherwise the offline fallback cannot find it.
            if !self.saved_routes.contains(&(addr_to.to_string(), listener_topic.to_string())) {
                match db.get_listener_unique_name(listener_topic, addr_to) {
                    Ok(name) => match db.save_listener_for_sender(addr_to, listener_topic, &name) {
                        Ok(()) => self.note_route(ix, addr_to, listener_topic),
                        Err(err) => print_error!(&format!("db.save_listener_for_sender {}", err)),
                    },
                    Err(_) => print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to)),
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
                    return false;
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
                        return false;
                    }
                };
                self.addrs_for.insert(addr_to.to_string(), ix);
                self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).push(Address {
                    ix,
                    connection_key,
                    address: addr_to.to_string(),
                    topic,
                    listener_name,
                    unacked_count: self.unacked_counts[ix].clone(),
                });
                self.is_new_addr.store(true, Ordering::Relaxed);
            }
        }
        if !self.topic_keys.contains_key(listener_topic) {
            match db.get_topic_key(listener_topic) {
                Ok(key) => {
                    self.topic_keys.insert(listener_topic.to_owned(), key);
                }
                Err(err) => {
                    print_error!(format!(
                        "couldn't db.get_topic_key {}, err {}",
                        listener_topic, err
                    ));
                    return false;
                }
            }
        }
        true
    }

    pub fn is_alive(&self) -> bool {
        self.is_alive.load(Ordering::Acquire)
    }

    pub fn alive_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.is_alive)
    }

    pub fn worker_thread_ids(&self) -> Vec<std::thread::ThreadId> {
        let mut ids = Vec::with_capacity(1);
        if let Some(ref h) = self.wdelay_thread {
            ids.push(h.thread().id());
        }
        ids
    }

    /// Enqueue message. Caller must have warm route (`ensure_send_route` or prior sends).
    pub fn send_to(
        &mut self,
        addr_to: &str,
        listener_topic: &str,
        data: &[u8],
        at_least_once_delivery: bool,
    ) -> EnqueueResult {
        self.apply_rebound_addrs();
        if !self.is_alive.load(Ordering::Acquire) {
            print_error!("send_to: sender thread is not alive");
            return EnqueueResult::Fail;
        }
        let Some(&ix) = self.addrs_for.get(addr_to) else {
            print_error!(&format!("send_to: address not prepared: {}", addr_to));
            return EnqueueResult::Fail;
        };
        let connection_key = match self.connection_key.get(ix) {
            Some(v) => *v,
            None => {
                print_error!(&format!(
                    "send_to: connection_key index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(&listener_topic_key) = self.topic_keys.get(listener_topic) else {
            print_error!(&format!(
                "send_to: topic_key not prepared: {}",
                listener_topic
            ));
            return EnqueueResult::Fail;
        };
        let number_mess = match self.last_mess_number.get(ix) {
            Some(slot) => {
                // u64 wrap is effectively unreachable; checked fail would permanently
                // wedge this connection_key with no recovery short of peer restart.
                slot.wrapping_add(1)
            }
            None => {
                print_error!(&format!(
                    "send_to: last_mess_number index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };

        let cap = settings::max_send_queue();
        let mempool = match self.peer_mempools.get(ix) {
            Some(mp) => mp.clone(),
            None => {
                print_error!(&format!(
                    "send_to: mempool index out of bounds: ix={}, addr={}",
                    ix, addr_to
                ));
                return EnqueueResult::Fail;
            }
        };
        let Some(mess) = Message::new(
            mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            data,
            at_least_once_delivery,
        ) else {
            return EnqueueResult::Fail;
        };
        if mess.wire_body_len() > settings::max_message_size() {
            print_error!(&format!(
                "send_to: encoded message body {} exceeds max_message_size {}",
                mess.wire_body_len(),
                settings::max_message_size()
            ));
            drop(mess);
            return EnqueueResult::TooLarge;
        }
        match self.send_mess_notify(mess, ix, cap) {
            EnqueueResult::Ok => {
                // Commit sequence only after enqueue succeeded.
                self.last_mess_number[ix] = number_mess;
                EnqueueResult::Ok
            }
            other => other,
        }
    }
    
    fn send_mess_notify(&mut self, mess: Message, ix: usize, cap: usize) -> EnqueueResult {
        let (lock, cvar) = &*self.delay_write_cvar;
        let mut _started = lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut mess_lock = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = mess_lock.get_mut(ix) {
            let unacked = self
                .unacked_counts
                .get(ix)
                .map(|c| c.load(Ordering::Acquire))
                .unwrap_or(0);
            let depth = slot.as_ref().map(|v| v.len()).unwrap_or(0) + unacked;
            if cap > 0 && depth >= cap {
                drop(mess);
                return EnqueueResult::Busy;
            }
            if let Some(mbuff) = slot.as_mut() {
                mbuff.push(mess);
            } else {
                *slot = Some(vec![mess]);
            }
        } else {
            print_error!(&format!(
                "send_mess_notify: messages index out of bounds: {}",
                ix
            ));
            drop(mess); // Drop → free_inner
            return EnqueueResult::Fail;
        }
        drop(mess_lock);
        // Skip notify when the writer is already awake/running: 10k notify_one calls
        // per batch stall send_to on this lock. write_stream still notifies on completion
        // so messages queued while is_active are not stranded.
        if !*_started {
            *_started = true;
            cvar.notify_one();
        }
        EnqueueResult::Ok
    }
     
    fn append_new_state(&mut self, db: &mut dyn Store, addr_to: &str, listener_topic: &str)->bool{
        let listener_name = match db.get_listener_unique_name(listener_topic, addr_to) {
            Ok(name) => name,
            Err(_) => {
                print_error!(format!("couldn't db.get_listener_unique_name {}", addr_to));
                return false;
            }
        };
        let connection_key = match db.get_connection_key_for_sender(&listener_name) {
            Ok(ck) => ck,
            Err(err) => {
                print_error!(&format!("get_connection_key_for_sender from db: {}", err));
                return false;
            }
        };
        let mut last_mess_num = match db.get_last_mess_number_for_sender(connection_key) {
            Ok(n) => n,
            Err(err) => {
                print_error!(&format!(
                    "get_last_mess_number_for_sender from db (connection_key {}): {}",
                    connection_key, err
                ));
                return false;
            }
        };

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        match db.load_last_message_for_sender(&mempool, connection_key) {
            Ok(Some(mess)) => {
                if mess.number_mess > last_mess_num {
                    last_mess_num = mess.number_mess;
                }
                mess.free(&mempool);
            }
            Ok(None) => {}
            Err(err) => {
                print_error!(&format!("db.load_last_message_for_sender: {}", err));
                let ck_s = connection_key.to_string();
                let err_s = err.to_string();
                self.status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    listener_topic,
                    addr_to,
                    StatusMsg::LoadLastMessageForSender,
                    &[&ck_s, &err_s],
                );
            }
        }
        let is_saved = match db.save_listener_for_sender(addr_to, listener_topic, &listener_name) {
            Ok(()) => true,
            Err(err) => {
                print_error!(&format!("db.save_listener_for_sender {}", err));
                false
            }
        };
        if let Err(err) = db.set_sender_topic_by_connection_key_from_sender(connection_key) {
            print_error!(&format!("db.set_sender_topic_by_connection_key_from_sender {}", err));
            // A listener closes a handshake whose connection_key has no row in the store, so
            // connecting now would only be refused. The peer is not added: the next send (or
            // the next start, via `load_prev_connects`) runs this registration again.
            let ck_s = connection_key.to_string();
            let err_s = err.to_string();
            self.status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                listener_topic,
                addr_to,
                StatusMsg::SetSenderTopicByConnectionKey,
                &[&ck_s, &err_s],
            );
            return false;
        }

        // Commit related index vectors together so a mid-function Err cannot leave them desynced.
        self.connection_key.push(connection_key);
        self.last_mess_number.push(last_mess_num);
        self.slot_addrs.push(addr_to.to_string());
        self.slot_listener_names.push(listener_name);
        self.peer_mempools.push(mempool.clone());
        self.unacked_counts.push(Arc::new(std::sync::atomic::AtomicUsize::new(0)));
        self.mempools.lock().unwrap_or_else(|e| e.into_inner()).push(mempool);
        {
            let mut messages = self.messages.lock().unwrap_or_else(|e| e.into_inner());
            messages.push(Some(Vec::new()));
            self.slot_connection_keys
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(connection_key);
        }
        self.route_topics.push(route_topic(listener_topic));
        if is_saved {
            self.saved_routes.insert((addr_to.to_string(), listener_topic.to_string()));
        }
        true
    }

    /// Record a persisted (addr, topic) route of slot `ix`; a user topic replaces the internal
    /// one in status labels.
    fn note_route(&mut self, ix: usize, addr: &str, listener_topic: &str) {
        self.saved_routes.insert((addr.to_string(), listener_topic.to_string()));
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
        self.saved_routes.retain(|(_, topic)| topic != listener_topic);
    }

    pub fn load_prev_connects(&mut self, db: &mut dyn Store){
        match db.get_listeners_of_sender() {
            Ok(addr_topic) => {
                // One row per (addr, topic): the peer gets one slot, other topics are routes.
                for t in addr_topic{
                    if let Some(&ix) = self.addrs_for.get(&t.0) {
                        self.note_route(ix, &t.0, &t.1);
                    } else if self.append_new_state(db, &t.0, &t.1){
                        let ix = self.connection_key.len() - 1;
                        let connection_key = self.connection_key[ix];
                        self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).push(Address{ix,
                                                                    connection_key,
                                                                    address: t.0.clone(),
                                                                    topic: self.route_topics[ix].clone(),
                                                                    listener_name: self.slot_listener_names[ix].clone(),
                                                                    unacked_count: self.unacked_counts[ix].clone()});
                        self.addrs_for.insert(t.0, ix);
                    }
                }
            },
            Err(err)=>{
                print_error!(&format!("db.get_listeners_of_sender {}", err));
            }
        }       
        if !self.addrs_new.lock().unwrap_or_else(|e| e.into_inner()).is_empty(){
            self.is_new_addr.store(true, Ordering::Relaxed);            
        }   
    }    
}

fn wdelay_thread_notify(delay_write_cvar: &Arc<(Mutex<bool>, Condvar)>) {
    let (lock, cvar) = &**delay_write_cvar;
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
    cvar.notify_one();
}

fn send_mess_to_listener(streams: &WriteStreamList, 
                         messages: &Arc<Mutex<MessList>>,
                         mempools: &Arc<Mutex<MempoolList>>,
                         delay_write_cvar: &Arc<(Mutex<bool>, Condvar)>,
                         status_emitter: &StatusEmitter){
    // Snapshot writable indices under the messages lock, then spawn writes without
    // holding it (enqueue / other peers must not stall on this).
    let to_write: Vec<usize> = {
        let mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for (ix, mess) in mess_lock.iter().enumerate() {
            if let Some(stream) = streams.get(ix) {
                if let Some(mess) = mess.as_ref() {
                    if let Some(last) = mess.last() {
                        if let Ok(stream) = stream.lock() {
                            if !stream.is_active
                                && !stream.has_close_request
                                && last.number_mess > stream.last_send_mess_number
                            {
                                out.push(ix);
                            }
                        }
                    }
                }
            }
        }
        out
    };
    for ix in to_write {
        if let Some(stream) = streams.get(ix) {
            write_stream(stream, messages, mempools, delay_write_cvar.clone(), status_emitter.clone());
        }
    }
}

fn check_writable_messages(streams: &WriteStreamList, messages: &Arc<Mutex<MessList>>)->bool{
    let mut has_mess = false;
    for (ix, mess) in messages.lock().unwrap_or_else(|e| e.into_inner()).iter().enumerate(){
        if let Some(stream) = streams.get(ix){            
            if let Some(mess) = mess.as_ref(){
                let Some(last) = mess.last() else {
                    continue;
                };
                if let Ok(stream) = stream.lock(){
                    has_mess = !stream.is_active
                        && !stream.has_close_request
                        && last.number_mess > stream.last_send_mess_number;
                    if has_mess{
                        break;
                    }
                }
            }
        }
    }
    has_mess
}

fn check_available_stream(is_new_addr: &Arc<AtomicBool>, ctime: u64, prev_time: &mut u64)->bool{
    if is_new_addr.load(Ordering::Relaxed)
        || (ctime - *prev_time) > settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS
    {
        is_new_addr.store(false, Ordering::Relaxed);
        *prev_time = ctime;
        true
    }else{
        false
    }
}

fn timeout_update_last_mess_number(ctime: u64, prev_time: &mut u64)->bool{
    if ctime - *prev_time > settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS{
        *prev_time = ctime;
        true
    }else{
        false
    }
}

fn update_last_mess_number(streams: &mut WriteStreamList,
                           db: &Arc<Mutex<dyn Store>>,
                           messages: &Arc<Mutex<MessList>>,
                           mempools: &Arc<Mutex<MempoolList>>,
                           status_emitter: &StatusEmitter){
    let mut connection_keys: Vec<(usize, i32)> = Vec::new();
    for (ix, stream_lock) in streams.iter().enumerate() {
        if let Ok(stream) = stream_lock.lock() {
            connection_keys.push((ix, stream.connection_key));
        }
    }
    let last_numbers: Vec<(usize, Result<u64, String>)> = {
        let mut db = db.lock().unwrap_or_else(|e| e.into_inner());
        connection_keys
            .iter()
            .map(|(ix, ck)| {
                (
                    *ix,
                    db.get_last_mess_number_for_sender(*ck)
                        .map_err(|err| err.to_string()),
                )
            })
            .collect()
    };
    for (ix, result) in last_numbers {
        match result{
            Ok(last_mess_number)=>{
                let mut mess_for_free = Vec::new();
                if let Some(stream_lock) = streams.get_mut(ix) {
                    if let Ok(mut s) = stream_lock.lock() {
                        mess_for_free = s.apply_ack(last_mess_number);
                    }
                } else {
                    print_error!(&format!("update_last_mess_number: stream index out of bounds {}", ix));
                    continue;
                }

                {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(ix) {
                        if let Some(mess) = slot.take() {
                            let mut mess_for_send = Vec::new();
                            for m in mess {
                                if last_mess_number < m.number_mess {
                                    mess_for_send.push(m);
                                } else {
                                    mess_for_free.push(m);
                                }
                            }
                            if !mess_for_send.is_empty() {
                                *slot = Some(mess_for_send);
                            }
                        }
                    }
                }
                if !mess_for_free.is_empty(){
                    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
                        Some(mp) => mp.clone(),
                        None => {
                            print_error!(&format!("update_last_mess_number: mempool index out of bounds {}", ix));
                            continue;
                        }
                    };
                    for m in mess_for_free {
                        m.free(&mempool);
                    }                    
                }
            },
            Err(err)=>{
                print_error!(&format!("get_last_mess_number_for_sender from db, {}", err));
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::GetLastMessNumber,
                    &[&err],
                );
            }
        }
    }
}

fn connect_with_timeout(addr: &str, timeout: Duration) -> std::io::Result<TcpStream> {
    use std::io::{Error, ErrorKind};
    use std::net::ToSocketAddrs;
    use std::time::Instant;

    if timeout.is_zero() {
        return Err(Error::new(ErrorKind::TimedOut, "connect timeout"));
    }
    let deadline = Instant::now() + timeout;
    let mut last_err: Option<Error> = None;
    for sock_addr in addr.to_socket_addrs()? {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::TimedOut, "connect timeout")));
        }
        match TcpStream::connect_timeout(&sock_addr, remaining) {
            Ok(stream) => return Ok(stream),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| Error::new(ErrorKind::InvalidInput, "could not resolve address")))
}

fn append_streams(streams: &mut WriteStreamList, 
                  addrs: &mut Arc<Mutex<Vec<Address>>>,
                  db: &Arc<Mutex<dyn Store>>,
                  messages: &Arc<Mutex<MessList>>,
                  mempools: &Arc<Mutex<MempoolList>>,
                  failed_addrs: &Arc<Mutex<HashSet<String>>>,
                  has_failed_addrs: &Arc<AtomicBool>,
                  rebound_addrs: &Arc<Mutex<Vec<(usize, String, String)>>>,
                  has_rebound_addrs: &Arc<AtomicBool>,
                  is_new_addr: &Arc<AtomicBool>,
                  status_emitter: &StatusEmitter){
    // Take the queue so we don't hold `addrs` across connect/db (ensure_send_route also pushes here).
    let pending: Vec<Address> = std::mem::take(&mut *addrs.lock().unwrap_or_else(|e| e.into_inner()));
    let mut addrs_lost: Vec<Address> = Vec::new();
    let connect_timeout = Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
    for mut addr in pending {
        match connect_with_timeout(&addr.address, connect_timeout){
            Ok(stream)=>{
                // Use blocking sockets for the sender side.
                // Our bytestream writer expects blocking semantics (no WouldBlock on write/flush).
                let _ = stream.set_nonblocking(false);
                // Avoid Nagle + delayed-ACK ~40ms stalls on small end-of-batch writes.
                let _ = stream.set_nodelay(true);
                let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(addr.ix) {
                    Some(mp) => mp.clone(),
                    None => {
                        print_error!(&format!("append_streams: mempool index out of bounds {}", addr.ix));
                        addrs_lost.push(addr);
                        continue;
                    }
                };
                // If an older live WriteStream exists for this slot (e.g. listener restarted on a
                // new port before the old socket observed EOF), shut it down and preserve its
                // unacked messages so nothing is lost on rebind.
                let mut prev_unacked: Vec<Message> = Vec::new();
                if let Some(old_arc) = streams.get(addr.ix) {
                    let mut old = old_arc.lock().unwrap_or_else(|e| e.into_inner());
                    if !old.is_closed {
                        if let Some(tcp) = old.stream.as_ref() {
                            let _ = tcp.shutdown(std::net::Shutdown::Both);
                        }
                        old.stream = Arc::new(None);
                        prev_unacked = old.unacked.drain(..).collect();
                        old.sync_unacked_count();
                        old.has_close_request = true;
                        old.is_closed = true;
                    }
                }
                match db.lock().unwrap_or_else(|e| e.into_inner()).load_messages_for_sender(&mempool, addr.connection_key){
                    Ok(mut mess_from_db) => {
                        let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(slot) = mess_lock.get_mut(addr.ix) {
                            mess_from_db.append(&mut prev_unacked);
                            if let Some(mut mess_for_send) = slot.take() {
                                mess_from_db.append(&mut mess_for_send);
                            }
                            *slot = Some(mess_from_db);
                        } else {
                            for m in prev_unacked {
                                m.free(&mempool);
                            }
                            print_error!(&format!("append_streams: messages index out of bounds {}", addr.ix));
                        }
                    },
                    Err(err)=>{
                        if !prev_unacked.is_empty() {
                            let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                            if let Some(slot) = mess_lock.get_mut(addr.ix) {
                                if let Some(mut mess_for_send) = slot.take() {
                                    prev_unacked.append(&mut mess_for_send);
                                }
                                *slot = Some(prev_unacked);
                            } else {
                                for m in prev_unacked {
                                    m.free(&mempool);
                                }
                            }
                        }
                        print_error!(&format!("db.load_messages_for_sender, {} {}", addr.address, err));
                        if status_emitter.is_enabled() {
                            let err_s = err.to_string();
                            status_emitter.emit_msg(
                                LNR_SENDER_STORE_ERROR,
                                &route_label(&addr.topic),
                                "",
                                StatusMsg::LoadMessagesForSender,
                                &[&addr.address, &err_s],
                            );
                        }
                    }
                }
                let mut last_ack_mess_number: u64 = 0;
                if let Ok(num) = db.lock().unwrap_or_else(|e| e.into_inner()).get_last_mess_number_for_sender(addr.connection_key){
                    last_ack_mess_number = num;
                }else{
                    print_error!(format!("couldn't db.get_last_mess_number_for_sender {}", addr.address));
                }
                // Drop already-ACKed messages loaded from the store so reconnect cannot
                // re-inflate the mempool with persisted at-least-once payloads.
                if last_ack_mess_number > 0 {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(addr.ix) {
                        if let Some(mut queued) = slot.take() {
                            let mut keep = Vec::new();
                            for m in queued.drain(..) {
                                if last_ack_mess_number < m.number_mess {
                                    keep.push(m);
                                } else {
                                    m.free(&mempool);
                                }
                            }
                            if !keep.is_empty() {
                                *slot = Some(keep);
                            }
                        }
                    }
                }
                let wstream = WriteStream{ix: addr.ix,
                                                       connection_key: addr.connection_key,  
                                                       address: addr.address.clone(),
                                                       topic: addr.topic.clone(),
                                                       listener_name: addr.listener_name.clone(),
                                                       stream: Arc::new(Some(stream)), 
                                                       last_send_mess_number: last_ack_mess_number,
                                                       last_mess_number: last_ack_mess_number,
                                                       is_active: false, has_close_request: false, is_closed: false,
                                                       unacked: VecDeque::new(),
                                                       unacked_count: addr.unacked_count.clone()};
                while addr.ix >= streams.len() {
                    streams.push(Arc::new(Mutex::new(WriteStream::new())));
                }
                streams[addr.ix] = Arc::new(Mutex::new(wstream));                
            },
            Err(_err)=>{
                // Fallback if `client_connected` was missed: check if the peer registered a new
                // address in the store catalog under the same listener_name.
                let mut rebound_to: Option<String> = None;
                if !addr.listener_name.is_empty() {
                    let topic = route_label(&addr.topic);
                    let mut db_guard = db.lock().unwrap_or_else(|e| e.into_inner());
                    if let Ok(dir) = db_guard.get_topic_directory(&topic) {
                        if let Some((new_addr, _)) = dir
                            .into_iter()
                            .find(|(a, name)| name == &addr.listener_name && a != &addr.address)
                        {
                            let _ = db_guard.remove_sender_listener(&topic, &addr.listener_name, &addr.address);
                            let _ = db_guard.save_listener_for_sender(&new_addr, &topic, &addr.listener_name);
                            rebound_to = Some(new_addr);
                        }
                    }
                }
                if let Some(new_addr) = rebound_to {
                    let old_addr = std::mem::replace(&mut addr.address, new_addr.clone());
                    rebound_addrs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push((addr.ix, old_addr, new_addr));
                    has_rebound_addrs.store(true, Ordering::Release);
                    is_new_addr.store(true, Ordering::Relaxed);
                    addrs_lost.push(addr);
                    continue;
                }
                if let Ok(mut failed) = failed_addrs.lock() {
                    failed.insert(addr.address.clone());
                }
                has_failed_addrs.store(true, Ordering::Relaxed);
                print_debug!(&format!("tcp connect, {} {}", _err, addr.address));
                if status_emitter.is_enabled() {
                    let err_s = _err.to_string();
                    status_emitter.emit_msg(
                        LNR_SENDER_ROUTE_LOST,
                        &route_label(&addr.topic),
                        "",
                        StatusMsg::TcpConnectFailed,
                        &[&err_s, &addr.address],
                    );
                }
                {
                    let mut mess_lock = messages.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(slot) = mess_lock.get_mut(addr.ix) {
                        if let Some(mess) = slot.take() {
                            // Release messages before db — append_new_state/emit hold db then messages.
                            drop(mess_lock);
                            save_mess_to_db(mess, db, addr.ix, addr.connection_key, mempools, status_emitter);
                        }
                    } else {
                        print_error!(&format!("append_streams: messages index out of bounds on connect fail {}", addr.ix));
                    }
                }
                addrs_lost.push(addr);
            }
        }
    }
    // Re-queue failures; keep any addresses pushed by ensure_send_route / rebind_slot while we were connecting.
    if !addrs_lost.is_empty() {
        let mut q = addrs.lock().unwrap_or_else(|e| e.into_inner());
        for lost in addrs_lost {
            if !q.iter().any(|a| a.ix == lost.ix) {
                q.push(lost);
            }
        }
    }
}

struct WriteBatchGuard {
    ix: usize,
    messages: Arc<Mutex<MessList>>,
    mempool: Arc<Mutex<Mempool>>,
    to_requeue: Vec<Message>,
    buff: VecDeque<Message>,
    in_flight: std::vec::IntoIter<Message>,
}

impl Drop for WriteBatchGuard {
    fn drop(&mut self) {
        let mut recovered = std::mem::take(&mut self.to_requeue);
        recovered.extend(self.buff.drain(..));
        recovered.extend(self.in_flight.by_ref());
        if recovered.is_empty() {
            return;
        }
        let mut ml = self.messages.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = ml.get_mut(self.ix) {
            if let Some(mut queued) = slot.take() {
                recovered.append(&mut queued);
            }
            *slot = Some(recovered);
        } else {
            print_error!(&format!("write_stream: messages index out of bounds {}", self.ix));
            for m in recovered {
                m.free(&self.mempool);
            }
        }
    }
}

fn write_stream(stream: &Arc<Mutex<WriteStream>>,
                messages: &Arc<Mutex<MessList>>,
                mempools: &Arc<Mutex<MempoolList>>,
                delay_write_cvar: Arc<(Mutex<bool>, Condvar)>,
                status_emitter: StatusEmitter){
    if let Ok(mut stream) = stream.lock(){
        if test_write_stream_paused(&stream.address) {
            return;
        }
        if !stream.is_active && !stream.has_close_request{
            stream.is_active = true;
        }else{
            return;
        }
    }else{
        return;
    }
    let stream = stream.clone();
    let messages = messages.clone();
    let mempools = mempools.clone();
    
    rayon::spawn(move || {
        let stream_on_panic = stream.clone();
        let cvar_on_panic = delay_write_cvar.clone();
        let status_on_panic = status_emitter.clone();
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let mut is_shutdown = false;
            let (ix, mut last_send_mess_number, arc_stream) = match stream.lock() {
                Ok(s) => (s.ix, s.last_send_mess_number, s.stream.clone()),
                Err(_) => {
                    wdelay_thread_notify(&delay_write_cvar);
                    return;
                }
            };
            if let Some(tcp_stream) = arc_stream.as_ref(){
                let mut writer = BufWriter::with_capacity(settings::WRITE_BUFFER_CAPASITY, tcp_stream); 
                let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
                    Some(mp) => mp.clone(),
                    None => {
                        print_error!(&format!("write_stream: mempool index out of bounds {}", ix));
                        if let Ok(mut s) = stream.lock() {
                            s.is_active = false;
                            s.has_close_request = true;
                        }
                        // Wake loop: stream is free again for retries / close handling.
                        wdelay_thread_notify(&delay_write_cvar);
                        return;
                    }
                };
                // Holds every message drained from the slot so an unwind returns them in order.
                let mut guard = WriteBatchGuard {
                    ix,
                    messages: messages.clone(),
                    mempool: mempool.clone(),
                    to_requeue: Vec::new(),
                    buff: VecDeque::new(),
                    in_flight: Vec::new().into_iter(),
                };
                loop{
                    let mess_for_send = {
                        let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                        if test_take_panic_write_messages() {
                            panic!("injected write_messages panic");
                        }
                        ml.get_mut(ix).and_then(|s| s.take())
                    };
                    let Some(batch) = mess_for_send else {
                        break;
                    };
                    if is_shutdown {
                        guard.buff.extend(batch);
                        break;
                    }
                    guard.in_flight = batch.into_iter();
                    for mess in guard.in_flight.by_ref() {
                        let num_mess = mess.number_mess;
                        guard.buff.push_back(mess);
                        if !is_shutdown && last_send_mess_number < num_mess{
                            last_send_mess_number = num_mess;
                            if test_take_panic_write_task() {
                                panic!("injected write_task panic");
                            }
                            if !guard.buff.back().unwrap().to_stream(&mempool, &mut writer){
                                is_shutdown = true;
                                let (topic, address) = write_stream_route_labels(&stream);
                                status_emitter.emit_msg(
                                    LNR_SENDER_SEND_ERROR,
                                    &topic,
                                    "",
                                    StatusMsg::WriteFailed,
                                    &[&address],
                                );
                            }
                        }
                    }                
                }
                while let Err(err) = writer.flush() {
                    print_error!(&format!("writer.flush, {}, {}", err, err.kind()));
                    if err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    if status_emitter.is_enabled() {
                        let err_s = err.to_string();
                        let kind_s = err.kind().to_string();
                        let (topic, address) = write_stream_route_labels(&stream);
                        status_emitter.emit_msg(
                            LNR_SENDER_SEND_ERROR,
                            &topic,
                            "",
                            StatusMsg::FlushFailed,
                            &[&address, &err_s, &kind_s],
                        );
                    }
                    is_shutdown = true;
                    break;
                }
                let mut mess_for_free: Vec<Message> = Vec::new();
                if let Ok(mut stream) = stream.lock(){
                    if test_take_panic_write_lock() {
                        panic!("injected write_lock panic");
                    }
                    let last_mess_number = stream.last_mess_number;
                    if is_shutdown && !stream.unacked.is_empty() {
                        guard.to_requeue.extend(stream.unacked.drain(..));
                    }
                    while let Some(mess) = guard.buff.pop_front() {
                        let num_mess = mess.number_mess;
                        if last_mess_number >= num_mess {
                            mess_for_free.push(mess);
                        }else if is_shutdown {
                            // Back to the send slot: check_streams_close persists at-least-once ones.
                            guard.to_requeue.push(mess);
                        }else if mess.at_least_once_delivery() {
                            stream.unacked.push_back(mess);
                        }else{
                            mess_for_free.push(mess);
                        }
                    }
                    stream.sync_unacked_count();
                }else{
                    // Poisoned: ACK state unknown — keep what may still need delivery in the slot.
                    while let Some(mess) = guard.buff.pop_front() {
                        if is_shutdown || mess.at_least_once_delivery() {
                            guard.to_requeue.push(mess);
                        } else {
                            mess_for_free.push(mess);
                        }
                    }
                }
                if !mess_for_free.is_empty(){
                    for mess in mess_for_free{
                        mess.free(&mempool);
                    }
                }
                drop(guard);
            }
            if let Ok(mut stream) = stream.lock(){
                stream.last_send_mess_number = last_send_mess_number;
                stream.is_active = false;
                if is_shutdown{ 
                    stream.has_close_request = true;
                }
            }
            // Messages may have been enqueued while is_active==true (check_writable_messages
            // then returns false). Wake the sender loop immediately instead of waiting
            // for SENDER_THREAD_WAIT_TIMEOUT_MS.
            wdelay_thread_notify(&delay_write_cvar);
        })) {
            let msg = format!(
                "sender write task panicked: {}",
                crate::status::panic_payload_message(payload.as_ref())
            );
            print_error!(&msg);
            let topic = {
                let mut s = stream_on_panic.lock().unwrap_or_else(|e| e.into_inner());
                s.is_active = false;
                s.has_close_request = true;
                route_label(&s.topic)
            };
            status_on_panic.emit(LNR_SENDER_SEND_ERROR, &topic, "", &msg);
            wdelay_thread_notify(&cvar_on_panic);
        }
    });
}

fn write_stream_route_labels(stream: &Arc<Mutex<WriteStream>>) -> (String, String) {
    let s = stream.lock().unwrap_or_else(|e| e.into_inner());
    (route_label(&s.topic), s.address.clone())
}

fn check_streams_close(streams: &mut WriteStreamList,
                       addrs_new: &Arc<Mutex<Vec<Address>>>,
                       db: &Arc<Mutex<dyn Store>>,
                       messages: &Arc<Mutex<MessList>>,
                       mempools: &Arc<Mutex<MempoolList>>,
                       status_emitter: &StatusEmitter){
    for stream in streams.iter(){
        let mut stream = stream.lock().unwrap_or_else(|e| e.into_inner());
        if stream.has_close_request && !stream.is_closed && !stream.is_active {
            if let Some(tcp) = stream.stream.as_ref(){
                let _ = tcp.shutdown(std::net::Shutdown::Both);
            }
            stream.stream = Arc::new(None);
            let ix = stream.ix;
            let connection_key = stream.connection_key;
            let address = stream.address.clone();
            let topic = stream.topic.clone();
            // Unacked numbers precede everything still queued in the slot.
            let mut mess: Vec<Message> = stream.unacked.drain(..).collect();
            stream.sync_unacked_count();
            {
                let mut ml = messages.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = ml.get_mut(ix) {
                    if let Some(mut queued) = slot.take() {
                        mess.append(&mut queued);
                    }
                } else {
                    print_error!(&format!("check_streams_close: messages index out of bounds {}", ix));
                }
            }
            if !mess.is_empty() {
                save_mess_to_db(mess, db, ix, connection_key, mempools, status_emitter);
            }
            status_emitter.emit_msg(
                LNR_SENDER_ROUTE_LOST,
                &route_label(&topic),
                "",
                StatusMsg::StreamClosed,
                &[&address],
            );
            let listener_name = stream.listener_name.clone();
            {
                let mut q = addrs_new.lock().unwrap_or_else(|e| e.into_inner());
                if !q.iter().any(|a| a.ix == ix) {
                    q.push(Address{
                        ix,
                        connection_key,
                        address,
                        topic,
                        listener_name,
                        unacked_count: stream.unacked_count.clone(),
                    });
                }
            }
        
            stream.is_closed = true;
        }
    }  
}

fn save_mess_to_db(mess: Vec<Message>, db: &Arc<Mutex<dyn Store>>,
                   ix: usize, connection_key: i32, mempools: &Arc<Mutex<MempoolList>>,
                   status_emitter: &StatusEmitter){                    
    let mut last_send_mess_number: u64 = 0;
    if let Ok(num) = db.lock().unwrap_or_else(|e| e.into_inner()).get_last_mess_number_for_sender(connection_key){
        last_send_mess_number = num;
    }else{
        print_error!(format!("couldn't db.get_last_mess_number_for_sender, connection_key {}", connection_key));
        if status_emitter.is_enabled() {
            let ck = connection_key.to_string();
            status_emitter.emit_msg(
                LNR_SENDER_STORE_ERROR,
                "",
                "",
                StatusMsg::GetLastMessNumberConnKey,
                &[&ck],
            );
        }
    }
    let mempool = match mempools.lock().unwrap_or_else(|e| e.into_inner()).get(ix) {
        Some(mp) => mp.clone(),
        None => {
            print_error!(&format!("save_mess_to_db: mempool index out of bounds {}", ix));
            return;
        }
    };

    // Important: free messages we are not going to persist. The remaining ones are freed by
    // `save_messages_from_sender` on the store (frees encoded messages internally).
    let mut to_save: Vec<Message> = Vec::new();
    let mut to_free: Vec<Message> = Vec::new();
    for m in mess {
        if m.at_least_once_delivery() && m.number_mess > last_send_mess_number {
            to_save.push(m);
        } else {
            to_free.push(m);
        }
    }

    if !to_save.is_empty() {
        if let Err(err) = db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .save_messages_from_sender(&mempool, connection_key, to_save)
        {
            print_error!(&format!(
                "db.save_messages_from_sender, connection_key {}, err {}",
                connection_key, err
            ));
            if status_emitter.is_enabled() {
                let ck = connection_key.to_string();
                let err_s = err.to_string();
                status_emitter.emit_msg(
                    LNR_SENDER_STORE_ERROR,
                    "",
                    "",
                    StatusMsg::SaveMessagesFromSender,
                    &[&ck, &err_s],
                );
            }
        }
    }

    for m in to_free {
        m.free(&mempool);
    }
}

fn close_streams(streams: &WriteStreamList,
                 addrs_new: &Arc<Mutex<Vec<Address>>>,
                 slot_connection_keys: &Arc<Mutex<Vec<i32>>>,
                 db: &Arc<Mutex<dyn Store>>,
                 messages: &Arc<Mutex<MessList>>,
                 mempools: &Arc<Mutex<MempoolList>>,
                 status_emitter: &StatusEmitter){
    for stream in streams.iter(){
        stream.lock().unwrap_or_else(|e| e.into_inner()).has_close_request = true;
    }
    wait_streams_idle(streams);
    let mut pending: Vec<(usize, i32, Vec<Message>)> = Vec::new();
    {
        let mut messages = messages.lock().unwrap_or_else(|e| e.into_inner());
        for (ix, mess) in messages.iter_mut().enumerate() {
            let mut mess_for_send: Vec<Message> = streams
                .get(ix)
                .map(|s| {
                    let mut st = s.lock().unwrap_or_else(|e| e.into_inner());
                    let drained = st.unacked.drain(..).collect();
                    st.sync_unacked_count();
                    drained
                })
                .unwrap_or_default();
            if let Some(mut queued) = mess.take() {
                mess_for_send.append(&mut queued);
            }
            if mess_for_send.is_empty() {
                continue;
            }
            let connection_key = streams
                .get(ix)
                .map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).connection_key)
                .or_else(|| {
                    addrs_new
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .find(|a| a.ix == ix)
                        .map(|a| a.connection_key)
                })
                .or_else(|| {
                    slot_connection_keys
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(ix)
                        .copied()
                });
            if let Some(connection_key) = connection_key {
                pending.push((ix, connection_key, mess_for_send));
            }
        }
    }
    for (ix, connection_key, mess_for_send) in pending {
        save_mess_to_db(mess_for_send, db, ix, connection_key, mempools, status_emitter);
    }
}

/// Wait for in-flight `write_stream` tasks (`has_close_request` already blocks new ones).
/// A running task holds messages taken from the slot and puts them back (slot / `unacked`)
/// only when it ends; draining before that loses them. A write blocked on a stalled peer
/// (blocking socket, no write timeout) is cut by `shutdown` after `SENDER_CLOSE_WAIT_MS`.
fn wait_streams_idle(streams: &WriteStreamList) {
    let wait = Duration::from_millis(settings::SENDER_CLOSE_WAIT_MS);
    let mut deadline = Instant::now() + wait;
    let mut is_cut = false;
    loop {
        let active: Vec<&Arc<Mutex<WriteStream>>> = streams
            .iter()
            .filter(|s| s.lock().unwrap_or_else(|e| e.into_inner()).is_active)
            .collect();
        if active.is_empty() {
            return;
        }
        if Instant::now() >= deadline {
            if is_cut {
                print_error!(&format!("close_streams: {} write task(s) still active, their messages are lost", active.len()));
                return;
            }
            for stream in active {
                let stream = stream.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(tcp) = stream.stream.as_ref() {
                    let _ = tcp.shutdown(std::net::Shutdown::Both);
                }
            }
            is_cut = true;
            deadline = Instant::now() + wait;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(test)]
static INJECT_WDELAY_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_TASK_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_LOCK_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static INJECT_WRITE_MESSAGES_PANIC: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PAUSED_WRITE_ADDRS: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();

#[cfg(test)]
fn test_take_panic_wdelay() -> bool {
    INJECT_WDELAY_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_wdelay() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_task() -> bool {
    INJECT_WRITE_TASK_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_task() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_lock() -> bool {
    INJECT_WRITE_LOCK_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_lock() -> bool {
    false
}

#[cfg(test)]
fn test_take_panic_write_messages() -> bool {
    INJECT_WRITE_MESSAGES_PANIC.swap(false, Ordering::AcqRel)
}
#[cfg(not(test))]
#[inline]
fn test_take_panic_write_messages() -> bool {
    false
}

#[cfg(test)]
fn test_write_stream_paused(addr: &str) -> bool {
    PAUSED_WRITE_ADDRS
        .get()
        .map(|m| m.lock().unwrap_or_else(|e| e.into_inner()).contains(addr))
        .unwrap_or(false)
}
#[cfg(not(test))]
#[inline]
fn test_write_stream_paused(_addr: &str) -> bool {
    false
}

#[cfg(test)]
pub(crate) struct SenderPanicInjectGuard(&'static AtomicBool);

#[cfg(test)]
impl Drop for SenderPanicInjectGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
pub(crate) fn test_inject_wdelay_panic() -> SenderPanicInjectGuard {
    INJECT_WDELAY_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WDELAY_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_task_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_TASK_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_TASK_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_lock_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_LOCK_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_LOCK_PANIC)
}

#[cfg(test)]
pub(crate) fn test_inject_write_messages_panic() -> SenderPanicInjectGuard {
    INJECT_WRITE_MESSAGES_PANIC.store(true, Ordering::Release);
    SenderPanicInjectGuard(&INJECT_WRITE_MESSAGES_PANIC)
}

#[cfg(test)]
pub(crate) struct PauseWriteStreamGuard(Vec<String>);

#[cfg(test)]
impl Drop for PauseWriteStreamGuard {
    fn drop(&mut self) {
        if let Some(m) = PAUSED_WRITE_ADDRS.get() {
            let mut set = m.lock().unwrap_or_else(|e| e.into_inner());
            for addr in &self.0 {
                set.remove(addr);
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn test_pause_write_stream_addrs(addrs: &[&str]) -> PauseWriteStreamGuard {
    let set = PAUSED_WRITE_ADDRS.get_or_init(|| Mutex::new(HashSet::new()));
    let mut guard = set.lock().unwrap_or_else(|e| e.into_inner());
    let owned: Vec<String> = addrs.iter().map(|s| (*s).to_string()).collect();
    for addr in &owned {
        guard.insert(addr.clone());
    }
    PauseWriteStreamGuard(owned)
}

impl Drop for Sender {
    fn drop(&mut self) {                
        self.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&self.delay_write_cvar);
        if let Some(handle) = self.wdelay_thread.take() {
            // Skip self-join if dropped from within the writer thread itself.
            if handle.thread().id() != thread::current().id() {
                if let Err(err) = handle.join() {
                    print_error!(&format!("wdelay_thread.join, {:?}", err));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    #[test]
    fn write_stream_sends_message_and_clears_queue_for_at_most_once() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 777, 42, 1, b"hello", false).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            ix: 0,
            connection_key: 777,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        assert!(
            wait_until(Duration::from_secs(1), || {
                stream.lock().unwrap().last_send_mess_number >= 1
            }),
            "write_stream didn't update last_send_mess_number in time"
        );

        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received = Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
            .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);
        assert_eq!(received.listener_topic_key, 42);
        assert_eq!(received.connection_key(&recv_mempool), 777);

        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let len = received.get_data(&recv_mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..len], b"hello");

        // For "at most once" we should not requeue the message after successful send.
        assert!(
            messages.lock().unwrap()[0].is_none(),
            "expected queue to be empty after send"
        );
    }

    #[test]
    fn write_stream_keeps_message_in_queue_for_at_least_once_until_confirmed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 888, 123, 1, b"payload", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            ix: 0,
            connection_key: 888,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            // Not yet confirmed by receiver (db update would set this later).
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        assert!(
            wait_until(Duration::from_secs(1), || {
                stream.lock().unwrap().last_send_mess_number >= 1
            }),
            "write_stream didn't update last_send_mess_number in time"
        );

        // The data is actually sent over the wire.
        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received = Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
            .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);

        // But for at-least-once delivery, the message is held as unacked until confirmed,
        // outside the send slot.
        assert!(messages.lock().unwrap()[0].is_none(), "send slot holds only unsent messages");
        assert_eq!(stream.lock().unwrap().unacked.len(), 1, "expected message held until ACK");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn max_send_queue_counts_unacked_messages() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mut raw_db = crate::store::sqlite::Sqlite::new("tx_unacked", ":memory:").unwrap();
        raw_db.set_source_topic("tx_unacked");
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(raw_db));
        let mut sender = Sender::new(db, "tx_unacked", StatusEmitter::new());

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let unacked_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        sender.messages.lock().unwrap().push(None);
        sender.mempools.lock().unwrap().push(mempool.clone());
        sender.peer_mempools.push(mempool.clone());
        sender.unacked_counts.push(unacked_count.clone());

        let m1 = Message::new(mempool.clone(), 999, 7, 1, b"ack-1", true).unwrap();
        assert_eq!(sender.send_mess_notify(m1, 0, 1), EnqueueResult::Ok);

        let ws = WriteStream {
            ix: 0,
            connection_key: 999,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: unacked_count.clone(),
        };
        let stream = Arc::new(Mutex::new(ws));

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &sender.messages, &sender.mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 1 && !s.is_active
            }),
            "write_stream did not finish in time"
        );
        // Unsent slot is drained, but 1 at-least-once message is still unacked.
        assert!(sender.messages.lock().unwrap()[0].is_none());
        assert_eq!(unacked_count.load(Ordering::Acquire), 1);

        let m2 = Message::new(mempool.clone(), 999, 7, 2, b"blocked", true).unwrap();
        assert_eq!(
            sender.send_mess_notify(m2, 0, 1),
            EnqueueResult::Busy,
            "unacked message must count toward max_send_queue"
        );

        let freed = stream.lock().unwrap().apply_ack(1);
        assert_eq!(freed.len(), 1);
        drop(freed);
        assert_eq!(unacked_count.load(Ordering::Acquire), 0);

        let m3 = Message::new(mempool.clone(), 999, 7, 2, b"accepted", true).unwrap();
        assert_eq!(
            sender.send_mess_notify(m3, 0, 1),
            EnqueueResult::Ok,
            "enqueue must succeed again after ACK drains unacked"
        );
    }

    #[test]
    fn write_stream_clears_at_least_once_after_confirmed_last_mess_number() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_millis(500))).unwrap();

        let (server, _) = listener.accept().unwrap();
        server.set_write_timeout(Some(Duration::from_millis(500))).unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mess = Message::new(mempool.clone(), 999, 7, 1, b"ack-me", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);

        let ws = WriteStream {
            ix: 0,
            connection_key: 999,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let stream = Arc::new(Mutex::new(ws));

        // First attempt sends the message but keeps it queued (at-least-once, not yet confirmed).
        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 1 && !s.is_active
            }),
            "first write_stream didn't finish in time"
        );

        // Drain the sent message from the client side (not strictly necessary for the queue logic,
        // but keeps the TCP socket state clean).
        let recv_mempool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let received =
            Message::from_stream(&recv_mempool, &mut client.try_clone().unwrap(), &mut shutdown)
                .expect("expected one message");
        assert!(!shutdown);
        assert_eq!(received.number_mess, 1);

        // Second message: the write must not rescan the unacked one.
        let mess = Message::new(mempool.clone(), 999, 7, 2, b"ack-me-2", true).unwrap();
        messages.lock().unwrap()[0] = Some(vec![mess]);
        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(1), || {
                let s = stream.lock().unwrap();
                s.last_send_mess_number >= 2 && !s.is_active
            }),
            "second write_stream didn't finish in time"
        );
        assert!(messages.lock().unwrap()[0].is_none());
        let unacked: Vec<u64> = stream.lock().unwrap().unacked.iter().map(|m| m.number_mess).collect();
        assert_eq!(unacked, vec![1, 2]);

        // Simulate confirmation from receiver (store update) covering only the first message.
        let freed = stream.lock().unwrap().apply_ack(1);
        assert_eq!(freed.iter().map(|m| m.number_mess).collect::<Vec<_>>(), vec![1]);
        drop(freed);
        let s = stream.lock().unwrap();
        assert_eq!(s.last_mess_number, 1);
        assert_eq!(s.unacked.iter().map(|m| m.number_mess).collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn write_failure_returns_unacked_to_send_slot_in_order() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.shutdown(std::net::Shutdown::Write).unwrap();
        drop(client);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));

        let mut ws = WriteStream {
            ix: 0,
            connection_key: 5,
            address: addr.to_string(),
            topic: route_topic("test_topic"),
            listener_name: String::new(),
            stream: Arc::new(Some(server)),
            last_send_mess_number: 1,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        ws.unacked.push_back(Message::new(mempool.clone(), 5, 7, 1, b"sent", true).unwrap());
        let stream = Arc::new(Mutex::new(ws));
        messages.lock().unwrap()[0] =
            Some(vec![Message::new(mempool.clone(), 5, 7, 2, b"queued", true).unwrap()]);

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(2), || {
                let s = stream.lock().unwrap();
                !s.is_active && s.has_close_request
            }),
            "write to a shut-down socket should request close"
        );
        assert!(stream.lock().unwrap().unacked.is_empty());
        let slot: Vec<u64> = messages.lock().unwrap()[0]
            .as_ref()
            .map(|v| v.iter().map(|m| m.number_mess).collect())
            .unwrap_or_default();
        assert_eq!(slot, vec![1, 2], "unacked go back ahead of unsent for check_streams_close");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn close_streams_waits_for_blocked_write_and_saves_its_messages() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        // Peer never reads: a big write fills the socket buffers and blocks.
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool.clone()]));
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_close_test", ":memory:").unwrap()));

        let mut ws = WriteStream::new();
        ws.connection_key = 5;
        ws.address = addr.to_string();
        ws.stream = Arc::new(Some(server));
        ws.has_close_request = false;
        ws.is_closed = false;
        let stream = Arc::new(Mutex::new(ws));
        // Below MIN_SIZE_DATA_FOR_COMPRESS_BYTE, so ~20 MB really hit the socket.
        let payload = vec![7u8; settings::MIN_SIZE_DATA_FOR_COMPRESS_BYTE - 1];
        messages.lock().unwrap()[0] = Some(
            (1..=20u64)
                .map(|n| Message::new(mempool.clone(), 5, 7, n, &payload, true).unwrap())
                .collect(),
        );

        let cvar: Arc<(Mutex<bool>, Condvar)> = Arc::new((Mutex::new(false), Condvar::new()));
        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());
        assert!(
            wait_until(Duration::from_secs(2), || messages.lock().unwrap()[0].is_none()),
            "write task should take the message from the slot"
        );
        assert!(stream.lock().unwrap().is_active);

        let streams: WriteStreamList = vec![stream.clone()];
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));
        let slot_keys: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(vec![5]));
        close_streams(&streams, &addrs_new, &slot_keys, &db, &messages, &mempools, &StatusEmitter::new());

        assert!(!stream.lock().unwrap().is_active, "close_streams returns after the task ends");
        let saved = db.lock().unwrap().load_messages_for_sender(&mempool, 5).unwrap();
        let nums: Vec<u64> = saved.iter().map(|m| m.number_mess).collect();
        assert_eq!(nums, (1..=20).collect::<Vec<u64>>(), "messages held by the write task reach the store");
    }

    #[test]
    fn check_writable_messages_does_not_panic_on_empty_message_vec() {
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(Vec::new())]));

        let ws = WriteStream {
            ix: 0,
            connection_key: 0,
            address: "127.0.0.1:0".to_string(),
            topic: route_topic(""),
            listener_name: String::new(),
            stream: Arc::new(None),
            last_send_mess_number: 0,
            last_mess_number: 0,
            is_active: false,
            has_close_request: false,
            is_closed: false,
            unacked: VecDeque::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let streams: WriteStreamList = vec![Arc::new(Mutex::new(ws))];

        assert!(!check_writable_messages(&streams, &messages));
    }

    #[test]
    fn check_writable_messages_skips_closing_stream() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mempool, 1, 1, 1, b"hello", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(vec![msg])]));

        let mut ws = WriteStream::new();
        ws.has_close_request = true;
        let stream = Arc::new(Mutex::new(ws));
        let streams: WriteStreamList = vec![stream.clone()];

        assert!(!check_writable_messages(&streams, &messages));

        stream.lock().unwrap().has_close_request = false;
        assert!(check_writable_messages(&streams, &messages));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn check_streams_close_drops_tcp_stream() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![None]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mempool]));
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_drop_fd_test", ":memory:").unwrap(),
        ));

        let mut ws = WriteStream::new();
        ws.connection_key = 7;
        ws.address = addr.to_string();
        ws.stream = Arc::new(Some(server));
        ws.has_close_request = true;
        ws.is_closed = false;
        ws.is_active = false;
        let stream = Arc::new(Mutex::new(ws));
        let mut streams: WriteStreamList = vec![stream.clone()];
        let addrs_new: Arc<Mutex<Vec<Address>>> = Arc::new(Mutex::new(Vec::new()));

        check_streams_close(&mut streams, &addrs_new, &db, &messages, &mempools, &StatusEmitter::new());

        let s = stream.lock().unwrap();
        assert!(s.is_closed);
        assert!(s.stream.is_none(), "closed WriteStream must release TcpStream FD");
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn update_last_mess_number_preserves_indices_on_poisoned_lock() {
        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_ix_test", ":memory:").unwrap(),
        ));
        assert!(db.lock().unwrap().set_last_mess_number_from_listener(22, 0, 10).unwrap());

        let mp0 = Arc::new(Mutex::new(Mempool::new()));
        let mp1 = Arc::new(Mutex::new(Mempool::new()));
        let m0 = Message::new(mp0.clone(), 11, 1, 5, b"keep", true).unwrap();
        let m1_acked = Message::new(mp1.clone(), 22, 1, 10, b"acked", true).unwrap();
        let m1_pending = Message::new(mp1.clone(), 22, 1, 11, b"pending", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![
            Some(vec![m0]),
            Some(vec![m1_acked, m1_pending]),
        ]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mp0, mp1]));

        let mut ws0 = WriteStream::new();
        ws0.ix = 0;
        ws0.connection_key = 11;
        let s0 = Arc::new(Mutex::new(ws0));
        let s0_poison = s0.clone();
        let _ = thread::spawn(move || {
            let _guard = s0_poison.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(s0.lock().is_err());

        let mut ws1 = WriteStream::new();
        ws1.ix = 1;
        ws1.connection_key = 22;
        let s1 = Arc::new(Mutex::new(ws1));

        let mut streams: WriteStreamList = vec![s0, s1.clone()];
        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());

        assert_eq!(s1.lock().unwrap().last_mess_number, 10);
        let ml = messages.lock().unwrap();
        assert_eq!(ml[0].as_ref().unwrap().len(), 1, "slot 0 must not be touched by slot 1 ack");
        let nums1: Vec<u64> = ml[1].as_ref().unwrap().iter().map(|m| m.number_mess).collect();
        assert_eq!(nums1, vec![11]);
    }

    #[test]
    fn connect_with_timeout_succeeds_and_rejects_zero_or_bad_addr() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let stream = connect_with_timeout(&addr, Duration::from_millis(500)).unwrap();
        drop(stream);

        let err_zero = connect_with_timeout(&addr, Duration::ZERO).unwrap_err();
        assert_eq!(err_zero.kind(), std::io::ErrorKind::TimedOut);

        assert!(connect_with_timeout("not-a-valid-addr", Duration::from_millis(100)).is_err());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_mempools_recovers_in_write_stream_and_ack() {
        use std::io::Read;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client_tcp = TcpStream::connect(addr).unwrap();
        let (mut server_tcp, _) = listener.accept().unwrap();
        server_tcp
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();

        let mp = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(mp.clone(), 77, 1, 1, b"poison_mp_payload", true).unwrap();
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(vec![msg])]));
        let mempools: Arc<Mutex<MempoolList>> = Arc::new(Mutex::new(vec![mp]));

        // Poison `mempools`.
        let mp_p = mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_p.lock().unwrap();
            panic!("poison mempools");
        })
        .join()
        .is_err());
        assert!(mempools.is_poisoned());

        let mut ws = WriteStream::new();
        ws.ix = 0;
        ws.connection_key = 77;
        ws.has_close_request = false;
        ws.is_closed = false;
        ws.stream = Arc::new(Some(client_tcp));
        let stream = Arc::new(Mutex::new(ws));
        let cvar = Arc::new((Mutex::new(false), Condvar::new()));

        write_stream(&stream, &messages, &mempools, cvar, StatusEmitter::new());

        let mut buf = [0u8; 64];
        let n = server_tcp.read(&mut buf).expect("write_stream must send despite poisoned mempools");
        assert!(n > 0);

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while stream.lock().unwrap().is_active && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!stream.lock().unwrap().is_active);
        assert_eq!(stream.lock().unwrap().last_send_mess_number, 1);
        assert_eq!(stream.lock().unwrap().unacked.len(), 1);

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_mp_ack", ":memory:").unwrap(),
        ));
        assert!(db
            .lock()
            .unwrap()
            .set_last_mess_number_from_listener(77, 0, 1)
            .unwrap());

        let mut streams: WriteStreamList = vec![stream.clone()];
        update_last_mess_number(&mut streams, &db, &messages, &mempools, &StatusEmitter::new());
        assert!(
            stream.lock().unwrap().unacked.is_empty(),
            "update_last_mess_number must drain confirmed message despite poisoned mempools"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn poisoned_mempools_and_cvar_recover_in_sender_helpers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(
            crate::store::sqlite::Sqlite::new("sender_poison_helpers", ":memory:").unwrap(),
        ));
        {
            let mut guard = db.lock().unwrap();
            guard.set_source_localhost(&addr);
            guard.regist_topic("rx_poison").unwrap();
        }

        // 1. append_streams with poisoned mempools
        let mempools: Arc<Mutex<MempoolList>> =
            Arc::new(Mutex::new(vec![Arc::new(Mutex::new(Mempool::new()))]));
        let mp_p = mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_p.lock().unwrap();
            panic!("poison mempools for append_streams");
        })
        .join()
        .is_err());
        assert!(mempools.is_poisoned());

        let mut streams: WriteStreamList = Vec::new();
        let mut addrs = Arc::new(Mutex::new(vec![Address {
            ix: 0,
            connection_key: 55,
            address: addr.clone(),
            topic: Arc::new(Mutex::new("rx_poison".to_string())),
            listener_name: String::new(),
            unacked_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }]));
        let messages: Arc<Mutex<MessList>> = Arc::new(Mutex::new(vec![Some(Vec::new())]));
        let failed_addrs = Arc::new(Mutex::new(HashSet::new()));
        let has_failed = Arc::new(AtomicBool::new(false));

        let rebound = Arc::new(Mutex::new(Vec::new()));
        let has_rebound = Arc::new(AtomicBool::new(false));
        let is_new_addr = Arc::new(AtomicBool::new(false));
        append_streams(
            &mut streams,
            &mut addrs,
            &db,
            &messages,
            &mempools,
            &failed_addrs,
            &has_failed,
            &rebound,
            &has_rebound,
            &is_new_addr,
            &StatusEmitter::new(),
        );
        assert_eq!(
            streams.len(),
            1,
            "append_streams must create WriteStream despite poisoned mempools"
        );

        // 2. Sender::append_new_state with poisoned mempools + wdelay_thread with poisoned delay_write_cvar
        let mut sender = Sender::new(db.clone(), "tx_poison", StatusEmitter::new());

        let mp_s = sender.mempools.clone();
        assert!(thread::spawn(move || {
            let _g = mp_s.lock().unwrap();
            panic!("poison sender.mempools");
        })
        .join()
        .is_err());
        assert!(sender.mempools.is_poisoned());

        let cvar_p = sender.delay_write_cvar.clone();
        assert!(thread::spawn(move || {
            let _g = cvar_p.0.lock().unwrap();
            panic!("poison delay_write_cvar");
        })
        .join()
        .is_err());
        assert!(sender.delay_write_cvar.0.is_poisoned());

        {
            let mut db_guard = db.lock().unwrap();
            assert!(sender.append_new_state(&mut *db_guard, &addr, "rx_poison"));
        }
        assert_eq!(
            sender
                .mempools
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1,
            "append_new_state must push mempool despite poisoned mempools"
        );

        // Wake wdelay_thread and wait past one timeout cycle so it runs both lock() and wait_timeout() on poisoned cvar.
        wdelay_thread_notify(&sender.delay_write_cvar);
        thread::sleep(Duration::from_millis(
            settings::SENDER_THREAD_WAIT_TIMEOUT_MS + 30,
        ));
        assert!(
            sender.is_alive.load(Ordering::Acquire),
            "wdelay_thread must stay alive with poisoned delay_write_cvar"
        );

        sender.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&sender.delay_write_cvar);
        let handle = sender.wdelay_thread.take().expect("wdelay_thread");
        assert!(
            handle.join().is_ok(),
            "wdelay_thread must exit cleanly without panicking"
        );
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn append_new_state_refuses_peer_when_key_registration_fails() {
        use std::ffi::CStr;
        use crate::UData;
        use crate::store::sqlite::Sqlite;

        let dir = std::env::temp_dir().join(format!("liner_sender_reg_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("store.db");
        let db_path_str = db_path.to_str().unwrap();

        let mut lis_db = Sqlite::new("lis_reg", db_path_str).unwrap();
        lis_db.set_source_topic("rx_reg");
        lis_db.set_source_localhost("127.0.0.1:19997");
        lis_db.regist_topic("rx_reg").unwrap();
        drop(lis_db);

        let mut snd_db = Sqlite::new("snd_reg", db_path_str).unwrap();
        snd_db.set_source_topic("src_reg");
        snd_db.set_source_localhost("127.0.0.1:19996");
        let ck = snd_db.get_connection_key_for_sender("lis_reg").unwrap();
        // The registration write fails: its table is gone.
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute_batch("DROP TABLE conn_sender").unwrap();
        }

        let events = Box::new(Mutex::new(Vec::<(i32, String, String, String)>::new()));
        let events_ptr = &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

        extern "C" fn status_collect(
            kind: i32,
            topic: *const i8,
            peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let t = unsafe { CStr::from_ptr(topic) }.to_string_lossy().into_owned();
            let p = unsafe { CStr::from_ptr(peer) }.to_string_lossy().into_owned();
            let m = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String, String)>>) };
            list.lock().unwrap().push((kind, t, p, m));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(status_collect), UData(events_ptr));

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(snd_db));
        let mut sender = Sender::new(db.clone(), "src_reg", emitter);
        {
            let mut db_guard = db.lock().unwrap();
            assert!(!sender.append_new_state(&mut *db_guard, "127.0.0.1:19997", "rx_reg"));
        }
        assert!(sender.connection_key.is_empty(), "a peer without a registered key must not be added");

        {
            let ev = events.lock().unwrap();
            assert_eq!(ev.len(), 1, "expected one LNR_SENDER_STORE_ERROR event, got {:?}", *ev);
            assert_eq!(ev[0].0, LNR_SENDER_STORE_ERROR);
            assert_eq!(ev[0].1, "rx_reg");
            assert_eq!(ev[0].2, "127.0.0.1:19997");
            assert!(
                ev[0].3.contains("set_sender_topic") && ev[0].3.contains(&ck.to_string()),
                "unexpected status message: {}",
                ev[0].3
            );
        }
        drop(sender);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn append_new_state_emits_store_error_on_corrupt_last_message() {
        use std::ffi::CStr;
        use crate::UData;

        let dir = std::env::temp_dir().join(format!(
            "liner_sender_r13_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("store.db");
        let db_path_str = db_path.to_str().unwrap();

        let mut lis_db = crate::store::sqlite::Sqlite::new("lis_r13", db_path_str).unwrap();
        lis_db.set_source_topic("rx_r13");
        lis_db.set_source_localhost("127.0.0.1:19999");
        lis_db.regist_topic("rx_r13").unwrap();
        drop(lis_db);

        let mut snd_db = crate::store::sqlite::Sqlite::new("snd_r13", db_path_str).unwrap();
        snd_db.set_source_topic("src_r13");
        snd_db.set_source_localhost("127.0.0.1:19998");
        let ck = snd_db.get_connection_key_for_sender("lis_r13").unwrap();

        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute(
                "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
                rusqlite::params![ck, b"corrupt-non-bincode-payload".as_slice()],
            )
            .unwrap();
        }

        let events = Box::new(Mutex::new(Vec::<(i32, String, String, String)>::new()));
        let events_ptr = &*events as *const Mutex<Vec<(i32, String, String, String)>> as *mut libc::c_void;

        extern "C" fn status_collect(
            kind: i32,
            topic: *const i8,
            peer: *const i8,
            message: *const i8,
            udata: *mut libc::c_void,
        ) {
            let t = unsafe { CStr::from_ptr(topic) }.to_string_lossy().into_owned();
            let p = unsafe { CStr::from_ptr(peer) }.to_string_lossy().into_owned();
            let m = unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned();
            let list = unsafe { &*(udata as *const Mutex<Vec<(i32, String, String, String)>>) };
            list.lock().unwrap().push((kind, t, p, m));
        }

        let emitter = StatusEmitter::new();
        emitter.set_callback(Some(status_collect), UData(events_ptr));

        let db: Arc<Mutex<dyn Store>> = Arc::new(Mutex::new(snd_db));
        let mut sender = Sender::new(db.clone(), "src_r13", emitter);
        {
            let mut db_guard = db.lock().unwrap();
            assert!(sender.append_new_state(&mut *db_guard, "127.0.0.1:19999", "rx_r13"));
        }

        {
            let ev = events.lock().unwrap();
            assert_eq!(ev.len(), 1, "expected LNR_SENDER_STORE_ERROR event, got {:?}", *ev);
            assert_eq!(ev[0].0, LNR_SENDER_STORE_ERROR);
            assert_eq!(ev[0].1, "rx_r13");
            assert_eq!(ev[0].2, "127.0.0.1:19999");
            assert!(
                ev[0].3.contains("load_last_message_for_sender"),
                "unexpected status message: {}",
                ev[0].3
            );
        }

        sender.is_close.store(true, Ordering::Release);
        wdelay_thread_notify(&sender.delay_write_cvar);
        let handle = sender.wdelay_thread.take().expect("wdelay_thread");
        assert!(handle.join().is_ok());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}