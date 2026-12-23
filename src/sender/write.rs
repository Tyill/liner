//! Writer thread, data sockets, connect and hello of the sender.
use super::*;

pub(super) fn wdelay_thread_notify(delay_write_cvar: &Arc<(Mutex<bool>, Condvar)>) {
    let (lock, cvar) = &**delay_write_cvar;
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
    cvar.notify_one();
}

pub(super) fn send_mess_to_listener(streams: &WriteStreamList, 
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

pub(super) fn check_writable_messages(streams: &WriteStreamList, messages: &Arc<Mutex<MessList>>)->bool{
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

pub(super) fn check_available_stream(is_new_addr: &Arc<AtomicBool>, ctime: u64, prev_time: &mut u64)->bool{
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

pub(super) fn timeout_update_last_mess_number(ctime: u64, prev_time: &mut u64)->bool{
    if ctime - *prev_time > settings::UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS{
        *prev_time = ctime;
        true
    }else{
        false
    }
}

pub(super) fn update_last_mess_number(streams: &mut WriteStreamList,
                           db: &Arc<Mutex<dyn Store>>,
                           messages: &Arc<Mutex<MessList>>,
                           mempools: &Arc<Mutex<MempoolList>>,
                           status_emitter: &StatusEmitter){
    // A peer that closed after its write, or between the check before the write and the write
    // itself, is noticed here. Checked for streams that wait for an ack and only while nobody
    // writes through the socket. A pong read here is taken off the socket, so it clears the
    // ping wait here as well.
    for stream_lock in streams.iter() {
        if let Ok(mut stream) = stream_lock.lock() {
            if !stream.is_active && !stream.is_closed && !stream.has_close_request && !stream.unacked.is_empty() {
                if let Some(tcp) = stream.stream.as_ref() {
                    match read_pongs(tcp) {
                        SocketRead::Closed => stream.has_close_request = true,
                        SocketRead::Pong => stream.pong_wait_since = None,
                        SocketRead::Silent => {}
                    }
                }
            }
        }
    }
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

pub(super) fn connect_with_timeout(addr: &str, timeout: Duration) -> std::io::Result<TcpStream> {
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

/// Write the hello on a connected stream and read the listener's hello-ack. `Ok` only for a
/// successful ack; the stream stays blocking without a read timeout afterwards.
pub(super) fn hello_handshake(stream: &mut TcpStream, hello_frame: &[u8]) -> std::io::Result<HelloAck>{
    use std::io::{Error, ErrorKind};
    if hello_frame.len() != hello::HELLO_FRAME_LEN{
        return Err(Error::new(ErrorKind::InvalidData, "hello frame is not built"));
    }
    // The ack carries the peer's topic table, so its length varies: the length prefix must be
    // one of a hello-ack (checked before anything is read or allocated for the rest).
    let mut prefix = [0u8; std::mem::size_of::<u32>()];
    stream.set_read_timeout(Some(Duration::from_millis(settings::SENDER_HELLO_TIMEOUT_MS)))?;
    stream.write_all(hello_frame)?;
    stream.read_exact(&mut prefix)?;
    let count = hello::ack_topics_count(u32::from_be_bytes(prefix) as usize).ok_or_else(|| {
        Error::new(ErrorKind::InvalidData, format!("hello-ack: unexpected frame length {}", u32::from_be_bytes(prefix)))
    })?;
    let mut frame: Vec<u8> = vec![0; hello::ack_frame_len(count)];
    frame[..std::mem::size_of::<u32>()].copy_from_slice(&prefix);
    if let Err(err) = stream.read_exact(&mut frame[std::mem::size_of::<u32>()..]){
        return Err(err);
    }
    let _ = stream.set_read_timeout(None);
    let ack = HelloAck::decode(&frame)
        .map_err(|err| Error::new(ErrorKind::InvalidData, format!("hello-ack: {:?}", err)))?;
    if ack.result != HelloResult::Ok{
        return Err(Error::new(ErrorKind::Other, format!("hello-ack: {:?}", ack.result)));
    }
    Ok(ack)
}

/// Connect and run the hello handshake. `Ok` only when the listener answered with a
/// successful hello-ack; anything else is a failed connect for the caller.
fn connect_hello(addr: &str, hello_frame: &[u8], connect_timeout: Duration)
    -> std::io::Result<(TcpStream, HelloAck)>{
    let mut stream = connect_with_timeout(addr, connect_timeout)?;
    // Use blocking sockets for the sender side.
    // Our bytestream writer expects blocking semantics (no WouldBlock on write/flush).
    let _ = stream.set_nonblocking(false);
    // Avoid Nagle + delayed-ACK ~40ms stalls on small end-of-batch writes.
    let _ = stream.set_nodelay(true);
    let ack = hello_handshake(&mut stream, hello_frame)?;
    Ok((stream, ack))
}

pub(super) fn append_streams(streams: &mut WriteStreamList,
                  addrs: &mut Arc<Mutex<Vec<Address>>>,
                  db: &Arc<Mutex<dyn Store>>,
                  messages: &Arc<Mutex<MessList>>,
                  mempools: &Arc<Mutex<MempoolList>>,
                  failed_addrs: &Arc<Mutex<HashSet<String>>>,
                  has_failed_addrs: &Arc<AtomicBool>,
                  rebound_addrs: &Arc<Mutex<Vec<(usize, String, String)>>>,
                  has_rebound_addrs: &Arc<AtomicBool>,
                  is_new_addr: &Arc<AtomicBool>,
                  hello_frame: &[u8],
                  topic_keys: &Arc<Mutex<HashMap<String, i32>>>,
                  peers: &PeerTables,
                  status_emitter: &StatusEmitter) -> Option<Instant>{
    // Take the queue so we don't hold `addrs` across connect/db (ensure_send_route also pushes here).
    let pending: Vec<Address> = std::mem::take(&mut *addrs.lock().unwrap_or_else(|e| e.into_inner()));
    let mut addrs_lost: Vec<Address> = Vec::new();
    let connect_timeout = Duration::from_millis(settings::SENDER_CONNECT_TIMEOUT_MS);
    let now = Instant::now();
    for mut addr in pending {
        // In backoff after a failed attempt: waits for its time, no connect.
        if addr.backoff.retry_at.is_some_and(|at| at > now){
            addrs_lost.push(addr);
            continue;
        }
        match connect_hello(&addr.address, hello_frame, connect_timeout){
            Ok((stream, ack))=>{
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
                let wire = Arc::new(Mutex::new(PeerWire::new(&ack, topic_keys.clone())));
                peers.connected(addr.ix, &addr.address, &ack, &wire);
                let wstream = WriteStream {
                    ix: addr.ix,
                    connection_key: addr.connection_key,
                    address: addr.address.clone(),
                    topic: addr.topic.clone(),
                    listener_name: addr.listener_name.clone(),
                    stream: Arc::new(Some(stream)),
                    last_send_mess_number: last_ack_mess_number,
                    last_mess_number: last_ack_mess_number,
                    is_active: false,
                    has_close_request: false,
                    is_closed: false,
                    unacked: VecDeque::new(),
                    unacked_count: addr.unacked_count.clone(),
                    backoff: addr.backoff.connected(),
                    opened_at: Instant::now(),
                    wire: Some(wire),
                    last_write: Instant::now(),
                    pong_wait_since: None,
                };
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
                    addr.backoff = ReconnectBackoff::default();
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
                // Next attempt after a growing pause, not on the next turn and not in 10 s.
                addr.backoff = addr.backoff.failed(Instant::now());
                addrs_lost.push(addr);
            }
        }
    }
    // Earliest retry of the addresses left in backoff: the loop wakes for it.
    let next_retry = addrs_lost.iter().filter_map(|a| a.backoff.retry_at).min();
    // Re-queue failures; keep any addresses pushed by ensure_send_route / rebind_slot while we were connecting.
    if !addrs_lost.is_empty() {
        let mut q = addrs.lock().unwrap_or_else(|e| e.into_inner());
        for lost in addrs_lost {
            if !q.iter().any(|a| a.ix == lost.ix) {
                q.push(lost);
            }
        }
    }
    next_retry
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

pub(super) fn write_stream(stream: &Arc<Mutex<WriteStream>>,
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
            let mut got_pong = false;
            let (ix, mut last_send_mess_number, arc_stream, wire) = match stream.lock() {
                Ok(s) => (s.ix, s.last_send_mess_number, s.stream.clone(), s.wire.clone()),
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
                // The peer may have closed while this stream was idle. Without a read that is
                // seen only when a write fails, and the first write after the peer's close
                // succeeds: one at-least-once message would wait for its ack on a dead socket
                // until the next one is sent. The pongs sent meanwhile are read off first, or
                // they would hide the close.
                match read_pongs(tcp_stream) {
                    SocketRead::Closed => is_shutdown = true,
                    SocketRead::Pong => got_pong = true,
                    SocketRead::Silent => {}
                }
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
                    // Taken after the batch: at least the hello-ack every message of the batch
                    // was admitted by (`ensure_send_route`).
                    let peer_wire = match wire.as_ref(){
                        Some(wire) => Some(wire.lock().unwrap_or_else(|e| e.into_inner()).clone()),
                        None => None,
                    };
                    guard.in_flight = batch.into_iter();
                    for mess in guard.in_flight.by_ref() {
                        let num_mess = mess.number_mess;
                        let topic_key = match peer_wire.as_ref(){
                            Some(wire) => match wire.topic_key(mess.listener_topic_key){
                                Some(key) => Some((wire.connection_key, key)),
                                // The peer did not list this topic in any hello-ack: the message
                                // is dropped here, never sent under a key of our own numbering.
                                None => {
                                    last_send_mess_number = num_mess;
                                    let (route_topic, address) = write_stream_route_labels(&stream);
                                    // The status names the topic of the message: one stream
                                    // carries every topic of the peer, the route's label is only
                                    // the first of them.
                                    let topic = wire
                                        .topic_name(mess.listener_topic_key)
                                        .unwrap_or(route_topic);
                                    print_error!(&format!(
                                        "message #{} to {} dropped: topic {} is not in the peer's hello-ack",
                                        num_mess, address, topic
                                    ));
                                    status_emitter.emit_msg(
                                        LNR_SENDER_SEND_ERROR,
                                        &topic,
                                        &address,
                                        StatusMsg::TopicNotListedByPeer,
                                        &[&num_mess.to_string()],
                                    );
                                    mess.free(&mempool);
                                    continue;
                                }
                            },
                            None => None,
                        };
                        guard.buff.push_back(mess);
                        if !is_shutdown && last_send_mess_number < num_mess{
                            last_send_mess_number = num_mess;
                            if test_take_panic_write_task() {
                                panic!("injected write_task panic");
                            }
                            let sent = match topic_key{
                                Some((connection_key, topic_key)) => guard.buff.back().unwrap().to_stream_with_keys(&mempool, &mut writer, connection_key, topic_key),
                                None => guard.buff.back().unwrap().to_stream(&mempool, &mut writer),
                            };
                            if !sent{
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
                stream.last_write = Instant::now();
                if got_pong {
                    stream.pong_wait_since = None;
                }
                if is_shutdown {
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

/// What reading a data socket finds. After the hello-ack the listener writes pongs only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SocketRead {
    /// Nothing to read, and the peer has not closed.
    Silent,
    /// Bytes from the listener: a pong.
    Pong,
    /// EOF, a reset or another hard error: the peer is gone.
    Closed,
}

/// Reads the pongs off a data socket without blocking and leaves it blocking again. Every byte
/// is taken, so the peer's close behind a pong is seen in the same call.
pub(super) fn read_pongs(mut tcp_stream: &TcpStream) -> SocketRead {
    let _ = tcp_stream.set_nonblocking(true);
    let mut buf = [0u8; 256];
    let mut read = SocketRead::Silent;
    loop {
        match tcp_stream.read(&mut buf) {
            Ok(0) => {
                read = SocketRead::Closed;
                break;
            }
            Ok(_) => read = SocketRead::Pong,
            Err(err) => {
                if !matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) {
                    read = SocketRead::Closed;
                }
                break;
            }
        }
    }
    let _ = tcp_stream.set_nonblocking(false);
    read
}

/// Keeps every idle data connection alive and tells a silent peer from a gone one:
/// a connection silent for [`settings::SENDER_PING_INTERVAL_MS`] gets a ping, the listener answers
/// with a pong, and the oldest ping left unanswered for [`settings::SENDER_PONG_TIMEOUT_MS`]
/// costs the connection (`has_close_request`, then the usual close path). Called while no write
/// task is on the stream, so the socket is not shared. `now` is the loop's clock.
pub(super) fn ping_idle_streams(streams: &WriteStreamList, now: Instant) {
    let interval = Duration::from_millis(settings::SENDER_PING_INTERVAL_MS);
    let timeout = Duration::from_millis(settings::SENDER_PONG_TIMEOUT_MS);
    for stream_lock in streams.iter() {
        let mut stream = stream_lock.lock().unwrap_or_else(|e| e.into_inner());
        if stream.is_active || stream.has_close_request || stream.is_closed {
            continue;
        }
        // The socket on its own handle: the stream is written to below while it is used.
        let handle = stream.stream.clone();
        let Some(tcp) = handle.as_ref() else {
            continue;
        };
        match read_pongs(tcp) {
            SocketRead::Closed => {
                stream.has_close_request = true;
                continue;
            }
            SocketRead::Pong => stream.pong_wait_since = None,
            SocketRead::Silent => {}
        }
        if stream
            .pong_wait_since
            .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
        {
            stream.has_close_request = true;
            continue;
        }
        if now.saturating_duration_since(stream.last_write) < interval {
            continue;
        }
        // `WouldBlock` is the peer not reading: nothing was written, the next turn tries again.
        match write_ping(tcp) {
            Ok(true) => {
                stream.last_write = now;
                stream.pong_wait_since.get_or_insert(now);
            }
            Ok(false) => {}
            Err(_) => stream.has_close_request = true,
        }
    }
}

/// Writes one ping without blocking: `Ok(false)` when the socket had no room and nothing was
/// written. The socket is blocking again when this returns.
fn write_ping(mut tcp_stream: &TcpStream) -> std::io::Result<bool> {
    let _ = tcp_stream.set_nonblocking(true);
    let frame = hello::ping_frame();
    let mut written = 0;
    let sent = loop {
        match tcp_stream.write(&frame[written..]) {
            // Not with this socket, but a partial ping would be worse than a closed connection.
            Ok(0) => break Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "ping")),
            Ok(len) => {
                written += len;
                if written == frame.len() {
                    break Ok(true);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                break if written == 0 { Ok(false) } else { Err(err) };
            }
            Err(err) => break Err(err),
        }
    };
    let _ = tcp_stream.set_nonblocking(false);
    sent
}

fn write_stream_route_labels(stream: &Arc<Mutex<WriteStream>>) -> (String, String) {
    let s = stream.lock().unwrap_or_else(|e| e.into_inner());
    (route_label(&s.topic), s.address.clone())
}

pub(super) fn check_streams_close(streams: &mut WriteStreamList,
                       addrs_new: &Arc<Mutex<Vec<Address>>>,
                       db: &Arc<Mutex<dyn Store>>,
                       messages: &Arc<Mutex<MessList>>,
                       mempools: &Arc<Mutex<MempoolList>>,
                       status_emitter: &StatusEmitter,
                       is_new_addr: &Arc<AtomicBool>){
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
            // A connection that did not last counts as a failed attempt: a peer that takes the
            // hello and drops the socket is not reconnected in a tight loop. To last, a connection
            // has to outlive the longest pause of the schedule: a peer that drops its connections
            // a little later would start the schedule over on every one of them. A connection
            // that lasted starts the schedule over.
            let backoff = if stream.opened_at.elapsed() >= Duration::from_millis(settings::CHECK_AVAILABLE_STREAM_TIMEOUT_MS){
                ReconnectBackoff::default()
            }else{
                stream.backoff.failed(Instant::now())
            };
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
                        backoff,
                    });
                }
            }
        
            // The address is back in the queue: outside backoff it reconnects on the next turn
            // of the loop, not on the next 10 s round. Until the new hello-ack is in, the route counts as ready and
            // takes messages that the ack may refuse.
            is_new_addr.store(true, Ordering::Relaxed);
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

pub(super) fn close_streams(streams: &WriteStreamList,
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
