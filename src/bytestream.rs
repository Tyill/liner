use crate::hello;
use crate::message::{FrameHeader, HEADER_LEN};
use crate::{print_error, settings};
use crate::mempool::Mempool;

use std::io::{Read, Write};
use std::time::{Duration, Instant};
use std::sync::{Arc, Mutex};
use std::thread;

fn would_block_timeout() -> Duration {
    Duration::from_millis(settings::BYTESTREAM_WOULD_BLOCK_TIMEOUT_MS)
}

/// Incremental framed-message reader: 4-byte BE length, then payload into mempool.
/// `msize == 0` means the length header is still incomplete.
pub struct FrameReadState {
    msize: usize,
    hdr: [u8; 4],
    hdr_got: u8,
    mem_pos: usize,
    mem_fill: usize,
    /// When a wire frame length exceeds `max_message_size`, we drain its entire body
    /// without allocating in `mempool`, keeping only the first 8 bytes (`number_mess`)
    /// so the listener can advance the cursor, log/report the drop, and keep the TCP
    /// connection open for subsequent frames.
    skip_remaining: usize,
    skip_num_buf: [u8; 8],
    skip_num_got: u8,
    /// The body of a frame of the ping length is being read ([`Self::feed_ping`]).
    in_ping: bool,
    ping_buf: [u8; hello::PING_BODY_LEN],
    ping_got: u8,
}

#[derive(Debug, PartialEq, Eq)]
pub enum FeedOutcome {
    NeedMore,
    /// A frame is complete in `mempool`, its header read with its last bytes.
    Frame {
        mem_pos: usize,
        mem_len: usize,
        header: crate::message::FrameHeader,
    },
    /// A ping frame ([`hello::PING_FRAME`]) was consumed. Nothing was allocated in `mempool`.
    Ping,
    /// Wire frame length exceeded `max_message_size`; its body was drained without
    /// allocation and `number_mess` was read from the start of the body so the listener
    /// can drop/advance cursor and report via `status_cb` without closing the stream.
    TooLarge { number_mess: u64 },
    Shutdown,
}

impl Default for FrameReadState {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameReadState {
    pub fn new() -> Self {
        Self {
            msize: 0,
            hdr: [0; 4],
            hdr_got: 0,
            mem_pos: 0,
            mem_fill: 0,
            skip_remaining: 0,
            skip_num_buf: [0; 8],
            skip_num_got: 0,
            in_ping: false,
            ping_buf: [0; hello::PING_BODY_LEN],
            ping_got: 0,
        }
    }

    /// Incomplete payload alloc still held in `mempool`.
    #[cfg(test)]
    pub fn has_in_progress_alloc(&self) -> bool {
        self.msize > 0
    }

    pub fn abort(&mut self, mempool: &Arc<Mutex<Mempool>>) {
        if self.msize > 0 {
            let len = self.msize;
            if let Ok(mut mp) = mempool.lock() {
                mp.free(self.mem_pos, len);
            }
        }
        *self = Self::new();
    }

    fn feed_skip(&mut self, data: &[u8]) -> (usize, FeedOutcome) {
        let mut consumed = 0usize;
        if self.skip_num_got < 8 {
            let need = (8 - self.skip_num_got as usize).min(self.skip_remaining);
            let take = need.min(data.len());
            let start = self.skip_num_got as usize;
            self.skip_num_buf[start..start + take].copy_from_slice(&data[..take]);
            self.skip_num_got += take as u8;
            self.skip_remaining -= take;
            consumed += take;
        }
        if self.skip_remaining > 0 && consumed < data.len() {
            let take = self.skip_remaining.min(data.len() - consumed);
            self.skip_remaining -= take;
            consumed += take;
        }
        if self.skip_remaining == 0 {
            let number_mess = u64::from_be_bytes(self.skip_num_buf);
            *self = Self::new();
            return (consumed, FeedOutcome::TooLarge { number_mess });
        }
        (consumed, FeedOutcome::NeedMore)
    }

    /// Body of a frame of the ping length. By its magic it is a ping, or no message at all: a
    /// data frame is never that short. The reader closes the connection on the latter, as it
    /// did before the ping existed.
    fn feed_ping(&mut self, data: &[u8]) -> (usize, FeedOutcome) {
        if data.is_empty() {
            return (0, FeedOutcome::NeedMore);
        }
        let take = (hello::PING_BODY_LEN - self.ping_got as usize).min(data.len());
        let start = self.ping_got as usize;
        self.ping_buf[start..start + take].copy_from_slice(&data[..take]);
        self.ping_got += take as u8;
        if (self.ping_got as usize) < hello::PING_BODY_LEN {
            return (take, FeedOutcome::NeedMore);
        }
        let body = self.ping_buf;
        *self = Self::new();
        if hello::is_ping_body(&body) {
            return (take, FeedOutcome::Ping);
        }
        print_error!(&format!(
            "message too short: {} (min {})",
            hello::PING_BODY_LEN,
            HEADER_LEN + std::mem::size_of::<u32>()
        ));
        (take, FeedOutcome::Shutdown)
    }

    /// Consume a prefix of `data`. Returns bytes used and whether a frame finished,
    /// more input is needed, or the stream should be closed.
    pub fn feed(&mut self, data: &[u8], mempool: &Arc<Mutex<Mempool>>) -> (usize, FeedOutcome) {
        if data.is_empty() {
            return (0, FeedOutcome::NeedMore);
        }
        let mut consumed = 0usize;

        if self.skip_remaining > 0 {
            return self.feed_skip(data);
        }

        if self.in_ping {
            return self.feed_ping(data);
        }

        // Set when this call allocated the payload: the pool is still taken for its first bytes.
        let mut pool = None;
        if self.msize == 0 {
            let need = 4 - self.hdr_got as usize;
            let take = need.min(data.len());
            let start = self.hdr_got as usize;
            self.hdr[start..start + take].copy_from_slice(&data[..take]);
            self.hdr_got += take as u8;
            consumed += take;
            if self.hdr_got < 4 {
                return (consumed, FeedOutcome::NeedMore);
            }
            let msg_len = u32::from_be_bytes(self.hdr) as usize;
            if msg_len == 0 {
                print_error!(&format!(
                    "invalid bytestream length: {} (max {})",
                    msg_len,
                    settings::max_message_size()
                ));
                *self = Self::new();
                return (consumed, FeedOutcome::Shutdown);
            }
            if msg_len > settings::max_message_size() {
                print_error!(&format!(
                    "invalid bytestream length: {} (max {})",
                    msg_len,
                    settings::max_message_size()
                ));
                // If the frame is large enough to contain a u64 message number, drain
                // its body without allocating so the listener can advance the cursor,
                // report the drop, and keep reading subsequent frames on the same TCP.
                if msg_len >= std::mem::size_of::<u64>() {
                    self.skip_remaining = msg_len;
                    self.skip_num_got = 0;
                    let (used, outcome) = self.feed_skip(&data[consumed..]);
                    return (consumed + used, outcome);
                }
                *self = Self::new();
                return (consumed, FeedOutcome::Shutdown);
            }
            if msg_len == hello::PING_BODY_LEN {
                self.in_ping = true;
                self.ping_got = 0;
                let (used, outcome) = self.feed_ping(&data[consumed..]);
                return (consumed + used, outcome);
            }
            // A frame without room for the wire header is not a message: refused before it
            // is allocated, and before the pool is taken, so that the log callback does not
            // run under the pool's lock.
            if msg_len < HEADER_LEN + std::mem::size_of::<u32>() {
                print_error!(&format!(
                    "invalid bytestream length: {} (min {})",
                    msg_len,
                    HEADER_LEN + std::mem::size_of::<u32>()
                ));
                *self = Self::new();
                return (consumed, FeedOutcome::Shutdown);
            }
            let Ok(mut mp) = mempool.lock() else {
                print_error!("FrameReadState: mempool lock poisoned");
                *self = Self::new();
                return (consumed, FeedOutcome::Shutdown);
            };
            let (mem_pos, mem_alloc_length) = mp.alloc(msg_len);
            assert_eq!(msg_len, mem_alloc_length);
            self.msize = msg_len;
            self.mem_pos = mem_pos;
            self.mem_fill = 0;
            pool = Some(mp);
        }

        let rest = &data[consumed..];
        let remain = self.msize - self.mem_fill;
        let take = remain.min(rest.len());
        if take > 0 {
            // One take of the pool for a frame that starts in this call: the allocation and
            // its first bytes. A frame continued from an earlier call takes the pool here.
            let mut mp = match pool.take() {
                Some(mp) => mp,
                None => match mempool.lock() {
                    Ok(mp) => mp,
                    Err(_) => {
                        print_error!("FrameReadState: mempool lock poisoned");
                        self.abort(mempool);
                        return (consumed, FeedOutcome::Shutdown);
                    }
                },
            };
            mp.write_data(self.mem_pos + self.mem_fill, &rest[..take]);
            self.mem_fill += take;
            consumed += take;
            if self.mem_fill == self.msize {
                // The header is read under the take of the pool that wrote the frame's last
                // bytes: the message built from it does not take the pool for it again.
                let mem_pos = self.mem_pos;
                let mem_len = self.msize;
                let header = FrameHeader::read(&mut mp, mem_pos, mem_len);
                drop(mp);
                *self = Self::new();
                return match header {
                    Some(header) => (consumed, FeedOutcome::Frame { mem_pos, mem_len, header }),
                    // Not a message: reported, the frame freed by the read.
                    None => (consumed, FeedOutcome::Shutdown),
                };
            }
        }
        (consumed, FeedOutcome::NeedMore)
    }
}

// return: mem_pos, mem_alloc_length, is_shutdown
pub fn read_stream<T>(stream: &mut T, mempool: &Arc<Mutex<Mempool>>) -> (usize, usize, bool)
where
    T: Read,
{
    let mut buff = [0; settings::BYTESTREAM_READ_BUFFER_SIZE];
    let mut len_hdr = [0u8; 4];
    let mut hdr_offs: usize = 0;
    let msg_len: usize;
    let mem_pos: usize;
    let mem_alloc_length: usize;
    let mut mem_fill_length: usize = 0;
    let mut wait_start: Option<Instant> = None;

    // Phase 1: read 4-byte big-endian length header (u32).
    while hdr_offs < len_hdr.len() {
        match stream.read(&mut len_hdr[hdr_offs..]) {
            Ok(0) => {
                return (0, 0, true);
            }
            Ok(n) => {
                hdr_offs += n;
                // Progress resets stall clock (timeout is idle stall, not total transfer time).
                wait_start = None;
            }
            Err(e) => {
                let k = e.kind();
                if k == std::io::ErrorKind::Interrupted {
                    continue;
                }
                if k == std::io::ErrorKind::WouldBlock {
                    if hdr_offs == 0 {
                        return (0, 0, false);
                    }
                    let started = wait_start.get_or_insert_with(Instant::now);
                    if started.elapsed() > would_block_timeout() {
                        print_error!("bytestream header WouldBlock timeout");
                        return (0, 0, true);
                    }
                    thread::yield_now();
                    continue;
                }
                print_error!(&format!("{}", k));
                return (0, 0, true);
            }
        }
    }

    msg_len = u32::from_be_bytes(len_hdr) as usize;
    if msg_len == 0 || msg_len > settings::max_message_size() {
        print_error!(&format!(
            "invalid bytestream length: {} (max {})",
            msg_len,
            settings::max_message_size()
        ));
        return (0, 0, true);
    }

    // Allocate message buffer in mempool.
    {
        let mut mp = mempool.lock().unwrap_or_else(|e| e.into_inner());
        (mem_pos, mem_alloc_length) = mp.alloc(msg_len);
        assert_eq!(msg_len, mem_alloc_length);
    }

    // Phase 2: read payload.
    let mut payload_wait_start: Option<Instant> = None;
    while mem_fill_length < msg_len {
        let want = std::cmp::min(msg_len - mem_fill_length, buff.len());
        match stream.read(&mut buff[..want]) {
            Ok(0) => {
                // Stream closed mid-message: free and signal shutdown.
                mempool.lock().unwrap_or_else(|e| e.into_inner()).free(mem_pos, mem_alloc_length);
                return (0, 0, true);
            }
            Ok(n) => {
                mempool.lock().unwrap_or_else(|e| e.into_inner()).write_data(mem_pos + mem_fill_length, &buff[..n]);
                mem_fill_length += n;
                payload_wait_start = None;
            }
            Err(e) => {
                let k = e.kind();
                if k == std::io::ErrorKind::Interrupted {
                    continue;
                }
                if k == std::io::ErrorKind::WouldBlock {
                    let started = payload_wait_start.get_or_insert_with(Instant::now);
                    if started.elapsed() > would_block_timeout() {
                        print_error!("bytestream payload WouldBlock timeout");
                        mempool.lock().unwrap_or_else(|e| e.into_inner()).free(mem_pos, mem_alloc_length);
                        return (0, 0, true);
                    }
                    thread::yield_now();
                    continue;
                }
                print_error!(&format!("{}", k));
                mempool.lock().unwrap_or_else(|e| e.into_inner()).free(mem_pos, mem_alloc_length);
                return (0, 0, true);
            }
        }
    }

    (mem_pos, mem_alloc_length, false)
}

pub fn write_stream<T>(stream: &mut T, mem_alloc_pos: usize, mem_alloc_length: usize, mempool: &Arc<Mutex<Mempool>>)->bool
where
    T: Write,
{    
    const BUFF_LEN: usize = settings::BYTESTREAM_WRITE_BUFFER_SIZE;
    let mut buff = [0; BUFF_LEN];
    buff[..std::mem::size_of::<u32>()].copy_from_slice((mem_alloc_length as u32).to_be_bytes().as_ref());
    let mut wsz: usize = 0;
    let mut offs: usize = std::mem::size_of::<u32>();
    let mut is_continue = false;
    let mess_size = mem_alloc_length;
    while wsz < mess_size{
        let endlen = std::cmp::min(mess_size - wsz + offs, BUFF_LEN);
        if !is_continue{
            let Ok(mp) = mempool.lock() else {
                print_error!("write_stream: mempool lock poisoned");
                return false;
            };
            mp.read_data(mem_alloc_pos + wsz, &mut buff[offs..endlen]);
        }
        match stream.write_all(&buff[..endlen]){
            Ok(_) => {
                wsz += endlen - offs;
                offs = 0;
                is_continue = false;
            },
            Err(err) => {
                let e = err.kind();
                if e == std::io::ErrorKind::WouldBlock || e == std::io::ErrorKind::Interrupted{
                    is_continue = true;
                    continue;
                }else{
                    print_error!(&format!("{}", e));
                    break;                  
                }
            },            
        }
    }
    wsz == mess_size
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Error, ErrorKind};

    fn mp() -> Arc<Mutex<Mempool>> {
        Arc::new(Mutex::new(Mempool::new()))
    }

    fn alloc_and_write(mp: &Arc<Mutex<Mempool>>, data: &[u8]) -> (usize, usize) {
        let (pos, len) = mp.lock().unwrap().alloc(data.len());
        assert_eq!(len, data.len());
        mp.lock().unwrap().write_data(pos, data);
        (pos, len)
    }

    fn read_from_mp(mp: &Arc<Mutex<Mempool>>, pos: usize, len: usize) -> Vec<u8> {
        let mut out = vec![0u8; len];
        mp.lock().unwrap().read_data(pos, &mut out);
        out
    }

    struct WouldBlockReader {
        data: Vec<u8>,
        pos: usize,
        plan: Vec<Result<usize, ErrorKind>>,
        step: usize,
    }

    impl WouldBlockReader {
        fn new(data: Vec<u8>, plan: Vec<Result<usize, ErrorKind>>) -> Self {
            Self { data, pos: 0, plan, step: 0 }
        }
    }

    impl Read for WouldBlockReader {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if self.step < self.plan.len() {
                let a = self.plan[self.step].clone();
                self.step += 1;
                match a {
                    Err(k) => return Err(Error::from(k)),
                    Ok(0) => return Ok(0),
                    Ok(max_n) => {
                        let n = max_n.min(out.len()).min(self.data.len().saturating_sub(self.pos));
                        if n == 0 {
                            return Ok(0);
                        }
                        out[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
                        self.pos += n;
                        return Ok(n);
                    }
                }
            }

            let n = out.len().min(self.data.len().saturating_sub(self.pos));
            if n == 0 {
                return Ok(0);
            }
            out[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    struct WouldBlockWriter {
        sink: Vec<u8>,
        plan: Vec<Result<(), ErrorKind>>,
        step: usize,
    }

    impl WouldBlockWriter {
        fn new(plan: Vec<Result<(), ErrorKind>>) -> Self {
            Self { sink: Vec::new(), plan, step: 0 }
        }
        fn into_inner(self) -> Vec<u8> {
            self.sink
        }
    }

    impl Write for WouldBlockWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.step < self.plan.len() {
                let a = self.plan[self.step].clone();
                self.step += 1;
                match a {
                    Err(k) => return Err(Error::from(k)),
                    Ok(()) => { /* proceed */ }
                }
            }
            self.sink.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct PartialWriter {
        sink: Vec<u8>,
        max_per_write: usize,
    }

    impl PartialWriter {
        fn new(max_per_write: usize) -> Self {
            Self {
                sink: Vec::new(),
                max_per_write,
            }
        }

        fn into_inner(self) -> Vec<u8> {
            self.sink
        }
    }

    impl Write for PartialWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = buf.len().min(self.max_per_write);
            self.sink.extend_from_slice(&buf[..n]);
            Ok(n)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn write_then_read_roundtrip_small() {
        let mp = mp();
        let data = b"hello world".to_vec();
        let (pos, len) = alloc_and_write(&mp, &data);

        let mut out = Vec::<u8>::new();
        {
            let mut cur = Cursor::new(&mut out);
            assert!(write_stream(&mut cur, pos, len, &mp));
        }

        let mut cur = Cursor::new(out);
        let (rpos, rlen, is_shutdown) = read_stream(&mut cur, &mp);
        assert!(!is_shutdown);
        assert_eq!(rlen, data.len());
        assert_eq!(read_from_mp(&mp, rpos, rlen), data);
    }

    #[test]
    fn write_then_read_roundtrip_large_over_buffer() {
        let mp = mp();
        let data_len = settings::BYTESTREAM_WRITE_BUFFER_SIZE * 3 + 123;
        let data: Vec<u8> = (0..data_len).map(|i| (i % 251) as u8).collect();
        let (pos, len) = alloc_and_write(&mp, &data);

        let mut out = Vec::<u8>::new();
        {
            let mut cur = Cursor::new(&mut out);
            assert!(write_stream(&mut cur, pos, len, &mp));
        }

        let mut cur = Cursor::new(out);
        let (rpos, rlen, is_shutdown) = read_stream(&mut cur, &mp);
        assert!(!is_shutdown);
        assert_eq!(rlen, data.len());
        assert_eq!(read_from_mp(&mp, rpos, rlen), data);
    }

    #[test]
    fn read_wouldblock_at_start_returns_retryable() {
        let mp = mp();
        let payload = b"abcd".to_vec();
        let mut msg = Vec::new();
        msg.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        msg.extend_from_slice(&payload);

        // WouldBlock before any bytes are available: should be retryable with no allocation.
        let mut r = WouldBlockReader::new(
            msg.clone(),
            vec![Err(ErrorKind::WouldBlock)],
        );
        let (p1, l1, s1) = read_stream(&mut r, &mp);
        assert_eq!((p1, l1, s1), (0, 0, false));

        let (p2, l2, s2) = read_stream(&mut r, &mp);
        assert!(!s2);
        assert_eq!(l2, payload.len());
        assert_eq!(read_from_mp(&mp, p2, l2), payload);
    }

    #[test]
    fn read_wouldblock_after_partial_header_still_completes() {
        let mp = mp();
        let payload = b"abcd".to_vec();
        let mut msg = Vec::new();
        msg.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        msg.extend_from_slice(&payload);

        // Read 2 bytes of header, then WouldBlock once, then the rest should be read by busy-spin.
        let mut r = WouldBlockReader::new(msg, vec![Ok(2), Err(ErrorKind::WouldBlock)]);
        let (p, l, s) = read_stream(&mut r, &mp);
        assert!(!s);
        assert_eq!(l, payload.len());
        assert_eq!(read_from_mp(&mp, p, l), payload);
    }

    #[test]
    fn read_wouldblock_mid_payload_still_completes_with_busy_spin() {
        let mp = mp();
        let payload: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
        let mut msg = Vec::new();
        msg.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        msg.extend_from_slice(&payload);

        let mut r = WouldBlockReader::new(msg, vec![Ok(4), Ok(100), Err(ErrorKind::WouldBlock)]);
        let (p, l, s) = read_stream(&mut r, &mp);
        assert!(!s);
        assert_eq!(l, payload.len());
        assert_eq!(read_from_mp(&mp, p, l), payload);
    }

    #[test]
    fn read_rejects_zero_message_length() {
        let mp = mp();
        let mut cur = Cursor::new(0u32.to_be_bytes().to_vec());
        let (p, l, s) = read_stream(&mut cur, &mp);
        assert_eq!((p, l, s), (0, 0, true));
    }

    #[test]
    fn read_eof_before_header_shutdown() {
        let mp = mp();
        let mut cur = Cursor::new(Vec::<u8>::new());
        let (p, l, s) = read_stream(&mut cur, &mp);
        assert_eq!((p, l, s), (0, 0, true));
    }

    #[test]
    fn read_eof_mid_payload_shutdown_and_frees() {
        let mp = mp();
        let payload = vec![1u8; 32];
        let mut msg = Vec::new();
        msg.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        msg.extend_from_slice(&payload[..10]); // truncated payload => EOF mid-message

        let mut cur = Cursor::new(msg);
        let (p, l, s) = read_stream(&mut cur, &mp);
        assert_eq!((p, l, s), (0, 0, true));
    }

    #[test]
    fn read_rejects_too_large_message_length() {
        let _lock = settings::test_limits_lock();
        let mp = mp();
        let too_big = (settings::max_message_size() as u32).saturating_add(1);
        let msg = too_big.to_be_bytes().to_vec(); // header only; should be rejected immediately
        let mut cur = Cursor::new(msg);
        let (p, l, s) = read_stream(&mut cur, &mp);
        assert_eq!((p, l, s), (0, 0, true));
    }

    #[test]
    fn read_rejects_when_runtime_max_message_size_lowered() {
        let _lock = settings::test_limits_lock();
        let prev = settings::max_message_size();
        assert!(settings::set_max_message_size(64));
        let mp = mp();
        let msg = 65u32.to_be_bytes().to_vec();
        let mut cur = Cursor::new(msg);
        let (p, l, s) = read_stream(&mut cur, &mp);
        assert_eq!((p, l, s), (0, 0, true));
        assert!(settings::set_max_message_size(prev));
    }

    #[test]
    fn write_stream_retries_on_interrupted() {
        let mp = mp();
        let data: Vec<u8> = (0..5000).map(|i| (i % 251) as u8).collect();
        let (pos, len) = alloc_and_write(&mp, &data);

        let mut w = WouldBlockWriter::new(vec![
            Err(ErrorKind::Interrupted),
            Ok(()),
        ]);
        assert!(write_stream(&mut w, pos, len, &mp));

        let out = w.into_inner();
        let mut cur = Cursor::new(out);
        let (rpos, rlen, is_shutdown) = read_stream(&mut cur, &mp);
        assert!(!is_shutdown);
        assert_eq!(rlen, data.len());
        assert_eq!(read_from_mp(&mp, rpos, rlen), data);
    }

    #[test]
    fn write_stream_works_with_partial_writes() {
        let mp = mp();
        let data: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
        let (pos, len) = alloc_and_write(&mp, &data);

        let expected_len = 4 + data.len();
        let mut expected = Vec::with_capacity(expected_len);
        expected.extend_from_slice(&(data.len() as u32).to_be_bytes());
        expected.extend_from_slice(&data);

        let mut w = PartialWriter::new(17);
        let ok = write_stream(&mut w, pos, len, &mp);
        assert!(ok);
        assert_eq!(w.into_inner(), expected);
    }

    fn wire_frame(payload: &[u8]) -> Vec<u8> {
        let mut msg = Vec::new();
        msg.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        msg.extend_from_slice(payload);
        msg
    }

    /// A wire frame of a well-formed message: header, length of the data, the data.
    fn message_frame(payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&1u64.to_be_bytes());
        body.extend_from_slice(&0i32.to_be_bytes());
        body.extend_from_slice(&0i32.to_be_bytes());
        body.push(0);
        body.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        body.extend_from_slice(payload);
        wire_frame(&body)
    }

    #[test]
    fn feed_split_header_then_payload() {
        let mp = mp();
        let payload = b"hello-feed";
        let msg = message_frame(payload);
        let mut st = FrameReadState::new();

        let (n, o) = st.feed(&msg[..2], &mp);
        assert_eq!(n, 2);
        assert_eq!(o, FeedOutcome::NeedMore);
        assert!(!st.has_in_progress_alloc());

        let (n, o) = st.feed(&msg[2..4], &mp);
        assert_eq!(n, 2);
        assert_eq!(o, FeedOutcome::NeedMore);
        assert!(st.has_in_progress_alloc());

        let (n, o) = st.feed(&msg[4..8], &mp);
        assert_eq!(n, 4);
        assert_eq!(o, FeedOutcome::NeedMore);

        let (n, o) = st.feed(&msg[8..], &mp);
        assert_eq!(n, msg.len() - 8);
        match o {
            FeedOutcome::Frame { mem_pos, mem_len, .. } => {
                assert_eq!(mem_len, msg.len() - 4);
                assert_eq!(read_from_mp(&mp, mem_pos, mem_len), msg[4..]);
            }
            other => panic!("{:?}", other),
        }
        assert!(!st.has_in_progress_alloc());
    }

    #[test]
    fn feed_two_frames_in_one_scratch() {
        let mp = mp();
        let a = b"aa";
        let b = b"bbb";
        let mut msg = message_frame(a);
        msg.extend_from_slice(&message_frame(b));
        let mut st = FrameReadState::new();

        let (n1, o1) = st.feed(&msg, &mp);
        match o1 {
            FeedOutcome::Frame { mem_pos, mem_len, .. } => {
                assert_eq!(mem_len, HEADER_LEN + 4 + a.len());
                assert_eq!(read_from_mp(&mp, mem_pos, mem_len), msg[4..4 + mem_len]);
            }
            other => panic!("{:?}", other),
        }
        let (n2, o2) = st.feed(&msg[n1..], &mp);
        match o2 {
            FeedOutcome::Frame { mem_pos, mem_len, .. } => {
                assert_eq!(mem_len, HEADER_LEN + 4 + b.len());
                assert_eq!(read_from_mp(&mp, mem_pos, mem_len), msg[msg.len() - mem_len..]);
            }
            other => panic!("{:?}", other),
        }
        assert_eq!(n1 + n2, msg.len());
    }

    #[test]
    fn feed_recognizes_a_ping_however_it_is_cut() {
        let mp = mp();
        let ping = crate::hello::PING_FRAME;
        assert_eq!(crate::hello::PING_BODY_LEN, 4);
        let mut wire = message_frame(b"before");
        wire.extend_from_slice(&ping);
        wire.extend_from_slice(&message_frame(b"after"));
        let mut st = FrameReadState::new();
        let mut frames = 0;
        let mut pings = 0;
        // One byte per feed: every frame is cut at every possible place.
        for byte in wire {
            let (used, outcome) = st.feed(&[byte], &mp);
            assert_eq!(used, 1);
            match outcome {
                FeedOutcome::NeedMore => {}
                FeedOutcome::Ping => {
                    pings += 1;
                    assert!(!st.has_in_progress_alloc());
                }
                FeedOutcome::Frame { .. } => frames += 1,
                other => panic!("{:?}", other),
            }
        }
        assert_eq!((frames, pings), (2, 1));
    }

    #[test]
    fn feed_gives_the_ping_length_away_by_its_magic() {
        let mp = mp();
        let mut wire = (crate::hello::PING_BODY_LEN as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(b"XXXX");
        let mut st = FrameReadState::new();
        let (n, outcome) = st.feed(&wire, &mp);
        assert_eq!(n, wire.len());
        // Not a message either: too short for a header. The reader closes the connection, as
        // before the ping existed, and nothing is left allocated.
        assert_eq!(outcome, FeedOutcome::Shutdown);
        assert!(!st.has_in_progress_alloc());
        // The next frame on the pool is allocated where the refused one would be.
        let (mem_pos, _) = mp.lock().unwrap().alloc(4);
        assert_eq!(mem_pos, 0);
    }

    #[test]
    fn feed_refuses_a_frame_without_room_for_a_header_before_allocating() {
        let mp = mp();
        let mut st = FrameReadState::new();
        for body_len in [crate::hello::PING_BODY_LEN + 1, HEADER_LEN + 3] {
            let mut wire = (body_len as u32).to_be_bytes().to_vec();
            wire.resize(4 + body_len, 0x11);
            let (n, outcome) = st.feed(&wire, &mp);
            // Only the length is taken: there is nothing behind it to read.
            assert_eq!((n, outcome), (4, FeedOutcome::Shutdown));
            assert!(!st.has_in_progress_alloc());
        }
        let (mem_pos, _) = mp.lock().unwrap().alloc(4);
        assert_eq!(mem_pos, 0);
    }

    /// The line about a frame too short for a header is not logged under the pool lock: the
    /// log callback may go back into a sender that takes the same pool.
    #[test]
    fn too_short_frame_is_reported_without_the_pool_lock() {
        static UNDER_LOCK: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        static LOG_LINES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        thread_local! {
            // The log callback is global: lines of other tests come here from their threads.
            static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
                const { std::cell::Cell::new(None) };
        }

        extern "C" fn on_log(_msg: *const i8, udata: *mut std::ffi::c_void) {
            if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
                return;
            }
            let mp = unsafe { &*(udata as *const Arc<Mutex<Mempool>>) };
            LOG_LINES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if mp.try_lock().is_err() {
                UNDER_LOCK.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        struct RestoreLogCb;
        impl Drop for RestoreLogCb {
            fn drop(&mut self) {
                crate::log::set_log_cb(None, crate::UData::null());
            }
        }

        let _hook_lock = crate::log::test_log_hook_lock();
        OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));
        let mp = mp();
        crate::log::set_log_cb(
            Some(on_log),
            crate::UData(std::ptr::from_ref(&mp) as *mut std::ffi::c_void),
        );
        let _restore = RestoreLogCb;

        let mut st = FrameReadState::new();
        let body_len = HEADER_LEN + 3;
        let mut wire = (body_len as u32).to_be_bytes().to_vec();
        wire.resize(4 + body_len, 0x11);
        assert_eq!(st.feed(&wire, &mp), (4, FeedOutcome::Shutdown));
        assert_eq!(LOG_LINES.load(std::sync::atomic::Ordering::SeqCst), 1, "the too short frame is not reported");
        assert!(
            !UNDER_LOCK.load(std::sync::atomic::Ordering::SeqCst),
            "the line was logged while the pool was taken"
        );
    }

    #[test]
    fn feed_reads_the_header_with_the_frame_and_frees_one_that_overruns() {
        let mp = mp();
        let payload = b"hello-header";
        let mut wire = message_frame(payload);
        let number: [u8; 8] = 0x0102_0304_0506_0708u64.to_be_bytes();
        let mut connection_key = 5i32.to_be_bytes();
        connection_key[0] = 0xFF;
        wire[4..12].copy_from_slice(&number);
        wire[12..16].copy_from_slice(&connection_key);
        wire[16..20].copy_from_slice(&7i32.to_be_bytes());
        // Uncompressed, at-least-once.
        wire[20] = 0x02;
        let mut st = FrameReadState::new();
        // The frame in two parts: the header comes with the second, like the last bytes.
        let (n, outcome) = st.feed(&wire[..5], &mp);
        assert_eq!((n, outcome), (5, FeedOutcome::NeedMore));
        let (n, FeedOutcome::Frame { mem_pos, mem_len, header }) = st.feed(&wire[5..], &mp) else {
            panic!("expected a frame");
        };
        assert_eq!(n, wire.len() - 5);
        assert_eq!(mem_len, wire.len() - 4);
        assert_eq!(
            header,
            FrameHeader {
                number_mess: 0x0102_0304_0506_0708,
                connection_key: -16777211,
                listener_topic_key: 7,
                flags: 0x02,
            }
        );
        let mess = crate::message::Message::from_header(&mp, mem_pos, mem_len, header);
        assert_eq!(mess.number_mess, 0x0102_0304_0506_0708);
        assert_eq!(mess.connection_key(&mp), -16777211);
        assert_eq!(mess.listener_topic_key, 7);
        assert!(mess.at_least_once_delivery());

        // The payload's own length field says more than the frame holds.
        let mut overruns = message_frame(payload);
        overruns[21..25].copy_from_slice(&(payload.len() as u32 + 1).to_be_bytes());
        let (n, outcome) = st.feed(&overruns, &mp);
        assert_eq!((n, outcome), (overruns.len(), FeedOutcome::Shutdown));
        assert!(!st.has_in_progress_alloc());
        assert_eq!(mess.get_data(&mp, &mut Vec::new(), &mut Vec::new()), Some(payload.len()));
    }

    #[test]
    fn feed_rejects_zero_and_too_large_length() {
        struct MaxSizeGuard(usize);
        impl Drop for MaxSizeGuard {
            fn drop(&mut self) {
                settings::set_max_message_size(self.0);
            }
        }

        let mp = mp();
        let mut st = FrameReadState::new();
        let (n, o) = st.feed(&0u32.to_be_bytes(), &mp);
        assert_eq!(n, 4);
        assert_eq!(o, FeedOutcome::Shutdown);

        let _lock = settings::test_limits_lock();
        let _guard = MaxSizeGuard(settings::max_message_size());
        assert!(settings::set_max_message_size(64));

        let body_len: usize = 80;
        let num: u64 = 0x0102_0304_0506_0708;
        let mut oversized = Vec::with_capacity(4 + body_len);
        oversized.extend_from_slice(&(body_len as u32).to_be_bytes());
        oversized.extend_from_slice(&num.to_be_bytes());
        oversized.resize(4 + body_len, 0xAB);

        let next_payload = b"next_ok";
        let next_frame = message_frame(next_payload);
        let mut combined = oversized.clone();
        combined.extend_from_slice(&next_frame);

        // Single buffer containing oversized frame + subsequent valid frame.
        let mut st = FrameReadState::new();
        let (n, o) = st.feed(&combined, &mp);
        assert_eq!(n, oversized.len());
        assert_eq!(o, FeedOutcome::TooLarge { number_mess: num });
        assert!(!st.has_in_progress_alloc());

        let (n_next, o_next) = st.feed(&combined[n..], &mp);
        assert_eq!(n_next, next_frame.len());
        match o_next {
            FeedOutcome::Frame { mem_pos, mem_len, .. } => {
                assert_eq!(read_from_mp(&mp, mem_pos, mem_len), next_frame[4..]);
            }
            other => panic!("expected next frame after skip, got {:?}", other),
        }

        // Split across chunks: 4B length, 3B + 5B of message number, 40B body, then 32B tail + next frame.
        let mut st = FrameReadState::new();
        let (n1, o1) = st.feed(&combined[..4], &mp);
        assert_eq!((n1, o1), (4, FeedOutcome::NeedMore));
        assert!(!st.has_in_progress_alloc());

        let (n2, o2) = st.feed(&combined[4..7], &mp);
        assert_eq!((n2, o2), (3, FeedOutcome::NeedMore));
        assert!(!st.has_in_progress_alloc());

        let (n3, o3) = st.feed(&combined[7..12], &mp);
        assert_eq!((n3, o3), (5, FeedOutcome::NeedMore));
        assert!(!st.has_in_progress_alloc());

        let (n4, o4) = st.feed(&combined[12..52], &mp);
        assert_eq!((n4, o4), (40, FeedOutcome::NeedMore));
        assert!(!st.has_in_progress_alloc());

        let (n5, o5) = st.feed(&combined[52..], &mp);
        assert_eq!(n5, 32);
        assert_eq!(o5, FeedOutcome::TooLarge { number_mess: num });
        assert!(!st.has_in_progress_alloc());

        let (n6, o6) = st.feed(&combined[52 + n5..], &mp);
        assert_eq!(n6, next_frame.len());
        match o6 {
            FeedOutcome::Frame { mem_pos, mem_len, .. } => {
                assert_eq!(read_from_mp(&mp, mem_pos, mem_len), next_frame[4..]);
            }
            other => panic!("expected next frame after split skip, got {:?}", other),
        }
    }

    #[test]
    fn feed_abort_frees_partial_payload() {
        let mp = mp();
        let payload = vec![7u8; 32];
        let msg = message_frame(&payload);
        let mut st = FrameReadState::new();
        let (_n, o) = st.feed(&msg[..10], &mp);
        assert_eq!(o, FeedOutcome::NeedMore);
        assert!(st.has_in_progress_alloc());
        st.abort(&mp);
        assert!(!st.has_in_progress_alloc());
        // Subsequent full frame still allocates.
        let (n, o) = st.feed(&msg, &mp);
        assert_eq!(n, msg.len());
        match o {
            FeedOutcome::Frame { mem_len, .. } => assert_eq!(mem_len, msg.len() - 4),
            other => panic!("{:?}", other),
        }
    }
}