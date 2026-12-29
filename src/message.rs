#[cfg(test)]
use crate::bytestream;
use crate::mempool::Mempool;
use crate::settings;
use crate::{bytestream::FeedRefused, print_error};
use std::cell::{Cell, RefCell};
#[cfg(test)]
use std::io::Read;
use std::io::Write;
use std::sync::Mutex;

/// Test probe: [`Message::take_data_result`] calls that returned with the message not freed.
#[cfg(test)]
static TAKES_LEFT_TO_DROP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub(crate) const COMPRESS: u8 = 0x01;
pub(crate) const AT_LEAST_ONCE_DELIVERY: u8 = 0x02;

/// Wire header: u64 number + i32 connection_key + i32 topic_key + u8 flags.
pub(crate) const HEADER_LEN: usize = 8 + 4 + 4 + 1;
const PAYLOAD_LEN_SIZE: usize = std::mem::size_of::<u32>();
/// Wire header followed by the u32 payload length inside a mempool allocation.
pub(crate) const FRAME_PREFIX_LEN: usize = HEADER_LEN + PAYLOAD_LEN_SIZE;
const _: () = assert!(FRAME_PREFIX_LEN == 21);
/// Offset of `connection_key` in the framed body.
const CONNECTION_KEY_POS: usize = 8;

/// Reason a listener rejected/dropped a frame during decode or header check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameDropReason {
    DecodeError,
    TooLarge,
    InvalidFrame,
}

/// The header of a framed message, read from its frame once: by the reader, under the take of
/// the pool that wrote the frame's last bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub number_mess: u64,
    pub connection_key: i32,
    pub listener_topic_key: i32,
    pub flags: u8,
    pub payload_len: u32,
}

impl FrameHeader {
    /// Parses the 21-byte frame prefix and verifies `payload_len` fits within `mem_alloc_length`.
    pub(crate) fn from_prefix_bytes(
        buf: &[u8; FRAME_PREFIX_LEN],
        mem_alloc_length: usize,
    ) -> Result<Self, FeedRefused> {
        let number_mess = u64::from_be_bytes(buf[0..8].try_into().unwrap());
        let connection_key = i32::from_be_bytes(buf[8..12].try_into().unwrap());
        let listener_topic_key = i32::from_be_bytes(buf[12..16].try_into().unwrap());
        let flags = buf[16];
        let payload_len = u32::from_be_bytes(buf[17..21].try_into().unwrap());
        // Saturating: a length near `u32::MAX` overflows on a 32-bit target, and is an overrun.
        let need = FRAME_PREFIX_LEN.saturating_add(payload_len as usize);
        if need > mem_alloc_length {
            return Err(FeedRefused::PayloadOverrunsAlloc {
                need,
                have: mem_alloc_length,
            });
        }
        Ok(FrameHeader {
            number_mess,
            connection_key,
            listener_topic_key,
            flags,
            payload_len,
        })
    }

    /// The header of the frame at `mem_alloc_pos`, `mem_alloc_length` long. The caller leaves
    /// room for it: the reader refuses a shorter frame before an allocation. `Err` when the
    /// payload overruns the frame: the frame is freed by the read, its line goes to the caller,
    /// which logs it once it holds no pool lock.
    pub(crate) fn read(
        mp: &mut Mempool,
        mem_alloc_pos: usize,
        mem_alloc_length: usize,
    ) -> Result<Self, FeedRefused> {
        let mut buf = [0u8; FRAME_PREFIX_LEN];
        mp.read_data(mem_alloc_pos, &mut buf);
        match Self::from_prefix_bytes(&buf, mem_alloc_length) {
            Ok(header) => Ok(header),
            // Freed under the pool lock the header was read with.
            Err(refused) => {
                mp.free(mem_alloc_pos, mem_alloc_length);
                Err(refused)
            }
        }
    }
}

impl FrameDropReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DecodeError => "decode error",
            Self::TooLarge => "payload exceeds listener max_message_size",
            Self::InvalidFrame => "invalid frame",
        }
    }
}

/// Uncompressed framed message body size for a raw application payload
/// (what the bytestream `u32` length header carries — excludes that outer length itself).
/// [`Message::new`] only uses compressed bytes when strictly smaller than the raw payload,
/// so the encoded wire body never exceeds this size.
pub fn framed_body_size_raw(payload_len: usize) -> usize {
    HEADER_LEN
        .saturating_add(std::mem::size_of::<u32>())
        .saturating_add(payload_len)
}

/// `true` if an uncompressed encoding of `payload_len` would exceed `max_msg_size`.
pub(crate) fn payload_exceeds_max_message_size_with(
    payload_len: usize,
    max_msg_size: usize,
) -> bool {
    let body = framed_body_size_raw(payload_len);
    body == 0 || body > max_msg_size
}

/// Location and header metadata needed to decode a frame from a `Mempool`.
#[derive(Clone, Copy)]
pub(crate) struct FramePlace {
    pub(crate) mem_alloc_pos: usize,
    pub(crate) mem_alloc_length: usize,
    pub(crate) flags: u8,
    pub(crate) payload_len: u32,
}

pub struct Message {
    pub number_mess: u64,
    /// `connection_key` of the frame, read with its header when the message was built.
    connection_key: i32,
    pub listener_topic_key: i32,
    flags: u8,
    /// Encoded payload length validated by [`FrameHeader::read`] or written by [`Self::new_prepared`].
    payload_len: u32,
    mem_alloc_pos: usize,
    mem_alloc_length: usize,
    freed: Cell<bool>,
}

impl Drop for Message {
    fn drop(&mut self) {
        debug_assert!(
            self.freed.get() || self.mem_alloc_length == 0 || std::thread::panicking(),
            "Message dropped without calling free(&mempool) (alloc pos={}, len={})",
            self.mem_alloc_pos,
            self.mem_alloc_length,
        );
    }
}

impl Message {
    /// Encode `data` into the mempool. Returns `None` if the mempool lock fails (no number
    /// should be committed by the caller in that case).
    pub fn new(
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        listener_topic_key: i32,
        number_mess: u64,
        data: &[u8],
        at_least_once_delivery: bool,
    ) -> Option<Message> {
        Self::new_prepared(
            mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            data,
            Self::compress_if_worth(data).as_deref(),
            at_least_once_delivery,
        )
    }

    /// `data` compressed when that pays ([`settings::compress_threshold`]), `None` to send it
    /// raw. Costs no lock: callers on a hot path run it before they take one.
    pub(crate) fn compress_if_worth(data: &[u8]) -> Option<CompressedBuf> {
        if data.len() <= settings::compress_threshold() {
            return None;
        }
        compress(data).filter(|compressed| compressed.len() < data.len())
    }

    /// [`Self::new`] with the payload already compressed by [`Self::compress_if_worth`].
    pub fn new_prepared(
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        listener_topic_key: i32,
        number_mess: u64,
        data: &[u8],
        cdata: Option<&[u8]>,
        at_least_once_delivery: bool,
    ) -> Option<Message> {
        let mut flags = 0;
        if at_least_once_delivery {
            flags |= AT_LEAST_ONCE_DELIVERY;
        }
        let payload = match cdata {
            Some(cdata) => {
                flags |= COMPRESS;
                cdata
            }
            None => data,
        };
        let mess_size = FRAME_PREFIX_LEN + payload.len();
        let Ok(mut mp) = mempool.lock() else {
            print_error!("Message::new: mempool lock poisoned");
            return None;
        };
        let (mem_alloc_pos, mem_alloc_length) = mp.alloc(mess_size);
        let payload_len = payload.len() as u32;
        let mut header = [0u8; FRAME_PREFIX_LEN];
        header[0..8].copy_from_slice(&number_mess.to_be_bytes());
        header[8..12].copy_from_slice(&connection_key.to_be_bytes());
        header[12..16].copy_from_slice(&listener_topic_key.to_be_bytes());
        header[16] = flags;
        header[17..21].copy_from_slice(&payload_len.to_be_bytes());
        mp.write_data(mem_alloc_pos, &header);
        mp.write_data(mem_alloc_pos + FRAME_PREFIX_LEN, payload);
        drop(mp);
        Some(Message {
            number_mess,
            connection_key,
            listener_topic_key,
            flags,
            payload_len,
            mem_alloc_pos,
            mem_alloc_length,
            freed: Cell::new(false),
        })
    }

    pub fn free(&self, mempool: &Mutex<Mempool>) {
        self.free_inner(mempool);
    }

    fn free_inner(&self, mempool: &Mutex<Mempool>) {
        if self.freed.get() || self.mem_alloc_length == 0 {
            self.freed.set(true);
            return;
        }
        // If the lock is poisoned, `freed` stays `false`: caller/retry can try again.
        if let Ok(mut mp) = mempool.lock() {
            self.free_locked(&mut mp);
        }
    }

    /// `self` is over once this returns: its allocation is back in `mp` or it never had one.
    pub(crate) fn free_locked(&self, mp: &mut Mempool) {
        if self.freed.get() {
            return;
        }
        if self.mem_alloc_length != 0 {
            mp.free(self.mem_alloc_pos, self.mem_alloc_length);
        }
        self.freed.set(true);
    }

    /// [`Self::free`] for a batch, under one take of `mempool`. The batch is empty afterwards.
    /// Every message in `msgs` must belong to `mempool`.
    pub fn free_all(msgs: &mut Vec<Message>, mempool: &Mutex<Mempool>) {
        if msgs.is_empty() {
            return;
        }
        if let Ok(mut mp) = mempool.lock() {
            for mess in msgs.iter() {
                mess.free_locked(&mut mp);
            }
        }
        msgs.clear();
    }

    /// Build a message from a complete bytestream payload already in `mempool`.
    /// On error the allocation is freed.
    pub fn from_alloc(
        mempool: &Mutex<Mempool>,
        mem_alloc_pos: usize,
        mem_alloc_length: usize,
    ) -> Option<Message> {
        if mem_alloc_length < HEADER_LEN + std::mem::size_of::<u32>() {
            print_error!(&format!(
                "message too short: {} (min {})",
                mem_alloc_length,
                HEADER_LEN + std::mem::size_of::<u32>()
            ));
            if let Ok(mut mp) = mempool.lock() {
                mp.free(mem_alloc_pos, mem_alloc_length);
            }
            return None;
        }
        let mut mp = mempool.lock().ok()?;
        let header = match FrameHeader::read(&mut mp, mem_alloc_pos, mem_alloc_length) {
            Ok(header) => header,
            // The frame is freed by the read; the line goes out with the pool let go.
            Err(refused) => {
                let line = refused.log_line();
                drop(mp);
                print_error!(&line);
                return None;
            }
        };
        Some(Self::from_header(mem_alloc_pos, mem_alloc_length, header))
    }

    /// A message from a frame whose header was read together with the frame
    /// ([`FrameHeader::read`], by the reader, under its own take of the pool): the pool is
    /// not taken for it again.
    pub fn from_header(
        mem_alloc_pos: usize,
        mem_alloc_length: usize,
        header: FrameHeader,
    ) -> Message {
        Message {
            number_mess: header.number_mess,
            connection_key: header.connection_key,
            listener_topic_key: header.listener_topic_key,
            flags: header.flags,
            payload_len: header.payload_len,
            mem_alloc_pos,
            mem_alloc_length,
            freed: Cell::new(false),
        }
    }

    /// Decodes one length-prefixed wire frame already in memory under a held `mempool` lock.
    /// Returns `None` on invalid length, short/truncated frame, or header overrun without
    /// allocating or logging under the lock.
    pub(crate) fn from_wire_slice_locked(
        mp: &mut Mempool,
        bytes: &[u8],
        max_msg_size: usize,
    ) -> Option<Message> {
        let prefix_len = std::mem::size_of::<u32>();
        if bytes.len() < prefix_len {
            return None;
        }
        let msg_len = u32::from_be_bytes(bytes[..prefix_len].try_into().ok()?) as usize;
        if msg_len < FRAME_PREFIX_LEN || msg_len > max_msg_size {
            return None;
        }
        let rest = &bytes[prefix_len..];
        if rest.len() < msg_len {
            return None;
        }
        let body = &rest[..msg_len];
        let prefix: &[u8; FRAME_PREFIX_LEN] = body[..FRAME_PREFIX_LEN].try_into().ok()?;
        let header = FrameHeader::from_prefix_bytes(prefix, msg_len).ok()?;
        let (mem_alloc_pos, mem_alloc_length) = mp.alloc(msg_len);
        assert_eq!(msg_len, mem_alloc_length);
        mp.write_data(mem_alloc_pos, body);
        Some(Self::from_header(mem_alloc_pos, mem_alloc_length, header))
    }

    #[cfg(test)]
    pub fn from_stream<T>(
        mempool: &Mutex<Mempool>,
        stream: &mut T,
        is_shutdown: &mut bool,
    ) -> Option<Message>
    where
        T: Read,
    {
        let (mem_alloc_pos, mem_alloc_length, is_shutdown_) =
            bytestream::read_stream(stream, mempool);
        if mem_alloc_length == 0 {
            *is_shutdown = is_shutdown_;
            return None;
        }
        match Message::from_alloc(mempool, mem_alloc_pos, mem_alloc_length) {
            Some(m) => Some(m),
            None => {
                *is_shutdown = true;
                None
            }
        }
    }
    #[cfg(test)]
    pub fn to_stream<T>(&self, mempool: &Mutex<Mempool>, stream: &mut T) -> bool
    where
        T: Write,
    {
        bytestream::write_stream(stream, self.mem_alloc_pos, self.mem_alloc_length, mempool)
    }

    /// Same as [`Self::to_stream`], but the header carries the peer's wire keys instead of the
    /// local ones (a listener on an isolated store numbers senders and topics by its own store).
    pub fn to_stream_with_keys<T>(
        &self,
        mempool: &Mutex<Mempool>,
        stream: &mut T,
        connection_key: i32,
        listener_topic_key: i32,
    ) -> bool
    where
        T: Write,
    {
        match self.wire_frame(mempool, Some((connection_key, listener_topic_key))) {
            Some(frame) => stream.write_all(&frame).is_ok(),
            None => false,
        }
    }

    /// The framed message as bytes, what [`Self::to_stream_with_keys`] writes: the length
    /// prefix, then the payload copied out of the mempool. The writer keeps a frame until the
    /// socket took all of it, so it is built apart from any stream. `None` when the mempool is
    /// poisoned.
    pub fn wire_frame(
        &self,
        mempool: &Mutex<Mempool>,
        keys: Option<(i32, i32)>,
    ) -> Option<Vec<u8>> {
        let mut frame = Vec::with_capacity(std::mem::size_of::<u32>() + self.mem_alloc_length);
        if self.append_wire_frame(mempool, keys, &mut frame) {
            Some(frame)
        } else {
            None
        }
    }

    /// Appends the framed message bytes (length prefix + payload, with optional peer wire keys)
    /// directly onto `out`, reusing its allocation. Returns `false` if the mempool is poisoned.
    pub fn append_wire_frame(
        &self,
        mempool: &Mutex<Mempool>,
        keys: Option<(i32, i32)>,
        out: &mut Vec<u8>,
    ) -> bool {
        let Ok(mut mp) = mempool.lock() else {
            return false;
        };
        self.append_wire_frame_locked(&mut mp, keys, out)
    }

    /// [`Self::append_wire_frame`] under a take of the pool the caller holds: the frames of
    /// a batch go out under one.
    pub fn append_wire_frame_locked(
        &self,
        mp: &mut Mempool,
        keys: Option<(i32, i32)>,
        out: &mut Vec<u8>,
    ) -> bool {
        let prefix_len = std::mem::size_of::<u32>();
        let start = out.len();
        let total = prefix_len + self.mem_alloc_length;
        out.reserve(total);
        out.extend_from_slice(&(self.mem_alloc_length as u32).to_be_bytes());
        let body_start = start + prefix_len;
        // The body is not zeroed first: the vector grows over the bytes as the mempool
        // hands them over.
        mp.read_data_into(self.mem_alloc_pos, self.mem_alloc_length, out);
        let body = &mut out[body_start..];
        if let Some((connection_key, listener_topic_key)) = keys {
            let key_len = std::mem::size_of::<i32>();
            body[CONNECTION_KEY_POS..CONNECTION_KEY_POS + key_len]
                .copy_from_slice(&connection_key.to_be_bytes());
            let topic_key_pos = CONNECTION_KEY_POS + key_len;
            body[topic_key_pos..topic_key_pos + key_len]
                .copy_from_slice(&listener_topic_key.to_be_bytes());
        }
        true
    }

    pub fn wire_body_len(&self) -> usize {
        self.mem_alloc_length
    }

    pub fn get_data(
        &self,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Option<usize> {
        self.get_data_result(mempool, out, scratch).ok()
    }

    pub fn get_data_result(
        &self,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        self.decode_result(false, mempool, out, scratch)
    }

    /// [`Self::get_data_result`] and [`Self::free`] under one take of `mempool`: the allocation
    /// is back in the pool by the time the payload is in `out` or is being decompressed.
    pub fn take_data_result(
        self,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        let decoded = self.decode_result(true, mempool, out, scratch);
        #[cfg(test)]
        if !self.freed.get() {
            TAKES_LEFT_TO_DROP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        decoded
    }

    /// `free`: the allocation goes back to the pool under the lock taken here, on every path
    /// that got as far as that lock. A path that did not leaves it to the message's own drop.
    fn decode_result(
        &self,
        free: bool,
        mempool: &Mutex<Mempool>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        let place = FramePlace {
            mem_alloc_pos: self.mem_alloc_pos,
            mem_alloc_length: self.mem_alloc_length,
            flags: self.flags,
            payload_len: self.payload_len,
        };
        if free {
            Self::decode_in_pool(
                mempool,
                place,
                Some(&mut |mp| self.free_locked(mp)),
                out,
                scratch,
            )
        } else {
            Self::decode_in_pool(mempool, place, None, out, scratch)
        }
    }

    /// The payload of the frame at `place.mem_alloc_pos`, `place.mem_alloc_length` long in the pool
    /// behind `mempool`, which is taken here: [`Message::decode_result`] with the fields of a
    /// message or of a frame queued without one (`listener::QueuedMessage`). `payload_len` was read
    /// once by [`FrameHeader::read`] (or written by [`Self::new_prepared`]) and is not re-read from
    /// the pool. `out` gets the payload, compressed or not. `free` gives the frame back to the
    /// pool under that lock, on every path from here on; the lock is let go before a refusal is
    /// reported or a compressed payload is unpacked: the log callback may go back into a sender
    /// that takes the same pool.
    pub(crate) fn decode_in_pool(
        mempool: &Mutex<Mempool>,
        place: FramePlace,
        mut free: Option<&mut dyn FnMut(&mut Mempool)>,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<usize, FrameDropReason> {
        let FramePlace {
            mem_alloc_pos,
            mem_alloc_length,
            flags,
            payload_len,
        } = place;
        let shorter_than_header = mem_alloc_length < FRAME_PREFIX_LEN;
        let data_len = payload_len as usize;
        // Saturating: a length near `u32::MAX` overflows on a 32-bit target, and is an overrun.
        let payload_end = FRAME_PREFIX_LEN.saturating_add(data_len);
        let compressed = flags & COMPRESS > 0;
        let Ok(mut guard) = mempool.lock() else {
            return Err(FrameDropReason::DecodeError);
        };
        let mp = &mut *guard;
        if shorter_than_header || payload_end > mem_alloc_length {
            if let Some(free) = free.as_mut() {
                free(mp);
            }
            drop(guard);
            if shorter_than_header {
                print_error!("get_data: alloc shorter than header+len");
            } else {
                print_error!("get_data: payload overruns alloc");
            }
            return Err(FrameDropReason::InvalidFrame);
        }
        let payload_off = mem_alloc_pos + FRAME_PREFIX_LEN;
        if compressed {
            scratch.clear();
            mp.read_data_into(payload_off, data_len, scratch);
            if let Some(free) = free.as_mut() {
                free(mp);
            }
            drop(guard);
            // Vec as Write appends; leftover bytes would leak into the callback length.
            decompress_into(&scratch[..data_len], out, settings::max_message_size())
        } else {
            // Appended to the cleared `out`, not `resize`d: the grown bytes would only be
            // zeroed to be written over at once.
            out.clear();
            mp.read_data_into(payload_off, data_len, out);
            if let Some(free) = free.as_mut() {
                free(mp);
            }
            Ok(data_len)
        }
    }

    pub fn at_least_once_delivery(&self) -> bool {
        self.flags & AT_LEAST_ONCE_DELIVERY > 0
    }
    #[cfg(test)]
    fn is_compressed(&self) -> bool {
        self.flags & COMPRESS > 0
    }
    /// The flags and the place of the frame's bytes: for a frame queued without the message
    /// (`listener::QueuedMessage`, tests).
    #[cfg(test)]
    pub(crate) fn frame_place(&self) -> (u8, usize, usize, u32) {
        (
            self.flags,
            self.mem_alloc_pos,
            self.mem_alloc_length,
            self.payload_len,
        )
    }
    /// The key read from the header when the message was built. `mempool` is not locked for it.
    pub fn connection_key(&self, _mempool: &Mutex<Mempool>) -> i32 {
        self.connection_key
    }
}

#[cfg(test)]
fn data_pos() -> usize {
    let number_mess_pos = 0;
    let number_mess_len = std::mem::size_of::<u64>();
    let connection_key_pos = number_mess_pos + number_mess_len;
    let connection_key_len = std::mem::size_of::<u32>();
    let listener_topic_key_pos = connection_key_pos + connection_key_len;
    let listener_topic_key_len = std::mem::size_of::<u32>();
    let flags_pos = listener_topic_key_pos + listener_topic_key_len;
    let flags_len = std::mem::size_of::<u8>();
    flags_pos + flags_len
}

thread_local! {
    static ZSTD_COMPRESSOR: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static ZSTD_COMPRESS_BUF: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    static ZSTD_DECODER: RefCell<Option<zstd::stream::raw::Decoder<'static>>> = const { RefCell::new(None) };
}

/// Reusable thread-local buffer holding compressed payload bytes. Returned to
/// `ZSTD_COMPRESS_BUF` on drop so `send_to`/`send_all` avoid reallocating per message
/// and never hold a `RefCell` borrow across locks or user callbacks.
pub(crate) struct CompressedBuf {
    buf: Vec<u8>,
    limit: usize,
}

impl std::ops::Deref for CompressedBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for CompressedBuf {
    fn drop(&mut self) {
        let mut buf = std::mem::take(&mut self.buf);
        buf.clear();
        // Keep up to `max(limit, LISTENER_DECODE_BUFFER_KEEP)` without thrashing when
        // steady-state payloads exceed the 1 MiB default `compress_threshold`; shrink only
        // after a true burst more than 2x larger than the current keep target.
        let keep = self.limit.max(settings::LISTENER_DECODE_BUFFER_KEEP);
        if buf.capacity() > keep.saturating_mul(2) {
            buf.shrink_to(keep);
        }
        ZSTD_COMPRESS_BUF.with(|cell| {
            let prev = cell.take();
            if buf.capacity() >= prev.capacity() {
                cell.set(buf);
            } else {
                cell.set(prev);
            }
        });
    }
}

struct LimitedVec<'a> {
    vec: &'a mut Vec<u8>,
    limit: usize,
}

// Safety: `capacity()` is clamped to `self.vec.capacity().min(self.limit)`,
// so it never exceeds `self.vec.capacity()`, and `filled_until` delegates directly to `Vec::set_len`.
unsafe impl zstd::zstd_safe::WriteBuf for LimitedVec<'_> {
    fn as_slice(&self) -> &[u8] {
        self.vec.as_slice()
    }

    fn capacity(&self) -> usize {
        self.vec.capacity().min(self.limit)
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.vec.as_mut_ptr()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        self.vec.set_len(n);
    }
}

enum DecompressError {
    Init(std::io::Error),
    Decode(std::io::Error),
    TooLarge(usize),
}

fn decompress_into(
    src: &[u8],
    out: &mut Vec<u8>,
    max_payload: usize,
) -> Result<usize, FrameDropReason> {
    use zstd::stream::raw::Operation;

    out.clear();
    let limit = max_payload.saturating_add(1);
    const MAX_DECOMPRESS_INIT_CAP: usize = 64 * 1024;
    let init_cap = match zstd::zstd_safe::get_frame_content_size(src) {
        Ok(Some(size)) => usize::try_from(size)
            .unwrap_or(MAX_DECOMPRESS_INIT_CAP)
            .min(MAX_DECOMPRESS_INIT_CAP),
        Ok(None) => MAX_DECOMPRESS_INIT_CAP,
        Err(_) => 0,
    }
    .min(limit);
    if out.capacity() < init_cap {
        out.reserve_exact(init_cap);
    }
    let result = ZSTD_DECODER.with(|cell| -> Result<usize, DecompressError> {
        let mut slot = cell.borrow_mut();
        let decoder = match slot.as_mut() {
            Some(d) => {
                d.reinit().map_err(DecompressError::Init)?;
                d
            }
            None => {
                let d = zstd::stream::raw::Decoder::new().map_err(DecompressError::Init)?;
                slot.insert(d)
            }
        };
        let mut input = zstd::stream::raw::InBuffer::around(src);
        let mut pos = 0usize;
        loop {
            let cap = out.capacity().min(limit);
            let prev_in = input.pos();
            let prev_out = pos;
            let hint = {
                let mut limited = LimitedVec { vec: out, limit };
                let mut output = zstd::stream::raw::OutBuffer::around_pos(&mut limited, pos);
                let res = decoder.run(&mut input, &mut output);
                pos = output.pos();
                res.map_err(DecompressError::Decode)?
            };
            if pos > max_payload {
                return Err(DecompressError::TooLarge(pos));
            }
            if hint == 0 {
                if input.pos() >= src.len() {
                    return Ok(pos);
                }
                // Concatenated zstd frames: keep decoding until all input is consumed.
                continue;
            }
            if pos == cap && (pos > 0 || input.pos() < src.len()) {
                let target = cap.saturating_mul(2).max(4096).min(limit);
                if target > cap {
                    out.reserve_exact(target - out.capacity());
                    continue;
                }
            }
            if input.pos() == prev_in && pos == prev_out {
                return Err(DecompressError::Decode(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated zstd frame",
                )));
            }
        }
    });
    match result {
        Ok(len) => Ok(len),
        Err(DecompressError::Init(err)) => {
            print_error!(format!(
                "decompress init error, dsz {}, err {}",
                src.len(),
                err
            ));
            Err(FrameDropReason::DecodeError)
        }
        Err(DecompressError::TooLarge(len)) => {
            print_error!(format!(
                "decompress error: payload exceeds max_message_size ({} > {})",
                len, max_payload
            ));
            out.clear();
            if out.capacity() > max_payload {
                out.shrink_to(max_payload);
            }
            Err(FrameDropReason::TooLarge)
        }
        Err(DecompressError::Decode(err)) => {
            print_error!(format!("decompress error, dsz {}, err {}", src.len(), err));
            out.clear();
            if out.capacity() > max_payload {
                out.shrink_to(max_payload);
            }
            Err(FrameDropReason::DecodeError)
        }
    }
}

enum CompressError {
    Init(std::io::Error),
    TooSmall,
    Code(usize),
}

fn compress(data: &[u8]) -> Option<CompressedBuf> {
    // Only a strictly smaller output is accepted, so cap `LimitedVec` at `data.len() - 1`.
    let limit = data.len().checked_sub(1)?;
    if limit == 0 {
        return None;
    }
    let mut out = CompressedBuf {
        buf: ZSTD_COMPRESS_BUF.with(|cell| cell.take()),
        limit,
    };
    out.buf.clear();
    if out.buf.capacity() < limit {
        out.buf.reserve_exact(limit);
    }
    let result = ZSTD_COMPRESSOR.with(|cell| -> Result<usize, CompressError> {
        let mut slot = cell.borrow_mut();
        let compressor = match slot.as_mut() {
            Some(c) => c,
            None => match zstd::bulk::Compressor::new(settings::DATA_COMPRESS_LEVEL) {
                Ok(c) => slot.insert(c),
                Err(err) => return Err(CompressError::Init(err)),
            },
        };
        let mut limited = LimitedVec {
            vec: &mut out.buf,
            limit,
        };
        match compressor.context_mut().compress2(&mut limited, data) {
            Ok(written) => Ok(written),
            Err(code) => {
                // zstd 0.13.3 does not reset the context on error, leaving the frame open.
                if compressor
                    .context_mut()
                    .reset(zstd::zstd_safe::ResetDirective::SessionOnly)
                    .is_err()
                {
                    *slot = None;
                }
                let is_too_small = unsafe {
                    zstd::zstd_safe::zstd_sys::ZSTD_getErrorCode(code)
                        == zstd::zstd_safe::zstd_sys::ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall
                };
                if is_too_small {
                    Err(CompressError::TooSmall)
                } else {
                    Err(CompressError::Code(code))
                }
            }
        }
    });
    match result {
        Ok(written) => {
            debug_assert_eq!(out.buf.len(), written);
            Some(out)
        }
        Err(CompressError::TooSmall) => None,
        Err(CompressError::Init(err)) => {
            print_error!(format!(
                "compress init error, dsz {}, err {}",
                data.len(),
                err
            ));
            None
        }
        Err(CompressError::Code(code)) => {
            print_error!(format!(
                "compress error, dsz {}, err {}",
                data.len(),
                zstd::zstd_safe::get_error_name(code)
            ));
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn roundtrip(
        connection_key: i32,
        listener_topic_key: i32,
        number_mess: u64,
        payload: &[u8],
        at_least_once: bool,
    ) -> (Message, Arc<Mutex<Mempool>>, Vec<u8>) {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(
            &mempool,
            connection_key,
            listener_topic_key,
            number_mess,
            payload,
            at_least_once,
        )
        .unwrap();

        let mut wire: Vec<u8> = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));

        let mut shutdown = false;
        let decoded = Message::from_stream(&mempool, &mut &wire[..], &mut shutdown)
            .expect("expected message");
        assert!(!shutdown);
        msg.free(&mempool);
        (decoded, mempool, wire)
    }

    #[test]
    fn new_to_stream_from_stream_roundtrip_small_uncompressed() {
        let payload = b"hello world";
        let (msg, msg_pool, _wire) = roundtrip(123, 7, 42, payload, false);
        assert_eq!(msg.number_mess, 42);
        assert_eq!(msg.listener_topic_key, 7);
        assert!(!msg.at_least_once_delivery());
        msg.free(&msg_pool);

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        // Rebuild the same wire but decode with a fresh mempool.
        let original = Message::new(&mempool, 123, 7, 42, payload, false).unwrap();
        let mut wire = Vec::new();
        assert!(original.to_stream(&mempool, &mut wire));

        let mut shutdown = false;
        let decoded =
            Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).expect("decoded");
        assert_eq!(decoded.connection_key(&mempool), 123);

        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let len = decoded.get_data(&mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..len], payload);
        original.free(&mempool);
        decoded.free(&mempool);
    }

    #[test]
    fn at_least_once_flag_roundtrips() {
        let payload = b"x";
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 1, 1, 1, payload, true).unwrap();
        assert!(msg.at_least_once_delivery());

        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        let mut shutdown = false;
        let decoded = Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).unwrap();
        assert!(decoded.at_least_once_delivery());
        msg.free(&mempool);
        decoded.free(&mempool);
    }

    #[test]
    fn connection_key_supports_negative_values() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, -123, 1, 1, b"abc", false).unwrap();
        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        let mut shutdown = false;
        let decoded = Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).unwrap();
        assert_eq!(decoded.connection_key(&mempool), -123);
        msg.free(&mempool);
        decoded.free(&mempool);
    }

    #[test]
    fn get_data_resizes_output_buffer() {
        let payload = b"this is a longer payload";
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 1, 1, 1, payload, false).unwrap();
        let mut out = vec![0u8; 1];
        let mut scratch = Vec::new();
        let len = msg.get_data(&mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(len, payload.len());
        assert_eq!(&out[..len], payload);
        msg.free(&mempool);
    }

    #[test]
    fn large_payload_roundtrips_with_or_without_compression() {
        let _lock = settings::test_limits_lock();
        // compress_threshold default is 1MB; use slightly above.
        let payload = vec![0u8; settings::compress_threshold() + 123];
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 55, 9, 77, &payload, true).unwrap();
        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));

        let mut shutdown = false;
        let decoded = Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).unwrap();
        assert_eq!(decoded.number_mess, 77);
        assert_eq!(decoded.listener_topic_key, 9);
        assert_eq!(decoded.connection_key(&mempool), 55);
        assert!(decoded.at_least_once_delivery());

        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let len = decoded.get_data(&mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(len, payload.len());
        assert_eq!(&out[..len], payload.as_slice());
        msg.free(&mempool);
        decoded.free(&mempool);
    }

    #[test]
    fn get_data_compressed_clears_output_before_decode() {
        let _lock = settings::test_limits_lock();
        let _restore_threshold = RestoreThreshold(settings::compress_threshold());
        assert!(settings::set_compress_threshold(32));
        let payload = vec![7u8; 2000];
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 1, 1, 1, &payload, false).unwrap();
        let mut out = vec![0xAAu8; 64];
        let mut scratch = Vec::new();
        let len = msg.get_data(&mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(len, payload.len());
        assert_eq!(&out[..len], payload.as_slice());
        msg.free(&mempool);
    }

    /// Gives the compress threshold back when the test ends, by an assertion or a panic.
    struct RestoreThreshold(usize);
    impl Drop for RestoreThreshold {
        fn drop(&mut self) {
            assert!(settings::set_compress_threshold(self.0));
        }
    }

    #[test]
    fn compress_threshold_change_affects_message_new() {
        let _lock = settings::test_limits_lock();
        let _restore_threshold = RestoreThreshold(settings::compress_threshold());
        let payload = vec![0u8; 2000];

        assert!(settings::set_compress_threshold(usize::MAX));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let raw = Message::new(&mempool, 1, 1, 1, &payload, false).unwrap();
        let mut wire_raw = Vec::new();
        assert!(raw.to_stream(&mempool, &mut wire_raw));

        assert!(settings::set_compress_threshold(100));
        let mempool2 = Arc::new(Mutex::new(Mempool::new()));
        let compressed = Message::new(&mempool2, 1, 1, 1, &payload, false).unwrap();
        let mut wire_c = Vec::new();
        assert!(compressed.to_stream(&mempool2, &mut wire_c));

        assert!(
            wire_c.len() < wire_raw.len(),
            "expected compressed wire {} < raw {}",
            wire_c.len(),
            wire_raw.len()
        );
        raw.free(&mempool);
        compressed.free(&mempool2);
    }

    /// A frame whose payload length overruns it: `from_alloc` frees the frame and reports
    /// the line with the pool let go, so the log callback may take the same pool.
    #[test]
    fn from_alloc_reports_an_overrunning_payload_without_the_pool_lock() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        struct RestoreLogCb;
        impl Drop for RestoreLogCb {
            fn drop(&mut self) {
                crate::log::clear_log_cb();
            }
        }
        static UNDER_LOCK: AtomicBool = AtomicBool::new(false);
        static LINES: AtomicUsize = AtomicUsize::new(0);
        extern "C" fn on_log(msg: *const i8, udata: *mut libc::c_void) {
            let line = unsafe { std::ffi::CStr::from_ptr(msg) }.to_string_lossy();
            if !line.contains("message payload overruns alloc") {
                return;
            }
            LINES.fetch_add(1, Ordering::SeqCst);
            // The line is logged on this thread, so a pool still taken here is taken by the read.
            if unsafe { &*(udata as *const Mutex<Mempool>) }
                .try_lock()
                .is_err()
            {
                UNDER_LOCK.store(true, Ordering::SeqCst);
            }
        }

        let _hook_lock = crate::log::test_log_hook_lock();
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        // The least frame a message has, its payload length pointing far past its end.
        let frame_len = HEADER_LEN + std::mem::size_of::<u32>();
        let (pos, _) = mempool.lock().unwrap().alloc(frame_len);
        {
            let mut mp = mempool.lock().unwrap();
            mp.write_data(pos, &[0u8; HEADER_LEN]);
            mp.write_num(pos + data_pos(), 9999u32);
        }
        crate::log::set_log_cb(
            Some(on_log),
            crate::UData(std::ptr::from_ref(mempool.as_ref()) as *mut libc::c_void),
        );
        let _restore = RestoreLogCb;

        let message = Message::from_alloc(&mempool, pos, frame_len);

        assert!(message.is_none());
        assert_eq!(
            LINES.load(Ordering::SeqCst),
            1,
            "the refusal is reported once"
        );
        assert!(
            !UNDER_LOCK.load(Ordering::SeqCst),
            "the line was logged with the pool taken"
        );
    }

    #[test]
    fn from_stream_rejects_truncated_payload() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        // length header claims 8 bytes but only header fragment — invalid short body.
        let mut wire: Vec<u8> = Vec::new();
        wire.extend_from_slice(&8u32.to_be_bytes());
        wire.extend_from_slice(&[0u8; 8]);
        let mut shutdown = false;
        assert!(Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).is_none());
    }

    #[test]
    fn free_is_idempotent_via_drop() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 1, 1, 1, b"abc", false).unwrap();
        msg.free(&mempool);
        // Drop must not double-free.
    }

    /// A batch is freed under one take of the pool; an empty batch and the drop of a freed
    /// batch take none, so they do not wait for a caller holding the pool.
    #[test]
    fn free_all_frees_the_batch_and_freed_messages_do_not_take_the_pool() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let freed = || mempool.lock().unwrap().debug_free_count();
        let before = freed();
        let mut msgs: Vec<Message> = (0..4)
            .map(|n| Message::new(&mempool, 1, 1, n, b"abc", false).unwrap())
            .collect();
        let one: Vec<Message> = vec![Message::new(&mempool, 1, 1, 4, b"abc", false).unwrap()];
        msgs[0].free(&mempool);
        Message::free_all(&mut msgs, &mempool);
        one[0].free(&mempool);
        assert!(msgs.is_empty());
        assert_eq!(
            freed(),
            before + 5,
            "every message once: the batch is freed, a freed one not twice"
        );

        let pool = mempool.clone();
        let (done, done_rx) = std::sync::mpsc::channel::<()>();
        let taken = mempool.lock().unwrap();
        std::thread::spawn(move || {
            drop(one);
            let mut empty: Vec<Message> = Vec::new();
            Message::free_all(&mut empty, &pool);
            done.send(()).unwrap();
        });
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .is_ok(),
            "free_all of an empty batch waited for the pool"
        );
        drop(taken);
    }

    #[test]
    fn incompressible_payload_at_limit_stays_uncompressed_and_within_limit() {
        let _lock = settings::test_limits_lock();
        let prev_max = settings::max_message_size();
        let _restore_threshold = RestoreThreshold(settings::compress_threshold());
        assert!(settings::set_max_message_size(65_536));
        assert!(settings::set_compress_threshold(512));

        let max_payload = 65_536 - framed_body_size_raw(0);
        // Deterministic pseudo-random (incompressible) bytes via xorshift64.
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let payload: Vec<u8> = (0..max_payload)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect();

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let msg = Message::new(&mempool, 1, 2, 3, &payload, true).unwrap();
        assert!(
            !msg.is_compressed(),
            "incompressible payload must not be stored compressed"
        );
        assert!(msg.wire_body_len() <= 65_536);

        let mut wire = Vec::new();
        assert!(msg.to_stream(&mempool, &mut wire));
        let mut shutdown = false;
        let decoded = Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).unwrap();
        assert!(!shutdown);
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let len = decoded.get_data(&mempool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..len], payload.as_slice());
        msg.free(&mempool);
        decoded.free(&mempool);

        assert!(settings::set_max_message_size(prev_max));
    }

    #[test]
    fn get_data_rejects_corrupt_and_oversized_zstd() {
        let _lock = settings::test_limits_lock();
        let prev_max = settings::max_message_size();
        assert!(settings::set_max_message_size(65_536));

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        // Build a synthetic wire frame with COMPRESS flag and custom payload bytes.
        let make_compressed_frame = |payload: &[u8]| -> Message {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_be_bytes());
            body.extend_from_slice(&1i32.to_be_bytes());
            body.extend_from_slice(&1i32.to_be_bytes());
            body.push(COMPRESS | AT_LEAST_ONCE_DELIVERY);
            body.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            body.extend_from_slice(payload);
            let mut wire = Vec::new();
            wire.extend_from_slice(&(body.len() as u32).to_be_bytes());
            wire.extend_from_slice(&body);
            let mut shutdown = false;
            Message::from_stream(&mempool, &mut &wire[..], &mut shutdown).unwrap()
        };

        // 1. Corrupt zstd stream -> None, no phantom 0-byte delivery.
        let corrupt = make_compressed_frame(b"not_zstd");
        let mut out = vec![0xAA; 16];
        let mut scratch = Vec::new();
        assert!(corrupt.get_data(&mempool, &mut out, &mut scratch).is_none());
        assert!(out.is_empty());

        // 2. Zstd bomb: small compressed frame expanding past max_message_size (64 KiB -> 256 KiB).
        let huge = vec![0u8; 256 * 1024];
        let compressed = zstd::stream::encode_all(huge.as_slice(), 3).unwrap();
        assert!(compressed.len() < 1024);
        let bomb = make_compressed_frame(&compressed);
        let mut out2 = Vec::new();
        assert!(bomb.get_data(&mempool, &mut out2, &mut scratch).is_none());
        assert!(out2.is_empty());
        assert!(out2.capacity() <= 65_536);
        corrupt.free(&mempool);
        bomb.free(&mempool);

        assert!(settings::set_max_message_size(prev_max));
    }

    /// `take_data_result` reads the payload out and frees the message's allocation under the pool
    /// lock it decoded with; a frame that fails the check is freed as well, and only once.
    #[test]
    fn take_data_result_frees_the_message_with_the_read_it_decodes_with() {
        let _lock = settings::test_limits_lock();
        let _restore_threshold = RestoreThreshold(settings::compress_threshold());
        assert!(settings::set_compress_threshold(32));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let raw = Message::new(&mempool, 3, 7, 1, b"raw payload", false).unwrap();
        let packed = Message::new(&mempool, 3, 7, 2, &[0x5Au8; 2048], false).unwrap();
        assert!(!raw.is_compressed());
        assert!(packed.is_compressed());
        let mut damaged = Message::new(&mempool, 3, 7, 3, b"damaged", false).unwrap();
        damaged.payload_len = u32::MAX;

        let before = mempool.lock().unwrap().debug_free_count();
        // `take_data_result` frees under the lock it read with: none of the three is left to the
        // message's own drop, which would be a second take of the pool for the same result.
        let left_before = TAKES_LEFT_TO_DROP.load(std::sync::atomic::Ordering::Relaxed);
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        let len = raw
            .take_data_result(&mempool, &mut out, &mut scratch)
            .expect("raw payload");
        assert_eq!(&out[..len], b"raw payload");
        out.extend_from_slice(b"left over from an earlier frame");
        let len = packed
            .take_data_result(&mempool, &mut out, &mut scratch)
            .expect("packed payload");
        assert_eq!(&out[..len], &[0x5Au8; 2048]);
        assert_eq!(
            out.len(),
            len,
            "nothing of the earlier frame stays in `out`"
        );
        assert!(damaged
            .take_data_result(&mempool, &mut out, &mut scratch)
            .is_err());
        assert_eq!(mempool.lock().unwrap().debug_free_count(), before + 3);
        assert_eq!(
            TAKES_LEFT_TO_DROP.load(std::sync::atomic::Ordering::Relaxed),
            left_before,
            "every message freed by its read, not by the drop after it"
        );

        let msg = Message::new(&mempool, 3, 7, 4, b"dropped", false).unwrap();
        msg.free(&mempool);
        assert_eq!(mempool.lock().unwrap().debug_free_count(), before + 4);
    }

    /// `take_data_result` lets the pool go before it reports a refusal: the log callback may go
    /// back into a sender that takes the same pool.
    #[test]
    fn take_data_result_reports_a_refusal_outside_the_pool_lock() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        static UNDER_LOCK: AtomicBool = AtomicBool::new(false);
        static LINES: AtomicUsize = AtomicUsize::new(0);
        thread_local! {
            // The log callback is global: lines of other tests come here from their threads.
            static OWN_THREAD: std::cell::Cell<Option<std::thread::ThreadId>> =
                const { std::cell::Cell::new(None) };
        }

        extern "C" fn on_log(msg: *const i8, udata: *mut libc::c_void) {
            if OWN_THREAD.with(|t| t.get()) != Some(std::thread::current().id()) {
                return;
            }
            let _line = unsafe { std::ffi::CStr::from_ptr(msg) }.to_string_lossy();
            LINES.fetch_add(1, Ordering::SeqCst);
            // The line is logged on this thread, so a pool still taken here is taken by the read.
            if unsafe { &*(udata as *const Mutex<Mempool>) }
                .try_lock()
                .is_err()
            {
                UNDER_LOCK.store(true, Ordering::SeqCst);
            }
        }
        struct RestoreLogCb;
        impl Drop for RestoreLogCb {
            fn drop(&mut self) {
                crate::log::clear_log_cb();
            }
        }

        // Both test locks, in the order of the tests that take both: the log hook first, the
        // limits second (the other order deadlocks with a test waiting for the hook lock).
        let _hook_lock = crate::log::test_log_hook_lock();
        let _limits = settings::test_limits_lock();
        let _restore_threshold = RestoreThreshold(settings::compress_threshold());
        assert!(settings::set_compress_threshold(32));
        OWN_THREAD.with(|t| t.set(Some(std::thread::current().id())));
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        crate::log::set_log_cb(
            Some(on_log),
            crate::UData(std::ptr::from_ref(&*mempool) as *mut libc::c_void),
        );
        let _restore = RestoreLogCb;

        // Three damaged messages: a payload length past its frame, a compressed one whose
        // bytes are not a zstd stream, and a frame shorter than its own header and length.
        let mut overrun = Message::new(&mempool, 3, 7, 1, b"overrun", false).unwrap();
        overrun.payload_len = u32::MAX;
        let not_zstd = Message::new(&mempool, 3, 7, 2, &[0x5Au8; 2048], false).unwrap();
        assert!(not_zstd.is_compressed());
        mempool.lock().unwrap().write_data(
            not_zstd.mem_alloc_pos + data_pos() + std::mem::size_of::<u32>(),
            &[0u8; 16],
        );
        let mut shorter = Message::new(&mempool, 3, 7, 3, b"shorter than told", false).unwrap();
        shorter.mem_alloc_length = 8;

        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        for damaged in [overrun, not_zstd, shorter] {
            assert!(damaged
                .take_data_result(&mempool, &mut out, &mut scratch)
                .is_err());
        }
        assert_eq!(
            LINES.load(Ordering::SeqCst),
            3,
            "each refusal is reported once"
        );
        assert!(
            !UNDER_LOCK.load(Ordering::SeqCst),
            "a line was logged while the pool was taken"
        );
    }

    #[test]
    fn frame_prefix_spanning_chunk_boundary_roundtrips() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let chunk = settings::MEMPOOL_CHUNK_SIZE_BYTE;
        let (a_pos, a_len, tail_pos, tail_len) = {
            let mut mp = mempool.lock().unwrap();
            let (a_pos, a_len) = mp.alloc(chunk - 10);
            let (b_pos, b_len) = mp.alloc(chunk - 1);
            let (c_pos, c_len) = mp.alloc(chunk - 1);
            mp.free(b_pos, b_len);
            mp.free(c_pos, c_len);
            // free_len = 2*chunk + 10 > 0.2 * 3*chunk + (chunk + 9), so defrag glues [chunk-10, 3*chunk).
            let (tmp_pos, tmp_len) = mp.alloc(chunk + 9);
            let (tail_pos, tail_len) = mp.alloc(chunk + 1);
            mp.free(tmp_pos, tmp_len);
            (a_pos, a_len, tail_pos, tail_len)
        };
        let payload = b"cross-chunk-payload";
        let msg = Message::new(&mempool, -42, 7, 123456789, payload, true).unwrap();
        assert!(
            msg.mem_alloc_pos < chunk && msg.mem_alloc_pos + FRAME_PREFIX_LEN > chunk,
            "prefix [{}, {}) should span chunk boundary {}",
            msg.mem_alloc_pos,
            msg.mem_alloc_pos + FRAME_PREFIX_LEN,
            chunk
        );
        let hdr = FrameHeader::read(
            &mut mempool.lock().unwrap(),
            msg.mem_alloc_pos,
            msg.mem_alloc_length,
        )
        .unwrap();
        assert_eq!(hdr.number_mess, 123456789);
        assert_eq!(hdr.connection_key, -42);
        assert_eq!(hdr.listener_topic_key, 7);
        assert_eq!(hdr.flags, AT_LEAST_ONCE_DELIVERY);
        assert_eq!(hdr.payload_len, payload.len() as u32);
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        let n = msg
            .take_data_result(&mempool, &mut out, &mut scratch)
            .unwrap();
        assert_eq!(n, payload.len());
        assert_eq!(out, payload);
        let mut mp = mempool.lock().unwrap();
        mp.free(a_pos, a_len);
        mp.free(tail_pos, tail_len);
    }

    #[test]
    fn take_data_result_uses_stored_payload_len_not_mempool_bytes() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let payload = b"payload-length-cached";
        let msg = Message::new(&mempool, 5, 9, 42, payload, false).unwrap();
        mempool
            .lock()
            .unwrap()
            .write_data(msg.mem_alloc_pos + HEADER_LEN, &u32::MAX.to_be_bytes());
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        msg.take_data_result(&mempool, &mut out, &mut scratch)
            .unwrap();
        assert_eq!(out, payload);
    }

    #[test]
    fn decompress_into_reuses_decoder_and_handles_concat_truncated_empty() {
        let payloads = [
            vec![b'a'; 128],
            vec![b'b'; 8192],
            (0..4096usize).map(|i| (i % 97) as u8).collect::<Vec<_>>(),
            vec![0u8; 64 * 1024],
            vec![b'z'; 64],
        ];
        let mut out = Vec::new();
        for p in &payloads {
            let compressed = compress(p).expect("compress should succeed");
            let n = decompress_into(&compressed, &mut out, 128 * 1024)
                .expect("decompress should succeed");
            assert_eq!(n, p.len());
            assert_eq!(&out[..n], p.as_slice());
        }

        // Concatenated zstd frames decode completely in a single call.
        let part1 = b"first-frame-".repeat(64);
        let part2 = b"second-frame-".repeat(96);
        let mut concat = compress(&part1).unwrap();
        concat.buf.extend_from_slice(&compress(&part2).unwrap());
        let n = decompress_into(&concat, &mut out, 128 * 1024)
            .expect("concatenated frames should decode");
        let mut expected = part1.clone();
        expected.extend_from_slice(&part2);
        assert_eq!(&out[..n], expected.as_slice());

        // Truncated frame is rejected and leaves no stale output; decoder recovers via reinit().
        let full = compress(&part1).unwrap();
        let trunc = &full[..full.len() / 2];
        assert_eq!(
            decompress_into(trunc, &mut out, 128 * 1024),
            Err(FrameDropReason::DecodeError)
        );
        assert!(out.is_empty());
        let n = decompress_into(&full, &mut out, 128 * 1024)
            .expect("decoder should recover after truncated frame");
        assert_eq!(&out[..n], part1.as_slice());

        // TooLarge is rejected and leaves no stale output; decoder recovers via reinit().
        assert_eq!(
            decompress_into(&full, &mut out, part1.len() - 1),
            Err(FrameDropReason::TooLarge)
        );
        assert!(out.is_empty());
        let n = decompress_into(&full, &mut out, 128 * 1024)
            .expect("decoder should recover after TooLarge");
        assert_eq!(&out[..n], part1.as_slice());

        // Empty compressed input is rejected; decoder recovers via reinit().
        assert_eq!(
            decompress_into(&[], &mut out, 128 * 1024),
            Err(FrameDropReason::DecodeError)
        );
        assert!(out.is_empty());
        let n = decompress_into(&full, &mut out, 128 * 1024)
            .expect("decoder should recover after empty input");
        assert_eq!(&out[..n], part1.as_slice());

        // Concatenated empty frame followed by non-empty frame grows from 0 capacity.
        let mut empty_then_hi = zstd::bulk::compress(&[], settings::DATA_COMPRESS_LEVEL).unwrap();
        empty_then_hi.extend_from_slice(
            &zstd::bulk::compress(b"hi", settings::DATA_COMPRESS_LEVEL).unwrap(),
        );
        let mut fresh = Vec::new();
        let n = decompress_into(&empty_then_hi, &mut fresh, 128 * 1024)
            .expect("concat starting with empty frame should decode");
        assert_eq!(&fresh[..n], b"hi");

        // Garbage 1 MiB input must not preallocate 4x src.len() before magic/header check.
        let garbage = vec![0xAAu8; 1024 * 1024];
        let mut garbage_out = Vec::new();
        assert_eq!(
            decompress_into(&garbage, &mut garbage_out, 4 * 1024 * 1024),
            Err(FrameDropReason::DecodeError)
        );
        assert_eq!(garbage_out.capacity(), 0);

        // Incompressible valid 1 MiB frame must not bloat output capacity to 4x src.len().
        let mut x = 0x1234_5678_9ABC_DEF0u64;
        let raw_1m: Vec<u8> = (0..(1024 * 1024))
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        let compressed_1m = zstd::bulk::compress(&raw_1m, settings::DATA_COMPRESS_LEVEL).unwrap();
        let mut out_1m = Vec::new();
        let n = decompress_into(&compressed_1m, &mut out_1m, 4 * 1024 * 1024)
            .expect("incompressible 1 MiB frame should decode");
        assert_eq!(n, raw_1m.len());
        assert_eq!(&out_1m[..n], raw_1m.as_slice());
        assert!(
            out_1m.capacity() <= raw_1m.len(),
            "unexpected capacity bloat: {}",
            out_1m.capacity()
        );
    }

    #[test]
    fn from_wire_slice_locked_validates_bounds_without_allocating_on_error() {
        let pool = Mutex::new(Mempool::new());
        let max_msg = 64 * 1024;
        let payload = vec![0x5Au8; 10_000];
        let src = Message::new(&pool, 7, 11, 42, &payload, true).unwrap();
        let valid = src.wire_frame(&pool, None).unwrap();
        src.free(&pool);

        let mut mp = pool.lock().unwrap();
        let free_before = mp.debug_free_len();
        let count_before = mp.debug_free_count();

        // Short length prefix, zero length, shorter than header, over limit, truncated body.
        assert!(Message::from_wire_slice_locked(&mut mp, &valid[..3], max_msg).is_none());
        assert!(Message::from_wire_slice_locked(&mut mp, &0u32.to_be_bytes(), max_msg).is_none());
        let mut short_hdr = vec![0u8; FRAME_PREFIX_LEN - 1];
        let mut short_frame = ((short_hdr.len()) as u32).to_be_bytes().to_vec();
        short_frame.append(&mut short_hdr);
        assert!(Message::from_wire_slice_locked(&mut mp, &short_frame, max_msg).is_none());
        assert!(Message::from_wire_slice_locked(&mut mp, &valid, FRAME_PREFIX_LEN).is_none());
        assert!(Message::from_wire_slice_locked(&mut mp, &valid, valid.len() - 5).is_none());
        assert!(
            Message::from_wire_slice_locked(&mut mp, &valid[..valid.len() - 1], max_msg).is_none()
        );

        // Header payload_len overruns frame length -> rejected without touching the pool.
        let mut overrun = valid.clone();
        overrun[4 + 17..4 + 21].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Message::from_wire_slice_locked(&mut mp, &overrun, max_msg).is_none());

        assert_eq!(mp.debug_free_len(), free_before);
        assert_eq!(mp.debug_free_count(), count_before);

        // Exact max_message_size boundary (`valid.len() - 4` is the frame body length).
        let exact = Message::from_wire_slice_locked(&mut mp, &valid, valid.len() - 4).unwrap();
        assert_eq!(exact.number_mess, 42);
        exact.free_locked(&mut mp);

        // Valid frame (including trailing bytes, matching `from_stream`).
        let mut with_tail = valid.clone();
        with_tail.extend_from_slice(b"tail");
        let decoded = Message::from_wire_slice_locked(&mut mp, &with_tail, max_msg).unwrap();
        assert_eq!(decoded.number_mess, 42);
        assert_eq!(decoded.listener_topic_key, 11);
        decoded.free_locked(&mut mp);
        drop(mp);

        // Payload matches byte-for-byte on roundtrip via `from_wire_slice_locked`.
        let decoded = {
            let mut mp = pool.lock().unwrap();
            Message::from_wire_slice_locked(&mut mp, &valid, max_msg).unwrap()
        };
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let n = decoded
            .take_data_result(&pool, &mut out, &mut scratch)
            .unwrap();
        assert_eq!(n, payload.len());
        assert_eq!(out, payload);
    }

    #[test]
    fn compress_if_worth_reuses_tls_buf_and_recovers_after_incompressible() {
        struct ThresholdGuard(usize);
        impl Drop for ThresholdGuard {
            fn drop(&mut self) {
                settings::set_compress_threshold(self.0);
            }
        }
        let _lock = settings::test_limits_lock();
        let _guard = ThresholdGuard(settings::compress_threshold());
        assert!(settings::set_compress_threshold(64));

        // Reset TLS buffer so this test observes deterministic capacities.
        ZSTD_COMPRESS_BUF.with(|cell| cell.set(Vec::new()));

        let compressible = vec![b'a'; 4096];
        let first = Message::compress_if_worth(&compressible).expect("compressible");
        let first_ptr = first.buf.as_ptr();
        let first_cap = first.buf.capacity();
        assert_eq!(first_cap, compressible.len() - 1);
        drop(first);

        let second = Message::compress_if_worth(&compressible).expect("compressible again");
        assert_eq!(second.buf.as_ptr(), first_ptr);
        assert_eq!(second.buf.capacity(), first_cap);
        drop(second);

        // Incompressible payload returns `None` and resets the zstd 0.13.3 context.
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let incompressible: Vec<u8> = (0..4096)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect();
        assert!(Message::compress_if_worth(&incompressible).is_none());

        // Subsequent compressible payload succeeds and roundtrips cleanly.
        let after = Message::compress_if_worth(&compressible).expect("recovered after TooSmall");
        let mut decoded = Vec::new();
        let n = decompress_into(&after, &mut decoded, compressible.len()).expect("decompress");
        assert_eq!(n, compressible.len());
        assert_eq!(decoded, compressible);
        drop(after);

        // Re-entrancy: taking a second buffer while the first is live works and keeps the larger.
        let outer = Message::compress_if_worth(&compressible).expect("outer");
        let small = vec![b'b'; 2048];
        let inner = Message::compress_if_worth(&small).expect("inner");
        drop(inner);
        drop(outer);
        ZSTD_COMPRESS_BUF.with(|cell| {
            let b = cell.take();
            assert!(b.capacity() >= compressible.len() - 1);
            cell.set(b);
        });

        // Steady-state payload slightly above `LISTENER_DECODE_BUFFER_KEEP` (default 1 MiB
        // threshold) keeps its buffer across calls without grow/shrink thrashing.
        let steady = vec![b'z'; settings::LISTENER_DECODE_BUFFER_KEEP + 4096];
        let s1 = Message::compress_if_worth(&steady).expect("steady 1");
        let s1_ptr = s1.buf.as_ptr();
        let s1_cap = s1.buf.capacity();
        assert_eq!(s1_cap, steady.len() - 1);
        drop(s1);
        let s2 = Message::compress_if_worth(&steady).expect("steady 2");
        assert_eq!(s2.buf.as_ptr(), s1_ptr);
        assert_eq!(s2.buf.capacity(), s1_cap);
        drop(s2);

        // Oversized burst (> 2x keep) shrinks back to `LISTENER_DECODE_BUFFER_KEEP` once a
        // smaller message is compressed.
        let burst = vec![b'z'; settings::LISTENER_DECODE_BUFFER_KEEP * 2 + 4096];
        let big = Message::compress_if_worth(&burst).expect("burst");
        assert!(big.buf.capacity() > settings::LISTENER_DECODE_BUFFER_KEEP * 2);
        drop(big);
        let small_after = Message::compress_if_worth(&compressible).expect("after burst");
        drop(small_after);
        ZSTD_COMPRESS_BUF.with(|cell| {
            let b = cell.take();
            assert_eq!(b.capacity(), settings::LISTENER_DECODE_BUFFER_KEEP);
            cell.set(b);
        });
    }
}
