//! Hello handshake: the first frame of every TCP connection, in both directions, always.
//!
//! Both frames have a fixed, known length, so a listener accepts or rejects a new connection by
//! the `u32` body-length prefix alone ([`hello_body_len_matches`]): no store access for foreign
//! traffic. Strings are UTF-8, zero-padded; after the first zero only zeros are allowed.
//!
//! | frame     | body (big-endian, like `message::`)                                                     | body len | frame len |
//! |-----------|------------------------------------------------------------------------------------------|----------|-----------|
//! | hello     | magic `LNRH`, version `u16`, proposed_key `i32`, name[64], topic[128], addr[64]          | 266      | 270       |
//! | hello-ack | magic `LNRA`, version `u16`, result `u8`, flags `u8`, key `i32`, name[64], addr[64], count `u16`, count × (key `i32`, topic[128]) | 142 + 132 × count | 146 + 132 × count |
//!
//! The hello-ack carries the listener's whole topic table, so its length depends on the
//! table: the reader takes the entry count from the fixed part and checks the length
//! against it ([`ack_topics_count`]).
//!
//! A ping/pong frame is the same frame in both directions: the sender writes it on an idle
//! connection, the listener answers with it. Its body is a magic only, 4 bytes ([`PING_BODY_LEN`]),
//! a length no data frame has (the shortest message body is 21 bytes), so the reader tells it by
//! the length prefix alone.

use std::fmt;

/// Max `unique_name` length in bytes.
pub const HELLO_NAME_LEN: usize = 64;
/// Max published listen address length in bytes.
pub const HELLO_ADDR_LEN: usize = 64;
/// Max topic name length in bytes.
pub const HELLO_TOPIC_LEN: usize = 128;
/// Max entries of a hello-ack topic table. The count is a `u16` on the wire; the bound keeps
/// a hostile peer from making the sender allocate (and wait) for a bogus length prefix.
pub const HELLO_ACK_TOPICS_MAX: usize = 4096;
pub const HELLO_VERSION: u16 = 1;

const MAGIC_HELLO: u32 = 0x4C4E_5248; // "LNRH"
const MAGIC_ACK: u32 = 0x4C4E_5241; // "LNRA"
const MAGIC_PING: u32 = 0x4C4E_5250; // "LNRP"
const LEN_PREFIX: usize = std::mem::size_of::<u32>();
const ACK_ENTRY_LEN: usize = std::mem::size_of::<i32>() + HELLO_TOPIC_LEN;
const ACK_FIXED_LEN: usize = 4 + 2 + 1 + 1 + 4 + HELLO_NAME_LEN + HELLO_ADDR_LEN + 2;

pub const HELLO_BODY_LEN: usize = 4 + 2 + 4 + HELLO_NAME_LEN + HELLO_TOPIC_LEN + HELLO_ADDR_LEN;
pub const HELLO_FRAME_LEN: usize = LEN_PREFIX + HELLO_BODY_LEN;
/// Body length of a hello-ack without topics (the fixed part, entry count included).
pub const HELLO_ACK_BODY_MIN_LEN: usize = ACK_FIXED_LEN;
pub const HELLO_ACK_FRAME_MIN_LEN: usize = LEN_PREFIX + HELLO_ACK_BODY_MIN_LEN;
pub const HELLO_ACK_BODY_MAX_LEN: usize = ack_body_len(HELLO_ACK_TOPICS_MAX);

/// Body length of a hello-ack with `topics` table entries.
pub const fn ack_body_len(topics: usize) -> usize {
    ACK_FIXED_LEN + topics * ACK_ENTRY_LEN
}

/// Frame length (length prefix included) of a hello-ack with `topics` table entries.
pub const fn ack_frame_len(topics: usize) -> usize {
    LEN_PREFIX + ack_body_len(topics)
}

/// Body length of a ping/pong frame: the magic, nothing else.
pub const PING_BODY_LEN: usize = LEN_PREFIX;

const fn ping_frame_bytes() -> [u8; LEN_PREFIX + PING_BODY_LEN] {
    let len = (PING_BODY_LEN as u32).to_be_bytes();
    let magic = MAGIC_PING.to_be_bytes();
    [
        len[0], len[1], len[2], len[3], magic[0], magic[1], magic[2], magic[3],
    ]
}

/// A whole ping/pong frame: `[u32 length = 4]["LNRP"]`.
pub const PING_FRAME: [u8; LEN_PREFIX + PING_BODY_LEN] = ping_frame_bytes();

/// The whole ping/pong frame, to write as it is.
pub fn ping_frame() -> &'static [u8] {
    &PING_FRAME
}

/// Whether the body of a frame of [`PING_BODY_LEN`] is the ping magic.
pub fn is_ping_body(body: &[u8]) -> bool {
    body == MAGIC_PING.to_be_bytes()
}

/// Number of table entries of a hello-ack with body length `body_len`; `None` when no valid
/// hello-ack has that length. Checked before anything is allocated for the frame.
pub fn ack_topics_count(body_len: usize) -> Option<usize> {
    if !(HELLO_ACK_BODY_MIN_LEN..=HELLO_ACK_BODY_MAX_LEN).contains(&body_len) {
        return None;
    }
    match (body_len - HELLO_ACK_BODY_MIN_LEN) % ACK_ENTRY_LEN {
        0 => Some((body_len - HELLO_ACK_BODY_MIN_LEN) / ACK_ENTRY_LEN),
        _ => None,
    }
}

/// `flags` bit of a hello-ack: the topic table did not fit and was cut at [`HELLO_ACK_TOPICS_MAX`].
pub const HELLO_FLAG_TOPICS_TRUNCATED: u8 = 0x01;

/// Result code of a hello-ack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum HelloResult {
    Ok = 0,
    BadVersion = 1,
    StoreError = 2,
    /// The hello itself is invalid (empty or malformed fields).
    Rejected = 3,
}

impl HelloResult {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Ok),
            1 => Some(Self::BadVersion),
            2 => Some(Self::StoreError),
            3 => Some(Self::Rejected),
            _ => None,
        }
    }
}

/// Why a hello frame was not encoded or not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HelloError {
    TooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },
    Empty(&'static str),
    BadLength {
        expected: usize,
        got: usize,
    },
    BadMagic,
    UnsupportedVersion(u16),
    BadResult(u8),
    BadFlags(u8),
    InvalidUtf8(&'static str),
    BytesAfterNul(&'static str),
}

impl fmt::Display for HelloError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLong { field, len, max } => {
                write!(f, "hello: {field} is {len} bytes, max {max}")
            }
            Self::Empty(field) => write!(f, "hello: {field} is empty"),
            Self::BadLength { expected, got } => {
                write!(f, "hello: frame length {got}, expected {expected}")
            }
            Self::BadMagic => write!(f, "hello: bad magic"),
            Self::UnsupportedVersion(v) => write!(f, "hello: unsupported version {v}"),
            Self::BadResult(v) => write!(f, "hello: unknown result code {v}"),
            Self::BadFlags(v) => write!(f, "hello: unknown flags {v:#04x}"),
            Self::InvalidUtf8(field) => write!(f, "hello: {field} is not valid UTF-8"),
            Self::BytesAfterNul(field) => {
                write!(f, "hello: {field} has bytes after the terminating zero")
            }
        }
    }
}

impl std::error::Error for HelloError {}

/// Body length carried by the first 4 bytes of a frame (0 when fewer than 4 bytes are readable).
pub fn body_len_prefix(frame: &[u8]) -> usize {
    let Some(prefix) = frame.get(..LEN_PREFIX) else {
        return 0;
    };
    u32::from_be_bytes(prefix.try_into().unwrap()) as usize
}

/// `true` when a body length is the one of a hello frame: the whole first-frame check.
#[inline]
#[cfg(test)]
pub fn hello_body_len_matches(body_len: usize) -> bool {
    body_len == HELLO_BODY_LEN
}

fn put_str(dst: &mut [u8], value: &str) {
    dst[..value.len()].copy_from_slice(value.as_bytes());
    dst[value.len()..].fill(0);
}

fn get_str<'a>(buf: &'a [u8], field: &'static str) -> Result<&'a str, HelloError> {
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    if buf[end..].iter().any(|&b| b != 0) {
        return Err(HelloError::BytesAfterNul(field));
    }
    std::str::from_utf8(&buf[..end]).map_err(|_| HelloError::InvalidUtf8(field))
}

fn check_field(
    value: &str,
    field: &'static str,
    max: usize,
    allow_empty: bool,
) -> Result<(), HelloError> {
    if value.is_empty() {
        return if allow_empty {
            Ok(())
        } else {
            Err(HelloError::Empty(field))
        };
    }
    if value.len() > max {
        return Err(HelloError::TooLong {
            field,
            len: value.len(),
            max,
        });
    }
    if value.as_bytes().contains(&0) {
        return Err(HelloError::BytesAfterNul(field));
    }
    Ok(())
}

/// Hello: the sender introduces itself on a new TCP connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    /// Key the sender kept from an earlier connection, for diagnostics only: the listener
    /// does not rely on it. It knows the sender by (name, topic) and answers with the
    /// authoritative key in the hello-ack.
    pub proposed_key: i32,
    name: [u8; HELLO_NAME_LEN],
    topic: [u8; HELLO_TOPIC_LEN],
    /// Published listen address of the sender; empty for a sender that accepts no connections.
    addr: [u8; HELLO_ADDR_LEN],
}

impl Hello {
    pub fn new(name: &str, topic: &str, addr: &str, proposed_key: i32) -> Result<Self, HelloError> {
        check_field(name, "name", HELLO_NAME_LEN, false)?;
        check_field(topic, "topic", HELLO_TOPIC_LEN, false)?;
        check_field(addr, "addr", HELLO_ADDR_LEN, true)?;
        let mut hello = Self {
            proposed_key,
            name: [0; HELLO_NAME_LEN],
            topic: [0; HELLO_TOPIC_LEN],
            addr: [0; HELLO_ADDR_LEN],
        };
        put_str(&mut hello.name, name);
        put_str(&mut hello.topic, topic);
        put_str(&mut hello.addr, addr);
        Ok(hello)
    }

    pub fn name(&self) -> &str {
        get_str(&self.name, "name").unwrap_or_default()
    }

    /// `source_topic` of the sender.
    pub fn topic(&self) -> &str {
        get_str(&self.topic, "topic").unwrap_or_default()
    }

    pub fn addr(&self) -> &str {
        get_str(&self.addr, "addr").unwrap_or_default()
    }

    /// Append the framed hello (length prefix included) to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.reserve(HELLO_FRAME_LEN);
        out.extend_from_slice(&(HELLO_BODY_LEN as u32).to_be_bytes());
        out.extend_from_slice(&MAGIC_HELLO.to_be_bytes());
        out.extend_from_slice(&HELLO_VERSION.to_be_bytes());
        out.extend_from_slice(&self.proposed_key.to_be_bytes());
        out.extend_from_slice(&self.name);
        out.extend_from_slice(&self.topic);
        out.extend_from_slice(&self.addr);
    }

    /// Parse exactly [`HELLO_FRAME_LEN`] bytes.
    pub fn decode(frame: &[u8]) -> Result<Self, HelloError> {
        if frame.len() != HELLO_FRAME_LEN {
            return Err(HelloError::BadLength {
                expected: HELLO_FRAME_LEN,
                got: frame.len(),
            });
        }
        let mut body = &frame[LEN_PREFIX..];
        if body[..4] != MAGIC_HELLO.to_be_bytes() {
            return Err(HelloError::BadMagic);
        }
        let version = u16::from_be_bytes(body[4..6].try_into().unwrap());
        if version != HELLO_VERSION {
            return Err(HelloError::UnsupportedVersion(version));
        }
        let proposed_key = i32::from_be_bytes(body[6..10].try_into().unwrap());
        body = &body[10..];
        let (name, rest) = body.split_at(HELLO_NAME_LEN);
        let (topic, rest) = rest.split_at(HELLO_TOPIC_LEN);
        let (addr, _) = rest.split_at(HELLO_ADDR_LEN);
        let name = get_str(name, "name")?;
        let topic = get_str(topic, "topic")?;
        let addr = get_str(addr, "addr")?;
        Self::new(name, topic, addr, proposed_key)
    }
}

/// hello-ack: the listener's answer on the same socket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HelloAck {
    pub result: HelloResult,
    /// The topic table did not fit into [`HELLO_ACK_TOPICS_MAX`].
    pub truncated: bool,
    /// Confirmed or newly assigned `connection_key` of the sender (meaningful for [`HelloResult::Ok`]).
    pub key: i32,
    name: [u8; HELLO_NAME_LEN],
    addr: [u8; HELLO_ADDR_LEN],
    /// `(topic key on this listener, topic name)` of every topic this listener accepts, in priority order.
    pub topics: Vec<(i32, String)>,
}

impl HelloAck {
    /// Ack without a topic table (any result).
    pub fn new(result: HelloResult) -> Self {
        Self {
            result,
            truncated: false,
            key: 0,
            name: [0; HELLO_NAME_LEN],
            addr: [0; HELLO_ADDR_LEN],
            topics: Vec::new(),
        }
    }

    /// Ack for an accepted hello.
    pub fn ok(key: i32, name: &str, addr: &str) -> Result<Self, HelloError> {
        check_field(name, "name", HELLO_NAME_LEN, false)?;
        check_field(addr, "addr", HELLO_ADDR_LEN, true)?;
        let mut ack = Self::new(HelloResult::Ok);
        ack.key = key;
        put_str(&mut ack.name, name);
        put_str(&mut ack.addr, addr);
        Ok(ack)
    }

    /// Append a topic; `false` (and nothing stored) when the table is already full.
    pub fn push_topic(&mut self, key: i32, topic: &str) -> bool {
        if self.topics.len() >= HELLO_ACK_TOPICS_MAX {
            self.truncated = true;
            return false;
        }
        self.topics.push((key, topic.to_owned()));
        true
    }

    /// Number of table entries carried by this ack.
    pub fn len(&self) -> usize {
        self.topics.len()
    }

    pub fn name(&self) -> &str {
        get_str(&self.name, "name").unwrap_or_default()
    }

    /// Published listen address of the listener; empty when it accepts no connections.
    #[cfg(test)]
    pub fn addr(&self) -> &str {
        get_str(&self.addr, "addr").unwrap_or_default()
    }

    /// Append the framed ack (length prefix included) to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        debug_assert!(self.topics.len() <= HELLO_ACK_TOPICS_MAX);
        out.reserve(ack_frame_len(self.topics.len()));
        out.extend_from_slice(&(ack_body_len(self.topics.len()) as u32).to_be_bytes());
        out.extend_from_slice(&MAGIC_ACK.to_be_bytes());
        out.extend_from_slice(&HELLO_VERSION.to_be_bytes());
        out.push(self.result as u8);
        out.push(if self.truncated {
            HELLO_FLAG_TOPICS_TRUNCATED
        } else {
            0
        });
        out.extend_from_slice(&self.key.to_be_bytes());
        out.extend_from_slice(&self.name);
        out.extend_from_slice(&self.addr);
        out.extend_from_slice(&(self.topics.len() as u16).to_be_bytes());
        let mut entry = [0u8; ACK_ENTRY_LEN];
        for (key, topic) in &self.topics {
            entry.fill(0);
            entry[..4].copy_from_slice(&key.to_be_bytes());
            put_str(&mut entry[4..], topic);
            out.extend_from_slice(&entry);
        }
    }

    /// Parse one whole hello-ack frame: its length prefix must match the entry count in the
    /// fixed part.
    pub fn decode(frame: &[u8]) -> Result<Self, HelloError> {
        let expected = if frame.len() < LEN_PREFIX {
            HELLO_ACK_FRAME_MIN_LEN
        } else {
            let Some(count) = ack_topics_count(body_len_prefix(frame)) else {
                return Err(HelloError::BadLength {
                    expected: HELLO_ACK_FRAME_MIN_LEN,
                    got: frame.len(),
                });
            };
            ack_frame_len(count)
        };
        if frame.len() != expected {
            return Err(HelloError::BadLength {
                expected,
                got: frame.len(),
            });
        }
        let mut body = &frame[LEN_PREFIX..];
        if body[..4] != MAGIC_ACK.to_be_bytes() {
            return Err(HelloError::BadMagic);
        }
        let version = u16::from_be_bytes(body[4..6].try_into().unwrap());
        if version != HELLO_VERSION {
            return Err(HelloError::UnsupportedVersion(version));
        }
        let Some(result) = HelloResult::from_u8(body[6]) else {
            return Err(HelloError::BadResult(body[6]));
        };
        if body[7] & !HELLO_FLAG_TOPICS_TRUNCATED != 0 {
            return Err(HelloError::BadFlags(body[7]));
        }
        let truncated = body[7] & HELLO_FLAG_TOPICS_TRUNCATED != 0;
        let key = i32::from_be_bytes(body[8..12].try_into().unwrap());
        body = &body[12..];
        let (name, rest) = body.split_at(HELLO_NAME_LEN);
        let (addr, rest) = rest.split_at(HELLO_ADDR_LEN);
        let name = get_str(name, "name")?;
        let addr = get_str(addr, "addr")?;
        let mut ack = Self::new(result);
        if result == HelloResult::Ok {
            if name.is_empty() {
                return Err(HelloError::Empty("name"));
            }
            put_str(&mut ack.name, name);
            put_str(&mut ack.addr, addr);
        }
        ack.truncated = truncated;
        ack.key = key;
        let (count, mut rest) = rest.split_at(2);
        let count = u16::from_be_bytes(count.try_into().unwrap()) as usize;
        if frame.len() != LEN_PREFIX + ACK_FIXED_LEN + count * ACK_ENTRY_LEN {
            return Err(HelloError::BadLength {
                expected: ack_frame_len(count),
                got: frame.len(),
            });
        }
        if ack.truncated && count < HELLO_ACK_TOPICS_MAX {
            return Err(HelloError::BadFlags(HELLO_FLAG_TOPICS_TRUNCATED));
        }
        ack.topics.reserve(count);
        for _ in 0..count {
            let (entry, tail) = rest.split_at(ACK_ENTRY_LEN);
            rest = tail;
            let entry_key = i32::from_be_bytes(entry[..4].try_into().unwrap());
            let topic = get_str(&entry[4..], "topic")?;
            if topic.is_empty() {
                return Err(HelloError::Empty("topic"));
            }
            ack.topics.push((entry_key, topic.to_owned()));
        }
        Ok(ack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_garbage_after_nul(slot: &mut [u8]) -> Vec<u8> {
        slot[0] = b'a';
        slot[1] = 0;
        slot[2] = b'b';
        slot[3..].fill(0);
        Vec::new()
    }

    #[test]
    fn frame_lengths_match_the_documented_table() {
        assert_eq!(HELLO_BODY_LEN, 266);
        assert_eq!(HELLO_FRAME_LEN, 270);
        assert_eq!(HELLO_ACK_FRAME_MIN_LEN, 146);
        assert_eq!(ack_frame_len(1), 146 + 132);
        assert_eq!(
            ack_frame_len(HELLO_ACK_TOPICS_MAX),
            146 + 132 * HELLO_ACK_TOPICS_MAX
        );
        for topics in [0, 1, 16, HELLO_ACK_TOPICS_MAX] {
            assert_eq!(ack_topics_count(ack_body_len(topics)), Some(topics));
        }
        assert_eq!(ack_topics_count(0), None);
        assert_eq!(ack_topics_count(HELLO_ACK_BODY_MIN_LEN - 1), None);
        assert_eq!(ack_topics_count(HELLO_ACK_BODY_MIN_LEN + 1), None);
        assert_eq!(
            ack_topics_count(ack_body_len(HELLO_ACK_TOPICS_MAX) + 1),
            None
        );
        assert_eq!(ack_topics_count(u32::MAX as usize), None);
    }

    #[test]
    fn hello_is_identified_by_its_length_prefix_alone() {
        let hello = Hello::new("peer_a", "topic_a", "127.0.0.1:2000", 7).unwrap();
        let mut frame = Vec::new();
        hello.encode(&mut frame);
        assert_eq!(frame.len(), HELLO_FRAME_LEN);
        assert!(hello_body_len_matches(body_len_prefix(&frame)));
        assert!(!hello_body_len_matches(body_len_prefix(&frame[..2])));
        // Why hello cannot be optional: a data frame of this payload size has the same body
        // length and is told apart only by the rule "the first frame is always a hello".
        assert_eq!(crate::message::framed_body_size_raw(245), HELLO_BODY_LEN);
    }

    #[test]
    fn hello_roundtrip() {
        let hello = Hello::new("peer_a", "topic_a", "127.0.0.1:2000", -5).unwrap();
        let mut frame = Vec::new();
        hello.encode(&mut frame);
        let back = Hello::decode(&frame).unwrap();
        assert_eq!(back, hello);
        assert_eq!(back.name(), "peer_a");
        assert_eq!(back.topic(), "topic_a");
        assert_eq!(back.addr(), "127.0.0.1:2000");
        assert_eq!(back.proposed_key, -5);
    }

    #[test]
    fn hello_allows_empty_addr_and_full_length_fields() {
        let name = "n".repeat(HELLO_NAME_LEN);
        let topic = "t".repeat(HELLO_TOPIC_LEN);
        let hello = Hello::new(&name, &topic, "", 0).unwrap();
        assert_eq!(hello.addr(), "");
        let mut frame = Vec::new();
        hello.encode(&mut frame);
        assert_eq!(Hello::decode(&frame).unwrap(), hello);
    }

    #[test]
    fn hello_rejects_empty_and_too_long_fields() {
        assert_eq!(
            Hello::new("", "topic", "", 0),
            Err(HelloError::Empty("name"))
        );
        assert_eq!(
            Hello::new("peer", "", "", 0),
            Err(HelloError::Empty("topic"))
        );
        assert_eq!(
            Hello::new(&"n".repeat(HELLO_NAME_LEN + 1), "topic", "", 0),
            Err(HelloError::TooLong {
                field: "name",
                len: HELLO_NAME_LEN + 1,
                max: HELLO_NAME_LEN
            })
        );
        assert_eq!(
            Hello::new("peer", &"t".repeat(HELLO_TOPIC_LEN + 1), "", 0),
            Err(HelloError::TooLong {
                field: "topic",
                len: HELLO_TOPIC_LEN + 1,
                max: HELLO_TOPIC_LEN
            })
        );
        assert_eq!(
            Hello::new("peer", "topic", &"a".repeat(HELLO_ADDR_LEN + 1), 0),
            Err(HelloError::TooLong {
                field: "addr",
                len: HELLO_ADDR_LEN + 1,
                max: HELLO_ADDR_LEN
            })
        );
        assert_eq!(
            Hello::new("peer", "topic", "a\0b", 0),
            Err(HelloError::BytesAfterNul("addr"))
        );
    }

    #[test]
    fn hello_decode_rejects_foreign_frames() {
        let hello = Hello::new("peer_a", "topic_a", "", 0).unwrap();
        let mut frame = Vec::new();
        hello.encode(&mut frame);

        let mut bad = frame.clone();
        bad[LEN_PREFIX..LEN_PREFIX + 4].copy_from_slice(b"HTTP");
        assert_eq!(Hello::decode(&bad), Err(HelloError::BadMagic));

        let mut bad = frame.clone();
        bad[LEN_PREFIX + 4..LEN_PREFIX + 6].copy_from_slice(&2u16.to_be_bytes());
        assert_eq!(Hello::decode(&bad), Err(HelloError::UnsupportedVersion(2)));

        assert_eq!(
            Hello::decode(&frame[..HELLO_FRAME_LEN - 1]),
            Err(HelloError::BadLength {
                expected: HELLO_FRAME_LEN,
                got: HELLO_FRAME_LEN - 1
            })
        );
        let mut long = frame.clone();
        long.push(0);
        assert_eq!(
            Hello::decode(&long),
            Err(HelloError::BadLength {
                expected: HELLO_FRAME_LEN,
                got: HELLO_FRAME_LEN + 1
            })
        );
    }

    #[test]
    fn hello_decode_rejects_damaged_strings() {
        let hello = Hello::new("peer_a", "topic_a", "", 0).unwrap();
        let mut frame = Vec::new();
        hello.encode(&mut frame);
        let name_at = LEN_PREFIX + 10;
        let topic_at = name_at + HELLO_NAME_LEN;

        let mut bad = frame.clone();
        bad[name_at..name_at + HELLO_NAME_LEN].fill(0);
        assert_eq!(Hello::decode(&bad), Err(HelloError::Empty("name")));

        let mut bad = frame.clone();
        with_garbage_after_nul(&mut bad[name_at..name_at + HELLO_NAME_LEN]);
        assert_eq!(Hello::decode(&bad), Err(HelloError::BytesAfterNul("name")));

        let mut bad = frame.clone();
        bad[topic_at] = 0xFF;
        assert_eq!(Hello::decode(&bad), Err(HelloError::InvalidUtf8("topic")));
    }

    #[test]
    fn ack_roundtrip_with_topic_table() {
        let mut ack = HelloAck::ok(42, "listener_b", "127.0.0.1:2001").unwrap();
        assert!(ack.push_topic(3, "topic_b"));
        assert!(ack.push_topic(7, "topic_b_plus"));
        assert!(!ack.truncated);
        let mut frame = Vec::new();
        ack.encode(&mut frame);
        assert_eq!(frame.len(), ack_frame_len(2));
        let back = HelloAck::decode(&frame).unwrap();
        assert_eq!(back, ack);
        assert_eq!(back.name(), "listener_b");
        assert_eq!(back.addr(), "127.0.0.1:2001");
        assert_eq!(back.key, 42);
        assert_eq!(
            back.topics,
            vec![(3, "topic_b".to_owned()), (7, "topic_b_plus".to_owned())]
        );
    }

    #[test]
    fn ack_table_is_cut_at_capacity_and_flagged() {
        let mut ack = HelloAck::ok(1, "listener_b", "").unwrap();
        for i in 0..(HELLO_ACK_TOPICS_MAX + 3) {
            assert_eq!(
                ack.push_topic(i as i32, &format!("topic_{i}")),
                i < HELLO_ACK_TOPICS_MAX
            );
        }
        assert!(ack.truncated);
        assert_eq!(ack.topics.len(), HELLO_ACK_TOPICS_MAX);
        let mut frame = Vec::new();
        ack.encode(&mut frame);
        assert_eq!(
            ack_topics_count(body_len_prefix(&frame)),
            Some(HELLO_ACK_TOPICS_MAX)
        );
        let back = HelloAck::decode(&frame).unwrap();
        assert_eq!(back, ack);
    }

    #[test]
    fn ack_table_is_not_cut_below_capacity() {
        let mut ack = HelloAck::ok(1, "listener_b", "").unwrap();
        for i in 0..(HELLO_ACK_TOPICS_MAX - 1) {
            assert!(ack.push_topic(i as i32, &format!("topic_{i}")));
        }
        assert!(!ack.truncated);
        let mut frame = Vec::new();
        ack.encode(&mut frame);
        assert_eq!(HelloAck::decode(&frame).unwrap(), ack);
    }

    #[test]
    fn ack_length_must_match_the_entry_count() {
        let mut ack = HelloAck::ok(1, "listener_b", "").unwrap();
        ack.push_topic(3, "topic_b");
        ack.push_topic(7, "topic_b_plus");
        let mut frame = Vec::new();
        ack.encode(&mut frame);
        assert_eq!(frame.len(), ack_frame_len(2));
        assert_eq!(HelloAck::decode(&frame).unwrap(), ack);

        // A length that is no hello-ack length at all is refused by the prefix alone.
        for bad_len in [
            0usize,
            1,
            HELLO_ACK_BODY_MIN_LEN - 1,
            HELLO_ACK_BODY_MIN_LEN + 1,
            HELLO_ACK_BODY_MAX_LEN + 1,
        ] {
            let mut bad = (bad_len as u32).to_be_bytes().to_vec();
            bad.extend_from_slice(&frame[LEN_PREFIX..]);
            assert_eq!(
                HelloAck::decode(&bad),
                Err(HelloError::BadLength {
                    expected: HELLO_ACK_FRAME_MIN_LEN,
                    got: bad.len()
                })
            );
        }
        // An entry count that does not explain the length is refused without reading the table.
        let mut bad = frame.clone();
        bad[LEN_PREFIX + ACK_FIXED_LEN - 2..LEN_PREFIX + ACK_FIXED_LEN]
            .copy_from_slice(&1u16.to_be_bytes());
        assert_eq!(
            HelloAck::decode(&bad),
            Err(HelloError::BadLength {
                expected: ack_frame_len(1),
                got: bad.len()
            })
        );
        // Truncated is only valid for a table at capacity.
        let mut bad = frame.clone();
        bad[LEN_PREFIX + 7] = HELLO_FLAG_TOPICS_TRUNCATED;
        assert_eq!(
            HelloAck::decode(&bad),
            Err(HelloError::BadFlags(HELLO_FLAG_TOPICS_TRUNCATED))
        );
        // An empty topic name in the table is refused.
        let mut bad = frame.clone();
        let last_entry = bad.len() - HELLO_TOPIC_LEN;
        bad[last_entry..].fill(0);
        assert_eq!(HelloAck::decode(&bad), Err(HelloError::Empty("topic")));
        assert_eq!(
            HelloAck::decode(&frame[..LEN_PREFIX]),
            Err(HelloError::BadLength {
                expected: ack_frame_len(2),
                got: LEN_PREFIX
            })
        );
        assert_eq!(
            HelloAck::decode(&[]),
            Err(HelloError::BadLength {
                expected: HELLO_ACK_FRAME_MIN_LEN,
                got: 0
            })
        );
    }

    #[test]
    fn ack_roundtrip_without_topics_for_every_failure() {
        for result in [
            HelloResult::BadVersion,
            HelloResult::StoreError,
            HelloResult::Rejected,
        ] {
            let ack = HelloAck::new(result);
            let mut frame = Vec::new();
            ack.encode(&mut frame);
            assert_eq!(HelloAck::decode(&frame).unwrap(), ack);
        }
    }

    #[test]
    fn ack_ok_requires_a_name() {
        assert_eq!(
            HelloAck::ok(1, "", "127.0.0.1:2001"),
            Err(HelloError::Empty("name"))
        );
        let mut frame = Vec::new();
        HelloAck::new(HelloResult::Ok).encode(&mut frame);
        assert_eq!(HelloAck::decode(&frame), Err(HelloError::Empty("name")));
    }

    #[test]
    fn ack_decode_rejects_foreign_frames() {
        let mut frame = Vec::new();
        HelloAck::ok(1, "listener_b", "")
            .unwrap()
            .encode(&mut frame);

        let mut bad = frame.clone();
        bad[LEN_PREFIX..LEN_PREFIX + 4].copy_from_slice(&MAGIC_HELLO.to_be_bytes());
        assert_eq!(HelloAck::decode(&bad), Err(HelloError::BadMagic));

        let mut bad = frame.clone();
        bad[LEN_PREFIX + 4..LEN_PREFIX + 6].copy_from_slice(&0u16.to_be_bytes());
        assert_eq!(
            HelloAck::decode(&bad),
            Err(HelloError::UnsupportedVersion(0))
        );

        let mut bad = frame.clone();
        bad[LEN_PREFIX + 6] = 9;
        assert_eq!(HelloAck::decode(&bad), Err(HelloError::BadResult(9)));

        let mut bad = frame.clone();
        bad[LEN_PREFIX + 7] = 0x80;
        assert_eq!(HelloAck::decode(&bad), Err(HelloError::BadFlags(0x80)));

        assert_eq!(
            HelloAck::decode(&frame[..16]),
            Err(HelloError::BadLength {
                expected: HELLO_ACK_FRAME_MIN_LEN,
                got: 16
            })
        );
    }

    #[test]
    fn error_messages_name_the_field() {
        assert_eq!(
            HelloError::TooLong {
                field: "topic",
                len: 129,
                max: 128
            }
            .to_string(),
            "hello: topic is 129 bytes, max 128"
        );
        assert_eq!(
            HelloError::Empty("name").to_string(),
            "hello: name is empty"
        );
        assert_eq!(HelloError::BadMagic.to_string(), "hello: bad magic");
    }
}
