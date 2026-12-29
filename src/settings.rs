use std::sync::atomic::{AtomicUsize, Ordering};

/// Reserved topic for broker-internal events (client connect/disconnect, subscribe/unsubscribe).
pub const INTERNAL_CHANNEL_TOPIC: &str = "__#internal_channel";

/// Flush read messages to the receive thread (and wake it) every N messages so
/// a large burst does not delay delivery until the whole stream drain finishes.
pub const LISTENER_RECEIVE_FLUSH_BATCH: usize = 100;
#[cfg(test)]
pub const BYTESTREAM_READ_BUFFER_SIZE: usize = 8 * 1024;
/// Socket read buffer of the listener's stream thread, one for all of its TCPs: a 1 MiB frame
/// takes 16 `read(2)` calls, not 128.
pub const LISTENER_READ_BUFFER_SIZE: usize = 64 * 1024;
/// Memory the receive thread keeps in its decode buffers between messages. One grown by a
/// larger message gives the rest back once the receive thread goes idle.
pub const LISTENER_DECODE_BUFFER_KEEP: usize = 1024 * 1024;
#[cfg(test)]
pub const BYTESTREAM_WRITE_BUFFER_SIZE: usize = 8 * 1024;
/// Coalescing threshold for outbound frames on a sender TCP stream before flushing to the socket.
pub const WRITE_BUFFER_CAPACITY: usize = 64 * 1024;
/// Default max framed message size (also initial value of [`max_message_size`]).
pub const BYTESTREAM_MAX_MESSAGE_SIZE: usize = 1024 * 1024 * 1024;
pub const EPOLL_LISTEN_EVENTS_COUNT: usize = 128;
pub const CHECK_AVAILABLE_STREAM_TIMEOUT_MS: u64 = 10 * 1000; //10sec
/// Pause before the sender reconnects to an address whose attempt just failed (a connection
/// that closed, a refused connect, an unanswered hello). The pause doubles after each further
/// failure in a row, up to [`CHECK_AVAILABLE_STREAM_TIMEOUT_MS`]; a connection that lasts
/// starts the schedule over. The first attempt after a new address or a connection that lasted
/// is made on the next turn of the sender loop, without a pause; a connection that closed
/// earlier counts as a failed attempt and waits out the pause.
pub const SENDER_RECONNECT_BACKOFF_MS: u64 = 100;
pub const SENDER_CONNECT_TIMEOUT_MS: u64 = 1000; //1s
pub const UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS: u64 = 1000; //1s
#[cfg(test)]
pub const BYTESTREAM_WOULD_BLOCK_TIMEOUT_MS: u64 = 10 * 1000; //10sec
pub const SENDER_THREAD_WAIT_TIMEOUT_MS: u64 = 100;
pub const LISTENER_THREAD_WAIT_TIMEOUT_MS: u64 = 100;
/// Timeout for incoming TCP connections in `AwaitingHello` before closing them.
pub const LISTENER_HANDSHAKE_TIMEOUT_MS: u64 = 10 * 1000; // 10s

/// Timeout for the sender to read the hello-ack on a freshly connected socket.
pub const SENDER_HELLO_TIMEOUT_MS: u64 = 5 * 1000; // 5s

/// After a hello that failed on a timeout (unreachable host, a peer that accepts TCP and does
/// not answer), the next hello to that address waits this long; a refused connection is retried
/// on the next call.
pub const SENDER_HELLO_RETRY_THROTTLE_MS: u64 = 5 * 1000; // 5s
/// Silence on a data connection after which the sender writes a ping; the listener answers with a pong.
pub const SENDER_PING_INTERVAL_MS: u64 = 1000; // 1s
/// How long the oldest ping without a pong may stay unanswered before the connection is redone.
pub const SENDER_PONG_TIMEOUT_MS: u64 = 3 * 1000; // 3s

/// How long a peer has to drain a hello-ack that did not fit the socket buffers (a topic table
/// of many hundred entries), counted from its hello; then the connection is closed. The poll
/// thread is not held meanwhile: the rest of the ack goes out on writability.
pub const HELLO_ACK_WRITE_TIMEOUT_MS: u64 = 2 * 1000; // 2s

/// Default zstd threshold (also initial value of [`compress_threshold`]).
pub const MIN_SIZE_DATA_FOR_COMPRESS_BYTE: usize = 1024 * 1024;
pub const DATA_COMPRESS_LEVEL: i32 = 0; // A level of `0` uses zstd's default (currently `3`).
pub const MEMPOOL_MIN_PERCENT_FOR_COMPRESS: f32 = 0.2;
pub const MEMPOOL_FREE_COUNT_FOR_RESIZE: usize = 1000000;
pub const MEMPOOL_CHUNK_SIZE_BYTE: usize = 256 * 1024;

// Shrink mempool backing storage (truncate tail) when a large, chunk-aligned
// free block exists at the very end of the buffer.
pub const MEMPOOL_MIN_PERCENT_FOR_RESIZE: f32 = 0.25;
pub const MEMPOOL_OVER_SIZE_MB: usize = 64;

static MAX_MESSAGE_SIZE: AtomicUsize = AtomicUsize::new(BYTESTREAM_MAX_MESSAGE_SIZE);
static COMPRESS_THRESHOLD: AtomicUsize = AtomicUsize::new(MIN_SIZE_DATA_FOR_COMPRESS_BYTE);
/// 0 = unlimited (default).
static MAX_SEND_QUEUE: AtomicUsize = AtomicUsize::new(0);

pub fn max_message_size() -> usize {
    MAX_MESSAGE_SIZE.load(Ordering::Relaxed)
}

/// Returns false if `bytes == 0`.
pub fn set_max_message_size(bytes: usize) -> bool {
    if bytes == 0 {
        return false;
    }
    MAX_MESSAGE_SIZE.store(bytes, Ordering::Relaxed);
    true
}

pub fn compress_threshold() -> usize {
    COMPRESS_THRESHOLD.load(Ordering::Relaxed)
}

/// Returns false if `bytes == 0`.
pub fn set_compress_threshold(bytes: usize) -> bool {
    if bytes == 0 {
        return false;
    }
    COMPRESS_THRESHOLD.store(bytes, Ordering::Relaxed);
    true
}

/// Max in-memory sender messages per peer slot. `0` = unlimited.
pub fn max_send_queue() -> usize {
    MAX_SEND_QUEUE.load(Ordering::Relaxed)
}

pub fn set_max_send_queue(n: usize) -> bool {
    MAX_SEND_QUEUE.store(n, Ordering::Relaxed);
    true
}

#[cfg(test)]
static LIMITS_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Serialize tests that mutate process-global size / compress / queue limits.
#[cfg(test)]
pub fn test_limits_lock() -> std::sync::MutexGuard<'static, ()> {
    LIMITS_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner())
}
