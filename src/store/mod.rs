//! Persistent storage: shared [`Store`](store::Store) trait and backend modules (Redis, SQLite, …).
//!
//! Use [`StoreBackend`] with [`open_store`] (single owner) or [`open_store_mutex`] (shared
//! `Arc<Mutex<…>>` for listener/sender threads). No URL prefix sniffing.
//!
//! Redis and SQLite are on by default (`--no-default-features --features sqlite` / `redis` /
//! `postgres` to pick backends). PostgreSQL: Cargo feature **`postgres`**.

#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[allow(clippy::module_inception)]
pub mod store;

#[cfg(feature = "postgres")]
pub mod postgres;

use std::sync::{Arc, Mutex};

#[cfg(feature = "redis")]
use redis::Redis;
#[cfg(feature = "sqlite")]
use sqlite::Sqlite;
#[cfg(not(feature = "redis"))]
use store::DbResult;
#[cfg(feature = "redis")]
use store::{DbError, DbResult};

#[cfg(feature = "postgres")]
use postgres::Postgres;

#[cfg(not(any(feature = "redis", feature = "sqlite", feature = "postgres")))]
compile_error!(
    "enable at least one store backend: default is redis+sqlite, or \
     --no-default-features --features sqlite|redis|postgres"
);

#[derive(Debug, Clone)]
pub enum StoreBackend {
    #[cfg(feature = "redis")]
    Redis { url: String },
    #[cfg(feature = "sqlite")]
    Sqlite { path: String },
    #[cfg(feature = "postgres")]
    Postgres { url: String },
}

pub fn open_store(unique_name: &str, backend: StoreBackend) -> DbResult<Box<dyn store::Store>> {
    match backend {
        #[cfg(feature = "redis")]
        StoreBackend::Redis { url } => {
            let c = Redis::new(unique_name, &url).map_err(|e| DbError::new(e.to_string()))?;
            Ok(Box::new(c))
        }
        #[cfg(feature = "sqlite")]
        StoreBackend::Sqlite { path } => {
            let s = Sqlite::new(unique_name, &path)?;
            Ok(Box::new(s))
        }
        #[cfg(feature = "postgres")]
        StoreBackend::Postgres { url } => {
            let p = Postgres::new(unique_name, &url)?;
            Ok(Box::new(p))
        }
    }
}

/// Same backends as [`open_store`], shared across Client / Listener / Sender threads.
pub fn open_store_mutex(
    unique_name: &str,
    backend: StoreBackend,
) -> DbResult<Arc<Mutex<dyn store::Store>>> {
    match backend {
        #[cfg(feature = "redis")]
        StoreBackend::Redis { url } => {
            let c = Redis::new(unique_name, &url).map_err(|e| DbError::new(e.to_string()))?;
            Ok(Arc::new(Mutex::new(c)))
        }
        #[cfg(feature = "sqlite")]
        StoreBackend::Sqlite { path } => {
            let s = Sqlite::new(unique_name, &path)?;
            Ok(Arc::new(Mutex::new(s)))
        }
        #[cfg(feature = "postgres")]
        StoreBackend::Postgres { url } => {
            let p = Postgres::new(unique_name, &url)?;
            Ok(Arc::new(Mutex::new(p)))
        }
    }
}

pub use store::Store;

/// Frees accumulated `Message` slots back to `mempool` if dropped before `into_inner()`.
pub(crate) struct MessageVecGuard<'a> {
    mempool: &'a Mutex<crate::mempool::Mempool>,
    msgs: Vec<crate::message::Message>,
}

impl<'a> MessageVecGuard<'a> {
    pub(crate) fn with_capacity(mempool: &'a Mutex<crate::mempool::Mempool>, cap: usize) -> Self {
        Self {
            mempool,
            msgs: Vec::with_capacity(cap),
        }
    }

    pub(crate) fn push(&mut self, m: crate::message::Message) {
        self.msgs.push(m);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.msgs.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.msgs.len()
    }

    pub(crate) fn into_inner(mut self) -> Vec<crate::message::Message> {
        std::mem::take(&mut self.msgs)
    }
}

impl Drop for MessageVecGuard<'_> {
    fn drop(&mut self) {
        crate::message::Message::free_all(&mut self.msgs, self.mempool);
    }
}

/// Encodes `mess` into length-prefixed wire frames and frees every slot back to `mempool`
/// under a single lock acquisition. Never logs under the lock.
pub(crate) fn encode_and_free_messages(
    mempool: &Mutex<crate::mempool::Mempool>,
    mess: Vec<crate::message::Message>,
) -> Vec<Vec<u8>> {
    if mess.is_empty() {
        return Vec::new();
    }
    let Ok(mut mp) = mempool.lock() else {
        crate::print_error!("encode_and_free_messages: mempool lock poisoned");
        return Vec::new();
    };
    let mut out = Vec::with_capacity(mess.len());
    for m in mess {
        let mut buf = Vec::with_capacity(std::mem::size_of::<u32>() + m.wire_body_len());
        m.append_wire_frame_locked(&mut mp, None, &mut buf);
        m.free_locked(&mut mp);
        out.push(buf);
    }
    out
}

/// Decodes length-prefixed wire frames into `Message`s under a single `mempool` lock,
/// stopping at the first invalid frame. Returns `(valid_prefix, saw_corrupt)`.
/// Never logs under the lock.
pub(crate) fn decode_messages<'a, T>(
    mempool: &'a Mutex<crate::mempool::Mempool>,
    items: &[T],
    bytes_of: impl Fn(&T) -> &[u8],
) -> Result<(MessageVecGuard<'a>, bool), &'static str> {
    if items.is_empty() {
        return Ok((MessageVecGuard::with_capacity(mempool, 0), false));
    }
    let max_msg_size = crate::settings::max_message_size();
    let mut out = MessageVecGuard::with_capacity(mempool, items.len());
    let mut saw_corrupt = false;
    {
        let mut mp = mempool.lock().map_err(|_| "mempool lock poisoned")?;
        for item in items {
            let bytes = bytes_of(item);
            if let Some(m) =
                crate::message::Message::from_wire_slice_locked(&mut mp, bytes, max_msg_size)
            {
                out.push(m);
            } else {
                saw_corrupt = true;
                break;
            }
        }
    }
    Ok((out, saw_corrupt))
}

/// Decodes a single length-prefixed wire frame from memory under one `mempool` lock.
pub(crate) fn decode_one_message(
    mempool: &Mutex<crate::mempool::Mempool>,
    bytes: &[u8],
) -> Result<Option<crate::message::Message>, &'static str> {
    let max_msg_size = crate::settings::max_message_size();
    let mut mp = mempool.lock().map_err(|_| "mempool lock poisoned")?;
    Ok(crate::message::Message::from_wire_slice_locked(
        &mut mp,
        bytes,
        max_msg_size,
    ))
}
