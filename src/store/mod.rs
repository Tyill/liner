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
pub mod store;

#[cfg(feature = "postgres")]
pub mod postgres;

use std::sync::{Arc, Mutex};

#[cfg(feature = "redis")]
use redis::Redis;
#[cfg(feature = "sqlite")]
use sqlite::Sqlite;
#[cfg(feature = "redis")]
use store::{DbError, DbResult};
#[cfg(not(feature = "redis"))]
use store::DbResult;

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

pub use store::{ReceiverSeedEntry, Store};

/// Frees accumulated `Message` slots back to `mempool` if dropped before `into_inner()`.
pub(crate) struct MessageVecGuard<'a> {
    mempool: &'a Arc<Mutex<crate::mempool::Mempool>>,
    msgs: Vec<crate::message::Message>,
}

impl<'a> MessageVecGuard<'a> {
    pub(crate) fn with_capacity(
        mempool: &'a Arc<Mutex<crate::mempool::Mempool>>,
        cap: usize,
    ) -> Self {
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

    #[cfg(feature = "redis")]
    pub(crate) fn len(&self) -> usize {
        self.msgs.len()
    }

    pub(crate) fn into_inner(mut self) -> Vec<crate::message::Message> {
        std::mem::take(&mut self.msgs)
    }
}

impl Drop for MessageVecGuard<'_> {
    fn drop(&mut self) {
        for m in self.msgs.drain(..) {
            m.free(self.mempool);
        }
    }
}
