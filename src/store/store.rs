//! Abstraction over persistent storage so backends (Redis, SQLite, …) can be swapped.

use std::fmt;
use std::sync::Mutex;

use crate::mempool::Mempool;
use crate::message::Message;

#[derive(Debug, Clone)]
pub struct DbError(String);

pub type DbResult<T> = Result<T, DbError>;

impl DbError {
    pub fn new(msg: impl Into<String>) -> Self {
        DbError(msg.into())
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DbError {}

/// Operations the broker needs from a key–value / queue style store.
///
/// A Redis implementation exists today; a SQLite (or other) backend can implement the same contract.
pub trait Store: Send {
    fn set_source_topic(&mut self, topic: &str);
    fn set_source_localhost(&mut self, localhost: &str);

    fn regist_topic(&mut self, topic: &str) -> DbResult<()>;

    /// This client's unique name in the store.
    fn unique_name(&self) -> &str;

    /// Address this client is published under (empty when it accepts no connections).
    fn source_localhost(&self) -> &str;

    /// Put a peer into the topic directory under its own name (a peer known by address
    /// only, named by its hello-ack). Replaces what that peer advertised before.
    fn publish_peer_addr(&mut self, topic: &str, addr: &str, client_name: &str) -> DbResult<()>;
    /// Save a peer address configured by the user (`add_peer_addr`) under this client's
    /// `unique_name`; it outlives the process. `Ok(false)`: it is saved already.
    fn save_peer_addr(&mut self, addr: &str) -> DbResult<bool>;
    /// Peer addresses configured for this client's `unique_name`, in a stable order.
    fn get_peer_addrs(&mut self) -> DbResult<Vec<String>>;
    /// Forget a configured peer address. `Ok(false)`: it was not saved.
    fn remove_peer_addr(&mut self, addr: &str) -> DbResult<bool>;
    fn unregist_topic(&mut self, topic: &str) -> DbResult<()>;
    fn remove_listener_routes_for_topic(&mut self, topic: &str) -> DbResult<()>;
    /// Unregister `topic` from the catalog and remove all sender routes targeting
    /// this client on `topic` in a single transaction where the backend supports it
    /// (SQLite, PostgreSQL).
    ///
    /// Returns `Ok(None)` when both steps succeeded, `Ok(Some(err))` when `unregist_topic`
    /// already committed and `remove_listener_routes_for_topic` failed afterward (default
    /// non-transactional implementation, e.g. Redis), or `Err(err)` when nothing was changed
    /// (failed before commit or rolled back).
    fn unregist_topic_and_remove_routes(&mut self, topic: &str) -> DbResult<Option<DbError>> {
        self.unregist_topic(topic)?;
        Ok(self.remove_listener_routes_for_topic(topic).err())
    }
    fn clear_addresses_of_topic(&mut self) -> DbResult<()>;
    /// Clear in-memory topic catalog caches (`topic_addr_cache` and `unique_name_cache`).
    /// `None` clears all topics; `Some(topic)` clears entries for that topic.
    fn clear_topic_cache(&mut self, topic: Option<&str>);
    fn clear_stored_messages(&mut self) -> DbResult<()>;

    fn save_listener_for_sender(
        &mut self,
        listener_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) -> DbResult<()>;
    /// Drop the route to one listener (`listener_name`, optional `listener_addr` for legacy empty-name rows)
    /// on `listener_topic`; other subscribers keep theirs.
    fn remove_sender_listener(
        &mut self,
        listener_topic: &str,
        listener_name: &str,
        listener_addr: &str,
    ) -> DbResult<()>;
    fn get_listeners_of_sender(&mut self) -> DbResult<Vec<(String, String)>>;
    fn get_addresses_of_topic(&mut self, without_cache: bool, topic: &str)
        -> DbResult<Vec<String>>;
    fn get_listener_unique_name(&mut self, topic: &str, address: &str) -> DbResult<String>;

    /// Topic catalog rows `(addr, unique_name)` from the store (not only the memory cache).
    fn get_topic_directory(&mut self, topic: &str) -> DbResult<Vec<(String, String)>>;

    /// Offline queue length for `connection_key` (0 if absent).
    fn count_pending_messages(&mut self, connection_key: i32) -> DbResult<usize>;

    /// Existing sender→listener wire key, or `None` without allocating a new id.
    fn find_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<Option<i32>>;

    fn get_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<i32>;
    fn get_topic_key(&mut self, topic: &str) -> DbResult<i32>;

    fn set_sender_topic_by_connection_key_from_sender(
        &mut self,
        connection_key: i32,
    ) -> DbResult<()>;
    /// Returns the sender topic for `connection_key`, or an empty string if no row exists.
    fn get_sender_topic_by_connection_key(&mut self, connection_key: i32) -> DbResult<String>;

    /// Raise the listener ack to `val` if the stored one is still `>= prev` (the last value this
    /// listener saved); a missing row counts as 0. `Ok(false)`, nothing written: the stored one
    /// is lower (or gone while `prev > 0`), i.e. the sender ran `clear_stored_messages` and its
    /// numbering restarts.
    fn set_last_mess_number_from_listener(
        &mut self,
        connection_key: i32,
        prev: u64,
        val: u64,
    ) -> DbResult<bool>;
    /// Stored listener ack, read from the store every call (a sender may reset it).
    fn get_last_mess_number_for_listener(&mut self, connection_key: i32) -> DbResult<u64>;
    fn get_last_mess_number_for_sender(&mut self, connection_key: i32) -> DbResult<u64>;

    fn save_messages_from_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        mess: Vec<Message>,
    ) -> DbResult<()>;

    fn load_messages_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Vec<Message>>;

    fn load_last_message_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Option<Message>>;

    /// Listener side of the hello handshake: register the sender that opened a connection
    /// (`sender_name`, `sender_topic`, published `sender_addr`, may be empty) and return the
    /// `connection_key` its data frames must carry.
    ///
    /// The key belongs to the sender's channel `"{sender_name}:{sender_topic}:{this client}"`.
    /// A bound channel keeps its key (shared store: the sender allocated it itself, the row is
    /// the same); an unknown channel gets a fresh key, so two senders never share one.
    fn register_sender_hello(
        &mut self,
        sender_name: &str,
        sender_topic: &str,
        sender_addr: &str,
    ) -> DbResult<i32>;
}
