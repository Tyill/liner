//! PostgreSQL-backed [`Store`](super::store::Store) (parity with [`super::sqlite::Sqlite`]).
//!
//! Enable with Cargo feature **`postgres`** (`--features postgres`).

use crate::{mempool::Mempool, message::Message, print_error};

use super::store::{DbError, DbResult, Store};
use postgres::{Client, Error, NoTls, Statement};

use std::collections::HashMap;
use std::sync::Mutex;

#[cfg(test)]
use std::sync::Mutex as TestDbMutex;

const LOCK_TIMEOUT: &str = "5s";

fn map_pg<T>(r: std::result::Result<T, Error>) -> DbResult<T> {
    r.map_err(|e| DbError::new(e.to_string()))
}

/// Percent-encode `%`, `:`, and `\x1f` so composite keys remain unambiguous while staying
/// byte-for-byte compatible with existing rows that do not contain these characters.
fn encode_key_component(s: &str) -> String {
    if !s.bytes().any(|b| b == b'%' || b == b':' || b == 0x1f) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 4);
    for c in s.chars() {
        match c {
            '%' => out.push_str("%25"),
            ':' => out.push_str("%3A"),
            '\x1f' => out.push_str("%1F"),
            _ => out.push(c),
        }
    }
    out
}

fn sender_key(unique_name: &str, source_topic: &str) -> String {
    format!(
        "{}:{}",
        encode_key_component(unique_name),
        encode_key_component(source_topic)
    )
}

fn connection_composite(unique_name: &str, source_topic: &str, listener_name: &str) -> String {
    format!(
        "{}:{}:{}",
        encode_key_component(unique_name),
        encode_key_component(source_topic),
        encode_key_component(listener_name)
    )
}

fn cache_name_topic_prefix(topic: &str) -> String {
    format!("{}\x1f", encode_key_component(topic))
}

fn cache_name_key(topic: &str, address: &str) -> String {
    format!("{}{}", cache_name_topic_prefix(topic), address)
}

const SCHEMA: &str = r"
CREATE TABLE IF NOT EXISTS seq (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    v INTEGER NOT NULL
);
INSERT INTO seq (id, v) VALUES (1, 0) ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS topic_addr (
    topic TEXT NOT NULL,
    addr TEXT NOT NULL,
    client_name TEXT NOT NULL,
    PRIMARY KEY (topic, addr)
);

CREATE TABLE IF NOT EXISTS peer_addr (
    client_name TEXT NOT NULL,
    addr TEXT NOT NULL,
    PRIMARY KEY (client_name, addr)
);

CREATE TABLE IF NOT EXISTS sender_listener (
    sender_key TEXT NOT NULL,
    addr TEXT NOT NULL,
    listener_topic TEXT NOT NULL,
    client_name TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (sender_key, addr, listener_topic)
);

CREATE TABLE IF NOT EXISTS conn_key_map (
    composite TEXT PRIMARY KEY,
    connection_key INTEGER NOT NULL UNIQUE,
    sender_name TEXT NOT NULL DEFAULT '',
    source_topic TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS topic_key (
    topic TEXT PRIMARY KEY,
    k INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS conn_sender (
    connection_key INTEGER PRIMARY KEY,
    sender_topic TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS conn_mess_number (
    connection_key INTEGER PRIMARY KEY,
    v BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS conn_messages (
    id BIGSERIAL PRIMARY KEY,
    connection_key INTEGER NOT NULL,
    payload BYTEA NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conn_messages_ck
    ON conn_messages(connection_key, id);
";

/// Old schemas keyed sender_listener by (sender_key, addr): one topic per peer.
const MIGRATE_SENDER_LISTENER_PK: &str = "
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_index
               WHERE indrelid = 'sender_listener'::regclass AND indisprimary AND indnatts = 2) THEN
        ALTER TABLE sender_listener DROP CONSTRAINT sender_listener_pkey,
            ADD PRIMARY KEY (sender_key, addr, listener_topic);
    END IF;
END $$;
";

const UPDATE_MESS_NUMBER_SQL: &str =
    "UPDATE conn_mess_number SET v = $2 WHERE connection_key = $1 AND v >= $3";
const INSERT_MESS_NUMBER_SQL: &str =
    "INSERT INTO conn_mess_number (connection_key, v) VALUES ($1, $2) \
     ON CONFLICT (connection_key) DO NOTHING";
const SELECT_MESS_NUMBER_SQL: &str = "SELECT v FROM conn_mess_number WHERE connection_key = $1";

#[derive(Default)]
struct CachedStatements {
    update: Option<Statement>,
    insert: Option<Statement>,
    select: Option<Statement>,
    insert_messages: Option<Statement>,
    select_messages: Option<Statement>,
    delete_messages: Option<Statement>,
    select_last_message: Option<Statement>,
}

struct PgSession {
    client: Client,
    stmts: CachedStatements,
}

impl PgSession {
    fn new(client: Client) -> Self {
        Self {
            client,
            stmts: CachedStatements::default(),
        }
    }
}

fn cached_stmt<'a>(
    client: &mut Client,
    slot: &'a mut Option<Statement>,
    sql: &str,
) -> std::result::Result<&'a Statement, Error> {
    if slot.is_none() {
        *slot = Some(client.prepare(sql)?);
    }
    Ok(slot.as_ref().expect("statement prepared"))
}

pub struct Postgres {
    unique_name: String,
    source_topic: String,
    source_localhost: String,
    url: String,
    session: Option<PgSession>,
    topic_addr_cache: HashMap<String, Vec<String>>,
    topic_key_cache: HashMap<String, i32>,
    unique_name_cache: HashMap<String, String>,
}

fn is_connection_error(err: &Error) -> bool {
    if err.is_closed() {
        return true;
    }
    if let Some(db_err) = err.as_db_error() {
        return matches!(
            db_err.code().code(),
            "57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006"
        );
    }
    let mut cur = std::error::Error::source(err);
    while let Some(src) = cur {
        if src.is::<std::io::Error>() {
            return true;
        }
        cur = src.source();
    }
    false
}

fn configure_session(client: &mut Client) -> DbResult<()> {
    // SET does not accept bind parameters ($1) in PostgreSQL.
    map_pg(client.batch_execute(&format!("SET lock_timeout = '{LOCK_TIMEOUT}'")))
}

fn column_exists(client: &mut Client, table: &str, column: &str) -> DbResult<bool> {
    let row = map_pg(client.query_opt(
        "SELECT 1 FROM pg_catalog.pg_attribute \
         WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped",
        &[&table, &column],
    ))?;
    Ok(row.is_some())
}

fn ensure_schema_inner(client: &mut Client) -> DbResult<()> {
    configure_session(client)?;
    map_pg(client.batch_execute(SCHEMA))?;
    if !column_exists(client, "sender_listener", "client_name")? {
        map_pg(client.batch_execute(
            "ALTER TABLE sender_listener ADD COLUMN IF NOT EXISTS client_name TEXT NOT NULL DEFAULT ''",
        ))?;
    }
    if !column_exists(client, "conn_key_map", "sender_name")? {
        map_pg(client.batch_execute(
            "ALTER TABLE conn_key_map ADD COLUMN IF NOT EXISTS sender_name TEXT NOT NULL DEFAULT ''",
        ))?;
    }
    if !column_exists(client, "conn_key_map", "source_topic")? {
        map_pg(client.batch_execute(
            "ALTER TABLE conn_key_map ADD COLUMN IF NOT EXISTS source_topic TEXT NOT NULL DEFAULT ''",
        ))?;
    }
    map_pg(client.batch_execute(MIGRATE_SENDER_LISTENER_PK))?;
    Ok(())
}

impl Postgres {
    fn connect_and_configure(url: &str) -> DbResult<Client> {
        let mut client = map_pg(Client::connect(url, NoTls))?;
        configure_session(&mut client)?;
        Ok(client)
    }

    fn connect_and_init(url: &str) -> DbResult<Client> {
        let mut client = map_pg(Client::connect(url, NoTls))?;
        ensure_schema_inner(&mut client)?;
        Ok(client)
    }

    fn with_session<T, F>(&mut self, mut f: F) -> DbResult<T>
    where
        F: FnMut(&mut Client, &mut CachedStatements) -> std::result::Result<T, Error>,
    {
        if self.session.as_ref().is_none_or(|s| s.client.is_closed()) {
            self.session = Some(PgSession::new(Self::connect_and_configure(&self.url)?));
        }
        let res = {
            let session = self.session.as_mut().expect("postgres session initialized");
            f(&mut session.client, &mut session.stmts)
        };
        match res {
            Ok(v) => Ok(v),
            Err(err) => {
                let closed = self.session.as_ref().is_none_or(|s| s.client.is_closed());
                if closed || is_connection_error(&err) {
                    self.session = None;
                    let mut new_session = PgSession::new(Self::connect_and_configure(&self.url)?);
                    let retry = f(&mut new_session.client, &mut new_session.stmts);
                    if !new_session.client.is_closed() {
                        self.session = Some(new_session);
                    }
                    map_pg(retry)
                } else {
                    Err(DbError::new(err.to_string()))
                }
            }
        }
    }

    fn with_client<T, F>(&mut self, mut f: F) -> DbResult<T>
    where
        F: FnMut(&mut Client) -> std::result::Result<T, Error>,
    {
        self.with_session(|client, _| f(client))
    }

    pub fn new(unique_name: &str, url: &str) -> DbResult<Self> {
        let client = Self::connect_and_init(url)?;
        Ok(Postgres {
            unique_name: unique_name.to_string(),
            source_topic: String::new(),
            source_localhost: String::new(),
            url: url.to_string(),
            session: Some(PgSession::new(client)),
            topic_addr_cache: HashMap::new(),
            topic_key_cache: HashMap::new(),
            unique_name_cache: HashMap::new(),
        })
    }

    fn next_connection_id(&mut self) -> DbResult<i32> {
        self.with_client(|client| {
            let mut tx = client.transaction()?;
            tx.execute("UPDATE seq SET v = v + 1 WHERE id = 1", &[])?;
            let row = tx.query_one("SELECT v FROM seq WHERE id = 1", &[])?;
            let v: i32 = row.try_get(0)?;
            tx.commit()?;
            Ok(v)
        })
    }

    const DELETE_TOPIC_ADDR_SQL: &'static str =
        "DELETE FROM topic_addr WHERE topic = $1 AND addr = $2";
    const DELETE_LISTENER_ROUTES_SQL: &'static str = "DELETE FROM sender_listener
                 WHERE listener_topic = $1
                   AND (
                     ($2 != '' AND client_name = $2)
                     OR (client_name = '' AND $3 != '' AND addr = $3)
                   )";

    const SELECT_TOPIC_ADDR_SQL: &'static str =
        "SELECT addr, client_name FROM topic_addr WHERE topic = $1 ORDER BY addr ASC";

    fn rows_to_topic_addr_entries(
        rows: Vec<postgres::Row>,
    ) -> Result<Vec<(String, String)>, Error> {
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let addr: String = row.try_get(0)?;
            let name: String = row.try_get(1)?;
            entries.push((addr, name));
        }
        Ok(entries)
    }

    fn apply_topic_addr_entries(&mut self, topic: &str, entries: Vec<(String, String)>) {
        let mut addrs: Vec<String> = Vec::with_capacity(entries.len());
        let prefix = cache_name_topic_prefix(topic);
        self.unique_name_cache
            .retain(|k, _| !k.starts_with(&prefix));
        for (addr, name) in entries {
            self.unique_name_cache
                .insert(cache_name_key(topic, &addr), name);
            addrs.push(addr);
        }
        self.topic_addr_cache.insert(topic.to_string(), addrs);
    }

    fn init_addresses_of_topic(&mut self, topic: &str) -> DbResult<()> {
        let entries: Vec<(String, String)> = self.with_client(|client| {
            let rows = client.query(Self::SELECT_TOPIC_ADDR_SQL, &[&topic])?;
            Self::rows_to_topic_addr_entries(rows)
        })?;
        self.apply_topic_addr_entries(topic, entries);
        Ok(())
    }

    fn init_last_mess_number_from_sender(&mut self, connection_key: i32) -> DbResult<()> {
        self.with_session(|client, stmts| {
            let insert = cached_stmt(client, &mut stmts.insert, INSERT_MESS_NUMBER_SQL)?;
            client.execute(insert, &[&connection_key, &0i64])?;
            Ok(())
        })
    }
}

impl Store for Postgres {
    fn set_source_topic(&mut self, topic: &str) {
        self.source_topic = topic.to_string();
    }

    fn set_source_localhost(&mut self, localhost: &str) {
        self.source_localhost = localhost.to_string();
    }

    fn unique_name(&self) -> &str {
        &self.unique_name
    }

    fn source_localhost(&self) -> &str {
        &self.source_localhost
    }

    fn regist_topic(&mut self, topic: &str) -> DbResult<()> {
        let localhost = self.source_localhost.clone();
        let unique = self.unique_name.clone();
        self.with_client(|client| {
            client.execute(
                "INSERT INTO topic_addr (topic, addr, client_name) VALUES ($1, $2, $3)
                 ON CONFLICT (topic, addr) DO UPDATE SET client_name = EXCLUDED.client_name",
                &[&topic, &localhost, &unique],
            )?;
            Ok(())
        })?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn unregist_topic(&mut self, topic: &str) -> DbResult<()> {
        let localhost = self.source_localhost.clone();
        self.with_client(|client| {
            client.execute(Self::DELETE_TOPIC_ADDR_SQL, &[&topic, &localhost])?;
            Ok(())
        })?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn remove_listener_routes_for_topic(&mut self, topic: &str) -> DbResult<()> {
        let localhost = self.source_localhost.clone();
        let unique = self.unique_name.clone();
        self.with_client(|client| {
            client.execute(
                Self::DELETE_LISTENER_ROUTES_SQL,
                &[&topic, &unique, &localhost],
            )?;
            Ok(())
        })
    }

    fn unregist_topic_and_remove_routes(&mut self, topic: &str) -> DbResult<Option<DbError>> {
        let localhost = self.source_localhost.clone();
        let unique = self.unique_name.clone();
        let entries = self.with_client(|client| {
            let mut tx = client.transaction()?;
            tx.execute(Self::DELETE_TOPIC_ADDR_SQL, &[&topic, &localhost])?;
            tx.execute(
                Self::DELETE_LISTENER_ROUTES_SQL,
                &[&topic, &unique, &localhost],
            )?;
            let rows = tx.query(Self::SELECT_TOPIC_ADDR_SQL, &[&topic])?;
            let entries = Self::rows_to_topic_addr_entries(rows)?;
            tx.commit()?;
            Ok(entries)
        })?;
        self.apply_topic_addr_entries(topic, entries);
        Ok(None)
    }

    fn clear_addresses_of_topic(&mut self) -> DbResult<()> {
        let topic = self.source_topic.clone();
        self.with_client(|client| {
            client.execute("DELETE FROM topic_addr WHERE topic = $1", &[&topic])?;
            Ok(())
        })?;
        self.clear_topic_cache(Some(&topic));
        Ok(())
    }

    fn clear_topic_cache(&mut self, topic: Option<&str>) {
        match topic {
            None => {
                self.topic_addr_cache.clear();
                self.unique_name_cache.clear();
            }
            Some(t) => {
                self.topic_addr_cache.remove(t);
                let prefix = cache_name_topic_prefix(t);
                self.unique_name_cache
                    .retain(|k, _| !k.starts_with(&prefix));
            }
        }
    }

    fn clear_stored_messages(&mut self) -> DbResult<()> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        let unique_name = self.unique_name.clone();
        let source_topic = self.source_topic.clone();
        let (sl_rows, mut connection_keys): (Vec<(String, String, String)>, Vec<i32>) =
            self.with_client(|client| {
                let rows = client.query(
                    "SELECT addr, listener_topic, client_name FROM sender_listener WHERE sender_key = $1",
                    &[&sk],
                )?;
                let mut sl = Vec::with_capacity(rows.len());
                for row in rows {
                    sl.push((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?));
                }
                // Direct lookup by (sender_name, source_topic) covers all keys created on the
                // current schema, including orphans after kill -9, without ':' prefix ambiguity.
                let direct_rows = client.query(
                    "SELECT connection_key FROM conn_key_map WHERE sender_name = $1 AND source_topic = $2",
                    &[&unique_name, &source_topic],
                )?;
                let mut cks = Vec::with_capacity(direct_rows.len());
                for row in direct_rows {
                    cks.push(row.try_get(0)?);
                }
                Ok((sl, cks))
            })?;
        // Fallback for rows created before conn_key_map stored sender_name/source_topic.
        for (addr, listener_topic, client_name) in sl_rows {
            let listener_name = if !client_name.is_empty() {
                Some(client_name)
            } else {
                // Read the topic catalog directly so DB errors propagate while a missing entry is None.
                if !self.topic_addr_cache.contains_key(&listener_topic) {
                    self.init_addresses_of_topic(&listener_topic)?;
                }
                self.unique_name_cache
                    .get(&cache_name_key(&listener_topic, &addr))
                    .cloned()
            };
            if let Some(listener_name) = listener_name {
                if let Some(connection_key) = self.find_connection_key_for_sender(&listener_name)? {
                    connection_keys.push(connection_key);
                }
            }
        }
        connection_keys.sort_unstable();
        connection_keys.dedup();
        self.with_client(|client| {
            for &connection_key in &connection_keys {
                client.execute(
                    "DELETE FROM conn_messages WHERE connection_key = $1",
                    &[&connection_key],
                )?;
                client.execute(
                    "DELETE FROM conn_mess_number WHERE connection_key = $1",
                    &[&connection_key],
                )?;
            }
            client.execute("DELETE FROM sender_listener WHERE sender_key = $1", &[&sk])?;
            Ok(())
        })
    }

    fn save_listener_for_sender(
        &mut self,
        listener_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) -> DbResult<()> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        self.with_client(|client| {
            client.execute(
                "INSERT INTO sender_listener (sender_key, addr, listener_topic, client_name) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (sender_key, addr, listener_topic) DO UPDATE SET
                    client_name = EXCLUDED.client_name",
                &[&sk, &listener_addr, &listener_topic, &listener_name],
            )?;
            Ok(())
        })
    }

    fn remove_sender_listener(
        &mut self,
        listener_topic: &str,
        listener_name: &str,
        listener_addr: &str,
    ) -> DbResult<()> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        self.with_client(|client| {
            client.execute(
                "DELETE FROM sender_listener
                 WHERE sender_key = $1
                   AND listener_topic = $2
                   AND (
                     ($3 != '' AND client_name = $3)
                     OR (client_name = '' AND $4 != '' AND addr = $4)
                   )",
                &[&sk, &listener_topic, &listener_name, &listener_addr],
            )?;
            Ok(())
        })
    }

    fn get_listeners_of_sender(&mut self) -> DbResult<Vec<(String, String)>> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        self.with_client(|client| {
            let rows = client.query(
                "SELECT addr, listener_topic FROM sender_listener WHERE sender_key = $1",
                &[&sk],
            )?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push((row.try_get(0)?, row.try_get(1)?));
            }
            Ok(out)
        })
    }

    fn get_addresses_of_topic(
        &mut self,
        without_cache: bool,
        topic: &str,
    ) -> DbResult<Vec<String>> {
        if !self.topic_addr_cache.contains_key(topic) || without_cache {
            self.init_addresses_of_topic(topic)?;
        }
        Ok(self.topic_addr_cache[topic].clone())
    }

    fn get_listener_unique_name(&mut self, topic: &str, address: &str) -> DbResult<String> {
        if !self.topic_addr_cache.contains_key(topic) {
            self.init_addresses_of_topic(topic)?;
        }
        let ck = cache_name_key(topic, address);
        if let Some(name) = self.unique_name_cache.get(&ck) {
            return Ok(name.clone());
        }
        let sk = sender_key(&self.unique_name, &self.source_topic);
        if let Some(name) = self.with_client(|client| {
            if let Some(row) = client.query_opt(
                "SELECT client_name FROM sender_listener WHERE sender_key = $1 AND addr = $2 AND listener_topic = $3",
                &[&sk, &address, &topic],
            )? {
                let name: String = row.try_get(0)?;
                Ok(if name.is_empty() { None } else { Some(name) })
            } else {
                Ok(None)
            }
        })? {
            self.unique_name_cache.insert(ck, name.clone());
            return Ok(name);
        }
        Err(DbError::new("!unique_name_cache.contains_key"))
    }

    fn get_topic_directory(&mut self, topic: &str) -> DbResult<Vec<(String, String)>> {
        let out: Vec<(String, String)> = self.with_client(|client| {
            let rows = client.query(
                "SELECT addr, client_name FROM topic_addr WHERE topic = $1 ORDER BY addr ASC",
                &[&topic],
            )?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                out.push((row.try_get(0)?, row.try_get(1)?));
            }
            Ok(out)
        })?;
        let addrs: Vec<String> = out.iter().map(|(a, _)| a.clone()).collect();
        let prefix = cache_name_topic_prefix(topic);
        self.unique_name_cache
            .retain(|k, _| !k.starts_with(&prefix));
        for (addr, name) in &out {
            self.unique_name_cache
                .insert(cache_name_key(topic, addr), name.clone());
        }
        self.topic_addr_cache.insert(topic.to_string(), addrs);
        Ok(out)
    }

    fn count_pending_messages(&mut self, connection_key: i32) -> DbResult<usize> {
        let n: i64 = self.with_client(|client| {
            let row = client.query_one(
                "SELECT COUNT(*)::bigint FROM conn_messages WHERE connection_key = $1",
                &[&connection_key],
            )?;
            row.try_get(0)
        })?;
        Ok(usize::try_from(n).unwrap_or(0))
    }

    fn find_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<Option<i32>> {
        let composite = connection_composite(&self.unique_name, &self.source_topic, listener_name);
        self.with_client(|client| {
            if let Some(row) = client.query_opt(
                "SELECT connection_key FROM conn_key_map WHERE composite = $1",
                &[&composite],
            )? {
                Ok(Some(row.try_get(0)?))
            } else {
                Ok(None)
            }
        })
    }

    fn get_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<i32> {
        let composite = connection_composite(&self.unique_name, &self.source_topic, listener_name);
        if let Some(ck) = self.with_client(|client| {
            if let Some(row) = client.query_opt(
                "SELECT connection_key FROM conn_key_map WHERE composite = $1",
                &[&composite],
            )? {
                Ok(Some(row.try_get(0)?))
            } else {
                Ok(None)
            }
        })? {
            return Ok(ck);
        }
        let id = self.next_connection_id()?;
        let unique_name = self.unique_name.clone();
        let source_topic = self.source_topic.clone();
        self.with_client(|client| {
            let inserted = client.execute(
                "INSERT INTO conn_key_map (composite, connection_key, sender_name, source_topic)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (composite) DO NOTHING",
                &[&composite, &id, &unique_name, &source_topic],
            )?;
            if inserted > 0 {
                return Ok(id);
            }
            let row = client.query_one(
                "SELECT connection_key FROM conn_key_map WHERE composite = $1",
                &[&composite],
            )?;
            row.try_get(0)
        })
    }

    fn publish_peer_addr(&mut self, topic: &str, addr: &str, client_name: &str) -> DbResult<()> {
        self.with_client(|client| {
            client.execute(
                "DELETE FROM topic_addr WHERE topic = $1 AND client_name = $2 AND addr <> $3",
                &[&topic, &client_name, &addr],
            )?;
            client.execute(
                "INSERT INTO topic_addr (topic, addr, client_name) VALUES ($1, $2, $3)
                 ON CONFLICT (topic, addr) DO UPDATE SET client_name = EXCLUDED.client_name",
                &[&topic, &addr, &client_name],
            )?;
            Ok(())
        })?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn save_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let name = self.unique_name.clone();
        self.with_client(|client| {
            let saved = client.execute(
                "INSERT INTO peer_addr (client_name, addr) VALUES ($1, $2)
                 ON CONFLICT (client_name, addr) DO NOTHING",
                &[&name, &addr],
            )?;
            Ok(saved > 0)
        })
    }

    fn get_peer_addrs(&mut self) -> DbResult<Vec<String>> {
        let name = self.unique_name.clone();
        self.with_client(|client| {
            let rows = client.query(
                "SELECT addr FROM peer_addr WHERE client_name = $1 ORDER BY addr",
                &[&name],
            )?;
            Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
        })
    }

    fn remove_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let name = self.unique_name.clone();
        self.with_client(|client| {
            let removed = client.execute(
                "DELETE FROM peer_addr WHERE client_name = $1 AND addr = $2",
                &[&name, &addr],
            )?;
            Ok(removed > 0)
        })
    }

    fn register_sender_hello(
        &mut self,
        sender_name: &str,
        sender_topic: &str,
        sender_addr: &str,
    ) -> DbResult<i32> {
        let composite = connection_composite(sender_name, sender_topic, &self.unique_name);
        let key: i32 = self.with_client(|client| {
            let mut tx = client.transaction()?;
            let bound = |c: &mut postgres::Transaction<'_>| -> std::result::Result<Option<i32>, Error> {
                c.query_opt(
                    "SELECT connection_key FROM conn_key_map WHERE composite = $1",
                    &[&composite],
                )?
                .map(|r| r.try_get(0))
                .transpose()
            };
            let key = match bound(&mut tx)? {
                Some(k) => k,
                None => {
                    // Fresh ids come from `seq`: a bound key is never issued twice.
                    let id: i32 = tx
                        .query_one("UPDATE seq SET v = v + 1 WHERE id = 1 RETURNING v", &[])?
                        .try_get(0)?;
                    let n = tx.execute(
                        "INSERT INTO conn_key_map (composite, connection_key, sender_name, source_topic)
                         VALUES ($1, $2, $3, $4)
                         ON CONFLICT DO NOTHING",
                        &[&composite, &id, &sender_name, &sender_topic],
                    )?;
                    if n > 0 {
                        id
                    } else {
                        // Registered concurrently.
                        bound(&mut tx)?.unwrap_or(id)
                    }
                }
            };
            tx.execute(
                "INSERT INTO conn_sender (connection_key, sender_topic) VALUES ($1, $2)
                 ON CONFLICT (connection_key) DO UPDATE SET sender_topic = EXCLUDED.sender_topic",
                &[&key, &sender_topic],
            )?;
            if !sender_addr.is_empty() {
                // The hello is the sender's current address: drop what it advertised before.
                tx.execute(
                    "DELETE FROM topic_addr WHERE topic = $1 AND client_name = $2 AND addr <> $3",
                    &[&sender_topic, &sender_name, &sender_addr],
                )?;
                tx.execute(
                    "INSERT INTO topic_addr (topic, addr, client_name) VALUES ($1, $2, $3)
                     ON CONFLICT (topic, addr) DO UPDATE SET client_name = EXCLUDED.client_name",
                    &[&sender_topic, &sender_addr, &sender_name],
                )?;
            }
            tx.commit()?;
            Ok(key)
        })?;
        if !sender_addr.is_empty() {
            self.init_addresses_of_topic(sender_topic)?;
        }
        Ok(key)
    }

    fn get_topic_key(&mut self, topic: &str) -> DbResult<i32> {
        if let Some(k) = self.topic_key_cache.get(topic) {
            return Ok(*k);
        }
        if let Some(k) = self.with_client(|client| {
            if let Some(row) =
                client.query_opt("SELECT k FROM topic_key WHERE topic = $1", &[&topic])?
            {
                Ok(Some(row.try_get(0)?))
            } else {
                Ok(None)
            }
        })? {
            self.topic_key_cache.insert(topic.to_owned(), k);
            return Ok(k);
        }
        let id = self.next_connection_id()?;
        let key: i32 = self.with_client(|client| {
            let inserted = client.execute(
                "INSERT INTO topic_key (topic, k) VALUES ($1, $2) ON CONFLICT (topic) DO NOTHING",
                &[&topic, &id],
            )?;
            if inserted > 0 {
                Ok(id)
            } else {
                let row =
                    client.query_one("SELECT k FROM topic_key WHERE topic = $1", &[&topic])?;
                row.try_get(0)
            }
        })?;
        self.topic_key_cache.insert(topic.to_owned(), key);
        Ok(key)
    }

    fn set_sender_topic_by_connection_key_from_sender(
        &mut self,
        connection_key: i32,
    ) -> DbResult<()> {
        let source_topic = self.source_topic.clone();
        self.with_client(|client| {
            client.execute(
                "INSERT INTO conn_sender (connection_key, sender_topic) VALUES ($1, $2)
                 ON CONFLICT (connection_key) DO UPDATE SET sender_topic = EXCLUDED.sender_topic",
                &[&connection_key, &source_topic],
            )?;
            Ok(())
        })
    }

    fn get_sender_topic_by_connection_key(&mut self, connection_key: i32) -> DbResult<String> {
        self.with_client(|client| {
            let row = client.query_opt(
                "SELECT sender_topic FROM conn_sender WHERE connection_key = $1",
                &[&connection_key],
            )?;
            match row {
                Some(r) => r.try_get(0),
                None => Ok(String::new()),
            }
        })
    }

    fn set_last_mess_number_from_listener(
        &mut self,
        connection_key: i32,
        prev: u64,
        val: u64,
    ) -> DbResult<bool> {
        let v = i64::try_from(val).map_err(|_| DbError::new("mess_number too large for i64"))?;
        let p = i64::try_from(prev).map_err(|_| DbError::new("mess_number too large for i64"))?;
        self.with_session(|client, stmts| {
            let update = cached_stmt(client, &mut stmts.update, UPDATE_MESS_NUMBER_SQL)?;
            let mut n = client.execute(update, &[&connection_key, &v, &p])?;
            // A missing row counts as 0 (bind-time read failed, nothing saved yet).
            if n == 0 && p == 0 {
                let insert = cached_stmt(client, &mut stmts.insert, INSERT_MESS_NUMBER_SQL)?;
                n = client.execute(insert, &[&connection_key, &v])?;
                if n == 0 {
                    // The sender created the row meanwhile.
                    n = client.execute(update, &[&connection_key, &v, &p])?;
                }
            }
            Ok(n == 1)
        })
    }

    fn get_last_mess_number_for_listener(&mut self, connection_key: i32) -> DbResult<u64> {
        self.get_last_mess_number_for_sender(connection_key)
    }

    fn get_last_mess_number_for_sender(&mut self, connection_key: i32) -> DbResult<u64> {
        match self.with_session(|client, stmts| {
            let select = cached_stmt(client, &mut stmts.select, SELECT_MESS_NUMBER_SQL)?;
            if let Some(row) = client.query_opt(select, &[&connection_key])? {
                let v: i64 = row.try_get(0)?;
                Ok(Some(v))
            } else {
                Ok(None)
            }
        })? {
            Some(v) => Ok(u64::try_from(v).map_err(|_| DbError::new("invalid mess_number"))?),
            None => {
                self.init_last_mess_number_from_sender(connection_key)?;
                Ok(0)
            }
        }
    }

    fn save_messages_from_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        mess: Vec<Message>,
    ) -> DbResult<()> {
        const INSERT_MESSAGES_SQL: &str = "INSERT INTO conn_messages (connection_key, payload) \
             SELECT $1, p FROM unnest($2::bytea[]) WITH ORDINALITY AS t(p, ord) ORDER BY ord";
        let encoded = crate::store::encode_and_free_messages(mempool, mess);
        if encoded.is_empty() {
            return Ok(());
        }
        self.with_session(|client, stmts| {
            let insert_stmt = cached_stmt(client, &mut stmts.insert_messages, INSERT_MESSAGES_SQL)?;
            client.execute(insert_stmt, &[&connection_key, &encoded])?;
            Ok(())
        })
    }

    fn load_messages_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Vec<Message>> {
        const SELECT_MESSAGES_SQL: &str =
            "SELECT id, payload FROM conn_messages WHERE connection_key = $1 ORDER BY id ASC";
        const DELETE_MESSAGES_SQL: &str =
            "DELETE FROM conn_messages WHERE connection_key = $1 AND id <= $2";
        self.with_session(|client, stmts| {
            let select_stmt = cached_stmt(client, &mut stmts.select_messages, SELECT_MESSAGES_SQL)?;
            let delete_stmt = cached_stmt(client, &mut stmts.delete_messages, DELETE_MESSAGES_SQL)?;
            let mut tx = client.transaction()?;
            let rows = tx.query(select_stmt, &[&connection_key])?;
            if rows.is_empty() {
                return Ok(Ok(Vec::new()));
            }
            let mut pairs: Vec<(i64, &[u8])> = Vec::with_capacity(rows.len());
            for row in &rows {
                pairs.push((row.try_get(0)?, row.try_get(1)?));
            }
            let (out, saw_corrupt) =
                match crate::store::decode_messages(mempool, &pairs, |(_, b)| *b) {
                    Ok(v) => v,
                    Err(msg) => return Ok(Err(DbError::new(msg))),
                };
            if saw_corrupt {
                print_error!("postgres load_messages_for_sender: !Message::from_stream");
                if out.is_empty() {
                    return Ok(Err(DbError::new(
                        "failed to decode stored message in conn_messages",
                    )));
                }
            }
            let last_ok_id = pairs[out.len() - 1].0;
            tx.execute(delete_stmt, &[&connection_key, &last_ok_id])?;
            tx.commit()?;
            Ok(Ok(out.into_inner()))
        })?
    }

    fn load_last_message_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Option<Message>> {
        const SELECT_LAST_MESSAGE_SQL: &str =
            "SELECT payload FROM conn_messages WHERE connection_key = $1 ORDER BY id DESC LIMIT 1";
        let payload: Option<Vec<u8>> = self.with_session(|client, stmts| {
            let stmt = cached_stmt(
                client,
                &mut stmts.select_last_message,
                SELECT_LAST_MESSAGE_SQL,
            )?;
            if let Some(row) = client.query_opt(stmt, &[&connection_key])? {
                Ok(Some(row.try_get(0)?))
            } else {
                Ok(None)
            }
        })?;
        let mut out = None;
        if let Some(b) = payload {
            match crate::store::decode_one_message(mempool, &b).map_err(DbError::new)? {
                Some(mess) => out = Some(mess),
                None => {
                    print_error!("postgres load_last_message_for_sender: !Message::from_stream");
                    return Err(DbError::new(
                        "failed to decode stored last message in conn_messages",
                    ));
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
static TEST_DB_LOCK: TestDbMutex<()> = TestDbMutex::new(());

/// Serializes access to the shared integration-test database (parallel `cargo test` safe).
#[cfg(test)]
pub fn test_db_lock() -> std::sync::MutexGuard<'static, ()> {
    TEST_DB_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Clears liner tables. Caller must hold [`test_db_lock`] (see store postgres tests).
#[cfg(test)]
pub(crate) fn test_reset_tables_inner(url: &str) {
    const TRUNCATE_SQL: &str = r"
TRUNCATE TABLE conn_messages, conn_mess_number, conn_sender, topic_key,
        conn_key_map, sender_listener, topic_addr, peer_addr;
UPDATE seq SET v = 0 WHERE id = 1;
";
    let mut client = Client::connect(url, NoTls).expect("postgres connect for test reset");
    if let Err(e) = client.batch_execute(TRUNCATE_SQL) {
        let missing = e
            .as_db_error()
            .is_some_and(|db| db.code().code() == "42P01");
        if missing {
            ensure_schema_inner(&mut client).expect("postgres test schema");
            client
                .batch_execute(TRUNCATE_SQL)
                .expect("postgres test_reset_tables");
        } else {
            panic!("postgres test_reset_tables: {e:?}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    macro_rules! require_pg_url {
        () => {{
            match std::env::var("LINER_TEST_POSTGRES_URL") {
                Ok(u) => u,
                Err(_) => {
                    eprintln!(
                        "skip {}: LINER_TEST_POSTGRES_URL unset",
                        std::module_path!()
                    );
                    return;
                }
            }
        }};
    }

    fn fresh_db(unique_name: &str, url: &str) -> Postgres {
        test_reset_tables_inner(url);
        Postgres::new(unique_name, url).expect("Postgres::new")
    }

    #[test]
    fn postgres_register_sender_hello_binds_each_channel_once() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("pg_hello_listener", &url);
        let a = db
            .register_sender_hello("pg_hello_a", "pg_hello_t", "")
            .unwrap();
        let b = db
            .register_sender_hello("pg_hello_b", "pg_hello_t", "")
            .unwrap();
        assert_eq!((a, b), (1, 2));
        // A bound channel keeps its key; a new sender with the same topic gets its own.
        assert_eq!(
            db.register_sender_hello("pg_hello_a", "pg_hello_t", "")
                .unwrap(),
            a
        );
        assert_eq!(
            db.register_sender_hello("pg_hello_c", "pg_hello_t", "")
                .unwrap(),
            3
        );
        assert_eq!(
            db.get_sender_topic_by_connection_key(b).unwrap(),
            "pg_hello_t"
        );
    }

    #[test]
    fn postgres_register_sender_hello_keeps_a_sender_allocated_key() {
        // One database for both clients: the sender allocated its channel key itself.
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut sender = fresh_db("pg_hello_sender", &url);
        sender.set_source_topic("pg_hello_src");
        // The channel is named after the listener it leads to.
        let own = sender
            .get_connection_key_for_sender("pg_hello_listener")
            .unwrap();
        let mut listener = Postgres::new("pg_hello_listener", &url).expect("Postgres::new");
        assert_eq!(
            listener
                .register_sender_hello("pg_hello_sender", "pg_hello_src", "")
                .unwrap(),
            own
        );
        // The listener's own channels never reuse the sender's key.
        assert!(
            listener
                .get_connection_key_for_sender("pg_hello_other")
                .unwrap()
                > own
        );
    }

    #[test]
    fn postgres_register_sender_hello_publishes_the_sender_address() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("pg_hello_listener", &url);
        db.register_sender_hello("pg_hello_a", "pg_hello_t", "10.0.0.1:4000")
            .unwrap();
        assert_eq!(
            db.get_addresses_of_topic(true, "pg_hello_t").unwrap(),
            vec!["10.0.0.1:4000"]
        );
        assert_eq!(
            db.get_listener_unique_name("pg_hello_t", "10.0.0.1:4000")
                .unwrap(),
            "pg_hello_a"
        );
        db.register_sender_hello("pg_hello_b", "pg_hello_u", "")
            .unwrap();
        assert!(db
            .get_addresses_of_topic(true, "pg_hello_u")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn postgres_message_queue_drain_and_peek() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("u", &url);
        db.set_source_topic("st");
        let ck = 42i32;
        let pool = Arc::new(Mutex::new(Mempool::new()));
        db.save_messages_from_sender(&pool, ck, vec![]).unwrap();
        let big = vec![0xCDu8; 20_000];
        let msgs = vec![
            Message::new(&pool, ck, 10, 1, b"a", true).unwrap(),
            Message::new(&pool, ck, 10, 2, &big, true).unwrap(),
            Message::new(&pool, ck, 10, 3, b"c", true).unwrap(),
            Message::new(&pool, ck, 10, 4, b"d", true).unwrap(),
            Message::new(&pool, ck, 10, 5, b"e", true).unwrap(),
        ];
        db.save_messages_from_sender(&pool, ck, msgs).unwrap();

        let peek = db.load_last_message_for_sender(&pool, ck).unwrap().unwrap();
        assert_eq!(peek.number_mess, 5);
        peek.free(&pool);

        let mut loaded = db.load_messages_for_sender(&pool, ck).unwrap();
        let nums: Vec<u64> = loaded.iter().map(|m| m.number_mess).collect();
        assert_eq!(nums, vec![1, 2, 3, 4, 5]);
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mid = loaded.remove(1);
        let n = mid.take_data_result(&pool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..n], big.as_slice());
        Message::free_all(&mut loaded, &pool);

        let empty = db.load_messages_for_sender(&pool, ck).unwrap();
        assert!(empty.is_empty());
        assert!(db
            .load_last_message_for_sender(&pool, ck)
            .unwrap()
            .is_none());
    }

    #[test]
    fn postgres_open_store_box_dyn_store() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        test_reset_tables_inner(&url);
        let mut db = crate::store::open_store(
            "u",
            crate::store::StoreBackend::Postgres { url: url.clone() },
        )
        .unwrap();
        db.set_source_topic("t");
        db.set_source_localhost("127.0.0.1:1");
        db.regist_topic("t").unwrap();
        let addrs = db.get_addresses_of_topic(true, "t").unwrap();
        assert_eq!(addrs.len(), 1);
    }

    #[test]
    fn postgres_remove_sender_listener_drops_unnamed_only_for_peer_addr() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("me", &url);
        db.set_source_topic("me");
        db.save_listener_for_sender("127.0.0.1:1", "news", "")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:2", "news", "")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:3", "news", "peer2")
            .unwrap();

        db.remove_sender_listener("news", "peer1", "127.0.0.1:1")
            .unwrap();
        let mut left = db.get_listeners_of_sender().unwrap();
        left.sort();
        assert_eq!(
            left,
            vec![
                ("127.0.0.1:2".to_string(), "news".to_string()),
                ("127.0.0.1:3".to_string(), "news".to_string()),
            ]
        );

        // Empty listener_addr (older peer) deletes named rows only and preserves unnamed rows.
        db.remove_sender_listener("news", "peer2", "").unwrap();
        let left2 = db.get_listeners_of_sender().unwrap();
        assert_eq!(left2, vec![("127.0.0.1:2".to_string(), "news".to_string())]);
    }

    #[test]
    fn postgres_clear_stored_messages_does_not_cross_colon_prefix() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        test_reset_tables_inner(&url);
        let pool = Arc::new(Mutex::new(Mempool::new()));

        let mut s1 = Postgres::new("a", &url).unwrap();
        s1.set_source_topic("b");
        let mut s2 = Postgres::new("a:b", &url).unwrap();
        s2.set_source_topic("c");

        let ck1 = s1.get_connection_key_for_sender("peer").unwrap();
        let ck2 = s2.get_connection_key_for_sender("peer").unwrap();
        let m1 = Message::new(&pool, ck1, 1, 1, b"one", true).unwrap();
        let m2 = Message::new(&pool, ck2, 1, 1, b"two", true).unwrap();
        s1.save_messages_from_sender(&pool, ck1, vec![m1]).unwrap();
        s2.save_messages_from_sender(&pool, ck2, vec![m2]).unwrap();

        s1.clear_stored_messages().unwrap();

        assert_eq!(s1.count_pending_messages(ck1).unwrap(), 0);
        assert_eq!(s2.count_pending_messages(ck2).unwrap(), 1);
    }

    #[test]
    fn postgres_remove_listener_routes_for_topic_clears_all_senders_and_keeps_other_topics() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        test_reset_tables_inner(&url);

        let mut s1 = Postgres::new("sender1", &url).unwrap();
        s1.set_source_topic("t_s1");
        let mut s2 = Postgres::new("sender2", &url).unwrap();
        s2.set_source_topic("t_s2");
        let mut listener = Postgres::new("peer1", &url).unwrap();
        listener.set_source_topic("t_peer1");
        listener.set_source_localhost("127.0.0.1:1");

        s1.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_b", "peer1")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:2", "topic_a", "peer2")
            .unwrap();
        s2.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();

        listener
            .remove_listener_routes_for_topic("topic_a")
            .unwrap();

        let mut s1_left = s1.get_listeners_of_sender().unwrap();
        s1_left.sort();
        assert_eq!(
            s1_left,
            vec![
                ("127.0.0.1:1".to_string(), "topic_b".to_string()),
                ("127.0.0.1:2".to_string(), "topic_a".to_string()),
            ]
        );
        assert!(s2.get_listeners_of_sender().unwrap().is_empty());
    }

    #[test]
    fn postgres_unregist_topic_and_remove_routes_rolls_back_on_route_delete_error() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        test_reset_tables_inner(&url);

        let mut s1 = Postgres::new("sender1", &url).unwrap();
        s1.set_source_topic("t_s1");
        let mut listener = Postgres::new("peer1", &url).unwrap();
        listener.set_source_topic("t_peer1");
        listener.set_source_localhost("127.0.0.1:1");

        listener.regist_topic("topic_a").unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();
        assert_eq!(
            listener.get_addresses_of_topic(false, "topic_a").unwrap(),
            vec!["127.0.0.1:1".to_string()]
        );

        struct DropFailTrigger(String);
        impl Drop for DropFailTrigger {
            fn drop(&mut self) {
                if let Ok(mut c) = Postgres::connect_and_configure(&self.0) {
                    let _ = c.batch_execute(
                        "DROP TRIGGER IF EXISTS fail_sender_listener_delete ON sender_listener;
                         DROP FUNCTION IF EXISTS fail_sender_listener_delete_fn();",
                    );
                }
            }
        }
        let _drop_trigger = DropFailTrigger(url.clone());

        listener
            .with_client(|client| {
                client.batch_execute(
                    "DROP TRIGGER IF EXISTS fail_sender_listener_delete ON sender_listener;
                     CREATE OR REPLACE FUNCTION fail_sender_listener_delete_fn()
                     RETURNS trigger AS $$
                     BEGIN
                         RAISE EXCEPTION 'injected delete failure';
                     END;
                     $$ LANGUAGE plpgsql;
                     CREATE TRIGGER fail_sender_listener_delete
                     BEFORE DELETE ON sender_listener
                     FOR EACH ROW EXECUTE FUNCTION fail_sender_listener_delete_fn();",
                )
            })
            .unwrap();

        let res = listener.unregist_topic_and_remove_routes("topic_a");
        drop(_drop_trigger);

        // `postgres` 0.19 formats server errors via Display as literal `"db error"`.
        let err = res.expect_err("transaction must fail when sender_listener delete fails");
        assert!(
            err.to_string().contains("db error"),
            "unexpected error: {err}"
        );

        assert_eq!(
            listener.get_addresses_of_topic(true, "topic_a").unwrap(),
            vec!["127.0.0.1:1".to_string()],
            "topic_addr delete must be rolled back"
        );
        assert_eq!(
            listener.get_addresses_of_topic(false, "topic_a").unwrap(),
            vec!["127.0.0.1:1".to_string()],
            "topic_addr cache must stay intact after rollback"
        );
        assert_eq!(
            s1.get_listeners_of_sender().unwrap(),
            vec![("127.0.0.1:1".to_string(), "topic_a".to_string())]
        );

        listener.regist_topic("topic_b").unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_b", "peer1")
            .unwrap();
        assert!(listener
            .unregist_topic_and_remove_routes("topic_a")
            .unwrap()
            .is_none());
        assert!(listener
            .get_addresses_of_topic(false, "topic_a")
            .unwrap()
            .is_empty());
        assert_eq!(
            listener.get_addresses_of_topic(true, "topic_b").unwrap(),
            vec!["127.0.0.1:1".to_string()]
        );
        assert_eq!(
            s1.get_listeners_of_sender().unwrap(),
            vec![("127.0.0.1:1".to_string(), "topic_b".to_string())]
        );
    }

    #[test]
    #[ignore]
    fn peer_addr_is_saved_listed_and_removed_and_survives_clear() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("peer_addr_u", &url);
        // Both stores are made before the first address is saved: `fresh_db` resets the
        // tables, `peer_addr` included.
        let mut other = fresh_db("peer_addr_other", &url);
        db.set_source_topic("t_peer_addr");
        db.set_source_localhost("127.0.0.1:9997");
        let a = "127.0.0.1:5001";
        let b = "127.0.0.1:5002";

        assert!(db.save_peer_addr(a).unwrap());
        assert!(!db.save_peer_addr(a).unwrap(), "saved already");
        assert!(db.save_peer_addr(b).unwrap());
        assert_eq!(db.get_peer_addrs().unwrap(), vec![a, b]);
        assert!(
            other.get_peer_addrs().unwrap().is_empty(),
            "the list belongs to unique_name"
        );

        db.clear_stored_messages().expect("clear_stored_messages");
        assert_eq!(
            db.get_peer_addrs().unwrap(),
            vec![a, b],
            "peers are not stored messages"
        );

        assert!(db.remove_peer_addr(a).unwrap());
        assert!(!db.remove_peer_addr(a).unwrap(), "it is not saved any more");
        assert!(db.remove_peer_addr(b).unwrap());
        assert!(db.get_peer_addrs().unwrap().is_empty());
    }

    /// The test reset wipes `peer_addr` with the other tables: peers saved by one test do not
    /// reach the next one (`10.md`, 3.4).
    #[test]
    #[ignore]
    fn peer_addr_is_wiped_by_the_test_reset() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("peer_addr_reset", &url);
        db.set_source_topic("t_peer_addr_reset");
        db.set_source_localhost("127.0.0.1:9996");
        let a = "127.0.0.1:5003";
        assert!(db.save_peer_addr(a).unwrap());
        assert_eq!(db.get_peer_addrs().unwrap(), vec![a]);

        let _reset = fresh_db("peer_addr_reset", &url);
        assert!(
            db.get_peer_addrs().unwrap().is_empty(),
            "the test reset kept the saved peers"
        );
    }

    #[test]
    #[ignore]
    fn postgres_reconnects_after_backend_terminated() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("reconn_u", &url);
        db.set_source_topic("t_reconn");
        db.set_source_localhost("127.0.0.1:9999");

        let old_pid: i32 = db
            .with_client(|c| c.query_one("SELECT pg_backend_pid()", &[])?.try_get(0))
            .expect("query initial backend pid");

        let mut killer = Client::connect(&url, NoTls).expect("connect killer");
        let terminated: bool = killer
            .query_one("SELECT pg_terminate_backend($1)", &[&old_pid])
            .expect("terminate backend")
            .try_get(0)
            .expect("terminated flag");
        assert!(terminated);

        // Next Store operation must transparently reconnect once and succeed.
        db.regist_topic("t_reconn")
            .expect("regist_topic should succeed after auto-reconnect");
        let addrs = db.get_addresses_of_topic(true, "t_reconn").unwrap();
        assert_eq!(addrs, vec!["127.0.0.1:9999"]);

        let new_pid: i32 = db
            .with_client(|c| c.query_one("SELECT pg_backend_pid()", &[])?.try_get(0))
            .expect("query reconnected backend pid");
        assert_ne!(old_pid, new_pid);
    }

    #[test]
    #[ignore]
    fn postgres_init_and_reconnect_do_not_block_on_reader_tx() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("lock_u1", &url);
        db.set_source_topic("t_lock");
        db.set_source_localhost("127.0.0.1:9998");

        // Hold ACCESS SHARE on sender_listener inside an open transaction.
        let mut reader = Client::connect(&url, NoTls).expect("connect reader");
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM sender_listener;")
            .unwrap();

        let t0 = std::time::Instant::now();
        let db2 = Postgres::new("lock_u2", &url)
            .expect("Postgres::new must skip ALTER TABLE when columns already exist");
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(2),
            "Postgres::new blocked on reader tx: {:?}",
            t0.elapsed()
        );
        drop(db2);
        reader.batch_execute("ROLLBACK;").unwrap();
        drop(reader);

        // Temporarily rename an optional migrated column (avoiding DROP COLUMN tombstones
        // toward Postgres's 1600-column limit) so that any schema-init path (connect_and_init)
        // would have to execute ALTER TABLE ... ADD COLUMN and block on ACCESS EXCLUSIVE,
        // whereas connect_and_configure skips DDL and completes immediately.
        struct RestoreClientNameCol(String);
        impl Drop for RestoreClientNameCol {
            fn drop(&mut self) {
                if let Ok(mut c) = Postgres::connect_and_configure(&self.0) {
                    let has_tmp =
                        column_exists(&mut c, "sender_listener", "client_name_r7").unwrap_or(false);
                    let has_orig =
                        column_exists(&mut c, "sender_listener", "client_name").unwrap_or(false);
                    if has_tmp && !has_orig {
                        let _ = c.batch_execute(
                            "ALTER TABLE sender_listener RENAME COLUMN client_name_r7 TO client_name;",
                        );
                    }
                }
            }
        }
        let _restore_col = RestoreClientNameCol(url.clone());
        let mut locker = Postgres::connect_and_configure(&url).expect("connect locker");
        locker
            .batch_execute(
                "ALTER TABLE sender_listener RENAME COLUMN client_name TO client_name_r7;",
            )
            .unwrap();

        // Hold ACCESS EXCLUSIVE on sender_listener: connect_and_init would try to re-add
        // client_name and hit lock_timeout, while regist_topic (touching only `topic_addr`)
        // over connect_and_configure completes immediately.
        locker
            .batch_execute("BEGIN; LOCK TABLE sender_listener IN ACCESS EXCLUSIVE MODE;")
            .unwrap();

        // 1) Reactive reconnect path (with_client retry after pg_terminate_backend).
        let old_pid: i32 = db
            .with_client(|c| c.query_one("SELECT pg_backend_pid()", &[])?.try_get(0))
            .expect("query pid");
        let mut killer = Client::connect(&url, NoTls).expect("connect killer");
        let _: bool = killer
            .query_one("SELECT pg_terminate_backend($1)", &[&old_pid])
            .unwrap()
            .get(0);

        let t1 = std::time::Instant::now();
        db.regist_topic("t_lock")
            .expect("reactive reconnect must use connect_and_configure and not run DDL");
        assert!(
            t1.elapsed() < std::time::Duration::from_secs(2),
            "reactive reconnect blocked on DDL lock: {:?}",
            t1.elapsed()
        );

        // 2) Proactive reconnect path (with_client when self.session is None / closed).
        db.session = None;
        let t2 = std::time::Instant::now();
        db.regist_topic("t_lock_proactive")
            .expect("proactive reconnect must use connect_and_configure and not run DDL");
        assert!(
            t2.elapsed() < std::time::Duration::from_secs(2),
            "proactive reconnect blocked on DDL lock: {:?}",
            t2.elapsed()
        );

        locker.batch_execute("ROLLBACK;").unwrap();
        drop(locker);
        drop(_restore_col);

        // Verify the column is restored so subsequent tests see the intact schema.
        let mut verifier = Postgres::connect_and_configure(&url).expect("connect verifier");
        assert!(
            column_exists(&mut verifier, "sender_listener", "client_name").unwrap(),
            "client_name column must be restored after test"
        );
        assert!(
            !column_exists(&mut verifier, "sender_listener", "client_name_r7").unwrap(),
            "temporary renamed column must not remain after test"
        );
    }

    #[test]
    #[ignore]
    fn postgres_load_messages_for_sender_returns_valid_prefix_and_preserves_corrupt() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut store = fresh_db("pg_corrupt_u", &url);
        store.set_source_topic("src_t");

        let ck = 77i32;
        let pool = Arc::new(Mutex::new(Mempool::new()));
        let msg1 = Message::new(&pool, ck, 10, 1, b"valid-1", true).unwrap();
        let msg2 = Message::new(&pool, ck, 10, 2, b"valid-2", true).unwrap();
        store
            .save_messages_from_sender(&pool, ck, vec![msg1, msg2])
            .unwrap();

        store
            .with_client(|c| {
                c.execute(
                    "INSERT INTO conn_messages(connection_key, payload) VALUES ($1, $2)",
                    &[&ck, &b"corrupt-non-bincode-payload".as_slice()],
                )?;
                Ok(())
            })
            .unwrap();

        let mut prefix = store
            .load_messages_for_sender(&pool, ck)
            .expect("valid prefix before corrupt row should be returned");
        assert_eq!(prefix.len(), 2);
        for m in prefix.drain(..) {
            m.free(&pool);
        }
        assert_eq!(store.count_pending_messages(ck).unwrap(), 1);

        let res = store.load_messages_for_sender(&pool, ck);
        assert!(res.is_err(), "expected decode error on corrupt payload");
        let last_res = store.load_last_message_for_sender(&pool, ck);
        assert!(
            last_res.is_err(),
            "load_last_message_for_sender should also return Err on corrupt payload"
        );
        assert_eq!(store.count_pending_messages(ck).unwrap(), 1);
    }

    #[test]
    #[ignore]
    fn postgres_ack_cas_and_get_work_across_repeated_calls_and_reconnect() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        let mut db = fresh_db("pg_ack_u", &url);

        let (ck1, ck2, ck3, ck4, ck5) = (88i32, 89i32, 90i32, 91i32, 92i32);
        // Missing row with prev > 0 must reject without inserting.
        assert!(!db.set_last_mess_number_from_listener(ck4, 1, 5).unwrap());
        // Missing row with prev == 0 inserts.
        assert!(db.set_last_mess_number_from_listener(ck1, 0, 5).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 5);
        // Repeated calls reuse cached statements.
        assert!(db.set_last_mess_number_from_listener(ck1, 5, 9).unwrap());
        assert!(!db.set_last_mess_number_from_listener(ck1, 10, 11).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 9);
        // Missing row via get initializes to 0.
        assert_eq!(db.get_last_mess_number_for_sender(ck2).unwrap(), 0);
        assert!(db.set_last_mess_number_from_listener(ck2, 0, 4).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck2).unwrap(), 4);

        // Simulate reconnect: statements must be dropped and re-prepared on the new session.
        db.session = None;
        assert!(db.set_last_mess_number_from_listener(ck1, 9, 12).unwrap());
        assert!(db.set_last_mess_number_from_listener(ck3, 0, 3).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 12);
        assert_eq!(db.get_last_mess_number_for_sender(ck3).unwrap(), 3);
        assert_eq!(db.get_last_mess_number_for_sender(ck4).unwrap(), 0);

        // Reactive reconnect with warm ack_stmts: drop backend externally without clearing session.
        let old_pid: i32 = db
            .with_client(|c| c.query_one("SELECT pg_backend_pid()", &[])?.try_get(0))
            .expect("query backend pid before terminate");
        let mut killer = Client::connect(&url, NoTls).expect("connect killer");
        let terminated: bool = killer
            .query_one("SELECT pg_terminate_backend($1)", &[&old_pid])
            .expect("terminate backend")
            .try_get(0)
            .expect("terminated flag");
        assert!(terminated);
        assert!(db.set_last_mess_number_from_listener(ck1, 12, 15).unwrap());
        assert!(db.set_last_mess_number_from_listener(ck5, 0, 1).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 15);
        assert_eq!(db.get_last_mess_number_for_sender(ck5).unwrap(), 1);
        let new_pid: i32 = db
            .with_client(|c| c.query_one("SELECT pg_backend_pid()", &[])?.try_get(0))
            .expect("query backend pid after reconnect");
        assert_ne!(old_pid, new_pid);
    }

    #[test]
    fn postgres_clear_stored_messages_propagates_catalog_error_for_legacy_row() {
        let url = require_pg_url!();
        let _lock = test_db_lock();
        test_reset_tables_inner(&url);

        // Missing catalog entry for legacy row still succeeds and removes the route.
        let mut db = Postgres::new("r8_sender", &url).unwrap();
        db.set_source_topic("r8_src");
        db.save_listener_for_sender("127.0.0.1:9", "r8_missing", "")
            .unwrap();
        db.clear_stored_messages().unwrap();
        assert!(db.get_listeners_of_sender().unwrap().is_empty());

        // Real DB error during catalog lookup must propagate and preserve sender_listener.
        let mut db = Postgres::new("r8_sender", &url).unwrap();
        db.set_source_topic("r8_src");
        db.save_listener_for_sender("127.0.0.1:9", "r8_news", "")
            .unwrap();

        struct RestoreTopicAddr(String);
        impl Drop for RestoreTopicAddr {
            fn drop(&mut self) {
                if let Ok(mut c) = Postgres::connect_and_configure(&self.0) {
                    let _ =
                        c.batch_execute("ALTER TABLE IF EXISTS topic_addr_r8 RENAME TO topic_addr");
                }
            }
        }
        let _restore = RestoreTopicAddr(url.clone());
        db.with_client(|c| {
            c.batch_execute("ALTER TABLE topic_addr RENAME TO topic_addr_r8")?;
            Ok(())
        })
        .unwrap();

        let res = db.clear_stored_messages();
        let left = db.get_listeners_of_sender().unwrap();
        drop(_restore);
        assert!(res.is_err(), "catalog error must not be swallowed");
        assert_eq!(
            left,
            vec![("127.0.0.1:9".to_string(), "r8_news".to_string())]
        );
    }
}
