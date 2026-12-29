//! SQLite-backed [`Store`](super::store::Store) implementation (parity with Redis `Redis`).

use crate::{mempool::Mempool, message::Message, print_error};

use super::store::{DbError, DbResult, Store};
use rusqlite::{params, Connection, OptionalExtension};

use std::collections::HashMap;
use std::sync::Mutex;

const BUSY_MS: i32 = 5000;

fn map_sql<T>(r: rusqlite::Result<T>) -> DbResult<T> {
    r.map_err(|e| DbError::new(e.to_string()))
}

/// Old files keyed sender_listener by (sender_key, addr): one topic per peer. SQLite cannot
/// change a primary key in place, so the table is rebuilt.
fn migrate_sender_listener_pk(conn: &Connection) -> DbResult<()> {
    let pk_cols: i64 = map_sql(conn.query_row(
        "SELECT count(*) FROM pragma_table_info('sender_listener') WHERE pk > 0",
        [],
        |r| r.get(0),
    ))?;
    if pk_cols == 3 {
        return Ok(());
    }
    let res = map_sql(conn.execute_batch(
        "BEGIN IMMEDIATE;
         CREATE TABLE sender_listener_new (
             sender_key TEXT NOT NULL,
             addr TEXT NOT NULL,
             listener_topic TEXT NOT NULL,
             client_name TEXT NOT NULL DEFAULT '',
             PRIMARY KEY (sender_key, addr, listener_topic)
         );
         INSERT OR IGNORE INTO sender_listener_new (sender_key, addr, listener_topic, client_name)
             SELECT sender_key, addr, listener_topic, client_name FROM sender_listener;
         DROP TABLE sender_listener;
         ALTER TABLE sender_listener_new RENAME TO sender_listener;
         COMMIT;",
    ));
    if res.is_err() && !conn.is_autocommit() {
        let _ = conn.execute_batch("ROLLBACK");
    }
    res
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

pub struct Sqlite {
    unique_name: String,
    source_topic: String,
    source_localhost: String,
    conn: Connection,
    topic_addr_cache: HashMap<String, Vec<String>>,
    topic_key_cache: HashMap<String, i32>,
    unique_name_cache: HashMap<String, String>,
}

impl Sqlite {
    pub fn new(unique_name: &str, path: &str) -> DbResult<Self> {
        let conn = map_sql(Connection::open(path))?;
        map_sql(conn.execute("PRAGMA foreign_keys = ON", []))?;
        map_sql(conn.pragma_update(None, "journal_mode", "WAL"))?;
        map_sql(conn.pragma_update(None, "busy_timeout", BUSY_MS))?;

        conn.execute_batch(
            r"
            CREATE TABLE IF NOT EXISTS seq (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                v INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO seq (id, v) VALUES (1, 0);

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
                v INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS conn_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                connection_key INTEGER NOT NULL,
                payload BLOB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_conn_messages_ck
                ON conn_messages(connection_key, id);
            ",
        )
        .map_err(|e| DbError::new(e.to_string()))?;

        fn table_has_column(conn: &Connection, table: &str, column: &str) -> DbResult<bool> {
            let mut stmt = conn
                .prepare(&format!("PRAGMA table_info({table})"))
                .map_err(|e| DbError::new(e.to_string()))?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| DbError::new(e.to_string()))?;
            for col in cols {
                if col.map_err(|e| DbError::new(e.to_string()))? == column {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        fn add_column_if_missing(
            conn: &Connection,
            table: &str,
            column: &str,
            col_def: &str,
        ) -> DbResult<()> {
            if table_has_column(conn, table, column)? {
                return Ok(());
            }
            let sql = format!("ALTER TABLE {table} ADD COLUMN {column} {col_def}");
            match conn.execute(&sql, []) {
                Ok(_) => Ok(()),
                Err(err) => {
                    if table_has_column(conn, table, column)? {
                        Ok(())
                    } else {
                        Err(DbError::new(err.to_string()))
                    }
                }
            }
        }
        add_column_if_missing(
            &conn,
            "sender_listener",
            "client_name",
            "TEXT NOT NULL DEFAULT ''",
        )?;
        add_column_if_missing(
            &conn,
            "conn_key_map",
            "sender_name",
            "TEXT NOT NULL DEFAULT ''",
        )?;
        add_column_if_missing(
            &conn,
            "conn_key_map",
            "source_topic",
            "TEXT NOT NULL DEFAULT ''",
        )?;
        migrate_sender_listener_pk(&conn)?;

        Ok(Sqlite {
            unique_name: unique_name.to_string(),
            source_topic: String::new(),
            source_localhost: String::new(),
            conn,
            topic_addr_cache: HashMap::new(),
            topic_key_cache: HashMap::new(),
            unique_name_cache: HashMap::new(),
        })
    }

    fn next_connection_id(&mut self) -> DbResult<i32> {
        let tx = map_sql(self.conn.transaction())?;
        map_sql(tx.execute("UPDATE seq SET v = v + 1 WHERE id = 1", []))?;
        let v: i32 = map_sql(tx.query_row("SELECT v FROM seq WHERE id = 1", [], |r| r.get(0)))?;
        map_sql(tx.commit())?;
        Ok(v)
    }

    const DELETE_TOPIC_ADDR_SQL: &'static str =
        "DELETE FROM topic_addr WHERE topic = ?1 AND addr = ?2";
    const DELETE_LISTENER_ROUTES_SQL: &'static str = "DELETE FROM sender_listener
             WHERE listener_topic = ?1
               AND (
                 (?2 != '' AND client_name = ?2)
                 OR (client_name = '' AND ?3 != '' AND addr = ?3)
               )";

    const SELECT_TOPIC_ADDR_SQL: &'static str =
        "SELECT addr, client_name FROM topic_addr WHERE topic = ?1 ORDER BY addr ASC";

    fn read_topic_addr_entries(conn: &Connection, topic: &str) -> DbResult<Vec<(String, String)>> {
        let mut stmt = map_sql(conn.prepare(Self::SELECT_TOPIC_ADDR_SQL))?;
        let rows = map_sql(stmt.query_map(params![topic], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        }))?;
        let mut entries: Vec<(String, String)> = Vec::new();
        for row in rows {
            entries.push(map_sql(row)?);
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
        let entries = Self::read_topic_addr_entries(&self.conn, topic)?;
        self.apply_topic_addr_entries(topic, entries);
        Ok(())
    }

    fn init_last_mess_number_from_sender(&mut self, connection_key: i32) -> DbResult<()> {
        let mut stmt = map_sql(self.conn.prepare_cached(INSERT_MESS_NUMBER_SQL))?;
        map_sql(stmt.execute(params![connection_key, 0i64]))?;
        Ok(())
    }
}

const UPDATE_MESS_NUMBER_SQL: &str =
    "UPDATE conn_mess_number SET v = ?2 WHERE connection_key = ?1 AND v >= ?3";
const INSERT_MESS_NUMBER_SQL: &str =
    "INSERT OR IGNORE INTO conn_mess_number (connection_key, v) VALUES (?1, ?2)";
const SELECT_MESS_NUMBER_SQL: &str = "SELECT v FROM conn_mess_number WHERE connection_key = ?1";

impl Store for Sqlite {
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
        map_sql(self.conn.execute(
            "INSERT OR REPLACE INTO topic_addr (topic, addr, client_name) VALUES (?1, ?2, ?3)",
            params![topic, localhost, unique],
        ))?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn unregist_topic(&mut self, topic: &str) -> DbResult<()> {
        let localhost = self.source_localhost.clone();
        map_sql(
            self.conn
                .execute(Self::DELETE_TOPIC_ADDR_SQL, params![topic, localhost]),
        )?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn remove_listener_routes_for_topic(&mut self, topic: &str) -> DbResult<()> {
        let localhost = self.source_localhost.clone();
        let unique = self.unique_name.clone();
        map_sql(self.conn.execute(
            Self::DELETE_LISTENER_ROUTES_SQL,
            params![topic, unique, localhost],
        ))?;
        Ok(())
    }

    fn unregist_topic_and_remove_routes(&mut self, topic: &str) -> DbResult<Option<DbError>> {
        let localhost = self.source_localhost.clone();
        let unique = self.unique_name.clone();
        let tx = map_sql(self.conn.transaction())?;
        map_sql(tx.execute(Self::DELETE_TOPIC_ADDR_SQL, params![topic, localhost]))?;
        map_sql(tx.execute(
            Self::DELETE_LISTENER_ROUTES_SQL,
            params![topic, unique, localhost],
        ))?;
        let entries = Self::read_topic_addr_entries(&tx, topic)?;
        map_sql(tx.commit())?;
        self.apply_topic_addr_entries(topic, entries);
        Ok(None)
    }

    fn clear_addresses_of_topic(&mut self) -> DbResult<()> {
        let topic = self.source_topic.clone();
        map_sql(
            self.conn
                .execute("DELETE FROM topic_addr WHERE topic = ?1", params![topic]),
        )?;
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
        let listeners: Vec<(String, String, String)> = {
            let mut stmt = map_sql(self.conn.prepare(
                "SELECT addr, listener_topic, client_name FROM sender_listener WHERE sender_key = ?1",
            ))?;
            let rows = map_sql(stmt.query_map(params![sk.as_str()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            }))?;
            let mut v = Vec::new();
            for row in rows {
                v.push(map_sql(row)?);
            }
            v
        };
        let mut connection_keys: Vec<i32> = Vec::new();
        // Direct lookup by (sender_name, source_topic) covers all keys created on the
        // current schema, including orphans after kill -9, without ':' prefix ambiguity.
        {
            let mut stmt = map_sql(self.conn.prepare(
                "SELECT connection_key FROM conn_key_map WHERE sender_name = ?1 AND source_topic = ?2",
            ))?;
            let rows = map_sql(stmt.query_map(
                params![self.unique_name.as_str(), self.source_topic.as_str()],
                |r| r.get::<_, i32>(0),
            ))?;
            for row in rows {
                connection_keys.push(map_sql(row)?);
            }
        }
        // Fallback for rows created before conn_key_map stored sender_name/source_topic.
        for (addr, listener_topic, client_name) in listeners {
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
        for connection_key in connection_keys {
            map_sql(self.conn.execute(
                "DELETE FROM conn_messages WHERE connection_key = ?1",
                params![connection_key],
            ))?;
            map_sql(self.conn.execute(
                "DELETE FROM conn_mess_number WHERE connection_key = ?1",
                params![connection_key],
            ))?;
        }
        map_sql(self.conn.execute(
            "DELETE FROM sender_listener WHERE sender_key = ?1",
            params![sk],
        ))?;
        Ok(())
    }

    fn save_listener_for_sender(
        &mut self,
        listener_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) -> DbResult<()> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        map_sql(self.conn.execute(
            "INSERT OR REPLACE INTO sender_listener (sender_key, addr, listener_topic, client_name) VALUES (?1, ?2, ?3, ?4)",
            params![sk, listener_addr, listener_topic, listener_name],
        ))?;
        Ok(())
    }

    fn remove_sender_listener(
        &mut self,
        listener_topic: &str,
        listener_name: &str,
        listener_addr: &str,
    ) -> DbResult<()> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        map_sql(self.conn.execute(
            "DELETE FROM sender_listener
             WHERE sender_key = ?1
               AND listener_topic = ?2
               AND (
                 (?3 != '' AND client_name = ?3)
                 OR (client_name = '' AND ?4 != '' AND addr = ?4)
               )",
            params![sk, listener_topic, listener_name, listener_addr],
        ))?;
        Ok(())
    }

    fn get_listeners_of_sender(&mut self) -> DbResult<Vec<(String, String)>> {
        let sk = sender_key(&self.unique_name, &self.source_topic);
        let mut stmt = map_sql(
            self.conn
                .prepare("SELECT addr, listener_topic FROM sender_listener WHERE sender_key = ?1"),
        )?;
        let rows = map_sql(stmt.query_map(params![sk], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        }))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(map_sql(row)?);
        }
        Ok(out)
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
        if let Some(name) = map_sql(
            self.conn
                .query_row(
                    "SELECT client_name FROM sender_listener WHERE sender_key = ?1 AND addr = ?2 AND listener_topic = ?3",
                    params![sk, address, topic],
                    |r| r.get::<_, String>(0),
                )
                .optional(),
        )? {
            if !name.is_empty() {
                self.unique_name_cache.insert(ck, name.clone());
                return Ok(name);
            }
        }
        Err(DbError::new("!unique_name_cache.contains_key"))
    }

    fn get_topic_directory(&mut self, topic: &str) -> DbResult<Vec<(String, String)>> {
        let mut stmt = map_sql(self.conn.prepare(
            "SELECT addr, client_name FROM topic_addr WHERE topic = ?1 ORDER BY addr ASC",
        ))?;
        let rows = map_sql(stmt.query_map(params![topic], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        }))?;
        let mut out = Vec::new();
        let mut addrs = Vec::new();
        for row in rows {
            let (addr, name) = map_sql(row)?;
            addrs.push(addr.clone());
            out.push((addr, name));
        }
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
        let n: i64 = map_sql(self.conn.query_row(
            "SELECT COUNT(*) FROM conn_messages WHERE connection_key = ?1",
            params![connection_key],
            |r| r.get(0),
        ))?;
        Ok(usize::try_from(n).unwrap_or(0))
    }

    fn find_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<Option<i32>> {
        let composite = connection_composite(&self.unique_name, &self.source_topic, listener_name);
        map_sql(
            self.conn
                .query_row(
                    "SELECT connection_key FROM conn_key_map WHERE composite = ?1",
                    params![composite],
                    |r| r.get(0),
                )
                .optional(),
        )
    }

    fn get_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<i32> {
        let composite = connection_composite(&self.unique_name, &self.source_topic, listener_name);
        let existing: Option<i32> = map_sql(
            self.conn
                .query_row(
                    "SELECT connection_key FROM conn_key_map WHERE composite = ?1",
                    params![composite],
                    |r| r.get(0),
                )
                .optional(),
        )?;
        if let Some(k) = existing {
            return Ok(k);
        }
        let id = self.next_connection_id()?;
        let inserted = map_sql(self.conn.execute(
            "INSERT INTO conn_key_map (composite, connection_key, sender_name, source_topic)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(composite) DO NOTHING",
            params![composite, id, self.unique_name, self.source_topic],
        ))?;
        if inserted > 0 {
            return Ok(id);
        }
        map_sql(self.conn.query_row(
            "SELECT connection_key FROM conn_key_map WHERE composite = ?1",
            params![composite],
            |r| r.get(0),
        ))
    }

    fn register_sender_hello(
        &mut self,
        sender_name: &str,
        sender_topic: &str,
        sender_addr: &str,
    ) -> DbResult<i32> {
        let composite = connection_composite(sender_name, sender_topic, &self.unique_name);
        let bound = |conn: &Connection| -> DbResult<Option<i32>> {
            map_sql(
                conn.query_row(
                    "SELECT connection_key FROM conn_key_map WHERE composite = ?1",
                    params![composite],
                    |r| r.get(0),
                )
                .optional(),
            )
        };
        let key = match bound(&self.conn)? {
            Some(k) => k,
            None => {
                // Fresh ids come from `seq`: a bound key is never issued twice.
                let id = self.next_connection_id()?;
                map_sql(self.conn.execute(
                    "INSERT OR IGNORE INTO conn_key_map (composite, connection_key, sender_name, source_topic)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![composite, id, sender_name, sender_topic],
                ))?;
                bound(&self.conn)?.unwrap_or(id)
            }
        };
        map_sql(self.conn.execute(
            "INSERT OR REPLACE INTO conn_sender (connection_key, sender_topic) VALUES (?1, ?2)",
            params![key, sender_topic],
        ))?;
        if !sender_addr.is_empty() {
            self.publish_peer_addr(sender_topic, sender_addr, sender_name)?;
        }
        Ok(key)
    }

    fn publish_peer_addr(&mut self, topic: &str, addr: &str, client_name: &str) -> DbResult<()> {
        map_sql(self.conn.execute(
            "DELETE FROM topic_addr WHERE topic = ?1 AND client_name = ?2 AND addr != ?3",
            params![topic, client_name, addr],
        ))?;
        map_sql(self.conn.execute(
            "INSERT OR REPLACE INTO topic_addr (topic, addr, client_name) VALUES (?1, ?2, ?3)",
            params![topic, addr, client_name],
        ))?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }

    fn save_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let saved = map_sql(self.conn.execute(
            "INSERT OR IGNORE INTO peer_addr (client_name, addr) VALUES (?1, ?2)",
            params![self.unique_name(), addr],
        ))?;
        Ok(saved > 0)
    }

    fn get_peer_addrs(&mut self) -> DbResult<Vec<String>> {
        let mut stmt = map_sql(
            self.conn
                .prepare("SELECT addr FROM peer_addr WHERE client_name = ?1 ORDER BY rowid"),
        )?;
        let rows = map_sql(stmt.query_map(params![self.unique_name()], |r| r.get::<_, String>(0)))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(map_sql(row)?);
        }
        Ok(out)
    }

    fn remove_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let removed = map_sql(self.conn.execute(
            "DELETE FROM peer_addr WHERE client_name = ?1 AND addr = ?2",
            params![self.unique_name(), addr],
        ))?;
        Ok(removed > 0)
    }

    fn get_topic_key(&mut self, topic: &str) -> DbResult<i32> {
        if let Some(k) = self.topic_key_cache.get(topic) {
            return Ok(*k);
        }
        let existing: Option<i32> = map_sql(
            self.conn
                .query_row(
                    "SELECT k FROM topic_key WHERE topic = ?1",
                    params![topic],
                    |r| r.get(0),
                )
                .optional(),
        )?;
        if let Some(k) = existing {
            self.topic_key_cache.insert(topic.to_owned(), k);
            return Ok(k);
        }
        let id = self.next_connection_id()?;
        let inserted = map_sql(self.conn.execute(
            "INSERT INTO topic_key (topic, k) VALUES (?1, ?2) ON CONFLICT(topic) DO NOTHING",
            params![topic, id],
        ))?;
        let key = if inserted > 0 {
            id
        } else {
            map_sql(self.conn.query_row(
                "SELECT k FROM topic_key WHERE topic = ?1",
                params![topic],
                |r| r.get(0),
            ))?
        };
        self.topic_key_cache.insert(topic.to_owned(), key);
        Ok(key)
    }

    fn set_sender_topic_by_connection_key_from_sender(
        &mut self,
        connection_key: i32,
    ) -> DbResult<()> {
        let source_topic = self.source_topic.clone();
        map_sql(self.conn.execute(
            "INSERT OR REPLACE INTO conn_sender (connection_key, sender_topic) VALUES (?1, ?2)",
            params![connection_key, source_topic],
        ))?;
        Ok(())
    }

    fn get_sender_topic_by_connection_key(&mut self, connection_key: i32) -> DbResult<String> {
        let topic: Option<String> = map_sql(
            self.conn
                .query_row(
                    "SELECT sender_topic FROM conn_sender WHERE connection_key = ?1",
                    params![connection_key],
                    |r| r.get(0),
                )
                .optional(),
        )?;
        Ok(topic.unwrap_or_default())
    }

    fn set_last_mess_number_from_listener(
        &mut self,
        connection_key: i32,
        prev: u64,
        val: u64,
    ) -> DbResult<bool> {
        let v = i64::try_from(val).map_err(|_| DbError::new("mess_number too large for i64"))?;
        let p = i64::try_from(prev).map_err(|_| DbError::new("mess_number too large for i64"))?;
        let mut update_stmt = map_sql(self.conn.prepare_cached(UPDATE_MESS_NUMBER_SQL))?;
        let mut n = map_sql(update_stmt.execute(params![connection_key, v, p]))?;
        // A missing row counts as 0 (bind-time read failed, nothing saved yet).
        if n == 0 && p == 0 {
            let mut insert_stmt = map_sql(self.conn.prepare_cached(INSERT_MESS_NUMBER_SQL))?;
            n = map_sql(insert_stmt.execute(params![connection_key, v]))?;
            if n == 0 {
                // The sender created the row meanwhile.
                n = map_sql(update_stmt.execute(params![connection_key, v, p]))?;
            }
        }
        Ok(n == 1)
    }

    fn get_last_mess_number_for_listener(&mut self, connection_key: i32) -> DbResult<u64> {
        self.get_last_mess_number_for_sender(connection_key)
    }

    fn get_last_mess_number_for_sender(&mut self, connection_key: i32) -> DbResult<u64> {
        let res: Option<i64> = {
            let mut stmt = map_sql(self.conn.prepare_cached(SELECT_MESS_NUMBER_SQL))?;
            map_sql(
                stmt.query_row(params![connection_key], |r| r.get(0))
                    .optional(),
            )?
        };
        match res {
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
        let encoded = crate::store::encode_and_free_messages(mempool, mess);
        if encoded.is_empty() {
            return Ok(());
        }
        let tx = map_sql(self.conn.transaction())?;
        {
            let mut stmt = map_sql(tx.prepare_cached(
                "INSERT INTO conn_messages (connection_key, payload) VALUES (?1, ?2)",
            ))?;
            for buf in &encoded {
                map_sql(stmt.execute(params![connection_key, buf]))?;
            }
        }
        map_sql(tx.commit())?;
        Ok(())
    }

    fn load_messages_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Vec<Message>> {
        // BEGIN IMMEDIATE acquires the write lock up front so WAL busy_timeout applies
        // instead of failing immediately on a DEFERRED read->write upgrade.
        let tx = map_sql(
            self.conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate),
        )?;
        let pairs: Vec<(i64, Vec<u8>)> = {
            let mut stmt = map_sql(tx.prepare_cached(
                "SELECT id, payload FROM conn_messages WHERE connection_key = ?1 ORDER BY id ASC",
            ))?;
            let rows = map_sql(stmt.query_map(params![connection_key], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?))
            }))?;
            let mut p = Vec::new();
            for row in rows {
                p.push(map_sql(row)?);
            }
            p
        };
        if pairs.is_empty() {
            return Ok(Vec::new());
        }
        let (out, saw_corrupt) =
            crate::store::decode_messages(mempool, &pairs, |(_, b)| b.as_slice())
                .map_err(DbError::new)?;
        if saw_corrupt {
            print_error!("sqlite load_messages_for_sender: !Message::from_stream");
            if out.is_empty() {
                return Err(DbError::new(
                    "failed to decode stored message in conn_messages",
                ));
            }
        }
        let last_ok_id = pairs[out.len() - 1].0;
        {
            let mut del_stmt = map_sql(tx.prepare_cached(
                "DELETE FROM conn_messages WHERE connection_key = ?1 AND id <= ?2",
            ))?;
            map_sql(del_stmt.execute(params![connection_key, last_ok_id]))?;
        }
        map_sql(tx.commit())?;
        Ok(out.into_inner())
    }

    fn load_last_message_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Option<Message>> {
        let row: Option<Vec<u8>> = {
            let mut stmt = map_sql(self.conn.prepare_cached(
                "SELECT payload FROM conn_messages WHERE connection_key = ?1 ORDER BY id DESC LIMIT 1",
            ))?;
            map_sql(
                stmt.query_row(params![connection_key], |r| r.get(0))
                    .optional(),
            )?
        };
        let mut out = None;
        if let Some(b) = row {
            match crate::store::decode_one_message(mempool, &b).map_err(DbError::new)? {
                Some(mess) => out = Some(mess),
                None => {
                    print_error!("sqlite load_last_message_for_sender: !Message::from_stream");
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
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn sqlite_register_sender_hello_issues_a_fresh_key_per_channel() {
        let mut db = Sqlite::new("listener", ":memory:").unwrap();
        let a = db.register_sender_hello("sender_a", "src_t", "").unwrap();
        let b = db.register_sender_hello("sender_b", "src_t", "").unwrap();
        assert_eq!((a, b), (1, 2));
        // A bound channel keeps its key; a new sender with the same topic gets its own.
        assert_eq!(
            db.register_sender_hello("sender_a", "src_t", "").unwrap(),
            a
        );
        assert_eq!(
            db.register_sender_hello("sender_c", "src_t", "").unwrap(),
            3
        );
        assert_eq!(db.get_sender_topic_by_connection_key(a).unwrap(), "src_t");
    }

    #[test]
    fn sqlite_register_sender_hello_keeps_a_sender_allocated_key() {
        // One store file for both clients: the sender allocated its channel key itself.
        let path = std::env::temp_dir().join(format!("liner_hello_{}.sqlite", line!()));
        let own = {
            let mut sender = Sqlite::new("sender_a", path.to_str().unwrap()).unwrap();
            sender.set_source_topic("src_t");
            sender.get_connection_key_for_sender("listener").unwrap()
        };
        let mut listener = Sqlite::new("listener", path.to_str().unwrap()).unwrap();
        assert_eq!(
            listener
                .register_sender_hello("sender_a", "src_t", "")
                .unwrap(),
            own
        );
        assert_eq!(
            listener.get_sender_topic_by_connection_key(own).unwrap(),
            "src_t"
        );
        // The listener's own channels never reuse the sender's key.
        assert!(listener.get_connection_key_for_sender("other").unwrap() > own);
        drop(listener);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_register_sender_hello_publishes_the_sender_address() {
        let mut db = Sqlite::new("listener", ":memory:").unwrap();
        db.register_sender_hello("sender_a", "src_t", "10.0.0.1:4000")
            .unwrap();
        assert_eq!(
            db.get_addresses_of_topic(true, "src_t").unwrap(),
            vec!["10.0.0.1:4000"]
        );
        assert_eq!(
            db.get_listener_unique_name("src_t", "10.0.0.1:4000")
                .unwrap(),
            "sender_a"
        );
        db.register_sender_hello("sender_b", "src_u", "").unwrap();
        assert!(db.get_addresses_of_topic(true, "src_u").unwrap().is_empty());
    }

    #[test]
    fn sqlite_get_sender_topic_missing_returns_empty_not_error() {
        let mut db = Sqlite::new("u", ":memory:").unwrap();
        assert_eq!(db.get_sender_topic_by_connection_key(42).unwrap(), "");
        db.conn.execute("DROP TABLE conn_sender", []).unwrap();
        assert!(db.get_sender_topic_by_connection_key(42).is_err());
    }

    #[test]
    fn sqlite_get_topic_directory_pairs() {
        let mut db = Sqlite::new("u1", ":memory:").unwrap();
        db.set_source_topic("t1");
        db.set_source_localhost("127.0.0.1:1");
        db.regist_topic("t1").unwrap();
        let rows = db.get_topic_directory("t1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "127.0.0.1:1");
        assert_eq!(rows[0].1, "u1");
        assert!(db.get_topic_directory("missing").unwrap().is_empty());
    }

    #[test]
    fn sqlite_topic_roundtrip_and_order() {
        let mut db = Sqlite::new("u1", ":memory:").unwrap();
        db.set_source_topic("t1");
        db.set_source_localhost("127.0.0.1:1");
        db.regist_topic("t1").unwrap();
        db.set_source_localhost("127.0.0.1:2");
        db.regist_topic("t1").unwrap();
        let addrs = db.get_addresses_of_topic(true, "t1").unwrap();
        assert_eq!(addrs, vec!["127.0.0.1:1", "127.0.0.1:2"]);
    }

    #[test]
    fn sqlite_seq_connection_and_topic_keys_distinct() {
        let mut db = Sqlite::new("u", ":memory:").unwrap();
        db.set_source_topic("st");
        db.set_source_localhost("l");
        let k1 = db.get_connection_key_for_sender("L1").unwrap();
        let k2 = db.get_topic_key("topicA").unwrap();
        assert_ne!(k1, k2);
        let k1b = db.get_connection_key_for_sender("L1").unwrap();
        assert_eq!(k1, k1b);
    }

    #[test]
    fn sqlite_message_queue_drain_and_peek() {
        let mut db = Sqlite::new("u", ":memory:").unwrap();
        db.set_source_topic("st");
        let ck = 42i32;
        let pool = Arc::new(Mutex::new(Mempool::new()));
        db.save_messages_from_sender(&pool, ck, vec![]).unwrap();
        assert_eq!(db.count_pending_messages(ck).unwrap(), 0);
        let big = vec![0xABu8; 20_000];
        let m1 = Message::new(&pool, ck, 10, 1, b"a", true).unwrap();
        let m2 = Message::new(&pool, ck, 10, 2, &big, true).unwrap();
        let m3 = Message::new(&pool, ck, 10, 3, b"c", true).unwrap();
        db.save_messages_from_sender(&pool, ck, vec![m1, m2, m3])
            .unwrap();

        assert_eq!(db.count_pending_messages(ck).unwrap(), 3);

        let peek = db.load_last_message_for_sender(&pool, ck).unwrap().unwrap();
        assert_eq!(peek.number_mess, 3);

        let mut loaded = db.load_messages_for_sender(&pool, ck).unwrap();
        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[0].number_mess, 1);
        assert_eq!(loaded[1].number_mess, 2);
        assert_eq!(loaded[2].number_mess, 3);
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mid = loaded.remove(1);
        let n = mid.take_data_result(&pool, &mut out, &mut scratch).unwrap();
        assert_eq!(&out[..n], big.as_slice());

        assert_eq!(db.count_pending_messages(ck).unwrap(), 0);

        let empty = db.load_messages_for_sender(&pool, ck).unwrap();
        assert!(empty.is_empty());
        assert!(db
            .load_last_message_for_sender(&pool, ck)
            .unwrap()
            .is_none());
        peek.free(&pool);
        Message::free_all(&mut loaded, &pool);
    }

    #[test]
    fn sqlite_remove_sender_listener_keeps_other_peers_on_topic() {
        let mut db = Sqlite::new("me", ":memory:").unwrap();
        db.set_source_topic("me");
        db.save_listener_for_sender("127.0.0.1:1", "news", "peer1")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:2", "news", "peer2")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:3", "other", "peer1")
            .unwrap();
        db.remove_sender_listener("news", "peer1", "127.0.0.1:1")
            .unwrap();
        let mut left = db.get_listeners_of_sender().unwrap();
        left.sort();
        assert_eq!(
            left,
            vec![
                ("127.0.0.1:2".to_string(), "news".to_string()),
                ("127.0.0.1:3".to_string(), "other".to_string()),
            ]
        );
    }

    #[test]
    fn sqlite_remove_sender_listener_drops_empty_client_name_rows_only_for_peer_addr() {
        let mut db = Sqlite::new("me", ":memory:").unwrap();
        db.set_source_topic("me");
        // Catalog row for peer1 is already gone by the time unsubscribed is processed.
        db.save_listener_for_sender("127.0.0.1:1", "news", "")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:2", "news", "")
            .unwrap();
        db.remove_sender_listener("news", "peer1", "127.0.0.1:1")
            .unwrap();
        let left = db.get_listeners_of_sender().unwrap();
        assert_eq!(left, vec![("127.0.0.1:2".to_string(), "news".to_string())]);
    }

    #[test]
    fn sqlite_remove_sender_listener_empty_addr_keeps_unnamed_rows() {
        let mut db = Sqlite::new("me", ":memory:").unwrap();
        db.set_source_topic("me");
        db.save_listener_for_sender("127.0.0.1:1", "news", "peer1")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:2", "news", "")
            .unwrap();
        db.remove_sender_listener("news", "peer1", "").unwrap();
        let left = db.get_listeners_of_sender().unwrap();
        assert_eq!(left, vec![("127.0.0.1:2".to_string(), "news".to_string())]);
    }

    #[test]
    fn sqlite_clear_stored_messages_does_not_cross_colon_prefix() {
        let path = std::env::temp_dir().join(format!(
            "liner_clear_colon_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap();
        let mp = Arc::new(Mutex::new(Mempool::new()));

        let mut s1 = Sqlite::new("a", path_str).unwrap();
        s1.set_source_topic("b");
        let mut s2 = Sqlite::new("a:b", path_str).unwrap();
        s2.set_source_topic("c");

        let ck1 = s1.get_connection_key_for_sender("peer").unwrap();
        let ck2 = s2.get_connection_key_for_sender("peer").unwrap();
        let m1 = Message::new(&mp, ck1, 1, 1, b"one", true).unwrap();
        let m2 = Message::new(&mp, ck2, 1, 1, b"two", true).unwrap();
        s1.save_messages_from_sender(&mp, ck1, vec![m1]).unwrap();
        s2.save_messages_from_sender(&mp, ck2, vec![m2]).unwrap();

        s1.clear_stored_messages().unwrap();

        assert_eq!(s1.count_pending_messages(ck1).unwrap(), 0);
        assert_eq!(s2.count_pending_messages(ck2).unwrap(), 1);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_str}-wal"));
        let _ = std::fs::remove_file(format!("{path_str}-shm"));
    }

    #[test]
    fn sqlite_load_messages_for_sender_handles_concurrent_wal_write() {
        let path = std::env::temp_dir().join(format!(
            "liner_load_wal_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap().to_string();
        let mp = Arc::new(Mutex::new(Mempool::new()));

        let mut writer = Sqlite::new("s", &path_str).unwrap();
        writer.set_source_topic("s");
        let ck = writer.get_connection_key_for_sender("p").unwrap();
        let batch: Vec<Message> = (1..=5u64)
            .map(|n| Message::new(&mp, ck, 1, n, b"payload", true).unwrap())
            .collect();
        writer.save_messages_from_sender(&mp, ck, batch).unwrap();

        // Hold an active WAL write transaction on another connection before calling
        // load_messages_for_sender: a DEFERRED transaction fails immediately with
        // SQLITE_BUSY on read->write upgrade, whereas BEGIN IMMEDIATE waits via busy_timeout.
        let (tx_locked, rx_locked) = std::sync::mpsc::channel();
        let path_bg = path_str.clone();
        let h = std::thread::spawn(move || {
            let conn = Connection::open(&path_bg).unwrap();
            conn.busy_timeout(std::time::Duration::from_millis(5000))
                .unwrap();
            conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO conn_mess_number (connection_key, v) VALUES (?1, ?2)",
                params![ck + 100, 1i64],
            )
            .unwrap();
            tx_locked.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(250));
            conn.execute_batch("COMMIT;").unwrap();
        });

        rx_locked.recv().unwrap();
        let loaded = writer.load_messages_for_sender(&mp, ck).unwrap();
        h.join().unwrap();

        let nums: Vec<u64> = loaded.iter().map(|m| m.number_mess).collect();
        assert_eq!(nums, vec![1, 2, 3, 4, 5]);
        let mut loaded = loaded;
        Message::free_all(&mut loaded, &mp);
        assert_eq!(writer.count_pending_messages(ck).unwrap(), 0);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_str}-wal"));
        let _ = std::fs::remove_file(format!("{path_str}-shm"));
    }

    #[test]
    fn sqlite_migrates_old_conn_key_map_without_reallocating() {
        let path = std::env::temp_dir().join(format!(
            "liner_ckm_mig_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap().to_string();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE conn_key_map (
                     composite TEXT PRIMARY KEY,
                     connection_key INTEGER NOT NULL UNIQUE
                 );
                 INSERT INTO conn_key_map (composite, connection_key) VALUES ('me:me:peer1', 42);",
            )
            .unwrap();
        }
        let mut db = Sqlite::new("me", &path_str).unwrap();
        db.set_source_topic("me");
        assert_eq!(
            db.find_connection_key_for_sender("peer1").unwrap(),
            Some(42)
        );
        assert_eq!(db.get_connection_key_for_sender("peer1").unwrap(), 42);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path_str}-wal"));
        let _ = std::fs::remove_file(format!("{path_str}-shm"));
    }

    #[test]
    fn sqlite_clear_stored_messages_cleans_orphans_without_allocating_keys() {
        let mut db = Sqlite::new("me", ":memory:").unwrap();
        db.set_source_topic("me");
        let mp = Arc::new(Mutex::new(Mempool::new()));

        // Orphaned connection key in conn_key_map (no sender_listener / topic_addr entry).
        let orphan_ck = db.get_connection_key_for_sender("gone_peer").unwrap();
        let msg = Message::new(&mp, orphan_ck, 1, 1, b"orphan", true).unwrap();
        db.save_messages_from_sender(&mp, orphan_ck, vec![msg])
            .unwrap();
        assert!(db
            .set_last_mess_number_from_listener(orphan_ck, 0, 1)
            .unwrap());

        // Route whose peer has never had a connection_key allocated.
        db.save_listener_for_sender("127.0.0.1:9", "news", "fresh_peer")
            .unwrap();

        db.clear_stored_messages().unwrap();

        assert_eq!(db.count_pending_messages(orphan_ck).unwrap(), 0);
        assert_eq!(db.get_last_mess_number_for_sender(orphan_ck).unwrap(), 0);
        assert!(db.get_listeners_of_sender().unwrap().is_empty());
        assert_eq!(
            db.find_connection_key_for_sender("fresh_peer").unwrap(),
            None,
            "clear_stored_messages must not allocate a new connection_key"
        );
    }

    #[test]
    fn sqlite_sender_listener_keeps_every_topic_of_addr() {
        let mut db = Sqlite::new("me", ":memory:").unwrap();
        db.set_source_topic("me");
        db.save_listener_for_sender("127.0.0.1:1", "__#internal_channel", "peer1")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:1", "news", "peer1")
            .unwrap();
        db.save_listener_for_sender("127.0.0.1:1", "news", "peer1")
            .unwrap();
        let mut rows = db.get_listeners_of_sender().unwrap();
        rows.sort();
        assert_eq!(
            rows,
            vec![
                ("127.0.0.1:1".to_string(), "__#internal_channel".to_string()),
                ("127.0.0.1:1".to_string(), "news".to_string()),
            ]
        );
        assert_eq!(
            db.get_listener_unique_name("news", "127.0.0.1:1").unwrap(),
            "peer1"
        );
    }

    #[test]
    fn sqlite_migrates_sender_listener_pk_from_addr_only() {
        let path = std::env::temp_dir().join(format!(
            "liner_sl_pk_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sender_listener (
                     sender_key TEXT NOT NULL, addr TEXT NOT NULL, listener_topic TEXT NOT NULL,
                     client_name TEXT NOT NULL DEFAULT '', PRIMARY KEY (sender_key, addr));",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO sender_listener VALUES (?1, '127.0.0.1:1', 'news', 'peer1')",
                params![sender_key("me", "me")],
            )
            .unwrap();
        }
        let mut db = Sqlite::new("me", path.to_str().unwrap()).unwrap();
        db.set_source_topic("me");
        db.save_listener_for_sender("127.0.0.1:1", "__#internal_channel", "peer1")
            .unwrap();
        let mut rows = db.get_listeners_of_sender().unwrap();
        rows.sort();
        assert_eq!(
            rows,
            vec![
                ("127.0.0.1:1".to_string(), "__#internal_channel".to_string()),
                ("127.0.0.1:1".to_string(), "news".to_string()),
            ]
        );
        drop(db);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_remove_listener_routes_for_topic_clears_all_senders_and_keeps_other_topics() {
        let path = std::env::temp_dir().join(format!(
            "liner_rm_routes_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap();

        let mut s1 = Sqlite::new("sender1", path_str).unwrap();
        s1.set_source_topic("t_s1");
        let mut s2 = Sqlite::new("sender2", path_str).unwrap();
        s2.set_source_topic("t_s2");
        let mut listener = Sqlite::new("peer1", path_str).unwrap();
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

        drop(listener);
        drop(s2);
        drop(s1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_unregist_topic_and_remove_routes_updates_tables_and_cache() {
        let path = std::env::temp_dir().join(format!(
            "liner_unreg_tx_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap();

        let mut s1 = Sqlite::new("sender1", path_str).unwrap();
        s1.set_source_topic("t_s1");
        let mut s2 = Sqlite::new("sender2", path_str).unwrap();
        s2.set_source_topic("t_s2");
        let mut listener = Sqlite::new("peer1", path_str).unwrap();
        listener.set_source_topic("t_peer1");
        listener.set_source_localhost("127.0.0.1:1");

        listener.regist_topic("topic_a").unwrap();
        listener.regist_topic("topic_b").unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_b", "peer1")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:2", "topic_a", "peer2")
            .unwrap();
        s2.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();

        assert_eq!(
            listener.get_addresses_of_topic(false, "topic_a").unwrap(),
            vec!["127.0.0.1:1".to_string()]
        );

        let routes_err = listener
            .unregist_topic_and_remove_routes("topic_a")
            .unwrap();
        assert!(routes_err.is_none());

        assert!(listener
            .get_addresses_of_topic(false, "topic_a")
            .unwrap()
            .is_empty());
        assert!(listener
            .get_addresses_of_topic(true, "topic_a")
            .unwrap()
            .is_empty());
        assert_eq!(
            listener.get_addresses_of_topic(true, "topic_b").unwrap(),
            vec!["127.0.0.1:1".to_string()]
        );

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

        drop(listener);
        drop(s2);
        drop(s1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_unregist_topic_and_remove_routes_rolls_back_on_route_delete_error() {
        let path = std::env::temp_dir().join(format!(
            "liner_unreg_tx_rb_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap();

        let mut s1 = Sqlite::new("sender1", path_str).unwrap();
        s1.set_source_topic("t_s1");
        let mut listener = Sqlite::new("peer1", path_str).unwrap();
        listener.set_source_topic("t_peer1");
        listener.set_source_localhost("127.0.0.1:1");

        listener.regist_topic("topic_a").unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", "topic_a", "peer1")
            .unwrap();
        assert_eq!(
            listener.get_addresses_of_topic(false, "topic_a").unwrap(),
            vec!["127.0.0.1:1".to_string()]
        );

        listener
            .conn
            .execute_batch(
                "CREATE TRIGGER fail_sender_listener_delete
                 BEFORE DELETE ON sender_listener
                 BEGIN
                     SELECT RAISE(ABORT, 'injected delete failure');
                 END;",
            )
            .unwrap();

        let err = listener
            .unregist_topic_and_remove_routes("topic_a")
            .expect_err("transaction must fail when sender_listener delete fails");
        assert!(
            err.to_string().contains("injected delete failure"),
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

        drop(listener);
        drop(s1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_composite_keys_do_not_collide_on_colon_or_unit_sep() {
        assert_eq!(sender_key("me", "topic"), "me:topic");
        assert_eq!(connection_composite("me", "topic", "peer"), "me:topic:peer");
        assert_ne!(sender_key("a:b", "c"), sender_key("a", "b:c"));
        assert_ne!(
            connection_composite("a:b", "c", "d"),
            connection_composite("a", "b:c", "d")
        );
        assert_ne!(
            connection_composite("a", "b:c", "d"),
            connection_composite("a", "b", "c:d")
        );
        assert_ne!(cache_name_key("t\x1fa", "b"), cache_name_key("t", "a\x1fb"));
        assert_ne!(sender_key("a%3Ab", "c"), sender_key("a:b", "c"));
    }

    #[test]
    fn sqlite_unique_name_cache_evicts_stale_entries_on_refresh_and_clear() {
        let path = std::env::temp_dir().join(format!(
            "liner_cache_evict_{}_{}.sqlite",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        ));
        let path_str = path.to_str().unwrap();

        let mut peer = Sqlite::new("peer1", path_str).unwrap();
        peer.set_source_topic("peer_src");
        peer.set_source_localhost("127.0.0.1:1001");
        peer.regist_topic("news").unwrap();

        let mut sender = Sqlite::new("sender1", path_str).unwrap();
        sender.set_source_topic("sender_src");
        assert_eq!(
            sender
                .get_listener_unique_name("news", "127.0.0.1:1001")
                .unwrap(),
            "peer1"
        );

        // 1. Eviction in get_topic_directory.
        peer.unregist_topic("news").unwrap();
        assert!(sender.get_topic_directory("news").unwrap().is_empty());
        assert!(!sender
            .unique_name_cache
            .contains_key(&cache_name_key("news", "127.0.0.1:1001")));
        assert!(sender
            .get_listener_unique_name("news", "127.0.0.1:1001")
            .is_err());

        // 2. Eviction in init_addresses_of_topic.
        peer.regist_topic("news").unwrap();
        sender.init_addresses_of_topic("news").unwrap();
        assert_eq!(
            sender
                .get_listener_unique_name("news", "127.0.0.1:1001")
                .unwrap(),
            "peer1"
        );
        assert!(sender
            .unique_name_cache
            .contains_key(&cache_name_key("news", "127.0.0.1:1001")));
        peer.unregist_topic("news").unwrap();
        sender.init_addresses_of_topic("news").unwrap();
        assert!(!sender
            .unique_name_cache
            .contains_key(&cache_name_key("news", "127.0.0.1:1001")));
        assert!(sender
            .get_listener_unique_name("news", "127.0.0.1:1001")
            .is_err());

        // 3. Eviction in clear_topic_cache(Some(..)) and clear_topic_cache(None).
        peer.regist_topic("news").unwrap();
        peer.regist_topic("other").unwrap();
        assert_eq!(sender.get_topic_directory("news").unwrap().len(), 1);
        assert_eq!(sender.get_topic_directory("other").unwrap().len(), 1);
        assert!(sender
            .unique_name_cache
            .contains_key(&cache_name_key("news", "127.0.0.1:1001")));
        assert!(sender
            .unique_name_cache
            .contains_key(&cache_name_key("other", "127.0.0.1:1001")));
        peer.unregist_topic("news").unwrap();
        sender.clear_topic_cache(Some("news"));
        assert!(!sender
            .unique_name_cache
            .contains_key(&cache_name_key("news", "127.0.0.1:1001")));
        assert!(sender
            .unique_name_cache
            .contains_key(&cache_name_key("other", "127.0.0.1:1001")));
        assert!(sender
            .get_listener_unique_name("news", "127.0.0.1:1001")
            .is_err());

        sender.clear_topic_cache(None);
        assert!(sender.unique_name_cache.is_empty());
        assert!(sender.topic_addr_cache.is_empty());

        drop(sender);
        drop(peer);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sqlite_load_messages_for_sender_returns_valid_prefix_and_preserves_corrupt() {
        let mut store = Sqlite::new("sender_corrupt", ":memory:").unwrap();
        store.set_source_topic("src_t");

        let ck = 77i32;
        let pool = Arc::new(Mutex::new(Mempool::new()));
        let msg1 = Message::new(&pool, ck, 10, 1, b"valid-body-1", true).unwrap();
        let msg2 = Message::new(&pool, ck, 10, 2, b"valid-body-2", true).unwrap();
        store
            .save_messages_from_sender(&pool, ck, vec![msg1, msg2])
            .unwrap();

        store
            .conn
            .execute(
                "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
                rusqlite::params![ck, b"corrupt-non-bincode-payload".as_slice()],
            )
            .unwrap();

        // First load returns the valid prefix and deletes only those 2 rows.
        let mut prefix = store
            .load_messages_for_sender(&pool, ck)
            .expect("valid prefix before corrupt row should be returned");
        assert_eq!(prefix.len(), 2);
        for m in prefix.drain(..) {
            m.free(&pool);
        }
        assert_eq!(
            store.count_pending_messages(ck).unwrap(),
            1,
            "only the decoded prefix should be deleted"
        );

        // Next load hits the corrupt row first -> returns Err and preserves it without leaking pool slots.
        let res = store.load_messages_for_sender(&pool, ck);
        assert!(res.is_err(), "expected decode error on corrupt payload");
        let last_res = store.load_last_message_for_sender(&pool, ck);
        assert!(
            last_res.is_err(),
            "load_last_message_for_sender should also return Err on corrupt payload"
        );
        assert_eq!(
            store.count_pending_messages(ck).unwrap(),
            1,
            "corrupt row must remain in store"
        );

        // Corrupt row in the middle: [valid1, corrupt, valid2] must stop at corrupt, not skip it.
        let ck2 = 78i32;
        let m1 = Message::new(&pool, ck2, 10, 1, b"mid-valid-1", true).unwrap();
        store
            .save_messages_from_sender(&pool, ck2, vec![m1])
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO conn_messages(connection_key, payload) VALUES (?1, ?2)",
                rusqlite::params![ck2, b"corrupt-middle".as_slice()],
            )
            .unwrap();
        let m2 = Message::new(&pool, ck2, 10, 2, b"mid-valid-2", true).unwrap();
        store
            .save_messages_from_sender(&pool, ck2, vec![m2])
            .unwrap();

        let mut mid_prefix = store
            .load_messages_for_sender(&pool, ck2)
            .expect("prefix before middle corrupt row should be returned");
        assert_eq!(mid_prefix.len(), 1);
        assert_eq!(mid_prefix[0].number_mess, 1);
        for m in mid_prefix.drain(..) {
            m.free(&pool);
        }
        assert_eq!(
            store.count_pending_messages(ck2).unwrap(),
            2,
            "middle corrupt row and trailing valid row must remain"
        );
    }

    #[test]
    fn sqlite_ack_cas_and_get_work_across_repeated_calls() {
        let mut db = Sqlite::new("ack_cas", ":memory:").unwrap();
        let (ck1, ck2, ck3) = (88i32, 89i32, 90i32);

        // Missing row with prev > 0 must reject without inserting.
        assert!(!db.set_last_mess_number_from_listener(ck3, 1, 5).unwrap());
        // Missing row with prev == 0 inserts.
        assert!(db.set_last_mess_number_from_listener(ck1, 0, 5).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 5);
        // Repeated calls reuse cached statements.
        assert!(db.set_last_mess_number_from_listener(ck1, 5, 9).unwrap());
        assert!(!db.set_last_mess_number_from_listener(ck1, 10, 11).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck1).unwrap(), 9);
        // Missing row via get initializes to 0, releasing cached select before insert.
        assert_eq!(db.get_last_mess_number_for_sender(ck2).unwrap(), 0);
        assert!(db.set_last_mess_number_from_listener(ck2, 0, 2).unwrap());
        assert_eq!(db.get_last_mess_number_for_sender(ck2).unwrap(), 2);
        assert_eq!(db.get_last_mess_number_for_sender(ck3).unwrap(), 0);
    }

    #[test]
    fn sqlite_clear_stored_messages_propagates_catalog_error_for_legacy_row() {
        // Missing catalog entry for legacy row still succeeds and removes the route.
        let mut db = Sqlite::new("r8_sender", ":memory:").unwrap();
        db.set_source_topic("r8_src");
        db.save_listener_for_sender("127.0.0.1:9", "r8_missing", "")
            .unwrap();
        db.clear_stored_messages().unwrap();
        assert!(db.get_listeners_of_sender().unwrap().is_empty());

        // Real DB error during catalog lookup must propagate and preserve sender_listener.
        let mut db = Sqlite::new("r8_sender", ":memory:").unwrap();
        db.set_source_topic("r8_src");
        db.save_listener_for_sender("127.0.0.1:9", "r8_news", "")
            .unwrap();
        db.conn.execute_batch("DROP TABLE topic_addr").unwrap();

        assert!(
            db.clear_stored_messages().is_err(),
            "catalog error must not be swallowed"
        );
        assert_eq!(
            db.get_listeners_of_sender().unwrap(),
            vec![("127.0.0.1:9".to_string(), "r8_news".to_string())]
        );
    }

    #[test]
    fn sqlite_clear_stored_messages_propagates_find_connection_key_error() {
        let mut db = Sqlite::new("r8_ck_sender", ":memory:").unwrap();
        db.set_source_topic("r8_ck_src");
        db.save_listener_for_sender("127.0.0.1:9", "r8_news", "peer_bad")
            .unwrap();
        let composite = connection_composite("r8_ck_sender", "r8_ck_src", "peer_bad");
        db.conn
            .execute(
                "INSERT INTO conn_key_map (composite, connection_key) VALUES (?1, 'not_an_int')",
                params![composite],
            )
            .unwrap();

        assert!(
            db.clear_stored_messages().is_err(),
            "find_connection_key_for_sender error must not be swallowed"
        );
        assert_eq!(
            db.get_listeners_of_sender().unwrap(),
            vec![("127.0.0.1:9".to_string(), "r8_news".to_string())]
        );
    }

    #[test]
    fn sqlite_get_listener_unique_name_propagates_db_error() {
        let mut db = Sqlite::new("r8_name_sender", ":memory:").unwrap();
        db.set_source_topic("r8_name_src");
        // Warm topic_addr_cache so get_listener_unique_name reaches the sender_listener query.
        assert!(db
            .get_addresses_of_topic(false, "r8_news")
            .unwrap()
            .is_empty());

        let missing = db
            .get_listener_unique_name("r8_news", "127.0.0.1:9")
            .unwrap_err();
        assert_eq!(missing.to_string(), "!unique_name_cache.contains_key");

        db.conn.execute_batch("DROP TABLE sender_listener").unwrap();
        let err = db
            .get_listener_unique_name("r8_news", "127.0.0.1:9")
            .unwrap_err();
        assert!(
            err.to_string().contains("sender_listener"),
            "unexpected error: {err}"
        );
    }
}
