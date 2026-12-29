use crate::{mempool::Mempool, message::Message, print_error};

use super::store::{DbError, DbResult, Store};
use ::redis::{Commands, ConnectionLike, ErrorKind, RedisResult};

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

fn ack_cas_script() -> &'static ::redis::Script {
    static SCRIPT: OnceLock<::redis::Script> = OnceLock::new();
    SCRIPT.get_or_init(|| {
        ::redis::Script::new(
            "local v = redis.call('GET', KEYS[1]) or '0'
             if tonumber(v) >= tonumber(ARGV[1]) then
                 redis.call('SET', KEYS[1], ARGV[2])
                 return 1
             end
             return 0",
        )
    })
}

/// Formats `lnr_connection:{connection_key}:mess_number` into a stack buffer (max 38 bytes).
fn mess_number_key(connection_key: i32, buf: &mut [u8; 40]) -> &str {
    use std::io::Write;
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    write!(cur, "lnr_connection:{connection_key}:mess_number")
        .expect("mess_number key fits in 40 bytes");
    let len = cur.position() as usize;
    std::str::from_utf8(&buf[..len]).expect("ASCII key")
}

/// Formats `lnr_connection:{connection_key}:messages` into a stack buffer (max 35 bytes).
fn messages_key(connection_key: i32, buf: &mut [u8; 40]) -> &str {
    use std::io::Write;
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    write!(cur, "lnr_connection:{connection_key}:messages").expect("messages key fits in 40 bytes");
    let len = cur.position() as usize;
    std::str::from_utf8(&buf[..len]).expect("ASCII key")
}

fn map_db<T>(r: RedisResult<T>) -> DbResult<T> {
    r.map_err(|e| DbError::new(e.to_string()))
}

fn parse_i32_res(s: &str, ctx: &'static str) -> RedisResult<i32> {
    s.parse::<i32>()
        .map_err(|_| (ErrorKind::TypeError, ctx).into())
}

fn parse_u64_res(s: &str, ctx: &'static str) -> RedisResult<u64> {
    s.parse::<u64>()
        .map_err(|_| (ErrorKind::TypeError, ctx).into())
}

/// Escape `:` / `\` so user-controlled names cannot inject Redis key path segments.
fn redis_safe(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            ':' => out.push_str("\\c"),
            _ => out.push(c),
        }
    }
    out
}

/// Escape Redis glob metacharacters (`\`, `*`, `?`, `[`, `]`) for `SCAN MATCH`.
fn redis_glob_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' | '*' | '?' | '[' | ']' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn encode_cache_component(s: &str) -> String {
    if !s.bytes().any(|b| b == b'%' || b == 0x1f) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 4);
    for c in s.chars() {
        match c {
            '%' => out.push_str("%25"),
            '\x1f' => out.push_str("%1F"),
            _ => out.push(c),
        }
    }
    out
}

fn cache_name_topic_prefix(topic: &str) -> String {
    format!("{}\x1f", encode_cache_component(topic))
}

fn cache_name_key(topic: &str, address: &str) -> String {
    format!("{}{}", cache_name_topic_prefix(topic), address)
}

/// Field of `lnr_sender:{key}:listener`: one per (addr, topic). Legacy fields are the bare addr.
fn listener_field(address: &str, topic: &str) -> String {
    format!("{address}\x1f{topic}")
}

fn listener_field_addr(field: &str) -> &str {
    field.split('\x1f').next().unwrap_or(field)
}

pub struct Redis {
    unique_name: String,
    source_topic: String,
    source_localhost: String,
    conn_str: String,
    conn: ::redis::Connection,
    topic_addr_cache: HashMap<String, Vec<String>>, // key: topic, value: addrs
    topic_key_cache: HashMap<String, i32>,          // key: topic, value: key
    unique_name_cache: HashMap<String, String>,     // key: addr, value: uname
}
impl Redis {
    pub fn new(unique_name: &str, conn_str: &str) -> RedisResult<Redis> {
        let client = ::redis::Client::open(conn_str.to_string())?;
        let conn = client.get_connection()?;
        Ok(Redis {
            unique_name: unique_name.to_string(),
            source_topic: "".to_string(),
            source_localhost: "".to_string(),
            conn_str: conn_str.to_string(),
            conn,
            topic_addr_cache: HashMap::new(),
            topic_key_cache: HashMap::new(),
            unique_name_cache: HashMap::new(),
        })
    }
    pub fn redis_path(&self) -> String {
        self.conn_str.clone()
    }
    pub fn set_source_topic(&mut self, topic: &str) {
        self.source_topic = topic.to_string();
    }
    pub fn set_source_localhost(&mut self, localhost: &str) {
        self.source_localhost = localhost.to_string();
    }
    pub fn regist_topic(&mut self, topic: &str) -> RedisResult<()> {
        let localhost = self.source_localhost.to_string();
        let unique: String = self.unique_name.to_string();
        let topic_k = redis_safe(topic);
        let dbconn = self.get_dbconn()?;
        let () = dbconn.hset(&format!("lnr_topic:{topic_k}:addr"), localhost, unique)?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }
    pub fn unregist_topic(&mut self, topic: &str) -> RedisResult<()> {
        let localhost = self.source_localhost.to_string();
        let topic_k = redis_safe(topic);
        let dbconn = self.get_dbconn()?;
        let () = dbconn.hdel(&format!("lnr_topic:{topic_k}:addr"), &localhost)?;
        self.init_addresses_of_topic(topic)?;
        Ok(())
    }
    pub fn remove_listener_routes_for_topic(&mut self, topic: &str) -> RedisResult<()> {
        let localhost = self.source_localhost.to_string();
        let unique_name = self.unique_name.clone();
        let dbconn = self.get_dbconn()?;
        let mut cursor: u64 = 0;
        let mut listener_keys: Vec<String> = Vec::new();
        loop {
            let (next_cursor, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg("lnr_sender:*:listener")
                .arg("COUNT")
                .arg(100)
                .query(dbconn)?;
            listener_keys.extend(batch);
            cursor = next_cursor;
            if cursor == 0 {
                break;
            }
        }
        for hash_key in listener_keys {
            let raw: Vec<(String, String)> = dbconn.hgetall(&hash_key)?;
            for (field, value) in raw {
                let (stored_topic, stored_name) =
                    value.split_once('\x1f').unwrap_or((value.as_str(), ""));
                if stored_topic != topic {
                    continue;
                }
                let matches = (!unique_name.is_empty() && stored_name == unique_name)
                    || (stored_name.is_empty()
                        && !localhost.is_empty()
                        && listener_field_addr(&field) == localhost);
                if matches {
                    let () = dbconn.hdel(&hash_key, field)?;
                }
            }
        }
        Ok(())
    }
    pub fn clear_addresses_of_topic(&mut self) -> RedisResult<()> {
        let topic = self.source_topic.clone();
        let topic_k = redis_safe(&topic);
        let dbconn = self.get_dbconn()?;
        let () = dbconn.del(&format!("lnr_topic:{topic_k}:addr"))?;
        self.clear_topic_cache_inner(Some(&topic));
        Ok(())
    }
    fn clear_topic_cache_inner(&mut self, topic: Option<&str>) {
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
    pub fn clear_stored_messages(&mut self) -> RedisResult<()> {
        let key = format!(
            "{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic)
        );
        let addr_topic: Vec<(String, String)>;
        let conn_key_pattern = format!(
            "lnr_connection:{}:{}:*:key",
            redis_glob_escape(&redis_safe(&self.unique_name)),
            redis_glob_escape(&redis_safe(&self.source_topic)),
        );
        {
            let dbconn = self.get_dbconn()?;
            addr_topic = dbconn.hgetall(&format!("lnr_sender:{key}:listener"))?;
        }
        let mut connection_keys: Vec<i32> = Vec::new();
        for t in &addr_topic {
            // Prefer persisted listener name (topic\x1fname); fall back to catalog lookup.
            let listener_topic = t.1.split('\x1f').next().unwrap_or(t.1.as_str());
            let listener_name = match t
                .1
                .split_once('\x1f')
                .map(|(_, n)| n.to_string())
                .filter(|n| !n.is_empty())
            {
                Some(name) => Some(name),
                None => {
                    // Read the topic catalog directly so Redis errors propagate while a missing entry is None.
                    if !self.topic_addr_cache.contains_key(listener_topic) {
                        self.init_addresses_of_topic(listener_topic)?;
                    }
                    self.unique_name_cache
                        .get(&cache_name_key(listener_topic, listener_field_addr(&t.0)))
                        .cloned()
                }
            };
            if let Some(listener_name) = listener_name {
                if let Some(connection_key) = self.find_connection_key_for_sender(&listener_name)? {
                    connection_keys.push(connection_key);
                }
            }
        }
        // Also pick up connection keys from the mapping keys themselves — covers orphans
        // left after kill -9 when listener-hash lookup fails.
        {
            let dbconn = self.get_dbconn()?;
            let mut cursor: u64 = 0;
            let mut mapped: Vec<String> = Vec::new();
            loop {
                let (next_cursor, batch): (u64, Vec<String>) = redis::cmd("SCAN")
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&conn_key_pattern)
                    .arg("COUNT")
                    .arg(100)
                    .query(dbconn)?;
                mapped.extend(batch);
                if next_cursor == 0 {
                    break;
                }
                cursor = next_cursor;
            }
            for map_key in mapped {
                let res: Option<String> = dbconn.get(&map_key)?;
                if let Some(res) = res {
                    if let Ok(ck) = parse_i32_res(&res, "invalid connection key") {
                        connection_keys.push(ck);
                    }
                }
            }
        }
        connection_keys.sort_unstable();
        connection_keys.dedup();
        {
            let dbconn = self.get_dbconn()?;
            let mut key_buf = [0u8; 40];
            for connection_key in connection_keys {
                let () = dbconn.del(messages_key(connection_key, &mut key_buf))?;
                let () = dbconn.del(mess_number_key(connection_key, &mut key_buf))?;
            }
            let () = dbconn.del(&format!("lnr_sender:{key}:listener"))?;
        }
        Ok(())
    }

    pub fn save_listener_for_sender(
        &mut self,
        listener_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) -> RedisResult<()> {
        let key = format!(
            "{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic)
        );
        let dbconn = self.get_dbconn()?;
        let hash_key = format!("lnr_sender:{key}:listener");
        let value = format!("{listener_topic}\x1f{listener_name}");
        let () = dbconn.hset(
            &hash_key,
            listener_field(listener_addr, listener_topic),
            value,
        )?;
        // Legacy field (addr only) of the same route is superseded.
        let legacy: Option<String> = dbconn.hget(&hash_key, listener_addr)?;
        if let Some(legacy) = legacy {
            if legacy.split('\x1f').next() == Some(listener_topic) {
                let () = dbconn.hdel(&hash_key, listener_addr)?;
            }
        }
        Ok(())
    }
    pub fn get_listeners_of_sender(&mut self) -> RedisResult<Vec<(String, String)>> {
        let key = format!(
            "{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic)
        );
        let dbconn = self.get_dbconn()?;
        let raw: Vec<(String, String)> = dbconn.hgetall(&format!("lnr_sender:{key}:listener"))?;
        let mut addr_topic = Vec::new();
        for (field, value) in raw {
            let listener_topic = value
                .split_once('\x1f')
                .map(|(t, _)| t.to_string())
                .unwrap_or(value);
            addr_topic.push((listener_field_addr(&field).to_string(), listener_topic));
        }
        Ok(addr_topic)
    }
    pub fn remove_sender_listener(
        &mut self,
        listener_topic: &str,
        listener_name: &str,
        listener_addr: &str,
    ) -> RedisResult<()> {
        let key = format!(
            "{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic)
        );
        let dbconn = self.get_dbconn()?;
        let hash_key = format!("lnr_sender:{key}:listener");
        let raw: Vec<(String, String)> = dbconn.hgetall(&hash_key)?;
        for (field, value) in raw {
            let (stored_topic, stored_name) =
                value.split_once('\x1f').unwrap_or((value.as_str(), ""));
            if stored_topic != listener_topic {
                continue;
            }
            let matches = (!listener_name.is_empty() && stored_name == listener_name)
                || (stored_name.is_empty()
                    && !listener_addr.is_empty()
                    && listener_field_addr(&field) == listener_addr);
            if matches {
                let () = dbconn.hdel(&hash_key, field)?;
            }
        }
        Ok(())
    }
    pub fn get_addresses_of_topic(
        &mut self,
        without_cache: bool,
        topic: &str,
    ) -> RedisResult<Vec<String>> {
        if !self.topic_addr_cache.contains_key(topic) || without_cache {
            self.init_addresses_of_topic(topic)?;
        }
        Ok(self.topic_addr_cache[topic].to_vec())
    }

    pub fn get_topic_directory(&mut self, topic: &str) -> RedisResult<Vec<(String, String)>> {
        let dbconn = self.get_dbconn()?;
        let topic_k = redis_safe(topic);
        let rows: Vec<(String, String)> = dbconn.hgetall(&format!("lnr_topic:{topic_k}:addr"))?;
        let prefix = cache_name_topic_prefix(topic);
        self.unique_name_cache
            .retain(|k, _| !k.starts_with(&prefix));
        for (addr, name) in &rows {
            self.unique_name_cache
                .insert(cache_name_key(topic, addr), name.clone());
        }
        let addrs: Vec<String> = rows.iter().map(|(a, _)| a.clone()).collect();
        self.topic_addr_cache.insert(topic.to_string(), addrs);
        Ok(rows)
    }

    pub fn count_pending_messages(&mut self, connection_key: i32) -> RedisResult<usize> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let llen: Option<usize> = dbconn.llen(messages_key(connection_key, &mut key_buf))?;
        Ok(llen.unwrap_or(0))
    }

    pub fn find_connection_key_for_sender(
        &mut self,
        listener_name: &str,
    ) -> RedisResult<Option<i32>> {
        let key = format!(
            "{}:{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic),
            redis_safe(listener_name)
        );
        let dbconn = self.get_dbconn()?;
        let res: Option<String> = dbconn.get(format!("lnr_connection:{key}:key"))?;
        match res {
            Some(s) => Ok(Some(parse_i32_res(&s, "invalid connection key")?)),
            None => Ok(None),
        }
    }

    /// See [`Store::register_sender_hello`].
    pub fn register_sender_hello(
        &mut self,
        sender_name: &str,
        sender_topic: &str,
        sender_addr: &str,
    ) -> RedisResult<i32> {
        let map_key = format!(
            "lnr_connection:{}:{}:{}:key",
            redis_safe(sender_name),
            redis_safe(sender_topic),
            redis_safe(&self.unique_name)
        );
        let existing: Option<String> = self.get_dbconn()?.get(&map_key)?;
        let key = match existing {
            Some(s) => parse_i32_res(&s, "invalid connection key")?,
            None => {
                // INCR hands out each id once: a bound key is never issued twice.
                let candidate: i32 = self.get_dbconn()?.incr("lnr_unique_key", 1)?;
                let inserted: bool = self.get_dbconn()?.set_nx(&map_key, candidate)?;
                if inserted {
                    candidate
                } else {
                    // Registered concurrently.
                    let bound: String = self.get_dbconn()?.get(&map_key)?;
                    parse_i32_res(&bound, "invalid connection key")?
                }
            }
        };
        let source_topic = sender_topic.to_string();
        let topic_k = redis_safe(sender_topic);
        {
            let dbconn = self.get_dbconn()?;
            let () = dbconn.set(format!("lnr_connection:{key}:sender"), source_topic)?;
            if !sender_addr.is_empty() {
                let hash = format!("lnr_topic:{topic_k}:addr");
                // The hello is the sender's current address: drop what it advertised before.
                let stale: Vec<String> = dbconn
                    .hgetall::<_, std::collections::HashMap<String, String>>(&hash)?
                    .into_iter()
                    .filter(|(addr, name)| {
                        name.as_str() == sender_name && addr.as_str() != sender_addr
                    })
                    .map(|(addr, _)| addr)
                    .collect();
                if !stale.is_empty() {
                    let () = dbconn.hdel(&hash, stale)?;
                }
                let () = dbconn.hset(hash, sender_addr, sender_name)?;
            }
        }
        if !sender_addr.is_empty() {
            self.init_addresses_of_topic(sender_topic)?;
        }
        Ok(key)
    }
    pub fn get_listener_unique_name(&mut self, topic: &str, address: &str) -> RedisResult<String> {
        if !self.topic_addr_cache.contains_key(topic) {
            self.init_addresses_of_topic(topic)?;
        }
        let ck = cache_name_key(topic, address);
        if let Some(name) = self.unique_name_cache.get(&ck) {
            return Ok(name.clone());
        }
        let key = format!(
            "{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic)
        );
        let dbconn = self.get_dbconn()?;
        let hash_key = format!("lnr_sender:{key}:listener");
        let mut value: Option<String> = dbconn.hget(&hash_key, listener_field(address, topic))?;
        if value.is_none() {
            value = dbconn.hget(&hash_key, address)?;
        }
        if let Some(value) = value {
            if let Some((stored_topic, listener_name)) = value.split_once('\x1f') {
                if stored_topic == topic && !listener_name.is_empty() {
                    self.unique_name_cache.insert(ck, listener_name.to_string());
                    return Ok(listener_name.to_string());
                }
            } else if value == topic {
                // Legacy value: topic only, no persisted listener name.
            }
        }
        // Fall back to topic catalog (addr -> unique name).
        if let Some(name) = self.unique_name_cache.get(&ck) {
            return Ok(name.clone());
        }
        Err((ErrorKind::TypeError, "!unique_name_cache.contains_key").into())
    }
    fn init_addresses_of_topic(&mut self, topic: &str) -> RedisResult<()> {
        let dbconn = self.get_dbconn()?;
        let topic_k = redis_safe(topic);
        let addrs_names: Vec<(String, String)> =
            dbconn.hgetall(&format!("lnr_topic:{topic_k}:addr"))?;
        let prefix = cache_name_topic_prefix(topic);
        self.unique_name_cache
            .retain(|k, _| !k.starts_with(&prefix));
        let mut addrs: Vec<String> = Vec::new();
        for an in addrs_names {
            self.unique_name_cache
                .insert(cache_name_key(topic, &an.0), an.1);
            addrs.push(an.0);
        }
        self.topic_addr_cache.insert(topic.to_string(), addrs);
        Ok(())
    }

    pub fn get_connection_key_for_sender(&mut self, listener_name: &str) -> RedisResult<i32> {
        let key = format!(
            "{}:{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic),
            redis_safe(listener_name)
        );
        let dbconn = self.get_dbconn()?;
        let res: Option<String> = dbconn.get(format!("lnr_connection:{key}:key"))?;
        if let Some(res) = res {
            parse_i32_res(&res, "invalid connection key")
        } else {
            let mut value = 0;
            self.init_connection_key(listener_name, &mut value)?;
            Ok(value)
        }
    }
    fn init_connection_key(&mut self, listener_name: &str, value: &mut i32) -> RedisResult<()> {
        let key = format!(
            "{}:{}:{}",
            redis_safe(&self.unique_name),
            redis_safe(&self.source_topic),
            redis_safe(listener_name)
        );
        let redis_key = format!("lnr_connection:{key}:key");
        let dbconn = self.get_dbconn()?;
        let candidate: i32 = dbconn.incr("lnr_unique_key", 1)?;
        let inserted: bool = dbconn.set_nx(&redis_key, candidate)?;
        if inserted {
            *value = candidate;
            Ok(())
        } else {
            let existing: String = dbconn.get(&redis_key)?;
            *value = parse_i32_res(&existing, "invalid connection key")?;
            Ok(())
        }
    }

    pub fn get_topic_key(&mut self, topic: &str) -> RedisResult<i32> {
        if let Some(key) = self.topic_key_cache.get(topic) {
            Ok(*key)
        } else {
            let dbconn = self.get_dbconn()?;
            let topic_k = redis_safe(topic);
            let res: Option<String> = dbconn.get(&format!("lnr_topic:{topic_k}:key"))?;
            if let Some(key) = res {
                let value = parse_i32_res(&key, "invalid topic key")?;
                self.topic_key_cache.insert(topic.to_owned(), value);
                Ok(value)
            } else {
                let mut value = 0;
                self.init_topic_key(topic, &mut value)?;
                self.topic_key_cache.insert(topic.to_owned(), value);
                Ok(value)
            }
        }
    }
    fn init_topic_key(&mut self, topic: &str, value: &mut i32) -> RedisResult<()> {
        let dbconn = self.get_dbconn()?;
        let candidate: i32 = dbconn.incr("lnr_unique_key", 1)?;
        let topic_k = redis_safe(topic);
        let redis_key = format!("lnr_topic:{topic_k}:key");
        let inserted: bool = dbconn.set_nx(&redis_key, candidate)?;
        if inserted {
            *value = candidate;
            Ok(())
        } else {
            let existing: String = dbconn.get(&redis_key)?;
            *value = parse_i32_res(&existing, "invalid topic key")?;
            Ok(())
        }
    }

    pub fn set_sender_topic_by_connection_key_from_sender(
        &mut self,
        connection_key: i32,
    ) -> RedisResult<()> {
        let source_topic: String = self.source_topic.clone();
        let dbconn = self.get_dbconn()?;
        let () = dbconn.set(
            &format!("lnr_connection:{}:sender", connection_key),
            source_topic,
        )?;
        Ok(())
    }
    pub fn get_sender_topic_by_connection_key(
        &mut self,
        connection_key: i32,
    ) -> RedisResult<String> {
        let dbconn = self.get_dbconn()?;
        let topic: Option<String> =
            dbconn.get(&format!("lnr_connection:{}:sender", connection_key))?;
        Ok(topic.unwrap_or_default())
    }

    /// Compare-and-set, see [`Store::set_last_mess_number_from_listener`].
    pub fn set_last_mess_number_from_listener(
        &mut self,
        connection_key: i32,
        prev: u64,
        val: u64,
    ) -> RedisResult<bool> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let key = mess_number_key(connection_key, &mut key_buf);
        let set: i32 = ack_cas_script()
            .key(key)
            .arg(prev)
            .arg(val)
            .invoke(dbconn)?;
        Ok(set == 1)
    }

    pub fn init_last_mess_number_from_sender(&mut self, connection_key: i32) -> RedisResult<()> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let key = mess_number_key(connection_key, &mut key_buf);
        let () = dbconn.set_nx(key, 0)?;
        Ok(())
    }
    pub fn get_last_mess_number_for_sender(&mut self, connection_key: i32) -> RedisResult<u64> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let key = mess_number_key(connection_key, &mut key_buf);
        // The key may legitimately be absent for a new connection. Treat missing as 0.
        let res: Option<String> = dbconn.get(key)?;
        match res {
            Some(res) => parse_u64_res(&res, "invalid mess_number"),
            None => {
                // Persist the default to avoid repeated nil reads.
                self.init_last_mess_number_from_sender(connection_key)?;
                Ok(0)
            }
        }
    }

    pub fn save_messages_from_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        mess: Vec<Message>,
    ) -> RedisResult<()> {
        let encoded = crate::store::encode_and_free_messages(mempool, mess);
        if encoded.is_empty() {
            return Ok(());
        }
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let () = dbconn.rpush(messages_key(connection_key, &mut key_buf), encoded)?;
        Ok(())
    }

    pub fn load_messages_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> RedisResult<Vec<Message>> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let key = messages_key(connection_key, &mut key_buf);
        let buff: Vec<Vec<u8>> = dbconn.lrange(key, 0, -1)?;
        if buff.is_empty() {
            return Ok(Vec::new());
        }
        let (out, saw_corrupt) = crate::store::decode_messages(mempool, &buff, |b| b.as_slice())
            .map_err(|e| redis::RedisError::from((redis::ErrorKind::IoError, e)))?;
        if saw_corrupt {
            print_error!("redis load_messages_for_sender: !Message::from_stream");
            if out.is_empty() {
                return Err(redis::RedisError::from((
                    redis::ErrorKind::TypeError,
                    "failed to decode stored message",
                )));
            }
        }
        let loaded = out.len();
        if loaded > 0 {
            let _: () = dbconn.ltrim(key, loaded as isize, -1)?;
        }
        Ok(out.into_inner())
    }

    pub fn load_last_message_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> RedisResult<Option<Message>> {
        let dbconn = self.get_dbconn()?;
        let mut key_buf = [0u8; 40];
        let key = messages_key(connection_key, &mut key_buf);
        let mut buff: Vec<Vec<u8>> = dbconn.lrange(key, -1, -1)?;
        let Some(b) = buff.pop() else {
            return Ok(None);
        };
        match crate::store::decode_one_message(mempool, &b)
            .map_err(|e| redis::RedisError::from((redis::ErrorKind::IoError, e)))?
        {
            Some(mess) => Ok(Some(mess)),
            None => {
                print_error!("redis load_last_message_for_sender: !Message::from_stream");
                Err(redis::RedisError::from((
                    redis::ErrorKind::TypeError,
                    "failed to decode stored last message in conn_messages",
                )))
            }
        }
    }

    fn get_dbconn(&mut self) -> RedisResult<&mut redis::Connection> {
        if !self.conn.is_open() {
            let client = redis::Client::open(self.conn_str.clone())?;
            self.conn = client.get_connection()?;
        }
        Ok(&mut self.conn)
    }
}

impl Store for Redis {
    fn set_source_topic(&mut self, topic: &str) {
        Redis::set_source_topic(self, topic);
    }

    fn set_source_localhost(&mut self, localhost: &str) {
        Redis::set_source_localhost(self, localhost);
    }

    fn unique_name(&self) -> &str {
        &self.unique_name
    }

    fn source_localhost(&self) -> &str {
        &self.source_localhost
    }

    fn regist_topic(&mut self, topic: &str) -> DbResult<()> {
        map_db(Redis::regist_topic(self, topic))
    }

    fn unregist_topic(&mut self, topic: &str) -> DbResult<()> {
        map_db(Redis::unregist_topic(self, topic))
    }

    fn remove_listener_routes_for_topic(&mut self, topic: &str) -> DbResult<()> {
        map_db(Redis::remove_listener_routes_for_topic(self, topic))
    }

    fn clear_addresses_of_topic(&mut self) -> DbResult<()> {
        map_db(Redis::clear_addresses_of_topic(self))
    }

    fn clear_topic_cache(&mut self, topic: Option<&str>) {
        self.clear_topic_cache_inner(topic);
    }

    fn clear_stored_messages(&mut self) -> DbResult<()> {
        map_db(Redis::clear_stored_messages(self))
    }

    fn save_listener_for_sender(
        &mut self,
        listener_addr: &str,
        listener_topic: &str,
        listener_name: &str,
    ) -> DbResult<()> {
        map_db(Redis::save_listener_for_sender(
            self,
            listener_addr,
            listener_topic,
            listener_name,
        ))
    }

    fn get_listeners_of_sender(&mut self) -> DbResult<Vec<(String, String)>> {
        map_db(Redis::get_listeners_of_sender(self))
    }

    fn remove_sender_listener(
        &mut self,
        listener_topic: &str,
        listener_name: &str,
        listener_addr: &str,
    ) -> DbResult<()> {
        map_db(Redis::remove_sender_listener(
            self,
            listener_topic,
            listener_name,
            listener_addr,
        ))
    }

    fn get_addresses_of_topic(
        &mut self,
        without_cache: bool,
        topic: &str,
    ) -> DbResult<Vec<String>> {
        map_db(Redis::get_addresses_of_topic(self, without_cache, topic))
    }

    fn get_listener_unique_name(&mut self, topic: &str, address: &str) -> DbResult<String> {
        map_db(Redis::get_listener_unique_name(self, topic, address))
    }

    fn get_topic_directory(&mut self, topic: &str) -> DbResult<Vec<(String, String)>> {
        map_db(Redis::get_topic_directory(self, topic))
    }

    fn count_pending_messages(&mut self, connection_key: i32) -> DbResult<usize> {
        map_db(Redis::count_pending_messages(self, connection_key))
    }

    fn find_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<Option<i32>> {
        map_db(Redis::find_connection_key_for_sender(self, listener_name))
    }

    fn get_connection_key_for_sender(&mut self, listener_name: &str) -> DbResult<i32> {
        map_db(Redis::get_connection_key_for_sender(self, listener_name))
    }

    /// Peers configured with `add_peer_addr` live in the set `lnr_client:{unique_name}:peers`.
    fn save_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let key = format!("lnr_client:{}:peers", redis_safe(self.unique_name()));
        let saved = (|| -> RedisResult<bool> {
            let dbconn = self.get_dbconn()?;
            let added: i64 = dbconn.sadd(&key, addr)?;
            Ok(added > 0)
        })();
        map_db(saved)
    }

    fn get_peer_addrs(&mut self) -> DbResult<Vec<String>> {
        let key = format!("lnr_client:{}:peers", redis_safe(self.unique_name()));
        let listed = (|| -> RedisResult<Vec<String>> {
            let dbconn = self.get_dbconn()?;
            let mut addrs: Vec<String> = dbconn.smembers(&key)?;
            addrs.sort();
            Ok(addrs)
        })();
        map_db(listed)
    }

    fn remove_peer_addr(&mut self, addr: &str) -> DbResult<bool> {
        let key = format!("lnr_client:{}:peers", redis_safe(self.unique_name()));
        let removed = (|| -> RedisResult<bool> {
            let dbconn = self.get_dbconn()?;
            let gone: i64 = dbconn.srem(&key, addr)?;
            Ok(gone > 0)
        })();
        map_db(removed)
    }

    fn publish_peer_addr(&mut self, topic: &str, addr: &str, client_name: &str) -> DbResult<()> {
        let published = (|| -> RedisResult<()> {
            let topic_k = redis_safe(topic);
            let dbconn = self.get_dbconn()?;
            let hash = format!("lnr_topic:{topic_k}:addr");
            let stale: Vec<String> = dbconn
                .hgetall::<_, std::collections::HashMap<String, String>>(&hash)?
                .into_iter()
                .filter(|(peer_addr, name)| {
                    name.as_str() == client_name && peer_addr.as_str() != addr
                })
                .map(|(peer_addr, _)| peer_addr)
                .collect();
            if !stale.is_empty() {
                let () = dbconn.hdel(&hash, stale)?;
            }
            let () = dbconn.hset(hash, addr, client_name)?;
            Ok(())
        })();
        map_db(published)?;
        map_db(Redis::init_addresses_of_topic(self, topic))
    }

    fn register_sender_hello(
        &mut self,
        sender_name: &str,
        sender_topic: &str,
        sender_addr: &str,
    ) -> DbResult<i32> {
        map_db(Redis::register_sender_hello(
            self,
            sender_name,
            sender_topic,
            sender_addr,
        ))
    }

    fn get_topic_key(&mut self, topic: &str) -> DbResult<i32> {
        map_db(Redis::get_topic_key(self, topic))
    }

    fn set_sender_topic_by_connection_key_from_sender(
        &mut self,
        connection_key: i32,
    ) -> DbResult<()> {
        map_db(Redis::set_sender_topic_by_connection_key_from_sender(
            self,
            connection_key,
        ))
    }

    fn get_sender_topic_by_connection_key(&mut self, connection_key: i32) -> DbResult<String> {
        map_db(Redis::get_sender_topic_by_connection_key(
            self,
            connection_key,
        ))
    }

    fn set_last_mess_number_from_listener(
        &mut self,
        connection_key: i32,
        prev: u64,
        val: u64,
    ) -> DbResult<bool> {
        map_db(Redis::set_last_mess_number_from_listener(
            self,
            connection_key,
            prev,
            val,
        ))
    }

    fn get_last_mess_number_for_listener(&mut self, connection_key: i32) -> DbResult<u64> {
        map_db(Redis::get_last_mess_number_for_sender(self, connection_key))
    }

    fn get_last_mess_number_for_sender(&mut self, connection_key: i32) -> DbResult<u64> {
        map_db(Redis::get_last_mess_number_for_sender(self, connection_key))
    }

    fn save_messages_from_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
        mess: Vec<Message>,
    ) -> DbResult<()> {
        map_db(Redis::save_messages_from_sender(
            self,
            mempool,
            connection_key,
            mess,
        ))
    }

    fn load_messages_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Vec<Message>> {
        map_db(Redis::load_messages_for_sender(
            self,
            mempool,
            connection_key,
        ))
    }

    fn load_last_message_for_sender(
        &mut self,
        mempool: &Mutex<Mempool>,
        connection_key: i32,
    ) -> DbResult<Option<Message>> {
        map_db(Redis::load_last_message_for_sender(
            self,
            mempool,
            connection_key,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    #[ignore]
    fn register_sender_hello_binds_each_channel_once() {
        // Requires a running Redis instance.
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let mut c =
            Redis::new("it_redis_hello_listener", &redis_url).expect("redis connect failed");
        let topic = "it_redis_hello_t";
        let a = c
            .register_sender_hello("it_redis_hello_a", topic, "")
            .unwrap();
        assert!(a > 0);
        // A bound channel keeps its key.
        assert_eq!(
            c.register_sender_hello("it_redis_hello_a", topic, "")
                .unwrap(),
            a
        );
        // A bound channel keeps its key; a new sender with the same topic gets its own.
        let b = c
            .register_sender_hello("it_redis_hello_b", topic, "")
            .unwrap();
        assert_ne!(b, a);
        assert_eq!(c.get_sender_topic_by_connection_key(b).unwrap(), topic);
        let addr = "10.0.0.1:4000";
        let d = c
            .register_sender_hello("it_redis_hello_c", topic, addr)
            .unwrap();
        assert_eq!(
            d,
            c.register_sender_hello("it_redis_hello_c", topic, addr)
                .unwrap()
        );
        assert!(c
            .get_addresses_of_topic(true, topic)
            .unwrap()
            .contains(&addr.to_string()));
    }

    #[test]
    #[ignore]
    fn peer_addr_is_saved_listed_and_removed_and_survives_clear() {
        // Requires a running Redis instance.
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let mut c = Redis::new("it_redis_peer_addr", &redis_url).expect("redis connect failed");
        c.set_source_topic("topic_it_redis_peer_addr");
        c.set_source_localhost("127.0.0.1:0");
        let a = "127.0.0.1:5001";
        let b = "127.0.0.1:5002";
        for addr in [a, b] {
            let _ = c.remove_peer_addr(addr).expect("clean start");
        }

        assert!(c.save_peer_addr(a).unwrap());
        assert!(!c.save_peer_addr(a).unwrap(), "saved already");
        assert!(c.save_peer_addr(b).unwrap());
        assert_eq!(c.get_peer_addrs().unwrap(), vec![a, b]);

        c.clear_stored_messages().expect("clear_stored_messages");
        assert_eq!(
            c.get_peer_addrs().unwrap(),
            vec![a, b],
            "peers are not stored messages"
        );

        let mut other =
            Redis::new("it_redis_peer_addr_other", &redis_url).expect("redis connect failed");
        assert!(
            other.get_peer_addrs().unwrap().is_empty(),
            "the list belongs to unique_name"
        );

        assert!(c.remove_peer_addr(a).unwrap());
        assert!(!c.remove_peer_addr(a).unwrap(), "it is not saved any more");
        assert!(c.remove_peer_addr(b).unwrap());
        assert!(c.get_peer_addrs().unwrap().is_empty());
    }

    #[test]
    #[ignore]
    fn roundtrip_save_then_load_messages_via_real_redis() {
        // Requires a running Redis instance.
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());

        let mut c = Redis::new("it_redis_roundtrip", &redis_url).expect("redis connect failed");
        c.set_source_topic("topic_it_redis_roundtrip");
        c.set_source_localhost("127.0.0.1:0");

        // Unique connection_key for the test run.
        let connection_key: i32 = {
            let db = c.get_dbconn().expect("get_dbconn");
            db.incr("lnr_test_unique_key", 1).expect("incr")
        };
        let list_key = format!("lnr_connection:{}:messages", connection_key);

        // Clean any leftovers.
        {
            let db = c.get_dbconn().expect("get_dbconn");
            let _: () = db.del(&list_key).expect("del");
        }

        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let free_before = mempool.lock().unwrap().debug_free_len();
        let count_before = mempool.lock().unwrap().debug_free_count();

        let m1 = Message::new(&mempool, connection_key, 10, 1, b"hello", true).unwrap();
        let m2 = Message::new(&mempool, connection_key, 10, 2, b"world", true).unwrap();

        c.save_messages_from_sender(&mempool, connection_key, vec![m1, m2])
            .expect("save_messages_from_sender");

        let free_after_save = mempool.lock().unwrap().debug_free_len();
        let count_after_save = mempool.lock().unwrap().debug_free_count();
        assert!(free_after_save > free_before);
        assert!(count_after_save >= count_before + 2);

        {
            let db = c.get_dbconn().expect("get_dbconn");
            let llen: usize = db.llen(&list_key).expect("llen");
            assert_eq!(llen, 2);
        }

        // Peek tail on a non-empty list with >= 2 messages without removing it.
        let last = c
            .load_last_message_for_sender(&mempool, connection_key)
            .expect("load_last_message_for_sender")
            .expect("expected last message");
        assert_eq!(last.number_mess, 2);
        last.free(&mempool);
        {
            let db = c.get_dbconn().expect("get_dbconn");
            let llen: usize = db.llen(&list_key).expect("llen");
            assert_eq!(llen, 2);
        }

        let mut loaded = c
            .load_messages_for_sender(&mempool, connection_key)
            .expect("load_messages_for_sender");
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].number_mess, 1);
        assert_eq!(loaded[1].number_mess, 2);
        Message::free_all(&mut loaded, &mempool);

        assert!(c
            .load_messages_for_sender(&mempool, connection_key)
            .unwrap()
            .is_empty());
        assert!(c
            .load_last_message_for_sender(&mempool, connection_key)
            .unwrap()
            .is_none());

        {
            let db = c.get_dbconn().expect("get_dbconn");
            let llen: usize = db.llen(&list_key).expect("llen");
            assert_eq!(llen, 0);
            let _: () = db.del(&list_key).expect("del cleanup");
        }
    }

    #[test]
    fn parse_helpers_reject_invalid_numbers() {
        assert!(parse_i32_res("x", "ctx").is_err());
        assert!(parse_u64_res("x", "ctx").is_err());
        assert!(parse_u64_res("-1", "ctx").is_err());
    }

    #[test]
    fn encode_and_free_messages_frees_mempool_allocations() {
        let mempool = Arc::new(Mutex::new(Mempool::new()));
        let free_before = mempool.lock().unwrap().debug_free_len();
        let count_before = mempool.lock().unwrap().debug_free_count();

        let m1 = Message::new(&mempool, 1, 10, 1, b"hello", true).unwrap();
        let m2 = Message::new(&mempool, 1, 10, 2, b"world", true).unwrap();

        let encoded = crate::store::encode_and_free_messages(&mempool, vec![m1, m2]);
        assert_eq!(encoded.len(), 2);

        let free_after = mempool.lock().unwrap().debug_free_len();
        let count_after = mempool.lock().unwrap().debug_free_count();
        assert!(
            free_after > free_before,
            "expected mempool free_len to increase after freeing messages"
        );
        assert!(
            count_after >= count_before + 2,
            "expected at least 2 frees to be recorded"
        );

        // Sanity: encoded payload can be decoded back into a Message.
        let recv_pool = Arc::new(Mutex::new(Mempool::new()));
        let mut shutdown = false;
        let decoded =
            Message::from_stream(&recv_pool, &mut &encoded[0][..], &mut shutdown).unwrap();
        assert!(!shutdown);
        assert_eq!(decoded.number_mess, 1);
        assert_eq!(decoded.listener_topic_key, 10);
        decoded.free(&recv_pool);
    }

    #[test]
    fn redis_glob_escape_escapes_metacharacters() {
        assert_eq!(redis_glob_escape("plain_name-1"), "plain_name-1");
        assert_eq!(redis_glob_escape(r"a*b?c[d]e\f"), r"a\*b\?c\[d\]e\\f");
    }

    #[test]
    #[ignore]
    fn redis_remove_sender_listener_and_clear_stored_messages_via_real_redis() {
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let suffix = format!(
            "{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        );
        let sender_name = format!("it_r*?[1]_{suffix}");
        let sender_topic = format!("it_t*?[1]_{suffix}");
        let other_name = format!("it_rXY1_{suffix}");
        let other_topic = format!("it_tXY1_{suffix}");

        let mut s1 = Redis::new(&sender_name, &redis_url).expect("redis connect s1");
        s1.set_source_topic(&sender_topic);
        s1.set_source_localhost("127.0.0.1:0");

        let mut s2 = Redis::new(&other_name, &redis_url).expect("redis connect s2");
        s2.set_source_topic(&other_topic);
        s2.set_source_localhost("127.0.0.1:0");

        // 1) remove_sender_listener: unnamed rows removed only for matching peer addr;
        //    empty listener_addr removes named rows only.
        s1.save_listener_for_sender("127.0.0.1:1", "news", "")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:2", "news", "")
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:3", "news", "peer2")
            .unwrap();

        s1.remove_sender_listener("news", "peer1", "127.0.0.1:1")
            .unwrap();
        let mut left = s1.get_listeners_of_sender().unwrap();
        left.sort();
        assert_eq!(
            left,
            vec![
                ("127.0.0.1:2".to_string(), "news".to_string()),
                ("127.0.0.1:3".to_string(), "news".to_string()),
            ]
        );

        s1.remove_sender_listener("news", "peer2", "").unwrap();
        let left2 = s1.get_listeners_of_sender().unwrap();
        assert_eq!(left2, vec![("127.0.0.1:2".to_string(), "news".to_string())]);

        // 2) clear_stored_messages: escapes glob metacharacters and does not touch s2's queue.
        let pool = Arc::new(Mutex::new(Mempool::new()));
        let ck1 = s1.get_connection_key_for_sender("peer_a").unwrap();
        let ck2 = s2.get_connection_key_for_sender("peer_a").unwrap();
        let m1 = Message::new(&pool, ck1, 1, 1, b"one", true).unwrap();
        let m2 = Message::new(&pool, ck2, 1, 1, b"two", true).unwrap();
        s1.save_messages_from_sender(&pool, ck1, vec![m1]).unwrap();
        s2.save_messages_from_sender(&pool, ck2, vec![m2]).unwrap();

        s1.clear_stored_messages().unwrap();

        assert_eq!(s1.count_pending_messages(ck1).unwrap(), 0);
        assert_eq!(s2.count_pending_messages(ck2).unwrap(), 1);

        // Cleanup created test keys.
        s2.clear_stored_messages().unwrap();
        let conn_key1 = format!("lnr_connection:{sender_name}:{sender_topic}:peer_a:key");
        let conn_key2 = format!("lnr_connection:{other_name}:{other_topic}:peer_a:key");
        let db = s1.get_dbconn().unwrap();
        let _: () = db.del(&[conn_key1, conn_key2]).unwrap();
    }

    #[test]
    #[ignore]
    fn redis_remove_listener_routes_for_topic_via_real_redis() {
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let suffix = format!(
            "{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        );
        let s1_name = format!("it_rm_s1_{suffix}");
        let s2_name = format!("it_rm_s2_{suffix}");
        let peer1_name = format!("it_rm_p1_{suffix}");
        let peer2_name = format!("it_rm_p2_{suffix}");
        let topic_a = format!("it_rm_ta_{suffix}");
        let topic_b = format!("it_rm_tb_{suffix}");

        let mut s1 = Redis::new(&s1_name, &redis_url).expect("redis connect s1");
        s1.set_source_topic(&s1_name);
        s1.set_source_localhost("127.0.0.1:0");

        let mut s2 = Redis::new(&s2_name, &redis_url).expect("redis connect s2");
        s2.set_source_topic(&s2_name);
        s2.set_source_localhost("127.0.0.1:0");

        let mut listener = Redis::new(&peer1_name, &redis_url).expect("redis connect listener");
        listener.set_source_topic(&peer1_name);
        listener.set_source_localhost("127.0.0.1:1");

        s1.save_listener_for_sender("127.0.0.1:1", &topic_a, &peer1_name)
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:1", &topic_b, &peer1_name)
            .unwrap();
        s1.save_listener_for_sender("127.0.0.1:2", &topic_a, &peer2_name)
            .unwrap();
        s2.save_listener_for_sender("127.0.0.1:1", &topic_a, &peer1_name)
            .unwrap();

        listener.remove_listener_routes_for_topic(&topic_a).unwrap();

        let mut s1_left = s1.get_listeners_of_sender().unwrap();
        s1_left.sort();
        assert_eq!(
            s1_left,
            vec![
                ("127.0.0.1:1".to_string(), topic_b.clone()),
                ("127.0.0.1:2".to_string(), topic_a.clone()),
            ]
        );
        assert!(s2.get_listeners_of_sender().unwrap().is_empty());

        // Cleanup remaining test keys.
        let _ = s1.remove_sender_listener(&topic_b, &peer1_name, "127.0.0.1:1");
        let _ = s1.remove_sender_listener(&topic_a, &peer2_name, "127.0.0.1:2");
    }

    #[test]
    fn redis_cache_name_key_does_not_collide_on_unit_sep() {
        assert_ne!(cache_name_key("t\x1fa", "b"), cache_name_key("t", "a\x1fb"));
        assert_ne!(cache_name_key("t%1Fa", "b"), cache_name_key("t\x1fa", "b"));
    }

    #[test]
    #[ignore]
    fn redis_load_messages_for_sender_returns_valid_prefix_and_preserves_corrupt() {
        let url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let mut store = Redis::new("redis_corrupt_u", &url).unwrap();
        store.set_source_topic("src_t");

        let ck = 77123i32;
        let key = format!("lnr_connection:{}:messages", ck);
        {
            let dbconn = store.get_dbconn().unwrap();
            let _: i64 = dbconn.del(&key).unwrap();
        }

        let pool = Arc::new(Mutex::new(Mempool::new()));
        let msg1 = Message::new(&pool, ck, 10, 1, b"valid-1", true).unwrap();
        let msg2 = Message::new(&pool, ck, 10, 2, b"valid-2", true).unwrap();
        store
            .save_messages_from_sender(&pool, ck, vec![msg1, msg2])
            .unwrap();

        {
            let dbconn = store.get_dbconn().unwrap();
            let _: i64 = dbconn
                .rpush(&key, b"corrupt-non-bincode-payload".as_slice())
                .unwrap();
        }

        let mut prefix = store
            .load_messages_for_sender(&pool, ck)
            .expect("valid prefix before corrupt element should be returned");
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

        let dbconn = store.get_dbconn().unwrap();
        let _: i64 = dbconn.del(&key).unwrap();
    }

    #[test]
    fn mess_number_key_formats_boundary_keys() {
        let mut buf = [0u8; 40];
        assert_eq!(mess_number_key(0, &mut buf), "lnr_connection:0:mess_number");
        assert_eq!(
            mess_number_key(42, &mut buf),
            "lnr_connection:42:mess_number"
        );
        assert_eq!(
            mess_number_key(i32::MIN, &mut buf),
            "lnr_connection:-2147483648:mess_number"
        );
        assert_eq!(
            mess_number_key(i32::MAX, &mut buf),
            "lnr_connection:2147483647:mess_number"
        );
        assert_eq!(messages_key(0, &mut buf), "lnr_connection:0:messages");
        assert_eq!(messages_key(42, &mut buf), "lnr_connection:42:messages");
        assert_eq!(
            messages_key(i32::MIN, &mut buf),
            "lnr_connection:-2147483648:messages"
        );
        assert_eq!(
            messages_key(i32::MAX, &mut buf),
            "lnr_connection:2147483647:messages"
        );
    }

    #[test]
    #[ignore]
    fn redis_ack_cas_and_get_reuse_script_and_handle_script_flush() {
        let url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let mut store = Redis::new("redis_ack_u", &url).unwrap();
        let ck1 = 77124i32;
        let ck2 = 77125i32;
        let ck3 = 77126i32;
        let mut b1 = [0u8; 40];
        let mut b2 = [0u8; 40];
        let mut b3 = [0u8; 40];
        let k1 = mess_number_key(ck1, &mut b1);
        let k2 = mess_number_key(ck2, &mut b2);
        let k3 = mess_number_key(ck3, &mut b3);
        {
            let dbconn = store.get_dbconn().unwrap();
            let _: i64 = dbconn.del(&[k1, k2, k3]).unwrap();
        }

        // Missing key: prev > 0 must reject without creating the key.
        assert!(!store.set_last_mess_number_from_listener(ck3, 1, 5).unwrap());
        // Missing key: prev == 0 writes the value.
        assert!(store.set_last_mess_number_from_listener(ck1, 0, 5).unwrap());
        assert_eq!(store.get_last_mess_number_for_sender(ck1).unwrap(), 5);
        // Repeated CAS calls reuse the cached script.
        assert!(store.set_last_mess_number_from_listener(ck1, 5, 8).unwrap());
        assert!(!store
            .set_last_mess_number_from_listener(ck1, 9, 10)
            .unwrap());
        assert_eq!(store.get_last_mess_number_for_sender(ck1).unwrap(), 8);
        // Missing key via get initializes to 0.
        assert_eq!(store.get_last_mess_number_for_sender(ck2).unwrap(), 0);
        assert!(store.set_last_mess_number_from_listener(ck2, 0, 2).unwrap());
        assert_eq!(store.get_last_mess_number_for_sender(ck2).unwrap(), 2);

        // After SCRIPT FLUSH, Script::invoke must reload and keep succeeding.
        {
            let dbconn = store.get_dbconn().unwrap();
            let () = ::redis::cmd("SCRIPT").arg("FLUSH").query(dbconn).unwrap();
        }
        assert!(store.set_last_mess_number_from_listener(ck1, 8, 9).unwrap());
        assert_eq!(store.get_last_mess_number_for_sender(ck1).unwrap(), 9);

        let dbconn = store.get_dbconn().unwrap();
        let _: i64 = dbconn.del(&[k1, k2, k3]).unwrap();
    }

    #[test]
    #[ignore]
    fn redis_clear_stored_messages_propagates_catalog_error_for_legacy_row_via_real_redis() {
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let suffix = format!(
            "{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        );
        let sender_name = format!("it_r8_s_{suffix}");
        let sender_topic = format!("it_r8_t_{suffix}");
        let missing_topic = format!("it_r8_missing_{suffix}");
        let bad_topic = format!("it_r8_bad_{suffix}");
        let hash_key = format!("lnr_sender:{sender_name}:{sender_topic}:listener");
        let bad_catalog_key = format!("lnr_topic:{bad_topic}:addr");

        // Missing catalog entry for legacy row still succeeds and removes the route.
        let mut db = Redis::new(&sender_name, &redis_url).expect("redis connect");
        db.set_source_topic(&sender_topic);
        {
            let dbconn = db.get_dbconn().unwrap();
            let () = dbconn
                .hset(&hash_key, "127.0.0.1:9", &missing_topic)
                .unwrap();
        }
        db.clear_stored_messages().unwrap();
        assert!(db.get_listeners_of_sender().unwrap().is_empty());

        // Real Redis error (WRONGTYPE) during catalog lookup must propagate and preserve route.
        let mut db = Redis::new(&sender_name, &redis_url).expect("redis connect");
        db.set_source_topic(&sender_topic);
        {
            let dbconn = db.get_dbconn().unwrap();
            let () = dbconn.hset(&hash_key, "127.0.0.1:9", &bad_topic).unwrap();
            let () = dbconn.set(&bad_catalog_key, "not_a_hash").unwrap();
        }
        let res = db.clear_stored_messages();
        let left = db.get_listeners_of_sender().unwrap();
        {
            let dbconn = db.get_dbconn().unwrap();
            let _: i64 = dbconn.del(&[&hash_key, &bad_catalog_key]).unwrap();
        }
        assert!(res.is_err(), "catalog error must not be swallowed");
        assert_eq!(left, vec![("127.0.0.1:9".to_string(), bad_topic)]);
    }

    #[test]
    #[ignore]
    fn redis_clear_stored_messages_propagates_find_connection_key_error_via_real_redis() {
        let redis_url =
            std::env::var("LINER_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".into());
        let suffix = format!(
            "{}_{}",
            std::process::id(),
            std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos()
        );
        let sender_name = format!("it_r8ck_s_{suffix}");
        let sender_topic = format!("it_r8ck_t_{suffix}");
        let peer_topic = format!("it_r8ck_pt_{suffix}");
        let hash_key = format!("lnr_sender:{sender_name}:{sender_topic}:listener");
        let conn_key = format!("lnr_connection:{sender_name}:{sender_topic}:peer_bad:key");

        let mut db = Redis::new(&sender_name, &redis_url).expect("redis connect");
        db.set_source_topic(&sender_topic);
        db.save_listener_for_sender("127.0.0.1:9", &peer_topic, "peer_bad")
            .unwrap();
        {
            let dbconn = db.get_dbconn().unwrap();
            let () = dbconn.set(&conn_key, "not_an_int").unwrap();
        }
        let res = db.clear_stored_messages();
        let left = db.get_listeners_of_sender().unwrap();
        {
            let dbconn = db.get_dbconn().unwrap();
            let _: i64 = dbconn.del(&[&hash_key, &conn_key]).unwrap();
        }
        assert!(
            res.is_err(),
            "find_connection_key_for_sender error must not be swallowed"
        );
        assert_eq!(left, vec![("127.0.0.1:9".to_string(), peer_topic)]);
    }
}
