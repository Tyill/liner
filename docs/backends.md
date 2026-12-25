# Store backends (Redis, SQLite, and PostgreSQL)

All backends implement the same internal `Store` contract so clients, listeners, and senders behave the same at the messaging layer.

## Choosing a backend

- **Redis** — shared in-memory/disk persistence, multiple hosts, good for distributed deployments. Pass a **Redis URL** (for example `redis://127.0.0.1/`). Always available in default builds. Step-by-step: [using-redis.md](using-redis.md).
- **SQLite** — single file, no separate server process, good for embedded or single-machine tests. Pass a **filesystem path** to the database file.
- **PostgreSQL** — shared SQL database (like Redis), durable tables, optional **`postgres`** Cargo feature. Pass a **libpq URL** (for example `postgresql://user:pass@127.0.0.1/liner`). Step-by-step: [using-postgres.md](using-postgres.md).

Use **`lnr_new_client_redis` / `lnr_new_client_sqlite` / `lnr_new_client_postgres`** (C) or **`Client::new_redis` / `Client::new_sqlite` / `Client::new_postgres`** (Rust) consistently for a given deployment. The PostgreSQL symbols exist only when built with **`--features postgres`**.

## Isolated SQLite (one file per process)

In many deployments **each process has its own SQLite file**. The directory tables (`topic_addr`, `topic_key`) are then **local**; they are **not** shared the way a single **Redis** URL is. A sender with an empty local catalog learns another peer’s topics, address, and channel key through the **hello handshake** instead of a pre-filled catalog: **every** connection (shared or isolated SQLite, PostgreSQL, Redis) opens with a fixed-size **hello** frame (name, topic, and address of the connecting side), and the listener answers with a **hello-ack** on the same socket (its name, address, and its topics with keys). Limits: name 64 bytes, address 64 bytes, topic 128 bytes. Hello carries **no token and no TLS**; nodes built before hello are **not wire-compatible** with new ones — upgrade every node in a network. Step-by-step: [using-sqlite.md](using-sqlite.md) (*Hello handshake*).

- **`add_peer_addr`:** the address of a peer that lives on **another database file** (**`lnr_add_peer_addr`** in C, `Client::add_peer_addr` in Python, `LinerBroker::addPeerAddr` in C++). Only **before `run`** — afterwards it fails with **`AlreadyRunning`**; the address must be **`host:port`** with a port of **1..=65535**, **1..=64 bytes** in all (**`InvalidArg`** otherwise); the same address twice is ignored; several addresses are allowed. The address is **saved** in the client's store under its `unique_name`: it is configured once: every later `run()` of a client with that name knows the peer by address and greets it only on demand (next item). `del_peer_addr` removes an address (before `run()` only), `list_peer_addrs` reads the list (see [using-sqlite.md](using-sqlite.md)). In a **shared** file (one SQLite file, one Redis, one PostgreSQL for all processes) it is **not needed**: the listener registers its own `topic_addr` row, and address and key are read from the store.
- **`topic_key` on the wire** must match the value in the **`topic_key`** table for that topic on the **listener** process; the client stores it from the hello-ack. The channel **`connection_key`** for a new sender is allocated by the **listener's** store when it registers the sender's hello; the sender keeps its queue under that key. Inspect with SQLite `SELECT k FROM topic_key WHERE topic = ?` on the peer’s file, or Redis **`GET lnr_topic:{topic}:key`** when using Redis.
- **Hello on demand:** when **`send_to`** / **`send_all`** / **`refresh_address_topic`** find no known address for a topic, the client sends hello to every `add_peer_addr` peer that has not answered yet; the reply stores the topics and keys in the client's database, the route opens, and the same call continues. A peer that is down logs one error per address and the call returns **`NoAddr`** (“not found addr for topic …”); the next call greets it again, so the start order of processes does not matter.
- **End-to-end example** (two temp DB files, peer address added with `add_peer_addr`): unit tests **`isolated_sqlite_two_clients_via_peer_addr`** and **`isolated_sqlite_peer_up_after_sender_run`** (the sender starts while the peer is down, the peer comes up, the next **`send_to`** goes through) in [`src/client/tests.rs`](../src/client/tests.rs).
- **`at_least_once_delivery`:** with **one SQLite file per process**, listener acknowledgements land in the **receiver’s** file while the sender polls **`conn_mess_number` in its own file**—they do not cross over. Prefer **`at_least_once_delivery == false`** for `send_to` / `send_all` in that layout, or use a **shared** DB file / Redis if you need cross-process at-least-once. Details: [using-sqlite.md](using-sqlite.md) (*Shared SQLite file vs isolated files*), [offline-delivery-and-message-numbers.md](offline-delivery-and-message-numbers.md).

Typical steps: (1) peer A **`run`** on its DB and topic; note its advertised address (**`published_addr()`**, see [using-the-api.md](using-the-api.md)); (2) peer B **`new_sqlite`**, **`add_peer_addr(A_addr)`**, then **`run`** — the order relative to A's `run` does not matter; (3) B **`send_to`** A’s topic: B sends hello to A, stores the topics and keys from the hello-ack, and the same call delivers the message.

- **Multi-peer on isolated files:** the former **one-to-one** limit is gone together with its cause (the old pre-filled catalog wrote wire key **1** into every row). Each side that starts sending to the other **before** that side has answered adds the other's address with **`add_peer_addr`** before **`run`**; as many peers as there are added addresses — tests cover only a pair of clients. Manual `connection_key` / `conn_sender` / `conn_key_map` edits are not required. Details: [using-sqlite.md](using-sqlite.md) (*Peers on other database files: `add_peer_addr`*).

## `unique_name`

The `unique_name` string identifies this client instance in the store (together with topics and addresses). With **Redis** or **PostgreSQL**, peers that should share routing and offline queues use the **same URL** and compatible topic/address data. With **SQLite**, processes that share **one database file** on a host see the same catalog; **separate files** do not—add the peer’s address with **`add_peer_addr`** before **`run`** and let the hello handshake fill `topic_addr` / `topic_key` (see *Isolated SQLite* above). Each **running client** still needs a **distinct** `unique_name` (and typically its own TCP `localhost` binding).

## Redis

**Step-by-step usage (shared URL, C/Rust/Python, `test/redis/`, benchmark):** [using-redis.md](using-redis.md).

- Connection uses the official `redis` crate: **`Client::open`** then **`get_connection`** during `Redis::new`. If the server is down, **`Client::new_*` returns `None`** / C **`NULL`**.
- Further operations may fail with **`DbError`** messages originating from Redis (timeouts, connection drops, etc.). Those surface as failed API calls and stderr logs, not necessarily as process exit.
- **Key prefix, `clear_*` behavior, server version (≥ 6.2 recommended):** [operations-redis-sqlite.md](operations-redis-sqlite.md).

## SQLite

**Step-by-step usage (Rust/C, hello handshake, `add_peer_addr`, link to unit tests):** [using-sqlite.md](using-sqlite.md).

- Opening uses **`rusqlite`** with the **bundled** SQLite (see `Cargo.toml`).
- On open, the library sets **`PRAGMA journal_mode=WAL`**, **`PRAGMA busy_timeout`** to **5000 ms**, and **`foreign_keys=ON`**.
- **`SQLITE_BUSY`**: SQLite waits up to the busy timeout for locks. If a lock is still not available, the operation fails with an error string from `rusqlite` (surfaced as **`DbError`**). This is **not** a separate timeout for “connection lifetime”; it applies per database operation that needs a lock.
- Multiple processes or threads opening the **same file** can contend for the database lock; design workloads accordingly (few writers, or serialize access).
- **Operations (backup, WAL files, `clear_*` on SQLite):** see [operations-redis-sqlite.md](operations-redis-sqlite.md).
- **Memory / message size limits, compression:** see [capacity-and-limits.md](capacity-and-limits.md).

## PostgreSQL

**Step-by-step usage (build with `--features postgres`, shared URL, tests):** [using-postgres.md](using-postgres.md).

- Optional dependency; enable with **`cargo build --features postgres`**.
- Connection via **`postgres`** crate and **`NoTls`** (plain TCP unless you extend the connector).
- On open, the library creates the **same relational schema** as SQLite (`topic_addr`, `conn_messages`, …) and sets **`lock_timeout`** to **5s**.
- **No `add_peer_addr`** needed on a shared URL: the listener registers `topic_addr` on **`run`** / **`refresh_address_topic`**, and every connection opens with hello, like Redis.
- **Operations (backup, `clear_*`):** [operations-redis-sqlite.md](operations-redis-sqlite.md) (*PostgreSQL*).

## Mixed deployments

Do **not** point different clients at Redis, SQLite, and PostgreSQL for the same logical mesh unless you deliberately want isolated systems. They do not share data.

**Security posture (no TLS, trust boundaries):** [security-defaults.md](security-defaults.md).

## Related

- [store-startup-failure-semantics.md](store-startup-failure-semantics.md) — listener/sender share the client store handle; `run` returns `false` + `LNR_ERR_STARTUP` on listener failure (no panic).
- [using-the-api.md](using-the-api.md) — bind vs advertise, `published_addr`, stop/restart, introspection.
- [routing-and-store-layout.md](routing-and-store-layout.md) — Redis keys and SQL tables (SQLite / PostgreSQL).
- [operations-redis-sqlite.md](operations-redis-sqlite.md) — prefix policy, `clear_*`, Redis 6.2+, SQLite WAL, PostgreSQL backup notes.
