# Using liner with SQLite

This guide is for integrators who run the broker with a **SQLite file** instead of Redis: how to create clients, how a peer on **another SQLite file** is reached (**`add_peer_addr`** plus the **hello** handshake), and how to mirror the **reference unit tests** in your own code.

**Also read:** [backends.md](backends.md) (backend choice, isolated DB model), [operations-redis-sqlite.md](operations-redis-sqlite.md) (WAL, backup, `clear_*`), [errors-and-logging.md](errors-and-logging.md) (`NULL` / `None`, stderr), [bindings.md](bindings.md) (C / Python over `include/liner.h`).

---

## When SQLite fits

- **Single file**, no Redis server — embedded tests, laptops, appliances.
- **Same messaging API** as Redis: `run`, `send_to`, `subscribe`, TCP between peers.
- **Catalog** (which topic listens on which address, and the integer **topic key** used on the wire) lives in SQLite tables `topic_addr` and `topic_key` (see [routing-and-store-layout.md](routing-and-store-layout.md)).

**Caveat:** if **each process has its own `.sqlite` file**, those catalogs are **not** shared. A sender’s empty DB does not know a peer’s topic until that peer answers a **hello** (see *Peers on other database files* below; rows may also be left from a previous run on the same file). On a shared file the listener registers its own catalog row. Redis avoids that by sharing one URL.

**The listener learns every sender from hello.** Every connection opens with a hello frame carrying the sender’s name, topic and address; the listener registers it and answers with hello-ack (its own name, address and topics with keys). On isolated files, on a shared file, on Redis or Postgres alike the channel **`connection_key`** for a new sender is allocated by the listener’s store — there is no handshake with an unregistered key to reject. Details: *Hello handshake* below.

**Isolated files and `at_least_once_delivery`:** listener acks are written to **that process’s** SQLite file (`conn_mess_number`), while the sender refreshes acks from **its** file. With **different DB paths per peer**, those views do **not** merge—keep **`at_least_once_delivery` false** (`lnr_send_to` / `send_to` / `send_all` last argument, Rust `false`) so the stack does not retain unacked at-least-once traffic in RAM waiting for a store update that never arrives. For real at-least-once across processes, use **one shared SQLite path** (same as one Redis URL) or Redis: a peer that closed the idle connection is noticed within about a second or before the next write, the at-least-once message stays in the sender’s queue and goes out right after the reconnect.

**One shared SQLite file** (same path for cooperating processes): `add_peer_addr` is **not** needed — the address and the key are read from the common store, where the listener itself registers its catalog row.

The **`localhost`** argument on client constructors is the **TCP bind address only**; it does not automatically become the address peers dial when you bind `0.0.0.0` or port `0`. Before **`run`**, call **`set_advertise_addr`** / `lnr_set_advertise_addr` to publish a reachable endpoint (advertise port `0` is rewritten from the actual bind). After **`run`**, use **`published_addr()`** for the address you pass to the peer’s `add_peer_addr` and **`bound_listen_addr()`** for the local socket. Details: [using-the-api.md](using-the-api.md).

### Hello handshake

Every TCP connection — from the sender to the listener and in the reverse direction — opens with a **hello** frame of fixed size: the name, the topic and the address of the frame’s sender. The listener answers with a **hello-ack** on the same socket: its own name, its address and the list of its topics with their keys. This applies to **all** stores (SQLite, PostgreSQL, Redis).

- Limits of the hello frame: name **64** bytes, address **64** bytes, topic **128** bytes.
- The channel **`connection_key`** for a new sender is allocated by the **listener’s** store when it registers the hello — nobody writes `conn_sender` rows by hand.
- The hello-ack is of **variable length**: a fixed part (name, address, channel `connection_key`) plus one 132-byte entry (key + topic) per topic, up to **4096 topics** (about 541 KB). Beyond that the listener cuts the table **at its end** — the internal channel comes first, then the topics by key — and sets the `truncated` flag; the sender writes it to the log, and the topics beyond the cut stay unreachable until the listener has fewer subscriptions.
- **A message leaves only under a topic key of the peer’s hello-ack.** A topic the peer did not list is never sent under the sender’s own key (on isolated files that would deliver it as another topic). The sender asks the peer once more with a fresh hello, because the subscription may be newer than the connection; if the answer has no such topic, `send_to` / `send_all` return `false` with **`NoAddr`** (`not found addr for topic …: peer … does not accept it`) and the stale route is dropped. Messages already queued for such a route are dropped with the status `LNR_SENDER_SEND_ERROR` — `message #N dropped: its topic is not in the peer's hello-ack` — under the topic of the message.
- A data frame that carries a **`connection_key`** other than the one the listener issued on that connection closes the connection; the frame is not delivered.
- A hello whose topic is the **listener’s own source topic** is accepted: on a shared store several listeners may source one topic (`send_all`), and each of them is a sender too.
- The hello carries **no token and no TLS**.
- **Wire compatibility:** nodes of the previous version (no hello) and the new ones are not compatible in one network — upgrade all nodes.

### Peers on other database files: `add_peer_addr`

If **each process has its own `.sqlite` file**, the catalogs are not shared, so a peer on another file is known **only by its address**. Every side that itself starts sending to the other side before that side has answered it adds the peer’s address **before `run()`**:

| Language | Call |
|----------|------|
| C | `BOOL lnr_add_peer_addr(client, const char* addr)` |
| Rust | `Client::add_peer_addr(&str) -> bool`, `Liner::add_peer_addr(&str) -> bool` |
| Python | `Client.add_peer_addr(addr: str) -> bool` |
| C++ | `bool LinerBroker::addPeerAddr(const std::string& addr)` |

**The list is saved — configure a peer once.** `add_peer_addr` writes the address into the client's store under its `unique_name` (table `peer_addr` in SQLite and PostgreSQL, set `lnr_client:{unique_name}:peers` in Redis). Every later client with the same `unique_name`, in this or another process, knows the saved peers by address. They are greeted with hello **only on demand**: when `send_to`, `send_all` or `refresh_address_topic` finds no known address for a topic. At `run()` they are only registered — no hello goes out while every topic has a known address — and no new `add_peer_addr` is needed. `addr` is `host:port` with a port of `1..=65535` (an IPv6 host in brackets; a host name is resolved when the sender connects, not when it is added) — anything else is **`InvalidArg`**. A store failure is **`Store`**; `clear_stored_messages` does not touch the list.

| Language | Remove one address (before `run()` only) | Read the list (allowed while running) |
|---|---|---|
| C | `BOOL lnr_del_peer_addr(client, const char* addr)` | `BOOL lnr_list_peer_addrs(client, lnr_addr_cb cb, lnr_uData)` — `cb` per address, may be NULL |
| Rust | `Client::del_peer_addr(&str) -> bool`, `Liner::del_peer_addr(&str) -> bool` | `Client::list_peer_addrs() -> Option<Vec<String>>`, `Liner::list_peer_addrs() -> Option<Vec<String>>` |
| Python | `Client.del_peer_addr(addr: str) -> bool` | `Client.list_peer_addrs() -> [addr, ...]` (`None` on a store failure) |
| C++ | `bool LinerBroker::delPeerAddr(const std::string& addr)` | `bool LinerBroker::listPeerAddrs(std::vector<std::pair<std::string, std::string>>* out)` |

`del_peer_addr` returns whether the address was saved; removing an unknown address is not an error.

- Only **before `run()`**: after it the call is refused with **`AlreadyRunning`**.
- The address is **1..=64 bytes**, otherwise **`InvalidArg`**.
- Adding the same address again is ignored. Several addresses may be added.

**Hello on demand.** On `send_to`, `send_all` and `refresh_address_topic`, if the topic has no known address yet, the client sends hello to every added peer that has not answered so far. The answer writes the peer’s topics and key into the client’s own DB, the route and the connection open, and the **same call** continues. If the peer is down, the error goes to the log **once per address** and the call returns the same error as for an unknown topic (**`NoAddr`**, `not found addr for topic …`); the next call sends hello again. A peer that takes the connection but does not answer costs its hello timeouts **once per 5 seconds**: the calls that follow do not wait for it again. A topic the peer subscribed **after** its first answer is not known to the sender on isolated files until the sender is restarted (it asks the peer only about topics of its own routes). The start order of the processes does not matter and the sender needs no restart (test `isolated_sqlite_peer_up_after_sender_run`: the sender starts while the peer is down, the peer comes up, the first `send_to` goes through).

**How many peers.** As many peers as there are addresses added. Tests cover **a pair of clients** only; a many-peer scenario on isolated files has not been verified by runs. For a verified many-to-many layout use **one shared `.sqlite` path** (same idea as one Redis URL) or Redis.

---

## Creating a client

### Rust

Use **`liner_broker::Client`** or **`liner_broker::Liner`**; both take **`at_least_once_delivery`** on **`send_to`** / **`send_all`**. The crate README still shows **`Liner::new`** for Redis.

**`Liner::new_sqlite`** takes the same four arguments as the C API.

```rust
use liner_broker::Liner;

let mut c = Liner::new_sqlite(
    "my_unique_name",
    "my_source_topic",
    "127.0.0.1:0",
    "/path/to/db.sqlite",
);
c.add_peer_addr("127.0.0.1:54321"); // peer on another DB file: before run
c.clear_stored_messages();
c.clear_addresses_of_topic();
assert!(c.run(Box::new(|_to, _from, _data| { /* … */ })));
```

After a successful **`run`**, on **`Liner`** you can call:

- **`bound_listen_addr()`** → `Option<String>` — real bind address if you used port **`0`** (to pass to the peer’s `add_peer_addr`).
- **`unique_name()`** → `String` — the name this client sends in its hello frame.

The same accessors exist on **`Client`** (`bound_listen_addr` / `unique_name` return `Option<String>` / `&str`).

### C (`include/liner.h`)

```c
lnr_hClient c = lnr_new_client_sqlite(
    "my_unique_name",
    "my_source_topic",
    "127.0.0.1:0",
    "/path/to/db.sqlite"
);
if (!c) { /* invalid args or open failure */ }

/* peer on another DB file: address only, before run */
BOOL added = lnr_add_peer_addr(c, "127.0.0.1:54321");

BOOL ok = lnr_run(c, my_receive_cb, my_udata);
```

---

## Reference walkthrough (same steps as the unit tests)

The repository includes end-to-end tests that use **two different SQLite files** and **`send_to`**: each side knows the other **only by its address** (`add_peer_addr` before `run`), while names, topics and keys come from the hello-ack. Use them as the canonical recipe.

- **Location:** [`src/client/tests.rs`](../src/client/tests.rs), tests **`isolated_sqlite_two_clients_via_peer_addr`** and **`isolated_sqlite_peer_up_after_sender_run`**.
- **Run:** `cargo test isolated_sqlite_` (selects both tests).

**Steps (mirror of `isolated_sqlite_two_clients_via_peer_addr`):**

1. **Choose both listen addresses**  
   - Both addresses must be known before either client starts. The test binds a temporary socket to pick a free port (`addr_a`, `addr_b`); an application takes them from its configuration.

2. **Receiver (client A)**  
   - Pick a dedicated DB path, e.g. `…/a.sqlite`.  
   - `Client::new_sqlite("unique_a_iso", "topic_iso_a", addr_a, path_a)`, then `client_a.add_peer_addr(addr_b)`. B’s name, topic and key are not passed: A learns them from B’s hello.  
   - `run` with a receive callback that recognizes the payload you will send (the test checks for `b"ping"`).

3. **Sender (client B)**  
   - Different DB path `…/b.sqlite`, different **`unique_name`**, different source topic (`"topic_iso_b"`).  
   - `Client::new_sqlite("unique_b_iso", "topic_iso_b", addr_b, path_b)`, then `client_b.add_peer_addr(addr_a)`.  
   - `run` (the test uses a no-op receive callback for B).

4. **Send**  
   - B calls `send_to("topic_iso_a", payload, false)`. B’s DB has no address for that topic yet, so this very call sends hello to A and continues once the hello-ack arrives; keep a retry loop until it returns `true` (TCP may need a few tries). Use **`false`** here because A and B use **different** SQLite files; **`true`** would wait on acks in B’s DB that only A’s listener updates (see *Isolated files and `at_least_once_delivery`* above).

5. **Assert delivery**  
   - A’s callback should observe the payload within your timeout.

The tests use `std::env::temp_dir()` for paths and remove the directory at the end; your app would use real paths or configuration.

**Peer up after the sender (`isolated_sqlite_peer_up_after_sender_run`):** the sender is created and started while its peer is down, with only `sender.add_peer_addr(&addr_l)` before `run`; a `send_to` at that moment fails. The listener is then created and started on `addr_l`, and the next `send_to` goes through — the sender needs no restart, the call itself sends hello again.

---

## Shared SQLite file vs isolated files

| Model | How the catalog is shared |
|--------|------------------------|
| **One `.sqlite` file** opened by cooperating processes (same host, locking discipline) | `regist_topic` / `run` update the same `topic_addr` / `topic_key`; the listener registers its own row, peers read address and key from the common store. `add_peer_addr` is not needed. |
| **One file per process** (isolated DBs) | Each side that sends first adds the peer’s address with **`add_peer_addr`** before `run()` (see *Peers on other database files* above); names, topics and keys come from **hello-ack**, the listener allocates the channel **`connection_key`** at hello. As many peers as addresses added; tests cover a pair only. Use **`at_least_once_delivery == false`**. For a verified many-to-many layout use a **shared** SQLite path or Redis. |

Do not mix **Redis** and **SQLite** for one logical mesh unless you intend two isolated systems ([backends.md](backends.md)).

---

## Related

- [using-the-api.md](using-the-api.md) — `run` order, threading, `send_to` pitfalls.  
- [c-api-compatibility-and-build.md](c-api-compatibility-and-build.md) — building `libliner_broker` and linking C/C++.
