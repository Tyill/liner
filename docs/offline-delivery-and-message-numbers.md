# Offline delivery, reconnects, and message numbers

This describes **runtime behavior** in the sender and listener threads. Constants live in `src/settings.rs` (search there if values change).

## Scope: “at least once” vs best-effort

Persistence to the store (Redis or SQLite) for disconnected peers applies only to messages sent with **`at_least_once_delivery == true`**.

If **`at_least_once_delivery` is false**, the stack does not treat those messages as durable: on TCP failure or while the peer is down, they may be dropped and are **not** written to the store by the sender’s save path.

Delivery also requires the peer to list the message's destination topic in a hello-ack: if it does not, the sender logs an error, emits **`LNR_SENDER_SEND_ERROR`** (`TopicNotListedByPeer`), and drops the message even when **`at_least_once_delivery == true`**.

## What happens when a peer (listener) is down or TCP fails

**Sender side** (background thread in `src/sender/mod.rs`):

1. **TCP connect fails** (`TcpStream::connect` in `Connects::start`): queued messages for that logical connection are passed to `save_messages_from_sender` in the store **only** for messages that satisfy `at_least_once_delivery` **and** have a **`number_mess` strictly greater** than the last **listener-acknowledged** number read from the store (`get_last_mess_number_for_sender`). Other messages are freed in memory.

2. **TCP breaks during a write** (`write_stream`): messages that were not successfully written, but are still “ahead” of the listener’s persisted acknowledgement and marked at-least-once, are put back on the in-memory queue (or handled on stream teardown—same persistence rules on close).

3. **Stream is torn down** (`check_streams_close`): any remaining queued messages for that connection go through the same **`save_mess_to_db`** filter before being appended to the store’s per-connection queue.

4. **Sender stop** (`close_streams`): the sender thread is the only writer and its turn ends with the step in progress, so no write is in flight — a frame the socket took in part is void and its message goes back to the head of the slot. Then unacked and queued messages go through the same filter into the store. A connection that dropped with messages in flight has put them into the store right away; the listener writes its ack on its way down, often after that, so the stop reads that store against the ack once more.

So for **at-least-once** traffic, data that never received listener acknowledgement can survive **process-level disconnects** in the **backing store**, not only in RAM.

**On reconnect**, a successful `TcpStream::connect` triggers **`load_messages_for_sender`**: the sender loads the persisted queue from the store and **merges** it with anything still in memory for that connection, then continues sending.

## How often the sender retries TCP

A closed connection is reconnected on the next turn of the sender thread (its address goes back to the connect queue together with a **new address** flag), so a listener that is already back is reached without waiting for a periodic round.

An attempt that fails — the listener is still down, or it takes the hello and drops the connection — puts the address in a reconnect backoff. The pause before the next attempt starts at **`SENDER_RECONNECT_BACKOFF_MS`** (currently **100 ms**) and doubles after each further failure in a row: 100, 200, 400 ms, ... up to **`CHECK_AVAILABLE_STREAM_TIMEOUT_MS`** (currently **10 000 ms**). A connection counts as lasting only after it has lived **`CHECK_AVAILABLE_STREAM_TIMEOUT_MS`**: one that closes earlier is a failed attempt, even 150 ms after its hello-ack, so a peer that keeps dropping its connections is tried a few times in the first seconds and then once per periodic round. A connection that lasted starts the schedule over.

How long a connection lived is counted up to the moment the sender notices that it is closed, and an idle connection is checked too: the sender reads every open data connection for keep-alive pongs (see *Keep-alive: ping / pong* in [behavior-topics-delivery-and-errors.md](behavior-topics-delivery-and-errors.md)) and sees a close within about **100 ms**, without waiting for the next message. A peer or a middlebox between the nodes (NAT, proxy, load balancer) that closes idle connections no longer keeps the pause at its maximum through gaps in traffic: a ping leaves a connection silent for no longer than about a second. Its idle timeout has to be above about **1 100 ms**; below that every connection is dropped as soon as it goes idle, and the address is backed off like for a peer that drops its connections. The liner listener itself does not close idle connections.

Independently of the backoff, every **`CHECK_AVAILABLE_STREAM_TIMEOUT_MS`** the sender thread runs **`Connects::start`** once more over the whole retry list. While an address remains unreachable, it stays on that list; each attempt tries **`TcpStream::connect`** again.

**A peer that was restarted.** The close of a connection is noticed within about **100 ms**, usually while the peer is still down: the reconnect attempts start at once and fail one after another, each one making the pause longer. A message sent after the peer is back does not shorten the current pause — it goes out on the next attempt of the schedule, which can be up to **`CHECK_AVAILABLE_STREAM_TIMEOUT_MS`** (**10 s**) away. With the peer down for 15 s, the first message after its return waited about 7.3 s. A best-effort message sent before the sender has switched from the closed connection to the new one is lost with that connection, as on any connection that dies under a send; an at-least-once one is kept and goes out on the new connection.

So “try again about every 10 seconds” holds only for an address that has stayed unreachable for a long time: the first attempts come within seconds, modulo scheduling and the short wait/sleep logic in the same loop.

A listener whose connect failed leaves the client's topic cache while other listeners of the topic stay. It is still a listener: **`send_all`** keeps queueing its copy for the sender slot of that listener, and the copy goes out with the reconnect.



## How the listener avoids duplicate delivery (idempotency)

Each logical TCP stream from a sender is associated with a **`connection_key`**. Within that channel, every payload message carries a monotonically increasing **`number_mess`** assigned by the sender when the message is created.

On the **listener**, when reading from the wire (`read_conn`):

- The listener keeps a replay cursor per **slot** (one slot per `connection_key`, shared by all its TCPs): the highest number accepted from any of them. When a new TCP is bound to the slot, the cursor is raised to the stored ack (**`get_last_mess_number_for_listener`**, read from the store every time), so a restarted listener starts from the right baseline and a fast reconnect does not redeliver what was accepted but not yet flushed (the ack lags up to ~1 s).
- An incoming message is **accepted** only if **`mess.number_mess > cursor`**. Otherwise it is **discarded** (freed without invoking the receive callback). Internal subscribe/unsubscribe events bypass the filter.
- If a frame is **dropped** by the listener (e.g. wire or decompressed size exceeds `max_message_size`, or decode fails), the listener still advances the cursor and acknowledges its `number_mess` (logging and emitting `LNR_LISTENER_STORE_ERROR`) so an undeliverable at-least-once frame is not replayed forever and is not delivered again.

Therefore **retries or duplicates with the same or an older number cannot be delivered to the application twice**, including a resend on a new TCP racing the tail of the old one. New work only appears when the sender uses a **strictly larger** `number_mess`. A best-effort (non at-least-once) message left in the old TCP's tail is dropped if the new TCP already delivered a larger number.

### Sender store reset (`clear_stored_messages`)

After **`clear_stored_messages`** the sender numbers from the stored ack again (usually from 1). The listener detects this on a shared store:

- the ack write is compare-and-set: **`set_last_mess_number_from_listener(key, prev, val)`** writes only while the stored value is still `>= prev` (what this listener saved last; a missing row counts as 0), so it never resurrects a cleared ack; a failed write marks the slot;
- when a new TCP binds and the stored ack is below the saved one (or the slot is marked), the slot restarts from the stored ack: the cursor and counters are lowered, other TCPs of the slot are closed, queued messages are dropped, and batches already taken by the receive thread no longer move the ack (slot epoch).

Not detected: a clear before this listener saved any ack for the slot, and **isolated SQLite files** (the sender clears its own file, the listener's ack is in another one). Clear both sides there.

## Listener accept slots (index affinity)

On the **listener**, each accepted peer is represented by an `Arc<PeerSlot>` stored in `PeerList` and indexed by `connection_key` in `Slots::entries` (`HashMap<i32, SlotEntry>`) in `src/listener/mod.rs`:

- `PeerSlot::connection_key` — sticky peer key  
- `PeerSlot::mempool` — that peer’s mempool  
- `PeerSlot::state` (`Mutex<PeerState>`) — queued `messages` for the receive callback, `sender_topic`, `last_mess_num*`, `epoch`, `store_reset`  
- `SlotEntry::cursor` — replay cursor (stream thread)  

A new TCP is bound to a slot by the **`connection_key` in its first frame header** (the sender connects from an ephemeral port, so the address says nothing). The map **`Slots::entries`** (`connection_key → SlotEntry`) lives as long as the listener; closing a TCP only drops that connection. A reconnect reuses the same `Arc<PeerSlot>` while the old TCP drains to EOF next to the new one. Never hand a slot to a **different** key: that would mix mempools and ACK state.

New keys always **append** a new `PeerSlot` (`push`). Do not “optimize” with a cross-peer free-list.

## How sender and listener stay in sync with the store

- The **listener** periodically persists the highest **`last_mess_num`** it has accepted to the store (**`set_last_mess_number_from_listener`**), gated by **`UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS`** (currently **1000 ms**) in the receive path—so acknowledgements are flushed to the DB about once per second under normal timing, not on every single message.

- The **sender** periodically calls **`get_last_mess_number_for_sender`** (same key) to align in-memory queues with what the listener has acknowledged, and to **drop** from RAM messages that are now fully acked (see `update_last_mess_number`).

Together, **`number_mess`** plus the stored **last acknowledged number per `connection_key`** define what may be resent after a failure and what the listener must ignore as already processed.

### SQLite: one file per process

**`get_last_mess_number_for_sender`** and **`set_last_mess_number_from_listener`** must hit the **same** backing store for a logical channel if you rely on at-least-once **without** growing the sender queue: the listener persists acks, the sender reads them on its polling cadence. If each peer uses a **different `.sqlite` path**, the receiver’s listener updates **its** file only; the sender never sees those rows—use **`at_least_once_delivery == false`** for sends in that deployment, or switch to **one shared SQLite file** (or Redis) for shared counters and queues.

## Practical summary

| Topic | Behavior |
|-------|-----------|
| Listener offline / TCP down (at-least-once) | Unacknowledged messages can be **saved in Redis/SQLite**; sender **retries TCP with a growing pause: 100 ms, then doubling, up to 10 s**; on success, **loads queued messages** from the store and sends them. |
| Best-effort sends | **No** guarantee of persistence across disconnects. |
| Topic missing from peer hello-ack | Dropped without retry (logged + `LNR_SENDER_SEND_ERROR` / `TopicNotListedByPeer`), even with **`at_least_once_delivery == true`**. |
| Duplicate wire deliveries | **Suppressed** on the listener when `number_mess` is not greater than the last accepted value for that `connection_key` (across its TCPs). |
| Listener accept index | Sticky **`connection_key → ix`** from the first frame header; never recycle `ix` across keys (mempool / ACK state). |
| Sender `clear_stored_messages` | Detected on a shared store (compare-and-set ack); the slot restarts from the stored ack. Not detected before the listener has saved its first ack for the slot, or with isolated SQLite files. |
| Ack timing | Listener flushes acks to the store on a **~1 s** cadence (`UPDATE_LAST_MESS_NUMBER_TIMEOUT_MS`). |
| Isolated SQLite (different path per process) | Do **not** use **`at_least_once_delivery == true`** for cross-peer sends unless you accept unbounded RAM / wrong ack sync; use **`false`** or a **shared** catalog file. |

## Inspecting pending depth from the API

**`lnr_pending_count` / `Client::pending_count`** sums offline blobs for **this sender identity** by walking saved listeners → `connection_key` → queue length in the store.

- Returns **`0`** when nothing is pending.
- Depth can **lag** while at-least-once messages still sit only in the sender’s in-memory queues. After peer loss or **`stop`** (which flushes via sender teardown), the store view usually catches up.
- Details and error codes: [using-the-api.md](using-the-api.md), [errors-and-logging.md](errors-and-logging.md).

## Related reading

- [using-the-api.md](using-the-api.md) — `at_least_once_delivery`, `pending_count`, `stop`.
- [backends.md](backends.md) — where queues and counters live (Redis keys / SQLite tables).
- [routing-and-store-layout.md](routing-and-store-layout.md) — key/table names for operators.
