#!/usr/bin/python3
# -*- coding: utf-8 -*-

import sys
import threading
import time
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parent
PROJECT_ROOT = MODULE_PATH.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from python import liner  # noqa: E402

from _support import (  # noqa: E402
    ensure_release_lib,
    free_port,
    get_connection_key,
    log,
    add_peer_addrs,
    pending_messages_count,
    temp_shared_db,
    wait_route_learned,
    wait_until,
)


def _mk_payload(i: int) -> bytes:
    return f"msg-{i:06d}".encode("utf-8")


def test_offline_batch_100(db_path: str) -> None:
    sender_name, sender_topic = "batch_sender", "topic_batch_sender"
    listener_name, listener_topic = "batch_listener", "topic_batch_listener"

    sender_addr = f"127.0.0.1:{free_port()}"
    listener_addr = f"127.0.0.1:{free_port()}"

    got: list[bytes] = []
    got_lock = threading.Lock()

    def on_recv(_to: str, _from: str, data: bytes):
        with got_lock:
            got.append(data)

    # First contact: the listener is up first, the sender greets it (hello) on its first refresh or send and learns its route.
    l = liner.Client.new_sqlite(listener_name, listener_topic, listener_addr, db_path)
    assert l.run(lambda _to, _from, _data: None), "listener failed to run"

    s = liner.Client.new_sqlite(
        sender_name,
        sender_topic,
        sender_addr,
        db_path,
    )
    add_peer_addrs(s, [(listener_topic, listener_addr, listener_name)])
    s.clear_stored_messages()
    s.clear_addresses_of_topic()
    assert s.run(lambda _to, _from, _data: None)
    s.refresh_address_topic(listener_topic)
    wait_route_learned(s, listener_topic, listener_addr)
    assert l.stop(), "listener failed to stop after first contact"

    n = 100
    for i in range(1, n + 1):
        assert s.send_to(listener_topic, _mk_payload(i), True)

    assert l.run(on_recv), "listener failed to run after restart"

    wait_until(lambda: len(got) >= n, timeout_s=40.0, what="batch receive all")
    with got_lock:
        assert got[:n] == [_mk_payload(i) for i in range(1, n + 1)], "batch order mismatch"

    l.close()
    s.close()
    time.sleep(0.2)
    ck = get_connection_key(db_path, sender_name, sender_topic, listener_name)
    if ck is not None:
        wait_until(
            lambda: pending_messages_count(db_path, ck) == 0,
            timeout_s=40.0,
            what="batch sqlite drain",
        )
    log("OK test_offline_batch_100 (sqlite)")


def test_compressed_large_payload(db_path: str) -> None:
    sender_name, sender_topic = "comp_sender", "topic_comp_sender"
    listener_name, listener_topic = "comp_listener", "topic_comp_listener"

    sender_addr = f"127.0.0.1:{free_port()}"
    listener_addr = f"127.0.0.1:{free_port()}"

    got = {"data": None}

    def on_recv(_to: str, _from: str, data: bytes):
        got["data"] = data

    # First contact: the listener is up first, the sender greets it (hello) on its first refresh or send and learns its route.
    l = liner.Client.new_sqlite(listener_name, listener_topic, listener_addr, db_path)
    assert l.run(lambda _to, _from, _data: None), "listener failed to run"

    s = liner.Client.new_sqlite(
        sender_name,
        sender_topic,
        sender_addr,
        db_path,
    )
    add_peer_addrs(s, [(listener_topic, listener_addr, listener_name)])
    s.clear_stored_messages()
    s.clear_addresses_of_topic()
    assert s.run(lambda _to, _from, _data: None)
    s.refresh_address_topic(listener_topic)
    wait_route_learned(s, listener_topic, listener_addr)
    assert l.stop(), "listener failed to stop after first contact"

    payload = b"abcd" * (2 * 1024 * 1024 // 4)
    assert len(payload) >= 2 * 1024 * 1024

    assert s.send_to(listener_topic, payload, True)

    assert l.run(on_recv), "listener failed to run after restart"

    wait_until(lambda: got["data"] is not None, timeout_s=40.0, what="receive compressed payload")
    assert got["data"] == payload, "payload mismatch after compress/decompress"

    l.close()
    s.close()
    time.sleep(0.2)
    ck = get_connection_key(db_path, sender_name, sender_topic, listener_name)
    if ck is not None:
        wait_until(
            lambda: pending_messages_count(db_path, ck) == 0,
            timeout_s=40.0,
            what="comp sqlite drain",
        )
    log("OK test_compressed_large_payload (sqlite)")


def test_send_all_two_listeners_offline(db_path: str) -> None:
    sender_name, sender_topic = "all_sender", "topic_all_sender"

    l1_name = "all_l1"
    l2_name = "all_l2"

    sender_addr = f"127.0.0.1:{free_port()}"
    l1_addr = f"127.0.0.1:{free_port()}"
    l2_addr = f"127.0.0.1:{free_port()}"

    recv_topic = "topic_all_recv"

    # First contact: both listeners are up first, the sender greets them (hello) on its first refresh or send and learns their routes.
    l1 = liner.Client.new_sqlite(l1_name, recv_topic, l1_addr, db_path)
    assert l1.run(lambda _to, _from, _data: None), "l1 failed to run"
    l2 = liner.Client.new_sqlite(l2_name, recv_topic, l2_addr, db_path)
    assert l2.run(lambda _to, _from, _data: None), "l2 failed to run"

    s = liner.Client.new_sqlite(sender_name, sender_topic, sender_addr, db_path)
    add_peer_addrs(s, [(recv_topic, l1_addr, l1_name), (recv_topic, l2_addr, l2_name)])
    s.clear_stored_messages()
    s.clear_addresses_of_topic()
    assert s.run(lambda _to, _from, _data: None)
    s.refresh_address_topic(recv_topic)
    wait_route_learned(s, recv_topic, l1_addr)
    wait_route_learned(s, recv_topic, l2_addr)
    assert l1.stop(), "l1 failed to stop after first contact"
    assert l2.stop(), "l2 failed to stop after first contact"

    payload = b"send_all_offline"
    assert s.send_all(recv_topic, payload, True)

    got1 = {"data": None}
    got2 = {"data": None}

    assert l1.run(lambda _to, _from, data: got1.__setitem__("data", data)), "l1 failed to run after restart"
    assert l2.run(lambda _to, _from, data: got2.__setitem__("data", data)), "l2 failed to run after restart"

    wait_until(
        lambda: got1["data"] is not None and got2["data"] is not None,
        timeout_s=40.0,
        what="both listeners receive",
    )
    assert got1["data"] == payload
    assert got2["data"] == payload

    l1.close()
    l2.close()
    s.close()
    time.sleep(0.2)
    ck1 = get_connection_key(db_path, sender_name, sender_topic, l1_name)
    ck2 = get_connection_key(db_path, sender_name, sender_topic, l2_name)
    if ck1 is not None:
        wait_until(lambda: pending_messages_count(db_path, ck1) == 0, timeout_s=40.0, what="l1 sqlite drain")
    if ck2 is not None:
        wait_until(lambda: pending_messages_count(db_path, ck2) == 0, timeout_s=40.0, what="l2 sqlite drain")
    log("OK test_send_all_two_listeners_offline (sqlite)")


def test_send_all_keeps_listener_whose_reconnect_failed(db_path: str) -> None:
    """A listener that left the topic cache after a refused reconnect still gets its copy."""
    sender_name, sender_topic = "lost_sender", "topic_lost_sender"

    l1_name = "lost_l1"
    l2_name = "lost_l2"

    sender_addr = f"127.0.0.1:{free_port()}"
    l1_addr = f"127.0.0.1:{free_port()}"
    l2_addr = f"127.0.0.1:{free_port()}"

    recv_topic = "topic_lost_recv"

    got1: list[bytes] = []
    got2: list[bytes] = []

    # First contact: both listeners are up first, the sender greets them (hello) and learns their routes.
    l1 = liner.Client.new_sqlite(l1_name, recv_topic, l1_addr, db_path)
    assert l1.run(lambda _to, _from, data: got1.append(data)), "l1 failed to run"
    l2 = liner.Client.new_sqlite(l2_name, recv_topic, l2_addr, db_path)
    assert l2.run(lambda _to, _from, data: got2.append(data)), "l2 failed to run"

    s = liner.Client.new_sqlite(sender_name, sender_topic, sender_addr, db_path)
    add_peer_addrs(s, [(recv_topic, l1_addr, l1_name), (recv_topic, l2_addr, l2_name)])
    s.clear_stored_messages()
    s.clear_addresses_of_topic()
    assert s.run(lambda _to, _from, _data: None)
    s.refresh_address_topic(recv_topic)
    wait_route_learned(s, recv_topic, l1_addr)
    wait_route_learned(s, recv_topic, l2_addr)

    # l1 goes away while l2 stays: the reconnect that follows the closed connection is refused
    # and l1 leaves the topic cache. The second send_all must still queue a copy for l1.
    assert l1.stop(), "l1 failed to stop"
    first = b"send_all_after_refused_reconnect_1"
    second = b"send_all_after_refused_reconnect_2"
    assert s.send_all(recv_topic, first, True)
    time.sleep(0.4)
    assert s.send_all(recv_topic, second, True)

    # Less than the 10 s periodic round: the retries follow the growing 100/200/400 ms pause.
    assert l1.run(lambda _to, _from, data: got1.append(data)), "l1 failed to run after restart"
    wait_until(lambda: len(got1) >= 2, timeout_s=8.0, what="l1 receives both copies after restart")
    assert sorted(got1[:2]) == sorted([first, second]), f"l1 got {got1[:2]!r}"
    wait_until(lambda: len(got2) >= 2, timeout_s=8.0, what="l2 receives both copies")
    assert sorted(got2[:2]) == sorted([first, second]), f"l2 got {got2[:2]!r}"

    l1.close()
    l2.close()
    s.close()
    log("OK test_send_all_keeps_listener_whose_reconnect_failed (sqlite)")


def main() -> int:
    liner.loadLib(str(ensure_release_lib()))
    db_path, cleanup = temp_shared_db()
    try:
        test_offline_batch_100(db_path)
        test_compressed_large_payload(db_path)
        test_send_all_two_listeners_offline(db_path)
        test_send_all_keeps_listener_whose_reconnect_failed(db_path)
        log("OK offline_delivery_more (sqlite)")
        return 0
    finally:
        cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
