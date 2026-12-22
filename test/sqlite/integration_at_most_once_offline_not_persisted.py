#!/usr/bin/python3
# -*- coding: utf-8 -*-

"""At-most-once offline send must not persist — SQLite."""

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
    log,
    add_peer_addrs,
    temp_shared_db,
    wait_route_learned,
)


def main() -> int:
    liner.loadLib(str(ensure_release_lib()))
    db_path, cleanup = temp_shared_db()
    try:
        sender_name, sender_topic = "sender_it_amo", "topic_sender_it_amo"
        listener_name, listener_topic = "listener_it_amo", "topic_listener_it_amo"
        sender_addr = f"127.0.0.1:{free_port()}"
        listener_addr = f"127.0.0.1:{free_port()}"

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

        assert s.run(lambda _to, _from, _data: None), "sender failed to run"
        s.refresh_address_topic(listener_topic)
        wait_route_learned(s, listener_topic, listener_addr)
        log("[listener] stop after first contact; sender keeps the route")
        assert l.stop(), "listener failed to stop after first contact"

        payload = b"at_most_once"
        log("[sender] send while listener offline with at_least_once_delivery=False")
        assert s.send_to(listener_topic, payload, False), "send_to failed"

        # Stop sender before listener comes online so nothing is in flight
        # (same as Redis/Postgres at_most_once offline tests).
        s.close()

        got = threading.Event()

        def on_recv(_to: str, _from: str, data: bytes):
            log(f"[listener] unexpected recv {data!r}")
            got.set()

        assert l.run(on_recv), "listener failed to run after restart"
        time.sleep(3.0)
        assert not got.is_set(), "unexpected delivery for at_most_once offline send"

        l.close()
        log("OK integration_at_most_once_offline_not_persisted (sqlite)")
        return 0
    finally:
        cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
