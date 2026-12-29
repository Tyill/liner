#!/usr/bin/python3
# -*- coding: utf-8 -*-

"""A data connection outlives a pause in traffic behind a middlebox — SQLite.

The sender reaches the listener through a TCP proxy that closes a connection silent for 5 s, as a
NAT or a load balancer does. The sender pings an idle connection once a second and the listener
answers, so the connection is never silent that long: the message sent after a pause longer than
the proxy's timeout is delivered without a reconnect. A connection that carries nothing is closed
by the proxy: that is the check on the proxy itself.
"""

import select
import socket
import sys
import threading
import time
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parent
PROJECT_ROOT = MODULE_PATH.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from python import liner  # noqa: E402

from _support import (  # noqa: E402
    add_peer_addrs,
    ensure_release_lib,
    free_port,
    log,
    temp_shared_db,
    wait_route_learned,
    wait_until,
)

PING_BODY = b"LNRP"  # a ping frame is [u32 length = 4]["LNRP"] (src/hello.rs)
PROXY_IDLE_S = 5.0
PAUSE_S = 6.5


class IdleTimeoutProxy:
    """TCP proxy to one target that closes a connection silent for ``idle_s``."""

    def __init__(self, target: tuple[str, int], idle_s: float):
        self._target = target
        self._idle_s = idle_s
        self._lock = threading.Lock()
        self.connections = 0  # client connections accepted
        self.idle_closes = 0  # connections the proxy closed on its idle timeout
        self.ping_times = []  # monotonic time of each ping frame, sender to listener
        self.started = time.monotonic()
        self.events = []  # one line per connection opened and closed, seconds since the proxy started
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self.host, self.port = self._sock.getsockname()[:2]
        self.addr = f"{self.host}:{self.port}"
        self._accept = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept.start()

    def _accept_loop(self) -> None:
        while True:
            try:
                client, _ = self._sock.accept()
            except OSError:
                return
            number = self.connections + 1
            with self._lock:
                self.connections += 1
                self._note(f"#{number} open {client.getpeername()[1]}")
            threading.Thread(target=self._serve, args=(client, number), daemon=True).start()

    def _note(self, line: str) -> None:
        self.events.append(f"{line} at {time.monotonic() - self.started:.2f} s")

    def _serve(self, client: socket.socket, number: int) -> None:
        try:
            upstream = socket.create_connection(self._target, timeout=5.0)
        except OSError:
            # The listener is gone: a client went down while this connection was still coming in.
            with self._lock:
                self._note(f"#{number} closed, the listener refused it, 0 bytes sender to listener")
            client.close()
            return
        frames = bytearray()  # sender to listener, not cut into frames yet
        sent = 0  # bytes, sender to listener
        last_activity = time.monotonic()
        outcome = "the listener closed"
        try:
            while True:
                readable, _, _ = select.select([client, upstream], [], [], 0.25)
                for sock in readable:
                    data = sock.recv(65536)
                    if not data:
                        if sock is client:
                            outcome = "the sender closed"
                        return
                    (upstream if sock is client else client).sendall(data)
                    last_activity = time.monotonic()
                    if sock is client:
                        sent += len(data)
                        frames.extend(data)
                        self._count_pings(frames)
                if time.monotonic() - last_activity > self._idle_s:
                    outcome = "idle timeout"
                    with self._lock:
                        self.idle_closes += 1
                    return
        except OSError:
            outcome = "socket error"
            return
        finally:
            with self._lock:
                self._note(f"#{number} closed, {outcome}, {sent} bytes sender to listener")
            for sock in (client, upstream):
                try:
                    sock.close()
                except OSError:
                    pass

    def _count_pings(self, frames: bytearray) -> None:
        while len(frames) >= 4:
            length = int.from_bytes(frames[:4], "big")
            if len(frames) < 4 + length:
                return
            if length == len(PING_BODY) and frames[4:4 + length] == PING_BODY:
                with self._lock:
                    self.ping_times.append(time.monotonic())
            del frames[:4 + length]

    def close(self) -> None:
        self._sock.close()
        self._accept.join(timeout=2.0)


def main() -> int:
    liner.loadLib(str(ensure_release_lib()))
    db_path, cleanup = temp_shared_db()
    proxy = None
    l = None
    s = None
    try:
        sender_name, sender_topic = "sender_idle", "topic_sender_idle"
        listener_name, listener_topic = "listener_idle", "topic_listener_idle"
        sender_addr = f"127.0.0.1:{free_port()}"
        listener_addr = f"127.0.0.1:{free_port()}"

        received = []  # (payload, monotonic time)

        def on_recv(_to: str, _from: str, data: bytes) -> None:
            received.append((bytes(data), time.monotonic()))

        l = liner.Client.new_sqlite(listener_name, listener_topic, listener_addr, db_path)
        assert l.run(on_recv), "listener failed to run"

        host, port = listener_addr.split(":")
        proxy = IdleTimeoutProxy((host, int(port)), PROXY_IDLE_S)

        # The listener is known to the sender by the proxy's address only.
        s = liner.Client.new_sqlite(sender_name, sender_topic, sender_addr, db_path)
        add_peer_addrs(s, [(listener_topic, proxy.addr, listener_name)])
        s.clear_stored_messages()
        s.clear_addresses_of_topic()
        assert s.run(lambda _to, _from, _data: None), "sender failed to run"
        s.refresh_address_topic(listener_topic)
        wait_route_learned(s, listener_topic, proxy.addr)
        wait_until(lambda: proxy.connections >= 1, timeout_s=5.0, what="data connection through the proxy")
        log(f"[proxy] data connection {sender_addr} -> {proxy.addr} -> {listener_addr}")

        # A connection that carries nothing does not survive the proxy.
        probe = socket.create_connection((proxy.host, proxy.port), timeout=3.0)
        probe_closed_at = []

        def read_probe() -> None:
            try:
                probe.recv(1)
            except OSError:
                pass
            probe_closed_at.append(time.monotonic())

        threading.Thread(target=read_probe, daemon=True).start()
        wait_until(lambda: proxy.connections >= 2, timeout_s=5.0, what="silent connection through the proxy")

        def roundtrip(payload: bytes, what: str) -> float:
            before = len(received)
            sent_at = time.monotonic()
            assert s.send_to(listener_topic, payload, True), f"send_to failed ({what})"
            wait_until(lambda: len(received) > before, timeout_s=10.0, what=f"listener receive ({what})")
            data, at = received[-1]
            assert data == payload, f"{what}: unexpected payload {data!r}"
            latency = at - sent_at
            log(f"[probe] {what}: delivered in {latency:.3f} s")
            return latency

        roundtrip(b"before-pause", "before the pause")
        time.sleep(PAUSE_S)
        after_pause = roundtrip(b"after-pause", "after the pause")

        wait_until(lambda: bool(probe_closed_at), timeout_s=5.0, what="the proxy closing the silent connection")
        gaps = [b - a for a, b in zip(proxy.ping_times, proxy.ping_times[1:])]
        log(
            f"[proxy] connections {proxy.connections}, idle closes {proxy.idle_closes}, "
            f"pings {len(proxy.ping_times)}, gaps between pings {[f'{g:.2f}' for g in gaps]} s"
        )
        for event in proxy.events:
            log(f"[proxy] {event}")

        assert proxy.idle_closes == 1, (
            f"closed by the idle timeout: {proxy.idle_closes}, the silent probe makes 1; "
            "the data connection was silent for too long"
        )
        # Three: the greeting (hello for the route, closed at once), the data connection, the silent probe.
        assert proxy.connections == 3, f"reconnects through the proxy: {proxy.connections - 3}"
        assert after_pause < 1.0, f"delivery after the pause took {after_pause:.3f} s"
        assert len(gaps) >= 3, f"pings seen on an idle connection: {len(proxy.ping_times)}"
        assert max(gaps) < 2.0, f"longest silence between pings: {max(gaps):.3f} s"

        # No more connections are taken once the clients go down.
        proxy.close()
        s.close()
        l.close()
        l = s = None
        log("OK integration_idle_connection_kept_alive (sqlite)")
        return 0
    finally:
        for client in (l, s):
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
        if proxy is not None:
            proxy.close()
        cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
