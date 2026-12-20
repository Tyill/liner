#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Regression tests for python/liner.py:
1.4: concurrent set_status_callback(cb) / set_status_callback(None) without ctypes races.
2.5: dropping a running Client without calling close() (__del__ / atexit) does not SIGSEGV.
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from pathlib import Path

from _support import (
    PROJECT_ROOT,
    ensure_release_lib,
    free_port,
    log,
    peer_catalog_json,
    temp_shared_db,
    wait_until,
)

sys.path.insert(0, str(PROJECT_ROOT / "python"))
import liner  # noqa: E402


def _resolve_lib_path() -> Path:
    env_lib = os.environ.get("LINER_LIB_PATH")
    if env_lib:
        p = Path(env_lib)
        if not p.exists():
            raise RuntimeError(f"LINER_LIB_PATH does not exist: {p}")
        return p
    return ensure_release_lib()


def test_concurrent_set_status_callback(lib_path: Path) -> None:
    db_path, cleanup = temp_shared_db("liner_py_status_race_")
    try:
        liner.loadLib(str(lib_path))
        p_lis = free_port()
        p_snd = free_port()
        cat = peer_catalog_json([("topic_lis", f"127.0.0.1:{p_lis}", "lis")])
        received: list[bytes] = []

        def on_recv(_to: str, _from: str, data: bytes) -> None:
            received.append(data)

        def on_status(_kind: int, _topic: str, _peer: str, _message: str) -> None:
            pass

        old_switch = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)
        try:
            with (
                liner.Client.new_sqlite("lis", "topic_lis", f"127.0.0.1:{p_lis}", db_path, "") as lis,
                liner.Client.new_sqlite("snd", "topic_snd", f"127.0.0.1:{p_snd}", db_path, cat) as snd,
            ):
                assert lis.run(on_recv), "lis.run failed"
                assert snd.run(lambda _t, _f, _d: None), "snd.run failed"

                errors: list[BaseException] = []
                stop_flag = threading.Event()
                deadline = time.monotonic() + 2.0

                def setter_loop() -> None:
                    try:
                        n = 0
                        while n < 100_000 and time.monotonic() < deadline:
                            snd.set_status_callback(on_status)
                            n += 1
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                def clearer_loop() -> None:
                    try:
                        n = 0
                        while n < 100_000 and time.monotonic() < deadline:
                            snd.set_status_callback(None)
                            n += 1
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                def sender_loop() -> None:
                    try:
                        i = 0
                        while not stop_flag.is_set() and i < 200:
                            snd.send_to("topic_lis", bytearray(f"m{i}".encode("ascii")), False)
                            i += 1
                            time.sleep(0.005)
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                t1 = threading.Thread(target=setter_loop)
                t2 = threading.Thread(target=clearer_loop)
                t3 = threading.Thread(target=sender_loop)
                t1.start()
                t2.start()
                t3.start()
                t1.join(timeout=15)
                t2.join(timeout=15)
                stop_flag.set()
                t3.join(timeout=15)
                assert not t1.is_alive() and not t2.is_alive() and not t3.is_alive(), "worker thread hung"
                assert not errors, f"concurrent set_status_callback errors: {errors!r}"

                snd.set_status_callback(None)
                assert snd.send_to("topic_lis", bytearray(b"final"), True), "final send_to failed"
                wait_until(lambda: b"final" in received, 10.0, what="final message delivery")
        finally:
            sys.setswitchinterval(old_switch)
    finally:
        cleanup()


def test_drop_without_close_in_subprocess(lib_path: Path) -> None:
    db_path, cleanup = temp_shared_db("liner_py_del_gc_")
    try:
        p_lis = free_port()
        p_snd = free_port()
        child_code = f"""
import gc, sys, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
db_path = {db_path!r}
cat = {peer_catalog_json([("topic_lis", f"127.0.0.1:{p_lis}", "lis")])!r}

got = []
def on_recv(_to, _from, data):
    got.append(bytes(data))

lis = liner.Client.new_sqlite("lis", "topic_lis", "127.0.0.1:{p_lis}", db_path, "")
snd = liner.Client.new_sqlite("snd", "topic_snd", "127.0.0.1:{p_snd}", db_path, cat)
assert lis.run(on_recv)
assert snd.run(lambda _t, _f, _d: None)
assert snd.send_to("topic_lis", bytearray(b"before-del"), True)

deadline = time.time() + 10.0
while b"before-del" not in got and time.time() < deadline:
    time.sleep(0.05)
assert b"before-del" in got, "initial message not delivered"

# Intentionally drop running listener without calling close()
del lis
gc.collect()

# Continue sending after listener object was GC'd
snd.send_to("topic_lis", bytearray(b"after-del"), False)
time.sleep(0.2)
# Intentionally exit without calling snd.close() to also exercise atexit cleanup
"""
        proc = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 0, (
            f"subprocess failed rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    finally:
        cleanup()


def main() -> int:
    lib_path = _resolve_lib_path()
    log(f"using library: {lib_path}")
    test_concurrent_set_status_callback(lib_path)
    log("OK: concurrent set_status_callback")
    test_drop_without_close_in_subprocess(lib_path)
    log("OK: drop without close (__del__ + atexit)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
