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


def test_reentrant_close_and_gc_in_callbacks_in_subprocess(lib_path: Path) -> None:
    db_path, cleanup = temp_shared_db("liner_py_reentrant_cb_")
    try:
        child_code = f"""
import gc, sys, threading, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})

# 1) GC of Client inside receive_cback + subsequent send + deferred drain
done1 = threading.Event()
holder1 = []
lis1 = liner.Client.new_sqlite("py_gc_rx_lis", "t_gc_rx", "127.0.0.1:0", {db_path!r}, "")
snd1 = liner.Client.new_sqlite("py_gc_rx_snd", "t_gc_rx_s", "127.0.0.1:0", {db_path!r}, "")
holder1.append(lis1)

def on_recv1(_to, _from, data):
    if holder1:
        holder1.clear()
        gc.collect()
    done1.set()

assert lis1.run(on_recv1)
assert snd1.run(lambda _t, _f, _d: None)
del lis1
assert snd1.send_to("t_gc_rx", bytearray(b"m1"), False)
assert done1.wait(timeout=3.0), "on_recv1 not called"
snd1.send_to("t_gc_rx", bytearray(b"m2"), False)
time.sleep(0.15)
assert len(liner._deferred_handles) >= 1, "expected deferred handle after GC inside callback"
snd1.close()
assert len(liner._deferred_handles) == 0, "deferred handles should drain on next close()"

# 2) Explicit client.close() inside receive_cback (must stop client even before deferred drain)
done2 = threading.Event()
calls2 = [0]
lis2 = liner.Client.new_sqlite("py_close_rx_lis", "t_close_rx", "127.0.0.1:0", {db_path!r}, "")
snd2 = liner.Client.new_sqlite("py_close_rx_snd", "t_close_rx_s", "127.0.0.1:0", {db_path!r}, "")

def on_recv2(_to, _from, data):
    calls2[0] += 1
    lis2.close()
    done2.set()

assert lis2.run(on_recv2)
assert snd2.run(lambda _t, _f, _d: None)
assert snd2.send_to("t_close_rx", bytearray(b"m1"), False)
assert done2.wait(timeout=3.0), "on_recv2 not called"
time.sleep(0.1)
assert len(liner._deferred_handles) >= 1, "expected deferred handle after close() inside callback"
# Client must already be stopped before deferred handle is drained; a follow-up send must not invoke on_recv2.
snd2.send_to("t_close_rx", bytearray(b"m2"), False)
time.sleep(0.2)
assert calls2[0] == 1, f"expected lis2 stopped on reentrant close(), got {{calls2[0]}} callbacks"
snd2.close()
assert len(liner._deferred_handles) == 0

# 3) GC of Client inside status_cback
done3 = threading.Event()
holder3 = []
lis3 = liner.Client.new_sqlite("py_gc_st_lis", "t_gc_st", "127.0.0.1:0", {db_path!r}, "")
snd3 = liner.Client.new_sqlite("py_gc_st_snd", "t_gc_st_s", "127.0.0.1:0", {db_path!r}, "")
holder3.append(snd3)

def on_status3(_kind, _topic, _peer, _msg):
    if holder3:
        holder3.clear()
        gc.collect()
    done3.set()

assert snd3.set_status_callback(on_status3)
assert lis3.run(lambda _t, _f, _d: None)
assert snd3.run(lambda _t, _f, _d: None)
assert snd3.send_to("t_gc_st", bytearray(b"m1"), False)
del snd3
lis3.stop()
assert done3.wait(timeout=3.0), "on_status3 not called"
time.sleep(0.15)
lis3.close()
assert len(liner._deferred_handles) == 0

# 4) Reentrant close() inside status_cback + cross-thread _drain_deferred_handles() while callback is still active
entered4 = threading.Event()
release4 = threading.Event()
exited4 = threading.Event()
lis4 = liner.Client.new_sqlite("py_cross_st_lis", "t_cross_st", "127.0.0.1:0", {db_path!r}, "")
snd4 = liner.Client.new_sqlite("py_cross_st_snd", "t_cross_st_s", "127.0.0.1:0", {db_path!r}, "")

def on_status4(_kind, _topic, _peer, _msg):
    if not entered4.is_set():
        snd4.close()
        entered4.set()
        release4.wait(timeout=5.0)
        exited4.set()

assert snd4.set_status_callback(on_status4)
assert lis4.run(lambda _t, _f, _d: None)
assert snd4.run(lambda _t, _f, _d: None)
assert snd4.send_to("t_cross_st", bytearray(b"m1"), False)
lis4.stop()
assert entered4.wait(timeout=3.0), "on_status4 not entered"
assert len(liner._deferred_handles) >= 1, "reentrant close() must defer handle while callback active"

drainer_err = []
def do_drain4():
    try:
        liner._drain_deferred_handles()
    except BaseException as exc:
        drainer_err.append(exc)

t_drain = threading.Thread(target=do_drain4)
t_drain.start()
t_drain.join(timeout=3.0)
assert not t_drain.is_alive(), "_drain_deferred_handles() hung"
assert not drainer_err, f"_drain_deferred_handles() failed: {{drainer_err!r}}"
assert len(liner._deferred_handles) >= 1, "_drain_deferred_handles() freed handle while callback still active"

release4.set()
assert exited4.wait(timeout=3.0), "on_status4 did not exit"
deadline4 = time.time() + 3.0
while liner._active_cb_depths and time.time() < deadline4:
    time.sleep(0.01)
assert not liner._active_cb_depths, "active callback depth not cleared after callback exit"
lis4.close()
assert len(liner._deferred_handles) == 0, "deferred handle should drain after callback exits"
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
    test_reentrant_close_and_gc_in_callbacks_in_subprocess(lib_path)
    log("OK: reentrant close and GC inside callbacks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
