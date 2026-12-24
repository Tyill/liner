#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Regression tests for python/liner.py:
1.4: concurrent set_status_callback(cb) / set_status_callback(None) without ctypes races.
2.5: dropping a running Client without calling close() (__del__ / atexit) does not SIGSEGV.
3. A delete the library refuses keeps the handle and its callbacks until it is accepted.
4. set_status_callback retried while the library answers ERR_BUSY, and refused inside a callback.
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
        received: list[bytes] = []

        def on_recv(_to: str, _from: str, data: bytes) -> None:
            received.append(data)

        def on_status(_kind: int, _topic: str, _peer: str, _message: str) -> None:
            pass

        old_switch = sys.getswitchinterval()
        sys.setswitchinterval(1e-6)
        try:
            with (
                liner.Client.new_sqlite("lis", "topic_lis", f"127.0.0.1:{p_lis}", db_path) as lis,
                liner.Client.new_sqlite("snd", "topic_snd", f"127.0.0.1:{p_snd}", db_path) as snd,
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

got = []
def on_recv(_to, _from, data):
    got.append(bytes(data))

lis = liner.Client.new_sqlite("lis", "topic_lis", "127.0.0.1:{p_lis}", db_path)
snd = liner.Client.new_sqlite("snd", "topic_snd", "127.0.0.1:{p_snd}", db_path)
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
lis1 = liner.Client.new_sqlite("py_gc_rx_lis", "t_gc_rx", "127.0.0.1:0", {db_path!r})
snd1 = liner.Client.new_sqlite("py_gc_rx_snd", "t_gc_rx_s", "127.0.0.1:0", {db_path!r})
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

# 2) Explicit client.close() inside receive_cback: the delete and the stop are refused there, so
#    the handle is deferred and the client keeps running; the closed object must not deliver
#    anymore even before the handle is released
done2 = threading.Event()
calls2 = [0]
lis2 = liner.Client.new_sqlite("py_close_rx_lis", "t_close_rx", "127.0.0.1:0", {db_path!r})
snd2 = liner.Client.new_sqlite("py_close_rx_snd", "t_close_rx_s", "127.0.0.1:0", {db_path!r})

def on_recv2(_to, _from, data):
    calls2[0] += 1
    lis2.close()
    done2.set()

assert lis2.run(on_recv2)
h2 = lis2.hClient_  # the handle stays alive in the deferred list until the next close()
assert snd2.run(lambda _t, _f, _d: None)
assert snd2.send_to("t_close_rx", bytearray(b"m1"), False)
assert done2.wait(timeout=3.0), "on_recv2 not called"
assert len(liner._deferred_handles) >= 1, "expected deferred handle after close() inside callback"
# The stop is refused inside the callback as well: the client keeps running, but on detached
# callbacks, so a follow-up send must not invoke the closed object's callback.
assert liner.lib_.lnr_is_running(h2), "the client keeps running until the deferred delete"
snd2.send_to("t_close_rx", bytearray(b"m2"), False)
time.sleep(0.2)
assert calls2[0] == 1, f"expected no delivery to a closed object, got {{calls2[0]}} callbacks"
snd2.close()
assert len(liner._deferred_handles) == 0

# 3) GC of Client inside status_cback
done3 = threading.Event()
holder3 = []
lis3 = liner.Client.new_sqlite("py_gc_st_lis", "t_gc_st", "127.0.0.1:0", {db_path!r})
snd3 = liner.Client.new_sqlite("py_gc_st_snd", "t_gc_st_s", "127.0.0.1:0", {db_path!r})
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
lis4 = liner.Client.new_sqlite("py_cross_st_lis", "t_cross_st", "127.0.0.1:0", {db_path!r})
snd4 = liner.Client.new_sqlite("py_cross_st_snd", "t_cross_st_s", "127.0.0.1:0", {db_path!r})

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


def test_refused_delete_and_busy_retry_in_subprocess(lib_path: Path) -> None:
    """Refusals of the library that the wrapper has to honour: a refused delete, a busy ``lnr_set_status_cb``."""
    db_path, cleanup = temp_shared_db("liner_py_refused_")
    try:
        child_code = f"""
import ctypes, sys, threading, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
db = {db_path!r}
lib = liner.lib_
logs = []
liner.set_log_callback(logs.append)
ADDR_CB = ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p)


def new_pair(tag, on_recv):
    lis = liner.Client.new_sqlite(tag + "_lis", "t_" + tag, "127.0.0.1:0", db)
    snd = liner.Client.new_sqlite(tag + "_snd", "t_" + tag + "_s", "127.0.0.1:0", db)
    assert lis.run(on_recv), "lis.run"
    assert snd.run(lambda _t, _f, _d: None), "snd.run"
    assert snd.send_to("t_" + tag, bytearray(b"route"), True), "route message"
    return lis, snd


def hold_call(h, topic):
    # Keeps one FFI call on handle `h` in flight on another thread until the returned event is set.
    entered = threading.Event()
    released = threading.Event()

    def hold_cb(_addr, _name, _udata):
        entered.set()
        released.wait(timeout=30.0)

    def holder():
        lib.lnr_list_addresses(ctypes.c_void_p(h), topic, ADDR_CB(hold_cb), None)

    t = threading.Thread(target=holder)
    t.start()
    assert entered.wait(timeout=5.0), "enumeration callback did not start"
    return released, t


def is_running(h):
    return bool(lib.lnr_is_running(ctypes.c_void_p(h)))


# 1) close() while another call on the handle is in flight: the delete and the stop would race
#    that call, so the library answers ERR_BUSY and close() retries for up to 2 seconds
#    (0.3 s here). A closed object delivers nothing.
wait_sec = liner._STATUS_CB_WAIT_SEC
liner._STATUS_CB_WAIT_SEC = 0.3
# 1a) The call returns within the wait: the retried delete succeeds.
lis1a, snd1a = new_pair("refused1a", lambda _t, _f, _d: None)
h1a = lis1a.hClient_.value
released1a, t1a = hold_call(h1a, b"t_refused1a")
threading.Timer(0.1, released1a.set).start()
lis1a.close()
assert lis1a.hClient_ is None
assert len(liner._deferred_handles) == 0, "close() must retry the refused delete until the call returns"
t1a.join(timeout=5.0)
snd1a.close()
# 1b) The call outlasts the wait: the handle is deferred and the client keeps running until a
#     later drain.
calls = []
done1 = threading.Event()
lis1, snd1 = new_pair("refused1", lambda _t, _f, d: (calls.append(d), done1.set()))
assert done1.wait(timeout=3.0), "first message not delivered"
h1 = lis1.hClient_.value
released1, t1 = hold_call(h1, b"t_refused1")
lis1.close()
liner._STATUS_CB_WAIT_SEC = wait_sec
assert lis1.hClient_ is None
assert is_running(h1), "the stop is still refused while another call is in flight"
assert len(liner._deferred_handles) == 1, "refused handle must be deferred"
snd1.send_to("t_refused1", bytearray(b"after-close"), False)
time.sleep(0.3)
assert len(calls) == 1, "client must not receive after close() returned"
liner._drain_deferred_handles()
assert len(liner._deferred_handles) == 1, "drain must keep a handle whose delete is refused again"
released1.set()
t1.join(timeout=5.0)
liner._drain_deferred_handles()
assert len(liner._deferred_handles) == 0, "handle must be released once the call has returned"
snd1.close()
# 1c) The call outlasts the wait of the delete and ends inside the wait of the stop: the stop
#     has a wait of its own, so the client is stopped although the delete was refused.
liner._STATUS_CB_WAIT_SEC = 1.0
lis1c, snd1c = new_pair("refused1c", lambda _t, _f, _d: None)
h1c = lis1c.hClient_.value
released1c, t1c = hold_call(h1c, b"t_refused1c")
closed1c = threading.Event()
threading.Thread(target=lambda: (lis1c.close(), closed1c.set())).start()
time.sleep(0.1)
threading.Timer(1.4, released1c.set).start()
assert closed1c.wait(timeout=5.0)
liner._STATUS_CB_WAIT_SEC = wait_sec
assert not is_running(h1c), "the stop must be retried for a wait of its own after the refused delete"
assert len(liner._deferred_handles) == 1, "refused handle must be deferred"
t1c.join(timeout=5.0)
liner._drain_deferred_handles()
assert len(liner._deferred_handles) == 0, "handle must be released once the call has returned"
snd1c.close()

# 2) set_status_callback while another call on the handle is in flight: retried until it returns.
lis2, snd2 = new_pair("busy", lambda _t, _f, _d: None)
h2 = snd2.hClient_.value
on_old = lambda _k, _t, _p, _m: None
on_new = lambda _k, _t, _p, _m: None
assert snd2.set_status_callback(on_old)
attempts = []
real_set_status_cb = lib.lnr_set_status_cb
lib.lnr_set_status_cb = lambda *a: (attempts.append(1), real_set_status_cb(*a))[1]
released2, t2 = hold_call(h2, b"t_busy")
threading.Timer(0.5, released2.set).start()
t0 = time.monotonic()
assert snd2.set_status_callback(on_new), "set_status_callback must succeed once the call returns"
elapsed = time.monotonic() - t0
t2.join(timeout=5.0)
assert 0.3 <= elapsed < 2.0, elapsed
assert len(attempts) >= 2, "the busy branch was not exercised"
busy_lines = [l for l in logs if "in flight" in l]
assert not busy_lines, "a refused attempt must not be logged: %r" % busy_lines[:3]

# 3) The call outlasts the retry window: False, ERR_BUSY, the current callback is kept.
old_wait = liner._STATUS_CB_WAIT_SEC
liner._STATUS_CB_WAIT_SEC = 1.0
released3, t3 = hold_call(h2, b"t_busy")
before3 = snd2.statusCBack_
t0 = time.monotonic()
assert snd2.set_status_callback(None) is False
assert snd2.last_error_code() == liner.ERR_BUSY
assert snd2.statusCBack_ is before3, "a failed change must keep the current callback"
assert time.monotonic() - t0 >= 0.8
released3.set()
t3.join(timeout=5.0)
liner._STATUS_CB_WAIT_SEC = old_wait
lib.lnr_set_status_cb = real_set_status_cb
assert snd2.set_status_callback(None)

# 4) set_status_callback from inside a receive callback: False, the current callback is kept.
done4 = threading.Event()
results4 = []


def on_recv4(_to, _from, data):
    if data != b"trigger":
        return
    before = lis4.statusCBack_
    results4.append(
        (lis4.set_status_callback(on_new), lis4.statusCBack_ is before, lis4.last_error_code())
    )
    done4.set()


lis4, snd4 = new_pair("incb", on_recv4)
assert lis4.set_status_callback(on_old)
assert snd4.send_to("t_incb", bytearray(b"trigger"), True)
assert done4.wait(timeout=3.0), "trigger not delivered"
assert results4 == [(False, True, liner.ERR_INVALID_ARG)], results4

for c in (lis1, snd1, lis2, snd2, lis4, snd4):
    c.close()
assert not liner._deferred_handles
"""
        proc = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=40,
        )
        assert proc.returncode == 0, (
            f"subprocess failed rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    finally:
        cleanup()


def test_close_from_log_callback_on_run_thread_in_subprocess(lib_path) -> int:
    """close() from a log callback raised on the thread of run() must not deadlock.

    run() holds the wrapper's callback lock across lnr_run, so waiting for that lock in the
    callback would never return; the library cannot delete a client whose call is on the stack.
    """
    db_path, cleanup = temp_shared_db("liner_py_closelog_")
    try:
        child_code = f"""
import socket, sys, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
busy = socket.socket()
busy.bind(("127.0.0.1", 0))
busy.listen(1)
state = {{"closed": False}}


def on_log(message):
    c = state.get("c")
    if c is not None and not state["closed"]:
        state["closed"] = True
        c.close()  # on the run() thread, which holds the wrapper's callback lock


liner.set_log_callback(on_log)
state["c"] = liner.Client.new_sqlite("B", "t_b", "127.0.0.1:%d" % busy.getsockname()[1], {db_path!r})
c = state["c"]
started = time.monotonic()
ok = c.run(lambda *_: None)
elapsed = time.monotonic() - started
liner.set_log_callback(None)
busy.close()
assert state["closed"], "the log callback was not raised"
assert not ok, "run() must fail on a busy port"
assert c.hClient_ is None, "close() from the log callback must take the handle"
assert elapsed < 5.0, "close() from the log callback blocked"
assert len(liner._deferred_handles) == 1, "the handle must wait for a later close()"
c.close()
assert len(liner._deferred_handles) == 0, "the later close() must release the handle"
print("closed from the log callback in %.3fs" % elapsed)
"""
        proc = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=40,
        )
        assert proc.returncode == 0, (
            f"subprocess failed rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    finally:
        cleanup()
    return 0


def test_close_from_log_callback_while_another_thread_waits_for_the_callback_lock_in_subprocess(lib_path) -> int:
    """close() from a log callback on the thread holding the callback lock, while another
    thread waits for that lock.

    Only the thread that holds the lock is its owner. A thread that merely waits for it must
    not carry the owner mark: close() on the real holder would wait for the lock it holds.
    """
    db_path, cleanup = temp_shared_db("liner_py_cbwait_")
    try:
        child_code = f"""
import socket, sys, threading, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
busy = socket.socket()
busy.bind(("127.0.0.1", 0))
busy.listen(1)
holder = {{"ident": None}}
state = {{"closed": False, "returned": False}}
ready = threading.Event()
go = threading.Event()


def on_log(message):
    # Only the line raised on the thread that holds the callback lock.
    if state["closed"] or threading.get_ident() != holder["ident"]:
        return
    state["closed"] = True
    c.close()  # on the lock-holding thread, while another thread waits for the lock
    state["returned"] = True


liner.set_log_callback(on_log)
c = liner.Client.new_sqlite("A", "t_a", "127.0.0.1:1", {db_path!r})
other = liner.Client.new_sqlite("B", "t_b", "127.0.0.1:%d" % busy.getsockname()[1], {db_path!r})


def hold():
    holder["ident"] = threading.get_ident()
    with liner._CbLockHeldBy(c):
        ready.set()
        go.wait(10)
        other.run(lambda *_: None)  # busy port: fails and raises a log line on this thread


def wait_for_lock():
    c.set_status_callback(lambda *_: None)


h = threading.Thread(target=hold, daemon=True)
h.start()
assert ready.wait(5), "the holder did not take the callback lock"
w = threading.Thread(target=wait_for_lock, daemon=True)
w.start()
time.sleep(0.2)  # by now the other thread is blocked on the callback lock
assert getattr(c, "_cb_owner_", None) == holder["ident"], (
    "the owner mark must stay with the thread that holds the lock, not with the one waiting for it"
)
go.set()
h.join(10)
liner.set_log_callback(None)
assert state["closed"], "the log callback was not raised"
assert state["returned"], "close() from the log callback did not return: it waited for its own lock"
assert not h.is_alive(), "the holder thread is still blocked"
c.close()
assert c.hClient_ is None
assert len(liner._deferred_handles) == 0, "the later close() must release the handle"
print("close() from the log callback returned with another thread waiting for the lock")
"""
        proc = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=40,
        )
        assert proc.returncode == 0, (
            f"subprocess failed rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    finally:
        cleanup()
    return 0


def main() -> int:
    lib_path = _resolve_lib_path()
    log(f"using library: {lib_path}")
    test_concurrent_set_status_callback(lib_path)
    log("OK: concurrent set_status_callback")
    test_drop_without_close_in_subprocess(lib_path)
    log("OK: drop without close (__del__ + atexit)")
    test_reentrant_close_and_gc_in_callbacks_in_subprocess(lib_path)
    log("OK: reentrant close and GC inside callbacks")
    test_close_from_log_callback_on_run_thread_in_subprocess(lib_path)
    log("OK: close from a log callback on the run() thread")
    test_close_from_log_callback_while_another_thread_waits_for_the_callback_lock_in_subprocess(lib_path)
    log("OK: close from a log callback with another thread waiting for the callback lock")
    test_refused_delete_and_busy_retry_in_subprocess(lib_path)
    log("OK: refused delete and busy set_status_callback")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
