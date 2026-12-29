#!/usr/bin/python3
# -*- coding: utf-8 -*-
"""Regression tests for python/liner.py:
1.4: concurrent init-only set_status_callback(cb) / set_status_callback(None) without ctypes races.
2.5: dropping a running Client without calling close() (__del__ / atexit) does not SIGSEGV.
3. A delete the library refuses keeps the handle and its callbacks until it is accepted; a
   drain from another thread does not duplicate the entry.
4. stop refused at once with ERR_BUSY; set_status_callback init-only before first run, refused inside a callback and after run.
5. close() from a log callback on the thread of a successful run(): the deferred handle keeps
   its receive trampoline alive, with a drain of another thread overlapping the end of run().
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
                errors: list[BaseException] = []
                installed: list[bool] = []
                installed_lock = threading.Lock()
                barrier = threading.Barrier(4)

                def init_setter() -> None:
                    try:
                        barrier.wait(timeout=5.0)
                        ok = snd.set_status_callback(on_status)
                        with installed_lock:
                            installed.append(ok)
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                def init_clearer() -> None:
                    try:
                        barrier.wait(timeout=5.0)
                        ok = snd.set_status_callback(None)
                        with installed_lock:
                            if ok:
                                errors.append(AssertionError("set_status_callback(None) succeeded"))
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                init_threads = [
                    threading.Thread(target=init_setter),
                    threading.Thread(target=init_setter),
                    threading.Thread(target=init_clearer),
                    threading.Thread(target=init_clearer),
                ]
                for t in init_threads:
                    t.start()
                for t in init_threads:
                    t.join(timeout=15)
                assert all(not t.is_alive() for t in init_threads), "init worker hung"
                assert not errors, f"concurrent init set_status_callback errors: {errors!r}"
                assert sum(installed) == 1, f"expected exactly one winner, got {installed!r}"

                assert lis.run(on_recv), "lis.run failed"
                assert snd.run(lambda _t, _f, _d: None), "snd.run failed"

                stop_flag = threading.Event()
                deadline = time.monotonic() + 2.0

                def setter_loop() -> None:
                    try:
                        n = 0
                        while n < 10_000 and time.monotonic() < deadline:
                            if snd.set_status_callback(on_status):
                                errors.append(AssertionError("late set_status_callback succeeded"))
                                return
                            n += 1
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                def clearer_loop() -> None:
                    try:
                        n = 0
                        while n < 10_000 and time.monotonic() < deadline:
                            if snd.set_status_callback(None):
                                errors.append(AssertionError("late set_status_callback(None) succeeded"))
                                return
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

                assert snd.set_status_callback(None) is False
                assert snd.last_error_code() == liner.ERR_INVALID_ARG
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
while lis4._cb_depth.is_active() and time.time() < deadline4:
    time.sleep(0.01)
assert not lis4._cb_depth.is_active(), "active callback depth not cleared after callback exit"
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


def test_refused_delete_and_busy_refusal_in_subprocess(lib_path: Path) -> None:
    """Refusals of the library that the wrapper has to honour: a refused delete, ``lnr_set_status_cb`` refused after the first run; no wait, no retry."""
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


def new_pair(tag, on_recv, lis_status=None, snd_status=None):
    lis = liner.Client.new_sqlite(tag + "_lis", "t_" + tag, "127.0.0.1:0", db)
    snd = liner.Client.new_sqlite(tag + "_snd", "t_" + tag + "_s", "127.0.0.1:0", db)
    if lis_status is not None:
        assert lis.set_status_callback(lis_status), "lis.set_status_callback"
    if snd_status is not None:
        assert snd.set_status_callback(snd_status), "snd.set_status_callback"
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



# 1) close() while another call on the handle is in flight: the library answers ERR_BUSY to
#    the delete. No wait and no retry: the handle is put away at once and tried again by the
#    next close() of any client; until then the client keeps running.
lis1a, snd1a = new_pair("refused1a", lambda _t, _f, _d: None)
h1a = lis1a.hClient_.value
released1a, t1a = hold_call(h1a, b"t_refused1a")
t0 = time.monotonic()
lis1a.close()
elapsed = time.monotonic() - t0
assert lis1a.hClient_ is None
assert elapsed < 0.3, elapsed
assert is_running(h1a), "the client keeps running until the deferred delete"
assert len(liner._deferred_handles) == 1, "a delete refused with ERR_BUSY is not retried: the handle is put away"
released1a.set()
t1a.join(timeout=5.0)
snd1a.close()  # the next close() of any client tries the delete again
assert len(liner._deferred_handles) == 0, "handle must be released once the call has returned"
assert not is_running(h1a)
# 1b) The closed object delivers nothing while its handle waits.
calls = []
done1 = threading.Event()
lis1, snd1 = new_pair("refused1", lambda _t, _f, d: (calls.append(d), done1.set()))
assert done1.wait(timeout=3.0), "first message not delivered"
h1 = lis1.hClient_.value
released1, t1 = hold_call(h1, b"t_refused1")
lis1.close()
assert lis1.hClient_ is None
assert is_running(h1), "the client keeps running until the deferred delete"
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
assert not is_running(h1)
snd1.close()

# 2) stop while another call on the handle is in flight: False at once, ERR_BUSY.
#    set_status_callback is init-only before first run: False at once, ERR_INVALID_ARG, one attempt.
on_old = lambda _k, _t, _p, _m: None
on_new = lambda _k, _t, _p, _m: None
lis2, snd2 = new_pair("busy", lambda _t, _f, _d: None, snd_status=on_old)
h2 = snd2.hClient_.value
attempts = []
real_set_status_cb = lib.lnr_set_status_cb
lib.lnr_set_status_cb = lambda *a: (attempts.append(1), real_set_status_cb(*a))[1]
released2, t2 = hold_call(h2, b"t_busy")
before2 = snd2.statusCBack_
t0 = time.monotonic()
assert snd2.set_status_callback(on_new) is False
elapsed = time.monotonic() - t0
assert snd2.last_error_code() == liner.ERR_INVALID_ARG
assert snd2.statusCBack_ is before2, "a refused change must keep the current callback"
assert elapsed < 0.3, elapsed
assert len(attempts) == 1, "a refused change is not retried"
t0 = time.monotonic()
assert snd2.stop() is False
assert snd2.last_error_code() == liner.ERR_BUSY
assert time.monotonic() - t0 < 0.3, "a refused stop is not retried"
assert is_running(h2), "the client keeps running"
busy_lines = [l for l in logs if "in flight" in l]
assert not busy_lines, "a refused attempt must not be logged: %r" % busy_lines[:3]
released2.set()
t2.join(timeout=5.0)
lib.lnr_set_status_cb = real_set_status_cb
assert snd2.set_status_callback(on_new) is False
assert snd2.last_error_code() == liner.ERR_INVALID_ARG
assert snd2.stop()
assert snd2.set_status_callback(on_new) is False
assert snd2.last_error_code() == liner.ERR_INVALID_ARG
assert snd2.run(lambda _t, _f, _d: None)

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


lis4, snd4 = new_pair("incb", on_recv4, lis_status=on_old)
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


def test_close_from_log_callback_on_successful_run_in_subprocess(lib_path) -> int:
    """close() from a log callback raised on the thread of a run() that succeeds.

    The client keeps running under a deferred handle. The trampoline given to lnr_run is
    referenced by the wrapper only: when the closed Client died where the library refuses the
    delete (inside another callback), a later message called the freed trampoline (SIGSEGV).
    The trampoline must live as long as the deferred handle.
    """
    db_path, cleanup = temp_shared_db("liner_py_closelog_ok_")
    try:
        child_code = f"""
import gc, socket, sqlite3, sys, time
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
liner.Client.new_sqlite("dummy", "t_dummy", "127.0.0.1:0", {db_path!r}).close()
# A stored listener of the client points to a closed port: run() reports the failed route in
# the log on its own thread and succeeds.
probe = socket.socket()
probe.bind(("127.0.0.1", 0))
dead_port = probe.getsockname()[1]
probe.close()
sql = sqlite3.connect({db_path!r})
sql.execute(
    "INSERT INTO sender_listener (sender_key, addr, listener_topic, client_name) VALUES (?, ?, ?, '')",
    ("victim:t_victim", "127.0.0.1:%d" % dead_port, "t_x"),
)
sql.commit()
sql.close()
box = []


def on_recv_other(topic, peer, data):
    del box[:]  # the closed client dies here: the library refuses its delete
    gc.collect()


# Every new client drains the deferred handles: these two come before the victim.
other = liner.Client.new_sqlite("other", "t_other", "127.0.0.1:0", {db_path!r})
assert other.run(on_recv_other)
snd = liner.Client.new_sqlite("snd", "t_snd", "127.0.0.1:0", {db_path!r})
assert snd.run(lambda *_: None)
state = [None, False]  # the client, "closed"


def on_log(message):
    c = state[0]
    if c is not None and not state[1]:
        state[1] = True
        c.close()  # on the run() thread, before lnr_run returns


liner.set_log_callback(on_log)
c = liner.Client.new_sqlite("victim", "t_victim", "127.0.0.1:0", {db_path!r})
state[0] = c
ok = c.run(lambda *_: None)
state[0] = None
assert state[1], "the log callback was not raised"
assert ok, "run() must succeed"
assert c.hClient_ is None, "close() from the log callback must take the handle"
assert len(liner._deferred_handles) == 1, "the handle must wait for a later close()"
box.append(c)
del c
time.sleep(0.5)
assert snd.refresh_address_topic("t_other")
snd.send_to("t_other", b"go")
deadline = time.monotonic() + 5
while box and time.monotonic() < deadline:
    time.sleep(0.05)
assert not box, "the closed client was not collected inside the callback"
assert len(liner._deferred_handles) == 1, "its handle must still wait outside the callback"
# The running client gets a message: it calls the trampoline of the collected Client.
assert snd.refresh_address_topic("t_victim")
snd.send_to("t_victim", b"second")
time.sleep(0.8)
other.close()
assert len(liner._deferred_handles) == 0, "a later close() must release the handle"
snd.close()
print("the deferred handle outlived the closed client")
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
        # A call through the freed trampoline is reported on stderr; the process stays alive.
        for marker in ("Traceback", "SystemError", "Exception ignored"):
            assert marker not in proc.stderr, f"{marker} in the child:\n{proc.stderr}"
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


def test_run_trampoline_kept_when_a_drain_overlaps_run_in_subprocess(lib_path) -> int:
    """A drain of another thread refused while run() is in flight must keep the deferred record
    for the trampoline run() adds when it returns.

    close() from a log callback on the run() thread puts the handle away; run() then adds its
    receive trampoline to that record. The drain used to take the record out of the list for
    its one lnr_delete_client, so run() did not find it and left the trampoline with the
    closed object: collected with it, it was called by the running handle (SystemError).
    """
    db_path, cleanup = temp_shared_db("liner_py_drainrace_")
    try:
        child_code = f"""
import gc, socket, sqlite3, sys, threading, time, weakref
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
liner.Client.new_sqlite("dummy", "t_dummy", "127.0.0.1:0", {db_path!r}).close()
# A stored listener of the client points to a closed port: run() reports the failed route in
# the log on its own thread and succeeds.
probe = socket.socket()
probe.bind(("127.0.0.1", 0))
dead_port = probe.getsockname()[1]
probe.close()
sql = sqlite3.connect({db_path!r})
sql.execute(
    "INSERT INTO sender_listener (sender_key, addr, listener_topic, client_name) VALUES (?, ?, ?, '')",
    ("victim:t_victim", "127.0.0.1:%d" % dead_port, "t_x"),
)
sql.commit()
sql.close()
# The new client drains the deferred handles: the sender comes before the victim.
snd = liner.Client.new_sqlite("snd", "t_snd", "127.0.0.1:0", {db_path!r})
assert snd.run(lambda *_: None)
state = [None, False, None]  # the client, "closed", the result of run()
drain_refused = threading.Event()
run_returned = threading.Event()
real_delete = liner.lib_.lnr_delete_client


def hooked_delete(h):
    # The first attempt goes to the library (refused: run() is in flight). The handle has to
    # stay deferred until the end of the scenario: the later attempts are refused here.
    res = False if drain_refused.is_set() else bool(real_delete(h))
    if not res and not drain_refused.is_set():
        drain_refused.set()  # the drain got its refusal: let run() return before it goes on
        run_returned.wait(timeout=5.0)
    return res


def on_log(message):
    c = state[0]
    if c is not None and not state[1]:
        state[1] = True
        c.close()  # on the run() thread, before lnr_run returns: the handle is put away
        liner.lib_.lnr_delete_client = hooked_delete
        threading.Thread(target=liner._drain_deferred_handles, daemon=True).start()
        assert drain_refused.wait(timeout=5.0), "the drain did not reach lnr_delete_client"


liner.set_log_callback(on_log)
c = liner.Client.new_sqlite("victim", "t_victim", "127.0.0.1:0", {db_path!r})
state[0] = c
state[2] = c.run(lambda *_: None)
run_returned.set()
time.sleep(0.3)  # the drain has given up: the refusal is final
assert state[1], "the log callback was not raised"
assert state[2], "run() must succeed"
assert c.hClient_ is None, "close() from the log callback must take the handle"
assert len(liner._deferred_handles) == 1, "the handle must wait for a later close()"
entry = liner._deferred_handles[0]
assert len(entry[3]) == 1, "the trampoline of run() must be kept with the deferred handle"
assert not c._retiredRecvCBacks, "no trampoline may stay with the closed client"
trampoline = weakref.ref(entry[3][0])
state[0] = None
del c  # __del__: close() again, the delete is still refused
del entry
gc.collect()
assert trampoline() is not None, "the trampoline was collected with the closed client"

# A message to the running handle calls that trampoline: a freed one is a SystemError.
assert snd.refresh_address_topic("t_victim")
assert snd.send_to("t_victim", b"m")
time.sleep(0.5)
liner.lib_.lnr_delete_client = real_delete
snd.close()  # drains the deferred handles: run() has returned, the delete is accepted
assert not liner._deferred_handles, "a later close() releases the handle once run() has returned"
print("trampoline kept with the deferred handle")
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
        assert "SystemError" not in proc.stderr, f"a freed trampoline was called:\n{proc.stderr}"
    finally:
        cleanup()
    return 0


def test_send_buffer_types(lib_path: Path) -> None:
    import array
    import threading
    import liner

    liner.loadLib(str(lib_path))
    db_path, cleanup = temp_shared_db("liner_py_send_bufs_")
    try:
        with (
            liner.Client.new_sqlite("buf_lis", "t_buf_lis", "127.0.0.1:0", db_path) as lis,
            liner.Client.new_sqlite("buf_snd", "t_buf_snd", "127.0.0.1:0", db_path) as snd,
        ):
            got = []
            lock = threading.Lock()
            all_done = threading.Event()
            expected_count = 12

            def on_rx(to_t, from_t, data):
                if to_t == "t_buf_lis" and from_t == "t_buf_snd":
                    with lock:
                        got.append(data)
                        if len(got) == expected_count:
                            all_done.set()

            assert lis.subscribe("t_buf_snd"), "subscribe failed"
            assert lis.run(on_rx), "lis run failed"
            assert snd.run(lambda *_: None), "snd run failed"

            # Empty buffers must be rejected cleanly with ERR_INVALID_ARG.
            for empty in (b"", bytearray(), memoryview(b""), memoryview(bytearray())):
                assert not snd.send_to("t_buf_lis", empty), f"empty send_to accepted: {type(empty)}"
                assert snd.last_error_code() == liner.ERR_INVALID_ARG, snd.last_error_code()
                assert not snd.send_all("t_buf_lis", empty), f"empty send_all accepted: {type(empty)}"
                assert snd.last_error_code() == liner.ERR_INVALID_ARG, snd.last_error_code()

            # Check zero-copy pinning for bytearray (resize fails during the C call) and raw int/bool args.
            ba_pin = bytearray(b"\x00pin\x00check")
            real_send_to = liner.lib_.lnr_send_to
            seen_call = []

            def spy_send_to(h, topic, c_data, dlen, alo):
                seen_call.append((type(dlen), type(alo)))
                try:
                    ba_pin.extend(b"X")
                    raise AssertionError("bytearray was resizable during lnr_send_to (copied instead of zero-copy)")
                except BufferError:
                    pass
                return real_send_to(h, topic, c_data, dlen, alo)

            liner.lib_.lnr_send_to = spy_send_to
            try:
                assert snd.send_to("t_buf_lis", ba_pin, False), "send_to bytearray (zero-copy) failed"
            finally:
                liner.lib_.lnr_send_to = real_send_to
            assert seen_call == [(int, bool)], f"unexpected arg types passed to ctypes: {seen_call}"
            # Export lock must be released once send_to returns.
            ba_pin.extend(b"!")
            assert ba_pin.endswith(b"!")

            b_val = b"\x00bytes\x00val"
            ba_val = bytearray(b"\x00ba\x00val")
            mv_ba_backing = bytearray(b"XX\x00mvba\x00YY")
            mv_ba = memoryview(mv_ba_backing)[2:-2]
            mv_bytes = memoryview(b"XX\x00mvb\x00YY")[2:-2]
            mv_noncontig = memoryview(bytearray(b"a1b2c3"))[::2]
            arr_b = array.array("B", b"\x00arr\x00")

            # 1 already sent (ba_pin) + 11 below = 12 total.
            payloads = [
                ("send_to", b_val, True, b_val),
                ("send_to", ba_val, False, bytes(ba_val)),
                ("send_to", mv_ba, True, bytes(mv_ba)),
                ("send_to", mv_bytes, False, bytes(mv_bytes)),
                ("send_to", mv_noncontig, True, b"abc"),
                ("send_to", arr_b, False, bytes(arr_b)),
                ("send_all", b_val, False, b_val),
                ("send_all", ba_val, True, bytes(ba_val)),
                ("send_all", mv_ba, False, bytes(mv_ba)),
                ("send_all", mv_bytes, True, bytes(mv_bytes)),
                ("send_all", mv_noncontig, False, b"abc"),
            ]
            expected = [b"\x00pin\x00check"]
            for method, payload, alo, exp in payloads:
                fn = snd.send_to if method == "send_to" else snd.send_all
                assert fn("t_buf_lis", payload, alo), f"{method} failed for {type(payload)}"
                expected.append(exp)

            # Mutatable buffers must be unlocked after returning (release our own memoryview first).
            ba_val.extend(b"!")
            mv_ba.release()
            mv_ba_backing.extend(b"!")

            assert all_done.wait(timeout=5.0), f"expected {expected_count} messages, got {len(got)}: {got!r}"
            with lock:
                assert got == expected, f"mismatch:\ngot={got!r}\nexp={expected!r}"
    finally:
        cleanup()


def test_topic_caches(lib_path: Path) -> None:
    import threading
    import liner

    liner.loadLib(str(lib_path))
    db_path, cleanup = temp_shared_db("liner_py_topic_cache_")
    to_topic = "тема_приём_🚀"
    from_topic = "тема_отпр_✨"
    to_bytes = to_topic.encode("utf-8")
    from_bytes = from_topic.encode("utf-8")
    try:
        with (
            liner.Client.new_sqlite("cache_lis", to_topic, "127.0.0.1:0", db_path) as lis,
            liner.Client.new_sqlite("cache_snd", from_topic, "127.0.0.1:0", db_path) as snd,
        ):
            got = []
            lock = threading.Lock()
            ev = threading.Event()
            target = [1]

            def on_rx(to_t, from_t, data):
                with lock:
                    got.append((to_t, from_t, data))
                    if len(got) >= target[0]:
                        ev.set()

            assert lis.subscribe(from_topic), "subscribe failed"
            assert lis.run(on_rx), "lis run failed"
            assert snd.run(lambda *_: None), "snd run failed"

            assert snd.send_to(to_topic, b"m1", False), "send_to utf-8 topic failed"
            assert ev.wait(timeout=5.0), f"m1 not delivered: {got!r}"
            with lock:
                assert got == [(to_topic, from_topic, b"m1")], got
            cached_send = snd._send_topic_cache[to_topic]
            assert cached_send == to_bytes
            assert lis._recv_topic_cache[to_bytes] == to_topic
            assert lis._recv_topic_cache[from_bytes] == from_topic

            ev.clear()
            target[0] = 2
            assert snd.send_all(to_topic, b"m2", False), "send_all utf-8 topic failed"
            assert ev.wait(timeout=5.0), f"m2 not delivered: {got!r}"
            assert snd._send_topic_cache[to_topic] is cached_send

            for i in range(liner._TOPIC_CACHE_LIMIT + 10):
                snd.send_to(f"cache_fill_{i}", b"x", False)
            assert len(snd._send_topic_cache) <= liner._TOPIC_CACHE_LIMIT
            assert to_topic not in snd._send_topic_cache

            # Mutate in place because c_rcb holds a local reference to the dict.
            lis._recv_topic_cache.clear()
            lis._recv_topic_cache.update(
                {f"fill_{i}".encode("ascii"): f"fill_{i}" for i in range(liner._TOPIC_CACHE_LIMIT)}
            )

            ev.clear()
            target[0] = 3
            assert snd.send_to(to_topic, b"m3", False), "send_to after cache reset failed"
            assert ev.wait(timeout=5.0), f"m3 not delivered: {got!r}"
            with lock:
                assert got == [
                    (to_topic, from_topic, b"m1"),
                    (to_topic, from_topic, b"m2"),
                    (to_topic, from_topic, b"m3"),
                ], got
            assert snd._send_topic_cache[to_topic] == to_bytes
            assert len(lis._recv_topic_cache) <= liner._TOPIC_CACHE_LIMIT
            assert b"fill_0" not in lis._recv_topic_cache
            assert lis._recv_topic_cache[to_bytes] == to_topic
            assert lis._recv_topic_cache[from_bytes] == from_topic
    finally:
        cleanup()


def test_init_only_log_callback_in_subprocess(lib_path: Path) -> None:
    """Init-only ``lnr_set_log_cb`` on the release library: NULL and repeats fail, callback refuses without consuming slot, in-flight non-callback call allows first install."""
    db_path, cleanup = temp_shared_db("liner_py_init_log_")
    try:
        child_code = f"""
import ctypes, sys, threading
sys.path.insert(0, {str(PROJECT_ROOT / "python")!r})
import liner

liner.loadLib({str(lib_path)!r})
lib = liner.lib_
ADDR_CB = ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p)

assert liner.set_log_callback(None) is False, "None before install must return False"

c = liner.Client.new_sqlite("init_log", "t_init_log", "127.0.0.1:0", {db_path!r})
assert c.run(lambda _t, _f, _d: None), "c.run"

from_cb = []
cb_res = []
def on_addr_refuse(_addr, _name, _udata):
    cb_res.append(liner.set_log_callback(from_cb.append))

assert lib.lnr_list_addresses(c.hClient_, b"t_init_log", ADDR_CB(on_addr_refuse), None)
assert cb_res == [False], f"set_log_callback inside user callback must return False, got {{cb_res}}"
assert not from_cb, "refused callback inside user callback must not receive logs"

entered = threading.Event()
release = threading.Event()
def on_addr_hold(_addr, _name, _udata):
    entered.set()
    release.wait(10)

holder_ok = []
holder = threading.Thread(
    target=lambda: holder_ok.append(
        lib.lnr_list_addresses(c.hClient_, b"t_init_log", ADDR_CB(on_addr_hold), None)
    )
)
holder.start()
assert entered.wait(5), "holder did not enter enumeration callback"

reenter_mode = [None]
reenter_res = []
second_logs = []
first_logs = []
def on_first_log(msg):
    first_logs.append(msg)
    mode = reenter_mode[0]
    if mode is not None:
        reenter_mode[0] = None
        arg = None if mode == "none" else second_logs.append
        reenter_res.append((mode, liner.set_log_callback(arg)))

try:
    installed = liner.set_log_callback(on_first_log)
finally:
    release.set()
    holder.join(10)

assert holder_ok == [True], f"holder failed: {{holder_ok}}"
assert installed is True, "first install must succeed even while another library call is in flight"

lib.lnr_delete_client(None)
n_before = len(first_logs)
assert n_before >= 1, "first log callback must receive print_error!"

reenter_mode[0] = "cb"
assert liner.set_log_callback(second_logs.append) is False, "second install must return False"
reenter_mode[0] = "none"
assert liner.set_log_callback(None) is False, "None after install must return False"

lib.lnr_delete_client(None)
assert reenter_res == [("cb", False), ("none", False)], f"reentrant set_log_callback failed: {{reenter_res}}"
assert len(first_logs) > n_before, "first log callback must stay active after refused calls"
assert not second_logs, f"second callback must not receive logs, got {{second_logs}}"
assert any("already set" in line for line in first_logs), f"missing already-set refusal log: {{first_logs}}"
assert any("must not be null" in line for line in first_logs), f"missing null refusal log: {{first_logs}}"
assert not from_cb

c.close()
assert c.hClient_ is None
"""
        proc = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=40,
        )
        assert proc.returncode == 0, f"init-only log cb failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        cb_refusals = proc.stderr.count("lnr_set_log_cb is not allowed inside a user callback")
        assert cb_refusals == 3, (
            f"expected 3 callback refusal logs on stderr (1 from addr cb + 2 reentrant), got {cb_refusals}:\n{proc.stderr}"
        )
    finally:
        cleanup()


def main() -> int:
    lib_path = _resolve_lib_path()
    log(f"using library: {lib_path}")
    test_send_buffer_types(lib_path)
    log("OK: send_to/send_all buffer types and zero-copy bytearray")
    test_topic_caches(lib_path)
    log("OK: UTF-8 topic caches and 256-entry reset")
    test_concurrent_set_status_callback(lib_path)
    log("OK: concurrent set_status_callback")
    test_drop_without_close_in_subprocess(lib_path)
    log("OK: drop without close (__del__ + atexit)")
    test_reentrant_close_and_gc_in_callbacks_in_subprocess(lib_path)
    log("OK: reentrant close and GC inside callbacks")
    test_close_from_log_callback_on_run_thread_in_subprocess(lib_path)
    log("OK: close from a log callback on the run() thread")
    test_close_from_log_callback_on_successful_run_in_subprocess(lib_path)
    log("OK: close from a log callback on the thread of a successful run()")
    test_close_from_log_callback_while_another_thread_waits_for_the_callback_lock_in_subprocess(lib_path)
    log("OK: close from a log callback with another thread waiting for the callback lock")
    test_run_trampoline_kept_when_a_drain_overlaps_run_in_subprocess(lib_path)
    log("OK: receive trampoline kept with the deferred handle across a drain during run()")
    test_refused_delete_and_busy_refusal_in_subprocess(lib_path)
    log("OK: refused delete, busy stop, and init-only set_status_callback, no retry")
    test_init_only_log_callback_in_subprocess(lib_path)
    log("OK: init-only lnr_set_log_cb")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
