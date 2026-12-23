from __future__ import absolute_import
import atexit
import ctypes
import threading
import time
import weakref
from typing import Union


lib_ = None
_libLock = threading.Lock()

_LOG_CB_TYPE = ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_void_p)
_RECV_CB_TYPE = ctypes.CFUNCTYPE(
    None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p
)
_STATUS_CB_TYPE = ctypes.CFUNCTYPE(
    None, ctypes.c_int, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p
)
_ADDR_CB_TYPE = ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p)
_PENDING_CB_TYPE = ctypes.CFUNCTYPE(
    None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_longlong, ctypes.c_void_p
)

_live_lock = threading.Lock()
_live_clients = weakref.WeakSet()
_deferred_handles = []
_active_cb_depths = {}


def _cb_enter(h_val):
    if not h_val:
        return
    with _live_lock:
        _active_cb_depths[h_val] = _active_cb_depths.get(h_val, 0) + 1


def _cb_leave(h_val):
    if not h_val:
        return
    with _live_lock:
        cur = _active_cb_depths.get(h_val, 0)
        if cur <= 1:
            _active_cb_depths.pop(h_val, None)
        else:
            _active_cb_depths[h_val] = cur - 1


def _cb_is_active(h_val) -> bool:
    if not h_val:
        return False
    with _live_lock:
        return _active_cb_depths.get(h_val, 0) > 0


def _drain_deferred_handles():
    lib = lib_
    if lib is None:
        return
    ready = []
    with _live_lock:
        if not _deferred_handles:
            return
        remaining = []
        for entry in _deferred_handles:
            h = entry[0]
            h_val = h.value if isinstance(h, ctypes.c_void_p) else h
            if _active_cb_depths.get(h_val, 0) > 0:
                remaining.append(entry)
            else:
                ready.append(entry)
        _deferred_handles[:] = remaining
    kept = []
    for entry in ready:
        try:
            deleted = bool(lib.lnr_delete_client(entry[0]))
        except Exception:
            deleted = False
        if not deleted:
            # Refused again (another call on the handle is still in flight): the client stays
            # alive, so the callback objects it may still invoke stay alive with it.
            kept.append(entry)
    if kept:
        with _live_lock:
            _deferred_handles.extend(kept)

# Status callback kinds (match include/liner.h)
PEER_CONNECTED = 1
PEER_DISCONNECTED = 2
PEER_SUBSCRIBED = 3
PEER_UNSUBSCRIBED = 4
SENDER_ROUTE_LOST = 5
SENDER_STORE_ERROR = 6
SENDER_SEND_ERROR = 7
LISTENER_STORE_ERROR = 8
SENDER_BUSY = 9

# Sync last-error codes (match include/liner.h)
OK = 0
ERR_NOT_RUNNING = 1
ERR_ALREADY_RUNNING = 2
ERR_SELF_TOPIC = 3
ERR_INTERNAL_TOPIC = 4
ERR_NO_ADDR = 5
ERR_BIND = 6
ERR_STORE = 7
ERR_INVALID_ARG = 8
ERR_CLEAR_WHILE_RUNNING = 9
ERR_STARTUP = 10
ERR_BUSY = 11
ERR_INTERNAL = 12

# How long ``set_status_callback`` keeps retrying while the library answers ``ERR_BUSY``.
_STATUS_CB_WAIT_SEC = 2.0

def version() -> str:
    if not lib_:
        raise Exception('lib not load')
    raw = lib_.lnr_version()
    return raw.decode("utf-8") if raw else ""

def set_log_callback(log_cback):
    """Process-global log callback: ``fn(message: str)``. Pass ``None`` to restore stderr."""
    global lib_, _logCBack
    if not lib_:
        raise Exception('lib not load')
    pfun = lib_.lnr_set_log_cb
    with _logLock:
        if log_cback is None:
            res = pfun(ctypes.c_void_p(0), ctypes.c_void_p(0))
            if res:
                if _logCBack is not None:
                    _retiredLogCBacks.append(_logCBack)
                _logCBack = None
            return res

        def c_cb(msg, _udata):
            m = msg.decode("utf-8") if msg else ""
            log_cback(m)

        new_cb = _LOG_CB_TYPE(c_cb)
        res = pfun(ctypes.cast(new_cb, ctypes.c_void_p), ctypes.c_void_p(0))
        if res:
            if _logCBack is not None:
                _retiredLogCBacks.append(_logCBack)
            _logCBack = new_cb
        return res


def set_max_message_size(bytes_: int) -> bool:
    if not lib_:
        raise Exception('lib not load')
    return bool(lib_.lnr_set_max_message_size(bytes_))


def get_max_message_size() -> int:
    if not lib_:
        raise Exception('lib not load')
    return int(lib_.lnr_get_max_message_size())


def set_compress_threshold(bytes_: int) -> bool:
    if not lib_:
        raise Exception('lib not load')
    return bool(lib_.lnr_set_compress_threshold(bytes_))


def get_compress_threshold() -> int:
    if not lib_:
        raise Exception('lib not load')
    return int(lib_.lnr_get_compress_threshold())


def set_max_send_queue(n: int) -> bool:
    if not lib_:
        raise Exception('lib not load')
    return bool(lib_.lnr_set_max_send_queue(n))


def get_max_send_queue() -> int:
    if not lib_:
        raise Exception('lib not load')
    return int(lib_.lnr_get_max_send_queue())


_logLock = threading.Lock()
_logCBack = None
_retiredLogCBacks = []


def _configure_lib(lib):
    lib.lnr_version.argtypes = ()
    lib.lnr_version.restype = ctypes.c_char_p

    lib.lnr_set_log_cb.argtypes = (ctypes.c_void_p, ctypes.c_void_p)
    lib.lnr_set_log_cb.restype = ctypes.c_bool

    lib.lnr_set_max_message_size.argtypes = (ctypes.c_size_t,)
    lib.lnr_set_max_message_size.restype = ctypes.c_bool
    lib.lnr_get_max_message_size.argtypes = ()
    lib.lnr_get_max_message_size.restype = ctypes.c_size_t

    lib.lnr_set_compress_threshold.argtypes = (ctypes.c_size_t,)
    lib.lnr_set_compress_threshold.restype = ctypes.c_bool
    lib.lnr_get_compress_threshold.argtypes = ()
    lib.lnr_get_compress_threshold.restype = ctypes.c_size_t

    lib.lnr_set_max_send_queue.argtypes = (ctypes.c_size_t,)
    lib.lnr_set_max_send_queue.restype = ctypes.c_bool
    lib.lnr_get_max_send_queue.argtypes = ()
    lib.lnr_get_max_send_queue.restype = ctypes.c_size_t

    if hasattr(lib, 'lnr_new_client_redis'):
        lib.lnr_new_client_redis.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p)
        lib.lnr_new_client_redis.restype = ctypes.c_void_p
    if hasattr(lib, 'lnr_new_client_sqlite'):
        lib.lnr_new_client_sqlite.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p)
        lib.lnr_new_client_sqlite.restype = ctypes.c_void_p
    if hasattr(lib, 'lnr_new_client_postgres'):
        lib.lnr_new_client_postgres.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_char_p)
        lib.lnr_new_client_postgres.restype = ctypes.c_void_p

    lib.lnr_run.argtypes = (ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)
    lib.lnr_run.restype = ctypes.c_bool

    lib.lnr_set_status_cb.argtypes = (ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)
    lib.lnr_set_status_cb.restype = ctypes.c_bool

    lib.lnr_last_error_code.argtypes = (ctypes.c_void_p,)
    lib.lnr_last_error_code.restype = ctypes.c_int

    lib.lnr_last_error_message.argtypes = (ctypes.c_void_p,)
    lib.lnr_last_error_message.restype = ctypes.c_char_p

    lib.lnr_list_addresses.argtypes = (ctypes.c_void_p, ctypes.c_char_p, _ADDR_CB_TYPE, ctypes.c_void_p)
    lib.lnr_list_addresses.restype = ctypes.c_bool

    lib.lnr_pending_count.argtypes = (ctypes.c_void_p,)
    lib.lnr_pending_count.restype = ctypes.c_longlong

    lib.lnr_pending_by_peer.argtypes = (ctypes.c_void_p, _PENDING_CB_TYPE, ctypes.c_void_p)
    lib.lnr_pending_by_peer.restype = ctypes.c_bool

    lib.lnr_set_advertise_addr.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_set_advertise_addr.restype = ctypes.c_bool

    lib.lnr_add_peer_addr.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_add_peer_addr.restype = ctypes.c_bool

    lib.lnr_del_peer_addr.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_del_peer_addr.restype = ctypes.c_bool

    lib.lnr_list_peer_addrs.argtypes = (ctypes.c_void_p, _ADDR_CB_TYPE, ctypes.c_void_p)
    lib.lnr_list_peer_addrs.restype = ctypes.c_bool

    lib.lnr_stop.argtypes = (ctypes.c_void_p,)
    lib.lnr_stop.restype = ctypes.c_bool

    lib.lnr_is_running.argtypes = (ctypes.c_void_p,)
    lib.lnr_is_running.restype = ctypes.c_bool

    lib.lnr_advertise_addr.argtypes = (ctypes.c_void_p,)
    lib.lnr_advertise_addr.restype = ctypes.c_char_p

    lib.lnr_bound_listen_addr.argtypes = (ctypes.c_void_p,)
    lib.lnr_bound_listen_addr.restype = ctypes.c_char_p

    lib.lnr_published_addr.argtypes = (ctypes.c_void_p,)
    lib.lnr_published_addr.restype = ctypes.c_char_p

    lib.lnr_send_to.argtypes = (ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_bool)
    lib.lnr_send_to.restype = ctypes.c_bool

    lib.lnr_send_all.argtypes = (ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_bool)
    lib.lnr_send_all.restype = ctypes.c_bool

    lib.lnr_subscribe.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_subscribe.restype = ctypes.c_bool

    lib.lnr_unsubscribe.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_unsubscribe.restype = ctypes.c_bool

    lib.lnr_refresh_address_topic.argtypes = (ctypes.c_void_p, ctypes.c_char_p)
    lib.lnr_refresh_address_topic.restype = ctypes.c_bool

    lib.lnr_clear_stored_messages.argtypes = (ctypes.c_void_p,)
    lib.lnr_clear_stored_messages.restype = ctypes.c_bool

    lib.lnr_clear_addresses_of_topic.argtypes = (ctypes.c_void_p,)
    lib.lnr_clear_addresses_of_topic.restype = ctypes.c_bool

    lib.lnr_delete_client.argtypes = (ctypes.c_void_p,)
    lib.lnr_delete_client.restype = ctypes.c_bool


def _atexit_close_all():
    with _live_lock:
        clients = list(_live_clients)
    for client in clients:
        try:
            client.close()
        except Exception:
            pass
    _drain_deferred_handles()


atexit.register(_atexit_close_all)


def loadLib(path : str):
    global lib_
    with _libLock:
        lib = ctypes.CDLL(path)
        _configure_lib(lib)
        lib_ = lib
  
class Client:
    """Thin ctypes wrapper over ``include/liner.h`` (Redis constructor in ``__init__``).

    ``send_to`` / ``send_all`` forward ``at_least_once_delivery`` to ``lnr_send_to`` / ``lnr_send_all``.
    Default is ``True``. If each peer uses its **own** SQLite file (no shared catalog), use ``False``
    for cross-peer sends — see ``docs/using-sqlite.md``.
    """
    def _init_common(self):
        self._cb_lock = threading.Lock()
        self.recvCBack_ = None
        self._retiredRecvCBacks = []
        self.statusCBack_ = None
        self._retiredStatusCBacks = []
        with _live_lock:
            _live_clients.add(self)
        _drain_deferred_handles()

    def __init__(self,
               uniqName: str,
               topic: str,
               localhost: str,
               redisPath: str
               ):
        if not lib_:
            raise Exception('lib not load')
        if not hasattr(lib_, 'lnr_new_client_redis'):
            raise Exception('lib built without redis support (rebuild with feature redis)')

        c_redisPath = redisPath.encode("utf-8")
        c_uniqName = uniqName.encode("utf-8")
        c_topic = topic.encode("utf-8")
        c_localhost = localhost.encode("utf-8")

        self.hClient_ = ctypes.c_void_p(lib_.lnr_new_client_redis(c_uniqName, c_topic, c_localhost, c_redisPath))

        if not self.hClient_:
            raise Exception('error init client, check redisPath')
        self._init_common()

    @classmethod
    def new_sqlite(
        cls,
        uniqName: str,
        topic: str,
        localhost: str,
        sqlite_path: str,
    ):
        """SQLite-backed client (``lnr_new_client_sqlite``). Use one shared ``sqlite_path`` for cooperating
        peers; peers on other database files are added with :meth:`add_peer_addr` before ``run``."""
        global lib_
        if not lib_:
            raise Exception('lib not load')
        if not hasattr(lib_, 'lnr_new_client_sqlite'):
            raise Exception('lib built without sqlite support (rebuild with feature sqlite)')
        inst = cls.__new__(cls)
        inst.hClient_ = ctypes.c_void_p(
            lib_.lnr_new_client_sqlite(
                uniqName.encode("utf-8"),
                topic.encode("utf-8"),
                localhost.encode("utf-8"),
                sqlite_path.encode("utf-8"),
            )
        )
        if not inst.hClient_:
            raise Exception('error init sqlite client, check sqlite_path')
        inst._init_common()
        return inst

    @classmethod
    def new_postgres(
        cls,
        uniqName: str,
        topic: str,
        localhost: str,
        postgres_url: str,
    ):
        """PostgreSQL-backed client (``lnr_new_client_postgres``; library must be built with ``--features postgres``)."""
        global lib_
        if not lib_:
            raise Exception('lib not load')
        if not hasattr(lib_, 'lnr_new_client_postgres'):
            raise Exception('lib built without postgres support (rebuild with --features postgres)')
        inst = cls.__new__(cls)
        inst.hClient_ = ctypes.c_void_p(
            lib_.lnr_new_client_postgres(
                uniqName.encode("utf-8"),
                topic.encode("utf-8"),
                localhost.encode("utf-8"),
                postgres_url.encode("utf-8"),
            )
        )
        if not inst.hClient_:
            raise Exception('error init postgres client, check postgres_url')
        inst._init_common()
        return inst
                 
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
  
    def run(self, receive_cback)->bool:
        """Start the client and register ``receive_cback``.

        Calling ``run()`` again while ``is_running()`` is ``True`` is idempotent:
        it returns ``True`` and keeps the existing ``receive_cback`` unchanged.

        :param receive_cback: def func(to: str, from: str, data: bytes)
        """
        with self._cb_lock:
            h = self.hClient_
            if not h:
                return False
            if self.is_running():
                if self.recvCBack_ is not None:
                    return bool(lib_.lnr_run(h, ctypes.cast(self.recvCBack_, ctypes.c_void_p), ctypes.c_void_p(0)))
                return True

            h_val = h.value

            def c_rcb(to: ctypes.c_char_p, from_: ctypes.c_char_p, data: ctypes.c_void_p, dlen: ctypes.c_size_t, udata: ctypes.c_void_p):
                _cb_enter(h_val)
                try:
                    payload = ctypes.string_at(data, dlen)
                    receive_cback(to.decode("utf-8"), from_.decode("utf-8"), payload)
                finally:
                    _cb_leave(h_val)

            old_cb = self.recvCBack_
            new_cb = _RECV_CB_TYPE(c_rcb)
            res = bool(lib_.lnr_run(h, ctypes.cast(new_cb, ctypes.c_void_p), ctypes.c_void_p(0)))
            if res:
                if old_cb is not None:
                    self._retiredRecvCBacks.append(old_cb)
                self.recvCBack_ = new_cb
            return res

    def set_status_callback(self, status_cback)->bool:
        """Register status/background-error callback: ``fn(kind: int, topic: str, peer: str, message: str)``.

        Pass ``None`` to clear. Peer events are filtered to related topics (sent/subscribed/refreshed).
        Kind constants: module-level ``PEER_CONNECTED`` .. ``SENDER_BUSY``.
        Not allowed from inside a callback: returns ``False`` and keeps the current callback.
        While another call on this client is in flight on another thread the library refuses
        the change (``ERR_BUSY``): the call waits and retries for up to 2 seconds, then
        returns ``False`` and keeps the current callback.
        A status raised while this callback is running on the same thread (for example a
        ``send_to`` from it that hits a full queue) goes to the error log, not to this callback.
        """
        with self._cb_lock:
            h = self.hClient_
            if not h:
                return False
            if status_cback is None:
                old_cb = self.statusCBack_
                res = self._set_status_cb_with_retry(ctypes.c_void_p(0))
                if res:
                    if old_cb is not None:
                        self._retiredStatusCBacks.append(old_cb)
                    self.statusCBack_ = None
                return res

            h_val = h.value

            def c_scb(kind: ctypes.c_int, topic: ctypes.c_char_p, peer: ctypes.c_char_p,
                      message: ctypes.c_char_p, udata: ctypes.c_void_p):
                _cb_enter(h_val)
                try:
                    t = topic.decode("utf-8") if topic else ""
                    p = peer.decode("utf-8") if peer else ""
                    m = message.decode("utf-8") if message else ""
                    status_cback(int(kind), t, p, m)
                finally:
                    _cb_leave(h_val)

            old_cb = self.statusCBack_
            new_cb = _STATUS_CB_TYPE(c_scb)
            res = self._set_status_cb_with_retry(ctypes.cast(new_cb, ctypes.c_void_p))
            if res:
                if old_cb is not None:
                    self._retiredStatusCBacks.append(old_cb)
                self.statusCBack_ = new_cb
            return res

    def _set_status_cb_with_retry(self, cb: ctypes.c_void_p) -> bool:
        """``lnr_set_status_cb`` retried while the library answers ``ERR_BUSY``.

        ``ERR_BUSY`` means another call on this client is in flight on another thread; it is
        not raised inside a callback, so sleeping here holds no callback. The library does not
        log a refused attempt: it is visible here as ``ERR_BUSY`` only.
        """
        deadline = time.monotonic() + _STATUS_CB_WAIT_SEC
        pause = 0.001
        while True:
            res = bool(lib_.lnr_set_status_cb(self.hClient_, cb, ctypes.c_void_p(0)))
            if res or self.last_error_code() != ERR_BUSY:
                return res
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(pause, remaining))
            pause = min(pause * 2, 0.05)

    def last_error_code(self) -> int:
        """Last sync API error code (``OK`` / ``ERR_*``). Detail text via stderr / log callback / ``last_error_message``."""
        return int(lib_.lnr_last_error_code(self.hClient_))

    def last_error_message(self) -> str:
        """Bare detail string for the last sync failure (empty when OK)."""
        raw = lib_.lnr_last_error_message(self.hClient_)
        return raw.decode("utf-8") if raw else ""

    def list_addresses(self, topic: str):
        """Return ``[(addr, unique_name), ...]`` from the store catalog for ``topic``."""
        h = self.hClient_
        h_val = h.value if isinstance(h, ctypes.c_void_p) else h
        out = []

        def c_cb(addr, name, _udata):
            _cb_enter(h_val)
            try:
                a = addr.decode("utf-8") if addr else ""
                n = name.decode("utf-8") if name else ""
                out.append((a, n))
            finally:
                _cb_leave(h_val)

        cb = _ADDR_CB_TYPE(c_cb)
        if not lib_.lnr_list_addresses(h, topic.encode("utf-8"), cb, ctypes.c_void_p(0)):
            return None
        return out

    def pending_count(self) -> int:
        """Offline queue depth for this sender; ``-1`` on error."""
        return int(lib_.lnr_pending_count(self.hClient_))

    def pending_by_peer(self):
        """Return ``[(addr, topic, unique_name, count), ...]`` or ``None`` on error."""
        h = self.hClient_
        h_val = h.value if isinstance(h, ctypes.c_void_p) else h
        out = []

        def c_cb(addr, topic, name, count, _udata):
            _cb_enter(h_val)
            try:
                out.append((
                    addr.decode("utf-8") if addr else "",
                    topic.decode("utf-8") if topic else "",
                    name.decode("utf-8") if name else "",
                    int(count),
                ))
            finally:
                _cb_leave(h_val)

        cb = _PENDING_CB_TYPE(c_cb)
        if not lib_.lnr_pending_by_peer(h, cb, ctypes.c_void_p(0)):
            return None
        return out

    def set_advertise_addr(self, addr)->bool:
        """Publish ``addr`` to the store catalog instead of the bind string. Call before ``run``.

        Pass ``None`` or ``""`` to clear. Fails with ``ERR_ALREADY_RUNNING`` while running.
        """
        if addr is None:
            return bool(lib_.lnr_set_advertise_addr(self.hClient_, None))
        return bool(lib_.lnr_set_advertise_addr(self.hClient_, addr.encode("utf-8")))

    def add_peer_addr(self, addr: str)->bool:
        """Add the address (``host:port``) of a peer kept in another database (isolated SQLite files).

        The address is saved in the client's store under its ``unique_name`` and survives the process:
        ``run`` registers them: a send or a refresh that finds no known address for a topic greets them
        with hello, and their topics become routable.
        Call before ``run``.

        Fails with ``ERR_ALREADY_RUNNING`` while running; empty or longer than 64 bytes - ``ERR_INVALID_ARG``;
        a store failure - ``ERR_STORE``.
        """
        return bool(lib_.lnr_add_peer_addr(self.hClient_, addr.encode("utf-8")))

    def del_peer_addr(self, addr: str)->bool:
        """Remove a peer address saved by ``add_peer_addr``. Returns False if it was not saved.

        Call before ``run``: ``ERR_ALREADY_RUNNING`` while running; a store failure - ``ERR_STORE``.
        """
        return bool(lib_.lnr_del_peer_addr(self.hClient_, addr.encode("utf-8")))

    def list_peer_addrs(self):
        """Return ``[addr, ...]``: peer addresses saved by ``add_peer_addr`` for this client's
        ``unique_name`` (any process), or None when the store fails."""
        out = []

        @ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_void_p)
        def c_cb(addr, _name, _udata):
            out.append(addr.decode("utf-8") if addr else "")

        if not lib_.lnr_list_peer_addrs(self.hClient_, c_cb, ctypes.c_void_p(0)):
            return None
        return out

    def stop(self)->bool:
        """Stop listener/sender and unregister (idempotent). Allows ``clear_*`` / ``run`` again."""
        h = self.hClient_
        if not h:
            return False
        h_val = h.value if isinstance(h, ctypes.c_void_p) else h
        res = bool(lib_.lnr_stop(h))
        if res and not _cb_is_active(h_val):
            with self._cb_lock:
                self._retiredRecvCBacks.clear()
                self._retiredStatusCBacks.clear()
        return res

    def is_running(self)->bool:
        h = self.hClient_
        if not h:
            return False
        return bool(lib_.lnr_is_running(h))

    def advertise_addr(self):
        """Configured advertise string; ``None`` if never set / cleared."""
        raw = lib_.lnr_advertise_addr(self.hClient_)
        return raw.decode("utf-8") if raw else None

    def bound_listen_addr(self):
        """Last successful bind address (kept after ``stop``); ``None`` if never run."""
        raw = lib_.lnr_bound_listen_addr(self.hClient_)
        return raw.decode("utf-8") if raw else None

    def published_addr(self):
        """Catalog address while registered; ``None`` after ``stop``."""
        raw = lib_.lnr_published_addr(self.hClient_)
        return raw.decode("utf-8") if raw else None

    def send_to(self, to_topic: str, data: Union[bytes, bytearray], at_least_once_delivery: bool = True) -> bool:
        """``data``: ``bytes``, ``bytearray``, or buffer object. ``at_least_once_delivery``: same as C API; default ``True``. Use ``False`` for isolated per-process SQLite."""
        c_to_topic = to_topic.encode("utf-8")
        c_at_least_once_delivery = ctypes.c_bool(at_least_once_delivery)
        c_dlen = ctypes.c_size_t(len(data))
        c_data = data if isinstance(data, bytes) else (ctypes.c_char * len(data)).from_buffer_copy(data)
        return bool(lib_.lnr_send_to(self.hClient_, c_to_topic, c_data, c_dlen, c_at_least_once_delivery))
    
    def send_all(self, to_topic: str, data: Union[bytes, bytearray], at_least_once_delivery: bool = True) -> bool:
        """Same payload and third-argument semantics as :meth:`send_to`."""
        c_to_topic = to_topic.encode("utf-8")
        c_at_least_once_delivery = ctypes.c_bool(at_least_once_delivery)
        c_dlen = ctypes.c_size_t(len(data))
        c_data = data if isinstance(data, bytes) else (ctypes.c_char * len(data)).from_buffer_copy(data)
        return bool(lib_.lnr_send_all(self.hClient_, c_to_topic, c_data, c_dlen, c_at_least_once_delivery))
    
    def subscribe(self, to_topic: str)->bool:
        return bool(lib_.lnr_subscribe(self.hClient_, to_topic.encode("utf-8")))
    
    def unsubscribe(self, to_topic: str)->bool:
        return bool(lib_.lnr_unsubscribe(self.hClient_, to_topic.encode("utf-8")))
    
    def refresh_address_topic(self, to_topic: str)->bool:
        return bool(lib_.lnr_refresh_address_topic(self.hClient_, to_topic.encode("utf-8")))
    
    def clear_stored_messages(self)->bool:
        return bool(lib_.lnr_clear_stored_messages(self.hClient_))
    
    def clear_addresses_of_topic(self)->bool:
        return bool(lib_.lnr_clear_addresses_of_topic(self.hClient_))
    
    def close(self):
        """Stop the client and free its handle.

        Do not call concurrently with other methods of the same client: the library
        refuses the delete inside a user callback and while another call on the handle is in
        flight. In both cases the client is stopped before ``close()`` returns, and the handle
        (with its callbacks) is released by a later ``close()`` of any client.
        """
        lock = getattr(self, "_cb_lock", None)
        if lock is not None:
            with lock:
                h = getattr(self, "hClient_", None)
                self.hClient_ = None
                recv_cb = getattr(self, "recvCBack_", None)
                status_cb = getattr(self, "statusCBack_", None)
                retired_recv = list(getattr(self, "_retiredRecvCBacks", ()))
                retired_status = list(getattr(self, "_retiredStatusCBacks", ()))
                self.recvCBack_ = None
                self.statusCBack_ = None
                if hasattr(self, "_retiredRecvCBacks"):
                    self._retiredRecvCBacks.clear()
                if hasattr(self, "_retiredStatusCBacks"):
                    self._retiredStatusCBacks.clear()
        else:
            h = getattr(self, "hClient_", None)
            self.hClient_ = None
            recv_cb = getattr(self, "recvCBack_", None)
            status_cb = getattr(self, "statusCBack_", None)
            retired_recv = list(getattr(self, "_retiredRecvCBacks", ()))
            retired_status = list(getattr(self, "_retiredStatusCBacks", ()))
            self.recvCBack_ = None
            self.statusCBack_ = None
        if h and lib_ is not None:
            h_val = h.value if isinstance(h, ctypes.c_void_p) else h
            # The library refuses lnr_delete_client inside a user callback and while another call
            # on the handle is in flight. Either way the client must not outlive close(): stop it
            # now (allowed in both cases) and delete the handle once the library accepts.
            if _cb_is_active(h_val) or not lib_.lnr_delete_client(h):
                try:
                    lib_.lnr_stop(h)
                except Exception:
                    pass
                with _live_lock:
                    _deferred_handles.append((h, recv_cb, status_cb, retired_recv, retired_status))
                return
        _drain_deferred_handles()
