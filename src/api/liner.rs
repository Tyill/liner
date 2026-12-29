use super::*;

pub struct Liner {
    pub(super) hclient: *mut Client,
    pub(super) callbacks: Box<LinerCallbacks>,
}

impl Liner {
    /// Creates a client backed by **Redis** (`redis_path` is a Redis URL, e.g. `redis://127.0.0.1/`).
    #[cfg(feature = "redis")]
    pub fn new(unique_name: &str, topic: &str, localhost: &str, redis_path: &str) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let dbpath = cstring_or_empty(redis_path);
            let localhost = cstring_or_empty(localhost);
            let topic_client = cstring_or_empty(topic);
            let hclient = lnr_new_client_redis(
                unique.as_ptr(),
                topic_client.as_ptr(),
                localhost.as_ptr(),
                dbpath.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    /// Creates a client backed by **SQLite** (`sqlite_path` is the database file path).
    /// Peers on other database files are added with [`Liner::add_peer_addr`] before `run`
    /// (peers sharing the file come from the store).
    #[cfg(feature = "sqlite")]
    pub fn new_sqlite(unique_name: &str, topic: &str, localhost: &str, sqlite_path: &str) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let path = cstring_or_empty(sqlite_path);
            let localhost = cstring_or_empty(localhost);
            let topic_c = cstring_or_empty(topic);
            let hclient = lnr_new_client_sqlite(
                unique.as_ptr(),
                topic_c.as_ptr(),
                localhost.as_ptr(),
                path.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    /// Creates a client backed by **PostgreSQL** (requires library built with feature **`postgres`**).
    #[cfg(feature = "postgres")]
    pub fn new_postgres(
        unique_name: &str,
        topic: &str,
        localhost: &str,
        postgres_url: &str,
    ) -> Liner {
        unsafe {
            let unique = cstring_or_empty(unique_name);
            let url = cstring_or_empty(postgres_url);
            let localhost = cstring_or_empty(localhost);
            let topic_c = cstring_or_empty(topic);
            let hclient = lnr_new_client_postgres(
                unique.as_ptr(),
                topic_c.as_ptr(),
                localhost.as_ptr(),
                url.as_ptr(),
            );
            Self::from_raw_handle(hclient)
        }
    }

    fn from_raw_handle(hclient: *mut Client) -> Self {
        if hclient.is_null() {
            panic!("error create client");
        }
        Self {
            hclient,
            callbacks: Box::new(LinerCallbacks {
                recv: std::cell::UnsafeCell::new(None),
                status: std::cell::UnsafeCell::new(None),
            }),
        }
    }

    /// Register a status / background-error callback once before the first `run` (init-only).
    /// Peer events are filtered to topics this client has sent to, subscribed to, or refreshed.
    ///
    /// Passing `None`, calling again after a successful call, calling during or after the first
    /// `run` (including after `stop`), or calling from inside a callback returns `false` with
    /// `LNR_ERR_INVALID_ARG` and leaves the current callback unchanged.
    #[allow(clippy::type_complexity)]
    pub fn set_status_callback(
        &mut self,
        cb: Option<Box<dyn FnMut(i32, &str, &str, &str) + Send>>,
    ) -> bool {
        // FFI first: inside a callback or after the first `run` it is refused there, and
        // `status_cb_` reads the `UnsafeCell` without a lock (serialized by `in_status_cb`).
        let installed = unsafe {
            if cb.is_some() {
                let ud = (&*self.callbacks as *const LinerCallbacks) as *mut libc::c_void;
                lnr_set_status_cb(self.hclient, Some(status_cb_), ud)
            } else {
                lnr_set_status_cb(self.hclient, None, std::ptr::null_mut())
            }
        };
        if installed {
            // SAFETY: `installed` is true only before the first `run()` (no worker threads
            // exist yet), and `&mut self` prevents concurrent calls on `Liner`.
            unsafe {
                *self.callbacks.status.get() = cb;
            }
        }
        installed
    }

    pub fn last_error_code(&self) -> i32 {
        unsafe { lnr_last_error_code(self.hclient) }
    }

    pub fn last_error_message(&self) -> String {
        get_live_client(self.hclient)
            .map(|c| c.last_error_message())
            .unwrap_or_default()
    }

    pub fn version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    #[allow(clippy::not_unsafe_ptr_arg_deref)]
    pub fn set_log_callback(
        cb: Option<extern "C" fn(*const i8, *mut libc::c_void)>,
        udata: *mut libc::c_void,
    ) -> bool {
        unsafe { lnr_set_log_cb(cb, udata) }
    }

    pub fn set_max_message_size(bytes: usize) -> bool {
        unsafe { lnr_set_max_message_size(bytes) }
    }

    pub fn max_message_size() -> usize {
        unsafe { lnr_get_max_message_size() }
    }

    pub fn set_compress_threshold(bytes: usize) -> bool {
        unsafe { lnr_set_compress_threshold(bytes) }
    }

    pub fn compress_threshold() -> usize {
        unsafe { lnr_get_compress_threshold() }
    }

    pub fn set_max_send_queue(n: usize) -> bool {
        unsafe { lnr_set_max_send_queue(n) }
    }

    pub fn max_send_queue() -> usize {
        unsafe { lnr_get_max_send_queue() }
    }

    pub fn list_addresses(&mut self, topic: &str) -> Option<Vec<(String, String)>> {
        get_live_client(self.hclient).and_then(|client| client.list_addresses(topic))
    }

    pub fn pending_count(&mut self) -> Option<u64> {
        get_live_client(self.hclient).and_then(|client| client.pending_count())
    }

    pub fn pending_by_peer(&mut self) -> Option<Vec<(String, String, String, u64)>> {
        get_live_client(self.hclient).and_then(|client| client.pending_by_peer())
    }

    /// Address published to the store instead of the bind string. `None` clears.
    pub fn set_advertise_addr(&mut self, addr: Option<&str>) -> bool {
        unsafe {
            match addr {
                None => lnr_set_advertise_addr(self.hclient, std::ptr::null()),
                Some(s) => {
                    let c = cstring_or_empty(s);
                    lnr_set_advertise_addr(self.hclient, c.as_ptr())
                }
            }
        }
    }

    /// Add the address (`host:port`) of a peer kept in another database (isolated SQLite
    /// files). Call before `run`: a send or a refresh that finds no known address for a topic greets
    /// the peer with hello, and its topics become routable.
    pub fn add_peer_addr(&self, addr: &str) -> bool {
        unsafe {
            let c = cstring_or_empty(addr);
            lnr_add_peer_addr(self.hclient, c.as_ptr())
        }
    }

    /// Remove a peer address saved by [`Liner::add_peer_addr`]. Allowed before `run()` only.
    /// Returns whether the address was saved.
    pub fn del_peer_addr(&self, addr: &str) -> bool {
        unsafe {
            let c = cstring_or_empty(addr);
            lnr_del_peer_addr(self.hclient, c.as_ptr())
        }
    }

    /// Peer addresses saved by [`Liner::add_peer_addr`] for this client's `unique_name`
    /// in any process. `None` when the store fails or the client is deleted.
    pub fn list_peer_addrs(&mut self) -> Option<Vec<String>> {
        get_live_client(self.hclient).and_then(|client| client.list_peer_addrs())
    }

    /// Stops the client.
    ///
    /// Inside a user callback (`receive` / status callback, log callback) returns `false`
    /// with `LNR_ERR_INVALID_ARG` and changes nothing: like `lnr_delete_client` and
    /// `lnr_set_status_cb`, the stop is not allowed there — call it outside any callback.
    ///
    /// While another call on the handle is in flight returns `false` with `LNR_ERR_BUSY` and
    /// changes nothing: [`Liner::stop`] takes `&mut self`, so this needs a call made through
    /// the C API on the same handle.
    pub fn stop(&mut self) -> bool {
        unsafe { lnr_stop(self.hclient) }
    }

    pub fn is_running(&self) -> bool {
        unsafe { lnr_is_running(self.hclient) }
    }

    /// Start the client and register the receive callback.
    ///
    /// Calling `run` again while the client is started or stopping does not replace the
    /// receive callback (when `state.is_run` is `true`, it returns `true` and keeps the
    /// existing callback unchanged).
    pub fn run(&mut self, ucback: UCback) -> bool {
        unsafe {
            let ud = (&*self.callbacks as *const LinerCallbacks) as *mut libc::c_void;
            // Check under `state` lock rather than `is_running()`: if `sender_thread` or
            // `stream_thread` dies, `is_running()` turns `false` while `receive_thread` is
            // still alive and calling `cb_`.
            let (live, active) = ffi_catch_client("lnr_run", self.hclient, (false, true), || {
                let Some(client) = get_live_client(self.hclient) else {
                    return (false, true);
                };
                (true, client.is_run_or_stopping())
            });
            if !live {
                return false;
            }
            if active {
                return lnr_run(self.hclient, Some(cb_), ud);
            }
            // SAFETY: `!active` means `state.is_run == false`, `state.stopping == false`, and
            // `state.listener.is_none()`, so no receive thread is running, and `&mut self`
            // prevents concurrent calls on `Liner`.
            *self.callbacks.recv.get() = Some(ucback);
            lnr_run(self.hclient, Some(cb_), ud)
        }
    }
    /// Send to a single peer subscribed on `topic`. `at_least_once_delivery` matches C `lnr_send_to`
    /// (persist / retry semantics; use `false` when peers use different SQLite files — see `docs/using-sqlite.md`).
    pub fn send_to(&mut self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        self.send_through("lnr_send_to", false, topic, data, at_least_once_delivery)
    }
    /// Broadcast to all peers on `topic`. Same `at_least_once_delivery` semantics as [`Liner::send_to`].
    pub fn send_all(&mut self, topic: &str, data: &[u8], at_least_once_delivery: bool) -> bool {
        self.send_through("lnr_send_all", true, topic, data, at_least_once_delivery)
    }
    /// Body of [`Self::send_to`] and [`Self::send_all`]: what `lnr_send_to` / `lnr_send_all` do
    /// around `ClientRepr::send_to` / `send_all` (live handle, last error, panics), called on
    /// the handle directly — the topic is neither copied into a `CString` nor scanned back.
    fn send_through(
        &mut self,
        op: &str,
        all: bool,
        topic: &str,
        data: &[u8],
        at_least_once_delivery: bool,
    ) -> bool {
        // SAFETY: `hclient` is a handle this `Liner` owns: created by a C constructor, deleted
        // only by the `Drop` of the wrapper.
        unsafe {
            ffi_catch_client(op, self.hclient, false, || {
                let Some(client) = get_live_client(self.hclient) else {
                    return false;
                };
                // Through the C entry point an interior NUL made the topic an empty one: same refusal.
                let topic = if topic.contains('\0') { "" } else { topic };
                if all {
                    client.send_all(topic, data, at_least_once_delivery)
                } else {
                    client.send_to(topic, data, at_least_once_delivery)
                }
            })
        }
    }
    pub fn subscribe(&mut self, topic: &str) -> bool {
        unsafe {
            let topic = cstring_or_empty(topic);
            lnr_subscribe(self.hclient, topic.as_ptr())
        }
    }
    pub fn unsubscribe(&mut self, topic: &str) -> bool {
        unsafe {
            let topic = cstring_or_empty(topic);
            lnr_unsubscribe(self.hclient, topic.as_ptr())
        }
    }
    pub fn refresh_address_topic(&mut self, topic: &str) -> bool {
        unsafe {
            let topic = cstring_or_empty(topic);
            lnr_refresh_address_topic(self.hclient, topic.as_ptr())
        }
    }
    pub fn clear_stored_messages(&mut self) -> bool {
        unsafe { lnr_clear_stored_messages(self.hclient) }
    }
    pub fn clear_addresses_of_topic(&mut self) -> bool {
        unsafe { lnr_clear_addresses_of_topic(self.hclient) }
    }

    /// After a successful [`Liner::run`], the resolved bind address (e.g. when `localhost` used port `0`).
    /// Kept after [`Liner::stop`]. `None` for a deleted client.
    pub fn bound_listen_addr(&self) -> Option<String> {
        get_live_client(self.hclient).and_then(|client| client.bound_listen_addr())
    }

    /// Catalog address while registered; `None` after stop.
    pub fn published_addr(&self) -> Option<String> {
        get_live_client(self.hclient).and_then(|client| client.published_addr())
    }

    pub fn advertise_addr(&self) -> Option<String> {
        get_live_client(self.hclient).and_then(|client| client.advertise_addr())
    }
}

impl Drop for Liner {
    /// Deletes the client. Like `lnr_delete_client`, this is refused inside a user callback:
    /// dropping a `Liner` from its own `receive` / status callback is **not supported** — keep it
    /// alive until the callback returns (e.g. `stop` it and drop it elsewhere).
    ///
    /// On a refusal the client stays alive with trampolines pointing at `self.callbacks`, so
    /// the callbacks are leaked rather than freed under it.
    fn drop(&mut self) {
        unsafe {
            if lnr_delete_client(self.hclient) {
                return;
            }
            lnr_stop(self.hclient);
            let fresh = Box::new(LinerCallbacks {
                recv: std::cell::UnsafeCell::new(None),
                status: std::cell::UnsafeCell::new(None),
            });
            std::mem::forget(std::mem::replace(&mut self.callbacks, fresh));
        }
    }
}
