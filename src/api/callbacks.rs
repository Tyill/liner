use super::*;

pub(super) type UCback = Box<dyn FnMut(&str, &str, &[u8]) + Send>;
pub(super) type StatusUCback = Box<dyn FnMut(i32, &str, &str, &str) + Send>;
pub(super) struct LinerCallbacks {
    pub(super) recv: std::cell::UnsafeCell<Option<UCback>>,
    pub(super) status: std::cell::UnsafeCell<Option<StatusUCback>>,
}

pub(super) extern "C" fn cb_(
    to: *const i8,
    from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
) {
    ffi_catch("cb_", (), || unsafe {
        if let Some(cbs) = udata.cast::<LinerCallbacks>().as_ref() {
            // SAFETY: `recv` is written only in `Liner::run(&mut self)` while not running,
            // and `Liner::stop` / `Drop` joins the receive thread before any overwrite or free.
            // Only the single receive thread invokes `cb_`, and `ffi_catch` prevents unwind.
            if let Some(ucback) = (*cbs.recv.get()).as_mut() {
                let Ok(to) = CStr::from_ptr(to).to_str() else {
                    return;
                };
                let Ok(from) = CStr::from_ptr(from).to_str() else {
                    return;
                };
                (ucback)(to, from, std::slice::from_raw_parts(data, dsize));
            }
        }
    });
}

pub(super) extern "C" fn status_cb_(
    kind: i32,
    topic: *const i8,
    peer: *const i8,
    message: *const i8,
    udata: *mut libc::c_void,
) {
    ffi_catch("status_cb_", (), || unsafe {
        if let Some(cbs) = udata.cast::<LinerCallbacks>().as_ref() {
            // SAFETY: `status` is written only once in `Liner::set_status_callback(&mut self)`
            // before the first `run()` (no worker threads exist yet). `StatusEmitterShared`
            // serializes invocations with `Acquire`/`Release` on `in_status_cb` and blocks
            // same-thread re-entrancy.
            if let Some(cb) = (*cbs.status.get()).as_mut() {
                let topic = if topic.is_null() {
                    ""
                } else {
                    CStr::from_ptr(topic).to_str().unwrap_or("")
                };
                let peer = if peer.is_null() {
                    ""
                } else {
                    CStr::from_ptr(peer).to_str().unwrap_or("")
                };
                let message = if message.is_null() {
                    ""
                } else {
                    CStr::from_ptr(message).to_str().unwrap_or("")
                };
                (cb)(kind, topic, peer, message);
            }
        }
    });
}
pub struct UData(pub(crate) *mut libc::c_void);
pub(crate) type UCbackIntern = extern "C" fn(
    to: *const i8,
    from: *const i8,
    data: *const u8,
    dsize: usize,
    udata: *mut libc::c_void,
);

unsafe impl Send for UData {}

impl UData {
    pub fn new(ptr: *mut libc::c_void) -> Self {
        UData(ptr)
    }

    pub fn null() -> Self {
        UData(std::ptr::null_mut())
    }
}

/// Set the status / background-error callback once before the first `lnr_run` (init-only).
///
/// Peer events (`LNR_PEER_*`) are delivered only for topics this client has previously
/// sent to, subscribed to, or refreshed via `lnr_refresh_address_topic`.
/// Local `LNR_SENDER_ROUTE_LOST` / `LNR_SENDER_SEND_ERROR` / `LNR_SENDER_STORE_ERROR` and
/// `LNR_LISTENER_STORE_ERROR` are not filtered that way.
///
/// `cb == NULL`, repeat calls, calls during or after the first `lnr_run` (including after
/// `lnr_stop`), and calls inside a user callback return `FALSE` with `LNR_ERR_INVALID_ARG`
/// and leave the slot unchanged.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_status_cb(
    client: *mut Client,
    cb: Option<StatusCbackIntern>,
    udata: *mut libc::c_void,
) -> bool {
    ffi_catch_client("lnr_set_status_cb", client, false, || {
        let Some(client) = get_live_client(client) else {
            return false;
        };
        if crate::status::in_user_callback() {
            client.set_ffi_invalid_arg("lnr_set_status_cb is not allowed inside a user callback");
            return false;
        }
        client.set_status_cb(cb, UData(udata))
    })
}

pub type LogCbackC = Option<extern "C" fn(message: *const i8, udata: *mut libc::c_void)>;
pub type AddrCbackC =
    Option<extern "C" fn(addr: *const i8, unique_name: *const i8, udata: *mut libc::c_void)>;

/// Set the global log callback once (init-only).
///
/// `cb == NULL` and subsequent calls return `FALSE`, log the refusal and keep the current sink
/// (stderr if unset). Inside a user callback: `FALSE`, nothing changes, the refusal is logged.
/// Once installed, `cb` stays active and `udata` must remain valid until the process exits.
/// The callback is serialized across threads (queued lines drained by the active thread).
/// The call has no handle for `LNR_ERR_*`: its answer is the returned value alone.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_log_cb(cb: LogCbackC, udata: *mut libc::c_void) -> bool {
    ffi_catch("lnr_set_log_cb", false, || {
        if crate::status::in_user_callback() {
            print_error!("lnr_set_log_cb is not allowed inside a user callback");
            return false;
        }
        set_log_cb(cb, UData(udata))
    })
}
