use super::*;

pub(super) type UCback = Box<dyn FnMut(&str, &str, &[u8]) + Send>;
pub(super) type StatusUCback = Box<dyn FnMut(i32, &str, &str, &str) + Send>;
pub(super) struct LinerCallbacks {
    pub(super) recv: Mutex<Option<UCback>>,
    pub(super) status: Mutex<Option<StatusUCback>>,
}

pub(super) extern "C" fn cb_(to: *const i8, from: *const i8,  data: *const u8, dsize: usize, udata: *mut libc::c_void){
    ffi_catch("cb_", (), || unsafe {
        if let Some(cbs) = udata.cast::<LinerCallbacks>().as_ref(){
            let mut guard = cbs.recv.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ucback) = guard.as_mut(){
                let Ok(to) = CStr::from_ptr(to).to_str() else { return; };
                let Ok(from) = CStr::from_ptr(from).to_str() else { return; };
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
            let mut guard = cbs.status.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cb) = guard.as_mut() {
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
pub(crate) type UCbackIntern = extern "C" fn(to: *const i8, from: *const i8, data: *const u8, dsize: usize, udata: *mut libc::c_void);

unsafe impl Send for UData {}

impl UData {
    pub fn new(ptr: *mut libc::c_void) -> Self {
        UData(ptr)
    }

    pub fn null() -> Self {
        UData(std::ptr::null_mut())
    }
}

/// Set or clear the status / background-error callback.
///
/// Peer events (`LNR_PEER_*`) are delivered only for topics this client has previously
/// sent to, subscribed to, or refreshed via `lnr_refresh_address_topic`.
/// Local `LNR_SENDER_ROUTE_LOST` / `LNR_SENDER_SEND_ERROR` / `LNR_SENDER_STORE_ERROR` and
/// `LNR_LISTENER_STORE_ERROR` are not filtered that way.
///
/// Pass `cb == NULL` to clear. Safe before or after `lnr_run`. While the status callback of
/// this client is still running on another thread: `FALSE`, `LNR_ERR_BUSY`, nothing changes —
/// retry once it returned: only then may the memory `udata` points to be freed.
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
        // `client` is this call's own guard: more than one means another call is in flight.
        if client.in_flight_calls() > 1 {
            client.set_ffi_busy(
                "lnr_set_status_cb: another call on this client is still in flight; retry after it returns",
            );
            return false;
        }
        // `false` is the answer of the client: its callback may run on another thread.
        client.set_status_cb(cb, UData(udata))
    })
}

pub type LogCbackC = Option<extern "C" fn(message: *const i8, udata: *mut libc::c_void)>;
pub type AddrCbackC =
    Option<extern "C" fn(addr: *const i8, unique_name: *const i8, udata: *mut libc::c_void)>;

/// Set or clear the global log callback. Pass `NULL` to restore stderr.
///
/// Inside a user callback: `FALSE`, nothing changes, the refusal is logged. While any other
/// call of this library is in flight on any thread: `FALSE`, nothing changes, the refusal is
/// logged — retry after that call returns. While the log callback is still running on another
/// thread, its queue drained included: `FALSE`, nothing changes, not logged — retry once it
/// returned: only then may the memory `udata` points to be freed. The call has no handle for
/// `LNR_ERR_*`: its answer is the returned value alone.
///
/// # Safety
#[no_mangle]
pub unsafe extern "C" fn lnr_set_log_cb(cb: LogCbackC, udata: *mut libc::c_void) -> bool {
    ffi_catch("lnr_set_log_cb", false, || {
        // This call is counted too: more than one means another call is in flight.
        if crate::status::in_user_callback() {
            print_error!("lnr_set_log_cb is not allowed inside a user callback");
            return false;
        }
        if calls_in_flight() > 1 {
            print_error!("lnr_set_log_cb: another call of the library is still in flight; retry after it returns");
            return false;
        }
        set_log_cb(cb, UData(udata))
    })
}
