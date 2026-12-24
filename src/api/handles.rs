use super::*;

/// Live FFI handles, keyed by address. An address is in the set from
/// `register_live_client` until `lnr_delete_client` takes it, so a lookup that
/// succeeds never points to freed memory.
pub(super) fn live_clients() -> &'static Mutex<std::collections::HashSet<usize>> {
    static LIVE_CLIENTS: OnceLock<Mutex<std::collections::HashSet<usize>>> = OnceLock::new();
    LIVE_CLIENTS.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

pub(super) fn register_live_client(c: Client) -> *mut Client {
    let ptr = c.into_raw();
    live_clients()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(ptr as usize);
    ptr
}

/// Borrowed live handle for one FFI call. Counts as an in-flight call until dropped.
pub(super) struct LiveClient<'a>(&'a client::ClientRepr);

impl std::ops::Deref for LiveClient<'_> {
    type Target = client::ClientRepr;

    fn deref(&self) -> &client::ClientRepr {
        self.0
    }
}

impl Drop for LiveClient<'_> {
    fn drop(&mut self) {
        self.0.leave_ffi_call();
    }
}

/// Borrows a live handle for the duration of one FFI call.
///
/// The handle is not freed while the returned guard is alive: `lnr_delete_client`
/// refuses while any call is in flight, and it is refused inside user callbacks.
pub(super) fn get_live_client(ptr: *mut Client) -> Option<LiveClient<'static>> {
    if ptr.is_null() {
        print_error!("client was not created");
        return None;
    }
    let live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    if !live.contains(&(ptr as usize)) {
        return None;
    }
    // SAFETY: the address is still registered, so the `Client` behind it has not been freed.
    let repr = unsafe { client::Client::repr(ptr) };
    // Under the registry lock: a delete that takes the handle afterwards sees this call.
    repr.enter_ffi_call();
    Some(LiveClient(repr))
}

/// The state behind a live handle.
///
/// # Safety
/// `ptr` must be a live handle — registered and not yet taken — and stay so while the
/// returned reference is used.
pub(super) unsafe fn client_repr<'a>(ptr: *const Client) -> &'a client::ClientRepr {
    // SAFETY: the caller guarantees the pointee is alive; only a shared reference is formed.
    unsafe { client::Client::repr(ptr) }
}

/// Outcome of [`take_live_client`].
pub(super) enum TakeLive {
    /// The handle is unregistered and owned by the caller.
    Taken(Box<Client>),
    /// At least one FFI call on the handle has not returned; the handle stays registered.
    Busy(LiveClient<'static>),
    /// Null, already deleted or unknown.
    Unknown,
}

pub(super) fn take_live_client(ptr: *mut Client) -> TakeLive {
    if ptr.is_null() {
        return TakeLive::Unknown;
    }
    let mut live = live_clients().lock().unwrap_or_else(|e| e.into_inner());
    if !live.contains(&(ptr as usize)) {
        return TakeLive::Unknown;
    }
    // SAFETY: the address is still registered, so the `Client` behind it has not been freed.
    let repr = unsafe { client::Client::repr(ptr) };
    if repr.in_flight_calls() != 0 {
        repr.enter_ffi_call();
        return TakeLive::Busy(LiveClient(repr));
    }
    live.remove(&(ptr as usize));
    // SAFETY: the address was registered by `register_live_client` and is taken here exactly once.
    TakeLive::Taken(unsafe { client::Client::from_raw(ptr) })
}

pub(super) fn cstring_or_empty(s: &str) -> CString {
    CString::new(s).unwrap_or_else(|_| CString::new("").unwrap_or_default())
}

pub(super) fn panic_payload_str(payload: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    }
}

/// Calls of this library in flight on all threads, one per [`ffi_catch`] / [`ffi_catch_client`].
static CALLS_IN_FLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub(super) fn calls_in_flight() -> usize {
    CALLS_IN_FLIGHT.load(std::sync::atomic::Ordering::SeqCst)
}

/// Counts the current call in [`CALLS_IN_FLIGHT`] until dropped, on return and on unwind.
struct CallInFlight;

impl CallInFlight {
    fn enter() -> Self {
        CALLS_IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self
    }
}

impl Drop for CallInFlight {
    fn drop(&mut self) {
        CALLS_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

pub(super) fn ffi_catch<T, F: FnOnce() -> T>(op: &str, default: T, f: F) -> T {
    let _call = CallInFlight::enter();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(payload) => {
            let msg = panic_payload_str(payload.as_ref());
            print_error!(&format!("{op}: panicked: {msg}"));
            default
        }
    }
}

pub(super) unsafe fn ffi_catch_client<T, F: FnOnce() -> T>(
    op: &str,
    client: *mut Client,
    default: T,
    f: F,
) -> T {
    let _call = CallInFlight::enter();
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(payload) => {
            let msg = panic_payload_str(payload.as_ref());
            let detail = format!("{op}: panicked: {msg}");
            print_error!(&detail);
            if let Some(c) = get_live_client(client) {
                c.set_panic_error(&detail);
            }
            default
        }
    }
}
