//! C API of the broker and the Rust wrapper over an FFI handle.

mod callbacks;
mod ffi;
mod handles;
mod liner;

use crate::client;
use crate::client::Client;
use crate::error::ErrorCode;
use crate::log::set_log_cb;
use crate::print_error;
use crate::settings;
use crate::status::StatusCbackIntern;
use std::ffi::CStr;
use std::ffi::CString;
use std::sync::{Mutex, OnceLock};

pub(crate) use self::callbacks::UCbackIntern;
use self::handles::*;
pub use self::{callbacks::*, ffi::*};
pub use self::liner::Liner;

#[cfg(test)]
mod tests;
