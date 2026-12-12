// Copyright 2025 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `kafka_admin_ListOffsetsOptions_t`: `org.apache.kafka.clients.admin.ListOffsetsOptions`
//! (CLAUDE.md §4).
//!
//! Rust's fluent setters take `self` by value and return it; C mutates the
//! handle in place, so `set_x(self, x)` on the handle is Java's
//! `options.x(x)` with the result stored back. The isolation level is a
//! borrowed `kafka_common_IsolationLevel_t` singleton both ways.

use crate::admin::ListOffsetsOptions;
use crate::ffi::common::isolation_level::{self as isolation_level_ffi, kafka_common_IsolationLevel_t};
use crate::ffi::ffi_guard;
use crate::ffi::precondition::{require_mut, require_ref};

/// Opaque handle to a [`ListOffsetsOptions`], owned by the caller and freed
/// with [`kafka_admin_ListOffsetsOptions_destroy`].
#[repr(C)]
pub struct kafka_admin_ListOffsetsOptions_t {
    _private: [u8; 0],
}

/// The options behind a handle.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, during which no
/// setter runs on it.
pub(crate) unsafe fn list_offsets_options_ref<'a>(
    options: *const kafka_admin_ListOffsetsOptions_t,
    param: &'static str,
) -> &'a ListOffsetsOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`,
    // during which no setter runs on it. Every `kafka_admin_ListOffsetsOptions_t` is the
    // `Box::into_raw` of a `Box<ListOffsetsOptions>` (`boxed`), so the shared reference is to a
    // live `ListOffsetsOptions` that nothing mutates while it is used.
    unsafe { require_ref::<_, ListOffsetsOptions>(options, param) }
}

/// Mutable access to the options behind a handle, for the in-place setters.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, to which no other
/// reference is live meanwhile.
unsafe fn options_mut<'a>(
    options: *mut kafka_admin_ListOffsetsOptions_t,
    param: &'static str,
) -> &'a mut ListOffsetsOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`, to
    // which no other reference is live meanwhile. Every `kafka_admin_ListOffsetsOptions_t` is the
    // `Box::into_raw` of a `Box<ListOffsetsOptions>` (`boxed`), so the exclusive reference is to a
    // live `ListOffsetsOptions`.
    unsafe { require_mut::<_, ListOffsetsOptions>(options, param) }
}

fn boxed(options: ListOffsetsOptions) -> *mut kafka_admin_ListOffsetsOptions_t {
    Box::into_raw(Box::new(options)) as *mut kafka_admin_ListOffsetsOptions_t
}

/// `new ListOffsetsOptions()`: `READ_UNCOMMITTED`, with the client's default API timeout.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with `kafka_admin_ListOffsetsOptions_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_ListOffsetsOptions_new() -> *mut kafka_admin_ListOffsetsOptions_t {
    boxed(ListOffsetsOptions::new())
}

/// Creates options for `kafka_admin_Admin_list_offsets_with_options` with the given isolation
/// level.
///
/// # Parameters
///
/// - `isolation_level` - the isolation level of the offsets to list.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `isolation_level` must be a `kafka_common_IsolationLevel_t` singleton, borrowed for the call.
/// The handle is owned by the caller, freed with `kafka_admin_ListOffsetsOptions_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListOffsetsOptions_with_isolation_level(
    isolation_level: *const kafka_common_IsolationLevel_t,
) -> *mut kafka_admin_ListOffsetsOptions_t {
    // SAFETY: Per this function's `# Safety`, `isolation_level` is a
    // `kafka_common_IsolationLevel_t` singleton, which `isolation_level_ffi::value_of` requires.
    boxed(ListOffsetsOptions::with_isolation_level(unsafe {
        isolation_level_ffi::value_of(isolation_level, "isolation_level")
    }))
}

/// Set the timeout in milliseconds for this operation or `-1` if the default API timeout for the
/// AdminClient should be used.
///
/// # Parameters
///
/// - `timeout_ms` - the timeout in milliseconds; any negative value stands for Java's `null`, the
///   default API timeout.
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListOffsetsOptions_set_timeout_ms(
    self_: *mut kafka_admin_ListOffsetsOptions_t,
    timeout_ms: i32,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while `options` is used, as `options_mut`
    // requires.
    let options = unsafe { options_mut(self_, "self_") };
    *options = std::mem::take(options).set_timeout_ms((timeout_ms >= 0).then_some(timeout_ms));
}

/// The timeout in milliseconds for this operation or `-1` if the default API timeout for the
/// AdminClient should be used.
///
/// # Returns
///
/// The timeout in milliseconds, or `-1` for the default API timeout.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListOffsetsOptions_timeout_ms(
    self_: *const kafka_admin_ListOffsetsOptions_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `list_offsets_options_ref` requires.
    unsafe { list_offsets_options_ref(self_, "self_") }.timeout_ms().unwrap_or(-1)
}

/// Returns the isolation level of the offsets to list.
///
/// # Returns
///
/// The isolation level of the offsets to list.
///
/// # Safety
///
/// `self_` must be a live handle. The returned `kafka_common_IsolationLevel_t` is a singleton,
/// never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListOffsetsOptions_isolation_level(
    self_: *const kafka_admin_ListOffsetsOptions_t,
) -> *const kafka_common_IsolationLevel_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `list_offsets_options_ref` requires.
    isolation_level_ffi::singleton(unsafe { list_offsets_options_ref(self_, "self_") }.isolation_level())
}

/// Frees a handle returned by this module; a no-op on `NULL`.
///
/// # Safety
///
/// `self_` must be `NULL` or a handle not yet destroyed, that no other call
/// uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListOffsetsOptions_destroy(self_: *mut kafka_admin_ListOffsetsOptions_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every `kafka_admin_ListOffsetsOptions_t` is the `Box::into_raw` of a
        // `Box<ListOffsetsOptions>` (`boxed`), so `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut ListOffsetsOptions) });
    }
}
