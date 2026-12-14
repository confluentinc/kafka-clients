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

//! `kafka_admin_ListTopicsOptions_t`: `org.apache.kafka.clients.admin.ListTopicsOptions`
//! (CLAUDE.md §4).
//!
//! Rust's fluent setters take `self` by value and return it; C mutates the
//! handle in place, so `set_x(self, x)` on the handle is Java's
//! `options.x(x)` with the result stored back.

use crate::ffi::precondition::{require_mut, require_ref};
use std::ffi::c_char;

use crate::admin::ListTopicsOptions;
use crate::ffi::ffi_guard;
use crate::ffi::util::into_c_string;

/// Opaque handle to a [`ListTopicsOptions`], owned by the caller and freed with
/// [`kafka_admin_ListTopicsOptions_destroy`].
#[repr(C)]
pub struct kafka_admin_ListTopicsOptions_t {
    _private: [u8; 0],
}

/// The options behind a handle.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, during which no
/// setter runs on it.
pub(crate) unsafe fn list_topics_options_ref<'a>(
    options: *const kafka_admin_ListTopicsOptions_t,
    param: &'static str,
) -> &'a ListTopicsOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`,
    // during which no setter runs on it. Every `kafka_admin_ListTopicsOptions_t` is the
    // `Box::into_raw` of a `Box<ListTopicsOptions>` (`boxed`), so the shared reference is to a live
    // `ListTopicsOptions` that nothing mutates while it is used.
    unsafe { require_ref::<_, ListTopicsOptions>(options, param) }
}

/// Mutable access to the options behind a handle, for the in-place setters.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, to which no other
/// reference is live meanwhile.
unsafe fn options_mut<'a>(
    options: *mut kafka_admin_ListTopicsOptions_t,
    param: &'static str,
) -> &'a mut ListTopicsOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`, to
    // which no other reference is live meanwhile. Every `kafka_admin_ListTopicsOptions_t` is the
    // `Box::into_raw` of a `Box<ListTopicsOptions>` (`boxed`), so the exclusive reference is to a
    // live `ListTopicsOptions`.
    unsafe { require_mut::<_, ListTopicsOptions>(options, param) }
}

fn boxed(options: ListTopicsOptions) -> *mut kafka_admin_ListTopicsOptions_t {
    Box::into_raw(Box::new(options)) as *mut kafka_admin_ListTopicsOptions_t
}

/// `new ListTopicsOptions()`: the defaults, with the client's default API timeout.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with `kafka_admin_ListTopicsOptions_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_ListTopicsOptions_new() -> *mut kafka_admin_ListTopicsOptions_t {
    boxed(ListTopicsOptions::new())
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
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_set_timeout_ms(
    self_: *mut kafka_admin_ListTopicsOptions_t,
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
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_timeout_ms(
    self_: *const kafka_admin_ListTopicsOptions_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `list_topics_options_ref` requires.
    unsafe { list_topics_options_ref(self_, "self_") }.timeout_ms().unwrap_or(-1)
}

/// `ListTopicsOptions.listInternal(boolean listInternal)`: whether internal topics are listed.
///
/// # Parameters
///
/// - `list_internal` - Whether we should list internal topics. `NULL` means to use the default.
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_set_list_internal(
    self_: *mut kafka_admin_ListTopicsOptions_t,
    list_internal: i8,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while `options` is used, as `options_mut`
    // requires.
    let options = unsafe { options_mut(self_, "self_") };
    *options = std::mem::take(options).set_list_internal(list_internal != 0);
}

/// `ListTopicsOptions.shouldListInternal()`.
///
/// # Returns
///
/// Whether internal topics are listed.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_should_list_internal(
    self_: *const kafka_admin_ListTopicsOptions_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `list_topics_options_ref` requires.
    i8::from(unsafe { list_topics_options_ref(self_, "self_") }.should_list_internal())
}

/// Returns the options' `toString()` form.
///
/// # Returns
///
/// The options' `toString()` form.
///
/// # Safety
///
/// `self_` must be a live handle. The string is owned by the caller, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_to_string(
    self_: *const kafka_admin_ListTopicsOptions_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `list_topics_options_ref` requires.
    into_c_string(&unsafe { list_topics_options_ref(self_, "self_") }.to_string())
}

/// Frees a handle returned by this module; a no-op on `NULL`.
///
/// # Safety
///
/// `self_` must be `NULL` or a handle not yet destroyed, that no other call
/// uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ListTopicsOptions_destroy(self_: *mut kafka_admin_ListTopicsOptions_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every `kafka_admin_ListTopicsOptions_t` is the `Box::into_raw` of a
        // `Box<ListTopicsOptions>` (`boxed`), so `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut ListTopicsOptions) });
    }
}
