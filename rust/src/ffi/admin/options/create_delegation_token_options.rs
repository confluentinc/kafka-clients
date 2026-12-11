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

//! `kafka_admin_CreateDelegationTokenOptions_t`:
//! `org.apache.kafka.clients.admin.CreateDelegationTokenOptions` (CLAUDE.md §4).
//!
//! Rust's fluent setters take `self` by value and return it; C mutates the
//! handle in place, so `set_x(self, x)` on the handle is Java's
//! `options.x(x)` with the result stored back. The handle keeps a cached
//! owner so `owner()` is a borrowed principal valid as long as the handle.

use crate::ffi::precondition::{require_mut, require_ref};
use std::ffi::c_void;
use std::ptr;

use crate::admin::CreateDelegationTokenOptions;
use crate::ffi::common::security::auth::kafka_principal::{
    KafkaPrincipalInner, box_kafka_principal, kafka_common_security_auth_KafkaPrincipal_destroy,
    kafka_common_security_auth_KafkaPrincipal_t, kafka_principal_ref, list_kafka_principals,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, kafka_List_t};

/// Opaque handle to a [`CreateDelegationTokenOptions`], owned by the caller
/// and freed with [`kafka_admin_CreateDelegationTokenOptions_destroy`].
#[repr(C)]
pub struct kafka_admin_CreateDelegationTokenOptions_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_CreateDelegationTokenOptions_t`] points at: the
/// options plus the cached owner `owner()` borrows out.
struct CreateDelegationTokenOptionsInner {
    options: CreateDelegationTokenOptions,
    owner: Option<KafkaPrincipalInner>,
}

impl CreateDelegationTokenOptionsInner {
    fn new(options: CreateDelegationTokenOptions) -> Self {
        let owner = options.owner().cloned().map(KafkaPrincipalInner::new);
        Self { options, owner }
    }

    /// Replaces the options, refreshing the cached owner.
    fn replace(&mut self, update: impl FnOnce(CreateDelegationTokenOptions) -> CreateDelegationTokenOptions) {
        *self = Self::new(update(std::mem::take(&mut self.options)));
    }
}

/// Shared access to the handle's state.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, during which no
/// setter runs on it.
unsafe fn inner_ref<'a>(
    options: *const kafka_admin_CreateDelegationTokenOptions_t,
    param: &'static str,
) -> &'a CreateDelegationTokenOptionsInner {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`,
    // during which no setter runs on it. Every `kafka_admin_CreateDelegationTokenOptions_t` is the
    // `Box::into_raw` of a `Box<CreateDelegationTokenOptionsInner>` (`boxed`), so the shared
    // reference is to a live `CreateDelegationTokenOptionsInner` that nothing mutates while it is
    // used.
    unsafe { require_ref::<_, CreateDelegationTokenOptionsInner>(options, param) }
}

/// Mutable access to the handle's state, for the in-place setters.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, to which no other
/// reference is live meanwhile.
unsafe fn inner_mut<'a>(
    options: *mut kafka_admin_CreateDelegationTokenOptions_t,
    param: &'static str,
) -> &'a mut CreateDelegationTokenOptionsInner {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`, to
    // which no other reference is live meanwhile. Every
    // `kafka_admin_CreateDelegationTokenOptions_t` is the `Box::into_raw` of a
    // `Box<CreateDelegationTokenOptionsInner>` (`boxed`), so the exclusive reference is to a live
    // `CreateDelegationTokenOptionsInner`.
    unsafe { require_mut::<_, CreateDelegationTokenOptionsInner>(options, param) }
}

/// The options behind a handle.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`, during which no
/// setter runs on it.
pub(crate) unsafe fn create_delegation_token_options_ref<'a>(
    options: *const kafka_admin_CreateDelegationTokenOptions_t,
    param: &'static str,
) -> &'a CreateDelegationTokenOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`,
    // during which no setter runs on it, as `inner_ref` requires.
    &unsafe { inner_ref(options, param) }.options
}

fn boxed(options: CreateDelegationTokenOptions) -> *mut kafka_admin_CreateDelegationTokenOptions_t {
    Box::into_raw(Box::new(CreateDelegationTokenOptionsInner::new(options)))
        as *mut kafka_admin_CreateDelegationTokenOptions_t
}

/// Frees a `kafka_common_security_auth_KafkaPrincipal_t *` element of an
/// owned list.
///
/// # Safety
///
/// `element` must be an owned principal handle not yet destroyed.
unsafe fn destroy_kafka_principal_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned principal handle not yet
    // destroyed, as `kafka_common_security_auth_KafkaPrincipal_destroy` requires.
    unsafe {
        kafka_common_security_auth_KafkaPrincipal_destroy(element as *mut kafka_common_security_auth_KafkaPrincipal_t)
    }
}

/// `new CreateDelegationTokenOptions()`: the server-default lifetime, no renewers, the request
/// principal as owner, the client's default API timeout.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with
/// `kafka_admin_CreateDelegationTokenOptions_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_CreateDelegationTokenOptions_new() -> *mut kafka_admin_CreateDelegationTokenOptions_t {
    boxed(CreateDelegationTokenOptions::new())
}

/// `CreateDelegationTokenOptions.renewers(List<KafkaPrincipal> renewers)`.
///
/// WARNING: `NULL` `renewers` panics; Java stores `null`.
///
/// # Parameters
///
/// - `renewers` - the principals allowed to renew the token, a `kafka_List_t` of
///   `kafka_common_security_auth_KafkaPrincipal_t *`; must not be `NULL`.
///
/// # Panics
///
/// - `LocalNullPointerError` if `renewers` is `NULL`
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time;
/// `renewers` must be a valid list whose elements are live
/// principal handles. The list and its elements are borrowed and copied during the call.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_set_renewers(
    self_: *mut kafka_admin_CreateDelegationTokenOptions_t,
    renewers: *const kafka_List_t,
) {
    // SAFETY: Per this function's `# Safety`, `renewers` is a valid list whose elements are
    // live principal handles, as `list_kafka_principals` requires; they are copied during the call.
    let renewers = unsafe { list_kafka_principals(renewers, "renewers") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while the options are replaced, as
    // `inner_mut` requires.
    unsafe { inner_mut(self_, "self_") }.replace(|options| options.set_renewers(renewers));
}

/// `CreateDelegationTokenOptions.renewers()`.
///
/// # Returns
///
/// The principals allowed to renew the token, a `kafka_List_t` of
/// `kafka_common_security_auth_KafkaPrincipal_t *` in the order they were set.
///
/// # Safety
///
/// `self_` must be a live handle. The list and its elements are owned by the caller, freed with
/// `kafka_List_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_renewers(
    self_: *const kafka_admin_CreateDelegationTokenOptions_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `create_delegation_token_options_ref` requires.
    let renewers = unsafe { create_delegation_token_options_ref(self_, "self_") }.renewers();
    box_list(
        renewers
            .iter()
            .map(|renewer| box_kafka_principal(renewer.clone()) as *mut c_void)
            .collect(),
        Some(destroy_kafka_principal_element),
    )
}

/// `CreateDelegationTokenOptions.owner(KafkaPrincipal owner)`.
///
/// # Parameters
///
/// - `owner` - the principal that owns the token; `NULL` clears an owner set earlier, so the
///   request principal owns the token.
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time;
/// `owner` must be `NULL` or a live principal handle, borrowed and copied during the call.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_set_owner(
    self_: *mut kafka_admin_CreateDelegationTokenOptions_t,
    owner: *const kafka_common_security_auth_KafkaPrincipal_t,
) {
    let owner = if owner.is_null() {
        None
    } else {
        // SAFETY: `owner` is non-null (checked above) and, per this function's `# Safety`, a valid
        // principal handle, alive for this call, which is as long as the reference is used: it is
        // cloned at once. That is what `kafka_principal_ref` requires.
        Some(unsafe { kafka_principal_ref(owner, "owner") }.clone())
    };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while the options are replaced, as
    // `inner_mut` requires.
    unsafe { inner_mut(self_, "self_") }.replace(|options| options.set_owner(owner));
}

/// `CreateDelegationTokenOptions.owner()`.
///
/// # Returns
///
/// The principal that owns the token, `NULL` when unset (Java's empty `Optional`: the request
/// principal owns the token).
///
/// # Safety
///
/// `self_` must be a live handle. The principal is borrowed, valid until the handle is destroyed
/// or the owner is set again.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_owner(
    self_: *const kafka_admin_CreateDelegationTokenOptions_t,
) -> *const kafka_common_security_auth_KafkaPrincipal_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `inner_ref` requires. The returned pointer borrows
    // the cached owner, which stays put until the handle is destroyed or the owner is set again, as
    // documented above.
    unsafe { inner_ref(self_, "self_") }
        .owner
        .as_ref()
        .map_or(ptr::null(), KafkaPrincipalInner::as_ptr)
}

/// `CreateDelegationTokenOptions.maxlifeTimeMs(long maxLifeTimeMs)`.
///
/// # Parameters
///
/// - `max_lifetime_ms` - the maximum lifetime of the token in milliseconds, `-1` for the server
///   default.
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_set_max_lifetime_ms(
    self_: *mut kafka_admin_CreateDelegationTokenOptions_t,
    max_lifetime_ms: i64,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while the options are replaced, as
    // `inner_mut` requires.
    unsafe { inner_mut(self_, "self_") }.replace(|options| options.set_max_lifetime_ms(max_lifetime_ms));
}

/// `CreateDelegationTokenOptions.maxlifeTimeMs()`.
///
/// # Returns
///
/// The maximum lifetime of the token in milliseconds.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_max_lifetime_ms(
    self_: *const kafka_admin_CreateDelegationTokenOptions_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `create_delegation_token_options_ref` requires.
    unsafe { create_delegation_token_options_ref(self_, "self_") }.max_lifetime_ms()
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
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_set_timeout_ms(
    self_: *mut kafka_admin_CreateDelegationTokenOptions_t,
    timeout_ms: i32,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, so no other reference to it is live while the options are replaced, as
    // `inner_mut` requires.
    unsafe { inner_mut(self_, "self_") }
        .replace(|options| options.set_timeout_ms((timeout_ms >= 0).then_some(timeout_ms)));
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
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_timeout_ms(
    self_: *const kafka_admin_CreateDelegationTokenOptions_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call;
    // no setter runs on it meanwhile, since the setters' `# Safety` excludes any other call using
    // the handle at the same time. That is what `create_delegation_token_options_ref` requires.
    unsafe { create_delegation_token_options_ref(self_, "self_") }
        .timeout_ms()
        .unwrap_or(-1)
}

/// Frees a handle returned by this module; a no-op on `NULL`.
///
/// # Safety
///
/// `self_` must be `NULL` or a handle not yet destroyed, that no other call
/// uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateDelegationTokenOptions_destroy(
    self_: *mut kafka_admin_CreateDelegationTokenOptions_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every `kafka_admin_CreateDelegationTokenOptions_t` is the `Box::into_raw` of
        // a `Box<CreateDelegationTokenOptionsInner>` (`boxed`), so `from_raw` reclaims that
        // allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut CreateDelegationTokenOptionsInner) });
    }
}
