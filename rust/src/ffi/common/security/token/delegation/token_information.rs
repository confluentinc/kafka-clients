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

//! `kafka_common_security_token_delegation_TokenInformation_t`:
//! `org.apache.kafka.common.security.token.delegation.TokenInformation`
//! (CLAUDE.md §4).

use crate::ffi::precondition::{require_mut, require_ref, require_str};
use std::ffi::{CString, c_char, c_void};

use crate::common::security::token::delegation::TokenInformation;
use crate::ffi::common::security::auth::kafka_principal::{
    KafkaPrincipalInner, box_kafka_principal, kafka_common_security_auth_KafkaPrincipal_t, kafka_principal_ref,
    list_kafka_principals,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, box_string_list, destroy_boxed, into_c_string, kafka_List_t, owned_c_string};

/// Opaque handle to a [`TokenInformation`].
#[repr(C)]
pub struct kafka_common_security_token_delegation_TokenInformation_t {
    _private: [u8; 0],
}

/// What a `kafka_common_security_token_delegation_TokenInformation_t`
/// points at: the information plus the NUL-terminated token id and the two
/// principal handles its getters borrow out. The owner and requester are
/// immutable in Java, so the copies inside the principal handles never drift
/// from `info`.
pub(crate) struct TokenInformationInner {
    info: TokenInformation,
    token_id_c: CString,
    owner: KafkaPrincipalInner,
    token_requester: KafkaPrincipalInner,
}

impl TokenInformationInner {
    pub(crate) fn new(info: TokenInformation) -> Self {
        let token_id_c = owned_c_string(info.token_id());
        let owner = KafkaPrincipalInner::new(info.owner().clone());
        let token_requester = KafkaPrincipalInner::new(info.token_requester().clone());
        Self { info, token_id_c, owner, token_requester }
    }

    /// A borrowed handle on `self`, valid as long as `self`.
    pub(crate) fn as_ptr(&self) -> *const kafka_common_security_token_delegation_TokenInformation_t {
        self as *const Self as *const kafka_common_security_token_delegation_TokenInformation_t
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `info` must be a valid token-information handle, alive for `'a`.
unsafe fn inner_ref<'a>(
    info: *const kafka_common_security_token_delegation_TokenInformation_t,
    param: &'static str,
) -> &'a TokenInformationInner {
    // SAFETY: Per this function's `# Safety`, `info` is a valid token-information handle alive for
    // `'a`, so it points at a live `TokenInformationInner`: the `Box::into_raw` of
    // `box_token_information`, or the one a `DelegationTokenInner` embeds and hands out through
    // `TokenInformationInner::as_ptr`, which lives as long as that token. The only call that
    // mutates a `TokenInformationInner`,
    // `kafka_common_security_token_delegation_TokenInformation_set_expiry_timestamp`, takes an
    // owned handle that no other call uses at the same time, so the shared reference is sound for
    // `'a`.
    unsafe { require_ref::<_, TokenInformationInner>(info, param) }
}

/// The information behind a handle.
///
/// # Safety
///
/// `info` must be a valid token-information handle, alive for `'a`.
pub(crate) unsafe fn token_information_ref<'a>(
    info: *const kafka_common_security_token_delegation_TokenInformation_t,
    param: &'static str,
) -> &'a TokenInformation {
    // SAFETY: Per this function's `# Safety`, `info` is a valid token-information handle, as
    // `inner_ref` requires; the reference returned lives for the same `'a`.
    &unsafe { inner_ref(info, param) }.info
}

/// Hands `info` to C as an owned handle, freed with
/// `kafka_common_security_token_delegation_TokenInformation_destroy`.
pub(crate) fn box_token_information(
    info: TokenInformation,
) -> *mut kafka_common_security_token_delegation_TokenInformation_t {
    Box::into_raw(Box::new(TokenInformationInner::new(info)))
        as *mut kafka_common_security_token_delegation_TokenInformation_t
}

/// Creates token details whose requester is the owner.
///
/// WARNING: `NULL` `token_id`, `owner`, `renewers` panic; Java stores `null`.
///
/// # Parameters
///
/// - `token_id` - the token id
/// - `owner` - the token owner, copied
/// - `renewers` - the principals allowed to renew the token: a list of borrowed
///   `kafka_common_security_auth_KafkaPrincipal_t` handles, copied; must not be `NULL`
/// - `issue_timestamp` - the issue time, in milliseconds since the epoch
/// - `max_timestamp` - the latest expiry the token can be renewed to, in milliseconds since the epoch
/// - `expiry_timestamp` - the expiry time, in milliseconds since the epoch
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `token_id` is `NULL`
/// - `LocalNullPointerError` if `owner` is `NULL`
/// - `LocalNullPointerError` if `renewers` is `NULL`
///
/// # Safety
///
/// `token_id` must be a valid NUL-terminated string, `owner` a valid
/// principal handle and `renewers` a valid list of principal handles.
/// The returned handle is owned, freed with
/// `kafka_common_security_token_delegation_TokenInformation_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_new(
    token_id: *const c_char,
    owner: *const kafka_common_security_auth_KafkaPrincipal_t,
    renewers: *const kafka_List_t,
    issue_timestamp: i64,
    max_timestamp: i64,
    expiry_timestamp: i64,
) -> *mut kafka_common_security_token_delegation_TokenInformation_t {
    box_token_information(TokenInformation::new(
        // SAFETY: Per this function's `# Safety`, `token_id` is a valid NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`, so nothing borrows it
        // after this call.
        unsafe { require_str(token_id, "token_id") },
        // SAFETY: Per this function's `# Safety`, `owner` is a valid principal handle, as
        // `kafka_principal_ref` requires; it is cloned, so the borrow lasts for this call only.
        unsafe { kafka_principal_ref(owner, "owner") }.clone(),
        // SAFETY: Per this function's `# Safety`, `renewers` is a valid list of principal
        // handles, as `list_kafka_principals` requires; the principals are cloned, so nothing
        // borrows the list after this call.
        unsafe { list_kafka_principals(renewers, "renewers") },
        issue_timestamp,
        max_timestamp,
        expiry_timestamp,
    ))
}

/// Creates token details whose requester may differ from the owner, when a superuser creates a
/// token on another principal's behalf (KIP-373).
///
/// WARNING: `NULL` `token_id`, `owner`, `token_requester`, `renewers` panic; Java stores `null`.
///
/// # Parameters
///
/// - `token_id` - the token id
/// - `owner` - the token owner, copied
/// - `token_requester` - the principal that asked for the token, copied
/// - `renewers` - the principals allowed to renew the token: a list of borrowed
///   `kafka_common_security_auth_KafkaPrincipal_t` handles, copied; must not be `NULL`
/// - `issue_timestamp` - the issue time, in milliseconds since the epoch
/// - `max_timestamp` - the latest expiry the token can be renewed to, in milliseconds since the epoch
/// - `expiry_timestamp` - the expiry time, in milliseconds since the epoch
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `token_id` is `NULL`
/// - `LocalNullPointerError` if `owner` is `NULL`
/// - `LocalNullPointerError` if `token_requester` is `NULL`
/// - `LocalNullPointerError` if `renewers` is `NULL`
///
/// # Safety
///
/// `token_id` must be a valid NUL-terminated string, `owner` and
/// `token_requester` valid principal handles and `renewers` a valid
/// list of principal handles.
/// The returned handle is owned, freed with
/// `kafka_common_security_token_delegation_TokenInformation_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_with_token_requester(
    token_id: *const c_char,
    owner: *const kafka_common_security_auth_KafkaPrincipal_t,
    token_requester: *const kafka_common_security_auth_KafkaPrincipal_t,
    renewers: *const kafka_List_t,
    issue_timestamp: i64,
    max_timestamp: i64,
    expiry_timestamp: i64,
) -> *mut kafka_common_security_token_delegation_TokenInformation_t {
    box_token_information(TokenInformation::with_token_requester(
        // SAFETY: Per this function's `# Safety`, `token_id` is a valid NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`, so nothing borrows it
        // after this call.
        unsafe { require_str(token_id, "token_id") },
        // SAFETY: Per this function's `# Safety`, `owner` is a valid principal handle, as
        // `kafka_principal_ref` requires; it is cloned, so the borrow lasts for this call only.
        unsafe { kafka_principal_ref(owner, "owner") }.clone(),
        // SAFETY: Per this function's `# Safety`, `token_requester` is a valid principal handle, as
        // `kafka_principal_ref` requires; it is cloned, so the borrow lasts for this call only.
        unsafe { kafka_principal_ref(token_requester, "token_requester") }.clone(),
        // SAFETY: Per this function's `# Safety`, `renewers` is a valid list of principal
        // handles, as `list_kafka_principals` requires; the principals are cloned, so nothing
        // borrows the list after this call.
        unsafe { list_kafka_principals(renewers, "renewers") },
        issue_timestamp,
        max_timestamp,
        expiry_timestamp,
    ))
}

/// Returns the token owner.
///
/// # Returns
///
/// The token owner.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned principal is borrowed, valid as long as
/// the handle, and never destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_owner(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *const kafka_common_security_auth_KafkaPrincipal_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `inner_ref` requires. The handle returned is a view on the `KafkaPrincipalInner` the
    // information embeds as its owner, so it lives as long as the information handle; that is the
    // rustdoc's "borrowed from the handle; never destroyed".
    unsafe { inner_ref(self_, "self_") }.owner.as_ptr()
}

/// Returns the owner as `<type>:<name>`.
///
/// # Returns
///
/// The owner as `<type>:<name>`.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_owner_as_string(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    into_c_string(&unsafe { token_information_ref(self_, "self_") }.owner_as_string())
}

/// Returns the principal that *asked* for the token.
///
/// # Returns
///
/// The principal that *asked* for the token.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned principal is borrowed, valid as long as
/// the handle, and never destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_token_requester(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *const kafka_common_security_auth_KafkaPrincipal_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `inner_ref` requires. The handle returned is a view on the `KafkaPrincipalInner` the
    // information embeds as its token requester, so it lives as long as the information handle;
    // that is the rustdoc's "borrowed from the handle; never destroyed".
    unsafe { inner_ref(self_, "self_") }.token_requester.as_ptr()
}

/// Returns the token requester as `<type>:<name>`.
///
/// # Returns
///
/// The token requester as `<type>:<name>`.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_token_requester_as_string(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    into_c_string(&unsafe { token_information_ref(self_, "self_") }.token_requester_as_string())
}

/// Returns copies of the principals allowed to renew the token, in the order the broker reported.
///
/// # Returns
///
/// Copies of the principals allowed to renew the token, in the order the broker reported.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned list of
/// `kafka_common_security_auth_KafkaPrincipal_t` is owned, freed with `kafka_List_destroy`, which
/// also frees the principals.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_renewers(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    let elements = unsafe { token_information_ref(self_, "self_") }
        .renewers()
        .iter()
        .map(|renewer| box_kafka_principal(renewer.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_boxed::<KafkaPrincipalInner>))
}

/// Returns the renewers as `<type>:<name>` strings.
///
/// # Returns
///
/// The renewers as `<type>:<name>` strings.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned list is owned, freed with
/// `kafka_List_destroy`, which also frees the strings.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_renewers_as_string(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    box_string_list(unsafe { token_information_ref(self_, "self_") }.renewers_as_string())
}

/// Returns the issue time, in milliseconds since the epoch.
///
/// # Returns
///
/// The issue time, in milliseconds since the epoch.
///
/// # Safety
///
/// `self_` must be a valid token-information handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_issue_timestamp(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the reference is used only within this call.
    unsafe { token_information_ref(self_, "self_") }.issue_timestamp()
}

/// Returns the expiry time, in milliseconds since the epoch.
///
/// # Returns
///
/// The expiry time, in milliseconds since the epoch.
///
/// # Safety
///
/// `self_` must be a valid token-information handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the reference is used only within this call.
    unsafe { token_information_ref(self_, "self_") }.expiry_timestamp()
}

/// Sets the expiry time.
///
/// # Parameters
///
/// - `expiry_timestamp` - the expiry time, in milliseconds since the epoch
///
/// # Safety
///
/// `self_` must be a valid owned token-information handle that no other call
/// uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_set_expiry_timestamp(
    self_: *mut kafka_common_security_token_delegation_TokenInformation_t,
    expiry_timestamp: i64,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid owned token-information handle,
    // the `Box::into_raw` of a `TokenInformationInner` in `box_token_information`, that no other
    // call uses at the same time, so the exclusive reference to its `info` field aliases nothing
    // for the length of this call. The reference covers only `info`: the principal views and the
    // token-id string earlier getters returned point at the other fields, which this leaves
    // untouched.
    let self_ = unsafe { require_mut::<_, TokenInformationInner>(self_, "self_") };
    self_.info.set_expiry_timestamp(expiry_timestamp);
}

/// Returns the token id.
///
/// # Returns
///
/// The token id.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned string is borrowed, valid as long as
/// the handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_token_id(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `inner_ref` requires; the string returned is the handle's own C string, so it lives as long
    // as the handle; that is the rustdoc's "borrowed from the handle".
    unsafe { inner_ref(self_, "self_") }.token_id_c.as_ptr()
}

/// Returns the latest expiry the token can be renewed to, whatever the renewal period asks for, in
/// milliseconds since the epoch.
///
/// # Returns
///
/// The latest expiry the token can be renewed to, whatever the renewal period asks for, in
/// milliseconds since the epoch.
///
/// # Safety
///
/// `self_` must be a valid token-information handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_max_timestamp(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the reference is used only within this call.
    unsafe { token_information_ref(self_, "self_") }.max_timestamp()
}

/// Returns 1 if `principal` is the owner or one of the renewers, else 0.
///
/// # Parameters
///
/// - `principal` - the principal to check
///
/// # Returns
///
/// 1 if `principal` is the owner or one of the renewers, else 0.
///
/// # Safety
///
/// `self_` must be a valid token-information handle and `principal` a valid
/// principal handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_owner_or_renewer(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
    principal: *const kafka_common_security_auth_KafkaPrincipal_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires, and `principal` a valid principal handle, as
    // `kafka_principal_ref` requires; both references are used only within this call.
    i8::from(
        unsafe { token_information_ref(self_, "self_") }
            .owner_or_renewer(unsafe { kafka_principal_ref(principal, "principal") }),
    )
}

/// Returns the text form of the token details.
///
/// # Returns
///
/// The text form of the token details.
///
/// # Safety
///
/// `self_` must be a valid token-information handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_to_string(
    self_: *const kafka_common_security_token_delegation_TokenInformation_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid token-information handle, as
    // `token_information_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    into_c_string(&unsafe { token_information_ref(self_, "self_") }.to_string())
}

/// Frees an owned token-information handle. Null is a no-op; the information
/// borrowed from a `kafka_common_security_token_delegation_DelegationToken_t`
/// is never passed here.
///
/// # Safety
///
/// `self_` must be null or an owned token-information handle not yet
/// destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_token_delegation_TokenInformation_destroy(
    self_: *mut kafka_common_security_token_delegation_TokenInformation_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, i.e. the `Box::into_raw` of a `TokenInformationInner` in
        // `box_token_information` (a view, which points into its parent, is never passed here), so
        // `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut TokenInformationInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::common::security::auth::KafkaPrincipal;
    use crate::ffi::common::security::auth::kafka_principal::{
        kafka_common_security_auth_KafkaPrincipal_destroy, kafka_common_security_auth_KafkaPrincipal_name,
        kafka_common_security_auth_KafkaPrincipal_new, kafka_common_security_auth_KafkaPrincipal_principal_type,
    };
    use crate::ffi::util::{
        kafka_List_add, kafka_List_destroy, kafka_List_get, kafka_List_new, kafka_List_size, kafka_string_destroy,
    };

    pub(crate) fn sample_info() -> TokenInformation {
        TokenInformation::with_token_requester(
            "token-id-1",
            KafkaPrincipal::new("User", "owner"),
            KafkaPrincipal::new("User", "requester"),
            vec![
                KafkaPrincipal::new("User", "renewer-1"),
                KafkaPrincipal::new("Group", "renewer-2"),
            ],
            1_000,
            9_000,
            5_000,
        )
    }

    unsafe fn principal_text(principal: *const kafka_common_security_auth_KafkaPrincipal_t) -> (String, String) {
        // SAFETY: Test code: callers pass a live principal handle, whose type string lives as long
        // as it does and is copied before return.
        let t = unsafe { CStr::from_ptr(kafka_common_security_auth_KafkaPrincipal_principal_type(principal)) };
        // SAFETY: Test code: callers pass a live principal handle, whose name string lives as long
        // as it does and is copied before return.
        let n = unsafe { CStr::from_ptr(kafka_common_security_auth_KafkaPrincipal_name(principal)) };
        (t.to_str().unwrap().to_string(), n.to_str().unwrap().to_string())
    }

    #[test]
    fn getters_expose_the_whole_java_chain() {
        let expected = sample_info();
        let handle = box_token_information(expected.clone());
        // SAFETY: Test code: `handle` comes from `box_token_information` and is destroyed once,
        // after the views read from it (the token id, the owner, the requester); `stranger` comes
        // from `box_kafka_principal` and is destroyed once; every owned string and list is
        // destroyed once, after it is read; the setter is called on the owned `handle` while no
        // other call uses it.
        unsafe {
            assert_eq!(
                CStr::from_ptr(kafka_common_security_token_delegation_TokenInformation_token_id(handle)).to_str(),
                Ok("token-id-1")
            );
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_issue_timestamp(handle),
                1_000
            );
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_max_timestamp(handle),
                9_000
            );
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(handle),
                5_000
            );

            // The three principals are distinct, so a transposition of owner
            // / requester / renewer is caught.
            let owner = kafka_common_security_token_delegation_TokenInformation_owner(handle);
            assert_eq!(principal_text(owner), ("User".to_string(), "owner".to_string()));
            let requester = kafka_common_security_token_delegation_TokenInformation_token_requester(handle);
            assert_eq!(principal_text(requester), ("User".to_string(), "requester".to_string()));
            let s = kafka_common_security_token_delegation_TokenInformation_owner_as_string(handle);
            assert_eq!(CStr::from_ptr(s).to_str(), Ok("User:owner"));
            kafka_string_destroy(s);
            let s = kafka_common_security_token_delegation_TokenInformation_token_requester_as_string(handle);
            assert_eq!(CStr::from_ptr(s).to_str(), Ok("User:requester"));
            kafka_string_destroy(s);

            let renewers = kafka_common_security_token_delegation_TokenInformation_renewers(handle);
            assert_eq!(kafka_List_size(renewers), 2);
            assert_eq!(
                principal_text(kafka_List_get(renewers, 0) as *const kafka_common_security_auth_KafkaPrincipal_t),
                ("User".to_string(), "renewer-1".to_string())
            );
            assert_eq!(
                principal_text(kafka_List_get(renewers, 1) as *const kafka_common_security_auth_KafkaPrincipal_t),
                ("Group".to_string(), "renewer-2".to_string())
            );
            kafka_List_destroy(renewers);
            let names = kafka_common_security_token_delegation_TokenInformation_renewers_as_string(handle);
            assert_eq!(kafka_List_size(names), 2);
            assert_eq!(
                CStr::from_ptr(kafka_List_get(names, 1) as *const c_char).to_str(),
                Ok("Group:renewer-2")
            );
            kafka_List_destroy(names);

            // Java's `ownerOrRenewer` matches the owner, the requester and
            // every renewer; a stranger matches none of them.
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_owner_or_renewer(handle, owner),
                1
            );
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_owner_or_renewer(handle, requester),
                1
            );
            let stranger = box_kafka_principal(KafkaPrincipal::new("User", "stranger"));
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_owner_or_renewer(handle, stranger),
                0
            );
            kafka_common_security_auth_KafkaPrincipal_destroy(stranger);

            kafka_common_security_token_delegation_TokenInformation_set_expiry_timestamp(handle, 6_000);
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(handle),
                6_000
            );
            let s = kafka_common_security_token_delegation_TokenInformation_to_string(handle);
            let mut renewed = expected;
            renewed.set_expiry_timestamp(6_000);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), renewed.to_string());
            kafka_string_destroy(s);
            kafka_common_security_token_delegation_TokenInformation_destroy(handle);
            kafka_common_security_token_delegation_TokenInformation_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn constructors_copy_their_principals() {
        let id = CString::new("token-id-2").unwrap();
        let user = CString::new("User").unwrap();
        let owner_name = CString::new("owner").unwrap();
        let requester_name = CString::new("requester").unwrap();
        let renewer_name = CString::new("renewer").unwrap();
        // SAFETY: Test code: the `CString`s outlive the calls reading them; the principals come
        // from `kafka_common_security_auth_KafkaPrincipal_new` and the list from `kafka_List_new`,
        // which borrows `renewer` and is destroyed before it, after both constructors copy their
        // inputs; each owned handle is destroyed once.
        unsafe {
            let owner = kafka_common_security_auth_KafkaPrincipal_new(user.as_ptr(), owner_name.as_ptr());
            let requester = kafka_common_security_auth_KafkaPrincipal_new(user.as_ptr(), requester_name.as_ptr());
            let renewer = kafka_common_security_auth_KafkaPrincipal_new(user.as_ptr(), renewer_name.as_ptr());
            let renewers = kafka_List_new();
            kafka_List_add(renewers, renewer as *mut c_void);

            let plain =
                kafka_common_security_token_delegation_TokenInformation_new(id.as_ptr(), owner, renewers, 10, 30, 20);
            let requested = kafka_common_security_token_delegation_TokenInformation_with_token_requester(
                id.as_ptr(),
                owner,
                requester,
                renewers,
                10,
                30,
                20,
            );
            // The inputs were copied: the caller frees them first.
            kafka_List_destroy(renewers);
            kafka_common_security_auth_KafkaPrincipal_destroy(renewer);
            kafka_common_security_auth_KafkaPrincipal_destroy(requester);
            kafka_common_security_auth_KafkaPrincipal_destroy(owner);

            let renewers = vec![KafkaPrincipal::new("User", "renewer")];
            assert_eq!(
                *token_information_ref(plain, "plain"),
                TokenInformation::new("token-id-2", KafkaPrincipal::new("User", "owner"), renewers.clone(), 10, 30, 20)
            );
            // Java's `equals` ignores the expiry, so it is checked by its getter.
            assert_eq!(
                kafka_common_security_token_delegation_TokenInformation_expiry_timestamp(plain),
                20
            );
            assert_eq!(
                token_information_ref(plain, "plain").token_requester(),
                &KafkaPrincipal::new("User", "owner")
            );
            assert_eq!(
                *token_information_ref(requested, "requested"),
                TokenInformation::with_token_requester(
                    "token-id-2",
                    KafkaPrincipal::new("User", "owner"),
                    KafkaPrincipal::new("User", "requester"),
                    renewers,
                    10,
                    30,
                    20
                )
            );
            assert_eq!(
                token_information_ref(requested, "requested").token_requester(),
                &KafkaPrincipal::new("User", "requester")
            );
            kafka_common_security_token_delegation_TokenInformation_destroy(plain);
            kafka_common_security_token_delegation_TokenInformation_destroy(requested);
        }
    }

    #[test]
    fn no_renewers_is_a_legal_token() {
        let handle = box_token_information(TokenInformation::new(
            "token-id-3",
            KafkaPrincipal::new("User", "owner"),
            Vec::new(),
            10,
            30,
            20,
        ));
        // SAFETY: Test code: `handle` comes from `box_token_information` and is destroyed once,
        // after the owned list from `renewers`, itself destroyed once.
        unsafe {
            let renewers = kafka_common_security_token_delegation_TokenInformation_renewers(handle);
            assert_eq!(kafka_List_size(renewers), 0);
            kafka_List_destroy(renewers);
            kafka_common_security_token_delegation_TokenInformation_destroy(handle);
        }
    }
}
