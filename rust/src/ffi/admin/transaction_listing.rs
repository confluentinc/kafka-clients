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

//! `kafka_admin_TransactionListing_t`:
//! `org.apache.kafka.clients.admin.TransactionListing` (CLAUDE.md §4).

use crate::ffi::precondition::{require_ref, require_str};
use std::ffi::{CString, c_char, c_void};

use crate::admin::TransactionListing;
use crate::ffi::admin::transaction_state::{
    kafka_admin_TransactionState_t, transaction_state_singleton, transaction_state_value_of,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{into_c_string, owned_c_string};

/// Opaque handle to a [`TransactionListing`].
#[repr(C)]
pub struct kafka_admin_TransactionListing_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_TransactionListing_t`] points at: the value plus the
/// NUL-terminated transactional id its getter borrows out.
pub(crate) struct TransactionListingInner {
    listing: TransactionListing,
    transactional_id_c: CString,
}

impl TransactionListingInner {
    fn new(listing: TransactionListing) -> Self {
        let transactional_id_c = owned_c_string(listing.transactional_id());
        Self { listing, transactional_id_c }
    }
}

/// The inner value behind a handle.
///
/// # Safety
///
/// `listing` must be a live transaction-listing handle, kept alive for `'a`.
unsafe fn inner_ref<'a>(
    listing: *const kafka_admin_TransactionListing_t,
    param: &'static str,
) -> &'a TransactionListingInner {
    // SAFETY: Per this function's `# Safety`, `listing` is a live transaction-listing handle kept
    // alive for `'a`. Every `kafka_admin_TransactionListing_t` comes from
    // `box_transaction_listing`, which boxes a `TransactionListingInner`, so the cast yields a
    // valid shared reference. The type has no setters, so nothing mutates it while borrowed.
    unsafe { require_ref::<_, TransactionListingInner>(listing, param) }
}

/// Hands `listing` to C as an owned handle, freed with
/// [`kafka_admin_TransactionListing_destroy`].
pub(crate) fn box_transaction_listing(listing: TransactionListing) -> *mut kafka_admin_TransactionListing_t {
    Box::into_raw(Box::new(TransactionListingInner::new(listing))) as *mut kafka_admin_TransactionListing_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `listing` must be a live transaction-listing handle, kept alive for `'a`.
pub(crate) unsafe fn transaction_listing_ref<'a>(
    listing: *const kafka_admin_TransactionListing_t,
    param: &'static str,
) -> &'a TransactionListing {
    // SAFETY: Per this function's `# Safety`, `listing` is a live transaction-listing handle kept
    // alive for `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(listing, param) }.listing
}

/// Frees a `kafka_admin_TransactionListing_t *` element of an owned
/// container.
///
/// # Safety
///
/// `element` must be an owned transaction-listing handle not yet destroyed,
/// that no other call uses at the same time; it is not used afterwards.
pub(crate) unsafe fn destroy_transaction_listing_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned transaction-listing handle not
    // yet destroyed, that no other call uses at the same time and that is not used afterwards, as
    // `kafka_admin_TransactionListing_destroy` requires.
    unsafe { kafka_admin_TransactionListing_destroy(element as *mut kafka_admin_TransactionListing_t) }
}

/// Creates the listing of a transaction.
///
/// WARNING: `NULL` `transactional_id`, `transaction_state` panic; Java stores `null`.
///
/// # Parameters
///
/// - `transactional_id` - the transactional id.
/// - `producer_id` - the producer id of the transaction.
/// - `transaction_state` - the state of the transaction, a `kafka_admin_TransactionState_t`
///   singleton.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `transactional_id` is `NULL`
/// - `LocalNullPointerError` if `transaction_state` is `NULL`
///
/// # Safety
///
/// `transactional_id` must be a valid NUL-terminated string and
/// `transaction_state` a transaction-state singleton. The returned handle is owned, freed with
/// [`kafka_admin_TransactionListing_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_new(
    transactional_id: *const c_char,
    producer_id: i64,
    transaction_state: *const kafka_admin_TransactionState_t,
) -> *mut kafka_admin_TransactionListing_t {
    box_transaction_listing(TransactionListing::new(
        // SAFETY: Per this function's `# Safety`, `transactional_id` is a valid NUL-terminated
        // string, as `require_str` requires.
        unsafe { require_str(transactional_id, "transactional_id") },
        producer_id,
        // SAFETY: Per this function's `# Safety`, `transaction_state` is a transaction-state
        // singleton; only the `transaction_state` module hands those out, as
        // `transaction_state_value_of` requires.
        unsafe { transaction_state_value_of(transaction_state, "transaction_state") },
    ))
}

/// Returns the transactional id.
///
/// # Returns
///
/// The transactional id.
///
/// # Safety
///
/// `self_` must be a valid transaction-listing handle. The returned string is borrowed, valid as
/// long as the listing.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_transactional_id(
    self_: *const kafka_admin_TransactionListing_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid transaction-listing handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.transactional_id_c.as_ptr()
}

/// Returns the producer id of the transaction.
///
/// # Returns
///
/// The producer id of the transaction.
///
/// # Safety
///
/// `self_` must be a valid transaction-listing handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_producer_id(
    self_: *const kafka_admin_TransactionListing_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid transaction-listing handle, kept
    // alive for this call, as `transaction_listing_ref` requires.
    unsafe { transaction_listing_ref(self_, "self_") }.producer_id()
}

/// Returns the state of the transaction.
///
/// # Returns
///
/// The state of the transaction.
///
/// # Safety
///
/// `self_` must be a valid transaction-listing handle. The returned
/// `kafka_admin_TransactionState_t` singleton is never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_state(
    self_: *const kafka_admin_TransactionListing_t,
) -> *const kafka_admin_TransactionState_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid transaction-listing handle, kept
    // alive for this call, as `transaction_listing_ref` requires.
    transaction_state_singleton(unsafe { transaction_listing_ref(self_, "self_") }.state())
}

/// Returns the text form of the listing.
///
/// # Returns
///
/// The text form of the listing.
///
/// # Safety
///
/// `self_` must be a valid transaction-listing handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_to_string(
    self_: *const kafka_admin_TransactionListing_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid transaction-listing handle, kept
    // alive for this call, as `transaction_listing_ref` requires.
    into_c_string(&unsafe { transaction_listing_ref(self_, "self_") }.to_string())
}

/// Frees an owned transaction-listing handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TransactionListing_destroy(self_: *mut kafka_admin_TransactionListing_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null here, and per this function's `# Safety` it is an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every transaction-listing handle comes from `box_transaction_listing`, which
        // boxes a `TransactionListingInner`, so `Box::from_raw` reclaims that box.
        drop(unsafe { Box::from_raw(self_ as *mut TransactionListingInner) });
    }
}
