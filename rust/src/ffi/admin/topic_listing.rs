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

//! `kafka_admin_TopicListing_t`: `org.apache.kafka.clients.admin.TopicListing`
//! (CLAUDE.md §4).

use crate::ffi::precondition::{require_ref, require_str};
use std::ffi::{CString, c_char, c_void};

use crate::admin::TopicListing;
use crate::ffi::common::uuid::{box_uuid, kafka_common_Uuid_t, uuid_of};
use crate::ffi::ffi_guard;
use crate::ffi::util::{into_c_string, owned_c_string};

/// Opaque handle to a [`TopicListing`].
#[repr(C)]
pub struct kafka_admin_TopicListing_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_TopicListing_t`] points at: the value plus the
/// NUL-terminated name its getter borrows out.
pub(crate) struct TopicListingInner {
    listing: TopicListing,
    name_c: CString,
}

impl TopicListingInner {
    fn new(listing: TopicListing) -> Self {
        let name_c = owned_c_string(listing.name());
        Self { listing, name_c }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `listing` must be a valid topic-listing handle, kept alive for `'a`.
unsafe fn inner_ref<'a>(listing: *const kafka_admin_TopicListing_t, param: &'static str) -> &'a TopicListingInner {
    // SAFETY: Per this function's `# Safety`, `listing` is a valid topic-listing handle kept alive
    // for `'a`; every `kafka_admin_TopicListing_t` is the `Box::into_raw` of a
    // `Box<TopicListingInner>` (`box_topic_listing`, the only producer), so the shared reference is
    // to a live `TopicListingInner`, which no entry point mutates.
    unsafe { require_ref::<_, TopicListingInner>(listing, param) }
}

/// Hands `listing` to C as an owned handle, freed with
/// [`kafka_admin_TopicListing_destroy`].
pub(crate) fn box_topic_listing(listing: TopicListing) -> *mut kafka_admin_TopicListing_t {
    Box::into_raw(Box::new(TopicListingInner::new(listing))) as *mut kafka_admin_TopicListing_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `listing` must be a valid topic-listing handle, kept alive for `'a`.
pub(crate) unsafe fn topic_listing_ref<'a>(
    listing: *const kafka_admin_TopicListing_t,
    param: &'static str,
) -> &'a TopicListing {
    // SAFETY: Per this function's `# Safety`, `listing` is a valid topic-listing handle kept alive
    // for `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(listing, param) }.listing
}

/// Frees a `kafka_admin_TopicListing_t *` element of an owned container.
///
/// # Safety
///
/// `element` must be an owned topic-listing handle not yet destroyed, that no
/// other call uses at the same time; it is not used afterwards.
pub(crate) unsafe fn destroy_topic_listing_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned topic-listing handle not yet
    // destroyed, that no other call uses at the same time and that is not used afterwards, as
    // `kafka_admin_TopicListing_destroy` requires.
    unsafe { kafka_admin_TopicListing_destroy(element as *mut kafka_admin_TopicListing_t) }
}

/// `new TopicListing(String name, Uuid topicId, boolean internal)`; the uuid is copied, the caller
/// keeps its handle.
///
/// # Parameters
///
/// - `name` - The topic name
/// - `topic_id` - The topic id.
/// - `internal` - Whether the topic is internal to Kafka
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
/// - `LocalNullPointerError` if `topic_id` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name`, `topic_id` panic; Java stores `null`.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string and `topic_id` a valid uuid
/// handle.
///
/// The returned handle is owned by the caller, freed with `kafka_admin_TopicListing_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_new(
    name: *const c_char,
    topic_id: *const kafka_common_Uuid_t,
    internal: i8,
) -> *mut kafka_admin_TopicListing_t {
    box_topic_listing(TopicListing::new(
        // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
        // `require_str` requires.
        unsafe { require_str(name, "name") },
        // SAFETY: Per this function's `# Safety`, `topic_id` is a valid uuid handle, as `uuid_of`
        // requires.
        unsafe { uuid_of(topic_id, "topic_id") },
        internal != 0,
    ))
}

/// Returns the name of the topic.
///
/// # Returns
///
/// The name of the topic.
///
/// # Safety
///
/// `self_` must be a valid topic-listing handle. The returned string is borrowed, valid as long
/// as the listing.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_name(self_: *const kafka_admin_TopicListing_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-listing handle, kept alive
    // for this call, as `inner_ref` requires; the returned pointer borrows `name_c`, which lives as
    // long as the handle.
    unsafe { inner_ref(self_, "self_") }.name_c.as_ptr()
}

/// Returns the id of the topic.
///
/// # Returns
///
/// The id of the topic.
///
/// # Safety
///
/// `self_` must be a valid topic-listing handle. The returned id is an owned copy, freed with
/// `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_topic_id(
    self_: *const kafka_admin_TopicListing_t,
) -> *mut kafka_common_Uuid_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-listing handle, kept alive
    // for this call, as `topic_listing_ref` requires.
    box_uuid(unsafe { topic_listing_ref(self_, "self_") }.topic_id())
}

/// Returns 1 if the topic is internal, else 0.
///
/// # Returns
///
/// 1 if the topic is internal, else 0.
///
/// # Safety
///
/// `self_` must be a valid topic-listing handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_is_internal(self_: *const kafka_admin_TopicListing_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-listing handle, kept alive
    // for this call, as `topic_listing_ref` requires.
    i8::from(unsafe { topic_listing_ref(self_, "self_") }.is_internal())
}

/// Returns the text form of the listing.
///
/// # Returns
///
/// The text form of the listing.
///
/// # Safety
///
/// `self_` must be a valid topic-listing handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_to_string(self_: *const kafka_admin_TopicListing_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-listing handle, kept alive
    // for this call, as `topic_listing_ref` requires.
    into_c_string(&unsafe { topic_listing_ref(self_, "self_") }.to_string())
}

/// Frees an owned topic-listing handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicListing_destroy(self_: *mut kafka_admin_TopicListing_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards; every handle is the `Box::into_raw` of a `Box<TopicListingInner>`
        // (`box_topic_listing`), so `from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut TopicListingInner) });
    }
}
