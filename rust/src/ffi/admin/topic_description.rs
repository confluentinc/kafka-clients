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

//! `kafka_admin_TopicDescription_t`:
//! `org.apache.kafka.clients.admin.TopicDescription` (CLAUDE.md §4).
//!
//! Java's `authorizedOperations()` is null when the broker did not report
//! them and a (possibly empty) set otherwise; the C getter keeps the
//! distinction by returning null or a list of `kafka_common_acl_AclOperation_t`
//! singletons. This file also hosts the two helpers that convert such a set
//! for the group descriptions.

use crate::ffi::precondition::{require_element, require_list, require_ref, require_str};
use std::collections::BTreeSet;
use std::ffi::{CString, c_char, c_void};
use std::ptr;

use crate::admin::TopicDescription;
use crate::common::TopicPartitionInfo;
use crate::common::acl::AclOperation;
use crate::ffi::common::acl::acl_operation::{self, kafka_common_acl_AclOperation_t};
use crate::ffi::common::topic_partition_info::{
    box_topic_partition_info, kafka_common_TopicPartitionInfo_destroy, kafka_common_TopicPartitionInfo_t,
    topic_partition_info_ref,
};
use crate::ffi::common::uuid::{box_uuid, kafka_common_Uuid_t, uuid_of};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, into_c_string, kafka_List_t, owned_c_string};

/// Opaque handle to a [`TopicDescription`].
#[repr(C)]
pub struct kafka_admin_TopicDescription_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_TopicDescription_t`] points at: the value plus the
/// NUL-terminated name its getter borrows out.
pub(crate) struct TopicDescriptionInner {
    description: TopicDescription,
    name_c: CString,
}

impl TopicDescriptionInner {
    fn new(description: TopicDescription) -> Self {
        let name_c = owned_c_string(description.name());
        Self { description, name_c }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `description` must be a valid topic-description handle, kept alive for
/// `'a`.
unsafe fn inner_ref<'a>(
    description: *const kafka_admin_TopicDescription_t,
    param: &'static str,
) -> &'a TopicDescriptionInner {
    // SAFETY: Per this function's `# Safety`, `description` is a valid topic-description handle
    // kept alive for `'a`; every `kafka_admin_TopicDescription_t` is the `Box::into_raw` of a
    // `Box<TopicDescriptionInner>` (`box_topic_description`, the only producer), so the shared
    // reference is to a live `TopicDescriptionInner`, which no entry point mutates.
    unsafe { require_ref::<_, TopicDescriptionInner>(description, param) }
}

/// Hands `description` to C as an owned handle, freed with
/// [`kafka_admin_TopicDescription_destroy`].
pub(crate) fn box_topic_description(description: TopicDescription) -> *mut kafka_admin_TopicDescription_t {
    Box::into_raw(Box::new(TopicDescriptionInner::new(description))) as *mut kafka_admin_TopicDescription_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `description` must be a valid topic-description handle, kept alive for
/// `'a`.
pub(crate) unsafe fn topic_description_ref<'a>(
    description: *const kafka_admin_TopicDescription_t,
    param: &'static str,
) -> &'a TopicDescription {
    // SAFETY: Per this function's `# Safety`, `description` is a valid topic-description handle
    // kept alive for `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(description, param) }.description
}

/// Frees a `kafka_admin_TopicDescription_t *` element of an owned container.
///
/// # Safety
///
/// `element` must be an owned topic-description handle not yet destroyed,
/// that no other call uses at the same time; it is not used afterwards.
pub(crate) unsafe fn destroy_topic_description_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned topic-description handle not
    // yet destroyed, that no other call uses at the same time and that is not used afterwards, as
    // `kafka_admin_TopicDescription_destroy` requires.
    unsafe { kafka_admin_TopicDescription_destroy(element as *mut kafka_admin_TopicDescription_t) }
}

/// Frees a `kafka_common_TopicPartitionInfo_t *` element of an owned list.
///
/// # Safety
///
/// `element` must be an owned topic-partition-info handle not yet destroyed,
/// that no other call uses at the same time; it is not used afterwards.
unsafe fn destroy_topic_partition_info_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned topic-partition-info handle not
    // yet destroyed, that no other call uses at the same time and that is not used afterwards, as
    // `kafka_common_TopicPartitionInfo_destroy` requires.
    unsafe { kafka_common_TopicPartitionInfo_destroy(element as *mut kafka_common_TopicPartitionInfo_t) }
}

/// A Java `Set<AclOperation>` as an owned list of borrowed
/// `const kafka_common_acl_AclOperation_t *` singletons (the list owns no
/// element), or `NULL` for Java's null set.
pub(crate) fn acl_operation_list(operations: Option<&BTreeSet<AclOperation>>) -> *mut kafka_List_t {
    match operations {
        Some(operations) => {
            let elements = operations
                .iter()
                .map(|&op| acl_operation::singleton(op) as *mut c_void)
                .collect();
            box_list(elements, None)
        },
        None => ptr::null_mut(),
    }
}

/// Reads a list of `const kafka_common_acl_AclOperation_t *` singletons into a
/// Java `Set<AclOperation>`; a `NULL` list is Java's null set.
///
/// # Safety
///
/// `list` must be `NULL` or a valid list whose elements are ACL-operation
/// singletons.
pub(crate) unsafe fn list_acl_operations(
    list: *const kafka_List_t,
    param: &'static str,
) -> Option<BTreeSet<AclOperation>> {
    if list.is_null() {
        return None;
    }
    Some(
        // SAFETY: `list` is non-null (checked above) and, per this function's `# Safety`, a valid
        // list, alive and not mutated for this call, as `require_list` requires; the borrowed
        // slice is consumed before the call returns.
        unsafe { require_list(list, param) }
            .iter()
            // SAFETY: Per this function's `# Safety`, each element of `list` is an ACL-operation
            // singleton, as `acl_operation::value_of` requires.
            .map(|&element| unsafe {
                acl_operation::value_of(
                    require_element(element, param) as *const kafka_common_acl_AclOperation_t,
                    param,
                )
            })
            .collect(),
    )
}

/// Reads a list of `const kafka_common_TopicPartitionInfo_t *` into owned
/// copies; `NULL` panics.
///
/// # Safety
///
/// `list` must be `NULL` or a valid list whose elements are valid
/// topic-partition-info handles, all kept alive and not mutated for this
/// call.
unsafe fn list_topic_partition_infos(list: *const kafka_List_t, param: &'static str) -> Vec<TopicPartitionInfo> {
    // SAFETY: Per this function's `# Safety`, `list` is null or a valid list, alive and not mutated
    // for this call, as `require_list` requires; the borrowed slice is consumed before the call
    // returns.
    unsafe { require_list(list, param) }
        .iter()
        .map(|&element| {
            // SAFETY: Per this function's `# Safety`, each element of `list` is a valid
            // topic-partition-info handle, kept alive for this call, as `topic_partition_info_ref`
            // requires; the value is cloned at once.
            unsafe {
                topic_partition_info_ref(
                    require_element(element, param) as *const kafka_common_TopicPartitionInfo_t,
                    param,
                )
            }
            .clone()
        })
        .collect()
}

/// `new TopicDescription(String name, boolean internal, List<TopicPartitionInfo> partitions)`:
/// `partitions` is a borrowed list of `const kafka_common_TopicPartitionInfo_t *`, copied; the
/// authorized operations are the empty set and the topic id `Uuid.ZERO_UUID`, as in Java.
///
/// # Parameters
///
/// - `name` - The topic name
/// - `internal` - Whether the topic is internal to Kafka
/// - `partitions` - A list of partitions where the index represents the partition id and the
///   element contains leadership and replica information for that partition.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
/// - `LocalNullPointerError` if `partitions` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name`, `partitions` panic; Java stores `null`.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string and `partitions` a
/// valid list whose elements are valid topic-partition-info handles, all
/// kept alive and not mutated for this call.
///
/// The returned handle is owned by the caller, freed with `kafka_admin_TopicDescription_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_new(
    name: *const c_char,
    internal: i8,
    partitions: *const kafka_List_t,
) -> *mut kafka_admin_TopicDescription_t {
    // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
    // `require_str` requires, and `partitions` a valid list whose elements are valid
    // topic-partition-info handles, all kept alive and not mutated for this call, as
    // `list_topic_partition_infos` requires.
    box_topic_description(TopicDescription::new(
        unsafe { require_str(name, "name") },
        internal != 0,
        unsafe { list_topic_partition_infos(partitions, "partitions") },
    ))
}

/// `new TopicDescription(String name, boolean internal,
/// List<TopicPartitionInfo> partitions, Set<AclOperation>
/// authorizedOperations)`: as [`kafka_admin_TopicDescription_new`], plus a
/// borrowed list of `const kafka_common_acl_AclOperation_t *` singletons,
/// copied; a `NULL` list is Java's null set.
///
/// # Parameters
///
/// - `name` - The topic name
/// - `internal` - Whether the topic is internal to Kafka
/// - `partitions` - A list of partitions where the index represents the partition id and the
///   element contains leadership and replica information for that partition.
/// - `authorized_operations` - authorized operations for this topic, or empty set if this is not
///   known.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
/// - `LocalNullPointerError` if `partitions` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name`, `partitions` panic; Java stores `null`.
///
/// # Safety
///
/// As [`kafka_admin_TopicDescription_new`], plus `authorized_operations`
/// `NULL` or a valid list of ACL-operation singletons.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_with_authorized_operations(
    name: *const c_char,
    internal: i8,
    partitions: *const kafka_List_t,
    authorized_operations: *const kafka_List_t,
) -> *mut kafka_admin_TopicDescription_t {
    box_topic_description(TopicDescription::with_authorized_operations(
        // SAFETY: Per this function's `# Safety` (that of `kafka_admin_TopicDescription_new`),
        // `name` is a valid NUL-terminated string, as `require_str` requires.
        unsafe { require_str(name, "name") },
        internal != 0,
        // SAFETY: Per this function's `# Safety` (that of `kafka_admin_TopicDescription_new`),
        // `partitions` is a valid list whose elements are valid topic-partition-info
        // handles, all kept alive and not mutated for this call, as `list_topic_partition_infos`
        // requires.
        unsafe { list_topic_partition_infos(partitions, "partitions") },
        // SAFETY: Per this function's `# Safety`, `authorized_operations` is null or a valid list
        // of ACL-operation singletons, as `list_acl_operations` requires.
        unsafe { list_acl_operations(authorized_operations, "authorized_operations") },
    ))
}

/// `new TopicDescription(String name, boolean internal,
/// List<TopicPartitionInfo> partitions, Set<AclOperation>
/// authorizedOperations, Uuid topicId)`: as
/// [`kafka_admin_TopicDescription_with_authorized_operations`], plus the
/// topic id, copied.
///
/// # Parameters
///
/// - `name` - The topic name
/// - `internal` - Whether the topic is internal to Kafka
/// - `partitions` - A list of partitions where the index represents the partition id and the
///   element contains leadership and replica information for that partition.
/// - `authorized_operations` - authorized operations for this topic, or empty set if this is not
///   known.
/// - `topic_id` - the topic id
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
/// - `LocalNullPointerError` if `partitions` is `NULL`
/// - `LocalNullPointerError` if `topic_id` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name`, `partitions`, `topic_id` panic; Java stores `null`.
///
/// # Safety
///
/// As [`kafka_admin_TopicDescription_with_authorized_operations`], plus
/// `topic_id` a valid uuid handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_with_authorized_operations_topic_id(
    name: *const c_char,
    internal: i8,
    partitions: *const kafka_List_t,
    authorized_operations: *const kafka_List_t,
    topic_id: *const kafka_common_Uuid_t,
) -> *mut kafka_admin_TopicDescription_t {
    box_topic_description(TopicDescription::with_authorized_operations_topic_id(
        // SAFETY: Per this function's `# Safety` (through that of
        // `kafka_admin_TopicDescription_with_authorized_operations`, that of
        // `kafka_admin_TopicDescription_new`), `name` is a valid NUL-terminated string, as
        // `require_str` requires.
        unsafe { require_str(name, "name") },
        internal != 0,
        // SAFETY: Per this function's `# Safety` (through that of
        // `kafka_admin_TopicDescription_with_authorized_operations`, that of
        // `kafka_admin_TopicDescription_new`), `partitions` is a valid list whose elements
        // are valid topic-partition-info handles, all kept alive and not mutated for this call, as
        // `list_topic_partition_infos` requires.
        unsafe { list_topic_partition_infos(partitions, "partitions") },
        // SAFETY: Per this function's `# Safety` (that of
        // `kafka_admin_TopicDescription_with_authorized_operations`), `authorized_operations` is
        // null or a valid list of ACL-operation singletons, as `list_acl_operations` requires.
        unsafe { list_acl_operations(authorized_operations, "authorized_operations") },
        // SAFETY: Per this function's `# Safety`, `topic_id` is a valid uuid handle, as `uuid_of`
        // requires.
        unsafe { uuid_of(topic_id, "topic_id") },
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
/// `self_` must be a valid topic-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_name(
    self_: *const kafka_admin_TopicDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `inner_ref` requires; the returned pointer borrows `name_c`, which
    // lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.name_c.as_ptr()
}

/// Whether the topic is internal to Kafka. An example of an internal topic is the offsets and
/// group management topic: __consumer_offsets.
///
/// # Returns
///
/// 1 if the topic is internal, else 0.
///
/// # Safety
///
/// `self_` must be a valid topic-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_is_internal(self_: *const kafka_admin_TopicDescription_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `topic_description_ref` requires.
    i8::from(unsafe { topic_description_ref(self_, "self_") }.is_internal())
}

/// Returns the id of the topic.
///
/// # Returns
///
/// The id of the topic.
///
/// # Safety
///
/// `self_` must be a valid topic-description handle. The returned id is an owned copy, freed with
/// `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_topic_id(
    self_: *const kafka_admin_TopicDescription_t,
) -> *mut kafka_common_Uuid_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `topic_description_ref` requires.
    box_uuid(unsafe { topic_description_ref(self_, "self_") }.topic_id())
}

/// A list of partitions where the index represents the partition id and the element contains
/// leadership and replica information for that partition.
///
/// # Returns
///
/// A list of `kafka_common_TopicPartitionInfo_t *` copies, in partition order.
///
/// # Safety
///
/// `self_` must be a valid topic-description handle. The returned list is owned, freed together
/// with its elements by `kafka_List_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_partitions(
    self_: *const kafka_admin_TopicDescription_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `topic_description_ref` requires.
    let elements = unsafe { topic_description_ref(self_, "self_") }
        .partitions()
        .iter()
        .map(|info| box_topic_partition_info(info.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_topic_partition_info_element))
}

/// authorized operations for this topic, or `NULL` if this is not known.
///
/// # Returns
///
/// A list of `const kafka_common_acl_AclOperation_t *` singletons, or `NULL`.
///
/// # Safety
///
/// `self_` must be a valid topic-description handle. The returned list is owned, freed with
/// `kafka_List_destroy`; its singletons are borrowed and never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_authorized_operations(
    self_: *const kafka_admin_TopicDescription_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `topic_description_ref` requires.
    acl_operation_list(unsafe { topic_description_ref(self_, "self_") }.authorized_operations())
}

/// Returns the text form of the description.
///
/// # Returns
///
/// The text form of the description.
///
/// # Safety
///
/// `self_` must be a valid topic-description handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_to_string(
    self_: *const kafka_admin_TopicDescription_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-description handle, kept
    // alive for this call, as `topic_description_ref` requires.
    into_c_string(&unsafe { topic_description_ref(self_, "self_") }.to_string())
}

/// Frees an owned topic-description handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_TopicDescription_destroy(self_: *mut kafka_admin_TopicDescription_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards; every handle is the `Box::into_raw` of a `Box<TopicDescriptionInner>`
        // (`box_topic_description`), so `from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut TopicDescriptionInner) });
    }
}
