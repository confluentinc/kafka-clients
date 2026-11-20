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

//! `kafka_admin_MemberAssignment_t`:
//! `org.apache.kafka.clients.admin.MemberAssignment` (CLAUDE.md §4). The
//! handle points at the Rust value, so a `MemberAssignment` held inside a
//! `kafka_admin_MemberDescription_t` is borrowed out by address.

use crate::ffi::precondition::require_ref;
use std::collections::HashSet;
use std::ffi::c_char;

use crate::admin::MemberAssignment;
use crate::common::TopicPartition;
use crate::ffi::common::topic_partition::{list_topic_partitions, sorted_topic_partition_list};
use crate::ffi::ffi_guard;
use crate::ffi::util::{into_c_string, kafka_List_t};

/// Opaque handle to a [`MemberAssignment`].
#[repr(C)]
pub struct kafka_admin_MemberAssignment_t {
    _private: [u8; 0],
}

/// Hands `assignment` to C as an owned handle, freed with
/// [`kafka_admin_MemberAssignment_destroy`].
pub(crate) fn box_member_assignment(assignment: MemberAssignment) -> *mut kafka_admin_MemberAssignment_t {
    Box::into_raw(Box::new(assignment)) as *mut kafka_admin_MemberAssignment_t
}

/// A borrowed handle on `assignment`, valid as long as the value stays where
/// it is (inside a boxed parent handle).
pub(crate) fn member_assignment_ptr(assignment: &MemberAssignment) -> *const kafka_admin_MemberAssignment_t {
    assignment as *const MemberAssignment as *const kafka_admin_MemberAssignment_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `assignment` must be a live member-assignment handle, kept alive for
/// `'a`.
pub(crate) unsafe fn member_assignment_ref<'a>(
    assignment: *const kafka_admin_MemberAssignment_t,
    param: &'static str,
) -> &'a MemberAssignment {
    // SAFETY: Per this function's `# Safety`, `assignment` is a live member-assignment handle kept
    // alive for `'a`. Every `kafka_admin_MemberAssignment_t` points at a `MemberAssignment`:
    // `box_member_assignment` boxes one and `member_assignment_ptr` borrows one inside its parent
    // handle, so the cast yields a valid shared reference. The type has no setters, so nothing
    // mutates it while borrowed.
    unsafe { require_ref::<_, MemberAssignment>(assignment, param) }
}

/// Creates an instance with the specified parameters.
///
/// # Parameters
///
/// - `topic_partitions` - List of topic partitions
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `topic_partitions` must be `NULL`, read as empty, or a valid borrowed list of
/// `const kafka_common_TopicPartition_t *`, copied. The returned handle is owned, freed with
/// [`kafka_admin_MemberAssignment_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberAssignment_new(
    topic_partitions: *const kafka_List_t,
) -> *mut kafka_admin_MemberAssignment_t {
    // SAFETY: Per this function's `# Safety`, `topic_partitions` is null or a valid list of
    // topic-partition handles, as `list_topic_partitions` requires.
    let partitions: HashSet<TopicPartition> = unsafe {
        if topic_partitions.is_null() {
            Default::default()
        } else {
            list_topic_partitions(topic_partitions, "topic_partitions")
        }
    }
    .into_iter()
    .collect();
    box_member_assignment(MemberAssignment::new(partitions))
}

/// The topic partitions assigned to a group member.
///
/// # Returns
///
/// The partitions, ordered by topic then partition.
///
/// # Safety
///
/// `self_` must be a valid member-assignment handle. The returned list of
/// `kafka_common_TopicPartition_t *` copies is owned, freed with `kafka_List_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberAssignment_topic_partitions(
    self_: *const kafka_admin_MemberAssignment_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-assignment handle, kept
    // alive for this call, as `member_assignment_ref` requires.
    sorted_topic_partition_list(unsafe { member_assignment_ref(self_, "self_") }.topic_partitions())
}

/// Returns the text form of the assignment.
///
/// # Returns
///
/// The text form of the assignment.
///
/// # Safety
///
/// `self_` must be a valid member-assignment handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberAssignment_to_string(
    self_: *const kafka_admin_MemberAssignment_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-assignment handle, kept
    // alive for this call, as `member_assignment_ref` requires.
    into_c_string(&unsafe { member_assignment_ref(self_, "self_") }.to_string())
}

/// Frees an owned member-assignment handle. Null is a no-op; a handle
/// borrowed from a `kafka_admin_MemberDescription_t` is never passed here.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no
/// other call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberAssignment_destroy(self_: *mut kafka_admin_MemberAssignment_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null here, and per this function's `# Safety` it is an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Owned handles come only from `box_member_assignment`, which boxes a
        // `MemberAssignment`, so `Box::from_raw` reclaims that box.
        drop(unsafe { Box::from_raw(self_ as *mut MemberAssignment) });
    }
}
