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

//! `kafka_admin_ConsumerGroupDescription_t`:
//! `org.apache.kafka.clients.admin.ConsumerGroupDescription` (CLAUDE.md §4).
//!
//! The coordinator getter returns a borrowed node valid as long as the
//! description (null for Java's null); `authorizedOperations()` is null when
//! the broker did not report them; `Optional<Integer> groupEpoch()` and
//! `targetAssignmentEpoch()` cross as `-1` when empty.

use crate::ffi::precondition::{require_element, require_list, require_ref};
use std::ffi::{CString, c_char, c_void};

use crate::admin::{ConsumerGroupDescription, MemberDescription};
use crate::ffi::admin::member_description::{
    box_member_description, destroy_member_description_element, kafka_admin_MemberDescription_t, member_description_ref,
};
use crate::ffi::admin::topic_description::{acl_operation_list, list_acl_operations};
use crate::ffi::common::group_state::{self, kafka_common_GroupState_t};
use crate::ffi::common::group_type::{self, kafka_common_GroupType_t};
use crate::ffi::common::node::{NodeInner, kafka_common_Node_t, optional_node, optional_node_ptr};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, c_str_to_string, into_c_string, kafka_List_t, owned_c_string};

/// Opaque handle to a [`ConsumerGroupDescription`].
#[repr(C)]
pub struct kafka_admin_ConsumerGroupDescription_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_ConsumerGroupDescription_t`] points at: the value plus
/// the NUL-terminated strings and the coordinator handle its getters borrow
/// out.
pub(crate) struct ConsumerGroupDescriptionInner {
    description: ConsumerGroupDescription,
    group_id_c: CString,
    partition_assignor_c: CString,
    coordinator: Option<NodeInner>,
}

impl ConsumerGroupDescriptionInner {
    fn new(description: ConsumerGroupDescription) -> Self {
        let group_id_c = owned_c_string(description.group_id());
        let partition_assignor_c = owned_c_string(description.partition_assignor());
        let coordinator = description.coordinator().cloned().map(NodeInner::new);
        Self { description, group_id_c, partition_assignor_c, coordinator }
    }
}

/// The inner value behind a handle.
///
/// # Safety
///
/// `description` must be a live consumer-group-description handle, kept
/// alive for `'a`.
unsafe fn inner_ref<'a>(
    description: *const kafka_admin_ConsumerGroupDescription_t,
    param: &'static str,
) -> &'a ConsumerGroupDescriptionInner {
    // SAFETY: Per this function's `# Safety`, `description` is a live consumer-group-description
    // handle kept alive for `'a`. Every `kafka_admin_ConsumerGroupDescription_t` comes from
    // `box_consumer_group_description`, which boxes a `ConsumerGroupDescriptionInner`, so the cast
    // yields a valid shared reference. The type has no setters, so nothing mutates it while
    // borrowed.
    unsafe { require_ref::<_, ConsumerGroupDescriptionInner>(description, param) }
}

/// Hands `description` to C as an owned handle, freed with
/// [`kafka_admin_ConsumerGroupDescription_destroy`].
pub(crate) fn box_consumer_group_description(
    description: ConsumerGroupDescription,
) -> *mut kafka_admin_ConsumerGroupDescription_t {
    Box::into_raw(Box::new(ConsumerGroupDescriptionInner::new(description)))
        as *mut kafka_admin_ConsumerGroupDescription_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `description` must be a live consumer-group-description handle, kept
/// alive for `'a`.
pub(crate) unsafe fn consumer_group_description_ref<'a>(
    description: *const kafka_admin_ConsumerGroupDescription_t,
    param: &'static str,
) -> &'a ConsumerGroupDescription {
    // SAFETY: Per this function's `# Safety`, `description` is a live consumer-group-description
    // handle kept alive for `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(description, param) }.description
}

/// Frees a `kafka_admin_ConsumerGroupDescription_t *` element of an owned
/// container.
///
/// # Safety
///
/// `element` must be an owned consumer-group-description handle not yet
/// destroyed, that no other call uses at the same time; it is not used
/// afterwards.
pub(crate) unsafe fn destroy_consumer_group_description_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned consumer-group-description
    // handle not yet destroyed, that no other call uses at the same time and that is not used
    // afterwards, as `kafka_admin_ConsumerGroupDescription_destroy` requires.
    unsafe { kafka_admin_ConsumerGroupDescription_destroy(element as *mut kafka_admin_ConsumerGroupDescription_t) }
}

/// Reads a list of `const kafka_admin_MemberDescription_t *` into owned
/// copies; `NULL` reads as empty, as Java's constructors read a null `members`.
///
/// # Safety
///
/// `list` must be `NULL` or a valid list whose elements are member-description
/// handles, alive and not mutated for this call.
unsafe fn list_member_descriptions(list: *const kafka_List_t, param: &'static str) -> Vec<MemberDescription> {
    if list.is_null() {
        return Vec::new();
    }
    // SAFETY: `list` is non-null (checked above) and, per this function's `# Safety`, a valid list
    // handle, alive and not mutated for this call, as `require_list` requires; the borrowed slice
    // does not outlive the call.
    unsafe { require_list(list, param) }
        .iter()
        .map(|&element| {
            // SAFETY: Per this function's `# Safety`, every element of `list` is a member-description
            // handle alive for this call, as `member_description_ref` requires; the borrow ends with
            // the clone.
            unsafe {
                member_description_ref(require_element(element, param) as *const kafka_admin_MemberDescription_t, param)
            }
            .clone()
        })
        .collect()
}

/// A Java `Collection<MemberDescription>` as an owned list of owned
/// `kafka_admin_MemberDescription_t *` copies.
fn member_description_list(members: &[MemberDescription]) -> *mut kafka_List_t {
    let elements = members
        .iter()
        .map(|m| box_member_description(m.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_member_description_element))
}

/// Creates the description of a consumer group.
///
/// WARNING: `NULL` `group_type`, `group_state` panic; Java stores `null`.
///
/// # Parameters
///
/// - `group_id` - the id of the consumer group; `NULL` reads as empty.
/// - `is_simple_consumer_group` - 1 if the group is simple, else 0.
/// - `members` - the members of the group, a list of `const kafka_admin_MemberDescription_t *`,
///   copied; `NULL` reads as empty.
/// - `partition_assignor` - the consumer group partition assignor; `NULL` reads as empty.
/// - `group_type` - the group type, a singleton.
/// - `group_state` - the group state, a singleton.
/// - `coordinator` - the group coordinator, copied; `NULL` if not known.
/// - `authorized_operations` - the authorized operations for this group, a list of
///   `const kafka_common_acl_AclOperation_t *` singletons, copied; `NULL` if not known.
/// - `group_epoch` - the epoch of the group, `-1` for none.
/// - `target_assignment_epoch` - the epoch of the target assignment, `-1` for none.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `group_type` is `NULL`
/// - `LocalNullPointerError` if `group_state` is `NULL`
///
/// # Safety
///
/// The strings must be valid NUL-terminated strings (`NULL` where it reads as empty), the lists
/// `NULL` or valid borrowed lists of the documented handles, the enums singletons of their types
/// and `coordinator` `NULL` or a valid node handle. The returned handle is owned, freed with
/// [`kafka_admin_ConsumerGroupDescription_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_new(
    group_id: *const c_char,
    is_simple_consumer_group: i8,
    members: *const kafka_List_t,
    partition_assignor: *const c_char,
    group_type: *const kafka_common_GroupType_t,
    group_state: *const kafka_common_GroupState_t,
    coordinator: *const kafka_common_Node_t,
    authorized_operations: *const kafka_List_t,
    group_epoch: i32,
    target_assignment_epoch: i32,
) -> *mut kafka_admin_ConsumerGroupDescription_t {
    box_consumer_group_description(ConsumerGroupDescription::new(
        // SAFETY: Per this function's `# Safety`, `group_id` is null or a valid NUL-terminated string,
        // as `c_str_to_string` requires; Java reads a null one as empty.
        unsafe { c_str_to_string(group_id) },
        is_simple_consumer_group != 0,
        // SAFETY: Per this function's `# Safety`, `members` is null or a valid list of the
        // documented `const kafka_admin_MemberDescription_t *` handles, alive and not mutated for
        // this call, as `list_member_descriptions` requires.
        unsafe { list_member_descriptions(members, "members") },
        // SAFETY: Per this function's `# Safety`, `partition_assignor` is null or a valid NUL-terminated string,
        // as `c_str_to_string` requires; Java reads a null one as empty.
        unsafe { c_str_to_string(partition_assignor) },
        // SAFETY: Per this function's `# Safety`, `group_type` is a `kafka_common_GroupType_t`
        // singleton, as `group_type::value_of` requires.
        unsafe { group_type::value_of(group_type, "group_type") },
        // SAFETY: Per this function's `# Safety`, `group_state` is a `kafka_common_GroupState_t`
        // singleton, as `group_state::value_of` requires.
        unsafe { group_state::value_of(group_state, "group_state") },
        // SAFETY: Per this function's `# Safety`, `coordinator` is null or a valid node handle, as
        // `optional_node` requires.
        unsafe { optional_node(coordinator) },
        // SAFETY: Per this function's `# Safety`, `authorized_operations` is null or a valid list
        // of the documented `const kafka_common_acl_AclOperation_t *` singletons, as
        // `list_acl_operations` requires.
        unsafe { list_acl_operations(authorized_operations, "authorized_operations") },
        (group_epoch >= 0).then_some(group_epoch),
        (target_assignment_epoch >= 0).then_some(target_assignment_epoch),
    ))
}

/// Returns the id of the consumer group.
///
/// # Returns
///
/// The id of the consumer group.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned string is borrowed,
/// valid as long as the
/// description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_group_id(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `inner_ref` requires. The returned string is a `CString` the
    // handle owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.group_id_c.as_ptr()
}

/// If consumer group is simple or not.
///
/// # Returns
///
/// 1 if it is simple, else 0.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_is_simple_consumer_group(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    i8::from(unsafe { consumer_group_description_ref(self_, "self_") }.is_simple_consumer_group())
}

/// A list of the members of the consumer group.
///
/// # Returns
///
/// A list of `kafka_admin_MemberDescription_t *` copies, in Java's order.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned list is owned, freed
/// together with
/// its elements by `kafka_List_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_members(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    member_description_list(unsafe { consumer_group_description_ref(self_, "self_") }.members())
}

/// Returns the consumer group partition assignor.
///
/// # Returns
///
/// The consumer group partition assignor.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned string is borrowed,
/// valid as long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_partition_assignor(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `inner_ref` requires. The returned string is a `CString` the
    // handle owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.partition_assignor_c.as_ptr()
}

/// Returns the group type (or the protocol) of this consumer group. It defaults to Classic if not
/// provided by the server.
///
/// # Returns
///
/// The group type (or the protocol) of this consumer group. It defaults to Classic if not
/// provided by the server.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned
/// `kafka_common_GroupType_t` singleton is never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_type(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *const kafka_common_GroupType_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    group_type::singleton(unsafe { consumer_group_description_ref(self_, "self_") }.r#type())
}

/// Returns the group state, or `UNKNOWN` if the state is too new for us to parse.
///
/// # Returns
///
/// The group state, or `UNKNOWN` if the state is too new for us to parse.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned
/// `kafka_common_GroupState_t` singleton is never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_group_state(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *const kafka_common_GroupState_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    group_state::singleton(unsafe { consumer_group_description_ref(self_, "self_") }.group_state())
}

/// The consumer group coordinator, or `NULL` if the coordinator is not known.
///
/// # Returns
///
/// The coordinator node, or `NULL`.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned node is borrowed, valid
/// as long as the
/// description, never passed to `kafka_common_Node_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_coordinator(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *const kafka_common_Node_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `inner_ref` requires. The returned node points at the
    // `NodeInner` the handle owns, so it lives as long as the handle.
    optional_node_ptr(unsafe { inner_ref(self_, "self_") }.coordinator.as_ref())
}

/// authorizedOperations for this group, or `NULL` if that information is not known.
///
/// # Returns
///
/// A list of `const kafka_common_acl_AclOperation_t *` singletons, or `NULL`.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle. The returned list is owned, freed
/// with
/// `kafka_List_destroy`; its singletons are borrowed and never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_authorized_operations(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    acl_operation_list(unsafe { consumer_group_description_ref(self_, "self_") }.authorized_operations())
}

/// The epoch of the consumer group. The optional is set to an integer if it is a `CONSUMER`
/// group, and to empty if it is a `CLASSIC` group.
///
/// # Returns
///
/// The epoch, or `-1` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_group_epoch(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    unsafe { consumer_group_description_ref(self_, "self_") }
        .group_epoch()
        .unwrap_or(-1)
}

/// The epoch of the target assignment. The optional is set to an integer if it is a `CONSUMER`
/// group, and to empty if it is a `CLASSIC` group.
///
/// # Returns
///
/// The epoch, or `-1` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid consumer-group-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_target_assignment_epoch(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid consumer-group-description handle,
    // kept alive for this call, as `consumer_group_description_ref` requires.
    unsafe { consumer_group_description_ref(self_, "self_") }
        .target_assignment_epoch()
        .unwrap_or(-1)
}

/// Returns the text form of the description.
///
/// # Returns
///
/// The text form of the description.
///
/// # Safety
///
/// `self_` must be a live consumer-group-description handle. The returned string is owned, freed
/// with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_to_string(
    self_: *const kafka_admin_ConsumerGroupDescription_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer-group-description handle, kept alive for
    // this call, as `consumer_group_description_ref` requires.
    into_c_string(&unsafe { consumer_group_description_ref(self_, "self_") }.to_string())
}

/// Frees an owned consumer-group-description handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_ConsumerGroupDescription_destroy(
    self_: *mut kafka_admin_ConsumerGroupDescription_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null here, and per this function's `# Safety` it is an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every consumer-group-description handle comes from
        // `box_consumer_group_description`, which boxes a `ConsumerGroupDescriptionInner`, so
        // `Box::from_raw` reclaims that box.
        drop(unsafe { Box::from_raw(self_ as *mut ConsumerGroupDescriptionInner) });
    }
}
