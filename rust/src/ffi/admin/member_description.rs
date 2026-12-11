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

//! `kafka_admin_MemberDescription_t`:
//! `org.apache.kafka.clients.admin.MemberDescription` (CLAUDE.md §4).
//!
//! Java's `Optional` fields cross as nullable pointers (`groupInstanceId`,
//! `rackId`, `targetAssignment`), as `-1` (`memberEpoch`) and as `-1`/`0`/`1`
//! (`upgraded`). The two assignment getters return borrowed handles valid as
//! long as the description.

use crate::ffi::precondition::require_ref;
use std::collections::HashSet;
use std::ffi::{CString, c_char, c_void};
use std::ptr;

use crate::admin::{MemberAssignment, MemberDescription};
use crate::ffi::admin::member_assignment::{
    kafka_admin_MemberAssignment_t, member_assignment_ptr, member_assignment_ref,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{c_str_to_option, c_str_to_string, into_c_string, owned_c_string};

/// Opaque handle to a [`MemberDescription`].
#[repr(C)]
pub struct kafka_admin_MemberDescription_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_MemberDescription_t`] points at: the value plus the
/// NUL-terminated strings its getters borrow out.
pub(crate) struct MemberDescriptionInner {
    description: MemberDescription,
    member_id_c: CString,
    group_instance_id_c: Option<CString>,
    rack_id_c: Option<CString>,
    client_id_c: CString,
    host_c: CString,
}

impl MemberDescriptionInner {
    fn new(description: MemberDescription) -> Self {
        let member_id_c = owned_c_string(description.consumer_id());
        let group_instance_id_c = description.group_instance_id().map(owned_c_string);
        let rack_id_c = description.rack_id().map(owned_c_string);
        let client_id_c = owned_c_string(description.client_id());
        let host_c = owned_c_string(description.host());
        Self { description, member_id_c, group_instance_id_c, rack_id_c, client_id_c, host_c }
    }
}

/// The inner value behind a handle.
///
/// # Safety
///
/// `description` must be a live member-description handle, kept alive for
/// `'a`.
unsafe fn inner_ref<'a>(
    description: *const kafka_admin_MemberDescription_t,
    param: &'static str,
) -> &'a MemberDescriptionInner {
    // SAFETY: Per this function's `# Safety`, `description` is a live member-description handle
    // kept alive for `'a`. Every `kafka_admin_MemberDescription_t` comes from
    // `box_member_description`, which boxes a `MemberDescriptionInner`, so the cast yields a valid
    // shared reference. The type has no setters, so nothing mutates it while borrowed.
    unsafe { require_ref::<_, MemberDescriptionInner>(description, param) }
}

/// Hands `description` to C as an owned handle, freed with
/// [`kafka_admin_MemberDescription_destroy`].
pub(crate) fn box_member_description(description: MemberDescription) -> *mut kafka_admin_MemberDescription_t {
    Box::into_raw(Box::new(MemberDescriptionInner::new(description))) as *mut kafka_admin_MemberDescription_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `description` must be a live member-description handle, kept alive for
/// `'a`.
pub(crate) unsafe fn member_description_ref<'a>(
    description: *const kafka_admin_MemberDescription_t,
    param: &'static str,
) -> &'a MemberDescription {
    // SAFETY: Per this function's `# Safety`, `description` is a live member-description handle
    // kept alive for `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(description, param) }.description
}

/// Frees a `kafka_admin_MemberDescription_t *` element of an owned
/// container.
///
/// # Safety
///
/// `element` must be an owned member-description handle not yet destroyed,
/// that no other call uses at the same time; it is not used afterwards.
pub(crate) unsafe fn destroy_member_description_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned member-description handle not
    // yet destroyed, that no other call uses at the same time and that is not used afterwards, as
    // `kafka_admin_MemberDescription_destroy` requires.
    unsafe { kafka_admin_MemberDescription_destroy(element as *mut kafka_admin_MemberDescription_t) }
}

fn optional_c_str(s: Option<&CString>) -> *const c_char {
    s.map_or(ptr::null(), |s| s.as_ptr())
}

/// Creates the description of a group member.
///
/// # Parameters
///
/// - `member_id` - the consumer id of the group member; `NULL` reads as empty.
/// - `group_instance_id` - the instance id of the group member, `NULL` for none.
/// - `rack_id` - the rack id of the group member, `NULL` for none.
/// - `client_id` - the client id of the group member; `NULL` reads as empty.
/// - `host` - the host where the group member is running; `NULL` reads as empty.
/// - `assignment` - the assignment of the group member; copied, the caller keeps its handle;
///   `NULL` reads as an empty assignment.
/// - `target_assignment` - the target assignment of the member, `NULL` for none; copied, the
///   caller keeps its handle.
/// - `member_epoch` - the epoch of the group member, `-1` for none.
/// - `upgraded` - 1 if the member uses the consumer protocol, 0 if it does not, `-1` if
///   unknown.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The strings must be `NULL` or valid NUL-terminated strings, and
/// `assignment` and `target_assignment` `NULL` or valid member-assignment handles. The returned handle is owned, freed with
/// [`kafka_admin_MemberDescription_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_new(
    member_id: *const c_char,
    group_instance_id: *const c_char,
    rack_id: *const c_char,
    client_id: *const c_char,
    host: *const c_char,
    assignment: *const kafka_admin_MemberAssignment_t,
    target_assignment: *const kafka_admin_MemberAssignment_t,
    member_epoch: i32,
    upgraded: i8,
) -> *mut kafka_admin_MemberDescription_t {
    let target_assignment = if target_assignment.is_null() {
        None
    } else {
        // SAFETY: Per this function's `# Safety`, `target_assignment` is null or a valid
        // member-assignment handle, and this branch runs only when it is non-null; it is kept alive
        // for this call, as `member_assignment_ref` requires, and the borrow ends with the clone.
        Some(unsafe { member_assignment_ref(target_assignment, "target_assignment") }.clone())
    };
    // Java's constructor reads a null `assignment` as an empty one.
    let assignment = if assignment.is_null() {
        MemberAssignment::new(HashSet::new())
    } else {
        // SAFETY: Per this function's `# Safety`, `assignment` is null or a valid member-assignment
        // handle, and this branch runs only when it is non-null; it is kept alive for this call, as
        // `member_assignment_ref` requires, and the borrow ends with the clone.
        unsafe { member_assignment_ref(assignment, "assignment") }.clone()
    };
    // Java's constructor reads a null `memberId`, `clientId` or `host` as an empty string, which
    // is what `c_str_to_string` reads `NULL` as.
    box_member_description(MemberDescription::new(
        // SAFETY: Per this function's `# Safety`, `member_id` is null or a valid NUL-terminated
        // string, as `c_str_to_string` requires.
        unsafe { c_str_to_string(member_id) },
        // SAFETY: Per this function's `# Safety`, `group_instance_id` is null or a valid
        // NUL-terminated string, as `c_str_to_option` requires.
        unsafe { c_str_to_option(group_instance_id) },
        // SAFETY: Per this function's `# Safety`, `rack_id` is null or a valid NUL-terminated
        // string, as `c_str_to_option` requires.
        unsafe { c_str_to_option(rack_id) },
        // SAFETY: Per this function's `# Safety`, `client_id` is null or a valid NUL-terminated
        // string, as `c_str_to_string` requires.
        unsafe { c_str_to_string(client_id) },
        // SAFETY: Per this function's `# Safety`, `host` is null or a valid NUL-terminated string,
        // as `c_str_to_string` requires.
        unsafe { c_str_to_string(host) },
        assignment,
        target_assignment,
        (member_epoch >= 0).then_some(member_epoch),
        (upgraded >= 0).then_some(upgraded != 0),
    ))
}

/// Returns the consumer id of the group member.
///
/// # Returns
///
/// The consumer id of the group member.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_consumer_id(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.member_id_c.as_ptr()
}

/// The instance id of the group member.
///
/// # Returns
///
/// The id, `NULL` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_group_instance_id(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    optional_c_str(unsafe { inner_ref(self_, "self_") }.group_instance_id_c.as_ref())
}

/// The rack id of the group member.
///
/// It is only available for consumer groups using the new consumer group protocol
/// (`group.protocol=consumer`).
///
/// # Returns
///
/// The rack id, `NULL` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_rack_id(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    optional_c_str(unsafe { inner_ref(self_, "self_") }.rack_id_c.as_ref())
}

/// Returns the client id of the group member.
///
/// # Returns
///
/// The client id of the group member.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_client_id(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.client_id_c.as_ptr()
}

/// Returns the host where the group member is running.
///
/// # Returns
///
/// The host where the group member is running.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is borrowed, valid as
/// long as the description.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_host(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `inner_ref` requires. The returned string is a `CString` the handle
    // owns, so it lives as long as the handle.
    unsafe { inner_ref(self_, "self_") }.host_c.as_ptr()
}

/// Returns the assignment of the group member. Provided for both classic group and consumer
/// group.
///
/// # Returns
///
/// The assignment of the group member. Provided for both classic group and consumer
/// group.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned handle is borrowed, valid as
/// long as the description, never passed to
/// `kafka_admin_MemberAssignment_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_assignment(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const kafka_admin_MemberAssignment_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `member_description_ref` requires. The returned view points into the
    // handle's `MemberDescriptionInner`, so it lives as long as the handle.
    member_assignment_ptr(unsafe { member_description_ref(self_, "self_") }.assignment())
}

/// The target assignment of the member. Provided only for consumer group.
///
/// # Returns
///
/// The assignment, `NULL` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned handle is borrowed, valid as
/// long as the description, never passed to
/// `kafka_admin_MemberAssignment_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_target_assignment(
    self_: *const kafka_admin_MemberDescription_t,
) -> *const kafka_admin_MemberAssignment_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `member_description_ref` requires. The returned view points into the
    // handle's `MemberDescriptionInner`, so it lives as long as the handle.
    unsafe { member_description_ref(self_, "self_") }
        .target_assignment()
        .map_or(ptr::null(), member_assignment_ptr)
}

/// The epoch of the group member. The optional is set to an integer if the member is in a
/// `CONSUMER` group, and to empty if it is in a `CLASSIC` group.
///
/// # Returns
///
/// The epoch, or `-1` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid member-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_member_epoch(
    self_: *const kafka_admin_MemberDescription_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `member_description_ref` requires.
    unsafe { member_description_ref(self_, "self_") }.member_epoch().unwrap_or(-1)
}

/// The flag indicating whether a member within a `CONSUMER` group uses the `CONSUMER` protocol.
/// The optional is set to true if it does, to false if it does not, and to empty if it is unknown
/// or if the group is a `CLASSIC` group.
///
/// # Returns
///
/// `1` or `0` for the present value, `-1` for `Optional.empty()`.
///
/// # Safety
///
/// `self_` must be a valid member-description handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_upgraded(self_: *const kafka_admin_MemberDescription_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `member_description_ref` requires.
    unsafe { member_description_ref(self_, "self_") }
        .upgraded()
        .map_or(-1, i8::from)
}

/// Returns the text form of the description.
///
/// # Returns
///
/// The text form of the description.
///
/// # Safety
///
/// `self_` must be a valid member-description handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_to_string(
    self_: *const kafka_admin_MemberDescription_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid member-description handle, kept
    // alive for this call, as `member_description_ref` requires.
    into_c_string(&unsafe { member_description_ref(self_, "self_") }.to_string())
}

/// Frees an owned member-description handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_MemberDescription_destroy(self_: *mut kafka_admin_MemberDescription_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null here, and per this function's `# Safety` it is an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every member-description handle comes from `box_member_description`, which
        // boxes a `MemberDescriptionInner`, so `Box::from_raw` reclaims that box.
        drop(unsafe { Box::from_raw(self_ as *mut MemberDescriptionInner) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::admin::classic_group_description::{
        classic_group_description_ref, kafka_admin_ClassicGroupDescription_destroy,
        kafka_admin_ClassicGroupDescription_new,
    };
    use crate::ffi::admin::consumer_group_description::{
        consumer_group_description_ref, kafka_admin_ConsumerGroupDescription_destroy,
        kafka_admin_ConsumerGroupDescription_new,
    };
    use crate::ffi::common::classic_group_state::kafka_common_ClassicGroupState_stable;
    use crate::ffi::common::group_state::kafka_common_GroupState_stable;
    use crate::ffi::common::group_type::kafka_common_GroupType_consumer;

    #[test]
    fn null_ids_members_and_assignment_read_as_empty_as_in_java() {
        // SAFETY: Test code: every pointer is `NULL` where each constructor's `# Safety` allows it,
        // or a singleton / a NUL-terminated literal; each handle is destroyed once.
        unsafe {
            let member = kafka_admin_MemberDescription_new(
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                -1,
                -1,
            );
            let description = member_description_ref(member, "member");
            assert_eq!(description.consumer_id(), "");
            assert_eq!(description.client_id(), "");
            assert_eq!(description.host(), "");
            assert!(description.assignment().topic_partitions().is_empty());
            kafka_admin_MemberDescription_destroy(member);

            let group = kafka_admin_ConsumerGroupDescription_new(
                ptr::null(),
                0,
                ptr::null(),
                ptr::null(),
                kafka_common_GroupType_consumer(),
                kafka_common_GroupState_stable(),
                ptr::null(),
                ptr::null(),
                -1,
                -1,
            );
            let description = consumer_group_description_ref(group, "group");
            assert_eq!(description.group_id(), "");
            assert!(description.members().is_empty());
            assert_eq!(description.partition_assignor(), "");
            kafka_admin_ConsumerGroupDescription_destroy(group);

            let group = kafka_admin_ClassicGroupDescription_new(
                ptr::null(),
                c"consumer".as_ptr(),
                ptr::null(),
                ptr::null(),
                kafka_common_ClassicGroupState_stable(),
                ptr::null(),
            );
            let description = classic_group_description_ref(group, "group");
            assert_eq!(description.group_id(), "");
            assert_eq!(description.protocol_data(), "");
            assert!(description.members().is_empty());
            kafka_admin_ClassicGroupDescription_destroy(group);
        }
    }
}
