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

//! `kafka_common_quota_ClientQuotaAlteration_t` and its nested
//! `kafka_common_quota_ClientQuotaAlteration_Op_t`:
//! `org.apache.kafka.common.quota.ClientQuotaAlteration` and
//! `ClientQuotaAlteration.Op` (CLAUDE.md §4 rule 7).

use crate::ffi::precondition::{require_element, require_list, require_ref, require_str};
use std::ffi::{CString, c_char, c_void};

use crate::common::quota::{ClientQuotaAlteration, Op};
use crate::ffi::common::quota::client_quota_entity::{
    client_quota_entity_ptr, client_quota_entity_ref, kafka_common_quota_ClientQuotaEntity_t,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, destroy_boxed, into_c_string, kafka_List_t, owned_c_string};

/// Opaque handle to a [`ClientQuotaAlteration`].
///
/// Points at the alteration itself: the entity getter borrows the entity's own
/// handle and the other getters return owned values.
#[repr(C)]
pub struct kafka_common_quota_ClientQuotaAlteration_t {
    _private: [u8; 0],
}

/// Opaque handle to a [`ClientQuotaAlteration.Op`](Op).
#[repr(C)]
pub struct kafka_common_quota_ClientQuotaAlteration_Op_t {
    _private: [u8; 0],
}

/// What a `kafka_common_quota_ClientQuotaAlteration_Op_t` points at: the op
/// plus the NUL-terminated key its getter borrows out.
pub(crate) struct OpInner {
    op: Op,
    key_c: CString,
}

impl OpInner {
    pub(crate) fn new(op: Op) -> Self {
        let key_c = owned_c_string(op.key());
        Self { op, key_c }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `op` must be a valid op handle, alive for `'a`.
unsafe fn op_inner_ref<'a>(
    op: *const kafka_common_quota_ClientQuotaAlteration_Op_t,
    param: &'static str,
) -> &'a OpInner {
    // SAFETY: Per this function's `# Safety`, `op` is a valid op handle alive for `'a`, so it
    // points at a live `OpInner`, the `Box::into_raw` of `box_op` (no view of this type is handed
    // out). Nothing mutates an `OpInner` while a handle to it exists, so the shared reference is
    // sound for `'a`.
    unsafe { require_ref::<_, OpInner>(op, param) }
}

/// The op behind a handle.
///
/// # Safety
///
/// `op` must be a valid op handle, alive for `'a`.
pub(crate) unsafe fn op_ref<'a>(
    op: *const kafka_common_quota_ClientQuotaAlteration_Op_t,
    param: &'static str,
) -> &'a Op {
    // SAFETY: Per this function's `# Safety`, `op` is a valid op handle, as `op_inner_ref`
    // requires; the reference returned lives for the same `'a`.
    &unsafe { op_inner_ref(op, param) }.op
}

/// Hands `op` to C as an owned handle, freed with
/// `kafka_common_quota_ClientQuotaAlteration_Op_destroy`.
pub(crate) fn box_op(op: Op) -> *mut kafka_common_quota_ClientQuotaAlteration_Op_t {
    Box::into_raw(Box::new(OpInner::new(op))) as *mut kafka_common_quota_ClientQuotaAlteration_Op_t
}

/// The alteration behind a handle.
///
/// # Safety
///
/// `alteration` must be a valid alteration handle, alive for `'a`.
pub(crate) unsafe fn client_quota_alteration_ref<'a>(
    alteration: *const kafka_common_quota_ClientQuotaAlteration_t,
    param: &'static str,
) -> &'a ClientQuotaAlteration {
    // SAFETY: Per this function's `# Safety`, `alteration` is a valid alteration handle alive for
    // `'a`, so it points at a live `ClientQuotaAlteration`, the `Box::into_raw` of
    // `box_client_quota_alteration` (no view of this type is handed out). Nothing mutates a
    // `ClientQuotaAlteration` while a handle to it exists, so the shared reference is sound for
    // `'a`.
    unsafe { require_ref::<_, ClientQuotaAlteration>(alteration, param) }
}

/// Hands `alteration` to C as an owned handle, freed with
/// `kafka_common_quota_ClientQuotaAlteration_destroy`.
pub(crate) fn box_client_quota_alteration(
    alteration: ClientQuotaAlteration,
) -> *mut kafka_common_quota_ClientQuotaAlteration_t {
    Box::into_raw(Box::new(alteration)) as *mut kafka_common_quota_ClientQuotaAlteration_t
}

/// `new Op(key, value)`.
///
/// # Parameters
///
/// - `key` - the quota type to alter
/// - `value` - if set then the existing value is updated, otherwise if `NAN` (Java's `null`),
///   the existing value is cleared
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `key` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `key` panics; Java stores `null`.
///
/// # Safety
///
/// `key` must be a valid NUL-terminated string; it is copied.
/// The returned handle is owned, freed with `kafka_common_quota_ClientQuotaAlteration_Op_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_Op_new(
    key: *const c_char,
    value: f64,
) -> *mut kafka_common_quota_ClientQuotaAlteration_Op_t {
    // SAFETY: Per this function's `# Safety`, `key` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    box_op(Op::new(unsafe { require_str(key, "key") }, (!value.is_nan()).then_some(value)))
}

/// `key()`.
///
/// # Returns
///
/// the quota type to alter
///
/// # Safety
///
/// `self_` must be a valid op handle.
/// The returned string is borrowed, valid as long as the handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_Op_key(
    self_: *const kafka_common_quota_ClientQuotaAlteration_Op_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid op handle, as `op_inner_ref`
    // requires; the string returned is the handle's own C string, so it lives as long as the
    // handle; that is the rustdoc's "borrowed from the handle".
    unsafe { op_inner_ref(self_, "self_") }.key_c.as_ptr()
}

/// `value()`.
///
/// # Returns
///
/// if set then the existing value is updated, otherwise if `NAN` (Java's `null`), the existing
/// value is cleared
///
/// # Safety
///
/// `self_` must be a valid op handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_Op_value(
    self_: *const kafka_common_quota_ClientQuotaAlteration_Op_t,
) -> f64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid op handle, as `op_ref` requires;
    // the reference is used only within this call.
    unsafe { op_ref(self_, "self_") }.value().unwrap_or(f64::NAN)
}

/// Returns the string form of this op.
///
/// # Returns
///
/// the string form of this op.
///
/// # Safety
///
/// `self_` must be a valid op handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_Op_to_string(
    self_: *const kafka_common_quota_ClientQuotaAlteration_Op_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid op handle, as `op_ref` requires;
    // the result is copied into an owned value before return, so the borrow lasts for this call
    // only.
    into_c_string(&unsafe { op_ref(self_, "self_") }.to_string())
}

/// Frees an owned op handle. Null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned op handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_Op_destroy(
    self_: *mut kafka_common_quota_ClientQuotaAlteration_Op_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, i.e. the `Box::into_raw` of an `OpInner` in `box_op`, so
        // `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut OpInner) });
    }
}

/// `new ClientQuotaAlteration(entity, ops)`.
///
/// # Parameters
///
/// - `entity` - the entity whose config will be modified
/// - `ops` - the alteration to perform
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `ops` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `ops` panics.
///
/// # Safety
///
/// `entity` must be a valid entity handle and `ops` a valid list of borrowed
/// `kafka_common_quota_ClientQuotaAlteration_Op_t` handles; both are copied during the call.
/// The returned handle is owned, freed with `kafka_common_quota_ClientQuotaAlteration_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_new(
    entity: *const kafka_common_quota_ClientQuotaEntity_t,
    ops: *const kafka_List_t,
) -> *mut kafka_common_quota_ClientQuotaAlteration_t {
    // SAFETY: Per this function's `# Safety`, `ops` is a valid list, which the caller keeps
    // alive and does not mutate for this call, as `require_list` requires; the borrow of its
    // elements ends when the ops are collected.
    let ops = unsafe { require_list(ops, "ops") }
        .iter()
        .map(|&op| {
            // SAFETY: Per this function's `# Safety`, every element of `ops` is a valid op handle, as
            // `op_ref` requires; the op is cloned, so the borrow lasts for this call only.
            unsafe {
                op_ref(
                    require_element(op, "ops") as *const kafka_common_quota_ClientQuotaAlteration_Op_t,
                    "ops",
                )
            }
            .clone()
        })
        .collect();
    box_client_quota_alteration(ClientQuotaAlteration::new(
        // SAFETY: Per this function's `# Safety`, `entity` is a valid entity handle, as
        // `client_quota_entity_ref` requires; it is cloned, so the borrow lasts for this call only.
        unsafe { client_quota_entity_ref(entity, "entity") }.clone(),
        ops,
    ))
}

/// `entity()`.
///
/// # Returns
///
/// the entity whose config will be modified
///
/// # Safety
///
/// `self_` must be a valid alteration handle.
/// The returned entity is borrowed, valid as long as the handle, and never destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_entity(
    self_: *const kafka_common_quota_ClientQuotaAlteration_t,
) -> *const kafka_common_quota_ClientQuotaEntity_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alteration handle, as
    // `client_quota_alteration_ref` requires. `client_quota_entity_ptr` returns a handle on the
    // entity the alteration owns, so it lives as long as the alteration; that is the rustdoc's
    // "borrowed from the handle".
    client_quota_entity_ptr(unsafe { client_quota_alteration_ref(self_, "self_") }.entity())
}

/// `ops()`.
///
/// # Returns
///
/// the alteration to perform
///
/// # Safety
///
/// `self_` must be a valid alteration handle.
/// The returned list is owned and holds owned `kafka_common_quota_ClientQuotaAlteration_Op_t`
/// copies, in the alteration's order; `kafka_List_destroy` frees it and the ops.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_ops(
    self_: *const kafka_common_quota_ClientQuotaAlteration_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alteration handle, as
    // `client_quota_alteration_ref` requires; the result is copied into an owned value before
    // return, so the borrow lasts for this call only.
    let elements = unsafe { client_quota_alteration_ref(self_, "self_") }
        .ops()
        .iter()
        .map(|op| box_op(op.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_boxed::<OpInner>))
}

/// Returns the string form of this alteration.
///
/// # Returns
///
/// the string form of this alteration.
///
/// # Safety
///
/// `self_` must be a valid alteration handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_to_string(
    self_: *const kafka_common_quota_ClientQuotaAlteration_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alteration handle, as
    // `client_quota_alteration_ref` requires; the result is copied into an owned value before
    // return, so the borrow lasts for this call only.
    into_c_string(&unsafe { client_quota_alteration_ref(self_, "self_") }.to_string())
}

/// Frees an owned alteration handle. Null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned alteration handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaAlteration_destroy(
    self_: *mut kafka_common_quota_ClientQuotaAlteration_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // alteration handle not yet destroyed, i.e. the `Box::into_raw` of a
        // `ClientQuotaAlteration` in `box_client_quota_alteration`, so `from_raw` reclaims that
        // allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut ClientQuotaAlteration) });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::common::quota::ClientQuotaEntity;
    use crate::ffi::common::quota::client_quota_entity::box_client_quota_entity;
    use crate::ffi::common::quota::client_quota_entity::kafka_common_quota_ClientQuotaEntity_destroy;
    use crate::ffi::util::{
        kafka_List_add, kafka_List_destroy, kafka_List_get, kafka_List_new, kafka_List_size, kafka_string_destroy,
    };

    #[test]
    fn op_keeps_nan_apart_from_a_value() {
        let key = CString::new("producer_byte_rate").unwrap();
        // SAFETY: Test code: `key` is a `CString` that outlives the constructors copying it, both
        // ops come from `kafka_common_quota_ClientQuotaAlteration_Op_new`, the key view is read
        // only while `set` is alive, and every owned handle (the ops, the string) is destroyed
        // once.
        unsafe {
            let set = kafka_common_quota_ClientQuotaAlteration_Op_new(key.as_ptr(), 1024.0);
            assert_eq!(*op_ref(set, "set"), Op::new("producer_byte_rate", Some(1024.0)));
            assert_eq!(
                CStr::from_ptr(kafka_common_quota_ClientQuotaAlteration_Op_key(set)).to_str(),
                Ok("producer_byte_rate")
            );
            assert_eq!(kafka_common_quota_ClientQuotaAlteration_Op_value(set), 1024.0);
            let s = kafka_common_quota_ClientQuotaAlteration_Op_to_string(set);
            assert_eq!(
                CStr::from_ptr(s).to_str().unwrap(),
                Op::new("producer_byte_rate", Some(1024.0)).to_string()
            );
            kafka_string_destroy(s);
            kafka_common_quota_ClientQuotaAlteration_Op_destroy(set);

            // NAN is Java's null: the op removes the quota.
            let remove = kafka_common_quota_ClientQuotaAlteration_Op_new(key.as_ptr(), f64::NAN);
            assert_eq!(*op_ref(remove, "remove"), Op::new("producer_byte_rate", None));
            assert!(kafka_common_quota_ClientQuotaAlteration_Op_value(remove).is_nan());
            kafka_common_quota_ClientQuotaAlteration_Op_destroy(remove);
            kafka_common_quota_ClientQuotaAlteration_Op_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn alteration_copies_its_inputs_and_borrows_its_entity() {
        let rate = CString::new("producer_byte_rate").unwrap();
        let consumer = CString::new("consumer_byte_rate").unwrap();
        let entity = ClientQuotaEntity::new(HashMap::from([("user".to_string(), Some("alice".to_string()))]));
        let expected = ClientQuotaAlteration::new(
            entity.clone(),
            vec![
                Op::new("producer_byte_rate", Some(1.0)),
                Op::new("consumer_byte_rate", None),
            ],
        );
        // SAFETY: Test code: `entity_handle` comes from `box_client_quota_entity` and the ops from
        // `kafka_common_quota_ClientQuotaAlteration_Op_new`; the input list from `kafka_List_new`
        // borrows the ops and is destroyed before them, after the constructor copies everything;
        // the entity view is used only while the alteration is alive; every owned handle (the
        // inputs, the alteration, the ops copies, the string) is destroyed once, and the `CString`s
        // outlive the calls reading them.
        unsafe {
            let entity_handle = box_client_quota_entity(entity.clone());
            let op0 = kafka_common_quota_ClientQuotaAlteration_Op_new(rate.as_ptr(), 1.0);
            let op1 = kafka_common_quota_ClientQuotaAlteration_Op_new(consumer.as_ptr(), f64::NAN);
            let ops = kafka_List_new();
            kafka_List_add(ops, op0 as *mut c_void);
            kafka_List_add(ops, op1 as *mut c_void);
            let alteration = kafka_common_quota_ClientQuotaAlteration_new(entity_handle, ops);
            // Everything was copied: the inputs go first.
            kafka_List_destroy(ops);
            kafka_common_quota_ClientQuotaAlteration_Op_destroy(op0);
            kafka_common_quota_ClientQuotaAlteration_Op_destroy(op1);
            kafka_common_quota_ClientQuotaEntity_destroy(entity_handle);

            let view = client_quota_alteration_ref(alteration, "alteration");
            assert_eq!((view.entity(), view.ops()), (expected.entity(), expected.ops()));
            assert_eq!(
                *client_quota_entity_ref(kafka_common_quota_ClientQuotaAlteration_entity(alteration), "value"),
                entity
            );
            let copies = kafka_common_quota_ClientQuotaAlteration_ops(alteration);
            assert_eq!(kafka_List_size(copies), 2);
            assert_eq!(
                *op_ref(
                    kafka_List_get(copies, 1) as *const kafka_common_quota_ClientQuotaAlteration_Op_t,
                    "value"
                ),
                Op::new("consumer_byte_rate", None)
            );
            kafka_List_destroy(copies);
            let s = kafka_common_quota_ClientQuotaAlteration_to_string(alteration);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), expected.to_string());
            kafka_string_destroy(s);
            kafka_common_quota_ClientQuotaAlteration_destroy(alteration);
            kafka_common_quota_ClientQuotaAlteration_destroy(ptr::null_mut());
        }
    }
}
