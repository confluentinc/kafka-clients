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

//! `kafka_admin_AlterConfigOp_t`:
//! `org.apache.kafka.clients.admin.AlterConfigOp` with its nested enum
//! `kafka_admin_AlterConfigOp_OpType_t` (CLAUDE.md §4, "Nested types" and
//! "Enums"). The config-entry getter returns a borrowed handle valid as long
//! as the operation.

#![expect(non_camel_case_types)]

use crate::ffi::precondition::require_ref;
use std::ffi::c_char;

use crate::admin::{AlterConfigOp, OpType};
use crate::ffi::admin::config_entry::{ConfigEntryInner, config_entry_ref, kafka_admin_ConfigEntry_t};
use crate::ffi::ffi_guard;
use crate::ffi::util::into_c_string;

// ---------------------------------------------------------------------------
// AlterConfigOp.OpType
// ---------------------------------------------------------------------------

/// Opaque handle to an [`OpType`] singleton.
#[repr(C)]
pub struct kafka_admin_AlterConfigOp_OpType_t {
    _private: [u8; 0],
}

/// The values of [`OpType`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_admin_AlterConfigOp_OpType_e {
    kafka_admin_AlterConfigOp_OpType_SET = 0,
    kafka_admin_AlterConfigOp_OpType_DELETE = 1,
    kafka_admin_AlterConfigOp_OpType_APPEND = 2,
    kafka_admin_AlterConfigOp_OpType_SUBTRACT = 3,
}

/// The value an `_err` twin returning [`kafka_admin_AlterConfigOp_OpType_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_admin_AlterConfigOp_OpType_e {
    fn fail() -> Self {
        Self::kafka_admin_AlterConfigOp_OpType_SET
    }
}

/// One static instance per value, indexed by
/// [`kafka_admin_AlterConfigOp_OpType_e`].
static VARIANTS: [OpType; 4] = [OpType::Set, OpType::Delete, OpType::Append, OpType::Subtract];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(op_type: OpType) -> kafka_admin_AlterConfigOp_OpType_e {
    match op_type {
        OpType::Set => kafka_admin_AlterConfigOp_OpType_e::kafka_admin_AlterConfigOp_OpType_SET,
        OpType::Delete => kafka_admin_AlterConfigOp_OpType_e::kafka_admin_AlterConfigOp_OpType_DELETE,
        OpType::Append => kafka_admin_AlterConfigOp_OpType_e::kafka_admin_AlterConfigOp_OpType_APPEND,
        OpType::Subtract => kafka_admin_AlterConfigOp_OpType_e::kafka_admin_AlterConfigOp_OpType_SUBTRACT,
    }
}

/// The borrowed singleton standing for `op_type`.
pub(crate) fn op_type_singleton(op_type: OpType) -> *const kafka_admin_AlterConfigOp_OpType_t {
    &VARIANTS[enum_of(op_type) as usize] as *const OpType as *const kafka_admin_AlterConfigOp_OpType_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `op_type` must be a singleton returned by this module.
pub(crate) unsafe fn op_type_value_of(
    op_type: *const kafka_admin_AlterConfigOp_OpType_t,
    param: &'static str,
) -> OpType {
    // SAFETY: Per this function's `# Safety`, `op_type` is a singleton returned by this module:
    // `op_type_singleton`, the only producer of `kafka_admin_AlterConfigOp_OpType_t` pointers,
    // casts `&VARIANTS[i]` from `*const OpType`, so it points at a live `OpType` in a `static`,
    // which is `Copy` and immutable.
    *unsafe { require_ref::<_, OpType>(op_type, param) }
}

/// Returns `OpType.SET`, a static singleton never freed.
///
/// # Returns
///
/// `OpType.SET`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_AlterConfigOp_OpType_set() -> *const kafka_admin_AlterConfigOp_OpType_t {
    op_type_singleton(OpType::Set)
}

/// Returns `OpType.DELETE`, a static singleton never freed.
///
/// # Returns
///
/// `OpType.DELETE`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_AlterConfigOp_OpType_delete() -> *const kafka_admin_AlterConfigOp_OpType_t {
    op_type_singleton(OpType::Delete)
}

/// Returns `OpType.APPEND`, a static singleton never freed.
///
/// # Returns
///
/// `OpType.APPEND`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_AlterConfigOp_OpType_append() -> *const kafka_admin_AlterConfigOp_OpType_t {
    op_type_singleton(OpType::Append)
}

/// Returns `OpType.SUBTRACT`, a static singleton never freed.
///
/// # Returns
///
/// `OpType.SUBTRACT`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_AlterConfigOp_OpType_subtract() -> *const kafka_admin_AlterConfigOp_OpType_t {
    op_type_singleton(OpType::Subtract)
}

/// Returns the C enumerator of a singleton, for a `switch`.
///
/// # Returns
///
/// The C enumerator of a singleton, for a `switch`.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_OpType__enum(
    self_: *const kafka_admin_AlterConfigOp_OpType_t,
) -> kafka_admin_AlterConfigOp_OpType_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `op_type_value_of` requires.
    enum_of(unsafe { op_type_value_of(self_, "self_") })
}

/// Returns the Java constant name, as `OpType.toString()`.
///
/// # Returns
///
/// The Java constant name, as `OpType.toString()`.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The string is owned by the caller, freed
/// with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_OpType_to_string(
    self_: *const kafka_admin_AlterConfigOp_OpType_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `op_type_value_of` requires.
    into_c_string(&unsafe { op_type_value_of(self_, "self_") }.to_string())
}

/// Returns the wire-protocol byte of the operation, as `OpType.id()`.
///
/// # Returns
///
/// The wire-protocol byte of the operation, as `OpType.id()`.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_OpType_id(self_: *const kafka_admin_AlterConfigOp_OpType_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `op_type_value_of` requires.
    unsafe { op_type_value_of(self_, "self_") }.id()
}

/// `OpType.forId(byte id)`: the operation type with that wire byte.
///
/// # Parameters
///
/// - `id` - the wire byte
///
/// # Returns
///
/// The singleton, or `NULL` for an id Java does not know (Java returns null).
///
/// # Safety
///
/// The returned singleton is borrowed and never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_AlterConfigOp_OpType_for_id(id: i8) -> *const kafka_admin_AlterConfigOp_OpType_t {
    OpType::for_id(id).map_or(std::ptr::null(), op_type_singleton)
}

// ---------------------------------------------------------------------------
// AlterConfigOp
// ---------------------------------------------------------------------------

/// Opaque handle to an [`AlterConfigOp`].
#[repr(C)]
pub struct kafka_admin_AlterConfigOp_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_AlterConfigOp_t`] points at: the operation plus the
/// handle of its config entry, which the getter borrows out.
pub(crate) struct AlterConfigOpInner {
    op: AlterConfigOp,
    config_entry: ConfigEntryInner,
}

impl AlterConfigOpInner {
    pub(crate) fn new(op: AlterConfigOp) -> Self {
        let config_entry = ConfigEntryInner::new(op.config_entry().clone());
        Self { op, config_entry }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `op` must be a valid alter-config-op handle, kept alive for `'a`.
unsafe fn inner_ref<'a>(op: *const kafka_admin_AlterConfigOp_t, param: &'static str) -> &'a AlterConfigOpInner {
    // SAFETY: Per this function's `# Safety`, `op` is a valid alter-config-op handle kept alive for
    // `'a`; every `kafka_admin_AlterConfigOp_t` is the `Box::into_raw` of a
    // `Box<AlterConfigOpInner>` (`box_alter_config_op`, the only producer), so the shared reference
    // is to a live `AlterConfigOpInner`, which no entry point mutates.
    unsafe { require_ref::<_, AlterConfigOpInner>(op, param) }
}

/// The operation behind a handle.
///
/// # Safety
///
/// `op` must be a valid alter-config-op handle, kept alive for `'a`.
pub(crate) unsafe fn alter_config_op_ref<'a>(
    op: *const kafka_admin_AlterConfigOp_t,
    param: &'static str,
) -> &'a AlterConfigOp {
    // SAFETY: Per this function's `# Safety`, `op` is a valid alter-config-op handle kept alive for
    // `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(op, param) }.op
}

/// Hands `op` to C as an owned handle, freed with
/// [`kafka_admin_AlterConfigOp_destroy`].
pub(crate) fn box_alter_config_op(op: AlterConfigOp) -> *mut kafka_admin_AlterConfigOp_t {
    Box::into_raw(Box::new(AlterConfigOpInner::new(op))) as *mut kafka_admin_AlterConfigOp_t
}

/// `new AlterConfigOp(ConfigEntry configEntry, OpType operationType)`.
///
/// # Parameters
///
/// - `config_entry` - the entry to alter, copied: the caller keeps its handle
/// - `operation_type` - how to alter it
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `config_entry` must be a valid config-entry handle and `operation_type` an op-type singleton.
/// The operation is owned by the caller, freed with `kafka_admin_AlterConfigOp_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_new(
    config_entry: *const kafka_admin_ConfigEntry_t,
    operation_type: *const kafka_admin_AlterConfigOp_OpType_t,
) -> *mut kafka_admin_AlterConfigOp_t {
    // SAFETY: Per this function's `# Safety`, `config_entry` is a valid config-entry handle, kept
    // alive for this call, as `config_entry_ref` requires (the entry is cloned at once), and
    // `operation_type` an op-type singleton, as `op_type_value_of` requires.
    box_alter_config_op(AlterConfigOp::new(
        unsafe { config_entry_ref(config_entry, "config_entry") }.clone(),
        unsafe { op_type_value_of(operation_type, "operation_type") },
    ))
}

/// Returns the entry to alter, as `configEntry()`.
///
/// # Returns
///
/// The entry to alter, as `configEntry()`.
///
/// # Safety
///
/// `self_` must be a valid alter-config-op handle. The entry is borrowed, valid as long as the
/// operation, and never passed to `kafka_admin_ConfigEntry_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_config_entry(
    self_: *const kafka_admin_AlterConfigOp_t,
) -> *const kafka_admin_ConfigEntry_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alter-config-op handle, kept alive
    // for this call, as `inner_ref` requires; the returned view points at the `ConfigEntryInner`
    // stored inside the boxed `AlterConfigOpInner`, which does not move and lives until
    // `kafka_admin_AlterConfigOp_destroy`.
    unsafe { inner_ref(self_, "self_") }.config_entry.as_ptr()
}

/// Returns the operation type, as `opType()`.
///
/// # Returns
///
/// The operation type, as `opType()`.
///
/// # Safety
///
/// `self_` must be a valid alter-config-op handle.
///
/// The returned singleton is borrowed and never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_op_type(
    self_: *const kafka_admin_AlterConfigOp_t,
) -> *const kafka_admin_AlterConfigOp_OpType_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alter-config-op handle, kept alive
    // for this call, as `alter_config_op_ref` requires.
    op_type_singleton(unsafe { alter_config_op_ref(self_, "self_") }.op_type())
}

/// Returns the operation's string form, as Java's `toString()`.
///
/// # Returns
///
/// The operation's string form, as Java's `toString()`.
///
/// # Safety
///
/// `self_` must be a valid alter-config-op handle. The string is owned by the caller, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_to_string(self_: *const kafka_admin_AlterConfigOp_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid alter-config-op handle, kept alive
    // for this call, as `alter_config_op_ref` requires.
    into_c_string(&unsafe { alter_config_op_ref(self_, "self_") }.to_string())
}

/// Frees an owned operation handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned operation handle not yet destroyed, that
/// no other call uses at the same time; it is not used afterwards, nor is the
/// config-entry view it handed out.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterConfigOp_destroy(self_: *mut kafka_admin_AlterConfigOp_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // operation handle not yet destroyed, that no other call uses at the same time and that is
        // not used afterwards; every handle is the `Box::into_raw` of a `Box<AlterConfigOpInner>`
        // (`box_alter_config_op`), so `from_raw` reclaims it exactly once, together with the
        // config-entry view it hands out.
        drop(unsafe { Box::from_raw(self_ as *mut AlterConfigOpInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::admin::ConfigEntry;
    use crate::ffi::admin::config_entry::{
        box_config_entry, kafka_admin_ConfigEntry_destroy, kafka_admin_ConfigEntry_name,
    };
    use crate::ffi::util::kafka_string_destroy;

    #[test]
    fn op_type_singletons_ids_and_for_id() {
        for (index, &op_type) in VARIANTS.iter().enumerate() {
            let handle = op_type_singleton(op_type);
            // SAFETY: Test code: `handle` is the singleton `op_type_singleton` returned, a pointer
            // into the static `VARIANTS`, so it is a singleton of this module for
            // `op_type_value_of`, `kafka_admin_AlterConfigOp_OpType__enum`,
            // `kafka_admin_AlterConfigOp_OpType_to_string` and
            // `kafka_admin_AlterConfigOp_OpType_id`; each string `_to_string` returns is owned
            // and freed once, after it is read.
            unsafe {
                assert_eq!(op_type_value_of(handle, "value"), op_type);
                assert_eq!(kafka_admin_AlterConfigOp_OpType__enum(handle) as usize, index);
                let name = kafka_admin_AlterConfigOp_OpType_to_string(handle);
                assert_eq!(CStr::from_ptr(name).to_str().unwrap(), op_type.to_string());
                kafka_string_destroy(name);
                assert_eq!(
                    kafka_admin_AlterConfigOp_OpType_for_id(kafka_admin_AlterConfigOp_OpType_id(handle)),
                    handle
                );
            }
        }
        assert_eq!(kafka_admin_AlterConfigOp_OpType_subtract(), op_type_singleton(OpType::Subtract));
        assert!(kafka_admin_AlterConfigOp_OpType_for_id(7).is_null());
        assert_eq!(OpType::Subtract.to_string(), "SUBTRACT");
    }

    #[test]
    fn op_copies_its_entry_and_borrows_it_out() {
        let entry = ConfigEntry::new("retention.ms".to_string(), Some("1000".to_string()));
        let entry_handle = box_config_entry(entry.clone());
        // SAFETY: Test code: `entry_handle` is the owned handle `box_config_entry` returned, alive
        // until it is destroyed once, after `kafka_admin_AlterConfigOp_new` copied it; `op` is the
        // owned handle that call returned, destroyed once, last, and the config-entry view it hands
        // out is read while `op` is alive; `s` is the owned string
        // `kafka_admin_AlterConfigOp_to_string` returned, read while alive and freed once with
        // `kafka_string_destroy`; destroying null is a no-op.
        unsafe {
            let op = kafka_admin_AlterConfigOp_new(entry_handle, kafka_admin_AlterConfigOp_OpType_append());
            kafka_admin_ConfigEntry_destroy(entry_handle);
            let expected = AlterConfigOp::new(entry, OpType::Append);
            assert_eq!(*alter_config_op_ref(op, "op"), expected);
            assert_eq!(kafka_admin_AlterConfigOp_op_type(op), kafka_admin_AlterConfigOp_OpType_append());
            assert_eq!(
                CStr::from_ptr(kafka_admin_ConfigEntry_name(kafka_admin_AlterConfigOp_config_entry(op)))
                    .to_str()
                    .unwrap(),
                "retention.ms"
            );
            let s = kafka_admin_AlterConfigOp_to_string(op);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), expected.to_string());
            kafka_string_destroy(s);
            kafka_admin_AlterConfigOp_destroy(op);
            kafka_admin_AlterConfigOp_destroy(ptr::null_mut());
        }
    }
}
