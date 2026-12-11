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

//! `kafka_admin_FeatureUpdate_t`:
//! `org.apache.kafka.clients.admin.FeatureUpdate` with its nested enum
//! `kafka_admin_FeatureUpdate_UpgradeType_t` (CLAUDE.md §4, "Nested types"
//! and "Enums").

#![expect(non_camel_case_types)]

use crate::ffi::precondition::require_ref;
use std::ffi::c_char;

use crate::admin::{FeatureUpdate, UpgradeType};
use crate::ffi::common::deliver_value;
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::ffi_guard;
use crate::ffi::util::into_c_string;

// ---------------------------------------------------------------------------
// FeatureUpdate.UpgradeType
// ---------------------------------------------------------------------------

/// Opaque handle to an [`UpgradeType`] singleton.
#[repr(C)]
pub struct kafka_admin_FeatureUpdate_UpgradeType_t {
    _private: [u8; 0],
}

/// The values of [`UpgradeType`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_admin_FeatureUpdate_UpgradeType_e {
    kafka_admin_FeatureUpdate_UpgradeType_UNKNOWN = 0,
    kafka_admin_FeatureUpdate_UpgradeType_UPGRADE = 1,
    kafka_admin_FeatureUpdate_UpgradeType_SAFE_DOWNGRADE = 2,
    kafka_admin_FeatureUpdate_UpgradeType_UNSAFE_DOWNGRADE = 3,
}

/// The value an `_err` twin returning [`kafka_admin_FeatureUpdate_UpgradeType_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_admin_FeatureUpdate_UpgradeType_e {
    fn fail() -> Self {
        Self::kafka_admin_FeatureUpdate_UpgradeType_UNKNOWN
    }
}

/// One static instance per value, indexed by
/// [`kafka_admin_FeatureUpdate_UpgradeType_e`].
static VARIANTS: [UpgradeType; 4] = [
    UpgradeType::Unknown,
    UpgradeType::Upgrade,
    UpgradeType::SafeDowngrade,
    UpgradeType::UnsafeDowngrade,
];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(upgrade_type: UpgradeType) -> kafka_admin_FeatureUpdate_UpgradeType_e {
    match upgrade_type {
        UpgradeType::Unknown => kafka_admin_FeatureUpdate_UpgradeType_e::kafka_admin_FeatureUpdate_UpgradeType_UNKNOWN,
        UpgradeType::Upgrade => kafka_admin_FeatureUpdate_UpgradeType_e::kafka_admin_FeatureUpdate_UpgradeType_UPGRADE,
        UpgradeType::SafeDowngrade => {
            kafka_admin_FeatureUpdate_UpgradeType_e::kafka_admin_FeatureUpdate_UpgradeType_SAFE_DOWNGRADE
        },
        UpgradeType::UnsafeDowngrade => {
            kafka_admin_FeatureUpdate_UpgradeType_e::kafka_admin_FeatureUpdate_UpgradeType_UNSAFE_DOWNGRADE
        },
    }
}

/// The borrowed singleton standing for `upgrade_type`.
pub(crate) fn upgrade_type_singleton(upgrade_type: UpgradeType) -> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    &VARIANTS[enum_of(upgrade_type) as usize] as *const UpgradeType as *const kafka_admin_FeatureUpdate_UpgradeType_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `upgrade_type` must be a singleton returned by this module.
pub(crate) unsafe fn upgrade_type_value_of(
    upgrade_type: *const kafka_admin_FeatureUpdate_UpgradeType_t,
    param: &'static str,
) -> UpgradeType {
    // SAFETY: Per this function's `# Safety`, `upgrade_type` is a singleton returned by this
    // module. `upgrade_type_singleton` is the only producer and points it at an element of the
    // static `VARIANTS`, an `UpgradeType` that is never freed or mutated, so the read copies a live
    // value.
    *unsafe { require_ref::<_, UpgradeType>(upgrade_type, param) }
}

/// Returns `UpgradeType.UNKNOWN`, a static singleton never freed.
///
/// # Returns
///
/// `UpgradeType.UNKNOWN`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_unknown() -> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    upgrade_type_singleton(UpgradeType::Unknown)
}

/// Returns `UpgradeType.UPGRADE`, a static singleton never freed.
///
/// # Returns
///
/// `UpgradeType.UPGRADE`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_upgrade() -> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    upgrade_type_singleton(UpgradeType::Upgrade)
}

/// Returns `UpgradeType.SAFE_DOWNGRADE`, a static singleton never freed.
///
/// # Returns
///
/// `UpgradeType.SAFE_DOWNGRADE`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_safe_downgrade()
-> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    upgrade_type_singleton(UpgradeType::SafeDowngrade)
}

/// Returns `UpgradeType.UNSAFE_DOWNGRADE`, a static singleton never freed.
///
/// # Returns
///
/// `UpgradeType.UNSAFE_DOWNGRADE`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_unsafe_downgrade()
-> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    upgrade_type_singleton(UpgradeType::UnsafeDowngrade)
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
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_UpgradeType__enum(
    self_: *const kafka_admin_FeatureUpdate_UpgradeType_t,
) -> kafka_admin_FeatureUpdate_UpgradeType_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `upgrade_type_value_of` requires.
    enum_of(unsafe { upgrade_type_value_of(self_, "self_") })
}

/// Returns the constant's name, as Java's inherited `Enum.toString()`.
///
/// # Returns
///
/// The constant's name, as Java's inherited `Enum.toString()`.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_to_string(
    self_: *const kafka_admin_FeatureUpdate_UpgradeType_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `upgrade_type_value_of` requires; the value is copied out and its name copied into an owned string.
    into_c_string(&unsafe { upgrade_type_value_of(self_, "self_") }.to_string())
}

/// Returns the wire-protocol byte of the upgrade type.
///
/// # Returns
///
/// The wire-protocol byte of the upgrade type.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_code(
    self_: *const kafka_admin_FeatureUpdate_UpgradeType_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `upgrade_type_value_of` requires.
    unsafe { upgrade_type_value_of(self_, "self_") }.code()
}

/// Returns the singleton with the given wire code, `UNKNOWN` for a code Java does not know.
///
/// # Parameters
///
/// - `code` - the wire-protocol code of the upgrade type.
///
/// # Returns
///
/// The singleton with the given wire code, `UNKNOWN` for a code Java does not know.
///
/// # Safety
///
/// The returned singleton is borrowed and never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_FeatureUpdate_UpgradeType_from_code(
    code: i32,
) -> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    upgrade_type_singleton(UpgradeType::from_code(code))
}

// ---------------------------------------------------------------------------
// FeatureUpdate
// ---------------------------------------------------------------------------

/// Opaque handle to a [`FeatureUpdate`].
#[repr(C)]
pub struct kafka_admin_FeatureUpdate_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_FeatureUpdate_t`] points at.
pub(crate) struct FeatureUpdateInner {
    update: FeatureUpdate,
}

/// The update behind a handle.
///
/// # Safety
///
/// `update` must be a valid feature-update handle, kept alive for `'a`.
pub(crate) unsafe fn feature_update_ref<'a>(
    update: *const kafka_admin_FeatureUpdate_t,
    param: &'static str,
) -> &'a FeatureUpdate {
    // SAFETY: Per this function's `# Safety`, `update` is a valid feature-update handle kept alive
    // for `'a`. Every `kafka_admin_FeatureUpdate_t` comes from `box_feature_update`, which boxes a
    // `FeatureUpdateInner`, so the cast yields a valid shared reference. The type has no setters,
    // so nothing mutates it while borrowed.
    &unsafe { require_ref::<_, FeatureUpdateInner>(update, param) }.update
}

/// Hands `update` to C as an owned handle, freed with
/// [`kafka_admin_FeatureUpdate_destroy`].
pub(crate) fn box_feature_update(update: FeatureUpdate) -> *mut kafka_admin_FeatureUpdate_t {
    Box::into_raw(Box::new(FeatureUpdateInner { update })) as *mut kafka_admin_FeatureUpdate_t
}

/// Creates the update of a finalized feature.
///
/// # Parameters
///
/// - `max_version_level` - The new maximum version level for the finalized feature. a value of zero
///   is special and indicates that the update is intended to delete the finalized feature, and
///   should be accompanied by setting the upgradeType to safe or unsafe.
/// - `upgrade_type` - Indicate what kind of upgrade should be performed in this operation. -
///   UPGRADE: upgrading the feature level - SAFE_DOWNGRADE: only downgrades which do not result in
///   metadata loss are permitted - UNSAFE_DOWNGRADE: any downgrade, including those which may
///   result in metadata loss, are permitted
///
/// # Returns
///
/// The new handle, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `max_version_level` is negative, or
///   is 0 (a deletion) with `UPGRADE`.
///
/// # Safety
///
/// `upgrade_type` must be an upgrade-type singleton and `out_err` a valid slot
/// pointing at `NULL`. The returned handle is owned, freed with
/// [`kafka_admin_FeatureUpdate_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_new(
    max_version_level: i16,
    upgrade_type: *const kafka_admin_FeatureUpdate_UpgradeType_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_admin_FeatureUpdate_t {
    // SAFETY: Per this function's `# Safety`, `upgrade_type` is an upgrade-type singleton; only
    // this module hands those out, as `upgrade_type_value_of` requires.
    let result = FeatureUpdate::new(max_version_level, unsafe {
        upgrade_type_value_of(upgrade_type, "upgrade_type")
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, box_feature_update) }
}

/// Returns the new maximum version level for the finalized feature.
///
/// # Returns
///
/// The new maximum version level for the finalized feature.
///
/// # Safety
///
/// `self_` must be a valid feature-update handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_max_version_level(self_: *const kafka_admin_FeatureUpdate_t) -> i16 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid feature-update handle, kept alive
    // for this call, as `feature_update_ref` requires.
    unsafe { feature_update_ref(self_, "self_") }.max_version_level()
}

/// Returns the kind of upgrade to perform.
///
/// # Returns
///
/// The kind of upgrade to perform.
///
/// # Safety
///
/// `self_` must be a valid feature-update handle. The returned singleton is borrowed and never
/// freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_upgrade_type(
    self_: *const kafka_admin_FeatureUpdate_t,
) -> *const kafka_admin_FeatureUpdate_UpgradeType_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid feature-update handle, kept alive
    // for this call, as `feature_update_ref` requires.
    upgrade_type_singleton(unsafe { feature_update_ref(self_, "self_") }.upgrade_type())
}

/// Returns the text form of the update.
///
/// # Returns
///
/// The text form of the update.
///
/// # Safety
///
/// `self_` must be a valid feature-update handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_to_string(self_: *const kafka_admin_FeatureUpdate_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid feature-update handle, kept alive
    // for this call, as `feature_update_ref` requires.
    into_c_string(&unsafe { feature_update_ref(self_, "self_") }.to_string())
}

/// Frees an owned update handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned update handle not yet destroyed, that
/// no other call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_FeatureUpdate_destroy(self_: *mut kafka_admin_FeatureUpdate_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null here, and per this function's `# Safety` it is an owned
        // update handle not yet destroyed, that no other call uses at the same time and that is not
        // used afterwards. Every feature-update handle comes from `box_feature_update`, which boxes
        // a `FeatureUpdateInner`, so `Box::from_raw` reclaims that box.
        drop(unsafe { Box::from_raw(self_ as *mut FeatureUpdateInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::ffi::common::{error_ref, kafka_common_Error_destroy};
    use crate::ffi::util::kafka_string_destroy;

    #[test]
    fn upgrade_type_singletons_codes_and_from_code() {
        for (index, &upgrade_type) in VARIANTS.iter().enumerate() {
            let handle = upgrade_type_singleton(upgrade_type);
            // SAFETY: Test code: every handle is a singleton from `upgrade_type_singleton`, as the
            // reads require.
            unsafe {
                assert_eq!(upgrade_type_value_of(handle, "value"), upgrade_type);
                assert_eq!(kafka_admin_FeatureUpdate_UpgradeType__enum(handle) as usize, index);
                assert_eq!(
                    kafka_admin_FeatureUpdate_UpgradeType_from_code(i32::from(
                        kafka_admin_FeatureUpdate_UpgradeType_code(handle)
                    )),
                    handle
                );
            }
        }
        assert_eq!(
            kafka_admin_FeatureUpdate_UpgradeType_safe_downgrade(),
            upgrade_type_singleton(UpgradeType::SafeDowngrade)
        );
        assert_eq!(
            kafka_admin_FeatureUpdate_UpgradeType_from_code(42),
            kafka_admin_FeatureUpdate_UpgradeType_unknown()
        );
    }

    #[test]
    fn new_validates_like_java() {
        let mut error = ptr::null_mut();
        // SAFETY: Test code: `error` is a valid slot pointing at null before each call; the
        // failing call returns null and stores the owned error, destroyed once and the slot reset;
        // `update` and `s` are live handles, each destroyed once after its last use, and destroying
        // null is a no-op.
        unsafe {
            let failed = kafka_admin_FeatureUpdate_new(0, kafka_admin_FeatureUpdate_UpgradeType_upgrade(), &mut error);
            assert!(failed.is_null());
            assert!(!error.is_null());
            assert!(error_ref(error, "error").error.is_local_illegal_argument_error());
            kafka_common_Error_destroy(error);
            error = ptr::null_mut();

            let update = kafka_admin_FeatureUpdate_new(2, kafka_admin_FeatureUpdate_UpgradeType_upgrade(), &mut error);
            assert!(error.is_null());
            let expected = FeatureUpdate::new(2, UpgradeType::Upgrade).unwrap();
            assert_eq!(*feature_update_ref(update, "update"), expected);
            assert_eq!(kafka_admin_FeatureUpdate_max_version_level(update), 2);
            assert_eq!(
                kafka_admin_FeatureUpdate_upgrade_type(update),
                kafka_admin_FeatureUpdate_UpgradeType_upgrade()
            );
            let s = kafka_admin_FeatureUpdate_to_string(update);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), expected.to_string());
            kafka_string_destroy(s);
            kafka_admin_FeatureUpdate_destroy(update);
            kafka_admin_FeatureUpdate_destroy(ptr::null_mut());
        }
    }
}
