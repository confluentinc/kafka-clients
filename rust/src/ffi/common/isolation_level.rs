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

//! `kafka_common_IsolationLevel_t`: `org.apache.kafka.common.IsolationLevel`
//! (CLAUDE.md §4, "Enums").
//!
//! A unit enum crosses as borrowed per-value singletons: each value's
//! function returns a static instance, never freed and comparable with `==`,
//! `kafka_common_IsolationLevel_e` is the C enum for a `switch`, and
//! `__enum` maps a singleton to it.

#![expect(non_camel_case_types)]

use std::ffi::c_char;

use crate::common::IsolationLevel;
use crate::ffi::common::fail_with;
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;
use crate::ffi::util::into_c_string;

/// Opaque handle to an [`IsolationLevel`] singleton.
#[repr(C)]
pub struct kafka_common_IsolationLevel_t {
    _private: [u8; 0],
}

/// The values of [`IsolationLevel`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_IsolationLevel_e {
    kafka_common_IsolationLevel_READ_UNCOMMITTED = 0,
    kafka_common_IsolationLevel_READ_COMMITTED = 1,
}

/// The value an `_err` twin returning [`kafka_common_IsolationLevel_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_IsolationLevel_e {
    fn fail() -> Self {
        Self::kafka_common_IsolationLevel_READ_UNCOMMITTED
    }
}

/// One static instance per value, indexed by `kafka_common_IsolationLevel_e`.
static VARIANTS: [IsolationLevel; 2] = [IsolationLevel::ReadUncommitted, IsolationLevel::ReadCommitted];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(level: IsolationLevel) -> kafka_common_IsolationLevel_e {
    match level {
        IsolationLevel::ReadUncommitted => kafka_common_IsolationLevel_e::kafka_common_IsolationLevel_READ_UNCOMMITTED,
        IsolationLevel::ReadCommitted => kafka_common_IsolationLevel_e::kafka_common_IsolationLevel_READ_COMMITTED,
    }
}

/// The borrowed singleton standing for `level`.
pub(crate) fn singleton(level: IsolationLevel) -> *const kafka_common_IsolationLevel_t {
    &VARIANTS[enum_of(level) as usize] as *const IsolationLevel as *const kafka_common_IsolationLevel_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `level` must be a singleton returned by this module.
pub(crate) unsafe fn value_of(level: *const kafka_common_IsolationLevel_t, param: &'static str) -> IsolationLevel {
    // SAFETY: Per this function's `# Safety`, `level` is a singleton returned by this module, i.e.
    // a pointer to an element of the `static` `VARIANTS` array (`singleton`), so it points at a
    // live, initialised `IsolationLevel`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, IsolationLevel>(level, param) }
}

/// Returns the `IsolationLevel.READ_UNCOMMITTED` singleton.
///
/// # Returns
///
/// The `IsolationLevel.READ_UNCOMMITTED` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_IsolationLevel_read_uncommitted() -> *const kafka_common_IsolationLevel_t {
    singleton(IsolationLevel::ReadUncommitted)
}

/// Returns the `IsolationLevel.READ_COMMITTED` singleton.
///
/// # Returns
///
/// The `IsolationLevel.READ_COMMITTED` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_IsolationLevel_read_committed() -> *const kafka_common_IsolationLevel_t {
    singleton(IsolationLevel::ReadCommitted)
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
pub unsafe extern "C" fn kafka_common_IsolationLevel__enum(
    self_: *const kafka_common_IsolationLevel_t,
) -> kafka_common_IsolationLevel_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    enum_of(unsafe { value_of(self_, "self_") })
}

/// Returns the wire-protocol id of the level (`id()`).
///
/// # Returns
///
/// The wire-protocol id of the level (`id()`).
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_IsolationLevel_id(self_: *const kafka_common_IsolationLevel_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    unsafe { value_of(self_, "self_") }.id() as i8
}

/// Returns the level whose wire-protocol id is `id` (`IsolationLevel.forId(byte id)`).
///
/// # Parameters
///
/// - `id` - The wire-protocol id.
///
/// # Returns
///
/// The level whose wire-protocol id is `id` (`IsolationLevel.forId(byte id)`).
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `id` is not the id of a level.
/// - `kafka_common_Error_is_local_illegal_state_error` if a Rust panic is caught.
///
/// # Safety
///
/// `out_err` must be a valid slot pointing at `NULL`. The returned singleton is static, never freed, and comparable
/// with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_IsolationLevel_for_id(
    id: i8,
    out_err: *mut *mut kafka_common_Error_t,
) -> *const kafka_common_IsolationLevel_t {
    match IsolationLevel::for_id(id as u8) {
        Ok(level) => singleton(level),
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => unsafe { fail_with(out_err, error) },
    }
}

/// Returns the text form of the level (`toString()`).
///
/// # Returns
///
/// The text form of the level (`toString()`).
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_IsolationLevel_to_string(
    self_: *const kafka_common_IsolationLevel_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out and its text copied into an owned string.
    into_c_string(&unsafe { value_of(self_, "self_") }.to_string())
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::ffi::common::kafka_common_Error_destroy;
    use crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_argument_error;
    use crate::ffi::util::kafka_string_destroy;

    #[test]
    fn singletons_round_trip_and_match_their_enumerator() {
        for (index, &level) in VARIANTS.iter().enumerate() {
            let handle = singleton(level);
            // SAFETY: Test code: every handle passed is a singleton from `singleton`, which points
            // into the static `VARIANTS` array and is never freed.
            unsafe {
                assert_eq!(value_of(handle, "value"), level);
                assert_eq!(kafka_common_IsolationLevel__enum(handle) as usize, index);
            }
        }
        assert_eq!(
            kafka_common_IsolationLevel_read_uncommitted(),
            singleton(IsolationLevel::ReadUncommitted)
        );
        assert_eq!(
            kafka_common_IsolationLevel_read_committed(),
            singleton(IsolationLevel::ReadCommitted)
        );
    }

    #[test]
    fn id_for_id_and_to_string_follow_java() {
        // SAFETY: Test code: the singletons are never freed, `error` is a valid slot pointing at
        // null before each call, the error from the unknown id is destroyed once, and the string from `to_string` is destroyed
        // once, after it is read.
        unsafe {
            assert_eq!(kafka_common_IsolationLevel_id(kafka_common_IsolationLevel_read_committed()), 1);
            let mut error = ptr::null_mut();
            let level = kafka_common_IsolationLevel_for_id(0, &mut error);
            assert!(error.is_null());
            assert_eq!(level, kafka_common_IsolationLevel_read_uncommitted());
            let unknown = kafka_common_IsolationLevel_for_id(7, &mut error);
            assert!(unknown.is_null());
            assert!(!error.is_null());
            assert_eq!(kafka_common_Error_is_local_illegal_argument_error(error), 1);
            kafka_common_Error_destroy(error);
            let s = kafka_common_IsolationLevel_to_string(kafka_common_IsolationLevel_read_committed());
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), IsolationLevel::ReadCommitted.to_string());
            kafka_string_destroy(s);
        }
    }
}
