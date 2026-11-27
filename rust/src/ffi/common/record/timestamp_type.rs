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

//! `kafka_common_record_TimestampType_t`:
//! `org.apache.kafka.common.record.TimestampType` (CLAUDE.md §4, "Enums"):
//! borrowed per-value singletons plus the C enum
//! `kafka_common_record_TimestampType_e`.

#![expect(non_camel_case_types)]

use std::ffi::{CString, c_char};
use std::sync::LazyLock;

use crate::common::record::TimestampType;
use crate::ffi::common::fail_with;
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;
use crate::ffi::util::{c_str_to_option, into_c_string, owned_c_string};

/// Opaque handle to a [`TimestampType`] singleton.
#[repr(C)]
pub struct kafka_common_record_TimestampType_t {
    _private: [u8; 0],
}

/// The values of [`TimestampType`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_record_TimestampType_e {
    kafka_common_record_TimestampType_NO_TIMESTAMP_TYPE = 0,
    kafka_common_record_TimestampType_CREATE_TIME = 1,
    kafka_common_record_TimestampType_LOG_APPEND_TIME = 2,
}

/// The value an `_err` twin returning [`kafka_common_record_TimestampType_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_record_TimestampType_e {
    fn fail() -> Self {
        Self::kafka_common_record_TimestampType_NO_TIMESTAMP_TYPE
    }
}

/// One static instance per value, indexed by
/// `kafka_common_record_TimestampType_e`.
static VARIANTS: [TimestampType; 3] = [
    TimestampType::NoTimestampType,
    TimestampType::CreateTime,
    TimestampType::LogAppendTime,
];

/// `name()` of each value, NUL-terminated, indexed like [`VARIANTS`].
static NAMES: LazyLock<Vec<CString>> = LazyLock::new(|| VARIANTS.iter().map(|t| owned_c_string(t.name())).collect());

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(timestamp_type: TimestampType) -> kafka_common_record_TimestampType_e {
    match timestamp_type {
        TimestampType::NoTimestampType => {
            kafka_common_record_TimestampType_e::kafka_common_record_TimestampType_NO_TIMESTAMP_TYPE
        },
        TimestampType::CreateTime => kafka_common_record_TimestampType_e::kafka_common_record_TimestampType_CREATE_TIME,
        TimestampType::LogAppendTime => {
            kafka_common_record_TimestampType_e::kafka_common_record_TimestampType_LOG_APPEND_TIME
        },
    }
}

/// The borrowed singleton standing for `timestamp_type`.
pub(crate) fn singleton(timestamp_type: TimestampType) -> *const kafka_common_record_TimestampType_t {
    &VARIANTS[enum_of(timestamp_type) as usize] as *const TimestampType as *const kafka_common_record_TimestampType_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `timestamp_type` must be a singleton returned by this module.
pub(crate) unsafe fn value_of(
    timestamp_type: *const kafka_common_record_TimestampType_t,
    param: &'static str,
) -> TimestampType {
    // SAFETY: Per this function's `# Safety`, `timestamp_type` is a singleton returned by this
    // module, i.e. a pointer to an element of the `static` `VARIANTS` array (`singleton`), so it
    // points at a live, initialised `TimestampType`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, TimestampType>(timestamp_type, param) }
}

/// Returns the `TimestampType.NO_TIMESTAMP_TYPE` singleton.
///
/// # Returns
///
/// The `TimestampType.NO_TIMESTAMP_TYPE` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_record_TimestampType_no_timestamp_type() -> *const kafka_common_record_TimestampType_t {
    singleton(TimestampType::NoTimestampType)
}

/// Returns the `TimestampType.CREATE_TIME` singleton.
///
/// # Returns
///
/// The `TimestampType.CREATE_TIME` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_record_TimestampType_create_time() -> *const kafka_common_record_TimestampType_t {
    singleton(TimestampType::CreateTime)
}

/// Returns the `TimestampType.LOG_APPEND_TIME` singleton.
///
/// # Returns
///
/// The `TimestampType.LOG_APPEND_TIME` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_record_TimestampType_log_append_time() -> *const kafka_common_record_TimestampType_t {
    singleton(TimestampType::LogAppendTime)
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
pub unsafe extern "C" fn kafka_common_record_TimestampType__enum(
    self_: *const kafka_common_record_TimestampType_t,
) -> kafka_common_record_TimestampType_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    enum_of(unsafe { value_of(self_, "self_") })
}

/// Returns the id of the type (Java's `id` field): `-1`, `0` or `1`.
///
/// # Returns
///
/// The id of the type (Java's `id` field): `-1`, `0` or `1`.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_record_TimestampType_id(
    self_: *const kafka_common_record_TimestampType_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    unsafe { value_of(self_, "self_") }.id()
}

/// Returns the name of the type (Java's `name` field).
///
/// # Returns
///
/// The name of the type (Java's `name` field).
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The returned string is static, never
/// freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_record_TimestampType_name(
    self_: *const kafka_common_record_TimestampType_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out, and the name returned is owned by the `static`
    // `NAMES`, which is never dropped, so it is never freed, as the rustdoc states.
    NAMES[enum_of(unsafe { value_of(self_, "self_") }) as usize].as_ptr()
}

/// Returns the type whose name is `name` (`TimestampType.forName(String name)`).
///
/// # Parameters
///
/// - `name` - The name of the type, as `kafka_common_record_TimestampType_to_string` prints it, or `NULL`,
///   which matches no type.
///
/// # Returns
///
/// The type whose name is `name` (`TimestampType.forName(String name)`).
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `name` is not the name of a type,
///   where Java throws `NoSuchElementException`.
/// - `kafka_common_Error_is_local_illegal_state_error` if a Rust panic is caught.
///
/// # Safety
///
/// `name` must be `NULL` or a valid NUL-terminated string and `out_err` a valid
/// slot pointing at `NULL`. The returned singleton is static, never freed, and comparable
/// with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_record_TimestampType_for_name(
    name: *const c_char,
    out_err: *mut *mut kafka_common_Error_t,
) -> *const kafka_common_record_TimestampType_t {
    // SAFETY: Per this function's `# Safety`, `name` is NULL or a valid NUL-terminated string, as
    // `c_str_to_option` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call. Java's `forName(null)` matches no constant and prints `null` in its error, which
    // is what the name `null`, matching none either, gives.
    match TimestampType::for_name(unsafe { c_str_to_option(name) }.as_deref().unwrap_or("null")) {
        Ok(timestamp_type) => singleton(timestamp_type),
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => unsafe { fail_with(out_err, error) },
    }
}

/// Returns the text form of the type (`toString()`): its name.
///
/// # Returns
///
/// The text form of the type (`toString()`): its name.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_record_TimestampType_to_string(
    self_: *const kafka_common_record_TimestampType_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    into_c_string(&unsafe { value_of(self_, "self_") }.to_string())
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::util::kafka_string_destroy;

    #[test]
    fn singletons_round_trip_and_match_their_enumerator() {
        for (index, &timestamp_type) in VARIANTS.iter().enumerate() {
            let handle = singleton(timestamp_type);
            // SAFETY: Test code: `handle` is a singleton from `singleton`, which points into the
            // static `VARIANTS` array and is never freed, and the names read are owned by the
            // static `NAMES`.
            unsafe {
                assert_eq!(value_of(handle, "value"), timestamp_type);
                assert_eq!(kafka_common_record_TimestampType__enum(handle) as usize, index);
                assert_eq!(kafka_common_record_TimestampType_id(handle), timestamp_type.id());
                assert_eq!(
                    CStr::from_ptr(kafka_common_record_TimestampType_name(handle)).to_str().unwrap(),
                    timestamp_type.name()
                );
            }
        }
        assert_eq!(
            kafka_common_record_TimestampType_no_timestamp_type(),
            singleton(TimestampType::NoTimestampType)
        );
        assert_eq!(
            kafka_common_record_TimestampType_create_time(),
            singleton(TimestampType::CreateTime)
        );
        assert_eq!(
            kafka_common_record_TimestampType_log_append_time(),
            singleton(TimestampType::LogAppendTime)
        );
    }

    #[test]
    fn for_name_and_to_string_follow_java() {
        let create_time = CString::new("CreateTime").unwrap();
        let bogus = CString::new("bogus").unwrap();
        // SAFETY: Test code: the `CString`s outlive the calls reading them, `error` is a valid
        // slot pointing at null before each call, the error from the unknown name and the string from `to_string` are
        // each destroyed once, and the singletons are never freed.
        unsafe {
            let mut error = ptr::null_mut();
            let timestamp_type = kafka_common_record_TimestampType_for_name(create_time.as_ptr(), &mut error);
            assert!(error.is_null());
            assert_eq!(timestamp_type, kafka_common_record_TimestampType_create_time());
            let unknown = kafka_common_record_TimestampType_for_name(bogus.as_ptr(), &mut error);
            assert!(unknown.is_null());
            assert!(!error.is_null());
            kafka_common_Error_destroy(error);
            // Java's `forName(null)` prints `null` in its error.
            error = ptr::null_mut();
            assert!(kafka_common_record_TimestampType_for_name(ptr::null(), &mut error).is_null());
            assert_eq!(
                CStr::from_ptr(kafka_common_Error_message(error)).to_str().unwrap(),
                "Invalid timestamp type null"
            );
            kafka_common_Error_destroy(error);

            let s = kafka_common_record_TimestampType_to_string(kafka_common_record_TimestampType_log_append_time());
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), TimestampType::LogAppendTime.to_string());
            kafka_string_destroy(s);
        }
    }
}
