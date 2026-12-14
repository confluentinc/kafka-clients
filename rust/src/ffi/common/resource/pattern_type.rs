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

//! `kafka_common_resource_PatternType_t`: `org.apache.kafka.common.resource.PatternType`
//! (CLAUDE.md §4, "Enums"): borrowed per-value singletons plus the C enum
//! `kafka_common_resource_PatternType_e`.

#![expect(non_camel_case_types)]

use std::ffi::{c_char, c_void};

use crate::common::resource::PatternType;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;
use crate::ffi::util::{box_list, c_str_to_string, into_c_string, kafka_List_t};

/// Opaque handle to a [`PatternType`] singleton.
#[repr(C)]
pub struct kafka_common_resource_PatternType_t {
    _private: [u8; 0],
}

/// The values of [`PatternType`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_resource_PatternType_e {
    /// `PatternType::Unknown`: Java's `UNKNOWN`.
    kafka_common_resource_PatternType_UNKNOWN = 0,
    /// `PatternType::Any`: Java's `ANY`.
    kafka_common_resource_PatternType_ANY = 1,
    /// `PatternType::Match`: Java's `MATCH`.
    kafka_common_resource_PatternType_MATCH = 2,
    /// `PatternType::Literal`: Java's `LITERAL`.
    kafka_common_resource_PatternType_LITERAL = 3,
    /// `PatternType::Prefixed`: Java's `PREFIXED`.
    kafka_common_resource_PatternType_PREFIXED = 4,
}

/// The value an `_err` twin returning [`kafka_common_resource_PatternType_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_resource_PatternType_e {
    fn fail() -> Self {
        Self::kafka_common_resource_PatternType_UNKNOWN
    }
}

/// One static instance per value, indexed by `kafka_common_resource_PatternType_e`.
static VARIANTS: [PatternType; 5] = [
    PatternType::Unknown,
    PatternType::Any,
    PatternType::Match,
    PatternType::Literal,
    PatternType::Prefixed,
];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(value: PatternType) -> kafka_common_resource_PatternType_e {
    match value {
        PatternType::Unknown => kafka_common_resource_PatternType_e::kafka_common_resource_PatternType_UNKNOWN,
        PatternType::Any => kafka_common_resource_PatternType_e::kafka_common_resource_PatternType_ANY,
        PatternType::Match => kafka_common_resource_PatternType_e::kafka_common_resource_PatternType_MATCH,
        PatternType::Literal => kafka_common_resource_PatternType_e::kafka_common_resource_PatternType_LITERAL,
        PatternType::Prefixed => kafka_common_resource_PatternType_e::kafka_common_resource_PatternType_PREFIXED,
    }
}

/// The borrowed singleton standing for `value`.
pub(crate) fn singleton(value: PatternType) -> *const kafka_common_resource_PatternType_t {
    &VARIANTS[enum_of(value) as usize] as *const PatternType as *const kafka_common_resource_PatternType_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `value` must be a singleton returned by this module.
pub(crate) unsafe fn value_of(value: *const kafka_common_resource_PatternType_t, param: &'static str) -> PatternType {
    // SAFETY: Per this function's `# Safety`, `value` is a singleton returned by this module, i.e.
    // a pointer to an element of the `static` `VARIANTS` array (`singleton`), so it points at a
    // live, initialised `PatternType`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, PatternType>(value, param) }
}

/// `PatternType.UNKNOWN`.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_unknown() -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::Unknown)
}

/// `PatternType.ANY`.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_any() -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::Any)
}

/// `PatternType.MATCH`.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_match() -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::Match)
}

/// `PatternType.LITERAL`.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_literal() -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::Literal)
}

/// `PatternType.PREFIXED`.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_prefixed() -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::Prefixed)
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
pub unsafe extern "C" fn kafka_common_resource_PatternType__enum(
    self_: *const kafka_common_resource_PatternType_t,
) -> kafka_common_resource_PatternType_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    enum_of(unsafe { value_of(self_, "self_") })
}

/// Returns the code.
///
/// # Returns
///
/// This resource's code.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_resource_PatternType_code(
    self_: *const kafka_common_resource_PatternType_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    unsafe { value_of(self_, "self_") }.code()
}

/// Whether it is UNKNOWN.
///
/// # Returns
///
/// 1 if UNKNOWN, else 0.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_resource_PatternType_is_unknown(
    self_: *const kafka_common_resource_PatternType_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    i8::from(unsafe { value_of(self_, "self_") }.is_unknown())
}

/// `isSpecific()`.
///
/// # Returns
///
/// 1 if this resource pattern type is a concrete type, rather than UNKNOWN or one of the filter
/// types, else 0.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_resource_PatternType_is_specific(
    self_: *const kafka_common_resource_PatternType_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    i8::from(unsafe { value_of(self_, "self_") }.is_specific())
}

/// Return the PatternType with the provided code or `UNKNOWN` if one cannot be found.
///
/// # Parameters
///
/// - `code` - The wire-protocol code.
///
/// # Returns
///
/// The singleton, a static never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_from_code(code: i8) -> *const kafka_common_resource_PatternType_t {
    singleton(PatternType::from_code(code))
}

/// `PatternType.values()`.
///
/// # Returns
///
/// The singletons in declaration order.
///
/// # Safety
///
/// The returned list is owned, freed with `kafka_List_destroy`; its elements are statics, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_resource_PatternType_values() -> *mut kafka_List_t {
    let elements = PatternType::values().iter().map(|&t| singleton(t) as *mut c_void).collect();
    box_list(elements, None)
}

/// Return the PatternType with the provided name or `UNKNOWN` if one cannot be found.
///
/// # Parameters
///
/// - `name` - The constant's name.
///
/// # Returns
///
/// The singleton, a static never freed.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_resource_PatternType_from_string(
    name: *const c_char,
) -> *const kafka_common_resource_PatternType_t {
    // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
    // `c_str_to_string` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    singleton(PatternType::from_string(&unsafe { c_str_to_string(name) }))
}

/// Returns the constant's name.
///
/// # Returns
///
/// The constant's name.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_resource_PatternType_to_string(
    self_: *const kafka_common_resource_PatternType_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `value_of` requires; the value is copied out.
    into_c_string(&unsafe { value_of(self_, "self_") }.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CStr;

    use crate::ffi::util::{kafka_List_destroy, kafka_List_get, kafka_List_size, kafka_string_destroy};

    #[test]
    fn singletons_round_trip_and_match_their_enumerator() {
        for (index, &value) in VARIANTS.iter().enumerate() {
            let handle = singleton(value);
            // SAFETY: Test code: every handle passed is a singleton from `singleton`, which points
            // into the static `VARIANTS` array and is never freed.
            unsafe {
                assert_eq!(value_of(handle, "value"), value);
                assert_eq!(kafka_common_resource_PatternType__enum(handle) as usize, index);
            }
        }
        assert_eq!(kafka_common_resource_PatternType_unknown(), singleton(PatternType::Unknown));
        assert_eq!(kafka_common_resource_PatternType_prefixed(), singleton(PatternType::Prefixed));
    }

    #[test]
    fn values_lists_the_singletons_in_declaration_order() {
        // SAFETY: Test code: the owned list from `values` is destroyed once, after its elements,
        // borrowed singletons, are read.
        unsafe {
            let values = kafka_common_resource_PatternType_values();
            assert_eq!(kafka_List_size(values), 5);
            for (index, &value) in PatternType::values().iter().enumerate() {
                assert_eq!(
                    kafka_List_get(values, index as i32) as *const kafka_common_resource_PatternType_t,
                    singleton(value)
                );
            }
            kafka_List_destroy(values);
        }
    }

    #[test]
    fn methods_follow_the_rust_enum() {
        // SAFETY: Test code: every handle passed is a singleton from `singleton` or this module's
        // getters, which point into the static `VARIANTS` array and are never freed; each string
        // from `to_string` is destroyed once, after `from_string` reads it; `bogus` is a `CString`
        // that outlives the call reading it.
        unsafe {
            for &value in &VARIANTS {
                let handle = singleton(value);
                assert_eq!(kafka_common_resource_PatternType_code(handle), value.code());
                assert_eq!(kafka_common_resource_PatternType_from_code(value.code()), handle);
            }
            assert_eq!(
                kafka_common_resource_PatternType_from_code(-1),
                kafka_common_resource_PatternType_unknown()
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_unknown(kafka_common_resource_PatternType_unknown()),
                1
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_unknown(kafka_common_resource_PatternType_any()),
                0
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_specific(kafka_common_resource_PatternType_literal()),
                1
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_specific(kafka_common_resource_PatternType_prefixed()),
                1
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_specific(kafka_common_resource_PatternType_any()),
                0
            );
            assert_eq!(
                kafka_common_resource_PatternType_is_specific(kafka_common_resource_PatternType_match()),
                0
            );
            for &value in &VARIANTS {
                let s = kafka_common_resource_PatternType_to_string(singleton(value));
                assert_eq!(CStr::from_ptr(s).to_str().unwrap(), value.to_string());
                assert_eq!(
                    kafka_common_resource_PatternType_from_string(s),
                    singleton(value),
                    "toString round-trips through fromString"
                );
                kafka_string_destroy(s);
            }
            let bogus = std::ffi::CString::new("bogus").unwrap();
            assert_eq!(
                kafka_common_resource_PatternType_from_string(bogus.as_ptr()),
                kafka_common_resource_PatternType_unknown()
            );
        }
    }
}
