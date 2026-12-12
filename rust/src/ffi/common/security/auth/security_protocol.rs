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

//! `kafka_common_security_auth_SecurityProtocol_t`:
//! `org.apache.kafka.common.security.auth.SecurityProtocol` as borrowed
//! singletons (CLAUDE.md §4 rule 2).

#![expect(non_camel_case_types)]

use std::ffi::{CStr, c_char};
use std::ptr;

use crate::common::security::auth::SecurityProtocol;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::{require_ref, require_str};
use crate::ffi::util::{box_string_list, into_c_string, kafka_List_t};

/// Opaque handle to a [`SecurityProtocol`] value; only the four singletons
/// exist, never freed, comparable with `==`.
#[repr(C)]
pub struct kafka_common_security_auth_SecurityProtocol_t {
    _private: [u8; 0],
}

/// The value behind a `kafka_common_security_auth_SecurityProtocol_t`, for a
/// `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_security_auth_SecurityProtocol_e {
    kafka_common_security_auth_SecurityProtocol_PLAINTEXT = 0,
    kafka_common_security_auth_SecurityProtocol_SSL = 1,
    kafka_common_security_auth_SecurityProtocol_SASL_PLAINTEXT = 2,
    kafka_common_security_auth_SecurityProtocol_SASL_SSL = 3,
}

/// The value an `_err` twin returning [`kafka_common_security_auth_SecurityProtocol_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_security_auth_SecurityProtocol_e {
    fn fail() -> Self {
        Self::kafka_common_security_auth_SecurityProtocol_PLAINTEXT
    }
}

static VARIANTS: [SecurityProtocol; 4] = [
    SecurityProtocol::Plaintext,
    SecurityProtocol::Ssl,
    SecurityProtocol::SaslPlaintext,
    SecurityProtocol::SaslSsl,
];

/// `name()` of each variant, in `VARIANTS` order; Java's enum constant names.
static NAMES: [&CStr; 4] = [c"PLAINTEXT", c"SSL", c"SASL_PLAINTEXT", c"SASL_SSL"];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(value: SecurityProtocol) -> kafka_common_security_auth_SecurityProtocol_e {
    match value {
        SecurityProtocol::Plaintext => {
            kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_PLAINTEXT
        },
        SecurityProtocol::Ssl => {
            kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SSL
        },
        SecurityProtocol::SaslPlaintext => {
            kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SASL_PLAINTEXT
        },
        SecurityProtocol::SaslSsl => {
            kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SASL_SSL
        },
    }
}

/// The borrowed singleton for `value`.
pub(crate) fn singleton(value: SecurityProtocol) -> *const kafka_common_security_auth_SecurityProtocol_t {
    &VARIANTS[enum_of(value) as usize] as *const SecurityProtocol
        as *const kafka_common_security_auth_SecurityProtocol_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `value` must be one of the singletons.
pub(crate) unsafe fn value_of(
    value: *const kafka_common_security_auth_SecurityProtocol_t,
    param: &'static str,
) -> SecurityProtocol {
    // SAFETY: Per this function's `# Safety`, `value` is one of the singletons, i.e. a pointer to
    // an element of the `static` `VARIANTS` array (`singleton`), so it points at a live,
    // initialised `SecurityProtocol`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, SecurityProtocol>(value, param) }
}

/// The singleton for an optional value, null for `None`.
fn optional_singleton(value: Option<SecurityProtocol>) -> *const kafka_common_security_auth_SecurityProtocol_t {
    value.map_or(ptr::null(), singleton)
}

/// Un-authenticated, non-encrypted channel.
///
/// # Returns
///
/// `SecurityProtocol.PLAINTEXT`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_plaintext()
-> *const kafka_common_security_auth_SecurityProtocol_t {
    singleton(SecurityProtocol::Plaintext)
}

/// SSL channel.
///
/// # Returns
///
/// `SecurityProtocol.SSL`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_ssl()
-> *const kafka_common_security_auth_SecurityProtocol_t {
    singleton(SecurityProtocol::Ssl)
}

/// SASL authenticated, non-encrypted channel.
///
/// # Returns
///
/// `SecurityProtocol.SASL_PLAINTEXT`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_sasl_plaintext()
-> *const kafka_common_security_auth_SecurityProtocol_t {
    singleton(SecurityProtocol::SaslPlaintext)
}

/// SASL authenticated, SSL channel.
///
/// # Returns
///
/// `SecurityProtocol.SASL_SSL`, a static singleton never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_sasl_ssl()
-> *const kafka_common_security_auth_SecurityProtocol_t {
    singleton(SecurityProtocol::SaslSsl)
}

/// Returns the C enumerator of the value behind `self_`.
///
/// # Returns
///
/// The C enumerator of the value behind `self_`.
///
/// # Safety
///
/// `self_` must be one of the singletons.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_auth_SecurityProtocol__enum(
    self_: *const kafka_common_security_auth_SecurityProtocol_t,
) -> kafka_common_security_auth_SecurityProtocol_e {
    // SAFETY: Per this function's `# Safety`, `self_` is one of the singletons, as `value_of`
    // requires; the value is copied out.
    enum_of(unsafe { value_of(self_, "self_") })
}

/// The permanent and immutable id of a security protocol -- this can't change, and must match
/// kafka.cluster.SecurityProtocol
///
/// # Returns
///
/// The protocol's id.
///
/// # Safety
///
/// `self_` must be one of the singletons.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_auth_SecurityProtocol_id(
    self_: *const kafka_common_security_auth_SecurityProtocol_t,
) -> i16 {
    // SAFETY: Per this function's `# Safety`, `self_` is one of the singletons, as `value_of`
    // requires; the value is copied out.
    unsafe { value_of(self_, "self_") }.id()
}

/// Name of the security protocol. This may be used by client configuration.
///
/// # Returns
///
/// The protocol's name.
///
/// # Safety
///
/// `self_` must be one of the singletons. The returned string is static, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_auth_SecurityProtocol_name(
    self_: *const kafka_common_security_auth_SecurityProtocol_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is one of the singletons, as `value_of`
    // requires; the value is copied out, and the name returned is an element of the `static`
    // `NAMES` array, so it is never freed, as the rustdoc states.
    NAMES[enum_of(unsafe { value_of(self_, "self_") }) as usize].as_ptr()
}

/// Returns the protocol with the given id.
///
/// # Parameters
///
/// - `id` - the protocol's id
///
/// # Returns
///
/// A static singleton never freed, or `NULL` for an unknown id.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_for_id(
    id: i16,
) -> *const kafka_common_security_auth_SecurityProtocol_t {
    optional_singleton(SecurityProtocol::for_id(id))
}

/// Case insensitive lookup by protocol name
///
/// # Parameters
///
/// - `name` - the protocol name
///
/// # Returns
///
/// The protocol, or `NULL` for an unknown name.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string. The returned singleton is static, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_auth_SecurityProtocol_for_name(
    name: *const c_char,
) -> *const kafka_common_security_auth_SecurityProtocol_t {
    // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    optional_singleton(SecurityProtocol::for_name(&unsafe { require_str(name, "name") }))
}

/// Returns the names of all security protocols, in id order.
///
/// # Returns
///
/// The names of all security protocols, in id order.
///
/// # Safety
///
/// The returned list is owned, freed with `kafka_List_destroy`, which also frees the strings.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_security_auth_SecurityProtocol_names() -> *mut kafka_List_t {
    box_string_list(SecurityProtocol::names())
}

/// Returns the same text as `kafka_common_security_auth_SecurityProtocol_name`.
///
/// # Returns
///
/// The same text as `kafka_common_security_auth_SecurityProtocol_name`.
///
/// # Safety
///
/// `self_` must be one of the singletons. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_security_auth_SecurityProtocol_to_string(
    self_: *const kafka_common_security_auth_SecurityProtocol_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is one of the singletons, as `value_of`
    // requires; the value is copied out.
    into_c_string(&unsafe { value_of(self_, "self_") }.to_string())
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    use super::*;
    use crate::ffi::util::{kafka_List_destroy, kafka_List_get, kafka_List_size, kafka_string_destroy};

    #[test]
    fn singletons_round_trip_through_id_name_and_enum() {
        let all = [
            (
                kafka_common_security_auth_SecurityProtocol_plaintext(),
                kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_PLAINTEXT,
                0,
                "PLAINTEXT",
            ),
            (
                kafka_common_security_auth_SecurityProtocol_ssl(),
                kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SSL,
                1,
                "SSL",
            ),
            (
                kafka_common_security_auth_SecurityProtocol_sasl_plaintext(),
                kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SASL_PLAINTEXT,
                2,
                "SASL_PLAINTEXT",
            ),
            (
                kafka_common_security_auth_SecurityProtocol_sasl_ssl(),
                kafka_common_security_auth_SecurityProtocol_e::kafka_common_security_auth_SecurityProtocol_SASL_SSL,
                3,
                "SASL_SSL",
            ),
        ];
        for (value, enumerator, id, name) in all {
            // SAFETY: Test code: every handle passed is a singleton from this module's getters,
            // which point into the static `VARIANTS` array and are never freed; the names read are
            // static; `lower` outlives the call reading it, and each string from `to_string` is
            // destroyed once, after it is read.
            unsafe {
                assert_eq!(kafka_common_security_auth_SecurityProtocol__enum(value), enumerator);
                assert_eq!(kafka_common_security_auth_SecurityProtocol_id(value), id);
                assert_eq!(
                    CStr::from_ptr(kafka_common_security_auth_SecurityProtocol_name(value)).to_str(),
                    Ok(name)
                );
                assert_eq!(kafka_common_security_auth_SecurityProtocol_for_id(id), value);
                let lower = CString::new(name.to_lowercase()).unwrap();
                assert_eq!(kafka_common_security_auth_SecurityProtocol_for_name(lower.as_ptr()), value);
                let s = kafka_common_security_auth_SecurityProtocol_to_string(value);
                assert_eq!(CStr::from_ptr(s).to_str(), Ok(name));
                kafka_string_destroy(s);
            }
        }
    }

    #[test]
    fn unknown_id_and_name_are_null_and_names_lists_all_four() {
        let bogus = CString::new("KERBEROS").unwrap();
        // SAFETY: Test code: `bogus` is a `CString` that outlives the call reading it, and the
        // names read from the owned list from `kafka_common_security_auth_SecurityProtocol_names`
        // are compared before the list, which owns them, is destroyed once.
        unsafe {
            assert!(kafka_common_security_auth_SecurityProtocol_for_id(4).is_null());
            assert!(kafka_common_security_auth_SecurityProtocol_for_id(-1).is_null());
            assert!(kafka_common_security_auth_SecurityProtocol_for_name(bogus.as_ptr()).is_null());
            let names = kafka_common_security_auth_SecurityProtocol_names();
            assert_eq!(kafka_List_size(names), 4);
            let listed: Vec<&str> = (0..4)
                .map(|i| CStr::from_ptr(kafka_List_get(names, i) as *const c_char).to_str().unwrap())
                .collect();
            assert_eq!(listed, SecurityProtocol::names());
            kafka_List_destroy(names);
        }
    }
}
