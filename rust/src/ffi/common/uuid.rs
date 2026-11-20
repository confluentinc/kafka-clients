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

//! `kafka_common_Uuid_t`: `org.apache.kafka.common.Uuid` (CLAUDE.md §4).
//!
//! Java's `Uuid` holds two `long`s; the Rust type stores them as `u64` for
//! its bit arithmetic, so the C surface casts at the boundary and the halves
//! cross as `int64_t`, like every Java `long` (§4, "Primitive types").

use std::ffi::{c_char, c_void};

use crate::common::Uuid;
use crate::ffi::common::fail_with;
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::{require_element, require_list, require_ref, require_str};
use crate::ffi::util::{box_list, destroy_boxed, into_c_string, kafka_List_t};

/// Opaque handle to a [`Uuid`].
#[repr(C)]
pub struct kafka_common_Uuid_t {
    _private: [u8; 0],
}

/// Hands `uuid` to C as an owned handle, freed with
/// `kafka_common_Uuid_destroy`.
pub(crate) fn box_uuid(uuid: Uuid) -> *mut kafka_common_Uuid_t {
    Box::into_raw(Box::new(uuid)) as *mut kafka_common_Uuid_t
}

/// The uuid behind a handle.
///
/// # Safety
///
/// `uuid` must be a valid uuid handle.
pub(crate) unsafe fn uuid_of(uuid: *const kafka_common_Uuid_t, param: &'static str) -> Uuid {
    // SAFETY: Per this function's `# Safety`, `uuid` is a valid uuid handle, i.e. the
    // `Box::into_raw` of a `Uuid` in `box_uuid`, the only function that makes one, not yet
    // destroyed, so it points at a live, initialised `Uuid`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, Uuid>(uuid, param) }
}

/// Hands `uuids` to C as an owned list of `kafka_common_Uuid_t *`.
pub(crate) fn uuid_list(uuids: impl IntoIterator<Item = Uuid>) -> *mut kafka_List_t {
    let elements = uuids.into_iter().map(|uuid| box_uuid(uuid) as *mut c_void).collect();
    box_list(elements, Some(destroy_boxed::<Uuid>))
}

/// Reads a list of `const kafka_common_Uuid_t *`; `NULL` panics.
///
/// # Safety
///
/// `list` must be null or a valid list whose elements are uuid handles.
pub(crate) unsafe fn list_uuids(list: *const kafka_List_t, param: &'static str) -> Vec<Uuid> {
    // SAFETY: Per this function's `# Safety`, `list` is null or a valid list handle, as
    // `require_list` requires; the slice is used only within this call, while nothing mutates the
    // list.
    unsafe { require_list(list, param) }
        .iter()
        // SAFETY: Per this function's `# Safety`, every element of `list` is a uuid handle, as
        // `uuid_of` requires; the `Uuid` is copied out.
        .map(|&element| unsafe { uuid_of(require_element(element, param) as *const kafka_common_Uuid_t, param) })
        .collect()
}

/// Constructs a 128-bit type 4 UUID where the first long represents the most significant 64 bits
/// and the second long represents the least significant 64 bits.
///
/// # Parameters
///
/// - `most_sig_bits` - the most significant 64 bits
/// - `least_sig_bits` - the least significant 64 bits
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned, freed with `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_Uuid_new(most_sig_bits: i64, least_sig_bits: i64) -> *mut kafka_common_Uuid_t {
    box_uuid(Uuid::new(most_sig_bits as u64, least_sig_bits as u64))
}

/// Static factory to retrieve a type 4 (pseudo randomly generated) UUID.
///
/// This will not generate a UUID equal to 0, 1, or one whose string representation contains a dash ("-").
///
/// # Returns
///
/// The new UUID.
///
/// # Safety
///
/// The returned handle is owned, freed with `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_Uuid_random_uuid() -> *mut kafka_common_Uuid_t {
    box_uuid(Uuid::random_uuid())
}

/// Creates a UUID based on a base64 string encoding used in the `kafka_common_Uuid_to_string` method.
///
/// # Parameters
///
/// - `s` - the base64 string encoding
///
/// # Returns
///
/// The UUID, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `s` is not a valid base64 encoding of 16 bytes.
/// - `kafka_common_Error_is_local_illegal_state_error` for a Rust panic caught at the FFI boundary.
///
/// # Safety
///
/// `s` must be a valid NUL-terminated string and `out_err` a valid slot
/// pointing at null. The returned handle is owned, freed with `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Uuid_from_string(
    s: *const c_char,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_common_Uuid_t {
    // SAFETY: Per this function's `# Safety`, `s` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    match Uuid::from_string(&unsafe { require_str(s, "s") }) {
        Ok(uuid) => box_uuid(uuid),
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(e) => unsafe { fail_with(out_err, e) },
    }
}

/// Returns the most significant bits of the UUID's 128 value.
///
/// # Returns
///
/// The most significant bits of the UUID's 128 value.
///
/// # Safety
///
/// `self_` must be a valid uuid handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Uuid_most_significant_bits(self_: *const kafka_common_Uuid_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid uuid handle, as `uuid_of`
    // requires; the `Uuid` is copied out.
    unsafe { uuid_of(self_, "self_") }.most_significant_bits() as i64
}

/// Returns the least significant bits of the UUID's 128 value.
///
/// # Returns
///
/// The least significant bits of the UUID's 128 value.
///
/// # Safety
///
/// `self_` must be a valid uuid handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Uuid_least_significant_bits(self_: *const kafka_common_Uuid_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid uuid handle, as `uuid_of`
    // requires; the `Uuid` is copied out.
    unsafe { uuid_of(self_, "self_") }.least_significant_bits() as i64
}

/// Returns a base64 string encoding of the UUID.
///
/// # Returns
///
/// A base64 string encoding of the UUID.
///
/// # Safety
///
/// `self_` must be a valid uuid handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Uuid_to_string(self_: *const kafka_common_Uuid_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid uuid handle, as `uuid_of`
    // requires; the `Uuid` is copied out. and its text copied into an owned string.
    into_c_string(&unsafe { uuid_of(self_, "self_") }.to_string())
}

/// Frees an owned uuid handle. Null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned uuid handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Uuid_destroy(self_: *mut kafka_common_Uuid_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // uuid handle not yet destroyed, i.e. the `Box::into_raw` of `box_uuid`, so `Box::from_raw`
        // reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut Uuid) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};
    use std::ptr;

    use super::*;
    use crate::ffi::common::kafka_common_Error_destroy;
    use crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_argument_error;
    use crate::ffi::util::{kafka_List_destroy, kafka_List_size, kafka_string_destroy};

    #[test]
    fn bits_cross_as_signed_longs() {
        // The high bit set: a `u64` above `i64::MAX` must come back as the
        // negative `long` Java would hand out.
        let uuid = kafka_common_Uuid_new(-2, 3);
        // SAFETY: Test code: `uuid` comes from `kafka_common_Uuid_new` and is destroyed once, after
        // the calls reading it.
        unsafe {
            assert_eq!(kafka_common_Uuid_most_significant_bits(uuid), -2);
            assert_eq!(kafka_common_Uuid_least_significant_bits(uuid), 3);
            assert_eq!(uuid_of(uuid, "uuid"), Uuid::new(u64::MAX - 1, 3));
            kafka_common_Uuid_destroy(uuid);
            kafka_common_Uuid_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn from_string_round_trips_to_string_and_reports_malformed_input() {
        let original = kafka_common_Uuid_random_uuid();
        let mut error = ptr::null_mut();
        // SAFETY: Test code: `original` comes from `kafka_common_Uuid_random_uuid` and `parsed`
        // from `kafka_common_Uuid_from_string`, and each is destroyed once, after the calls reading
        // it; `text` comes from `kafka_common_Uuid_to_string` and is destroyed once, after it is
        // read; `bad` outlives the call reading it, `error` is a valid slot pointing at null before
        // each call, and the error the failing call stores is destroyed once.
        unsafe {
            let text = kafka_common_Uuid_to_string(original);
            let parsed = kafka_common_Uuid_from_string(text, &mut error);
            assert!(error.is_null());
            assert_eq!(uuid_of(parsed, "parsed"), uuid_of(original, "original"));
            assert_eq!(CStr::from_ptr(text).to_bytes().len(), 22);
            kafka_string_destroy(text);
            kafka_common_Uuid_destroy(parsed);
            kafka_common_Uuid_destroy(original);

            let bad = CString::new("not a uuid!").unwrap();
            let out = kafka_common_Uuid_from_string(bad.as_ptr(), &mut error);
            assert!(!error.is_null());
            assert!(out.is_null(), "nothing is returned on failure");
            assert_eq!(kafka_common_Error_is_local_illegal_argument_error(error), 1);
            kafka_common_Error_destroy(error);
        }
    }

    /// A topic id with a multi-byte character straddling byte 24 made `Uuid::from_string`
    /// panic. #207's guard keeps that from aborting the process, but reported it as a
    /// `LocalIllegalStateError`; Java throws `IllegalArgumentException`, which is what a C
    /// caller must be able to classify it as.
    #[test]
    fn from_string_of_multibyte_input_is_an_illegal_argument_error() {
        let mut error = ptr::null_mut();
        let multibyte = CString::new("a\u{20ac}\u{20ac}\u{20ac}\u{20ac}\u{20ac}\u{20ac}\u{20ac}\u{20ac}").unwrap();
        // SAFETY: Test code: `multibyte` outlives the call reading it, `error` is a valid slot
        // pointing at null before the call, and the error the failing call stores is destroyed once.
        unsafe {
            let out = kafka_common_Uuid_from_string(multibyte.as_ptr(), &mut error);
            assert!(out.is_null(), "nothing is returned on failure");
            assert!(!error.is_null());
            assert_eq!(kafka_common_Error_is_local_illegal_argument_error(error), 1);
            kafka_common_Error_destroy(error);
        }
    }

    #[test]
    fn uuid_list_owns_its_elements() {
        let ids = [Uuid::new(1, 2), Uuid::new(3, 4)];
        let list = uuid_list(ids);
        // SAFETY: Test code: `list` comes from `uuid_list`, whose elements are uuid handles, and is
        // destroyed once, after `list_uuids` reads it.
        unsafe {
            assert_eq!(kafka_List_size(list), 2);
            assert_eq!(list_uuids(list, "value"), ids.to_vec());
            kafka_List_destroy(list);
        }
    }
}
