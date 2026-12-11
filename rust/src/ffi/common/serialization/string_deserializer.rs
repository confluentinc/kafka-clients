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

//! `kafka_common_serialization_StringDeserializer_t`:
//! `org.apache.kafka.common.serialization.StringDeserializer` (CLAUDE.md
//! §4).
//!
//! Its `void *` is an owned NUL-terminated `char *` freed with
//! `kafka_string_destroy`. Malformed UTF-8 is replaced with U+FFFD as in
//! Java's `new String(data, UTF_8)`; an interior NUL, which a C string
//! cannot carry, truncates the string.

use std::collections::HashMap;
use std::ffi::c_void;

use bytes::Bytes;
use futures_util::FutureExt;

use crate::common::Error;
use crate::common::header::RecordHeaders;
use crate::common::serialization::{Deserializer, StringDeserializer};
use crate::ffi::common::serialization::DeserializerHandle;
use crate::ffi::common::serialization::deserializer::{FfiDeserializer, kafka_common_serialization_Deserializer_t};
use crate::ffi::ffi_guard;
use crate::ffi::util::{GenericValue, into_c_string};

/// Opaque handle to a [`StringDeserializer`].
#[repr(C)]
pub struct kafka_common_serialization_StringDeserializer_t {
    _private: [u8; 0],
}

/// A [`StringDeserializer`] over the `void *` representation: an owned
/// `char *` freed with `kafka_string_destroy`.
#[derive(Default)]
pub(crate) struct GenericStringDeserializer(StringDeserializer);

/// The `void *` for a deserialized string.
fn string_value(result: Result<String, Error>) -> Result<GenericValue, Error> {
    result.map(|s| GenericValue::new(into_c_string(&s) as *mut c_void))
}

impl Deserializer<GenericValue> for GenericStringDeserializer {
    // `map` rather than `async fn`: the future holds only the inner one, which
    // keeps the consumer's wrapper within `InlineFuture`'s buffer.
    fn deserialize<'a>(
        &'a self,
        topic: &'a str,
        data: &'a [u8],
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        self.0.deserialize(topic, data).map(string_value)
    }

    fn deserialize_with_headers<'a>(
        &'a self,
        topic: &'a str,
        headers: &'a mut RecordHeaders,
        data: &'a [u8],
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        self.0.deserialize_with_headers(topic, headers, data).map(string_value)
    }

    fn deserialize_with_headers_bytes<'a>(
        &'a self,
        topic: &'a str,
        headers: &'a mut RecordHeaders,
        data: &'a Bytes,
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        self.0.deserialize_with_headers_bytes(topic, headers, data).map(string_value)
    }

    async fn configure(&mut self, configs: &HashMap<String, String>, is_key: bool) -> Result<(), Error> {
        self.0.configure(configs, is_key).await
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.0.close().await
    }
}

/// The handle behind a pointer.
///
/// # Safety
///
/// `self_` must be a valid string-deserializer handle, alive for `'a`.
unsafe fn handle<'a>(
    self_: *const kafka_common_serialization_StringDeserializer_t,
    param: &'static str,
) -> &'a DeserializerHandle {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid string-deserializer handle alive
    // for `'a`, the `DeserializerHandle::boxed` of
    // `kafka_common_serialization_StringDeserializer_new`, as `DeserializerHandle::from_ptr`
    // requires.
    unsafe { DeserializerHandle::from_ptr(self_ as *const DeserializerHandle, param) }
}

/// `new StringDeserializer()`.
///
/// WARNING: the encoding is always UTF-8; the `key.deserializer.encoding`,
/// `value.deserializer.encoding` and `deserializer.encoding` properties are
/// ignored.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with
/// `kafka_common_serialization_StringDeserializer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_serialization_StringDeserializer_new()
-> *mut kafka_common_serialization_StringDeserializer_t {
    DeserializerHandle::boxed(FfiDeserializer::String(GenericStringDeserializer(StringDeserializer::new())))
        as *mut kafka_common_serialization_StringDeserializer_t
}

/// Returns the deserializer as a `Deserializer`; `*mut` because the interface mutates. The `void *` it produces is an owned `char *` freed
/// with `kafka_string_destroy`.
///
/// # Returns
///
/// The deserializer as a `Deserializer`; `*mut` because the interface mutates. The `void *` it produces is an owned `char *` freed
/// with `kafka_string_destroy`.
///
/// # Safety
///
/// `self_` must be a valid string-deserializer handle.
///
/// The returned view is borrowed, valid as long as `self_`, and is never passed to
/// `kafka_common_serialization_Deserializer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_StringDeserializer__as_Deserializer(
    self_: *mut kafka_common_serialization_StringDeserializer_t,
) -> *mut kafka_common_serialization_Deserializer_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid string-deserializer handle, as
    // `handle` requires; the reference is used only within this call, and the view returned lives
    // in the handle's `OnceLock`, as long as the handle, which is the rustdoc's "valid as long as
    // the handle".
    unsafe { handle(self_, "self_") }.as_deserializer()
}

/// Frees an owned handle; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned string-deserializer handle not yet
/// destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_StringDeserializer_destroy(
    self_: *mut kafka_common_serialization_StringDeserializer_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned string-deserializer
    // handle not yet destroyed, as `DeserializerHandle::destroy` requires: the
    // `DeserializerHandle::boxed` of `kafka_common_serialization_StringDeserializer_new`.
    unsafe { DeserializerHandle::destroy(self_ as *mut DeserializerHandle) }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString, c_char};
    use std::ptr;

    /// An empty configuration map, shared by the tests of this module and never freed.
    fn no_configs() -> *const crate::ffi::util::kafka_Map_t {
        static MAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *MAP.get_or_init(|| crate::ffi::util::kafka_Map_new() as usize) as *const crate::ffi::util::kafka_Map_t
    }

    use super::*;
    use crate::ffi::common::header::internals::record_headers::{
        box_record_headers, kafka_common_header_internals_RecordHeaders_destroy,
    };
    use crate::ffi::common::serialization::deserializer::{
        kafka_common_serialization_Deserializer_close, kafka_common_serialization_Deserializer_configure,
        kafka_common_serialization_Deserializer_deserialize,
        kafka_common_serialization_Deserializer_deserialize_with_headers,
        kafka_common_serialization_Deserializer_deserialize_with_headers_bytes,
    };
    use crate::ffi::util::{kafka_Bytes_t, kafka_string_destroy};

    unsafe fn take_string(out: *mut c_void) -> String {
        // SAFETY: Test code: `out` is an owned `char *` from `into_c_string` that the deserializer
        // just returned, read before `kafka_string_destroy` frees it.
        let s = unsafe { CStr::from_ptr(out as *const c_char) }.to_str().unwrap().to_string();
        // SAFETY: Test code: `out` is an owned `char *` from `into_c_string` that the deserializer
        // just returned, not yet freed and not used after this call.
        unsafe { kafka_string_destroy(out as *mut c_char) };
        s
    }

    #[test]
    fn produces_an_owned_c_string_through_the_view() {
        let handle = kafka_common_serialization_StringDeserializer_new();
        let topic = CString::new("t").unwrap();
        let headers = box_record_headers(RecordHeaders::new());
        let source = b"hello world";
        // SAFETY: Test code: `handle` comes from the class constructor and is destroyed once, at
        // the end, after the last use of its view `view`; `headers` comes from
        // `box_record_headers` and is destroyed once, after the last call reading it; `topic`,
        // `source` and the arrays outlive the calls reading them; `err` is a valid slot pointing at
        // null, left null by every call (asserted), and every value returned is an owned string
        // that `take_string` frees once; `configure` gets an empty map.
        unsafe {
            let view = kafka_common_serialization_StringDeserializer__as_Deserializer(handle);
            assert_eq!(view, kafka_common_serialization_StringDeserializer__as_Deserializer(handle));
            let mut err = ptr::null_mut();

            let out = kafka_common_serialization_Deserializer_deserialize(
                view,
                topic.as_ptr(),
                kafka_Bytes_t::from_slice("héllo".as_bytes()),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "héllo");

            let out = kafka_common_serialization_Deserializer_deserialize_with_headers(
                view,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"hi"),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "hi");

            let out = kafka_common_serialization_Deserializer_deserialize_with_headers_bytes(
                view,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(&source[6..]),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "world");

            // Malformed UTF-8 is replaced, as Java does; an interior NUL
            // truncates, as a C string must.
            let out = kafka_common_serialization_Deserializer_deserialize(
                view,
                topic.as_ptr(),
                kafka_Bytes_t::from_slice(&[b'a', 0xFF, b'b', 0, b'c']),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "a\u{FFFD}b");

            // The Java defaults: nothing to observe, nothing crashes.
            kafka_common_serialization_Deserializer_configure(view, no_configs(), 1, &raw mut err);
            assert!(err.is_null());
            kafka_common_serialization_Deserializer_close(view, &raw mut err);
            assert!(err.is_null());

            kafka_common_header_internals_RecordHeaders_destroy(headers);
            kafka_common_serialization_StringDeserializer_destroy(handle);
            kafka_common_serialization_StringDeserializer_destroy(ptr::null_mut());
        }
    }
}
