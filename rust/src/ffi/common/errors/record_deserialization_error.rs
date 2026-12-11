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

//! `kafka_common_RecordDeserializationError_t`:
//! `org.apache.kafka.common.errors.RecordDeserializationException`, with its
//! nested `DeserializationExceptionOrigin` enum as
//! `kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t`
//! (CLAUDE.md §4, "Nested types" and "Enums").
//!
//! The structured getters (`topic_partition`, `headers`) return handles the
//! payload owns, valid as long as it is.

#![expect(non_camel_case_types)]

use crate::ffi::precondition::require_ref;
use crate::ffi::util::into_c_string;
use std::ffi::c_char;
use std::ptr;

use crate::common::Error;
use crate::common::errors::{DeserializationErrorOrigin, RecordDeserializationError};
use crate::ffi::common::errors::{Payload, PayloadClass, take_source};
use crate::ffi::common::header::internals::record_headers::{
    RecordHeadersInner, kafka_common_header_internals_RecordHeaders_t, record_headers_ref,
};
use crate::ffi::common::record::timestamp_type::{self, kafka_common_record_TimestampType_t};
use crate::ffi::common::topic_partition::{TopicPartitionInner, kafka_common_TopicPartition_t, topic_partition_ref};
use crate::ffi::common::{error_ref, kafka_common_Error_t};
use crate::ffi::ffi_guard;
use crate::ffi::util::{c_str_to_string, kafka_Bytes_t};

// ---------------------------------------------------------------------------
// RecordDeserializationException.DeserializationExceptionOrigin
// ---------------------------------------------------------------------------

/// Opaque handle to a [`DeserializationErrorOrigin`] singleton.
#[repr(C)]
pub struct kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t {
    _private: [u8; 0],
}

/// The values of [`DeserializationErrorOrigin`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e {
    kafka_common_RecordDeserializationError_DeserializationErrorOrigin_KEY = 0,
    kafka_common_RecordDeserializationError_DeserializationErrorOrigin_VALUE = 1,
}

/// The value an `_err` twin returning [`kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e {
    fn fail() -> Self {
        Self::kafka_common_RecordDeserializationError_DeserializationErrorOrigin_KEY
    }
}

/// One static instance per value, indexed by
/// `kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e`.
static ORIGINS: [DeserializationErrorOrigin; 2] = [DeserializationErrorOrigin::Key, DeserializationErrorOrigin::Value];

/// Exhaustive, so a value Java adds fails to compile until it has its C
/// enumerator and singleton.
fn origin_enum_of(
    origin: DeserializationErrorOrigin,
) -> kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e {
    match origin {
        DeserializationErrorOrigin::Key => kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e::kafka_common_RecordDeserializationError_DeserializationErrorOrigin_KEY,
        DeserializationErrorOrigin::Value => {
            kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e::kafka_common_RecordDeserializationError_DeserializationErrorOrigin_VALUE
        },
    }
}

/// The borrowed singleton standing for `origin`.
pub(crate) fn origin_singleton(
    origin: DeserializationErrorOrigin,
) -> *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t {
    &ORIGINS[origin_enum_of(origin) as usize] as *const DeserializationErrorOrigin
        as *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t
}

/// The value behind a singleton.
///
/// # Safety
///
/// `origin` must be a singleton returned by this module.
pub(crate) unsafe fn origin_value_of(
    origin: *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t,
    param: &'static str,
) -> DeserializationErrorOrigin {
    // SAFETY: Per this function's `# Safety`, `origin` is a singleton returned by this module, i.e.
    // a pointer to an element of the `static` `ORIGINS` array (`origin_singleton`), so it points at
    // a live, initialised `DeserializationErrorOrigin`, which is `Copy` and read out here.
    *unsafe { require_ref::<_, DeserializationErrorOrigin>(origin, param) }
}

/// Returns the `DeserializationExceptionOrigin.KEY` singleton.
///
/// # Returns
///
/// The `DeserializationExceptionOrigin.KEY` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_RecordDeserializationError_DeserializationErrorOrigin_key()
-> *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t {
    origin_singleton(DeserializationErrorOrigin::Key)
}

/// Returns the `DeserializationExceptionOrigin.VALUE` singleton.
///
/// # Returns
///
/// The `DeserializationExceptionOrigin.VALUE` singleton.
///
/// # Safety
///
/// The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_RecordDeserializationError_DeserializationErrorOrigin_value()
-> *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t {
    origin_singleton(DeserializationErrorOrigin::Value)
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
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_DeserializationErrorOrigin__enum(
    self_: *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t,
) -> kafka_common_RecordDeserializationError_DeserializationErrorOrigin_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `origin_value_of` requires.
    origin_enum_of(unsafe { origin_value_of(self_, "self_") })
}

/// Returns `toString()`, Java's inherited `Enum.toString()`: the constant's name.
///
/// # Returns
///
/// `toString()`, Java's inherited `Enum.toString()`: the constant's name.
///
/// # Safety
///
/// `self_` must be a singleton returned by this module. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_DeserializationErrorOrigin_to_string(
    self_: *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a singleton returned by this module, as
    // `origin_value_of` requires; the value is copied out and its name copied into an owned string.
    into_c_string(&unsafe { origin_value_of(self_, "self_") }.to_string())
}

// ---------------------------------------------------------------------------
// RecordDeserializationException
// ---------------------------------------------------------------------------

/// Opaque handle to a [`RecordDeserializationError`].
#[repr(C)]
pub struct kafka_common_RecordDeserializationError_t {
    _private: [u8; 0],
}

impl PayloadClass for RecordDeserializationError {
    fn message(&self) -> &str {
        RecordDeserializationError::message(self)
    }

    fn source(&self) -> Option<&Error> {
        RecordDeserializationError::source(self)
    }
}

/// The handles the structured getters borrow out, built once per payload.
struct Views {
    topic_partition: TopicPartitionInner,
    /// Boxed: the `Headers` view it may later build points back into it.
    headers: Option<Box<RecordHeadersInner>>,
}

fn views(payload: &Payload<RecordDeserializationError>) -> &Views {
    payload.views(|e| Views {
        topic_partition: TopicPartitionInner::new(e.topic_partition().clone()),
        headers: e.headers().map(|headers| RecordHeadersInner::boxed(headers.clone())),
    })
}

/// The payload behind a record-deserialization handle.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle (a view whose error
/// is not destroyed, or an owned handle not yet destroyed), alive for `'a`,
/// and `kafka_common_RecordDeserializationError_with_source` must not be
/// called on it during `'a`.
unsafe fn payload<'a>(
    self_: *const kafka_common_RecordDeserializationError_t,
    param: &'static str,
) -> &'a Payload<RecordDeserializationError> {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle,
    // alive and not mutated through `with_source` for `'a`, as `Payload::from_ptr` requires.
    unsafe { Payload::<RecordDeserializationError>::from_ptr(self_, param) }
}

/// Returns the payload of a `RecordDeserializationException` error, or `NULL` when the error is
/// another class or `NULL`.
///
/// # Parameters
///
/// - `error` - The error handle, or `NULL`.
///
/// # Returns
///
/// The payload of a `RecordDeserializationException` error, or `NULL` when the error is
/// another class or `NULL`.
///
/// # Safety
///
/// `error` must be a valid error handle, or `NULL`.
/// The returned view is borrowed, valid as long as `error`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Error_record_deserialization(
    error: *const kafka_common_Error_t,
) -> *const kafka_common_RecordDeserializationError_t {
    if error.is_null() {
        return ptr::null();
    }
    // SAFETY: Per this function's `# Safety`, `error` is non-null (checked above) and a valid, live
    // error handle, an owned one from `box_error` or one borrowed from a live owner, as `error_ref`
    // requires. The reference is used only within this call. The view returned is a
    // `Payload<RecordDeserializationError>` cloned from the variant's payload into the
    // `ErrorInner`'s payload slot, so it lives as long as the error handle: until the error, or the
    // owner it is borrowed from, is destroyed.
    let inner = unsafe { error_ref(error, "error") };
    match &inner.error {
        Error::RecordDeserialization(e) => inner.payload_view(&**e) as *const kafka_common_RecordDeserializationError_t,
        _ => ptr::null(),
    }
}

/// `new RecordDeserializationException(DeserializationExceptionOrigin origin,
/// TopicPartition partition, long offset, long timestamp, TimestampType
/// timestampType, ByteBuffer keyBuffer, ByteBuffer valueBuffer, Headers
/// headers, String message, Throwable cause)` without the cause, which
/// `kafka_common_RecordDeserializationError_with_source` adds.
///
/// # Parameters
///
/// - `origin` - Whether the key or the value failed to deserialize.
/// - `partition` - The partition of the record.
/// - `offset` - The offset of the record.
/// - `timestamp` - The timestamp of the record.
/// - `timestamp_type` - The timestamp type of the record.
/// - `key_buffer` - The raw key; `data == NULL` is Java's null.
/// - `value_buffer` - The raw value; `data == NULL` is Java's null.
/// - `headers` - The record's headers, or `NULL` for Java's null.
/// - `message` - The detail message.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `origin` and `timestamp_type` must be singletons, `partition` a valid
/// topic-partition handle, the buffers `NULL` or valid, `headers` `NULL` or a
/// valid record-headers handle and `message` a valid NUL-terminated string; everything is
/// copied. The returned handle is owned, freed with
/// `kafka_common_RecordDeserializationError_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_new(
    origin: *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t,
    partition: *const kafka_common_TopicPartition_t,
    offset: i64,
    timestamp: i64,
    timestamp_type: *const kafka_common_record_TimestampType_t,
    key_buffer: kafka_Bytes_t,
    value_buffer: kafka_Bytes_t,
    headers: *const kafka_common_header_internals_RecordHeaders_t,
    message: *const c_char,
) -> *mut kafka_common_RecordDeserializationError_t {
    let headers = if headers.is_null() {
        None
    } else {
        // SAFETY: `headers` is non-null (checked above) and, per this function's `# Safety`, a
        // valid record-headers handle, as `record_headers_ref` requires; the headers are cloned, so
        // the borrow lasts for this call only.
        Some(unsafe { record_headers_ref(headers, "headers") }.clone())
    };
    Payload::boxed(RecordDeserializationError::new(
        // SAFETY: Per this function's `# Safety`, `origin` is a singleton returned by this module,
        // as `origin_value_of` requires.
        unsafe { origin_value_of(origin, "origin") },
        // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, as
        // `topic_partition_ref` requires; it is cloned, so the borrow lasts for this call only.
        unsafe { topic_partition_ref(partition, "partition") }.clone(),
        offset,
        timestamp,
        // SAFETY: Per this function's `# Safety`, `timestamp_type` is a `TimestampType` singleton,
        // as `timestamp_type::value_of` requires.
        unsafe { timestamp_type::value_of(timestamp_type, "timestamp_type") },
        // SAFETY: Per this function's `# Safety`, `key_buffer` is null or points to `len` readable
        // bytes, which the C caller keeps alive and unwritten for this call, as `as_slice`
        // requires; they are copied into a `Vec` before return.
        unsafe { key_buffer.as_slice() }.map(<[u8]>::to_vec),
        // SAFETY: Per this function's `# Safety`, `value_buffer` is null or points to `len`
        // readable bytes, which the C caller keeps alive and unwritten for this call, as `as_slice`
        // requires; they are copied into a `Vec` before return.
        unsafe { value_buffer.as_slice() }.map(<[u8]>::to_vec),
        headers,
        // SAFETY: Per this function's `# Safety`, `message` is a valid NUL-terminated string, as
        // `c_str_to_string` requires; it is copied into an owned `String`, so nothing borrows it
        // after this call.
        unsafe { c_str_to_string(message) },
    ))
}

/// `with_source(Error source)`: sets `source` as the cause, in place on an
/// owned handle.
///
/// # Parameters
///
/// - `source` - The cause of the error, or `NULL`.
///
/// # Safety
///
/// `self_` must be an owned handle not yet destroyed, never a view borrowed
/// from a `kafka_common_Error_t`, that no other call uses at the same time,
/// and `source` `NULL` or an owned error handle not yet destroyed; `source` is consumed. Strings,
/// the key and value buffer views and the cause previously borrowed from the handle are
/// invalidated, the structured views (`topic_partition`, `headers`) stay valid.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_with_source(
    self_: *mut kafka_common_RecordDeserializationError_t,
    source: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `source` is null or an owned error handle not yet
    // destroyed, as `take_source` requires; the constructor consumes it, so the caller does not use
    // it again.
    let source = unsafe { take_source(source) };
    // SAFETY: Per this function's `# Safety`, `self_` is an owned handle not yet destroyed, never a
    // view, and no other call uses it at the same time, so no `from_ptr` reference on it is live,
    // as `Payload::from_ptr_mut` requires. The `&mut` lasts for this call only.
    unsafe { Payload::<RecordDeserializationError>::from_ptr_mut(self_, "self_") }
        .replace_value(|value| value.with_source(source));
}

/// Returns whether the key or the value failed to deserialize (`origin()`).
///
/// # Returns
///
/// Whether the key or the value failed to deserialize (`origin()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_origin(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const kafka_common_RecordDeserializationError_DeserializationErrorOrigin_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The borrow lasts for this call only: `origin()` is copied out and mapped to its
    // static singleton.
    origin_singleton(unsafe { payload(self_, "self_") }.value().origin())
}

/// Returns the partition of the record (`topicPartition()`).
///
/// # Returns
///
/// The partition of the record (`topicPartition()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned handle is borrowed, valid
/// until `self_` is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_topic_partition(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const kafka_common_TopicPartition_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. `views` caches the topic-partition handle in the payload and `with_source` keeps
    // it, so, as the rustdoc states, the handle returned is borrowed from `self_` and valid as long
    // as it is.
    views(unsafe { payload(self_, "self_") }).topic_partition.as_ptr()
}

/// Returns the offset of the record (`offset()`).
///
/// # Returns
///
/// The offset of the record (`offset()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_offset(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The borrow lasts for this call only: the scalar is copied out.
    unsafe { payload(self_, "self_") }.value().offset()
}

/// Returns the timestamp of the record (`timestamp()`).
///
/// # Returns
///
/// The timestamp of the record (`timestamp()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_timestamp(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The borrow lasts for this call only: the scalar is copied out.
    unsafe { payload(self_, "self_") }.value().timestamp()
}

/// Returns the timestamp type of the record (`timestampType()`).
///
/// # Returns
///
/// The timestamp type of the record (`timestampType()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned singleton is static, never freed, and comparable with `==`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_timestamp_type(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const kafka_common_record_TimestampType_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The borrow lasts for this call only: `timestamp_type()` is copied out and mapped
    // to its static singleton.
    timestamp_type::singleton(unsafe { payload(self_, "self_") }.value().timestamp_type())
}

/// Returns the raw key (`keyBuffer()`); `data` is `NULL` for Java's null.
///
/// # Returns
///
/// The raw key (`keyBuffer()`); `data` is `NULL` for Java's null.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned view is borrowed,
/// valid until `self_` is destroyed, or until
/// `kafka_common_RecordDeserializationError_with_source` is called on it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_key_buffer(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> kafka_Bytes_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The view returned points into the payload's own key bytes, so, as the rustdoc
    // states, it is valid as long as the handle, or until `with_source` replaces the value.
    kafka_Bytes_t::from_option(unsafe { payload(self_, "self_") }.value().key_buffer())
}

/// Returns the raw value (`valueBuffer()`); `data` is `NULL` for Java's null.
///
/// # Returns
///
/// The raw value (`valueBuffer()`); `data` is `NULL` for Java's null.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned view is borrowed,
/// valid until `self_` is destroyed, or until
/// `kafka_common_RecordDeserializationError_with_source` is called on it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_value_buffer(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> kafka_Bytes_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The view returned points into the payload's own value bytes, so, as the rustdoc
    // states, it is valid as long as the handle, or until `with_source` replaces the value.
    kafka_Bytes_t::from_option(unsafe { payload(self_, "self_") }.value().value_buffer())
}

/// Returns the record's headers (`headers()`), or `NULL` for Java's null. Read them through
/// `kafka_common_header_internals_RecordHeaders__as_Headers`.
///
/// # Returns
///
/// The record's headers (`headers()`), or `NULL` for Java's null. Read them through
/// `kafka_common_header_internals_RecordHeaders__as_Headers`.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned handle is borrowed, valid
/// until `self_` is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_headers(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const kafka_common_header_internals_RecordHeaders_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. `views` caches the record-headers handle in the payload and `with_source` keeps
    // it, so, as the rustdoc states, the handle returned is borrowed from `self_` and valid as long
    // as it is.
    views(unsafe { payload(self_, "self_") })
        .headers
        .as_ref()
        .map_or(ptr::null(), |headers| headers.as_ptr())
}

/// Returns the detail message of the error (`getMessage()`).
///
/// # Returns
///
/// The detail message of the error (`getMessage()`).
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned string is borrowed,
/// valid until `self_` is destroyed, or until
/// `kafka_common_RecordDeserializationError_with_source` is called on it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_message(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. `message_ptr` points at the payload's own C string, so, as the rustdoc states, it
    // is valid as long as the handle, or until `with_source` rebuilds the string.
    unsafe { payload(self_, "self_") }.message_ptr()
}

/// Returns the cause of the error (`getCause()`), or `NULL` if there is none.
///
/// # Returns
///
/// The cause of the error (`getCause()`), or `NULL` if there is none.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle. The returned handle is borrowed,
/// valid until `self_` is destroyed, or until
/// `kafka_common_RecordDeserializationError_with_source` is called on it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_source(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *const kafka_common_Error_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. `source_ptr` returns the cause handle the payload's `source` slot owns, so, as the
    // rustdoc states, it is valid as long as the handle, or until `with_source` resets the slot.
    unsafe { payload(self_, "self_") }.source_ptr()
}

/// Returns the text form of the error.
///
/// # Returns
///
/// The text form of the error.
///
/// # Safety
///
/// `self_` must be a valid record-deserialization handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_to_string(
    self_: *const kafka_common_RecordDeserializationError_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid record-deserialization handle (a
    // view whose error is alive or an owned handle not yet destroyed), which is what `payload`
    // requires; the one mutator, `with_source`, requires that no other call uses the handle
    // meanwhile. The borrow lasts for this call only: `to_c_string` copies the text into an owned
    // string.
    unsafe { payload(self_, "self_") }.to_c_string()
}

/// Frees an owned handle; `NULL` is a no-op. A view borrowed from a
/// `kafka_common_Error_t` is never passed here.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_RecordDeserializationError_destroy(
    self_: *mut kafka_common_RecordDeserializationError_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned handle not yet destroyed,
    // as `Payload::destroy` requires. Owned `kafka_common_RecordDeserializationError_t` handles
    // come only from this class's constructors, which box a `Payload<RecordDeserializationError>`,
    // and a view is never passed here.
    unsafe { Payload::<RecordDeserializationError>::destroy(self_) }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};

    use super::*;
    use crate::common::TopicPartition;
    use crate::common::header::{Header, RecordHeader, RecordHeaders};
    use crate::common::record::TimestampType;
    use crate::ffi::common::header::internals::record_header::{
        kafka_common_header_internals_RecordHeader_t, record_header_ref,
    };
    use crate::ffi::common::header::internals::record_headers::{
        box_record_headers, kafka_common_header_internals_RecordHeaders__as_Headers,
        kafka_common_header_internals_RecordHeaders_destroy,
    };
    use crate::ffi::common::header::kafka_common_header_Headers_to_array;
    use crate::ffi::common::record::timestamp_type::{
        kafka_common_record_TimestampType_create_time, kafka_common_record_TimestampType_log_append_time,
    };
    use crate::ffi::common::topic_partition::{
        box_topic_partition, kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_partition,
        kafka_common_TopicPartition_topic,
    };
    use crate::ffi::common::{box_error, kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::util::{kafka_List_destroy, kafka_List_get, kafka_List_size, kafka_string_destroy};

    /// A `RecordDeserializationError` with every optional field populated.
    fn full() -> RecordDeserializationError {
        RecordDeserializationError::new(
            DeserializationErrorOrigin::Key,
            TopicPartition::new("t2", 5),
            42,
            99,
            TimestampType::LogAppendTime,
            Some(vec![1, 2, 3]),
            Some(vec![4, 5]),
            Some(RecordHeaders::with_header_iter([RecordHeader::new(
                "h1".to_string(),
                Some(vec![9, 9]),
            )])),
            "m",
        )
    }

    /// A `RecordDeserializationError` with the minimum context.
    fn sparse() -> RecordDeserializationError {
        RecordDeserializationError::new(
            DeserializationErrorOrigin::Value,
            TopicPartition::new("t", 0),
            0,
            0,
            TimestampType::CreateTime,
            None,
            None,
            None,
            "m",
        )
    }

    #[test]
    fn origin_singletons_match_their_enumerator() {
        for (index, &origin) in ORIGINS.iter().enumerate() {
            let handle = origin_singleton(origin);
            // SAFETY: Test code: `origin_singleton` returns pointers into the static `ORIGINS`
            // array, the singletons `origin_value_of` and `__enum` require.
            unsafe {
                assert_eq!(origin_value_of(handle, "value"), origin);
                assert_eq!(
                    kafka_common_RecordDeserializationError_DeserializationErrorOrigin__enum(handle) as usize,
                    index
                );
            }
        }
        assert_eq!(
            kafka_common_RecordDeserializationError_DeserializationErrorOrigin_key(),
            origin_singleton(DeserializationErrorOrigin::Key)
        );
        assert_eq!(
            kafka_common_RecordDeserializationError_DeserializationErrorOrigin_value(),
            origin_singleton(DeserializationErrorOrigin::Value)
        );
    }

    #[test]
    fn view_exposes_every_field() {
        let error = box_error(Error::RecordDeserialization(Box::new(full())));
        // SAFETY: Test code: `box_error` and this module's getters make every handle used. The view
        // and every handle borrowed from it (topic-partition, headers, header) are used only while
        // the error is alive; each owned handle (the errors, the header list, the string) is
        // destroyed once.
        unsafe {
            let view = kafka_common_Error_record_deserialization(error);
            assert!(!view.is_null());
            assert_eq!(view, kafka_common_Error_record_deserialization(error), "the view is cached");

            assert_eq!(
                kafka_common_RecordDeserializationError_origin(view),
                kafka_common_RecordDeserializationError_DeserializationErrorOrigin_key()
            );
            let partition = kafka_common_RecordDeserializationError_topic_partition(view);
            assert_eq!(
                partition,
                kafka_common_RecordDeserializationError_topic_partition(view),
                "borrowed and cached"
            );
            assert_eq!(
                CStr::from_ptr(kafka_common_TopicPartition_topic(partition)).to_str().unwrap(),
                "t2"
            );
            assert_eq!(kafka_common_TopicPartition_partition(partition), 5);
            assert_eq!(kafka_common_RecordDeserializationError_offset(view), 42);
            assert_eq!(kafka_common_RecordDeserializationError_timestamp(view), 99);
            assert_eq!(
                kafka_common_RecordDeserializationError_timestamp_type(view),
                kafka_common_record_TimestampType_log_append_time()
            );
            assert_eq!(
                kafka_common_RecordDeserializationError_key_buffer(view).as_slice(),
                Some(&[1_u8, 2, 3][..])
            );
            assert_eq!(
                kafka_common_RecordDeserializationError_value_buffer(view).as_slice(),
                Some(&[4_u8, 5][..])
            );

            let headers = kafka_common_RecordDeserializationError_headers(view);
            assert!(!headers.is_null());
            let array = kafka_common_header_Headers_to_array(kafka_common_header_internals_RecordHeaders__as_Headers(
                headers as *mut _,
            ));
            assert_eq!(kafka_List_size(array), 1);
            let header = record_header_ref(
                kafka_List_get(array, 0) as *const kafka_common_header_internals_RecordHeader_t,
                "value",
            );
            assert_eq!(header.key(), "h1");
            assert_eq!(header.value(), Some(&[9_u8, 9][..]));
            kafka_List_destroy(array);

            assert_eq!(
                CStr::from_ptr(kafka_common_RecordDeserializationError_message(view))
                    .to_str()
                    .unwrap(),
                "m"
            );
            assert!(kafka_common_RecordDeserializationError_source(view).is_null());
            let s = kafka_common_RecordDeserializationError_to_string(view);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), full().to_string());
            kafka_string_destroy(s);
            kafka_common_Error_destroy(error);

            // Absent key, value and headers are nulls.
            let error = box_error(Error::RecordDeserialization(Box::new(sparse())));
            let view = kafka_common_Error_record_deserialization(error);
            assert_eq!(
                kafka_common_RecordDeserializationError_origin(view),
                kafka_common_RecordDeserializationError_DeserializationErrorOrigin_value()
            );
            assert!(kafka_common_RecordDeserializationError_key_buffer(view).data.is_null());
            assert!(kafka_common_RecordDeserializationError_value_buffer(view).data.is_null());
            assert!(kafka_common_RecordDeserializationError_headers(view).is_null());
            kafka_common_Error_destroy(error);

            let other = box_error(Error::kafka_message("other"));
            assert!(kafka_common_Error_record_deserialization(other).is_null());
            kafka_common_Error_destroy(other);
        }
    }

    #[test]
    fn constructor_copies_its_input_and_with_source_mutates_in_place() {
        let message = CString::new("m").unwrap();
        let partition = box_topic_partition(TopicPartition::new("t2", 5));
        let headers = box_record_headers(RecordHeaders::with_header_iter([RecordHeader::new(
            "h1".to_string(),
            Some(vec![9, 9]),
        )]));
        // SAFETY: Test code: `box_topic_partition`, `box_record_headers`, the singletons' functions
        // and this module's constructors and getters make every handle used. The byte views point
        // at static arrays, `message` outlives every call that reads it, `cause` is consumed by
        // `with_source`, and each owned handle is destroyed once, after its last use.
        unsafe {
            let built = kafka_common_RecordDeserializationError_new(
                kafka_common_RecordDeserializationError_DeserializationErrorOrigin_key(),
                partition,
                42,
                99,
                kafka_common_record_TimestampType_log_append_time(),
                kafka_Bytes_t::from_slice(&[1, 2, 3]),
                kafka_Bytes_t::from_slice(&[4, 5]),
                headers,
                message.as_ptr(),
            );
            kafka_common_TopicPartition_destroy(partition);
            kafka_common_header_internals_RecordHeaders_destroy(headers);
            let s = kafka_common_RecordDeserializationError_to_string(built);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), full().to_string());
            kafka_string_destroy(s);

            // `with_source` mutates the owned handle in place: the structured
            // views survive, the cause appears.
            let partition_before = kafka_common_RecordDeserializationError_topic_partition(built);
            let cause = box_error(Error::kafka_message("cause"));
            kafka_common_RecordDeserializationError_with_source(built, cause);
            let source = kafka_common_RecordDeserializationError_source(built);
            assert!(!source.is_null());
            assert_eq!(CStr::from_ptr(kafka_common_Error_message(source)).to_str().unwrap(), "cause");
            assert_eq!(kafka_common_RecordDeserializationError_topic_partition(built), partition_before);
            assert_eq!(
                CStr::from_ptr(kafka_common_RecordDeserializationError_message(built))
                    .to_str()
                    .unwrap(),
                "m"
            );
            kafka_common_RecordDeserializationError_destroy(built);

            let sparse_tp = box_topic_partition(TopicPartition::new("t", 0));
            let sparse_built = kafka_common_RecordDeserializationError_new(
                kafka_common_RecordDeserializationError_DeserializationErrorOrigin_value(),
                sparse_tp,
                0,
                0,
                kafka_common_record_TimestampType_create_time(),
                kafka_Bytes_t::NULL,
                kafka_Bytes_t::NULL,
                ptr::null(),
                message.as_ptr(),
            );
            kafka_common_TopicPartition_destroy(sparse_tp);
            assert!(kafka_common_RecordDeserializationError_headers(sparse_built).is_null());
            let s = kafka_common_RecordDeserializationError_to_string(sparse_built);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), sparse().to_string());
            kafka_string_destroy(s);
            kafka_common_RecordDeserializationError_destroy(sparse_built);
            kafka_common_RecordDeserializationError_destroy(ptr::null_mut());
        }
    }
}
