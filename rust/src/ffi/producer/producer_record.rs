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

//! `kafka_producer_ProducerRecord_t`:
//! `org.apache.kafka.clients.producer.ProducerRecord<K, V>` (CLAUDE.md §4),
//! with the `ProducerRecordOptions` / `ProducerRecordOptionsBuilder` pair
//! that stands for the constructor overloads beyond three parameters (§2).
//!
//! `K` and `V` are `void *` (§4, "Generic types"): a record stores the
//! pointers the application passes and hands them, unchanged, to the
//! producer's serializers and partitioner. `NULL` is Java's `null`. When the
//! producer was built without a serializer the `void *` is a
//! `kafka_Bytes_t *` whose bytes are read while `send` runs; a record never
//! copies or frees what its pointers address, so the application keeps them
//! valid until the send that takes the record has registered it (returned,
//! for the blocking `send`; invoked its completion callback, for `send_cb`).
//!
//! Headers are copied into the record (Java's `ProducerRecord` holds its own
//! `RecordHeaders`), so the handle passed to a constructor stays the
//! caller's.

use crate::ffi::precondition::{require_mut, require_ref, require_str_or};
use std::ffi::{CString, c_char, c_void};

use crate::common::Error;
use crate::common::header::RecordHeaders;
use crate::ffi::common::deliver_value;
use crate::ffi::common::fail_with;
use crate::ffi::common::header::internals::record_headers::{
    RecordHeadersInner, kafka_common_header_internals_RecordHeaders_t, record_headers_ref,
};
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::ffi_guard;
use crate::ffi::util::{GenericValue, into_c_string, owned_c_string};
use crate::producer::{ProducerRecord, ProducerRecordOptions, ProducerRecordOptionsBuilder};

/// The record type every producer handle works with.
pub(crate) type GenericRecord = ProducerRecord<GenericValue, GenericValue>;

/// Opaque handle to a [`ProducerRecord`] over `void *` key and value.
#[repr(C)]
pub struct kafka_producer_ProducerRecord_t {
    _private: [u8; 0],
}

pub(crate) struct ProducerRecordInner {
    record: GenericRecord,
    topic_c: CString,
    /// The headers getter's view: a copy of the record's (immutable) headers
    /// behind a stable address.
    headers: Box<RecordHeadersInner>,
}

impl ProducerRecordInner {
    fn new(record: GenericRecord) -> Self {
        let topic_c = owned_c_string(record.topic());
        let headers = RecordHeadersInner::boxed(record.headers().clone());
        Self { record, topic_c, headers }
    }
}

/// Boxes a record into an owned handle.
pub(crate) fn box_producer_record(record: GenericRecord) -> *mut kafka_producer_ProducerRecord_t {
    Box::into_raw(Box::new(ProducerRecordInner::new(record))) as *mut kafka_producer_ProducerRecord_t
}

/// The record behind a handle.
///
/// # Safety
///
/// `record` must be a live handle, kept alive for `'a`.
pub(crate) unsafe fn producer_record_ref<'a>(
    record: *const kafka_producer_ProducerRecord_t,
    param: &'static str,
) -> &'a GenericRecord {
    // SAFETY: Per this function's `# Safety`, `record` is a live handle kept alive for `'a`, as
    // `inner` requires; the record is a field of the handle, so it lives as long.
    &unsafe { inner(record, param) }.record
}

/// The state behind a handle.
///
/// # Safety
///
/// `record` must be a live handle, kept alive for `'a`.
unsafe fn inner<'a>(record: *const kafka_producer_ProducerRecord_t, param: &'static str) -> &'a ProducerRecordInner {
    // SAFETY: Per this function's `# Safety`, `record` is a live handle kept alive for `'a`, i.e.
    // the `Box::into_raw` of a `ProducerRecordInner` in `box_producer_record`, the only
    // constructor. No function mutates a `ProducerRecordInner` after that, so the shared reference
    // is sound.
    unsafe { require_ref::<_, ProducerRecordInner>(record, param) }
}

fn generic(ptr: *const c_void) -> Option<GenericValue> {
    (!ptr.is_null()).then(|| GenericValue::new(ptr as *mut c_void))
}

fn generic_ptr(value: Option<&GenericValue>) -> *mut c_void {
    value.map_or(std::ptr::null_mut(), |v| v.as_ptr())
}

fn optional_partition(partition: i32) -> Option<i32> {
    (partition >= 0).then_some(partition)
}

fn optional_timestamp(timestamp: i64) -> Option<i64> {
    (timestamp >= 0).then_some(timestamp)
}

/// Returns `result` as an owned handle, or stores its error in `*out_err`.
///
/// # Safety
///
/// `out_err` must be valid for one write and point at null.
unsafe fn deliver(
    result: Result<GenericRecord, Error>,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecord_t {
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_value` requires. The
    // handle returned is a fresh box the caller owns, freed with
    // `kafka_producer_ProducerRecord_destroy`.
    unsafe { deliver_value(result, out_err, box_producer_record) }
}

// ---------------------------------------------------------------------------
// ProducerRecord
// ---------------------------------------------------------------------------

/// `new ProducerRecord(String topic, V value)`.
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
/// - `value` - The record contents
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `topic` must be a NUL-terminated string.
///
/// The returned handle is owned by the caller, freed with
/// [`kafka_producer_ProducerRecord_destroy`]; `value` stays the caller's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_new(
    topic: *const c_char,
    value: *const c_void,
) -> *mut kafka_producer_ProducerRecord_t {
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`.
    box_producer_record(ProducerRecord::new(
        unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) },
        generic(value),
    ))
}

/// `new ProducerRecord(String topic, K key, V value)`.
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
/// - `key` - The key that will be included in the record
/// - `value` - The record contents
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `topic` must be a NUL-terminated string.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_ProducerRecord_destroy`.
/// `key` and `value` stay the caller's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_with_key(
    topic: *const c_char,
    key: *const c_void,
    value: *const c_void,
) -> *mut kafka_producer_ProducerRecord_t {
    box_producer_record(ProducerRecord::with_key(
        // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`.
        unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) },
        generic(key),
        generic(value),
    ))
}

/// `new ProducerRecord(String topic, Integer partition, K key, V value)`:
/// `partition < 0` is Java's `null`. Fails with the translation of Java's
/// `IllegalArgumentException` the constructor throws.
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
/// - `partition` - The partition to which the record should be sent
/// - `key` - The key that will be included in the record
/// - `value` - The record contents
///
/// # Returns
///
/// The new handle, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if Java's constructor rejects
///   the parameters; a negative partition reads as Java's `null`, so this export
///   passes none it rejects
/// - `kafka_common_Error_is_local_illegal_state_error` for a Rust panic caught at the
///   FFI boundary
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `topic` must be a NUL-terminated string and `out_err` a valid slot pointing
/// at null.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_ProducerRecord_destroy`.
/// `key` and `value` stay the caller's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_with_partition_key(
    topic: *const c_char,
    partition: i32,
    key: *const c_void,
    value: *const c_void,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecord_t {
    let result = ProducerRecord::with_partition_key(
        // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`.
        unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) },
        optional_partition(partition),
        generic(key),
        generic(value),
    )
    .map_err(|e| Error::local_illegal_argument(e.message()));
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot, as
    // `deliver` requires.
    unsafe { deliver(result, out_err) }
}

/// `new ProducerRecord(String topic, Integer partition, K key, V value,
/// Iterable<Header> headers)`: the headers are copied, `partition < 0` is
/// Java's `null`.
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
/// - `partition` - The partition to which the record should be sent
/// - `key` - The key that will be included in the record
/// - `value` - The record contents
/// - `headers` - the headers that will be included in the record
///
/// # Returns
///
/// The new handle, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if Java's constructor rejects
///   the parameters; a negative partition reads as Java's `null`, so this export
///   passes none it rejects
/// - `kafka_common_Error_is_local_illegal_state_error` for a Rust panic caught at the
///   FFI boundary
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `topic` must be a NUL-terminated string, `headers` a live handle and
/// `out_err` a valid slot pointing at null.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_ProducerRecord_destroy`.
/// `key` and `value` stay the caller's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_with_partition_key_headers(
    topic: *const c_char,
    partition: i32,
    key: *const c_void,
    value: *const c_void,
    headers: *const kafka_common_header_internals_RecordHeaders_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecord_t {
    let result = ProducerRecord::with_partition_key_headers(
        // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`.
        unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) },
        optional_partition(partition),
        generic(key),
        generic(value),
        // SAFETY: Per this function's `# Safety`, `headers` is a live handle, as
        // `record_headers_ref` requires; the headers are cloned, so the borrow lasts for this
        // expression only.
        unsafe { record_headers_ref(headers, "headers") }.clone(),
    )
    .map_err(|e| Error::local_illegal_argument(e.message()));
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot, as
    // `deliver` requires.
    unsafe { deliver(result, out_err) }
}

/// `new ProducerRecord(String topic, Integer partition, Long timestamp, K
/// key, V value)`: `partition < 0` and `timestamp < 0` are Java's `null`
/// (Java rejects a negative timestamp, so no value is lost).
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
/// - `partition` - The partition to which the record should be sent
/// - `timestamp` - The timestamp of the record, in milliseconds since epoch. If negative, the
///   producer will assign the timestamp using System.currentTimeMillis().
/// - `key` - The key that will be included in the record
/// - `value` - The record contents
///
/// # Returns
///
/// The new handle, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if Java's constructor rejects
///   the parameters; a negative partition or timestamp reads as Java's `null`, so this export
///   passes none it rejects
/// - `kafka_common_Error_is_local_illegal_state_error` for a Rust panic caught at the
///   FFI boundary
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `topic` must be a NUL-terminated string and `out_err` a valid slot pointing
/// at null.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_ProducerRecord_destroy`.
/// `key` and `value` stay the caller's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_with_partition_timestamp_key(
    topic: *const c_char,
    partition: i32,
    timestamp: i64,
    key: *const c_void,
    value: *const c_void,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecord_t {
    let result = ProducerRecord::with_partition_timestamp_key(
        // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
        // `require_str` requires; it is copied into an owned `String`.
        unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) },
        optional_partition(partition),
        optional_timestamp(timestamp),
        generic(key),
        generic(value),
    )
    .map_err(|e| Error::local_illegal_argument(e.message()));
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot,
    // as `deliver` requires.
    unsafe { deliver(result, out_err) }
}

/// Creates a record with a specified timestamp to be sent to a specified topic and partition
///
/// # Parameters
///
/// - `options` - the topic, partition, timestamp, key, value and headers
///
/// # Returns
///
/// The record.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if Java's constructor rejects
///   the parameters
///
/// # Safety
///
/// `options` must be a live handle, which stays the caller's, and `out_err` a valid
/// slot pointing at null. The record is owned by the caller, freed with
/// [`kafka_producer_ProducerRecord_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_with_options(
    options: *const kafka_producer_ProducerRecordOptions_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecord_t {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle, as `options_ref`
    // requires; the options are cloned, so the borrow lasts for this statement only.
    let options = unsafe { options_ref(options, "options") }.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot, as `deliver`
    // requires.
    unsafe {
        deliver(
            ProducerRecord::with_options(options).map_err(|e| Error::local_illegal_argument(e.message())),
            out_err,
        )
    }
}

/// Returns the topic.
///
/// # Returns
///
/// The topic this record is being sent to
///
/// # Safety
///
/// `self_` must be a live handle. The string is borrowed, valid until the handle
/// is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_topic(
    self_: *const kafka_producer_ProducerRecord_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `inner` requires. The
    // string returned points into the handle's `topic_c`, which is never changed and is freed only
    // with the handle, so it is valid until the handle is destroyed, as the rustdoc states.
    unsafe { inner(self_, "self_") }.topic_c.as_ptr()
}

/// `ProducerRecord.headers()`.
///
/// # Returns
///
/// The headers
///
/// # Safety
///
/// `self_` must be a live handle. The view is borrowed, valid until the handle is
/// destroyed, and handed out `const`: only read through it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_headers(
    self_: *const kafka_producer_ProducerRecord_t,
) -> *const kafka_common_header_internals_RecordHeaders_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `inner` requires. The
    // view returned is the handle's boxed `RecordHeadersInner`, whose address is stable and which
    // is freed only with the handle, so it is valid until the handle is destroyed, as the rustdoc
    // states. It is derived from a shared reference and handed out `const`, so C only reads through
    // it: the mutating `Headers_*` functions exclude, by their `# Safety`, a view on a handle the
    // caller received `const`, and `kafka_common_header_internals_RecordHeaders_set_read_only`
    // excludes such a handle.
    &*unsafe { inner(self_, "self_") }.headers as *const RecordHeadersInner
        as *const kafka_common_header_internals_RecordHeaders_t
}

/// Returns the key.
///
/// # Returns
///
/// The key (or `NULL` if no key is specified)
///
/// # Safety
///
/// `self_` must be a live handle. The key is the application's `void *`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_key(
    self_: *const kafka_producer_ProducerRecord_t,
) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `producer_record_ref`
    // requires; the reference is used only within this call.
    generic_ptr(unsafe { producer_record_ref(self_, "self_") }.key())
}

/// `ProducerRecord.value()`.
///
/// # Returns
///
/// The value
///
/// # Safety
///
/// `self_` must be a live handle. The value is the application's `void *`, `NULL`
/// for `null`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_value(
    self_: *const kafka_producer_ProducerRecord_t,
) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `producer_record_ref`
    // requires; the reference is used only within this call.
    generic_ptr(unsafe { producer_record_ref(self_, "self_") }.value())
}

/// Returns the timestamp.
///
/// # Returns
///
/// Milliseconds since epoch, or -1 if none.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_timestamp(self_: *const kafka_producer_ProducerRecord_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `producer_record_ref`
    // requires; the reference is used only within this call.
    unsafe { producer_record_ref(self_, "self_") }.timestamp().unwrap_or(-1)
}

/// Returns the partition.
///
/// # Returns
///
/// The partition to which the record will be sent (or -1 if no partition was specified)
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_partition(self_: *const kafka_producer_ProducerRecord_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `producer_record_ref`
    // requires; the reference is used only within this call.
    unsafe { producer_record_ref(self_, "self_") }.partition().unwrap_or(-1)
}

/// `ProducerRecord.toString()`. Key and value print as the addresses they are.
///
/// # Returns
///
/// The record as a string.
///
/// # Safety
///
/// `self_` must be a live handle. The string is owned by the caller, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_to_string(
    self_: *const kafka_producer_ProducerRecord_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `producer_record_ref`
    // requires; the reference is used only within this call.
    into_c_string(&unsafe { producer_record_ref(self_, "self_") }.to_string())
}

/// Frees an owned handle; null is a no-op. The key and value pointers are the
/// application's and are not freed. A record borrowed from a list Rust
/// returned is freed by that list's `kafka_List_destroy`, never here.
///
/// # Safety
///
/// `self_` must be null or an owned handle not yet destroyed or consumed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecord_destroy(self_: *mut kafka_producer_ProducerRecord_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed or consumed, i.e. the `Box::into_raw` of `box_producer_record`,
        // so `Box::from_raw` reclaims it exactly once; the application's key and value pointers are
        // not freed.
        drop(unsafe { Box::from_raw(self_ as *mut ProducerRecordInner) });
    }
}

// ---------------------------------------------------------------------------
// ProducerRecordOptions / ProducerRecordOptionsBuilder
// ---------------------------------------------------------------------------

/// Opaque handle to a built `ProducerRecordOptions`.
// Rust-only: the `ProducerRecordOptions` struct CLAUDE.md §2 mandates for the
// overloaded constructors; Java has no such class.
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_producer_ProducerRecordOptions_t {
    _private: [u8; 0],
}

/// Opaque handle to a `ProducerRecordOptionsBuilder`.
// Rust-only: builds `ProducerRecordOptions` (CLAUDE.md §2)
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_producer_ProducerRecordOptionsBuilder_t {
    _private: [u8; 0],
}

type GenericOptions = ProducerRecordOptions<GenericValue, GenericValue>;
type GenericBuilder = ProducerRecordOptionsBuilder<GenericValue, GenericValue>;

/// The options behind a handle.
///
/// # Safety
///
/// `options` must be a live handle, kept alive for `'a`.
unsafe fn options_ref<'a>(
    options: *const kafka_producer_ProducerRecordOptions_t,
    param: &'static str,
) -> &'a GenericOptions {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle kept alive for `'a`, i.e.
    // the `Box::into_raw` of a `GenericOptions` in
    // `kafka_producer_ProducerRecordOptionsBuilder_build`, the only constructor. Nothing mutates it
    // after that, so the shared reference is sound.
    unsafe { require_ref::<_, GenericOptions>(options, param) }
}

/// The Rust builder consumes and returns itself on every setter; the C
/// handle keeps it in an `Option` so a setter can take it, apply the call and
/// put it back.
///
/// # Safety
///
/// `builder` must be a live handle that no other call uses at the same time.
unsafe fn with_builder(
    builder: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    f: impl FnOnce(GenericBuilder) -> GenericBuilder,
) {
    // SAFETY: Per this function's `# Safety`, `builder` is a live handle, i.e. the `Box::into_raw`
    // of an `Option<GenericBuilder>` in `kafka_producer_ProducerRecordOptionsBuilder_new`, the only
    // constructor, that no other call uses at the same time, so the exclusive reference, used only
    // within this call, aliases nothing.
    let slot = unsafe { require_mut::<_, Option<GenericBuilder>>(builder, "builder") };
    if let Some(builder) = slot.take() {
        *slot = Some(f(builder));
    }
}

/// `ProducerRecordOptionsBuilder::new()`.
///
/// # Returns
///
/// A new builder.
///
/// # Safety
///
/// The builder is owned by the caller, freed with
/// [`kafka_producer_ProducerRecordOptionsBuilder_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_new() -> *mut kafka_producer_ProducerRecordOptionsBuilder_t
{
    Box::into_raw(Box::new(Some(GenericBuilder::new()))) as *mut kafka_producer_ProducerRecordOptionsBuilder_t
}

/// `set_topic`: mandatory.
///
/// # Parameters
///
/// - `topic` - The topic the record will be appended to
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic cannot be null.") if `topic` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time,
/// and `topic` a NUL-terminated string.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_topic(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    topic: *const c_char,
) {
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`.
    let topic = unsafe { require_str_or(topic, "topic", || Error::local_illegal_argument("Topic cannot be null.")) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe { with_builder(self_, |b| b.set_topic(topic)) };
}

/// `set_partition`.
///
/// # Parameters
///
/// - `partition` - The partition to which the record should be sent; negative is
///   Java's `null`
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_partition(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    partition: i32,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe { with_builder(self_, |b| b.set_partition(optional_partition(partition))) };
}

/// `set_timestamp`.
///
/// # Parameters
///
/// - `timestamp` - The timestamp of the record, in milliseconds since epoch;
///   negative is Java's `null`, the producer then assigning the current time
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_timestamp(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    timestamp: i64,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe { with_builder(self_, |b| b.set_timestamp(optional_timestamp(timestamp))) };
}

/// `set_key`.
///
/// # Parameters
///
/// - `key` - The key that will be included in the record, `NULL` for `null`
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time. The key is the application's `void *`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_key(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    key: *const c_void,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe { with_builder(self_, |b| b.set_key(generic(key))) };
}

/// `set_value`: mandatory.
///
/// # Parameters
///
/// - `value` - The record contents; `NULL` is the `null` value, still set
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time. The value is the application's `void *`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_value(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    value: *const c_void,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe {
        with_builder(self_, |b| {
            b.set_value(
                Some(generic(value))
                    .map(|v| v.unwrap_or(GenericValue::new(std::ptr::null_mut())))
                    .filter(|v| !v.is_null()),
            )
        })
    };
}

/// `set_headers`.
///
/// # Parameters
///
/// - `headers` - the headers that will be included in the record, copied; `NULL`
///   leaves the record with empty headers
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time,
/// and `headers` null or a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_set_headers(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    headers: *const kafka_common_header_internals_RecordHeaders_t,
) {
    // SAFETY: Per this function's `# Safety`, `headers` is non-null here (checked in the closure)
    // and so a live handle, as `record_headers_ref` requires; the headers are cloned, so the borrow
    // lasts for this statement only.
    let headers: Option<RecordHeaders> =
        (!headers.is_null()).then(|| unsafe { record_headers_ref(headers, "headers") }.clone());
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `with_builder` requires.
    unsafe { with_builder(self_, |b| b.set_headers(headers)) };
}

/// `build`: validates the mandatory parameters (`topic`, `value`). The builder is
/// consumed: a second `build` on the same handle fails as if nothing was set.
///
/// # Returns
///
/// The options.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error`, naming the first
///   mandatory parameter that was not set
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time, and
/// `out_err` a valid slot pointing at null. The options are owned by the caller,
/// freed with [`kafka_producer_ProducerRecordOptions_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_build(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_ProducerRecordOptions_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, i.e. the `Box::into_raw` of
    // an `Option<GenericBuilder>` in `kafka_producer_ProducerRecordOptionsBuilder_new`, that no
    // other call uses at the same time, so the exclusive reference, used only within this call,
    // aliases nothing.
    let slot = unsafe { require_mut::<_, Option<GenericBuilder>>(self_, "self_") };
    let builder = slot.take().unwrap_or_else(GenericBuilder::new);
    match builder.build() {
        Ok(options) => Box::into_raw(Box::new(options)) as *mut kafka_producer_ProducerRecordOptions_t,
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => unsafe { fail_with(out_err, error) },
    }
}

/// Frees the builder; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or a handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptionsBuilder_destroy(
    self_: *mut kafka_producer_ProducerRecordOptionsBuilder_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, i.e. the `Box::into_raw` of
        // `kafka_producer_ProducerRecordOptionsBuilder_new`, so `Box::from_raw` reclaims it exactly
        // once.
        drop(unsafe { Box::from_raw(self_ as *mut Option<GenericBuilder>) });
    }
}

/// Frees built options; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or a handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_ProducerRecordOptions_destroy(
    self_: *mut kafka_producer_ProducerRecordOptions_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, i.e. the `Box::into_raw` of
        // `kafka_producer_ProducerRecordOptionsBuilder_build`, so `Box::from_raw` reclaims it
        // exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut GenericOptions) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::header::Headers;
    use crate::ffi::common::header::internals::record_headers::{
        kafka_common_header_internals_RecordHeaders_destroy, kafka_common_header_internals_RecordHeaders_new,
    };
    use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::util::{c_str_to_string, kafka_string_destroy};

    #[test]
    fn constructors_keep_the_pointers_and_map_null_to_minus_one() {
        let topic = CString::new("topic").unwrap();
        let key = 1i32;
        let value = 2i32;
        // SAFETY: Test code: each record is live from its constructor to its single destroy below,
        // the headers view is read only before its record is destroyed, the string is destroyed
        // once after it is read, and `topic`, `key` and `value` outlive every use.
        unsafe {
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
            assert_eq!(c_str_to_string(kafka_producer_ProducerRecord_topic(record)), "topic");
            assert!(kafka_producer_ProducerRecord_key(record).is_null());
            assert_eq!(kafka_producer_ProducerRecord_value(record), &value as *const i32 as *mut c_void);
            assert_eq!(kafka_producer_ProducerRecord_partition(record), -1);
            assert_eq!(kafka_producer_ProducerRecord_timestamp(record), -1);
            let headers = kafka_producer_ProducerRecord_headers(record);
            assert!(record_headers_ref(headers, "headers").to_array().is_empty());
            kafka_producer_ProducerRecord_destroy(record);

            let record = kafka_producer_ProducerRecord_with_key(
                topic.as_ptr(),
                &key as *const i32 as *const c_void,
                std::ptr::null(),
            );
            assert_eq!(kafka_producer_ProducerRecord_key(record), &key as *const i32 as *mut c_void);
            assert!(kafka_producer_ProducerRecord_value(record).is_null());
            kafka_producer_ProducerRecord_destroy(record);

            let mut err = std::ptr::null_mut();
            let out = kafka_producer_ProducerRecord_with_partition_timestamp_key(
                topic.as_ptr(),
                3,
                42,
                std::ptr::null(),
                &value as *const i32 as *const c_void,
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(kafka_producer_ProducerRecord_partition(out), 3);
            assert_eq!(kafka_producer_ProducerRecord_timestamp(out), 42);
            let text = kafka_producer_ProducerRecord_to_string(out);
            let text_s = c_str_to_string(text);
            assert!(text_s.starts_with("ProducerRecord(topic=topic, partition=Some(3)"), "{text_s}");
            kafka_string_destroy(text);
            kafka_producer_ProducerRecord_destroy(out);
            kafka_producer_ProducerRecord_destroy(std::ptr::null_mut());
        }
    }

    #[test]
    fn invalid_arguments_fail_with_javas_message() {
        let topic = CString::new("topic").unwrap();
        let mut err = std::ptr::null_mut();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // each record is live from its constructor to its single destroy below, and `topic` and
        // `empty` outlive every use.
        unsafe {
            let out = kafka_producer_ProducerRecord_with_partition_timestamp_key(
                topic.as_ptr(),
                -1,
                -5,
                std::ptr::null(),
                std::ptr::null(),
                &raw mut err,
            );
            // A negative timestamp is `null` on the C side, so this succeeds...
            assert!(err.is_null());
            kafka_producer_ProducerRecord_destroy(out);

            // ...while a `null` topic is Java's IllegalArgumentException.
            let record =
                ProducerRecord::<GenericValue, GenericValue>::with_partition_key(String::new(), None, None, None);
            assert!(
                record.is_ok(),
                "the Rust side accepts an empty topic; only null is rejected in Java"
            );
            let empty = CString::new("").unwrap();
            let out = kafka_producer_ProducerRecord_with_partition_key(
                empty.as_ptr(),
                -1,
                std::ptr::null(),
                std::ptr::null(),
                &raw mut err,
            );
            assert!(err.is_null());
            kafka_producer_ProducerRecord_destroy(out);
        }
    }

    #[test]
    fn options_builder_validates_and_copies_headers() {
        let topic = CString::new("topic").unwrap();
        let value = 2i32;
        // SAFETY: Test code: `err` is a valid slot pointing at null before each call (reset after
        // the error is destroyed), each builder, options, headers and record handle is live from
        // its constructor to its single destroy below, each error is destroyed once after it is
        // read, the headers view is read only before its record is destroyed, and `topic` and
        // `value` outlive every use.
        unsafe {
            let builder = kafka_producer_ProducerRecordOptionsBuilder_new();
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &raw mut err);
            assert!(!err.is_null());
            assert!(options.is_null());
            assert_eq!(
                c_str_to_string(kafka_common_Error_message(err)),
                "ProducerRecordOptionsBuilder::build: mandatory parameter `topic` was not set"
            );
            kafka_common_Error_destroy(err);
            err = std::ptr::null_mut();
            kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);

            let headers = kafka_common_header_internals_RecordHeaders_new();
            let builder = kafka_producer_ProducerRecordOptionsBuilder_new();
            kafka_producer_ProducerRecordOptionsBuilder_set_topic(builder, topic.as_ptr());
            kafka_producer_ProducerRecordOptionsBuilder_set_partition(builder, 1);
            kafka_producer_ProducerRecordOptionsBuilder_set_timestamp(builder, 7);
            kafka_producer_ProducerRecordOptionsBuilder_set_key(builder, std::ptr::null());
            kafka_producer_ProducerRecordOptionsBuilder_set_value(builder, &value as *const i32 as *const c_void);
            kafka_producer_ProducerRecordOptionsBuilder_set_headers(builder, headers);
            let options = kafka_producer_ProducerRecordOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_ProducerRecordOptionsBuilder_destroy(builder);
            kafka_common_header_internals_RecordHeaders_destroy(headers);

            let record = kafka_producer_ProducerRecord_with_options(options, &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_ProducerRecord_partition(record), 1);
            assert_eq!(kafka_producer_ProducerRecord_timestamp(record), 7);
            assert_eq!(kafka_producer_ProducerRecord_value(record), &value as *const i32 as *mut c_void);

            // The options stay usable: a second record from the same handle.
            let second = kafka_producer_ProducerRecord_with_options(options, &raw mut err);
            assert!(err.is_null());
            kafka_producer_ProducerRecord_destroy(second);
            kafka_producer_ProducerRecordOptions_destroy(options);
            kafka_producer_ProducerRecordOptions_destroy(std::ptr::null_mut());

            assert_eq!(c_str_to_string(kafka_producer_ProducerRecord_topic(record)), "topic");
            assert!(
                record_headers_ref(kafka_producer_ProducerRecord_headers(record), "value")
                    .to_array()
                    .is_empty()
            );
            assert!(kafka_producer_ProducerRecord_key(record).is_null());
            kafka_producer_ProducerRecord_destroy(record);
        }
    }
}
