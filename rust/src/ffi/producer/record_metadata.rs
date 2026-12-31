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

//! `kafka_producer_RecordMetadata_t`:
//! `org.apache.kafka.clients.producer.RecordMetadata` (CLAUDE.md §4).
//!
//! The value behind the `void *` a `kafka_producer_Producer_send` future
//! resolves to: `kafka_common_KafkaFuture_get` hands out a
//! `kafka_producer_RecordMetadata_t *` borrowed from the future, valid until
//! the future is destroyed. The handles a `kafka_producer_Callback_t`
//! receives are borrowed for the callback's duration, and the ones built by
//! [`kafka_producer_RecordMetadata_new`] are the caller's.

use crate::ffi::precondition::require_ref;
use std::ffi::{CStr, c_char};
use std::sync::Arc;
use std::sync::OnceLock;

use crate::common::TopicPartition;
use crate::ffi::common::topic_partition::{kafka_common_TopicPartition_t, topic_partition_ref};
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::FfiValue;
use crate::ffi::util::{interned_c_string, into_c_string};
use crate::producer::RecordMetadata;

/// Opaque handle to a [`RecordMetadata`].
#[repr(C)]
pub struct kafka_producer_RecordMetadata_t {
    _private: [u8; 0],
}

pub(crate) struct RecordMetadataInner {
    metadata: RecordMetadata,
    /// The topic getter's C string, set by its first call: a delivery
    /// callback that does not read the topic allocates none, and one that does
    /// shares the string with the handles read before it on its thread.
    topic_c: OnceLock<Arc<CStr>>,
    /// The opaque of the record it describes
    /// (`kafka_producer_ProducerRecord__set_opaque`), as an address; 0 when
    /// none was set.
    opaque: usize,
}

impl RecordMetadataInner {
    fn new(metadata: RecordMetadata) -> Self {
        Self::with_opaque(metadata, 0)
    }

    /// The metadata of a record sent with `opaque`.
    pub(crate) fn with_opaque(metadata: RecordMetadata, opaque: usize) -> Self {
        Self { metadata, topic_c: OnceLock::new(), opaque }
    }

    /// PROTOTYPE (option A): the values the synchronous delivery callback now
    /// receives directly: (opaque, partition, offset, timestamp, key size, value size).
    pub(crate) fn proto_fields(&self) -> (usize, i32, i64, i64, i32, i32) {
        (
            self.opaque,
            self.metadata.partition(),
            self.metadata.offset(),
            self.metadata.timestamp(),
            self.metadata.serialized_key_size(),
            self.metadata.serialized_value_size(),
        )
    }

    /// The value as a handle borrowed from it, valid while it lives and does
    /// not move.
    pub(crate) fn as_handle(&self) -> *const kafka_producer_RecordMetadata_t {
        std::ptr::from_ref(self).cast()
    }
}

/// Boxes metadata into an owned handle.
pub(crate) fn box_record_metadata(metadata: RecordMetadata) -> *mut kafka_producer_RecordMetadata_t {
    Box::into_raw(Box::new(RecordMetadataInner::new(metadata))) as *mut kafka_producer_RecordMetadata_t
}

/// A record's metadata as the value of its C future, built once per record:
/// the delivery callback borrows the handle for its call and the future hands
/// out the same one, which the last of the two to go frees.
///
/// The handle lives in the value's own allocation ([`FfiValue::owned`]), so a
/// record's metadata costs one allocation. Its accessors read it through the
/// same `RecordMetadataInner` pointer as a boxed handle's. The handle carries
/// `opaque`, the record's own
/// (`kafka_producer_RecordMetadata__opaque`).
pub(crate) fn shared_record_metadata_with_opaque(metadata: RecordMetadata, opaque: usize) -> Arc<FfiValue> {
    FfiValue::owned(RecordMetadataInner::with_opaque(metadata, opaque))
}

/// The metadata behind a handle.
///
/// # Safety
///
/// `metadata` must be a live handle, kept alive for `'a`.
pub(crate) unsafe fn record_metadata_ref<'a>(
    metadata: *const kafka_producer_RecordMetadata_t,
    param: &'static str,
) -> &'a RecordMetadata {
    // SAFETY: Per this function's `# Safety`, `metadata` is a live handle kept alive for `'a`, as
    // `inner` requires; the reference returned borrows the handle's `metadata` field, so it lives
    // as long as the handle does.
    &unsafe { inner(metadata, param) }.metadata
}

/// The `RecordMetadataInner` behind a handle.
///
/// # Safety
///
/// `metadata` must be a live handle, kept alive for `'a`.
unsafe fn inner<'a>(metadata: *const kafka_producer_RecordMetadata_t, param: &'static str) -> &'a RecordMetadataInner {
    // SAFETY: Per this function's `# Safety`, `metadata` is a live handle kept alive for `'a`.
    // Every `kafka_producer_RecordMetadata_t` points at a `RecordMetadataInner`: the
    // `Box::into_raw` of `box_record_metadata` (the caller of `kafka_producer_RecordMetadata_new`
    // owns it) or the payload of the `FfiValue::owned` that `shared_record_metadata_with_opaque` builds (a send
    // future and the delivery callback share it), so the cast targets a live, correctly typed
    // value. Nothing writes a `RecordMetadataInner` after it is built, but for its `OnceLock`, which
    // is `Sync`, so the shared reference is sound.
    unsafe { require_ref::<_, RecordMetadataInner>(metadata, param) }
}

/// Creates a new instance with the provided parameters.
///
/// # Parameters
///
/// - `topic_partition` - the partition
/// - `base_offset` - the batch's base offset
/// - `batch_index` - the record's index in the batch
/// - `timestamp` - the timestamp
/// - `serialized_key_size` - the key size, or -1
/// - `serialized_value_size` - the value size, or -1
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `topic_partition` must be a live handle, which stays the caller's. The metadata
/// is owned by the caller, freed with [`kafka_producer_RecordMetadata_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_new(
    topic_partition: *const kafka_common_TopicPartition_t,
    base_offset: i64,
    batch_index: i32,
    timestamp: i64,
    serialized_key_size: i32,
    serialized_value_size: i32,
) -> *mut kafka_producer_RecordMetadata_t {
    // SAFETY: Per this function's `# Safety`, `topic_partition` is a live handle, as
    // `topic_partition_ref` requires; the topic-partition is cloned before return, so the borrow
    // lasts only this call.
    let topic_partition: TopicPartition = unsafe { topic_partition_ref(topic_partition, "topic_partition") }.clone();
    box_record_metadata(RecordMetadata::new(
        topic_partition,
        base_offset,
        batch_index,
        timestamp,
        serialized_key_size,
        serialized_value_size,
    ))
}

/// Indicates whether the record metadata includes the offset.
///
/// # Returns
///
/// 1 if the offset is included in the metadata, 0 otherwise.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_has_offset(self_: *const kafka_producer_RecordMetadata_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    i8::from(unsafe { record_metadata_ref(self_, "self_") }.has_offset())
}

/// The offset of the record in the topic/partition.
///
/// # Returns
///
/// the offset of the record, or -1 if `kafka_producer_RecordMetadata_has_offset` returns 0.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_offset(self_: *const kafka_producer_RecordMetadata_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    unsafe { record_metadata_ref(self_, "self_") }.offset()
}

/// Indicates whether the record metadata includes the timestamp.
///
/// # Returns
///
/// 1 if a valid timestamp exists, 0 otherwise.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_has_timestamp(
    self_: *const kafka_producer_RecordMetadata_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    i8::from(unsafe { record_metadata_ref(self_, "self_") }.has_timestamp())
}

/// The timestamp of the record in the topic/partition.
///
/// # Returns
///
/// the timestamp of the record, or -1 if `kafka_producer_RecordMetadata_has_timestamp` returns 0.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_timestamp(self_: *const kafka_producer_RecordMetadata_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    unsafe { record_metadata_ref(self_, "self_") }.timestamp()
}

/// Returns the size of the serialized, uncompressed key in bytes. If key is null, the
/// returned size is -1.
///
/// # Returns
///
/// The size of the serialized, uncompressed key in bytes. If key is null, the
/// returned size is -1.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_serialized_key_size(
    self_: *const kafka_producer_RecordMetadata_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    unsafe { record_metadata_ref(self_, "self_") }.serialized_key_size()
}

/// Returns the size of the serialized, uncompressed value in bytes. If value is null, the
/// returned size is -1.
///
/// # Returns
///
/// The size of the serialized, uncompressed value in bytes. If value is null, the
/// returned size is -1.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_serialized_value_size(
    self_: *const kafka_producer_RecordMetadata_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    unsafe { record_metadata_ref(self_, "self_") }.serialized_value_size()
}

/// Returns the topic the record was appended to
///
/// # Returns
///
/// The topic the record was appended to
///
/// # Safety
///
/// `self_` must be a live handle. The string is borrowed, valid until the handle is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_topic(
    self_: *const kafka_producer_RecordMetadata_t,
) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `inner` requires. The
    // pointer returned points into the handle's `topic_c`, set once and neither moved nor written
    // after while the handle lives, so it stays valid until the handle is freed, as the rustdoc
    // states.
    let inner = unsafe { inner(self_, "self_") };
    inner.topic_c.get_or_init(|| interned_c_string(inner.metadata.topic())).as_ptr()
}

/// Returns the partition the record was sent to
///
/// # Returns
///
/// The partition the record was sent to
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_partition(self_: *const kafka_producer_RecordMetadata_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call.
    unsafe { record_metadata_ref(self_, "self_") }.partition()
}

/// The opaque of the record this metadata describes, as
/// `kafka_producer_ProducerRecord__set_opaque` set it on the record before it
/// was sent. No Java counterpart: a Java callback captures its record's
/// context, while one C callback serves many records and reads it here.
///
/// # Returns
///
/// The record's opaque, `NULL` when none was set.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata__opaque(
    self_: *const kafka_producer_RecordMetadata_t,
) -> *mut std::ffi::c_void {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `inner` requires; the
    // reference is used only within this call.
    unsafe { inner(self_, "self_") }.opaque as *mut std::ffi::c_void
}

/// `RecordMetadata.toString()`.
///
/// # Returns
///
/// The metadata as a string.
///
/// # Safety
///
/// `self_` must be a live handle. The string is owned by the caller, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_to_string(
    self_: *const kafka_producer_RecordMetadata_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `record_metadata_ref`
    // requires; the reference is used only within this call, and the text is copied into an owned
    // string.
    into_c_string(&unsafe { record_metadata_ref(self_, "self_") }.to_string())
}

/// Frees an owned handle, such as one from
/// [`kafka_producer_RecordMetadata_new`]; null is a no-op. A handle borrowed
/// from a future or handed to a `kafka_producer_Callback_t` is never passed
/// here.
///
/// # Safety
///
/// `self_` must be null or an owned handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_RecordMetadata_destroy(self_: *mut kafka_producer_RecordMetadata_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an
        // owned handle not yet destroyed. The only owned handles are those of
        // `kafka_producer_RecordMetadata_new`, each the `Box::into_raw` of `box_record_metadata`,
        // so `Box::from_raw` reclaims it exactly once. A handle borrowed from a future or a
        // delivery callback (an `FfiValue` payload, freed with its value) is never passed here, as
        // the rustdoc states.
        drop(unsafe { Box::from_raw(self_ as *mut RecordMetadataInner) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::common::topic_partition::{box_topic_partition, kafka_common_TopicPartition_destroy};
    use crate::ffi::util::{c_str_to_string, kafka_string_destroy};

    #[test]
    fn getters_mirror_the_rust_value() {
        let tp = box_topic_partition(TopicPartition::new("topic", 2));
        // SAFETY: Test code: `tp` is an owned handle from `box_topic_partition`, destroyed once at
        // the end; each metadata handle comes from `kafka_producer_RecordMetadata_new` and is
        // destroyed once after its last use, the borrowed topic is read while its handle lives, the
        // string from `to_string` is destroyed once, and destroying null is a no-op.
        unsafe {
            let metadata = kafka_producer_RecordMetadata_new(tp, 100, 3, 1_700_000_000_000, 4, 8);
            assert_eq!(kafka_producer_RecordMetadata_has_offset(metadata), 1);
            assert_eq!(kafka_producer_RecordMetadata_offset(metadata), 103);
            assert_eq!(kafka_producer_RecordMetadata_has_timestamp(metadata), 1);
            assert_eq!(kafka_producer_RecordMetadata_timestamp(metadata), 1_700_000_000_000);
            assert_eq!(kafka_producer_RecordMetadata_serialized_key_size(metadata), 4);
            assert_eq!(kafka_producer_RecordMetadata_serialized_value_size(metadata), 8);
            assert_eq!(c_str_to_string(kafka_producer_RecordMetadata_topic(metadata)), "topic");
            assert_eq!(kafka_producer_RecordMetadata_partition(metadata), 2);
            let text = kafka_producer_RecordMetadata_to_string(metadata);
            assert_eq!(c_str_to_string(text), "topic-2@103");
            kafka_string_destroy(text);
            kafka_producer_RecordMetadata_destroy(metadata);

            // Unknown offset and timestamp: the batch index is ignored, as in Java.
            let unknown = kafka_producer_RecordMetadata_new(tp, -1, 3, -1, -1, -1);
            assert_eq!(kafka_producer_RecordMetadata_has_offset(unknown), 0);
            assert_eq!(kafka_producer_RecordMetadata_offset(unknown), -1);
            assert_eq!(kafka_producer_RecordMetadata_has_timestamp(unknown), 0);
            kafka_producer_RecordMetadata_destroy(unknown);
            kafka_producer_RecordMetadata_destroy(std::ptr::null_mut());
            kafka_common_TopicPartition_destroy(tp);
        }
    }

    #[test]
    fn topic_strings_are_shared_on_one_thread_and_outlive_a_switch() {
        let a = box_topic_partition(TopicPartition::new("topic-a", 0));
        let b = box_topic_partition(TopicPartition::new("topic-b", 0));
        // SAFETY: Test code: `a` and `b` are owned handles destroyed once at the end; each
        // metadata handle is destroyed once after its last use, and each borrowed topic is read
        // while its handle lives.
        unsafe {
            let first = kafka_producer_RecordMetadata_new(a, 1, 0, -1, -1, -1);
            let second = kafka_producer_RecordMetadata_new(a, 2, 0, -1, -1, -1);
            let other = kafka_producer_RecordMetadata_new(b, 3, 0, -1, -1, -1);
            let first_topic = kafka_producer_RecordMetadata_topic(first);
            assert_eq!(kafka_producer_RecordMetadata_topic(second), first_topic, "one string per topic");
            assert_eq!(c_str_to_string(kafka_producer_RecordMetadata_topic(other)), "topic-b");
            // The cache moved on to topic-b; first's string is its own handle's to keep.
            assert_eq!(c_str_to_string(first_topic), "topic-a");
            kafka_producer_RecordMetadata_destroy(second);
            assert_eq!(c_str_to_string(kafka_producer_RecordMetadata_topic(first)), "topic-a");
            kafka_producer_RecordMetadata_destroy(first);
            kafka_producer_RecordMetadata_destroy(other);
            kafka_common_TopicPartition_destroy(a);
            kafka_common_TopicPartition_destroy(b);
        }
    }
}
