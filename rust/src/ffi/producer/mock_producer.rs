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

//! `kafka_producer_MockProducer_t`:
//! `org.apache.kafka.clients.producer.MockProducer<K, V>` (CLAUDE.md §4),
//! with the `MockProducerOptions` / `MockProducerOptionsBuilder` pair that
//! stands for the five-parameter constructor (§2).
//!
//! The class handle has the same shape as `kafka_producer_KafkaProducer_t`
//! (see the module docs of [`crate::ffi::producer`]) and its `Producer`
//! methods are reached through [`kafka_producer_MockProducer__as_Producer`];
//! the functions declared here are the mock's own inspection and control
//! methods. Without serializers the key and value `void *` are kept as they
//! are: the mock never reads them, and `history` returns records carrying the
//! same pointers.

use crate::ffi::client_gate::ClientGate;
use crate::ffi::precondition::{self, require_mut, require_ref};
use std::collections::HashMap;
use std::ffi::c_void;
use std::sync::Arc;

use crate::common::{Cluster, TopicPartition};
use crate::consumer::OffsetAndMetadata;
use crate::ffi::common::cluster::{cluster_ref, kafka_common_Cluster_t};
use crate::ffi::common::deliver_unit;
use crate::ffi::common::fail_with;
use crate::ffi::common::metric_name::{kafka_common_MetricName_t, metric_name_ref};
use crate::ffi::common::metrics::kafka_metric::{kafka_common_metrics_KafkaMetric_t, kafka_metric_ref};
use crate::ffi::common::serialization::serializer::{
    SerializerInner, kafka_common_serialization_Serializer_t, take_serializer,
};
use crate::ffi::common::topic_partition::{
    box_topic_partition, kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_t, topic_partition_ref,
};
use crate::ffi::common::{kafka_common_Error_t, take_error};
use crate::ffi::consumer::{
    box_offset_and_metadata, kafka_consumer_OffsetAndMetadata_destroy, kafka_consumer_OffsetAndMetadata_t,
};
use crate::ffi::ffi_guard;
use crate::ffi::producer::kafka_producer::ArcSerializer;
use crate::ffi::producer::partitioner::{
    SharedPartitioner, SharedPartitionerAdapter, kafka_producer_Partitioner_t, partitioner_is_c, take_partitioner,
};
use crate::ffi::producer::producer_record::{box_producer_record, kafka_producer_ProducerRecord_destroy};
use crate::ffi::producer::{ProducerHandle, kafka_producer_Producer_t};
use crate::ffi::util::{
    GenericValue, box_list, box_map, box_string_keyed_map, kafka_List_t, kafka_Map_destroy, kafka_Map_t,
};
use crate::producer::{MockProducer, MockProducerOptions, MockProducerOptionsBuilder};

/// Opaque handle to a [`MockProducer`] over `void *` key and value.
#[repr(C)]
pub struct kafka_producer_MockProducer_t {
    _private: [u8; 0],
}

/// Opaque handle to built `MockProducerOptions`.
// Rust-only: the `MockProducerOptions` struct CLAUDE.md §2 mandates for the
// overloaded constructors; Java has no such class.
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_producer_MockProducerOptions_t {
    _private: [u8; 0],
}

/// Opaque handle to a `MockProducerOptionsBuilder`.
// Rust-only: builds `MockProducerOptions` (CLAUDE.md §2)
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_producer_MockProducerOptionsBuilder_t {
    _private: [u8; 0],
}

type Handle = ProducerHandle<MockProducer<GenericValue, GenericValue>>;
type GenericOptions = MockProducerOptions<GenericValue, GenericValue>;

/// The pieces of a built options value. The Rust options own boxed
/// partitioner and serializers and are consumed by `MockProducer::with_options`,
/// while the C handle is borrowed by `kafka_producer_MockProducer_with_options`;
/// the handle therefore keeps shareable pieces and rebuilds the Rust value for
/// every producer created from it.
struct OptionsInner {
    cluster: Cluster,
    auto_complete: bool,
    partitioner: Option<Arc<SharedPartitioner>>,
    /// Whether `partitioner` is a C implementation ([`partitioner_is_c`]).
    partitioner_is_c: bool,
    key_serializer: Option<Arc<SerializerInner>>,
    value_serializer: Option<Arc<SerializerInner>>,
}

impl OptionsInner {
    /// The options of one producer, whose gate is `gate` (see
    /// [`ProducerHandle::new`]).
    fn build(&self, gate: &Arc<ClientGate>) -> GenericOptions {
        MockProducerOptions {
            cluster: self.cluster.clone(),
            auto_complete: self.auto_complete,
            partitioner: self.partitioner.as_ref().map(|p| {
                Box::new(SharedPartitionerAdapter::for_producer(p, self.partitioner_is_c, gate))
                    as Box<dyn crate::producer::Partitioner<GenericValue, GenericValue>>
            }),
            key_serializer: self.key_serializer.as_ref().map(|s| {
                Box::new(ArcSerializer::for_producer(s, gate))
                    as Box<dyn crate::common::serialization::DynSerializer<GenericValue>>
            }),
            value_serializer: self.value_serializer.as_ref().map(|s| {
                Box::new(ArcSerializer::for_producer(s, gate))
                    as Box<dyn crate::common::serialization::DynSerializer<GenericValue>>
            }),
        }
    }
}

/// The builder's state: what the Rust builder holds, with the shareable
/// pieces the C handles hand in.
#[derive(Default)]
struct BuilderInner {
    cluster: Option<Cluster>,
    auto_complete: Option<bool>,
    partitioner: Option<Arc<SharedPartitioner>>,
    partitioner_is_c: bool,
    key_serializer: Option<Arc<SerializerInner>>,
    value_serializer: Option<Arc<SerializerInner>>,
}

/// The class state behind a handle.
///
/// # Safety
///
/// `self_` must be a live handle, kept alive for `'a`.
unsafe fn handle<'a>(self_: *const kafka_producer_MockProducer_t, param: &'static str) -> &'a Handle {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle kept alive for `'a`, i.e.
    // the `Box::into_raw` of a `Handle` in `box_mock`, the only constructor. `Handle` is only ever
    // shared (`kafka_producer_MockProducer_destroy` takes it back by `Box::from_raw`), so the
    // shared reference is sound.
    unsafe { require_ref::<_, Handle>(self_, param) }
}

/// The mock behind a handle.
///
/// # Safety
///
/// `self_` must be a live handle, kept alive for `'a`.
unsafe fn mock<'a>(
    self_: *const kafka_producer_MockProducer_t,
    param: &'static str,
) -> &'a MockProducer<GenericValue, GenericValue> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle kept alive for `'a`, as
    // `handle` requires; the producer returned is a field of that handle, so it lives as long.
    unsafe { handle(self_, param) }.producer()
}

/// The mock behind a handle, owned, so a test can read it after a callback
/// destroyed the handle.
///
/// # Safety
///
/// `self_` must be a live handle.
#[cfg(test)]
pub(crate) unsafe fn mock_arc(
    self_: *const kafka_producer_MockProducer_t,
) -> Arc<MockProducer<GenericValue, GenericValue>> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `handle` requires; the
    // reference is used only to clone the `Arc`, within this statement.
    unsafe { handle(self_, "self_") }.producer_arc()
}

/// Boxes the mock in its class handle; `tries_send_inline` is false when a
/// serializer is a C implementation (see [`ProducerHandle::new`]).
fn box_mock(
    producer: MockProducer<GenericValue, GenericValue>,
    tries_send_inline: bool,
    gate: Arc<ClientGate>,
) -> *mut kafka_producer_MockProducer_t {
    let handle: Box<Handle> = ProducerHandle::new(|| Ok(producer), false, tries_send_inline, false, gate)
        .expect("the mock constructor cannot fail");
    Box::into_raw(handle) as *mut kafka_producer_MockProducer_t
}

// ---------------------------------------------------------------------------
// Constructors and the view
// ---------------------------------------------------------------------------

/// `new MockProducer(boolean autoComplete, Serializer, Serializer)` without
/// serializers.
///
/// # Parameters
///
/// - `auto_complete` - If true automatically complete all requests successfully and execute the
///   callback. Otherwise the user must call `complete_next` or `error_next` after
///   send() to complete the call and unblock the Future<RecordMetadata> that is returned.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with [`kafka_producer_MockProducer_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_producer_MockProducer_with_auto_complete(
    auto_complete: i8,
) -> *mut kafka_producer_MockProducer_t {
    box_mock(MockProducer::with_auto_complete(auto_complete != 0), true, Arc::default())
}

/// `new MockProducer(Cluster, boolean autoComplete, Serializer, Serializer)`
/// without serializers; the cluster is copied.
///
/// # Parameters
///
/// - `cluster` - The cluster holding metadata for this producer
/// - `auto_complete` - If true automatically complete all requests successfully and execute the
///   callback. Otherwise the user must call `complete_next` or `error_next` after
///   send() to complete the call and unblock the Future<RecordMetadata> that is returned.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `cluster` must be a live handle.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_MockProducer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_with_cluster_auto_complete(
    cluster: *const kafka_common_Cluster_t,
    auto_complete: i8,
) -> *mut kafka_producer_MockProducer_t {
    box_mock(
        MockProducer::with_cluster_auto_complete(
            // SAFETY: Per this function's `# Safety`, `cluster` is a live handle, as `cluster_ref`
            // requires; the cluster is cloned, so the reference is used only within this call.
            unsafe { cluster_ref(cluster, "cluster") }.clone(),
            auto_complete != 0,
        ),
        true,
        Arc::default(),
    )
}

/// `MockProducer::with_options`: the five-parameter constructor.
///
/// # Parameters
///
/// - `options` - the constructor's parameters
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `options` must be a live handle, which stays the caller's.
///
/// The returned handle is owned by the caller, freed with `kafka_producer_MockProducer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_with_options(
    options: *const kafka_producer_MockProducerOptions_t,
) -> *mut kafka_producer_MockProducer_t {
    // SAFETY: Per this function's `# Safety`, `options` is a live handle, i.e. the
    // `Box::into_raw` of an `OptionsInner` in `kafka_producer_MockProducerOptionsBuilder_build`,
    // the only constructor; it is never mutated after that, so the shared reference, used only
    // within this call, is sound.
    let options = unsafe { require_ref::<_, OptionsInner>(options, "options") };
    let has_c_serializer = options.key_serializer.iter().chain(&options.value_serializer).any(|s| s.is_c());
    let gate = Arc::new(ClientGate::new());
    box_mock(MockProducer::with_options(options.build(&gate)), !has_c_serializer, gate)
}

/// The class as a `Producer`.
///
/// # Returns
///
/// The `Producer` view of the class.
///
/// # Safety
///
/// `self_` must be a live handle. The view is borrowed, valid until the class
/// handle is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer__as_Producer(
    self_: *const kafka_producer_MockProducer_t,
) -> *const kafka_producer_Producer_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `handle` requires; the
    // view returned is the address of the handle's `client` field, so it is valid until the class
    // handle is destroyed, as the rustdoc states.
    unsafe { handle(self_, "self_") }.as_producer()
}

/// Frees the handle; `NULL` is a no-op. Every `__as_Producer` view of it is
/// invalid afterwards.
///
/// It never blocks and never runs a callback: a delivery callback the
/// producer has not called yet never fires (the header preamble, on
/// `_destroy`), so a caller that wants them calls `close` first. Nothing may
/// be called on the handle afterwards. Its C
/// serializers and partitioner are not called any more. The futures
/// handed out stay valid (see the module docs, "Destroy").
///
/// # Panics
///
/// - `LocalIllegalStateError` if the calling thread is inside a call on the same producer: a
///   callback or another function of the caller that the producer runs on that thread (a C
///   serializer or partitioner), or any other function called on its handle; or if one of the
///   caller's functions (a delivery callback, a C serializer or partitioner) runs on one of
///   the producer's threads. `_destroy` does not wait, and the handle stays valid, to be destroyed
///   once that call or function returned. Once `_destroy` returned, none of the caller's functions
///   runs on a producer thread and none starts.
/// - `LocalIllegalStateError`, from the `_err` twin only, while the client still owes callbacks of
///   its callback queue (the bindings header's preamble, on `_destroy_err`): the handle stays
///   valid, to be destroyed once they ran. `_destroy` itself drops them.
///
/// # Safety
///
/// `self_` must be null or a handle not yet destroyed, which no call on another
/// thread uses at the same time (one on the calling thread makes the destroy
/// fail, see `# Panics`).
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_destroy(self_: *mut kafka_producer_MockProducer_t) {
    if !self_.is_null() {
        // SAFETY: Per this function's `# Safety`, `self_` (non-null, checked above) is a handle not
        // yet destroyed, alive for this statement, as `handle` requires.
        if let Err(error) = unsafe { handle(self_, "self_") }.release("kafka_producer_MockProducer_destroy") {
            // The calling thread is inside a call, callback or C function of the
            // client, or a C function of the caller's runs on one of the client's
            // threads: a type precondition, reported without waiting; the handle
            // stays valid.
            precondition::fail(error);
        }
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, i.e. the `Box::into_raw` of `box_mock`, so `Box::from_raw` reclaims it
        // exactly once; its `__as_Producer` views, addresses inside it, go with it.
        unsafe { Box::from_raw(self_ as *mut Handle) }.destroy();
    }
}

// ---------------------------------------------------------------------------
// Inspection
// ---------------------------------------------------------------------------

fn record_list(records: Vec<crate::producer::ProducerRecord<GenericValue, GenericValue>>) -> *mut kafka_List_t {
    let elements = records
        .into_iter()
        .map(|record| box_producer_record(record) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_record))
}

/// Frees a record handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned record handle not yet destroyed.
unsafe fn destroy_record(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned record handle not yet
    // destroyed, which is what `kafka_producer_ProducerRecord_destroy` requires.
    unsafe { kafka_producer_ProducerRecord_destroy(element as *mut _) }
}

/// A `Map<TopicPartition, OffsetAndMetadata>` as an owned `kafka_Map_t` of
/// owned `kafka_common_TopicPartition_t *` to owned
/// `kafka_consumer_OffsetAndMetadata_t *`, `kafka_Map_get` comparing
/// partitions by value.
fn offsets_map(offsets: HashMap<TopicPartition, OffsetAndMetadata>) -> *mut kafka_Map_t {
    let mut offsets: Vec<_> = offsets.into_iter().collect();
    offsets.sort_by(|(a, _), (b, _)| a.topic().cmp(b.topic()).then(a.partition().cmp(&b.partition())));
    let entries = offsets
        .into_iter()
        .map(|(tp, oam)| {
            (
                box_topic_partition(tp) as *mut c_void,
                box_offset_and_metadata(oam) as *mut c_void,
            )
        })
        .collect();
    box_map(
        entries,
        Some(destroy_topic_partition),
        Some(destroy_offset_and_metadata),
        Some(topic_partition_eq),
    )
}

/// Frees a topic-partition handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned topic-partition handle not yet destroyed.
unsafe fn destroy_topic_partition(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned topic-partition handle not yet
    // destroyed, which is what `kafka_common_TopicPartition_destroy` requires.
    unsafe { kafka_common_TopicPartition_destroy(element as *mut kafka_common_TopicPartition_t) }
}

/// Frees an offset-and-metadata handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned offset-and-metadata handle not yet destroyed.
unsafe fn destroy_offset_and_metadata(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned offset-and-metadata handle not
    // yet destroyed, which is what `kafka_consumer_OffsetAndMetadata_destroy` requires.
    unsafe { kafka_consumer_OffsetAndMetadata_destroy(element as *mut kafka_consumer_OffsetAndMetadata_t) }
}

/// Compares two `kafka_common_TopicPartition_t *` keys for `kafka_Map_get`.
///
/// # Safety
///
/// Both must be valid topic-partition handles.
unsafe fn topic_partition_eq(a: *mut c_void, b: *mut c_void) -> bool {
    // SAFETY: Per this function's `# Safety`, `a` and `b` are valid topic-partition handles, as
    // `topic_partition_ref` requires; both references are used only within this call.
    unsafe { topic_partition_ref(a as *const _, "a") == topic_partition_ref(b as *const _, "b") }
}

/// A `Map<String, Map<TopicPartition, OffsetAndMetadata>>` as an owned
/// string-keyed `kafka_Map_t` of owned [`offsets_map`]s.
fn group_offsets_map(groups: HashMap<String, HashMap<TopicPartition, OffsetAndMetadata>>) -> *mut kafka_Map_t {
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|(a, _), (b, _)| a.cmp(b));
    box_string_keyed_map(
        groups
            .into_iter()
            .map(|(group, offsets)| (group, offsets_map(offsets) as *mut c_void)),
        Some(destroy_map),
    )
}

/// Frees a map handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned map handle not yet destroyed.
unsafe fn destroy_map(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned map handle not yet destroyed,
    // which is what `kafka_Map_destroy` requires.
    unsafe { kafka_Map_destroy(element as *mut kafka_Map_t) }
}

/// Get the list of sent records since the last call to `clear`.
///
/// # Returns
///
/// The sent records.
///
/// # Safety
///
/// `self_` must be a live handle. The returned list of
/// `kafka_producer_ProducerRecord_t *` and its records are owned by the caller.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_history(
    self_: *const kafka_producer_MockProducer_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    record_list(unsafe { mock(self_, "self_") }.history())
}

/// `MockProducer.uncommittedRecords()`: a `kafka_List_t` of
/// `kafka_producer_ProducerRecord_t *`.
///
/// # Returns
///
/// A list of uncommitted producer records
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// records; their keys and values stay the application's.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_uncommitted_records(
    self_: *const kafka_producer_MockProducer_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    record_list(unsafe { mock(self_, "self_") }.uncommitted_records())
}

/// Get the list of committed consumer group offsets since the last call to `clear`.
///
/// # Returns
///
/// The committed offsets, one map per commit.
///
/// # Safety
///
/// `self_` must be a live handle. The returned list, owned by the caller, holds
/// owned `kafka_Map_t *`, each a `char *` group id to an owned `kafka_Map_t *` of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_consumer_group_offsets_history(
    self_: *const kafka_producer_MockProducer_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    let elements = unsafe { mock(self_, "self_") }
        .consumer_group_offsets_history()
        .into_iter()
        .map(|groups| group_offsets_map(groups) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_map))
}

/// `MockProducer.uncommittedOffsets()`: a `kafka_Map_t` of `char *` group id
/// to a `kafka_Map_t *` of `kafka_common_TopicPartition_t *` to
/// `kafka_consumer_OffsetAndMetadata_t *`.
///
/// # Returns
///
/// A map of consumer group IDs to their uncommitted offsets
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and the inner maps with their keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_uncommitted_offsets(
    self_: *const kafka_producer_MockProducer_t,
) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    group_offsets_map(unsafe { mock(self_, "self_") }.uncommitted_offsets())
}

// ---------------------------------------------------------------------------
// Control
// ---------------------------------------------------------------------------

/// `MockProducer.clear()`.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_clear(self_: *const kafka_producer_MockProducer_t) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    unsafe { mock(self_, "self_") }.clear();
}

/// Complete the earliest uncompleted call successfully.
///
/// # Returns
///
/// 1 if there was an uncompleted call to complete, 0 otherwise
///
/// # Errors
///
/// What the record's synchronous callback stored in its `out_err`, as Java's
/// `completeNext()` throws what the callback throws: the record's future is
/// then never completed.
///
/// # Translation notes
///
/// Synchronous callbacks run during it.
///
/// # Safety
///
/// `self_` must be a live handle, `out_err` a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_complete_next(
    self_: *const kafka_producer_MockProducer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i8 {
    // The mock never fails it: `out_err` is written only by the guard, with the error a
    // synchronous callback stored (`CallbackThrow`).
    let _ = out_err;
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.complete_next())
}

/// Complete the earliest uncompleted call with the given error.
///
/// # Parameters
///
/// - `error` - the error, or `NULL` to complete successfully
///
/// # Returns
///
/// 1 if there was an uncompleted call to complete
///
/// # Errors
///
/// What the record's synchronous callback stored in its `out_err`, as Java's
/// `errorNext()` throws what the callback throws: the record's future is then
/// never completed.
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock. `out_err` must be a valid
/// slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_error_next(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i8 {
    // As in `complete_next`: only the guard writes `out_err`.
    let _ = out_err;
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    let mock = unsafe { mock(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `error` is null or an owned error handle not yet
    // destroyed, as `take_error` requires; its ownership moves to the mock, as the rustdoc states,
    // so this is its final use by the caller.
    i8::from(match unsafe { take_error(error) } {
        Some(error) => mock.error_next(error),
        None => mock.complete_next(),
    })
}

/// `MockProducer.fenceProducer()`.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the mock is closed or not initialized
///   for transactions
/// - `kafka_common_Error_is_producer_fenced_error` if it is already fenced
///
/// # Safety
///
/// `self_` must be a live handle. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_fence_producer(
    self_: *const kafka_producer_MockProducer_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    let result = unsafe { mock(self_, "self_") }.fence_producer();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// `MockProducer.transactionInitialized()`.
///
/// # Returns
///
/// `true` if transactions have been initialized, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_transaction_initialized(
    self_: *const kafka_producer_MockProducer_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.transaction_initialized())
}

/// `MockProducer.transactionInFlight()`.
///
/// # Returns
///
/// `true` if a transaction is in progress, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_transaction_in_flight(
    self_: *const kafka_producer_MockProducer_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.transaction_in_flight())
}

/// `MockProducer.transactionCommitted()`.
///
/// # Returns
///
/// `true` if the transaction was committed, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_transaction_committed(
    self_: *const kafka_producer_MockProducer_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.transaction_committed())
}

/// `MockProducer.transactionAborted()`.
///
/// # Returns
///
/// `true` if the transaction was aborted, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_transaction_aborted(
    self_: *const kafka_producer_MockProducer_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.transaction_aborted())
}

/// `MockProducer.sentOffsets()`.
///
/// # Returns
///
/// `true` if offsets were sent in the current transaction, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_sent_offsets(self_: *const kafka_producer_MockProducer_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.sent_offsets())
}

/// `MockProducer.closed()`.
///
/// # Returns
///
/// `true` if the producer has been closed, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_closed(self_: *const kafka_producer_MockProducer_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.closed())
}

/// `MockProducer.flushed()`.
///
/// # Returns
///
/// `true` if there are no pending completions, `false` otherwise
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_flushed(self_: *const kafka_producer_MockProducer_t) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    i8::from(unsafe { mock(self_, "self_") }.flushed())
}

/// `MockProducer.commitCount()`.
///
/// # Returns
///
/// The commit count
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_commit_count(self_: *const kafka_producer_MockProducer_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    unsafe { mock(self_, "self_") }.commit_count()
}

/// The error to throw when `send` or `send_with_callback` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_send_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_send_error(unsafe { take_error(error) });
}

/// The error to throw when `flush` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_flush_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_flush_error(unsafe { take_error(error) });
}

/// The error to throw when `partitions_for` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_partitions_for_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_partitions_for_error(unsafe { take_error(error) });
}

/// The error to throw when `close` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_close_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_close_error(unsafe { take_error(error) });
}

/// The error to throw when `init_transactions` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_init_transaction_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_init_transaction_error(unsafe { take_error(error) });
}

/// The error to throw when `begin_transaction` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_begin_transaction_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_begin_transaction_error(unsafe { take_error(error) });
}

/// The error to throw when `send_offsets_to_transaction` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_send_offsets_to_transaction_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_send_offsets_to_transaction_error(unsafe { take_error(error) });
}

/// The error to throw when `commit_transaction` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_commit_transaction_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_commit_transaction_error(unsafe { take_error(error) });
}

/// The error to throw when `abort_transaction` is called.
///
/// # Parameters
///
/// - `error` - `NULL` clears it
///
/// # Safety
///
/// `self_` must be a live handle and `error` null or an owned error not yet
/// destroyed, whose ownership moves to the mock.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_abort_transaction_error(
    self_: *const kafka_producer_MockProducer_t,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires, and
    // `error` null or an owned error handle not yet destroyed, as `take_error` requires; its
    // ownership moves to the mock, as the rustdoc states, so this is its final use by the caller.
    unsafe { mock(self_, "self_") }.set_abort_transaction_error(unsafe { take_error(error) });
}

/// Set a mock metric for testing purpose
///
/// # Parameters
///
/// - `name` - its name
/// - `metric` - the metric
///
/// # Safety
///
/// `self_`, `name` and `metric` must be live handles. `name` and `metric` stay the
/// caller's: the mock keeps a copy of the name and shares the metric's value.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducer_set_mock_metrics(
    self_: *const kafka_producer_MockProducer_t,
    name: *const kafka_common_MetricName_t,
    metric: *const kafka_common_metrics_KafkaMetric_t,
) {
    // SAFETY: Per this function's `# Safety`, `name` is a live handle, as `metric_name_ref`
    // requires; the name is cloned, so the reference is used only within this statement.
    let name = unsafe { metric_name_ref(name, "name") }.clone();
    // SAFETY: Per this function's `# Safety`, `metric` is a live handle, as `kafka_metric_ref`
    // requires; the `Arc` is cloned, so the reference is used only within this statement.
    let metric = Arc::clone(unsafe { kafka_metric_ref(metric, "metric") });
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `mock` requires; the
    // reference is used only within this call.
    unsafe { mock(self_, "self_") }.set_mock_metrics(name, metric);
}

// ---------------------------------------------------------------------------
// MockProducerOptions / MockProducerOptionsBuilder
// ---------------------------------------------------------------------------

/// The builder state behind a handle.
///
/// # Safety
///
/// `self_` must be a live handle, kept alive for `'a`, that no other call
/// uses during `'a`.
unsafe fn builder<'a>(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    param: &'static str,
) -> &'a mut BuilderInner {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle kept alive for `'a`, i.e.
    // the `Box::into_raw` of a `BuilderInner` in `kafka_producer_MockProducerOptionsBuilder_new`,
    // the only constructor, that no other call uses for `'a`, so the exclusive reference aliases
    // nothing.
    unsafe { require_mut::<_, BuilderInner>(self_, param) }
}

/// `MockProducerOptionsBuilder::new()`.
///
/// # Returns
///
/// A new builder.
///
/// # Safety
///
/// The builder is owned by the caller, freed with
/// [`kafka_producer_MockProducerOptionsBuilder_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_producer_MockProducerOptionsBuilder_new() -> *mut kafka_producer_MockProducerOptionsBuilder_t {
    Box::into_raw(Box::new(BuilderInner::default())) as *mut kafka_producer_MockProducerOptionsBuilder_t
}

/// `set_cluster`.
///
/// # Parameters
///
/// - `cluster` - the cluster, copied; unset means `Cluster.empty()`
///
/// # Safety
///
/// `self_` and `cluster` must be live handles, and no other call may use
/// `self_` at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_set_cluster(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    cluster: *const kafka_common_Cluster_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this
    // statement; `cluster` is a live handle, as `cluster_ref` requires, and is cloned.
    unsafe { builder(self_, "self_") }.cluster = Some(unsafe { cluster_ref(cluster, "cluster") }.clone());
}

/// `set_auto_complete`: mandatory.
///
/// # Parameters
///
/// - `auto_complete` - whether each send completes at once
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_set_auto_complete(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    auto_complete: i8,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this
    // statement.
    unsafe { builder(self_, "self_") }.auto_complete = Some(auto_complete != 0);
}

/// `set_partitioner`.
///
/// # Parameters
///
/// - `partitioner` - the partitioner; `NULL` means none
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time,
/// and `partitioner` null or a live handle: an owned `kafka_producer_Partitioner_t`
/// is consumed, an `__as_Partitioner` view shared, its class handle then
/// outliving the producers built from these options.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_set_partitioner(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    partitioner: *mut kafka_producer_Partitioner_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this
    // statement; `partitioner`, when non-null (checked in the closure), is a live handle, as
    // `take_partitioner` requires, and an owned one is consumed, as the rustdoc states.
    let builder = unsafe { builder(self_, "self_") };
    // SAFETY: As above.
    builder.partitioner_is_c = !partitioner.is_null() && unsafe { partitioner_is_c(partitioner) };
    // SAFETY: As above.
    builder.partitioner = (!partitioner.is_null()).then(|| unsafe { take_partitioner(partitioner) });
}

/// `set_key_serializer`.
///
/// # Parameters
///
/// - `key_serializer` - the key serializer; `NULL` means none
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time,
/// and `key_serializer` null or a live handle: an owned one is consumed, an
/// `__as_Serializer` view shared.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_set_key_serializer(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    key_serializer: *mut kafka_common_serialization_Serializer_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this
    // statement.
    unsafe { builder(self_, "self_") }.key_serializer =
            // SAFETY: `key_serializer` is non-null (checked just before) and, per this function's
            // `# Safety`, a live handle, as `take_serializer` requires; an owned one is consumed,
            // as the rustdoc states, so the caller does not use it again.
        (!key_serializer.is_null()).then(|| unsafe { take_serializer(key_serializer, "key_serializer") });
}

/// `set_value_serializer`.
///
/// # Parameters
///
/// - `value_serializer` - the value serializer; `NULL` means none
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time,
/// and `value_serializer` null or a live handle: an owned one is consumed, an
/// `__as_Serializer` view shared.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_set_value_serializer(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    value_serializer: *mut kafka_common_serialization_Serializer_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this
    // statement.
    unsafe { builder(self_, "self_") }.value_serializer =
            // SAFETY: `value_serializer` is non-null (checked just before) and, per this function's
            // `# Safety`, a live handle, as `take_serializer` requires; an owned one is consumed,
            // as the rustdoc states, so the caller does not use it again.
        (!value_serializer.is_null()).then(|| unsafe { take_serializer(value_serializer, "value_serializer") });
}

/// `build`: validates the mandatory `auto_complete`. The builder stays usable.
///
/// # Returns
///
/// The options.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `auto_complete` was not set
///
/// # Safety
///
/// `self_` must be a live handle that no other call uses at the same time, and
/// `out_err` a valid slot pointing at null. The options are owned by the caller,
/// freed with [`kafka_producer_MockProducerOptions_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_build(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_producer_MockProducerOptions_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle that no other call uses at
    // the same time, as `builder` requires; the exclusive reference is used only within this call,
    // which only reads through it.
    let builder = unsafe { builder(self_, "self_") };
    // The Rust builder owns the validation (and its message); the shareable
    // pieces are not part of it.
    let mut validation = MockProducerOptionsBuilder::<GenericValue, GenericValue>::new();
    if let Some(cluster) = &builder.cluster {
        validation = validation.set_cluster(cluster.clone());
    }
    if let Some(auto_complete) = builder.auto_complete {
        validation = validation.set_auto_complete(auto_complete);
    }
    let validated = match validation.build() {
        Ok(options) => options,
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => return unsafe { fail_with(out_err, error) },
    };
    let inner = OptionsInner {
        cluster: validated.cluster,
        auto_complete: validated.auto_complete,
        partitioner: builder.partitioner.clone(),
        partitioner_is_c: builder.partitioner_is_c,
        key_serializer: builder.key_serializer.clone(),
        value_serializer: builder.value_serializer.clone(),
    };
    Box::into_raw(Box::new(inner)) as *mut kafka_producer_MockProducerOptions_t
}

/// Frees the builder; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or a handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptionsBuilder_destroy(
    self_: *mut kafka_producer_MockProducerOptionsBuilder_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, i.e. the `Box::into_raw` of
        // `kafka_producer_MockProducerOptionsBuilder_new`, so `Box::from_raw` reclaims it exactly
        // once.
        drop(unsafe { Box::from_raw(self_ as *mut BuilderInner) });
    }
}

/// Frees built options; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or a handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_MockProducerOptions_destroy(self_: *mut kafka_producer_MockProducerOptions_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // not yet destroyed, i.e. the `Box::into_raw` of
        // `kafka_producer_MockProducerOptionsBuilder_build`, so `Box::from_raw` reclaims it exactly
        // once; the producers built from it hold their own pieces.
        drop(unsafe { Box::from_raw(self_ as *mut OptionsInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::ffi::common::{box_error, kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::kafka_future::{
        kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get, kafka_common_KafkaFuture_is_done,
        kafka_common_KafkaFuture_t,
    };
    use crate::ffi::producer::callback::kafka_producer_Callback_new_async;
    use crate::ffi::producer::producer_record::{
        kafka_producer_ProducerRecord_destroy, kafka_producer_ProducerRecord_new, kafka_producer_ProducerRecord_value,
    };
    use crate::ffi::producer::record_metadata::{
        kafka_producer_RecordMetadata_offset, kafka_producer_RecordMetadata_t,
    };
    use crate::ffi::producer::{
        kafka_producer_Producer__execute_callbacks, kafka_producer_Producer__set_callback_result,
        kafka_producer_Producer_begin_transaction, kafka_producer_Producer_begin_transaction_cb,
        kafka_producer_Producer_commit_transaction, kafka_producer_Producer_flush,
        kafka_producer_Producer_init_transactions, kafka_producer_Producer_send, kafka_producer_Producer_send_cb,
        kafka_producer_Producer_send_with_callback, kafka_producer_Producer_send_with_callback_cb,
    };
    use crate::ffi::util::{
        c_str_to_string, kafka_List_destroy, kafka_List_get, kafka_List_size, kafka_string_destroy,
    };

    struct Seen {
        completions: AtomicI32,
        sends: AtomicI32,
        last_offset: AtomicI32,
        /// The id of the last delivery callback, which the test reports.
        last_id: AtomicI64,
    }

    impl Seen {
        fn new() -> Self {
            Seen {
                completions: AtomicI32::new(0),
                sends: AtomicI32::new(0),
                last_offset: AtomicI32::new(-1),
                last_id: AtomicI64::new(-1),
            }
        }
    }

    /// Records the delivery and leaves the report to the test.
    unsafe extern "C" fn on_completion(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the `Seen` the test registered with
        // `kafka_producer_Callback_new_async`, alive until the callbacks ran.
        let seen = unsafe { &*(self_ as *const Seen) };
        assert!(error.is_null());
        seen.last_offset.store(
            // SAFETY: Test code: `metadata` is the live record metadata the delivery callback is
            // handed.
            unsafe { kafka_producer_RecordMetadata_offset(metadata) } as i32,
            Ordering::SeqCst,
        );
        seen.last_id.store(callback_id, Ordering::SeqCst);
        seen.completions.fetch_add(1, Ordering::SeqCst);
    }

    unsafe extern "C" fn on_sent(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        // SAFETY: Test code: `opaque` is the `Seen` the test passed to
        // `kafka_producer_Producer_send_cb`, alive until the callbacks ran.
        let seen = unsafe { &*(opaque as *const Seen) };
        assert!(error.is_null());
        assert!(!value.is_null());
        // SAFETY: Test code: the completion owns `value`, a live future handle; it is destroyed
        // once.
        unsafe { kafka_common_KafkaFuture_destroy(value) };
        seen.sends.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn blocking_send_records_history_and_queues_the_delivery_callback() {
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        let value = 42i32;
        // SAFETY: Test code: `err` is a valid slot pointing at null before each call (only the last
        // call fails), `mock`, `record` and `callback` are live from their constructor to their
        // single destroy below, `view` is used only before the mock is destroyed, `future`,
        // `history`, the error and the metadata borrowed from `future` are used only before they
        // are destroyed, once, and `seen`, `topic` and `value` outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
            let callback = kafka_producer_Callback_new_async(&seen as *const Seen as *mut c_void, Some(on_completion));

            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 1);
            assert_eq!(
                kafka_producer_ProducerRecord_value(kafka_List_get(history, 0) as *const _),
                &value as *const i32 as *mut c_void
            );
            kafka_List_destroy(history);

            // Nothing fired yet: the mock holds the completion.
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0);
            assert_eq!(kafka_producer_MockProducer_complete_next(mock, &raw mut err), 1);
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 1);
            assert_eq!(seen.completions.load(Ordering::SeqCst), 1);
            assert_eq!(seen.last_offset.load(Ordering::SeqCst), 0);
            assert_eq!(kafka_producer_MockProducer_complete_next(mock, &raw mut err), 0);

            // The record's future completes only once its callback reported, as Java's
            // completes after `onCompletion` returned.
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 0);
            kafka_producer_Producer__set_callback_result(
                view,
                seen.last_id.load(Ordering::SeqCst),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 1);

            let metadata = kafka_common_KafkaFuture_get(future, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_RecordMetadata_offset(metadata as *const _), 0);
            // The metadata is borrowed from the future and freed with it.
            kafka_common_KafkaFuture_destroy(future);

            // A send error set on the mock surfaces through the error slot.
            kafka_producer_MockProducer_set_send_error(
                mock,
                box_error(crate::common::Error::local_illegal_state("boom")),
            );
            let future = kafka_producer_Producer_send(view, record, std::ptr::null(), &raw mut err);
            assert!(future.is_null());
            assert_eq!(c_str_to_string(kafka_common_Error_message(err)), "boom");
            kafka_common_Error_destroy(err);

            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
            kafka_producer_MockProducer_destroy(std::ptr::null_mut());
        }
    }

    #[test]
    fn send_cb_is_drained_by_flush_and_the_control_operations() {
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // `mock` and `record` are live from their constructor to their single destroy below,
        // `view` is used only before the mock is destroyed, each list is destroyed once after its
        // last use, and `seen` outlives the callback run that reads it.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());

            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            for _ in 0..3 {
                kafka_producer_Producer_send_cb(
                    view,
                    record,
                    std::ptr::null(),
                    Some(on_sent),
                    &seen as *const Seen as *mut c_void,
                );
            }
            // The commit drains the queued sends first, so they are committed.
            kafka_producer_Producer_commit_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 1);
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 3);
            kafka_List_destroy(history);
            let uncommitted = kafka_producer_MockProducer_uncommitted_records(mock);
            assert_eq!(kafka_List_size(uncommitted), 0);
            kafka_List_destroy(uncommitted);

            kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_MockProducer_flushed(mock), 1);
            // The blocking commit, waiting for the delivery callbacks to report, ran the queued
            // completions on this thread.
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0);
            assert_eq!(seen.sends.load(Ordering::SeqCst), 3);
            assert_eq!(kafka_producer_MockProducer_commit_count(mock), 1);

            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    unsafe extern "C" fn on_operation(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the `Seen` the test passed to the `_cb` control call,
        // alive until the callbacks ran.
        let seen = unsafe { &*(opaque as *const Seen) };
        assert!(error.is_null());
        seen.completions.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn begin_transaction_cb_drains_the_queued_sends_first() {
        // `beginTransaction`'s queued form drains the submission queue before it runs, like the
        // other four control operations (`producer-transactions.md` §13): the sends that had
        // returned before it reach the producer outside the transaction, so they are in the sent
        // history, not staged in the transaction, once the begin completes.
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null, `mock` and `record` are live
        // from their constructor to their single destroy below, `view` is used only before the
        // mock is destroyed, each list is destroyed once after its last use, and `seen` outlives
        // the callback runs that read it.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());

            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            for _ in 0..3 {
                kafka_producer_Producer_send_cb(
                    view,
                    record,
                    std::ptr::null(),
                    Some(on_sent),
                    &seen as *const Seen as *mut c_void,
                );
            }
            kafka_producer_Producer_begin_transaction_cb(
                view,
                std::ptr::null(),
                Some(on_operation),
                &seen as *const Seen as *mut c_void,
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while seen.completions.load(Ordering::SeqCst) == 0 {
                assert!(std::time::Instant::now() < deadline, "begin_transaction_cb never completed");
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(kafka_producer_MockProducer_transaction_in_flight(mock), 1);
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 3);
            kafka_List_destroy(history);
            let uncommitted = kafka_producer_MockProducer_uncommitted_records(mock);
            assert_eq!(kafka_List_size(uncommitted), 0);
            kafka_List_destroy(uncommitted);
            kafka_producer_Producer__execute_callbacks(view);
            assert_eq!(seen.sends.load(Ordering::SeqCst), 3);

            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// A raw handle moved to a helper thread; the test keeps it alive.
    #[derive(Clone, Copy)]
    struct Shared(usize);

    /// Waits until `done` holds, failing after ten seconds.
    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn flush_waits_for_the_reports_of_the_callbacks_queued_before_it() {
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // `mock`, `record` and `callback` are live from their constructor to their single destroy
        // below, which comes after the helper thread is joined; `view` is used only before the
        // mock is destroyed, each future is destroyed once after its last use, and `seen` and
        // `topic` outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = kafka_producer_Callback_new_async(&seen as *const Seen as *mut c_void, Some(on_completion));
            let mut err = std::ptr::null_mut();
            let first =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert!(err.is_null());

            // `MockProducer.flush()` completes the record; the flush then runs its callback on its
            // own thread and waits for the report.
            let shared = Shared(view as usize);
            let flushed = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|scope| {
                let flusher = scope.spawn(|| {
                    let view = shared.0 as *const kafka_producer_Producer_t;
                    let mut err = std::ptr::null_mut();
                    // SAFETY: Test code: the view outlives this thread, which the scope joins
                    // before the mock is destroyed, and `err` is a valid slot pointing at null.
                    kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
                    assert!(err.is_null());
                    flushed.store(true, Ordering::SeqCst);
                });
                wait_until("the flush never ran the callback", || {
                    seen.completions.load(Ordering::SeqCst) == 1
                });
                let first_id = seen.last_id.load(Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(50));
                assert!(!flushed.load(Ordering::SeqCst), "flush returned before the report");

                // A record completing after the flush began registers after its mark: the flush
                // runs its callback too, but does not wait for its report.
                let callback =
                    kafka_producer_Callback_new_async(&seen as *const Seen as *mut c_void, Some(on_completion));
                let second =
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
                assert!(err.is_null());
                assert_eq!(kafka_producer_MockProducer_complete_next(mock, &raw mut err), 1);
                wait_until("the flush never ran the second callback", || {
                    seen.completions.load(Ordering::SeqCst) == 2
                });
                let second_id = seen.last_id.load(Ordering::SeqCst);
                assert_ne!(first_id, second_id);

                kafka_producer_Producer__set_callback_result(
                    view,
                    first_id,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                );
                flusher.join().unwrap();
                assert!(flushed.load(Ordering::SeqCst));
                assert_eq!(kafka_common_KafkaFuture_is_done(first), 1);
                assert_eq!(kafka_common_KafkaFuture_is_done(second), 0, "its callback has not reported");
                // A reported error is only logged: the record's future keeps its metadata.
                kafka_producer_Producer__set_callback_result(
                    view,
                    second_id,
                    std::ptr::null_mut(),
                    box_error(crate::common::Error::local_illegal_state("thrown by the callback")),
                );
                let metadata = kafka_common_KafkaFuture_get(second, std::ptr::null(), &raw mut err);
                assert!(err.is_null());
                assert_eq!(kafka_producer_RecordMetadata_offset(metadata as *const _), 1);
                kafka_common_KafkaFuture_destroy(second);
            });
            kafka_common_KafkaFuture_destroy(first);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// A synchronous implementation: how many calls returned, the opaque of
    /// each record it was called for and the thread it ran on.
    #[derive(Default)]
    struct Called {
        returned: AtomicI32,
        opaques: std::sync::Mutex<Vec<usize>>,
        threads: std::sync::Mutex<Vec<std::thread::ThreadId>>,
    }

    unsafe extern "C" fn on_completion_called(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        // SAFETY: Test code: `self_` is the `Called` the test registered with
        // `kafka_producer_Callback_new`, alive until the callbacks ran, and `metadata` the live
        // record metadata lent for this call.
        let called = unsafe { &*(self_ as *const Called) };
        // SAFETY: As above.
        let opaque = unsafe { crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata__opaque(metadata) };
        called
            .opaques
            .lock()
            .unwrap()
            .push(if error.is_null() { opaque as usize } else { usize::MAX });
        called.threads.lock().unwrap().push(std::thread::current().id());
        called.returned.fetch_add(1, Ordering::SeqCst);
    }

    /// Sends two records with one synchronous callback handle and checks that
    /// `operation`, which completes them as Java's mock does, calls both
    /// callbacks itself, on the calling thread, before it returns: nothing is
    /// queued for `__execute_callbacks`.
    fn returns_only_after_the_synchronous_callbacks(
        transactional: bool,
        operation: unsafe extern "C" fn(
            *const kafka_producer_Producer_t,
            *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            *mut *mut kafka_common_Error_t,
        ),
    ) {
        let called = Called::default();
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // `mock`, `record` and `callback` are live from their constructor to their single destroy
        // below, `view` is used only before the mock is destroyed, each future is destroyed once,
        // and `called` and `topic` outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &called as *const Called as *mut c_void,
                Some(on_completion_called),
            );
            let mut err = std::ptr::null_mut();
            if transactional {
                kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
                assert!(err.is_null());
                kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
                assert!(err.is_null());
            }
            // One handle serves both records, each with its own opaque.
            let mut futures = Vec::new();
            for opaque in [7_usize, 9] {
                crate::ffi::producer::producer_record::kafka_producer_ProducerRecord__set_opaque(
                    record,
                    opaque as *mut c_void,
                );
                futures.push(kafka_producer_Producer_send_with_callback(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    &raw mut err,
                ));
                assert!(err.is_null());
            }
            assert_eq!(called.returned.load(Ordering::SeqCst), 0, "no record completed yet");

            operation(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(called.returned.load(Ordering::SeqCst), 2, "returned before the callbacks did");
            assert_eq!(*called.opaques.lock().unwrap(), vec![7, 9]);
            assert_eq!(
                *called.threads.lock().unwrap(),
                vec![std::thread::current().id(); 2],
                "inside the call that completed the records"
            );
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0, "nothing was queued");
            for future in futures {
                assert_eq!(kafka_common_KafkaFuture_is_done(future), 1);
                kafka_common_KafkaFuture_destroy(future);
            }
            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// A synchronous callback that stores an error in its `out_err` is Java's
    /// `onCompletion` throwing, and `MockProducer.Completion#complete` calls it
    /// with no `try`: the completing call (`complete_next`, `error_next`,
    /// `flush`, an auto-completing `send`) fails with the callback's error,
    /// before `done()`, so the record's future never completes, and a `flush`
    /// stops at that record.
    #[test]
    fn a_synchronous_callback_that_reports_an_error_fails_the_completing_call() {
        unsafe extern "C" fn count_and_fail(
            self_: *mut c_void,
            _metadata: *const kafka_producer_RecordMetadata_t,
            _error: *const kafka_common_Error_t,
            out_err: *mut *mut kafka_common_Error_t,
        ) {
            // SAFETY: Test code: `self_` is the test's counter, alive until the mock is
            // destroyed, and `out_err` the valid slot pointing at null the producer passes.
            unsafe {
                assert!((*out_err).is_null(), "the slot points at NULL on entry");
                (*(self_ as *const AtomicI32)).fetch_add(1, Ordering::SeqCst);
                *out_err = box_error(crate::common::Error::local_illegal_state("the callback failed"));
            }
        }

        /// Takes the error a call stored: the callback's own, unchanged.
        unsafe fn take_callback_error(err: &mut *mut kafka_common_Error_t, call: &str) {
            assert!(!err.is_null(), "{call} fails with the callback's error");
            // SAFETY: Test code: `*err` is the owned error the call stored, taken once.
            let error = unsafe { take_error(std::mem::replace(err, std::ptr::null_mut())) }.unwrap();
            assert!(error.is_local_illegal_state_error(), "{call}: {error}");
            assert_eq!(error.message(), "the callback failed", "{call}");
        }

        let calls = AtomicI32::new(0);
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (an error a
        // call stores is taken before the next one), `mock`, `auto`, `record` and `callback` are
        // live from their constructor to their single destroy below, each view is used only
        // before its mock is destroyed, each future is destroyed once, and `calls` and `topic`
        // outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &calls as *const AtomicI32 as *mut c_void,
                Some(count_and_fail),
            );
            let mut err = std::ptr::null_mut();
            let mut futures = Vec::new();
            for _ in 0..4 {
                futures.push(kafka_producer_Producer_send_with_callback(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    &raw mut err,
                ));
                assert!(err.is_null());
            }

            assert_eq!(kafka_producer_MockProducer_complete_next(mock, &raw mut err), 0);
            take_callback_error(&mut err, "complete_next");
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            let failure = box_error(crate::common::Error::local_illegal_argument("the record failed"));
            assert_eq!(kafka_producer_MockProducer_error_next(mock, failure, &raw mut err), 0);
            take_callback_error(&mut err, "error_next");
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            // Java's `flush()` is `while (completeNext())`: the throw leaves it at the third
            // record, the fourth still waiting.
            kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
            take_callback_error(&mut err, "flush");
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            assert_eq!(
                kafka_producer_MockProducer_flushed(mock),
                0,
                "the fourth record is not completed"
            );

            // `done()` was never reached for the three, as in Java; the fourth is still queued.
            for future in futures {
                assert_eq!(kafka_common_KafkaFuture_is_done(future), 0);
                kafka_common_KafkaFuture_destroy(future);
            }

            // An auto-completing mock completes inside `send`, which fails the same way after
            // it recorded the record.
            let auto = kafka_producer_MockProducer_with_auto_complete(1);
            let auto_view = kafka_producer_MockProducer__as_Producer(auto);
            let future =
                kafka_producer_Producer_send_with_callback(auto_view, record, callback, std::ptr::null(), &raw mut err);
            assert!(future.is_null());
            take_callback_error(&mut err, "send");
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            let history = kafka_producer_MockProducer_history(auto);
            assert_eq!(kafka_List_size(history), 1);
            kafka_List_destroy(history);

            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(auto);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// The inline try of `send_with_callback_cb` (built-in serializers) is a
    /// `send` on the calling thread, so a synchronous callback's error is that
    /// send's: `cb` receives it inside the call, like any other refusal, and
    /// nothing goes through the callback vector, whose notify hook a caller
    /// holding its interpreter lock could not serve.
    #[test]
    fn a_synchronous_callback_that_fails_inside_an_inline_send_cb_fails_it_inside_the_call() {
        struct Sent {
            callbacks: AtomicI32,
            fired: AtomicI32,
            notified: AtomicI32,
            message: std::sync::Mutex<Option<String>>,
        }

        unsafe extern "C" fn count_and_fail(
            self_: *mut c_void,
            _metadata: *const kafka_producer_RecordMetadata_t,
            _error: *const kafka_common_Error_t,
            out_err: *mut *mut kafka_common_Error_t,
        ) {
            // SAFETY: Test code: `self_` is the test's context, alive until the mock is
            // destroyed, and `out_err` the valid slot pointing at null the producer passes.
            unsafe {
                (*(self_ as *const Sent)).callbacks.fetch_add(1, Ordering::SeqCst);
                *out_err = box_error(crate::common::Error::local_illegal_state("the callback failed"));
            }
        }

        unsafe extern "C" fn on_sent(
            value: *mut kafka_common_KafkaFuture_t,
            error: *mut kafka_common_Error_t,
            opaque: *mut c_void,
        ) {
            assert!(value.is_null(), "a failed send hands out no future");
            // SAFETY: Test code: `opaque` is the test's context, alive until the mock is
            // destroyed, and `error` the owned error of this completion, taken once.
            unsafe {
                let sent = &*(opaque as *const Sent);
                let error = take_error(error).expect("the send fails with the callback's error");
                assert!(error.is_local_illegal_state_error(), "{error}");
                *sent.message.lock().unwrap() = Some(error.message().to_string());
                sent.fired.fetch_add(1, Ordering::SeqCst);
            }
        }

        unsafe extern "C" fn on_notify(opaque: *mut c_void) {
            // SAFETY: Test code: `opaque` is the test's context, alive until the mock is destroyed.
            unsafe { (*(opaque as *const Sent)).notified.fetch_add(1, Ordering::SeqCst) };
        }

        let sent = Sent {
            callbacks: AtomicI32::new(0),
            fired: AtomicI32::new(0),
            notified: AtomicI32::new(0),
            message: std::sync::Mutex::new(None),
        };
        let context = &sent as *const Sent as *mut c_void;
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `mock`, `record` and `callback` are live from their constructor to
        // their single destroy below, the view is used only before the mock is destroyed, and
        // `sent` and `topic` outlive every use.
        unsafe {
            // Auto-completing: the record completes, and its callback runs, inside the try.
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            crate::ffi::producer::kafka_producer_Producer__set_callbacks_notify(view, Some(on_notify), context);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(context, Some(count_and_fail));

            kafka_producer_Producer_send_with_callback_cb(
                view,
                record,
                callback,
                std::ptr::null(),
                Some(on_sent),
                context,
            );
            assert_eq!(sent.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(sent.fired.load(Ordering::SeqCst), 1, "`cb` fired inside the call");
            assert_eq!(sent.message.lock().unwrap().as_deref(), Some("the callback failed"));
            assert_eq!(sent.notified.load(Ordering::SeqCst), 0, "nothing was queued");
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0, "nothing was queued");
            // Java's mock adds the record to `sent` before it completes it.
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 1);
            kafka_List_destroy(history);

            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// Java's `MockProducer#commitTransaction` calls `flush()` before it
    /// changes anything, so a callback that throws there leaves the
    /// transaction as it was: in flight, not committed. The abort that follows
    /// completes the records still queued and aborts.
    #[test]
    fn a_synchronous_callback_that_fails_inside_a_mock_commit_changes_nothing() {
        unsafe extern "C" fn fail_the_first_call(
            self_: *mut c_void,
            _metadata: *const kafka_producer_RecordMetadata_t,
            _error: *const kafka_common_Error_t,
            out_err: *mut *mut kafka_common_Error_t,
        ) {
            // SAFETY: Test code: `self_` is the test's counter, alive until the mock is
            // destroyed, and `out_err` the valid slot pointing at null the producer passes.
            unsafe {
                if (*(self_ as *const AtomicI32)).fetch_add(1, Ordering::SeqCst) == 0 {
                    *out_err = box_error(crate::common::Error::local_illegal_state("the callback failed"));
                }
            }
        }

        let calls = AtomicI32::new(0);
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (the error the
        // commit stores is taken before the next call), `mock`, `record` and `callback` are live
        // from their constructor to their single destroy below, the view is used only before
        // the mock is destroyed, each future is destroyed once, and `calls` and `topic` outlive
        // every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &calls as *const AtomicI32 as *mut c_void,
                Some(fail_the_first_call),
            );
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            let mut futures = Vec::new();
            for _ in 0..2 {
                futures.push(kafka_producer_Producer_send_with_callback(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    &raw mut err,
                ));
                assert!(err.is_null());
            }

            kafka_producer_Producer_commit_transaction(view, std::ptr::null(), &raw mut err);
            assert!(!err.is_null(), "the commit fails with the callback's error");
            let error = take_error(std::mem::replace(&mut err, std::ptr::null_mut())).unwrap();
            assert!(error.is_local_illegal_state_error(), "{error}");
            assert_eq!(error.message(), "the callback failed");
            assert_eq!(calls.load(Ordering::SeqCst), 1, "the flush stopped at the first record");
            assert_eq!(kafka_producer_MockProducer_transaction_in_flight(mock), 1);
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 0);
            assert_eq!(kafka_producer_MockProducer_commit_count(mock), 0);

            crate::ffi::producer::kafka_producer_Producer_abort_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(calls.load(Ordering::SeqCst), 2, "the abort completed the second record");
            assert_eq!(kafka_producer_MockProducer_transaction_in_flight(mock), 0);
            assert_eq!(kafka_producer_MockProducer_transaction_aborted(mock), 1);
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 0);

            // `done()` was never reached for the first record, as in Java.
            let done: Vec<i8> = futures.iter().map(|future| kafka_common_KafkaFuture_is_done(*future)).collect();
            assert_eq!(done, vec![0, 1]);
            for future in futures {
                kafka_common_KafkaFuture_destroy(future);
            }
            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// `complete_next` calls the synchronous callback of the record it
    /// completes before it returns, as Java's `MockProducer#completeNext`
    /// does; the callback may flush and close its mock from there.
    #[test]
    fn complete_next_calls_the_synchronous_callback_which_may_call_the_mock() {
        unsafe extern "C" fn flush_and_close(
            self_: *mut c_void,
            _metadata: *const kafka_producer_RecordMetadata_t,
            _error: *const kafka_common_Error_t,
            _out_err: *mut *mut kafka_common_Error_t,
        ) {
            // SAFETY: Test code: `self_` is the test's context, alive until the mock is destroyed,
            // whose view is live, and `err` is a valid slot pointing at null for each call.
            unsafe {
                let (view, outcomes) = &*(self_ as *const (usize, std::sync::Mutex<Vec<bool>>));
                let view = *view as *const kafka_producer_Producer_t;
                let mut err = std::ptr::null_mut();
                kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
                outcomes.lock().unwrap().push(err.is_null());
                crate::ffi::producer::kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
                outcomes.lock().unwrap().push(err.is_null());
            }
        }
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // `mock`, `record` and `callback` are live from their constructor to their single destroy
        // below, `view` is used only before the mock is destroyed, the future is destroyed once,
        // and `ctx` and `topic` outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let ctx = (view as usize, std::sync::Mutex::new(Vec::<bool>::new()));
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &ctx as *const (usize, std::sync::Mutex<Vec<bool>>) as *mut c_void,
                Some(flush_and_close),
            );
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert!(ctx.1.lock().unwrap().is_empty());
            assert_eq!(kafka_producer_MockProducer_complete_next(mock, &raw mut err), 1);
            assert_eq!(
                *ctx.1.lock().unwrap(),
                vec![true, true],
                "the flush and the close, inside complete_next"
            );
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 1);
            kafka_common_KafkaFuture_destroy(future);
            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    #[test]
    fn flush_returns_only_after_the_synchronous_callbacks_returned() {
        returns_only_after_the_synchronous_callbacks(false, kafka_producer_Producer_flush);
    }

    #[test]
    fn commit_transaction_returns_only_after_the_synchronous_callbacks_returned() {
        returns_only_after_the_synchronous_callbacks(true, kafka_producer_Producer_commit_transaction);
    }

    #[test]
    fn abort_transaction_returns_only_after_the_synchronous_callbacks_returned() {
        returns_only_after_the_synchronous_callbacks(
            true,
            crate::ffi::producer::kafka_producer_Producer_abort_transaction,
        );
    }

    #[test]
    fn destroy_completes_a_future_whose_callback_never_reported() {
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null for each call (no call fails),
        // `mock`, `record` and `callback` are live from their constructor to their single destroy
        // below, `view` is used only before the mock is destroyed, `future` and the metadata
        // borrowed from it are used only before it is destroyed, once, after the mock, and `seen`
        // and `topic` outlive every use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback = kafka_producer_Callback_new_async(&seen as *const Seen as *mut c_void, Some(on_completion));
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 1);
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 0);
            kafka_producer_ProducerRecord_destroy(record);

            // Destroy completes the callback as if it had reported, so no future is left waiting.
            kafka_producer_MockProducer_destroy(mock);
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 1);
            let metadata = kafka_common_KafkaFuture_get(future, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_RecordMetadata_offset(metadata as *const _), 0);
            kafka_common_KafkaFuture_destroy(future);
        }
    }

    /// A delivery callback that flushes and closes its own `MockProducer`:
    /// Java's mock checks neither, so both complete; neither waits for the
    /// report of the callback it runs in.
    unsafe extern "C" fn flush_and_close_from_the_callback(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        let view = self_ as *const kafka_producer_Producer_t;
        let mut err = std::ptr::null_mut();
        // SAFETY: Test code: `self_` is the view the test registered, alive until the mock is
        // destroyed after the callbacks ran, and `err` is a valid slot pointing at null for each
        // call (neither fails).
        unsafe {
            kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            crate::ffi::producer::kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            kafka_producer_Producer__set_callback_result(view, callback_id, std::ptr::null_mut(), std::ptr::null_mut());
        }
    }

    #[test]
    fn a_mock_flushes_and_closes_from_inside_a_delivery_callback() {
        let topic = CString::new("topic").unwrap();
        // SAFETY: Test code: `err` is a valid slot pointing at null, `mock` and `record` are live
        // from their constructor to their single destroy below, the send consumes `callback`, `view` is used
        // only before the mock is destroyed, and the future is destroyed once after its last use.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let callback =
                kafka_producer_Callback_new_async(view as *mut c_void, Some(flush_and_close_from_the_callback));
            let mut err = std::ptr::null_mut();
            let future =
                kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 1);
            assert_eq!(kafka_common_KafkaFuture_is_done(future), 1, "the callback reported");
            assert_eq!(kafka_producer_MockProducer_closed(mock), 1);
            kafka_common_KafkaFuture_destroy(future);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    #[test]
    fn options_builder_validates_and_builds_a_mock() {
        // SAFETY: Test code: `err` is a valid slot pointing at null before each call (reset after
        // the error is destroyed), `builder`, `options`, `mock` and each list, map and error are
        // live from their constructor to their single destroy below, and `builder` is destroyed
        // only after its last use.
        unsafe {
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(options.is_null());
            assert_eq!(
                c_str_to_string(kafka_common_Error_message(err)),
                "MockProducerOptionsBuilder::build: mandatory parameter `auto_complete` was not set"
            );
            kafka_common_Error_destroy(err);
            err = std::ptr::null_mut();

            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            kafka_producer_MockProducerOptionsBuilder_set_partitioner(builder, std::ptr::null_mut());
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);

            let mock = kafka_producer_MockProducer_with_options(options);
            assert_eq!(kafka_producer_MockProducer_closed(mock), 0);
            assert_eq!(kafka_producer_MockProducer_transaction_initialized(mock), 0);
            let text = kafka_producer_MockProducer_uncommitted_offsets(mock);
            kafka_Map_destroy(text);
            let history = kafka_producer_MockProducer_consumer_group_offsets_history(mock);
            assert_eq!(kafka_List_size(history), 0);
            kafka_List_destroy(history);
            kafka_producer_MockProducer_destroy(mock);
            kafka_producer_MockProducerOptions_destroy(options);
            kafka_producer_MockProducerOptions_destroy(std::ptr::null_mut());
            kafka_producer_MockProducerOptionsBuilder_destroy(std::ptr::null_mut());
            let _ = kafka_string_destroy;
        }
    }

    /// A destroy inside a tokio runtime returns at once and fires nothing: the
    /// queued `close_cb` completion is dropped, and the runtime stops.
    #[test]
    fn destroy_inside_a_tokio_runtime_returns_at_once_and_fires_nothing() {
        use crate::ffi::common::release_probe::{Fired, on_fired, wait_stopped};
        use crate::ffi::producer::kafka_producer_Producer_close_cb;
        let fired = Fired::default();
        let mock = kafka_producer_MockProducer_with_auto_complete(1);
        // SAFETY: Test code: the mock is live until it is destroyed, once, inside the runtime;
        // `fired` outlives the client's runtime.
        let stopped = unsafe {
            kafka_producer_Producer_close_cb(
                kafka_producer_MockProducer__as_Producer(mock),
                std::ptr::null(),
                Some(on_fired),
                fired.as_opaque(),
            );
            let stopped = handle(mock, "mock").runtime_for_test();
            let mock = mock as usize;
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            runtime.block_on(async move { kafka_producer_MockProducer_destroy(mock as *mut _) });
            stopped
        };
        wait_stopped(stopped);
        assert_eq!(fired.count(), 0, "no callback runs after the destroy");
    }

    /// The id an asynchronous C serializer was called with, left for the
    /// test to report.
    struct PendingSerialize {
        id: AtomicI64,
    }

    unsafe extern "C" fn serialize_later(
        self_: *mut c_void,
        _topic: *const std::ffi::c_char,
        _data: *const c_void,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the `PendingSerialize` the test registered, alive until
        // the producer is destroyed.
        unsafe { &*(self_ as *const PendingSerialize) }
            .id
            .store(callback_id, Ordering::SeqCst);
    }

    /// A record still queued for a C serializer when the producer is
    /// destroyed fails without the serializer being called: its caller may
    /// free it once `_destroy` returned. The submission task is parked
    /// (`Client::submission_gate`) until after the destroy, and the record's
    /// completion is dropped, never fired.
    #[test]
    fn destroy_calls_no_c_serializer_after_it() {
        use crate::ffi::common::release_probe::wait_stopped;
        use crate::ffi::common::serialization::serializer::kafka_common_serialization_Serializer_new_async;
        use crate::ffi::producer::client_ref;

        let pending = PendingSerialize { id: AtomicI64::new(-1) };
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        let value = 7i32;
        // SAFETY: Test code: the serializer is consumed by the options, the options and the record
        // are destroyed once, the mock is destroyed once and not used after; `pending` and `seen`
        // outlive the client's runtime.
        unsafe {
            let serializer = kafka_common_serialization_Serializer_new_async(
                &pending as *const _ as *mut c_void,
                Some(serialize_later),
                None,
                None,
                None,
            );
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer);
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);
            let mock = kafka_producer_MockProducer_with_options(options);
            kafka_producer_MockProducerOptions_destroy(options);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let client = Arc::clone(client_ref(view, "view"));
            let stopped = client.runtime.own_threads_for_test();
            let gate = client.submission_gate.try_lock().expect("the gate is free");
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
            kafka_producer_Producer_send_cb(
                view,
                record,
                std::ptr::null(),
                Some(on_sent),
                &seen as *const Seen as *mut c_void,
            );
            kafka_producer_MockProducer_destroy(mock);
            drop(gate);
            drop(client);
            wait_stopped(stopped);
            assert_eq!(pending.id.load(Ordering::SeqCst), -1, "the serializer was not called");
            assert_eq!(seen.sends.load(Ordering::SeqCst), 0, "no completion fires after the destroy");
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// `send_cb` neither invokes nor waits for a C serializer on the calling
    /// thread (COMMENTS.1 Issue 1): an asynchronous serializer that reports
    /// from the very thread that called `send_cb`, once the call returned, as
    /// a single-threaded event loop does, gets its record delivered, `cb`
    /// firing afterwards through the callback vector. Waiting on the
    /// serializer inside `send_cb` would never return.
    #[test]
    fn send_cb_with_an_async_c_serializer_reporting_later_from_the_same_thread() {
        use crate::ffi::common::serialization::serializer::{
            kafka_common_serialization_Serializer__set_callback_result, kafka_common_serialization_Serializer_new_async,
        };
        use crate::ffi::util::kafka_Bytes_t;

        #[derive(Clone, Copy)]
        struct Ptr(*mut c_void);
        // SAFETY: Test code: the pointers are only handed between the test's threads while their
        // owners outlive the worker, which the test joins.
        unsafe impl Send for Ptr {}

        let pending = PendingSerialize { id: AtomicI64::new(-1) };
        let seen = Seen::new();
        let (returned_tx, returned_rx) = std::sync::mpsc::channel();
        // SAFETY: Test code: the serializer and the options are consumed or destroyed once below,
        // the mock is destroyed once after the worker ended, and `pending` and `seen` outlive it.
        let (mock, serializer) = unsafe {
            let serializer = kafka_common_serialization_Serializer_new_async(
                &pending as *const _ as *mut c_void,
                Some(serialize_later),
                None,
                None,
                None,
            );
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer);
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);
            let mock = kafka_producer_MockProducer_with_options(options);
            kafka_producer_MockProducerOptions_destroy(options);
            (Ptr(mock as *mut c_void), Ptr(serializer as *mut c_void))
        };
        let seen_ptr = Ptr(&seen as *const Seen as *mut c_void);
        let pending_ref = &pending;
        std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                let (mock, serializer, seen) = (mock, serializer, seen_ptr);
                let topic = CString::new("topic").unwrap();
                let value = 7i32;
                // SAFETY: Test code: `mock` is live until the test destroys it after this thread
                // ended, `record` is destroyed once, `serializer` is the handle the mock consumed,
                // valid for its reports while the mock lives, `output` outlives the report, which
                // copies it, and `seen` outlives the callbacks.
                unsafe {
                    let view = kafka_producer_MockProducer__as_Producer(mock.0 as *mut _);
                    let record =
                        kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
                    kafka_producer_Producer_send_cb(view, record, std::ptr::null(), Some(on_sent), seen.0);
                    returned_tx.send(()).unwrap();
                    // The submission task calls the serializer on the runtime.
                    let deadline = std::time::Instant::now() + Duration::from_secs(10);
                    while pending_ref.id.load(Ordering::SeqCst) < 0 {
                        assert!(std::time::Instant::now() < deadline, "the serializer was never called");
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert_eq!((*(seen.0 as *const Seen)).sends.load(Ordering::SeqCst), 0);
                    // Reported from the thread that called `send_cb`, after it returned.
                    let output = b"seven";
                    let mut bytes = kafka_Bytes_t { data: output.as_ptr(), len: output.len() as i32 };
                    kafka_common_serialization_Serializer__set_callback_result(
                        serializer.0 as *const _,
                        pending_ref.id.load(Ordering::SeqCst),
                        &raw mut bytes as *mut c_void,
                        std::ptr::null_mut(),
                    );
                    while (*(seen.0 as *const Seen)).sends.load(Ordering::SeqCst) == 0 {
                        assert!(std::time::Instant::now() < deadline, "cb never fired");
                        kafka_producer_Producer__execute_callbacks(view);
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    kafka_producer_ProducerRecord_destroy(record);
                }
            });
            let returned = returned_rx.recv_timeout(Duration::from_secs(5)).is_ok();
            if !returned {
                // `send_cb` is stuck waiting for the report: give it from here, so that the
                // worker ends and the test fails instead of hanging.
                let output = b"seven";
                let mut bytes = kafka_Bytes_t { data: output.as_ptr(), len: output.len() as i32 };
                // SAFETY: Test code: the mock holding the serializer is live, and `bytes` outlives
                // the report, which copies it.
                unsafe {
                    kafka_common_serialization_Serializer__set_callback_result(
                        serializer.0 as *const _,
                        pending_ref.id.load(Ordering::SeqCst),
                        &raw mut bytes as *mut c_void,
                        std::ptr::null_mut(),
                    );
                }
            }
            let joined = worker.join();
            assert!(returned, "send_cb waited for the serializer's report on the calling thread");
            joined.unwrap();
        });
        assert_eq!(seen.sends.load(Ordering::SeqCst), 1);
        // SAFETY: Test code: `mock` is live, its history list is destroyed once, and the mock is
        // destroyed once, after the worker ended.
        unsafe {
            let history = kafka_producer_MockProducer_history(mock.0 as *mut _);
            assert_eq!(kafka_List_size(history), 1);
            kafka_List_destroy(history);
            kafka_producer_MockProducer_destroy(mock.0 as *mut _);
        }
    }

    /// What [`blocking_control_calls_on_the_submission_task_fail_at_once`]
    /// shares with its C serializer and its delivery callback.
    #[derive(Default)]
    struct OnSubmissionTask {
        view: std::sync::atomic::AtomicUsize,
        serializer: std::sync::atomic::AtomicUsize,
        /// One entry per blocking call the first callback made: its error's
        /// message and whether it is a `LocalIllegalState` error.
        outcomes: std::sync::Mutex<Vec<(String, bool)>>,
        callbacks: AtomicI32,
        flushed_cb: AtomicI32,
    }

    /// Reports the serialized value inside the call, on the submission task.
    unsafe extern "C" fn serialize_at_once(
        self_: *mut c_void,
        _topic: *const std::ffi::c_char,
        _data: *const c_void,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        callback_id: i64,
    ) {
        use crate::ffi::common::serialization::serializer::kafka_common_serialization_Serializer__set_callback_result;
        // SAFETY: Test code: `self_` is the test's context and its serializer the handle the mock
        // holds, both live while the mock is; `bytes` outlives the report, which copies it.
        unsafe {
            let ctx = &*(self_ as *const OnSubmissionTask);
            let output = b"v";
            let mut bytes = crate::ffi::util::kafka_Bytes_t { data: output.as_ptr(), len: 1 };
            kafka_common_serialization_Serializer__set_callback_result(
                ctx.serializer.load(Ordering::SeqCst) as *const _,
                callback_id,
                &raw mut bytes as *mut c_void,
                std::ptr::null_mut(),
            );
        }
    }

    unsafe extern "C" fn on_flushed_cb(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the test's context, alive until the callbacks ran.
        let ctx = unsafe { &*(opaque as *const OnSubmissionTask) };
        assert!(error.is_null(), "flush_cb fails on the submission task");
        ctx.flushed_cb.fetch_add(1, Ordering::SeqCst);
    }

    /// The first record's synchronous callback, run on the submission task:
    /// each blocking control call returns its error, then a `flush_cb` is
    /// queued.
    unsafe extern "C" fn control_calls_from_the_callback(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        use crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_state_error;
        use crate::ffi::producer::{kafka_producer_Producer_abort_transaction, kafka_producer_Producer_flush_cb};
        // SAFETY: Test code: `self_` is the test's context, alive while the mock is, whose view is
        // live; `err` is a valid slot pointing at null for each call, and each error is destroyed
        // once.
        unsafe {
            let ctx = &*(self_ as *const OnSubmissionTask);
            if ctx.callbacks.fetch_add(1, Ordering::SeqCst) > 0 {
                return;
            }
            let view = ctx.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t;
            let calls: [unsafe extern "C" fn(
                *const kafka_producer_Producer_t,
                *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
                *mut *mut kafka_common_Error_t,
            ); 3] = [
                kafka_producer_Producer_commit_transaction,
                kafka_producer_Producer_abort_transaction,
                kafka_producer_Producer_flush,
            ];
            for call in calls {
                let mut err = std::ptr::null_mut();
                call(view, std::ptr::null(), &raw mut err);
                let outcome = if err.is_null() {
                    (String::from("no error"), false)
                } else {
                    let message = c_str_to_string(kafka_common_Error_message(err));
                    let illegal_state = kafka_common_Error_is_local_illegal_state_error(err) == 1;
                    kafka_common_Error_destroy(err);
                    (message, illegal_state)
                };
                ctx.outcomes.lock().unwrap().push(outcome);
            }
            kafka_producer_Producer_flush_cb(view, std::ptr::null(), Some(on_flushed_cb), self_);
        }
    }

    /// A blocking `commit_transaction`, `abort_transaction` or `flush` called
    /// on the submission task (here from the synchronous callback of a record
    /// queued for a C serializer, which a mock with auto-complete calls inside
    /// the send) cannot order the records queued behind it: it fails at once
    /// instead of waiting for that task. The `_cb` form works there, and the
    /// task goes on handing over the later records.
    #[test]
    fn blocking_control_calls_on_the_submission_task_fail_at_once() {
        use crate::ffi::common::serialization::serializer::kafka_common_serialization_Serializer_new_async;

        let ctx = OnSubmissionTask::default();
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        let value = 7i32;
        // SAFETY: Test code: the serializer is consumed by the options, the options, the record
        // and the callback are destroyed once, the mock is destroyed once at the end, `view` is
        // used only before that, `err` is a valid slot pointing at null for each call, and `ctx`,
        // `seen` and `topic` outlive every use.
        unsafe {
            let serializer = kafka_common_serialization_Serializer_new_async(
                &ctx as *const OnSubmissionTask as *mut c_void,
                Some(serialize_at_once),
                None,
                None,
                None,
            );
            ctx.serializer.store(serializer as usize, Ordering::SeqCst);
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer);
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);
            let mock = kafka_producer_MockProducer_with_options(options);
            kafka_producer_MockProducerOptions_destroy(options);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            ctx.view.store(view as usize, Ordering::SeqCst);
            kafka_producer_Producer_init_transactions(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            kafka_producer_Producer_begin_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &ctx as *const OnSubmissionTask as *mut c_void,
                Some(control_calls_from_the_callback),
            );
            let send = |count: i32| {
                kafka_producer_Producer_send_with_callback_cb(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    Some(on_sent),
                    &seen as *const Seen as *mut c_void,
                );
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while seen.sends.load(Ordering::SeqCst) < count {
                    assert!(std::time::Instant::now() < deadline, "send_cb {count} never completed");
                    kafka_producer_Producer__execute_callbacks(view);
                    std::thread::sleep(Duration::from_millis(1));
                }
            };
            send(1);
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while ctx.flushed_cb.load(Ordering::SeqCst) == 0 {
                assert!(std::time::Instant::now() < deadline, "flush_cb never completed");
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::sleep(Duration::from_millis(1));
            }
            let expected = (String::from(crate::ffi::producer::SUBMISSION_TASK_DRAIN), true);
            assert_eq!(*ctx.outcomes.lock().unwrap(), vec![expected; 3]);
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 0);
            assert_eq!(kafka_producer_MockProducer_transaction_aborted(mock), 0);

            // The task goes on: later records are handed over, and the transaction commits.
            send(2);
            send(3);
            assert_eq!(ctx.callbacks.load(Ordering::SeqCst), 3);
            kafka_producer_Producer_commit_transaction(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_MockProducer_transaction_committed(mock), 1);
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 3);
            kafka_List_destroy(history);

            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// The first record's synchronous callback, run on the submission task:
    /// closes the producer with the blocking form.
    unsafe extern "C" fn close_from_the_callback(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        // SAFETY: Test code: as in `control_calls_from_the_callback`.
        unsafe {
            let ctx = &*(self_ as *const OnSubmissionTask);
            if ctx.callbacks.fetch_add(1, Ordering::SeqCst) > 0 {
                return;
            }
            let view = ctx.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t;
            let mut err = std::ptr::null_mut();
            crate::ffi::producer::kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            let outcome = if err.is_null() {
                (String::from("no error"), false)
            } else {
                let message = c_str_to_string(kafka_common_Error_message(err));
                kafka_common_Error_destroy(err);
                (message, true)
            };
            ctx.outcomes.lock().unwrap().push(outcome);
        }
    }

    unsafe extern "C" fn on_sent_any(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        // SAFETY: Test code: `opaque` is the `Seen` the test passed, alive until the callbacks ran;
        // the completion owns `value` and `error`, each destroyed once.
        unsafe {
            let seen = &*(opaque as *const Seen);
            if error.is_null() {
                kafka_common_KafkaFuture_destroy(value);
            } else {
                kafka_common_Error_destroy(error);
                seen.completions.fetch_add(1, Ordering::SeqCst);
            }
            seen.sends.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A blocking `close` called on the submission task goes on without
    /// handing over the records queued behind it, as a close whose bounded
    /// drain ran out of time: it returns, and a later `send_cb` is refused by
    /// the closed producer.
    #[test]
    fn a_blocking_close_on_the_submission_task_goes_on_without_the_drain() {
        use crate::ffi::common::serialization::serializer::kafka_common_serialization_Serializer_new_async;

        let ctx = OnSubmissionTask::default();
        let seen = Seen::new();
        let topic = CString::new("topic").unwrap();
        let value = 7i32;
        // SAFETY: Test code: as in `blocking_control_calls_on_the_submission_task_fail_at_once`.
        unsafe {
            let serializer = kafka_common_serialization_Serializer_new_async(
                &ctx as *const OnSubmissionTask as *mut c_void,
                Some(serialize_at_once),
                None,
                None,
                None,
            );
            ctx.serializer.store(serializer as usize, Ordering::SeqCst);
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer);
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);
            let mock = kafka_producer_MockProducer_with_options(options);
            kafka_producer_MockProducerOptions_destroy(options);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            ctx.view.store(view as usize, Ordering::SeqCst);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), &value as *const i32 as *const c_void);
            let callback = crate::ffi::producer::callback::kafka_producer_Callback_new(
                &ctx as *const OnSubmissionTask as *mut c_void,
                Some(close_from_the_callback),
            );
            for count in 1..=2 {
                kafka_producer_Producer_send_with_callback_cb(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    Some(on_sent_any),
                    &seen as *const Seen as *mut c_void,
                );
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while seen.sends.load(Ordering::SeqCst) < count {
                    assert!(std::time::Instant::now() < deadline, "send_cb {count} never completed");
                    kafka_producer_Producer__execute_callbacks(view);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            assert_eq!(*ctx.outcomes.lock().unwrap(), vec![(String::from("no error"), false)]);
            assert_eq!(kafka_producer_MockProducer_closed(mock), 1);
            assert_eq!(
                seen.completions.load(Ordering::SeqCst),
                1,
                "the send after the close is refused"
            );

            crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    /// The opaques the delivery callbacks of
    /// [`the_record_opaque_reaches_the_callback_and_the_future_on_every_path`]
    /// read.
    #[derive(Default)]
    struct OpaqueSeen {
        view: std::sync::atomic::AtomicUsize,
        in_callback: std::sync::Mutex<Vec<usize>>,
        /// The future `send_cb` delivered.
        future: std::sync::atomic::AtomicUsize,
    }

    unsafe extern "C" fn opaque_in_sync_callback(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        // SAFETY: Test code: `self_` is the test's `OpaqueSeen`, alive while the mock is, and
        // `metadata` the live record metadata lent for this call.
        unsafe {
            let seen = &*(self_ as *const OpaqueSeen);
            let opaque = crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata__opaque(metadata);
            seen.in_callback.lock().unwrap().push(opaque as usize);
        }
    }

    unsafe extern "C" fn opaque_in_async_callback(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: as in `opaque_in_sync_callback`; the view is live while the mock is.
        unsafe {
            let mut unused: *mut kafka_common_Error_t = std::ptr::null_mut();
            opaque_in_sync_callback(self_, metadata, error, &mut unused);
            let seen = &*(self_ as *const OpaqueSeen);
            let view = seen.view.load(Ordering::SeqCst) as *const kafka_producer_Producer_t;
            kafka_producer_Producer__set_callback_result(view, callback_id, std::ptr::null_mut(), std::ptr::null_mut());
        }
    }

    unsafe extern "C" fn keep_sent_future(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        // SAFETY: Test code: `opaque` is the test's `OpaqueSeen`, alive until the callbacks ran;
        // the test destroys the future it keeps.
        let seen = unsafe { &*(opaque as *const OpaqueSeen) };
        assert!(error.is_null());
        seen.future.store(value as usize, Ordering::SeqCst);
    }

    #[derive(Clone, Copy, Debug)]
    enum CallbackKind {
        None,
        Sync,
        Async,
    }

    /// Sends one record with opaque `0x1234` on a mock with auto-complete and
    /// returns the opaque its callback read and the one its future's metadata
    /// carries. `queued` gives the producer a C value serializer, so a
    /// `send_cb` record goes through the submission task.
    fn record_opaque_through(blocking: bool, queued: bool, kind: CallbackKind) -> (Vec<usize>, usize) {
        use crate::ffi::common::serialization::serializer::kafka_common_serialization_Serializer_new_async;
        use crate::ffi::producer::producer_record::kafka_producer_ProducerRecord__set_opaque;
        use crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata__opaque;

        let serializing = OnSubmissionTask::default();
        let seen = OpaqueSeen::default();
        let topic = CString::new("topic").unwrap();
        let value = 7i32;
        // SAFETY: Test code: the serializer is consumed by the options, the options, the record,
        // a synchronous callback handle and the future are destroyed once (an asynchronous handle
        // is consumed by the send), the mock is destroyed once at the end, `view` is used only
        // before that, `err` is a valid slot pointing at null for each call, and `serializing`,
        // `seen`, `topic` and `value` outlive every use.
        unsafe {
            let builder = kafka_producer_MockProducerOptionsBuilder_new();
            kafka_producer_MockProducerOptionsBuilder_set_auto_complete(builder, 1);
            if queued {
                let serializer = kafka_common_serialization_Serializer_new_async(
                    &serializing as *const OnSubmissionTask as *mut c_void,
                    Some(serialize_at_once),
                    None,
                    None,
                    None,
                );
                serializing.serializer.store(serializer as usize, Ordering::SeqCst);
                kafka_producer_MockProducerOptionsBuilder_set_value_serializer(builder, serializer);
            }
            let mut err = std::ptr::null_mut();
            let options = kafka_producer_MockProducerOptionsBuilder_build(builder, &raw mut err);
            assert!(err.is_null());
            kafka_producer_MockProducerOptionsBuilder_destroy(builder);
            let mock = kafka_producer_MockProducer_with_options(options);
            kafka_producer_MockProducerOptions_destroy(options);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            seen.view.store(view as usize, Ordering::SeqCst);
            let data = if queued {
                &value as *const i32 as *const c_void
            } else {
                std::ptr::null()
            };
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), data);
            kafka_producer_ProducerRecord__set_opaque(record, 0x1234 as *mut c_void);
            let context = &seen as *const OpaqueSeen as *mut c_void;
            let callback = match kind {
                CallbackKind::None => std::ptr::null_mut(),
                CallbackKind::Sync => {
                    crate::ffi::producer::callback::kafka_producer_Callback_new(context, Some(opaque_in_sync_callback))
                },
                CallbackKind::Async => kafka_producer_Callback_new_async(context, Some(opaque_in_async_callback)),
            };
            let future = if blocking {
                let future =
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &raw mut err);
                assert!(err.is_null());
                future
            } else {
                kafka_producer_Producer_send_with_callback_cb(
                    view,
                    record,
                    callback,
                    std::ptr::null(),
                    Some(keep_sent_future),
                    context,
                );
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while seen.future.load(Ordering::SeqCst) == 0 {
                    assert!(std::time::Instant::now() < deadline, "send_cb never completed");
                    kafka_producer_Producer__execute_callbacks(view);
                    std::thread::sleep(Duration::from_millis(1));
                }
                seen.future.load(Ordering::SeqCst) as *mut kafka_common_KafkaFuture_t
            };
            // The blocking `get` runs a queued callback while it waits.
            let metadata = kafka_common_KafkaFuture_get(future, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            let in_future = kafka_producer_RecordMetadata__opaque(metadata as *const _) as usize;
            kafka_common_KafkaFuture_destroy(future);
            if matches!(kind, CallbackKind::Sync) {
                crate::ffi::producer::callback::kafka_producer_Callback_destroy(callback);
            }
            kafka_producer_ProducerRecord_destroy(record);
            kafka_producer_MockProducer_destroy(mock);
            let in_callback = seen.in_callback.lock().unwrap().clone();
            (in_callback, in_future)
        }
    }

    /// The opaque set on a record reaches its delivery callback and its
    /// future's metadata whichever way it is sent: blocking or `send_cb`,
    /// taken at once or queued for a C serializer, with a synchronous, an
    /// asynchronous or no callback.
    #[test]
    fn the_record_opaque_reaches_the_callback_and_the_future_on_every_path() {
        for blocking in [true, false] {
            for queued in [false, true] {
                for kind in [CallbackKind::None, CallbackKind::Sync, CallbackKind::Async] {
                    let expected_in_callback = if matches!(kind, CallbackKind::None) {
                        vec![]
                    } else {
                        vec![0x1234]
                    };
                    assert_eq!(
                        record_opaque_through(blocking, queued, kind),
                        (expected_in_callback, 0x1234),
                        "blocking {blocking}, queued {queued}, callback {kind:?}"
                    );
                }
            }
        }
    }
}
