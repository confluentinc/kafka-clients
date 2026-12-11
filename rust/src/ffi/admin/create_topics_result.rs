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

//! C bindings for `org.apache.kafka.clients.admin.CreateTopicsResult` and
//! its nested `CreateTopicsResult.TopicMetadataAndConfig`.

use crate::ffi::precondition::{require_ref, require_str};
use std::ffi::{c_char, c_void};

use crate::admin::{CreateTopicsResult, TopicMetadataAndConfig};
use crate::common::{Error, KafkaFuture, Uuid};
use crate::ffi::admin::config::{box_config, config_ref, destroy_config_element, kafka_admin_Config_t};
use crate::ffi::admin::{FutureCtx, ResultHandle, box_result, destroy_result, result_ref};
use crate::ffi::common::deliver_value;
use crate::ffi::common::uuid::{box_uuid, kafka_common_Uuid_destroy, kafka_common_Uuid_t, uuid_of};
use crate::ffi::common::{kafka_common_Error_t, take_error};
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::kafka_common_KafkaFuture_t;
use crate::ffi::util::kafka_Map_t;

// ---------------------------------------------------------------------------
// CreateTopicsResult.TopicMetadataAndConfig
// ---------------------------------------------------------------------------

/// Opaque handle to a [`TopicMetadataAndConfig`]
/// (`CreateTopicsResult.TopicMetadataAndConfig`), owned by the caller and
/// freed with [`kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_destroy`].
#[repr(C)]
pub struct kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t {
    _private: [u8; 0],
}

/// Hands `value` to C as an owned handle.
pub(crate) fn box_topic_metadata_and_config(
    value: TopicMetadataAndConfig,
) -> *mut kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t {
    Box::into_raw(Box::new(value)) as *mut kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t
}

/// The value behind a handle.
///
/// # Safety
///
/// `value` must be a valid topic-metadata-and-config handle, kept alive for
/// `'a`.
pub(crate) unsafe fn topic_metadata_and_config_ref<'a>(
    value: *const kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
    param: &'static str,
) -> &'a TopicMetadataAndConfig {
    // SAFETY: Per this function's `# Safety`, `value` is a valid handle kept alive for `'a`. Every
    // `kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t` is the `Box::into_raw` of a
    // `Box<TopicMetadataAndConfig>` (`box_topic_metadata_and_config`, the only place one is made),
    // so it points at a live `TopicMetadataAndConfig`. Nothing takes a `&mut` to it: only the
    // destroy takes the box back, and its `# Safety` excludes any other use at the same time or
    // afterwards.
    unsafe { require_ref::<_, TopicMetadataAndConfig>(value, param) }
}

/// Creates a successful metadata-and-config holder.
///
/// # Parameters
///
/// - `topic_id` - the topic id, copied during the call
/// - `num_partitions` - the number of partitions of the topic
/// - `replication_factor` - the replication factor of the topic
/// - `config` - the topic config, copied during the call
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `topic_id` must be a valid uuid handle and `config` a valid config
/// handle; the caller keeps ownership of both. The returned handle is owned
/// and freed with `kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_new(
    topic_id: *const kafka_common_Uuid_t,
    num_partitions: i32,
    replication_factor: i32,
    config: *const kafka_admin_Config_t,
) -> *mut kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t {
    box_topic_metadata_and_config(TopicMetadataAndConfig::new(
        // SAFETY: Per this function's `# Safety`, `topic_id` is a valid uuid handle, as `uuid_of`
        // requires; the uuid is copied out.
        unsafe { uuid_of(topic_id, "topic_id") },
        num_partitions,
        replication_factor,
        // SAFETY: Per this function's `# Safety`, `config` is a valid config handle, as
        // `config_ref` requires; the borrow ends with the `clone`.
        unsafe { config_ref(config, "config") }.clone(),
    ))
}

/// Creates a holder representing a failure; every accessor returns the error.
///
/// # Parameters
///
/// - `error` - the error every accessor returns; `NULL` stands for an error matching
///   `kafka_common_Error_is_local_illegal_argument_error`
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `error` must be `NULL` or an owned error handle not yet destroyed; it is
/// consumed, and the caller must not destroy it. The returned handle is owned
/// and freed with `kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_with_error(
    error: *mut kafka_common_Error_t,
) -> *mut kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t {
    // SAFETY: Per this function's `# Safety`, `error` is null or an owned error handle not yet
    // destroyed, as `take_error` requires; this call consumes it, and the doc tells the caller not
    // to destroy it.
    let error = unsafe { take_error(error) }
        .unwrap_or_else(|| Error::local_illegal_argument("TopicMetadataAndConfig requires the error it stands for"));
    box_topic_metadata_and_config(TopicMetadataAndConfig::with_error(error))
}

/// Returns the topic id, or `NULL` with the stored error in `*out_err`.
///
/// # Returns
///
/// The topic id, or `NULL` with the stored error in `*out_err`.
///
/// # Errors
///
/// - the error the holder was created with: the one the topic creation failed with
///   (`kafka_common_Error_is_api_error`)
///
/// # Safety
///
/// `self_` must be a valid handle and `out_err` a valid slot pointing at `NULL`. The
/// returned uuid is owned and freed with `kafka_common_Uuid_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_topic_id(
    self_: *const kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_common_Uuid_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle, kept alive for this call,
    // as `topic_metadata_and_config_ref` requires, and `out_err` as `deliver_value`
    // requires.
    unsafe { deliver_value(topic_metadata_and_config_ref(self_, "self_").topic_id(), out_err, box_uuid) }
}

/// Returns the number of partitions, or -1 with the stored error in `*out_err`.
///
/// # Returns
///
/// The number of partitions, or -1 with the stored error in `*out_err`.
///
/// # Errors
///
/// - the error the holder was created with: the one the topic creation failed with
///   (`kafka_common_Error_is_api_error`)
///
/// # Safety
///
/// `self_` must be a valid handle and `out_err` a valid slot pointing at `NULL`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_num_partitions(
    self_: *const kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle, kept alive for this call,
    // as `topic_metadata_and_config_ref` requires, and `out_err` as
    // `deliver_value` requires.
    unsafe { deliver_value(topic_metadata_and_config_ref(self_, "self_").num_partitions(), out_err, |n| n) }
}

/// Returns the replication factor, or -1 with the stored error in `*out_err`.
///
/// # Returns
///
/// The replication factor, or -1 with the stored error in `*out_err`.
///
/// # Errors
///
/// - the error the holder was created with: the one the topic creation failed with
///   (`kafka_common_Error_is_api_error`)
///
/// # Safety
///
/// `self_` must be a valid handle and `out_err` a valid slot pointing at `NULL`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_replication_factor(
    self_: *const kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle, kept alive for this call,
    // as `topic_metadata_and_config_ref` requires, and `out_err` as
    // `deliver_value` requires.
    unsafe {
        deliver_value(
            topic_metadata_and_config_ref(self_, "self_").replication_factor(),
            out_err,
            |n| n,
        )
    }
}

/// Returns the topic config, or `NULL` with the stored error in `*out_err`.
///
/// # Returns
///
/// The topic config, or `NULL` with the stored error in `*out_err`.
///
/// # Errors
///
/// - the error the holder was created with: the one the topic creation failed with
///   (`kafka_common_Error_is_api_error`)
///
/// # Safety
///
/// `self_` must be a valid handle and `out_err` a valid slot pointing at `NULL`. The
/// returned config is owned and freed with `kafka_admin_Config_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_config(
    self_: *const kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_admin_Config_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle, kept alive for this call,
    // as `topic_metadata_and_config_ref` requires, and `out_err` as `deliver_value`
    // requires.
    unsafe { deliver_value(topic_metadata_and_config_ref(self_, "self_").config(), out_err, box_config) }
}

/// Frees a handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_destroy(
    self_: *mut kafka_admin_CreateTopicsResult_TopicMetadataAndConfig_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, that no other call uses at the same time and that is not used
        // afterwards. Every such handle is the `Box::into_raw` of a `Box<TopicMetadataAndConfig>`
        // (`box_topic_metadata_and_config`), so `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut TopicMetadataAndConfig) });
    }
}

// ---------------------------------------------------------------------------
// CreateTopicsResult
// ---------------------------------------------------------------------------

/// Opaque handle to a [`CreateTopicsResult`], owned by the caller and freed
/// with [`kafka_admin_CreateTopicsResult_destroy`].
#[repr(C)]
pub struct kafka_admin_CreateTopicsResult_t {
    _private: [u8; 0],
}

/// Hands `result` to C, binding the futures it exposes to `ctx`.
pub(crate) fn box_create_topics_result(
    result: CreateTopicsResult,
    ctx: &FutureCtx,
) -> *mut kafka_admin_CreateTopicsResult_t {
    box_result(result, ctx)
}

/// The handle `self_` points at.
///
/// # Safety
///
/// `self_` must be a live result handle, kept alive for `'a`.
unsafe fn handle<'a>(
    self_: *const kafka_admin_CreateTopicsResult_t,
    param: &'static str,
) -> &'a ResultHandle<CreateTopicsResult> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle kept alive for `'a`,
    // and every `kafka_admin_CreateTopicsResult_t` is built by
    // `box_result::<CreateTopicsResult, _>` (in `box_create_topics_result`), as `result_ref`
    // requires.
    unsafe { result_ref(self_, param) }
}

/// Frees a `kafka_common_Uuid_t *` a future delivered.
///
/// # Safety
///
/// `element` must be an owned uuid handle not yet destroyed.
unsafe fn destroy_uuid_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned uuid handle not yet destroyed,
    // as `kafka_common_Uuid_destroy` requires.
    unsafe { kafka_common_Uuid_destroy(element as *mut kafka_common_Uuid_t) }
}

/// The per-topic refinement `get` builds, or — when `topic` was not part of
/// the request — a future failed with the translation of the
/// `IllegalArgumentException` Java throws (the Rust accessor panics there,
/// which a C caller cannot be exposed to).
///
/// # Safety
///
/// `h` must be a live result handle and `topic` a valid NUL-terminated string.
unsafe fn topic_future<T>(
    h: &ResultHandle<CreateTopicsResult>,
    topic: *const c_char,
    get: impl FnOnce(&CreateTopicsResult, &str) -> KafkaFuture<T>,
) -> KafkaFuture<T>
where
    T: Clone + Send + Sync + 'static,
{
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into a `String`.
    let topic = unsafe { require_str(topic, "topic") };
    if h.result.values().contains_key(&topic) {
        get(&h.result, &topic)
    } else {
        KafkaFuture::completed_future(Err(Error::local_illegal_argument(format!(
            "Topic {topic} was not part of the createTopics request"
        ))))
    }
}

/// Return a map from topic names to futures, which can be used to check the status of individual
/// topic creations.
///
/// # Returns
///
/// A map, sorted by topic name, of owned `char *` topic names to owned
/// `kafka_common_KafkaFuture_t *` (`KafkaFuture<Void>`: `get` delivers `NULL`).
///
/// # Safety
///
/// `self_` must be a live result handle.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which frees the keys
/// and the futures.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_values(
    self_: *const kafka_admin_CreateTopicsResult_t,
) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    let values = h.result.values();
    h.ctx.string_keyed_future_map(values.iter(), FutureCtx::void_future)
}

/// Return a future which succeeds if all the topic creations succeed.
///
/// # Returns
///
/// A `KafkaFuture<Void>` (its `get` delivers `NULL`) that succeeds once every topic was created.
///
/// # Safety
///
/// `self_` must be a live result handle.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_all(
    self_: *const kafka_admin_CreateTopicsResult_t,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    h.ctx.void_future(&h.result.all())
}

/// Returns a future that provides topic configs for the topic when the request completes.
///
/// If broker version doesn't support replication factor in the response, the future fails with
/// `UnsupportedVersionError`. If broker returned an error for topic configs, it fails with the
/// appropriate error. For example, `TopicAuthorizationError` is returned if user does not have
/// permission to describe topic configs. Note that the values for the type and documentation
/// fields will be `NULL`.
///
/// # Parameters
///
/// - `topic` - the topic name
///
/// # Returns
///
/// A future whose `get` delivers a `kafka_admin_Config_t *` owned by the future. The future fails
/// with `kafka_common_Error_is_local_illegal_argument_error` when `topic` was not part of the
/// request.
///
/// # Safety
///
/// `self_` must be a live result handle and `topic` a valid NUL-terminated
/// string.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_config(
    self_: *const kafka_admin_CreateTopicsResult_t,
    topic: *const c_char,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, and `h`
    // borrows the live result handle `self_`, as `topic_future` requires.
    let future = unsafe { topic_future(h, topic, CreateTopicsResult::config) };
    // SAFETY: `destroy_config_element` frees exactly the handle `box_config` makes, and the handle
    // holds only owned data and no thread-bound state, so it may be freed from any thread and read
    // from several at once, as `handle_future` requires.
    unsafe {
        h.ctx
            .handle_future(&future, |config| box_config(config) as *mut c_void, destroy_config_element)
    }
}

/// Returns a future that provides topic ID for the topic when the request completes.
///
/// If broker version doesn't support replication factor in the response, the future fails with
/// `UnsupportedVersionError`. If broker returned an error for topic configs, it fails with the
/// appropriate error. For example, `TopicAuthorizationError` is returned if user does not have
/// permission to describe topic configs.
///
/// # Parameters
///
/// - `topic` - the topic name
///
/// # Returns
///
/// A future whose `get` delivers a `kafka_common_Uuid_t *` owned by the future. The future fails
/// with `kafka_common_Error_is_local_illegal_argument_error` when `topic` was not part of the
/// request.
///
/// # Safety
///
/// `self_` must be a live result handle and `topic` a valid NUL-terminated
/// string.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_topic_id(
    self_: *const kafka_admin_CreateTopicsResult_t,
    topic: *const c_char,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, and `h`
    // borrows the live result handle `self_`, as `topic_future` requires.
    let future: KafkaFuture<Uuid> = unsafe { topic_future(h, topic, CreateTopicsResult::topic_id) };
    // SAFETY: `destroy_uuid_element` frees exactly the handle `box_uuid` makes, and the handle
    // holds only owned data and no thread-bound state, so it may be freed from any thread and read
    // from several at once, as `handle_future` requires.
    unsafe {
        h.ctx
            .handle_future(&future, |uuid| box_uuid(uuid) as *mut c_void, destroy_uuid_element)
    }
}

/// Returns a future that provides number of partitions in the topic when the request completes.
///
/// If broker version doesn't support replication factor in the response, the future fails with
/// `UnsupportedVersionError`. If broker returned an error for topic configs, it fails with the
/// appropriate error. For example, `TopicAuthorizationError` is returned if user does not have
/// permission to describe topic configs.
///
/// # Parameters
///
/// - `topic` - the topic name
///
/// # Returns
///
/// A future whose `get` delivers an `int32_t *` owned by the future. The future fails with
/// `kafka_common_Error_is_local_illegal_argument_error` when `topic` was not part of the request.
///
/// # Safety
///
/// `self_` must be a live result handle and `topic` a valid NUL-terminated
/// string.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_num_partitions(
    self_: *const kafka_admin_CreateTopicsResult_t,
    topic: *const c_char,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    h.ctx
        // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, and `h`
        // borrows the live result handle `self_`, as `topic_future` requires.
        .value_future(&unsafe { topic_future(h, topic, CreateTopicsResult::num_partitions) })
}

/// Returns a future that provides replication factor for the topic when the request completes.
///
/// If broker version doesn't support replication factor in the response, the future fails with
/// `UnsupportedVersionError`. If broker returned an error for topic configs, it fails with the
/// appropriate error. For example, `TopicAuthorizationError` is returned if user does not have
/// permission to describe topic configs.
///
/// # Parameters
///
/// - `topic` - the topic name
///
/// # Returns
///
/// A future whose `get` delivers an `int32_t *` owned by the future. The future fails with
/// `kafka_common_Error_is_local_illegal_argument_error` when `topic` was not part of the request.
///
/// # Safety
///
/// `self_` must be a live result handle and `topic` a valid NUL-terminated
/// string.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_replication_factor(
    self_: *const kafka_admin_CreateTopicsResult_t,
    topic: *const c_char,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    h.ctx
        // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, and `h`
        // borrows the live result handle `self_`, as `topic_future` requires.
        .value_future(&unsafe { topic_future(h, topic, CreateTopicsResult::replication_factor) })
}

/// Frees a result handle; `NULL` is a no-op. Maps and futures taken from the
/// result stay valid until they are destroyed themselves.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned result handle not yet destroyed, that
/// no other call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_CreateTopicsResult_destroy(self_: *mut kafka_admin_CreateTopicsResult_t) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned result handle not yet
    // destroyed, that no other call uses at the same time and that is not used afterwards; every
    // `kafka_admin_CreateTopicsResult_t` is built by `box_result::<CreateTopicsResult, _>`, as
    // `destroy_result` requires.
    unsafe { destroy_result::<CreateTopicsResult, _>(self_) }
}
