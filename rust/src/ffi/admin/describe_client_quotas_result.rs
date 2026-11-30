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

//! C bindings for `org.apache.kafka.clients.admin.DescribeClientQuotasResult`.

use std::collections::{BTreeMap, HashMap};
use std::ffi::{c_char, c_void};
use std::ptr;

use crate::admin::DescribeClientQuotasResult;
use crate::common::quota::ClientQuotaEntity;
use crate::common::{Error, KafkaFuture};
use crate::ffi::admin::{FutureCtx, ResultHandle, box_result, destroy_map_element, destroy_result, result_ref};
use crate::ffi::common::quota::client_quota_entity::{
    box_client_quota_entity, client_quota_entity_ref, kafka_common_quota_ClientQuotaEntity_destroy,
    kafka_common_quota_ClientQuotaEntity_t, sorted_entries,
};
use crate::ffi::common::take_error;
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::{
    kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get, kafka_common_KafkaFuture_is_done,
    kafka_common_KafkaFuture_t,
};
use crate::ffi::precondition::{require_element, require_element_ref, require_map};
use crate::ffi::util::{box_map, box_string_keyed_map, c_str_to_string, destroy_boxed, kafka_Map_t};

/// The value of the result's future: `Map<ClientQuotaEntity, Map<String, Double>>`.
type Entities = HashMap<ClientQuotaEntity, HashMap<String, f64>>;

/// Opaque handle to a [`DescribeClientQuotasResult`], owned by the caller
/// and freed with [`kafka_admin_DescribeClientQuotasResult_destroy`].
#[repr(C)]
pub struct kafka_admin_DescribeClientQuotasResult_t {
    _private: [u8; 0],
}

/// What the handle holds: Java's `entities()` returns the result's one
/// future itself, so the C future is built once and borrowed out, owned by
/// the handle (the Rust future lives on inside it).
struct DescribeClientQuotasResultInner {
    entities: *mut kafka_common_KafkaFuture_t,
}

impl Drop for DescribeClientQuotasResultInner {
    fn drop(&mut self) {
        // SAFETY: `entities` is the owned future handle built in
        // `box_describe_client_quotas_result`, destroyed exactly here.
        unsafe { kafka_common_KafkaFuture_destroy(self.entities) }
    }
}

/// Frees a `kafka_common_quota_ClientQuotaEntity_t *` key of an owned map.
///
/// # Safety
///
/// `element` must be an owned entity handle not yet destroyed.
unsafe fn destroy_client_quota_entity_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned entity handle not yet
    // destroyed, as `kafka_common_quota_ClientQuotaEntity_destroy` requires.
    unsafe { kafka_common_quota_ClientQuotaEntity_destroy(element as *mut kafka_common_quota_ClientQuotaEntity_t) }
}

/// Compares two `kafka_common_quota_ClientQuotaEntity_t *` keys by value.
///
/// # Safety
///
/// `a` and `b` must be valid client-quota-entity handles, alive for this
/// call.
unsafe fn client_quota_entity_key_eq(a: *mut c_void, b: *mut c_void) -> bool {
    // SAFETY: Per this function's `# Safety`, `a` and `b` are valid client-quota-entity handles,
    // alive for this call, as `client_quota_entity_ref` requires; both borrows end with the
    // comparison.
    unsafe {
        client_quota_entity_ref(a as *const kafka_common_quota_ClientQuotaEntity_t, "a")
            == client_quota_entity_ref(b as *const kafka_common_quota_ClientQuotaEntity_t, "b")
    }
}

/// The sort key of an entity: its entries in type order (its `toString()`
/// prints an unordered map, so it cannot serve).
fn entity_sort_key(entity: &ClientQuotaEntity) -> Vec<(String, Option<String>)> {
    sorted_entries(entity)
        .into_iter()
        .map(|(t, n)| (t.to_string(), n.map(str::to_string)))
        .collect()
}

/// The C shape of the future's value: an owned map, sorted by the entity's
/// entries, of owned `kafka_common_quota_ClientQuotaEntity_t *` (compared
/// by value in `kafka_Map_get`) to owned `kafka_Map_t *` of owned `char *`
/// quota names (sorted) to owned `double *` quota values.
fn box_entities(entities: Entities) -> *mut kafka_Map_t {
    let mut outer: Vec<(ClientQuotaEntity, HashMap<String, f64>)> = entities.into_iter().collect();
    outer.sort_by_cached_key(|(entity, _)| entity_sort_key(entity));
    let entries = outer
        .into_iter()
        .map(|(entity, quotas)| {
            let sorted: BTreeMap<String, f64> = quotas.into_iter().collect();
            let quotas = box_string_keyed_map(
                sorted
                    .into_iter()
                    .map(|(name, value)| (name, Box::into_raw(Box::new(value)) as *mut c_void)),
                Some(destroy_boxed::<f64>),
            );
            (box_client_quota_entity(entity) as *mut c_void, quotas as *mut c_void)
        })
        .collect();
    box_map(
        entries,
        Some(destroy_client_quota_entity_element),
        Some(destroy_map_element),
        Some(client_quota_entity_key_eq),
    )
}

/// Reads the C shape built by [`box_entities`] back; `NULL` panics.
///
/// # Safety
///
/// `map` must be `NULL` or a valid map handle, alive and not mutated for this
/// call, whose keys are valid client-quota-entity handles and whose values
/// are `NULL` or valid map handles, likewise alive and not mutated, of valid
/// NUL-terminated strings to pointers to readable, aligned `double`s.
unsafe fn entities_of(map: *const kafka_Map_t, param: &'static str) -> Entities {
    // SAFETY: Per this function's `# Safety`, `map` is null or a valid map handle, alive and not
    // mutated for this call, as `require_map` requires; the borrow of its entries ends with the
    // call.
    unsafe { require_map(map, param) }
        .iter()
        .map(|&(entity, quotas)| {
            // SAFETY: Per this function's `# Safety`, the key `entity` is a valid
            // client-quota-entity handle, alive for this call, as `client_quota_entity_ref`
            // requires; the borrow ends with the `clone` below.
            let entity =
                unsafe { client_quota_entity_ref(entity as *const kafka_common_quota_ClientQuotaEntity_t, "entity") };
            // SAFETY: Per this function's `# Safety`, the value `quotas` is null or a valid map
            // handle, alive and not mutated for this call, as `require_map` requires.
            let quotas = unsafe { require_map(quotas as *const kafka_Map_t, "quotas") }
                .iter()
                .map(|&(name, value)| {
                    // SAFETY: Per this function's `# Safety`, the inner key `name` is a valid
                    // NUL-terminated string, as `c_str_to_string` requires, and the inner value
                    // `value` points at a readable, aligned `double`, which the read copies.
                    (
                        unsafe { c_str_to_string(require_element(name, "quotas") as *const c_char) },
                        *unsafe { require_element_ref::<f64>(value, "quotas") },
                    )
                })
                .collect();
            (entity.clone(), quotas)
        })
        .collect()
}

/// Hands `result` to C, binding the future it exposes to `ctx`.
pub(crate) fn box_describe_client_quotas_result(
    result: DescribeClientQuotasResult,
    ctx: &FutureCtx,
) -> *mut kafka_admin_DescribeClientQuotasResult_t {
    // SAFETY: `destroy_map_element` frees exactly the map `box_entities` makes through `box_map`,
    // and the handle holds only owned data and no thread-bound state, so it may be freed from any
    // thread and read from several at once, as `handle_future` requires.
    let entities = unsafe {
        ctx.handle_future(
            result.entities(),
            |entities| box_entities(entities) as *mut c_void,
            destroy_map_element,
        )
    };
    box_result(DescribeClientQuotasResultInner { entities }, ctx)
}

/// The handle `self_` points at.
///
/// # Safety
///
/// `self_` must be a live result handle, kept alive for `'a`.
unsafe fn handle<'a>(
    self_: *const kafka_admin_DescribeClientQuotasResult_t,
    param: &'static str,
) -> &'a ResultHandle<DescribeClientQuotasResultInner> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle kept alive for `'a`,
    // and every `kafka_admin_DescribeClientQuotasResult_t` is built by
    // `box_result::<DescribeClientQuotasResultInner, _>`, as `result_ref` requires.
    unsafe { result_ref(self_, param) }
}

/// Maps an entity to its configured quota value(s). Note if no value is defined for a quota type
/// for that entity's config, then it is not included in the resulting value map.
///
/// # Parameters
///
/// - `entities` - future for the collection of entities that matched the filter, whose value has
///   the shape `kafka_admin_DescribeClientQuotasResult_entities` documents; copied during the call
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `entities` must be a valid future handle whose value, when it has one,
/// is `NULL` or a valid map of the documented shape: valid
/// client-quota-entity handles to `NULL` or valid maps of valid NUL-terminated
/// strings to pointers to readable, aligned `double`s. The caller keeps
/// ownership of the future and of everything its value points at. The future
/// should already be complete (`kafka_common_KafkaFuture_is_done`): its
/// outcome is copied as it stands, and one still pending stands as one failed
/// with `kafka_common_Error_is_local_illegal_argument_error`. The returned
/// handle is owned and freed with `kafka_admin_DescribeClientQuotasResult_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_DescribeClientQuotasResult_new(
    entities: *const kafka_common_KafkaFuture_t,
) -> *mut kafka_admin_DescribeClientQuotasResult_t {
    // SAFETY: Per this function's `# Safety`, `entities` is a valid future handle, as
    // `kafka_common_KafkaFuture_is_done` requires; the borrow lasts for this call.
    let result: Result<Entities, Error> = if unsafe { kafka_common_KafkaFuture_is_done(entities) } == 0 {
        Err(Error::local_illegal_argument(
            "The future passed to DescribeClientQuotasResult must already be complete",
        ))
    } else {
        let mut error = ptr::null_mut();
        // SAFETY: Per this function's `# Safety`, `entities` is a valid future handle, and
        // `&mut error` points at a local null, so it is a valid slot, as
        // `kafka_common_KafkaFuture_get` requires.
        let value = unsafe { kafka_common_KafkaFuture_get(entities, std::ptr::null(), &mut error) };
        // SAFETY: `error` is null or the owned error handle `kafka_common_KafkaFuture_get` just
        // returned, not yet destroyed, as `take_error` requires; nothing uses it afterwards.
        match unsafe { take_error(error) } {
            Some(error) => Err(error),
            // SAFETY: `get` succeeded, so `value` is the future's value, borrowed from the future,
            // which the caller keeps alive for this call. Per this function's `# Safety` it is null
            // or a valid map of the documented shape, and nothing mutates it during the call, which
            // is what `entities_of` requires.
            None => Ok(unsafe { entities_of(value as *const kafka_Map_t, "entities") }),
        }
    };
    box_describe_client_quotas_result(
        DescribeClientQuotasResult::new(KafkaFuture::completed_future(result)),
        &FutureCtx::detached(),
    )
}

/// Returns a map from quota entity to a future which can be used to check the status of the
/// operation.
///
/// # Returns
///
/// The future of the matching quotas. Its `get` delivers a `kafka_Map_t *` owned
/// by the future: `kafka_common_quota_ClientQuotaEntity_t *` keys (sorted by entry, compared by
/// value in `kafka_Map_get`) to `kafka_Map_t *` values of `char *` quota names (sorted) to `double
/// *` quota values.
///
/// # Safety
///
/// `self_` must be a live result handle.
///
/// The returned future is borrowed from `self_`, valid until it is destroyed, and is never passed
/// to `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_DescribeClientQuotasResult_entities(
    self_: *const kafka_admin_DescribeClientQuotasResult_t,
) -> *const kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    unsafe { handle(self_, "self_") }.result.entities
}

/// Frees a result handle and the future borrowed from it; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned result handle not yet destroyed, that
/// no other call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_DescribeClientQuotasResult_destroy(
    self_: *mut kafka_admin_DescribeClientQuotasResult_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned result handle not yet
    // destroyed, that no other call uses at the same time and that is not used afterwards; every
    // `kafka_admin_DescribeClientQuotasResult_t` is built by
    // `box_result::<DescribeClientQuotasResultInner, _>`, as `destroy_result` requires.
    unsafe { destroy_result::<DescribeClientQuotasResultInner, _>(self_) }
}
