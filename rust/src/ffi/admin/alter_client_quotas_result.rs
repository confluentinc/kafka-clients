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

//! C bindings for `org.apache.kafka.clients.admin.AlterClientQuotasResult`.

use std::collections::HashMap;
use std::ffi::c_void;
use std::ptr;

use crate::admin::AlterClientQuotasResult;
use crate::common::quota::ClientQuotaEntity;
use crate::common::{Error, KafkaFuture};
use crate::ffi::admin::{FutureCtx, ResultHandle, box_result, destroy_result, result_ref};
use crate::ffi::common::quota::client_quota_entity::{
    box_client_quota_entity, client_quota_entity_ref, kafka_common_quota_ClientQuotaEntity_destroy,
    kafka_common_quota_ClientQuotaEntity_t, sorted_entries,
};
use crate::ffi::common::take_error;
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::{
    kafka_common_KafkaFuture_get, kafka_common_KafkaFuture_is_done, kafka_common_KafkaFuture_t,
};
use crate::ffi::precondition::{require_element, require_map};
use crate::ffi::util::kafka_Map_t;

/// Opaque handle to an [`AlterClientQuotasResult`], owned by the caller and
/// freed with [`kafka_admin_AlterClientQuotasResult_destroy`].
#[repr(C)]
pub struct kafka_admin_AlterClientQuotasResult_t {
    _private: [u8; 0],
}

/// Hands `result` to C, binding the futures it exposes to `ctx`.
pub(crate) fn box_alter_client_quotas_result(
    result: AlterClientQuotasResult,
    ctx: &FutureCtx,
) -> *mut kafka_admin_AlterClientQuotasResult_t {
    box_result(result, ctx)
}

/// The handle `self_` points at.
///
/// # Safety
///
/// `self_` must be a live result handle, kept alive for `'a`.
unsafe fn handle<'a>(
    self_: *const kafka_admin_AlterClientQuotasResult_t,
    param: &'static str,
) -> &'a ResultHandle<AlterClientQuotasResult> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle kept alive for `'a`,
    // and every `kafka_admin_AlterClientQuotasResult_t` is built by
    // `box_result::<AlterClientQuotasResult, _>` (in `box_alter_client_quotas_result`), as
    // `result_ref` requires.
    unsafe { result_ref(self_, param) }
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

/// The Rust `KafkaFuture<Void>` standing for a C future that is already
/// complete (see [`kafka_admin_AlterClientQuotasResult_new`]): its outcome
/// is copied; a future that is not yet complete yields one failed with the
/// translation of `IllegalArgumentException`.
///
/// # Safety
///
/// `future` must be a valid future handle.
unsafe fn resolved_void_future(future: *const kafka_common_KafkaFuture_t) -> KafkaFuture<()> {
    // SAFETY: Per this function's `# Safety`, `future` is a valid future handle, as
    // `kafka_common_KafkaFuture_is_done` requires; the borrow lasts for this call.
    if unsafe { kafka_common_KafkaFuture_is_done(future) } == 0 {
        return KafkaFuture::completed_future(Err(Error::local_illegal_argument(
            "The futures passed to AlterClientQuotasResult must already be complete",
        )));
    }
    let mut error = ptr::null_mut();
    // SAFETY: Per this function's `# Safety`, `future` is a valid future handle, and `&mut error`
    // points at a local, so it is a valid pointer, as `kafka_common_KafkaFuture_get` requires.
    let _value = unsafe { kafka_common_KafkaFuture_get(future, std::ptr::null(), &mut error) };
    // SAFETY: `error` is null or the owned error handle `kafka_common_KafkaFuture_get` just
    // returned, not yet destroyed, as `take_error` requires; nothing uses it afterwards.
    KafkaFuture::completed_future(unsafe { take_error(error) }.map_or(Ok(()), Err))
}

/// Maps an entity to its alteration result.
///
/// # Parameters
///
/// - `futures` - maps entity to its alteration result
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `futures` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `futures` panics; Java stores `null`.
///
/// # Safety
///
/// `futures` must be a valid map whose keys are valid client-quota-entity handles and whose
/// values are valid future handles. The caller keeps ownership of the map, its keys and its
/// futures. Each future should already be complete (`kafka_common_KafkaFuture_is_done`): its
/// outcome is copied as it stands, and one still pending stands as one failed with
/// `kafka_common_Error_is_local_illegal_argument_error`. The returned handle is owned and freed
/// with `kafka_admin_AlterClientQuotasResult_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterClientQuotasResult_new(
    futures: *const kafka_Map_t,
) -> *mut kafka_admin_AlterClientQuotasResult_t {
    // SAFETY: Per this function's `# Safety`, `futures` is a valid map handle. The borrow
    // of its entries ends with this call, while the caller keeps the map alive, and nothing mutates
    // it meanwhile: `kafka_Map_put`, its one mutator, requires that no other call uses the map at
    // the same time. That is what `require_map` requires.
    let futures: HashMap<ClientQuotaEntity, KafkaFuture<()>> = unsafe { require_map(futures, "futures") }
        .iter()
        .map(|&(k, v)| {
            (
                // SAFETY: Per this function's `# Safety`, the key `k` is a valid
                // client-quota-entity handle, which the caller keeps alive for this call, as
                // `client_quota_entity_ref` requires; the borrow ends with the `clone`.
                unsafe {
                    client_quota_entity_ref(
                        require_element(k, "futures") as *const kafka_common_quota_ClientQuotaEntity_t,
                        "futures",
                    )
                }
                .clone(),
                // SAFETY: Per this function's `# Safety`, the value `v` is a valid future handle,
                // as `resolved_void_future` requires.
                unsafe { resolved_void_future(v as *const kafka_common_KafkaFuture_t) },
            )
        })
        .collect();
    box_alter_client_quotas_result(AlterClientQuotasResult::new(futures), &FutureCtx::detached())
}

/// Returns a map from quota entity to a future which can be used to check the status of the
/// operation.
///
/// # Returns
///
/// A map, sorted by the entity's entries, of owned `kafka_common_quota_ClientQuotaEntity_t *` keys
/// (compared by value in `kafka_Map_get`) to owned `kafka_common_KafkaFuture_t *`
/// (`KafkaFuture<Void>`: `get` delivers `NULL`).
///
/// # Safety
///
/// `self_` must be a live result handle.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which frees the keys
/// and the futures.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterClientQuotasResult_values(
    self_: *const kafka_admin_AlterClientQuotasResult_t,
) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    let mut entries: Vec<(&ClientQuotaEntity, &KafkaFuture<()>)> = h.result.values().iter().collect();
    entries.sort_by_cached_key(|(entity, _)| entity_sort_key(entity));
    h.ctx.keyed_future_map(
        entries,
        |entity| box_client_quota_entity(entity.clone()) as *mut c_void,
        destroy_client_quota_entity_element,
        client_quota_entity_key_eq,
        FutureCtx::void_future,
    )
}

/// Returns a future which succeeds only if all quota alterations succeed.
///
/// # Returns
///
/// A `KafkaFuture<Void>` (its `get` delivers `NULL`) that succeeds once every quota alteration
/// succeeded.
///
/// # Safety
///
/// `self_` must be a live result handle.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_AlterClientQuotasResult_all(
    self_: *const kafka_admin_AlterClientQuotasResult_t,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live result handle, kept alive for this
    // call, as `handle` requires.
    let h = unsafe { handle(self_, "self_") };
    h.ctx.void_future(&h.result.all())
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
pub unsafe extern "C" fn kafka_admin_AlterClientQuotasResult_destroy(
    self_: *mut kafka_admin_AlterClientQuotasResult_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned result handle not yet
    // destroyed, that no other call uses at the same time and that is not used afterwards; every
    // `kafka_admin_AlterClientQuotasResult_t` is built by
    // `box_result::<AlterClientQuotasResult, _>`, as `destroy_result` requires.
    unsafe { destroy_result::<AlterClientQuotasResult, _>(self_) }
}
