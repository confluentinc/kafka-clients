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

//! `kafka_common_quota_ClientQuotaEntity_t`:
//! `org.apache.kafka.common.quota.ClientQuotaEntity` (CLAUDE.md §4).
//!
//! Java's entity is a `Map<String, String>` from entity type (`"user"`,
//! `"client-id"`, `"ip"`) to entity name, with a **null value meaning the
//! built-in default entity** for that type — the `--entity-default` of the
//! command-line tools — which is not the same as the type being absent from the
//! map, and not the same as the name `""`. The C map keeps all three apart:
//! absence is the key not being present, the default entity is a `NULL` value,
//! and `""` is a pointer to an empty string.

use crate::ffi::precondition::{require_map, require_ref};
use std::ffi::{c_char, c_void};
use std::ptr;

use crate::common::quota::ClientQuotaEntity;
use crate::ffi::ffi_guard;
use crate::ffi::util::{
    box_string_keyed_map, c_str_to_option, c_str_to_string, destroy_string_element, into_c_string, kafka_Map_t,
};

/// Opaque handle to a [`ClientQuotaEntity`].
///
/// Points at the entity itself: every getter returns an owned value, so no
/// NUL-terminated cache is needed.
#[repr(C)]
pub struct kafka_common_quota_ClientQuotaEntity_t {
    _private: [u8; 0],
}

/// The entity behind a handle.
///
/// # Safety
///
/// `entity` must be a valid client-quota-entity handle, alive for `'a`.
pub(crate) unsafe fn client_quota_entity_ref<'a>(
    entity: *const kafka_common_quota_ClientQuotaEntity_t,
    param: &'static str,
) -> &'a ClientQuotaEntity {
    // SAFETY: Per this function's `# Safety`, `entity` is a valid client-quota-entity handle alive
    // for `'a`, so it points at a live `ClientQuotaEntity`: the `Box::into_raw` of
    // `box_client_quota_entity`, or an entity a parent (an alteration or an admin result) owns and
    // hands out through `client_quota_entity_ptr`, which lives as long as that parent. Nothing
    // mutates a `ClientQuotaEntity` while a handle to it exists, so the shared reference is sound
    // for `'a`.
    unsafe { require_ref::<_, ClientQuotaEntity>(entity, param) }
}

/// A borrowed handle on `entity`, valid as long as `entity`.
pub(crate) fn client_quota_entity_ptr(entity: &ClientQuotaEntity) -> *const kafka_common_quota_ClientQuotaEntity_t {
    entity as *const ClientQuotaEntity as *const kafka_common_quota_ClientQuotaEntity_t
}

/// Hands `entity` to C as an owned handle, freed with
/// `kafka_common_quota_ClientQuotaEntity_destroy`.
pub(crate) fn box_client_quota_entity(entity: ClientQuotaEntity) -> *mut kafka_common_quota_ClientQuotaEntity_t {
    Box::into_raw(Box::new(entity)) as *mut kafka_common_quota_ClientQuotaEntity_t
}

/// The entries sorted by entity type, so that index addressing through the C
/// map and the ordering of entities inside a result are reproducible; Java's
/// map is unordered.
pub(crate) fn sorted_entries(entity: &ClientQuotaEntity) -> Vec<(&str, Option<&str>)> {
    let mut entries: Vec<(&str, Option<&str>)> =
        entity.entries().iter().map(|(t, n)| (t.as_str(), n.as_deref())).collect();
    entries.sort_unstable();
    entries
}

/// `new ClientQuotaEntity(Map<String, String> entries)`: `entries` maps entity-type strings to
/// entity-name strings, a `NULL` value naming the built-in default entity for its type. The map and
/// its strings are copied during the call.
///
/// # Parameters
///
/// - `entries` - maps entity type to its name
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `entries` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `entries` panics; Java stores `null`.
///
/// # Safety
///
/// `entries` must be a valid map of NUL-terminated keys and NUL-terminated or
/// `NULL` values.
///
/// The returned handle is owned by the caller, freed with
/// `kafka_common_quota_ClientQuotaEntity_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaEntity_new(
    entries: *const kafka_Map_t,
) -> *mut kafka_common_quota_ClientQuotaEntity_t {
    // SAFETY: Per this function's `# Safety`, `entries` is a valid map, which the caller keeps
    // alive and does not mutate for this call, as `require_map` requires; the borrow of its entries
    // ends when they are collected.
    let entries = unsafe { require_map(entries, "entries") }
        .iter()
        .map(|&(k, v)| {
            // SAFETY: Per this function's `# Safety`, every key of `entries` is a valid
            // NUL-terminated string, as `c_str_to_string` requires, and every value is null or one,
            // as `c_str_to_option` requires; both are copied into owned values, so nothing borrows
            // the map after this call.
            (unsafe { c_str_to_string(k as *const c_char) }, unsafe {
                c_str_to_option(v as *const c_char)
            })
        })
        .collect();
    box_client_quota_entity(ClientQuotaEntity::new(entries))
}

/// Returns 1 if `entity_type` is one of `user`, `client-id` or `ip`, else 0.
///
/// # Parameters
///
/// - `entity_type` - the entity type to check
///
/// # Returns
///
/// 1 if `entity_type` is one of `user`, `client-id` or `ip`, else 0.
///
/// # Safety
///
/// `entity_type` must be a valid NUL-terminated string.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaEntity_is_valid_entity_type(entity_type: *const c_char) -> i8 {
    // SAFETY: Per this function's `# Safety`, `entity_type` is a valid NUL-terminated string, as
    // `c_str_to_string` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    i8::from(ClientQuotaEntity::is_valid_entity_type(&unsafe {
        c_str_to_string(entity_type)
    }))
}

/// `entries()`.
///
/// # Returns
///
/// map of entity type to its name
///
/// # Safety
///
/// `self_` must be a valid client-quota-entity handle.
/// The returned map is owned, its entries sorted by entity type, a `NULL` value meaning the
/// built-in default entity; `kafka_Map_destroy` frees it and its strings.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaEntity_entries(
    self_: *const kafka_common_quota_ClientQuotaEntity_t,
) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid client-quota-entity handle, as
    // `client_quota_entity_ref` requires; the result is copied into an owned value before return,
    // so the borrow lasts for this call only.
    let entries = sorted_entries(unsafe { client_quota_entity_ref(self_, "self_") })
        .into_iter()
        .map(|(t, n)| (t, n.map_or(ptr::null_mut(), |n| into_c_string(n) as *mut c_void)));
    box_string_keyed_map(entries, Some(destroy_string_element))
}

/// Returns the string form of this client-quota-entity.
///
/// # Returns
///
/// the string form of this client-quota-entity.
///
/// # Safety
///
/// `self_` must be a valid client-quota-entity handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaEntity_to_string(
    self_: *const kafka_common_quota_ClientQuotaEntity_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid client-quota-entity handle, as
    // `client_quota_entity_ref` requires; the result is copied into an owned value before return,
    // so the borrow lasts for this call only.
    into_c_string(&unsafe { client_quota_entity_ref(self_, "self_") }.to_string())
}

/// Frees an owned entity handle. Null is a no-op; an entity borrowed from a
/// result or an alteration is never passed here.
///
/// # Safety
///
/// `self_` must be null or an owned entity handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaEntity_destroy(
    self_: *mut kafka_common_quota_ClientQuotaEntity_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // entity handle not yet destroyed, i.e. the `Box::into_raw` of a `ClientQuotaEntity` in
        // `box_client_quota_entity` (an entity borrowed from a result or an alteration is never
        // passed here), so `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut ClientQuotaEntity) });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ffi::{CStr, CString};

    use super::*;
    use crate::ffi::util::{
        kafka_Map_destroy, kafka_Map_key, kafka_Map_new, kafka_Map_put, kafka_Map_size, kafka_Map_value,
        kafka_string_destroy,
    };

    pub(crate) fn quota_entity(entries: &[(&str, Option<&str>)]) -> ClientQuotaEntity {
        ClientQuotaEntity::new(entries.iter().map(|(t, n)| (t.to_string(), n.map(str::to_string))).collect())
    }

    unsafe fn entry_at(map: *const kafka_Map_t, index: i32) -> (String, Option<String>) {
        // SAFETY: Test code: callers pass a live map from
        // `kafka_common_quota_ClientQuotaEntity_entries` and an index below its size, and its keys
        // are NUL-terminated strings the map owns, read before it is destroyed.
        let key = unsafe { CStr::from_ptr(kafka_Map_key(map, index) as *const c_char) };
        // SAFETY: Test code: callers pass a live map from
        // `kafka_common_quota_ClientQuotaEntity_entries` and an index below its size.
        let value = unsafe { kafka_Map_value(map, index) } as *const c_char;
        // SAFETY: Test code: a non-null value of a map from
        // `kafka_common_quota_ClientQuotaEntity_entries` is a NUL-terminated string the map owns,
        // read before it is destroyed.
        let value = (!value.is_null()).then(|| unsafe { CStr::from_ptr(value) }.to_str().unwrap().to_string());
        (key.to_str().unwrap().to_string(), value)
    }

    #[test]
    fn entries_distinguish_the_default_entity_from_the_empty_name() {
        let entity = quota_entity(&[("user", None), ("client-id", Some("")), ("ip", Some("10.0.0.1"))]);
        // SAFETY: Test code: `client_quota_entity_ptr` borrows `entity`, which outlives the call;
        // the returned map is read through `entry_at` with indices below its size and destroyed
        // once.
        unsafe {
            let map = kafka_common_quota_ClientQuotaEntity_entries(client_quota_entity_ptr(&entity));
            assert_eq!(kafka_Map_size(map), 3);
            // Sorted by entity type: client-id, ip, user. Present but empty is
            // a pointer to "", not null; the default entity is null.
            assert_eq!(entry_at(map, 0), ("client-id".to_string(), Some(String::new())));
            assert_eq!(entry_at(map, 1), ("ip".to_string(), Some("10.0.0.1".to_string())));
            assert_eq!(entry_at(map, 2), ("user".to_string(), None));
            kafka_Map_destroy(map);
        }
    }

    #[test]
    fn constructor_round_trips_through_the_c_map() {
        let user = CString::new("user").unwrap();
        let alice = CString::new("alice").unwrap();
        let client_id = CString::new("client-id").unwrap();
        // SAFETY: Test code: the input map from `kafka_Map_new` borrows the `CString`s, which
        // outlive it, and is destroyed after the constructor copies it; the entity and the string
        // are destroyed once.
        unsafe {
            let map = kafka_Map_new();
            kafka_Map_put(map, user.as_ptr() as *mut c_void, alice.as_ptr() as *mut c_void);
            kafka_Map_put(map, client_id.as_ptr() as *mut c_void, ptr::null_mut());
            let entity = kafka_common_quota_ClientQuotaEntity_new(map);
            kafka_Map_destroy(map);

            let expected = ClientQuotaEntity::new(HashMap::from([
                ("user".to_string(), Some("alice".to_string())),
                ("client-id".to_string(), None),
            ]));
            assert_eq!(*client_quota_entity_ref(entity, "entity"), expected);
            // Compared against the same instance: `Display` walks the entity's
            // `HashMap`, whose order differs between two equal maps.
            let s = kafka_common_quota_ClientQuotaEntity_to_string(entity);
            assert_eq!(
                CStr::from_ptr(s).to_str().unwrap(),
                client_quota_entity_ref(entity, "entity").to_string()
            );
            kafka_string_destroy(s);
            kafka_common_quota_ClientQuotaEntity_destroy(entity);
            kafka_common_quota_ClientQuotaEntity_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn is_valid_entity_type_follows_java() {
        for (name, valid) in [("user", 1), ("client-id", 1), ("ip", 1), ("group", 0), ("", 0)] {
            let c = CString::new(name).unwrap();
            assert_eq!(
                // SAFETY: Test code: `c` is a `CString` that outlives the call reading it.
                unsafe { kafka_common_quota_ClientQuotaEntity_is_valid_entity_type(c.as_ptr()) },
                valid,
                "{name}"
            );
        }
    }

    #[test]
    fn sorted_entries_order_entities_reproducibly() {
        let a = quota_entity(&[("user", Some("alice")), ("client-id", None)]);
        let b = quota_entity(&[("ip", Some("10.0.0.1"))]);
        assert_eq!(sorted_entries(&a), vec![("client-id", None), ("user", Some("alice"))]);
        assert!(sorted_entries(&a) < sorted_entries(&b));
    }
}
