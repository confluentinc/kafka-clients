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

//! `kafka_admin_NewTopic_t`: `org.apache.kafka.clients.admin.NewTopic`
//! (CLAUDE.md §4). Java's `Optional<Integer>` / `Optional<Short>` cross as
//! the scalar with `-1` for an absent value, which is also what Java's
//! getters return (`CreateTopicsRequest.NO_NUM_PARTITIONS` /
//! `NO_REPLICATION_FACTOR`). A `Map<Integer, List<Integer>>` crosses as a
//! `kafka_Map_t` of `int32_t *` keys to `kafka_List_t *` values holding
//! `int32_t *` elements.

use crate::common::Error;
use crate::ffi::precondition::{
    fail, require_element_ref, require_list, require_map, require_mut, require_ref, require_str,
};
use std::collections::BTreeMap;
use std::ffi::{CString, c_char, c_void};

use crate::admin::NewTopic;
use crate::ffi::ffi_guard;
use crate::ffi::util::{
    box_list, box_map, box_string_keyed_map, c_str_to_string, destroy_boxed, destroy_string_element, into_c_string,
    kafka_List_destroy, kafka_List_t, kafka_Map_t, owned_c_string,
};

/// Opaque handle to a [`NewTopic`].
#[repr(C)]
pub struct kafka_admin_NewTopic_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_NewTopic_t`] points at: the topic plus the
/// NUL-terminated name the string getter borrows out.
pub(crate) struct NewTopicInner {
    topic: NewTopic,
    name_c: CString,
}

impl NewTopicInner {
    pub(crate) fn new(topic: NewTopic) -> Self {
        let name_c = owned_c_string(topic.name());
        Self { topic, name_c }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `topic` must be a valid new-topic handle, kept alive for `'a`, during
/// which no setter runs on it.
unsafe fn inner_ref<'a>(topic: *const kafka_admin_NewTopic_t, param: &'static str) -> &'a NewTopicInner {
    // SAFETY: Per this function's `# Safety`, `topic` is a valid new-topic handle kept alive for
    // `'a`, during which no setter runs on it; every `kafka_admin_NewTopic_t` is the
    // `Box::into_raw` of a `Box<NewTopicInner>` (`box_new_topic`, the only producer), so the shared
    // reference is to a live `NewTopicInner` that nothing mutates while it is held.
    unsafe { require_ref::<_, NewTopicInner>(topic, param) }
}

/// The topic behind a handle.
///
/// # Safety
///
/// `topic` must be a valid new-topic handle, kept alive for `'a`, during
/// which no setter runs on it.
pub(crate) unsafe fn new_topic_ref<'a>(topic: *const kafka_admin_NewTopic_t, param: &'static str) -> &'a NewTopic {
    // SAFETY: Per this function's `# Safety`, `topic` is a valid new-topic handle kept alive for
    // `'a`, during which no setter runs on it, as `inner_ref` requires.
    &unsafe { inner_ref(topic, param) }.topic
}

/// Hands `topic` to C as an owned handle, freed with
/// [`kafka_admin_NewTopic_destroy`].
pub(crate) fn box_new_topic(topic: NewTopic) -> *mut kafka_admin_NewTopic_t {
    Box::into_raw(Box::new(NewTopicInner::new(topic))) as *mut kafka_admin_NewTopic_t
}

/// Reads a borrowed list of `const int32_t *` into values; `NULL` panics.
///
/// # Safety
///
/// `list` must be `NULL` or a valid list whose elements point at `int32_t`s,
/// kept alive and not mutated for this call.
unsafe fn list_i32(list: *const kafka_List_t, param: &'static str) -> Vec<i32> {
    // SAFETY: Per this function's `# Safety`, `list` is null or a valid list, alive and not mutated
    // for this call, as `require_list` requires; the borrowed slice is dropped before the call
    // returns.
    unsafe { require_list(list, param) }
        .iter()
        // SAFETY: Per this function's `# Safety`, each element of `list` points at a live
        // `int32_t`, read by copy while the list is alive.
        .map(|&element| *unsafe { require_element_ref::<i32>(element, param) })
        .collect()
}

/// Hands `values` to C as an owned list of `int32_t *`.
fn box_i32_list(values: &[i32]) -> *mut kafka_List_t {
    let elements = values.iter().map(|&v| Box::into_raw(Box::new(v)) as *mut c_void).collect();
    box_list(elements, Some(destroy_boxed::<i32>))
}

/// Frees a `kafka_List_t *` element of an owned container.
///
/// # Safety
///
/// `element` must be an owned list handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards.
unsafe fn destroy_list_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned list handle not yet destroyed,
    // that no other call uses at the same time and that is not used afterwards, as
    // `kafka_List_destroy` requires.
    unsafe { kafka_List_destroy(element as *mut kafka_List_t) };
}

/// Compares two `int32_t *` keys by value.
///
/// # Safety
///
/// `a` and `b` must each be `NULL` or point at an `int32_t`.
unsafe fn i32_key_eq(a: *mut c_void, b: *mut c_void) -> bool {
    if a.is_null() || b.is_null() {
        return a.is_null() && b.is_null();
    }
    // SAFETY: Both are non-null (checked above) and, per this function's `# Safety`, each points
    // at a live `int32_t`, read by copy.
    unsafe { *(a as *const i32) == *(b as *const i32) }
}

/// Reads a borrowed map of `const int32_t *` to `const kafka_List_t *` of
/// `const int32_t *`; `NULL` panics.
///
/// # Safety
///
/// `map` must be `NULL` or a valid map whose keys point at `int32_t`s and whose
/// values are valid lists whose elements point at `int32_t`s, all kept alive
/// and not mutated for this call.
unsafe fn map_replicas_assignments(map: *const kafka_Map_t, param: &'static str) -> BTreeMap<i32, Vec<i32>> {
    // SAFETY: Per this function's `# Safety`, `map` is null or a valid map, alive and not mutated
    // for this call, as `require_map` requires; the borrowed slice is dropped before the call
    // returns.
    unsafe { require_map(map, param) }
        .iter()
        .map(|&(k, v)| {
            // SAFETY: Per this function's `# Safety`, each key `k` of `map` points at a live `int32_t`,
            // read by copy, and each value `v` is a valid list whose elements point at `int32_t`s,
            // alive and not mutated for this call, as `list_i32` requires.
            (*unsafe { require_element_ref::<i32>(k, param) }, unsafe {
                list_i32(v as *const kafka_List_t, param)
            })
        })
        .collect()
}

/// A new topic that optionally defaults `num_partitions` and `replication_factor` to the broker
/// configurations for `num.partitions` and `default.replication.factor` respectively.
///
/// # Parameters
///
/// - `name` - the topic name.
/// - `num_partitions` - the number of partitions, `-1` for the broker default.
/// - `replication_factor` - the replication factor, `-1` for the broker default.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name` panics; Java stores `null`.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string. The returned handle is owned, freed with
/// [`kafka_admin_NewTopic_destroy`].
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_with_num_partitions_replication_factor(
    name: *const c_char,
    num_partitions: i32,
    replication_factor: i16,
) -> *mut kafka_admin_NewTopic_t {
    box_new_topic(NewTopic::with_num_partitions_replication_factor(
        // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
        // `require_str` requires.
        unsafe { require_str(name, "name") },
        (num_partitions >= 0).then_some(num_partitions),
        (replication_factor >= 0).then_some(replication_factor),
    ))
}

/// `new NewTopic(String name, Map<Integer, List<Integer>> replicasAssignments)`: a borrowed map of
/// `const int32_t *` partition ids to `const kafka_List_t *` of `const int32_t *` broker ids,
/// copied.
///
/// # Parameters
///
/// - `name` - the topic name.
/// - `replicas_assignments` - a map from partition id to replica ids (i.e. broker ids). Although
///   not enforced, it is generally a good idea for all partitions to have the same number of
///   replicas. The first replica will be treated as the preferred leader.
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` if `name` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `name` panics; Java stores `null`.
///
/// # Safety
///
/// `name` must be a valid NUL-terminated string and `replicas_assignments`
/// a valid map whose keys point at `int32_t`s and whose values are
/// valid lists whose elements point at `int32_t`s, all kept alive and not
/// mutated for this call.
///
/// The returned handle is owned by the caller, freed with `kafka_admin_NewTopic_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_with_replicas_assignments(
    name: *const c_char,
    replicas_assignments: *const kafka_Map_t,
) -> *mut kafka_admin_NewTopic_t {
    // SAFETY: Per this function's `# Safety`, `name` is a valid NUL-terminated string, as
    // `require_str` requires, and `replicas_assignments` a valid map of the shape
    // `map_replicas_assignments` requires, kept alive and not mutated for this call.
    box_new_topic(NewTopic::with_replicas_assignments(
        unsafe { require_str(name, "name") },
        unsafe { map_replicas_assignments(replicas_assignments, "replicas_assignments") },
    ))
}

/// Returns the name of the topic to be created.
///
/// # Returns
///
/// The name of the topic to be created.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle. The returned string is borrowed, valid as long as the
/// topic, never passed to `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_name(self_: *const kafka_admin_NewTopic_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `inner_ref`
    // requires; the returned pointer borrows `name_c`, which no setter replaces and which lives as
    // long as the handle.
    unsafe { inner_ref(self_, "self_") }.name_c.as_ptr()
}

/// The number of partitions for the new topic or -1 if a replica assignment has been specified.
///
/// # Returns
///
/// The count, `-1` (`CreateTopicsRequest.NO_NUM_PARTITIONS`) also when the broker default applies.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_num_partitions(self_: *const kafka_admin_NewTopic_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `new_topic_ref`
    // requires.
    unsafe { new_topic_ref(self_, "self_") }.num_partitions()
}

/// The replication factor for the new topic or -1 if a replica assignment has been specified.
///
/// # Returns
///
/// The factor, `-1` (`CreateTopicsRequest.NO_REPLICATION_FACTOR`) also when the broker default
/// applies.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_replication_factor(self_: *const kafka_admin_NewTopic_t) -> i16 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `new_topic_ref`
    // requires.
    unsafe { new_topic_ref(self_, "self_") }.replication_factor()
}

/// A map from partition id to replica ids (i.e. broker ids) or `NULL` if the number of partitions
/// and replication factor have been specified instead.
///
/// # Returns
///
/// A map of `int32_t *` partition ids, in ascending order (`kafka_Map_get` comparing by value),
/// to `kafka_List_t *` of `int32_t *` broker ids, or `NULL`.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle. The returned map is owned, freed together with its
/// entries by `kafka_Map_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_replicas_assignments(
    self_: *const kafka_admin_NewTopic_t,
) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `new_topic_ref`
    // requires.
    match unsafe { new_topic_ref(self_, "self_") }.replicas_assignments() {
        None => std::ptr::null_mut(),
        Some(assignments) => {
            let entries = assignments
                .iter()
                .map(|(&partition, brokers)| {
                    (
                        Box::into_raw(Box::new(partition)) as *mut c_void,
                        box_i32_list(brokers) as *mut c_void,
                    )
                })
                .collect();
            box_map(
                entries,
                Some(destroy_boxed::<i32>),
                Some(destroy_list_element),
                Some(i32_key_eq),
            )
        },
    }
}

/// Set the configuration to use on the new topic.
///
/// # Parameters
///
/// - `configs` - The configuration map, copied; `NULL` clears it.
///
/// # Panics
///
/// - `LocalNullPointerError` if a value is `NULL`, a value the broker rejects with `INVALID_CONFIG`;
///   the configs are then left unchanged
///
/// # Safety
///
/// `self_` must be a valid new-topic handle that no other call uses at the
/// same time, and `configs` `NULL` or a valid map whose keys and values are
/// NUL-terminated strings.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_set_configs(
    self_: *mut kafka_admin_NewTopic_t,
    configs: *const kafka_Map_t,
) {
    let configs: Option<BTreeMap<String, String>> = if configs.is_null() {
        None
    } else {
        // SAFETY: `configs` is non-null (checked above) and, per this function's `# Safety`, a
        // valid map, kept alive by the caller for this call, which is as long as the borrow of its
        // entries lasts, as `require_map` requires.
        let entries = unsafe { require_map(configs, "configs") };
        let mut copied = BTreeMap::new();
        for &(name, value) in entries.iter() {
            // SAFETY: Per this function's `# Safety`, every key is a NUL-terminated string, as
            // `c_str_to_string` requires; it is copied.
            let name = unsafe { c_str_to_string(name as *const c_char) };
            // A `NULL` value is refused before `self_` is touched, since reading it would be
            // undefined behaviour.
            if value.is_null() {
                fail(Error::local_null_pointer(format!(
                    "The value of config {name} must not be null"
                )));
            }
            // SAFETY: `value` is non-null (checked above) and, per this function's `# Safety`, a
            // NUL-terminated string, as `c_str_to_string` requires; it is copied.
            copied.insert(name, unsafe { c_str_to_string(value as *const c_char) });
        }
        Some(copied)
    };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle that no other
    // call uses at the same time; every handle is the `Box::into_raw` of a `Box<NewTopicInner>`
    // (`box_new_topic`), so the exclusive reference is to a live `NewTopicInner` that nothing else
    // reads or writes until it is dropped at the end of this call.
    let inner = unsafe { require_mut::<_, NewTopicInner>(self_, "self_") };
    inner.topic = inner.topic.clone().set_configs(configs);
}

/// The configuration for the new topic or `NULL` if no configs ever specified.
///
/// # Returns
///
/// A map of `char *` names to `char *` values, in ascending name order; or `NULL`.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle. The returned map is owned, freed together with its
/// entries by `kafka_Map_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_configs(self_: *const kafka_admin_NewTopic_t) -> *mut kafka_Map_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `new_topic_ref`
    // requires.
    unsafe { new_topic_ref(self_, "self_") }
        .configs()
        .map_or(std::ptr::null_mut(), |configs| {
            box_string_keyed_map(
                configs.iter().map(|(name, value)| (name, into_c_string(value) as *mut c_void)),
                Some(destroy_string_element),
            )
        })
}

/// Returns the text form of the topic.
///
/// # Returns
///
/// The text form of the topic.
///
/// # Safety
///
/// `self_` must be a valid new-topic handle. The returned string is owned, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_to_string(self_: *const kafka_admin_NewTopic_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid new-topic handle, kept alive for
    // this call, and `kafka_admin_NewTopic_set_configs`, the only setter, requires that no other
    // call uses the handle at the same time, so none runs during the borrow, as `new_topic_ref`
    // requires.
    into_c_string(&unsafe { new_topic_ref(self_, "self_") }.to_string())
}

/// Frees an owned topic handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned topic handle not yet destroyed, that no
/// other call uses at the same time; it is not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_NewTopic_destroy(self_: *mut kafka_admin_NewTopic_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // topic handle not yet destroyed, that no other call uses at the same time and that is not
        // used afterwards; every handle is the `Box::into_raw` of a `Box<NewTopicInner>`
        // (`box_new_topic`), so `from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut NewTopicInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::error_predicates::kafka_common_Error_is_local_null_pointer_error;
    use crate::ffi::util::{
        kafka_List_add, kafka_List_get, kafka_List_new, kafka_List_size, kafka_Map_destroy, kafka_Map_get,
        kafka_Map_key, kafka_Map_new, kafka_Map_put, kafka_Map_size, kafka_Map_value, kafka_string_destroy,
    };

    #[test]
    fn counts_constructor_maps_minus_one_to_defaults() {
        // SAFETY: Test code: `topic` is the owned handle the factory returned, used only on this
        // thread and destroyed once, last; the name it lends is read while `topic` is alive. The
        // first `configs` owns nothing and holds two NUL-terminated string literals, alive until
        // `kafka_admin_NewTopic_set_configs` copied them, then destroyed once; the second is the
        // owned map `kafka_admin_NewTopic_configs` returned, looked up by a NUL-terminated key and
        // destroyed once; `s` is the owned string `kafka_admin_NewTopic_to_string` returned, read
        // while alive and freed once with `kafka_string_destroy`; destroying null is a no-op.
        unsafe {
            let topic = kafka_admin_NewTopic_with_num_partitions_replication_factor(c"orders".as_ptr(), 3, -1);
            assert_eq!(
                *new_topic_ref(topic, "topic"),
                NewTopic::with_num_partitions_replication_factor("orders", Some(3), None)
            );
            assert_eq!(CStr::from_ptr(kafka_admin_NewTopic_name(topic)).to_str().unwrap(), "orders");
            assert_eq!(kafka_admin_NewTopic_num_partitions(topic), 3);
            assert_eq!(kafka_admin_NewTopic_replication_factor(topic), -1);
            assert!(kafka_admin_NewTopic_replicas_assignments(topic).is_null());
            assert!(kafka_admin_NewTopic_configs(topic).is_null());

            let configs = kafka_Map_new();
            kafka_Map_put(
                configs,
                c"retention.ms".as_ptr() as *mut c_void,
                c"1000".as_ptr() as *mut c_void,
            );
            kafka_admin_NewTopic_set_configs(topic, configs);
            kafka_Map_destroy(configs);
            let configs = kafka_admin_NewTopic_configs(topic);
            assert_eq!(kafka_Map_size(configs), 1);
            assert_eq!(
                CStr::from_ptr(kafka_Map_get(configs, c"retention.ms".as_ptr() as *mut c_void) as *const c_char)
                    .to_str()
                    .unwrap(),
                "1000"
            );
            kafka_Map_destroy(configs);
            let s = kafka_admin_NewTopic_to_string(topic);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), new_topic_ref(topic, "topic").to_string());
            kafka_string_destroy(s);
            kafka_admin_NewTopic_destroy(topic);
            kafka_admin_NewTopic_destroy(ptr::null_mut());
        }
    }

    /// New test, no Java original: Java's `configs(Map)` stores the map as
    /// given (`NewTopic#configs(Map)`), so a `NULL` map clears the configs,
    /// `configs()` returning `NULL` again.
    #[test]
    fn set_configs_null_map_clears() {
        // SAFETY: Test code: `topic` is the owned handle the factory returned, used only on this
        // thread and destroyed once, last. `configs` owns nothing and holds NUL-terminated string
        // literals, alive until `kafka_admin_NewTopic_set_configs` copied them, then destroyed once.
        unsafe {
            let topic = kafka_admin_NewTopic_with_num_partitions_replication_factor(c"orders".as_ptr(), 1, 1);
            let configs = kafka_Map_new();
            kafka_Map_put(
                configs,
                c"cleanup.policy".as_ptr() as *mut c_void,
                c"compact".as_ptr() as *mut c_void,
            );
            kafka_admin_NewTopic_set_configs(topic, configs);
            kafka_Map_destroy(configs);
            assert_eq!(
                new_topic_ref(topic, "topic").configs(),
                Some(&BTreeMap::from([("cleanup.policy".to_string(), "compact".to_string())]))
            );

            kafka_admin_NewTopic_set_configs(topic, ptr::null());
            assert_eq!(new_topic_ref(topic, "topic").configs(), None);
            assert!(kafka_admin_NewTopic_configs(topic).is_null());
            kafka_admin_NewTopic_destroy(topic);
        }
    }

    /// New test, no Java original: a `NULL` config value breaks
    /// `kafka_admin_NewTopic_set_configs`' `# Safety` (the broker would reject
    /// it), so it panics before touching the topic; the `_err` twin, the form
    /// the bindings call, reports the panic and the configs stay as they were.
    #[test]
    fn set_configs_panics_on_a_null_value() {
        // SAFETY: Test code: `topic` is the owned handle the factory returned, used only on this
        // thread and destroyed once, last. Each `configs` owns nothing and holds NUL-terminated
        // string literals or a null value, alive until the call returned, then destroyed once.
        // `err` is a valid slot, null on entry; the error stored there is read while alive and
        // destroyed once.
        unsafe {
            let topic = kafka_admin_NewTopic_with_num_partitions_replication_factor(c"orders".as_ptr(), 1, 1);
            let configs = kafka_Map_new();
            kafka_Map_put(
                configs,
                c"cleanup.policy".as_ptr() as *mut c_void,
                c"compact".as_ptr() as *mut c_void,
            );
            kafka_admin_NewTopic_set_configs(topic, configs);
            kafka_Map_destroy(configs);

            let configs = kafka_Map_new();
            kafka_Map_put(configs, c"retention.ms".as_ptr() as *mut c_void, ptr::null_mut());
            let mut err = ptr::null_mut();
            kafka_admin_NewTopic_set_configs_err(topic, configs, &mut err);
            kafka_Map_destroy(configs);
            assert!(!err.is_null());
            assert_eq!(kafka_common_Error_is_local_null_pointer_error(err), 1);
            assert_eq!(
                CStr::from_ptr(kafka_common_Error_message(err)).to_str().unwrap(),
                "The value of config retention.ms must not be null"
            );
            kafka_common_Error_destroy(err);
            assert_eq!(
                new_topic_ref(topic, "topic").configs(),
                Some(&BTreeMap::from([("cleanup.policy".to_string(), "compact".to_string())]))
            );
            kafka_admin_NewTopic_destroy(topic);
        }
    }

    #[test]
    fn assignments_constructor_copies_and_returns_the_map() {
        // SAFETY: Test code: `brokers` owns nothing and holds pointers to the locals `b1` and `b2`;
        // `assignments` owns nothing and maps a pointer to the local `partition` to `brokers`; all
        // outlive their use and stay alive until `kafka_admin_NewTopic_with_replicas_assignments`
        // copied them, then each container is destroyed once, the map first, which leaves `brokers`
        // alone. `topic` is the owned handle that call returned, destroyed once, last; `map` is the
        // owned map `kafka_admin_NewTopic_replicas_assignments` returned, whose keys point at
        // `int32_t`s and whose values are lists of `int32_t *`, looked up with a pointer to the
        // local `lookup`, read while alive and destroyed once, which frees `list` with it.
        unsafe {
            let brokers = kafka_List_new();
            let (mut b1, mut b2) = (1_i32, 2_i32);
            kafka_List_add(brokers, &mut b1 as *mut i32 as *mut c_void);
            kafka_List_add(brokers, &mut b2 as *mut i32 as *mut c_void);
            let assignments = kafka_Map_new();
            let mut partition = 0_i32;
            kafka_Map_put(assignments, &mut partition as *mut i32 as *mut c_void, brokers as *mut c_void);
            let topic = kafka_admin_NewTopic_with_replicas_assignments(c"orders".as_ptr(), assignments);
            kafka_Map_destroy(assignments);
            kafka_List_destroy(brokers);

            let expected = NewTopic::with_replicas_assignments("orders", BTreeMap::from([(0, vec![1, 2])]));
            assert_eq!(*new_topic_ref(topic, "topic"), expected);
            assert_eq!(kafka_admin_NewTopic_num_partitions(topic), -1);
            let map = kafka_admin_NewTopic_replicas_assignments(topic);
            assert_eq!(kafka_Map_size(map), 1);
            assert_eq!(*(kafka_Map_key(map, 0) as *const i32), 0);
            let mut lookup = 0_i32;
            let list = kafka_Map_get(map, &mut lookup as *mut i32 as *mut c_void) as *const kafka_List_t;
            assert_eq!(list, kafka_Map_value(map, 0) as *const kafka_List_t);
            assert_eq!(kafka_List_size(list), 2);
            assert_eq!(*(kafka_List_get(list, 1) as *const i32), 2);
            kafka_Map_destroy(map);
            kafka_admin_NewTopic_destroy(topic);
        }
    }
}
