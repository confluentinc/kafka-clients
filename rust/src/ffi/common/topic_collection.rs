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

//! `kafka_common_TopicCollection_t`: `org.apache.kafka.common.TopicCollection`
//! (CLAUDE.md §4).
//!
//! Java's abstract class has two subclasses built by the static factories
//! `ofTopicIds` / `ofTopicNames`; the Rust enum's two data-carrying variants
//! follow the enum rule for variants with data (§4, "Enums"): each is built
//! by its Java static factory and returned owned, beside
//! `kafka_common_TopicCollection_e` and `__enum` for a `switch`. There is no
//! per-variant constructor: a variant wraps its subclass
//! (`TopicCollection::TopicIds(TopicIdCollection)`), whose constructor is
//! private as Java's is, so C never holds the subclass handle the constructor
//! would take.

#![expect(non_camel_case_types)]

use crate::common::TopicCollection;
use crate::ffi::common::uuid::list_uuids;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;
use crate::ffi::util::{kafka_List_t, list_strings};

/// Opaque handle to a [`TopicCollection`].
#[repr(C)]
pub struct kafka_common_TopicCollection_t {
    _private: [u8; 0],
}

/// The variants of [`TopicCollection`], for a `switch` over
/// `kafka_common_TopicCollection__enum`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_TopicCollection_e {
    /// `TopicCollection::TopicIds`: Java's `TopicIdCollection`.
    kafka_common_TopicCollection_TOPIC_IDS = 0,
    /// `TopicCollection::TopicNames`: Java's `TopicNameCollection`.
    kafka_common_TopicCollection_TOPIC_NAMES = 1,
}

/// The value an `_err` twin returning [`kafka_common_TopicCollection_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_TopicCollection_e {
    fn fail() -> Self {
        Self::kafka_common_TopicCollection_TOPIC_IDS
    }
}

/// Returns which variant `self_` holds.
///
/// # Returns
///
/// Which variant `self_` holds.
///
/// # Safety
///
/// `self_` must be a valid topic-collection handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_TopicCollection__enum(
    self_: *const kafka_common_TopicCollection_t,
) -> kafka_common_TopicCollection_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid topic-collection handle, as
    // `topic_collection_ref` requires; the reference is used only for the match.
    match unsafe { topic_collection_ref(self_, "self_") } {
        TopicCollection::TopicIds(_) => kafka_common_TopicCollection_e::kafka_common_TopicCollection_TOPIC_IDS,
        TopicCollection::TopicNames(_) => kafka_common_TopicCollection_e::kafka_common_TopicCollection_TOPIC_NAMES,
    }
}

/// The collection behind a handle.
///
/// # Safety
///
/// `topics` must be a valid topic-collection handle, alive for `'a`.
pub(crate) unsafe fn topic_collection_ref<'a>(
    topics: *const kafka_common_TopicCollection_t,
    param: &'static str,
) -> &'a TopicCollection {
    // SAFETY: Per this function's `# Safety`, `topics` is a valid topic-collection handle alive for
    // `'a`, i.e. the `Box::into_raw` of a `TopicCollection` in `boxed`, the only function that
    // makes one, not yet destroyed. No call mutates a `TopicCollection` handle, so the shared
    // reference is sound for `'a`.
    unsafe { require_ref::<_, TopicCollection>(topics, param) }
}

fn boxed(topics: TopicCollection) -> *mut kafka_common_TopicCollection_t {
    Box::into_raw(Box::new(topics)) as *mut kafka_common_TopicCollection_t
}

/// Creates a topic-id collection.
///
/// # Parameters
///
/// - `topics` - the topic ids, a list of `const kafka_common_Uuid_t *`, copied; must not be `NULL`
///
/// # Returns
///
/// A collection of topics by ID.
///
/// # Safety
///
/// `topics` must be a valid list of uuid handles. The returned handle is owned, freed
/// with `kafka_common_TopicCollection_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_TopicCollection_of_topic_ids(
    topics: *const kafka_List_t,
) -> *mut kafka_common_TopicCollection_t {
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of uuid handles, as
    // `list_uuids` requires; the uuids are copied out, so nothing borrows the list after this call.
    boxed(TopicCollection::of_topic_ids(unsafe { list_uuids(topics, "topics") }))
}

/// Creates a topic-name collection.
///
/// # Parameters
///
/// - `topics` - the topic names, a list of `const char *`, copied; must not be `NULL`
///
/// # Returns
///
/// A collection of topics by name.
///
/// # Safety
///
/// `topics` must be a valid list of NUL-terminated strings. The returned handle is
/// owned, freed with `kafka_common_TopicCollection_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_TopicCollection_of_topic_names(
    topics: *const kafka_List_t,
) -> *mut kafka_common_TopicCollection_t {
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of NUL-terminated
    // strings, as `list_strings` requires; the strings are copied into owned `String`s, so nothing
    // borrows the list after this call.
    boxed(TopicCollection::of_topic_names(unsafe { list_strings(topics, "topics") }))
}

/// Frees an owned topic-collection handle. Null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_TopicCollection_destroy(self_: *mut kafka_common_TopicCollection_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, i.e. the `Box::into_raw` of `boxed`, so `Box::from_raw`
        // reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut TopicCollection) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CString, c_void};
    use std::ptr;

    use super::*;
    use crate::common::Uuid;
    use crate::ffi::common::uuid::uuid_list;
    use crate::ffi::util::{kafka_List_add, kafka_List_destroy, kafka_List_new};

    #[test]
    fn factories_copy_their_lists() {
        let name = CString::new("orders").unwrap();
        // SAFETY: Test code: each list comes from `kafka_List_new`, borrowing `name`, which
        // outlives it, or from `uuid_list`, and is destroyed once, after the constructor copies it;
        // each collection comes from a constructor and is destroyed once, after the calls reading
        // it.
        unsafe {
            let names = kafka_List_new();
            kafka_List_add(names, name.as_ptr() as *mut c_void);
            let by_name = kafka_common_TopicCollection_of_topic_names(names);
            kafka_List_destroy(names);
            assert_eq!(
                kafka_common_TopicCollection__enum(by_name),
                kafka_common_TopicCollection_e::kafka_common_TopicCollection_TOPIC_NAMES
            );
            let TopicCollection::TopicNames(names_view) = topic_collection_ref(by_name, "by_name") else {
                panic!("ofTopicNames builds a TopicNameCollection");
            };
            assert_eq!(names_view.topic_names(), ["orders".to_string()]);
            kafka_common_TopicCollection_destroy(by_name);

            let ids = uuid_list([Uuid::new(1, 2)]);
            let by_id = kafka_common_TopicCollection_of_topic_ids(ids);
            kafka_List_destroy(ids);
            assert_eq!(
                kafka_common_TopicCollection__enum(by_id),
                kafka_common_TopicCollection_e::kafka_common_TopicCollection_TOPIC_IDS
            );
            let TopicCollection::TopicIds(ids_view) = topic_collection_ref(by_id, "by_id") else {
                panic!("ofTopicIds builds a TopicIdCollection");
            };
            assert_eq!(ids_view.topic_ids(), [Uuid::new(1, 2)]);
            kafka_common_TopicCollection_destroy(by_id);
            kafka_common_TopicCollection_destroy(ptr::null_mut());
        }
    }
}
