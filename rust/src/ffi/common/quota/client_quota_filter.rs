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

//! `kafka_common_quota_ClientQuotaFilter_t`:
//! `org.apache.kafka.common.quota.ClientQuotaFilter` (CLAUDE.md §4).

use crate::ffi::precondition::require_ref;
use std::ffi::{c_char, c_void};

use crate::common::quota::ClientQuotaFilter;
use crate::ffi::common::quota::client_quota_filter_component::{
    ClientQuotaFilterComponentInner, box_client_quota_filter_component, list_client_quota_filter_components,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, destroy_boxed, into_c_string, kafka_List_t};

/// Opaque handle to a [`ClientQuotaFilter`].
///
/// Points at the filter itself: every getter returns an owned value, so no
/// NUL-terminated cache is needed.
#[repr(C)]
pub struct kafka_common_quota_ClientQuotaFilter_t {
    _private: [u8; 0],
}

/// The filter behind a handle.
///
/// # Safety
///
/// `filter` must be a valid client-quota-filter handle, alive for `'a`.
pub(crate) unsafe fn client_quota_filter_ref<'a>(
    filter: *const kafka_common_quota_ClientQuotaFilter_t,
    param: &'static str,
) -> &'a ClientQuotaFilter {
    // SAFETY: Per this function's `# Safety`, `filter` is a valid client-quota-filter handle alive
    // for `'a`, so it points at a live `ClientQuotaFilter`, an owned one (no view of this type is
    // handed out). Nothing mutates a `ClientQuotaFilter` while a handle to it exists, so the shared
    // reference is sound for `'a`.
    unsafe { require_ref::<_, ClientQuotaFilter>(filter, param) }
}

/// Hands `filter` to C as an owned handle, freed with
/// `kafka_common_quota_ClientQuotaFilter_destroy`.
pub(crate) fn box_client_quota_filter(filter: ClientQuotaFilter) -> *mut kafka_common_quota_ClientQuotaFilter_t {
    Box::into_raw(Box::new(filter)) as *mut kafka_common_quota_ClientQuotaFilter_t
}

/// Constructs and returns a quota filter that matches all provided components. Matching entities
/// with entity types that are not specified by a component will also be included in the result.
///
/// # Parameters
///
/// - `components` - the components for the filter
///
/// # Returns
///
/// the new filter
///
/// # Panics
///
/// - `LocalNullPointerError` if `components` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `components` panics; Java stores `null`.
///
/// # Safety
///
/// `components` must be a valid list of borrowed
/// `kafka_common_quota_ClientQuotaFilterComponent_t` handles, copied during the call.
/// The returned filter is owned, freed with `kafka_common_quota_ClientQuotaFilter_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_contains(
    components: *const kafka_List_t,
) -> *mut kafka_common_quota_ClientQuotaFilter_t {
    // SAFETY: Per this function's `# Safety`, `components` is a valid list of
    // filter-component handles, as `list_client_quota_filter_components` requires; the components
    // are copied, so nothing borrows the list after this call.
    box_client_quota_filter(ClientQuotaFilter::contains(unsafe {
        list_client_quota_filter_components(components, "components")
    }))
}

/// Constructs and returns a quota filter that matches all provided components. Matching entities
/// with entity types that are not specified by a component will *not* be included in the result.
///
/// # Parameters
///
/// - `components` - the components for the filter
///
/// # Returns
///
/// the new filter
///
/// # Panics
///
/// - `LocalNullPointerError` if `components` is `NULL`
///
/// # Translation notes
///
/// WARNING: `NULL` `components` panics; Java stores `null`.
///
/// # Safety
///
/// `components` must be a valid list of borrowed
/// `kafka_common_quota_ClientQuotaFilterComponent_t` handles, copied during the call.
/// The returned filter is owned, freed with `kafka_common_quota_ClientQuotaFilter_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_contains_only(
    components: *const kafka_List_t,
) -> *mut kafka_common_quota_ClientQuotaFilter_t {
    // SAFETY: Per this function's `# Safety`, `components` is a valid list of
    // filter-component handles, as `list_client_quota_filter_components` requires; the components
    // are copied, so nothing borrows the list after this call.
    box_client_quota_filter(ClientQuotaFilter::contains_only(unsafe {
        list_client_quota_filter_components(components, "components")
    }))
}

/// Constructs and returns a quota filter that matches all configured entities.
///
/// # Returns
///
/// the new filter
///
/// # Safety
///
/// The returned filter is owned, freed with `kafka_common_quota_ClientQuotaFilter_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_quota_ClientQuotaFilter_all() -> *mut kafka_common_quota_ClientQuotaFilter_t {
    box_client_quota_filter(ClientQuotaFilter::all())
}

/// `components()`.
///
/// # Returns
///
/// the filter's components
///
/// # Safety
///
/// `self_` must be a valid client-quota-filter handle.
/// The returned list is owned and holds owned `kafka_common_quota_ClientQuotaFilterComponent_t`
/// copies, in the filter's order; `kafka_List_destroy` frees it and the components.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_components(
    self_: *const kafka_common_quota_ClientQuotaFilter_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid client-quota-filter handle, as
    // `client_quota_filter_ref` requires; the result is copied into an owned value before return,
    // so the borrow lasts for this call only.
    let elements = unsafe { client_quota_filter_ref(self_, "self_") }
        .components()
        .iter()
        .map(|component| box_client_quota_filter_component(component.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_boxed::<ClientQuotaFilterComponentInner>))
}

/// `strict()`.
///
/// # Returns
///
/// 1 if the filter is strict, i.e. only includes specified components, else 0
///
/// # Safety
///
/// `self_` must be a valid client-quota-filter handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_strict(
    self_: *const kafka_common_quota_ClientQuotaFilter_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid client-quota-filter handle, as
    // `client_quota_filter_ref` requires; the reference is used only within this call.
    i8::from(unsafe { client_quota_filter_ref(self_, "self_") }.strict())
}

/// Returns the string form of this client-quota-filter.
///
/// # Returns
///
/// the string form of this client-quota-filter.
///
/// # Safety
///
/// `self_` must be a valid client-quota-filter handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_to_string(
    self_: *const kafka_common_quota_ClientQuotaFilter_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid client-quota-filter handle, as
    // `client_quota_filter_ref` requires; the result is copied into an owned value before return,
    // so the borrow lasts for this call only.
    into_c_string(&unsafe { client_quota_filter_ref(self_, "self_") }.to_string())
}

/// Frees an owned filter handle. Null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned filter handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_quota_ClientQuotaFilter_destroy(
    self_: *mut kafka_common_quota_ClientQuotaFilter_t,
) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // filter handle not yet destroyed, i.e. the `Box::into_raw` of a `ClientQuotaFilter` in
        // `box_client_quota_filter`, so `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut ClientQuotaFilter) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};
    use std::ptr;

    use super::*;
    use crate::common::quota::ClientQuotaFilterComponent;
    use crate::ffi::common::quota::client_quota_filter_component::{
        client_quota_filter_component_ref, kafka_common_quota_ClientQuotaFilterComponent_destroy,
        kafka_common_quota_ClientQuotaFilterComponent_of_default_entity,
        kafka_common_quota_ClientQuotaFilterComponent_of_entity, kafka_common_quota_ClientQuotaFilterComponent_t,
    };
    use crate::ffi::util::{kafka_List_add, kafka_List_destroy, kafka_List_get, kafka_List_new, kafka_string_destroy};

    #[test]
    fn contains_and_contains_only_copy_the_components_and_set_strict() {
        let user = CString::new("user").unwrap();
        let alice = CString::new("alice").unwrap();
        let client_id = CString::new("client-id").unwrap();
        let expected = vec![
            ClientQuotaFilterComponent::of_entity("user", "alice"),
            ClientQuotaFilterComponent::of_default_entity("client-id"),
        ];
        // SAFETY: Test code: the components come from this file's component constructors and the
        // input list from `kafka_List_new` borrows them; the list is destroyed before them, after
        // both filters copy them; the components list returned is read below its size; every owned
        // handle (the inputs, the filters, the list, the string) is destroyed once, and the
        // `CString`s outlive the calls reading them.
        unsafe {
            let c0 = kafka_common_quota_ClientQuotaFilterComponent_of_entity(user.as_ptr(), alice.as_ptr());
            let c1 = kafka_common_quota_ClientQuotaFilterComponent_of_default_entity(client_id.as_ptr());
            let list = kafka_List_new();
            kafka_List_add(list, c0 as *mut c_void);
            kafka_List_add(list, c1 as *mut c_void);

            let loose = kafka_common_quota_ClientQuotaFilter_contains(list);
            let strict = kafka_common_quota_ClientQuotaFilter_contains_only(list);
            // The inputs were copied: the caller frees them first.
            kafka_List_destroy(list);
            kafka_common_quota_ClientQuotaFilterComponent_destroy(c0);
            kafka_common_quota_ClientQuotaFilterComponent_destroy(c1);

            assert_eq!(
                *client_quota_filter_ref(loose, "loose"),
                ClientQuotaFilter::contains(expected.clone())
            );
            assert_eq!(
                *client_quota_filter_ref(strict, "strict"),
                ClientQuotaFilter::contains_only(expected.clone())
            );
            assert_eq!(kafka_common_quota_ClientQuotaFilter_strict(loose), 0);
            assert_eq!(kafka_common_quota_ClientQuotaFilter_strict(strict), 1);

            let components = kafka_common_quota_ClientQuotaFilter_components(strict);
            let copies: Vec<ClientQuotaFilterComponent> = (0..2)
                .map(|i| {
                    client_quota_filter_component_ref(
                        kafka_List_get(components, i) as *const kafka_common_quota_ClientQuotaFilterComponent_t,
                        "value",
                    )
                    .clone()
                })
                .collect();
            assert_eq!(copies, expected);
            kafka_List_destroy(components);

            let s = kafka_common_quota_ClientQuotaFilter_to_string(strict);
            assert_eq!(
                CStr::from_ptr(s).to_str().unwrap(),
                ClientQuotaFilter::contains_only(expected).to_string()
            );
            kafka_string_destroy(s);
            kafka_common_quota_ClientQuotaFilter_destroy(loose);
            kafka_common_quota_ClientQuotaFilter_destroy(strict);
            kafka_common_quota_ClientQuotaFilter_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn all_matches_every_entity() {
        // SAFETY: Test code: the filter and its components list are owned handles, each destroyed
        // once.
        unsafe {
            let all = kafka_common_quota_ClientQuotaFilter_all();
            assert_eq!(*client_quota_filter_ref(all, "all"), ClientQuotaFilter::all());
            let components = kafka_common_quota_ClientQuotaFilter_components(all);
            assert_eq!(crate::ffi::util::kafka_List_size(components), 0);
            kafka_List_destroy(components);
            kafka_common_quota_ClientQuotaFilter_destroy(all);
        }
    }
}
