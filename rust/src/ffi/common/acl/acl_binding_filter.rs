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

//! `kafka_common_acl_AclBindingFilter_t`:
//! `org.apache.kafka.common.acl.AclBindingFilter` (CLAUDE.md §4). The two
//! filter getters return borrowed handles valid as long as this filter.

use crate::common::Error;
use crate::ffi::precondition::{fail, require_ref};
use std::ffi::c_char;
use std::ptr;

use crate::common::acl::AclBindingFilter;
use crate::ffi::common::acl::access_control_entry_filter::{
    AccessControlEntryFilterInner, access_control_entry_filter_ref, kafka_common_acl_AccessControlEntryFilter_t,
};
use crate::ffi::common::acl::acl_binding::{acl_binding_ref, kafka_common_acl_AclBinding_t};
use crate::ffi::common::resource::resource_pattern_filter::{
    ResourcePatternFilterInner, kafka_common_resource_ResourcePatternFilter_t, resource_pattern_filter_ref,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::into_c_string;

/// Opaque handle to an [`AclBindingFilter`].
#[repr(C)]
pub struct kafka_common_acl_AclBindingFilter_t {
    _private: [u8; 0],
}

/// What a `kafka_common_acl_AclBindingFilter_t` points at: the filter plus
/// the handles of its two parts, which the getters borrow out.
pub(crate) struct AclBindingFilterInner {
    filter: AclBindingFilter,
    pattern_filter: ResourcePatternFilterInner,
    entry_filter: AccessControlEntryFilterInner,
}

impl AclBindingFilterInner {
    pub(crate) fn new(filter: AclBindingFilter) -> Self {
        let pattern_filter = ResourcePatternFilterInner::new(filter.pattern_filter().clone());
        let entry_filter = AccessControlEntryFilterInner::new(filter.entry_filter().clone());
        Self { filter, pattern_filter, entry_filter }
    }

    /// A borrowed handle on this filter, valid as long as `self` stays where
    /// it is: a result handle keeps its filters in place and hands this out.
    // handed out by the admin result handles once the admin slice lands
    #[expect(dead_code)]
    pub(crate) fn as_ptr(&self) -> *const kafka_common_acl_AclBindingFilter_t {
        self as *const AclBindingFilterInner as *const kafka_common_acl_AclBindingFilter_t
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `filter` must be a valid ACL-binding-filter handle, alive for `'a`.
unsafe fn inner_ref<'a>(
    filter: *const kafka_common_acl_AclBindingFilter_t,
    param: &'static str,
) -> &'a AclBindingFilterInner {
    // SAFETY: Per this function's `# Safety`, `filter` is a valid ACL-binding-filter handle alive
    // for `'a`, so it points at a live `AclBindingFilterInner`: the `Box::into_raw` of
    // `box_acl_binding_filter`, or one a parent handle embeds and hands out a view on, which lives
    // as long as that parent. Nothing mutates an `AclBindingFilterInner` while a handle to it
    // exists, so the shared reference is sound for `'a`.
    unsafe { require_ref::<_, AclBindingFilterInner>(filter, param) }
}

/// The filter behind a handle.
///
/// # Safety
///
/// `filter` must be a valid ACL-binding-filter handle, alive for `'a`.
pub(crate) unsafe fn acl_binding_filter_ref<'a>(
    filter: *const kafka_common_acl_AclBindingFilter_t,
    param: &'static str,
) -> &'a AclBindingFilter {
    // SAFETY: Per this function's `# Safety`, `filter` is a valid ACL-binding-filter handle, as
    // `inner_ref` requires; the reference returned lives for the same `'a`.
    &unsafe { inner_ref(filter, param) }.filter
}

/// Hands `filter` to C as an owned handle, freed with
/// `kafka_common_acl_AclBindingFilter_destroy`.
pub(crate) fn box_acl_binding_filter(filter: AclBindingFilter) -> *mut kafka_common_acl_AclBindingFilter_t {
    Box::into_raw(Box::new(AclBindingFilterInner::new(filter))) as *mut kafka_common_acl_AclBindingFilter_t
}

/// Create an instance of this filter with the provided parameters.
///
/// # Parameters
///
/// - `pattern_filter` - non-`NULL` pattern filter
/// - `entry_filter` - non-`NULL` access control entry filter
///
/// # Returns
///
/// The new handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("patternFilter") if `pattern_filter` is `NULL`.
/// - `LocalNullPointerError` ("entryFilter") if `entry_filter` is `NULL`.
///
/// # Safety
///
/// `pattern_filter` must be a valid resource-pattern-filter handle and
/// `entry_filter` a valid access-control-entry-filter handle; both are copied,
/// the caller keeps its handles. The returned filter is owned, freed with
/// `kafka_common_acl_AclBindingFilter_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_new(
    pattern_filter: *const kafka_common_resource_ResourcePatternFilter_t,
    entry_filter: *const kafka_common_acl_AccessControlEntryFilter_t,
) -> *mut kafka_common_acl_AclBindingFilter_t {
    if pattern_filter.is_null() {
        fail(Error::local_null_pointer("patternFilter"));
    }
    if entry_filter.is_null() {
        fail(Error::local_null_pointer("entryFilter"));
    }
    box_acl_binding_filter(AclBindingFilter::new(
        // SAFETY: Per this function's `# Safety`, `pattern_filter` is a valid
        // resource-pattern-filter handle, as `resource_pattern_filter_ref` requires; it is cloned,
        // so the borrow lasts for this call only.
        unsafe { resource_pattern_filter_ref(pattern_filter, "pattern_filter") }.clone(),
        // SAFETY: Per this function's `# Safety`, `entry_filter` is a valid
        // access-control-entry-filter handle, as `access_control_entry_filter_ref` requires; it is
        // cloned, so the borrow lasts for this call only.
        unsafe { access_control_entry_filter_ref(entry_filter, "entry_filter") }.clone(),
    ))
}

/// A filter which matches any ACL binding.
///
/// # Returns
///
/// The filter.
///
/// # Safety
///
/// The returned filter is owned, freed with `kafka_common_acl_AclBindingFilter_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_acl_AclBindingFilter_any() -> *mut kafka_common_acl_AclBindingFilter_t {
    box_acl_binding_filter(AclBindingFilter::any())
}

/// `isUnknown()`.
///
/// # Returns
///
/// 1 if this filter has any UNKNOWN components, else 0.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_is_unknown(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `acl_binding_filter_ref` requires; the reference is used only within this call.
    i8::from(unsafe { acl_binding_filter_ref(self_, "self_") }.is_unknown())
}

/// `patternFilter()`.
///
/// # Returns
///
/// the resource pattern filter.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
/// The returned handle is borrowed, valid as long as the filter.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_pattern_filter(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> *const kafka_common_resource_ResourcePatternFilter_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `inner_ref` requires. The handle returned points at the `ResourcePatternFilterInner` embedded
    // in the filter's `AclBindingFilterInner`, so it lives as long as the filter; that is the
    // rustdoc's "valid as long as this filter".
    unsafe { inner_ref(self_, "self_") }.pattern_filter.as_ptr()
}

/// `entryFilter()`.
///
/// # Returns
///
/// the access control entry filter.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
/// The returned handle is borrowed, valid as long as the filter.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_entry_filter(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> *const kafka_common_acl_AccessControlEntryFilter_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `inner_ref` requires. The handle returned points at the `AccessControlEntryFilterInner`
    // embedded in the filter's `AclBindingFilterInner`, so it lives as long as the filter; that is
    // the rustdoc's "valid as long as this filter".
    unsafe { inner_ref(self_, "self_") }.entry_filter.as_ptr()
}

/// Returns 1 if the resource and entry filters can only match one ACE. In other words, if
/// there are no ANY or UNKNOWN fields. Else 0.
///
/// # Returns
///
/// 1 if the resource and entry filters can only match one ACE. In other words, if
/// there are no ANY or UNKNOWN fields. Else 0.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_matches_at_most_one(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `acl_binding_filter_ref` requires; the reference is used only within this call.
    i8::from(unsafe { acl_binding_filter_ref(self_, "self_") }.matches_at_most_one())
}

/// Returns a string describing an ANY or UNKNOWN field, or `NULL` if there is no such field.
///
/// # Returns
///
/// A string describing an ANY or UNKNOWN field, or `NULL` if there is no such field.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_find_indefinite_field(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `acl_binding_filter_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    unsafe { acl_binding_filter_ref(self_, "self_") }
        .find_indefinite_field()
        .map_or(ptr::null_mut(), |field| into_c_string(&field))
}

/// Returns 1 if the resource filter matches the binding's resource and the entry filter matches
/// binding's entry, else 0.
///
/// # Parameters
///
/// - `binding` - The binding to match.
///
/// # Returns
///
/// 1 if the resource filter matches the binding's resource and the entry filter matches
/// binding's entry, else 0.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle. `binding` must be a valid
/// ACL-binding handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_matches(
    self_: *const kafka_common_acl_AclBindingFilter_t,
    binding: *const kafka_common_acl_AclBinding_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle and
    // `binding` a valid ACL-binding handle, as `acl_binding_filter_ref` and `acl_binding_ref`
    // require. Both borrows last for this call only.
    i8::from(unsafe { acl_binding_filter_ref(self_, "self_") }.matches(unsafe { acl_binding_ref(binding, "binding") }))
}

/// Returns the text form of the filter.
///
/// # Returns
///
/// The text form of the filter.
///
/// # Safety
///
/// `self_` must be a valid ACL-binding-filter handle.
/// The returned string is owned, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_to_string(
    self_: *const kafka_common_acl_AclBindingFilter_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid ACL-binding-filter handle, as
    // `acl_binding_filter_ref` requires; the result is copied into an owned value before return, so
    // the borrow lasts for this call only.
    into_c_string(&unsafe { acl_binding_filter_ref(self_, "self_") }.to_string())
}

/// Frees an owned filter handle; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned filter handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_acl_AclBindingFilter_destroy(self_: *mut kafka_common_acl_AclBindingFilter_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // handle not yet destroyed, i.e. the `Box::into_raw` of an `AclBindingFilterInner` in
        // `box_acl_binding_filter` (a view, which points into its parent, is never passed here), so
        // `from_raw` reclaims that allocation, once.
        drop(unsafe { Box::from_raw(self_ as *mut AclBindingFilterInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;

    use super::*;
    use crate::common::acl::{
        AccessControlEntry, AccessControlEntryFilter, AclBinding, AclOperation, AclPermissionType,
    };
    use crate::common::resource::{PatternType, ResourcePattern, ResourcePatternFilter, ResourceType};
    use crate::ffi::common::acl::access_control_entry_filter::{
        box_access_control_entry_filter, kafka_common_acl_AccessControlEntryFilter_destroy,
        kafka_common_acl_AccessControlEntryFilter_principal,
    };
    use crate::ffi::common::acl::acl_binding::{box_acl_binding, kafka_common_acl_AclBinding_destroy};
    use crate::ffi::common::resource::resource_pattern_filter::{
        box_resource_pattern_filter, kafka_common_resource_ResourcePatternFilter_destroy,
        kafka_common_resource_ResourcePatternFilter_name,
    };
    use crate::ffi::util::kafka_string_destroy;

    #[test]
    fn filter_copies_its_parts_and_matches_like_java() {
        let binding = box_acl_binding(AclBinding::new(
            ResourcePattern::new(ResourceType::Topic, "orders", PatternType::Literal).unwrap(),
            AccessControlEntry::new("User:alice", "*", AclOperation::Read, AclPermissionType::Allow).unwrap(),
        ));
        let pattern_filter = ResourcePatternFilter::new(ResourceType::Topic, Some("orders".into()), PatternType::Any);
        let entry_filter =
            AccessControlEntryFilter::new(Some("User:alice".into()), None, AclOperation::Any, AclPermissionType::Allow);
        let pattern_handle = box_resource_pattern_filter(pattern_filter.clone());
        let entry_handle = box_access_control_entry_filter(entry_filter.clone());
        // SAFETY: Test code: `binding` comes from `box_acl_binding`; `pattern_handle` and
        // `entry_handle` come from `box_resource_pattern_filter` and
        // `box_access_control_entry_filter` and are destroyed once, after the constructor copies
        // them; the filters come from this module's functions; the pattern-filter and entry-filter
        // views are used only while their filter is alive; every owned handle (the filters, the
        // strings, the binding) is destroyed once.
        unsafe {
            let filter = kafka_common_acl_AclBindingFilter_new(pattern_handle, entry_handle);
            kafka_common_resource_ResourcePatternFilter_destroy(pattern_handle);
            kafka_common_acl_AccessControlEntryFilter_destroy(entry_handle);
            let expected = AclBindingFilter::new(pattern_filter, entry_filter);
            assert_eq!(*acl_binding_filter_ref(filter, "filter"), expected);
            assert_eq!(kafka_common_acl_AclBindingFilter_is_unknown(filter), 0);
            assert_eq!(kafka_common_acl_AclBindingFilter_matches(filter, binding), 1);
            assert_eq!(kafka_common_acl_AclBindingFilter_matches_at_most_one(filter), 0);
            assert_eq!(
                CStr::from_ptr(kafka_common_resource_ResourcePatternFilter_name(
                    kafka_common_acl_AclBindingFilter_pattern_filter(filter)
                ))
                .to_str()
                .unwrap(),
                "orders"
            );
            assert_eq!(
                CStr::from_ptr(kafka_common_acl_AccessControlEntryFilter_principal(
                    kafka_common_acl_AclBindingFilter_entry_filter(filter)
                ))
                .to_str()
                .unwrap(),
                "User:alice"
            );
            let field = kafka_common_acl_AclBindingFilter_find_indefinite_field(filter);
            assert_eq!(
                CStr::from_ptr(field).to_str().unwrap(),
                expected.find_indefinite_field().unwrap()
            );
            kafka_string_destroy(field);
            let s = kafka_common_acl_AclBindingFilter_to_string(filter);
            assert_eq!(CStr::from_ptr(s).to_str().unwrap(), expected.to_string());
            kafka_string_destroy(s);
            kafka_common_acl_AclBindingFilter_destroy(filter);

            let any = kafka_common_acl_AclBindingFilter_any();
            assert_eq!(*acl_binding_filter_ref(any, "any"), AclBindingFilter::any());
            assert_eq!(kafka_common_acl_AclBindingFilter_matches(any, binding), 1);
            kafka_common_acl_AclBindingFilter_destroy(any);
            kafka_common_acl_AclBindingFilter_destroy(ptr::null_mut());
            kafka_common_acl_AclBinding_destroy(binding);
        }
    }

    #[test]
    fn null_arguments_are_javas_null_pointer_errors() {
        // SAFETY: Test code: both arguments are `NULL`, and `err` is a valid slot pointing at
        // null; `stored` frees the error stored there.
        unsafe {
            let mut err = std::ptr::null_mut();
            assert!(kafka_common_acl_AclBindingFilter_new_err(std::ptr::null(), std::ptr::null(), &mut err).is_null());
            let error = crate::ffi::precondition::stored(err);
            assert!(error.is_local_null_pointer_error(), "{error:?}");
            assert_eq!(error.message(), "patternFilter");
        }
    }
}
