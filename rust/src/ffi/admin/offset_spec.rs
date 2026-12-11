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

//! `kafka_admin_OffsetSpec_t`: `org.apache.kafka.clients.admin.OffsetSpec`
//! (CLAUDE.md §4, "Enums"). Java's `OffsetSpec` is a class with one
//! subclass per kind of offset request, translated to a Rust enum: the
//! kinds without data (`EARLIEST`, `LATEST`, ...) are borrowed singletons
//! never freed, and `TimestampSpec`, which carries the timestamp, is built
//! owned by `kafka_admin_OffsetSpec_for_timestamp` and freed with
//! [`kafka_admin_OffsetSpec_destroy`], which is a no-op on a singleton so a
//! caller may destroy every spec it receives without telling them apart.

#![expect(non_camel_case_types)]

use crate::admin::OffsetSpec;
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;

/// Opaque handle to an [`OffsetSpec`]: a singleton for the kinds without
/// data, an owned handle for a timestamp spec.
#[repr(C)]
pub struct kafka_admin_OffsetSpec_t {
    _private: [u8; 0],
}

/// The kinds of [`OffsetSpec`], for a C `switch`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_admin_OffsetSpec_e {
    kafka_admin_OffsetSpec_EARLIEST = 0,
    kafka_admin_OffsetSpec_LATEST = 1,
    kafka_admin_OffsetSpec_MAX_TIMESTAMP = 2,
    kafka_admin_OffsetSpec_EARLIEST_LOCAL = 3,
    kafka_admin_OffsetSpec_LATEST_TIERED = 4,
    kafka_admin_OffsetSpec_EARLIEST_PENDING_UPLOAD = 5,
    /// `OffsetSpec.TimestampSpec`: the one kind carrying data.
    kafka_admin_OffsetSpec_TIMESTAMP = 6,
}

/// The value an `_err` twin returning [`kafka_admin_OffsetSpec_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_admin_OffsetSpec_e {
    fn fail() -> Self {
        Self::kafka_admin_OffsetSpec_EARLIEST
    }
}

/// One static instance per kind without data, indexed by
/// [`kafka_admin_OffsetSpec_e`] (the `timestamp` kind has no singleton).
static VARIANTS: [OffsetSpec; 6] = [
    OffsetSpec::Earliest,
    OffsetSpec::Latest,
    OffsetSpec::MaxTimestamp,
    OffsetSpec::EarliestLocal,
    OffsetSpec::LatestTiered,
    OffsetSpec::EarliestPendingUpload,
];

/// Exhaustive, so a kind Java adds fails to compile until it has its C
/// enumerator and singleton.
fn enum_of(spec: &OffsetSpec) -> kafka_admin_OffsetSpec_e {
    match spec {
        OffsetSpec::Earliest => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST,
        OffsetSpec::Latest => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_LATEST,
        OffsetSpec::MaxTimestamp => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_MAX_TIMESTAMP,
        OffsetSpec::EarliestLocal => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST_LOCAL,
        OffsetSpec::LatestTiered => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_LATEST_TIERED,
        OffsetSpec::EarliestPendingUpload => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST_PENDING_UPLOAD,
        OffsetSpec::Timestamp(_) => kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_TIMESTAMP,
    }
}

/// The borrowed singleton standing for a kind without data.
fn singleton(index: kafka_admin_OffsetSpec_e) -> *const kafka_admin_OffsetSpec_t {
    &VARIANTS[index as usize] as *const OffsetSpec as *const kafka_admin_OffsetSpec_t
}

/// Whether `spec` points into the singleton table.
fn is_singleton(spec: *const kafka_admin_OffsetSpec_t) -> bool {
    VARIANTS
        .iter()
        .any(|v| std::ptr::eq(v as *const OffsetSpec as *const kafka_admin_OffsetSpec_t, spec))
}

/// Hands `spec` to C: the borrowed singleton for a kind without data, an
/// owned handle for a timestamp spec. Either way the result may be passed
/// to [`kafka_admin_OffsetSpec_destroy`], a no-op on a singleton.
pub(crate) fn box_offset_spec(spec: OffsetSpec) -> *mut kafka_admin_OffsetSpec_t {
    match spec {
        OffsetSpec::Timestamp(_) => Box::into_raw(Box::new(spec)) as *mut kafka_admin_OffsetSpec_t,
        _ => singleton(enum_of(&spec)) as *mut kafka_admin_OffsetSpec_t,
    }
}

/// The value behind a handle, singleton or owned.
///
/// # Safety
///
/// `spec` must be a handle returned by this module and, if owned, not
/// destroyed while the returned reference is used.
pub(crate) unsafe fn offset_spec_value_of<'a>(
    spec: *const kafka_admin_OffsetSpec_t,
    param: &'static str,
) -> &'a OffsetSpec {
    // SAFETY: Per this function's `# Safety`, `spec` is a handle returned by this module and, if
    // owned, not yet destroyed; this module hands out only `&VARIANTS[i]` cast from
    // `*const OffsetSpec` (`singleton`) and the `Box::into_raw` of a `Box<OffsetSpec>`
    // (`box_offset_spec`), so `spec` points at a live `OffsetSpec` that no entry point mutates,
    // borrowed for as long as the caller keeps the handle.
    unsafe { require_ref::<_, OffsetSpec>(spec, param) }
}

/// Used to retrieve the earliest offset of a partition
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_earliest() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST)
}

/// Used to retrieve the latest offset of a partition
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_latest() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_LATEST)
}

/// Used to retrieve the offset with the largest timestamp of a partition as message timestamps
/// can be specified client side this may not match the log end offset returned by LatestSpec
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_max_timestamp() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_MAX_TIMESTAMP)
}

/// Used to retrieve the local log start offset. Local log start offset is the offset of a log
/// above which reads are guaranteed to be served from the disk of the leader broker.
///
/// Note: When tiered Storage is not enabled, it behaves the same as retrieving the earliest
/// timestamp offset.
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_earliest_local() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST_LOCAL)
}

/// Used to retrieve the highest offset of data stored in remote storage.
///
/// Note: When tiered storage is not enabled, we will return unknown offset.
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_latest_tiered() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_LATEST_TIERED)
}

/// Used to retrieve the earliest offset of records that are pending upload to remote storage.
///
/// Note: When tiered storage is not enabled, we will return unknown offset.
///
/// # Returns
///
/// A static singleton, never freed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_earliest_pending_upload() -> *const kafka_admin_OffsetSpec_t {
    singleton(kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST_PENDING_UPLOAD)
}

/// Used to retrieve the earliest offset whose timestamp is greater than or equal to the given
/// timestamp in the corresponding partition
///
/// # Parameters
///
/// - `timestamp` - in milliseconds
///
/// # Returns
///
/// A `TimestampSpec` handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with `kafka_admin_OffsetSpec_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_admin_OffsetSpec_for_timestamp(timestamp: i64) -> *mut kafka_admin_OffsetSpec_t {
    box_offset_spec(OffsetSpec::for_timestamp(timestamp))
}

/// Returns the C enumerator of a handle, for a `switch`.
///
/// # Returns
///
/// The C enumerator of a handle, for a `switch`.
///
/// # Safety
///
/// `self_` must be a handle returned by this module and, if owned, not yet
/// destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_OffsetSpec__enum(
    self_: *const kafka_admin_OffsetSpec_t,
) -> kafka_admin_OffsetSpec_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a handle returned by this module and, if
    // owned, not yet destroyed, as `offset_spec_value_of` requires.
    enum_of(unsafe { offset_spec_value_of(self_, "self_") })
}

/// Frees an owned timestamp spec; a singleton or `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL`, a singleton, or an owned handle not yet destroyed,
/// that no other call uses at the same time; an owned handle is not used
/// afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_OffsetSpec_destroy(self_: *mut kafka_admin_OffsetSpec_t) {
    if !self_.is_null() && !is_singleton(self_) {
        // SAFETY: `self_` is non-null and not a singleton (checked above), so per this function's
        // `# Safety` it is an owned handle not yet destroyed, that no other call uses at the same
        // time and that is not used afterwards; the only owned handles are the `Box::into_raw` of a
        // `Box<OffsetSpec>` (`box_offset_spec`), so `from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut OffsetSpec) });
    }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use super::*;
    use crate::admin::offset_spec::spec_key;

    #[test]
    fn singletons_match_their_enumerator_and_survive_destroy() {
        for (index, spec) in VARIANTS.iter().enumerate() {
            let handle = box_offset_spec(spec.clone());
            assert!(is_singleton(handle));
            // SAFETY: Test code: `handle` is the singleton `box_offset_spec` returned for a kind
            // without data, a pointer into the static `VARIANTS`, so it is a handle of this module
            // for `offset_spec_value_of` and `kafka_admin_OffsetSpec__enum` both before and after
            // `kafka_admin_OffsetSpec_destroy`, a no-op on a singleton.
            unsafe {
                assert_eq!(spec_key(offset_spec_value_of(handle, "handle")), spec_key(spec));
                assert_eq!(kafka_admin_OffsetSpec__enum(handle) as usize, index);
                kafka_admin_OffsetSpec_destroy(handle);
                assert_eq!(spec_key(offset_spec_value_of(handle, "handle")), spec_key(spec));
            }
        }
        assert_eq!(kafka_admin_OffsetSpec_earliest(), box_offset_spec(OffsetSpec::Earliest));
        assert_eq!(kafka_admin_OffsetSpec_latest(), box_offset_spec(OffsetSpec::Latest));
        assert_eq!(
            kafka_admin_OffsetSpec_max_timestamp(),
            box_offset_spec(OffsetSpec::MaxTimestamp)
        );
        assert_eq!(
            kafka_admin_OffsetSpec_earliest_local(),
            box_offset_spec(OffsetSpec::EarliestLocal)
        );
        assert_eq!(
            kafka_admin_OffsetSpec_latest_tiered(),
            box_offset_spec(OffsetSpec::LatestTiered)
        );
        assert_eq!(
            kafka_admin_OffsetSpec_earliest_pending_upload(),
            box_offset_spec(OffsetSpec::EarliestPendingUpload)
        );
    }

    #[test]
    fn timestamp_spec_is_owned() {
        let handle = kafka_admin_OffsetSpec_for_timestamp(42);
        let other = kafka_admin_OffsetSpec_for_timestamp(42);
        assert_ne!(handle, other, "each forTimestamp call owns its handle");
        assert!(!is_singleton(handle));
        // SAFETY: Test code: `handle` and `other` are the owned handles the two factory calls
        // returned, used only on this thread and each destroyed once, last; destroying null is a
        // no-op.
        unsafe {
            assert_eq!(
                spec_key(offset_spec_value_of(handle, "handle")),
                spec_key(&OffsetSpec::for_timestamp(42))
            );
            assert_eq!(
                spec_key(offset_spec_value_of(other, "other")),
                spec_key(offset_spec_value_of(handle, "handle"))
            );
            assert_eq!(
                kafka_admin_OffsetSpec__enum(handle),
                kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_TIMESTAMP
            );
            kafka_admin_OffsetSpec_destroy(handle);
            kafka_admin_OffsetSpec_destroy(other);
            kafka_admin_OffsetSpec_destroy(ptr::null_mut());
        }
    }
}
