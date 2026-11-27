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

//! `kafka_common_Metric_t`: the `org.apache.kafka.common.Metric` interface
//! (CLAUDE.md §4, "Traits"), and `kafka_common_MetricValue_t`, the Rust-only
//! value `metricValue()` returns in place of Java's `Object`.
//!
//! A `Metric_t` is a borrowed view on a Rust [`Metric`] implementation,
//! reached through the class's `__as_Metric` (`KafkaMetric`); it has no
//! `_new` because nothing in the public API accepts a caller-supplied
//! `Metric`.
//!
//! `MetricValue` is a Rust enum whose four variants all carry data, so it
//! follows the enum rule for data variants (CLAUDE.md §4): one constructor
//! per variant returning an owned handle, plus `kafka_common_MetricValue_e`
//! and `__enum` for a `switch`.

#![expect(non_camel_case_types)]

use crate::ffi::precondition::{require_ref, require_str};
use std::ffi::{CString, c_char};
use std::sync::OnceLock;

use crate::common::{Metric, MetricValue};
use crate::ffi::common::metric_name::{MetricNameInner, kafka_common_MetricName_t};
use crate::ffi::ffi_guard;

/// Opaque handle to a [`Metric`] implementation.
#[repr(C)]
pub struct kafka_common_Metric_t {
    _private: [u8; 0],
}

/// Opaque handle to a [`MetricValue`], a Rust-only type (Java returns an
/// `Object`).
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_common_MetricValue_t {
    _private: [u8; 0],
}

/// The variants of [`MetricValue`], for a `switch` over
/// `kafka_common_MetricValue__enum`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum kafka_common_MetricValue_e {
    /// `MetricValue::Double`: a measurable or double gauge reading.
    kafka_common_MetricValue_DOUBLE = 0,
    /// `MetricValue::String`: a string gauge reading.
    kafka_common_MetricValue_STRING = 1,
    /// `MetricValue::Long`: a long gauge reading.
    kafka_common_MetricValue_LONG = 2,
    /// `MetricValue::Int`: an int gauge reading.
    kafka_common_MetricValue_INT = 3,
}

/// The value an `_err` twin returning [`kafka_common_MetricValue_e`] returns beside the error it
/// stores in `*out_err`; the caller reads `*out_err`, not the value.
impl crate::ffi::common::FailValue for kafka_common_MetricValue_e {
    fn fail() -> Self {
        Self::kafka_common_MetricValue_DOUBLE
    }
}

/// What a `kafka_common_MetricValue_t` points at: the value plus the
/// NUL-terminated copy of a string reading that `as_string` hands out.
struct MetricValueInner {
    value: MetricValue,
    string_c: Option<CString>,
}

impl MetricValueInner {
    fn new(value: MetricValue) -> Self {
        let string_c = value.as_string().map(|s| CString::new(s).unwrap_or_default());
        Self { value, string_c }
    }
}

/// Hands `value` to C as an owned handle.
pub(crate) fn box_metric_value(value: MetricValue) -> *mut kafka_common_MetricValue_t {
    Box::into_raw(Box::new(MetricValueInner::new(value))) as *mut kafka_common_MetricValue_t
}

/// The value behind a metric-value handle.
///
/// # Safety
///
/// `value` must be a valid metric-value handle, alive for `'a`.
unsafe fn metric_value_ref<'a>(value: *const kafka_common_MetricValue_t, param: &'static str) -> &'a MetricValueInner {
    // SAFETY: Per this function's `# Safety`, `value` is a valid metric-value handle alive for
    // `'a`, so it points at a live `MetricValueInner`, the `Box::into_raw` of `box_metric_value`,
    // the only function that makes one. No call mutates a `MetricValueInner`, so the shared
    // reference is sound for `'a`.
    unsafe { require_ref::<_, MetricValueInner>(value, param) }
}

/// Takes an owned metric value back from C.
///
/// # Safety
///
/// `value` must be an owned metric-value handle not destroyed afterwards.
pub(crate) unsafe fn take_metric_value(value: *mut kafka_common_MetricValue_t) -> MetricValue {
    // SAFETY: Per this function's `# Safety`, `value` is an owned metric-value handle, the
    // `Box::into_raw` of `box_metric_value`, that is not destroyed afterwards, so `Box::from_raw`
    // reclaims it exactly once.
    unsafe { Box::from_raw(value as *mut MetricValueInner) }.value
}

/// What a `kafka_common_Metric_t` points at: the implementation, owned by
/// the class handle that produced this view, plus the metric-name handle the
/// borrowed getter hands out.
pub(crate) struct MetricInner {
    metric: *const dyn Metric,
    name: OnceLock<MetricNameInner>,
}

impl MetricInner {
    /// A view on `metric`, whose owner must outlive the view.
    ///
    /// # Safety
    ///
    /// `metric` must point at a live implementation that outlives the
    /// returned view, and the implementation must be `Sync`: the view is
    /// `Send` and `Sync` and hands it out as `&dyn Metric`.
    pub(crate) unsafe fn new(metric: *const dyn Metric) -> Self {
        Self { metric, name: OnceLock::new() }
    }

    /// A borrowed handle on `self`, valid as long as `self`.
    pub(crate) fn as_ptr(&self) -> *const kafka_common_Metric_t {
        self as *const Self as *const kafka_common_Metric_t
    }
}

impl MetricInner {
    fn metric(&self) -> &dyn Metric {
        // SAFETY: `self.metric` was given to `MetricInner::new`, whose `# Safety` requires it to
        // point at a live implementation that outlives the view; `self` is that view, so the
        // implementation is live for the borrow of `self`.
        unsafe { &*self.metric }
    }
}

// SAFETY: `MetricInner` holds the `*const dyn Metric` and a `OnceLock<MetricNameInner>`, which is
// `Send`. Per `MetricInner::new`'s `# Safety`, the pointer targets a live `Sync` implementation
// that outlives the view, so moving the view to another thread moves only a shared reference to
// it, as sending a `&dyn Metric` to a `Sync` implementation would. The one production caller,
// `kafka_common_metrics_KafkaMetric__as_Metric`, points it at a `KafkaMetric`, which is `Sync`.
unsafe impl Send for MetricInner {}
// SAFETY: `Sync` because a `&MetricInner` reads the pointer only as `&dyn Metric`
// (`MetricInner::metric`), and the implementation is `Sync` per `MetricInner::new`'s `# Safety`;
// the `OnceLock<MetricNameInner>` is `Sync` itself.
unsafe impl Sync for MetricInner {}

/// Returns a name for this metric.
///
/// # Returns
///
/// A name for this metric.
///
/// # Safety
///
/// `self_` must be a valid metric handle. The returned name is borrowed, valid as long as the
/// handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Metric_metric_name(
    self_: *const kafka_common_Metric_t,
) -> *const kafka_common_MetricName_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric handle, i.e. a
    // `MetricInner` view a class hands out through `MetricInner::as_ptr`
    // (`kafka_common_metrics_KafkaMetric__as_Metric`), alive for this call. Nothing takes a
    // `&mut MetricInner` (the name is filled through `OnceLock`), so the shared reference is sound.
    // The name handle returned lives in the view's own `name` cell, so it lives as long as the
    // handle; that is the rustdoc's "borrowed from the handle, valid as long as it is".
    let inner = unsafe { require_ref::<_, MetricInner>(self_, "self_") };
    inner
        .name
        .get_or_init(|| MetricNameInner::new(inner.metric().metric_name().clone()))
        .as_ptr()
}

/// Returns the value of the metric, which may be measurable or a non-measurable gauge.
///
/// # Returns
///
/// The value of the metric, which may be measurable or a non-measurable gauge.
///
/// # Safety
///
/// `self_` must be a valid metric handle. The returned value is owned, freed with
/// `kafka_common_MetricValue_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_Metric_metric_value(
    self_: *const kafka_common_Metric_t,
) -> *mut kafka_common_MetricValue_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric handle, i.e. a
    // `MetricInner` view a class hands out through `MetricInner::as_ptr`
    // (`kafka_common_metrics_KafkaMetric__as_Metric`), alive for this call. Nothing takes a
    // `&mut MetricInner` (the name is filled through `OnceLock`), so the shared reference is sound.
    // The reading is copied into the owned handle returned.
    box_metric_value(unsafe { require_ref::<_, MetricInner>(self_, "self_") }.metric().metric_value())
}

/// Returns which variant `self_` holds.
///
/// # Returns
///
/// Which variant `self_` holds.
///
/// # Safety
///
/// `self_` must be a valid metric-value handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue__enum(
    self_: *const kafka_common_MetricValue_t,
) -> kafka_common_MetricValue_e {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric-value handle, as
    // `metric_value_ref` requires; the reference is used only within this call, and the reading is
    // copied out.
    match unsafe { metric_value_ref(self_, "self_") }.value {
        MetricValue::Double(_) => kafka_common_MetricValue_e::kafka_common_MetricValue_DOUBLE,
        MetricValue::String(_) => kafka_common_MetricValue_e::kafka_common_MetricValue_STRING,
        MetricValue::Long(_) => kafka_common_MetricValue_e::kafka_common_MetricValue_LONG,
        MetricValue::Int(_) => kafka_common_MetricValue_e::kafka_common_MetricValue_INT,
    }
}

/// Returns a double reading.
///
/// # Parameters
///
/// - `value` - The reading.
///
/// # Returns
///
/// A double reading.
///
/// # Safety
///
/// The returned handle is owned, freed with `kafka_common_MetricValue_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_MetricValue_double(value: f64) -> *mut kafka_common_MetricValue_t {
    box_metric_value(MetricValue::Double(value))
}

/// Returns a string reading.
///
/// # Parameters
///
/// - `value` - The reading, copied.
///
/// # Returns
///
/// A string reading.
///
/// # Safety
///
/// `value` must be a valid NUL-terminated string. The returned handle is owned, freed with
/// `kafka_common_MetricValue_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_string(value: *const c_char) -> *mut kafka_common_MetricValue_t {
    // SAFETY: Per this function's `# Safety`, `value` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`, so nothing borrows it after
    // this call.
    box_metric_value(MetricValue::String(unsafe { require_str(value, "value") }))
}

/// Returns a long reading.
///
/// # Parameters
///
/// - `value` - The reading.
///
/// # Returns
///
/// A long reading.
///
/// # Safety
///
/// The returned handle is owned, freed with `kafka_common_MetricValue_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_MetricValue_long(value: i64) -> *mut kafka_common_MetricValue_t {
    box_metric_value(MetricValue::Long(value))
}

/// Returns an int reading.
///
/// # Parameters
///
/// - `value` - The reading.
///
/// # Returns
///
/// An int reading.
///
/// # Safety
///
/// The returned handle is owned, freed with `kafka_common_MetricValue_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_MetricValue_int(value: i32) -> *mut kafka_common_MetricValue_t {
    box_metric_value(MetricValue::Int(value))
}

/// Returns the reading when it is a double, `NaN` otherwise (a string, long or int gauge). `NaN`
/// stands for "no double" because any finite sentinel is a legitimate reading.
///
/// # Returns
///
/// The reading when it is a double, `NaN` otherwise (a string, long or int gauge). `NaN`
/// stands for "no double" because any finite sentinel is a legitimate reading.
///
/// # Safety
///
/// `self_` must be a valid metric-value handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_as_double(self_: *const kafka_common_MetricValue_t) -> f64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric-value handle, as
    // `metric_value_ref` requires; the reference is used only within this call, and the reading is
    // copied out.
    unsafe { metric_value_ref(self_, "self_") }
        .value
        .as_double()
        .unwrap_or(f64::NAN)
}

/// Returns the reading when it is a string gauge, `NULL` otherwise.
///
/// # Returns
///
/// The reading when it is a string gauge, `NULL` otherwise.
///
/// # Safety
///
/// `self_` must be a valid metric-value handle. The returned string is borrowed, valid until the
/// handle is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_as_string(self_: *const kafka_common_MetricValue_t) -> *const c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric-value handle, as
    // `metric_value_ref` requires. The string returned is the handle's own `string_c`, so it lives
    // until the handle is destroyed; that is the rustdoc's "borrowed, valid until the handle is
    // destroyed".
    unsafe { metric_value_ref(self_, "self_") }
        .string_c
        .as_ref()
        .map_or(std::ptr::null(), |s| s.as_ptr())
}

/// Returns the reading when it is a long gauge, `-1` otherwise. A long gauge may legitimately
/// read `-1`, so check `kafka_common_MetricValue__enum` first.
///
/// # Returns
///
/// The reading when it is a long gauge, `-1` otherwise. A long gauge may legitimately
/// read `-1`, so check `kafka_common_MetricValue__enum` first.
///
/// # Safety
///
/// `self_` must be a valid metric-value handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_as_long(self_: *const kafka_common_MetricValue_t) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric-value handle, as
    // `metric_value_ref` requires; the reference is used only within this call, and the reading is
    // copied out.
    unsafe { metric_value_ref(self_, "self_") }.value.as_long().unwrap_or(-1)
}

/// Returns the reading when it is an int gauge, `-1` otherwise. An int gauge may legitimately
/// read `-1`, so check `kafka_common_MetricValue__enum` first.
///
/// # Returns
///
/// The reading when it is an int gauge, `-1` otherwise. An int gauge may legitimately
/// read `-1`, so check `kafka_common_MetricValue__enum` first.
///
/// # Safety
///
/// `self_` must be a valid metric-value handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_as_int(self_: *const kafka_common_MetricValue_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid metric-value handle, as
    // `metric_value_ref` requires; the reference is used only within this call, and the reading is
    // copied out.
    unsafe { metric_value_ref(self_, "self_") }.value.as_int().unwrap_or(-1)
}

/// Frees an owned metric-value handle; null is a no-op.
///
/// # Safety
///
/// `self_` must be null or an owned metric-value handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_MetricValue_destroy(self_: *mut kafka_common_MetricValue_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // metric-value handle not yet destroyed, i.e. the `Box::into_raw` of `box_metric_value`, so
        // `Box::from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut MetricValueInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::common::MetricName;
    use crate::ffi::common::metric_name::kafka_common_MetricName_name;

    struct TestMetric {
        name: MetricName,
        value: MetricValue,
    }

    impl Metric for TestMetric {
        fn metric_name(&self) -> &MetricName {
            &self.name
        }

        fn metric_value(&self) -> MetricValue {
            self.value.clone()
        }
    }

    #[test]
    fn view_borrows_the_name_and_owns_the_value() {
        let metric = TestMetric {
            name: MetricName::new("n", "g", "d", BTreeMap::new()),
            value: MetricValue::Double(1.5),
        };
        // SAFETY: Test code: `metric` is a local declared before `inner` and dropped after it, so
        // it outlives the view, and `TestMetric` is `Sync`, as `MetricInner::new` requires.
        let inner = unsafe { MetricInner::new(&metric as *const dyn Metric) };
        let view = inner.as_ptr();
        // SAFETY: Test code: `view` comes from `inner.as_ptr()` and `inner` outlives every call
        // using it; the cached name handle and its string are read while the view lives; the value
        // handle is destroyed once, and destroying null is a no-op.
        unsafe {
            let name = kafka_common_Metric_metric_name(view);
            assert_eq!(name, kafka_common_Metric_metric_name(view), "the name handle is cached");
            assert_eq!(CStr::from_ptr(kafka_common_MetricName_name(name)).to_str().unwrap(), "n");
            let value = kafka_common_Metric_metric_value(view);
            assert_eq!(kafka_common_MetricValue_as_double(value), 1.5);
            kafka_common_MetricValue_destroy(value);
            kafka_common_MetricValue_destroy(ptr::null_mut());
        }
    }

    #[test]
    fn variant_constructors_round_trip_through_enum_and_take() {
        // SAFETY: Test code: each handle comes from its constructor and is taken back exactly once
        // by `take_metric_value`, after `__enum` reads it; `c"up"` is a static string.
        unsafe {
            let cases: [(*mut kafka_common_MetricValue_t, kafka_common_MetricValue_e, MetricValue); 4] = [
                (
                    kafka_common_MetricValue_double(1.5),
                    kafka_common_MetricValue_e::kafka_common_MetricValue_DOUBLE,
                    MetricValue::Double(1.5),
                ),
                (
                    kafka_common_MetricValue_string(c"up".as_ptr()),
                    kafka_common_MetricValue_e::kafka_common_MetricValue_STRING,
                    MetricValue::String("up".to_string()),
                ),
                (
                    kafka_common_MetricValue_long(7),
                    kafka_common_MetricValue_e::kafka_common_MetricValue_LONG,
                    MetricValue::Long(7),
                ),
                (
                    kafka_common_MetricValue_int(-3),
                    kafka_common_MetricValue_e::kafka_common_MetricValue_INT,
                    MetricValue::Int(-3),
                ),
            ];
            for (handle, variant, expected) in cases {
                assert_eq!(kafka_common_MetricValue__enum(handle), variant);
                assert_eq!(take_metric_value(handle), expected);
            }
        }
    }

    #[test]
    fn non_double_readings_are_nan() {
        for value in [
            MetricValue::Long(3),
            MetricValue::Int(4),
            MetricValue::String("s".to_string()),
        ] {
            let metric = TestMetric { name: MetricName::new("n", "g", "d", BTreeMap::new()), value };
            // SAFETY: Test code: `metric` is a local declared before `inner` and dropped after it,
            // so it outlives the view, and `TestMetric` is `Sync`, as `MetricInner::new` requires.
            let inner = unsafe { MetricInner::new(&metric as *const dyn Metric) };
            // SAFETY: Test code: `inner` outlives the view `as_ptr` returns, and the value handle
            // is destroyed once, after it is read.
            unsafe {
                let value = kafka_common_Metric_metric_value(inner.as_ptr());
                assert!(kafka_common_MetricValue_as_double(value).is_nan());
                kafka_common_MetricValue_destroy(value);
            }
        }
    }

    #[test]
    fn typed_accessors_answer_only_their_own_kind() {
        // SAFETY: Test code: each handle comes from its constructor and is destroyed once, after
        // every read; `s` outlives the constructor reading it, and the string `as_string` borrows
        // is read before its handle is destroyed.
        unsafe {
            let long = kafka_common_MetricValue_long(3);
            let int = kafka_common_MetricValue_int(4);
            let s = std::ffi::CString::new("s").unwrap();
            let string = kafka_common_MetricValue_string(s.as_ptr());
            let double = kafka_common_MetricValue_double(1.5);

            assert_eq!(kafka_common_MetricValue_as_long(long), 3);
            assert_eq!(kafka_common_MetricValue_as_int(int), 4);
            assert_eq!(
                std::ffi::CStr::from_ptr(kafka_common_MetricValue_as_string(string))
                    .to_str()
                    .unwrap(),
                "s"
            );

            // Every other kind reads as the documented absent value.
            for other in [int, string, double] {
                assert_eq!(kafka_common_MetricValue_as_long(other), -1);
            }
            for other in [long, string, double] {
                assert_eq!(kafka_common_MetricValue_as_int(other), -1);
            }
            for other in [long, int, double] {
                assert!(kafka_common_MetricValue_as_string(other).is_null());
            }
            for value in [long, int, string, double] {
                kafka_common_MetricValue_destroy(value);
            }
        }
    }
}
