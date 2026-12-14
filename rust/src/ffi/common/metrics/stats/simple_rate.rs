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

//! `kafka_common_metrics_stats_SimpleRate_t`:
//! `org.apache.kafka.common.metrics.stats.SimpleRate` (CLAUDE.md §4), a
//! rate whose window is the time since the first sample. See the module
//! docs of `stats` for the interface views.

use std::ffi::c_char;

use crate::common::metrics::stats::SimpleRate;
use crate::ffi::common::metrics::measurable::kafka_common_metrics_Measurable_t;
use crate::ffi::common::metrics::measurable_stat::kafka_common_metrics_MeasurableStat_t;
use crate::ffi::common::metrics::metric_config::{kafka_common_metrics_MetricConfig_t, metric_config_ref};
use crate::ffi::common::metrics::metric_value_provider::kafka_common_metrics_MetricValueProvider_t;
use crate::ffi::common::metrics::stat::kafka_common_metrics_Stat_t;
use crate::ffi::common::metrics::stats::StatHandle;
use crate::ffi::ffi_guard;
use crate::ffi::util::into_c_string;

/// Opaque handle to a [`SimpleRate`].
#[repr(C)]
pub struct kafka_common_metrics_stats_SimpleRate_t {
    _private: [u8; 0],
}

/// The handle behind a pointer.
///
/// # Safety
///
/// `self_` must be a valid handle of this class, alive for `'a`.
unsafe fn handle<'a>(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
    param: &'static str,
) -> &'a StatHandle<SimpleRate> {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class alive for
    // `'a`, so it points at the `StatHandle<SimpleRate>` one of this class's constructors boxed, as
    // `StatHandle::from_ptr` requires.
    unsafe { StatHandle::from_ptr(self_ as *const StatHandle<SimpleRate>, param) }
}

/// `new SimpleRate()`.
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with
/// `kafka_common_metrics_stats_SimpleRate_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_metrics_stats_SimpleRate_new() -> *mut kafka_common_metrics_stats_SimpleRate_t {
    StatHandle::boxed(SimpleRate::new()) as *mut kafka_common_metrics_stats_SimpleRate_t
}

/// `windowSize(MetricConfig config, long now)`.
///
/// # Parameters
///
/// - `config` - The metric configuration.
/// - `now` - The current time in milliseconds.
///
/// # Returns
///
/// The elapsed window in milliseconds.
///
/// # Safety
///
/// `self_` must be a valid handle of this class and `config` a valid
/// metric-config handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate_window_size(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
    config: *const kafka_common_metrics_MetricConfig_t,
    now: i64,
) -> i64 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class, as `handle`
    // requires; the reference is used only within this call.
    unsafe { handle(self_, "self_") }
        .stat()
        // SAFETY: Per this function's `# Safety`, `config` is a valid metric-config handle, as
        // `metric_config_ref` requires; the reference is used only within this call.
        .window_size(unsafe { metric_config_ref(config, "config") }, now)
}

/// Returns the stat as the `Stat` interface.
///
/// # Returns
///
/// The stat as the `Stat` interface.
///
/// # Safety
///
/// `self_` must be a valid handle of this class.
///
/// The returned view is borrowed, valid as long as `self_`, and is never passed to an interface
/// `_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate__as_Stat(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
) -> *const kafka_common_metrics_Stat_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class, as `handle`
    // requires. The view returned is cached in the handle's `OnceLock`, so it lives as long as the
    // handle; that is the rustdoc's "valid as long as the handle".
    unsafe { handle(self_, "self_") }.as_stat()
}

/// Returns the stat as the `Measurable` interface.
///
/// # Returns
///
/// The stat as the `Measurable` interface.
///
/// # Safety
///
/// `self_` must be a valid handle of this class.
///
/// The returned view is borrowed, valid as long as `self_`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate__as_Measurable(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
) -> *const kafka_common_metrics_Measurable_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class, as `handle`
    // requires. The view returned is cached in the handle's `OnceLock`, so it lives as long as the
    // handle; that is the rustdoc's "valid as long as the handle".
    unsafe { handle(self_, "self_") }.as_measurable()
}

/// Returns the stat as the `MetricValueProvider` interface (Java's `Measurable` extends it).
///
/// # Returns
///
/// The stat as the `MetricValueProvider` interface (Java's `Measurable` extends it).
///
/// # Safety
///
/// `self_` must be a valid handle of this class.
///
/// The returned view is borrowed, valid as long as `self_`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate__as_MetricValueProvider(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
) -> *const kafka_common_metrics_MetricValueProvider_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class, as `handle`
    // requires. The view returned is cached in the handle's `OnceLock`, so it lives as long as the
    // handle; that is the rustdoc's "valid as long as the handle".
    unsafe { handle(self_, "self_") }.as_metric_value_provider()
}

/// Returns the stat as the `MeasurableStat` interface; a sensor it is added to shares the stat.
///
/// # Returns
///
/// The stat as the `MeasurableStat` interface; a sensor it is added to shares the stat.
///
/// # Safety
///
/// `self_` must be a valid handle of this class.
///
/// The returned view is borrowed, valid as long as `self_`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate__as_MeasurableStat(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
) -> *const kafka_common_metrics_MeasurableStat_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle of this class, as `handle`
    // requires. The view returned is cached in the handle's `OnceLock`, so it lives as long as the
    // handle; that is the rustdoc's "valid as long as the handle".
    unsafe { handle(self_, "self_") }.as_measurable_stat()
}

/// Returns `toString()`, as a string.
///
/// # Returns
///
/// `toString()`, as a string.
///
/// # Safety
///
/// `self_` must be a valid handle of this class.
///
/// The returned string is owned by the caller, freed with `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate_to_string(
    self_: *const kafka_common_metrics_stats_SimpleRate_t,
) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid handle, as `handle` requires; the string is built during the call.
    into_c_string(&unsafe { handle(self_, "self_") }.stat().to_string())
}

/// Frees an owned handle; null is a no-op. A sensor the stat was added to
/// keeps it alive.
///
/// # Safety
///
/// `self_` must be null or an owned handle not yet destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_metrics_stats_SimpleRate_destroy(
    self_: *mut kafka_common_metrics_stats_SimpleRate_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is null or an owned handle not yet destroyed,
    // a `StatHandle<SimpleRate>` from this class's constructors, as `StatHandle::destroy` requires;
    // a sensor the stat was added to keeps its own `Arc` of the stat.
    unsafe { StatHandle::destroy(self_ as *mut StatHandle<SimpleRate>) }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use super::*;
    use crate::common::metrics::{Measurable, MetricConfig, Stat};
    use crate::ffi::common::metrics::measurable::kafka_common_metrics_Measurable_measure;
    use crate::ffi::common::metrics::metric_config::{
        kafka_common_metrics_MetricConfig_destroy, kafka_common_metrics_MetricConfig_new,
    };
    use crate::ffi::common::metrics::stat::kafka_common_metrics_Stat_record;

    #[test]
    fn window_size_and_views_follow_the_rust_stat() {
        let stat = kafka_common_metrics_stats_SimpleRate_new();
        let reference = SimpleRate::new();
        let config = kafka_common_metrics_MetricConfig_new();
        // SAFETY: Test code: `stat` comes from `kafka_common_metrics_stats_SimpleRate_new` and is
        // destroyed once, after the calls through it and the views it caches; `config` comes from
        // `kafka_common_metrics_MetricConfig_new` and is destroyed once, after them.
        unsafe {
            kafka_common_metrics_Stat_record(kafka_common_metrics_stats_SimpleRate__as_Stat(stat), config, 2.0, 0);
            kafka_common_metrics_Stat_record(kafka_common_metrics_stats_SimpleRate__as_Stat(stat), config, 4.0, 1_000);
            reference.record(&MetricConfig::new(), 2.0, 0);
            reference.record(&MetricConfig::new(), 4.0, 1_000);
            assert_eq!(
                kafka_common_metrics_stats_SimpleRate_window_size(stat, config, 2_000),
                reference.window_size(&MetricConfig::new(), 2_000)
            );
            assert_eq!(
                kafka_common_metrics_Measurable_measure(
                    kafka_common_metrics_stats_SimpleRate__as_Measurable(stat),
                    config,
                    2_000
                ),
                reference.measure(&MetricConfig::new(), 2_000)
            );
            assert!(!kafka_common_metrics_stats_SimpleRate__as_MeasurableStat(stat).is_null());
            kafka_common_metrics_stats_SimpleRate_destroy(stat);
            kafka_common_metrics_stats_SimpleRate_destroy(ptr::null_mut());
            kafka_common_metrics_MetricConfig_destroy(config);
        }
    }
}
