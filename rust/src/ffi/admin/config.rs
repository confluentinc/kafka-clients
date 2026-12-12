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

//! `kafka_admin_Config_t`: `org.apache.kafka.clients.admin.Config`
//! (CLAUDE.md §4). `get` returns a borrowed entry handle valid as long as
//! the config; `entries` returns owned copies.

use crate::ffi::precondition::{require_element, require_list, require_ref};
use std::collections::BTreeMap;
use std::ffi::{c_char, c_void};

use crate::admin::Config;
use crate::ffi::admin::config_entry::{
    ConfigEntryInner, box_config_entry, config_entry_ref, destroy_config_entry_element, kafka_admin_ConfigEntry_t,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{box_list, c_str_to_option, into_c_string, kafka_List_t};

/// Opaque handle to a [`Config`].
#[repr(C)]
pub struct kafka_admin_Config_t {
    _private: [u8; 0],
}

/// What a [`kafka_admin_Config_t`] points at: the config plus one handle per
/// entry, keyed by name, which `get` borrows out.
pub(crate) struct ConfigInner {
    config: Config,
    entries: BTreeMap<String, ConfigEntryInner>,
}

impl ConfigInner {
    pub(crate) fn new(config: Config) -> Self {
        let entries = config
            .entries()
            .map(|entry| (entry.name().to_string(), ConfigEntryInner::new(entry.clone())))
            .collect();
        Self { config, entries }
    }
}

/// What a handle points at.
///
/// # Safety
///
/// `config` must be a valid config handle, kept alive for `'a`.
unsafe fn inner_ref<'a>(config: *const kafka_admin_Config_t, param: &'static str) -> &'a ConfigInner {
    // SAFETY: Per this function's `# Safety`, `config` is a valid config handle kept alive for
    // `'a`; every `kafka_admin_Config_t` is the `Box::into_raw` of a `Box<ConfigInner>`
    // (`box_config`, the only producer), so the shared reference is to a live `ConfigInner`, which
    // no entry point mutates.
    unsafe { require_ref::<_, ConfigInner>(config, param) }
}

/// The config behind a handle.
///
/// # Safety
///
/// `config` must be a valid config handle, kept alive for `'a`.
pub(crate) unsafe fn config_ref<'a>(config: *const kafka_admin_Config_t, param: &'static str) -> &'a Config {
    // SAFETY: Per this function's `# Safety`, `config` is a valid config handle kept alive for
    // `'a`, as `inner_ref` requires.
    &unsafe { inner_ref(config, param) }.config
}

/// Hands `config` to C as an owned handle, freed with
/// [`kafka_admin_Config_destroy`].
pub(crate) fn box_config(config: Config) -> *mut kafka_admin_Config_t {
    Box::into_raw(Box::new(ConfigInner::new(config))) as *mut kafka_admin_Config_t
}

/// Frees a `kafka_admin_Config_t *` element of an owned container.
///
/// # Safety
///
/// `element` must be an owned config handle not yet destroyed, that no other
/// call uses at the same time; it is not used afterwards, nor are the entry
/// views it handed out.
pub(crate) unsafe fn destroy_config_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned config handle not yet
    // destroyed, that no other call uses at the same time and that is not used afterwards, nor are
    // the entry views it handed out, as `kafka_admin_Config_destroy` requires.
    unsafe { kafka_admin_Config_destroy(element as *mut kafka_admin_Config_t) };
}

/// Create a configuration instance with the provided entries.
///
/// # Parameters
///
/// - `entries` - a borrowed list of `const kafka_admin_ConfigEntry_t *`, copied; a later entry with
///   the same name replaces an earlier one, as in Java
///
/// # Returns
///
/// The new handle.
///
/// # Safety
///
/// `entries` must be a valid list whose elements are valid config-entry handles, all kept
/// alive and not mutated for this call. The config is owned by the caller, freed with
/// `kafka_admin_Config_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Config_new(entries: *const kafka_List_t) -> *mut kafka_admin_Config_t {
    // SAFETY: Per this function's `# Safety`, `entries` is a valid list, alive and not
    // mutated for this call, as `require_list` requires; the borrowed slice is consumed by
    // `Config::new` within this call.
    let entries = unsafe { require_list(entries, "entries") }.iter().map(|&element| {
        // SAFETY: Per this function's `# Safety`, each element of `entries` is a valid config-entry
        // handle, kept alive for this call, as `config_entry_ref` requires; the entry is cloned at
        // once.
        unsafe {
            config_entry_ref(
                require_element(element, "entries") as *const kafka_admin_ConfigEntry_t,
                "entries",
            )
        }
        .clone()
    });
    box_config(Config::new(entries))
}

/// Configuration entries for a resource.
///
/// # Returns
///
/// The entries, sorted by name (Java's collection order is unspecified).
///
/// # Safety
///
/// `self_` must be a valid config handle. The list of owned `kafka_admin_ConfigEntry_t *` copies is
/// owned by the caller, freed together with `kafka_List_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Config_entries(self_: *const kafka_admin_Config_t) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid config handle, kept alive for this
    // call, as `config_ref` requires.
    let mut entries: Vec<_> = unsafe { config_ref(self_, "self_") }.entries().collect();
    entries.sort_unstable_by(|a, b| a.name().cmp(b.name()));
    let elements = entries
        .into_iter()
        .map(|entry| box_config_entry(entry.clone()) as *mut c_void)
        .collect();
    box_list(elements, Some(destroy_config_entry_element))
}

/// Get the configuration entry with the provided name or `NULL` if there isn't one.
///
/// # Parameters
///
/// - `name` - the configuration name, or `NULL`, which names no entry
///
/// # Returns
///
/// The entry, or `NULL` when there is no entry with that name.
///
/// # Safety
///
/// `self_` must be a valid config handle and `name` `NULL` or a valid NUL-terminated string. The entry is
/// borrowed, valid as long as the config, and never passed to `kafka_admin_ConfigEntry_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Config_get(
    self_: *const kafka_admin_Config_t,
    name: *const c_char,
) -> *const kafka_admin_ConfigEntry_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid config handle, kept alive for this
    // call, as `inner_ref` requires; the returned view points at a `ConfigEntryInner` stored in the
    // `entries` map of the boxed `ConfigInner`, which nothing mutates, so it stays in place until
    // `kafka_admin_Config_destroy`.
    let entries = &unsafe { inner_ref(self_, "self_") }.entries;
    // SAFETY: Per this function's `# Safety`, `name` is NULL or a valid NUL-terminated string, as
    // `c_str_to_option` requires. No entry has a `null` name, so Java's `entries.get(null)` misses.
    unsafe { c_str_to_option(name) }
        .and_then(|name| entries.get(&name))
        .map_or(std::ptr::null(), ConfigEntryInner::as_ptr)
}

/// Returns the config's string form, as Java's `toString()`.
///
/// # Returns
///
/// The config's string form, as Java's `toString()`.
///
/// # Safety
///
/// `self_` must be a valid config handle. The string is owned by the caller, freed with
/// `kafka_string_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Config_to_string(self_: *const kafka_admin_Config_t) -> *mut c_char {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid config handle, kept alive for this
    // call, as `config_ref` requires.
    into_c_string(&unsafe { config_ref(self_, "self_") }.to_string())
}

/// Frees an owned config handle; `NULL` is a no-op.
///
/// # Safety
///
/// `self_` must be `NULL` or an owned config handle not yet destroyed, that no
/// other call uses at the same time; it is not used afterwards, nor are the
/// entry views `kafka_admin_Config_get` handed out.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_admin_Config_destroy(self_: *mut kafka_admin_Config_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, an owned
        // config handle not yet destroyed, that no other call uses at the same time and that is not
        // used afterwards, nor are its entry views; every handle is the `Box::into_raw` of a
        // `Box<ConfigInner>` (`box_config`), so `from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut ConfigInner) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CStr;
    use std::ptr;

    use super::*;
    use crate::admin::ConfigEntry;
    use crate::ffi::admin::config_entry::{kafka_admin_ConfigEntry_destroy, kafka_admin_ConfigEntry_name};
    use crate::ffi::util::{
        kafka_List_add, kafka_List_destroy, kafka_List_get, kafka_List_new, kafka_List_size, kafka_string_destroy,
    };

    #[test]
    fn config_copies_entries_sorts_them_and_borrows_them_out() {
        let b = ConfigEntry::new("b".to_string(), Some("2".to_string()));
        let a = ConfigEntry::new("a".to_string(), None);
        // SAFETY: Test code: `list` owns nothing and holds the owned entry handles `b_handle` and
        // `a_handle`, all alive until `kafka_admin_Config_new` copied them, then each destroyed
        // once; `config` is the owned handle that call returned, destroyed once, last, and the
        // entry view `kafka_admin_Config_get` returns is read while `config` is alive; `entries` is
        // the owned list `kafka_admin_Config_entries` returned, whose elements are config-entry
        // handles, read while alive and destroyed once; `s` is the owned string
        // `kafka_admin_Config_to_string` returned, read while alive and freed once with
        // `kafka_string_destroy`; destroying null is a no-op.
        unsafe {
            let list = kafka_List_new();
            let b_handle = box_config_entry(b.clone());
            let a_handle = box_config_entry(a.clone());
            kafka_List_add(list, b_handle as *mut c_void);
            kafka_List_add(list, a_handle as *mut c_void);
            let config = kafka_admin_Config_new(list);
            kafka_admin_ConfigEntry_destroy(b_handle);
            kafka_admin_ConfigEntry_destroy(a_handle);
            kafka_List_destroy(list);

            let expected = Config::new([b.clone(), a.clone()]);
            assert_eq!(*config_ref(config, "config"), expected);
            assert_eq!(*config_entry_ref(kafka_admin_Config_get(config, c"b".as_ptr()), "value"), b);
            assert!(kafka_admin_Config_get(config, c"missing".as_ptr()).is_null());
            // Java's `entries.get(null)` misses: no entry has a null name.
            assert!(kafka_admin_Config_get(config, ptr::null()).is_null());

            let entries = kafka_admin_Config_entries(config);
            assert_eq!(kafka_List_size(entries), 2);
            let first = kafka_List_get(entries, 0) as *const kafka_admin_ConfigEntry_t;
            assert_eq!(CStr::from_ptr(kafka_admin_ConfigEntry_name(first)).to_str().unwrap(), "a");
            assert_eq!(
                *config_entry_ref(kafka_List_get(entries, 1) as *const kafka_admin_ConfigEntry_t, "value"),
                b
            );
            kafka_List_destroy(entries);

            // `Config.toString()` renders a `HashMap` in Java too, so the entry
            // order is unspecified: check the pieces, not the whole string.
            let s = kafka_admin_Config_to_string(config);
            let rendered = CStr::from_ptr(s).to_str().unwrap();
            assert!(
                rendered.starts_with("Config(entries=[") && rendered.ends_with("])"),
                "{rendered}"
            );
            assert!(
                rendered.contains(&a.to_string()) && rendered.contains(&b.to_string()),
                "{rendered}"
            );
            kafka_string_destroy(s);
            kafka_admin_Config_destroy(config);
            kafka_admin_Config_destroy(ptr::null_mut());
        }
    }
}
