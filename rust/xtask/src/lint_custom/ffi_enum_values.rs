// Copyright 2026 Confluent Inc.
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

//! `check-ffi-enum-values`: every enumerator of a C enum has an explicit
//! integer value (CLAUDE.md §4, Enums: "Each enum value needs an explicit
//! integer value set, so it doesn't depend on the order of them").
//!
//! A C enum is an enum under `ffi` with a `#[repr(..)]` attribute, the shape
//! cbindgen writes into the headers as a C `enum` (`kafka_common_GroupState_e`).
//! The rule reports:
//!
//! - `implicit-value`: a variant without `= <value>`. Its value would be its
//!   position, so inserting or reordering variants would silently change the
//!   numbers a compiled C caller switches on.
//! - `data-variant`: a variant with fields. A C enum has none, and a tagged
//!   union's tag would take its value from the variant order.

use super::{is_cfg_test, Crate, Rule};

/// One enumerator without an explicit value, or one variant with fields.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Finding {
    kind: &'static str,
    /// The crate path of the variant, e.g. `ffi::common::group_state::kafka_common_GroupState_e::kafka_common_GroupState_STABLE`.
    subject: String,
    file: String,
}

impl Finding {
    #[cfg(test)]
    pub(super) fn key(&self) -> String {
        format!("{} {}", self.kind, self.subject)
    }

    fn message(&self) -> String {
        let detail = match self.kind {
            "implicit-value" => "has no explicit value; write `= <value>`, keeping the value it has today",
            _ => "carries data; a C enum's enumerators are plain integers",
        };
        format!("{}: {} `{}` {detail}", self.file, self.kind, self.subject)
    }
}

/// The rule.
pub(super) struct FfiEnumValues;

impl FfiEnumValues {
    /// Every finding, and how many C enums were inspected.
    pub(super) fn findings(&self, krate: &Crate) -> (Vec<Finding>, usize) {
        let mut out = Vec::new();
        let mut checked = 0;
        for (path, module) in &krate.modules {
            if path.first().map(String::as_str) != Some("ffi") {
                continue;
            }
            let prefix = path.join("::");
            let file = module.file.display().to_string();
            for item in &module.items {
                let syn::Item::Enum(e) = item else { continue };
                if is_cfg_test(&e.attrs) || !has_repr(&e.attrs) {
                    continue;
                }
                checked += 1;
                for variant in &e.variants {
                    let kind = if !matches!(variant.fields, syn::Fields::Unit) {
                        "data-variant"
                    } else if variant.discriminant.is_none() {
                        "implicit-value"
                    } else {
                        continue;
                    };
                    out.push(Finding {
                        kind,
                        subject: format!("{prefix}::{}::{}", e.ident, variant.ident),
                        file: file.clone(),
                    });
                }
            }
        }
        out.sort();
        (out, checked)
    }
}

/// Whether the attributes hold a `#[repr(..)]`: `C` or an integer type, which
/// is what makes cbindgen write the enum into the header.
fn has_repr(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| attr.path().is_ident("repr"))
}

impl Rule for FfiEnumValues {
    fn name(&self) -> &'static str {
        "check-ffi-enum-values"
    }

    fn check(&self, krate: &Crate, findings: &mut Vec<String>) -> usize {
        let (raw, checked) = self.findings(krate);
        findings.extend(raw.iter().map(Finding::message));
        checked
    }

    fn hint(&self) -> &'static str {
        "   Every enumerator of a C enum sets its value explicitly (CLAUDE.md §4, Enums),
   so adding or reordering variants never renumbers the others:
   `kafka_common_GroupState_STABLE = 3,`. Give an existing enumerator the value it
   already has (its position counted from 0, or one more than the previous explicit
   value): changing it breaks every compiled C caller."
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    fn run(name: &str, lib: &str) -> Vec<String> {
        let dir: PathBuf = std::env::temp_dir().join(format!("xtask-ffi-enum-values-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("lib.rs"), lib).unwrap();
        let krate = Crate::load(&dir.join("lib.rs")).unwrap();
        let (findings, _) = FfiEnumValues.findings(&krate);
        fs::remove_dir_all(&dir).unwrap();
        findings.iter().map(Finding::key).collect()
    }

    #[test]
    fn test_implicit_values_are_reported_per_variant() {
        let keys = run(
            "implicit",
            r"
            pub mod ffi {
                #[repr(C)]
                pub enum kafka_x_Foo_e { kafka_x_Foo_A = 0, kafka_x_Foo_B, kafka_x_Foo_C = 2 }
                #[repr(i32)]
                pub enum kafka_x_Bar_e { kafka_x_Bar_A }
            }
            ",
        );
        assert_eq!(
            keys,
            [
                "implicit-value ffi::kafka_x_Bar_e::kafka_x_Bar_A",
                "implicit-value ffi::kafka_x_Foo_e::kafka_x_Foo_B",
            ]
        );
    }

    #[test]
    fn test_explicit_values_pass() {
        let keys = run(
            "explicit",
            r"
            pub mod ffi {
                #[repr(C)]
                pub enum kafka_x_Foo_e { kafka_x_Foo_A = 0, kafka_x_Foo_B = 1, kafka_x_Foo_C = -1 }
            }
            ",
        );
        assert!(keys.is_empty(), "{keys:?}");
    }

    #[test]
    fn test_only_repr_enums_under_ffi_are_checked() {
        let keys = run(
            "scope",
            r"
            #[repr(C)]
            pub enum Outside { A, B }
            pub mod ffi {
                pub enum NotExported { A, B }
                #[cfg(test)]
                #[repr(C)]
                pub enum InTest { A, B }
                pub mod nested {
                    #[repr(C)]
                    pub enum kafka_y_Baz_e { kafka_y_Baz_A }
                }
            }
            ",
        );
        assert_eq!(keys, ["implicit-value ffi::nested::kafka_y_Baz_e::kafka_y_Baz_A"]);
    }

    #[test]
    fn test_data_variants_are_reported() {
        let keys = run(
            "data",
            r"
            pub mod ffi {
                #[repr(C)]
                pub enum kafka_x_Foo_e { kafka_x_Foo_A = 0, kafka_x_Foo_B(i32) }
            }
            ",
        );
        assert_eq!(keys, ["data-variant ffi::kafka_x_Foo_e::kafka_x_Foo_B"]);
    }
}
