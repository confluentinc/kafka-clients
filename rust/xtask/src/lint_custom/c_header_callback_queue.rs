/*
 * Copyright 2026 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! `check-c-header-callback-queue`: `confluent_kafka.h`, the header for C
//! programs, holds nothing of a client's callback queue.
//!
//! A C program calls the blocking functions and passes synchronous callbacks,
//! so nothing of it is queued. `build.rs` therefore declares the queue's
//! functions (`__execute_callbacks`, `__pending_callbacks`,
//! `__set_callbacks_notify`) and what feeds the queue (the `_cb` functions,
//! the `_new_async` constructors, the `__set_callback_result` reporters) in
//! `confluent_kafka_bindings.h` only, by the rule of
//! `build_support/c_header.rs`, which this lint shares. The rule works on
//! names, so a function of those kinds added later is left out without anyone
//! listing it; `ffi::tests` pins the generated headers against it.
//!
//! What the rule cannot do by itself is reported here:
//!
//! - `doc`: the doc of an item `confluent_kafka.h` declares (a function, a
//!   typedef, a struct or enum and its fields or enumerators) names something
//!   only the bindings header declares. The doc is written into the C header
//!   as it is, so a C programmer would read about a function they cannot
//!   call.
//! - `preamble`: the same, for the header's preamble (`header` in
//!   `cbindgen.toml`).
//! - `stale-exception`: a name of `C_PROGRAM_ASYNC`, the asynchronous
//!   constructors and reporters the C header keeps, is not an export any more.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use quote::ToTokens;

use super::{is_cfg_test, is_no_mangle, Context, Crate, Rule};
use crate::c_header::{self, Decl};
use crate::javadoc::doc_text;

/// One finding.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Finding {
    kind: &'static str,
    /// The C name the finding is about (`<struct>.<field>` for a field), or
    /// the configuration file for the preamble.
    subject: String,
    /// The bindings-only names a doc mentions.
    mentions: Vec<String>,
    file: String,
}

impl Finding {
    #[cfg(test)]
    pub(super) fn key(&self) -> String {
        if self.mentions.is_empty() {
            format!("{} {}", self.kind, self.subject)
        } else {
            format!("{} {}: {}", self.kind, self.subject, self.mentions.join(", "))
        }
    }

    fn message(&self) -> String {
        let names = self
            .mentions
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>()
            .join(", ");
        match self.kind {
            "doc" => format!(
                "{}: the doc of `{}` goes into confluent_kafka.h and names {names}, which only \
                 confluent_kafka_bindings.h declares",
                self.file, self.subject
            ),
            "preamble" => format!(
                "{}: the preamble of confluent_kafka.h names {names}, which only confluent_kafka_bindings.h declares",
                self.file
            ),
            _ => format!(
                "build_support/c_header.rs: `{}` is listed in `C_PROGRAM_ASYNC` but is not a C export",
                self.subject
            ),
        }
    }
}

/// The rule.
pub(super) struct CHeaderCallbackQueue {
    /// The cbindgen configuration whose `header` is the preamble of
    /// `confluent_kafka.h`; `None` skips that check.
    cbindgen_config: Option<PathBuf>,
}

/// An item of the C API with a doc: its C name, its doc lines and its file.
struct Documented {
    name: String,
    doc: Vec<String>,
    file: String,
}

impl CHeaderCallbackQueue {
    pub(super) fn new(ctx: &Context) -> Self {
        Self { cbindgen_config: ctx.cbindgen_config.clone() }
    }

    /// Every finding, and how many docs were inspected.
    pub(super) fn findings(&self, krate: &Crate) -> (Vec<Finding>, usize) {
        let mut functions = Vec::new();
        let mut typedefs = Vec::new();
        let mut other_uses = Vec::new();
        let mut function_docs = Vec::new();
        let mut typedef_docs = Vec::new();
        let mut other_docs = Vec::new();
        for (path, module) in &krate.modules {
            if path.first().map(String::as_str) != Some("ffi") {
                continue;
            }
            let file = module.file.display().to_string();
            let documented = |name: String, attrs: &[syn::Attribute]| Documented {
                name,
                doc: doc_text(attrs)
                    .map(|doc| doc.lines().map(str::to_owned).collect())
                    .unwrap_or_default(),
                file: file.clone(),
            };
            for item in &module.items {
                match item {
                    syn::Item::Fn(f) if is_no_mangle(&f.attrs) && !is_cfg_test(&f.attrs) => {
                        let name = f.sig.ident.to_string();
                        functions.push(Decl { name: name.clone(), uses: idents(&f.sig) });
                        function_docs.push(documented(name, &f.attrs));
                    },
                    syn::Item::Type(t) if is_c_item(&t.vis, &t.ident, &t.attrs) => {
                        let name = t.ident.to_string();
                        typedefs.push(Decl { name: name.clone(), uses: idents(&t.ty) });
                        typedef_docs.push(documented(name, &t.attrs));
                    },
                    syn::Item::Struct(s) if is_c_item(&s.vis, &s.ident, &s.attrs) => {
                        other_docs.push(documented(s.ident.to_string(), &s.attrs));
                        for (index, field) in s.fields.iter().enumerate() {
                            other_uses.extend(idents(&field.ty));
                            let field_name =
                                field.ident.as_ref().map_or_else(|| index.to_string(), ToString::to_string);
                            other_docs.push(documented(format!("{}.{field_name}", s.ident), &field.attrs));
                        }
                    },
                    syn::Item::Enum(e) if is_c_item(&e.vis, &e.ident, &e.attrs) => {
                        other_docs.push(documented(e.ident.to_string(), &e.attrs));
                        for variant in &e.variants {
                            other_docs.push(documented(variant.ident.to_string(), &variant.attrs));
                        }
                    },
                    _ => {},
                }
            }
        }
        let left_out = c_header::bindings_only_typedefs(&functions, &typedefs, &other_uses);
        let in_c_header = function_docs
            .iter()
            .filter(|item| !c_header::is_bindings_only(&item.name))
            .chain(typedef_docs.iter().filter(|item| !left_out.contains(&item.name)))
            .chain(&other_docs);

        let mut out = Vec::new();
        let mut checked = 0;
        for item in in_c_header {
            checked += 1;
            let mentions = c_header::bindings_only_mentions(&item.doc, &left_out);
            if !mentions.is_empty() {
                out.push(Finding { kind: "doc", subject: item.name.clone(), mentions, file: item.file.clone() });
            }
        }
        if let Some(config) = &self.cbindgen_config {
            if let Ok(text) = fs::read_to_string(config) {
                checked += 1;
                let mentions = c_header::bindings_only_mentions(&preamble(&text), &left_out);
                if !mentions.is_empty() {
                    out.push(Finding {
                        kind: "preamble",
                        subject: config.display().to_string(),
                        mentions,
                        file: config.display().to_string(),
                    });
                }
            }
        }
        let exports: BTreeSet<&str> = functions.iter().map(|function| function.name.as_str()).collect();
        // A crate without the C FFI (a test fixture, the published package)
        // has no export to keep.
        if !exports.is_empty() {
            for name in c_header::C_PROGRAM_ASYNC {
                if !exports.contains(name) {
                    out.push(Finding {
                        kind: "stale-exception",
                        subject: name.to_owned(),
                        mentions: Vec::new(),
                        file: String::new(),
                    });
                }
            }
        }
        out.sort();
        (out, checked)
    }
}

/// Whether the item is one cbindgen writes into the headers: `pub`, outside
/// `#[cfg(test)]` and named as the C API names its types (`kafka_*`).
fn is_c_item(vis: &syn::Visibility, ident: &syn::Ident, attrs: &[syn::Attribute]) -> bool {
    matches!(vis, syn::Visibility::Public(_)) && !is_cfg_test(attrs) && ident.to_string().starts_with("kafka_")
}

/// Every identifier in the tokens of `node`: the names a signature or a type
/// uses, among others.
fn idents(node: &impl ToTokens) -> Vec<String> {
    node.to_token_stream()
        .to_string()
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The lines of the `header = """ .. """` string of a cbindgen configuration.
fn preamble(config: &str) -> Vec<String> {
    config
        .lines()
        .skip_while(|line| !line.trim_start().starts_with("header = \"\"\""))
        .skip(1)
        .take_while(|line| !line.trim_start().starts_with("\"\"\""))
        .map(str::to_owned)
        .collect()
}

impl Rule for CHeaderCallbackQueue {
    fn name(&self) -> &'static str {
        "check-c-header-callback-queue"
    }

    fn check(&self, krate: &Crate, findings: &mut Vec<String>) -> usize {
        let (raw, checked) = self.findings(krate);
        findings.extend(raw.iter().map(Finding::message));
        checked
    }

    fn hint(&self) -> &'static str {
        "   confluent_kafka.h is the header for C programs, which call the blocking functions
   and pass synchronous callbacks: nothing of theirs is queued. A client's callback
   queue (`__execute_callbacks`, `__pending_callbacks`, `__set_callbacks_notify`) and
   what feeds it (the `_cb` functions, the `_new_async` constructors and the
   `__set_callback_result` reporters, except the ones of `C_PROGRAM_ASYNC`) are
   declared in confluent_kafka_bindings.h only (rust/build_support/c_header.rs).
   Say what a C program observes in the doc of the function it calls, and move what
   concerns the queue into the doc of the bindings-only function (the `_cb` twin, the
   `_new_async` constructor, `__execute_callbacks`) or into the bindings header's
   preamble in build.rs. A new reporter or asynchronous constructor that a blocking
   call of a C program needs is added to `C_PROGRAM_ASYNC`, with the reason."
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(name: &str, lib: &str, config: Option<&str>) -> Vec<String> {
        let dir: PathBuf = std::env::temp_dir().join(format!("xtask-c-header-queue-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("lib.rs"), lib).unwrap();
        let cbindgen_config = config.map(|text| {
            let path = dir.join("cbindgen.toml");
            fs::write(&path, text).unwrap();
            path
        });
        let krate = Crate::load(&dir.join("lib.rs")).unwrap();
        let (findings, _) = CHeaderCallbackQueue { cbindgen_config }.findings(&krate);
        fs::remove_dir_all(&dir).unwrap();
        findings
            .iter()
            .map(|finding| finding.key().replace(&dir.display().to_string(), "<dir>"))
            .collect()
    }

    /// The exports `C_PROGRAM_ASYNC` names, so that a fixture has no stale
    /// exception.
    const EXCEPTIONS: &str = r"
        #[unsafe(no_mangle)]
        pub extern fn kafka_common_serialization_Deserializer__set_callback_result() {}
        #[unsafe(no_mangle)]
        pub extern fn kafka_common_serialization_Deserializer_new_async() {}
        #[unsafe(no_mangle)]
        pub extern fn kafka_common_serialization_Serializer__set_callback_result() {}
        #[unsafe(no_mangle)]
        pub extern fn kafka_common_serialization_Serializer_new_async() {}
        #[unsafe(no_mangle)]
        pub extern fn kafka_consumer_Consumer__set_callback_result() {}
    ";

    fn ffi(items: &str) -> String {
        format!("pub mod ffi {{ {EXCEPTIONS} {items} }}")
    }

    #[test]
    fn test_a_c_header_doc_naming_a_bindings_only_function_is_reported() {
        let keys = run(
            "doc",
            &ffi(r"
                /// Blocks until the records are sent, running the queued callbacks as
                /// [`kafka_x_Foo__execute_callbacks`] does; a `_cb` one queues them.
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_flush() {}
                /// Reports through `kafka_consumer_Consumer__set_callback_result`.
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_poll() {}
                /// Runs the queued callbacks; see `kafka_x_Foo_flush_cb`.
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo__execute_callbacks() {}
                /// The twin of `kafka_x_Foo_flush`, run by `__execute_callbacks`.
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_flush_cb() {}
            "),
            None,
        );
        assert_eq!(keys, ["doc kafka_x_Foo_flush: kafka_x_Foo__execute_callbacks, _cb"]);
    }

    #[test]
    fn test_typedefs_follow_the_functions_that_use_them() {
        let keys = run(
            "typedefs",
            &ffi(r"
                /// Completion of `kafka_x_Foo_flush_cb`, queued for `__execute_callbacks`.
                pub type kafka_x_Foo_flush_cb_t = Option<unsafe extern fn(opaque: *mut u8)>;
                /// A method; its asynchronous form is `kafka_x_Foo_apply_async_fn_t`.
                pub type kafka_x_Foo_apply_fn_t = Option<unsafe extern fn(self_: *mut u8)>;
                /// Reports through `kafka_x_Foo__set_callback_result`.
                pub type kafka_x_Foo_apply_async_fn_t = Option<unsafe extern fn(self_: *mut u8, callback_id: i64)>;
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_flush_cb(cb: kafka_x_Foo_flush_cb_t) {}
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_new(apply: kafka_x_Foo_apply_fn_t) {}
                #[unsafe(no_mangle)]
                pub extern fn kafka_x_Foo_new_async(apply: kafka_x_Foo_apply_async_fn_t) {}
            "),
            None,
        );
        assert_eq!(keys, ["doc kafka_x_Foo_apply_fn_t: kafka_x_Foo_apply_async_fn_t"]);
    }

    #[test]
    fn test_struct_and_enum_docs_are_checked() {
        let keys = run(
            "items",
            &ffi(r"
                /// A view.
                #[repr(C)]
                pub struct kafka_x_Bytes_t {
                    /// Valid until `__execute_callbacks` returns.
                    pub data: *const u8,
                }
                /// The kinds of `kafka_x_Foo_kind_cb`.
                #[repr(C)]
                pub enum kafka_x_Kind_e {
                    /// Queued by a `_cb` function.
                    kafka_x_Kind_QUEUED = 0,
                }
                /// Not C-named, so not in the header: `__execute_callbacks`.
                pub struct Helper;
                #[cfg(test)]
                /// `__execute_callbacks`.
                pub struct kafka_x_TestOnly_t;
            "),
            None,
        );
        assert_eq!(
            keys,
            [
                "doc kafka_x_Bytes_t.data: __execute_callbacks",
                "doc kafka_x_Kind_QUEUED: _cb",
                "doc kafka_x_Kind_e: kafka_x_Foo_kind_cb",
            ]
        );
    }

    #[test]
    fn test_the_preamble_is_checked() {
        let config = "language = \"C\"\nheader = \"\"\"\n/**\n * Call `__execute_callbacks` until\n * __pending_callbacks reads 0.\n */\n\"\"\"\ninclude_guard = \"X_cb\"\n";
        let keys = run("preamble", &ffi(""), Some(config));
        assert_eq!(keys, ["preamble <dir>/cbindgen.toml: __execute_callbacks, __pending_callbacks"]);
        let clean = "header = \"\"\"\n/** The blocking API. */\n\"\"\"\n";
        assert!(run("preamble-clean", &ffi(""), Some(clean)).is_empty());
    }

    #[test]
    fn test_a_stale_exception_is_reported() {
        let keys = run(
            "stale",
            r"
            pub mod ffi {
                #[unsafe(no_mangle)]
                pub extern fn kafka_consumer_Consumer__set_callback_result() {}
            }
            ",
            None,
        );
        assert_eq!(
            keys,
            [
                "stale-exception kafka_common_serialization_Deserializer__set_callback_result",
                "stale-exception kafka_common_serialization_Deserializer_new_async",
                "stale-exception kafka_common_serialization_Serializer__set_callback_result",
                "stale-exception kafka_common_serialization_Serializer_new_async",
            ]
        );
        // A crate without the C FFI has nothing to keep.
        assert!(run("no-ffi", "pub mod producer { pub fn send() {} }", None).is_empty());
    }

    #[test]
    fn test_only_the_ffi_module_is_checked() {
        let keys = run(
            "scope",
            r"
            /// `__execute_callbacks`.
            #[unsafe(no_mangle)]
            pub extern fn kafka_outside() {}
            ",
            None,
        );
        assert!(keys.is_empty(), "{keys:?}");
    }
}
