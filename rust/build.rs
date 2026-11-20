/*
 * Copyright 2025 Confluent Inc.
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

// The generator's sources, compiled into this build script rather than taken
// as a `generator` dependency: a path-only dependency cannot be published, and
// these sources ship inside the package (see `generator/crate/Cargo.toml`).
#[path = "generator/src/lib.rs"]
mod generator;

// The rewrite of the C headers' doc comments into Doxygen commands
// (`.claude/rules/documentation.md` §9); its tests run in `xtask`.
#[cfg(feature = "ffi")]
#[path = "build_support/c_doc.rs"]
mod c_doc;

use std::env;
use std::fs;
use std::path::Path;
use std::process::Command;

fn format_generated_dir(dir: &Path) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "rs") {
                let _ = Command::new("rustfmt").arg("--edition").arg("2021").arg(&path).status();
            }
        }
    }
}

fn main() {
    println!("cargo:rerun-if-changed=generator/messages/");
    println!("cargo:rerun-if-changed=generator/test-messages/");
    // The emitted code depends on the generator's own source, not just on the
    // message specs. Without this, editing the generator leaves the previously
    // generated files in OUT_DIR untouched and the build silently stale.
    println!("cargo:rerun-if-changed=generator/src/");

    let out_dir = env::var("OUT_DIR").unwrap();
    let generated_dir = Path::new(&out_dir).join("generated");

    // Call the generator library function to generate message code
    eprintln!("Generating message code from JSON specifications...");

    match generator::generate_messages(Path::new("generator/messages"), &generated_dir) {
        Ok(()) => {
            eprintln!("Message generation complete.");
        },
        Err(e) => {
            eprintln!("Error: Message generation failed: {}", e);
            panic!("Failed to generate message code: {}", e);
        },
    }

    // Generate api_message_type.rs (Rust equivalent of Java's generated ApiMessageType)
    eprintln!("Generating ApiMessageType...");
    match generator::generate_api_message_type(Path::new("generator/messages"), &generated_dir) {
        Ok(()) => {
            eprintln!("ApiMessageType generation complete.");
        },
        Err(e) => {
            eprintln!("Error: ApiMessageType generation failed: {}", e);
            panic!("Failed to generate ApiMessageType: {}", e);
        },
    }

    // Generate test-only message types from test-messages/
    // Always generated (build.rs can't distinguish test vs release), but only
    // included in the crate when the "test-messages" feature is enabled.
    let test_messages_dir = Path::new("generator/test-messages");
    if test_messages_dir.exists() {
        let test_generated_dir = Path::new(&out_dir).join("test_generated");
        eprintln!("Generating test-only message code...");
        match generator::generate_messages(test_messages_dir, &test_generated_dir) {
            Ok(()) => {
                // Remove api_message_type from test mod.rs — test messages don't need it
                // and it would conflict with the main generated api_message_type.
                let mod_file = test_generated_dir.join("mod.rs");
                if let Ok(content) = fs::read_to_string(&mod_file) {
                    let filtered: String = content
                        .lines()
                        .filter(|line| !line.contains("api_message_type"))
                        .map(|line| format!("{}\n", line))
                        .collect();
                    let _ = fs::write(&mod_file, filtered);
                }
                // Remove the unused api_message_type.rs file
                let _ = fs::remove_file(test_generated_dir.join("api_message_type.rs"));
                eprintln!("Test message generation complete.");
            },
            Err(e) => {
                eprintln!("Error: Test message generation failed: {}", e);
                panic!("Failed to generate test message code: {}", e);
            },
        }
        format_generated_dir(&test_generated_dir);
    }

    // Format generated files
    eprintln!("Formatting generated files...");
    format_generated_dir(&generated_dir);
    eprintln!("Generated files formatted.");

    // Generate C header when the ffi feature is enabled
    #[cfg(feature = "ffi")]
    {
        // The published package leaves the C FFI out (see the `include` list in
        // `Cargo.toml`): fail with a clear message rather than rustc's "file not
        // found for module `ffi`".
        if !Path::new("src/ffi").exists() {
            panic!(
                "the `ffi` feature is not available in the published crate: \
                 the C FFI is built from the source repository (c/ and python/)"
            );
        }

        println!("cargo:rerun-if-changed=src/");
        println!("cargo:rerun-if-changed=cbindgen.toml");
        println!("cargo:rerun-if-changed=build_support/");

        let crate_dir = env::var("CARGO_MANIFEST_DIR").unwrap();
        let header_path = Path::new(&crate_dir).join("target/include/confluent_kafka.h");

        if let Some(parent) = header_path.parent() {
            fs::create_dir_all(parent).expect("Failed to create target/include/");
        }

        let config = cbindgen::Config::from_file("cbindgen.toml").expect("Failed to read cbindgen.toml");

        // The header is the C API: a binding compiled against a stale one
        // fails at link time with no hint of why, so a cbindgen failure fails
        // the build here instead.
        let mut bindings = cbindgen::Builder::new()
            .with_crate(&crate_dir)
            .with_config(config)
            .generate()
            .unwrap_or_else(|e| panic!("cbindgen failed to generate the C header: {e}"));
        doxygen::translate(&mut bindings);
        bindings.write_to_file(&header_path);
        eprintln!("C header generated: {}", header_path.display());

        // The same bindings with every function that has no error channel
        // replaced by the `_err` twin `#[ffi_guard]` (crate `ffi-macros`) emits
        // beside it. cbindgen reads the unexpanded source and never sees the
        // twins, so they are derived here from the functions it parsed, by the
        // rule the macro follows.
        let bindings_path = Path::new(&crate_dir).join("target/include/confluent_kafka_bindings.h");
        bindings_header::to_err_twins(&mut bindings);
        bindings.write_to_file(&bindings_path);
        eprintln!("C header generated: {}", bindings_path.display());
    }
}

/// The doc comments of the C headers, from the rustdoc layout of
/// `.claude/rules/documentation.md` to Doxygen commands (§9 there).
#[cfg(feature = "ffi")]
mod doxygen {
    use std::collections::BTreeMap;

    use cbindgen::Bindings;
    use cbindgen::ir::{Documentation, Function, ItemContainer, Type};

    use crate::c_doc;

    /// The `@param` entry of a fallible function's trailing `out_err`, which
    /// `.claude/rules/documentation.md` §1 leaves out of the Rust docs.
    pub(super) const OUT_ERR_DOC: &str = "Receives an owned error on failure; see the header preamble.";

    /// The `@param` entry of an interface constructor's `void *self_`, whose
    /// meaning CLAUDE.md §4 fixes for every interface.
    const INTERFACE_SELF_DOC: &str = "The caller's object, passed as the first argument of every function pointer; the caller keeps it alive until the registration is released.";

    /// Rewrites the doc of every function, item, field and enumerator of
    /// `bindings`, and adds the `@param` entries of `self_` and `out_err`.
    ///
    /// # Panics
    ///
    /// When a doc cannot be written into a C comment, naming every such item.
    pub(super) fn translate(bindings: &mut Bindings) {
        let links = links(bindings);
        let mut errors = Vec::new();
        let mut rewrite =
            |name: &str, documentation: &mut Documentation, links: &BTreeMap<String, String>| match c_doc::to_doxygen(
                &documentation.doc_comment,
                links,
            ) {
                Ok(doc) => documentation.doc_comment = doc,
                Err(e) => errors.push(format!("the doc of `{name}` cannot go into the C header: {e}")),
            };
        for function in &mut bindings.functions {
            let name = function.path.name().to_owned();
            rewrite(&name, &mut function.documentation, &links);
            add_fixed_params(function, &links);
        }
        for item in &mut bindings.items {
            match item {
                ItemContainer::Struct(item) => {
                    rewrite(&item.export_name, &mut item.documentation, &links);
                    for field in &mut item.fields {
                        rewrite(
                            &format!("{}.{}", item.export_name, field.name),
                            &mut field.documentation,
                            &links,
                        );
                    }
                },
                ItemContainer::Union(item) => {
                    rewrite(&item.export_name, &mut item.documentation, &links);
                    for field in &mut item.fields {
                        rewrite(
                            &format!("{}.{}", item.export_name, field.name),
                            &mut field.documentation,
                            &links,
                        );
                    }
                },
                ItemContainer::Enum(item) => {
                    rewrite(&item.export_name, &mut item.documentation, &links);
                    for variant in &mut item.variants {
                        rewrite(&variant.export_name, &mut variant.documentation, &links);
                    }
                },
                ItemContainer::Typedef(item) => rewrite(&item.export_name, &mut item.documentation, &links),
                ItemContainer::OpaqueItem(item) => rewrite(&item.export_name, &mut item.documentation, &links),
                ItemContainer::Constant(item) => rewrite(&item.export_name, &mut item.documentation, &links),
                ItemContainer::Static(item) => rewrite(&item.export_name, &mut item.documentation, &links),
            }
        }
        assert!(errors.is_empty(), "{}", errors.join("\n"));
    }

    /// Applies `edit` to the doc lines of every function, item, field and
    /// enumerator of `bindings`.
    pub(super) fn for_each_doc(bindings: &mut Bindings, mut edit: impl FnMut(&mut Vec<String>)) {
        for function in &mut bindings.functions {
            edit(&mut function.documentation.doc_comment);
        }
        for item in &mut bindings.items {
            match item {
                ItemContainer::Struct(item) => {
                    edit(&mut item.documentation.doc_comment);
                    item.fields
                        .iter_mut()
                        .for_each(|field| edit(&mut field.documentation.doc_comment));
                },
                ItemContainer::Union(item) => {
                    edit(&mut item.documentation.doc_comment);
                    item.fields
                        .iter_mut()
                        .for_each(|field| edit(&mut field.documentation.doc_comment));
                },
                ItemContainer::Enum(item) => {
                    edit(&mut item.documentation.doc_comment);
                    item.variants
                        .iter_mut()
                        .for_each(|variant| edit(&mut variant.documentation.doc_comment));
                },
                ItemContainer::Typedef(item) => edit(&mut item.documentation.doc_comment),
                ItemContainer::OpaqueItem(item) => edit(&mut item.documentation.doc_comment),
                ItemContainer::Constant(item) => edit(&mut item.documentation.doc_comment),
                ItemContainer::Static(item) => edit(&mut item.documentation.doc_comment),
            }
        }
    }

    /// Every documented exported C name, mapped to itself: the names a code
    /// span links to. Doxygen cannot resolve a reference to an undocumented
    /// one (an enumerator without a doc), which stays a code span.
    fn links(bindings: &Bindings) -> BTreeMap<String, String> {
        let mut names: Vec<(&str, &Documentation)> = bindings
            .functions
            .iter()
            .map(|function| (function.path.name(), &function.documentation))
            .collect();
        for item in &bindings.items {
            match item {
                ItemContainer::Struct(item) => names.push((&item.export_name, &item.documentation)),
                ItemContainer::Union(item) => names.push((&item.export_name, &item.documentation)),
                ItemContainer::Enum(item) => {
                    names.push((&item.export_name, &item.documentation));
                    names.extend(
                        item.variants
                            .iter()
                            .map(|variant| (variant.export_name.as_str(), &variant.documentation)),
                    );
                },
                ItemContainer::Typedef(item) => names.push((&item.export_name, &item.documentation)),
                ItemContainer::OpaqueItem(item) => names.push((&item.export_name, &item.documentation)),
                ItemContainer::Constant(item) => names.push((&item.export_name, &item.documentation)),
                ItemContainer::Static(item) => names.push((&item.export_name, &item.documentation)),
            }
        }
        names
            .into_iter()
            .filter(|(_, documentation)| !documentation.doc_comment.is_empty())
            .map(|(name, _)| (name.to_owned(), name.to_owned()))
            .collect()
    }

    /// The `@param` entries of `self_`, a handle to an exported `*_t`, and of
    /// `out_err`, when the doc leaves them out.
    fn add_fixed_params(function: &mut Function, links: &BTreeMap<String, String>) {
        let doc = &mut function.documentation.doc_comment;
        for arg in &function.args {
            match arg.name.as_deref() {
                Some("self_") => {
                    if let Some(handle) = handle_type(&arg.ty).filter(|handle| links.contains_key(*handle)) {
                        c_doc::add_param(doc, "self_", &format!("The @ref {handle} handle."), true);
                    } else if is_void_ptr(&arg.ty) {
                        c_doc::add_param(doc, "self_", INTERFACE_SELF_DOC, true);
                    }
                },
                Some("out_err") => c_doc::add_param(doc, "out_err", OUT_ERR_DOC, false),
                // cbindgen appends `_` to a parameter named after a C or C++
                // keyword (`template`), which the Rust doc names as written.
                Some(name) if name.strip_suffix('_').is_some_and(|rust| is_renamed(rust, &function.args)) => {
                    let (from, to) = (format!(" @param {} ", &name[..name.len() - 1]), format!(" @param {name} "));
                    doc.iter_mut()
                        .filter(|line| line.starts_with(&from))
                        .for_each(|line| *line = line.replacen(&from, &to, 1));
                },
                _ => {},
            }
        }
    }

    /// Whether `ty` is `void *`: an interface constructor's `self_`.
    fn is_void_ptr(ty: &Type) -> bool {
        matches!(ty, Type::Ptr { ty, .. } if matches!(ty.as_ref(), Type::Primitive(cbindgen::ir::PrimitiveType::Void)))
    }

    /// Whether `rust`, a parameter name with the `_` cbindgen appends removed,
    /// names no other parameter of the function.
    fn is_renamed(rust: &str, args: &[cbindgen::ir::FunctionArgument]) -> bool {
        !rust.is_empty() && !rust.ends_with('_') && args.iter().all(|arg| arg.name.as_deref() != Some(rust))
    }

    /// `X_t` when `ty` is `X_t *` or `const X_t *`.
    fn handle_type(ty: &Type) -> Option<&str> {
        match ty {
            Type::Ptr { ty, .. } => match ty.as_ref() {
                Type::Path(path) if path.export_name().ends_with("_t") => Some(path.export_name()),
                _ => None,
            },
            _ => None,
        }
    }
}

/// `confluent_kafka_bindings.h`: `confluent_kafka.h` with every function `f`
/// that has no error channel replaced by its `_err` twin.
#[cfg(feature = "ffi")]
mod bindings_header {
    use std::collections::BTreeMap;

    use cbindgen::Bindings;
    use cbindgen::ir::{Function, FunctionArgument, Path, Type};

    use crate::c_doc;
    use crate::doxygen;

    /// Printed above the include guard, in place of `cbindgen.toml`'s `header`.
    const PREAMBLE: &str = r#"/**
 * @file confluent_kafka_bindings.h
 *
 * The C API for language bindings.
 *
 * This header declares the types of confluent_kafka.h and a form of each of
 * its functions that reports every failure, a caught Rust panic included,
 * through a trailing kafka_common_Error_t **out_err:
 *   - a fallible function f, whose last parameter is already out_err, is
 *     declared as f;
 *   - a `_cb` function is declared as itself: its completion reports every
 *     outcome exactly once, a caught panic included, whether the panic happens
 *     on the calling thread or later on the task running the operation. A
 *     completion with no error parameter (kafka_admin_Admin_close_cb,
 *     kafka_admin_Admin_close_with_timeout_cb,
 *     kafka_producer_Callback_on_completion_cb) fires with opaque alone, the
 *     panic showing only in the log;
 *   - any other function T f(args) is declared only as its twin
 *     T f_err(args, kafka_common_Error_t **out_err), with the documentation and
 *     the preconditions of f. Where f aborts the process on a caught panic, a
 *     NULL mandatory argument included, the twin stores the error in *out_err
 *     and returns the failure value of its return type, as a fallible function
 *     does; otherwise it returns what f returns and leaves *out_err untouched.
 *
 * out_err must not be NULL and *out_err must be NULL on entry; a NULL out_err
 * leaves nothing to carry an error, so the process aborts when there is one.
 * The caller owns an error stored there and frees it with
 * kafka_common_Error_destroy_err. A NULL mandatory argument is reported with
 * the error Java throws there (kafka_common_Error_LOCAL_NULL_POINTER, Java's
 * NullPointerException, with the message `"<parameter> must not be null"`,
 * unless Java checks the argument with an error of its own). Any other caught
 * panic is a bug: it has the code kafka_common_Error_LOCAL_ILLEGAL_STATE and a
 * message beginning
 * `"Rust panic caught at the FFI boundary in <function>"`,
 * naming the twin for a twin.
 *
 * A panic that is a bug may leave the handle it happened on in an
 * inconsistent state: destroy that handle and create a new one. Later calls
 * on it can keep failing, because a poisoned lock is never cleared; its
 * `_destroy_err` still frees it and runs its pending callbacks, each exactly
 * once.
 *
 * Include either this header or confluent_kafka.h, never both: they declare
 * the same types. C programs use confluent_kafka.h, whose infallible functions
 * return their values directly and abort the process on a caught panic.
 */"#;

    /// Replaces every function of `bindings` that has no error channel by its
    /// twin and gives the header its own include guard and preamble.
    pub(super) fn to_err_twins(bindings: &mut Bindings) {
        let out_err = bindings
            .functions
            .iter()
            .find_map(out_err_of)
            .cloned()
            .expect("the C API has a fallible function taking kafka_common_Error_t **out_err");
        let mut renames = BTreeMap::new();
        for function in &mut bindings.functions {
            if out_err_of(function).is_none() && !function.path.name().ends_with("_cb") {
                let name = function.path.name().to_owned();
                renames.insert(name.clone(), format!("{name}_err"));
            }
        }
        // A reference to `f` would link to a function this header does not
        // declare: it links to `f_err` instead.
        doxygen::for_each_doc(bindings, |doc| c_doc::rename_refs(doc, &renames));
        for function in &mut bindings.functions {
            if renames.contains_key(function.path.name()) {
                to_err_twin(function, &out_err);
            }
        }
        bindings.config.include_guard = Some("CONFLUENT_KAFKA_BINDINGS_H".to_owned());
        bindings.config.header = Some(PREAMBLE.to_owned());
    }

    /// `function` -> `<name>_err`, by the rule of `ffi-macros`' twin: the same
    /// return and parameters, then `out_err`. A `_cb` function keeps its name:
    /// exactly the exports whose `#[ffi_guard]` takes `on_panic`
    /// (`test_on_panic_exports_are_the_cb_exports` in `src/ffi/mod.rs`).
    fn to_err_twin(function: &mut Function, out_err: &FunctionArgument) {
        let name = function.path.name().to_owned();
        function.args.push(out_err.clone());
        function.path = Path::new(format!("{name}_err"));
        let doc = &mut function.documentation.doc_comment;
        c_doc::add_param(doc, "out_err", doxygen::OUT_ERR_DOC, false);
        if !doc.is_empty() {
            doc.push(String::new());
        }
        doc.push(c_doc::twin_note(&name));
    }

    /// The trailing `out_err` of a fallible function: a last parameter of that
    /// name typed `kafka_common_Error_t **`, the shape `ffi-macros` classifies
    /// as fallible.
    fn out_err_of(function: &Function) -> Option<&FunctionArgument> {
        function
            .args
            .last()
            .filter(|arg| arg.name.as_deref() == Some("out_err") && is_error_slot(&arg.ty))
    }

    /// Whether `ty` is `kafka_common_Error_t **`.
    fn is_error_slot(ty: &Type) -> bool {
        matches!(ty, Type::Ptr { ty, is_const: false, .. }
            if matches!(ty.as_ref(), Type::Ptr { ty, is_const: false, .. }
                if matches!(ty.as_ref(), Type::Path(path) if path.export_name() == "kafka_common_Error_t")))
    }
}
