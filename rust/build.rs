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

// Which C exports `confluent_kafka.h` leaves to `confluent_kafka_bindings.h`:
// the callback queue and what feeds it. `cargo xtask lint-custom`
// (`check-c-header-callback-queue`) applies the same rule to the source and
// uses what the build script does not; its tests run in `xtask`.
#[cfg(feature = "ffi")]
#[expect(dead_code)]
#[path = "build_support/c_header.rs"]
mod c_header;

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
        // The docs as the Rust source writes them: each header is translated
        // by itself, so that a code span links only to what that header
        // declares.
        let (functions, items) = (bindings.functions.clone(), bindings.items.clone());

        // `confluent_kafka.h`, for C programs: the blocking functions and the
        // synchronous callbacks, without the callback queue and what feeds it
        // (`build_support/c_header.rs`).
        c_program_header::take_bindings_only(&mut bindings);
        doxygen::translate(&mut bindings);
        bindings.write_to_file(&header_path);
        eprintln!("C header generated: {}", header_path.display());

        // `confluent_kafka_bindings.h`: every function, each one that has no
        // error channel replaced by the `_err` twin `#[ffi_guard]` (crate
        // `ffi-macros`) emits beside it. cbindgen reads the unexpanded source
        // and never sees the twins, so they are derived here from the
        // functions it parsed, by the rule the macro follows.
        bindings.functions = functions;
        bindings.items = items;
        doxygen::translate(&mut bindings);
        let (functions, items) = (bindings.functions.clone(), bindings.items.clone());
        let bindings_path = Path::new(&crate_dir).join("target/include/confluent_kafka_bindings.h");
        bindings_header::to_err_twins(&mut bindings);
        bindings.write_to_file(&bindings_path);
        eprintln!("C header generated: {}", bindings_path.display());

        // `confluent_kafka_bindings_only.h`: what `confluent_kafka.h` leaves
        // out, under the names the library exports, for this repository's C
        // tests of those functions.
        bindings.functions = functions;
        bindings.items = items;
        let bindings_only_path = Path::new(&crate_dir).join("target/include/confluent_kafka_bindings_only.h");
        c_program_header::to_bindings_only(&mut bindings);
        bindings.write_to_file(&bindings_only_path);
        eprintln!("C header generated: {}", bindings_only_path.display());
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

    /// The fixed `@param` of a blocking function's or `_cb` twin's
    /// `cancellation_token`.
    const CANCELLATION_TOKEN_DOC: &str =
        "NULL, or a token whose cancellation interrupts the call as the header preamble describes.";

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

    /// The `@param` entries of `self_`, a handle to an exported `*_t`, of
    /// `cancellation_token` and of `out_err`, when the doc leaves them out.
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
                Some("cancellation_token") => {
                    c_doc::add_param(doc, "cancellation_token", CANCELLATION_TOKEN_DOC, false)
                },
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

/// `confluent_kafka.h` without what only language bindings use: the callback
/// queue and what feeds it (`build_support/c_header.rs`).
#[cfg(feature = "ffi")]
mod c_program_header {
    use cbindgen::Bindings;
    use cbindgen::ir::{Function, ItemContainer, Type};

    use crate::c_header::{self, Decl};

    /// Printed above the include guard of `confluent_kafka_bindings_only.h`.
    const BINDINGS_ONLY_PREAMBLE: &str = r#"/**
 * @file confluent_kafka_bindings_only.h
 *
 * The functions and types that confluent_kafka_bindings.h declares and
 * confluent_kafka.h leaves out: each client's callback queue
 * (__execute_callbacks, __set_callbacks_notify) and what
 * puts a job on it (the `_cb` functions, the asynchronous callback
 * constructors and the functions their methods report through).
 *
 * It is not part of the C API and is not installed. It exists for the C tests
 * of this repository, which test those functions next to the C API: it
 * declares them under the names the library exports, to be included after
 * confluent_kafka.h. A C program includes confluent_kafka.h alone and a
 * language binding confluent_kafka_bindings.h alone, which documents them.
 */"#;

    /// Removes from `bindings` the functions and typedefs that only
    /// `confluent_kafka_bindings.h` declares, and returns them.
    pub(super) fn take_bindings_only(bindings: &mut Bindings) -> (Vec<Function>, Vec<ItemContainer>) {
        let functions: Vec<Decl> = bindings.functions.iter().map(function_decl).collect();
        let mut typedefs = Vec::new();
        let mut other_uses = Vec::new();
        for item in &bindings.items {
            match item {
                ItemContainer::Typedef(item) => {
                    let mut uses = Vec::new();
                    add_uses(&item.aliased, &mut uses);
                    typedefs.push(Decl { name: item.export_name.clone(), uses });
                },
                ItemContainer::Struct(item) => {
                    item.fields.iter().for_each(|field| add_uses(&field.ty, &mut other_uses))
                },
                ItemContainer::Union(item) => item.fields.iter().for_each(|field| add_uses(&field.ty, &mut other_uses)),
                ItemContainer::Static(item) => add_uses(&item.ty, &mut other_uses),
                ItemContainer::Enum(_) | ItemContainer::OpaqueItem(_) | ItemContainer::Constant(_) => {},
            }
        }
        let left_out = c_header::bindings_only_typedefs(&functions, &typedefs, &other_uses);
        let (taken_functions, kept_functions) = std::mem::take(&mut bindings.functions)
            .into_iter()
            .partition(|function| c_header::is_bindings_only(function.path.name()));
        let (taken_items, kept_items) = std::mem::take(&mut bindings.items)
            .into_iter()
            .partition(|item| matches!(item, ItemContainer::Typedef(item) if left_out.contains(&item.export_name)));
        bindings.functions = kept_functions;
        bindings.items = kept_items;
        (taken_functions, taken_items)
    }

    /// Leaves in `bindings` only what [`take_bindings_only`] takes, with the
    /// include guard and the preamble of `confluent_kafka_bindings_only.h`.
    pub(super) fn to_bindings_only(bindings: &mut Bindings) {
        let (functions, items) = take_bindings_only(bindings);
        bindings.functions = functions;
        bindings.items = items;
        bindings.globals.clear();
        bindings.constants.clear();
        bindings.config.include_guard = Some("CONFLUENT_KAFKA_BINDINGS_ONLY_H".to_owned());
        bindings.config.header = Some(BINDINGS_ONLY_PREAMBLE.to_owned());
        bindings.config.sys_includes.clear();
        bindings.config.includes = vec!["confluent_kafka.h".to_owned()];
    }

    /// `function` with the type names of its return value and parameters.
    fn function_decl(function: &Function) -> Decl {
        let mut uses = Vec::new();
        add_uses(&function.ret, &mut uses);
        function.args.iter().for_each(|arg| add_uses(&arg.ty, &mut uses));
        Decl { name: function.path.name().to_owned(), uses }
    }

    /// Adds the names of the types `ty` is made of.
    fn add_uses(ty: &Type, uses: &mut Vec<String>) {
        match ty {
            Type::Ptr { ty, .. } | Type::Array(ty, _) => add_uses(ty, uses),
            Type::Path(path) => uses.push(path.export_name().to_owned()),
            Type::Primitive(_) => {},
            Type::FuncPtr { ret, args, .. } => {
                add_uses(ret, uses);
                args.iter().for_each(|(_, ty)| add_uses(ty, uses));
            },
        }
    }
}

/// `confluent_kafka_bindings.h`: every function of the C API, each `f` that
/// has no error channel replaced by its `_err` twin.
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
 *     outcome once, a caught panic included, whether the panic happens on the
 *     calling thread or later on the task running the operation, unless the
 *     client is destroyed first. The completion carries the error (and a NULL
 *     pointer, or -1 for an int64_t, as its value) and the caller's opaque,
 *     queued on the client's callback queue for the client's
 *     __execute_callbacks to run like any other completion. A handle with no
 *     callback queue (a standalone listener or OffsetCommitCallback, a future
 *     of no client, a ConsumerHandle whose consumer is destroyed) runs it on
 *     the calling thread before returning, as it runs every completion; so
 *     does a NULL `self_`, which has no queue to reach. A
 *     completion with no error parameter (kafka_admin_Admin_close_cb,
 *     kafka_admin_Admin_close_with_timeout_cb,
 *     kafka_producer_Callback_on_completion_cb) fires with opaque alone, the
 *     panic showing only in the log. That completion is where opaque comes
 *     back to be released; there is no other release hook. A NULL completion
 *     leaves nothing to carry an error, so the process aborts when there is
 *     one;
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
 * A client's _destroy_err (a KafkaProducer's, a KafkaConsumer's, an admin
 * client's, a mock's) never blocks and never runs a callback. It never
 * waits, and it is a violated precondition, reported as a
 * kafka_common_Error_LOCAL_ILLEGAL_STATE with the handle staying valid, in
 * three cases. One is destroying a client that still owes callbacks: queued
 * and not yet run by __execute_callbacks, running in one, still to be queued
 * by an operation in progress (a `_cb` call, a
 * kafka_common_KafkaFuture_get_cb on one of its futures, owed until that
 * future completes, a send_cb still queued), or announced by a call of the
 * notify hook that has not returned yet: run them with __execute_callbacks
 * and destroy it once it owes none. Another is destroying a client while one
 * of the caller's functions runs on one of the client's threads (its notify
 * hook, a C partitioner, serializer or deserializer): destroy it once that
 * function returned. The last is destroying it on a thread that is inside the
 * client: from inside a callback the client runs (one that a blocking call
 * such as flush, close, a transaction call, poll, a commit or unsubscribe
 * runs on the calling thread, one run by __execute_callbacks, one run by a
 * blocking kafka_common_KafkaFuture_get of one of its futures, a listener
 * run by a MockConsumer's rebalance or lose_partitions), from inside its
 * notify hook or one of its C serializers, deserializers or partitioners, or
 * from inside any other call on its handle. Java never collects a client
 * while one of its calls or callbacks runs, and the call around the destroy
 * would go on with the freed handle. Destroying another client from there is
 * allowed, and so is destroying this one once the call or the drain
 * returned. Once _destroy_err returned without an error, none of the
 * caller's functions runs on a client thread and none starts, and a callback
 * the client queues by itself from then on (a delivery callback) never
 * fires. Any
 * use of the handle afterwards, a late __set_callback_result included, is the
 * caller's error and cannot be detected. The client's event loop then finishes by
 * itself, as Java's I/O thread outlives a collected client: a producer sends
 * the records it holds and aborts an open transaction, a consumer leaves its
 * group, an admin client's pending calls complete or time out; a serializer,
 * deserializer or partitioner is not called after the destroy. A
 * kafka_common_KafkaFuture_t of the client stays valid and keeps that work
 * running, so its blocking get still answers. A binding keeps the client
 * reachable while a future is outstanding or a callback delivered by its pump
 * has not fired, so its garbage collector destroys the client only when
 * nobody is listening; it keeps pumping __execute_callbacks until the client
 * is destroyed, also once its close() has closed the client, and tries a
 * destroy refused for callbacks still owed again after the next pump: each
 * callback fires at most once, and exactly once that way.
 *
 * A panic that is a bug may leave the handle it happened on in an
 * inconsistent state: destroy that handle and create a new one. Later calls
 * on it can keep failing, because a poisoned lock is never cleared; its
 * `_destroy_err` still frees it.
 *
 * A blocking function f that has a `_cb` twin, and the twin, take a
 * const kafka_CancellationToken_t *cancellation_token: f before out_err (last
 * when it has none), f_cb before cb. NULL means no cancellation. The token,
 * made with kafka_CancellationToken_new and freed with
 * kafka_CancellationToken_destroy, is thread-safe:
 * kafka_CancellationToken_cancel may run on any thread while a call waits on
 * it. Cancelling it acts as Java's Thread.interrupt(): a call stops at the
 * first point where the Java client throws InterruptException (a wait on the
 * consumer's background thread or on fetched data, on metadata, on buffer
 * memory, on a transactional result, flush, KafkaFuture get): f returns a
 * kafka_common_Error_is_interrupt_error error, and f_cb queues its
 * completion, exactly once, with it. What Java does before that point still
 * happens, what it does after it does not, and the request goes on in the
 * background as in Java. A result that is ready wins where Java's wait
 * returns it first (an admin KafkaFuture get, a consumer call's result,
 * metadata, a join); where Java checks the interrupt first (a consumer call
 * submitting its request, a transactional result, flush, buffer memory, a
 * send's KafkaFuture get) the interrupt wins. Nothing else is interrupted: a serializer, deserializer, listener
 * or callback that is running finishes and reports, its arguments valid
 * until then, so a send goes on through its serializers and a poll that is
 * deserializing returns its records. As Java's interrupt status stays set, a consumer's or
 * producer's close goes on after the interrupt, its later points stopping at
 * once, and reports it unless an earlier error of the close came first; a
 * cancel after its last point leaves its outcome. As Java's, an interrupted
 * KafkaProducer flush, close, commit or abort, or a get of a send's future,
 * returns at once: it waits neither for the I/O task nor for the delivery
 * callbacks that have not reported yet (an interrupted commit or abort
 * leaves its result for a retry of the same call). A blocking call running
 * the queued callbacks on its thread starts none after the cancel and
 * returns once the running one returned. Those
 * callbacks still fire once, later, unless the client is destroyed
 * first: keep calling
 * kafka_producer_Producer__execute_callbacks to receive them, keep each
 * callback's self_ alive until it fired, and report each through
 * kafka_producer_Producer__set_callback_result as usual. A second, ordinary
 * close joins the I/O task. A MockProducer has no interrupt point there.
 * kafka_admin_Admin_close and kafka_admin_Admin_close_with_timeout, and
 * their _err twins, stop waiting and return without an error, as Java's
 * admin close does, while the close finishes in the background; their _cb
 * twins queue cb(opaque), which carries no error, at once.
 * Passing a token that is already cancelled is a mistake, reported as a
 * kafka_common_Error_LOCAL_ILLEGAL_STATE error like a caught panic, by the two
 * admin closes' _err twins too; their _cb twins log it and still queue
 * cb(opaque).
 * f borrows the token for the call, f_cb until its completion is queued.
 * The invokers of an interface a caller implements take no token: the
 * caller's own method decides how long they wait. The methods a caller
 * implements (a rebalance listener's, an OffsetCommitCallback's, a
 * serializer's, a deserializer's) receive, before callback_id, the token of
 * the client call that runs them, NULL when it has none, valid until they
 * report; configure and a method run through its invoker receive NULL. A
 * delivery callback (a Callback) and the function of a future take no token:
 * no call runs them, they fire when the record or the future completes.
 * Such a method that sees the cancel stops itself by reporting
 * kafka_common_Error_interrupt(message), as a Java listener throws
 * InterruptException: the call then fails with its first error.
 * kafka_CancellationToken_on_cancel registers a hook, fn(opaque), that
 * kafka_CancellationToken_cancel runs once, on its own thread, in
 * registration order, after marking the token cancelled (at once, on the
 * registering thread, on a token already cancelled); it returns an id for
 * kafka_CancellationToken_remove_on_cancel, which waits for the hook when
 * cancel is running it on another thread. A hook may only signal: it must
 * not block nor call into a client. A method that received the token learns
 * of the cancel through one, and reports from where it runs.
 *
 * Include either this header or confluent_kafka.h, never both: they declare
 * the same types. C programs use confluent_kafka.h, whose infallible functions
 * return their values directly and abort the process on a caught panic. It
 * declares the blocking functions and the synchronous callbacks only: each
 * client's callback queue (__execute_callbacks, __set_callbacks_notify) and
 * what puts a job on it (the `_cb` functions,
 * kafka_producer_Callback_new_async and
 * kafka_common_KafkaFuture_BaseFunction_new_async, and the
 * __set_callback_result their methods report through) are declared here
 * alone.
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
