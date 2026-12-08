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

//! Which C exports `confluent_kafka.h`, the header for C programs, leaves to
//! `confluent_kafka_bindings.h`, the header for language bindings.
//!
//! A C program calls the blocking functions and passes synchronous callbacks,
//! so nothing of it is ever queued on a client's callback queue. The queue's
//! own functions and everything that puts a job on it are therefore declared
//! for bindings only:
//!
//! - `<Client>__execute_callbacks`, `<Client>__pending_callbacks` and
//!   `<Client>__set_callbacks_notify`;
//! - every `_cb` function, whose completion is queued;
//! - every `_new_async` constructor of an interface, whose methods are queued
//!   with a `callback_id`, and every `__set_callback_result` such a method
//!   reports through,
//!
//! except the ones of [`C_PROGRAM_ASYNC`], which a blocking call needs.
//!
//! `build.rs` applies [`is_bindings_only`] and [`bindings_only_typedefs`] to
//! what cbindgen parsed, and `cargo xtask lint-custom`
//! (`check-c-header-callback-queue`) applies them to the Rust source, so the
//! header and the lint cannot disagree. Everything here is a pure function of
//! names. The file is compiled into the build script and into `xtask`, where
//! its tests run.

use std::collections::BTreeSet;

/// The suffixes of a client's callback queue functions.
const QUEUE_SUFFIXES: [&str; 3] = ["__execute_callbacks", "__pending_callbacks", "__set_callbacks_notify"];

/// The suffix of a function whose completion is queued.
const CB_SUFFIX: &str = "_cb";

/// The suffixes of an asynchronous interface's constructor and of the
/// function its methods report through.
const ASYNC_SUFFIXES: [&str; 2] = ["_new_async", "__set_callback_result"];

/// The asynchronous constructors and reporters `confluent_kafka.h` keeps,
/// because a blocking call of a C program runs their methods on the calling
/// thread and waits for the report: a consumer's rebalance listener and
/// commit callback methods, which have no synchronous form, and the C
/// serializers and deserializers, which are asynchronous only (CLAUDE.md §4,
/// "Serde interfaces").
pub const C_PROGRAM_ASYNC: [&str; 5] = [
    "kafka_common_serialization_Deserializer__set_callback_result",
    "kafka_common_serialization_Deserializer_new_async",
    "kafka_common_serialization_Serializer__set_callback_result",
    "kafka_common_serialization_Serializer_new_async",
    "kafka_consumer_Consumer__set_callback_result",
];

/// Whether `name` is a C export that only `confluent_kafka_bindings.h`
/// declares.
///
/// It also answers for a name as a doc writes it: `__execute_callbacks`
/// alone, or `_cb`, is bindings-only too. A bare `__set_callback_result` or
/// `_new_async` is not, since the C header keeps some of those.
pub fn is_bindings_only(name: &str) -> bool {
    QUEUE_SUFFIXES.iter().any(|suffix| name.ends_with(suffix))
        || name.ends_with(CB_SUFFIX)
        || (name.starts_with("kafka_")
            && ASYNC_SUFFIXES.iter().any(|suffix| name.ends_with(suffix))
            && !C_PROGRAM_ASYNC.contains(&name))
}

/// A declaration of the C API: its name and the names of the types its
/// signature, alias or fields use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decl {
    /// The exported name.
    pub name: String,
    /// The type names the declaration uses.
    pub uses: Vec<String>,
}

/// The typedefs `confluent_kafka.h` leaves out with the bindings-only
/// functions: the ones a bindings-only function uses and nothing the header
/// keeps does (a `_cb` function's completion type, a notify hook's type, an
/// asynchronous method's type).
///
/// `functions` are the exported functions, `typedefs` the typedefs, and
/// `other_uses` the type names every other item (a struct's fields) uses. A
/// typedef that nothing uses stays.
pub fn bindings_only_typedefs(functions: &[Decl], typedefs: &[Decl], other_uses: &[String]) -> BTreeSet<String> {
    let names: BTreeSet<&str> = typedefs.iter().map(|typedef| typedef.name.as_str()).collect();
    let mut candidates: BTreeSet<&str> = BTreeSet::new();
    let mut kept: BTreeSet<&str> = other_uses.iter().map(String::as_str).collect();
    for function in functions {
        let uses = function.uses.iter().map(String::as_str).filter(|name| names.contains(name));
        if is_bindings_only(&function.name) {
            candidates.extend(uses);
        } else {
            kept.extend(uses);
        }
    }
    // A typedef the header keeps keeps the typedefs it is made of, and a
    // typedef it leaves out takes along the ones only it uses.
    loop {
        let mut changed = false;
        for typedef in typedefs {
            let uses = typedef.uses.iter().map(String::as_str).filter(|name| names.contains(name));
            if candidates.contains(typedef.name.as_str()) && !kept.contains(typedef.name.as_str()) {
                for name in uses {
                    changed |= candidates.insert(name);
                }
            } else {
                for name in uses {
                    changed |= kept.insert(name);
                }
            }
        }
        if !changed {
            break;
        }
    }
    candidates
        .into_iter()
        .filter(|name| !kept.contains(name))
        .map(str::to_owned)
        .collect()
}

/// The names in the doc lines `doc` that only `confluent_kafka_bindings.h`
/// declares: every identifier [`is_bindings_only`] accepts or that is one of
/// `typedefs`, in order of appearance, once each.
pub fn bindings_only_mentions(doc: &[String], typedefs: &BTreeSet<String>) -> Vec<String> {
    let mut mentions = Vec::new();
    for line in doc {
        for word in line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
            if (is_bindings_only(word) || typedefs.contains(word)) && !mentions.iter().any(|seen| seen == word) {
                mentions.push(word.to_owned());
            }
        }
    }
    mentions
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decl(name: &str, uses: &[&str]) -> Decl {
        Decl { name: name.to_owned(), uses: uses.iter().map(|&name| name.to_owned()).collect() }
    }

    #[test]
    fn test_the_queue_functions_and_what_feeds_the_queue_are_bindings_only() {
        for name in [
            "kafka_producer_Producer__execute_callbacks",
            "kafka_consumer_Consumer__pending_callbacks",
            "kafka_admin_Admin__set_callbacks_notify",
            "kafka_producer_Producer_flush_cb",
            "kafka_common_KafkaFuture_get_cb",
            "kafka_producer_Callback_new_async",
            "kafka_producer_Producer__set_callback_result",
            "kafka_common_KafkaFuture_BaseFunction_new_async",
            "kafka_common_KafkaFuture_BaseFunction__set_callback_result",
            // A reporter or an asynchronous constructor added later.
            "kafka_admin_Admin__set_callback_result",
            "kafka_consumer_OffsetCommitCallback_new_async",
            // As a doc names them.
            "__execute_callbacks",
            "_cb",
        ] {
            assert!(is_bindings_only(name), "{name}");
        }
    }

    #[test]
    fn test_the_blocking_api_and_its_asynchronous_interfaces_stay() {
        for name in [
            "kafka_producer_Producer_flush",
            "kafka_producer_Callback_new",
            "kafka_common_KafkaFuture_BaseFunction_new",
            "kafka_common_KafkaFuture_then_apply",
            "kafka_common_serialization_Serializer__is_async",
            "kafka_consumer_Consumer_commit_async",
            "cb",
            "callback_id",
            // As a doc names the ones the C header keeps.
            "__set_callback_result",
            "_new_async",
        ] {
            assert!(!is_bindings_only(name), "{name}");
        }
        for name in C_PROGRAM_ASYNC {
            assert!(!is_bindings_only(name), "{name}");
        }
    }

    #[test]
    fn test_a_typedef_only_bindings_only_functions_use_leaves_with_them() {
        let functions = [
            decl("kafka_x_Foo_bar_cb", &["kafka_x_Foo_t", "kafka_x_Foo_bar_cb_t"]),
            decl("kafka_x_Foo__set_callbacks_notify", &["kafka_x_Foo_notify_fn_t"]),
            decl(
                "kafka_x_Foo_new_async",
                &["kafka_x_Foo_apply_async_fn_t", "kafka_x_Foo_shared_fn_t"],
            ),
            decl("kafka_x_Foo_new", &["kafka_x_Foo_apply_fn_t", "kafka_x_Foo_shared_fn_t"]),
        ];
        let typedefs = [
            decl("kafka_x_Foo_bar_cb_t", &[]),
            decl("kafka_x_Foo_notify_fn_t", &[]),
            decl("kafka_x_Foo_apply_async_fn_t", &["kafka_x_Foo_inner_fn_t"]),
            decl("kafka_x_Foo_inner_fn_t", &[]),
            decl("kafka_x_Foo_apply_fn_t", &[]),
            decl("kafka_x_Foo_shared_fn_t", &[]),
            decl("kafka_x_Foo_unused_fn_t", &[]),
        ];
        let left_out = bindings_only_typedefs(&functions, &typedefs, &[]);
        assert_eq!(
            left_out.into_iter().collect::<Vec<_>>(),
            [
                "kafka_x_Foo_apply_async_fn_t",
                "kafka_x_Foo_bar_cb_t",
                "kafka_x_Foo_inner_fn_t",
                "kafka_x_Foo_notify_fn_t",
            ]
        );
    }

    #[test]
    fn test_a_typedef_a_kept_item_uses_stays() {
        let functions = [decl(
            "kafka_x_Foo_bar_cb",
            &["kafka_x_Foo_bar_cb_t", "kafka_x_Foo_field_fn_t"],
        )];
        let typedefs = [
            decl("kafka_x_Foo_bar_cb_t", &["kafka_x_Foo_nested_fn_t"]),
            decl("kafka_x_Foo_nested_fn_t", &[]),
            decl("kafka_x_Foo_field_fn_t", &[]),
            decl("kafka_x_Foo_alias_t", &["kafka_x_Foo_nested_fn_t"]),
        ];
        // A struct field uses one, a kept typedef another.
        let left_out = bindings_only_typedefs(&functions, &typedefs, &["kafka_x_Foo_field_fn_t".to_owned()]);
        assert_eq!(left_out.into_iter().collect::<Vec<_>>(), ["kafka_x_Foo_bar_cb_t"]);
    }

    #[test]
    fn test_mentions_are_the_bindings_only_names_of_a_doc() {
        let doc: Vec<String> = [
            " Runs the queued callbacks, as [`kafka_x_Foo__execute_callbacks`] does;",
            " a `_cb` one queues `cb(opaque)`, a `kafka_x_Foo_bar_cb_t`, and",
            " `kafka_consumer_Consumer__set_callback_result` reports. `__execute_callbacks` again.",
        ]
        .iter()
        .map(|&line| line.to_owned())
        .collect();
        let typedefs = BTreeSet::from(["kafka_x_Foo_bar_cb_t".to_owned()]);
        assert_eq!(
            bindings_only_mentions(&doc, &typedefs),
            [
                "kafka_x_Foo__execute_callbacks",
                "_cb",
                "kafka_x_Foo_bar_cb_t",
                "__execute_callbacks"
            ]
        );
    }
}
