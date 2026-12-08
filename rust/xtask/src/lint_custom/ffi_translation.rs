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

//! `check-ffi-translation`: every public Rust struct, enum, trait and method
//! has a correctly named and shaped C counterpart, and every C export maps
//! back to a Rust item (CLAUDE.md §4).
//!
//! The rule derives, from the crate's public surface alone, the complete set
//! of C symbols CLAUDE.md §4 asks for — names and signatures — and compares it
//! with the `#[no_mangle] extern "C"` functions and the `kafka_*` types the
//! `ffi` module declares. Both sides are `syn` items: the FFI spells its C
//! types as Rust items carrying their C names (`kafka_common_Error_t`,
//! `*const c_char`, `i32`), so a signature derived from a Rust method can be
//! compared token for token with the one the FFI declares.
//!
//! One finding kind per defect, each keyed `<kind> <symbol>`:
//!
//!   - `missing`: an expected C symbol the FFI does not export;
//!   - `unexpected`: an export no public Rust item translates to;
//!   - `shape`: a symbol whose signature differs from the derived one;
//!   - `scalar`: a signature using `bool`, `usize`, `isize`, an unsigned
//!     integer or `f32` (§4: signed fixed-width integers, `int8_t` for
//!     booleans, `uint8_t` only inside `kafka_Bytes_t`);
//!   - `unmapped`: a Rust type in a public signature the mapping table of
//!     [`Mapper::map_type`] does not cover, so the C shape cannot be derived
//!     (the symbol is still expected to exist);
//!   - `prefix`: two public Rust types deriving the same C prefix;
//!   - `baseline`: a stale or duplicated line of the burn-down baseline.
//!
//! **Baseline.** The current FFI predates §4, so the first run reports most
//! of it. [`FFI_BASELINE`] lists the finding keys the refactor still has to
//! burn down, one per line, or `prefix:kafka_admin_` to waive every symbol
//! under a prefix. A line matching no finding is stale and is itself a
//! finding, so the baseline can only shrink. `cargo xtask ffi-baseline`
//! regenerates it; `cargo xtask lint-custom check-ffi-translation
//! --no-baseline` shows everything.
//!
//! **What is expected, per Rust item** (CLAUDE.md §4 and the decisions of
//! `.claude/plans`'s C FFI audit):
//!
//!   - a public struct, or an enum whose variants all carry data (`Error`,
//!     `TopicCollection`): the opaque handle `<prefix>_t` when some method
//!     takes `self` or some static returns the type, else no handle. A
//!     struct a public enum's data variant wraps
//!     (`TopicCollection::TopicIds(TopicIdCollection)`) gets the handle
//!     only when C can come to hold one — a static of its own builds it or
//!     a public signature anywhere names it, a type inside a parameter or
//!     return (`KafkaFuture<T>`) included; otherwise its constructor is
//!     private as Java's is and C cannot downcast the enum handle, so, as
//!     for an interface nothing hands out, neither its handle nor its
//!     getters are expected (`Error`'s payloads are not wrapped in this
//!     sense: the `kafka_common_Error_<class>` views reach them);
//!     `<prefix>_destroy` for every handle;
//!   - every `pub fn` of its inherent impls: `<prefix>_<name>`, `self` first
//!     as `*const <prefix>_t` for `&self` and `*mut` for `&mut self` or
//!     `self` (a unit enum is the exception: its instances are borrowed
//!     singletons, so `self` and `Self` are `*const` in every position and
//!     nothing it returns has a `_destroy`), the parameters mapped
//!     positionally (a struct by value as `*const`, copied out of the
//!     caller's handle; `Error` by value as `*mut`, consumed), a `Result<T, Error>`
//!     as `T` returned (nothing for `()`) and a trailing
//!     `out_err: *mut *mut kafka_common_Error_t`, a fluent `self -> Self`
//!     setter returning nothing;
//!   - `<prefix>_to_string(const <prefix>_t *)` returning an owned string
//!     when the type implements `Display` (Java's `toString()`);
//!   - an `async fn` (or one returning `impl Future`, `Pin<Box<dyn Future>>`,
//!     `BoxFuture`): the blocking form above plus `<fn>_cb(.., cb, opaque)`
//!     and the typedef `<fn>_cb_t = fn(value, error, opaque)`, value and
//!     error slots present only when the method yields them;
//!   - an enum with a handle: `<prefix>_e` (a `#[repr(C)]` enum listing
//!     one enumerator `<prefix>_<VARIANT>` per variant, the key in constant
//!     case and no `_e_` infix, spelled out in full in Rust because cbindgen's
//!     `[enum] prefix_with_name` is off), `<prefix>__enum(const <prefix>_t *)`, one
//!     `<prefix>_<variant>(void)` returning the borrowed singleton per unit
//!     variant and one `<prefix>_<variant>(<fields>..)` returning an owned
//!     handle per data variant (`MetricValue::Double(f64)`); the Java static
//!     factory, when there is one (`OffsetSpec::for_timestamp`), is an
//!     ordinary method beside it. A data variant whose field is a type C
//!     cannot hold (above: `OffsetSpec::Timestamp(TimestampSpec)`,
//!     `TopicCollection::TopicIds(TopicIdCollection)`) has no constructor,
//!     and the Java static factory is its only builder, as §4 says for a
//!     value carrying data. `Error` is the exception: its constructors
//!     are the `kafka_common_Error_<class>` factories and C classifies it
//!     with the predicates, never by variant;
//!   - a public trait some public method accepts or returns, or a public
//!     struct with a handle implements: the interface handle `<prefix>_t` and
//!     one invoker per method, the public supertraits' methods included
//!     (`MeasurableStat: Stat + Measurable` has `record` and `measure`, as
//!     Java inherits interface methods), each shaped like an inherent method
//!     (a trait nothing builds, such as `ClusterResourceListener`, expects
//!     nothing); a trait some public method accepts (`Box<dyn T>`,
//!     `Arc<dyn T>`, `&dyn T`, `impl T`, a bounded type parameter) or a
//!     public enum's variant carries (`MetricValueProvider::Gauge(Box<dyn
//!     Gauge>)`) also `<prefix>_new(void *self, <prefix>_<m>_fn_t ..)`
//!     with one `_fn_t` per method; the typedef is declared
//!     `Option<unsafe extern "C" fn(..)>` when the Rust method has a default
//!     body (a Java default method: a nullable pointer in C, `NULL` meaning
//!     the default), a bare `unsafe extern "C" fn(..)` otherwise, and the
//!     `_new` parameter is always the bare typedef name (cbindgen does not
//!     see through `Option<alias>` in a signature); an async method's
//!     `_fn_t` returns nothing and takes a trailing
//!     `const kafka_CancellationToken_t *cancellation_token, int64_t callback_id`,
//!     except on an async-only interface ([`ASYNC_ONLY_INTERFACES`]), which
//!     has no `_new` and no `_fn_t`s but `_new_async` with one reported-form
//!     `_async_fn_t` per method, `__is_async` and its own
//!     `__set_callback_result`, and on an interface with both forms
//!     ([`SYNC_AND_ASYNC_INTERFACES`]), which has `_new` with synchronous
//!     `_fn_t`s and `_new_async` with reported-form `_async_fn_t`s;
//!   - a client trait ([`CLIENT_TRAITS`]): `__execute_callbacks`,
//!     `__pending_callbacks`, `__set_callbacks_notify` with its
//!     `_callbacks_notify_fn_t`, and
//!     `__set_callback_result(self, callback_id, result, error)` when it
//!     accepts an interface with an async method or runs a reported
//!     interface ([`REPORTED_INTERFACES`]) (the double
//!     underscore on all four: derived by convention, no Java counterpart);
//!   - `impl Trait for Struct`, both with a handle:
//!     `<struct prefix>__as_<Trait>` returning the borrowed interface view,
//!     `*mut` on both sides when a trait method takes `&mut self` (a view
//!     listed in [`CONST_SELF_VIEWS`] takes the handle `const`); a blanket
//!     `impl<T: A + B> Trait for T` counts for every struct implementing `A`
//!     and `B`;
//!   - an `Error` variant's payload struct with a handle:
//!     `kafka_common_Error_<payload>(const kafka_common_Error_t *)` returning
//!     the payload view.
//!
//! Prefixes come from the Java marker: `kafka_<module>_<Class>` with nested
//! classes joined by `_` (§4 rule 7), `kafka_common_<RustName>` for an
//! exception payload whatever its package, and the package module of the
//! defining Rust module for a `rust-only` type.
//!
//! Deliberate exceptions, each from CLAUDE.md §4: `KafkaError` has no C type
//! and a method mentioning it no counterpart ("never crosses the boundary on
//! its own"); `Dyn<Trait>` maps onto `Trait`; the package-less `rust-only`
//! helpers (`kafka_List_t`, `kafka_Map_t`, `kafka_Bytes_t`,
//! [`C_ONLY_FREE_FUNCTIONS`]) stand for JDK types and are accepted with any
//! functions under their prefix; the numeric error code ([`C_ONLY_ERROR_CODE`])
//! is the C caller's discriminator and has no Rust item behind it; the
//! queued twins of sync methods whose C form drains the submission queue
//! ([`C_ONLY_DRAINING_CB_TWINS`]) have no async Rust method behind them; the
//! consumer state reads the C handle's single-owner guard can refuse
//! ([`C_GUARDED_READS`]) are fallible in C only, and so are the mock's
//! methods that complete a record, whose C form reports what the record's
//! synchronous callback stored ([`C_CALLBACK_RUNNERS`]); an `Option<i64>` whose
//! values include `-1` ([`C_PRESENCE_FLAG_OPTIONALS`]) crosses as a presence
//! flag and an out-parameter instead of a `-1` sentinel; a live map's
//! snapshot ([`C_SNAPSHOT_ITERATORS`]) crosses as an iterator over it; the factories of an error
//! carrying a binding's opaque pointer ([`C_RELEASE_HOOKS`]) take a trailing
//! nullable release hook in C only; a trait
//! method with `where Self: Sized`
//! cannot be called through the interface handle and expects nothing;
//! associated consts expect nothing (cbindgen exports no constants); a
//! struct generic over a closure (`ClosureMeasurable<F>`, a Java lambda's
//! stand-in) expects nothing, since C implements the trait's interface
//! instead; a reported interface ([`REPORTED_INTERFACES`], Java's
//! `Callback`) adds the client's `__set_callback_result` to the expected
//! surface and gives each invoker a `_cb` twin and `_cb_t`; an interface with
//! both forms ([`SYNC_AND_ASYNC_INTERFACES`]) has a synchronous `_new` beside
//! the queued `_new_async`, whose `_async_fn_t`s take a trailing `callback_id`
//! and no cancellation token; the per-record context of a synchronous delivery
//! callback ([`C_ONLY_RECORD_OPAQUE`]) has no Rust item behind it.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use quote::ToTokens;
use syn::ext::IdentExt;

use super::baseline::{Baseline, Waivable};
use super::{
    compact, ffi_class, has_tag, is_cfg_test, is_no_mangle, java_markers, type_ident, variant_payload, Context, Crate,
    ModPath, Rule, RUST_ONLY,
};
use crate::java::{self, JavaIndex};

/// The burn-down baseline, relative to `rust/`.
pub(super) const FFI_BASELINE: &str = "xtask/ffi-baseline.txt";

/// The traits whose implementations are clients, which pump the queued
/// callbacks (CLAUDE.md §4 rule 5).
pub(super) const CLIENT_TRAITS: &[&str] = &["Producer", "Consumer", "Admin"];

/// Public Rust types that deliberately have no C counterpart: `KafkaError`
/// is the embedded `KafkaException` base, which never crosses the boundary on
/// its own (CLAUDE.md §4); `InlineFuture` is the future a `DynSerializer` /
/// `DynDeserializer` call returns, which C never holds: a C caller of a
/// waiting function gets its result through the `_cb` twin (§4 rule 5).
const NO_C_TYPE: &[&str] = &["KafkaError", "InlineFuture"];

/// Package-less free helpers the FFI may export besides the `kafka_<Type>_t`
/// containers: the deallocator of an owned string (CLAUDE.md §4 rule 6).
const C_ONLY_FREE_FUNCTIONS: &[&str] = &["kafka_string_destroy"];

/// Interfaces the client runs on the caller's queue and waits for (Java's
/// `Callback`, which `flush` and `close` wait for on the I/O thread), each
/// with the client trait ([`CLIENT_TRAITS`]) whose `__set_callback_result`
/// the implementation reports through. Such an interface is *reported*: each
/// method's `_fn_t` returns nothing and takes a trailing `callback_id`, as an
/// async method's does, the client expects
/// `__set_callback_result(self, callback_id, result, error)`, and each
/// invoker has the CLAUDE.md §4 `_cb` twin with its `_cb_t`, since it waits
/// for that report.
const REPORTED_INTERFACES: &[ReportedInterface] =
    &[ReportedInterface { prefix: "kafka_producer_Callback", reported_by: "Producer" }];

/// One entry of [`REPORTED_INTERFACES`].
struct ReportedInterface {
    /// The C prefix of the interface.
    prefix: &'static str,
    /// The client trait whose `__set_callback_result` the implementation
    /// reports through.
    reported_by: &'static str,
}

/// Whether the interface with C prefix `prefix` is reported.
fn is_reported(prefix: &str) -> bool {
    REPORTED_INTERFACES.iter().any(|r| r.prefix == prefix)
}

/// Interfaces a C implementation registers only in the reported form:
/// `<prefix>_new_async` takes one `_async_fn_t` per method, each returning
/// nothing and taking a trailing `callback_id`, and the implementation
/// reports through the interface's own
/// `<prefix>__set_callback_result(self, callback_id, result, error)`;
/// `<prefix>__is_async(self)` tells a C implementation from a built-in
/// class's view. There is no `<prefix>_new` and no synchronous `_fn_t`: a C
/// function returning its result would hold a thread for every key and value
/// it waits on. These are the serdes (CLAUDE.md §4 "Serde interfaces").
const ASYNC_ONLY_INTERFACES: &[&str] = &[
    "kafka_common_serialization_Serializer",
    "kafka_common_serialization_Deserializer",
];

/// Whether the interface with C prefix `prefix` is async-only.
fn is_async_only(prefix: &str) -> bool {
    ASYNC_ONLY_INTERFACES.contains(&prefix)
}

/// Interfaces a C implementation registers in either form: `<prefix>_new`
/// takes one synchronous `_fn_t` per method, complete when it returns and
/// called where the client or the future completes, and `<prefix>_new_async`
/// one reported-form `_async_fn_t` per method, queued on the client's
/// callback queue with a `callback_id`. `confluent_kafka.h` declares the
/// first, for C programs, `confluent_kafka_bindings.h` both
/// (`check-c-header-callback-queue`).
///
/// No call runs their methods, which fire when a record or a future
/// completes, so neither form takes a cancellation token: the synchronous
/// form is the plain one (the value returned, the error stored in `out_err`,
/// which it always takes, as a C implementation reports Java's method
/// throwing there also when the Rust method returns no `Result`) and the
/// asynchronous form takes the same parameters and a trailing `callback_id`. A reported interface among them ([`REPORTED_INTERFACES`],
/// Java's `Callback`) reports through its client's `__set_callback_result`;
/// the other (`KafkaFuture.BaseFunction`) belongs to no client and reports
/// through its own `<prefix>__set_callback_result(callback_id, result, error)`,
/// which takes no handle.
const SYNC_AND_ASYNC_INTERFACES: &[&str] = &["kafka_producer_Callback", "kafka_common_KafkaFuture_BaseFunction"];

/// Whether the interface with C prefix `prefix` has both forms.
fn is_sync_and_async(prefix: &str) -> bool {
    SYNC_AND_ASYNC_INTERFACES.contains(&prefix)
}

/// The per-record context of a synchronous delivery callback: one handle
/// serves every record (as one Java `Callback` object may be passed to many
/// sends), so C attaches each record's context to the record and reads it
/// back from the metadata the callback receives. Rust and Java capture it in
/// the callback instead, so no Rust item is behind them (the double
/// underscore: derived by convention, no Java counterpart).
const C_ONLY_RECORD_OPAQUE: &[&str] = &[
    "kafka_producer_ProducerRecord__set_opaque",
    "kafka_producer_RecordMetadata__opaque",
];

/// C items with no Rust item behind them that CLAUDE.md §4 presupposes: a C
/// caller classifies an error "beyond its numeric code" through the
/// predicates, so the numeric code itself — `kafka_common_Error__enum` and the
/// `kafka_common_Error_e` enum naming every class — is part of the
/// contract. Rust needs neither: it matches the `Error` variant.
const C_ONLY_ERROR_CODE: &[&str] = &["kafka_common_Error_e", "kafka_common_Error__enum"];

/// Queued `_cb` twins (and their `_cb_t` typedefs) of methods that are sync in
/// Rust and Java but whose C form waits: `beginTransaction` does not block in
/// Java, so the Rust method is a plain `fn` and no `_cb` is derived from it, but
/// its C entry point first drains the queued `send_cb`s, as every
/// transaction-control operation does (`producer-transactions.md` §13), so C
/// gets the non-blocking twin CLAUDE.md §4 gives every waiting function.
const C_ONLY_DRAINING_CB_TWINS: &[&str] = &[
    "kafka_producer_KafkaProducer_begin_transaction_cb",
    "kafka_producer_KafkaProducer_begin_transaction_cb_t",
    "kafka_producer_Producer_begin_transaction_cb",
    "kafka_producer_Producer_begin_transaction_cb_t",
];

/// Rust methods returning a shared snapshot of a live map
/// (`Arc<HashMap<..>>`), each paired with its C export, which hands out an
/// iterator over that snapshot instead: `MetricsView::snapshot` stands for
/// Java's weakly consistent iteration of the unmodifiable live map, so C gets
/// `java.util.Iterator`'s `kafka_Iterator_t` of `kafka_Map_Entry_t`, not a
/// copied `kafka_Map_t`.
const C_SNAPSHOT_ITERATORS: &[(&str, &str)] = &[(
    "kafka_common_metrics_MetricsView_snapshot",
    "kafka_common_metrics_MetricsView_iterator",
)];

/// The functions of the package-less `kafka_CancellationToken_t` (CLAUDE.md
/// §4, "Cancellation token"), which no Rust item derives: `_new`, `_cancel`,
/// `_is_cancelled`, `_on_cancel` with its `_on_cancel_fn_t`,
/// `_remove_on_cancel` and `_destroy`.
fn cancellation_token_functions(items: &mut BTreeMap<String, Expected>, file: &str) {
    const TOKEN: &str = "kafka_CancellationToken";
    let this = |mutable: bool| Param::new("self", format!("{} {TOKEN}_t", if mutable { "*mut" } else { "*const" }));
    let functions = [
        ("new", Sig { params: vec![], ret: Some(format!("*mut {TOKEN}_t")) }),
        ("cancel", Sig { params: vec![this(false)], ret: None }),
        ("is_cancelled", Sig { params: vec![this(false)], ret: Some("i8".to_string()) }),
        (
            "on_cancel",
            Sig {
                params: vec![
                    this(false),
                    Param::new(
                        "fn",
                        CType::FnPtr { name: format!("{TOKEN}_on_cancel_fn_t"), nullable: true }.render(),
                    ),
                    Param::new("opaque", "*mut c_void".to_string()),
                ],
                ret: Some("i64".to_string()),
            },
        ),
        (
            "remove_on_cancel",
            Sig { params: vec![this(false), Param::new("id", "i64".to_string())], ret: None },
        ),
        ("destroy", Sig { params: vec![this(true)], ret: None }),
    ];
    for (name, sig) in functions {
        items.insert(
            format!("{TOKEN}_{name}"),
            Expected { shape: Shape::Fn(sig), file: file.to_string() },
        );
    }
    items.insert(
        format!("{TOKEN}_on_cancel_fn_t"),
        Expected {
            shape: Shape::FnPtr {
                sig: Sig { params: vec![Param::new("opaque", "*mut c_void".to_string())], ret: None },
            },
            file: file.to_string(),
        },
    );
}

/// Replaces each expected snapshot method of [`C_SNAPSHOT_ITERATORS`] with its
/// iterator export: same parameters, returning an owned `kafka_Iterator_t`.
fn snapshot_iterators(items: &mut BTreeMap<String, Expected>) {
    for (snapshot, iterator) in C_SNAPSHOT_ITERATORS {
        if let Some(Expected { shape: Shape::Fn(sig), file }) = items.remove(*snapshot) {
            let sig = Sig { ret: Some("*mut kafka_Iterator_t".to_string()), ..sig };
            items.insert((*iterator).to_string(), Expected { shape: Shape::Fn(sig), file });
        }
    }
}

/// Consumer state reads that are infallible in Rust and Java's `Consumer`
/// interface but fallible in C: the C consumer handle adds a single-owner guard
/// (Java's `acquire()`, which `AsyncKafkaConsumer`'s `assignment()`,
/// `subscription()`, `paused()`, `currentLag()` and `groupMetadata()` take
/// through `acquireAndEnsureOpen()`), so the C form reports a refusal as
/// `LOCAL_CONCURRENT_MODIFICATION` through `out_err` and returns the value.
/// `metrics()` is not here: Java's takes no `acquire()`.
const C_GUARDED_READS: &[&str] = &[
    "kafka_consumer_Consumer_assignment",
    "kafka_consumer_Consumer_current_lag",
    "kafka_consumer_Consumer_group_metadata",
    "kafka_consumer_Consumer_paused",
    "kafka_consumer_Consumer_subscription",
];

/// `MockProducer` methods that are infallible in Rust and declare no throw in
/// Java, but run a record's delivery callback with no `try`
/// (`MockProducer.Completion#complete`), so Java's method throws what the
/// callback throws and a Rust callback's panic unwinds out of the Rust one. A
/// synchronous C callback reports its failure through its `out_err`, so the C
/// form is fallible: it takes `out_err`, where it stores that error, and
/// returns the value. The mock's `flush`, `send` and transaction ends are
/// fallible already.
const C_CALLBACK_RUNNERS: &[&str] = &[
    "kafka_producer_MockProducer_complete_next",
    "kafka_producer_MockProducer_error_next",
];

/// Methods returning `Option<i64>` whose value domain includes `-1`, so the
/// `-1`-for-`None` mapping of a scalar `Option` would lose a value: Java's
/// `Consumer.currentLag` returns an `OptionalLong`, empty or any `long`,
/// negatives included (a position past the end offset gives a negative lag,
/// `SubscriptionState.partitionLag`). Their C form keeps both of Java's states:
/// the blocking function takes `int64_t *<out>` (the named parameter, before
/// `out_err`) and returns `int8_t`, 1 when the value is present and written to
/// `*<out>`, 0 when it is empty or the call failed; the `_cb_t` typedef takes
/// `(int8_t present, int64_t <value>, error, opaque)`.
///
/// The client configurations' typed getters (Java's `AbstractConfig.getShort`,
/// `getInt`, `getLong`, `getDouble`, `getBoolean`) are listed for the same
/// reason: a configuration value is Java's `null` or any value of its type,
/// `-1` included (`send.buffer.bytes=-1` is the OS default).
const C_PRESENCE_FLAG_OPTIONALS: &[(&str, &str)] = &[
    ("kafka_consumer_Consumer_current_lag", "lag"),
    ("kafka_consumer_ConsumerHandle_current_lag", "lag"),
    ("kafka_admin_AdminClientConfig_get_short", "value"),
    ("kafka_admin_AdminClientConfig_get_int", "value"),
    ("kafka_admin_AdminClientConfig_get_long", "value"),
    ("kafka_admin_AdminClientConfig_get_double", "value"),
    ("kafka_admin_AdminClientConfig_get_boolean", "value"),
    ("kafka_consumer_ConsumerConfig_get_short", "value"),
    ("kafka_consumer_ConsumerConfig_get_int", "value"),
    ("kafka_consumer_ConsumerConfig_get_long", "value"),
    ("kafka_consumer_ConsumerConfig_get_double", "value"),
    ("kafka_consumer_ConsumerConfig_get_boolean", "value"),
    ("kafka_producer_ProducerConfig_get_short", "value"),
    ("kafka_producer_ProducerConfig_get_int", "value"),
    ("kafka_producer_ProducerConfig_get_long", "value"),
    ("kafka_producer_ProducerConfig_get_double", "value"),
    ("kafka_producer_ProducerConfig_get_boolean", "value"),
];

/// Factories taking a binding's opaque pointer whose C form adds a trailing
/// `release` parameter, with the nullable typedef `(opaque) -> void` it is
/// declared as. A binding's pointer may stand for an object the binding owns
/// (a Python exception), which the error must keep alive and give back once,
/// when its last copy drops; a Rust caller owns its values through Rust
/// ownership and never hands one over as a raw pointer. So the Rust method
/// (`Error::local_callback(message, opaque)`) keeps the unowned form, and only
/// the C form takes the hook, `NULL` meaning unowned; the typedef has no Rust
/// item behind it.
const C_RELEASE_HOOKS: &[(&str, &str)] = &[(
    "kafka_common_Error_local_callback",
    "kafka_common_LocalCallbackError_release_fn_t",
)];

/// `__as_<Trait>` views of a mutable trait that take the handle `const` and
/// still return the mutable view, as C's `strchr` does: C receives these
/// handles read-only (a record's `headers()`) and
/// only the reading methods may be called on the view then, while a handle
/// received non-`const` (a serde's headers) may be changed through the
/// same view. One function serves both, with no cast on the read-only side.
const CONST_SELF_VIEWS: &[&str] = &["kafka_common_header_internals_RecordHeaders__as_Headers"];

/// The handle over `common::Error`.
const ERROR_HANDLE: &str = "kafka_common_Error_t";

/// The cbindgen configuration, relative to the crate root `lint-custom` runs in.
pub(super) const CBINDGEN_CONFIG: &str = "cbindgen.toml";

/// The scalars no `extern "C"` signature may use.
const BANNED_SCALARS: &[&str] = &["bool", "usize", "isize", "u8", "u16", "u32", "u64", "f32"];

/// The module of the crate's flat `Error` enum.
const ERROR_MODULE: [&str; 2] = ["common", "error"];

// ---------------------------------------------------------------------------
// Findings and baseline
// ---------------------------------------------------------------------------

/// One defect; `key` is what the baseline lists.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Finding {
    kind: &'static str,
    /// The C symbol — expected or found — the finding is about.
    symbol: String,
    /// The file to fix: the Rust file implying an expected symbol, the FFI
    /// file declaring a found one.
    file: String,
    detail: String,
}

impl Finding {
    pub(super) fn key(&self) -> String {
        format!("{} {}", self.kind, self.symbol)
    }

    fn message(&self) -> String {
        format!("{}: {} `{}`: {}", self.file, self.kind, self.symbol, self.detail)
    }
}

impl Waivable for Finding {
    fn key(&self) -> String {
        Finding::key(self)
    }

    fn subject(&self) -> &str {
        &self.symbol
    }

    fn baseline_finding(file: &str, line: String, detail: &str) -> Self {
        Finding {
            kind: "baseline",
            symbol: line,
            file: file.to_string(),
            detail: detail.to_string(),
        }
    }
}

// ---------------------------------------------------------------------------
// The C types a Rust type maps to
// ---------------------------------------------------------------------------

/// An FFI type, spelled the way the `ffi` module declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum CType {
    /// `i8`, `i16`, `i32`, `i64`, `f64`.
    Scalar(&'static str),
    /// `*const c_char` (borrowed or input) / `*mut c_char` (owned output).
    Str { owned: bool },
    /// `kafka_Bytes_t` by value.
    Bytes,
    /// `*const c_void` / `*mut c_void`: a generic argument.
    Void { mutable: bool },
    /// `*const <prefix>_t` / `*mut <prefix>_t`.
    Handle { prefix: String, mutable: bool },
    /// `*const kafka_List_t` / `*mut kafka_List_t`.
    List { mutable: bool },
    /// `*const kafka_Map_t` / `*mut kafka_Map_t`.
    Map { mutable: bool },
    /// A function-pointer typedef. Nullability is part of the typedef's
    /// declaration (`Option<unsafe extern "C" fn(..)>`), not of the places
    /// that use it, so it renders as the bare name either way.
    FnPtr { name: String, nullable: bool },
}

impl CType {
    fn render(&self) -> String {
        let ptr = |mutable: bool| if mutable { "*mut" } else { "*const" };
        match self {
            CType::Scalar(s) => (*s).to_string(),
            CType::Str { owned } => format!("{} c_char", ptr(*owned)),
            CType::Bytes => "kafka_Bytes_t".to_string(),
            CType::Void { mutable } => format!("{} c_void", ptr(*mutable)),
            CType::Handle { prefix, mutable } => format!("{} {prefix}_t", ptr(*mutable)),
            CType::List { mutable } => format!("{} kafka_List_t", ptr(*mutable)),
            CType::Map { mutable } => format!("{} kafka_Map_t", ptr(*mutable)),
            CType::FnPtr { name, .. } => name.clone(),
        }
    }

    fn error() -> String {
        format!("*mut {ERROR_HANDLE}")
    }
}

/// Whether a Rust type is passed in or returned.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Dir {
    In,
    Out,
}

/// How a public Rust type reaches C.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TypeClass {
    /// Owned instances: `*mut` when owned or `&mut`, `*const` when borrowed.
    Struct,
    /// Borrowed singletons only: always `*const`.
    UnitEnum,
    /// An interface handle.
    Trait,
}

/// Maps the Rust types of one signature, knowing the public types, the
/// aliases, and the type parameters in scope.
struct Mapper<'a> {
    /// Public type name → (prefix, class), several when the name is ambiguous.
    by_name: &'a BTreeMap<String, Vec<(String, TypeClass)>>,
    /// The public `pub type` aliases, by name: their type parameters and the
    /// aliased type.
    aliases: &'a BTreeMap<String, (BTreeSet<String>, syn::Type)>,
    /// The error payload types the error macros define (`message_only_error!`,
    /// `kafka_error_type!`), which syn does not see as structs: they make a
    /// `Result<T, LocalIllegalStateError>` fallible but, carrying no field
    /// beyond the message, have no C type of their own (CLAUDE.md §4).
    error_types: &'a BTreeSet<String>,
    /// The owner's prefix, for `Self`.
    owner: &'a str,
    /// The owner's Rust name, for a fluent setter returning it by name.
    owner_name: &'a str,
    /// The type parameters in scope, each with its bounds.
    generics: BTreeMap<String, Vec<syn::TypeParamBound>>,
}

impl Mapper<'_> {
    /// The C type of Rust type `ty` in direction `dir`, or why it has none.
    fn map_type(&self, ty: &syn::Type, dir: Dir) -> Result<CType, String> {
        self.map(ty, dir, true, false)
    }

    /// `owned`: the value itself is passed, not a reference; `mut_ref`: behind `&mut`.
    fn map(&self, ty: &syn::Type, dir: Dir, owned: bool, mut_ref: bool) -> Result<CType, String> {
        match ty {
            syn::Type::Reference(r) => self.map(&r.elem, dir, false, r.mutability.is_some()),
            syn::Type::Paren(p) => self.map(&p.elem, dir, owned, mut_ref),
            syn::Type::Group(g) => self.map(&g.elem, dir, owned, mut_ref),
            syn::Type::Slice(s) => {
                if is_ident(&s.elem, "u8") {
                    Ok(CType::Bytes)
                } else {
                    Ok(CType::List { mutable: dir == Dir::Out })
                }
            },
            syn::Type::ImplTrait(it) => self.map_bounds(&it.bounds, dir, owned, mut_ref),
            syn::Type::TraitObject(to) => self.map_bounds(&to.bounds, dir, owned, mut_ref),
            syn::Type::Path(p) => self.map_path(p, ty, dir, owned, mut_ref),
            // A raw `c_void` pointer in the Rust API (a binding's opaque value,
            // `LocalCallbackError::opaque`) is already a C type: it crosses as is.
            syn::Type::Ptr(p) if is_ident(&p.elem, "c_void") => Ok(CType::Void { mutable: p.mutability.is_some() }),
            other => Err(format!("`{}`", compact(other))),
        }
    }

    fn map_path(
        &self,
        p: &syn::TypePath,
        ty: &syn::Type,
        dir: Dir,
        owned: bool,
        mut_ref: bool,
    ) -> Result<CType, String> {
        let Some(last) = p.path.segments.last() else {
            return Err(format!("`{}`", compact(ty)));
        };
        let name = last.ident.to_string();
        let args = type_args(&last.arguments);
        let unmapped = || Err(format!("`{}`", compact(ty)));

        if p.path.segments.len() == 1 && args.is_empty() {
            if let Some(bounds) = self.generics.get(&name) {
                if bounds.is_empty() {
                    return Ok(CType::Void { mutable: dir == Dir::Out });
                }
                return match self.map_bounds_slice(bounds, dir, owned, mut_ref) {
                    Ok(c) => Ok(c),
                    // A parameter bounded by marker traits only (`Send`, `Debug`)
                    // is still a generic argument.
                    Err(_) if bounds.iter().all(is_marker_bound) => Ok(CType::Void { mutable: dir == Dir::Out }),
                    // Otherwise the bounds say what could not be mapped
                    // (`closure ...`), which beats the parameter's name.
                    Err(e) => Err(e),
                };
            }
            if name == "Self" {
                // A unit enum's instances are borrowed singletons (D5), so
                // `Self` returned from `parse` / `for_id` is `*const` like any
                // other mention of the type; a struct's `Self` is owned.
                let singleton = self.by_name.get(self.owner_name).is_some_and(|classes| {
                    classes
                        .iter()
                        .any(|(prefix, class)| prefix == self.owner && *class == TypeClass::UnitEnum)
                });
                return Ok(CType::Handle { prefix: self.owner.to_string(), mutable: !singleton });
            }
            if let Some(scalar) = scalar_of(&name) {
                return Ok(CType::Scalar(scalar));
            }
        }
        if p.path.segments.len() == 1 {
            if let Some((params, aliased)) = self.aliases.get(&name) {
                // The alias's own parameters are generic arguments of its target
                // (`PollTask<K, V> = Box<dyn FnOnce(&mut MockConsumer<K, V>)>`).
                let mut generics = self.generics.clone();
                generics.extend(params.iter().map(|p| (p.clone(), Vec::new())));
                let inner = Mapper {
                    by_name: self.by_name,
                    aliases: self.aliases,
                    error_types: self.error_types,
                    owner: self.owner,
                    owner_name: self.owner_name,
                    generics,
                };
                return inner.map(aliased, dir, owned, mut_ref);
            }
        }

        match name.as_str() {
            "String" | "str" => return Ok(CType::Str { owned: owned && dir == Dir::Out }),
            "Duration" => return Ok(CType::Scalar("i64")),
            "Bytes" | "BytesMut" => return Ok(CType::Bytes),
            "Vec" | "VecDeque" | "LinkedList" | "HashSet" | "BTreeSet" | "IndexSet" => {
                return match args.first() {
                    Some(elem) if is_ident(elem, "u8") => Ok(CType::Bytes),
                    Some(_) => Ok(CType::List { mutable: dir == Dir::Out }),
                    None => unmapped(),
                };
            },
            // A borrowed iterator over a collection's elements, as a list.
            "Iter" | "IterMut" | "IntoIter" | "Keys" | "Values" => return Ok(CType::List { mutable: dir == Dir::Out }),
            "HashMap" | "BTreeMap" | "IndexMap" => return Ok(CType::Map { mutable: dir == Dir::Out }),
            "Option" => {
                return match args.first() {
                    // NULL, or `-1` for a scalar, stands for `None`.
                    Some(inner) => self.map(inner, dir, owned, mut_ref),
                    None => unmapped(),
                };
            },
            "Box" | "Arc" | "Rc" | "Cow" => {
                return match args.first() {
                    Some(inner) => self.map(inner, dir, true, mut_ref),
                    None => unmapped(),
                };
            },
            _ => {},
        }

        match self.by_name.get(&name).map(Vec::as_slice) {
            Some([(prefix, class)]) => Ok(match class {
                TypeClass::UnitEnum => CType::Handle { prefix: prefix.clone(), mutable: false },
                // An implementation handed to Rust (`Box<dyn Serializer>`) is
                // the client's from then on: `*mut`.
                TypeClass::Trait => CType::Handle { prefix: prefix.clone(), mutable: owned || mut_ref },
                // A struct passed by value is copied out of the caller's handle,
                // which stays the caller's to destroy: `*const`. Only `Error`
                // moves — an error handle handed to Rust is consumed — as does
                // every struct returned by value, which the caller then owns.
                TypeClass::Struct => CType::Handle {
                    prefix: prefix.clone(),
                    mutable: mut_ref || (owned && (dir == Dir::Out || name == "Error")),
                },
            }),
            Some(several) => Err(format!(
                "`{}` names {} public types ({})",
                compact(ty),
                several.len(),
                several.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>().join(", ")
            )),
            _ => unmapped(),
        }
    }

    fn map_bounds(
        &self,
        bounds: &syn::punctuated::Punctuated<syn::TypeParamBound, syn::Token![+]>,
        dir: Dir,
        owned: bool,
        mut_ref: bool,
    ) -> Result<CType, String> {
        let bounds: Vec<syn::TypeParamBound> = bounds.iter().cloned().collect();
        self.map_bounds_slice(&bounds, dir, owned, mut_ref)
    }

    /// The C type of `impl Bound`, `dyn Bound` or a parameter bounded by `Bound`.
    fn map_bounds_slice(
        &self,
        bounds: &[syn::TypeParamBound],
        dir: Dir,
        owned: bool,
        mut_ref: bool,
    ) -> Result<CType, String> {
        let shown = || bounds.iter().map(compact).collect::<Vec<_>>().join(" + ").replace(" (", "(");
        for bound in bounds {
            let syn::TypeParamBound::Trait(tb) = bound else {
                continue;
            };
            let Some(last) = tb.path.segments.last() else { continue };
            let name = last.ident.to_string();
            let args = type_args(&last.arguments);
            match name.as_str() {
                "Fn" | "FnMut" | "FnOnce" => return Err(format!("closure `{}`", shown())),
                "Into" | "AsRef" | "Borrow" => {
                    // `impl Into<String>`, `impl Into<Arc<str>>`, `impl AsRef<[u8]>`: a
                    // string or a byte buffer the callee copies.
                    if let Some(arg) = args.first() {
                        match self.map(arg, dir, false, false) {
                            Ok(CType::Str { .. }) => return Ok(CType::Str { owned: false }),
                            Ok(CType::Bytes) => return Ok(CType::Bytes),
                            _ => {},
                        }
                    }
                    return Err(format!("`impl {}`", shown()));
                },
                // `impl Display` / `impl ToString`: a value the callee only
                // formats (`Error::config_name_value(name, value)`), so C
                // passes the text.
                "Display" | "ToString" => return Ok(CType::Str { owned: false }),
                "IntoIterator" | "Iterator" | "ExactSizeIterator" | "DoubleEndedIterator" => {
                    let item = assoc_type(&last.arguments, "Item");
                    return match item {
                        Some(item) if is_ident(&item, "u8") => Ok(CType::Bytes),
                        Some(_) => Ok(CType::List { mutable: dir == Dir::Out }),
                        None => Err(format!("`impl {}`", shown())),
                    };
                },
                _ => {},
            }
            // `DynSerializer` is `Serializer`'s dyn-compatible companion
            // (check-dyn-compatible), left out of the surface: C sees one
            // `Serializer_t`, so `Box<dyn DynSerializer<K>>` maps onto it.
            let name = match name.strip_prefix("Dyn") {
                Some(base) if !self.by_name.contains_key(&name) => base.to_string(),
                _ => name,
            };
            if let Some([(prefix, TypeClass::Trait)]) = self.by_name.get(&name).map(Vec::as_slice) {
                return Ok(CType::Handle { prefix: prefix.clone(), mutable: owned || mut_ref });
            }
        }
        Err(format!("`{}`", shown()))
    }
}

/// Whether `attr` is `#[delegate(Display)]`, which generates `impl Display`.
fn delegates_display(attr: &syn::Attribute) -> bool {
    attr.path().is_ident("delegate")
        && attr
            .parse_args::<syn::Path>()
            .is_ok_and(|path| path.segments.last().is_some_and(|s| s.ident == "Display"))
}

/// Whether `bound` is a marker or utility trait that says nothing about the
/// value's shape.
fn is_marker_bound(bound: &syn::TypeParamBound) -> bool {
    match bound {
        syn::TypeParamBound::Trait(tb) => tb.path.segments.last().is_some_and(|s| {
            matches!(
                s.ident.to_string().as_str(),
                "Send"
                    | "Sync"
                    | "Sized"
                    | "Debug"
                    | "Clone"
                    | "Copy"
                    | "Unpin"
                    | "Hash"
                    | "Eq"
                    | "PartialEq"
                    | "Ord"
                    | "PartialOrd"
                    | "Default"
            )
        }),
        syn::TypeParamBound::Lifetime(_) => true,
        _ => false,
    }
}

/// The C scalar for a Rust scalar: the signed fixed-width integers and `f64`
/// as themselves, `bool` as `i8`, unsigned and pointer-sized integers as the
/// signed type of the same role (CLAUDE.md §4 rule 4).
fn scalar_of(name: &str) -> Option<&'static str> {
    Some(match name {
        "i8" | "u8" | "bool" => "i8",
        "i16" | "u16" => "i16",
        "i32" | "u32" | "usize" => "i32",
        "i64" | "u64" | "isize" => "i64",
        "f32" | "f64" => "f64",
        _ => return None,
    })
}

/// The type arguments of a path segment: `Vec<T>` → `[T]`.
fn type_args(arguments: &syn::PathArguments) -> Vec<syn::Type> {
    let syn::PathArguments::AngleBracketed(args) = arguments else {
        return Vec::new();
    };
    args.args
        .iter()
        .filter_map(|a| match a {
            syn::GenericArgument::Type(t) => Some(t.clone()),
            _ => None,
        })
        .collect()
}

/// The `Name = T` binding of a path segment: `Iterator<Item = T>` → `T`.
fn assoc_type(arguments: &syn::PathArguments, name: &str) -> Option<syn::Type> {
    let syn::PathArguments::AngleBracketed(args) = arguments else {
        return None;
    };
    args.args.iter().find_map(|a| match a {
        syn::GenericArgument::AssocType(at) if at.ident == name => Some(at.ty.clone()),
        _ => None,
    })
}

/// Whether `ty` is the bare path `name`.
fn is_ident(ty: &syn::Type, name: &str) -> bool {
    matches!(ty, syn::Type::Path(p) if p.qself.is_none() && p.path.is_ident(name))
}

/// Whether `ty` is `()`.
fn is_unit(ty: &syn::Type) -> bool {
    matches!(ty, syn::Type::Tuple(t) if t.elems.is_empty())
}

// ---------------------------------------------------------------------------
// Signatures of expected C items
// ---------------------------------------------------------------------------

/// One parameter of an expected C function: how it is shown, the exact name
/// it must carry if any (`out_err`), and its type.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Param {
    name: String,
    required_name: Option<&'static str>,
    ty: String,
}

impl Param {
    fn new(name: &str, ty: String) -> Self {
        Param { name: name.to_string(), required_name: None, ty }
    }

    /// The `cancellation_token` of a blocking function and its `_cb` twin
    /// (CLAUDE.md §4, "Cancellation token"): a nullable, borrowed
    /// `const kafka_CancellationToken_t *`, its name fixed.
    fn cancellation_token() -> Self {
        Self {
            name: "cancellation_token".to_string(),
            required_name: Some("cancellation_token"),
            ty: "*const kafka_CancellationToken_t".to_string(),
        }
    }

    /// The trailing `out_err` of a fallible function, where it stores an owned
    /// error on failure.
    fn out_err() -> Self {
        Param {
            name: "out_err".to_string(),
            required_name: Some("out_err"),
            ty: format!("*mut *mut {ERROR_HANDLE}"),
        }
    }
}

/// An expected C function or function-pointer signature.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct Sig {
    params: Vec<Param>,
    ret: Option<String>,
}

impl Sig {
    fn render(&self) -> String {
        let params: Vec<String> = self.params.iter().map(|p| format!("{}: {}", p.name, p.ty)).collect();
        match &self.ret {
            Some(ret) => format!("fn({}) -> {ret}", params.join(", ")),
            None => format!("fn({})", params.join(", ")),
        }
    }
}

/// What an expected C symbol must be.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Shape {
    /// An opaque handle struct.
    Opaque,
    /// A `#[repr(C)]` enum with exactly these variants.
    CEnum(Vec<String>),
    Fn(Sig),
    /// A `pub type .. = Option<unsafe extern "C" fn(..)>` typedef: every
    /// function pointer is declared nullable, so a required one is unwrapped
    /// with `require_fn` where it is used and a NULL is Java's error, not a
    /// call through a null pointer.
    FnPtr {
        sig: Sig,
    },
    /// Must exist; its shape could not be derived (an unmapped Rust type).
    Unknown,
}

struct Expected {
    shape: Shape,
    /// The Rust file whose item implies the symbol.
    file: String,
}

/// The expected C surface, keyed by symbol.
#[derive(Default)]
struct Expectations {
    items: BTreeMap<String, Expected>,
    findings: Vec<Finding>,
    /// The Rust method the symbols being added translate, if any.
    origin: Option<COrigin>,
    /// Each symbol a Rust method implies, with that method.
    origins: BTreeMap<String, COrigin>,
}

impl Expectations {
    fn add(&mut self, name: String, shape: Shape, file: &str) {
        if let Some(origin) = &self.origin {
            self.origins.entry(name.clone()).or_insert_with(|| origin.clone());
        }
        self.items.entry(name).or_insert(Expected { shape, file: file.to_string() });
    }
}

/// The Rust method a C export translates, as `check-api-docs` needs
/// it: the export's doc is measured against that method's Java member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct COrigin {
    /// `Type::method`.
    pub(super) rust: String,
    /// The method's Java markers.
    pub(super) markers: Vec<String>,
    /// Whether the method is tagged `rust-only`.
    pub(super) rust_only: bool,
}

// ---------------------------------------------------------------------------
// The Rust surface
// ---------------------------------------------------------------------------

/// What kind of public type, with what the kind needs.
enum Kind {
    Struct,
    Enum {
        unit: Vec<String>,
        data: Vec<DataVariant>,
    },
    Trait {
        /// Whether some method takes `&mut self`.
        mutable: bool,
    },
}

/// An enum variant carrying data: what its constructor takes.
struct DataVariant {
    name: String,
    /// The fields' names (positional ones are `value`, `value_1`, ..) and types.
    fields: Vec<(String, syn::Type)>,
}

impl DataVariant {
    fn new(v: &syn::Variant) -> Self {
        let fields = match &v.fields {
            syn::Fields::Named(n) => n
                .named
                .iter()
                .map(|f| (f.ident.as_ref().map(ToString::to_string).unwrap_or_default(), f.ty.clone()))
                .collect(),
            syn::Fields::Unnamed(u) => u
                .unnamed
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    (
                        if i == 0 {
                            "value".to_string()
                        } else {
                            format!("value_{i}")
                        },
                        f.ty.clone(),
                    )
                })
                .collect(),
            syn::Fields::Unit => Vec::new(),
        };
        DataVariant { name: v.ident.to_string(), fields }
    }
}

/// A public method: an inherent `pub fn`, or a trait's method.
struct RustMethod {
    name: String,
    sig: syn::Signature,
    /// A trait method with a body: Java's default method, a nullable pointer in C.
    has_default: bool,
    /// Its Java markers, and whether it is tagged `rust-only`.
    markers: Vec<String>,
    rust_only: bool,
}

/// A public Rust type outside the FFI.
struct RustType {
    name: String,
    prefix: String,
    file: String,
    kind: Kind,
    /// Its type parameters.
    generics: BTreeSet<String>,
    methods: Vec<RustMethod>,
}

impl RustType {
    fn class(&self) -> TypeClass {
        match &self.kind {
            Kind::Trait { .. } => TypeClass::Trait,
            Kind::Enum { unit, data } if !unit.is_empty() && data.is_empty() => TypeClass::UnitEnum,
            _ => TypeClass::Struct,
        }
    }

    /// Whether C needs an instance handle: an interface, an enum with
    /// singletons, or a struct some method is called on or some static builds.
    fn needs_handle(&self) -> bool {
        match &self.kind {
            Kind::Trait { .. } => true,
            Kind::Enum { unit, .. } if !unit.is_empty() => true,
            _ => self
                .methods
                .iter()
                .any(|m| m.sig.receiver().is_some() || returns_type(&m.sig, &self.name)),
        }
    }
}

/// Whether `ty`'s tokens contain identifier `name`.
fn mentions(ty: &syn::Type, name: &str) -> bool {
    ty.to_token_stream()
        .to_string()
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|tok| tok == name)
}

/// The receiver of a method.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Receiver {
    Static,
    Ref,
    /// `&mut self`, or `self` by value (`Box<Self>` included).
    Mut,
}

fn receiver(sig: &syn::Signature) -> Receiver {
    match sig.receiver() {
        None => Receiver::Static,
        Some(r) if r.reference.is_some() && r.mutability.is_none() => Receiver::Ref,
        Some(_) => Receiver::Mut,
    }
}

/// The output of an async method, `None` for a sync one: `Some(None)` when
/// it yields `()`.
fn async_output(sig: &syn::Signature) -> Option<Option<syn::Type>> {
    let ret = match &sig.output {
        syn::ReturnType::Default => None,
        syn::ReturnType::Type(_, ty) => Some((**ty).clone()),
    };
    if sig.asyncness.is_some() {
        return Some(ret.filter(|t| !is_unit(t)));
    }
    let ty = ret?;
    future_output(&ty).map(|out| out.filter(|t| !is_unit(t)))
}

/// `X` of `impl Future<Output = X>`, `Pin<Box<dyn Future<Output = X>>>`,
/// `BoxFuture<'_, X>` or any other `*Future<.., X>` but `KafkaFuture`, which is
/// a value type; `None` when `ty` is not a future.
fn future_output(ty: &syn::Type) -> Option<Option<syn::Type>> {
    let bounds_output = |bounds: &syn::punctuated::Punctuated<syn::TypeParamBound, syn::Token![+]>| {
        bounds.iter().find_map(|b| match b {
            syn::TypeParamBound::Trait(tb) => {
                let last = tb.path.segments.last()?;
                (last.ident == "Future").then(|| assoc_type(&last.arguments, "Output"))
            },
            _ => None,
        })
    };
    match ty {
        syn::Type::ImplTrait(it) => bounds_output(&it.bounds),
        syn::Type::TraitObject(to) => bounds_output(&to.bounds),
        syn::Type::Path(p) => {
            let last = p.path.segments.last()?;
            let name = last.ident.to_string();
            let args = type_args(&last.arguments);
            match name.as_str() {
                "Pin" | "Box" => args.first().and_then(future_output),
                "KafkaFuture" => None,
                n if n.ends_with("Future") => Some(args.last().cloned()),
                _ => None,
            }
        },
        _ => None,
    }
}

/// How a method's result reaches C.
enum Output {
    /// Nothing returned.
    Unit,
    /// A value returned directly.
    Value(syn::Type),
    /// `Result<T, Error>`: `T` (if any) returned, the error through `out_err`.
    Fallible(Option<syn::Type>),
    /// A fluent setter consuming and returning `Self`: in C it mutates in place.
    Fluent,
}

/// Classifies `ty`, the (sync or awaited) output of a method with receiver `recv`.
fn classify_output(ty: Option<&syn::Type>, recv: Receiver, mapper: &Mapper<'_>) -> Result<Output, String> {
    let Some(ty) = ty else {
        return Ok(Output::Unit);
    };
    if is_unit(ty) {
        return Ok(Output::Unit);
    }
    if let Some(ok) = mapper.result_ok(ty)? {
        return Ok(Output::Fallible(ok));
    }
    if recv == Receiver::Mut && sig_receiver_is_owned(ty, mapper.owner_name) {
        return Ok(Output::Fluent);
    }
    Ok(Output::Value(ty.clone()))
}

impl Mapper<'_> {
    /// `Some(T)` for a `Result<T, E>` whose `E` is the crate's `Error` or one
    /// of its payload types (`LocalIllegalArgumentError`, converted into
    /// `Error` at the boundary) — `Some(None)` when `T` is `()` —, `None` for
    /// any other type, and an error for a `Result` with another error type.
    fn result_ok(&self, ty: &syn::Type) -> Result<Option<Option<syn::Type>>, String> {
        let syn::Type::Path(p) = ty else { return Ok(None) };
        let Some(last) = p.path.segments.last() else {
            return Ok(None);
        };
        if last.ident != "Result" {
            return Ok(None);
        }
        let is_error = |err: &syn::Type| {
            type_ident(err).is_some_and(|e| {
                e == "Error"
                    || (e.ends_with("Error") && (self.by_name.contains_key(&e) || self.error_types.contains(&e)))
            })
        };
        let args = type_args(&last.arguments);
        let ok = match args.as_slice() {
            [ok] => ok,
            [ok, err] if is_error(err) => ok,
            _ => return Err(format!("`{}` is not a `Result<T, Error>`", compact(ty))),
        };
        Ok(Some((!is_unit(ok)).then(|| ok.clone())))
    }
}

/// Whether `sig` is async, and how its (awaited) result reaches C.
fn method_output(sig: &syn::Signature, mapper: &Mapper<'_>) -> (bool, Result<Output, String>) {
    let recv = receiver(sig);
    match async_output(sig) {
        Some(awaited) => (true, classify_output(awaited.as_ref(), recv, mapper)),
        None => {
            let ty = match &sig.output {
                syn::ReturnType::Type(_, t) => Some(&**t),
                syn::ReturnType::Default => None,
            };
            (false, classify_output(ty, recv, mapper))
        },
    }
}

/// The C parameters Rust parameter `name: ty` becomes: one, or two for a
/// `Result<T, Error>` passed in (`KafkaFuture::completed_future`): the value
/// and the error, the error slot in the input direction (CLAUDE.md §4).
fn map_param(mapper: &Mapper<'_>, name: &str, ty: &syn::Type) -> Result<Vec<Param>, String> {
    if let Some(ok) = mapper.result_ok(ty)? {
        let mut out = Vec::new();
        if let Some(ok) = ok {
            out.push(Param::new(name, mapper.map_type(&ok, Dir::In)?.render()));
        }
        out.push(Param::new(&format!("{name}_error"), CType::error()));
        return Ok(out);
    }
    Ok(vec![Param::new(name, mapper.map_type(ty, Dir::In)?.render())])
}

/// The name of a typed parameter, without a `mut` binding.
fn param_name(pt: &syn::PatType) -> String {
    // A raw identifier (`r#fn`) is its C name.
    compact(&pt.pat).trim_start_matches("mut ").trim_start_matches("r#").to_string()
}

/// Whether `ty` is `Self` or the owner type itself (a fluent setter's output).
fn sig_receiver_is_owned(ty: &syn::Type, owner: &str) -> bool {
    match ty {
        syn::Type::Path(p) => p.path.segments.last().is_some_and(|s| s.ident == "Self" || s.ident == owner),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// The rule
// ---------------------------------------------------------------------------

/// See the module documentation.
pub(super) struct FfiTranslation {
    java: Rc<JavaIndex>,
    /// Every Rust module a Java package maps to, and each of its ancestors
    /// (the prefix of a `rust-only` type is its package module).
    package_modules: BTreeSet<Vec<String>>,
    baseline: Option<Baseline>,
    cbindgen_config: Option<PathBuf>,
}

impl FfiTranslation {
    pub(super) fn new(ctx: &Context) -> Self {
        let mut package_modules = BTreeSet::new();
        for class in &ctx.java.classes {
            for len in 0..=class.module.len() {
                package_modules.insert(class.module[..len].to_vec());
            }
        }
        FfiTranslation {
            java: Rc::clone(&ctx.java),
            package_modules,
            baseline: ctx.ffi_baseline.as_deref().map(Baseline::load),
            cbindgen_config: ctx.cbindgen_config.clone(),
        }
    }

    /// The findings before the baseline, and how many symbols were compared.
    pub(super) fn findings(&self, krate: &Crate) -> (Vec<Finding>, usize) {
        let surface = self.rust_surface(krate);
        let mut expectations = self.expectations(&surface);
        snapshot_iterators(&mut expectations.items);
        // The token's own functions, once an expected function takes one.
        let takes_token = expectations.items.values().any(|e| match &e.shape {
            Shape::Fn(sig) => sig.params.iter().any(|p| p.required_name == Some("cancellation_token")),
            _ => false,
        });
        if takes_token {
            cancellation_token_functions(&mut expectations.items, "src/ffi/cancellation_token.rs");
        }
        let actual = CSurface::load(krate);
        let mut findings = expectations.findings;
        let checked = expectations.items.len() + actual.fns.len() + actual.types.len();
        compare(&expectations.items, &actual, &mut findings);
        scalar_ban(&actual, &mut findings);
        enumerator_names(&actual, &mut findings);
        if let Some(config) = &self.cbindgen_config {
            cbindgen_enum_prefixing(config, &mut findings);
        }
        findings.sort();
        findings.dedup();
        (findings, checked)
    }

    /// The Rust method each C export translates, keyed by symbol.
    pub(super) fn c_origins(&self, krate: &Crate) -> BTreeMap<String, COrigin> {
        self.expectations(&self.rust_surface(krate)).origins
    }

    /// The C prefix of public type `name` defined in `module` with `attrs`.
    fn prefix_of(&self, attrs: &[syn::Attribute], module: &ModPath, name: &str) -> String {
        for marker in java_markers(attrs).iter().filter(|m| !m.contains('#')) {
            let Some(class) = self.java.resolve(marker) else {
                continue;
            };
            if class.name().ends_with("Exception") {
                // An error payload hangs off `kafka_common_Error_t` under its
                // Rust name, whatever the exception's package (CLAUDE.md §4).
                return format!("kafka_common_{}", class.rust_name());
            }
            if class.path.first().is_some_and(|outer| outer.ends_with("Exception")) {
                // A class nested in an exception (`RecordDeserializationException
                // .DeserializationExceptionOrigin`) hangs off the payload's
                // prefix, each segment under its Rust name (§4 rule 7).
                return format!("kafka_common_{}", class.rust_path().join("_"));
            }
            return format!("kafka_{}_{}", class.module.join("_"), class.path.join("_"));
        }
        // A Rust-only type: the package module it is defined under, less the
        // `internals` the re-export lifts it out of.
        let mut pkg: Vec<String> = Vec::new();
        for seg in module {
            pkg.push(seg.clone());
            if !self.package_modules.contains(&pkg) {
                pkg.pop();
                break;
            }
        }
        pkg.retain(|s| !s.contains("internal"));
        if pkg.is_empty() {
            format!("kafka_{name}")
        } else {
            format!("kafka_{}_{name}", pkg.join("_"))
        }
    }

    /// The public types of `krate` outside the FFI, with their methods, plus
    /// the aliases and the trait impls.
    fn rust_surface(&self, krate: &Crate) -> Surface {
        let is_ffi = |module: &[String]| module.first().is_some_and(|m| m == "ffi");
        let public = krate.public_types();
        let trait_items: BTreeMap<String, &syn::ItemTrait> = public
            .iter()
            .filter_map(|(path, name)| match krate.type_item(path, name) {
                syn::Item::Trait(t) => Some((name.clone(), t)),
                _ => None,
            })
            .collect();
        let trait_names: BTreeSet<String> = trait_items.keys().cloned().collect();

        let mut surface = Surface::default();
        for (module, name) in &public {
            if is_ffi(module) || NO_C_TYPE.contains(&name.as_str()) {
                continue;
            }
            let item = krate.type_item(module, name);
            let m = &krate.modules[module];
            let file = m.file.display().to_string();
            let (attrs, kind, generics, methods) = match item {
                syn::Item::Struct(s) => {
                    // A struct generic over a closure (`ClosureMeasurable<F>`)
                    // stands in for a Java lambda: C implements the trait's
                    // interface instead, so the struct has no C type.
                    if has_closure_bound(&s.generics) {
                        continue;
                    }
                    (
                        &s.attrs,
                        Kind::Struct,
                        type_params(&s.generics),
                        inherent_methods(&m.items, name),
                    )
                },
                syn::Item::Enum(e) => {
                    let (unit, data): (Vec<_>, Vec<_>) =
                        e.variants.iter().partition(|v| matches!(v.fields, syn::Fields::Unit));
                    (
                        &e.attrs,
                        Kind::Enum {
                            unit: unit.iter().map(|v| v.ident.to_string()).collect(),
                            data: data.into_iter().map(DataVariant::new).collect(),
                        },
                        type_params(&e.generics),
                        inherent_methods(&m.items, name),
                    )
                },
                syn::Item::Trait(t) => {
                    // `DynProducer` is `Producer`'s dyn-compatible companion
                    // (check-dyn-compatible): C sees one `Producer_t`.
                    if let Some(base) = name.strip_prefix("Dyn") {
                        if trait_names.contains(base) {
                            continue;
                        }
                    }
                    let methods = trait_methods(t, &trait_items, &mut BTreeSet::new());
                    let mutable = methods.iter().any(|m| receiver(&m.sig) == Receiver::Mut);
                    (&t.attrs, Kind::Trait { mutable }, type_params(&t.generics), methods)
                },
                _ => continue,
            };
            if is_hidden(attrs) {
                continue;
            }
            let prefix = self.prefix_of(attrs, module, name);
            surface
                .types
                .push(RustType { name: name.clone(), prefix, file, kind, generics, methods });
        }

        // The public type aliases, re-exported ones included
        // (`mod callback; pub use callback::Callback;`).
        let alias_names = krate.public_names(|item| match item {
            syn::Item::Type(t) if matches!(t.vis, syn::Visibility::Public(_)) => Some(t.ident.to_string()),
            _ => None,
        });
        for (module, name) in alias_names.into_iter().filter(|(module, _)| !is_ffi(module)) {
            let alias = krate.modules[&module].items.iter().find_map(|item| match item {
                syn::Item::Type(t) if t.ident == name => Some(t),
                _ => None,
            });
            if let Some(t) = alias {
                surface.aliases.insert(name, (type_params(&t.generics), (*t.ty).clone()));
            }
        }

        // Blanket impls, trait → the bounds a struct must implement.
        let mut blanket: Vec<(String, BTreeSet<String>)> = Vec::new();
        for (module, m) in krate.modules.iter().filter(|(path, _)| !is_ffi(path)) {
            for item in &m.items {
                match item {
                    // An alias is transparent, so a private one may name the type
                    // of a public signature (`type ConsumerGroupOffsets = HashMap<..>`
                    // behind `MockProducer::uncommitted_offsets`): the public
                    // aliases above take precedence over these.
                    syn::Item::Type(t) => {
                        surface
                            .aliases
                            .entry(t.ident.to_string())
                            .or_insert_with(|| (type_params(&t.generics), (*t.ty).clone()));
                    },
                    syn::Item::Macro(mac) => {
                        if let Some(def) = super::error_macro_type_def(mac) {
                            surface.error_types.insert(def.name);
                        }
                    },
                    // `#[delegate(Display)]` (the `ambassador` crate) generates
                    // the `impl Display` that `Error` forwards to its payloads.
                    syn::Item::Enum(e)
                        if public.contains(&(module.clone(), e.ident.to_string()))
                            && e.attrs.iter().any(delegates_display) =>
                    {
                        surface.display.insert(e.ident.to_string());
                    },
                    syn::Item::Impl(i) => {
                        let Some((_, trait_path, _)) = &i.trait_ else { continue };
                        let Some(trait_name) = trait_path.segments.last().map(|s| s.ident.to_string()) else {
                            continue;
                        };
                        let Some(self_name) = type_ident(&i.self_ty) else {
                            continue;
                        };
                        if type_params(&i.generics).contains(&self_name) {
                            // `impl<T: Stat + Measurable> MeasurableStat for T`:
                            // every public struct implementing the bounds
                            // implements the trait.
                            if trait_names.contains(&trait_name) {
                                let bounds: BTreeSet<String> = bound_trait_names(&i.generics, &self_name)
                                    .into_iter()
                                    .filter(|b| trait_names.contains(b))
                                    .collect();
                                if !bounds.is_empty() {
                                    blanket.push((trait_name, bounds));
                                }
                            }
                            continue;
                        }
                        if !public.contains(&(module.clone(), self_name.clone())) {
                            continue;
                        }
                        if trait_name == "Display" {
                            surface.display.insert(self_name);
                        } else if trait_names.contains(&trait_name) {
                            surface.impls.insert((self_name, trait_name));
                        }
                    },
                    _ => {},
                }
            }
        }

        // A blanket impl applies to every struct implementing its bounds —
        // bounds another blanket impl may in turn satisfy.
        let mut changed = true;
        while changed {
            changed = false;
            let structs: BTreeSet<String> = surface.impls.iter().map(|(s, _)| s.clone()).collect();
            for (trait_name, bounds) in &blanket {
                for s in &structs {
                    if bounds.iter().all(|b| surface.impls.contains(&(s.clone(), b.clone())))
                        && surface.impls.insert((s.clone(), trait_name.clone()))
                    {
                        changed = true;
                    }
                }
            }
        }

        // The payload type of every `Error` variant.
        let error_module: ModPath = ERROR_MODULE.iter().map(ToString::to_string).collect();
        if let Some(m) = krate.modules.get(&error_module) {
            for item in &m.items {
                let syn::Item::Enum(e) = item else { continue };
                if e.ident != "Error" {
                    continue;
                }
                surface.error_payloads = e.variants.iter().filter_map(variant_payload).collect();
            }
        }
        surface
    }

    /// Every C symbol the Rust surface requires.
    fn expectations(&self, surface: &Surface) -> Expectations {
        let mut out = Expectations::default();

        // Prefix → type, reporting collisions.
        let mut by_prefix: BTreeMap<&str, &RustType> = BTreeMap::new();
        for ty in &surface.types {
            if let Some(other) = by_prefix.insert(&ty.prefix, ty) {
                out.findings.push(Finding {
                    kind: "prefix",
                    symbol: ty.prefix.clone(),
                    file: ty.file.clone(),
                    detail: format!("derived from both `{}` and `{}` ({})", other.name, ty.name, other.file),
                });
            }
        }
        let by_name: BTreeMap<String, Vec<(String, TypeClass)>> =
            surface.types.iter().fold(BTreeMap::new(), |mut acc, t| {
                acc.entry(t.name.clone()).or_default().push((t.prefix.clone(), t.class()));
                acc
            });

        // A type some public signature passes or returns needs a handle even
        // without methods of its own: `Error`, which every fallible method
        // returns, or a value type a getter hands out.
        let error_prefix = by_name.get("Error").and_then(|v| match v.as_slice() {
            [(prefix, _)] => Some(prefix.clone()),
            _ => None,
        });
        let mut referenced: BTreeSet<String> = BTreeSet::new();
        for ty in &surface.types {
            for m in &ty.methods {
                if mentions_any(&m.sig, NO_C_TYPE) {
                    continue;
                }
                let mapper = Mapper {
                    by_name: &by_name,
                    aliases: &surface.aliases,
                    error_types: &surface.error_types,
                    owner: &ty.prefix,
                    owner_name: &ty.name,
                    generics: generics_in_scope(&ty.generics, &m.sig),
                };
                let mut mapped: Vec<CType> = Vec::new();
                let mut fallible = false;
                for arg in &m.sig.inputs {
                    let syn::FnArg::Typed(pt) = arg else { continue };
                    match mapper.result_ok(&pt.ty) {
                        Ok(Some(ok)) => {
                            fallible = true;
                            mapped.extend(ok.and_then(|t| mapper.map_type(&t, Dir::In).ok()));
                        },
                        Ok(None) => mapped.extend(mapper.map_type(&pt.ty, Dir::In).ok()),
                        Err(_) => {},
                    }
                }
                match method_output(&m.sig, &mapper).1 {
                    Ok(Output::Fallible(value)) => {
                        fallible = true;
                        mapped.extend(value.and_then(|t| mapper.map_type(&t, Dir::Out).ok()));
                    },
                    Ok(Output::Value(t)) => mapped.extend(mapper.map_type(&t, Dir::Out).ok()),
                    _ => {},
                }
                referenced.extend(mapped.into_iter().filter_map(|c| match c {
                    CType::Handle { prefix, .. } => Some(prefix),
                    _ => None,
                }));
                if fallible {
                    referenced.extend(error_prefix.clone());
                }
            }
        }
        let traits: BTreeMap<&str, &RustType> = surface
            .types
            .iter()
            .filter(|t| matches!(t.kind, Kind::Trait { .. }))
            .map(|t| (t.name.as_str(), t))
            .collect();

        // The traits some public method accepts an implementation of.
        let mut accepted: BTreeSet<String> = BTreeSet::new();
        // Client trait → the traits its methods or constructors accept.
        let mut client_accepts: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let client_of_struct: BTreeMap<&str, &str> = surface
            .impls
            .iter()
            .filter(|(_, t)| CLIENT_TRAITS.contains(&t.as_str()))
            .map(|(s, t)| (s.as_str(), t.as_str()))
            .collect();
        for ty in &surface.types {
            for m in &ty.methods {
                let found = param_traits(&m.sig, &traits);
                accepted.extend(found.iter().cloned());
                let client = if CLIENT_TRAITS.contains(&ty.name.as_str()) {
                    Some(ty.name.clone())
                } else if receiver(&m.sig) == Receiver::Static {
                    // A constructor of a client, or a factory returning one.
                    client_of_struct.get(ty.name.as_str()).map(|c| (*c).to_string()).or_else(|| {
                        CLIENT_TRAITS
                            .iter()
                            .find(|c| matches!(&m.sig.output, syn::ReturnType::Type(_, t) if mentions(t, c)))
                            .map(|c| (*c).to_string())
                    })
                } else {
                    None
                };
                if let Some(client) = client {
                    client_accepts.entry(client).or_default().extend(found);
                }
            }
        }

        // A trait a public enum's variant carries
        // (`MetricValueProvider::Gauge(Box<dyn Gauge>)`): the variant's
        // constructor accepts an implementation.
        for ty in &surface.types {
            let Kind::Enum { data, .. } = &ty.kind else { continue };
            for (_, fty) in data.iter().flat_map(|v| &v.fields) {
                let mut names = BTreeSet::new();
                collect_bound_traits(fty, &BTreeMap::new(), &mut names);
                accepted.extend(names.into_iter().filter(|n| traits.contains_key(n.as_str())));
            }
        }

        // A struct a public enum's data variant wraps
        // (`TopicCollection::TopicIds(TopicIdCollection)`) has a handle only
        // when C can come to hold one: a static of its own builds it, or a
        // public signature anywhere names it — as a parameter, a return, or a
        // type inside one such as `KafkaFuture<T>`. Otherwise its constructor
        // is private as Java's is and C cannot downcast the enum handle, so, as
        // for an interface nothing hands out, neither its handle nor its
        // getters are expected. `Error`'s payloads are not wrapped in this
        // sense: C reaches them through the `kafka_common_Error_<class>` views.
        let wrapped: BTreeSet<String> = surface
            .types
            .iter()
            .filter(|t| error_prefix.as_deref() != Some(t.prefix.as_str()))
            .filter_map(|t| match &t.kind {
                Kind::Enum { data, .. } => Some(data),
                _ => None,
            })
            .flat_map(|data| data.iter().flat_map(|v| &v.fields))
            .filter_map(|(_, fty)| type_ident(fty))
            .collect();
        let named: BTreeSet<String> = surface
            .types
            .iter()
            .flat_map(|t| &t.methods)
            .filter(|m| !mentions_any(&m.sig, NO_C_TYPE))
            .flat_map(|m| signature_types(&m.sig))
            .flat_map(|ty| idents(&ty))
            .collect();
        let obtainable = |t: &RustType| {
            !wrapped.contains(&t.name)
                || named.contains(&t.name)
                || t.methods
                    .iter()
                    .any(|m| receiver(&m.sig) == Receiver::Static && returns_type(&m.sig, &t.name))
        };
        let struct_handle = |t: &RustType| (t.needs_handle() && obtainable(t)) || referenced.contains(&t.prefix);

        // The traits some public struct with a handle implements: its
        // `__as_<Trait>` view builds an instance.
        let implemented: BTreeSet<&str> = surface
            .impls
            .iter()
            .filter(|(s, _)| {
                surface
                    .types
                    .iter()
                    .any(|t| &t.name == s && !matches!(t.kind, Kind::Trait { .. }) && struct_handle(t))
            })
            .map(|(_, t)| t.as_str())
            .collect();
        let handles: BTreeSet<&str> = surface
            .types
            .iter()
            .filter(|t| match &t.kind {
                // An interface no public method accepts or returns and no
                // public struct implements has no instance C could hold
                // (`ClusterResourceListener`): neither handle nor invokers.
                // A client trait is what C holds, whatever builds it.
                Kind::Trait { .. } => {
                    CLIENT_TRAITS.contains(&t.name.as_str())
                        || accepted.contains(&t.name)
                        || referenced.contains(&t.prefix)
                        || implemented.contains(t.name.as_str())
                },
                _ => struct_handle(t),
            })
            .map(|t| t.prefix.as_str())
            .collect();

        for ty in &surface.types {
            let has_handle = handles.contains(ty.prefix.as_str());
            let prefix = &ty.prefix;
            let file = ty.file.as_str();
            let mapper_for = |sig: &syn::Signature| Mapper {
                by_name: &by_name,
                aliases: &surface.aliases,
                error_types: &surface.error_types,
                owner: prefix,
                owner_name: &ty.name,
                generics: generics_in_scope(&ty.generics, sig),
            };

            if matches!(ty.kind, Kind::Trait { .. }) && !has_handle {
                continue;
            }
            if has_handle {
                out.add(format!("{prefix}_t"), Shape::Opaque, file);
            }
            // Java's `toString()`: `Display` on the Rust side, an owned string
            // in C.
            if has_handle && surface.display.contains(&ty.name) && !matches!(ty.kind, Kind::Trait { .. }) {
                out.add(
                    format!("{prefix}_to_string"),
                    Shape::Fn(Sig {
                        params: vec![Param::new("self", format!("*const {prefix}_t"))],
                        ret: Some(CType::Str { owned: true }.render()),
                    }),
                    file,
                );
            }
            let owned_handle = match &ty.kind {
                Kind::Trait { .. } => {
                    accepted.contains(&ty.name)
                        || surface
                            .types
                            .iter()
                            .flat_map(|t| &t.methods)
                            .any(|m| returns_owned_trait(&m.sig, &ty.name))
                },
                Kind::Enum { unit, data } if !unit.is_empty() => !data.is_empty(),
                _ => has_handle,
            };
            if owned_handle {
                out.add(
                    format!("{prefix}_destroy"),
                    Shape::Fn(Sig { params: vec![Param::new("self", format!("*mut {prefix}_t"))], ret: None }),
                    file,
                );
            }

            if let Kind::Enum { unit, data } = &ty.kind {
                // Not the error enum: C builds it through the
                // `kafka_common_Error_<class>` factories and classifies it
                // with the predicates (CLAUDE.md §12.4), never by variant.
                let is_error = error_prefix.as_deref() == Some(prefix.as_str());
                if has_handle && !is_error {
                    let variants: Vec<String> = unit
                        .iter()
                        .chain(data.iter().map(|v| &v.name))
                        .map(|v| enumerator(prefix, v))
                        .collect();
                    out.add(format!("{prefix}_e"), Shape::CEnum(variants), file);
                    out.add(
                        format!("{prefix}__enum"),
                        Shape::Fn(Sig {
                            params: vec![Param::new("self", format!("*const {prefix}_t"))],
                            ret: Some(format!("{prefix}_e")),
                        }),
                        file,
                    );
                }
                for v in unit {
                    out.add(
                        value_fn(prefix, v),
                        Shape::Fn(Sig { params: Vec::new(), ret: Some(format!("*const {prefix}_t")) }),
                        file,
                    );
                }
                // A variant carrying data is built from its fields and owned
                // (§4 rule 2); the Java static factory, when there is one, is
                // an ordinary method beside it.
                if has_handle && !is_error {
                    for v in data {
                        // A field of a type C cannot hold (no handle, above:
                        // `TopicCollection::TopicIds(TopicIdCollection)`,
                        // `OffsetSpec::Timestamp(TimestampSpec)`) leaves the
                        // variant without a constructor; the enum's Java
                        // static factory (`of_topic_ids`, `for_timestamp`) is
                        // its only builder, as §4 says for a value carrying
                        // data.
                        let unholdable = v.fields.iter().any(|(_, fty)| {
                            type_ident(fty).and_then(|n| by_name.get(&n)).is_some_and(|types| {
                                types
                                    .iter()
                                    .any(|(p, class)| *class != TypeClass::Trait && !handles.contains(p.as_str()))
                            })
                        });
                        if unholdable {
                            continue;
                        }
                        let mapper = Mapper {
                            by_name: &by_name,
                            aliases: &surface.aliases,
                            error_types: &surface.error_types,
                            owner: prefix,
                            owner_name: &ty.name,
                            generics: ty.generics.iter().map(|g| (g.clone(), Vec::new())).collect(),
                        };
                        let name = format!("{prefix}_{}", java::snake_case(&v.name));
                        let mut params = Vec::new();
                        let mut unmapped = Vec::new();
                        for (fname, fty) in &v.fields {
                            match map_param(&mapper, fname, fty) {
                                Ok(c) => params.extend(c),
                                Err(why) => unmapped.push(format!("field `{fname}`: {why}")),
                            }
                        }
                        if unmapped.is_empty() {
                            out.add(name, Shape::Fn(Sig { params, ret: Some(format!("*mut {prefix}_t")) }), file);
                        } else {
                            out.findings.push(Finding {
                                kind: "unmapped",
                                symbol: name.clone(),
                                file: file.to_string(),
                                detail: format!("the C shape cannot be derived: {}", unmapped.join("; ")),
                            });
                            out.add(name, Shape::Unknown, file);
                        }
                    }
                }
            }

            // `&mut self`, or `self` by value, is `*mut` — except on a unit
            // enum, whose by-value `self` (`TimestampType::id(self)`) only reads
            // the borrowed singleton.
            let singleton = ty.class() == TypeClass::UnitEnum;
            let self_mutable = |recv: Receiver| recv == Receiver::Mut && !singleton;
            for m in &ty.methods {
                if mentions_any(&m.sig, NO_C_TYPE) {
                    continue;
                }
                let recv = receiver(&m.sig);
                // No handle, no instance to call a method on: a wrapped
                // struct's getters (`TopicIdCollection::topic_ids`) stay on
                // the Rust side; its statics, if any, are still expected.
                if !has_handle && recv != Receiver::Static {
                    continue;
                }
                let mapper = mapper_for(&m.sig);
                let self_param = (recv != Receiver::Static).then(|| {
                    Param::new(
                        "self",
                        CType::Handle { prefix: prefix.clone(), mutable: self_mutable(recv) }.render(),
                    )
                });
                out.origin = Some(COrigin {
                    rust: format!("{}::{}", ty.name, m.name),
                    markers: m.markers.clone(),
                    rust_only: m.rust_only,
                });
                // An interface C implements waits on the implementation's own
                // method, so its invokers take no cancellation token.
                let cancellable = !(matches!(ty.kind, Kind::Trait { .. }) && accepted.contains(&ty.name));
                expect_method(&mut out, &mapper, prefix, m, self_param, cancellable, file);
                out.origin = None;
            }

            if let Kind::Trait { .. } = &ty.kind {
                if accepted.contains(&ty.name) {
                    expect_interface(&mut out, &mapper_for, prefix, &ty.methods, file);
                }
                if CLIENT_TRAITS.contains(&ty.name.as_str()) {
                    let self_ty = format!("*const {prefix}_t");
                    for convention in ["__execute_callbacks", "__pending_callbacks"] {
                        out.add(
                            format!("{prefix}{convention}"),
                            Shape::Fn(Sig {
                                params: vec![Param::new("self", self_ty.clone())],
                                ret: Some("i32".to_string()),
                            }),
                            file,
                        );
                    }
                    let notify = format!("{prefix}_callbacks_notify_fn_t");
                    out.add(
                        notify.clone(),
                        Shape::FnPtr {
                            sig: Sig { params: vec![Param::new("opaque", "*mut c_void".to_string())], ret: None },
                        },
                        file,
                    );
                    out.add(
                        format!("{prefix}__set_callbacks_notify"),
                        Shape::Fn(Sig {
                            params: vec![
                                Param::new("self", self_ty.clone()),
                                Param::new("notify", notify),
                                Param::new("opaque", "*mut c_void".to_string()),
                            ],
                            ret: None,
                        }),
                        file,
                    );
                    let async_interface = client_accepts
                        .get(&ty.name)
                        .into_iter()
                        .flatten()
                        .filter_map(|t| traits.get(t.as_str()))
                        .any(|t| t.methods.iter().any(|m| async_output(&m.sig).is_some()));
                    let reports = REPORTED_INTERFACES.iter().any(|r| r.reported_by == ty.name);
                    if async_interface || reports {
                        out.add(
                            format!("{prefix}__set_callback_result"),
                            Shape::Fn(Sig {
                                params: vec![
                                    Param::new("self", self_ty),
                                    Param::new("callback_id", "i64".to_string()),
                                    Param::new("result", "*mut c_void".to_string()),
                                    Param::new("error", "*mut kafka_common_Error_t".to_string()),
                                ],
                                ret: None,
                            }),
                            file,
                        );
                    }
                }
            }
        }

        // `__as_<Trait>` views.
        for (struct_name, trait_name) in &surface.impls {
            let Some(s) = surface
                .types
                .iter()
                .find(|t| &t.name == struct_name && !matches!(t.kind, Kind::Trait { .. }))
            else {
                continue;
            };
            let Some(t) = traits.get(trait_name.as_str()) else {
                continue;
            };
            if !handles.contains(s.prefix.as_str()) || !handles.contains(t.prefix.as_str()) {
                continue;
            }
            let Kind::Trait { mutable } = t.kind else { continue };
            let name = format!("{}__as_{trait_name}", s.prefix);
            let self_mutable = mutable && !CONST_SELF_VIEWS.contains(&name.as_str());
            out.add(
                name,
                Shape::Fn(Sig {
                    params: vec![Param::new(
                        "self",
                        CType::Handle { prefix: s.prefix.clone(), mutable: self_mutable }.render(),
                    )],
                    ret: Some(CType::Handle { prefix: t.prefix.clone(), mutable }.render()),
                }),
                &s.file,
            );
        }

        // The payload view of every `Error` variant whose payload has a handle.
        for payload in &surface.error_payloads {
            let Some(p) = surface.types.iter().find(|t| &t.name == payload) else {
                continue;
            };
            if !handles.contains(p.prefix.as_str()) || payload == "Error" {
                continue;
            }
            // `kafka_common_Error_<class>` without the `Error` suffix
            // (`kafka_common_Error_resource_not_found`, CLAUDE.md §4) — unless
            // the `Error` constructor of that class already owns the name
            // (`kafka_common_Error_topic_authorization` builds one), in which
            // case the view keeps the suffix.
            let base = payload.strip_suffix("Error").filter(|b| !b.is_empty()).unwrap_or(payload);
            let mut view = format!("kafka_common_Error_{}", java::snake_case(base));
            if out.items.contains_key(&view) {
                view = format!("kafka_common_Error_{}", java::snake_case(payload));
            }
            out.add(
                view,
                Shape::Fn(Sig {
                    params: vec![Param::new("error", format!("*const {ERROR_HANDLE}"))],
                    ret: Some(format!("*const {}_t", p.prefix)),
                }),
                &p.file,
            );
        }
        out
    }
}

/// The public Rust surface the C one must mirror.
#[derive(Default)]
struct Surface {
    types: Vec<RustType>,
    /// The type aliases: their type parameters and target.
    aliases: BTreeMap<String, (BTreeSet<String>, syn::Type)>,
    /// The error payload types defined by the error macros.
    error_types: BTreeSet<String>,
    /// `(struct, trait)` of every `impl Trait for Struct` between public types.
    impls: BTreeSet<(String, String)>,
    /// The public types implementing `Display` (Java's `toString`).
    display: BTreeSet<String>,
    /// The payload types of `Error`'s variants.
    error_payloads: BTreeSet<String>,
}

/// The names of `generics`' type parameters.
fn type_params(generics: &syn::Generics) -> BTreeSet<String> {
    generics
        .params
        .iter()
        .filter_map(|p| match p {
            syn::GenericParam::Type(t) => Some(t.ident.to_string()),
            _ => None,
        })
        .collect()
}

/// The type parameters in scope for `sig` of a type with `owner_generics`:
/// the owner's (unbounded, plain generic arguments) and the method's own,
/// each with its bounds from the parameter list and the `where` clause.
fn generics_in_scope(
    owner_generics: &BTreeSet<String>,
    sig: &syn::Signature,
) -> BTreeMap<String, Vec<syn::TypeParamBound>> {
    let mut out: BTreeMap<String, Vec<syn::TypeParamBound>> =
        owner_generics.iter().map(|g| (g.clone(), Vec::new())).collect();
    for p in &sig.generics.params {
        if let syn::GenericParam::Type(t) = p {
            out.insert(t.ident.to_string(), t.bounds.iter().cloned().collect());
        }
    }
    if let Some(w) = &sig.generics.where_clause {
        for pred in &w.predicates {
            let syn::WherePredicate::Type(pt) = pred else { continue };
            let syn::Type::Path(p) = &pt.bounded_ty else { continue };
            let Some(ident) = p.path.get_ident() else { continue };
            if let Some(bounds) = out.get_mut(&ident.to_string()) {
                bounds.extend(pt.bounds.iter().cloned());
            }
        }
    }
    out
}

/// The trait names among `bounds`.
fn trait_bound_names<'a>(bounds: impl IntoIterator<Item = &'a syn::TypeParamBound>) -> Vec<String> {
    bounds
        .into_iter()
        .filter_map(|b| match b {
            syn::TypeParamBound::Trait(tb) => tb.path.segments.last().map(|s| s.ident.to_string()),
            _ => None,
        })
        .collect()
}

/// The traits type parameter `param` of `generics` is bounded by, from its
/// declaration and the `where` clause.
fn bound_trait_names(generics: &syn::Generics, param: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for p in &generics.params {
        if let syn::GenericParam::Type(t) = p {
            if t.ident == param {
                out.extend(trait_bound_names(&t.bounds));
            }
        }
    }
    if let Some(w) = &generics.where_clause {
        for pred in &w.predicates {
            if let syn::WherePredicate::Type(pt) = pred {
                if is_ident(&pt.bounded_ty, param) {
                    out.extend(trait_bound_names(&pt.bounds));
                }
            }
        }
    }
    out
}

/// Whether some type parameter of `generics` is a closure (`F: Fn(..)`).
fn has_closure_bound(generics: &syn::Generics) -> bool {
    type_params(generics).iter().any(|p| {
        bound_trait_names(generics, p)
            .iter()
            .any(|b| matches!(b.as_str(), "Fn" | "FnMut" | "FnOnce"))
    })
}

/// The methods of trait `t`, those of its public supertraits first in
/// declaration order, each name once: Java inherits interface methods, so
/// the C interface of `MeasurableStat: Stat + Measurable` lists `record`
/// and `measure`.
fn trait_methods(
    t: &syn::ItemTrait,
    traits: &BTreeMap<String, &syn::ItemTrait>,
    seen: &mut BTreeSet<String>,
) -> Vec<RustMethod> {
    let mut out = Vec::new();
    for name in trait_bound_names(&t.supertraits) {
        if let Some(sup) = traits.get(&name) {
            out.extend(trait_methods(sup, traits, seen));
        }
    }
    for it in &t.items {
        let syn::TraitItem::Fn(f) = it else { continue };
        if requires_sized(&f.sig.generics) || is_hidden(&f.attrs) || !seen.insert(f.sig.ident.unraw().to_string()) {
            continue;
        }
        out.push(RustMethod {
            name: f.sig.ident.unraw().to_string(),
            sig: f.sig.clone(),
            has_default: f.default.is_some(),
            markers: java_markers(&f.attrs),
            rust_only: has_tag(&f.attrs, RUST_ONLY),
        });
    }
    out
}

/// Whether `generics` has a `where Self: Sized` bound.
fn requires_sized(generics: &syn::Generics) -> bool {
    super::requires_sized(generics)
}

fn is_hidden(attrs: &[syn::Attribute]) -> bool {
    attrs
        .iter()
        .any(|a| a.path().is_ident("doc") && a.meta.to_token_stream().to_string().contains("hidden"))
}

/// Whether `sig` names any of `names` in a parameter or the return type.
fn mentions_any(sig: &syn::Signature, names: &[&str]) -> bool {
    signature_types(sig).any(|t| names.iter().any(|n| mentions(&t, n)))
}

/// The parameter types and the return type of `sig`, the receiver aside.
fn signature_types(sig: &syn::Signature) -> impl Iterator<Item = syn::Type> + '_ {
    let types = sig.inputs.iter().filter_map(|a| match a {
        syn::FnArg::Typed(pt) => Some((*pt.ty).clone()),
        syn::FnArg::Receiver(_) => None,
    });
    let ret = match &sig.output {
        syn::ReturnType::Type(_, t) => Some((**t).clone()),
        syn::ReturnType::Default => None,
    };
    types.chain(ret)
}

/// Every identifier in `ty`'s tokens: what [`mentions`] tests one name against.
fn idents(ty: &syn::Type) -> Vec<String> {
    ty.to_token_stream()
        .to_string()
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|tok| !tok.is_empty())
        .map(str::to_string)
        .collect()
}

/// Whether `sig` returns `name` or `Self`, possibly inside another type
/// (`Result<Self, Error>`).
fn returns_type(sig: &syn::Signature, name: &str) -> bool {
    matches!(&sig.output, syn::ReturnType::Type(_, ty) if mentions(ty, "Self") || mentions(ty, name))
}

/// The `pub fn`s of the inherent impls of `name` among `items`, test and
/// hidden ones excluded.
fn inherent_methods(items: &[syn::Item], name: &str) -> Vec<RustMethod> {
    let mut out = Vec::new();
    for item in items {
        let syn::Item::Impl(i) = item else { continue };
        if i.trait_.is_some() || type_ident(&i.self_ty).as_deref() != Some(name) {
            continue;
        }
        for it in &i.items {
            let syn::ImplItem::Fn(f) = it else { continue };
            if !matches!(f.vis, syn::Visibility::Public(_)) || is_cfg_test(&f.attrs) || is_hidden(&f.attrs) {
                continue;
            }
            out.push(RustMethod {
                name: f.sig.ident.unraw().to_string(),
                sig: f.sig.clone(),
                has_default: false,
                markers: java_markers(&f.attrs),
                rust_only: has_tag(&f.attrs, RUST_ONLY),
            });
        }
    }
    out
}

/// The public traits `sig`'s parameters accept an implementation of:
/// `Box<dyn T>`, `Arc<dyn T>`, `&dyn T`, `impl T`, or a type parameter
/// bounded by `T`.
fn param_traits(sig: &syn::Signature, traits: &BTreeMap<&str, &RustType>) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let generics = generics_in_scope(&BTreeSet::new(), sig);
    let mut visit = |ty: &syn::Type| {
        let mut names = BTreeSet::new();
        collect_bound_traits(ty, &generics, &mut names);
        // `dyn DynSerializer<K>` accepts a `Serializer`: the companion is left
        // out of the surface and C implements the base trait's interface.
        let names = names.into_iter().map(|n| match n.strip_prefix("Dyn") {
            Some(base) if !traits.contains_key(n.as_str()) => base.to_string(),
            _ => n,
        });
        out.extend(names.filter(|n| traits.contains_key(n.as_str())));
    };
    for arg in &sig.inputs {
        if let syn::FnArg::Typed(pt) = arg {
            visit(&pt.ty);
        }
    }
    out
}

/// The trait names `ty` mentions as `dyn T`, `impl T`, or through a bounded
/// type parameter.
fn collect_bound_traits(
    ty: &syn::Type,
    generics: &BTreeMap<String, Vec<syn::TypeParamBound>>,
    out: &mut BTreeSet<String>,
) {
    let bounds_of = |bounds: &mut dyn Iterator<Item = &syn::TypeParamBound>, out: &mut BTreeSet<String>| {
        for b in bounds {
            if let syn::TypeParamBound::Trait(tb) = b {
                if let Some(last) = tb.path.segments.last() {
                    out.insert(last.ident.to_string());
                }
            }
        }
    };
    match ty {
        syn::Type::Reference(r) => collect_bound_traits(&r.elem, generics, out),
        syn::Type::Paren(p) => collect_bound_traits(&p.elem, generics, out),
        syn::Type::ImplTrait(it) => bounds_of(&mut it.bounds.iter(), out),
        syn::Type::TraitObject(to) => bounds_of(&mut to.bounds.iter(), out),
        syn::Type::Path(p) => {
            if let Some(ident) = p.path.get_ident() {
                if let Some(bounds) = generics.get(&ident.to_string()) {
                    bounds_of(&mut bounds.iter(), out);
                }
            }
            for seg in &p.path.segments {
                for arg in type_args(&seg.arguments) {
                    collect_bound_traits(&arg, generics, out);
                }
            }
        },
        _ => {},
    }
}

/// Whether `sig` returns an owned implementation of trait `name`
/// (`Box<dyn T>`, `Arc<dyn T>`, possibly inside a `Result`). The name must
/// end there: `Arc<dyn ConsumerGroupMetadata>` is not an owned `Consumer`.
fn returns_owned_trait(sig: &syn::Signature, name: &str) -> bool {
    let syn::ReturnType::Type(_, ty) = &sig.output else {
        return false;
    };
    let text = ty.to_token_stream().to_string().replace(' ', "");
    ["Box", "Arc"].iter().any(|wrapper| {
        let needle = format!("{wrapper}<dyn{name}");
        text.match_indices(&needle).any(|(at, _)| {
            !text[at + needle.len()..]
                .chars()
                .next()
                .is_some_and(|c| c.is_alphanumeric() || c == '_')
        })
    })
}

/// Adds the expected C functions of method `m` of the type with `prefix`:
/// the blocking form, and for an async method its `_cb` twin and `_cb_t`.
///
/// A blocking form with a `_cb` twin, and the twin, take the
/// `cancellation_token` ([`Param::cancellation_token`]) when `cancellable`:
/// the blocking form before `out_err` (last without one), the twin before
/// `cb`. An invoker of an interface C implements is not cancellable.
fn expect_method(
    out: &mut Expectations,
    mapper: &Mapper<'_>,
    prefix: &str,
    m: &RustMethod,
    self_param: Option<Param>,
    cancellable: bool,
    file: &str,
) {
    let name = format!("{prefix}_{}", m.name);
    let (is_async, output) = method_output(&m.sig, mapper);
    // A reported interface's invoker waits for the report, as an async
    // method waits for its result.
    // A queued twin of a sync method ([`C_ONLY_DRAINING_CB_TWINS`]) is
    // shaped as an async method's.
    let is_async = is_async || is_reported(prefix) || C_ONLY_DRAINING_CB_TWINS.contains(&format!("{name}_cb").as_str());
    // A blocking function: one with a `_cb` twin.
    let takes_token = cancellable && is_async;

    let mut params: Vec<Param> = self_param.into_iter().collect();
    let mut unmapped: Vec<String> = Vec::new();
    for arg in &m.sig.inputs {
        let syn::FnArg::Typed(pt) = arg else { continue };
        let pname = param_name(pt);
        match map_param(mapper, &pname, &pt.ty) {
            Ok(c) => params.extend(c),
            Err(why) => unmapped.push(format!("parameter `{pname}`: {why}")),
        }
    }
    let output = match output {
        Ok(o) => Some(o),
        Err(why) => {
            unmapped.push(format!("return type: {why}"));
            None
        },
    };
    // The value the method yields, mapped as an output.
    let value: Option<Result<CType, String>> = match &output {
        Some(Output::Value(t)) | Some(Output::Fallible(Some(t))) => Some(mapper.map_type(t, Dir::Out)),
        _ => None,
    };
    if let Some(Err(why)) = &value {
        unmapped.push(format!("return type: {why}"));
    }

    if !unmapped.is_empty() {
        out.findings.push(Finding {
            kind: "unmapped",
            symbol: name.clone(),
            file: file.to_string(),
            detail: format!("the C shape cannot be derived: {}", unmapped.join("; ")),
        });
        out.add(name.clone(), Shape::Unknown, file);
        if is_async {
            out.add(format!("{name}_cb"), Shape::Unknown, file);
            out.add(format!("{name}_cb_t"), Shape::Unknown, file);
        }
        return;
    }
    let value = value.and_then(Result::ok);
    let output = output.unwrap_or(Output::Unit);

    let mut blocking = Sig { params: params.clone(), ret: None };
    // Fallible in C only: a guarded read, or a method reporting a C callback's error.
    let guarded_read = C_GUARDED_READS.contains(&name.as_str()) || C_CALLBACK_RUNNERS.contains(&name.as_str());
    // A listed `Option<i64>` keeps its presence apart from its value
    // ([`C_PRESENCE_FLAG_OPTIONALS`]).
    let presence_flag = match &output {
        Output::Value(t) | Output::Fallible(Some(t)) if is_option(t) => C_PRESENCE_FLAG_OPTIONALS
            .iter()
            .find(|(f, _)| *f == name)
            .map(|(_, value_name)| *value_name),
        _ => None,
    };
    match (&output, &value, presence_flag) {
        (_, Some(v), Some(value_name)) => {
            blocking
                .params
                .push(Param::new(&format!("out_{value_name}"), format!("*mut {}", v.render())));
            if matches!(output, Output::Fallible(_)) || guarded_read {
                blocking.params.push(Param::out_err());
            }
            blocking.ret = Some("i8".to_string());
        },
        (Output::Value(_), Some(v), _) if guarded_read => {
            blocking.params.push(Param::out_err());
            blocking.ret = Some(v.render());
        },
        (Output::Fallible(_), v, _) => {
            blocking.params.push(Param::out_err());
            blocking.ret = v.as_ref().map(CType::render);
        },
        (Output::Value(_), Some(v), _) => blocking.ret = Some(v.render()),
        _ => {},
    }
    if takes_token {
        let at = match blocking.params.last() {
            Some(last) if last.required_name == Some("out_err") => blocking.params.len() - 1,
            _ => blocking.params.len(),
        };
        blocking.params.insert(at, Param::cancellation_token());
    }
    if let Some((_, hook)) = C_RELEASE_HOOKS.iter().find(|(f, _)| *f == name) {
        blocking.params.push(Param::new("release", (*hook).to_string()));
        let sig = Sig { params: vec![Param::new("opaque", "*mut c_void".to_string())], ret: None };
        out.add((*hook).to_string(), Shape::FnPtr { sig }, file);
    }
    out.add(name.clone(), Shape::Fn(blocking), file);

    if is_async {
        let cb_t = format!("{name}_cb_t");
        let mut cb_params = params;
        if takes_token {
            cb_params.push(Param::cancellation_token());
        }
        cb_params.push(Param::new("cb", cb_t.clone()));
        cb_params.push(Param::new("opaque", "*mut c_void".to_string()));
        out.add(format!("{name}_cb"), Shape::Fn(Sig { params: cb_params, ret: None }), file);
        let mut typedef = Sig::default();
        if let (Some(value_name), Some(v)) = (presence_flag, &value) {
            typedef.params.push(Param::new("present", "i8".to_string()));
            typedef.params.push(Param::new(value_name, v.render()));
        } else if let Some(v) = &value {
            typedef.params.push(Param::new("value", v.render()));
        }
        if matches!(output, Output::Fallible(_)) {
            typedef.params.push(Param::new("error", CType::error()));
        }
        typedef.params.push(Param::new("opaque", "*mut c_void".to_string()));
        out.add(cb_t, Shape::FnPtr { sig: typedef }, file);
    }
}

/// Adds the C interface of an accepted trait: `_new` and one `_fn_t` per
/// method (CLAUDE.md §4 rule 3). An async-only interface
/// ([`ASYNC_ONLY_INTERFACES`]) has instead `_new_async` taking one
/// reported-form `_async_fn_t` per method, async in Rust or not,
/// `__is_async` and `__set_callback_result`; an interface with both forms
/// ([`SYNC_AND_ASYNC_INTERFACES`]) has both constructors and both typedefs.
fn expect_interface<'a>(
    out: &mut Expectations,
    mapper_for: &dyn Fn(&syn::Signature) -> Mapper<'a>,
    prefix: &str,
    methods: &[RustMethod],
    file: &str,
) {
    let async_only = is_async_only(prefix);
    let both_forms = is_sync_and_async(prefix);
    let mut new_params = vec![Param::new("self", "*mut c_void".to_string())];
    let mut new_async_params = new_params.clone();
    for m in methods {
        let fn_t = format!("{prefix}_{}_fn_t", m.name);
        let async_fn_t = format!("{prefix}_{}_async_fn_t", m.name);
        new_params.push(Param::new(
            &m.name,
            CType::FnPtr { name: fn_t.clone(), nullable: m.has_default }.render(),
        ));
        new_async_params.push(Param::new(
            &m.name,
            CType::FnPtr { name: async_fn_t.clone(), nullable: m.has_default }.render(),
        ));

        let mapper = mapper_for(&m.sig);
        let (is_async, output) = method_output(&m.sig, &mapper);
        let mut params = vec![Param::new("self", "*mut c_void".to_string())];
        let mut failed = false;
        for arg in &m.sig.inputs {
            let syn::FnArg::Typed(pt) = arg else { continue };
            match map_param(&mapper, &param_name(pt), &pt.ty) {
                Ok(c) => params.extend(c),
                Err(_) => failed = true,
            }
        }
        let value = match &output {
            Ok(Output::Value(t)) | Ok(Output::Fallible(Some(t))) => match mapper.map_type(t, Dir::Out) {
                Ok(c) => Some(c),
                Err(_) => {
                    failed = true;
                    None
                },
            },
            Ok(_) => None,
            Err(_) => {
                failed = true;
                None
            },
        };
        if failed {
            // Reported once, on the invoker, by `expect_method`.
            out.add(if async_only { async_fn_t } else { fn_t }, Shape::Unknown, file);
            continue;
        }
        // The synchronous form: the value returned, the error stored in `out_err`.
        let mut sync_sig = Sig { params: params.clone(), ret: None };
        match (&output, &value) {
            (Ok(Output::Fallible(_)), v) => {
                sync_sig.params.push(Param::out_err());
                sync_sig.ret = v.as_ref().map(CType::render);
            },
            (Ok(Output::Value(_)), Some(v)) => sync_sig.ret = Some(v.render()),
            _ => {},
        }
        // The reported form: the result reported through `__set_callback_result`,
        // after the token of the call that triggered the method (CLAUDE.md §4,
        // cancellation token).
        let mut reported_sig = Sig { params: params.clone(), ret: None };
        reported_sig.params.push(Param::cancellation_token());
        reported_sig.params.push(Param::new("callback_id", "i64".to_string()));
        if async_only {
            out.add(async_fn_t, Shape::FnPtr { sig: reported_sig }, file);
        } else if both_forms {
            // A synchronous C implementation reports Java's method throwing through `out_err`,
            // as the queued form reports it through `__set_callback_result`: also when the Rust
            // method returns no `Result` (`Callback::on_completion`).
            if !matches!(output, Ok(Output::Fallible(_))) {
                sync_sig.params.push(Param::out_err());
            }
            // Run by no call: no token.
            let mut queued_sig = Sig { params, ret: None };
            queued_sig.params.push(Param::new("callback_id", "i64".to_string()));
            out.add(fn_t, Shape::FnPtr { sig: sync_sig }, file);
            out.add(async_fn_t, Shape::FnPtr { sig: queued_sig }, file);
        } else if is_async || is_reported(prefix) {
            out.add(fn_t, Shape::FnPtr { sig: reported_sig }, file);
        } else {
            out.add(fn_t, Shape::FnPtr { sig: sync_sig }, file);
        }
    }
    let handle = format!("*mut {prefix}_t");
    if both_forms {
        out.add(
            format!("{prefix}_new"),
            Shape::Fn(Sig { params: new_params, ret: Some(handle.clone()) }),
            file,
        );
        out.add(
            format!("{prefix}_new_async"),
            Shape::Fn(Sig { params: new_async_params, ret: Some(handle) }),
            file,
        );
        if !is_reported(prefix) {
            out.add(
                format!("{prefix}__set_callback_result"),
                Shape::Fn(Sig {
                    params: vec![
                        Param::new("callback_id", "i64".to_string()),
                        Param::new("result", "*mut c_void".to_string()),
                        Param::new("error", "*mut kafka_common_Error_t".to_string()),
                    ],
                    ret: None,
                }),
                file,
            );
        }
    } else if !async_only {
        out.add(
            format!("{prefix}_new"),
            Shape::Fn(Sig { params: new_params, ret: Some(handle) }),
            file,
        );
    } else {
        out.add(
            format!("{prefix}_new_async"),
            Shape::Fn(Sig { params: new_async_params, ret: Some(handle) }),
            file,
        );
        let self_param = || Param::new("self", format!("*const {prefix}_t"));
        out.add(
            format!("{prefix}__is_async"),
            Shape::Fn(Sig { params: vec![self_param()], ret: Some("i8".to_string()) }),
            file,
        );
        out.add(
            format!("{prefix}__set_callback_result"),
            Shape::Fn(Sig {
                params: vec![
                    self_param(),
                    Param::new("callback_id", "i64".to_string()),
                    Param::new("result", "*mut c_void".to_string()),
                    Param::new("error", "*mut kafka_common_Error_t".to_string()),
                ],
                ret: None,
            }),
            file,
        );
    }
}

// ---------------------------------------------------------------------------
// The C surface
// ---------------------------------------------------------------------------

/// The `ffi` module's exports: its `#[no_mangle]` functions and its `pub`
/// `kafka_*` types.
#[derive(Default)]
struct CSurface {
    fns: BTreeMap<String, CFn>,
    types: BTreeMap<String, CItem>,
}

struct CFn {
    file: String,
    sig: syn::Signature,
    rust_only: bool,
}

struct CItem {
    file: String,
    item: syn::Item,
    rust_only: bool,
}

impl CSurface {
    fn load(krate: &Crate) -> Self {
        let mut out = CSurface::default();
        for (path, module) in &krate.modules {
            if path.first().is_none_or(|m| m != "ffi") {
                continue;
            }
            let file = module.file.display().to_string();
            for item in &module.items {
                match item {
                    syn::Item::Fn(f) if is_no_mangle(&f.attrs) => {
                        out.fns.insert(
                            f.sig.ident.unraw().to_string(),
                            CFn { file: file.clone(), sig: f.sig.clone(), rust_only: has_tag(&f.attrs, RUST_ONLY) },
                        );
                    },
                    syn::Item::Struct(syn::ItemStruct { vis, ident, attrs, .. })
                    | syn::Item::Enum(syn::ItemEnum { vis, ident, attrs, .. })
                    | syn::Item::Type(syn::ItemType { vis, ident, attrs, .. })
                    | syn::Item::Union(syn::ItemUnion { vis, ident, attrs, .. })
                        if matches!(vis, syn::Visibility::Public(_)) && ident.to_string().starts_with("kafka_") =>
                    {
                        out.types.insert(
                            ident.to_string(),
                            CItem { file: file.clone(), item: item.clone(), rust_only: has_tag(attrs, RUST_ONLY) },
                        );
                    },
                    _ => {},
                }
            }
        }
        out
    }

    /// The prefixes of the package-less `rust-only` C types (`kafka_List_t`),
    /// which stand for JDK types and own their functions (CLAUDE.md §4 rule 6).
    fn c_only_prefixes(&self) -> BTreeSet<String> {
        self.types
            .iter()
            .filter(|(_, item)| item.rust_only)
            .filter_map(|(name, _)| match ffi_class(name) {
                Some((pkg, class)) if pkg.is_empty() => Some(format!("kafka_{class}")),
                _ => None,
            })
            .collect()
    }
}

/// `fn(name: ty, ..) -> ret` for an FFI function's signature.
fn render_sig(sig: &syn::Signature) -> String {
    let params: Vec<String> = sig
        .inputs
        .iter()
        .map(|arg| match arg {
            syn::FnArg::Typed(pt) => format!("{}: {}", compact(&pt.pat), render_type(&pt.ty)),
            syn::FnArg::Receiver(r) => compact(r),
        })
        .collect();
    match render_return(&sig.output) {
        Some(ret) => format!("fn({}) -> {ret}", params.join(", ")),
        None => format!("fn({})", params.join(", ")),
    }
}

/// `fn(ty, ..) -> ret` for a function-pointer typedef.
fn render_bare_fn(f: &syn::TypeBareFn) -> String {
    let params: Vec<String> = f
        .inputs
        .iter()
        .map(|arg| match &arg.name {
            Some((name, _)) => format!("{name}: {}", render_type(&arg.ty)),
            None => render_type(&arg.ty),
        })
        .collect();
    match render_return(&f.output) {
        Some(ret) => format!("fn({}) -> {ret}", params.join(", ")),
        None => format!("fn({})", params.join(", ")),
    }
}

fn render_return(output: &syn::ReturnType) -> Option<String> {
    match output {
        syn::ReturnType::Default => None,
        syn::ReturnType::Type(_, ty) if is_unit(ty) => None,
        syn::ReturnType::Type(_, ty) => Some(render_type(ty)),
    }
}

/// An FFI type as the expected shapes spell it: the last path segment with
/// its arguments, pointers as `*const X` / `*mut X`.
fn render_type(ty: &syn::Type) -> String {
    match ty {
        syn::Type::Ptr(p) => {
            format!(
                "{} {}",
                if p.mutability.is_some() { "*mut" } else { "*const" },
                render_type(&p.elem)
            )
        },
        syn::Type::Path(p) => {
            let Some(last) = p.path.segments.last() else {
                return compact(ty);
            };
            let args = type_args(&last.arguments);
            if args.is_empty() {
                last.ident.to_string()
            } else {
                format!(
                    "{}<{}>",
                    last.ident,
                    args.iter().map(render_type).collect::<Vec<_>>().join(", ")
                )
            }
        },
        syn::Type::Paren(p) => render_type(&p.elem),
        syn::Type::Group(g) => render_type(&g.elem),
        syn::Type::BareFn(f) => render_bare_fn(f),
        other => compact(other),
    }
}

/// Whether `ty` is an `Option<_>`.
fn is_option(ty: &syn::Type) -> bool {
    matches!(ty, syn::Type::Path(p) if p.path.segments.last().is_some_and(|last| last.ident == "Option"))
}

/// The function-pointer type a typedef declares, `unsafe extern "C" fn(..)`
/// or `Option<unsafe extern "C" fn(..)>`, and whether it is the latter: the
/// nullable form, which cbindgen emits as a plain C function pointer while an
/// `Option<alias>` in a signature it copies into the header verbatim.
fn fn_ptr_decl(ty: &syn::Type) -> Option<(&syn::TypeBareFn, bool)> {
    match ty {
        syn::Type::BareFn(f) => Some((f, false)),
        syn::Type::Path(p) => {
            let last = p.path.segments.last()?;
            if last.ident != "Option" {
                return None;
            }
            let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
                return None;
            };
            match args.args.first()? {
                syn::GenericArgument::Type(syn::Type::BareFn(f)) => Some((f, true)),
                _ => None,
            }
        },
        _ => None,
    }
}

/// How a function-pointer typedef must be declared: always nullable.
fn render_fn_ptr_decl(name: &str, sig: &Sig) -> String {
    format!("type {name} = Option<unsafe extern \"C\" {}>", sig.render())
}

/// Compares the expected surface with the declared one.
fn compare(expected: &BTreeMap<String, Expected>, actual: &CSurface, findings: &mut Vec<Finding>) {
    let c_only = actual.c_only_prefixes();
    let is_c_only = |name: &str| {
        c_only.iter().any(|p| name == p.as_str() || name.starts_with(&format!("{p}_")))
            || C_ONLY_FREE_FUNCTIONS.contains(&name)
            || C_ONLY_ERROR_CODE.contains(&name)
            || C_ONLY_DRAINING_CB_TWINS.contains(&name)
            || C_ONLY_RECORD_OPAQUE.contains(&name)
    };

    for (name, exp) in expected {
        let found = match &exp.shape {
            Shape::Fn(sig) => match actual.fns.get(name) {
                None => None,
                Some(f) => {
                    let got = render_sig(&f.sig);
                    let want = sig.render();
                    let names_ok =
                        sig.params
                            .iter()
                            .zip(f.sig.inputs.iter())
                            .all(|(p, arg)| match (p.required_name, arg) {
                                (Some(required), syn::FnArg::Typed(pt)) => compact(&pt.pat) == required,
                                _ => true,
                            });
                    let types_ok = f.sig.inputs.len() == sig.params.len()
                        && sig.params.iter().zip(f.sig.inputs.iter()).all(|(p, arg)| match arg {
                            syn::FnArg::Typed(pt) => render_type(&pt.ty) == p.ty,
                            syn::FnArg::Receiver(_) => false,
                        })
                        && render_return(&f.sig.output) == sig.ret;
                    if !(types_ok && names_ok) {
                        findings.push(Finding {
                            kind: "shape",
                            symbol: name.clone(),
                            file: f.file.clone(),
                            detail: format!("expected `{want}`, found `{got}`"),
                        });
                    }
                    Some(())
                },
            },
            Shape::Unknown => actual.fns.get(name).map(|_| ()).or_else(|| actual.types.get(name).map(|_| ())),
            Shape::Opaque => match actual.types.get(name) {
                None => None,
                Some(t) => {
                    if !matches!(t.item, syn::Item::Struct(_)) {
                        findings.push(Finding {
                            kind: "shape",
                            symbol: name.clone(),
                            file: t.file.clone(),
                            detail: "expected an opaque `#[repr(C)] struct`".to_string(),
                        });
                    }
                    Some(())
                },
            },
            Shape::CEnum(variants) => match actual.types.get(name) {
                None => None,
                Some(t) => {
                    match &t.item {
                        syn::Item::Enum(e) => {
                            let got: Vec<String> = e.variants.iter().map(|v| v.ident.unraw().to_string()).collect();
                            let repr_c = e.attrs.iter().any(|a| {
                                a.path().is_ident("repr") && a.meta.to_token_stream().to_string().contains('C')
                            });
                            if !repr_c || got != *variants {
                                findings.push(Finding {
                                    kind: "shape",
                                    symbol: name.clone(),
                                    file: t.file.clone(),
                                    detail: format!(
                                        "expected a `#[repr(C)]` enum with variants [{}], found [{}]",
                                        variants.join(", "),
                                        got.join(", ")
                                    ),
                                });
                            }
                        },
                        _ => findings.push(Finding {
                            kind: "shape",
                            symbol: name.clone(),
                            file: t.file.clone(),
                            detail: format!("expected a `#[repr(C)]` enum with variants [{}]", variants.join(", ")),
                        }),
                    }
                    Some(())
                },
            },
            Shape::FnPtr { sig } => match actual.types.get(name) {
                None => None,
                Some(t) => {
                    let want = render_fn_ptr_decl(name, sig);
                    match &t.item {
                        syn::Item::Type(td) => {
                            let ok = fn_ptr_decl(&td.ty).is_some_and(|(f, declared_nullable)| {
                                declared_nullable
                                    && f.inputs.len() == sig.params.len()
                                    && f.inputs.iter().zip(sig.params.iter()).all(|(a, p)| render_type(&a.ty) == p.ty)
                                    && render_return(&f.output) == sig.ret
                            });
                            if !ok {
                                findings.push(Finding {
                                    kind: "shape",
                                    symbol: name.clone(),
                                    file: t.file.clone(),
                                    detail: format!("expected `{want}`, found `{}`", render_type(&td.ty)),
                                });
                            }
                        },
                        _ => findings.push(Finding {
                            kind: "shape",
                            symbol: name.clone(),
                            file: t.file.clone(),
                            detail: format!("expected `{want}`"),
                        }),
                    }
                    Some(())
                },
            },
        };
        if found.is_none() {
            findings.push(Finding {
                kind: "missing",
                symbol: name.clone(),
                file: exp.file.clone(),
                detail: match &exp.shape {
                    Shape::Fn(sig) => format!("expected `{}`", sig.render()),
                    Shape::FnPtr { sig } => {
                        format!("expected `{}`", render_fn_ptr_decl(name, sig))
                    },
                    Shape::Opaque => "expected an opaque `#[repr(C)] struct`".to_string(),
                    Shape::CEnum(v) => format!("expected a `#[repr(C)]` enum with variants [{}]", v.join(", ")),
                    Shape::Unknown => "expected to exist".to_string(),
                },
            });
        }
    }

    for (name, f) in &actual.fns {
        if expected.contains_key(name)
            || is_c_only(name)
            || (f.rust_only && C_ONLY_FREE_FUNCTIONS.contains(&name.as_str()))
        {
            continue;
        }
        findings.push(Finding {
            kind: "unexpected",
            symbol: name.clone(),
            file: f.file.clone(),
            detail: "no public Rust item translates to it".to_string(),
        });
    }
    for (name, t) in &actual.types {
        if expected.contains_key(name) || is_c_only(name) {
            continue;
        }
        findings.push(Finding {
            kind: "unexpected",
            symbol: name.clone(),
            file: t.file.clone(),
            detail: "no public Rust item translates to it".to_string(),
        });
    }
}

/// The C enumerator of Rust variant `variant` in the enum with prefix
/// `prefix` (CLAUDE.md §4 "Enums"): the prefix, then the key the per-value
/// function `<prefix>_<variant>` uses, in constant case —
/// `IsolationLevel::ReadCommitted` is `kafka_common_IsolationLevel_READ_COMMITTED`
/// beside `kafka_common_IsolationLevel_read_committed()`.
fn enumerator(prefix: &str, variant: &str) -> String {
    if let Some((_, _, key)) = ENUMERATOR_EXCEPTIONS.iter().find(|(p, v, _)| *p == prefix && *v == variant) {
        return format!("{prefix}_{key}");
    }
    format!("{prefix}_{}", java::snake_case(variant).to_uppercase())
}

/// The per-value function `<prefix>_<value>()` of unit variant `variant`
/// (CLAUDE.md §4 "Enums"): the snake-cased variant, or the lower-cased key of
/// an [`ENUMERATOR_EXCEPTIONS`] entry, so the function and the enumerator
/// spell the value alike (`scram_sha_256()` beside `SCRAM_SHA_256`).
fn value_fn(prefix: &str, variant: &str) -> String {
    if let Some((_, _, key)) = ENUMERATOR_EXCEPTIONS.iter().find(|(p, v, _)| *p == prefix && *v == variant) {
        return format!("{prefix}_{}", key.to_lowercase());
    }
    format!("{prefix}_{}", java::snake_case(variant))
}

/// Enum value keys that do not follow the derivation in [`enumerator`] and
/// [`value_fn`], as `(enum prefix, Rust variant, C key)`: the enumerator is
/// `<prefix>_<key>` and the per-value function `<prefix>_<key lower-cased>`.
/// They spell Java's constant names (`ScramMechanism.SCRAM_SHA_256`), where
/// snake-casing the Rust variant `ScramSha256` would join the digits to the
/// word (`SCRAM_SHA256`, `scram_sha256`).
const ENUMERATOR_EXCEPTIONS: &[(&str, &str, &str)] = &[
    ("kafka_admin_ScramMechanism", "ScramSha256", "SCRAM_SHA_256"),
    ("kafka_admin_ScramMechanism", "ScramSha512", "SCRAM_SHA_512"),
];

/// Whether `key` is in constant case: upper-case letters and digits in
/// `_`-separated words, none empty.
fn is_constant_case(key: &str) -> bool {
    !key.is_empty()
        && key
            .split('_')
            .all(|word| !word.is_empty() && word.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()))
}

/// Reports every enumerator of a C enum `<prefix>_e` not spelled
/// `<prefix>_<VALUE>` with the key in constant case (CLAUDE.md §4 "Enums") —
/// including the enums with no Rust counterpart (`kafka_common_Error_e`),
/// which the per-type comparison does not see — and a per-enum
/// `cbindgen:prefix-with-name=true` annotation, which would make cbindgen
/// prepend the `_e` export name to every enumerator.
fn enumerator_names(actual: &CSurface, findings: &mut Vec<Finding>) {
    for (name, t) in &actual.types {
        let (Some(prefix), syn::Item::Enum(e)) = (name.strip_suffix("_e"), &t.item) else {
            continue;
        };
        let docs = e
            .attrs
            .iter()
            .filter(|a| a.path().is_ident("doc"))
            .map(|a| a.meta.to_token_stream().to_string().replace(' ', ""))
            .collect::<String>();
        if docs.contains("cbindgen:prefix-with-name=true") {
            findings.push(Finding {
                kind: "enumerator",
                symbol: name.clone(),
                file: t.file.clone(),
                detail: "`cbindgen:prefix-with-name=true` would prefix every enumerator with the `_e` export \
                         name; spell the enumerators `<prefix>_<VALUE>` in full instead"
                    .to_string(),
            });
        }
        for v in &e.variants {
            let ident = v.ident.unraw().to_string();
            let ok = ident
                .strip_prefix(prefix)
                .and_then(|r| r.strip_prefix('_'))
                .is_some_and(is_constant_case);
            if !ok {
                findings.push(Finding {
                    kind: "enumerator",
                    symbol: ident,
                    file: t.file.clone(),
                    detail: format!(
                        "expected `{prefix}_<VALUE>`: the enum's prefix without `_e`, then the key in constant case"
                    ),
                });
            }
        }
    }
}

/// Reports `[enum] prefix_with_name = true` in the cbindgen configuration:
/// cbindgen would then prepend each enum's `_e` export name to the enumerators
/// the FFI spells out in full, and the header would no longer carry the names
/// [`enumerator_names`] checks (CLAUDE.md §4 "Enums"). A missing file or key
/// is cbindgen's default, `false`.
fn cbindgen_enum_prefixing(config: &Path, findings: &mut Vec<Finding>) {
    let Ok(text) = fs::read_to_string(config) else {
        return;
    };
    let mut in_enum = false;
    for line in text.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.starts_with('[') {
            in_enum = line == "[enum]";
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if in_enum && key.trim() == "prefix_with_name" && value.trim() == "true" {
            findings.push(Finding {
                kind: "config",
                symbol: "prefix_with_name".to_string(),
                file: config.display().to_string(),
                detail: "`[enum] prefix_with_name = true` puts the `_e` export name into every C enumerator; \
                         set it to `false` (CLAUDE.md §4 \"Enums\")"
                    .to_string(),
            });
        }
    }
}

/// Reports every `extern "C"` function and function-pointer typedef using a
/// banned scalar (CLAUDE.md §4 rule 4).
fn scalar_ban(actual: &CSurface, findings: &mut Vec<Finding>) {
    for (name, f) in &actual.fns {
        let mut banned = Banned::default();
        syn::visit::Visit::visit_signature(&mut banned, &f.sig);
        banned.report(name, &f.file, findings);
    }
    for (name, t) in &actual.types {
        let syn::Item::Type(td) = &t.item else { continue };
        let mut banned = Banned::default();
        syn::visit::Visit::visit_type(&mut banned, &td.ty);
        banned.report(name, &t.file, findings);
    }
}

/// The banned scalars a visited signature uses, as written.
#[derive(Default)]
struct Banned(BTreeSet<String>);

impl Banned {
    fn report(self, symbol: &str, file: &str, findings: &mut Vec<Finding>) {
        if self.0.is_empty() {
            return;
        }
        let list: Vec<String> = self.0.iter().map(|s| format!("`{s}`")).collect();
        findings.push(Finding {
            kind: "scalar",
            symbol: symbol.to_string(),
            file: file.to_string(),
            detail: format!(
                "uses {}; use the signed fixed-width integer of the same role, `i8` for a boolean",
                list.join(", ")
            ),
        });
    }
}

impl<'ast> syn::visit::Visit<'ast> for Banned {
    fn visit_type_path(&mut self, p: &'ast syn::TypePath) {
        if let Some(ident) = p.path.get_ident() {
            let name = ident.to_string();
            if BANNED_SCALARS.contains(&name.as_str()) {
                self.0.insert(name);
            }
        }
        syn::visit::visit_type_path(self, p);
    }
}

impl Rule for FfiTranslation {
    fn name(&self) -> &'static str {
        "check-ffi-translation"
    }

    fn skip_reason(&self) -> Option<String> {
        self.java.is_empty().then(|| {
            format!(
                "no Java sources at `{}` (run `git submodule update --init kafka`)",
                java::JAVA_MAIN_ROOT
            )
        })
    }

    fn check(&self, krate: &Crate, findings: &mut Vec<String>) -> usize {
        let (mut raw, checked) = self.findings(krate);
        if let Some(baseline) = &self.baseline {
            raw = baseline.apply(raw);
            raw.sort();
        }
        findings.extend(raw.iter().map(Finding::message));
        checked
    }

    fn hint(&self) -> &'static str {
        "   Every public Rust struct, enum, trait and method has its C counterpart
   (CLAUDE.md §4): `<prefix>_t` and `<prefix>_destroy` for a type with
   instances, `<prefix>_<method>(self, params.., out_<value>)` returning
   `*mut kafka_common_Error_t` for a `Result`, a `_cb` twin and `_cb_t` typedef
   for an async method, `_e` (enumerators `<prefix>_<VALUE>` in constant case,
   no `_e_`) / `__enum` / one `(void)` function per unit variant for an enum,
   `_new` and `_fn_t`s for a trait C may implement,
   `__as_<Trait>` for a struct implementing a trait, no `bool`, `usize`,
   unsigned integer or `f32` in a signature. A finding the refactor has not
   reached yet is listed in xtask/ffi-baseline.txt (`cargo xtask ffi-baseline`
   rewrites it); a line matching nothing any more must be deleted."
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::java::JavaClass;

    fn class(package: &str, path: &[&str]) -> JavaClass {
        JavaClass {
            module: package.split('.').filter(|s| *s != "clients").map(str::to_string).collect(),
            package: package.to_string(),
            path: path.iter().map(|s| s.to_string()).collect(),
            methods: BTreeSet::new(),
            overloads: Vec::new(),
            fields: BTreeMap::new(),
            field_visibility: BTreeMap::new(),
            static_fields: BTreeSet::new(),
            final_fields: BTreeSet::new(),
            enum_constants: Vec::new(),
            deprecated: false,
            is_test: false,
            kind: crate::java::JavaKind::Class,
            visibility: crate::java::Visibility::Public,
            is_abstract: false,
            functional_interface: false,
            supertypes: Vec::new(),
            javadoc: None,
            field_docs: BTreeMap::new(),
            field_decls: BTreeMap::new(),
        }
    }

    fn index() -> JavaIndex {
        JavaIndex {
            classes: vec![
                class("clients.producer", &["KafkaProducer"]),
                class("clients.producer", &["Partitioner"]),
                class("clients.producer", &["Callback"]),
                class("clients.producer", &["ProducerRecord"]),
                class("clients.producer", &["Producer"]),
                class("clients.consumer", &["KafkaConsumer"]),
                class("clients.consumer.internals", &["Fetcher"]),
                class("clients.admin", &["OffsetSpec"]),
                class("clients.admin", &["OffsetSpec", "TimestampSpec"]),
                class("common", &["TopicCollection"]),
                class("common", &["TopicCollection", "TopicIdCollection"]),
                class("common", &["TopicCollection", "TopicNameCollection"]),
                class("clients.admin", &["CreateTopicsResult"]),
                class("clients.admin", &["CreateTopicsResult", "TopicMetadataAndConfig"]),
                class("common", &["TopicPartition"]),
                class("common", &["Cluster"]),
                class("common", &["KafkaFuture"]),
                class("common", &["KafkaFuture", "BaseFunction"]),
                class("common.record", &["TimestampType"]),
                class("common.errors", &["TopicAuthorizationException"]),
                class("common.errors", &["ResourceNotFoundException"]),
                class(
                    "common.errors",
                    &["RecordDeserializationException", "DeserializationExceptionOrigin"],
                ),
                class("common.serialization", &["Serializer"]),
                class("common.serialization", &["StringSerializer"]),
                class("common.header", &["Headers"]),
                class("common.header.internals", &["RecordHeaders"]),
                class("common.header.internals", &["OtherHeaders"]),
                class("common.metrics", &["Stat"]),
                class("common.metrics", &["Measurable"]),
                class("common.metrics", &["MeasurableStat"]),
                class("common.metrics", &["Gauge"]),
                class("common.metrics", &["MetricValueProvider"]),
                class("common.metrics", &["Metrics"]),
                class("common.metrics.stats", &["Avg"]),
            ],
        }
    }

    fn fixture_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("xtask-ffi-translation-{name}-{}", std::process::id()))
    }

    /// Writes a crate made of `rust` plus `pub mod ffi { ffi }`, runs the rule
    /// without a baseline, and returns the finding keys with their details.
    fn run(name: &str, rust: &str, ffi: &str) -> Vec<(String, String)> {
        let dir = fixture_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let lib = format!("{rust}\npub mod ffi {{\n use std::ffi::{{c_char, c_void}};\n{ffi}\n}}\n");
        fs::write(dir.join("lib.rs"), lib).unwrap();
        let krate = Crate::load(&dir.join("lib.rs")).unwrap();
        let ctx = Context {
            java: Rc::new(index()),
            ffi_baseline: None,
            doc_baseline: None,
            cbindgen_config: None,
        };
        let rule = FfiTranslation::new(&ctx);
        let (findings, _) = rule.findings(&krate);
        fs::remove_dir_all(&dir).unwrap();
        findings.into_iter().map(|f| (f.key(), f.detail)).collect()
    }

    fn keys(findings: &[(String, String)]) -> Vec<&str> {
        findings.iter().map(|(k, _)| k.as_str()).collect()
    }

    fn detail<'a>(findings: &'a [(String, String)], key: &str) -> &'a str {
        findings
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, d)| d.as_str())
            .unwrap_or_else(|| panic!("no finding `{key}` among {:?}", keys(findings)))
    }

    const TOPIC_PARTITION: &str = r#"
        pub mod common {
            #[doc(alias = "org.apache.kafka.common.TopicPartition")]
            pub struct TopicPartition;
            impl TopicPartition {
                pub fn new(topic: &str, partition: i32) -> Self { TopicPartition }
                pub fn topic(&self) -> &str { "" }
                pub fn partition(&self) -> i32 { 0 }
            }
        }
    "#;

    const TOPIC_PARTITION_FFI: &str = r#"
        #[repr(C)] pub struct kafka_common_TopicPartition_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_new(topic: *const c_char, partition: i32) -> *mut kafka_common_TopicPartition_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_topic(this: *const kafka_common_TopicPartition_t) -> *const c_char { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_partition(this: *const kafka_common_TopicPartition_t) -> i32 { 0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_destroy(this: *mut kafka_common_TopicPartition_t) {}
    "#;

    #[test]
    fn test_complete_struct_passes() {
        let findings = run("complete", TOPIC_PARTITION, TOPIC_PARTITION_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    /// A raw `c_void` pointer in the Rust API (`LocalCallbackError::opaque`) is
    /// already a C type: it maps to itself, keeping its constness.
    #[test]
    fn test_raw_c_void_pointer_crosses_as_is() {
        let rust = TOPIC_PARTITION
            .replace("pub mod common {", "pub mod common {\n use std::ffi::c_void;")
            .replace(
                "pub fn partition(&self) -> i32 { 0 }",
                "pub fn partition(&self) -> i32 { 0 }
                pub fn opaque(&self) -> *mut c_void { std::ptr::null_mut() }
                pub fn same(&self, opaque: *const c_void) -> i32 { 0 }",
            );
        let findings = run("c-void", &rust, TOPIC_PARTITION_FFI);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_TopicPartition_opaque",
                "missing kafka_common_TopicPartition_same"
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_TopicPartition_opaque"),
            "expected `fn(self: *const kafka_common_TopicPartition_t) -> *mut c_void`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_TopicPartition_same"),
            "expected `fn(self: *const kafka_common_TopicPartition_t, opaque: *const c_void) -> i32`"
        );

        let ffi = format!(
            "{TOPIC_PARTITION_FFI}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicPartition_opaque(this: *const kafka_common_TopicPartition_t) -> *mut c_void {{ std::ptr::null_mut() }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicPartition_same(this: *const kafka_common_TopicPartition_t, opaque: *const c_void) -> i32 {{ 0 }}"
        );
        let findings = run("c-void-ok", &rust, &ffi);
        assert!(findings.is_empty(), "{findings:?}");
    }

    /// Only the bare `c_void` the crate imports is recognized; a qualified path
    /// is reported as unmapped rather than guessed.
    #[test]
    fn test_qualified_c_void_pointer_is_unmapped() {
        let rust = TOPIC_PARTITION.replace(
            "pub fn partition(&self) -> i32 { 0 }",
            "pub fn partition(&self) -> i32 { 0 }
                pub fn opaque(&self) -> *mut std::ffi::c_void { std::ptr::null_mut() }",
        );
        let findings = run("c-void-qualified", &rust, TOPIC_PARTITION_FFI);
        assert!(
            keys(&findings).contains(&"unmapped kafka_common_TopicPartition_opaque"),
            "{findings:?}"
        );
    }

    #[test]
    fn test_missing_handle_and_destroy() {
        let ffi = r#"
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_new(topic: *const c_char, partition: i32) -> *mut kafka_common_TopicPartition_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_topic(this: *const kafka_common_TopicPartition_t) -> *const c_char { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicPartition_partition(this: *const kafka_common_TopicPartition_t) -> i32 { 0 }
            #[repr(C)] struct kafka_common_TopicPartition_t { _p: [u8; 0] }
        "#;
        let findings = run("missing-handle", TOPIC_PARTITION, ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_TopicPartition_destroy",
                "missing kafka_common_TopicPartition_t"
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_TopicPartition_destroy"),
            "expected `fn(self: *mut kafka_common_TopicPartition_t)`"
        );
    }

    #[test]
    fn test_wrong_receiver_constness_is_a_shape_finding() {
        let ffi = TOPIC_PARTITION_FFI.replace(
            "kafka_common_TopicPartition_topic(this: *const",
            "kafka_common_TopicPartition_topic(this: *mut",
        );
        let findings = run("receiver", TOPIC_PARTITION, &ffi);
        assert_eq!(keys(&findings), ["shape kafka_common_TopicPartition_topic"]);
        assert_eq!(
            detail(&findings, "shape kafka_common_TopicPartition_topic"),
            "expected `fn(self: *const kafka_common_TopicPartition_t) -> *const c_char`, \
             found `fn(this: *mut kafka_common_TopicPartition_t) -> *const c_char`"
        );
    }

    #[test]
    fn test_no_handle_for_a_factory_returning_an_interface() {
        let rust = r#"
            pub mod producer {
                #[doc(alias = "org.apache.kafka.clients.producer.Producer")]
                pub trait Producer { fn flush(&self) -> Result<(), crate::common::Error>; }
                #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer")]
                pub struct KafkaProducer;
                impl KafkaProducer {
                    pub fn new(bootstrap: &str) -> Result<Box<dyn Producer>, crate::common::Error> { todo!() }
                }
            }
            pub mod common { pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; } pub use error::Error; }
        "#;
        let ffi = r#"
            #[doc(alias = "rust-only")]
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_producer_Producer_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer_flush(this: *const kafka_producer_Producer_t, out_err: *mut *mut kafka_common_Error_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer_destroy(this: *mut kafka_producer_Producer_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__execute_callbacks(this: *const kafka_producer_Producer_t) -> i32 { 0 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__pending_callbacks(this: *const kafka_producer_Producer_t) -> i32 { 0 }
            pub type kafka_producer_Producer_callbacks_notify_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__set_callbacks_notify(this: *const kafka_producer_Producer_t, notify: kafka_producer_Producer_callbacks_notify_fn_t, opaque: *mut c_void) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__set_callback_result(this: *const kafka_producer_Producer_t, callback_id: i64, result: *mut c_void, error: *mut kafka_common_Error_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_KafkaProducer_new(bootstrap: *const c_char, out_err: *mut *mut kafka_common_Error_t) -> *mut kafka_producer_Producer_t { std::ptr::null_mut() }
        "#;
        let findings = run("factory", rust, ffi);
        // `Error` is a public enum whose variants all carry data: a class with no
        // methods here, so only its handle is implied (it is returned).
        assert_eq!(keys(&findings), ["missing kafka_common_Error_destroy"], "{findings:?}");
    }

    #[test]
    fn test_fallible_method_returns_its_value_and_takes_out_err() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                #[doc(alias = "org.apache.kafka.common.Cluster")]
                pub struct Cluster;
                impl Cluster {
                    pub fn node_count(&self) -> Result<i32, Error> { Ok(0) }
                }
            }
        "#;
        let ffi = r#"
            #[doc(alias = "rust-only")]
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
            #[repr(C)] pub struct kafka_common_Cluster_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_destroy(this: *mut kafka_common_Cluster_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_node_count(this: *const kafka_common_Cluster_t, out_node_count: *mut i32) -> *mut kafka_common_Error_t { std::ptr::null_mut() }
        "#;
        let findings = run("fallible", rust, ffi);
        assert_eq!(keys(&findings), ["shape kafka_common_Cluster_node_count"]);
        assert_eq!(
            detail(&findings, "shape kafka_common_Cluster_node_count"),
            "expected `fn(self: *const kafka_common_Cluster_t, out_err: *mut *mut kafka_common_Error_t) -> i32`, \
             found `fn(this: *const kafka_common_Cluster_t, out_node_count: *mut i32) -> *mut kafka_common_Error_t`"
        );
    }

    #[test]
    fn test_error_slot_must_be_named_out_err() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                #[doc(alias = "org.apache.kafka.common.Cluster")]
                pub struct Cluster;
                impl Cluster { pub fn node_count(&self) -> Result<i32, Error> { Ok(0) } }
            }
        "#;
        let ffi = r#"
            #[doc(alias = "rust-only")]
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
            #[repr(C)] pub struct kafka_common_Cluster_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_destroy(this: *mut kafka_common_Cluster_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_node_count(this: *const kafka_common_Cluster_t, out_error: *mut *mut kafka_common_Error_t) -> i32 { 0 }
        "#;
        let findings = run("out-name", rust, ffi);
        assert_eq!(keys(&findings), ["shape kafka_common_Cluster_node_count"]);
    }

    const ASYNC_RUST: &str = r#"
        pub mod common {
            pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
            pub use error::Error;
            #[doc(alias = "org.apache.kafka.common.Cluster")]
            pub struct Cluster;
            impl Cluster {
                pub async fn refresh(&self, timeout: std::time::Duration) -> Result<i64, Error> { Ok(0) }
                pub fn id(&self) -> i32 { 0 }
            }
        }
    "#;

    const ASYNC_FFI: &str = r#"
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
        #[repr(C)] pub struct kafka_common_Cluster_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_destroy(this: *mut kafka_common_Cluster_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_id(this: *const kafka_common_Cluster_t) -> i32 { 0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_refresh(this: *const kafka_common_Cluster_t, timeout: i64, cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i64 { 0 }
        pub type kafka_common_Cluster_refresh_cb_t = Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_refresh_cb(this: *const kafka_common_Cluster_t, timeout: i64, cancellation_token: *const kafka_CancellationToken_t, cb: kafka_common_Cluster_refresh_cb_t, opaque: *mut c_void) {}
    "#;

    /// The package-less cancellation token a blocking function and its `_cb`
    /// twin take, with its six functions and the hook typedef.
    const TOKEN_FFI: &str = r#"
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_CancellationToken_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub extern "C" fn kafka_CancellationToken_new() -> *mut kafka_CancellationToken_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_CancellationToken_cancel(self_: *const kafka_CancellationToken_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_CancellationToken_is_cancelled(self_: *const kafka_CancellationToken_t) -> i8 { 0 }
        pub type kafka_CancellationToken_on_cancel_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_CancellationToken_on_cancel(self_: *const kafka_CancellationToken_t, r#fn: kafka_CancellationToken_on_cancel_fn_t, opaque: *mut c_void) -> i64 { 0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_CancellationToken_remove_on_cancel(self_: *const kafka_CancellationToken_t, id: i64) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_CancellationToken_destroy(self_: *mut kafka_CancellationToken_t) {}
    "#;

    #[test]
    fn test_async_method_has_blocking_form_cb_twin_and_typedef() {
        let findings = run("async-ok", ASYNC_RUST, &format!("{ASYNC_FFI}{TOKEN_FFI}"));
        assert!(findings.is_empty(), "{findings:?}");
    }

    #[test]
    fn test_missing_cb_typedef_and_cb_on_a_sync_method() {
        let ffi = ASYNC_FFI
            .replace("pub type kafka_common_Cluster_refresh_cb_t", "type _unused")
            + TOKEN_FFI
            + "#[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_Cluster_id_cb(this: *const kafka_common_Cluster_t, cb: *mut c_void, opaque: *mut c_void) {}";
        let findings = run("async-bad", ASYNC_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_Cluster_refresh_cb_t",
                "unexpected kafka_common_Cluster_id_cb"
            ],
            "{findings:?}"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_refresh_cb_t"),
            "expected `type kafka_common_Cluster_refresh_cb_t = Option<unsafe extern \"C\" \
             fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>`"
        );
    }

    #[test]
    fn test_impl_future_return_is_async() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                #[doc(alias = "org.apache.kafka.common.Cluster")]
                pub struct Cluster;
                impl Cluster {
                    pub fn refresh(&self) -> impl std::future::Future<Output = Result<(), Error>> + Send { async { Ok(()) } }
                }
            }
        "#;
        let findings = run("impl-future", rust, "");
        assert!(
            keys(&findings).contains(&"missing kafka_common_Cluster_refresh_cb"),
            "{findings:?}"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_refresh_cb_t"),
            "expected `type kafka_common_Cluster_refresh_cb_t = Option<unsafe extern \"C\" \
             fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_refresh"),
            "expected `fn(self: *const kafka_common_Cluster_t, cancellation_token: *const kafka_CancellationToken_t, \
             out_err: *mut *mut kafka_common_Error_t)`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_refresh_cb"),
            "expected `fn(self: *const kafka_common_Cluster_t, cancellation_token: *const kafka_CancellationToken_t, \
             cb: kafka_common_Cluster_refresh_cb_t, opaque: *mut c_void)`"
        );
        // Once a function takes the token, its own functions are expected.
        assert!(keys(&findings).contains(&"missing kafka_CancellationToken_new"), "{findings:?}");
    }

    const ENUM_RUST: &str = r#"
        pub mod admin {
            #[doc(alias = "org.apache.kafka.clients.admin.OffsetSpec")]
            pub enum OffsetSpec { Earliest, Latest, MaxTimestamp }
        }
    "#;

    const ENUM_FFI: &str = r#"
        #[repr(C)] pub struct kafka_admin_OffsetSpec_t { _p: [u8; 0] }
        #[repr(C)] pub enum kafka_admin_OffsetSpec_e { kafka_admin_OffsetSpec_EARLIEST, kafka_admin_OffsetSpec_LATEST, kafka_admin_OffsetSpec_MAX_TIMESTAMP }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_OffsetSpec__enum(this: *const kafka_admin_OffsetSpec_t) -> kafka_admin_OffsetSpec_e { kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_OffsetSpec_earliest() -> *const kafka_admin_OffsetSpec_t { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_OffsetSpec_latest() -> *const kafka_admin_OffsetSpec_t { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_OffsetSpec_max_timestamp() -> *const kafka_admin_OffsetSpec_t { std::ptr::null() }
    "#;

    #[test]
    fn test_unit_enum_protocol_passes_without_destroy() {
        let findings = run("enum-ok", ENUM_RUST, ENUM_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    #[test]
    fn test_enum_without_enum_accessor_or_variant_fn() {
        let ffi = ENUM_FFI
            .lines()
            .filter(|l| !l.contains("__enum") && !l.contains("_latest()"))
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("enum-bad", ENUM_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_admin_OffsetSpec__enum",
                "missing kafka_admin_OffsetSpec_latest"
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_admin_OffsetSpec__enum"),
            "expected `fn(self: *const kafka_admin_OffsetSpec_t) -> kafka_admin_OffsetSpec_e`"
        );
    }

    /// Java's `TopicCollection`: an abstract class whose subclasses have private
    /// constructors, so only the static factories build one. The Rust variants
    /// wrap the subclasses, and C can hold neither of them: no subclass handle
    /// or getter and no per-variant constructor, the factories being the only
    /// builders (§4, "Enums").
    const TOPIC_COLLECTION_RUST: &str = r#"
        pub mod common {
            #[doc(alias = "org.apache.kafka.common.TopicCollection")]
            pub enum TopicCollection { TopicIds(TopicIdCollection), TopicNames(TopicNameCollection) }
            impl TopicCollection {
                pub fn of_topic_ids(topics: Vec<i64>) -> TopicCollection { TopicCollection::TopicIds(TopicIdCollection) }
                pub fn of_topic_names(topics: Vec<String>) -> TopicCollection { TopicCollection::TopicNames(TopicNameCollection) }
            }
            #[doc(alias = "org.apache.kafka.common.TopicCollection$TopicIdCollection")]
            pub struct TopicIdCollection;
            impl TopicIdCollection { pub fn topic_ids(&self) -> &[i64] { &[] } }
            #[doc(alias = "org.apache.kafka.common.TopicCollection$TopicNameCollection")]
            pub struct TopicNameCollection;
            impl TopicNameCollection { pub fn topic_names(&self) -> &[String] { &[] } }
        }
    "#;

    const TOPIC_COLLECTION_FFI: &str = r#"
        #[repr(C)] pub struct kafka_common_TopicCollection_t { _p: [u8; 0] }
        #[repr(C)] pub enum kafka_common_TopicCollection_e { kafka_common_TopicCollection_TOPIC_IDS, kafka_common_TopicCollection_TOPIC_NAMES }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicCollection__enum(this: *const kafka_common_TopicCollection_t) -> kafka_common_TopicCollection_e { kafka_common_TopicCollection_e::kafka_common_TopicCollection_TOPIC_IDS }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicCollection_of_topic_ids(topics: *const kafka_List_t) -> *mut kafka_common_TopicCollection_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicCollection_of_topic_names(topics: *const kafka_List_t) -> *mut kafka_common_TopicCollection_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_TopicCollection_destroy(this: *mut kafka_common_TopicCollection_t) {}
    "#;

    #[test]
    fn test_variant_wrapping_a_struct_c_cannot_hold_has_no_constructor_and_the_struct_no_handle() {
        let findings = run("unholdable-payload", TOPIC_COLLECTION_RUST, TOPIC_COLLECTION_FFI);
        assert!(findings.is_empty(), "{findings:?}");

        // The shape the rule rules out: a subclass handle nothing in C can
        // obtain, its getter, and a variant constructor taking it.
        let ffi = format!(
            "{TOPIC_COLLECTION_FFI}
            #[repr(C)] pub struct kafka_common_TopicCollection_TopicIdCollection_t {{ _p: [u8; 0] }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicCollection_TopicIdCollection_topic_ids(this: *const kafka_common_TopicCollection_TopicIdCollection_t) -> *mut kafka_List_t {{ std::ptr::null_mut() }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicCollection_TopicIdCollection_destroy(this: *mut kafka_common_TopicCollection_TopicIdCollection_t) {{}}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicCollection_topic_ids(value: *const kafka_common_TopicCollection_TopicIdCollection_t) -> *mut kafka_common_TopicCollection_t {{ std::ptr::null_mut() }}"
        );
        let findings = run("unholdable-payload-dead", TOPIC_COLLECTION_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "unexpected kafka_common_TopicCollection_TopicIdCollection_destroy",
                "unexpected kafka_common_TopicCollection_TopicIdCollection_t",
                "unexpected kafka_common_TopicCollection_TopicIdCollection_topic_ids",
                "unexpected kafka_common_TopicCollection_topic_ids",
            ]
        );
    }

    /// The same enum when the subclass has a public constructor
    /// (`UserScramCredentialAlteration::Upsertion(UserScramCredentialUpsertion)`):
    /// C can build the subclass, so it has its handle and the variant has its
    /// constructor taking that handle.
    #[test]
    fn test_variant_wrapping_a_struct_c_can_build_keeps_its_constructor() {
        let rust = TOPIC_COLLECTION_RUST.replace(
            "impl TopicIdCollection { pub fn topic_ids(&self) -> &[i64] { &[] } }",
            "impl TopicIdCollection {
                pub fn new(topic_ids: Vec<i64>) -> Self { TopicIdCollection }
                pub fn topic_ids(&self) -> &[i64] { &[] }
            }",
        );
        let findings = run("holdable-payload", &rust, TOPIC_COLLECTION_FFI);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_TopicCollection_TopicIdCollection_destroy",
                "missing kafka_common_TopicCollection_TopicIdCollection_new",
                "missing kafka_common_TopicCollection_TopicIdCollection_t",
                "missing kafka_common_TopicCollection_TopicIdCollection_topic_ids",
                "missing kafka_common_TopicCollection_topic_ids",
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_TopicCollection_topic_ids"),
            "expected `fn(value: *const kafka_common_TopicCollection_TopicIdCollection_t) -> *mut kafka_common_TopicCollection_t`"
        );
    }

    /// Java's `OffsetSpec.TimestampSpec`: a nested subclass whose constructor
    /// and getter are package-private, so the Rust struct has no public method
    /// at all. Beside the singletons, `forTimestamp` is the only way to a
    /// timestamp spec; there is no `_timestamp` constructor taking a handle no
    /// C code could obtain.
    #[test]
    fn test_data_variant_with_a_package_private_payload_is_built_by_its_factory_only() {
        let rust = ENUM_RUST.replace(
            "pub enum OffsetSpec { Earliest, Latest, MaxTimestamp }",
            "pub enum OffsetSpec { Earliest, Latest, MaxTimestamp, Timestamp(TimestampSpec) }
            impl OffsetSpec {
                pub fn for_timestamp(timestamp: i64) -> Self { OffsetSpec::Timestamp(TimestampSpec { timestamp }) }
            }
            #[doc(alias = \"org.apache.kafka.clients.admin.OffsetSpec$TimestampSpec\")]
            pub struct TimestampSpec { timestamp: i64 }
            impl TimestampSpec {
                pub(crate) fn new(timestamp: i64) -> Self { TimestampSpec { timestamp } }
                pub(crate) fn timestamp(&self) -> i64 { self.timestamp }
            }",
        );
        let ffi = ENUM_FFI
            .replace(
                "kafka_admin_OffsetSpec_MAX_TIMESTAMP }",
                "kafka_admin_OffsetSpec_MAX_TIMESTAMP, kafka_admin_OffsetSpec_TIMESTAMP }",
            )
            .replace(
                "#[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_admin_OffsetSpec_earliest()",
                "#[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_admin_OffsetSpec_for_timestamp(timestamp: i64) -> *mut kafka_admin_OffsetSpec_t { std::ptr::null_mut() }
                #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_admin_OffsetSpec_destroy(this: *mut kafka_admin_OffsetSpec_t) {}
                #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_admin_OffsetSpec_earliest()",
            );
        let findings = run("factory-only-payload", &rust, &ffi);
        assert!(findings.is_empty(), "{findings:?}");

        let ffi = format!(
            "{ffi}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_admin_OffsetSpec_timestamp(value: i64) -> *mut kafka_admin_OffsetSpec_t {{ std::ptr::null_mut() }}"
        );
        let findings = run("factory-only-payload-dead", &rust, &ffi);
        assert_eq!(keys(&findings), ["unexpected kafka_admin_OffsetSpec_timestamp"]);
    }

    #[test]
    fn test_c_enum_lists_every_variant() {
        let ffi = ENUM_FFI.replace(", kafka_admin_OffsetSpec_MAX_TIMESTAMP }", " }");
        let findings = run("enum-variants", ENUM_RUST, &ffi);
        assert_eq!(keys(&findings), ["shape kafka_admin_OffsetSpec_e"]);
        assert_eq!(
            detail(&findings, "shape kafka_admin_OffsetSpec_e"),
            "expected a `#[repr(C)]` enum with variants [kafka_admin_OffsetSpec_EARLIEST, kafka_admin_OffsetSpec_LATEST, \
             kafka_admin_OffsetSpec_MAX_TIMESTAMP], found [kafka_admin_OffsetSpec_EARLIEST, kafka_admin_OffsetSpec_LATEST]"
        );
    }

    const TRAIT_RUST: &str = r#"
        pub mod common {
            pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
            pub use error::Error;
            #[doc(alias = "org.apache.kafka.common.Cluster")]
            pub struct Cluster;
            impl Cluster { pub fn id(&self) -> i32 { 0 } }
        }
        pub mod producer {
            use crate::common::{Cluster, Error};
            #[doc(alias = "org.apache.kafka.clients.producer.Partitioner")]
            pub trait Partitioner<K, V>: Send + Sync {
                fn configure(&mut self, configs: &std::collections::HashMap<String, String>) {}
                fn partition(&self, topic: &str, key: Option<&K>, key_bytes: Option<&[u8]>, cluster: &Cluster) -> i32;
            }
            #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer")]
            pub struct KafkaProducer<K, V>(K, V);
            impl<K, V> KafkaProducer<K, V> {
                pub fn new(partitioner: Box<dyn Partitioner<K, V>>) -> Result<Self, Error> { todo!() }
            }
        }
    "#;

    const TRAIT_FFI: &str = r#"
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
        #[repr(C)] pub struct kafka_common_Cluster_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_destroy(this: *mut kafka_common_Cluster_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Cluster_id(this: *const kafka_common_Cluster_t) -> i32 { 0 }
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_Bytes_t { data: *const u8, len: i32 }
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_Map_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_Map_new() -> *mut kafka_Map_t { std::ptr::null_mut() }
        #[repr(C)] pub struct kafka_producer_Partitioner_t { _p: [u8; 0] }
        pub type kafka_producer_Partitioner_configure_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, configs: *const kafka_Map_t)>;
        pub type kafka_producer_Partitioner_partition_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, topic: *const c_char, key: *const c_void, key_bytes: kafka_Bytes_t, cluster: *const kafka_common_Cluster_t) -> i32>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Partitioner_new(this: *mut c_void, configure: kafka_producer_Partitioner_configure_fn_t, partition: kafka_producer_Partitioner_partition_fn_t) -> *mut kafka_producer_Partitioner_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Partitioner_destroy(this: *mut kafka_producer_Partitioner_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Partitioner_configure(this: *mut kafka_producer_Partitioner_t, configs: *const kafka_Map_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Partitioner_partition(this: *const kafka_producer_Partitioner_t, topic: *const c_char, key: *const c_void, key_bytes: kafka_Bytes_t, cluster: *const kafka_common_Cluster_t) -> i32 { 0 }
        #[repr(C)] pub struct kafka_producer_KafkaProducer_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_KafkaProducer_destroy(this: *mut kafka_producer_KafkaProducer_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_KafkaProducer_new(partitioner: *mut kafka_producer_Partitioner_t, out_err: *mut *mut kafka_common_Error_t) -> *mut kafka_producer_KafkaProducer_t { std::ptr::null_mut() }
    "#;

    #[test]
    fn test_accepted_trait_interface_passes() {
        let findings = run("trait-ok", TRAIT_RUST, TRAIT_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    /// A parameter taking the dyn-compatible companion
    /// (`Box<dyn DynSerializer<K>>`) maps onto the base trait's handle and
    /// accepts the base trait's interface, as `Box<dyn Serializer<K>>` did.
    #[test]
    fn test_dyn_companion_parameter_maps_onto_the_base_trait() {
        let rust = TRAIT_RUST
            .replace(
                "            #[doc(alias = \"org.apache.kafka.clients.producer.KafkaProducer\")]",
                "            #[doc(alias = \"rust-only\")]\n            \
                 pub trait DynPartitioner<K, V>: Send + Sync {}\n            \
                 #[doc(alias = \"org.apache.kafka.clients.producer.KafkaProducer\")]",
            )
            .replace("Box<dyn Partitioner<K, V>>", "Box<dyn DynPartitioner<K, V>>");
        assert!(rust.contains("Box<dyn DynPartitioner<K, V>>") && rust.contains("pub trait DynPartitioner"));
        let findings = run("trait-dyn-companion", &rust, TRAIT_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    #[test]
    fn test_trait_without_invoker_or_new() {
        let ffi = TRAIT_FFI
            .lines()
            .filter(|l| {
                !l.contains("fn kafka_producer_Partitioner_partition(")
                    && !l.contains("fn kafka_producer_Partitioner_new(")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("trait-bad", TRAIT_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_producer_Partitioner_new",
                "missing kafka_producer_Partitioner_partition"
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_producer_Partitioner_new"),
            "expected `fn(self: *mut c_void, configure: kafka_producer_Partitioner_configure_fn_t, \
             partition: kafka_producer_Partitioner_partition_fn_t) -> *mut kafka_producer_Partitioner_t`"
        );
    }

    #[test]
    fn test_trait_nothing_builds_expects_no_handle() {
        let rust = r#"
            pub mod common {
                #[doc(alias = "org.apache.kafka.common.ClusterResource")]
                pub struct ClusterResource;
                impl ClusterResource { pub fn new() -> Self { ClusterResource } }
                #[doc(alias = "org.apache.kafka.common.ClusterResourceListener")]
                pub trait ClusterResourceListener: Send {
                    fn on_update(&self, cluster_resource: &ClusterResource);
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_ClusterResource_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_ClusterResource_new() -> *mut kafka_common_ClusterResource_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_ClusterResource_destroy(this: *mut kafka_common_ClusterResource_t) {}
        "#;
        assert!(run("trait-unbuilt", rust, ffi).is_empty());
        // Once a public method accepts it, the whole interface is expected.
        let accepted = rust.replace(
            "impl ClusterResource { pub fn new() -> Self { ClusterResource } }",
            "impl ClusterResource { pub fn new() -> Self { ClusterResource } \
             pub fn watch(&self, listener: Box<dyn ClusterResourceListener>) {} }",
        );
        let findings = run("trait-accepted", &accepted, ffi);
        let found = keys(&findings);
        for key in [
            "missing kafka_common_ClusterResourceListener_t",
            "missing kafka_common_ClusterResourceListener_new",
            "missing kafka_common_ClusterResourceListener_on_update",
        ] {
            assert!(found.contains(&key), "{key} not in {found:?}");
        }
    }

    #[test]
    fn test_display_expects_to_string() {
        let rust = r#"
            pub mod common {
                use std::fmt;
                #[doc(alias = "org.apache.kafka.common.Uuid")]
                pub struct Uuid;
                impl Uuid { pub fn random_uuid() -> Self { Uuid } }
                impl fmt::Display for Uuid {
                    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { Ok(()) }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Uuid_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Uuid_random_uuid() -> *mut kafka_common_Uuid_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Uuid_destroy(this: *mut kafka_common_Uuid_t) {}
        "#;
        let findings = run("display", rust, ffi);
        assert_eq!(keys(&findings), ["missing kafka_common_Uuid_to_string"]);
        assert_eq!(
            detail(&findings, "missing kafka_common_Uuid_to_string"),
            "expected `fn(self: *const kafka_common_Uuid_t) -> *mut c_char`"
        );
    }

    /// `#[delegate(Display)]` implements `Display` as an `impl` does, so the
    /// type's `_to_string` is expected (the `Error` enum's is).
    #[test]
    fn test_delegated_display_expects_to_string() {
        let rust = r#"
            pub mod common {
                #[doc(alias = "rust-only")]
                #[delegate(Display)]
                pub enum Shape { Round(Round) }
                impl Shape { pub fn new() -> Self { Shape::Round(Round) } }
                #[doc(alias = "rust-only")]
                pub struct Round;
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Shape_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Shape_destroy(this: *mut kafka_common_Shape_t) {}
        "#;
        let findings = run("delegated_display", rust, ffi);
        assert!(
            keys(&findings).contains(&"missing kafka_common_Shape_to_string"),
            "{:?}",
            keys(&findings)
        );
    }

    #[test]
    fn test_returns_owned_trait_matches_the_whole_trait_name() {
        let returns = |sig: &str, name: &str| returns_owned_trait(&syn::parse_str(sig).unwrap(), name);
        assert!(returns("fn f() -> Box<dyn Consumer<K, V>>", "Consumer"));
        assert!(returns("fn f() -> Result<Arc<dyn Consumer>, Error>", "Consumer"));
        // Another trait whose name starts with `Consumer` is not an owned `Consumer`.
        assert!(!returns(
            "fn group_metadata(&self) -> Arc<dyn ConsumerGroupMetadata>",
            "Consumer"
        ));
        assert!(!returns("fn f() -> Box<dyn Consumer_>", "Consumer"));
        assert!(returns(
            "fn f() -> (Arc<dyn ConsumerGroupMetadata>, Box<dyn Consumer>)",
            "Consumer"
        ));
    }

    #[test]
    fn test_async_trait_method_fn_t_takes_callback_id() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                #[doc(alias = "org.apache.kafka.common.TopicPartition")]
                pub struct TopicPartition;
                impl TopicPartition { pub fn partition(&self) -> i32 { 0 } }
            }
            pub mod consumer {
                use crate::common::{Error, TopicPartition};
                #[doc(alias = "rust-only")]
                pub trait ConsumerRebalanceListener: Send + Sync {
                    async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error>;
                }
                #[doc(alias = "rust-only")]
                pub trait Consumer: Send {
                    async fn subscribe(&mut self, topics: Vec<String>, listener: std::sync::Arc<dyn ConsumerRebalanceListener>) -> Result<(), Error>;
                }
            }
        "#;
        let findings = run("async-trait", rust, "");
        assert_eq!(
            detail(
                &findings,
                "missing kafka_consumer_ConsumerRebalanceListener_on_partitions_revoked_fn_t"
            ),
            "expected `type kafka_consumer_ConsumerRebalanceListener_on_partitions_revoked_fn_t = Option<unsafe extern \"C\" \
             fn(self: *mut c_void, partitions: *const kafka_List_t, cancellation_token: *const kafka_CancellationToken_t, \
             callback_id: i64)>`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_consumer_Consumer__set_callback_result"),
            "expected `fn(self: *const kafka_consumer_Consumer_t, callback_id: i64, result: *mut c_void, \
             error: *mut kafka_common_Error_t)`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_consumer_Consumer_subscribe"),
            "expected `fn(self: *mut kafka_consumer_Consumer_t, topics: *const kafka_List_t, \
             listener: *mut kafka_consumer_ConsumerRebalanceListener_t, cancellation_token: *const kafka_CancellationToken_t, \
             out_err: *mut *mut kafka_common_Error_t)`"
        );
        // The listener is never returned owned, so the interface's destroy comes
        // from `_new` alone; the client has no `_new` and no constructor returns
        // it here, so it has no destroy.
        assert!(keys(&findings).contains(&"missing kafka_consumer_ConsumerRebalanceListener_destroy"));
        assert!(
            !keys(&findings).contains(&"missing kafka_consumer_Consumer_destroy"),
            "{findings:?}"
        );
    }

    #[test]
    fn test_async_only_interface_expects_only_the_reported_constructor() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                pub mod serialization {
                    #[doc(alias = "org.apache.kafka.common.serialization.Deserializer")]
                    pub trait Deserializer: Send + Sync {
                        async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<String, crate::common::Error>;
                        async fn close(&mut self) {}
                    }
                    #[doc(alias = "rust-only")]
                    pub struct Holder;
                    impl Holder { pub fn new(deserializer: Box<dyn Deserializer>) -> Self { Holder } }
                }
            }
        "#;
        let findings = run("async-only", rust, "");
        let prefix = "kafka_common_serialization_Deserializer";
        for absent in [
            format!("{prefix}_new"),
            format!("{prefix}_deserialize_fn_t"),
            format!("{prefix}_close_fn_t"),
        ] {
            assert!(
                !keys(&findings).contains(&format!("missing {absent}").as_str()),
                "{absent} is not expected: {findings:?}"
            );
        }
        assert_eq!(
            detail(&findings, &format!("missing {prefix}_deserialize_async_fn_t")),
            format!(
                "expected `type {prefix}_deserialize_async_fn_t = Option<unsafe extern \"C\" fn(self: *mut c_void, topic: \
                 *const c_char, data: kafka_Bytes_t, cancellation_token: *const kafka_CancellationToken_t, \
                 callback_id: i64)>`"
            )
        );
        assert_eq!(
            detail(&findings, &format!("missing {prefix}_close_async_fn_t")),
            format!(
                "expected `type {prefix}_close_async_fn_t = Option<unsafe extern \"C\" fn(self: *mut c_void, \
                 cancellation_token: *const kafka_CancellationToken_t, callback_id: i64)>`"
            )
        );
        assert_eq!(
            detail(&findings, &format!("missing {prefix}_new_async")),
            format!(
                "expected `fn(self: *mut c_void, deserialize: {prefix}_deserialize_async_fn_t, close: \
                 {prefix}_close_async_fn_t) -> *mut {prefix}_t`"
            )
        );
        assert_eq!(
            detail(&findings, &format!("missing {prefix}__is_async")),
            format!("expected `fn(self: *const {prefix}_t) -> i8`")
        );
        assert_eq!(
            detail(&findings, &format!("missing {prefix}__set_callback_result")),
            format!(
                "expected `fn(self: *const {prefix}_t, callback_id: i64, result: *mut c_void, error: *mut \
                 kafka_common_Error_t)`"
            )
        );
        assert!(keys(&findings).contains(&"missing kafka_common_serialization_Deserializer_deserialize_cb_t"));
    }

    const AS_RUST: &str = r#"
        pub mod common {
            pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
            pub use error::Error;
            pub mod serialization {
                #[doc(alias = "org.apache.kafka.common.serialization.Serializer")]
                pub trait Serializer<T: ?Sized> {
                    fn serialize(&self, topic: &str, data: Option<&T>) -> Result<Option<Vec<u8>>, crate::common::Error>;
                }
                #[doc(alias = "org.apache.kafka.common.serialization.StringSerializer")]
                pub struct StringSerializer;
                impl StringSerializer { pub fn new() -> Self { StringSerializer } }
                impl Serializer<str> for StringSerializer {
                    async fn serialize(&self, topic: &str, data: Option<&str>) -> Result<Option<Vec<u8>>, crate::common::Error> { Ok(None) }
                }
                impl Serializer<String> for StringSerializer {
                    async fn serialize(&self, topic: &str, data: Option<&String>) -> Result<Option<Vec<u8>>, crate::common::Error> { Ok(None) }
                }
            }
        }
    "#;

    const AS_FFI: &str = r#"
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_Bytes_t { data: *const u8, len: i32 }
        #[repr(C)] pub struct kafka_common_serialization_Serializer_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_serialization_Serializer_serialize(this: *const kafka_common_serialization_Serializer_t, topic: *const c_char, data: *const c_void, out_err: *mut *mut kafka_common_Error_t) -> kafka_Bytes_t { kafka_Bytes_t { data: std::ptr::null(), len: 0 } }
        #[repr(C)] pub struct kafka_common_serialization_StringSerializer_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_serialization_StringSerializer_new() -> *mut kafka_common_serialization_StringSerializer_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_serialization_StringSerializer_destroy(this: *mut kafka_common_serialization_StringSerializer_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_serialization_StringSerializer__as_Serializer(this: *const kafka_common_serialization_StringSerializer_t) -> *const kafka_common_serialization_Serializer_t { std::ptr::null() }
    "#;

    #[test]
    fn test_as_view_once_per_struct_trait_pair() {
        let findings = run("as-ok", AS_RUST, AS_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    /// A view of a mutable trait returns the mutable view and takes the
    /// handle `*mut`, unless it is listed in `CONST_SELF_VIEWS`, which takes
    /// it `*const`.
    #[test]
    fn test_const_self_view_of_a_mutable_trait() {
        let rust = r#"
            pub mod common {
                pub mod header {
                    #[doc(alias = "org.apache.kafka.common.header.Headers")]
                    pub trait Headers {
                        fn remove(&mut self, key: &str);
                    }
                    pub mod internals {
                        #[doc(alias = "org.apache.kafka.common.header.internals.RecordHeaders")]
                        pub struct RecordHeaders;
                        impl RecordHeaders { pub fn new() -> Self { RecordHeaders } }
                        impl super::Headers for RecordHeaders { fn remove(&mut self, key: &str) {} }
                        #[doc(alias = "org.apache.kafka.common.header.internals.OtherHeaders")]
                        pub struct OtherHeaders;
                        impl OtherHeaders { pub fn new() -> Self { OtherHeaders } }
                        impl super::Headers for OtherHeaders { fn remove(&mut self, key: &str) {} }
                    }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_header_Headers_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_Headers_remove(this: *mut kafka_common_header_Headers_t, key: *const c_char) {}
            #[repr(C)] pub struct kafka_common_header_internals_RecordHeaders_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_RecordHeaders_new() -> *mut kafka_common_header_internals_RecordHeaders_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_RecordHeaders_destroy(this: *mut kafka_common_header_internals_RecordHeaders_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_RecordHeaders__as_Headers(this: *const kafka_common_header_internals_RecordHeaders_t) -> *mut kafka_common_header_Headers_t { std::ptr::null_mut() }
            #[repr(C)] pub struct kafka_common_header_internals_OtherHeaders_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_OtherHeaders_new() -> *mut kafka_common_header_internals_OtherHeaders_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_OtherHeaders_destroy(this: *mut kafka_common_header_internals_OtherHeaders_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_header_internals_OtherHeaders__as_Headers(this: *const kafka_common_header_internals_OtherHeaders_t) -> *mut kafka_common_header_Headers_t { std::ptr::null_mut() }
        "#;
        let findings = run("const-self-view", rust, ffi);
        assert_eq!(
            keys(&findings),
            ["shape kafka_common_header_internals_OtherHeaders__as_Headers"],
            "{findings:#?}"
        );
        assert_eq!(
            detail(&findings, "shape kafka_common_header_internals_OtherHeaders__as_Headers"),
            "expected `fn(self: *mut kafka_common_header_internals_OtherHeaders_t) \
             -> *mut kafka_common_header_Headers_t`, found `fn(this: *const \
             kafka_common_header_internals_OtherHeaders_t) -> *mut kafka_common_header_Headers_t`"
        );
    }

    #[test]
    fn test_missing_as_view_and_as_view_without_impl() {
        let ffi = AS_FFI.replace("StringSerializer__as_Serializer", "StringSerializer__as_Deserializer");
        let findings = run("as-bad", AS_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_serialization_StringSerializer__as_Serializer",
                "unexpected kafka_common_serialization_StringSerializer__as_Deserializer",
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_serialization_StringSerializer__as_Serializer"),
            "expected `fn(self: *const kafka_common_serialization_StringSerializer_t) \
             -> *const kafka_common_serialization_Serializer_t`"
        );
    }

    /// Supertraits, a blanket impl, a trait carried by an enum variant, data
    /// variants and a closure adapter: the metrics module in miniature.
    const METRICS_RUST: &str = r#"
        pub mod common {
            pub mod metrics {
                #[doc(alias = "org.apache.kafka.common.metrics.Stat")]
                pub trait Stat: Send + Sync { fn record(&self, value: f64, time_ms: i64); }
                #[doc(alias = "org.apache.kafka.common.metrics.Measurable")]
                pub trait Measurable: Send + Sync { fn measure(&self, now: i64) -> f64; }
                #[doc(alias = "org.apache.kafka.common.metrics.MeasurableStat")]
                pub trait MeasurableStat: Stat + Measurable {}
                impl<T: Stat + Measurable> MeasurableStat for T {}
                #[doc(alias = "org.apache.kafka.common.metrics.Gauge")]
                pub trait Gauge: Send + Sync { fn value(&self, now: i64) -> f64; }
                #[doc(alias = "rust-only")]
                pub struct ClosureGauge<F>(F) where F: Fn(i64) -> f64 + Send + Sync;
                impl<F> ClosureGauge<F> where F: Fn(i64) -> f64 + Send + Sync { pub fn new(f: F) -> Self { ClosureGauge(f) } }
                impl<F> Gauge for ClosureGauge<F> where F: Fn(i64) -> f64 + Send + Sync { fn value(&self, now: i64) -> f64 { (self.0)(now) } }
                #[doc(alias = "org.apache.kafka.common.metrics.MetricValueProvider")]
                pub enum MetricValueProvider { Measurable(Box<dyn Measurable>), Gauge(Box<dyn Gauge>) }
                #[doc(alias = "org.apache.kafka.common.metrics.Metrics")]
                pub struct Metrics;
                impl Metrics {
                    pub fn new() -> Self { Metrics }
                    pub fn add(&self, stat: Box<dyn MeasurableStat>) {}
                    pub fn add_provider(&self, provider: MetricValueProvider) {}
                }
                pub mod stats {
                    #[doc(alias = "org.apache.kafka.common.metrics.stats.Avg")]
                    pub struct Avg;
                    impl Avg { pub fn new() -> Self { Avg } }
                    impl super::Stat for Avg { fn record(&self, value: f64, time_ms: i64) {} }
                    impl super::Measurable for Avg { fn measure(&self, now: i64) -> f64 { 0.0 } }
                }
            }
        }
    "#;

    const METRICS_FFI: &str = r#"
        #[repr(C)] pub struct kafka_common_metrics_Stat_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Stat_record(this: *const kafka_common_metrics_Stat_t, value: f64, time_ms: i64) {}
        #[repr(C)] pub struct kafka_common_metrics_Measurable_t { _p: [u8; 0] }
        pub type kafka_common_metrics_Measurable_measure_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, now: i64) -> f64>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Measurable_new(this: *mut c_void, measure: kafka_common_metrics_Measurable_measure_fn_t) -> *mut kafka_common_metrics_Measurable_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Measurable_measure(this: *const kafka_common_metrics_Measurable_t, now: i64) -> f64 { 0.0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Measurable_destroy(this: *mut kafka_common_metrics_Measurable_t) {}
        #[repr(C)] pub struct kafka_common_metrics_MeasurableStat_t { _p: [u8; 0] }
        pub type kafka_common_metrics_MeasurableStat_record_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, value: f64, time_ms: i64)>;
        pub type kafka_common_metrics_MeasurableStat_measure_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, now: i64) -> f64>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MeasurableStat_new(this: *mut c_void, record: kafka_common_metrics_MeasurableStat_record_fn_t, measure: kafka_common_metrics_MeasurableStat_measure_fn_t) -> *mut kafka_common_metrics_MeasurableStat_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MeasurableStat_record(this: *const kafka_common_metrics_MeasurableStat_t, value: f64, time_ms: i64) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MeasurableStat_measure(this: *const kafka_common_metrics_MeasurableStat_t, now: i64) -> f64 { 0.0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MeasurableStat_destroy(this: *mut kafka_common_metrics_MeasurableStat_t) {}
        #[repr(C)] pub struct kafka_common_metrics_Gauge_t { _p: [u8; 0] }
        pub type kafka_common_metrics_Gauge_value_fn_t = Option<unsafe extern "C" fn(this: *mut c_void, now: i64) -> f64>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Gauge_new(this: *mut c_void, value: kafka_common_metrics_Gauge_value_fn_t) -> *mut kafka_common_metrics_Gauge_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Gauge_value(this: *const kafka_common_metrics_Gauge_t, now: i64) -> f64 { 0.0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Gauge_destroy(this: *mut kafka_common_metrics_Gauge_t) {}
        #[repr(C)] pub struct kafka_common_metrics_MetricValueProvider_t { _p: [u8; 0] }
        #[repr(C)] pub enum kafka_common_metrics_MetricValueProvider_e { kafka_common_metrics_MetricValueProvider_MEASURABLE, kafka_common_metrics_MetricValueProvider_GAUGE }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MetricValueProvider__enum(this: *const kafka_common_metrics_MetricValueProvider_t) -> kafka_common_metrics_MetricValueProvider_e { kafka_common_metrics_MetricValueProvider_e::kafka_common_metrics_MetricValueProvider_GAUGE }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MetricValueProvider_measurable(value: *mut kafka_common_metrics_Measurable_t) -> *mut kafka_common_metrics_MetricValueProvider_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MetricValueProvider_gauge(value: *mut kafka_common_metrics_Gauge_t) -> *mut kafka_common_metrics_MetricValueProvider_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_MetricValueProvider_destroy(this: *mut kafka_common_metrics_MetricValueProvider_t) {}
        #[repr(C)] pub struct kafka_common_metrics_Metrics_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Metrics_new() -> *mut kafka_common_metrics_Metrics_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Metrics_add(this: *const kafka_common_metrics_Metrics_t, stat: *mut kafka_common_metrics_MeasurableStat_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Metrics_add_provider(this: *const kafka_common_metrics_Metrics_t, provider: *const kafka_common_metrics_MetricValueProvider_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_Metrics_destroy(this: *mut kafka_common_metrics_Metrics_t) {}
        #[repr(C)] pub struct kafka_common_metrics_stats_Avg_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_stats_Avg_new() -> *mut kafka_common_metrics_stats_Avg_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_stats_Avg__as_Stat(this: *const kafka_common_metrics_stats_Avg_t) -> *const kafka_common_metrics_Stat_t { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_stats_Avg__as_Measurable(this: *const kafka_common_metrics_stats_Avg_t) -> *const kafka_common_metrics_Measurable_t { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_stats_Avg__as_MeasurableStat(this: *const kafka_common_metrics_stats_Avg_t) -> *const kafka_common_metrics_MeasurableStat_t { std::ptr::null() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_metrics_stats_Avg_destroy(this: *mut kafka_common_metrics_stats_Avg_t) {}
    "#;

    #[test]
    fn test_metrics_shapes_pass() {
        let findings = run("metrics-ok", METRICS_RUST, METRICS_FFI);
        assert!(findings.is_empty(), "{findings:?}");
    }

    #[test]
    fn test_closure_adapter_struct_expects_nothing() {
        let ffi = format!(
            "{METRICS_FFI}
            #[repr(C)] pub struct kafka_common_metrics_ClosureGauge_t {{ _p: [u8; 0] }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_metrics_ClosureGauge_new(f: *const c_void) -> *mut kafka_common_metrics_ClosureGauge_t {{ std::ptr::null_mut() }}"
        );
        let findings = run("metrics-closure", METRICS_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "unexpected kafka_common_metrics_ClosureGauge_new",
                "unexpected kafka_common_metrics_ClosureGauge_t",
            ]
        );
    }

    #[test]
    fn test_functional_interface_trait_takes_its_handle_owned() {
        // `then_apply` takes Java's `KafkaFuture.BaseFunction` as a trait bound:
        // the function crosses as a consumed `*mut` handle, the generic argument
        // as a borrowed `void *`, the result as an owned one; an item the trait
        // does not stand behind is unexpected. The interface has both forms
        // (`SYNC_AND_ASYNC_INTERFACES`): the synchronous `_new` and the queued
        // `_new_async`, which reports through a reporter taking no handle.
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                #[doc(alias = "org.apache.kafka.common.KafkaFuture")]
                pub struct KafkaFuture<T>(T);
                impl<T> KafkaFuture<T> {
                    pub fn then_apply<R, F: BaseFunction<T, R>>(&self, function: F) -> KafkaFuture<R> { unimplemented!() }
                }
                pub mod kafka_future {
                    use crate::common::Error;
                    #[doc(alias = "org.apache.kafka.common.KafkaFuture$BaseFunction")]
                    pub trait BaseFunction<A, B> {
                        #[doc(alias = "org.apache.kafka.common.KafkaFuture$BaseFunction#apply")]
                        fn apply(&self, a: A) -> Result<B, Error>;
                    }
                }
                pub use kafka_future::BaseFunction;
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_KafkaFuture_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_common_KafkaFuture_BaseFunction_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            pub type kafka_common_KafkaFuture_BaseFunction_apply_fn_t = Option<unsafe extern "C" fn(self_: *mut c_void, a: *const c_void, out_err: *mut *mut kafka_common_Error_t) -> *mut c_void>;
            pub type kafka_common_KafkaFuture_BaseFunction_apply_async_fn_t = Option<unsafe extern "C" fn(self_: *mut c_void, a: *const c_void, callback_id: i64)>;
            #[unsafe(no_mangle)] pub extern "C" fn kafka_common_KafkaFuture_BaseFunction_new(self_: *mut c_void, apply: kafka_common_KafkaFuture_BaseFunction_apply_fn_t) -> *mut kafka_common_KafkaFuture_BaseFunction_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub extern "C" fn kafka_common_KafkaFuture_BaseFunction_new_async(self_: *mut c_void, apply: kafka_common_KafkaFuture_BaseFunction_apply_async_fn_t) -> *mut kafka_common_KafkaFuture_BaseFunction_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction__set_callback_result(callback_id: i64, result: *mut c_void, error: *mut kafka_common_Error_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction_apply(self_: *const kafka_common_KafkaFuture_BaseFunction_t, a: *const c_void, out_err: *mut *mut kafka_common_Error_t) -> *mut c_void { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction_destroy(self_: *mut kafka_common_KafkaFuture_BaseFunction_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction_stray(self_: *mut kafka_common_KafkaFuture_BaseFunction_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_then_apply(self_: *const kafka_common_KafkaFuture_t, function: *const kafka_common_KafkaFuture_BaseFunction_t) -> *mut kafka_common_KafkaFuture_t { std::ptr::null_mut() }
        "#;
        let findings = run("functional-interface", rust, ffi);
        let keys: Vec<&str> = keys(&findings)
            .into_iter()
            .filter(|k| k.contains("BaseFunction") || k.contains("then_apply"))
            .collect();
        assert_eq!(
            keys,
            [
                "shape kafka_common_KafkaFuture_then_apply",
                "unexpected kafka_common_KafkaFuture_BaseFunction_stray",
            ]
        );
        assert_eq!(
            detail(&findings, "shape kafka_common_KafkaFuture_then_apply"),
            "expected `fn(self: *const kafka_common_KafkaFuture_t, function: *mut kafka_common_KafkaFuture_BaseFunction_t) \
             -> *mut kafka_common_KafkaFuture_t`, found `fn(self_: *const kafka_common_KafkaFuture_t, function: *const \
             kafka_common_KafkaFuture_BaseFunction_t) -> *mut kafka_common_KafkaFuture_t`"
        );
    }

    #[test]
    fn test_reported_interface_matches_its_c_surface() {
        // `Producer::send_with_callback` takes Java's `Callback`, a reported
        // interface with both forms: its `_async_fn_t` takes a trailing
        // `callback_id`, its synchronous `_fn_t` does not, its invoker has a
        // `_cb` twin, and nothing else is admitted.
        let findings = run("callback-interface", PRODUCER_CALLBACK_RUST, PRODUCER_CALLBACK_FFI);
        let keys: Vec<&str> = keys(&findings)
            .into_iter()
            .filter(|k| k.contains("Callback") || k.contains("send_with_callback") || k.contains("callback_result"))
            .collect();
        assert_eq!(keys, ["unexpected kafka_producer_Callback_stray"]);
    }

    #[test]
    fn test_reported_interface_fn_t_takes_callback_id() {
        let ffi = PRODUCER_CALLBACK_FFI.replace(", callback_id: i64)>;", ")>;");
        let findings = run("callback-fn-t", PRODUCER_CALLBACK_RUST, &ffi);
        assert_eq!(
            detail(&findings, "shape kafka_producer_Callback_on_completion_async_fn_t"),
            "expected `type kafka_producer_Callback_on_completion_async_fn_t = Option<unsafe extern \"C\" fn(self: *mut c_void, \
             offset: i64, error: *const kafka_common_Error_t, callback_id: i64)>`, found `Option<fn(self_: *mut c_void, \
             offset: i64, error: *const kafka_common_Error_t)>`"
        );
    }

    /// No call runs a delivery callback, which fires when its record
    /// completes, so neither of its forms takes a cancellation token: a
    /// typedef with one is a shape finding.
    #[test]
    fn test_delivery_callback_fn_t_takes_no_cancellation_token() {
        let ffi = PRODUCER_CALLBACK_FFI.replace(
            ", callback_id: i64)>;",
            ", cancellation_token: *const kafka_CancellationToken_t, callback_id: i64)>;",
        );
        let findings = run("callback-fn-t-token", PRODUCER_CALLBACK_RUST, &ffi);
        assert_eq!(
            detail(&findings, "shape kafka_producer_Callback_on_completion_async_fn_t"),
            "expected `type kafka_producer_Callback_on_completion_async_fn_t = Option<unsafe extern \"C\" fn(self: *mut c_void, \
             offset: i64, error: *const kafka_common_Error_t, callback_id: i64)>`, found `Option<fn(self_: *mut c_void, \
             offset: i64, error: *const kafka_common_Error_t, cancellation_token: *const kafka_CancellationToken_t, \
             callback_id: i64)>`"
        );
    }

    /// An interface with both forms expects each constructor and each
    /// typedef: the synchronous form takes `out_err` and no `callback_id`, the
    /// queued form the same parameters and `callback_id`.
    #[test]
    fn test_sync_and_async_interface_expects_both_forms() {
        let ffi = PRODUCER_CALLBACK_FFI
            .lines()
            .filter(|l| !l.contains("fn kafka_producer_Callback_new("))
            .collect::<Vec<_>>()
            .join("\n")
            .replace(
                "offset: i64, error: *const kafka_common_Error_t, out_err: *mut *mut kafka_common_Error_t)>;",
                "offset: i64, error: *const kafka_common_Error_t, callback_id: i64)>;",
            );
        let findings = run("callback-both-forms", PRODUCER_CALLBACK_RUST, &ffi);
        assert_eq!(
            detail(&findings, "missing kafka_producer_Callback_new"),
            "expected `fn(self: *mut c_void, on_completion: kafka_producer_Callback_on_completion_fn_t) -> \
             *mut kafka_producer_Callback_t`"
        );
        assert_eq!(
            detail(&findings, "shape kafka_producer_Callback_on_completion_fn_t"),
            "expected `type kafka_producer_Callback_on_completion_fn_t = Option<unsafe extern \"C\" fn(self: *mut c_void, \
             offset: i64, error: *const kafka_common_Error_t, out_err: *mut *mut kafka_common_Error_t)>`, found \
             `Option<fn(self_: *mut c_void, offset: i64, error: *const kafka_common_Error_t, callback_id: i64)>`"
        );
    }

    #[test]
    fn test_reported_interface_expects_the_client_set_callback_result() {
        // The `Callback` implementation reports through the producer's
        // `__set_callback_result`, so the client trait expects it although no
        // interface it accepts has an async method.
        let ffi = PRODUCER_CALLBACK_FFI
            .lines()
            .filter(|l| !l.contains("fn kafka_producer_Producer__set_callback_result("))
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("callback-report-missing", PRODUCER_CALLBACK_RUST, &ffi);
        assert!(keys(&findings).contains(&"missing kafka_producer_Producer__set_callback_result"));
        assert_eq!(
            detail(&findings, "missing kafka_producer_Producer__set_callback_result"),
            "expected `fn(self: *const kafka_producer_Producer_t, callback_id: i64, result: *mut c_void, \
             error: *mut kafka_common_Error_t)`"
        );
    }

    #[test]
    fn test_reported_interface_checks_the_set_callback_result_shape() {
        // The three-parameter form of before the report carried its error is
        // the wrong shape.
        let ffi = PRODUCER_CALLBACK_FFI.replace(
            "callback_id: i64, result: *mut c_void, error: *mut kafka_common_Error_t) {}",
            "callback_id: i64, result: *mut c_void) {}",
        );
        let findings = run("callback-report-shape", PRODUCER_CALLBACK_RUST, &ffi);
        assert!(keys(&findings).contains(&"shape kafka_producer_Producer__set_callback_result"));
    }

    #[test]
    fn test_only_a_reported_interface_admits_an_invoker_cb_twin() {
        // `KafkaFuture.BaseFunction` is not reported: its invoker waits for
        // nothing, so a `_cb` twin of it is unexpected.
        let rust = r#"
            pub mod common {
                #[doc(alias = "org.apache.kafka.common.KafkaFuture")]
                pub struct KafkaFuture<T>(T);
                pub mod kafka_future {
                    #[doc(alias = "org.apache.kafka.common.KafkaFuture$BaseFunction")]
                    pub trait BaseFunction<A, B> {
                        #[doc(alias = "org.apache.kafka.common.KafkaFuture$BaseFunction#apply")]
                        fn apply(&self, a: A) -> B;
                    }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_KafkaFuture_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_common_KafkaFuture_BaseFunction_t { _p: [u8; 0] }
            pub type kafka_common_KafkaFuture_BaseFunction_apply_cb_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction_apply(self_: *const kafka_common_KafkaFuture_BaseFunction_t, a: *const c_void) -> *mut c_void { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_KafkaFuture_BaseFunction_apply_cb(self_: *const kafka_common_KafkaFuture_BaseFunction_t, a: *const c_void, cb: kafka_common_KafkaFuture_BaseFunction_apply_cb_t, opaque: *mut c_void) {}
        "#;
        let findings = run("closure-cb-twin", rust, ffi);
        let keys: Vec<&str> = keys(&findings)
            .into_iter()
            .filter(|k| k.contains("BaseFunction_apply_cb"))
            .collect();
        assert_eq!(
            keys,
            [
                "unexpected kafka_common_KafkaFuture_BaseFunction_apply_cb",
                "unexpected kafka_common_KafkaFuture_BaseFunction_apply_cb_t",
            ]
        );
    }

    /// A `Producer` client trait taking Java's `Callback`.
    const PRODUCER_CALLBACK_RUST: &str = r#"
        pub mod common {
            pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
            pub use error::Error;
        }
        pub mod producer {
            use crate::common::Error;
            #[doc(alias = "org.apache.kafka.clients.producer.Callback")]
            pub trait Callback: Send + Sync {
                #[doc(alias = "org.apache.kafka.clients.producer.Callback#onCompletion")]
                fn on_completion(self: Box<Self>, offset: i64, error: Option<&Error>);
            }
            #[doc(alias = "org.apache.kafka.clients.producer.Producer")]
            pub trait Producer<K, V> {
                fn send_with_callback(&self, record: K, callback: Option<Box<dyn Callback>>) -> i32;
            }
        }
    "#;

    /// The C surface of [`PRODUCER_CALLBACK_RUST`], with a stray function.
    const PRODUCER_CALLBACK_FFI: &str = r#"
        #[repr(C)] pub struct kafka_producer_Producer_t { _p: [u8; 0] }
        #[repr(C)] pub struct kafka_producer_Callback_t { _p: [u8; 0] }
        #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
        pub type kafka_producer_Callback_on_completion_async_fn_t = Option<unsafe extern "C" fn(self_: *mut c_void, offset: i64, error: *const kafka_common_Error_t, callback_id: i64)>;
        pub type kafka_producer_Callback_on_completion_fn_t = Option<unsafe extern "C" fn(self_: *mut c_void, offset: i64, error: *const kafka_common_Error_t, out_err: *mut *mut kafka_common_Error_t)>;
        pub type kafka_producer_Callback_on_completion_cb_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub extern "C" fn kafka_producer_Callback_new(self_: *mut c_void, on_completion: kafka_producer_Callback_on_completion_fn_t) -> *mut kafka_producer_Callback_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub extern "C" fn kafka_producer_Callback_new_async(self_: *mut c_void, on_completion: kafka_producer_Callback_on_completion_async_fn_t) -> *mut kafka_producer_Callback_t { std::ptr::null_mut() }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Callback_on_completion(self_: *mut kafka_producer_Callback_t, offset: i64, error: *const kafka_common_Error_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Callback_on_completion_cb(self_: *mut kafka_producer_Callback_t, offset: i64, error: *const kafka_common_Error_t, cb: kafka_producer_Callback_on_completion_cb_t, opaque: *mut c_void) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Callback_destroy(self_: *mut kafka_producer_Callback_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Callback_stray(self_: *mut kafka_producer_Callback_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer_send_with_callback(self_: *const kafka_producer_Producer_t, record: *const c_void, callback: *mut kafka_producer_Callback_t) -> i32 { 0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__set_callback_result(self_: *const kafka_producer_Producer_t, callback_id: i64, result: *mut c_void, error: *mut kafka_common_Error_t) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_Producer__execute_callbacks(self_: *const kafka_producer_Producer_t) -> i32 { 0 }
    "#;

    #[test]
    fn test_interface_lists_supertrait_methods() {
        let ffi = METRICS_FFI
            .lines()
            .filter(|l| {
                !l.contains("fn kafka_common_metrics_MeasurableStat_new(")
                    && !l.contains("fn kafka_common_metrics_MeasurableStat_record(")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("metrics-supertraits", METRICS_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_metrics_MeasurableStat_new",
                "missing kafka_common_metrics_MeasurableStat_record",
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_metrics_MeasurableStat_new"),
            "expected `fn(self: *mut c_void, record: kafka_common_metrics_MeasurableStat_record_fn_t, \
             measure: kafka_common_metrics_MeasurableStat_measure_fn_t) -> *mut kafka_common_metrics_MeasurableStat_t`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_metrics_MeasurableStat_record"),
            "expected `fn(self: *const kafka_common_metrics_MeasurableStat_t, value: f64, time_ms: i64)`"
        );
    }

    #[test]
    fn test_enum_payload_trait_is_accepted_and_data_variants_have_constructors() {
        let ffi = METRICS_FFI
            .lines()
            .filter(|l| {
                !l.contains("fn kafka_common_metrics_Gauge_new(")
                    && !l.contains("fn kafka_common_metrics_MetricValueProvider_gauge(")
                    && !l.contains("fn kafka_common_metrics_MetricValueProvider__enum(")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("metrics-payload", METRICS_RUST, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_common_metrics_Gauge_new",
                "missing kafka_common_metrics_MetricValueProvider__enum",
                "missing kafka_common_metrics_MetricValueProvider_gauge",
            ]
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_metrics_MetricValueProvider_gauge"),
            "expected `fn(value: *mut kafka_common_metrics_Gauge_t) -> *mut kafka_common_metrics_MetricValueProvider_t`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_metrics_MetricValueProvider__enum"),
            "expected `fn(self: *const kafka_common_metrics_MetricValueProvider_t) -> kafka_common_metrics_MetricValueProvider_e`"
        );
    }

    #[test]
    fn test_blanket_impl_yields_as_view() {
        let ffi = METRICS_FFI
            .lines()
            .filter(|l| !l.contains("fn kafka_common_metrics_stats_Avg__as_MeasurableStat("))
            .collect::<Vec<_>>()
            .join("\n");
        let findings = run("metrics-blanket", METRICS_RUST, &ffi);
        assert_eq!(keys(&findings), ["missing kafka_common_metrics_stats_Avg__as_MeasurableStat"]);
        assert_eq!(
            detail(&findings, "missing kafka_common_metrics_stats_Avg__as_MeasurableStat"),
            "expected `fn(self: *const kafka_common_metrics_stats_Avg_t) -> *const kafka_common_metrics_MeasurableStat_t`"
        );
    }

    #[test]
    fn test_unknown_suffix_and_untranslated_type_are_unexpected() {
        let ffi = format!(
            "{TOPIC_PARTITION_FFI}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicPartition_hash(this: *const kafka_common_TopicPartition_t) -> i32 {{ 0 }}
            #[repr(C)] pub struct kafka_common_Node_t {{ _p: [u8; 0] }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_consumer_string_destroy(s: *mut c_char) {{}}
            #[doc(alias = \"rust-only\")]
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_string_destroy(s: *mut c_char) {{}}
            #[doc(alias = \"rust-only\")]
            #[repr(C)] pub struct kafka_List_t {{ _p: [u8; 0] }}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_List_size(this: *const kafka_List_t) -> i32 {{ 0 }}"
        );
        let findings = run("unexpected", TOPIC_PARTITION, &ffi);
        assert_eq!(
            keys(&findings),
            [
                "unexpected kafka_common_Node_t",
                "unexpected kafka_common_TopicPartition_hash",
                "unexpected kafka_consumer_string_destroy",
            ]
        );
    }

    #[test]
    fn test_banned_scalars_in_signatures_and_typedefs() {
        let ffi = format!(
            "{TOPIC_PARTITION_FFI}
            #[unsafe(no_mangle)] pub unsafe extern \"C\" fn kafka_common_TopicPartition_is_null(this: *const kafka_common_TopicPartition_t, data: *const u8, len: usize) -> bool {{ false }}
            pub type kafka_common_TopicPartition_done_cb_t = unsafe extern \"C\" fn(ok: bool, opaque: *mut c_void);"
        );
        let findings = run("scalars", TOPIC_PARTITION, &ffi);
        assert_eq!(
            detail(&findings, "scalar kafka_common_TopicPartition_is_null"),
            "uses `bool`, `u8`, `usize`; use the signed fixed-width integer of the same role, `i8` for a boolean"
        );
        assert!(keys(&findings).contains(&"scalar kafka_common_TopicPartition_done_cb_t"));
        // A `u8` inside `kafka_Bytes_t`'s definition is a struct field, never a
        // signature, so it is not scanned.
        let bytes = format!("{TOPIC_PARTITION_FFI}\n#[doc(alias = \"rust-only\")] #[repr(C)] pub struct kafka_Bytes_t {{ data: *const u8, len: i32 }}");
        assert!(run("bytes-struct", TOPIC_PARTITION, &bytes).is_empty());
    }

    #[test]
    fn test_baseline_waives_keys_and_prefixes_and_reports_stale_lines() {
        let baseline = Baseline {
            file: "ffi-baseline.txt".to_string(),
            keys: ["missing kafka_a_B_t".to_string(), "missing kafka_a_B_gone".to_string()].into(),
            prefixes: vec!["kafka_admin_".to_string(), "kafka_nothing_".to_string()],
            duplicates: vec!["missing kafka_a_B_t".to_string()],
        };
        let finding = |kind, symbol: &str| Finding {
            kind,
            symbol: symbol.to_string(),
            file: "f".to_string(),
            detail: String::new(),
        };
        let kept = baseline.apply(vec![
            finding("missing", "kafka_a_B_t"),
            finding("missing", "kafka_admin_Foo_bar"),
            finding("shape", "kafka_a_B_t"),
        ]);
        let keys: Vec<String> = kept.iter().map(Finding::key).collect();
        assert_eq!(
            keys,
            [
                "shape kafka_a_B_t",
                "baseline missing kafka_a_B_gone",
                "baseline prefix:kafka_nothing_",
                "baseline missing kafka_a_B_t",
            ]
        );
    }

    // --- one test per mapping family -------------------------------------

    /// Runs `Mapper::map_type` on `ty` with `TopicPartition` (a struct),
    /// `Serializer` (a trait) and `OffsetSpec` (a unit enum) known.
    fn map(ty: &str, dir: Dir) -> Result<String, String> {
        let by_name: BTreeMap<String, Vec<(String, TypeClass)>> = [
            ("TopicPartition", "kafka_common_TopicPartition", TypeClass::Struct),
            ("Serializer", "kafka_common_serialization_Serializer", TypeClass::Trait),
            ("OffsetSpec", "kafka_admin_OffsetSpec", TypeClass::UnitEnum),
            ("Error", "kafka_common_Error", TypeClass::Struct),
        ]
        .into_iter()
        .map(|(n, p, c)| (n.to_string(), vec![(p.to_string(), c)]))
        .collect();
        let aliases: BTreeMap<String, (BTreeSet<String>, syn::Type)> = [
            ("Callback", BTreeSet::new(), "Box<dyn FnOnce(Option<&TopicPartition>) + Send>"),
            ("PollTask", ["T".to_string()].into(), "Box<dyn Serializer<T>>"),
            ("Topic", BTreeSet::new(), "Arc<str>"),
        ]
        .into_iter()
        .map(|(n, g, t)| (n.to_string(), (g, syn::parse_str(t).unwrap())))
        .collect();
        let error_types = BTreeSet::new();
        let mapper = Mapper {
            by_name: &by_name,
            aliases: &aliases,
            error_types: &error_types,
            owner: "kafka_x_Owner",
            owner_name: "Owner",
            generics: [("K".to_string(), Vec::new())].into(),
        };
        mapper.map_type(&syn::parse_str(ty).unwrap(), dir).map(|c| c.render())
    }

    #[test]
    fn test_mapping_strings() {
        assert_eq!(map("&str", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("String", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("Option<&str>", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("impl Into<String>", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("impl Into<Arc<str>>", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("impl AsRef<[u8]>", Dir::In).unwrap(), "kafka_Bytes_t");
        assert_eq!(map("impl std::fmt::Display", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("impl ToString", Dir::In).unwrap(), "*const c_char");
        assert_eq!(map("&str", Dir::Out).unwrap(), "*const c_char");
        assert_eq!(map("String", Dir::Out).unwrap(), "*mut c_char");
        assert_eq!(map("Arc<str>", Dir::Out).unwrap(), "*mut c_char");
        assert_eq!(map("Option<String>", Dir::Out).unwrap(), "*mut c_char");
    }

    #[test]
    fn test_mapping_collections() {
        assert_eq!(map("Vec<String>", Dir::In).unwrap(), "*const kafka_List_t");
        assert_eq!(map("&[TopicPartition]", Dir::In).unwrap(), "*const kafka_List_t");
        assert_eq!(map("HashSet<String>", Dir::Out).unwrap(), "*mut kafka_List_t");
        assert_eq!(map("impl IntoIterator<Item = String>", Dir::In).unwrap(), "*const kafka_List_t");
        assert_eq!(map("&HashMap<String, String>", Dir::In).unwrap(), "*const kafka_Map_t");
        assert_eq!(map("HashMap<TopicPartition, i64>", Dir::Out).unwrap(), "*mut kafka_Map_t");
        assert_eq!(map("IndexMap<String, i64>", Dir::Out).unwrap(), "*mut kafka_Map_t");
        assert_eq!(map("IndexSet<String>", Dir::In).unwrap(), "*const kafka_List_t");
        assert_eq!(
            map("std::slice::Iter<'_, TopicPartition>", Dir::Out).unwrap(),
            "*mut kafka_List_t"
        );
    }

    #[test]
    fn test_mapping_follows_public_aliases() {
        // A plain alias, a generic one whose parameters become generic
        // arguments, and one over a closure, which stays unmapped.
        assert_eq!(map("Topic", Dir::In).unwrap(), "*const c_char");
        assert_eq!(
            map("PollTask<K>", Dir::In).unwrap(),
            "*mut kafka_common_serialization_Serializer_t"
        );
        assert_eq!(
            map("Callback", Dir::In).unwrap_err(),
            "closure `FnOnce(Option<&TopicPartition>) + Send`"
        );
    }

    #[test]
    fn test_result_with_an_error_payload_type_is_fallible() {
        // One payload is a plain struct, the other comes out of the error
        // macro, which syn sees as a macro invocation rather than a struct.
        let rust = r#"
            pub mod common {
                pub mod error {
                    pub enum Error {
                        LocalIllegalArgument(LocalIllegalArgumentError),
                        LocalIllegalState(LocalIllegalStateError),
                    }
                    pub struct LocalIllegalArgumentError;
                    message_only_error! {
                        #[doc(alias = "rust-only")]
                        LocalIllegalStateError
                    }
                }
                pub use error::{Error, LocalIllegalArgumentError, LocalIllegalStateError};
                type Offsets = HashMap<String, i64>;
                #[doc(alias = "org.apache.kafka.common.Cluster")]
                pub struct Cluster;
                impl Cluster {
                    pub fn with_id(id: &str) -> Result<Self, LocalIllegalArgumentError> { Ok(Cluster) }
                    pub fn set_id(self, id: &str) -> Cluster { self }
                    pub fn check(&self) -> Result<(), LocalIllegalStateError> { Ok(()) }
                    pub fn offsets(&self) -> Offsets { Offsets::new() }
                }
            }
        "#;
        let findings = run("payload-error", rust, "");
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_with_id"),
            "expected `fn(id: *const c_char, out_err: *mut *mut kafka_common_Error_t) -> *mut kafka_common_Cluster_t`"
        );
        // A fluent setter returning the owner by name mutates the handle in place.
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_set_id"),
            "expected `fn(self: *mut kafka_common_Cluster_t, id: *const c_char)`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_check"),
            "expected `fn(self: *const kafka_common_Cluster_t, out_err: *mut *mut kafka_common_Error_t)`"
        );
        // A private alias is transparent: the signature means its target.
        assert_eq!(
            detail(&findings, "missing kafka_common_Cluster_offsets"),
            "expected `fn(self: *const kafka_common_Cluster_t) -> *mut kafka_Map_t`"
        );
        // The macro's message-only type has no C type of its own.
        assert!(
            !findings.iter().any(|(key, _)| key.contains("LocalIllegalStateError")),
            "{findings:#?}"
        );
    }

    #[test]
    fn test_mapping_bytes_by_value() {
        assert_eq!(map("&[u8]", Dir::In).unwrap(), "kafka_Bytes_t");
        assert_eq!(map("Vec<u8>", Dir::Out).unwrap(), "kafka_Bytes_t");
        assert_eq!(map("Option<Vec<u8>>", Dir::Out).unwrap(), "kafka_Bytes_t");
        assert_eq!(map("&bytes::Bytes", Dir::In).unwrap(), "kafka_Bytes_t");
    }

    #[test]
    fn test_mapping_generics_to_void() {
        assert_eq!(map("K", Dir::In).unwrap(), "*const c_void");
        assert_eq!(map("Option<&K>", Dir::In).unwrap(), "*const c_void");
        assert_eq!(map("K", Dir::Out).unwrap(), "*mut c_void");
    }

    #[test]
    fn test_mapping_options_and_scalars() {
        assert_eq!(map("Option<i64>", Dir::Out).unwrap(), "i64");
        assert_eq!(map("Option<bool>", Dir::In).unwrap(), "i8");
        assert_eq!(map("bool", Dir::Out).unwrap(), "i8");
        assert_eq!(map("usize", Dir::Out).unwrap(), "i32");
        assert_eq!(map("Duration", Dir::In).unwrap(), "i64");
        assert_eq!(map("Option<std::time::Duration>", Dir::In).unwrap(), "i64");
        assert_eq!(
            map("Option<&TopicPartition>", Dir::Out).unwrap(),
            "*const kafka_common_TopicPartition_t"
        );
    }

    #[test]
    fn test_mapping_handles_and_interfaces() {
        assert_eq!(map("&TopicPartition", Dir::In).unwrap(), "*const kafka_common_TopicPartition_t");
        assert_eq!(
            map("&mut TopicPartition", Dir::In).unwrap(),
            "*mut kafka_common_TopicPartition_t"
        );
        // By value in: copied out of the caller's handle. By value out: owned.
        assert_eq!(map("TopicPartition", Dir::In).unwrap(), "*const kafka_common_TopicPartition_t");
        assert_eq!(
            map("Option<TopicPartition>", Dir::In).unwrap(),
            "*const kafka_common_TopicPartition_t"
        );
        assert_eq!(map("TopicPartition", Dir::Out).unwrap(), "*mut kafka_common_TopicPartition_t");
        assert_eq!(map("OffsetSpec", Dir::Out).unwrap(), "*const kafka_admin_OffsetSpec_t");
        assert_eq!(
            map("Box<dyn Serializer<K>>", Dir::In).unwrap(),
            "*mut kafka_common_serialization_Serializer_t"
        );
        assert_eq!(
            map("Arc<dyn Serializer<K>>", Dir::Out).unwrap(),
            "*mut kafka_common_serialization_Serializer_t"
        );
        assert_eq!(
            map("&dyn Serializer<K>", Dir::In).unwrap(),
            "*const kafka_common_serialization_Serializer_t"
        );
        assert_eq!(
            map("impl Serializer<K>", Dir::In).unwrap(),
            "*mut kafka_common_serialization_Serializer_t"
        );
        assert_eq!(map("Error", Dir::In).unwrap(), "*mut kafka_common_Error_t");
        assert_eq!(map("Option<&Error>", Dir::In).unwrap(), "*const kafka_common_Error_t");
        assert_eq!(map("Self", Dir::Out).unwrap(), "*mut kafka_x_Owner_t");
    }

    #[test]
    fn test_unit_enum_self_and_receiver_are_borrowed_singletons() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
                pub mod record {
                    use crate::common::Error;
                    #[doc(alias = "org.apache.kafka.common.record.TimestampType")]
                    pub enum TimestampType { CreateTime, LogAppendTime }
                    impl TimestampType {
                        pub fn id(self) -> i32 { 0 }
                        pub fn for_name(name: &str) -> Result<Self, Error> { Ok(Self::CreateTime) }
                        pub fn parse(name: &str) -> Self { Self::CreateTime }
                    }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_record_TimestampType_t { _p: [u8; 0] }
            #[repr(C)] pub enum kafka_common_record_TimestampType_e { kafka_common_record_TimestampType_CREATE_TIME, kafka_common_record_TimestampType_LOG_APPEND_TIME }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType__enum(this: *const kafka_common_record_TimestampType_t) -> kafka_common_record_TimestampType_e { kafka_common_record_TimestampType_e::kafka_common_record_TimestampType_CREATE_TIME }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType_create_time() -> *const kafka_common_record_TimestampType_t { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType_log_append_time() -> *const kafka_common_record_TimestampType_t { std::ptr::null() }
        "#;
        let findings = run("unit-enum-self", rust, ffi);
        assert_eq!(
            detail(&findings, "missing kafka_common_record_TimestampType_id"),
            "expected `fn(self: *const kafka_common_record_TimestampType_t) -> i32`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_record_TimestampType_parse"),
            "expected `fn(name: *const c_char) -> *const kafka_common_record_TimestampType_t`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_record_TimestampType_for_name"),
            "expected `fn(name: *const c_char, out_err: *mut *mut kafka_common_Error_t) -> *const kafka_common_record_TimestampType_t`"
        );
        // No `_destroy`: nothing a unit enum returns is owned.
        assert!(
            !findings
                .iter()
                .any(|(key, _)| key == "missing kafka_common_record_TimestampType_destroy"),
            "{findings:#?}"
        );
    }

    #[test]
    fn test_unmapped_types_are_findings() {
        assert_eq!(map("(i32, i64)", Dir::Out).unwrap_err(), "`(i32, i64)`");
        assert_eq!(map("impl Fn(i32) -> i64", Dir::In).unwrap_err(), "closure `Fn(i32) -> i64`");
        assert_eq!(map("[u8; 16]", Dir::In).unwrap_err(), "`[u8; 16]`");
        assert_eq!(map("Instant", Dir::In).unwrap_err(), "`Instant`");
        let rust = r#"
            pub mod common {
                #[doc(alias = "org.apache.kafka.common.Cluster")]
                pub struct Cluster;
                impl Cluster { pub fn parts(&self) -> (i32, i32) { (0, 0) } }
            }
        "#;
        let findings = run("unmapped", rust, "");
        assert_eq!(
            detail(&findings, "unmapped kafka_common_Cluster_parts"),
            "the C shape cannot be derived: return type: `(i32, i32)`"
        );
        assert_eq!(detail(&findings, "missing kafka_common_Cluster_parts"), "expected to exist");
    }

    #[test]
    fn test_prefixes_from_markers_nested_errors_and_rust_only() {
        let ctx = Context {
            java: Rc::new(index()),
            ffi_baseline: None,
            doc_baseline: None,
            cbindgen_config: None,
        };
        let rule = FfiTranslation::new(&ctx);
        let attrs = |alias: &str| -> Vec<syn::Attribute> {
            let item: syn::ItemStruct = syn::parse_str(&format!("#[doc(alias = \"{alias}\")] struct S;")).unwrap();
            item.attrs
        };
        let module = |path: &str| -> ModPath { path.split("::").map(str::to_string).collect() };
        assert_eq!(
            rule.prefix_of(
                &attrs("org.apache.kafka.clients.admin.CreateTopicsResult$TopicMetadataAndConfig"),
                &module("admin"),
                "TopicMetadataAndConfig"
            ),
            "kafka_admin_CreateTopicsResult_TopicMetadataAndConfig"
        );
        assert_eq!(
            rule.prefix_of(
                &attrs("org.apache.kafka.common.errors.TopicAuthorizationException"),
                &module("common::errors"),
                "TopicAuthorizationError"
            ),
            "kafka_common_TopicAuthorizationError"
        );
        assert_eq!(
            rule.prefix_of(
                &attrs("org.apache.kafka.common.errors.RecordDeserializationException$DeserializationExceptionOrigin"),
                &module("common::errors"),
                "DeserializationErrorOrigin"
            ),
            "kafka_common_RecordDeserializationError_DeserializationErrorOrigin"
        );
        assert_eq!(
            rule.prefix_of(
                &attrs("rust-only"),
                &module("consumer::internals::async_kafka_consumer"),
                "ConsumerHandle"
            ),
            "kafka_consumer_ConsumerHandle"
        );
        assert_eq!(
            rule.prefix_of(&attrs("rust-only"), &module("common::serialization::foo"), "Foo"),
            "kafka_common_serialization_Foo"
        );
    }

    #[test]
    fn test_payload_view_keeps_the_error_suffix_when_the_constructor_owns_the_name() {
        let rust = r#"
            pub mod common {
                pub mod error {
                    pub enum Error {
                        TopicAuthorization(TopicAuthorizationError),
                        ResourceNotFound(ResourceNotFoundError),
                    }
                    impl Error {
                        pub fn topic_authorization(topics: HashSet<String>) -> Self { todo!() }
                    }
                    #[doc(alias = "org.apache.kafka.common.errors.TopicAuthorizationException")]
                    pub struct TopicAuthorizationError;
                    impl TopicAuthorizationError {
                        pub fn unauthorized_topics(&self) -> &HashSet<String> { todo!() }
                    }
                    #[doc(alias = "org.apache.kafka.common.errors.ResourceNotFoundException")]
                    pub struct ResourceNotFoundError;
                    impl ResourceNotFoundError {
                        pub fn resource(&self) -> &str { todo!() }
                    }
                }
                pub use error::{Error, ResourceNotFoundError, TopicAuthorizationError};
            }
        "#;
        let findings = run("view-collision", rust, "");
        assert_eq!(
            detail(&findings, "missing kafka_common_Error_topic_authorization"),
            "expected `fn(topics: *const kafka_List_t) -> *mut kafka_common_Error_t`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_common_Error_topic_authorization_error"),
            "expected `fn(error: *const kafka_common_Error_t) -> *const kafka_common_TopicAuthorizationError_t`"
        );
        // No constructor of that name: the view drops the suffix.
        assert_eq!(
            detail(&findings, "missing kafka_common_Error_resource_not_found"),
            "expected `fn(error: *const kafka_common_Error_t) -> *const kafka_common_ResourceNotFoundError_t`"
        );
        assert!(
            !findings
                .iter()
                .any(|(k, _)| k == "missing kafka_common_Error_resource_not_found_error"),
            "{findings:#?}"
        );
    }

    /// A consumer state read listed in `C_GUARDED_READS` is expected in its
    /// fallible C form (the C handle's single-owner guard can refuse it); any
    /// other infallible method keeps the plain form.
    #[test]
    fn test_guarded_consumer_reads_are_fallible_in_c() {
        let rust = r#"
            pub mod consumer {
                #[doc(alias = "org.apache.kafka.clients.consumer.Consumer")]
                pub trait Consumer: Send + Sync {
                    fn current_lag(&self, partition: i32) -> i64;
                    fn client_lag(&self, partition: i32) -> i64;
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_consumer_Consumer_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_current_lag(self_: *const kafka_consumer_Consumer_t, partition: i32) -> i64 { 0 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_client_lag(self_: *const kafka_consumer_Consumer_t, partition: i32, out_err: *mut *mut kafka_common_Error_t) -> i64 { 0 }
        "#;
        let findings = run("guarded-reads", rust, ffi);
        assert_eq!(
            detail(&findings, "shape kafka_consumer_Consumer_current_lag"),
            "expected `fn(self: *const kafka_consumer_Consumer_t, partition: i32, \
             out_err: *mut *mut kafka_common_Error_t) -> i64`, found `fn(self_: *const kafka_consumer_Consumer_t, partition: i32) -> i64`"
        );
        assert_eq!(
            detail(&findings, "shape kafka_consumer_Consumer_client_lag"),
            "expected `fn(self: *const kafka_consumer_Consumer_t, partition: i32) -> i64`, \
             found `fn(self_: *const kafka_consumer_Consumer_t, partition: i32, \
             out_err: *mut *mut kafka_common_Error_t) -> i64`"
        );
    }

    /// A `MockProducer` method listed in `C_CALLBACK_RUNNERS` is expected in
    /// its fallible C form (it reports what the record's synchronous callback
    /// stored); any other infallible method of the mock keeps the plain form.
    #[test]
    fn test_mock_completions_are_fallible_in_c() {
        let rust = r#"
            pub mod producer {
                #[doc(alias = "org.apache.kafka.clients.producer.MockProducer")]
                pub struct MockProducer;
                impl MockProducer {
                    pub fn complete_next(&self) -> bool { true }
                    pub fn flushed(&self) -> bool { true }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[repr(C)] pub struct kafka_producer_MockProducer_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_MockProducer_destroy(self_: *mut kafka_producer_MockProducer_t) {}
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_MockProducer_complete_next(self_: *const kafka_producer_MockProducer_t) -> i8 { 0 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_producer_MockProducer_flushed(self_: *const kafka_producer_MockProducer_t, out_err: *mut *mut kafka_common_Error_t) -> i8 { 0 }
        "#;
        let findings = run("callback-runners", rust, ffi);
        assert_eq!(
            detail(&findings, "shape kafka_producer_MockProducer_complete_next"),
            "expected `fn(self: *const kafka_producer_MockProducer_t, \
             out_err: *mut *mut kafka_common_Error_t) -> i8`, found `fn(self_: *const kafka_producer_MockProducer_t) -> i8`"
        );
        assert_eq!(
            detail(&findings, "shape kafka_producer_MockProducer_flushed"),
            "expected `fn(self: *const kafka_producer_MockProducer_t) -> i8`, \
             found `fn(self_: *const kafka_producer_MockProducer_t, \
             out_err: *mut *mut kafka_common_Error_t) -> i8`"
        );
    }

    const PRESENCE_RUST: &str = r#"
        pub mod common {
            pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
            pub use error::Error;
        }
        pub mod consumer {
            #[doc(alias = "org.apache.kafka.clients.consumer.Consumer")]
            pub trait Consumer: Send + Sync {
                fn current_lag(&mut self, partition: i32)
                    -> impl std::future::Future<Output = Result<Option<i64>, crate::common::Error>> + Send;
                fn client_lag(&mut self, partition: i32)
                    -> impl std::future::Future<Output = Result<Option<i64>, crate::common::Error>> + Send;
            }
        }
    "#;

    const PRESENCE_FFI: &str = r#"
        #[doc(alias = "rust-only")]
        #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
        #[repr(C)] pub struct kafka_consumer_Consumer_t { _p: [u8; 0] }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_current_lag(self_: *mut kafka_consumer_Consumer_t, partition: i32, out_lag: *mut i64, cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i8 { 0 }
        pub type kafka_consumer_Consumer_current_lag_cb_t = Option<unsafe extern "C" fn(present: i8, lag: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_current_lag_cb(self_: *mut kafka_consumer_Consumer_t, partition: i32, cancellation_token: *const kafka_CancellationToken_t, cb: kafka_consumer_Consumer_current_lag_cb_t, opaque: *mut c_void) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_client_lag(self_: *mut kafka_consumer_Consumer_t, partition: i32, cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i64 { 0 }
        pub type kafka_consumer_Consumer_client_lag_cb_t = Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer_client_lag_cb(self_: *mut kafka_consumer_Consumer_t, partition: i32, cancellation_token: *const kafka_CancellationToken_t, cb: kafka_consumer_Consumer_client_lag_cb_t, opaque: *mut c_void) {}
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer__execute_callbacks(self_: *const kafka_consumer_Consumer_t) -> i32 { 0 }
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer__pending_callbacks(self_: *const kafka_consumer_Consumer_t) -> i32 { 0 }
        pub type kafka_consumer_Consumer_callbacks_notify_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;
        #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_consumer_Consumer__set_callbacks_notify(self_: *const kafka_consumer_Consumer_t, notify: kafka_consumer_Consumer_callbacks_notify_fn_t, opaque: *mut c_void) {}
    "#;

    /// A method listed in `C_PRESENCE_FLAG_OPTIONALS` is expected with an
    /// `int8_t` presence flag and an `int64_t *out_<value>` parameter, and its
    /// `_cb_t` with `(present, <value>, error, opaque)`; an `Option<i64>` not
    /// listed keeps the `-1`-for-`None` scalar form.
    #[test]
    fn test_presence_flag_optional_crosses_as_flag_and_out_parameter() {
        let ffi = format!("{PRESENCE_FFI}{TOKEN_FFI}");
        let findings = run("presence-ok", PRESENCE_RUST, &ffi);
        assert!(findings.is_empty(), "{findings:?}");

        let sentinel = ffi
            .replace(
                "partition: i32, out_lag: *mut i64, cancellation_token: *const kafka_CancellationToken_t, \
                 out_err: *mut *mut kafka_common_Error_t) -> i8",
                "partition: i32, cancellation_token: *const kafka_CancellationToken_t, \
                 out_err: *mut *mut kafka_common_Error_t) -> i64",
            )
            .replace("fn(present: i8, lag: i64, error:", "fn(value: i64, error:");
        let findings = run("presence-sentinel", PRESENCE_RUST, &sentinel);
        assert_eq!(
            keys(&findings),
            [
                "shape kafka_consumer_Consumer_current_lag",
                "shape kafka_consumer_Consumer_current_lag_cb_t"
            ],
            "{findings:?}"
        );
        assert_eq!(
            detail(&findings, "shape kafka_consumer_Consumer_current_lag"),
            "expected `fn(self: *mut kafka_consumer_Consumer_t, partition: i32, out_lag: *mut i64, \
             cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i8`, \
             found `fn(self_: *mut kafka_consumer_Consumer_t, partition: i32, \
             cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i64`"
        );
    }

    /// A blocking function and its `_cb` twin take the cancellation token,
    /// the blocking form before `out_err` and the twin before `cb`, under its
    /// fixed name; an export without it fails.
    #[test]
    fn test_a_blocking_function_and_its_cb_twin_take_the_cancellation_token() {
        let ok = format!("{ASYNC_FFI}{TOKEN_FFI}");
        let without = ok
            .replace(
                "timeout: i64, cancellation_token: *const kafka_CancellationToken_t, out_err",
                "timeout: i64, out_err",
            )
            .replace(
                "timeout: i64, cancellation_token: *const kafka_CancellationToken_t, cb",
                "timeout: i64, cb",
            );
        let findings = run("token-missing", ASYNC_RUST, &without);
        assert_eq!(
            keys(&findings),
            [
                "shape kafka_common_Cluster_refresh",
                "shape kafka_common_Cluster_refresh_cb"
            ],
            "{findings:?}"
        );
        assert_eq!(
            detail(&findings, "shape kafka_common_Cluster_refresh"),
            "expected `fn(self: *const kafka_common_Cluster_t, timeout: i64, \
             cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t) -> i64`, \
             found `fn(this: *const kafka_common_Cluster_t, timeout: i64, out_err: *mut *mut kafka_common_Error_t) -> i64`"
        );

        // After `out_err`, or after `cb`, the token is in the wrong place.
        let misplaced = ok
            .replace(
                "cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t",
                "out_err: *mut *mut kafka_common_Error_t, cancellation_token: *const kafka_CancellationToken_t",
            )
            .replace(
                "cancellation_token: *const kafka_CancellationToken_t, cb: kafka_common_Cluster_refresh_cb_t, \
                 opaque: *mut c_void",
                "cb: kafka_common_Cluster_refresh_cb_t, opaque: *mut c_void, \
                 cancellation_token: *const kafka_CancellationToken_t",
            );
        let findings = run("token-misplaced", ASYNC_RUST, &misplaced);
        assert_eq!(
            keys(&findings),
            [
                "shape kafka_common_Cluster_refresh",
                "shape kafka_common_Cluster_refresh_cb"
            ],
            "{findings:?}"
        );

        // Another name is refused too.
        let renamed = ok.replace(
            "cancellation_token: *const kafka_CancellationToken_t, out_err",
            "token: *const kafka_CancellationToken_t, out_err",
        );
        let findings = run("token-renamed", ASYNC_RUST, &renamed);
        assert_eq!(keys(&findings), ["shape kafka_common_Cluster_refresh"], "{findings:?}");

        // The token's own functions are expected with their shapes.
        let no_cancel = ok.replace(
            "fn kafka_CancellationToken_cancel(self_: *const",
            "fn kafka_CancellationToken_cancel(self_: *mut",
        );
        let findings = run("token-functions", ASYNC_RUST, &no_cancel);
        assert_eq!(keys(&findings), ["shape kafka_CancellationToken_cancel"], "{findings:?}");
    }

    /// An interface C implements waits on the implementation's own method, so
    /// its invoker and the invoker's `_cb` twin take no token, while a client
    /// trait's blocking method does.
    #[test]
    fn test_an_interface_invoker_takes_no_cancellation_token() {
        let rust = r#"
            pub mod common {
                pub mod error { pub enum Error { Timeout(TimeoutError) } pub struct TimeoutError; }
                pub use error::Error;
            }
            pub mod consumer {
                use crate::common::Error;
                #[doc(alias = "rust-only")]
                pub trait OffsetCommitCallback: Send + Sync {
                    async fn on_complete(&self, offset: i64) -> Result<(), Error>;
                }
                #[doc(alias = "rust-only")]
                pub trait Consumer: Send {
                    async fn commit(&mut self, callback: Box<dyn OffsetCommitCallback>) -> Result<(), Error>;
                }
            }
        "#;
        let findings = run("token-interface", rust, "");
        assert_eq!(
            detail(&findings, "missing kafka_consumer_OffsetCommitCallback_on_complete"),
            "expected `fn(self: *const kafka_consumer_OffsetCommitCallback_t, offset: i64, \
             out_err: *mut *mut kafka_common_Error_t)`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_consumer_OffsetCommitCallback_on_complete_cb"),
            "expected `fn(self: *const kafka_consumer_OffsetCommitCallback_t, offset: i64, \
             cb: kafka_consumer_OffsetCommitCallback_on_complete_cb_t, opaque: *mut c_void)`"
        );
        assert_eq!(
            detail(&findings, "missing kafka_consumer_Consumer_commit"),
            "expected `fn(self: *mut kafka_consumer_Consumer_t, callback: *mut kafka_consumer_OffsetCommitCallback_t, \
             cancellation_token: *const kafka_CancellationToken_t, out_err: *mut *mut kafka_common_Error_t)`"
        );
    }

    /// A factory listed in `C_RELEASE_HOOKS` is expected with a trailing
    /// `release` parameter its Rust method lacks, and the hook's nullable
    /// typedef with it; a factory not listed keeps the Rust parameters.
    #[test]
    fn test_release_hook_is_a_c_only_trailing_parameter() {
        let rust = r#"
            pub mod common {
                pub mod error {
                    use std::ffi::c_void;
                    pub enum Error { LocalCallback(LocalCallbackError), Timeout(TimeoutError) }
                    pub struct TimeoutError;
                    #[doc(alias = "rust-only")]
                    pub struct LocalCallbackError;
                    impl Error {
                        pub fn local_callback(message: &str, opaque: *mut c_void) -> Self { todo!() }
                        pub fn timeout(message: &str) -> Self { todo!() }
                    }
                }
                pub use error::{Error, LocalCallbackError};
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Error_t { _p: [u8; 0] }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_destroy(this: *mut kafka_common_Error_t) {}
            pub type kafka_common_LocalCallbackError_release_fn_t = unsafe extern "C" fn(opaque: *mut c_void);
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_local_callback(message: *const c_char, opaque: *mut c_void) -> *mut kafka_common_Error_t { std::ptr::null_mut() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error_timeout(message: *const c_char, release: kafka_common_LocalCallbackError_release_fn_t) -> *mut kafka_common_Error_t { std::ptr::null_mut() }
        "#;
        let findings = run("release-hook", rust, ffi);
        assert_eq!(
            detail(&findings, "shape kafka_common_Error_local_callback"),
            "expected `fn(message: *const c_char, opaque: *mut c_void, release: \
             kafka_common_LocalCallbackError_release_fn_t) -> *mut kafka_common_Error_t`, found `fn(message: \
             *const c_char, opaque: *mut c_void) -> *mut kafka_common_Error_t`"
        );
        assert_eq!(
            detail(&findings, "shape kafka_common_Error_timeout"),
            "expected `fn(message: *const c_char) -> *mut kafka_common_Error_t`, found `fn(message: *const \
             c_char, release: kafka_common_LocalCallbackError_release_fn_t) -> *mut kafka_common_Error_t`"
        );
        assert!(
            findings
                .iter()
                .any(|(k, _)| k == "shape kafka_common_LocalCallbackError_release_fn_t"),
            "the typedef must be nullable: {findings:#?}"
        );

        // Declared as the expectations say, nothing is left.
        let ffi = ffi
            .replace(
                "release_fn_t = unsafe extern \"C\" fn(opaque: *mut c_void);",
                "release_fn_t = Option<unsafe extern \"C\" fn(opaque: *mut c_void)>;",
            )
            .replace(
                "opaque: *mut c_void) -> *mut kafka_common_Error_t",
                "opaque: *mut c_void, release: kafka_common_LocalCallbackError_release_fn_t) -> *mut kafka_common_Error_t",
            )
            .replace(
                "message: *const c_char, release: kafka_common_LocalCallbackError_release_fn_t)",
                "message: *const c_char)",
            );
        let findings = run("release-hook-ok", rust, &ffi);
        assert!(
            !findings
                .iter()
                .any(|(k, _)| k.contains("local_callback") || k.contains("timeout") || k.contains("release")),
            "{findings:#?}"
        );
    }

    #[test]
    fn test_the_numeric_error_code_is_accepted_without_a_rust_item() {
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Error_t { _private: [u8; 0] }
            #[repr(C)] pub enum kafka_common_Error_e { kafka_common_Error_NONE = 0 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error__enum(error: *const kafka_common_Error_t) -> kafka_common_Error_e { kafka_common_Error_e::kafka_common_Error_NONE }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error__enums(error: *const kafka_common_Error_t) -> i32 { 0 }
        "#;
        let findings = run("error-code", "", ffi);
        assert_eq!(
            keys(&findings),
            [
                "unexpected kafka_common_Error__enums",
                "unexpected kafka_common_Error_t"
            ]
        );
    }

    /// A Rust keyword used as a method name (`ConfigResource::r#type`) is
    /// compared without its `r#` prefix, as cbindgen renders it; a variant
    /// named after a keyword (`PatternType::Match`) needs no raw identifier,
    /// since its enumerator carries the enum's prefix.
    #[test]
    fn test_raw_identifiers_are_compared_without_their_prefix() {
        let rust = r#"
            pub mod common {
                pub mod record {
                    #[doc(alias = "org.apache.kafka.common.record.TimestampType")]
                    pub enum TimestampType { Match, Literal }
                    impl TimestampType {
                        pub fn r#type(self) -> i32 { 0 }
                    }
                }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_record_TimestampType_t { _p: [u8; 0] }
            #[repr(C)] pub enum kafka_common_record_TimestampType_e { kafka_common_record_TimestampType_MATCH, kafka_common_record_TimestampType_LITERAL }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType__enum(this: *const kafka_common_record_TimestampType_t) -> kafka_common_record_TimestampType_e { kafka_common_record_TimestampType_e::kafka_common_record_TimestampType_MATCH }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType_match() -> *const kafka_common_record_TimestampType_t { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType_literal() -> *const kafka_common_record_TimestampType_t { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_record_TimestampType_type(this: *const kafka_common_record_TimestampType_t) -> i32 { 0 }
        "#;
        let findings = run("raw-identifiers", rust, ffi);
        assert!(findings.is_empty(), "{findings:#?}");
    }

    /// The C enumerators of an enum with a Rust counterpart are
    /// `<prefix>_<VALUE>`: the bare snake-cased value and the `_e_` spelling
    /// cbindgen's `prefix_with_name` produced (`..._e_earliest`) are both
    /// reported, by the per-type comparison and by the enumerator check.
    #[test]
    fn test_enumerators_must_be_prefixed_constant_case() {
        for (variants, bad) in [
            ("earliest, latest, max_timestamp", ["earliest", "latest", "max_timestamp"]),
            (
                "kafka_admin_OffsetSpec_e_earliest, kafka_admin_OffsetSpec_e_latest, kafka_admin_OffsetSpec_e_max_timestamp",
                [
                    "kafka_admin_OffsetSpec_e_earliest",
                    "kafka_admin_OffsetSpec_e_latest",
                    "kafka_admin_OffsetSpec_e_max_timestamp",
                ],
            ),
        ] {
            let ffi = ENUM_FFI
                .replace(
                    "kafka_admin_OffsetSpec_EARLIEST, kafka_admin_OffsetSpec_LATEST, kafka_admin_OffsetSpec_MAX_TIMESTAMP",
                    variants,
                )
                .replace(
                    "kafka_admin_OffsetSpec_e::kafka_admin_OffsetSpec_EARLIEST",
                    &format!("kafka_admin_OffsetSpec_e::{}", bad[0]),
                );
            let findings = run("enumerator-case", ENUM_RUST, &ffi);
            let mut expected = vec!["shape kafka_admin_OffsetSpec_e".to_string()];
            expected.extend(bad.iter().map(|b| format!("enumerator {b}")));
            expected.sort();
            assert_eq!(keys(&findings), expected.iter().map(String::as_str).collect::<Vec<_>>(), "{variants}");
            assert_eq!(
                detail(&findings, &format!("enumerator {}", bad[0])),
                "expected `kafka_admin_OffsetSpec_<VALUE>`: the enum's prefix without `_e`, then the key in constant case"
            );
        }
    }

    /// A C-only enum (`kafka_common_Error_e`, no Rust counterpart, so no
    /// per-type comparison) is still held to the enumerator rule, and a
    /// `cbindgen:prefix-with-name=true` annotation on any `_e` enum is
    /// reported.
    #[test]
    fn test_c_only_enum_enumerators_and_prefix_annotation() {
        let ffi = r#"
            #[repr(C)] pub struct kafka_common_Error_t { _private: [u8; 0] }
            /// cbindgen:prefix-with-name=true
            #[repr(C)] pub enum kafka_common_Error_e { NONE = 0, kafka_common_Error_e_UNKNOWN = -1, kafka_common_Error_offset_out_of_range = 1, kafka_common_Error_CORRUPT_MESSAGE = 2 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_common_Error__enum(error: *const kafka_common_Error_t) -> kafka_common_Error_e { kafka_common_Error_e::NONE }
        "#;
        let findings = run("c-only-enumerators", "", ffi);
        assert_eq!(
            keys(&findings),
            [
                "enumerator NONE",
                "enumerator kafka_common_Error_e",
                "enumerator kafka_common_Error_e_UNKNOWN",
                "enumerator kafka_common_Error_offset_out_of_range",
                "unexpected kafka_common_Error_t",
            ]
        );
        assert_eq!(
            detail(&findings, "enumerator kafka_common_Error_e"),
            "`cbindgen:prefix-with-name=true` would prefix every enumerator with the `_e` export name; \
             spell the enumerators `<prefix>_<VALUE>` in full instead"
        );
    }

    /// `[enum] prefix_with_name = true` in the cbindgen configuration is
    /// reported; `false`, a commented-out `true`, the same key in another
    /// section, and a missing file are not.
    #[test]
    fn test_cbindgen_enum_prefixing_is_reported() {
        let dir = std::env::temp_dir().join(format!("xtask-ffi-cbindgen-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let config = dir.join("cbindgen.toml");
        let check = |text: &str| {
            fs::write(&config, text).unwrap();
            let mut findings = Vec::new();
            cbindgen_enum_prefixing(&config, &mut findings);
            findings
                .into_iter()
                .map(|f| format!("{} {}", f.kind, f.symbol))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            check("[enum]\nrename_variants = \"None\"\nprefix_with_name = true\n"),
            ["config prefix_with_name"]
        );
        assert!(check("[enum]\nprefix_with_name = false\n").is_empty());
        assert!(check("[enum]\n# prefix_with_name = true\n").is_empty());
        assert!(check("[struct]\nprefix_with_name = true\n[enum]\n").is_empty());
        fs::remove_dir_all(&dir).unwrap();
        let mut findings = Vec::new();
        cbindgen_enum_prefixing(&config, &mut findings);
        assert!(findings.is_empty());
    }

    /// `ScramMechanism`'s digit-bearing variants take Java's constant names
    /// from `ENUMERATOR_EXCEPTIONS`, in the enumerator (`SCRAM_SHA_256`, not
    /// the derived `SCRAM_SHA256`) and in the per-value function
    /// (`scram_sha_256()`, not `scram_sha256()`).
    #[test]
    fn test_enumerator_exceptions_spell_java_constants() {
        let rust = r#"
            pub mod admin {
                #[doc(alias = "org.apache.kafka.clients.admin.ScramMechanism")]
                pub enum ScramMechanism { Unknown, ScramSha256, ScramSha512 }
            }
        "#;
        let ffi = r#"
            #[repr(C)] pub struct kafka_admin_ScramMechanism_t { _p: [u8; 0] }
            #[repr(C)] pub enum kafka_admin_ScramMechanism_e { kafka_admin_ScramMechanism_UNKNOWN, kafka_admin_ScramMechanism_SCRAM_SHA_256, kafka_admin_ScramMechanism_SCRAM_SHA_512 }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_ScramMechanism__enum(this: *const kafka_admin_ScramMechanism_t) -> kafka_admin_ScramMechanism_e { kafka_admin_ScramMechanism_e::kafka_admin_ScramMechanism_UNKNOWN }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_ScramMechanism_unknown() -> *const kafka_admin_ScramMechanism_t { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_ScramMechanism_scram_sha_256() -> *const kafka_admin_ScramMechanism_t { std::ptr::null() }
            #[unsafe(no_mangle)] pub unsafe extern "C" fn kafka_admin_ScramMechanism_scram_sha_512() -> *const kafka_admin_ScramMechanism_t { std::ptr::null() }
        "#;
        let findings = run("enumerator-exceptions", rust, ffi);
        assert!(findings.is_empty(), "{findings:#?}");

        let derived = ffi
            .replace("SCRAM_SHA_256", "SCRAM_SHA256")
            .replace("SCRAM_SHA_512", "SCRAM_SHA512")
            .replace("scram_sha_256", "scram_sha256")
            .replace("scram_sha_512", "scram_sha512");
        let findings = run("enumerator-exceptions-derived", rust, &derived);
        assert_eq!(
            keys(&findings),
            [
                "missing kafka_admin_ScramMechanism_scram_sha_256",
                "missing kafka_admin_ScramMechanism_scram_sha_512",
                "shape kafka_admin_ScramMechanism_e",
                "unexpected kafka_admin_ScramMechanism_scram_sha256",
                "unexpected kafka_admin_ScramMechanism_scram_sha512",
            ]
        );
        assert_eq!(
            detail(&findings, "shape kafka_admin_ScramMechanism_e"),
            "expected a `#[repr(C)]` enum with variants [kafka_admin_ScramMechanism_UNKNOWN, \
             kafka_admin_ScramMechanism_SCRAM_SHA_256, kafka_admin_ScramMechanism_SCRAM_SHA_512], found \
             [kafka_admin_ScramMechanism_UNKNOWN, kafka_admin_ScramMechanism_SCRAM_SHA256, \
             kafka_admin_ScramMechanism_SCRAM_SHA512]"
        );
    }
}
