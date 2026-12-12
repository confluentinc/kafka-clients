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

//! `kafka_common_serialization_Deserializer_t`: the
//! `org.apache.kafka.common.serialization.Deserializer<T>` interface
//! (CLAUDE.md §4, "Traits").
//!
//! `T` is a `void *` (§4, "Generic types"): the functions return whatever
//! the implementation produces. A `void *` a C implementation
//! produces is owned by the C side and never freed by Rust; what a built-in
//! class produces is documented by that class. The `kafka_Bytes_t` arrays an
//! implementation receives are borrowed until it reports, and
//! `data == NULL` is read as an empty array: the Rust trait takes a slice,
//! never Java's `null`.
//!
//! `configure` and `close` take `&mut self`, so a handle guards its
//! implementation with a Tokio mutex, and the two invokers take a `*mut`
//! handle.
//!
//! A C implementation is registered with
//! [`kafka_common_serialization_Deserializer_new_async`]: each of its
//! functions returns at once and reports through
//! [`kafka_common_serialization_Deserializer__set_callback_result`], so a
//! consumer awaits the report without holding any thread. The blocking
//! invokers park their calling thread until a C implementation reports; the
//! `_cb` twins fire their completion on the thread that reports, or, for a
//! built-in class or a Java default, on the calling thread.

#![expect(non_camel_case_types)]

use crate::ffi::cancellation_token::{current_token, kafka_CancellationToken_t};
use crate::ffi::precondition::{Required, require_fn, require_ref, require_str};
use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::ptr;
use std::sync::{Arc, Weak};

use bytes::Bytes;

use crate::common::Error;
use crate::common::header::RecordHeaders;
use crate::common::serialization::Deserializer;
use crate::ffi::callback_queue::SendPtr;
use crate::ffi::callback_result::{ResultSink, WaitReport};
use crate::ffi::common::header::internals::record_headers::{
    RecordHeadersInner, kafka_common_header_internals_RecordHeaders_t, record_headers_mut,
};
use crate::ffi::common::serialization::byte_array_deserializer::GenericByteArrayDeserializer;
use crate::ffi::common::serialization::bytes_deserializer::GenericBytesDeserializer;
use crate::ffi::common::serialization::string_deserializer::GenericStringDeserializer;
use crate::ffi::common::serialization::{
    CallArgs, Data, Report, Results, block_on_thread, build_configs, error_sink, lock_blocking, read_configs, ready,
};
use crate::ffi::common::{
    ErrorCompletion, box_error, deliver_panic, deliver_panic_value, deliver_unit, deliver_value, kafka_common_Error_t,
    run_inline, take_error,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{GenericValue, kafka_Bytes_t, kafka_Map_destroy, kafka_Map_t, owned_c_string};

/// Opaque handle to a [`Deserializer`] implementation over the `void *`
/// representation.
#[repr(C)]
pub struct kafka_common_serialization_Deserializer_t {
    _private: [u8; 0],
}

/// Every deserializer a C handle can stand for: a C implementation or a
/// built-in class. A `NULL` handle has none: the consumer boxes its
/// `BytesPassthroughDeserializer` directly.
///
/// Has no Java counterpart (`definition-of-done.md` §7): it replaces a
/// `dyn Deserializer` so that each call awaits the variant's concrete
/// future, which keeps the future of a wrapper around it (the consumer's
/// `ArcDeserializer`) small enough to be stored inline by `DynDeserializer`.
/// Every handle points at one behind a [`tokio::sync::Mutex`], which its
/// `&mut self` methods (`configure`, `close`) need.
pub(crate) enum FfiDeserializer {
    /// A C implementation registered with
    /// `kafka_common_serialization_Deserializer_new_async`.
    C(CDeserializer),
    /// `kafka_common_serialization_StringDeserializer_t`.
    String(GenericStringDeserializer),
    /// `kafka_common_serialization_ByteArrayDeserializer_t`.
    ByteArray(GenericByteArrayDeserializer),
    /// `kafka_common_serialization_BytesDeserializer_t`.
    Bytes(GenericBytesDeserializer),
}

/// Calls the same method on whichever variant `$self` is.
macro_rules! dispatch {
    ($self:expr, $deserializer:ident => $call:expr) => {
        match $self {
            FfiDeserializer::C($deserializer) => $call,
            FfiDeserializer::String($deserializer) => $call,
            FfiDeserializer::ByteArray($deserializer) => $call,
            FfiDeserializer::Bytes($deserializer) => $call,
        }
    };
}

impl Deserializer<GenericValue> for FfiDeserializer {
    async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<GenericValue, Error> {
        dispatch!(self, deserializer => deserializer.deserialize(topic, data).await)
    }

    async fn deserialize_with_headers(
        &self,
        topic: &str,
        headers: &mut RecordHeaders,
        data: &[u8],
    ) -> Result<GenericValue, Error> {
        dispatch!(self, deserializer => deserializer.deserialize_with_headers(topic, headers, data).await)
    }

    async fn deserialize_with_headers_bytes(
        &self,
        topic: &str,
        headers: &mut RecordHeaders,
        data: &Bytes,
    ) -> Result<GenericValue, Error> {
        dispatch!(self, deserializer => deserializer.deserialize_with_headers_bytes(topic, headers, data).await)
    }

    async fn configure(&mut self, configs: &HashMap<String, String>, is_key: bool) -> Result<(), Error> {
        dispatch!(self, deserializer => deserializer.configure(configs, is_key).await)
    }

    async fn close(&mut self) -> Result<(), Error> {
        dispatch!(self, deserializer => deserializer.close().await)
    }
}

impl FfiDeserializer {
    /// `method` for a blocking invoker: a C implementation is waited for on
    /// the calling thread, a built-in completes at once. `headers` is `None`
    /// for `deserialize(topic, data)`, which takes none.
    fn invoke(
        &self,
        method: Method,
        topic: &str,
        headers: Option<&mut RecordHeaders>,
        data: Data<'_>,
    ) -> Result<GenericValue, Error> {
        match self {
            FfiDeserializer::C(deserializer) => {
                block_on_thread(deserializer.start(method, topic, headers, data, ptr::null()))
            },
            other => ready(async {
                // A header method always receives headers; the empty ones stand in only for a
                // call that cannot reach it, and allocate nothing.
                let mut empty = RecordHeaders::new();
                let headers = headers.unwrap_or(&mut empty);
                match (method, data) {
                    (Method::Deserialize, data) => other.deserialize(topic, data.as_slice()).await,
                    (Method::WithHeaders, data) => {
                        other.deserialize_with_headers(topic, headers, data.as_slice()).await
                    },
                    (Method::WithHeadersBytes, Data::Bytes(data)) => {
                        other.deserialize_with_headers_bytes(topic, headers, data).await
                    },
                    (Method::WithHeadersBytes, Data::Slice(data)) => {
                        other
                            .deserialize_with_headers_bytes(topic, headers, &Bytes::copy_from_slice(data))
                            .await
                    },
                }
            })
            .and_then(|r| r),
        }
    }
}

/// What a deserializer handle guards its implementation with.
pub(crate) type Locked = tokio::sync::Mutex<FfiDeserializer>;

/// `T deserialize(String topic, byte[] data)` of an asynchronous C
/// implementation: returns at once and reports the `void *` value (owned by
/// the C side) or an owned error through
/// `kafka_common_serialization_Deserializer__set_callback_result` with
/// `callback_id`, from any thread, during the call or later. `topic` and
/// `data` stay valid until it reports.
/// `cancellation_token` is the token of the `poll` that runs it, `NULL`
/// when that call has none or through the invoker, valid until it reports.
pub type kafka_common_serialization_Deserializer_deserialize_async_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        topic: *const c_char,
        data: kafka_Bytes_t,
        cancellation_token: *const kafka_CancellationToken_t,
        callback_id: i64,
    ),
>;

/// `T deserialize(String topic, Headers headers, byte[] data)` of an
/// asynchronous C implementation, reporting as
/// `kafka_common_serialization_Deserializer_deserialize_async_fn_t`;
/// `headers` are the record's own headers, not a copy, valid like the other
/// arguments until it reports. The implementation may add to or remove from
/// them (Java lets a deserializer change the record's headers), and the
/// consumed record carries what they hold when it reports.
/// `NULL` is the Java default: `deserialize(topic, data)`.
pub type kafka_common_serialization_Deserializer_deserialize_with_headers_async_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        topic: *const c_char,
        headers: *mut kafka_common_header_internals_RecordHeaders_t,
        data: kafka_Bytes_t,
        cancellation_token: *const kafka_CancellationToken_t,
        callback_id: i64,
    ),
>;

/// `T deserialize(String topic, Headers headers, ByteBuffer data)` of an
/// asynchronous C implementation (KIP-863), reporting as
/// `kafka_common_serialization_Deserializer_deserialize_async_fn_t`; the
/// arguments stay valid until it reports, and `headers` are the record's own,
/// changed in place as for
/// `kafka_common_serialization_Deserializer_deserialize_with_headers_async_fn_t`.
/// `NULL` is the Java default: `deserialize(topic, headers, data)`.
pub type kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_async_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        topic: *const c_char,
        headers: *mut kafka_common_header_internals_RecordHeaders_t,
        data: kafka_Bytes_t,
        cancellation_token: *const kafka_CancellationToken_t,
        callback_id: i64,
    ),
>;

/// `configure(Map<String, ?> configs, boolean isKey)` of an asynchronous C
/// implementation: `configs` maps NUL-terminated keys to NUL-terminated
/// values, sorted by key, valid until it reports, with a `NULL` result or an
/// owned error, which the caller of `configure` receives. `NULL` is the Java
/// default: nothing.
/// `cancellation_token` is `NULL`: no client call runs `configure`.
pub type kafka_common_serialization_Deserializer_configure_async_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        configs: *const kafka_Map_t,
        is_key: i8,
        cancellation_token: *const kafka_CancellationToken_t,
        callback_id: i64,
    ),
>;

/// `close()` of an asynchronous C implementation, reporting a `NULL` result
/// or an owned error, which the caller of `close` receives. `NULL` is the
/// Java default: nothing.
/// `cancellation_token` is the token of the client's `close` that runs it,
/// `NULL` when it has none, when a `_destroy` runs it or through the invoker.
pub type kafka_common_serialization_Deserializer_close_async_fn_t = Option<
    unsafe extern "C" fn(self_: *mut c_void, cancellation_token: *const kafka_CancellationToken_t, callback_id: i64),
>;

/// What a `kafka_common_serialization_Deserializer_t` points at: the
/// implementation behind its mutex, who owns the handle, and, for a C
/// implementation, the registry its reports go to, reached
/// without the mutex, which a consumer holds while it awaits a report.
///
/// Lives in an `Arc`: the handle is `Arc::into_raw` (owned) or the `Arc` a
/// class handle caches (view), and a client consuming the handle keeps the
/// `Arc`, so the pointer stays valid for `__set_callback_result` until the
/// client is destroyed.
pub(crate) struct DeserializerInner {
    imp: Arc<Locked>,
    /// `true` for a handle the C caller owns (`_new_async`), `false`
    /// for the view a class handle caches (`__as_Deserializer`).
    owned: bool,
    results: Option<Arc<Results>>,
}

impl DeserializerInner {
    /// A handle the C caller owns.
    fn owned(imp: FfiDeserializer, results: Option<Arc<Results>>) -> *mut kafka_common_serialization_Deserializer_t {
        let inner = Arc::new(Self { imp: Arc::new(tokio::sync::Mutex::new(imp)), owned: true, results });
        if let Some(results) = &inner.results {
            // A call whose future is dropped before C reports keeps the handle alive until the
            // report (`CallbackResults::set_owner`).
            let owner: Weak<Self> = Arc::downgrade(&inner);
            results.set_owner(owner);
        }
        Arc::into_raw(inner).cast_mut().cast()
    }

    /// The view a class handle caches.
    pub(crate) fn view(imp: Arc<Locked>) -> Arc<Self> {
        Arc::new(Self { imp, owned: false, results: None })
    }

    /// The implementation behind its mutex.
    pub(crate) fn imp(&self) -> &Locked {
        &self.imp
    }

    /// Whether this is a C implementation, as opposed to a built-in class's
    /// view, which completes within the call.
    pub(crate) fn is_c(&self) -> bool {
        self.results.is_some()
    }

    /// A borrowed handle on `self`, valid as long as `self`.
    pub(crate) fn as_ptr(&self) -> *const kafka_common_serialization_Deserializer_t {
        (self as *const Self).cast()
    }
}

/// The handle behind a pointer.
///
/// # Safety
///
/// `deserializer` must be a valid deserializer handle, alive for `'a`.
pub(crate) unsafe fn deserializer_ref<'a>(
    deserializer: *const kafka_common_serialization_Deserializer_t,
    param: &'static str,
) -> &'a DeserializerInner {
    // SAFETY: Per this function's `# Safety`, `deserializer` is a valid deserializer handle alive
    // for `'a`, so it points at a live `DeserializerInner` inside an `Arc`: the one
    // `DeserializerInner::owned` handed out, kept by the C caller or the client that consumed it,
    // or the view a `DeserializerHandle` caches. A `DeserializerInner` is never mutated after it is
    // built, so the shared reference is sound for `'a`.
    unsafe { require_ref::<_, DeserializerInner>(deserializer, param) }
}

/// Takes the handle a `*mut` parameter received: an owned handle's reference
/// passes to the caller, a view's is cloned and the view stays with its class
/// handle. The consumer is `kafka_consumer_KafkaConsumer_new` (CLAUDE.md §4
/// rule 6); it keeps the returned `Arc`, so the handle pointer stays valid
/// for `__set_callback_result` until that client is destroyed.
///
/// # Safety
///
/// `deserializer` must be null or a valid deserializer handle, `param` naming it in
/// the panic a null one raises; when it was owned,
/// the caller passes it on to nothing else but `__set_callback_result`.
pub(crate) unsafe fn take_deserializer(
    deserializer: *mut kafka_common_serialization_Deserializer_t,
    param: &'static str,
) -> Arc<DeserializerInner> {
    let inner = deserializer.cast_const().cast::<DeserializerInner>();
    // SAFETY: Per this function's `# Safety`, a non-null `deserializer` is a valid deserializer handle.
    let owned = unsafe { require_ref::<_, DeserializerInner>(inner, param) }.owned;
    // SAFETY: Per this function's `# Safety`, `deserializer` is a valid deserializer handle: a
    // pointer into a live `Arc<DeserializerInner>`, `Arc::into_raw` (owned) or `Arc::as_ptr`
    // (view). For an owned one the caller's reference is taken over, once, as the caller does not
    // consume it again; a view gains a reference first, so the class handle keeps its own.
    unsafe {
        if !owned {
            Arc::increment_strong_count(inner);
        }
        Arc::from_raw(inner)
    }
}

/// Which deserializer method a call is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Method {
    /// `deserialize(topic, data)`.
    Deserialize,
    /// `deserialize(topic, headers, data)`.
    WithHeaders,
    /// `deserialize(topic, headers, ByteBuffer data)`.
    WithHeadersBytes,
}

/// The functions of an asynchronous C implementation.
#[derive(Clone, Copy)]
struct AsyncFns {
    deserialize: Required<kafka_common_serialization_Deserializer_deserialize_async_fn_t>,
    deserialize_with_headers: kafka_common_serialization_Deserializer_deserialize_with_headers_async_fn_t,
    deserialize_with_headers_bytes: kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_async_fn_t,
    configure: kafka_common_serialization_Deserializer_configure_async_fn_t,
    close: kafka_common_serialization_Deserializer_close_async_fn_t,
}

/// A C implementation of [`Deserializer`], registered with
/// `kafka_common_serialization_Deserializer_new_async`, with the registry
/// its reports go to, shared with its handle; a null optional method is the
/// Java default.
pub(crate) struct CDeserializer {
    self_: *mut c_void,
    fns: AsyncFns,
    results: Arc<Results>,
}

// SAFETY: `self_` and the function pointers are what the C caller registered through
// `kafka_common_serialization_Deserializer_new_async`: the C user is responsible for the
// thread-safety of `self_`, which those functions' rustdoc states, and the function pointers are
// trivially shareable; the registry is `Send`. `CDeserializer` itself never dereferences `self_`;
// it only passes it back to the functions registered with it.
unsafe impl Send for CDeserializer {}
// SAFETY: `Sync` is required by the `Deserializer` trait. A `&CDeserializer` exposes only the
// opaque `self_`, the `Copy` function pointers, which the type never dereferences, and the `Sync`
// registry; the C user is responsible for the thread-safety of `self_` across the threads that call
// it, as the registering functions' rustdoc states.
unsafe impl Sync for CDeserializer {}

/// The C function a method resolves to, Java's defaults applied.
enum Target<P, H> {
    Plain(P),
    Headers(H),
}

/// Resolves `method` to a function: a `NULL` header method falls back to
/// the method Java's default calls.
fn resolve<P: Copy, H: Copy>(
    method: Method,
    plain: P,
    with_headers: Option<H>,
    with_headers_bytes: Option<H>,
) -> Target<P, H> {
    match (method, with_headers_bytes, with_headers) {
        (Method::WithHeadersBytes, Some(function), _) => Target::Headers(function),
        (Method::WithHeadersBytes | Method::WithHeaders, _, Some(function)) => Target::Headers(function),
        _ => Target::Plain(plain),
    }
}

/// The deserialized value of a report: the `void *` the C side owns.
fn finish_value(args: &mut CallArgs, result: Result<*mut c_void, Error>) -> Result<GenericValue, Error> {
    // The record's headers go back to it whatever the outcome, as Java's
    // deserializer changes the record's `Headers` in place.
    args.restore_headers();
    result.map(GenericValue::new)
}

/// The outcome of a `void` method's report.
fn finish_unit(_: &mut CallArgs, result: Result<*mut c_void, Error>) -> Result<(), Error> {
    result.map(|_| ())
}

/// A report's `result` needs no conversion on the reporting thread.
fn no_convert(_: &mut CallArgs, _: *mut c_void) {}

impl CDeserializer {
    /// Starts `method`: the implementation is called at once, its arguments
    /// kept in the registry slot until it reports. Its `headers` (`None` for
    /// `deserialize(topic, data)`) are the record's own, moved into the slot
    /// for the call and moved back, with what the implementation added or
    /// removed, when the returned future reads the report; the future holds
    /// the borrow until then. `token` is what the implementation receives.
    pub(crate) fn start<'a>(
        &'a self,
        method: Method,
        topic: &str,
        headers: Option<&'a mut RecordHeaders>,
        data: Data<'_>,
        token: *const kafka_CancellationToken_t,
    ) -> Report<'a, GenericValue> {
        let fns = &self.fns;
        let target = resolve(
            method,
            fns.deserialize,
            fns.deserialize_with_headers,
            fns.deserialize_with_headers_bytes,
        );
        let with_headers = headers.filter(|_| matches!(target, Target::Headers(_)));
        let (id, (topic, headers, data)) = self.results.register_waiting(no_convert, |args| {
            let headers = match with_headers {
                // SAFETY: `headers` is borrowed for `'a`, the lifetime of the future returned, so
                // it stays valid and reached by nothing else while that future lives, as
                // `take_headers` requires.
                Some(headers) => unsafe { args.take_headers(headers) },
                None => ptr::null_mut(),
            };
            (args.set_topic(topic), headers, args.set_data(data))
        });
        // SAFETY: The function and `self_` are the pair the C caller registered together through
        // `kafka_common_serialization_Deserializer_new_async`, whose rustdoc has the caller keep
        // `self_` alive until every call made through the handle has reported. `topic`, `headers`
        // and `data` point into the registry slot's `CallArgs`, which the slot keeps until the
        // report for `id`, as the `_async_fn_t` rustdoc states, even if the returned future is
        // dropped first. The registry's lock is not held, so the implementation may report during
        // the call.
        unsafe {
            match target {
                Target::Plain(function) => function(self.self_, topic, data, token, id),
                Target::Headers(function) => function(self.self_, topic, headers, data, token, id),
            }
        }
        WaitReport::new(&self.results, id, finish_value)
    }

    /// Starts `configure`; `None` when the method is the Java default.
    fn start_configure(&self, configs: &HashMap<String, String>, is_key: bool) -> Option<Report<'_, ()>> {
        let configure = self.fns.configure?;
        let configs = build_configs(configs);
        let (id, ()) = self.results.register_waiting(no_convert, |args| args.set_configs(configs));
        // SAFETY: `configure` and `self_` are the pair the C caller registered together through
        // `kafka_common_serialization_Deserializer_new_async`, whose rustdoc has the caller keep
        // `self_` alive until every call made through the handle has reported. `configs` is owned by
        // the registry slot until the report for `id`, as the `_async_fn_t` rustdoc states.
        unsafe { configure(self.self_, configs, i8::from(is_key), ptr::null(), id) };
        Some(WaitReport::new(&self.results, id, finish_unit))
    }

    /// Starts `close`; `None` when the method is the Java default.
    fn start_close(&self, token: *const kafka_CancellationToken_t) -> Option<Report<'_, ()>> {
        let close = self.fns.close?;
        let (id, ()) = self.results.register_waiting(no_convert, |_| ());
        // SAFETY: `close` and `self_` are the pair the C caller registered together through
        // `kafka_common_serialization_Deserializer_new_async`, whose rustdoc has the caller keep
        // `self_` alive until every call made through the handle has reported.
        unsafe { close(self.self_, token, id) };
        Some(WaitReport::new(&self.results, id, finish_unit))
    }

    /// Starts `method` for a `_cb` twin: `sink` receives the report on the
    /// reporting thread, and owns the arguments C reads until then.
    ///
    /// # Safety
    ///
    /// `headers` must be `None` or valid headers reached by nothing else
    /// until `deliver` runs.
    unsafe fn start_with_sink(
        &self,
        method: Method,
        topic: &str,
        headers: Option<*mut RecordHeaders>,
        data: &[u8],
        deliver: impl FnOnce(Result<*mut c_void, Error>) + Send + 'static,
    ) {
        let topic = owned_c_string(topic);
        // A handle on the caller's own headers, which it keeps valid and unused until `deliver`
        // runs: the implementation changes them in place, as Java's does.
        // SAFETY: Per this function's `# Safety`, the headers stay valid and reached by nothing else
        // until `deliver` runs, which is when the sink drops this handle.
        let mut headers = headers.map(|headers| Box::new(unsafe { RecordHeadersInner::borrowed(headers) }));
        let data = Bytes::copy_from_slice(data);
        let headers_ptr = headers.as_deref_mut().map_or(ptr::null_mut(), RecordHeadersInner::as_mut_ptr);
        let (topic_ptr, bytes) = (topic.as_ptr(), kafka_Bytes_t::from_slice(&data));
        let sink: ResultSink = Box::new(move |result| {
            deliver(result);
            // The arguments the implementation read, released once it reported.
            drop((topic, headers, data));
        });
        let id = self.results.register(sink);
        let fns = &self.fns;
        // SAFETY: The function and `self.self_` are the pair the C caller registered together
        // through `kafka_common_serialization_Deserializer_new_async`, whose rustdoc has the caller
        // keep `self_` alive until every call made through the handle has reported. The arguments
        // point into the heap buffers the sink owns, which it keeps until the report for `id`, and
        // at the caller's headers, valid and unused otherwise until then per this function's
        // `# Safety`.
        unsafe {
            match resolve(
                method,
                fns.deserialize,
                fns.deserialize_with_headers,
                fns.deserialize_with_headers_bytes,
            ) {
                Target::Plain(function) => function(self.self_, topic_ptr, bytes, ptr::null(), id),
                Target::Headers(function) => function(self.self_, topic_ptr, headers_ptr, bytes, ptr::null(), id),
            }
        }
    }
}

// Each method returns the `WaitReport` future itself rather than awaiting it in an
// `async fn`, so the consumer's wrapper stays within `InlineFuture`'s buffer.
impl Deserializer<GenericValue> for CDeserializer {
    fn deserialize<'a>(
        &'a self,
        topic: &'a str,
        data: &'a [u8],
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        // A client's `poll` runs it: it receives the token of that `poll`.
        self.start(Method::Deserialize, topic, None, Data::Slice(data), current_token())
    }

    fn deserialize_with_headers<'a>(
        &'a self,
        topic: &'a str,
        headers: &'a mut RecordHeaders,
        data: &'a [u8],
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        self.start(Method::WithHeaders, topic, Some(headers), Data::Slice(data), current_token())
    }

    fn deserialize_with_headers_bytes<'a>(
        &'a self,
        topic: &'a str,
        headers: &'a mut RecordHeaders,
        data: &'a Bytes,
    ) -> impl Future<Output = Result<GenericValue, Error>> + Send + 'a {
        self.start(
            Method::WithHeadersBytes,
            topic,
            Some(headers),
            Data::Bytes(data),
            current_token(),
        )
    }

    async fn configure(&mut self, configs: &HashMap<String, String>, is_key: bool) -> Result<(), Error> {
        match self.start_configure(configs, is_key) {
            Some(call) => call.await,
            None => Ok(()),
        }
    }

    async fn close(&mut self) -> Result<(), Error> {
        // The client's `close` runs inside the client's own `close`, whose token it receives.
        match self.start_close(current_token()) {
            Some(call) => call.await,
            None => Ok(()),
        }
    }
}

/// Registers an asynchronous C implementation of `Deserializer`;
/// `deserialize` is required, the other pointers may be `NULL` for the Java
/// default. Each function returns at once and reports its outcome through
/// `kafka_common_serialization_Deserializer__set_callback_result` on this
/// handle with the `callback_id` it was given, from any thread, during the
/// call or later; the pointers it was given stay valid until it reports. The
/// handle stays valid for that report until it is destroyed with
/// `kafka_common_serialization_Deserializer_destroy`, which every call made
/// through its own invokers must report before. Once a client consumed it, it
/// stays valid for the report of every call the client started, also when the
/// client is destroyed, or its constructor fails, before the call reports: a
/// failed constructor closes the deserializers it was given, and that `close`
/// may report after the constructor returned. A call that never reports then
/// leaks the handle. The caller owns `self_` and keeps it alive until every call
/// made through the handle has reported. A consumer makes one call at a time,
/// under the handle's lock, and awaits the report without holding a thread;
/// a call made through the handle's own invokers need not take part in that
/// lock, so the C caller is
/// responsible for `self_` being usable from any thread, concurrently.
///
/// # Parameters
///
/// - `self_` - the caller's opaque pointer, passed first to every function
/// - `deserialize` - the implementation of `deserialize`; required
/// - `deserialize_with_headers` - the implementation of `deserialize_with_headers`, or `NULL` for the Java default
/// - `deserialize_with_headers_bytes` - the implementation of `deserialize_with_headers_bytes`, or `NULL` for the Java default
/// - `configure` - the implementation of `configure`, or `NULL` for the Java default
/// - `close` - the implementation of `close`, or `NULL` for the Java default
///
/// # Returns
///
/// The new deserializer.
///
/// # Safety
///
/// The returned handle is owned by the caller, freed with
/// `kafka_common_serialization_Deserializer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_common_serialization_Deserializer_new_async(
    self_: *mut c_void,
    deserialize: kafka_common_serialization_Deserializer_deserialize_async_fn_t,
    deserialize_with_headers: kafka_common_serialization_Deserializer_deserialize_with_headers_async_fn_t,
    deserialize_with_headers_bytes: kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_async_fn_t,
    configure: kafka_common_serialization_Deserializer_configure_async_fn_t,
    close: kafka_common_serialization_Deserializer_close_async_fn_t,
) -> *mut kafka_common_serialization_Deserializer_t {
    let deserialize = require_fn(deserialize, "deserialize");
    let results = Arc::new(Results::with_keep_alive());
    DeserializerInner::owned(
        FfiDeserializer::C(CDeserializer {
            self_,
            fns: AsyncFns {
                deserialize,
                deserialize_with_headers,
                deserialize_with_headers_bytes,
                configure,
                close,
            },
            results: Arc::clone(&results),
        }),
        Some(results),
    )
}

/// Returns whether the handle stands for an asynchronous implementation, one that
/// reports through
/// `kafka_common_serialization_Deserializer__set_callback_result`: 1 for a C
/// implementation (`kafka_common_serialization_Deserializer_new_async`, the
/// only way to register one), 0 for a built-in class's view, which completes
/// within the call.
///
/// # Returns
///
/// Whether the handle stands for an asynchronous implementation, one that
/// reports through
/// `kafka_common_serialization_Deserializer__set_callback_result`: 1 for a C
/// implementation (`kafka_common_serialization_Deserializer_new_async`, the
/// only way to register one), 0 for a built-in class's view, which completes
/// within the call.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer__is_async(
    self_: *const kafka_common_serialization_Deserializer_t,
) -> i8 {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, as
    // `deserializer_ref` requires; the reference is used only within this call.
    i8::from(unsafe { deserializer_ref(self_, "self_") }.is_c())
}

/// Reports the outcome of the asynchronous call `callback_id`: on success
/// `error` is `NULL` and `result` the value (the `void *` for a
/// `deserialize*` call, `NULL` for `configure` / `close`); on failure
/// `error` is an owned error, taken over, and `result` is ignored. Callable
/// from any thread, during the call or later, even after a client consumed
/// the handle: the handle stays valid for the report of every call a client
/// started, also once that client was destroyed or its constructor failed (a
/// failed constructor's `close` of the deserializers may report after it
/// returned). A report for an unknown id, or a second one for the same id,
/// is ignored and its error freed; so is any report on a built-in class's
/// view.
///
/// # Parameters
///
/// - `callback_id` - the id the reporting function was given
/// - `result` - the value on success, `NULL` for `configure` / `close`
/// - `error` - `NULL` on success, else the owned error, taken over
///
/// # Safety
///
/// `self_` must be a valid deserializer handle, one a live client consumed, or one
/// whose call `callback_id`, started by a client, has not reported yet,
/// and `error` null or an owned error.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer__set_callback_result(
    self_: *const kafka_common_serialization_Deserializer_t,
    callback_id: i64,
    result: *mut c_void,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `error` is null or an owned error, as `take_error`
    // requires; it is consumed here.
    let error = unsafe { take_error(error) };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, kept alive by
    // its owner, by the client holding its `Arc`, or by the registry slot of the pending call
    // `callback_id` whose future was dropped (`CallbackResults::set_owner`), as `deserializer_ref`
    // requires.
    let kept = match &unsafe { deserializer_ref(self_, "self_") }.results {
        Some(results) => results.complete_owned(callback_id, result, error).1,
        None => None,
    };
    // After the last use of the handle: `kept` may be its last reference, kept since the call's
    // future was dropped.
    drop(kept);
}

/// Returns a deserialized value, or stores the owned error in `*out_err`.
///
/// # Safety
///
/// `out_err` must be valid for one write and point at null.
unsafe fn deliver(result: Result<GenericValue, Error>, out_err: *mut *mut kafka_common_Error_t) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_value` requires. The
    // `void *` returned is the implementation's, owned as its class or C implementation documents.
    unsafe { deliver_value(result, out_err, |value| value.as_ptr()) }
}

/// The bytes behind `data`, an empty array for Java's `null`.
///
/// # Safety
///
/// As [`kafka_Bytes_t::as_slice`].
unsafe fn slice<'a>(data: kafka_Bytes_t) -> &'a [u8] {
    // SAFETY: This function's `# Safety` is `kafka_Bytes_t::as_slice`'s: `data.data` is null or
    // points at `len` readable bytes that outlive `'a` and are not written during it.
    unsafe { data.as_slice() }.unwrap_or(&[])
}

/// Runs `method` through a blocking invoker: a C implementation waited for
/// on the calling thread, under the handle's lock.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle.
unsafe fn invoke(
    self_: *const kafka_common_serialization_Deserializer_t,
    method: Method,
    topic: &str,
    headers: Option<&mut RecordHeaders>,
    data: &[u8],
) -> Result<GenericValue, Error> {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, as
    // `deserializer_ref` requires; it stays alive for this call, and the guard on its mutex is
    // released before return.
    let deserializer = lock_blocking(unsafe { deserializer_ref(self_, "self_") }.imp());
    let data = if method == Method::WithHeadersBytes {
        // `ByteBuffer` data the implementation may keep a slice of, as a `BytesDeserializer`
        // does: copied once into a shared buffer.
        return deserializer.invoke(method, topic, headers, Data::Bytes(&Bytes::copy_from_slice(data)));
    } else {
        Data::Slice(data)
    };
    deserializer.invoke(method, topic, headers, data)
}

/// The `_cb` form of `method`: a built-in class runs on the calling thread
/// and `deliver` runs there; a C implementation is called at once and
/// `deliver` runs on the thread that reports.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle, and `headers` `None` or
/// valid headers reached by nothing else until `deliver` runs.
unsafe fn invoke_cb(
    self_: *const kafka_common_serialization_Deserializer_t,
    method: Method,
    topic: &str,
    headers: Option<*mut RecordHeaders>,
    data: &[u8],
    deliver: impl FnOnce(Result<*mut c_void, Error>) + Send + 'static,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, as
    // `deserializer_ref` requires; it stays alive for this call, and the guard on its mutex is
    // released before return.
    let deserializer = lock_blocking(unsafe { deserializer_ref(self_, "self_") }.imp());
    if let FfiDeserializer::C(c) = &*deserializer {
        // SAFETY: Per this function's `# Safety`, `headers` is `None` or valid and reached by
        // nothing else until `deliver` runs, as `start_with_sink` requires.
        unsafe { c.start_with_sink(method, topic, headers, data, deliver) };
        return;
    }
    // SAFETY: Per this function's `# Safety`, the headers are valid and reached by nothing else for
    // this call, which runs the built-in class to completion before it returns.
    let headers = headers.map(|headers| unsafe { &mut *headers });
    let result = if method == Method::WithHeadersBytes {
        deserializer.invoke(method, topic, headers, Data::Bytes(&Bytes::copy_from_slice(data)))
    } else {
        deserializer.invoke(method, topic, headers, Data::Slice(data))
    };
    drop(deserializer);
    deliver(result.map(|value| value.as_ptr()));
}

/// Completion of the `deserialize*` `_cb` twins: the value (`NULL` on
/// failure), an owned error (`NULL` on success) and the caller's `opaque`.
type ValueCompletion = unsafe extern "C" fn(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void);

/// Fires a `deserialize*` completion with `result`.
fn value_sink(cb: ValueCompletion, opaque: *mut c_void) -> impl FnOnce(Result<*mut c_void, Error>) + Send + 'static {
    let opaque = SendPtr(opaque);
    move |result| {
        let (value, error) = match result {
            Ok(value) => (value, ptr::null_mut()),
            Err(error) => (ptr::null_mut(), box_error(error)),
        };
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to the `_cb` twin, a valid
        // completion until it fires; this `FnOnce` fires it once. `error` is null or a fresh
        // `box_error` handle whose ownership passes to `cb`.
        unsafe { cb(value, error, opaque.get()) }
    }
}

/// `T deserialize(String topic, byte[] data)`: `data` is borrowed for the
/// call, `data.data == NULL` read as an empty array. Returns the
/// implementation's `void *`; on failure stores the owned error in
/// `*out_err` and returns `NULL`. Blocks until a C implementation reports.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
///
/// # Returns
///
/// deserialized typed data; may be `NULL`
///
/// # Errors
///
/// - The error the deserializer reports.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle, `topic` a valid
/// NUL-terminated string, `data` null or a valid array and
/// `out_err` a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    data: kafka_Bytes_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string, as
    // `require_str` requires; it is copied into an owned `String`.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle and `data` null
    // or a valid array, read only during this call: an implementation that outlives the call gets a
    // copy.
    let result = unsafe { invoke(self_, Method::Deserialize, &topic, None, slice(data)) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot pointing at null, as
    // `deliver` requires.
    unsafe { deliver(result, out_err) }
}

/// Completion of `kafka_common_serialization_Deserializer_deserialize_cb`.
pub type kafka_common_serialization_Deserializer_deserialize_cb_t =
    Option<unsafe extern "C" fn(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// Non-blocking `kafka_common_serialization_Deserializer_deserialize`:
/// `cb` receives the value or an owned error, with `opaque`. A built-in class
/// runs on the calling thread and `cb` fires there before this returns; a C
/// implementation is called at once and `cb` fires on the thread that reports (a deserializer has no
/// callbacks vector to queue on). The arguments are copied.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - The error the deserializer reports, delivered to `cb`.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic, delivered to `cb`.
///
/// # Safety
///
/// As the blocking form, without `out_err`; `cb` must stay valid until it
/// fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: The guard runs this only when the body did not return. The body hands `cb` over only
    // as its last step, to the sink it registers or the completion it fires; nothing after that can
    // panic, as the C method cannot unwind into Rust. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires; `run_inline` fires it on this thread.
    unsafe { deliver_panic_value(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize_cb(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    data: kafka_Bytes_t,
    cb: kafka_common_serialization_Deserializer_deserialize_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle and `data` null
    // or a valid array, read only during this call.
    unsafe { invoke_cb(self_, Method::Deserialize, &topic, None, slice(data), value_sink(cb, opaque)) }
}

/// `T deserialize(String topic, Headers headers, byte[] data)`; the value
/// is delivered as for `kafka_common_serialization_Deserializer_deserialize`.
/// The implementation may add to or remove from `headers`, in place: its
/// changes are in `headers` when this returns. Header handles obtained
/// through `headers` before the call (its `__as_Headers` view's
/// `last_header`, `headers`, `to_array`) are invalid after it, as after a
/// change made through the view itself; ask the view again.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `headers` - headers associated with the record
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
///
/// # Returns
///
/// deserialized typed data; may be `NULL`
///
/// # Errors
///
/// - The error the deserializer reports.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle, `topic` a valid
/// NUL-terminated string, `headers` a valid record-headers handle not used
/// otherwise for the call, `data` null or a valid array and `out_err` a
/// valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize_with_headers(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    headers: *mut kafka_common_header_internals_RecordHeaders_t,
    data: kafka_Bytes_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `headers` is a valid record-headers handle, which the
    // caller keeps alive and does not use otherwise for this call, as `record_headers_mut` requires.
    let headers = unsafe { record_headers_mut(headers, "headers") };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle and `data` null
    // or a valid array, read only during this call.
    let result = unsafe { invoke(self_, Method::WithHeaders, &topic, Some(headers), slice(data)) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot pointing at null.
    unsafe { deliver(result, out_err) }
}

/// Completion of
/// `kafka_common_serialization_Deserializer_deserialize_with_headers_cb`.
pub type kafka_common_serialization_Deserializer_deserialize_with_headers_cb_t =
    Option<unsafe extern "C" fn(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// Non-blocking
/// `kafka_common_serialization_Deserializer_deserialize_with_headers`; `cb`
/// fires as for `kafka_common_serialization_Deserializer_deserialize_cb`.
/// `topic` and `data` are copied; `headers` must stay valid until `cb`
/// fires, and unused otherwise until then: the implementation reads and
/// changes them in place, so what it adds or removes is in `headers` when
/// `cb` fires. Header handles obtained through `headers` before the call are
/// invalid after it, as for the blocking form.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `headers` - headers associated with the record
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - The error the deserializer reports, delivered to `cb`.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic, delivered to `cb`.
///
/// # Safety
///
/// As the blocking form, without `out_err`, with `headers` valid and
/// unused otherwise until `cb` fires; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: As for `kafka_common_serialization_Deserializer_deserialize_cb`: `cb` has not fired
    // for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize_with_headers_cb(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    headers: *mut kafka_common_header_internals_RecordHeaders_t,
    data: kafka_Bytes_t,
    cb: kafka_common_serialization_Deserializer_deserialize_with_headers_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `headers` is a valid record-headers handle, alive and
    // not used otherwise until `cb` fires; the pointer keeps the handle's provenance.
    let headers = ptr::from_mut(unsafe { record_headers_mut(headers, "headers") });
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, `data` null or
    // a valid array, read only during this call, and `headers` valid and unused otherwise until
    // `cb` fires.
    unsafe {
        invoke_cb(
            self_,
            Method::WithHeaders,
            &topic,
            Some(headers),
            slice(data),
            value_sink(cb, opaque),
        )
    }
}

/// `T deserialize(String topic, Headers headers, ByteBuffer data)`
/// (KIP-863): `data` is copied once into a buffer the implementation may
/// keep a slice of, as a `BytesDeserializer` does; the value is delivered as
/// for `kafka_common_serialization_Deserializer_deserialize`.
/// The implementation may add to or remove from `headers`, in place: its
/// changes are in `headers` when this returns. Header handles obtained
/// through `headers` before the call (its `__as_Headers` view's
/// `last_header`, `headers`, `to_array`) are invalid after it, as after a
/// change made through the view itself; ask the view again.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `headers` - headers associated with the record
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
///
/// # Returns
///
/// deserialized typed data; may be `NULL`
///
/// # Errors
///
/// - The error the deserializer reports.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle, `topic` a valid
/// NUL-terminated string, `headers` a valid record-headers handle not used
/// otherwise for the call, `data` null or a valid array and `out_err` a
/// valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize_with_headers_bytes(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    headers: *mut kafka_common_header_internals_RecordHeaders_t,
    data: kafka_Bytes_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut c_void {
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `headers` is a valid record-headers handle, which the
    // caller keeps alive and does not use otherwise for this call, as `record_headers_mut` requires.
    let headers = unsafe { record_headers_mut(headers, "headers") };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle and `data` null
    // or a valid array, read only during this call.
    let result = unsafe { invoke(self_, Method::WithHeadersBytes, &topic, Some(headers), slice(data)) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot pointing at null.
    unsafe { deliver(result, out_err) }
}

/// Completion of
/// `kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb`.
pub type kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb_t =
    Option<unsafe extern "C" fn(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// Non-blocking
/// `kafka_common_serialization_Deserializer_deserialize_with_headers_bytes`;
/// `cb` fires as for
/// `kafka_common_serialization_Deserializer_deserialize_cb`.
/// `topic` and `data` are copied; `headers` must stay valid until `cb`
/// fires, and unused otherwise until then: the implementation reads and
/// changes them in place, so what it adds or removes is in `headers` when
/// `cb` fires. Header handles obtained through `headers` before the call are
/// invalid after it, as for the blocking form.
///
/// # Parameters
///
/// - `topic` - topic associated with the data
/// - `headers` - headers associated with the record
/// - `data` - serialized bytes; `data.data == NULL` is read as an empty array
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - The error the deserializer reports, delivered to `cb`.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic, delivered to `cb`.
///
/// # Safety
///
/// As the blocking form, without `out_err`, with `headers` valid and
/// unused otherwise until `cb` fires; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: As for `kafka_common_serialization_Deserializer_deserialize_cb`: `cb` has not fired
    // for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb(
    self_: *const kafka_common_serialization_Deserializer_t,
    topic: *const c_char,
    headers: *mut kafka_common_header_internals_RecordHeaders_t,
    data: kafka_Bytes_t,
    cb: kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic` is a valid NUL-terminated string.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `headers` is a valid record-headers handle, alive and
    // not used otherwise until `cb` fires; the pointer keeps the handle's provenance.
    let headers = ptr::from_mut(unsafe { record_headers_mut(headers, "headers") });
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, `data` null or
    // a valid array, read only during this call, and `headers` valid and unused otherwise until
    // `cb` fires.
    unsafe {
        invoke_cb(
            self_,
            Method::WithHeadersBytes,
            &topic,
            Some(headers),
            slice(data),
            value_sink(cb, opaque),
        )
    }
}

/// Runs a `void` method (`configure` or `close`) through an invoker: the
/// call `start` makes, `None` for the Java default, on the calling thread,
/// or a built-in's future.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle.
unsafe fn invoke_void(
    self_: *const kafka_common_serialization_Deserializer_t,
    start: impl FnOnce(&CDeserializer) -> Option<Report<'_, ()>>,
    builtin: impl AsyncFnOnce(&mut FfiDeserializer) -> Result<(), Error>,
) -> Result<(), Error> {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, as
    // `deserializer_ref` requires; the reference and the guard on its mutex are used only within
    // this call.
    let mut deserializer = lock_blocking(unsafe { deserializer_ref(self_, "self_") }.imp());
    match &mut *deserializer {
        FfiDeserializer::C(c) => start(c).map_or(Ok(()), block_on_thread),
        other => ready(builtin(other)).and_then(|r| r),
    }
}

/// Configure this class. Blocks until a C implementation reports.
///
/// # Parameters
///
/// - `configs` - configs in key/value pairs
/// - `is_key` - whether the deserializer is used for the key or the value
///
/// # Errors
///
/// - The error the deserializer reports.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic.
///
/// # Safety
///
/// `configs` maps NUL-terminated keys to NUL-terminated values, copied
/// during the call. `self_` must be a valid deserializer handle, `configs` a
/// valid map of NUL-terminated strings (a `NULL` is refused with
/// `LocalNullPointerError`) and `out_err` a valid slot pointing at null. An
/// error stored in `*out_err` is owned by the caller, freed with
/// `kafka_common_Error_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_configure(
    self_: *mut kafka_common_serialization_Deserializer_t,
    configs: *const kafka_Map_t,
    is_key: i8,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `configs` is a valid map of NUL-terminated
    // strings.
    let configs = unsafe { read_configs(configs) };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle.
    let result = unsafe {
        invoke_void(
            self_,
            |c| c.start_configure(&configs, is_key != 0),
            async |d| d.configure(&configs, is_key != 0).await,
        )
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot pointing at null.
    unsafe { deliver_unit(result, out_err) }
}

/// Completion of `kafka_common_serialization_Deserializer_configure_cb`:
/// `configure` is void, so it receives an owned error (`NULL` on success)
/// and `opaque`.
pub type kafka_common_serialization_Deserializer_configure_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// Configure this class, without blocking.
///
/// # Parameters
///
/// - `configs` - configs in key/value pairs
/// - `is_key` - whether the deserializer is used for the key or the value
/// - `cb` - the completion, receiving the error, `NULL` on success; fired on
///   the calling thread, or, for a C implementation's own `configure`, on the
///   thread that reports
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - The error the deserializer reports, delivered to `cb`.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic, delivered to `cb`.
///
/// # Safety
///
/// As the blocking form, without `out_err`; `cb` must stay valid until it
/// fires, and owns the error it receives, freed with
/// `kafka_common_Error_destroy`.
#[ffi_guard(on_panic = |err| {
    // SAFETY: The guard runs this only when the body did not return. The body hands `cb` over only
    // as its last step; nothing after that can panic, as the C method cannot unwind into Rust. So
    // `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_configure_cb(
    self_: *mut kafka_common_serialization_Deserializer_t,
    configs: *const kafka_Map_t,
    is_key: i8,
    cb: kafka_common_serialization_Deserializer_configure_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `configs` is a valid map of NUL-terminated
    // strings.
    let configs = unsafe { read_configs(configs) };
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle.
    unsafe {
        invoke_void_cb(
            self_,
            |c| c.start_configure_with_sink(&configs, is_key != 0, error_sink(cb, opaque)),
            async |d| d.configure(&configs, is_key != 0).await,
            cb,
            opaque,
        )
    }
}

/// Close this deserializer. Blocks until a C implementation reports.
///
/// This method must be idempotent as it may be called multiple times.
///
/// # Errors
///
/// - The error the deserializer reports.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle and `out_err` a valid slot
/// pointing at null. An error stored in `*out_err` is owned by the caller,
/// freed with `kafka_common_Error_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_close(
    self_: *mut kafka_common_serialization_Deserializer_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle.
    let result = unsafe { invoke_void(self_, |c| c.start_close(ptr::null()), async |d| d.close().await) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot pointing at null.
    unsafe { deliver_unit(result, out_err) }
}

/// Completion of `kafka_common_serialization_Deserializer_close_cb`:
/// `close` is void, so it receives an owned error (`NULL` on success) and
/// `opaque`.
pub type kafka_common_serialization_Deserializer_close_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// Non-blocking `kafka_common_serialization_Deserializer_close`: `cb`
/// fires as for `kafka_common_serialization_Deserializer_configure_cb`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - The error the deserializer reports, delivered to `cb`.
/// - `kafka_common_Error_is_local_illegal_state_error` for a caught Rust panic, delivered to `cb`.
///
/// # Safety
///
/// As the blocking form, without `out_err`; `cb` must stay valid until it
/// fires, and owns the error it receives, freed with
/// `kafka_common_Error_destroy`.
#[ffi_guard(on_panic = |err| {
    // SAFETY: As for `kafka_common_serialization_Deserializer_configure_cb`: `cb` has not fired for
    // this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_close_cb(
    self_: *mut kafka_common_serialization_Deserializer_t,
    cb: kafka_common_serialization_Deserializer_close_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle.
    unsafe {
        invoke_void_cb(
            self_,
            |c| c.start_close_with_sink(error_sink(cb, opaque)),
            async |d| d.close().await,
            cb,
            opaque,
        )
    }
}

/// The `_cb` form of a `void` method: a C implementation is started with
/// `with_sink`, which fires `cb` when it reports (`false` for the Java
/// default, fired here with success); a built-in class runs as for
/// [`invoke_void`] and `cb` fires on the calling thread with its outcome.
///
/// # Safety
///
/// `self_` must be a valid deserializer handle and `cb` a valid completion.
unsafe fn invoke_void_cb(
    self_: *const kafka_common_serialization_Deserializer_t,
    with_sink: impl FnOnce(&CDeserializer) -> bool,
    builtin: impl AsyncFnOnce(&mut FfiDeserializer) -> Result<(), Error>,
    cb: ErrorCompletion,
    opaque: *mut c_void,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a valid deserializer handle, as
    // `deserializer_ref` requires.
    let mut deserializer = lock_blocking(unsafe { deserializer_ref(self_, "self_") }.imp());
    let result = match &mut *deserializer {
        FfiDeserializer::C(c) => {
            if with_sink(c) {
                return;
            }
            Ok(())
        },
        other => ready(builtin(other)).and_then(|r| r),
    };
    drop(deserializer);
    let error = match result {
        Ok(()) => ptr::null_mut(),
        Err(error) => box_error(error),
    };
    // SAFETY: Per this function's `# Safety`, `cb` is a valid completion, not yet fired: no sink
    // took it (`with_sink` returned `false` or was not called). `error` is null or a fresh
    // `box_error` handle whose ownership passes to `cb`.
    unsafe { cb(error, opaque) }
}

impl CDeserializer {
    /// `configure` for the `_cb` twin: `false` for the Java default, `sink`
    /// dropped unfired.
    fn start_configure_with_sink(&self, configs: &HashMap<String, String>, is_key: bool, sink: ResultSink) -> bool {
        let Some(configure) = self.fns.configure else {
            return false;
        };
        let configs = SendPtr(build_configs(configs).cast());
        let id = self.results.register(Box::new(move |result| {
            sink(result);
            // SAFETY: `configs` is the owned map built above, read by the implementation until it
            // reported, which is now; destroyed once, here.
            unsafe { kafka_Map_destroy(configs.get().cast()) };
        }));
        // SAFETY: `configure` and `self.self_` are the pair the C caller registered together through
        // `kafka_common_serialization_Deserializer_new_async`; `configs` is owned by the sink until
        // the report for `id`, as the `_async_fn_t` rustdoc states.
        unsafe { configure(self.self_, configs.get().cast(), i8::from(is_key), ptr::null(), id) };
        true
    }

    /// `close` for the `_cb` twin: `false` for the Java default, `sink`
    /// dropped unfired.
    fn start_close_with_sink(&self, sink: ResultSink) -> bool {
        let Some(close) = self.fns.close else {
            return false;
        };
        let id = self.results.register(sink);
        // SAFETY: `close` and `self.self_` are the pair the C caller registered together through
        // `kafka_common_serialization_Deserializer_new_async`.
        unsafe { close(self.self_, ptr::null(), id) };
        true
    }
}

/// Frees an owned handle; null is a no-op. The view a class handle hands
/// out (`__as_Deserializer`) is never passed here, nor a handle a client
/// consumed. Every asynchronous call made through the handle must have
/// reported.
///
/// # Safety
///
/// `self_` must be null or an owned deserializer handle neither destroyed
/// nor consumed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_common_serialization_Deserializer_destroy(
    self_: *mut kafka_common_serialization_Deserializer_t,
) {
    if !self_.is_null() {
        // SAFETY: Per this function's `# Safety`, `self_` is an owned handle neither destroyed nor
        // consumed: the `Arc::into_raw` of `DeserializerInner::owned`, whose reference the C caller
        // still holds; it is released exactly once here.
        drop(unsafe { Arc::from_raw(self_.cast_const().cast::<DeserializerInner>()) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};
    use std::sync::Mutex;

    /// An empty configuration map, shared by the tests of this module and never freed.
    fn no_configs() -> *const crate::ffi::util::kafka_Map_t {
        static MAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *MAP.get_or_init(|| crate::ffi::util::kafka_Map_new() as usize) as *const crate::ffi::util::kafka_Map_t
    }

    use super::*;
    use crate::common::header::{Header, Headers};
    use crate::ffi::common::header::internals::record_headers::{
        box_record_headers, kafka_common_header_internals_RecordHeaders_destroy,
    };
    use crate::ffi::common::{
        kafka_common_Error_destroy, kafka_common_Error_message, kafka_common_Error_serialization,
    };
    use crate::ffi::util::{into_c_string, kafka_Map_new, kafka_Map_size, kafka_string_destroy};

    fn text(data: kafka_Bytes_t) -> String {
        // SAFETY: Test code: `data` is a view the invoker built over a live slice, read during the
        // call.
        String::from_utf8(unsafe { slice(data) }.to_vec()).unwrap()
    }
    unsafe fn take_string(out: *mut c_void) -> String {
        // SAFETY: Test code: `out` is an owned `char *` a C deserializer of these tests returned from
        // `into_c_string`, read before `kafka_string_destroy` frees it once.
        let s = unsafe { CStr::from_ptr(out as *const c_char) }.to_str().unwrap().to_string();
        // SAFETY: Test code: `out` is an owned `char *` from `into_c_string`, not yet freed, and
        // not used after this call.
        unsafe { kafka_string_destroy(out as *mut c_char) };
        s
    }

    /// A call an asynchronous C deserializer of these tests was handed: the
    /// pointers it reads when it reports, kept as addresses so the call can
    /// cross to the reporting thread.
    struct AsyncCall {
        id: i64,
        topic: usize,
        data: usize,
        len: i32,
    }

    /// An asynchronous C deserializer producing an owned `char *` with the
    /// bytes upper-cased: it reports during the call (`inline`) or leaves
    /// the call for the test to report.
    struct AsyncUpper {
        handle: std::sync::atomic::AtomicPtr<kafka_common_serialization_Deserializer_t>,
        inline: bool,
        pending: Mutex<Vec<AsyncCall>>,
        calls: Mutex<Vec<String>>,
        /// The address of each header `k` value read through the C
        /// `Headers` functions.
        seen: Mutex<Vec<usize>>,
    }

    impl AsyncUpper {
        fn new(inline: bool) -> Self {
            Self {
                handle: std::sync::atomic::AtomicPtr::new(ptr::null_mut()),
                inline,
                pending: Mutex::default(),
                calls: Mutex::default(),
                seen: Mutex::default(),
            }
        }

        /// Registers `self` through `_new_async`, every method set.
        fn register(&self) -> *mut kafka_common_serialization_Deserializer_t {
            let handle = kafka_common_serialization_Deserializer_new_async(
                self as *const Self as *mut c_void,
                Some(async_deserialize),
                None,
                Some(async_deserialize_with_headers_bytes),
                Some(async_configure),
                Some(async_close),
            );
            self.handle.store(handle, std::sync::atomic::Ordering::SeqCst);
            handle
        }

        /// The next call left for the test, waiting for it up to 10 s.
        fn next_call(&self) -> AsyncCall {
            for _ in 0..10_000 {
                if let Some(call) = self.pending.lock().unwrap().pop() {
                    return call;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            panic!("no asynchronous call arrived");
        }

        fn handle(&self) -> *const kafka_common_serialization_Deserializer_t {
            self.handle.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// A `close` whose future is dropped before C reports, with the client
    /// that consumed the handle: the handle stays valid for the later report,
    /// which frees it, as a failed consumer constructor needs (its runtime
    /// drops the pending close).
    #[test]
    fn a_dropped_close_keeps_the_consumed_handle_until_it_reports() {
        #[derive(Default)]
        struct PendingClose {
            ids: Mutex<Vec<i64>>,
        }
        unsafe extern "C" fn unused(
            _: *mut c_void,
            _: *const c_char,
            _: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            _: i64,
        ) {
            unreachable!("deserialize is not called");
        }
        unsafe extern "C" fn pending_close(
            self_: *mut c_void,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: Test code: `self_` is the `&PendingClose` registered below, which outlives
            // the handle.
            unsafe { &*(self_ as *const PendingClose) }.ids.lock().unwrap().push(id);
        }
        let imp = PendingClose::default();
        let handle = kafka_common_serialization_Deserializer_new_async(
            &imp as *const PendingClose as *mut c_void,
            Some(unused),
            None,
            None,
            None,
            Some(pending_close),
        );
        // SAFETY: Test code: `handle` is the live owned handle above, taken once, not used after but
        // for the report below.
        let deserializer = unsafe { take_deserializer(handle, "handle") };
        let alive = Arc::downgrade(&deserializer);
        let mut close = Box::pin(async move { Deserializer::close(&mut *deserializer.imp().lock().await).await });
        assert!(
            std::pin::pin!(close.as_mut())
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending(),
            "the close waits for its report"
        );
        drop(close);
        assert!(alive.upgrade().is_some(), "the pending close keeps the handle");
        let id = imp.ids.lock().unwrap()[0];
        // SAFETY: Test code: the handle is kept alive by the pending close `id`; a `NULL` result is
        // the success of a `void` method.
        unsafe {
            kafka_common_serialization_Deserializer__set_callback_result(handle, id, ptr::null_mut(), ptr::null_mut())
        };
        assert!(alive.upgrade().is_none(), "the report released the handle");
    }

    fn async_upper<'a>(self_: *mut c_void) -> &'a AsyncUpper {
        // SAFETY: Test code: `self_` is the `&AsyncUpper` the tests register, which outlives every
        // call that passes it back.
        unsafe { &*(self_ as *const AsyncUpper) }
    }

    /// Reads what `call` was handed and reports the upper-cased bytes, or an
    /// error for "fail".
    ///
    /// # Safety
    ///
    /// `call` must not have been reported yet: its pointers are then still
    /// kept alive by the handle.
    unsafe fn report(imp: &AsyncUpper, call: &AsyncCall) {
        // SAFETY: Per this function's `# Safety`, the call is unreported, so the topic and data it
        // was handed are still valid, as the `_async_fn_t` rustdoc states.
        let (topic, text) = unsafe {
            (
                CStr::from_ptr(call.topic as *const c_char).to_str().unwrap().to_string(),
                text(kafka_Bytes_t { data: call.data as *const u8, len: call.len }),
            )
        };
        imp.calls.lock().unwrap().push(format!("{topic} {text}"));
        let (value, error) = if text == "fail" {
            let message = CString::new("cannot deserialize fail").unwrap();
            // SAFETY: Test code: `message` outlives the constructor, which copies it.
            (ptr::null_mut(), unsafe { kafka_common_Error_serialization(message.as_ptr()) })
        } else {
            (into_c_string(&text.to_uppercase()) as *mut c_void, ptr::null_mut())
        };
        // SAFETY: Test code: the handle is alive until the test destroys it, after every report;
        // `error` is null or a fresh owned error, taken over.
        unsafe { kafka_common_serialization_Deserializer__set_callback_result(imp.handle(), call.id, value, error) };
    }

    fn take_call(self_: *mut c_void, call: AsyncCall) {
        let imp = async_upper(self_);
        if imp.inline {
            // SAFETY: Test code: the call is being made, so it is unreported.
            unsafe { report(imp, &call) };
        } else {
            imp.pending.lock().unwrap().push(call);
        }
    }

    unsafe extern "C" fn async_deserialize(
        self_: *mut c_void,
        topic: *const c_char,
        data: kafka_Bytes_t,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        id: i64,
    ) {
        take_call(
            self_,
            AsyncCall { id, topic: topic as usize, data: data.data as usize, len: data.len },
        );
    }

    unsafe extern "C" fn async_deserialize_with_headers_bytes(
        self_: *mut c_void,
        topic: *const c_char,
        headers: *mut kafka_common_header_internals_RecordHeaders_t,
        data: kafka_Bytes_t,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        id: i64,
    ) {
        use crate::ffi::common::header::internals::record_header::kafka_common_header_internals_RecordHeader__as_Header;
        use crate::ffi::common::header::internals::record_headers::kafka_common_header_internals_RecordHeaders__as_Headers;
        use crate::ffi::common::header::{kafka_common_header_Header_value, kafka_common_header_Headers_last_header};
        // SAFETY: Test code: `headers` are the record's, kept by the slot until the report; the
        // view is only read here, and the header handle `last_header` returns is read at once.
        let k = unsafe {
            kafka_common_header_Headers_last_header(
                kafka_common_header_internals_RecordHeaders__as_Headers(headers),
                c"k".as_ptr(),
            )
        };
        let has_k = !k.is_null();
        if has_k {
            // SAFETY: As above.
            let value =
                unsafe { kafka_common_header_Header_value(kafka_common_header_internals_RecordHeader__as_Header(k)) };
            async_upper(self_).seen.lock().unwrap().push(value.data as usize);
        }
        async_upper(self_)
            .calls
            .lock()
            .unwrap()
            .push(format!("with_headers_bytes k={has_k}"));
        take_call(
            self_,
            AsyncCall { id, topic: topic as usize, data: data.data as usize, len: data.len },
        );
    }

    unsafe extern "C" fn async_configure(
        self_: *mut c_void,
        configs: *const kafka_Map_t,
        is_key: i8,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        id: i64,
    ) {
        let imp = async_upper(self_);
        // SAFETY: Test code: `configs` is the map the handle keeps until the report.
        let size = unsafe { kafka_Map_size(configs) };
        imp.calls.lock().unwrap().push(format!("configure {size} is_key={is_key}"));
        // SAFETY: Test code: the handle is alive; a `NULL` result is the success of a `void` method.
        unsafe {
            kafka_common_serialization_Deserializer__set_callback_result(
                imp.handle(),
                id,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
    }

    unsafe extern "C" fn async_close(
        self_: *mut c_void,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        id: i64,
    ) {
        let imp = async_upper(self_);
        imp.calls.lock().unwrap().push("close".to_string());
        // SAFETY: Test code: the handle is alive; a `NULL` result is the success of a `void` method.
        unsafe {
            kafka_common_serialization_Deserializer__set_callback_result(
                imp.handle(),
                id,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
    }

    /// Polls `future` once, with a waker that does nothing.
    fn poll_once<F: Future + ?Sized>(future: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
        future.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    }

    /// What a `_cb` completion of these tests received, and on which thread.
    type Completions = Mutex<Vec<(Result<String, String>, std::thread::ThreadId)>>;

    unsafe extern "C" fn record_completion(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        // SAFETY: Test code: `opaque` is the `&Completions` the test passed, alive until the
        // completion fired; `error` is null or an owned error, read and freed once; `value` is
        // otherwise an owned string, freed once by `take_string`.
        let outcome = unsafe {
            if error.is_null() {
                Ok(take_string(value))
            } else {
                let message = CStr::from_ptr(kafka_common_Error_message(error)).to_str().unwrap().to_string();
                kafka_common_Error_destroy(error);
                Err(message)
            }
        };
        // SAFETY: As above.
        let completions = unsafe { &*(opaque as *const Completions) };
        completions.lock().unwrap().push((outcome, std::thread::current().id()));
    }

    /// Runs the blocking `deserialize` invoker on `data`.
    ///
    /// # Safety
    ///
    /// `handle` must be a valid deserializer handle.
    unsafe fn blocking_deserialize(
        handle: *const kafka_common_serialization_Deserializer_t,
        data: &[u8],
    ) -> Result<String, String> {
        let topic = CString::new("t").unwrap();
        let mut err = ptr::null_mut();
        // SAFETY: Per this function's `# Safety`, `handle` is valid; `topic` and `data` outlive the
        // call; `err` is a valid slot pointing at null; the value or error returned is owned and
        // freed once.
        unsafe {
            let out = kafka_common_serialization_Deserializer_deserialize(
                handle,
                topic.as_ptr(),
                kafka_Bytes_t::from_slice(data),
                &raw mut err,
            );
            if err.is_null() {
                Ok(take_string(out))
            } else {
                assert!(out.is_null());
                let message = CStr::from_ptr(kafka_common_Error_message(err)).to_str().unwrap().to_string();
                kafka_common_Error_destroy(err);
                Err(message)
            }
        }
    }

    #[test]
    fn async_c_deserializer_reporting_inside_the_call_is_reached_through_the_invokers() {
        let imp = AsyncUpper::new(true);
        let handle = imp.register();
        let topic = CString::new("t").unwrap();
        let mut record_headers = RecordHeaders::new();
        record_headers.add_with_key_value("k", Some(b"v")).unwrap();
        let headers = box_record_headers(record_headers);
        let completions = Completions::default();
        // SAFETY: Test code: `handle` comes from `_new_async` and is destroyed once, at the end,
        // after every report; `imp` outlives it; `headers` is destroyed once, after the last call
        // reading it; `topic` and the arrays outlive the calls; `err` is a valid slot pointing at
        // null, and the values returned are owned strings `take_string` frees once; `completions`
        // outlives every completion, which fires before `_cb` returns.
        unsafe {
            assert_eq!(blocking_deserialize(handle, b"hello"), Ok("HELLO".to_string()));
            assert_eq!(
                blocking_deserialize(handle, b"fail"),
                Err("cannot deserialize fail".to_string())
            );
            let mut err = ptr::null_mut();
            let out = kafka_common_serialization_Deserializer_deserialize_with_headers_bytes(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"world"),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "WORLD");
            // `deserialize_with_headers` is `NULL`: Java's default, `deserialize(topic, data)`.
            let out = kafka_common_serialization_Deserializer_deserialize_with_headers(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"plain"),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "PLAIN");

            kafka_common_serialization_Deserializer_deserialize_cb(
                handle,
                topic.as_ptr(),
                kafka_Bytes_t::from_slice(b"cb"),
                Some(record_completion),
                &completions as *const Completions as *mut c_void,
            );
            assert_eq!(
                *completions.lock().unwrap(),
                [(Ok("CB".to_string()), std::thread::current().id())],
                "an inline report fires the completion before `_cb` returns"
            );

            let map = kafka_Map_new();
            kafka_common_serialization_Deserializer_configure(handle, map, 1, &raw mut err);
            assert!(err.is_null());
            kafka_Map_destroy(map);
            kafka_common_serialization_Deserializer_close(handle, &raw mut err);
            assert!(err.is_null());

            kafka_common_header_internals_RecordHeaders_destroy(headers);
            kafka_common_serialization_Deserializer_destroy(handle);
        }
        assert_eq!(
            *imp.calls.lock().unwrap(),
            [
                "t hello",
                "t fail",
                "with_headers_bytes k=true",
                "t world",
                "t plain",
                "t cb",
                "configure 0 is_key=1",
                "close",
            ]
        );
    }

    /// A C deserializer reads the record's own header buffers, shared with
    /// the record and not copied, through the trait's future (the consumer's
    /// path), the blocking invoker and the `_cb` twin, whether it reports
    /// during the call or later from another thread.
    #[test]
    fn a_c_deserializer_reads_the_records_own_headers() {
        for inline in [true, false] {
            let imp = AsyncUpper::new(inline);
            let handle = SendPtr(imp.register().cast());
            let reporter = || {
                if !inline {
                    let call = imp.next_call();
                    // SAFETY: Test code: the call was just taken, unreported.
                    unsafe { report(&imp, &call) };
                }
            };
            let mut record_headers = RecordHeaders::new();
            record_headers.add_with_key_value("k", Some(b"v")).unwrap();
            let address = record_headers.last_header("k").unwrap().value().unwrap().as_ptr() as usize;
            std::thread::scope(|scope| {
                let thread = scope.spawn(reporter);
                let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
                let value = runtime.block_on(async {
                    // SAFETY: Test code: the handle is valid until destroyed below.
                    let inner = unsafe { deserializer_ref(handle.get().cast(), "value") };
                    let guard = inner.imp().lock().await;
                    let data = Bytes::from_static(b"trait");
                    Deserializer::deserialize_with_headers_bytes(&*guard, "t", &mut record_headers, &data).await
                });
                thread.join().unwrap();
                // SAFETY: Test code: an owned string the implementation reported, freed once.
                assert_eq!(unsafe { take_string(value.unwrap().as_ptr()) }, "TRAIT");
                assert_eq!(
                    imp.seen.lock().unwrap().pop(),
                    Some(address),
                    "inline={inline}: the record's buffer"
                );

                let headers = box_record_headers(record_headers.clone());
                let topic = CString::new("t").unwrap();
                let completions = Completions::default();
                // SAFETY: Test code: the handles are valid until destroyed, once, below; `err` is a
                // valid slot pointing at null; `topic`, the arrays, `headers` and `completions`
                // outlive each call and its completion, which fires before the join that follows
                // it; the values returned are owned strings freed once.
                unsafe {
                    let thread = scope.spawn(reporter);
                    let mut err = ptr::null_mut();
                    let out = kafka_common_serialization_Deserializer_deserialize_with_headers_bytes(
                        handle.get().cast(),
                        topic.as_ptr(),
                        headers,
                        kafka_Bytes_t::from_slice(b"invoker"),
                        &raw mut err,
                    );
                    thread.join().unwrap();
                    assert!(err.is_null());
                    assert_eq!(take_string(out), "INVOKER");
                    assert_eq!(
                        imp.seen.lock().unwrap().pop(),
                        Some(address),
                        "inline={inline}: shared, not copied"
                    );

                    kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb(
                        handle.get().cast(),
                        topic.as_ptr(),
                        headers,
                        kafka_Bytes_t::from_slice(b"cb"),
                        Some(record_completion),
                        &completions as *const Completions as *mut c_void,
                    );
                    scope.spawn(reporter).join().unwrap();
                    assert_eq!(completions.lock().unwrap().pop().unwrap().0, Ok("CB".to_string()));
                    assert_eq!(
                        imp.seen.lock().unwrap().pop(),
                        Some(address),
                        "inline={inline}: shared, not copied"
                    );
                    kafka_common_header_internals_RecordHeaders_destroy(headers);
                }
            });
            // SAFETY: Test code: every call reported; the handle is destroyed once.
            unsafe { kafka_common_serialization_Deserializer_destroy(handle.get().cast()) };
        }
    }

    #[test]
    fn async_c_deserializer_reporting_later_from_another_thread() {
        let imp = AsyncUpper::new(false);
        let handle = SendPtr(imp.register().cast());
        let reporter = |count: usize| {
            let imp = &imp;
            move || {
                for _ in 0..count {
                    let call = imp.next_call();
                    // SAFETY: Test code: the call was just taken, unreported.
                    unsafe { report(imp, &call) };
                }
                std::thread::current().id()
            }
        };
        std::thread::scope(|scope| {
            // The blocking invoker parks the calling thread until the report.
            let thread = scope.spawn(reporter(2));
            // SAFETY: Test code: the handle is valid until destroyed below.
            unsafe {
                assert_eq!(blocking_deserialize(handle.get().cast(), b"late"), Ok("LATE".to_string()));
                assert_eq!(
                    blocking_deserialize(handle.get().cast(), b"fail"),
                    Err("cannot deserialize fail".to_string())
                );
            }
            thread.join().unwrap();

            // The `_cb` twin returns at once; the completion fires on the reporting thread.
            let completions = Completions::default();
            let topic = CString::new("t").unwrap();
            // SAFETY: Test code: the handle is valid; `topic` and the data are copied by `_cb`;
            // `completions` outlives the completion, which fires before the join below.
            unsafe {
                kafka_common_serialization_Deserializer_deserialize_cb(
                    handle.get().cast(),
                    topic.as_ptr(),
                    kafka_Bytes_t::from_slice(b"cb"),
                    Some(record_completion),
                    &completions as *const Completions as *mut c_void,
                );
            }
            drop(topic);
            assert!(completions.lock().unwrap().is_empty(), "nothing reported yet");
            let reporting = scope.spawn(reporter(1)).join().unwrap();
            assert_eq!(*completions.lock().unwrap(), [(Ok("CB".to_string()), reporting)]);

            // The trait's future, as a consumer awaits it.
            let thread = scope.spawn(reporter(1));
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let value = runtime.block_on(async {
                // SAFETY: Test code: the handle is valid until destroyed below.
                let inner = unsafe { deserializer_ref(handle.get().cast(), "value") };
                let guard = inner.imp().lock().await;
                let mut headers = RecordHeaders::new();
                headers.add_with_key_value("k", Some(b"v")).unwrap();
                let data = Bytes::from(b"async".to_vec());
                Deserializer::deserialize_with_headers_bytes(&*guard, "t", &mut headers, &data).await
            });
            thread.join().unwrap();
            // SAFETY: Test code: an owned string the implementation reported, freed once.
            assert_eq!(unsafe { take_string(value.unwrap().as_ptr()) }, "ASYNC");
        });
        // SAFETY: Test code: every call reported; the handle is destroyed once.
        unsafe { kafka_common_serialization_Deserializer_destroy(handle.get().cast()) };
        assert_eq!(
            *imp.calls.lock().unwrap(),
            ["t late", "t fail", "t cb", "with_headers_bytes k=true", "t async"]
        );
    }

    #[test]
    fn a_second_report_is_ignored_and_its_error_freed() {
        let imp = AsyncUpper::new(false);
        let handle = imp.register();
        let completions = Completions::default();
        let topic = CString::new("t").unwrap();
        // SAFETY: Test code: the handle is valid until destroyed at the end; `completions`
        // outlives every completion; the extra reports pass a null value or a fresh owned error.
        unsafe {
            kafka_common_serialization_Deserializer_deserialize_cb(
                handle,
                topic.as_ptr(),
                kafka_Bytes_t::from_slice(b"once"),
                Some(record_completion),
                &completions as *const Completions as *mut c_void,
            );
            let call = imp.next_call();
            report(&imp, &call);
            let message = CString::new("too late").unwrap();
            kafka_common_serialization_Deserializer__set_callback_result(
                handle,
                call.id,
                ptr::null_mut(),
                kafka_common_Error_serialization(message.as_ptr()),
            );
            kafka_common_serialization_Deserializer__set_callback_result(
                handle,
                call.id,
                ptr::null_mut(),
                ptr::null_mut(),
            );
            // An id the handle never issued is ignored too.
            kafka_common_serialization_Deserializer__set_callback_result(
                handle,
                12345,
                ptr::null_mut(),
                ptr::null_mut(),
            );
        }
        assert_eq!(completions.lock().unwrap().len(), 1, "the completion fires once");
        assert_eq!(completions.lock().unwrap()[0].0, Ok("ONCE".to_string()));

        // The same through the trait's future: the first report wins.
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let value = runtime.block_on(async {
            // SAFETY: Test code: the handle is valid until destroyed below.
            let inner = unsafe { deserializer_ref(handle, "handle") };
            let guard = inner.imp().lock().await;
            let mut future = std::pin::pin!(Deserializer::deserialize(&*guard, "t", b"first"));
            assert!(poll_once(future.as_mut()).is_pending());
            let call = imp.next_call();
            // SAFETY: Test code: the call is unreported; the second report passes a fresh owned error.
            unsafe {
                report(&imp, &call);
                let message = CString::new("second").unwrap();
                kafka_common_serialization_Deserializer__set_callback_result(
                    handle,
                    call.id,
                    ptr::null_mut(),
                    kafka_common_Error_serialization(message.as_ptr()),
                );
            }
            future.await
        });
        // SAFETY: Test code: an owned string the implementation reported, freed once; the handle is
        // destroyed once, after every report.
        unsafe {
            assert_eq!(take_string(value.unwrap().as_ptr()), "FIRST");
            kafka_common_serialization_Deserializer_destroy(handle);
        }
    }

    /// Every optional method left `NULL` is Java's default: the two header
    /// forms fall back to `deserialize(topic, data)`, `configure` and `close`
    /// do nothing.
    #[test]
    fn null_optional_methods_are_the_java_default() {
        let imp = AsyncUpper::new(true);
        let handle = kafka_common_serialization_Deserializer_new_async(
            &imp as *const AsyncUpper as *mut c_void,
            Some(async_deserialize),
            None,
            None,
            None,
            None,
        );
        imp.handle.store(handle, std::sync::atomic::Ordering::SeqCst);
        let topic = CString::new("t").unwrap();
        let headers = box_record_headers(RecordHeaders::new());
        // SAFETY: Test code: `handle` comes from `_new_async` and is destroyed once, at the end,
        // after every report; `imp` outlives it; `headers` is destroyed once, after the last call
        // reading it; `topic` and the arrays outlive the calls; `err` is a valid slot pointing at
        // null, left null by every call (asserted), and every value returned is an owned string
        // `take_string` frees once.
        unsafe {
            let mut err = ptr::null_mut();
            let out = kafka_common_serialization_Deserializer_deserialize_with_headers(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"one"),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "ONE");
            let out = kafka_common_serialization_Deserializer_deserialize_with_headers_bytes(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"two"),
                &raw mut err,
            );
            assert!(err.is_null());
            assert_eq!(take_string(out), "TWO");
            // No-ops: nothing to observe, nothing crashes.
            kafka_common_serialization_Deserializer_configure(handle, no_configs(), 0, &raw mut err);
            assert!(err.is_null());
            kafka_common_serialization_Deserializer_close(handle, &raw mut err);
            assert!(err.is_null());

            kafka_common_header_internals_RecordHeaders_destroy(headers);
            kafka_common_serialization_Deserializer_destroy(handle);
            kafka_common_serialization_Deserializer_destroy(ptr::null_mut());
        }
        assert_eq!(*imp.calls.lock().unwrap(), ["t one", "t two"]);
    }

    /// A C deserializer whose `configure` and `close` report an error: the
    /// blocking invokers store it in `out_err`, the `_cb` twins hand it to
    /// their completion, and the trait's futures (the consumer's path)
    /// return it.
    #[test]
    fn a_configure_or_close_error_a_c_deserializer_reports_reaches_the_caller() {
        struct Failing {
            handle: std::sync::atomic::AtomicPtr<kafka_common_serialization_Deserializer_t>,
        }
        unsafe extern "C" fn unused(
            _: *mut c_void,
            _: *const c_char,
            _: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            _: i64,
        ) {
            unreachable!("deserialize is not called");
        }
        /// Reports `message` as a serialization error for the call `id`.
        unsafe fn fail(self_: *mut c_void, id: i64, message: &CStr) {
            // SAFETY: Test code: `self_` is the `&Failing` registered below, which outlives the
            // handle; `message` outlives the constructor, which copies it; the handle is alive and
            // takes the fresh error over.
            unsafe {
                let handle = (*(self_ as *const Failing)).handle.load(std::sync::atomic::Ordering::SeqCst);
                let error = kafka_common_Error_serialization(message.as_ptr());
                kafka_common_serialization_Deserializer__set_callback_result(handle, id, ptr::null_mut(), error);
            }
        }
        unsafe extern "C" fn failing_configure(
            self_: *mut c_void,
            _: *const kafka_Map_t,
            _: i8,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: Test code: as `fail` requires.
            unsafe { fail(self_, id, c"configure failed") }
        }
        unsafe extern "C" fn failing_close(
            self_: *mut c_void,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: Test code: as `fail` requires.
            unsafe { fail(self_, id, c"close failed") }
        }
        unsafe extern "C" fn record_error(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
            // SAFETY: Test code: `opaque` is the `&Mutex<Vec<String>>` the test passed, alive until
            // the completion fired; `error` is an owned error, read and freed once.
            unsafe {
                assert!(!error.is_null(), "the completion receives the error");
                let message = CStr::from_ptr(kafka_common_Error_message(error)).to_str().unwrap().to_string();
                kafka_common_Error_destroy(error);
                (*(opaque as *const Mutex<Vec<String>>)).lock().unwrap().push(message);
            }
        }
        /// The message of an owned error, freed once.
        unsafe fn message_of(error: *mut kafka_common_Error_t) -> String {
            assert!(!error.is_null(), "the error is stored");
            // SAFETY: Test code: `error` is an owned error, read and freed once.
            unsafe {
                let message = CStr::from_ptr(kafka_common_Error_message(error)).to_str().unwrap().to_string();
                kafka_common_Error_destroy(error);
                message
            }
        }
        let imp = Failing { handle: std::sync::atomic::AtomicPtr::new(ptr::null_mut()) };
        let handle = kafka_common_serialization_Deserializer_new_async(
            &imp as *const Failing as *mut c_void,
            Some(unused),
            None,
            None,
            Some(failing_configure),
            Some(failing_close),
        );
        imp.handle.store(handle, std::sync::atomic::Ordering::SeqCst);
        let completions = Mutex::new(Vec::<String>::new());
        // SAFETY: Test code: `handle` comes from `_new_async` and is destroyed once, at the end,
        // after every report, all made during the calls; `imp` and `completions` outlive it; `err`
        // is a valid slot pointing at null before each call, the error stored freed once.
        unsafe {
            let mut err = ptr::null_mut();
            kafka_common_serialization_Deserializer_configure(handle, no_configs(), 1, &raw mut err);
            assert_eq!(message_of(err), "configure failed");
            err = ptr::null_mut();
            kafka_common_serialization_Deserializer_close(handle, &raw mut err);
            assert_eq!(message_of(err), "close failed");

            let opaque = &completions as *const Mutex<Vec<String>> as *mut c_void;
            kafka_common_serialization_Deserializer_configure_cb(handle, no_configs(), 0, Some(record_error), opaque);
            kafka_common_serialization_Deserializer_close_cb(handle, Some(record_error), opaque);
            assert_eq!(*completions.lock().unwrap(), ["configure failed", "close failed"]);

            let inner = deserializer_ref(handle, "handle");
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (configured, closed) = runtime.block_on(async {
                let mut guard = inner.imp().lock().await;
                let configured = Deserializer::configure(&mut *guard, &HashMap::new(), true).await;
                (configured, Deserializer::close(&mut *guard).await)
            });
            let configured = configured.expect_err("configure reports its error");
            assert!(configured.is_serialization_error());
            assert_eq!(configured.message(), "configure failed");
            assert_eq!(closed.expect_err("close reports its error").message(), "close failed");

            kafka_common_serialization_Deserializer_destroy(handle);
        }
    }

    #[test]
    fn is_async_is_one_for_a_c_deserializer_and_zero_for_a_built_in() {
        let asynchronous = AsyncUpper::new(true);
        let async_handle = asynchronous.register();
        let class = crate::ffi::common::serialization::DeserializerHandle::boxed(FfiDeserializer::String(
            GenericStringDeserializer::default(),
        ));
        // SAFETY: Test code: each handle is valid and destroyed once, at the end; the view is the
        // class handle's, destroyed with it.
        unsafe {
            let view = (*class).as_deserializer();
            assert_eq!(kafka_common_serialization_Deserializer__is_async(async_handle), 1);
            assert_eq!(kafka_common_serialization_Deserializer__is_async(view), 0, "a built-in's view");
            // A report on a built-in's view is ignored, its error freed.
            let message = CString::new("ignored").unwrap();
            kafka_common_serialization_Deserializer__set_callback_result(
                view,
                1,
                ptr::null_mut(),
                kafka_common_Error_serialization(message.as_ptr()),
            );
            kafka_common_serialization_Deserializer_destroy(async_handle);
            crate::ffi::common::serialization::DeserializerHandle::destroy(class);
        }
    }

    #[test]
    fn a_dropped_async_call_keeps_its_arguments_until_it_reports() {
        let imp = AsyncUpper::new(false);
        let handle = SendPtr(imp.register().cast());
        // SAFETY: Test code: the handle is valid until destroyed at the end.
        let inner = unsafe { deserializer_ref(handle.get().cast(), "value") };
        let poll_and_drop = |future: std::pin::Pin<&mut dyn Future<Output = Result<GenericValue, Error>>>| {
            assert!(poll_once(future).is_pending());
        };
        {
            let guard = inner.imp().try_lock().unwrap();
            // A slice argument, copied into the slot.
            let (topic, data) = (String::from("slice"), b"kept".to_vec());
            poll_and_drop(std::pin::pin!(Deserializer::deserialize(&*guard, &topic, &data)));
            drop((topic, data));
            // A fetch buffer, shared with the slot, and headers, copied into it.
            let (topic, data) = (String::from("bytes"), Bytes::from(b"shared".to_vec()));
            let mut headers = RecordHeaders::new();
            headers.add_with_key_value("k", Some(b"v")).unwrap();
            poll_and_drop(std::pin::pin!(Deserializer::deserialize_with_headers_bytes(
                &*guard,
                &topic,
                &mut headers,
                &data
            )));
            drop((topic, data, headers));
        }
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..2 {
                    let call = imp.next_call();
                    // SAFETY: Test code: the call is unreported: its future was dropped, and the slot
                    // keeps what it was handed until this report. The reported string is
                    // dropped with the outcome, unread: it leaks, as a test's C side may.
                    unsafe { report(&imp, &call) };
                }
            });
        });
        let mut calls = imp.calls.lock().unwrap().clone();
        calls.sort();
        assert_eq!(calls, ["bytes shared", "slice kept", "with_headers_bytes k=true"]);
        // SAFETY: Test code: every call reported; the handle is destroyed once.
        unsafe { kafka_common_serialization_Deserializer_destroy(handle.get().cast()) };
    }

    /// A C deserializer adds a header to the record's own headers, as Java
    /// lets `deserialize(topic, headers, data)` do: the header is in the
    /// headers after the trait's future (the consumer's path), the blocking
    /// invoker and the `_cb` twin.
    #[test]
    fn a_c_deserializer_adds_to_the_records_headers() {
        use std::sync::atomic::{AtomicPtr, Ordering};

        use crate::ffi::common::header::internals::record_headers::{
            kafka_common_header_internals_RecordHeaders__as_Headers, record_headers_ref,
        };
        use crate::ffi::common::header::kafka_common_header_Headers_add_with_key_value;

        /// The value every call reports: a static, so the test frees nothing.
        static VALUE: u8 = 7;

        /// Adds the header `added` and reports `VALUE` during the call.
        unsafe extern "C" fn add_and_report(
            self_: *mut c_void,
            _topic: *const c_char,
            headers: *mut kafka_common_header_internals_RecordHeaders_t,
            _data: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            callback_id: i64,
        ) {
            // SAFETY: Test code: `headers` are the record's, writable and used by nothing else until
            // the report; `self_` is the `AtomicPtr` holding the live handle; `err` is a valid slot.
            unsafe {
                let mut err = ptr::null_mut();
                kafka_common_header_Headers_add_with_key_value(
                    kafka_common_header_internals_RecordHeaders__as_Headers(headers),
                    c"added".as_ptr(),
                    kafka_Bytes_t::from_slice(b"v"),
                    &raw mut err,
                );
                assert!(err.is_null());
                let handle =
                    (*(self_ as *const AtomicPtr<kafka_common_serialization_Deserializer_t>)).load(Ordering::SeqCst);
                kafka_common_serialization_Deserializer__set_callback_result(
                    handle,
                    callback_id,
                    &VALUE as *const u8 as *mut c_void,
                    ptr::null_mut(),
                );
            }
        }
        unsafe extern "C" fn unused(
            _: *mut c_void,
            _: *const c_char,
            _: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            _: i64,
        ) {
            unreachable!("only the header methods are called")
        }
        unsafe extern "C" fn completed(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void) {
            assert!(error.is_null());
            assert_eq!(value, &VALUE as *const u8 as *mut c_void);
            // SAFETY: Test code: `opaque` is the test's `AtomicBool`, alive until after the call.
            unsafe { &*(opaque as *const std::sync::atomic::AtomicBool) }.store(true, Ordering::SeqCst);
        }
        let added = |headers: &RecordHeaders| headers.to_array().iter().filter(|h| h.key() == "added").count();

        let slot = AtomicPtr::new(ptr::null_mut());
        let handle = kafka_common_serialization_Deserializer_new_async(
            &slot as *const AtomicPtr<_> as *mut c_void,
            Some(unused),
            Some(add_and_report),
            Some(add_and_report),
            None,
            None,
        );
        slot.store(handle, Ordering::SeqCst);

        // The consumer's path: the trait's future on the record's headers.
        let mut record_headers = RecordHeaders::new();
        record_headers.add_with_key_value("k", Some(b"v")).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        runtime.block_on(async {
            // SAFETY: Test code: the handle is valid until destroyed below.
            let inner = unsafe { deserializer_ref(handle.cast(), "handle") };
            let guard = inner.imp().lock().await;
            let data = Bytes::from_static(b"trait");
            let value = Deserializer::deserialize_with_headers_bytes(&*guard, "t", &mut record_headers, &data)
                .await
                .unwrap();
            assert_eq!(value.as_ptr(), &VALUE as *const u8 as *mut c_void);
            let value = Deserializer::deserialize_with_headers(&*guard, "t", &mut record_headers, b"slice")
                .await
                .unwrap();
            assert_eq!(value.as_ptr(), &VALUE as *const u8 as *mut c_void);
        });
        assert_eq!(added(&record_headers), 2, "the trait's future");
        assert!(record_headers.last_header("k").is_some(), "the record's headers kept");

        let headers = box_record_headers(RecordHeaders::new());
        let topic = CString::new("t").unwrap();
        let fired = std::sync::atomic::AtomicBool::new(false);
        // SAFETY: Test code: the handles are valid until destroyed, once, below; `err` is a valid
        // slot pointing at null; `topic`, the arrays, `headers` and `fired` outlive each call and
        // its completion, which fires before `_cb` returns (the report is inline).
        unsafe {
            let mut err = ptr::null_mut();
            for blocking in [
                kafka_common_serialization_Deserializer_deserialize_with_headers,
                kafka_common_serialization_Deserializer_deserialize_with_headers_bytes,
            ] {
                let out = blocking(handle, topic.as_ptr(), headers, kafka_Bytes_t::from_slice(b"x"), &raw mut err);
                assert!(err.is_null());
                assert_eq!(out, &VALUE as *const u8 as *mut c_void);
            }
            assert_eq!(added(record_headers_ref(headers, "headers")), 2, "the blocking invokers");
            kafka_common_serialization_Deserializer_deserialize_with_headers_cb(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"x"),
                Some(completed),
                &fired as *const _ as *mut c_void,
            );
            assert!(fired.swap(false, Ordering::SeqCst));
            kafka_common_serialization_Deserializer_deserialize_with_headers_bytes_cb(
                handle,
                topic.as_ptr(),
                headers,
                kafka_Bytes_t::from_slice(b"x"),
                Some(completed),
                &fired as *const _ as *mut c_void,
            );
            assert!(fired.load(Ordering::SeqCst));
            assert_eq!(added(record_headers_ref(headers, "headers")), 4, "the `_cb` twins");
            kafka_common_header_internals_RecordHeaders_destroy(headers);
            kafka_common_serialization_Deserializer_destroy(handle);
        }
    }
}
