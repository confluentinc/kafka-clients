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

//! C bindings for `org.apache.kafka.clients.consumer.KafkaConsumer`
//! (CLAUDE.md §4).
//!
//! `kafka_consumer_KafkaConsumer_t` is a class handle, owned by the caller
//! and freed with [`kafka_consumer_KafkaConsumer_destroy`];
//! [`kafka_consumer_KafkaConsumer__as_Consumer`] is its borrowed `Consumer`
//! view (rule 3), through which every `kafka_consumer_Consumer_*` function
//! applies. Keys and values are `void *` (rule 6): what the deserializers
//! produce, or `kafka_Bytes_t *` owned by the records when a deserializer is
//! `NULL`.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;

use crate::common::Error;
use crate::common::header::RecordHeaders;
use crate::common::serialization::{Deserializer, DynDeserializer};
use crate::consumer::KafkaConsumer;
use crate::ffi::client_gate::{CFunction, CallInside, ClientGate};
use crate::ffi::common::deliver_value;
use crate::ffi::common::kafka_common_Error_t;
use crate::ffi::common::serialization::deserializer::{
    DeserializerInner, FfiDeserializer, kafka_common_serialization_Deserializer_t, take_deserializer,
};
use crate::ffi::consumer::consumer_config::{consumer_config_build, kafka_consumer_ConsumerConfig_t};
use crate::ffi::consumer::{ConsumerClassHandle, ConsumerKind, Owns, kafka_consumer_Consumer_t};
use crate::ffi::ffi_guard;
use crate::ffi::precondition::require_ref;
use crate::ffi::util::{GenericValue, box_bytes};

/// Opaque handle to a [`KafkaConsumer`] over `void *` key and value.
#[repr(C)]
pub struct kafka_consumer_KafkaConsumer_t {
    _private: [u8; 0],
}

/// The deserializer standing for a `NULL` one: the record's `void *` is an
/// owned `kafka_Bytes_t *` over the fetched bytes, sharing the fetch buffer
/// without copying when the receive path offers it as `Bytes`
/// (consumer-threading.md §27).
struct BytesPassthroughDeserializer;

impl Deserializer<GenericValue> for BytesPassthroughDeserializer {
    async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<GenericValue, Error> {
        // No shared buffer to borrow from: one copy into an owned buffer.
        Ok(GenericValue::new(box_bytes(Bytes::copy_from_slice(data)).cast()))
    }

    async fn deserialize_with_headers_bytes(
        &self,
        _topic: &str,
        _headers: &mut RecordHeaders,
        data: &Bytes,
    ) -> Result<GenericValue, Error> {
        Ok(GenericValue::new(box_bytes(data.clone()).cast()))
    }
}

/// A C deserializer taken over from its handle: the consumer shares the
/// `Arc` with any view of the handle, and keeps the handle pointer valid for
/// an asynchronous implementation's reports, and every call goes through its Tokio
/// mutex, awaited rather than blocked on, so a call waiting for it holds no
/// thread. A cancel never interrupts a call (no interrupt point runs while it
/// is outstanding, see `ffi::cancellation_token`), so the next call never
/// overlaps it, and the value it produces goes back in a record.
///
/// The second field is the consumer's gate ([`ClientGate`]), for a C
/// implementation only: once the handle's lock is taken, the poll that calls
/// the C function enters the gate, so the consumer's `_destroy` fails while
/// one runs on another thread; once the consumer's handle is destroyed, a C
/// implementation is no longer called (its caller may free it once no call
/// is pending), so a record still to be deserialized fails and `close` does
/// nothing.
struct ArcDeserializer(Arc<DeserializerInner>, Option<Arc<ClientGate>>);

impl ArcDeserializer {
    /// The adapter of a consumer whose gate is `gate`: kept for a C
    /// implementation only.
    fn for_consumer(deserializer: Arc<DeserializerInner>, gate: &Arc<ClientGate>) -> Self {
        let gate = deserializer.is_c().then(|| Arc::clone(gate));
        Self(deserializer, gate)
    }
}

/// The error of a C deserializer that is not called because its consumer
/// was destroyed.
fn destroyed_error() -> Error {
    Error::local_illegal_state("Cannot perform operation after consumer has been destroyed")
}

impl Deserializer<GenericValue> for ArcDeserializer {
    async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<GenericValue, Error> {
        let imp = self.0.imp().lock().await;
        if let (Some(gate), FfiDeserializer::C(c)) = (&self.1, &*imp) {
            return CallInside::new(
                Some(gate),
                CFunction::Deserializer,
                move || Deserializer::deserialize(c, topic, data),
                || Err(destroyed_error()),
            )
            .await;
        }
        Deserializer::deserialize(&*imp, topic, data).await
    }

    async fn deserialize_with_headers(
        &self,
        topic: &str,
        headers: &mut RecordHeaders,
        data: &[u8],
    ) -> Result<GenericValue, Error> {
        let imp = self.0.imp().lock().await;
        if let (Some(gate), FfiDeserializer::C(c)) = (&self.1, &*imp) {
            let call = move || {
                // Moved in, so the closure is `FnOnce` and the future keeps the borrow.
                let headers = headers;
                Deserializer::deserialize_with_headers(c, topic, headers, data)
            };
            return CallInside::new(Some(gate), CFunction::Deserializer, call, || Err(destroyed_error())).await;
        }
        Deserializer::deserialize_with_headers(&*imp, topic, headers, data).await
    }

    async fn deserialize_with_headers_bytes(
        &self,
        topic: &str,
        headers: &mut RecordHeaders,
        data: &Bytes,
    ) -> Result<GenericValue, Error> {
        let imp = self.0.imp().lock().await;
        if let (Some(gate), FfiDeserializer::C(c)) = (&self.1, &*imp) {
            let call = move || {
                // Moved in, so the closure is `FnOnce` and the future keeps the borrow.
                let headers = headers;
                Deserializer::deserialize_with_headers_bytes(c, topic, headers, data)
            };
            return CallInside::new(Some(gate), CFunction::Deserializer, call, || Err(destroyed_error())).await;
        }
        Deserializer::deserialize_with_headers_bytes(&*imp, topic, headers, data).await
    }

    async fn configure(&mut self, configs: &HashMap<String, String>, is_key: bool) -> Result<(), Error> {
        Deserializer::configure(&mut *self.0.imp().lock().await, configs, is_key).await
    }

    async fn close(&mut self) -> Result<(), Error> {
        let mut imp = self.0.imp().lock().await;
        CallInside::new(
            self.1.as_deref(),
            CFunction::Deserializer,
            || Deserializer::close(&mut *imp),
            || Ok(()),
        )
        .await
    }
}

/// The Rust deserializer for a C parameter, and whether it is the bytes
/// passthrough (so the records own `kafka_Bytes_t`s).
///
/// # Safety
///
/// `deserializer` must be null or a live handle, not used again by the
/// caller afterwards.
unsafe fn deserializer_from(
    deserializer: *mut kafka_common_serialization_Deserializer_t,
    gate: &Arc<ClientGate>,
) -> (Box<dyn DynDeserializer<GenericValue>>, bool) {
    if deserializer.is_null() {
        (Box::new(BytesPassthroughDeserializer), true)
    } else {
        // SAFETY: Per this function's `# Safety`, `deserializer` is (non-null, checked above) a
        // live handle not used again by the caller, which is stricter than what `take_deserializer`
        // requires.
        (
            Box::new(ArcDeserializer::for_consumer(
                unsafe { take_deserializer(deserializer, "deserializer") },
                gate,
            )),
            false,
        )
    }
}

/// A consumer is instantiated by providing a set of key-value pairs as
/// configuration, and a key and a value `Deserializer`.
///
/// Note: after creating a `KafkaConsumer` you must always close it to avoid
/// resource leaks.
///
/// # Parameters
///
/// - `config` - The consumer configs
/// - `key_deserializer` - The deserializer for key that implements `Deserializer`. The configure()
///   method won't be called in the consumer when the deserializer is passed in directly.
/// - `value_deserializer` - The deserializer for value that implements `Deserializer`. The
///   configure() method won't be called in the consumer when the deserializer is passed in
///   directly.
///
/// # Returns
///
/// The new handle, or `NULL` on failure.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `group.protocol` is invalid
/// - `kafka_common_Error_is_local_unsupported_operation_error` if `group.protocol` is
///   `classic`
///
/// # Translation notes
///
/// The consumer gets its own copy of `config`, with its `client.id`, so `config`
/// can build further consumers. A `NULL` deserializer makes that side's `void *`
/// a `kafka_Bytes_t *` owned by the records. A constructor that fails after
/// taking the deserializers closes them, as Java's does, without waiting for a C
/// deserializer's `close` to report.
///
/// # Safety
///
/// `config` must be a live handle, each deserializer null or a live handle (an
/// owned one not used again by the caller; its `self` stays the caller's until the
/// consumer is destroyed), `out_err` a valid slot pointing at null. The consumer is
/// owned by the caller, freed with [`kafka_consumer_KafkaConsumer_destroy`]; a C
/// deserializer's late `close` report arrives on its handle, which stays valid for
/// it.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_KafkaConsumer_new(
    config: *const kafka_consumer_ConsumerConfig_t,
    key_deserializer: *mut kafka_common_serialization_Deserializer_t,
    value_deserializer: *mut kafka_common_serialization_Deserializer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_consumer_KafkaConsumer_t {
    // SAFETY: Per this function's `# Safety`, `config` is a live handle, kept alive for this
    // statement, as `consumer_config_build` requires.
    let config = unsafe { consumer_config_build(config) };
    // The consumer's gate: its C deserializers enter it, and are not called once the handle is
    // destroyed.
    let gate = Arc::new(ClientGate::new());
    // SAFETY: Per this function's `# Safety`, `key_deserializer` is null or a live handle not used
    // afterwards, as `deserializer_from` requires.
    let (key, owns_key) = unsafe { deserializer_from(key_deserializer, &gate) };
    // SAFETY: Per this function's `# Safety`, `value_deserializer` is null or a live handle not
    // used afterwards, as `deserializer_from` requires.
    let (value, owns_value) = unsafe { deserializer_from(value_deserializer, &gate) };
    let result = ConsumerClassHandle::new(Owns { key: owns_key, value: owns_value }, gate, || {
        // The boxes go in as they are: `new` would box them again (see
        // `with_boxed_deserializers`). The copy parses properties the handle
        // already validated, so the configuration does not fail in practice; if
        // it did, the deserializers would be dropped unclosed, as Java's
        // constructor fails building its `ConsumerConfig` before it takes them.
        config
            .and_then(|config| KafkaConsumer::with_boxed_deserializers(config, key, value))
            .map(|consumer| ConsumerKind::Async(Box::new(consumer)))
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid slot, as `deliver_value` requires;
    // the handle written is the fresh box the caller owns, freed with
    // `kafka_consumer_KafkaConsumer_destroy`.
    unsafe {
        deliver_value(result, out_err, |handle| {
            Box::into_raw(handle) as *mut kafka_consumer_KafkaConsumer_t
        })
    }
}

/// The class as a `Consumer`.
///
/// # Returns
///
/// The `Consumer` view of the class, `*mut` because `poll` and the other
/// operations take `&mut self`.
///
/// # Safety
///
/// `self_` must be a live handle. The view is borrowed, valid until the class
/// handle is destroyed; there is no `kafka_consumer_Consumer_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_KafkaConsumer__as_Consumer(
    self_: *mut kafka_consumer_KafkaConsumer_t,
) -> *mut kafka_consumer_Consumer_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, i.e. a
    // `Box<ConsumerClassHandle>` from `kafka_consumer_KafkaConsumer_new` not yet destroyed, alive
    // for this expression, the only use of the reference; `as_consumer` only takes its address.
    unsafe { require_ref::<_, ConsumerClassHandle>(self_, "self_") }.as_consumer()
}

/// Frees a handle returned by [`kafka_consumer_KafkaConsumer_new`]; null is a no-op. Never called on the `__as_Consumer` view.
///
/// It never blocks and never runs a callback: a listener or commit callback
/// the consumer has not called yet never fires (the header preamble, on
/// `_destroy`), so a caller that wants them closes the consumer first.
/// Nothing may be called on the handle afterwards, a late
/// `kafka_consumer_Consumer__set_callback_result` included. The consumer
/// then finishes by itself (see the module docs, "Destroy"): an operation in
/// flight is woken, and the consumer is closed as `close()` closes it, so it
/// leaves its group, with no listener or commit callback invoked; its C
/// deserializers are not called any more.
///
/// # Panics
///
/// - `LocalIllegalStateError` if the calling thread is inside a call on the same consumer: a
///   callback or another function of the caller that the consumer runs on that thread (a C
///   deserializer), or any other function called on its handle; or if one of the caller's
///   functions (a C deserializer) runs on one of the consumer's threads (the header preamble).
///   `_destroy` does not wait, and the handle stays valid, to be destroyed once that call or
///   function returned. Once `_destroy` returned, none of the caller's functions runs on a consumer
///   thread and none starts.
/// - `LocalIllegalStateError`, from the `_err` twin only, while the client still owes callbacks of
///   its callback queue (the bindings header's preamble, on `_destroy_err`): the handle stays
///   valid, to be destroyed once they ran. `_destroy` itself drops them.
///
/// # Safety
///
/// `self_` must be null or an owned handle from
/// [`kafka_consumer_KafkaConsumer_new`] not yet destroyed, that no call on
/// another thread uses at the same time (one on the calling thread makes the
/// destroy fail, see `# Panics`).
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_KafkaConsumer_destroy(self_: *mut kafka_consumer_KafkaConsumer_t) {
    if !self_.is_null() {
        // SAFETY: Per this function's `# Safety`, `self_` (non-null, checked above) is an owned
        // handle not yet destroyed, i.e. the `Box::into_raw` of the `Box<ConsumerClassHandle>`
        // `kafka_consumer_KafkaConsumer_new` delivered, that no call on another thread uses at the
        // same time, as `ConsumerClassHandle::destroy` requires; it frees the handle exactly once.
        unsafe {
            ConsumerClassHandle::destroy(self_ as *mut ConsumerClassHandle, "kafka_consumer_KafkaConsumer_destroy")
        };
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ffi::util::{kafka_Bytes_destroy, kafka_Bytes_t};

    /// What the C deserializer of `a_c_deserializer_runs_inside_the_consumer_gate` shares with
    /// the test.
    #[derive(Default)]
    struct GatedDeserializer {
        handle: std::sync::atomic::AtomicUsize,
        calls: std::sync::atomic::AtomicUsize,
        open: std::sync::Mutex<bool>,
        opened: std::sync::Condvar,
    }

    /// Blocks until the test opens it, then reports a value at once.
    unsafe extern "C" fn gated_deserialize(
        self_: *mut std::ffi::c_void,
        _topic: *const std::ffi::c_char,
        _data: kafka_Bytes_t,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        callback_id: i64,
    ) {
        use std::sync::atomic::Ordering::SeqCst;
        // SAFETY: Test code: `self_` is the `GatedDeserializer` the test registered, alive until
        // every call reported; its `handle` is the deserializer handle, valid for the report.
        unsafe {
            let state = &*(self_ as *const GatedDeserializer);
            state.calls.fetch_add(1, SeqCst);
            let mut open = state.open.lock().unwrap();
            while !*open {
                open = state.opened.wait(open).unwrap();
            }
            drop(open);
            crate::ffi::common::serialization::deserializer::kafka_common_serialization_Deserializer__set_callback_result(
                state.handle.load(SeqCst) as *const kafka_common_serialization_Deserializer_t,
                callback_id,
                std::ptr::dangling_mut::<u8>().cast(),
                std::ptr::null_mut(),
            );
        }
    }

    /// A C deserializer is called inside the consumer's gate: releasing the
    /// gate (the consumer's `_destroy`) while the call runs on another thread
    /// fails at once and leaves the consumer as it was; once the call
    /// returned the release succeeds, and the next record does not call the
    /// C function any more: it fails with the destroyed error.
    #[test]
    fn a_c_deserializer_runs_inside_the_consumer_gate() {
        use std::sync::atomic::Ordering::SeqCst;

        use crate::ffi::common::serialization::deserializer::kafka_common_serialization_Deserializer_new_async;

        let state = Arc::new(GatedDeserializer::default());
        let gate = Arc::new(ClientGate::new());
        // SAFETY: Test code: the handle is consumed once, here; `state` outlives every call.
        let deserializer = Arc::new(unsafe {
            let handle = kafka_common_serialization_Deserializer_new_async(
                Arc::as_ptr(&state) as *mut std::ffi::c_void,
                Some(gated_deserialize),
                None,
                None,
                None,
                None,
            );
            state.handle.store(handle as usize, SeqCst);
            ArcDeserializer::for_consumer(take_deserializer(handle, "deserializer"), &gate)
        });
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let worker = {
            let deserializer = Arc::clone(&deserializer);
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
                runtime
                    .block_on(Deserializer::deserialize(&*deserializer, "t", b"v"))
                    .map(|_| ())
            })
        };
        while state.calls.load(SeqCst) == 0 {
            std::thread::yield_now();
        }
        let started = std::time::Instant::now();
        let refused = gate.release("kafka_consumer_KafkaConsumer_destroy", 0..0, false).unwrap_err();
        assert!(started.elapsed() < std::time::Duration::from_millis(500));
        assert!(refused.to_string().contains("(deserializer)"), "{refused}");
        assert!(!gate.is_released());

        *state.open.lock().unwrap() = true;
        state.opened.notify_all();
        assert!(worker.join().unwrap().is_ok(), "the call in flight completes");
        gate.release("kafka_consumer_KafkaConsumer_destroy", 0..0, false).unwrap();
        let after = runtime
            .block_on(Deserializer::deserialize(&*deserializer, "t", b"v"))
            .map(|_| ());
        assert_eq!(
            after.unwrap_err().to_string(),
            destroyed_error().to_string(),
            "not called after the release"
        );
        assert_eq!(state.calls.load(SeqCst), 1);
    }

    /// A C deserializer's calls go through `ArcDeserializer`, whose futures
    /// (awaiting the Tokio mutex, then the `FfiDeserializer` variant's future)
    /// must fit `InlineFuture`'s buffer, or every record would box one: for a
    /// built-in and a C implementation (a pending report).
    #[test]
    fn arc_deserializer_futures_are_stored_inline() {
        use std::ffi::{c_char, c_void};

        use crate::common::serialization::InlineFuture;
        use crate::ffi::common::serialization::deserializer::{
            DeserializerInner, FfiDeserializer, kafka_common_serialization_Deserializer_new_async,
        };
        use crate::ffi::common::serialization::string_deserializer::GenericStringDeserializer;

        // Never called: the futures are only built.
        unsafe extern "C" fn async_fn(
            _: *mut c_void,
            _: *const c_char,
            _: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            _: i64,
        ) {
        }

        let built_in = ArcDeserializer(
            DeserializerInner::view(Arc::new(tokio::sync::Mutex::new(FfiDeserializer::String(
                GenericStringDeserializer::default(),
            )))),
            None,
        );
        // SAFETY: Test code: each handle comes from its constructor and is consumed once, here; the
        // consumer's `Arc` frees it.
        let asynchronous = unsafe {
            ArcDeserializer(
                take_deserializer(
                    kafka_common_serialization_Deserializer_new_async(
                        std::ptr::null_mut(),
                        Some(async_fn),
                        None,
                        None,
                        None,
                        None,
                    ),
                    "deserializer",
                ),
                Some(Arc::new(ClientGate::new())),
            )
        };
        let mut headers = RecordHeaders::new();
        let data = Bytes::from_static(b"v");
        for (kind, deserializer) in [("built-in", &built_in), ("C", &asynchronous)] {
            let future = Deserializer::deserialize(deserializer, "t", &data);
            assert!(
                InlineFuture::<()>::is_inline_for(&future),
                "{kind} deserialize: {} bytes",
                size_of_val(&future)
            );
            let future = Deserializer::deserialize_with_headers(deserializer, "t", &mut headers, &data);
            assert!(
                InlineFuture::<()>::is_inline_for(&future),
                "{kind} with_headers: {} bytes",
                size_of_val(&future)
            );
            drop(future);
            let future = Deserializer::deserialize_with_headers_bytes(deserializer, "t", &mut headers, &data);
            assert!(
                InlineFuture::<()>::is_inline_for(&future),
                "{kind} with_headers_bytes: {} bytes",
                size_of_val(&future)
            );
        }
    }

    /// An asynchronous C deserializer costs no allocation per record on the
    /// consumer's path: through `dyn DynDeserializer`, the `ArcDeserializer`
    /// future stays inline, the Tokio lock is uncontended, the registry slot
    /// and its arguments are reused, and the headers (empty or not, moved
    /// into the slot and back) and the fetch buffer are not copied.
    #[test]
    fn async_c_deserializer_through_dyn_allocates_nothing_per_record() {
        use std::ffi::{c_char, c_void};
        use std::sync::atomic::{AtomicPtr, Ordering};

        use crate::AllocTrackingGuard;
        use crate::common::header::Headers;
        use crate::ffi::common::header::internals::record_headers::kafka_common_header_internals_RecordHeaders_t;
        use crate::ffi::common::serialization::deserializer::{
            kafka_common_serialization_Deserializer__set_callback_result,
            kafka_common_serialization_Deserializer_new_async, kafka_common_serialization_Deserializer_t,
        };
        use crate::ffi::common::serialization::ready;

        /// The value every call reports: a static, so reporting allocates nothing.
        static VALUE: u8 = 7;

        /// Reports `VALUE` during the call, through the handle `self_` points at.
        unsafe extern "C" fn report_inline(
            self_: *mut c_void,
            _topic: *const c_char,
            _headers: *mut kafka_common_header_internals_RecordHeaders_t,
            _data: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            callback_id: i64,
        ) {
            // SAFETY: Test code: `self_` is the `AtomicPtr` holding the live handle, which the test
            // keeps alive; the value is a static, and the error null.
            unsafe {
                let handle =
                    (*(self_ as *const AtomicPtr<kafka_common_serialization_Deserializer_t>)).load(Ordering::SeqCst);
                kafka_common_serialization_Deserializer__set_callback_result(
                    handle,
                    callback_id,
                    &VALUE as *const u8 as *mut c_void,
                    std::ptr::null_mut(),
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
            unreachable!("the consumer calls the headers-and-bytes method")
        }

        let slot = AtomicPtr::new(std::ptr::null_mut());
        let handle = kafka_common_serialization_Deserializer_new_async(
            &slot as *const AtomicPtr<_> as *mut c_void,
            Some(unused),
            None,
            Some(report_inline),
            None,
            None,
        );
        slot.store(handle, Ordering::SeqCst);
        // SAFETY: Test code: `handle` comes from its constructor and is consumed once, here; the
        // `Arc` keeps it valid for the reports, and `slot` outlives the deserializer.
        let deserializer: Box<dyn DynDeserializer<GenericValue>> =
            Box::new(ArcDeserializer(unsafe { take_deserializer(handle, "handle") }, None));
        let mut with_k = RecordHeaders::new();
        with_k.add_with_key_value("k", Some(b"v")).unwrap();
        for mut headers in [RecordHeaders::new(), with_k] {
            let data = Bytes::from_static(b"value");
            let mut record = || {
                let value = ready(DynDeserializer::deserialize_with_headers_bytes(
                    &*deserializer,
                    "topic",
                    &mut headers,
                    &data,
                ))
                .expect("an inline report completes the first poll")
                .unwrap();
                assert_eq!(value.as_ptr(), &VALUE as *const u8 as *mut c_void);
            };
            // Warm up: the registry's slab and the slot's arguments are allocated once.
            record();
            let _guard = AllocTrackingGuard::new();
            for _ in 0..100 {
                record();
            }
            assert_eq!(
                AllocTrackingGuard::count(),
                0,
                "allocations per 100 records with {} headers",
                headers.to_array().len()
            );
        }
    }

    #[test]
    fn passthrough_shares_the_fetch_buffer_without_copying() {
        use crate::ffi::common::serialization::ready;
        let source = Bytes::from_static(b"hello world");
        let data = source.slice(6..);
        let mut headers = RecordHeaders::new();
        let value = ready(Deserializer::deserialize_with_headers_bytes(
            &BytesPassthroughDeserializer,
            "t",
            &mut headers,
            &data,
        ))
        .unwrap()
        .unwrap();
        let bytes = value.as_ptr() as *mut kafka_Bytes_t;
        // SAFETY: Test code: `bytes` is the `kafka_Bytes_t` `deserialize_with_headers_bytes` just
        // boxed over a clone of `data`, which keeps the static buffer alive for this read.
        let slice = unsafe { (*bytes).as_slice() }.unwrap();
        assert_eq!(slice, b"world");
        assert_eq!(slice.as_ptr(), source[6..].as_ptr(), "zero-copy: the same memory");
        // SAFETY: Test code: `bytes` is the box built above, destroyed once, after `slice`'s last
        // use.
        unsafe { kafka_Bytes_destroy(bytes) };

        let value = ready(Deserializer::deserialize(&BytesPassthroughDeserializer, "t", b"copy"))
            .unwrap()
            .unwrap();
        let bytes = value.as_ptr() as *mut kafka_Bytes_t;
        // SAFETY: Test code: `bytes` is the `kafka_Bytes_t` `deserialize` just boxed over its own
        // copy.
        assert_eq!(unsafe { (*bytes).as_slice() }.unwrap(), b"copy");
        // SAFETY: Test code: `bytes` is the box built above, destroyed once.
        unsafe { kafka_Bytes_destroy(bytes) };
    }

    #[test]
    fn constructor_reports_an_invalid_config_through_the_error_slot() {
        // No bootstrap servers: `KafkaConsumer::new` fails before any I/O.
        let props: HashMap<String, String> = HashMap::from([("group.protocol".to_string(), "classic".to_string())]);
        let config = crate::consumer::ConsumerConfig::new(&props);
        let Ok(config) = config else {
            // Construction already rejected the properties; nothing to run.
            return;
        };
        let result = ConsumerClassHandle::new(Owns { key: true, value: true }, Arc::default(), || {
            KafkaConsumer::new(config, BytesPassthroughDeserializer, BytesPassthroughDeserializer)
                .map(|consumer| ConsumerKind::Async(Box::new(consumer)))
        });
        assert!(result.is_err());
    }

    /// What the `poll_cb` completion fired with: `(is_wakeup_error, message)`,
    /// or `None` for records.
    type Fired = std::sync::Mutex<Vec<Option<(i8, String)>>>;

    unsafe extern "C" fn record_poll(
        value: *mut crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut std::ffi::c_void,
    ) {
        use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
        use crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_destroy;
        use crate::ffi::error_predicates::kafka_common_Error_is_wakeup_error;
        // SAFETY: Test code: `opaque` is the `Fired` the test keeps alive until the completion
        // fired; a completion owns the records or error handle it receives.
        unsafe {
            let fired = &*(opaque as *const Fired);
            if error.is_null() {
                kafka_consumer_ConsumerRecords_destroy(value);
                fired.lock().unwrap().push(None);
            } else {
                let message = std::ffi::CStr::from_ptr(kafka_common_Error_message(error))
                    .to_string_lossy()
                    .into_owned();
                fired
                    .lock()
                    .unwrap()
                    .push(Some((kafka_common_Error_is_wakeup_error(error), message)));
                kafka_common_Error_destroy(error);
            }
        }
    }

    /// One configuration handle builds several consumers: each gets its own
    /// configuration built from the handle's properties, so building one
    /// neither consumes the handle nor touches its record of the keys used.
    #[test]
    fn one_config_handle_builds_several_consumers() {
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
            kafka_consumer_ConsumerConfig_unused,
        };
        use crate::ffi::util::{kafka_List_destroy, kafka_Map_destroy, kafka_Map_new, kafka_Map_put, list_string_set};
        // SAFETY: Test code: the map, the config, the lists and both consumer handles are live
        // until they are destroyed once below; `err` is a valid slot pointing at null before each
        // call.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [(c"bootstrap.servers", c"127.0.0.1:1"), (c"group.protocol", c"consumer")] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            // `postProcessParsedConfig` read `group.protocol`; nothing else yet.
            let expected_unused = std::collections::HashSet::from(["bootstrap.servers".to_string()]);
            let mut classes = Vec::new();
            for _ in 0..2 {
                let class =
                    kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
                assert!(err.is_null());
                assert!(!class.is_null());
                classes.push(class);
                let unused = kafka_consumer_ConsumerConfig_unused(config);
                assert_eq!(
                    list_string_set(unused, "unused"),
                    expected_unused,
                    "the consumer marks its own record"
                );
                kafka_List_destroy(unused);
            }
            kafka_consumer_ConsumerConfig_destroy(config);
            for class in classes {
                kafka_consumer_KafkaConsumer_destroy(class);
            }
        }
    }

    /// A consumer created from a handle runs under the handle's resolved
    /// `client.id`, the one `_get_string` answers, so the consumers of one
    /// handle share it, as Java's consumers given one `ConsumerConfig` do;
    /// the next handle takes the next number from the sequence, as Java's
    /// next `ConsumerConfig` does (`consumer-g-1`, then `consumer-g-2`).
    #[test]
    fn consumers_run_under_the_client_id_of_their_handle() {
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_get_string,
            kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::util::{box_string_map, kafka_Map_destroy};
        // SAFETY: Test code: `class` is a live class handle; the view is used only within this
        // call, while the handle lives.
        let client_ids = |class: *mut kafka_consumer_KafkaConsumer_t| unsafe {
            crate::ffi::consumer::client_ref(kafka_consumer_KafkaConsumer__as_Consumer(class), "value")
                .handle()
                .metrics()
                .snapshot()
                .keys()
                .filter_map(|name| name.tags().get("client-id").cloned())
                .collect::<std::collections::HashSet<_>>()
        };
        let group = "client-id-of-their-handle";
        let props = box_string_map([
            ("bootstrap.servers", "127.0.0.1:1"),
            ("group.protocol", "consumer"),
            ("group.id", group),
        ]);
        // SAFETY: Test code: the map, both configs and every consumer handle are live until they
        // are destroyed once below; the strings `_get_string` lends are copied before their
        // handle is destroyed; `err` is a valid slot pointing at null before each call.
        unsafe {
            let mut err = std::ptr::null_mut();
            let mut handle_ids = Vec::new();
            let mut classes = Vec::new();
            for _ in 0..2 {
                let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
                assert!(err.is_null());
                let id = kafka_consumer_ConsumerConfig_get_string(config, c"client.id".as_ptr(), &mut err);
                assert!(err.is_null());
                let id = std::ffi::CStr::from_ptr(id).to_str().unwrap().to_string();
                for _ in 0..2 {
                    let class =
                        kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
                    assert!(err.is_null());
                    assert_eq!(client_ids(class), std::collections::HashSet::from([id.clone()]));
                    classes.push(class);
                }
                kafka_consumer_ConsumerConfig_destroy(config);
                handle_ids.push(id);
            }
            kafka_Map_destroy(props);
            let prefix = format!("consumer-{group}-");
            let numbers: Vec<i32> = handle_ids
                .iter()
                .map(|id| id.strip_prefix(&prefix).unwrap().parse().unwrap())
                .collect();
            // Other tests take numbers concurrently, so the next one is only later.
            assert!(numbers[1] > numbers[0], "{handle_ids:?}");
            for class in classes {
                kafka_consumer_KafkaConsumer_destroy(class);
            }
        }
    }

    /// Destroying a consumer while a `poll_cb` with a long timeout waits on an
    /// unreachable broker returns at once and fires nothing: what it leaves
    /// running wakes the poll up instead of waiting the timeout out, closes
    /// the consumer, and the runtime stops; the poll's completion is dropped.
    #[test]
    fn destroy_wakes_a_waiting_poll_cb_up() {
        use crate::ffi::common::release_probe::wait_stopped;
        use crate::ffi::common::topic_partition::{
            kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_new,
        };
        use crate::ffi::consumer::ConsumerClassHandle;
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::consumer::{
            kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_assign, kafka_consumer_Consumer_poll_cb,
        };
        use crate::ffi::util::{
            kafka_List_add, kafka_List_destroy, kafka_List_new, kafka_Map_destroy, kafka_Map_new, kafka_Map_put,
        };
        // SAFETY: Test code: every map, list, config, partition and consumer handle is live until
        // it is destroyed once below; `err` is a valid slot pointing at null before each call;
        // `fired` outlives the client's runtime.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", c"127.0.0.1:1"),
                (c"group.id", c"destroy-wakes-poll"),
                (c"group.protocol", c"consumer"),
            ] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let class = kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
            assert!(err.is_null());
            kafka_consumer_ConsumerConfig_destroy(config);
            let consumer = kafka_consumer_KafkaConsumer__as_Consumer(class);

            let partitions = kafka_List_new();
            let tp = kafka_common_TopicPartition_new(c"t".as_ptr(), 0);
            kafka_List_add(partitions, tp as *mut std::ffi::c_void);
            kafka_consumer_Consumer_assign(consumer, partitions, std::ptr::null(), &mut err);
            assert!(err.is_null());
            kafka_List_destroy(partitions);
            kafka_common_TopicPartition_destroy(tp);

            let fired = Fired::default();
            kafka_consumer_Consumer_poll_cb(
                consumer,
                60_000,
                std::ptr::null(),
                Some(record_poll),
                &fired as *const Fired as *mut std::ffi::c_void,
            );
            std::thread::sleep(std::time::Duration::from_millis(300));
            kafka_consumer_Consumer__execute_callbacks(consumer);
            assert!(fired.lock().unwrap().is_empty(), "still polling");

            let stopped = (*(class as *const ConsumerClassHandle)).runtime_for_test();
            let started = std::time::Instant::now();
            kafka_consumer_KafkaConsumer_destroy(class);
            let elapsed = started.elapsed();
            assert!(elapsed < std::time::Duration::from_secs(1), "destroy took {elapsed:?}");
            wait_stopped(stopped);
            assert!(fired.lock().unwrap().is_empty(), "no callback fires after the destroy");
        }
    }

    /// Destroying a consumer that joined its group returns at once, and what
    /// it leaves running closes the consumer as Java's `close()` does: the
    /// member leaves the group (a heartbeat with member epoch -1), with no
    /// callback invoked.
    #[test]
    fn destroy_leaves_the_group_in_the_background() {
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_destroy;
        use crate::ffi::consumer::{kafka_consumer_Consumer_poll, kafka_consumer_Consumer_subscribe_with_topics};
        use crate::ffi::util::{
            kafka_List_add, kafka_List_destroy, kafka_List_new, kafka_Map_destroy, kafka_Map_new, kafka_Map_put,
        };
        use crate::test_fake_broker::FakeBroker;

        let broker_runtime = tokio::runtime::Runtime::new().unwrap();
        let broker = broker_runtime.block_on(FakeBroker::start_with_group_coordinator("fake-cluster", "topic"));
        let bootstrap = std::ffi::CString::new(broker.bootstrap()).unwrap();
        // SAFETY: Test code: every map, list, config and consumer handle is live until it is
        // destroyed once below; `err` is a valid slot pointing at null before each call.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", bootstrap.as_c_str()),
                (c"group.id", c"destroy-leaves"),
                (c"group.protocol", c"consumer"),
            ] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let class = kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
            assert!(err.is_null());
            kafka_consumer_ConsumerConfig_destroy(config);
            let consumer = kafka_consumer_KafkaConsumer__as_Consumer(class);
            let topics = kafka_List_new();
            kafka_List_add(topics, c"topic".as_ptr() as *mut std::ffi::c_void);
            kafka_consumer_Consumer_subscribe_with_topics(consumer, topics, std::ptr::null(), &mut err);
            assert!(err.is_null());
            kafka_List_destroy(topics);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !broker.heartbeat_epochs().contains(&1) {
                assert!(std::time::Instant::now() < deadline, "the member joined");
                let records = kafka_consumer_Consumer_poll(consumer, 50, std::ptr::null(), &mut err);
                assert!(err.is_null());
                kafka_consumer_ConsumerRecords_destroy(records);
            }
            assert!(!broker.heartbeat_epochs().contains(&-1), "no leave before the destroy");

            let started = std::time::Instant::now();
            kafka_consumer_KafkaConsumer_destroy(class);
            assert!(
                started.elapsed() < std::time::Duration::from_secs(1),
                "destroy took {:?}",
                started.elapsed()
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !broker.heartbeat_epochs().contains(&-1) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the member left the group: {:?}",
                    broker.heartbeat_epochs()
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }

    /// Records what a `current_lag_cb` completion delivered.
    type LagFired = std::sync::Mutex<Vec<(i8, i64, bool)>>;

    unsafe extern "C" fn record_lag(
        present: i8,
        lag: i64,
        error: *mut kafka_common_Error_t,
        opaque: *mut std::ffi::c_void,
    ) {
        // SAFETY: Test code: `opaque` is the `LagFired` the test keeps alive until the completion
        // fired; a completion owns the error handle it receives.
        unsafe {
            let fired = &*(opaque as *const LagFired);
            fired.lock().unwrap().push((present, lag, !error.is_null()));
            if !error.is_null() {
                crate::ffi::common::kafka_common_Error_destroy(error);
            }
        }
    }

    /// Java's `currentLag` returns `OptionalLong.empty()` while the consumer
    /// knows no log end for the partition (`AsyncKafkaConsumer.currentLag`, no
    /// high watermark before a fetch). Across C that is the presence flag 0,
    /// with no error and `*out_lag` unwritten; the `_cb` twin delivers
    /// `present` 0 and a `lag` of 0.
    #[test]
    fn current_lag_is_empty_before_any_fetch() {
        use crate::ffi::common::topic_partition::{
            kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_new,
        };
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::consumer::{
            kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_assign,
            kafka_consumer_Consumer_current_lag, kafka_consumer_Consumer_current_lag_cb,
        };
        use crate::ffi::util::{
            kafka_List_add, kafka_List_destroy, kafka_List_new, kafka_Map_destroy, kafka_Map_new, kafka_Map_put,
        };
        // SAFETY: Test code: every map, list, config, partition and consumer handle is live until
        // it is destroyed once below; `err` is a valid slot pointing at null before each call;
        // `out_lag` and `fired` outlive the calls that write them.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [(c"bootstrap.servers", c"127.0.0.1:1"), (c"group.protocol", c"consumer")] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let class = kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
            assert!(err.is_null());
            kafka_consumer_ConsumerConfig_destroy(config);
            let consumer = kafka_consumer_KafkaConsumer__as_Consumer(class);

            let partitions = kafka_List_new();
            let tp = kafka_common_TopicPartition_new(c"t".as_ptr(), 0);
            kafka_List_add(partitions, tp as *mut std::ffi::c_void);
            kafka_consumer_Consumer_assign(consumer, partitions, std::ptr::null(), &mut err);
            assert!(err.is_null());
            kafka_List_destroy(partitions);

            let mut out_lag = 42;
            let present = kafka_consumer_Consumer_current_lag(consumer, tp, &mut out_lag, std::ptr::null(), &mut err);
            assert!(err.is_null(), "an empty lag is no failure");
            assert_eq!((present, out_lag), (0, 42), "empty: flag 0, *out_lag unwritten");

            let fired = LagFired::default();
            kafka_consumer_Consumer_current_lag_cb(
                consumer,
                tp,
                std::ptr::null(),
                Some(record_lag),
                &fired as *const LagFired as *mut std::ffi::c_void,
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while fired.lock().unwrap().is_empty() {
                assert!(std::time::Instant::now() < deadline, "current_lag_cb never completed");
                kafka_consumer_Consumer__execute_callbacks(consumer);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert_eq!(*fired.lock().unwrap(), [(0i8, 0i64, false)]);

            kafka_common_TopicPartition_destroy(tp);
            kafka_consumer_KafkaConsumer_destroy(class);
        }
    }

    /// A consumer on an unreachable broker with `t-0` assigned, so a `poll`
    /// waits its whole timeout; the class handle and its `Consumer` view.
    fn assigned_consumer(
        group: &std::ffi::CStr,
    ) -> (*mut kafka_consumer_KafkaConsumer_t, *mut kafka_consumer_Consumer_t) {
        assigned_consumer_with(group, std::ptr::null_mut())
    }

    /// [`assigned_consumer`] with the value deserializer `value_deserializer`
    /// (`NULL` for the default), which it consumes.
    fn assigned_consumer_with(
        group: &std::ffi::CStr,
        value_deserializer: *mut crate::ffi::common::serialization::deserializer::kafka_common_serialization_Deserializer_t,
    ) -> (*mut kafka_consumer_KafkaConsumer_t, *mut kafka_consumer_Consumer_t) {
        use crate::ffi::common::topic_partition::{
            kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_new,
        };
        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::consumer::kafka_consumer_Consumer_assign;
        use crate::ffi::util::{
            kafka_List_add, kafka_List_destroy, kafka_List_new, kafka_Map_destroy, kafka_Map_new, kafka_Map_put,
        };
        // SAFETY: Test code: every map, list, config and partition handle is live until it is
        // destroyed once below; `err` is a valid slot pointing at null before each call.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", c"127.0.0.1:1"),
                (c"group.id", group),
                (c"group.protocol", c"consumer"),
            ] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let class = kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), value_deserializer, &mut err);
            assert!(err.is_null());
            kafka_consumer_ConsumerConfig_destroy(config);
            let consumer = kafka_consumer_KafkaConsumer__as_Consumer(class);
            let partitions = kafka_List_new();
            let tp = kafka_common_TopicPartition_new(c"t".as_ptr(), 0);
            kafka_List_add(partitions, tp as *mut std::ffi::c_void);
            kafka_consumer_Consumer_assign(consumer, partitions, std::ptr::null(), &mut err);
            assert!(err.is_null());
            kafka_List_destroy(partitions);
            kafka_common_TopicPartition_destroy(tp);
            (class, consumer)
        }
    }

    /// `(is_interrupt_error, is_local_illegal_state_error, message)` of an
    /// owned error, which it frees.
    ///
    /// # Safety
    ///
    /// `error` must be an owned error handle.
    unsafe fn classify(error: *mut kafka_common_Error_t) -> (i8, i8, String) {
        use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
        use crate::ffi::error_predicates::{
            kafka_common_Error_is_interrupt_error, kafka_common_Error_is_local_illegal_state_error,
        };
        // SAFETY: Per this function's `# Safety`, `error` is an owned error handle, freed once here.
        unsafe {
            let message = std::ffi::CStr::from_ptr(kafka_common_Error_message(error))
                .to_string_lossy()
                .into_owned();
            let classified = (
                kafka_common_Error_is_interrupt_error(error),
                kafka_common_Error_is_local_illegal_state_error(error),
                message,
            );
            kafka_common_Error_destroy(error);
            classified
        }
    }

    /// The error Java's `FetchBuffer#awaitWakeup` throws, where a cancelled `poll` stops.
    const FETCH_INTERRUPTED: &str = "Interrupted waiting for results from fetching records";

    /// Cancelling a token from another thread ends a blocking `poll` waiting a
    /// minute on an unreachable broker with an `InterruptError`, and leaves
    /// the consumer usable: the single-owner flag is released.
    #[test]
    fn cancel_ends_a_waiting_blocking_poll_with_an_interrupt_error() {
        use crate::ffi::cancellation_token::{kafka_CancellationToken_destroy, kafka_CancellationToken_new};
        use crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_destroy;
        use crate::ffi::consumer::kafka_consumer_Consumer_poll;
        let (class, consumer) = assigned_consumer(c"cancel-blocking-poll");
        let token = kafka_CancellationToken_new();
        let canceller = cancel_after(token, 300);
        // SAFETY: Test code: the consumer and the token are live until destroyed below; `err` is a
        // valid slot pointing at null before each call.
        unsafe {
            let mut err = std::ptr::null_mut();
            let started = std::time::Instant::now();
            let records = kafka_consumer_Consumer_poll(consumer, 60_000, token, &mut err);
            let elapsed = started.elapsed();
            assert!(records.is_null());
            assert!(elapsed < std::time::Duration::from_secs(10), "poll took {elapsed:?}");
            assert_eq!(classify(err), (1, 0, FETCH_INTERRUPTED.to_string()));
            canceller.join().unwrap();

            // The flag is released and NULL means no cancellation: a poll goes on as before.
            let mut err = std::ptr::null_mut();
            let records = kafka_consumer_Consumer_poll(consumer, 0, std::ptr::null(), &mut err);
            assert!(err.is_null(), "{:?}", classify(err));
            kafka_consumer_ConsumerRecords_destroy(records);

            kafka_CancellationToken_destroy(token);
            kafka_consumer_KafkaConsumer_destroy(class);
        }
    }

    /// Cancelling a token ends a waiting `poll_cb`: its completion fires once,
    /// with the `InterruptError`, and not again when the consumer is destroyed.
    #[test]
    fn cancel_fires_a_waiting_poll_cb_once_with_an_interrupt_error() {
        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
        };
        use crate::ffi::consumer::{kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_poll_cb};
        type Seen = std::sync::Mutex<Vec<(i8, i8, String)>>;
        unsafe extern "C" fn record(
            value: *mut crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_t,
            error: *mut kafka_common_Error_t,
            opaque: *mut std::ffi::c_void,
        ) {
            assert!(value.is_null(), "a cancelled poll has no records");
            // SAFETY: Test code: `opaque` is the live `Seen`; the completion owns `error`.
            unsafe { (*(opaque as *const Seen)).lock().unwrap().push(classify(error)) };
        }
        let (class, consumer) = assigned_consumer(c"cancel-poll-cb");
        let seen = Seen::default();
        let token = kafka_CancellationToken_new();
        // SAFETY: Test code: the consumer, the token and `seen` are live until destroyed below.
        unsafe {
            kafka_consumer_Consumer_poll_cb(consumer, 60_000, token, Some(record), &seen as *const Seen as *mut _);
            std::thread::sleep(std::time::Duration::from_millis(300));
            kafka_consumer_Consumer__execute_callbacks(consumer);
            assert!(seen.lock().unwrap().is_empty(), "still polling");
            kafka_CancellationToken_cancel(token);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while seen.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
                kafka_consumer_Consumer__execute_callbacks(consumer);
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            kafka_CancellationToken_destroy(token);
            kafka_consumer_KafkaConsumer_destroy(class);
        }
        assert_eq!(*seen.lock().unwrap(), [(1, 0, FETCH_INTERRUPTED.to_string())], "exactly once");
    }

    /// A token cancelled before the call is a mistake of the caller: the
    /// blocking form reports a `LocalIllegalStateError` in `out_err`, the
    /// `_cb` twin through its completion, and nothing runs.
    #[test]
    fn an_already_cancelled_token_is_refused_with_an_illegal_state_error() {
        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
        };
        use crate::ffi::consumer::{
            kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_commit_sync,
            kafka_consumer_Consumer_poll_cb,
        };
        type Seen = std::sync::Mutex<Vec<(i8, i8, String)>>;
        unsafe extern "C" fn record(
            _value: *mut crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_t,
            error: *mut kafka_common_Error_t,
            opaque: *mut std::ffi::c_void,
        ) {
            // SAFETY: Test code: `opaque` is the live `Seen`; the completion owns `error`.
            unsafe { (*(opaque as *const Seen)).lock().unwrap().push(classify(error)) };
        }
        let refused = "cancellation_token is already cancelled: an operation cannot be registered on it".to_string();
        let (class, consumer) = assigned_consumer(c"cancelled-token");
        let token = kafka_CancellationToken_new();
        let seen = Seen::default();
        // SAFETY: Test code: the consumer, the token and `seen` are live until destroyed below;
        // `err` is a valid slot pointing at null.
        unsafe {
            kafka_CancellationToken_cancel(token);
            let mut err = std::ptr::null_mut();
            kafka_consumer_Consumer_commit_sync(consumer, token, &mut err);
            assert_eq!(classify(err), (0, 1, refused.clone()));
            kafka_consumer_Consumer_poll_cb(consumer, 60_000, token, Some(record), &seen as *const Seen as *mut _);
            kafka_consumer_Consumer__execute_callbacks(consumer);
            kafka_CancellationToken_destroy(token);
            kafka_consumer_KafkaConsumer_destroy(class);
        }
        assert_eq!(*seen.lock().unwrap(), [(0, 1, refused)]);
    }

    /// Cancels `token` after `ms` milliseconds, from another thread.
    fn cancel_after(
        token: *mut crate::ffi::cancellation_token::kafka_CancellationToken_t,
        ms: u64,
    ) -> std::thread::JoinHandle<()> {
        let token_ptr = crate::ffi::callback_queue::SendPtr(token as *mut std::ffi::c_void);
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(ms));
            let token_ptr = token_ptr;
            // SAFETY: Test code: the token outlives this thread, joined before it is destroyed.
            unsafe { crate::ffi::cancellation_token::kafka_CancellationToken_cancel(token_ptr.get() as *const _) };
        })
    }

    /// A consumer whose close waits: an async commit to the unreachable
    /// coordinator, which `close` awaits for up to its timeout.
    ///
    /// # Safety
    ///
    /// `consumer` must be a live consumer.
    unsafe fn pending_async_commit(consumer: *mut kafka_consumer_Consumer_t) {
        use crate::ffi::common::topic_partition::{
            kafka_common_TopicPartition_destroy, kafka_common_TopicPartition_new,
        };
        use crate::ffi::consumer::kafka_consumer_Consumer_commit_async_with_offsets_callback;
        use crate::ffi::consumer::offset_and_metadata::kafka_consumer_OffsetAndMetadata_new;
        use crate::ffi::util::{kafka_Map_destroy, kafka_Map_new, kafka_Map_put};
        // SAFETY: Per this function's `# Safety`; every handle is live until destroyed here.
        unsafe {
            let mut err = std::ptr::null_mut();
            let offsets = kafka_Map_new();
            let tp = kafka_common_TopicPartition_new(c"t".as_ptr(), 0);
            let offset = kafka_consumer_OffsetAndMetadata_new(5, &mut err);
            assert!(err.is_null());
            kafka_Map_put(offsets, tp.cast(), offset.cast());
            // A callback that reports at once.
            unsafe extern "C" fn report(
                self_: *mut std::ffi::c_void,
                _offsets: *const crate::ffi::util::kafka_Map_t,
                _error: *const kafka_common_Error_t,
                _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
                callback_id: i64,
            ) {
                // SAFETY: Test code: `self_` is the live consumer that invoked the callback.
                unsafe {
                    crate::ffi::consumer::kafka_consumer_Consumer__set_callback_result(
                        self_ as *const kafka_consumer_Consumer_t,
                        callback_id,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                    )
                };
            }
            let callback = crate::ffi::consumer::offset_commit_callback::kafka_consumer_OffsetCommitCallback_new(
                consumer.cast(),
                Some(report),
            );
            kafka_consumer_Consumer_commit_async_with_offsets_callback(
                consumer,
                offsets,
                callback,
                std::ptr::null(),
                &mut err,
            );
            assert!(err.is_null(), "{:?}", classify(err));
            kafka_Map_destroy(offsets);
            kafka_common_TopicPartition_destroy(tp);
            crate::ffi::consumer::kafka_consumer_OffsetAndMetadata_destroy(offset);
        }
    }

    /// A cancelled `close` (both forms) goes on, as Java's
    /// `AsyncKafkaConsumer#close`: its auto-commit, interrupted, is logged;
    /// the interrupt status staying set, the leave group's `addAndGet` stops
    /// at its check after the `add` and is recorded first, the later waits
    /// stop at once, the close releases the consumer and then reports that
    /// interrupt, once. Once its network task ended, the consumer's own
    /// runtime stops without a `_destroy`.
    #[test]
    fn a_cancelled_close_goes_on_and_reports_the_interrupt() {
        use crate::ffi::cancellation_token::{kafka_CancellationToken_destroy, kafka_CancellationToken_new};
        use crate::ffi::consumer::close_options::{
            kafka_consumer_CloseOptions_destroy, kafka_consumer_CloseOptions_new_with_timeout,
        };
        use crate::ffi::consumer::{
            kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_close_with_options,
            kafka_consumer_Consumer_close_with_options_cb, kafka_consumer_Consumer_poll,
        };
        type Seen = std::sync::Mutex<Vec<Option<(i8, i8, String)>>>;
        unsafe extern "C" fn record(error: *mut kafka_common_Error_t, opaque: *mut std::ffi::c_void) {
            // SAFETY: Test code: `opaque` is the live `Seen`; the completion owns `error`.
            unsafe {
                (*(opaque as *const Seen))
                    .lock()
                    .unwrap()
                    .push((!error.is_null()).then(|| classify(error)))
            };
        }
        const TIMEOUT: std::time::Duration = std::time::Duration::from_millis(1500);
        for blocking in [true, false] {
            let (class, consumer) = assigned_consumer(c"cancel-close");
            let seen = Seen::default();
            // SAFETY: Test code: the consumer, the options, the token and `seen` are live until
            // destroyed below; `err` is a valid slot pointing at null.
            unsafe {
                let own = (*(class as *const crate::ffi::consumer::ConsumerClassHandle)).runtime_for_test();
                pending_async_commit(consumer);
                let options = kafka_consumer_CloseOptions_new_with_timeout(TIMEOUT.as_millis() as i64);
                let token = kafka_CancellationToken_new();
                let canceller = cancel_after(token, 100);
                let started = std::time::Instant::now();
                if blocking {
                    let mut err = std::ptr::null_mut();
                    kafka_consumer_Consumer_close_with_options(consumer, options, token, &mut err);
                    seen.lock().unwrap().push((!err.is_null()).then(|| classify(err)));
                } else {
                    kafka_consumer_Consumer_close_with_options_cb(
                        consumer,
                        options,
                        token,
                        Some(record),
                        &seen as *const Seen as *mut _,
                    );
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
                    while seen.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
                        kafka_consumer_Consumer__execute_callbacks(consumer);
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                }
                let elapsed = started.elapsed();
                canceller.join().unwrap();
                assert!(
                    elapsed < TIMEOUT / 2,
                    "the close stopped waiting for the commit ({blocking}): {elapsed:?}"
                );
                // Java's `LeaveGroupOnCloseEvent#toString`, its times masked (`future=` left out, see
                // `ApplicationEvent::fmt_java`).
                let masked: Vec<_> = seen
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|outcome| {
                        outcome.as_ref().map(|(interrupt, illegal_state, message)| {
                            let mut masked = String::new();
                            for c in message.chars() {
                                if !c.is_ascii_digit() {
                                    masked.push(c);
                                } else if !masked.ends_with('N') {
                                    masked.push('N');
                                }
                            }
                            (*interrupt, *illegal_state, masked)
                        })
                    })
                    .collect();
                assert_eq!(
                    masked,
                    [Some((
                        1,
                        0,
                        "Interrupted waiting for results for application event \
                         LeaveGroupOnCloseEvent{type=LEAVE_GROUP_ON_CLOSE, enqueuedMs=N, deadlineMs=N}"
                            .to_string()
                    ))],
                    "{blocking}"
                );
                kafka_consumer_Consumer__execute_callbacks(consumer);
                assert_eq!(seen.lock().unwrap().len(), 1, "exactly once");
                // The consumer is closed: a later call is refused as on a closed consumer.
                let mut err = std::ptr::null_mut();
                let records = kafka_consumer_Consumer_poll(consumer, 0, std::ptr::null(), &mut err);
                assert!(records.is_null());
                let (_, _, message) = classify(err);
                assert_eq!(message, "This consumer has already been closed.");
                kafka_consumer_CloseOptions_destroy(options);
                kafka_CancellationToken_destroy(token);
                // The close went on: once the network task ended, the consumer's own runtime stops
                // without the destroy.
                crate::ffi::common::release_probe::wait_stopped(own);
                kafka_consumer_KafkaConsumer_destroy(class);
            }
        }
    }

    /// A `close` given a token that is already cancelled is refused (both
    /// forms), and the consumer stays open.
    #[test]
    fn a_close_with_an_already_cancelled_token_is_refused() {
        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
        };
        use crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_destroy;
        use crate::ffi::consumer::{
            kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_close,
            kafka_consumer_Consumer_close_cb, kafka_consumer_Consumer_poll,
        };
        type Seen = std::sync::Mutex<Vec<(i8, i8, String)>>;
        unsafe extern "C" fn record(error: *mut kafka_common_Error_t, opaque: *mut std::ffi::c_void) {
            // SAFETY: Test code: `opaque` is the live `Seen`; the completion owns `error`.
            unsafe { (*(opaque as *const Seen)).lock().unwrap().push(classify(error)) };
        }
        let refused = "cancellation_token is already cancelled: an operation cannot be registered on it".to_string();
        let (class, consumer) = assigned_consumer(c"cancelled-close");
        let seen = Seen::default();
        // SAFETY: Test code: the consumer, the token and `seen` are live until destroyed below;
        // `err` is a valid slot pointing at null before each call.
        unsafe {
            let token = kafka_CancellationToken_new();
            kafka_CancellationToken_cancel(token);
            let mut err = std::ptr::null_mut();
            kafka_consumer_Consumer_close(consumer, token, &mut err);
            assert_eq!(classify(err), (0, 1, refused.clone()));
            kafka_consumer_Consumer_close_cb(consumer, token, Some(record), &seen as *const Seen as *mut _);
            kafka_consumer_Consumer__execute_callbacks(consumer);
            assert_eq!(*seen.lock().unwrap(), [(0, 1, refused)]);
            let mut err = std::ptr::null_mut();
            let records = kafka_consumer_Consumer_poll(consumer, 0, std::ptr::null(), &mut err);
            assert!(err.is_null(), "the consumer is still open: {:?}", classify(err));
            kafka_consumer_ConsumerRecords_destroy(records);
            kafka_CancellationToken_destroy(token);
            kafka_consumer_KafkaConsumer_destroy(class);
        }
    }

    /// A close whose cancel comes after its last interrupt point, while its
    /// C deserializer closes, keeps its own outcome, as Java's
    /// `AsyncKafkaConsumer#close` throws only what an interrupt point recorded;
    /// a deserializer that reports the interrupt fails the close with it,
    /// unwrapped (`Deserializers#close`).
    #[test]
    fn a_cancel_while_the_deserializer_closes_keeps_the_close_outcome() {
        use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new,
            kafka_CancellationToken_t,
        };
        use crate::ffi::common::kafka_common_Error_interrupt;
        use crate::ffi::common::serialization::deserializer::{
            kafka_common_serialization_Deserializer__set_callback_result,
            kafka_common_serialization_Deserializer_new_async, kafka_common_serialization_Deserializer_t,
        };
        use crate::ffi::consumer::close_options::{
            kafka_consumer_CloseOptions_destroy, kafka_consumer_CloseOptions_new_with_timeout,
        };
        use crate::ffi::consumer::kafka_consumer_Consumer_close_with_options;

        static HANDLE: AtomicPtr<kafka_common_serialization_Deserializer_t> = AtomicPtr::new(std::ptr::null_mut());
        static REPORT_INTERRUPT: AtomicBool = AtomicBool::new(false);
        unsafe extern "C" fn deserialize(
            _self: *mut std::ffi::c_void,
            _topic: *const std::ffi::c_char,
            _data: kafka_Bytes_t,
            _cancellation_token: *const kafka_CancellationToken_t,
            _id: i64,
        ) {
            unreachable!("no record is fetched");
        }
        unsafe extern "C" fn close(
            _self: *mut std::ffi::c_void,
            cancellation_token: *const kafka_CancellationToken_t,
            id: i64,
        ) {
            // SAFETY: Test code: the close's token, live until the close returns; the handle is
            // live while the consumer is, and the error is handed over.
            unsafe {
                assert!(!cancellation_token.is_null(), "the token of the close");
                kafka_CancellationToken_cancel(cancellation_token);
                let error = if REPORT_INTERRUPT.load(Ordering::SeqCst) {
                    kafka_common_Error_interrupt(c"closing interrupted".as_ptr())
                } else {
                    std::ptr::null_mut()
                };
                kafka_common_serialization_Deserializer__set_callback_result(
                    HANDLE.load(Ordering::SeqCst),
                    id,
                    std::ptr::null_mut(),
                    error,
                );
            }
        }
        for report_interrupt in [false, true] {
            REPORT_INTERRUPT.store(report_interrupt, Ordering::SeqCst);
            let handle = kafka_common_serialization_Deserializer_new_async(
                std::ptr::null_mut(),
                Some(deserialize),
                None,
                None,
                None,
                Some(close),
            );
            HANDLE.store(handle, Ordering::SeqCst);
            let (class, consumer) = assigned_consumer_with(c"cancel-in-deserializer-close", handle);
            // SAFETY: Test code: the consumer, the options and the token are live until destroyed
            // below; `err` is a valid slot pointing at null.
            unsafe {
                let options = kafka_consumer_CloseOptions_new_with_timeout(0);
                let token = kafka_CancellationToken_new();
                let mut err = std::ptr::null_mut();
                kafka_consumer_Consumer_close_with_options(consumer, options, token, &mut err);
                if report_interrupt {
                    assert_eq!(classify(err), (1, 0, "closing interrupted".to_string()), "unwrapped");
                } else {
                    assert!(err.is_null(), "the close's own outcome: {:?}", classify(err));
                }
                kafka_consumer_CloseOptions_destroy(options);
                kafka_CancellationToken_destroy(token);
                kafka_consumer_KafkaConsumer_destroy(class);
            }
        }
    }

    /// The C value a deserializer produces while the operation awaiting it is
    /// cancelled: the call is no interrupt point, so it is never cut off, the
    /// next call never overlaps it, and its value reaches the operation, which
    /// stops at its next interrupt point.
    #[test]
    fn a_cancel_does_not_interrupt_a_pending_deserializer() {
        use std::sync::atomic::{AtomicI32, AtomicPtr, Ordering};

        use crate::ffi::cancellation_token::{
            kafka_CancellationToken_cancel, kafka_CancellationToken_destroy, kafka_CancellationToken_new, register,
        };
        use crate::ffi::common::serialization::deserializer::{
            kafka_common_serialization_Deserializer__set_callback_result,
            kafka_common_serialization_Deserializer_new_async, kafka_common_serialization_Deserializer_t,
            take_deserializer,
        };

        static HANDLE: AtomicPtr<kafka_common_serialization_Deserializer_t> = AtomicPtr::new(std::ptr::null_mut());
        static IN_FLIGHT: AtomicI32 = AtomicI32::new(0);
        static MAX_IN_FLIGHT: AtomicI32 = AtomicI32::new(0);
        static CALLS: AtomicI32 = AtomicI32::new(0);
        unsafe extern "C" fn deserialize_late(
            _self: *mut std::ffi::c_void,
            _topic: *const std::ffi::c_char,
            _data: kafka_Bytes_t,
            _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
            id: i64,
        ) {
            let call = CALLS.fetch_add(1, Ordering::SeqCst);
            MAX_IN_FLIGHT.fetch_max(IN_FLIGHT.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(400));
                let value = Box::into_raw(Box::new(call)).cast();
                IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
                // SAFETY: Test code: the handle the deserializer below consumed, live while it is, and
                // the pending call's id; the value is handed over.
                unsafe {
                    kafka_common_serialization_Deserializer__set_callback_result(
                        HANDLE.load(Ordering::SeqCst),
                        id,
                        value,
                        std::ptr::null_mut(),
                    )
                };
            });
        }

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let handle = kafka_common_serialization_Deserializer_new_async(
            std::ptr::null_mut(),
            Some(deserialize_late),
            None,
            None,
            None,
            None,
        );
        HANDLE.store(handle, Ordering::SeqCst);
        // SAFETY: Test code: the handle just made, consumed once.
        let deserializer = Arc::new(ArcDeserializer(unsafe { take_deserializer(handle, "deserializer") }, None));
        let token = kafka_CancellationToken_new();
        // SAFETY: Test code: the live token, destroyed last.
        let cancellation = unsafe { register(token) };
        let values = Arc::new(std::sync::Mutex::new(Vec::new()));
        let first = {
            let (deserializer, values) = (Arc::clone(&deserializer), Arc::clone(&values));
            runtime.spawn(async move {
                cancellation
                    .run(async move {
                        let value = Deserializer::deserialize(&*deserializer, "t", b"v").await?;
                        values.lock().unwrap().push(value.as_ptr() as usize);
                        // The next interrupt point, where the cancellation lands.
                        crate::common::internals::thread_interrupt::interruptible(
                            std::future::pending::<()>(),
                            crate::common::internals::thread_interrupt::cause_message,
                        )
                        .await
                    })
                    .await
            })
        };
        while CALLS.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        // SAFETY: Test code: the live token.
        unsafe { kafka_CancellationToken_cancel(token) };
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!first.is_finished(), "the pending call is not interrupted");
        let error = runtime.block_on(first).unwrap().expect_err("cancelled once the call reported");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(values.lock().unwrap().len(), 1, "the value reached the operation");
        // The next call starts after the first reported.
        let second = runtime.block_on(Deserializer::deserialize(&*deserializer, "t", b"v")).unwrap();
        assert_eq!(MAX_IN_FLIGHT.load(Ordering::SeqCst), 1, "one call at a time");
        for value in values.lock().unwrap().iter().copied().chain([second.as_ptr() as usize]) {
            // SAFETY: Test code: each value is the `Box<i32>` a report handed over, freed once.
            drop(unsafe { Box::from_raw(value as *mut i32) });
        }
        drop(deserializer);
        // SAFETY: Test code: no call uses the token any more.
        unsafe { kafka_CancellationToken_destroy(token) };
    }

    /// The consumer a listener tries to destroy from inside
    /// `on_partitions_assigned`, and what the destroy reported.
    struct DestroyingListener {
        class: std::sync::atomic::AtomicPtr<kafka_consumer_KafkaConsumer_t>,
        consumer: std::sync::atomic::AtomicPtr<crate::ffi::consumer::kafka_consumer_Consumer_t>,
        fired: std::sync::atomic::AtomicUsize,
        refusal: std::sync::Mutex<Option<String>>,
    }

    unsafe extern "C" fn report_revoked(
        self_: *mut std::ffi::c_void,
        _partitions: *const crate::ffi::util::kafka_List_t,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the test's `DestroyingListener`, whose consumer is live
        // while it runs a callback (the destroy inside one is refused).
        unsafe {
            let state = &*(self_ as *const DestroyingListener);
            crate::ffi::consumer::kafka_consumer_Consumer__set_callback_result(
                state.consumer.load(std::sync::atomic::Ordering::SeqCst),
                callback_id,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
        }
    }

    unsafe extern "C" fn destroying_assigned(
        self_: *mut std::ffi::c_void,
        _partitions: *const crate::ffi::util::kafka_List_t,
        _cancellation_token: *const crate::ffi::cancellation_token::kafka_CancellationToken_t,
        callback_id: i64,
    ) {
        use std::sync::atomic::Ordering::SeqCst;
        // SAFETY: Test code: `self_` is the test's `DestroyingListener`, alive until the consumer's
        // runtime stopped; the destroy is tried once, here, its error freed once, and the listener
        // reports to the consumer it leaves live.
        unsafe {
            let state = &*(self_ as *const DestroyingListener);
            state.fired.fetch_add(1, SeqCst);
            let class = state.class.swap(std::ptr::null_mut(), SeqCst);
            if !class.is_null() {
                let mut err = std::ptr::null_mut();
                kafka_consumer_KafkaConsumer_destroy_err(class, &mut err);
                let refusal = if err.is_null() {
                    String::new()
                } else {
                    assert_eq!(
                        crate::ffi::error_predicates::kafka_common_Error_is_local_illegal_state_error(err),
                        1
                    );
                    let message = std::ffi::CStr::from_ptr(crate::ffi::common::kafka_common_Error_message(err))
                        .to_string_lossy()
                        .into_owned();
                    crate::ffi::common::kafka_common_Error_destroy(err);
                    message
                };
                *state.refusal.lock().unwrap() = Some(refusal);
            }
            crate::ffi::consumer::kafka_consumer_Consumer__set_callback_result(
                state.consumer.load(SeqCst),
                callback_id,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
        }
    }

    /// A listener that a blocking `poll` runs on the calling thread may not
    /// destroy the consumer: the destroy is refused, the poll returns with the
    /// handle still valid, and the consumer destroyed once the poll returned
    /// leaves its group in the background.
    #[test]
    fn a_listener_run_by_a_blocking_poll_may_not_destroy_its_consumer() {
        use std::sync::atomic::Ordering::SeqCst;

        use crate::ffi::consumer::consumer_config::{
            kafka_consumer_ConsumerConfig_destroy, kafka_consumer_ConsumerConfig_new,
        };
        use crate::ffi::consumer::consumer_rebalance_listener::{
            kafka_consumer_ConsumerRebalanceListener_destroy, kafka_consumer_ConsumerRebalanceListener_new,
        };
        use crate::ffi::consumer::consumer_records::kafka_consumer_ConsumerRecords_destroy;
        use crate::ffi::consumer::{
            kafka_consumer_Consumer_poll, kafka_consumer_Consumer_subscribe_with_topics_listener,
        };
        use crate::ffi::util::{
            kafka_List_add, kafka_List_destroy, kafka_List_new, kafka_Map_destroy, kafka_Map_new, kafka_Map_put,
        };
        use crate::test_fake_broker::FakeBroker;

        let broker_runtime = tokio::runtime::Runtime::new().unwrap();
        let broker = broker_runtime.block_on(FakeBroker::start_with_group_coordinator("fake-cluster", "topic"));
        let bootstrap = std::ffi::CString::new(broker.bootstrap()).unwrap();
        let state = DestroyingListener {
            class: std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()),
            consumer: std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()),
            fired: std::sync::atomic::AtomicUsize::new(0),
            refusal: std::sync::Mutex::new(None),
        };
        // SAFETY: Test code: every map, list, config and listener handle is live until it is
        // destroyed once below; the consumer is destroyed once, after the poll; `state` outlives
        // the consumer's runtime; `err` is a valid slot pointing at null before each call.
        unsafe {
            let props = kafka_Map_new();
            for (key, value) in [
                (c"bootstrap.servers", bootstrap.as_c_str()),
                (c"group.id", c"destroy-in-listener"),
                (c"group.protocol", c"consumer"),
            ] {
                kafka_Map_put(
                    props,
                    key.as_ptr() as *mut std::ffi::c_void,
                    value.as_ptr() as *mut std::ffi::c_void,
                );
            }
            let mut err = std::ptr::null_mut();
            let config = kafka_consumer_ConsumerConfig_new(props, &mut err);
            assert!(err.is_null());
            kafka_Map_destroy(props);
            let class = kafka_consumer_KafkaConsumer_new(config, std::ptr::null_mut(), std::ptr::null_mut(), &mut err);
            assert!(err.is_null());
            kafka_consumer_ConsumerConfig_destroy(config);
            let consumer = kafka_consumer_KafkaConsumer__as_Consumer(class);
            state.class.store(class, SeqCst);
            state.consumer.store(consumer, SeqCst);
            let listener = kafka_consumer_ConsumerRebalanceListener_new(
                &state as *const DestroyingListener as *mut std::ffi::c_void,
                Some(report_revoked),
                Some(destroying_assigned),
                None,
            );
            let topics = kafka_List_new();
            kafka_List_add(topics, c"topic".as_ptr() as *mut std::ffi::c_void);
            kafka_consumer_Consumer_subscribe_with_topics_listener(
                consumer,
                topics,
                listener,
                std::ptr::null(),
                &mut err,
            );
            assert!(err.is_null());
            kafka_List_destroy(topics);
            kafka_consumer_ConsumerRebalanceListener_destroy(listener);

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                assert!(std::time::Instant::now() < deadline, "the listener ran");
                let records = kafka_consumer_Consumer_poll(consumer, 50, std::ptr::null(), &mut err);
                assert!(err.is_null(), "the poll returns its own outcome");
                kafka_consumer_ConsumerRecords_destroy(records);
                if state.fired.load(SeqCst) > 0 {
                    break;
                }
            }
            assert_eq!(
                state.refusal.lock().unwrap().take().expect("the listener tried the destroy"),
                "kafka_consumer_KafkaConsumer_destroy called from inside kafka_consumer_Consumer_poll on the same \
                 client: a client may not be destroyed from inside one of its own calls, callbacks or functions: \
                 destroy it once that call returned"
            );
            kafka_consumer_KafkaConsumer_destroy_err(class, &mut err);
            assert!(err.is_null(), "destroyed once the poll returned");
            // What the destroy left running leaves the group (the fake broker does not answer the
            // leave, so the runtime outlives the test's wait).
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !broker.heartbeat_epochs().contains(&-1) {
                assert!(std::time::Instant::now() < deadline, "the member left the group");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }

    /// A closed `KafkaConsumer` has moved to the runtime of closed clients when
    /// its close returns, since the close joined its network task, and its own
    /// runtime stops without a `_destroy`; a later call still answers as on a
    /// closed consumer, and `_destroy_err` succeeds. `close`, `close_cb` and
    /// `close_with_options` (a timeout of 0) are covered.
    #[test]
    fn a_closed_kafka_consumer_stops_its_own_runtime_before_its_destroy() {
        use crate::ffi::common::release_probe::wait_stopped;
        use crate::ffi::consumer::close_options::{
            kafka_consumer_CloseOptions_destroy, kafka_consumer_CloseOptions_new_with_timeout,
        };
        use crate::ffi::consumer::{
            ConsumerClassHandle, kafka_consumer_Consumer__execute_callbacks, kafka_consumer_Consumer_close,
            kafka_consumer_Consumer_close_cb, kafka_consumer_Consumer_close_with_options, kafka_consumer_Consumer_poll,
        };
        type Seen = std::sync::Mutex<Vec<Option<(i8, i8, String)>>>;
        unsafe extern "C" fn record(error: *mut kafka_common_Error_t, opaque: *mut std::ffi::c_void) {
            // SAFETY: Test code: `opaque` is the live `Seen`; the completion owns `error`.
            unsafe {
                (*(opaque as *const Seen))
                    .lock()
                    .unwrap()
                    .push((!error.is_null()).then(|| classify(error)))
            };
        }
        for form in ["close", "close_cb", "close_with_options"] {
            let (class, consumer) = assigned_consumer(c"retired-on-close");
            // SAFETY: Test code: the consumer, the options and `seen` are live until destroyed
            // below; `err` is a valid slot pointing at null before each call.
            unsafe {
                let handle = &*(class as *const ConsumerClassHandle);
                let own = handle.runtime_for_test();
                let seen = Seen::default();
                match form {
                    "close" => {
                        let mut err = std::ptr::null_mut();
                        kafka_consumer_Consumer_close(consumer, std::ptr::null(), &mut err);
                        seen.lock().unwrap().push((!err.is_null()).then(|| classify(err)));
                    },
                    "close_cb" => {
                        kafka_consumer_Consumer_close_cb(
                            consumer,
                            std::ptr::null(),
                            Some(record),
                            &seen as *const Seen as *mut _,
                        );
                        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
                        while seen.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
                            kafka_consumer_Consumer__execute_callbacks(consumer);
                            std::thread::sleep(std::time::Duration::from_millis(5));
                        }
                    },
                    _ => {
                        let options = kafka_consumer_CloseOptions_new_with_timeout(0);
                        let mut err = std::ptr::null_mut();
                        kafka_consumer_Consumer_close_with_options(consumer, options, std::ptr::null(), &mut err);
                        seen.lock().unwrap().push((!err.is_null()).then(|| classify(err)));
                        kafka_consumer_CloseOptions_destroy(options);
                    },
                }
                assert_eq!(*seen.lock().unwrap(), [None], "{form}");
                assert!(handle.client.runtime.is_retired(), "retired by the close ({form})");
                wait_stopped(own);
                let mut err = std::ptr::null_mut();
                let records = kafka_consumer_Consumer_poll(consumer, 0, std::ptr::null(), &mut err);
                assert!(records.is_null());
                let (_, _, message) = classify(err);
                assert_eq!(message, "This consumer has already been closed.", "{form}");
                let mut err = std::ptr::null_mut();
                kafka_consumer_Consumer_close(consumer, std::ptr::null(), &mut err);
                assert!(err.is_null(), "a second close ({form}): {:?}", classify(err));
                let mut err = std::ptr::null_mut();
                kafka_consumer_KafkaConsumer_destroy_err(class, &mut err);
                assert!(err.is_null(), "the destroy ({form}): {:?}", classify(err));
            }
        }
    }
}
