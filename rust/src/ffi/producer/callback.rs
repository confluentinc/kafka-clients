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

//! `kafka_producer_Callback_t`: `org.apache.kafka.clients.producer.Callback`,
//! the delivery callback of `Producer.send(record, callback)`.
//!
//! Rust translates the interface to the `producer::Callback` trait, which C
//! cannot implement; so C implements it as a rule 3 interface (CLAUDE.md §4):
//! `_new(void *self, on_completion)` builds a registration that
//! `kafka_producer_Producer_send_with_callback` consumes into a Rust
//! `Callback`, as the Rust `send_with_callback` takes its `Box<dyn Callback>`;
//! `self` must outlive the callback, which fires once per record when the
//! producer completes, fails or aborts it.
//!
//! `metadata` is always the record's metadata (the placeholder Java delivers
//! for a failed record, whose offset is -1) and `error` is `NULL` on success,
//! the record's failure otherwise; both are borrowed for the call.
//!
//! # The synchronous form (`kafka_producer_Callback_new`)
//!
//! It is Java's `onCompletion`: the producer calls the C function where the
//! record completes, on its I/O task, before the record's future completes
//! (`ProducerBatch.completeFutureAndFireCallbacks`), and it is complete when
//! it returns. Nothing is queued, numbered or reported, so `flush`,
//! `commitTransaction`, `abortTransaction` and `close` return after it as they
//! do in Java, with no bookkeeping here, and the application needs no
//! `kafka_producer_Producer__execute_callbacks` for it. A record that fails
//! inside `send` calls it inside that `send`, on the thread running it
//! (`KafkaProducer#doSend`): the caller's for a blocking `send`, a task of
//! the producer's for one `send_cb` queued, where the callback is taken for
//! one the I/O task called ([`on_io_task_callback`]).
//! [`SyncDeliveryTarget`] makes the call inside the
//! producer's gate (`ffi::client_gate`), so it is not made once the producer
//! is destroyed, and a `_destroy` during it fails.
//!
//! # The asynchronous form (`kafka_producer_Callback_new_async`)
//!
//! It is fired by the producer's background task and queued (§4 rule 5):
//! `kafka_producer_Producer__execute_callbacks` invokes
//! `on_completion(self, metadata, error, callback_id)` on the pumping thread.
//!
//! Java's `onCompletion` runs on the producer's I/O thread, and the record's
//! future completes only once it returned (`ProducerBatch.completeFutureAndFireCallbacks`
//! fires the callbacks before `produceFuture.done()`), so `flush()` and
//! `commitTransaction()` return only after it. C's callback runs later, on
//! whichever thread pumps the queue, so it reports that it finished: it
//! calls `kafka_producer_Producer__set_callback_result(producer, callback_id,
//! NULL, error)`, inside `on_completion` or later, from any thread. Until
//! then the record's future does not complete and `flush` and the
//! transaction commit and abort wait for it. A reported error is Java's
//! `onCompletion` throwing: logged at error level, as Java logs it on its
//! I/O thread, and freed; it fails nothing, and the record's future completes
//! with the record's own outcome. That holds for every record, also one that
//! fails inside `send` or that a `MockProducer` completes, where Java's
//! throw leaves the call: the callback is queued, so it runs once that call's
//! completion is over (the difference declared in
//! `kafka_producer_Callback_new_async`'s notes; the synchronous form does as
//! Java).
//!
//! A record that fails inside `send` (on metadata, its size or the buffer
//! memory) fires its callback during the `send`, where Java runs it on the
//! calling thread (`KafkaProducer#doSend`), not on the I/O thread. Its report
//! is registered as inline ([`CallbackResults::register_delivery`] with `inline`), so a flush
//! waits for it outside its interrupt point (see `ffi::producer`).
//!
//! Every other delivery is numbered when it is queued and registered only if
//! its callback returns without reporting: while the C callback runs, its
//! report waits in a thread-local slot ([`report_in_call`]), so a report made
//! on that thread during the call completes the record's future without the
//! registry's lock (see `ffi::callback_result`).

#![expect(non_camel_case_types)]

use std::cell::Cell;
use std::ffi::c_void;
use std::sync::Arc;

use crate::common::Error;
use crate::common::internals::KafkaFutureImpl;
use crate::ffi::callback_queue::{CallbackQueue, SendPtr};
use crate::ffi::callback_result::{CallbackResults, INVOKER_RESULTS, void_sink};
use crate::ffi::client_gate::{CFunction, ClientGate, is_in_call};
use crate::ffi::common::{
    box_error, deliver_panic_opaque, kafka_common_Error_destroy, kafka_common_Error_t, run_inline, take_error,
    throw_from_callback,
};
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::FfiValue;
use crate::ffi::precondition::{Required, require_fn, require_ref};
use crate::ffi::producer::record_metadata::{
    RecordMetadataInner, kafka_producer_RecordMetadata_t, record_metadata_ref, shared_record_metadata_with_opaque,
};
use crate::producer::callback::{InlineCallbackData, InlineCallbackTarget, callback_failure_propagates};
use crate::producer::{Callback, RecordMetadata};

tokio::task_local! {
    /// Set while the producer's `send` runs ([`in_send`]): a delivery
    /// callback fired then is the callback of a record that failed inside
    /// `send`.
    static IN_SEND: ();
}

/// Runs `send`, a call of the producer's `send`, marking a delivery callback
/// it fires as one Java runs inside `send` (`KafkaProducer#doSend`).
pub(crate) async fn in_send<F: Future>(send: F) -> F::Output {
    IN_SEND.scope((), send).await
}

/// Opaque handle to a C `Callback` registration.
#[repr(C)]
pub struct kafka_producer_Callback_t {
    _private: [u8; 0],
}

/// `void onCompletion(RecordMetadata metadata, Exception exception)` of an
/// asynchronous C implementation, queued on the producer's callback queue and
/// invoked on the thread running
/// `kafka_producer_Producer__execute_callbacks`, with `metadata` and `error`
/// as [`kafka_producer_Callback_on_completion_fn_t`] receives them. The
/// method reports that it finished with
/// `kafka_producer_Producer__set_callback_result(producer, callback_id, NULL, error)`,
/// inside the call or later, from any thread; `error` is `NULL`, or an owned
/// `kafka_common_Error_t *` standing for Java's `onCompletion` throwing,
/// which the producer logs and frees. Until the report the record's future
/// does not complete, and `flush`, `commit_transaction` and
/// `abort_transaction` wait for it.
pub type kafka_producer_Callback_on_completion_async_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        callback_id: i64,
    ),
>;

/// `void onCompletion(RecordMetadata metadata, Exception exception)` of a
/// synchronous C implementation. `metadata` is always the record's metadata
/// (for a failed record, a placeholder whose offset is -1) and `error` is
/// `NULL` on success, the record's failure otherwise; both are borrowed for
/// the call. The callback is complete when the function returns, as Java's
/// is: there is no `callback_id`. On failure the function stores an owned
/// error in `*out_err`, which points at `NULL` on entry: Java's
/// `onCompletion` throwing. The producer takes the error over and treats it
/// as Java treats the throw. Called on the I/O task, it logs it, and the
/// record's future still completes with the record's own outcome. Called
/// inside a `send`, or by a `MockProducer`, the error leaves that call: the
/// `send`, or the mock's function completing the record
/// (`kafka_producer_MockProducer_complete_next`, a `flush`), fails with it,
/// and a `MockProducer` then never completes the record's future.
///
/// The producer calls it itself, where the record completes, as Java does.
/// A `KafkaProducer` calls it on its I/O task, which is one of
/// the producer's own threads (not always the same one, but never two of
/// those calls at once), or, for a record that fails inside `send` (on
/// metadata, its size or the buffer memory), inside that `send`, on the thread
/// running it; a `MockProducer` calls it inside the call that completes the
/// record. So the function must be thread-safe, and fast: while it runs, the
/// producer sends and completes nothing else.
///
/// The record's future completes after it returned, and `flush`,
/// `commit_transaction`, `abort_transaction` and `close` return only after it
/// returned for every record they cover.
///
/// From inside it, the producer behaves as Java's does on its I/O thread: a
/// `KafkaProducer`'s `flush` fails, its `close` closes as for a zero timeout,
/// and a blocking call that needs the I/O task (a `send` waiting for metadata,
/// a transaction commit) waits out its bound, since that task is the one
/// waiting. The producer's `_destroy` fails inside it and while it runs; it is
/// not called once the producer is destroyed.
pub type kafka_producer_Callback_on_completion_fn_t = Option<
    unsafe extern "C" fn(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        // PROTOTYPE (option A): the record's opaque and metadata values, so the
        // implementation needs no accessor call per record.
        opaque: *mut c_void,
        partition: i32,
        offset: i64,
        timestamp: i64,
        serialized_key_size: i32,
        serialized_value_size: i32,
        out_err: *mut *mut kafka_common_Error_t,
    ),
>;

/// The registration a handle holds: copied out of a synchronous handle, which
/// stays the caller's, and moved into the Rust callback built from an
/// asynchronous one when a function consumes it.
#[derive(Clone, Copy)]
pub(crate) struct CallbackRegistration {
    self_: SendPtr,
    on_completion: OnCompletion,
}

/// The C implementation of `onCompletion`.
#[derive(Clone, Copy)]
enum OnCompletion {
    /// Reports through `__set_callback_result`, with the id it receives.
    Async(Required<kafka_producer_Callback_on_completion_async_fn_t>),
    /// Complete when it returns.
    Sync(Required<kafka_producer_Callback_on_completion_fn_t>),
}

impl CallbackRegistration {
    /// Invokes the C implementation with `callback_id`, which the report of
    /// an asynchronous one carries. Returns the error a synchronous one
    /// stored in its `out_err`, owned by the caller, or null: always null for
    /// an asynchronous one, which reports its failure instead.
    ///
    /// # Safety
    ///
    /// `metadata` and `error` must be null or live handles.
    #[must_use]
    pub(crate) unsafe fn fire(
        self,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        callback_id: i64,
    ) -> *mut kafka_common_Error_t {
        // The C function takes no cancellation token: no call runs a delivery callback, which
        // fires when its record completes, after the `send` that registered it may have returned.
        match self.on_completion {
            OnCompletion::Async(on_completion) => {
                // SAFETY: `on_completion` and `self_` are the pair the C implementation registered
                // with `kafka_producer_Callback_new_async`, whose contract keeps `self_` alive
                // until the callback fired, so calling `on_completion` with them meets its
                // contract; per this function's `# Safety`, `metadata` and `error` are null or
                // live handles, borrowed for the call as
                // `kafka_producer_Callback_on_completion_async_fn_t` documents.
                unsafe { on_completion(self.self_.0, metadata, error, callback_id) };
                std::ptr::null_mut()
            },
            OnCompletion::Sync(on_completion) => {
                let mut thrown: *mut kafka_common_Error_t = std::ptr::null_mut();
                // SAFETY: `on_completion` and `self_` are the pair registered with
                // `kafka_producer_Callback_new`, whose contract keeps `self_` alive while the
                // handle is; per this function's `# Safety`, `metadata` and `error` are null or
                // live handles, borrowed for the call; a synchronous implementation takes no id,
                // and `&mut thrown` is the valid slot pointing at `NULL` that
                // `kafka_producer_Callback_on_completion_fn_t` documents `out_err` to be.
                // PROTOTYPE (option A): every metadata handle is a `RecordMetadataInner`.
                let (opaque, partition, offset, timestamp, key_size, value_size) = if metadata.is_null() {
                    (0, -1, -1, -1, -1, -1)
                } else {
                    unsafe { &*metadata.cast::<crate::ffi::producer::record_metadata::RecordMetadataInner>() }
                        .proto_fields()
                };
                unsafe {
                    on_completion(
                        self.self_.0,
                        metadata,
                        error,
                        opaque as *mut c_void,
                        partition,
                        offset,
                        timestamp,
                        key_size,
                        value_size,
                        &mut thrown,
                    )
                };
                thrown
            },
        }
    }

    /// Whether the implementation is complete when it returns.
    fn is_sync(self) -> bool {
        matches!(self.on_completion, OnCompletion::Sync(_))
    }

    /// The words of a synchronous registration and a record's opaque, as the
    /// record's inline callback carries them ([`SyncDeliveryTarget`]); `None`
    /// for an asynchronous registration.
    fn inline_data(self, opaque: usize) -> Option<InlineCallbackData> {
        match self.on_completion {
            OnCompletion::Sync(on_completion) => Some([self.self_.0 as usize, on_completion as usize, opaque]),
            OnCompletion::Async(_) => None,
        }
    }

    /// The registration and the opaque [`Self::inline_data`] packed.
    ///
    /// # Safety
    ///
    /// `data` must come from [`Self::inline_data`].
    unsafe fn from_inline_data(data: InlineCallbackData) -> (Self, usize) {
        // SAFETY: Per this function's `# Safety`, `data[1]` is the address of the
        // `unsafe extern "C" fn` `inline_data` took it from, a non-null function pointer of this
        // exact type, and a function pointer has the size of a `usize` on every supported target.
        let on_completion =
            unsafe { std::mem::transmute::<usize, Required<kafka_producer_Callback_on_completion_fn_t>>(data[1]) };
        let registration = CallbackRegistration {
            self_: SendPtr(data[0] as *mut c_void),
            on_completion: OnCompletion::Sync(on_completion),
        };
        (registration, data[2])
    }

    /// [`take_delivery_callback`] on a fresh handle for this registration.
    #[cfg(test)]
    pub(crate) fn into_callback(
        self,
        queue: Arc<CallbackQueue>,
        results: Arc<CallbackResults>,
        completion: KafkaFutureImpl<Arc<FfiValue>>,
    ) -> Box<dyn Callback> {
        let handle = Box::into_raw(Box::new(CallbackHandle { registration: self, delivery: None }));
        // SAFETY: `handle` was just made from a `CallbackHandle` box and is used only here.
        unsafe { take_delivery_callback(handle.cast(), queue, results, completion, 0) }
    }
}

/// What a `kafka_producer_Callback_t` points at: the registration, with room
/// for what its Rust delivery callback needs, filled when a send consumes the
/// handle, so the handle's allocation becomes that `Box<dyn Callback>`. No
/// Java counterpart (DoD #7): it is the closure the send would otherwise box.
pub(crate) struct CallbackHandle {
    registration: CallbackRegistration,
    /// Set by [`take_delivery_callback`].
    delivery: Option<DeliveryTarget>,
}

/// Where a delivery callback queues its C invocation and registers its report.
struct DeliveryTarget {
    queue: Arc<CallbackQueue>,
    results: Arc<CallbackResults>,
    completion: KafkaFutureImpl<Arc<FfiValue>>,
    /// The record's opaque, which its metadata handle carries.
    opaque: usize,
}

impl Callback for CallbackHandle {
    /// When the record completes, registers in `results` the sink of the C
    /// callback's report (inline when it fires inside [`in_send`]), which
    /// completes `completion` with the record's outcome, and then queues the C
    /// invocation on `queue` with the id it got, boxing what the producer
    /// delivers and freeing both handles after the C call returned. A callback
    /// dropped without being called (a record rejected before the
    /// accumulator) registers nothing.
    ///
    /// The metadata handle is built once: the C callback borrows it for its
    /// call and `completion`, the record's C future, completes with it, so the
    /// future hands out the handle the callback saw.
    ///
    /// Per record this allocates the `FfiValue` holding the metadata handle,
    /// and the error handle for a failed record; the sink and the queued job
    /// are stored inline ([`DeliveryReport`], [`DeliveryJob`]), and no task is
    /// spawned (CLAUDE.md §13).
    fn on_completion(self: Box<Self>, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        let CallbackHandle { registration, delivery } = *self;
        // Only `take_delivery_callback` hands the handle to the producer, and it sets this.
        let Some(DeliveryTarget { queue, results, completion, opaque }) = delivery else {
            return;
        };
        let metadata = metadata
            .cloned()
            .map(|metadata| shared_record_metadata_with_opaque(metadata, opaque));
        let error = error.cloned();
        let report = DeliveryReport { metadata: metadata.clone(), error: error.clone(), completion };
        let delivery = if IN_SEND.try_with(|_| ()).is_ok() {
            Delivery::Registered(results.register_delivery(report, true))
        } else {
            Delivery::InCall(InCallDelivery { results, number: None, report: Some(report) })
        };
        queue.push_delivery(DeliveryJob { registration, metadata, error, delivery });
    }
}

/// What calls the synchronous callback of the records a producer sent with
/// one: one per producer, shared by every such record, each of which carries
/// only its registration's words and its opaque ([`sync_callback_data`]). No
/// Java counterpart (DoD #7): it stands for the `Callback` object a send would
/// otherwise allocate per record.
pub(crate) struct SyncDeliveryTarget {
    /// The producer's gate: the C function is called inside it.
    gate: Arc<ClientGate>,
}

impl SyncDeliveryTarget {
    pub(crate) fn new(gate: Arc<ClientGate>) -> Self {
        Self { gate }
    }
}

thread_local! {
    /// The gate (its address) of the producer whose synchronous delivery
    /// callback runs on this thread, called from one of the producer's own
    /// threads; 0 for none ([`on_io_task_callback`]).
    static IO_TASK_CALLBACK: Cell<usize> = const { Cell::new(0) };
}

/// Whether the calling thread is inside a synchronous delivery callback that
/// the producer whose gate is `gate` called from one of its own threads:
/// Java's `Thread.currentThread() == this.ioThread`. A callback called inside
/// a call of the caller's (a record that failed inside a blocking `send`, a
/// `MockProducer` completing a record) is not one: Java runs that on the
/// caller's thread. A record that fails inside a send that `send_cb` queued
/// runs its callback on a task of the producer's, inside no call, so it
/// counts as one, where Java runs it inside `send`: the difference declared
/// in `kafka_producer_Producer_send_with_callback_cb`'s notes.
pub(crate) fn on_io_task_callback(gate: &ClientGate) -> bool {
    IO_TASK_CALLBACK.get() == std::ptr::from_ref(gate) as usize
}

/// Marks the calling thread, until dropped, as running a function of the
/// caller's that the client whose gate is `gate` called from one of its own
/// threads ([`on_io_task_callback`]). A thread inside no call into the C API
/// is one of the client's own, Java's I/O thread; inside one, the marker
/// stays what it is (a callback fired by a `send` made from an I/O task
/// callback is still on that task).
pub(crate) struct IoTaskCallback(usize);

impl IoTaskCallback {
    pub(crate) fn enter(gate: &ClientGate) -> Self {
        let outer = IO_TASK_CALLBACK.get();
        if !is_in_call() {
            IO_TASK_CALLBACK.set(std::ptr::from_ref(gate) as usize);
        }
        Self(outer)
    }
}

impl Drop for IoTaskCallback {
    /// Restores the thread's marker, also if the call unwinds.
    fn drop(&mut self) {
        IO_TASK_CALLBACK.set(self.0);
    }
}

impl InlineCallbackTarget for SyncDeliveryTarget {
    /// Calls the C function here, where the producer completes the record:
    /// Java's `onCompletion`, complete when it returns. The metadata handle is
    /// built on this stack for the call, with the record's opaque, so a
    /// record allocates nothing (a failed one, its error handle). Nothing is
    /// called once the producer is destroyed, as `_destroy` drops the queued
    /// callbacks.
    fn on_completion(&self, data: InlineCallbackData, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        // SAFETY: only `sync_callback_data` builds the words of an inline callback whose target
        // is a `SyncDeliveryTarget`, with `inline_data`, as `from_inline_data` requires.
        let (registration, opaque) = unsafe { CallbackRegistration::from_inline_data(data) };
        let Some(_entered) = self.gate.enter(CFunction::DeliveryCallback) else {
            return;
        };
        let _io_task = IoTaskCallback::enter(&self.gate);
        let with_opaque = metadata.map(|metadata| RecordMetadataInner::with_opaque(metadata.clone(), opaque));
        let handle = with_opaque.as_ref().map_or(std::ptr::null(), RecordMetadataInner::as_handle);
        let error = error.map_or(std::ptr::null_mut(), |error| box_error(error.clone()));
        // SAFETY: `handle` is null or the handle of `with_opaque`, which lives, unmoved, until
        // this function returns; `error` is null or the `box_error` handle built above, owned here
        // alone; `fire` borrows both for the call, as it requires, and the error is freed exactly
        // once after it returned (`_destroy` is a no-op on null). A synchronous implementation
        // takes no id.
        let thrown = unsafe {
            let thrown = registration.fire(handle, error, 0);
            kafka_common_Error_destroy(error);
            thrown
        };
        if !thrown.is_null() {
            // The guards above are dropped when this unwinds, as when it returns.
            // SAFETY: `thrown` is the error the implementation stored in its `out_err`, owned by
            // the caller of `fire` and used only here, as `rethrow_or_log` requires.
            unsafe { rethrow_or_log(thrown, metadata) };
        }
    }
}

/// What the producer does with the error a synchronous `onCompletion` stored
/// in its `out_err`, Java's `onCompletion` throwing. Where Java calls the
/// callback with no `try` ([`callback_failure_propagates`]: a record failing
/// inside `send`, a `MockProducer` completing a record), the error leaves
/// the call that ran the callback, as Java's exception does
/// ([`throw_from_callback`]): the `send`, or the mock's completing function,
/// fails with it, and the mock never completes the record's future. On the
/// I/O task it is logged ([`log_thrown`]). Out of line: a delivery callback
/// that fails is the rare case.
///
/// # Safety
///
/// `thrown` must be null or an owned error handle, not used again.
#[cold]
#[inline(never)]
unsafe fn rethrow_or_log(thrown: *mut kafka_common_Error_t, metadata: Option<&RecordMetadata>) {
    if !callback_failure_propagates() {
        // SAFETY: Per this function's `# Safety`, `thrown` is as `log_thrown` requires.
        return unsafe { log_thrown(thrown, metadata) };
    }
    // SAFETY: Per this function's `# Safety`, `thrown` is null or an owned handle this call
    // consumes, as `take_error` requires.
    if let Some(thrown) = unsafe { take_error(thrown) } {
        throw_from_callback(thrown);
    }
}

/// Logs and frees the error a synchronous `onCompletion` stored in its
/// `out_err` on the I/O task: Java's `onCompletion` throwing there, logged as
/// `ProducerBatch#completeFutureAndFireCallbacks` logs it and then dropped,
/// as [`DeliveryReport::deliver`] does for an asynchronous one's report. Out
/// of line: a delivery callback that fails is the rare case.
///
/// # Safety
///
/// `thrown` must be null or an owned error handle, not used again.
#[cold]
#[inline(never)]
unsafe fn log_thrown(thrown: *mut kafka_common_Error_t, metadata: Option<&RecordMetadata>) {
    // SAFETY: Per this function's `# Safety`, `thrown` is null or an owned handle this call
    // consumes, as `take_error` requires.
    let Some(thrown) = (unsafe { take_error(thrown) }) else {
        return;
    };
    match metadata {
        Some(metadata) => log::error!(
            "Error executing user-provided callback on message for topic-partition '{}-{}': {}",
            metadata.topic(),
            metadata.partition(),
            thrown
        ),
        None => log::error!("Error executing user-provided callback on message: {thrown}"),
    }
}

/// The words a record sent with the synchronous `callback` and `opaque`
/// carries for its delivery, or `None` for an asynchronous handle, which
/// [`take_delivery_callback`] consumes instead. The handle is only read: a
/// synchronous handle stays the caller's, reusable for other records.
///
/// # Safety
///
/// `callback` must be null or a live handle.
pub(crate) unsafe fn sync_callback_data(
    callback: *const kafka_producer_Callback_t,
    opaque: usize,
) -> Option<InlineCallbackData> {
    // SAFETY: Per this function's `# Safety`, `callback` is null or a live handle, i.e. the
    // `Box::into_raw` of a `CallbackHandle` made by one of the two constructors; a synchronous
    // handle is never written after that, and an asynchronous one only when it is consumed, which
    // the caller that still holds it has not done.
    let handle: &CallbackHandle = unsafe { require_ref(callback, "callback") };
    handle.registration.inline_data(opaque)
}

/// The Rust delivery callback standing for a consumed handle (see
/// [`CallbackHandle`]'s `on_completion`), built in the handle's own
/// allocation.
///
/// # Safety
///
/// `callback` must be a live handle, not used again by the caller.
pub(crate) unsafe fn take_delivery_callback(
    callback: *mut kafka_producer_Callback_t,
    queue: Arc<CallbackQueue>,
    results: Arc<CallbackResults>,
    completion: KafkaFutureImpl<Arc<FfiValue>>,
    opaque: usize,
) -> Box<dyn Callback> {
    // SAFETY: Per this function's `# Safety`, `callback` is a live handle, i.e. the `Box::into_raw`
    // of a `CallbackHandle` in `kafka_producer_Callback_new_async`, which the
    // caller does not use again, so `Box::from_raw` reclaims it exactly once.
    let mut handle = unsafe { Box::from_raw(callback as *mut CallbackHandle) };
    handle.delivery = Some(DeliveryTarget { queue, results, completion, opaque });
    handle
}

/// How a queued delivery's report reaches its sink.
enum Delivery {
    /// Registered before it was queued, under this id.
    Registered(i64),
    /// Numbered when queued ([`DeliveryJob::number`]), and registered only if
    /// its callback returns without reporting.
    InCall(InCallDelivery),
}

/// A delivery reported through the thread-local slot during its call. On
/// drop, after its call or when its job is dropped unrun, it registers a
/// report still owed ([`CallbackResults::register_late_delivery`]) and counts
/// itself finished.
struct InCallDelivery {
    results: Arc<CallbackResults>,
    number: Option<u64>,
    report: Option<DeliveryReport>,
}

impl Drop for InCallDelivery {
    fn drop(&mut self) {
        let report = self.report.take();
        match self.number {
            Some(number) => {
                if let Some(report) = report {
                    self.results.register_late_delivery(number, report);
                }
                self.results.finish_delivery(number);
            },
            // Never queued: nobody can report it, so it counts as reported.
            None => {
                if let Some(report) = report {
                    report.deliver(Ok(()));
                }
            },
        }
    }
}

/// The report of the delivery whose C callback runs on this thread, for the
/// duration of the call.
struct InCallReport {
    /// The registry of the producer it belongs to, compared, never read.
    results: *const CallbackResults,
    id: i64,
    /// Taken by the first report made during the call.
    report: Option<DeliveryReport>,
}

thread_local! {
    /// The delivery whose C callback runs on this thread ([`DeliveryJob::run`]).
    static IN_CALL: Cell<Option<InCallReport>> = const { Cell::new(None) };
}

/// Delivers a report made for `id` of the producer whose registry is
/// `results`, when it is the delivery whose callback is running on this
/// thread; a second report during the call is ignored. Otherwise hands the
/// error back, for the registry.
pub(crate) fn report_in_call(
    results: *const CallbackResults,
    id: i64,
    error: Option<Error>,
) -> Result<(), Option<Error>> {
    match IN_CALL.take() {
        Some(mut current) if current.id == id && std::ptr::eq(current.results, results) => {
            let report = current.report.take();
            IN_CALL.set(Some(current));
            if let Some(report) = report {
                report.deliver(error.map_or(Ok(()), Err));
            }
            Ok(())
        },
        other => {
            IN_CALL.set(other);
            Err(error)
        },
    }
}

/// The queued invocation of a delivery callback's C implementation, which a
/// [`CallbackQueue`] stores inline. No Java counterpart (DoD #7): it is the
/// closure the queue would otherwise box, once per record.
pub(crate) struct DeliveryJob {
    registration: CallbackRegistration,
    /// The record's metadata handle, borrowed by the C call.
    metadata: Option<Arc<FfiValue>>,
    error: Option<Error>,
    delivery: Delivery,
}

impl DeliveryJob {
    /// Numbers a delivery that reports through the thread-local slot. The
    /// queue calls it under its lock, so the numbers follow the queue's
    /// order.
    pub(crate) fn number(&mut self) {
        if let Delivery::InCall(delivery) = &mut self.delivery
            && delivery.number.is_none()
        {
            delivery.number = Some(delivery.results.issue_delivery());
        }
    }

    /// Invokes the C implementation, boxing the error for the call and
    /// freeing it after the call returned.
    pub(crate) fn run(self) {
        let DeliveryJob { registration, metadata, error, delivery } = self;
        let handle = metadata
            .as_ref()
            .map_or(std::ptr::null(), |value| value.ptr().cast_const().cast());
        let error = error.map_or(std::ptr::null_mut(), box_error);
        match delivery {
            // SAFETY: as below.
            Delivery::Registered(callback_id) => unsafe {
                let thrown = registration.fire(handle, error, callback_id);
                if !thrown.is_null() {
                    log_thrown(thrown, None);
                }
            },
            Delivery::InCall(mut delivery) => {
                let number = *delivery.number.get_or_insert_with(|| delivery.results.issue_delivery());
                let id = delivery.results.delivery_id(number);
                // Saved and restored around the call: a callback that drains another producer's
                // queue runs that producer's deliveries inside this one.
                let outer = IN_CALL.replace(Some(InCallReport {
                    results: Arc::as_ptr(&delivery.results),
                    id,
                    report: delivery.report.take(),
                }));
                // SAFETY: as below.
                let thrown = unsafe { registration.fire(handle, error, id) };
                if !thrown.is_null() {
                    // SAFETY: `thrown` is the owned error a synchronous implementation stored,
                    // used only here, as `log_thrown` requires.
                    unsafe { log_thrown(thrown, None) };
                }
                delivery.report = IN_CALL.replace(outer).and_then(|current| current.report);
                drop(delivery);
            },
        }
        // SAFETY: `handle` is null or the handle of the `FfiValue` `metadata` holds, live until it
        // is dropped after `fire` returned; `error` is the `box_error` handle built above, or null,
        // owned here alone, live for `fire`, which borrows both, and freed exactly once after it
        // returned (`_destroy` is a no-op on null). `run` takes `self`, so it runs once.
        unsafe {
            drop(metadata);
            kafka_common_Error_destroy(error);
        }
    }
}

/// The sink of a delivery callback's report, which a [`CallbackResults`]
/// stores inline. No Java counterpart (DoD #7), as [`DeliveryJob`].
pub(crate) struct DeliveryReport {
    metadata: Option<Arc<FfiValue>>,
    error: Option<Error>,
    completion: KafkaFutureImpl<Arc<FfiValue>>,
}

impl DeliveryReport {
    /// A reported error is Java's `onCompletion` throwing, logged as
    /// `ProducerBatch.completeFutureAndFireCallbacks` logs it
    /// (`ProducerBatch#completeFutureAndFireCallbacks`) and then dropped;
    /// either way `completion` then completes with the record's own outcome,
    /// its `error` when it failed. A sink drained by the producer's
    /// `_destroy` completes it the same way.
    pub(crate) fn deliver(self, reported: Result<(), Error>) {
        let DeliveryReport { metadata, error, completion } = self;
        if let Err(thrown) = reported {
            match metadata.as_ref().map(|value| {
                // SAFETY: the value is a `shared_record_metadata_with_opaque` handle, live while `metadata`
                // holds it, which outlasts the borrow.
                unsafe { record_metadata_ref(value.ptr().cast_const().cast(), "metadata") }
            }) {
                Some(metadata) => log::error!(
                    "Error executing user-provided callback on message for topic-partition '{}-{}': {}",
                    metadata.topic(),
                    metadata.partition(),
                    thrown
                ),
                None => log::error!("Error executing user-provided callback on message: {thrown}"),
            }
        }
        match (metadata, error) {
            (_, Some(error)) => completion.complete_with_error(error),
            (Some(metadata), None) => completion.complete(metadata),
            // The producer always delivers one of the two.
            (None, None) => completion.complete_with_error(Error::local_illegal_state(
                "the record completed with neither metadata nor error",
            )),
        };
    }
}

/// Takes the registration a handle holds, freeing an asynchronous handle,
/// which is consumed; a synchronous one stays the caller's.
///
/// # Safety
///
/// `self_` must be null or a live handle; an asynchronous one is not used
/// again by the caller.
pub(crate) unsafe fn take_callback(self_: *mut kafka_producer_Callback_t) -> CallbackRegistration {
    // SAFETY: Per this function's `# Safety`, `self_` is null or a live handle, i.e. the
    // `Box::into_raw` of a `CallbackHandle` made by one of the two constructors.
    let handle: &CallbackHandle = unsafe { require_ref(self_.cast_const(), "self_") };
    let registration = handle.registration;
    if !registration.is_sync() {
        // SAFETY: an asynchronous handle, which per this function's `# Safety` the caller does
        // not use again, so `Box::from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut CallbackHandle) });
    }
    registration
}

/// Registers a synchronous C implementation of `Callback`: the callback is
/// complete when `on_completion` returns, as Java's `onCompletion` is.
///
/// # Parameters
///
/// - `on_completion` - `onCompletion`
///
/// # Returns
///
/// The callback handle.
///
/// # Safety
///
/// The handle is not consumed by a `send`: as one Java `Callback` object may
/// be passed to many sends, one handle serves every record, each telling its
/// own context through `kafka_producer_ProducerRecord__set_opaque` and
/// `kafka_producer_RecordMetadata__opaque`.
///
/// The caller owns `self_` and keeps it alive until the callback fired for
/// every record sent with the handle. The handle is the caller's, freed with
/// [`kafka_producer_Callback_destroy`]; it may be destroyed while records
/// sent with it are in flight, as they keep `self_` and `on_completion`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_producer_Callback_new(
    self_: *mut c_void,
    on_completion: kafka_producer_Callback_on_completion_fn_t,
) -> *mut kafka_producer_Callback_t {
    let on_completion = OnCompletion::Sync(require_fn(on_completion, "on_completion"));
    let registration = CallbackRegistration { self_: SendPtr(self_), on_completion };
    Box::into_raw(Box::new(CallbackHandle { registration, delivery: None })) as *mut kafka_producer_Callback_t
}

/// Registers an asynchronous C implementation of `Callback`, for a caller
/// that runs the producer's callback queue: `on_completion` is queued when the
/// record is acknowledged or fails, exactly once, with a `callback_id`. It
/// runs on the thread calling `kafka_producer_Producer__execute_callbacks`,
/// or a blocking call that runs the queue, and is complete when it reports
/// through `kafka_producer_Producer__set_callback_result`, inside the call or
/// later.
///
/// A blocking `flush`, `close`, `commit_transaction` or `abort_transaction`
/// waits for the reports of the records it covers, and their `_cb` twins
/// complete after them. While it waits, a blocking one runs the queued
/// callbacks on its calling thread, as
/// `kafka_producer_Producer__execute_callbacks` does, so a caller pumping the
/// callbacks on that one thread is not left waiting for itself. When such a
/// call is cancelled, the callbacks that have not reported still fire later,
/// through `kafka_producer_Producer__execute_callbacks`. Run through
/// [`kafka_producer_Callback_on_completion`], no producer is involved: the
/// report's `producer` argument is not read, so it may be any producer or
/// `NULL`, and a reported error is freed.
///
/// WARNING: an error the callback reports is always logged and fails nothing,
/// also for a record that fails inside its `send` and for a record a
/// `MockProducer` completes. Java calls `onCompletion` there with no `try`,
/// so what it throws leaves the `send`, or the mock's completing call, and
/// the mock never completes the record's future. Here the callback is queued
/// and runs once that completion is over, so its error has no call to leave,
/// and the record's future completes with the record's own outcome. A
/// synchronous callback (`kafka_producer_Callback_new`) does as Java.
///
/// # Parameters
///
/// - `on_completion` - `onCompletion`
///
/// # Returns
///
/// The callback handle.
///
/// # Safety
///
/// The caller owns `self_` and keeps it alive until the callback fired. The
/// handle is owned until a function consumes it — a `send` taking a callback,
/// or [`kafka_producer_Callback_on_completion`] and its `_cb` twin, whatever
/// their outcome — and is freed with [`kafka_producer_Callback_destroy`] only
/// when none did.
#[ffi_guard]
#[unsafe(no_mangle)]
pub extern "C" fn kafka_producer_Callback_new_async(
    self_: *mut c_void,
    on_completion: kafka_producer_Callback_on_completion_async_fn_t,
) -> *mut kafka_producer_Callback_t {
    let on_completion = OnCompletion::Async(require_fn(on_completion, "on_completion"));
    let registration = CallbackRegistration { self_: SendPtr(self_), on_completion };
    Box::into_raw(Box::new(CallbackHandle { registration, delivery: None })) as *mut kafka_producer_Callback_t
}

/// A callback method the user can implement to provide asynchronous handling of
/// request completion. This method will be called when the record sent to the server
/// has been acknowledged. When `error` is not `NULL` in the callback, metadata will
/// contain the special -1 value for all fields. If topicPartition cannot be chosen,
/// a -1 value will be assigned.
///
/// # Parameters
///
/// - `metadata` - The metadata for the record that was sent (i.e. the partition and offset). An
///   empty metadata with -1 value for all fields will be returned if an error occurred.
/// - `error` - The error thrown during processing of this record. `NULL` if no error occurred.
///
/// # Translation notes
///
/// Invokes the C implementation on the calling thread and returns once it
/// finished: when a synchronous one returned, when an asynchronous one
/// reported. No producer is involved, and a failure it reports is dropped.
///
/// # Safety
///
/// `self_` must be a live handle: one from `kafka_producer_Callback_new`
/// stays the caller's, freed with `kafka_producer_Callback_destroy`; an
/// asynchronous one, which only the bindings header declares, is consumed, as
/// its callback fires once. `metadata` and `error` null or live
/// handles, borrowed for the call.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Callback_on_completion(
    self_: *mut kafka_producer_Callback_t,
    metadata: *const kafka_producer_RecordMetadata_t,
    error: *const kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, an asynchronous one not
    // used again, as `take_callback` requires.
    let registration = unsafe { take_callback(self_) };
    if registration.is_sync() {
        // SAFETY: Per this function's `# Safety`, `metadata` and `error` are null or live handles,
        // as `fire` requires. A synchronous implementation is complete when it returns.
        let thrown = unsafe { registration.fire(metadata, error, 0) };
        // `onCompletion` is void in Java and no producer is here to log a failure: what the
        // implementation stored is dropped, as an asynchronous one's reported failure is below.
        // SAFETY: `thrown` is null or the owned error `fire` returned, consumed here.
        drop(unsafe { take_error(thrown) });
        return;
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let callback_id = INVOKER_RESULTS.register(void_sink(move |result| {
        let _ = tx.send(result);
    }));
    // SAFETY: Per this function's `# Safety`, `metadata` and `error` are null or live handles, as
    // `fire` requires. An asynchronous implementation stores nothing: it reports.
    let _ = unsafe { registration.fire(metadata, error, callback_id) };
    // `onCompletion` is void in Java: the report only marks completion.
    let _ = rx.recv();
}

/// Completion of [`kafka_producer_Callback_on_completion_cb`]:
/// `onCompletion` is void, so only `opaque` is passed.
pub type kafka_producer_Callback_on_completion_cb_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

/// Non-blocking `kafka_producer_Callback_on_completion`.
///
/// # Parameters
///
/// - `metadata` - The metadata for the record that was sent (i.e. the partition and offset). An
///   empty metadata with -1 value for all fields will be returned if an error occurred.
/// - `error` - The error thrown during processing of this record. `NULL` if no error occurred.
/// - `cb` - the completion, fired when the method reports
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// None: `cb` receives only `opaque`; a failure the method reports, or a caught Rust
/// panic, is dropped.
///
/// # Translation notes
///
/// The method runs on the calling thread. A standalone callback has no callbacks
/// vector to queue on, so `cb` runs on the reporting thread.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: The guard runs this only when the body did not return. The body hands `cb` over only
    // as its last step, to the sink it registers right before calling the C method; nothing after
    // that can panic, as the C method cannot unwind into Rust. So `cb` has not fired for this
    // `opaque`, as `deliver_panic_opaque` requires; `run_inline` fires it on this thread.
    unsafe { deliver_panic_opaque(run_inline, cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Callback_on_completion_cb(
    self_: *mut kafka_producer_Callback_t,
    metadata: *const kafka_producer_RecordMetadata_t,
    error: *const kafka_common_Error_t,
    cb: kafka_producer_Callback_on_completion_cb_t,
    opaque: *mut c_void,
) {
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, an asynchronous one not
    // used again, as `take_callback` requires.
    let registration = unsafe { take_callback(self_) };
    if registration.is_sync() {
        // SAFETY: Per this function's `# Safety`, `metadata` and `error` are null or live handles,
        // as `fire` requires; a synchronous implementation is complete when it returns, so `cb`,
        // with `opaque` the caller's valid completion, fires here, once.
        return unsafe {
            // What the implementation stored is dropped, as a reported failure is.
            drop(take_error(registration.fire(metadata, error, 0)));
            cb(opaque)
        };
    }
    let opaque = SendPtr(opaque);
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    // SAFETY: `cb` and `opaque` are the pair the C caller passed to this function, per its
    // `# Safety` a valid completion; `cb` fires only from this sink, which `INVOKER_RESULTS` holds
    // under a fresh id and runs at most once, as a `FnOnce`, when the report for that id arrives.
    let callback_id = INVOKER_RESULTS.register(void_sink(move |_| unsafe { cb(opaque.get()) }));
    // SAFETY: Per this function's `# Safety`, `metadata` and `error` are null or live handles, as
    // `fire` requires. An asynchronous implementation stores nothing: it reports.
    let _ = unsafe { registration.fire(metadata, error, callback_id) };
}

/// Frees a handle no function consumed (a synchronous one is never consumed);
/// null is a no-op.
///
/// # Safety
///
/// `self_` must be null or a handle neither destroyed nor consumed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Callback_destroy(self_: *mut kafka_producer_Callback_t) {
    if !self_.is_null() {
        // SAFETY: `self_` is non-null (checked above) and, per this function's `# Safety`, a handle
        // neither destroyed nor consumed, i.e. the `Box::into_raw` of `kafka_producer_Callback_new` or
        // `kafka_producer_Callback_new_async` that no `take_callback` reclaimed (it never reclaims a
        // synchronous one), so `Box::from_raw` reclaims it exactly once.
        drop(unsafe { Box::from_raw(self_ as *mut CallbackHandle) });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::common::KafkaFuture;
    use crate::common::TopicPartition;
    use crate::ffi::callback_result::Scope;
    use crate::ffi::common::fail_point;
    use crate::ffi::common::panic_probe::{Probe, on_opaque};
    use crate::ffi::common::{error_ref, kafka_common_Error_message};
    use crate::ffi::producer::kafka_producer_Producer__set_callback_result;
    use crate::ffi::producer::record_metadata::{
        box_record_metadata, kafka_producer_RecordMetadata_destroy, kafka_producer_RecordMetadata_offset,
    };
    use crate::ffi::util::c_str_to_string;

    /// Each invocation's offset (-1 without metadata), error message and id.
    #[derive(Default)]
    struct Log(Mutex<Vec<(i64, Option<String>, i64)>>);

    impl Log {
        fn entries(&self) -> Vec<(i64, Option<String>)> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .map(|(offset, error, _)| (*offset, error.clone()))
                .collect()
        }

        fn last_id(&self) -> i64 {
            self.0.lock().unwrap().last().unwrap().2
        }
    }

    /// Logs the invocation; an invoker's (tagged) id is reported at once,
    /// with an error, which is allowed and ignored; a producer's is left to
    /// the test.
    unsafe extern "C" fn on_completion(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the test's `Log`, which outlives every invocation.
        let log = unsafe { &*(self_ as *const Log) };
        let offset = if metadata.is_null() {
            -1
        } else {
            // SAFETY: Test code: a non-null `metadata` is a live handle, borrowed for this call.
            unsafe { kafka_producer_RecordMetadata_offset(metadata) }
        };
        // SAFETY: Test code: a non-null `error` is a live handle, borrowed for this call; its
        // message is copied out.
        let error = (!error.is_null()).then(|| unsafe { c_str_to_string(kafka_common_Error_message(error)) });
        log.0.lock().unwrap().push((offset, error, callback_id));
        if CallbackResults::is_tagged(callback_id) {
            // SAFETY: Test code: `callback_id` is the pending id an invoker issued, so the function
            // does not read its producer view and null is fine; the error is an owned handle,
            // handed over.
            unsafe {
                kafka_producer_Producer__set_callback_result(
                    std::ptr::null(),
                    callback_id,
                    std::ptr::null_mut(),
                    box_error(Error::local_illegal_state("ignored")),
                )
            };
        }
    }

    /// The value of a completed future.
    /// The offset of the metadata handle a completed C future holds.
    fn resolved(future: KafkaFuture<Arc<FfiValue>>) -> Result<i64, Error> {
        assert!(future.is_done());
        let value = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future.get())?;
        // SAFETY: Test code: the value is a live `shared_record_metadata_with_opaque` handle, held by `value`.
        Ok(unsafe { kafka_producer_RecordMetadata_offset(value.ptr().cast_const().cast()) })
    }

    fn record_metadata(offset: i64) -> RecordMetadata {
        RecordMetadata::new(TopicPartition::new("t", 0), offset, 0, -1, -1, -1)
    }

    /// Each invocation's offset and opaque, for a synchronous implementation.
    #[derive(Default)]
    struct SyncLog(Mutex<Vec<(i64, usize)>>);

    unsafe extern "C" fn on_completion_sync(
        self_: *mut c_void,
        metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        // SAFETY: Test code: `self_` is the test's `SyncLog`, which outlives every invocation,
        // and `metadata` a live handle borrowed for this call.
        unsafe {
            let log = &*(self_ as *const SyncLog);
            let opaque = crate::ffi::producer::record_metadata::kafka_producer_RecordMetadata__opaque(metadata);
            log.0
                .lock()
                .unwrap()
                .push((kafka_producer_RecordMetadata_offset(metadata), opaque as usize));
        }
    }

    #[test]
    fn a_synchronous_handle_serves_many_records_and_each_is_done_when_its_call_returns() {
        let log = SyncLog::default();
        let gate = Arc::new(ClientGate::new());
        let target = SyncDeliveryTarget::new(Arc::clone(&gate));
        let handle = kafka_producer_Callback_new(&log as *const SyncLog as *mut c_void, Some(on_completion_sync));
        // SAFETY: Test code: `handle` is the live synchronous handle made above.
        let (first, second) =
            unsafe { (sync_callback_data(handle, 7).unwrap(), sync_callback_data(handle, 9).unwrap()) };
        // The handle may go while its records are in flight: they keep its words.
        // SAFETY: Test code: `handle` is live and not used again.
        unsafe { kafka_producer_Callback_destroy(handle) };

        // Each is called where it completes, and is done when that call returned.
        target.on_completion(first, Some(&record_metadata(1)), None);
        assert_eq!(*log.0.lock().unwrap(), vec![(1, 7)]);
        target.on_completion(second, Some(&record_metadata(2)), None);
        assert_eq!(*log.0.lock().unwrap(), vec![(1, 7), (2, 9)]);

        // Once the producer is destroyed, which releases its gate, nothing is called.
        gate.release("test_destroy", 0..0, false).expect("no callback runs");
        target.on_completion(first, Some(&record_metadata(3)), None);
        assert_eq!(log.0.lock().unwrap().len(), 2, "not called after the destroy");
    }

    /// What a callback saw of its producer's gate, for the tests below.
    struct GateProbe {
        gate: Arc<ClientGate>,
        /// Whether the thread counted as inside an I/O task callback, and the
        /// refusal of a destroy made from inside the callback.
        seen: Mutex<Vec<(bool, String)>>,
    }

    unsafe extern "C" fn probe_gate(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _out_err: *mut *mut kafka_common_Error_t,
    ) {
        // SAFETY: Test code: `self_` is the test's `GateProbe`, which outlives every invocation.
        let probe = unsafe { &*(self_ as *const GateProbe) };
        let refused = probe
            .gate
            .release("x_destroy", 0..0, false)
            .expect_err("inside the callback")
            .to_string();
        probe.seen.lock().unwrap().push((on_io_task_callback(&probe.gate), refused));
    }

    /// Called from a thread inside no call into the C API, one of the
    /// producer's own, the callback counts as running on the I/O task; called
    /// inside a call of the caller's (a record failing inside `send`), it does
    /// not. Either way a destroy from inside it, or while it runs, fails.
    #[test]
    fn a_synchronous_callback_runs_inside_the_gate_and_marks_the_io_task() {
        let gate = Arc::new(ClientGate::new());
        let probe = GateProbe { gate: Arc::clone(&gate), seen: Mutex::new(Vec::new()) };
        let target = SyncDeliveryTarget::new(Arc::clone(&gate));
        let handle = kafka_producer_Callback_new(&probe as *const GateProbe as *mut c_void, Some(probe_gate));
        // SAFETY: Test code: `handle` is the live synchronous handle made above, destroyed once.
        let data = unsafe {
            let data = sync_callback_data(handle, 0).unwrap();
            kafka_producer_Callback_destroy(handle);
            data
        };

        target.on_completion(data, Some(&record_metadata(1)), None);
        crate::ffi::client_gate::in_call("kafka_producer_Producer_send", 0, || {
            target.on_completion(data, Some(&record_metadata(2)), None);
        });
        assert!(!on_io_task_callback(&gate), "cleared once the callback returned");

        let seen = probe.seen.lock().unwrap();
        assert_eq!(seen.iter().map(|(io, _)| *io).collect::<Vec<_>>(), vec![true, false]);
        for (_, refused) in seen.iter() {
            assert!(
                refused.contains("x_destroy called from inside the client's delivery callback"),
                "{refused}"
            );
        }
        drop(seen);
        gate.release("x_destroy", 0..0, false).expect("no callback runs any more");
    }

    #[test]
    fn an_asynchronous_handle_has_no_inline_form() {
        let log = Log::default();
        let handle = kafka_producer_Callback_new_async(&log as *const Log as *mut c_void, Some(on_completion));
        // SAFETY: Test code: `handle` is the live handle made above, destroyed once.
        unsafe {
            assert!(sync_callback_data(handle, 1).is_none());
            kafka_producer_Callback_destroy(handle);
        }
    }

    #[test]
    fn invoker_runs_the_implementation_inline_and_waits_for_the_report() {
        let log = Log::default();
        // Each invocation consumes its handle, as `on_completion` takes `self: Box<Self>`.
        let handle = || kafka_producer_Callback_new_async(&log as *const Log as *mut c_void, Some(on_completion));
        let metadata = box_record_metadata(record_metadata(5));
        let error = box_error(Error::timeout("late"));
        // SAFETY: Test code: each handle comes from `kafka_producer_Callback_new_async` over the test's
        // `log`, which outlives every invocation, and is consumed by the one invocation it is
        // passed to; `metadata` and `error` are live handles until they are destroyed once at the
        // end.
        unsafe {
            kafka_producer_Callback_on_completion(handle(), metadata, std::ptr::null());
            kafka_producer_Callback_on_completion(handle(), std::ptr::null(), error);
        }
        assert_eq!(log.entries(), vec![(5, None), (-1, Some("late".to_string()))]);
        assert!(CallbackResults::is_tagged(log.last_id()), "an invoker's id is tagged");
        assert_eq!(
            // SAFETY: Test code: `error` is the live `box_error` handle above, destroyed only at
            // the end.
            unsafe { error_ref(error, "error") }.error.message(),
            "late",
            "the invoker borrows its arguments"
        );

        let fired = Mutex::new(0);
        unsafe extern "C" fn cb(opaque: *mut c_void) {
            // SAFETY: Test code: `opaque` is `&fired`, alive until the test ends.
            *unsafe { &*(opaque as *const Mutex<i32>) }.lock().unwrap() += 1;
        }
        // SAFETY: Test code: the fresh handle is consumed by the call and `metadata` is still live;
        // `cb` matches the completion type and `&fired` outlives the call, which reports inline, so
        // `cb` has fired on return.
        unsafe {
            kafka_producer_Callback_on_completion_cb(
                handle(),
                metadata,
                std::ptr::null(),
                Some(cb),
                &fired as *const _ as *mut c_void,
            );
        }
        assert_eq!(*fired.lock().unwrap(), 1);
        assert_eq!(log.entries().len(), 3);

        // SAFETY: Test code: each handle is destroyed once, the callback handle never consumed, and
        // destroying a null callback handle is a no-op.
        unsafe {
            kafka_producer_RecordMetadata_destroy(metadata);
            kafka_common_Error_destroy(error);
            kafka_producer_Callback_destroy(handle());
            kafka_producer_Callback_destroy(std::ptr::null_mut());
        }
    }

    /// A standalone callback has no callbacks vector, so a panic before
    /// `onCompletion` fires `cb` once on the calling thread, before the call
    /// returns, and the C method never runs.
    #[test]
    fn a_panicking_on_completion_cb_fires_cb_once_inline() {
        let log = Log::default();
        let handle = kafka_producer_Callback_new_async(&log as *const Log as *mut c_void, Some(on_completion));
        let probe = Probe::default();
        fail_point::arm();
        // SAFETY: Test code: `handle` is a live handle this test made, consumed by the call before
        // the fail point; null metadata and error are allowed, and the probe outlives the call.
        unsafe {
            kafka_producer_Callback_on_completion_cb(
                handle,
                std::ptr::null(),
                std::ptr::null(),
                Some(on_opaque),
                probe.as_opaque(),
            );
        }
        assert_eq!(probe.fired(), ["<no error>"]);
        assert!(log.entries().is_empty(), "onCompletion never ran");
    }

    #[test]
    fn a_queued_delivery_completes_its_future_only_once_reported() {
        let log = Log::default();
        let handle = kafka_producer_Callback_new_async(&log as *const Log as *mut c_void, Some(on_completion));
        let queue = Arc::new(CallbackQueue::new());
        let results = Arc::new(CallbackResults::new());
        // SAFETY: Test code: `handle` is live and not used again; the closures hold copies of the
        // registration, and `log` outlives the queued invocations.
        let registration = unsafe { take_callback(handle) };

        // A record that succeeds: queued, not fired inline, and its future waits for the report,
        // whose error is only logged.
        let completion = KafkaFutureImpl::new();
        let callback = registration.into_callback(Arc::clone(&queue), Arc::clone(&results), completion.clone());
        callback.on_completion(Some(&record_metadata(9)), None);
        assert!(log.entries().is_empty(), "queued, not fired inline");
        assert_eq!(queue.execute(), 1);
        assert_eq!(log.entries(), vec![(9, None)]);
        let id = log.last_id();
        assert!(!CallbackResults::is_tagged(id), "a producer's id is its own");
        assert!(!completion.is_done(), "not done before the report");
        assert!(results.complete(id, std::ptr::null_mut(), Some(Error::local_illegal_state("thrown"))));
        assert_eq!(resolved(completion.future()).unwrap(), 9);
        assert!(!results.complete(id, std::ptr::null_mut(), None), "a second report is ignored");

        // A record that fails: the future fails with the record's error, whatever the report.
        let completion = KafkaFutureImpl::new();
        let callback = registration.into_callback(Arc::clone(&queue), Arc::clone(&results), completion.clone());
        callback.on_completion(Some(&record_metadata(-1)), Some(&Error::timeout("expired")));
        assert_eq!(queue.execute(), 1);
        assert_eq!(log.entries()[1], (-1, Some("expired".to_string())));
        assert!(!completion.is_done());
        assert!(results.complete(log.last_id(), std::ptr::null_mut(), None));
        assert_eq!(resolved(completion.future()).unwrap_err().message(), "expired");

        // A closure dropped uncalled (a record rejected before the accumulator) registers nothing.
        drop(registration.into_callback(Arc::clone(&queue), Arc::clone(&results), KafkaFutureImpl::new()));
        assert!(results.drain().is_empty());
        assert_eq!(queue.execute(), 0);
    }

    /// The ids a round of deliveries is invoked with, stored without
    /// allocating.
    struct Ids {
        next: std::sync::atomic::AtomicUsize,
        ids: [std::sync::atomic::AtomicI64; 8],
    }

    unsafe extern "C" fn store_id(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the test's `Ids`, which outlives every invocation.
        let ids = unsafe { &*(self_ as *const Ids) };
        let slot = ids.next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        ids.ids[slot].store(callback_id, std::sync::atomic::Ordering::SeqCst);
    }

    /// The per-record cost of the C delivery path, from the record's
    /// completion to its report: the `FfiValue` holding the metadata handle
    /// in its own allocation, which the C callback borrows and the record's C
    /// future hands out; the sink and the queued job are stored inline. Nothing
    /// else: no task, no copy of the record (CLAUDE.md §13). A pump costs one
    /// more, its snapshot of the queue, whatever the number of records. The
    /// record's future, which the report completes, adds what completing a
    /// fresh future costs on the platform: nothing where std's locks are
    /// futexes (Linux), one allocation per lock at its first use where they
    /// are pthread-backed (macOS: the future's mutex and its `Notify`'s).
    #[test]
    fn a_delivery_allocates_its_metadata_handle_only() {
        const RECORDS: usize = 8;
        let ids = Ids { next: Default::default(), ids: Default::default() };
        let handle = kafka_producer_Callback_new_async(&ids as *const Ids as *mut c_void, Some(store_id));
        // SAFETY: Test code: `handle` is live and not used again; `ids` outlives every invocation.
        let registration = unsafe { take_callback(handle) };
        let queue = Arc::new(CallbackQueue::new());
        let results = Arc::new(CallbackResults::new());
        let metadata = record_metadata(3);
        let complete_cost = {
            let fresh = KafkaFutureImpl::new();
            let value = shared_record_metadata_with_opaque(metadata.clone(), 0);
            let _guard = crate::AllocTrackingGuard::new();
            fresh.complete(value);
            crate::AllocTrackingGuard::count()
        };
        let mut counts = Vec::new();
        for _ in 0..16 {
            ids.next.store(0, std::sync::atomic::Ordering::SeqCst);
            let completions: Vec<KafkaFutureImpl<Arc<FfiValue>>> =
                (0..RECORDS).map(|_| KafkaFutureImpl::new()).collect();
            let mut callbacks: Vec<Box<dyn Callback>> = completions
                .iter()
                .map(|completion| {
                    registration.into_callback(Arc::clone(&queue), Arc::clone(&results), completion.clone())
                })
                .collect();
            let count = {
                let _guard = crate::AllocTrackingGuard::new();
                for callback in callbacks.drain(..) {
                    callback.on_completion(Some(&metadata), None);
                }
                assert_eq!(queue.execute(), RECORDS as i32);
                for id in &ids.ids {
                    let id = id.load(std::sync::atomic::Ordering::SeqCst);
                    assert!(results.complete(id, std::ptr::null_mut(), None));
                }
                crate::AllocTrackingGuard::count()
            };
            assert!(completions.iter().all(KafkaFutureImpl::is_done));
            counts.push(count);
        }
        // The first round grows the registry's slab and the queue's buffer.
        assert!(
            counts[1..].iter().all(|&count| count == (1 + complete_cost) * RECORDS + 1),
            "{counts:?}, completing a future costs {complete_cost}"
        );
    }

    /// How [`report_during_call`] reports the delivery it is invoked for.
    #[derive(Clone, Copy, PartialEq)]
    enum Report {
        /// Twice through the thread-local slot, the second time ignored.
        InCall,
        /// Through the registry, as a report from another thread arrives.
        Registry,
        /// Not during the call.
        Later,
    }

    struct Reporter {
        results: Arc<CallbackResults>,
        report: Report,
        id: std::sync::atomic::AtomicI64,
        /// Whether the first report during the call was taken.
        taken: std::sync::atomic::AtomicBool,
    }

    unsafe extern "C" fn report_during_call(
        self_: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        callback_id: i64,
    ) {
        // SAFETY: Test code: `self_` is the test's `Reporter`, which outlives every invocation.
        let reporter = unsafe { &*(self_ as *const Reporter) };
        reporter.id.store(callback_id, std::sync::atomic::Ordering::SeqCst);
        let results = Arc::as_ptr(&reporter.results);
        let taken = match reporter.report {
            Report::InCall => {
                let first = report_in_call(results, callback_id, Some(Error::local_illegal_state("thrown")));
                assert!(
                    report_in_call(results, callback_id, None).is_ok(),
                    "a second report during the call is ignored"
                );
                assert!(
                    matches!(report_in_call(std::ptr::null(), callback_id, None), Err(None)),
                    "another producer's report goes to its registry"
                );
                first.is_ok()
            },
            Report::Registry => reporter.results.complete(callback_id, std::ptr::null_mut(), None),
            Report::Later => false,
        };
        reporter.taken.store(taken, std::sync::atomic::Ordering::SeqCst);
    }

    /// Queues one delivery of `metadata` reported as `report`, returning its
    /// queue, its future and its reporter.
    fn queued_delivery(report: Report) -> (Arc<CallbackQueue>, KafkaFutureImpl<Arc<FfiValue>>, Box<Reporter>) {
        let reporter = Box::new(Reporter {
            results: Arc::new(CallbackResults::new()),
            report,
            id: Default::default(),
            taken: Default::default(),
        });
        let handle =
            kafka_producer_Callback_new_async(&*reporter as *const Reporter as *mut c_void, Some(report_during_call));
        // SAFETY: Test code: `handle` is live and not used again; the boxed `reporter` outlives
        // every invocation.
        let registration = unsafe { take_callback(handle) };
        let queue = Arc::new(CallbackQueue::new());
        let completion = KafkaFutureImpl::new();
        registration
            .into_callback(Arc::clone(&queue), Arc::clone(&reporter.results), completion.clone())
            .on_completion(Some(&record_metadata(4)), None);
        (queue, completion, reporter)
    }

    #[test]
    fn a_report_during_the_call_completes_the_future_without_registering() {
        let (queue, completion, reporter) = queued_delivery(Report::InCall);
        let mark = reporter.results.mark();
        assert!(
            !reporter.results.reported_before_in(mark, Scope::All),
            "a queued delivery is awaited"
        );
        assert_eq!(queue.execute(), 1);
        assert!(reporter.taken.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(resolved(completion.future()).unwrap(), 4, "a reported error is only logged");
        assert!(reporter.results.reported_before_in(mark, Scope::All));
        assert!(reporter.results.drain().is_empty(), "nothing was registered");
        let id = reporter.id.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            !reporter.results.complete(id, std::ptr::null_mut(), None),
            "a report after it is stale"
        );
    }

    #[test]
    fn a_report_through_the_registry_during_the_call_is_delivered_after_it() {
        let (queue, completion, reporter) = queued_delivery(Report::Registry);
        let mark = reporter.results.mark();
        assert_eq!(queue.execute(), 1);
        assert!(reporter.taken.load(std::sync::atomic::Ordering::SeqCst), "the report was kept");
        assert_eq!(resolved(completion.future()).unwrap(), 4);
        assert!(reporter.results.reported_before_in(mark, Scope::All));
        assert!(reporter.results.drain().is_empty());
        let id = reporter.id.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            !reporter.results.complete(id, std::ptr::null_mut(), None),
            "a second report is ignored"
        );
    }

    #[test]
    fn a_delivery_not_reported_during_the_call_is_registered_and_awaited() {
        let (queue, completion, reporter) = queued_delivery(Report::Later);
        let mark = reporter.results.mark();
        assert_eq!(queue.execute(), 1);
        assert!(!completion.is_done(), "not done before the report");
        assert!(
            !reporter.results.reported_before_in(mark, Scope::All),
            "its registration is awaited"
        );
        assert!(!reporter.results.reported_before_in(mark, Scope::Deferred));
        let later = reporter.results.mark();
        assert!(
            !reporter.results.reported_before_in(later, Scope::All),
            "a later mark covers it too"
        );
        let id = reporter.id.load(std::sync::atomic::Ordering::SeqCst);
        assert!(reporter.results.complete(id, std::ptr::null_mut(), None));
        assert_eq!(resolved(completion.future()).unwrap(), 4);
        assert!(reporter.results.reported_before_in(mark, Scope::All));
        assert!(
            !reporter.results.complete(id, std::ptr::null_mut(), None),
            "a second report is ignored"
        );
    }

    #[test]
    fn a_delivery_whose_queue_is_released_unrun_completes_on_the_registry_release() {
        let (queue, completion, reporter) = queued_delivery(Report::Later);
        let mark = reporter.results.mark();
        queue.release();
        assert_eq!(reporter.id.load(std::sync::atomic::Ordering::SeqCst), 0, "never invoked");
        assert!(!completion.is_done(), "registered, awaiting the registry's release");
        assert!(!reporter.results.reported_before_in(mark, Scope::All));
        reporter.results.release();
        assert_eq!(resolved(completion.future()).unwrap(), 4, "released as reported");
        assert!(reporter.results.reported_before_in(mark, Scope::All));
    }
}
