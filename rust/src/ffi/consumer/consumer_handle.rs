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

//! C bindings for the consumer's reentrancy handle
//! ([`ConsumerHandle`], Rust-only; consumer-threading.md §31, §41).
//!
//! A Java listener calls the consumer back by capturing the `consumer`
//! variable; the Rust listener trait takes only `&self`, so a listener
//! captures a `ConsumerHandle` instead. Its C view is obtained with
//! `kafka_consumer_Consumer_handle`, owned by the caller and independent of
//! the consumer's single-owner flag: it is usable while an operation is in
//! flight, which is exactly when a listener runs.
//!
//! The handle has its own guard in place of the flag: an async operation on
//! a `KafkaConsumer` handle is admitted only while the consumer is running a
//! callback (a `ConsumerRebalanceListener` method or an
//! `OffsetCommitCallback`), and otherwise stores the
//! `LOCAL_CONCURRENT_MODIFICATION` error Java's `acquire()` throws, before
//! anything is submitted. That is the Java rule: the thread inside the
//! consumer may call back in, no other thread may; `current_lag`, which waits
//! for the consumer's background task as Java's `CurrentLagEvent` does, is one
//! of these operations. `wakeup` and the sync reads (`assignment`, `paused`,
//! `group_metadata`, `metrics`) are callable from any thread at any time. A `MockConsumer`
//! handle is not gated, as Java's `MockConsumer` has no `acquire()`.
//!
//! # Threads
//!
//! A blocking handle operation may be called from inside a listener that a
//! blocking consumer operation invoked on the calling thread, i.e. from a
//! thread already inside the runtime's `block_on`; a nested `block_on`
//! there is forbidden by tokio. So every blocking handle operation spawns
//! its future as a task of the consumer and waits for the result on a
//! channel, whichever thread it is
//! called from; a panic on that task is returned as the operation's error,
//! as the header's panic contract states. A `_cb` handle operation
//! queues its completion on the consumer's callbacks vector like every
//! other `_cb`. The handle holds the consumer weakly: once the consumer is
//! destroyed its operations fail with `LocalIllegalState`, and a `_cb`
//! called then fires `cb` inline with that error (there is no vector left
//! to queue on). A commit callback that a blocking handle operation runs on
//! the calling thread runs inside a call on the consumer: the consumer's
//! `_destroy` called there fails as a type precondition and leaves the
//! consumer as it was, as from inside any other call or callback of it.

#![expect(non_camel_case_types)]

use crate::ffi::precondition::{fail, require_fn, require_ref, require_str};
use std::ffi::{c_char, c_void};
use std::future::Future;
use std::sync::{Arc, Weak};

use crate::common::Error;
use crate::consumer::ConsumerHandle;
use crate::ffi::callback_queue::{CallbackJob, SendPtr};
use crate::ffi::cancellation_token::{Cancellation, kafka_CancellationToken_t, register};
use crate::ffi::common::partition_info::partition_info_list;
use crate::ffi::common::topic_partition::{
    kafka_common_TopicPartition_t, list_topic_partitions, map_topic_partition_i64, sorted_topic_partition_list,
    topic_partition_i64_map, topic_partition_ref,
};
use crate::ffi::common::{
    box_error, catch_task_panic, deliver_panic, deliver_panic_i64, deliver_panic_optional_i64, deliver_panic_value,
    kafka_common_Error_t,
};
use crate::ffi::common::{deliver_unit, deliver_value};
use crate::ffi::consumer::consumer_group_metadata::{box_group_metadata, kafka_consumer_ConsumerGroupMetadata_t};
use crate::ffi::consumer::offset_and_metadata::{
    kafka_consumer_OffsetAndMetadata_t, map_offset_and_metadata, nullable_offset_and_metadata_map,
    offset_and_metadata_ref,
};
use crate::ffi::consumer::offset_and_timestamp::offset_and_timestamp_map;
use crate::ffi::consumer::offset_commit_callback::{commit_callback_adapter, kafka_consumer_OffsetCommitCallback_t};
use crate::ffi::consumer::{
    Client, INVOKE_ROUTE, InvokeRoute, deliver_i64, deliver_optional_i64, deliver_ptr, deliver_void, ms, present_lag,
    topic_partition_info_map,
};
use crate::ffi::ffi_guard;
use crate::ffi::util::{kafka_List_t, kafka_Map_t};

/// Opaque handle to a [`ConsumerHandle`].
// Rust-only: a listener reenters the consumer through it (consumer-threading.md §31, §41), as a Java listener captures the consumer
#[doc(alias = "rust-only")]
#[repr(C)]
pub struct kafka_consumer_ConsumerHandle_t {
    _private: [u8; 0],
}

/// What a handle points at.
struct HandleInner {
    handle: ConsumerHandle,
    /// Weak, so a leftover handle never keeps the consumer alive past the
    /// class handle's destroy.
    client: Weak<Client>,
}

/// A new handle on `client`'s consumer, owned by the caller.
pub(crate) fn box_consumer_handle(client: &Arc<Client>) -> *mut kafka_consumer_ConsumerHandle_t {
    Box::into_raw(Box::new(HandleInner {
        handle: client.handle().clone(),
        client: Arc::downgrade(client),
    })) as *mut kafka_consumer_ConsumerHandle_t
}

/// What a handle points at.
///
/// # Safety
///
/// `self_` must be a live handle, i.e. one from `box_consumer_handle` not yet
/// destroyed, kept alive for `'a`.
unsafe fn inner<'a>(self_: *const kafka_consumer_ConsumerHandle_t, param: &'static str) -> &'a HandleInner {
    // SAFETY: Per this function's `# Safety`, `self_` is a `Box<HandleInner>` from
    // `box_consumer_handle`, the only constructor, kept alive for `'a`; nothing takes a `&mut` to
    // it but `kafka_consumer_ConsumerHandle_destroy`, which no other call may overlap, so the
    // shared reference is valid for `'a`.
    unsafe { require_ref::<_, HandleInner>(self_, param) }
}

fn destroyed() -> Error {
    Error::local_illegal_state("consumer destroyed")
}

impl HandleInner {
    /// The consumer, until its class handle is destroyed: what the destroy
    /// leaves running still holds it, but no callback of it can run any more.
    fn client(&self) -> Option<Arc<Client>> {
        self.client.upgrade().filter(|client| !client.delivery().is_released())
    }

    /// Drives `future` as a tracked task of the consumer and waits for it
    /// (see the module docs for why not `block_on`). A panic inside
    /// `future` is returned as the
    /// [`panic_error`](crate::ffi::common::panic_error) of `fn_name`, the
    /// entry point; the consumer being destroyed before the task finishes
    /// is reported as `LocalIllegalState`.
    fn run_blocking<T, F>(&self, fn_name: &'static str, cancellation: Cancellation, future: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Error>> + Send + 'static,
    {
        let Some(client) = self.client() else {
            return Err(destroyed());
        };
        // The commit callbacks this call runs below are the consumer's: its `_destroy` fails inside
        // them, as inside any other call on the consumer.
        crate::ffi::client_gate::mark_call_on(client.delivery.queue.gate());
        // The fail point is taken on the calling thread and fired inside the
        // task, so a test can make the task itself panic.
        #[cfg(test)]
        let future = {
            let armed = crate::ffi::common::fail_point::take();
            async move {
                crate::ffi::common::fail_point::hit_if(armed);
                future.await
            }
        };
        let (tx, rx) = std::sync::mpsc::channel::<Wait<T>>();
        // The interface methods the operation triggers (the commit callbacks
        // a handle commit drains) come back here and run on this thread, as
        // Java runs them nested inside the call (see `InvokeRoute`).
        let route = {
            let tx = tx.clone();
            InvokeRoute::Caller(Arc::new(move |job: CallbackJob| {
                // The waiter leaves only after `Done`, which this task sends
                // after its last job; run the job here should it be gone.
                if let Err(std::sync::mpsc::SendError(Wait::Job(job))) = tx.send(Wait::Job(job)) {
                    job();
                }
            }))
        };
        client.spawn(async move {
            // A cancellation stops the operation at its interrupt points, as for the consumer's
            // own blocking functions (`ffi::consumer::run`), and this wait ends with its error.
            let result = INVOKE_ROUTE
                .scope(route, catch_task_panic(fn_name, cancellation.run(future)))
                .await;
            let _ = tx.send(Wait::Done(result));
        });
        // Not kept alive while waiting: the handle holds the consumer weakly.
        drop(client);
        loop {
            match rx.recv() {
                Ok(Wait::Job(job)) => job(),
                Ok(Wait::Done(result)) => return result,
                Err(_) => return Err(destroyed()),
            }
        }
    }

    /// Drives `future` as a tracked task of the consumer and hands its
    /// result to `deliver`, which queues the completion; `fallback` fires
    /// the completion inline when the consumer is gone. A panic inside
    /// `future` is delivered as the
    /// [`panic_error`](crate::ffi::common::panic_error) of `fn_name`, the
    /// entry point.
    fn run_cb<T, F, D, B>(&self, fn_name: &'static str, cancellation: Cancellation, future: F, deliver: D, fallback: B)
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Error>> + Send + 'static,
        D: FnOnce(&Client, Result<T, Error>) + Send + 'static,
        B: FnOnce(Error),
    {
        #[cfg(test)]
        crate::ffi::common::fail_point::hit();
        match self.client() {
            Some(client) => {
                let client2 = Arc::clone(&client);
                client.spawn(async move {
                    // The interface methods the operation triggers are queued
                    // with its completion (see `InvokeRoute`).
                    let result = INVOKE_ROUTE
                        .scope(InvokeRoute::Queue, catch_task_panic(fn_name, cancellation.run(future)))
                        .await;
                    deliver(&client2, result);
                });
            },
            None => fallback(destroyed()),
        }
    }
}

/// What the task of a blocking handle operation sends the waiting thread.
enum Wait<T> {
    /// An interface method the operation triggered, to run on that thread.
    Job(CallbackJob),
    /// The operation's result.
    Done(Result<T, Error>),
}

/// Where the guard of a `_cb` entry point delivers a caught panic: the
/// consumer's callbacks vector, or the calling thread once the consumer is
/// destroyed or `self_` is NULL, as [`HandleInner::run_cb`] delivers every
/// completion (see [`deliver_panic`]).
///
/// # Safety
///
/// `self_` must be NULL or a live handle.
unsafe fn completion_sink(self_: *const kafka_consumer_ConsumerHandle_t) -> impl FnOnce(CallbackJob) {
    let client = if self_.is_null() {
        None
    } else {
        // SAFETY: Per this function's `# Safety`, a non-NULL `self_` is a live handle, alive for
        // this expression, the only use of the reference, as `inner` requires; the sink keeps the
        // upgraded `Arc`, if any, not the reference.
        unsafe { inner(self_, "self_") }.client()
    };
    move |job| match client {
        Some(client) => client.delivery.queue.push(job),
        None => job(),
    }
}

/// `seek(TopicPartition partition, long offset)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_seek_with_offset`
/// - `offset` - as for `kafka_consumer_Consumer_seek_with_offset`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_with_offset`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_with_offset(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    offset: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_seek_with_offset", cancellation, async move {
                h.seek_with_offset(partition, offset).await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_seek_with_offset_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_seek_with_offset`
/// - `offset` - as for `kafka_consumer_Consumer_seek_with_offset`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_seek_with_offset_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_with_offset`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_with_offset_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    offset: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_seek_with_offset_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_seek_with_offset_cb",
        cancellation,
        async move { h.seek_with_offset(partition, offset).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `seek(TopicPartition partition, OffsetAndMetadata offsetAndMetadata)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_seek_with_offset_and_metadata`
/// - `offset_and_metadata` - as for `kafka_consumer_Consumer_seek_with_offset_and_metadata`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_with_offset_and_metadata`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    offset_and_metadata: *const kafka_consumer_OffsetAndMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `offset_and_metadata` is a valid offset-and-metadata
    // handle, alive for this expression, as `offset_and_metadata_ref` requires; the value is
    // cloned.
    let offset_and_metadata = unsafe { offset_and_metadata_ref(offset_and_metadata, "offset_and_metadata") }.clone();
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata",
                cancellation,
                async move { h.seek_with_offset_and_metadata(partition, offset_and_metadata).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_seek_with_offset_and_metadata`
/// - `offset_and_metadata` - as for `kafka_consumer_Consumer_seek_with_offset_and_metadata`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_with_offset_and_metadata`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    offset_and_metadata: *const kafka_consumer_OffsetAndMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `offset_and_metadata` is a valid offset-and-metadata
    // handle, alive for this expression, as `offset_and_metadata_ref` requires; the value is
    // cloned.
    let offset_and_metadata = unsafe { offset_and_metadata_ref(offset_and_metadata, "offset_and_metadata") }.clone();
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_seek_with_offset_and_metadata_cb",
        cancellation,
        async move { h.seek_with_offset_and_metadata(partition, offset_and_metadata).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `seekToBeginning(Collection<TopicPartition>)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_seek_to_beginning`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_to_beginning`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Partitions collection cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_to_beginning(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_seek_to_beginning", cancellation, async move {
                h.seek_to_beginning(&partitions).await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_seek_to_beginning_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_seek_to_beginning`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_seek_to_beginning_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_to_beginning`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_to_beginning_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_seek_to_beginning_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_seek_to_beginning_cb",
        cancellation,
        async move { h.seek_to_beginning(&partitions).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `seekToEnd(Collection<TopicPartition>)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_seek_to_end`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_to_end`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Partitions collection cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_to_end(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_seek_to_end", cancellation, async move {
                h.seek_to_end(&partitions).await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_seek_to_end_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_seek_to_end`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_seek_to_end_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_seek_to_end`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_seek_to_end_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_seek_to_end_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_seek_to_end_cb",
        cancellation,
        async move { h.seek_to_end(&partitions).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `pause(Collection<TopicPartition>)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_pause`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_pause`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("The partitions to pause must be nonnull") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_pause(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to pause must be nonnull"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_pause", cancellation, async move {
                h.pause(&partitions).await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_pause_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_pause`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_pause_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_pause`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_pause_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_pause_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to pause must be nonnull"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_pause_cb",
        cancellation,
        async move { h.pause(&partitions).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `resume(Collection<TopicPartition>)`.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_resume`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_resume`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("The partitions to resume must be nonnull") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_resume(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to resume must be nonnull"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_resume", cancellation, async move {
                h.resume(&partitions).await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_resume_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_resume`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_resume_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_resume`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_resume_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_resume_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to resume must be nonnull"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_resume_cb",
        cancellation,
        async move { h.resume(&partitions).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `position(TopicPartition partition)`.
///
/// Blocking; callable from inside a listener. The value is returned; on failure
/// the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_position`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_position`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_position`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_position(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i64 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_position", cancellation, async move {
        h.position(&partition).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result
    // to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |v| v) }
}

/// The completion of the `_cb` twin: `value` on success, `-1` beside
/// an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_position_cb_t =
    Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_position`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_position_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_position`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_i64` requires.
    unsafe { deliver_panic_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_position_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_position_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_position_cb",
        cancellation,
        async move { h.position(&partition).await },
        move |client, result| deliver_i64(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(-1, box_error(error), opaque.get()) },
    )
}

/// `position(TopicPartition partition, Duration timeout)`: `timeout` in
/// milliseconds (negative fails as Java's `IllegalArgumentException`).
///
/// Blocking; callable from inside a listener. The value is returned; on failure
/// the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_position_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_position_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_position_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_position_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_position_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i64 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_position_with_timeout",
        cancellation,
        async move { h.position_with_timeout(&partition, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to
    // write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |v| v) }
}

/// The completion of the `_cb` twin: `value` on success, `-1` beside
/// an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_position_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - as for `kafka_consumer_Consumer_position_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_position_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_position_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_position_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_i64` requires.
    unsafe { deliver_panic_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_position_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partition: *const kafka_common_TopicPartition_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_position_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_position_with_timeout_cb",
        cancellation,
        async move { h.position_with_timeout(&partition, ms(timeout)?).await },
        move |client, result| deliver_i64(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(-1, box_error(error), opaque.get()) },
    )
}

/// `committed(Set<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_committed`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_committed`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_committed`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_committed(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_committed", cancellation, async move {
        h.committed(&partitions).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| nullable_offset_and_metadata_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_committed_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_committed`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_committed_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_committed`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_committed_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_committed_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_committed_cb",
        cancellation,
        async move { h.committed(&partitions).await },
        move |client, result| {
            deliver_ptr(client, cb, opaque, result, move |offsets| {
                nullable_offset_and_metadata_map(&offsets)
            })
        },
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `committed(Set<TopicPartition> partitions, Duration timeout)`: as
/// `kafka_consumer_ConsumerHandle_committed`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_committed_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_committed_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_committed_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_committed_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_committed_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_committed_with_timeout",
        cancellation,
        async move { h.committed_with_timeout(&partitions, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| nullable_offset_and_metadata_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_committed_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_committed_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_committed_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_committed_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_committed_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_committed_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_committed_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_committed_with_timeout_cb",
        cancellation,
        async move { h.committed_with_timeout(&partitions, ms(timeout)?).await },
        move |client, result| {
            deliver_ptr(client, cb, opaque, result, move |offsets| {
                nullable_offset_and_metadata_map(&offsets)
            })
        },
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `partitionsFor(String topic)` from inside a listener: a list of
/// `kafka_common_PartitionInfo_t *`.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `topic` - as for `kafka_consumer_Consumer_partitions_for`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_partitions_for`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_partitions_for`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and `topic` a NUL-terminated string.
/// `out_err` must be a valid slot pointing at null.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_partitions_for(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_partitions_for", cancellation, async move {
        h.partitions_for(&topic).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |infos| partition_info_list(&infos)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_partitions_for_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_List_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic` - as for `kafka_consumer_Consumer_partitions_for`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_partitions_for_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_partitions_for`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The list `cb` receives is owned by `cb`, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_partitions_for_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_partitions_for_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_partitions_for_cb",
        cancellation,
        async move { h.partitions_for(&topic).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |infos| partition_info_list(&infos)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `partitionsFor(String topic, Duration timeout)`: as
/// `kafka_consumer_ConsumerHandle_partitions_for`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `topic` - as for `kafka_consumer_Consumer_partitions_for_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_partitions_for_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_partitions_for_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_partitions_for_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle and `topic` a NUL-terminated string.
/// `out_err` must be a valid slot pointing at null.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_partitions_for_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic: *const c_char,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_partitions_for_with_timeout",
        cancellation,
        async move { h.partitions_for_with_timeout(&topic, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |infos| partition_info_list(&infos)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_partitions_for_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_List_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic` - as for `kafka_consumer_Consumer_partitions_for_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_partitions_for_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_partitions_for_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_partitions_for_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The list `cb` receives is owned by `cb`, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_partitions_for_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic: *const c_char,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_partitions_for_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_partitions_for_with_timeout_cb",
        cancellation,
        async move { h.partitions_for_with_timeout(&topic, ms(timeout)?).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |infos| partition_info_list(&infos)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `listTopics()` from inside a listener: a map of `char *` to
/// `kafka_List_t *` of `kafka_common_PartitionInfo_t *`, topics sorted.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Returns
///
/// As `kafka_consumer_Consumer_list_topics`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_list_topics`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle. `out_err` must be a valid slot pointing at
/// null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_list_topics(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_list_topics", cancellation, async move {
        h.list_topics().await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, topic_partition_info_map) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_list_topics_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_list_topics_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_list_topics`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_list_topics_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_list_topics_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_list_topics_cb",
        cancellation,
        async move { h.list_topics().await },
        move |client, result| deliver_ptr(client, cb, opaque, result, topic_partition_info_map),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `listTopics(Duration timeout)`: as
/// `kafka_consumer_ConsumerHandle_list_topics`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `timeout` - as for `kafka_consumer_Consumer_list_topics_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_list_topics_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_list_topics_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// `self_` must be a live handle. `out_err` must be a valid slot pointing at
/// null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_list_topics_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_list_topics_with_timeout",
        cancellation,
        async move { h.list_topics_with_timeout(ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, topic_partition_info_map) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_list_topics_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `timeout` - as for `kafka_consumer_Consumer_list_topics_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_list_topics_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_list_topics_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_list_topics_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_list_topics_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_list_topics_with_timeout_cb",
        cancellation,
        async move { h.list_topics_with_timeout(ms(timeout)?).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, topic_partition_info_map),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `beginningOffsets(Collection<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_beginning_offsets`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_beginning_offsets`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_beginning_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_beginning_offsets(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_beginning_offsets", cancellation, async move {
        h.beginning_offsets(&partitions).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_beginning_offsets_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_beginning_offsets`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_beginning_offsets_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_beginning_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_beginning_offsets_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_beginning_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_beginning_offsets_cb",
        cancellation,
        async move { h.beginning_offsets(&partitions).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `beginningOffsets(Collection<TopicPartition> partitions, Duration timeout)`:
/// as `kafka_consumer_ConsumerHandle_beginning_offsets`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_beginning_offsets_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_beginning_offsets_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_beginning_offsets_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_beginning_offsets_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout",
        cancellation,
        async move { h.beginning_offsets_with_timeout(&partitions, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_beginning_offsets_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_beginning_offsets_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_beginning_offsets_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_beginning_offsets_with_timeout_cb",
        cancellation,
        async move { h.beginning_offsets_with_timeout(&partitions, ms(timeout)?).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `endOffsets(Collection<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_end_offsets`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_end_offsets`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_end_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_end_offsets(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_end_offsets", cancellation, async move {
        h.end_offsets(&partitions).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_end_offsets_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_end_offsets`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_end_offsets_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_end_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_end_offsets_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_end_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_end_offsets_cb",
        cancellation,
        async move { h.end_offsets(&partitions).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `endOffsets(Collection<TopicPartition> partitions, Duration timeout)`: as
/// `kafka_consumer_ConsumerHandle_end_offsets`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_end_offsets_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_end_offsets_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_end_offsets_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_end_offsets_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_end_offsets_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_end_offsets_with_timeout",
        cancellation,
        async move { h.end_offsets_with_timeout(&partitions, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_end_offsets_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - as for `kafka_consumer_Consumer_end_offsets_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_end_offsets_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_end_offsets_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_end_offsets_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_end_offsets_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_end_offsets_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `partitions` is null or a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_end_offsets_with_timeout_cb",
        cancellation,
        async move { h.end_offsets_with_timeout(&partitions, ms(timeout)?).await },
        move |client, result| deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets)),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch)`: the
/// input maps `kafka_common_TopicPartition_t *` to `int64_t *`; the result
/// maps `kafka_common_TopicPartition_t *` to
/// `kafka_consumer_OffsetAndTimestamp_t *`, `NULL` for a partition with no
/// offset for its timestamp.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `timestamps_to_search` - as for `kafka_consumer_Consumer_offsets_for_times`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_offsets_for_times`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_offsets_for_times`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Timestamps to search cannot be null") if `timestamps_to_search` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_offsets_for_times(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timestamps_to_search: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is null or a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_offsets_for_times", cancellation, async move {
        h.offsets_for_times(timestamps_to_search).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| offset_and_timestamp_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_offsets_for_times_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`. It receives the map of the
/// blocking form, `NULL` for an unresolved partition.
///
/// # Parameters
///
/// - `timestamps_to_search` - as for `kafka_consumer_Consumer_offsets_for_times`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_offsets_for_times_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_offsets_for_times`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_offsets_for_times_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timestamps_to_search: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_offsets_for_times_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is null or a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_offsets_for_times_cb",
        cancellation,
        async move { h.offsets_for_times(timestamps_to_search).await },
        move |client, result| {
            deliver_ptr(client, cb, opaque, result, move |offsets| offset_and_timestamp_map(&offsets))
        },
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch, Duration timeout)`:
/// as `kafka_consumer_ConsumerHandle_offsets_for_times`, with `timeout` in
/// milliseconds.
///
/// Blocking; callable from inside a listener. On failure the error is stored
/// in `*out_err`.
///
/// # Parameters
///
/// - `timestamps_to_search` - as for `kafka_consumer_Consumer_offsets_for_times_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_offsets_for_times_with_timeout`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_offsets_for_times_with_timeout`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_offsets_for_times_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Panics
///
/// - `LocalNullPointerError` ("Timestamps to search cannot be null") if `timestamps_to_search` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timestamps_to_search: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is null or a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let h = inner.handle.clone();
    let result = inner.run_blocking(
        "kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout",
        cancellation,
        async move { h.offsets_for_times_with_timeout(timestamps_to_search, ms(timeout)?).await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| offset_and_timestamp_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`. It receives the map of the
/// blocking form, `NULL` for an unresolved partition.
///
/// # Parameters
///
/// - `timestamps_to_search` - as for `kafka_consumer_Consumer_offsets_for_times_with_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_offsets_for_times_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_offsets_for_times_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed;
/// - `kafka_common_Error_is_local_unsupported_operation_error` on a `MockConsumer`'s handle.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The map `cb` receives is owned by `cb`, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timestamps_to_search: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is null or a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_offsets_for_times_with_timeout_cb",
        cancellation,
        async move { h.offsets_for_times_with_timeout(timestamps_to_search, ms(timeout)?).await },
        move |client, result| {
            deliver_ptr(client, cb, opaque, result, move |offsets| offset_and_timestamp_map(&offsets))
        },
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    )
}

/// `commitSync()` from inside a listener (the canonical "flush offsets in
/// `onPartitionsRevoked`" use).
///
/// Blocking; callable from inside a listener.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_commit_sync", cancellation, async move {
                h.commit_sync().await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_sync_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_sync_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_sync_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_sync_cb",
        cancellation,
        async move { h.commit_sync().await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitSync(Duration timeout)`: as `kafka_consumer_ConsumerHandle_commit_sync`,
/// with `timeout` in milliseconds.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `timeout` - as for `kafka_consumer_Consumer_commit_sync_with_timeout`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_commit_sync_with_timeout",
                cancellation,
                async move { h.commit_sync_with_timeout(ms(timeout)?).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_sync_with_timeout_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `timeout` - as for `kafka_consumer_Consumer_commit_sync_with_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_sync_with_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_sync_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_sync_with_timeout_cb",
        cancellation,
        async move { h.commit_sync_with_timeout(ms(timeout)?).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitSync(Map<TopicPartition, OffsetAndMetadata> offsets)`: a map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`,
/// copied.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_sync_with_offsets`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and `offsets` a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one. `out_err` must be a valid slot
/// pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_offsets(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_commit_sync_with_offsets",
                cancellation,
                async move { h.commit_sync_with_offsets(offsets).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_sync_with_offsets_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_sync_with_offsets`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_sync_with_offsets_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_offsets`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_offsets_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_sync_with_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_sync_with_offsets_cb",
        cancellation,
        async move { h.commit_sync_with_offsets(offsets).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout)`:
/// as `kafka_consumer_ConsumerHandle_commit_sync_with_offsets`, with
/// `timeout` in milliseconds.
///
/// Blocking; callable from inside a listener.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and `offsets` a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one. `out_err` must be a valid slot
/// pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout",
                cancellation,
                async move { h.commit_sync_with_offsets_timeout(offsets, ms(timeout)?).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`
/// - `timeout` - as for `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_sync_with_offsets_timeout`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_sync_with_offsets_timeout_cb",
        cancellation,
        async move { h.commit_sync_with_offsets_timeout(offsets, ms(timeout)?).await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitAsync()`.
///
/// Blocking; callable from inside a listener.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and the other parameters valid for their
/// documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking("kafka_consumer_ConsumerHandle_commit_async", cancellation, async move {
                h.commit_async().await
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_async_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_async_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_async_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_async_cb",
        cancellation,
        async move { h.commit_async().await },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitAsync(OffsetCommitCallback callback)`: the callback
/// registration is copied during the call; its `self` must stay alive
/// until `onComplete` has fired (or the consumer is destroyed).
///
/// `onComplete` runs where the consumer runs its other commit callbacks, in
/// commit order: on the thread of the next blocking consumer or handle
/// operation that drains them (a later handle commit included, as Java's
/// `commit()` runs `executeCallbacks()` first), or queued for
/// `kafka_consumer_Consumer__execute_callbacks` by a `_cb` one. On a
/// `MockConsumer` handle the mock's consumed positions are committed and
/// `onComplete` runs before this call returns, on the calling thread, as
/// Java's `MockConsumer.commitAsync(callback)` invokes it inline.
///
/// Blocking; callable from inside a listener or an `onComplete`.
///
/// # Parameters
///
/// - `callback` - as for `kafka_consumer_Consumer_commit_async_with_callback`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async_with_callback`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle and `callback` a live callback handle.
/// `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async_with_callback(
    self_: *const kafka_consumer_ConsumerHandle_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    let Some(client) = inner.client() else {
        // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
        return unsafe { deliver_unit(Err(destroyed()), out_err) };
    };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    // Not kept alive while the operation runs: the handle holds the consumer weakly.
    drop(client);
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_commit_async_with_callback",
                cancellation,
                async move { h.commit_async_with_callback(callback).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_async_with_callback_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` and the `onComplete` calls the operation
/// triggers are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `callback` - as for `kafka_consumer_Consumer_commit_async_with_callback`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_async_with_callback_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async_with_callback`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments and
    // building the adapter come first and hand nothing over; the body hands `cb` over only as the
    // last step of `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing
    // can panic, or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its
    // last action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async_with_callback_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_async_with_callback_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = inner
        .client
        .upgrade()
        .map(|client| unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) });
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_async_with_callback_cb",
        cancellation,
        async move {
            match callback {
                Some(callback) => h.commit_async_with_callback(callback).await,
                None => Err(destroyed()),
            }
        },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// `commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback callback)`:
/// `offsets` is copied, and the callback registration too; its `self` must
/// stay alive until `onComplete` has fired (or the consumer is destroyed).
///
/// `onComplete` runs as for
/// [`kafka_consumer_ConsumerHandle_commit_async_with_callback`]. On a
/// `MockConsumer` handle the offsets are committed into the mock and
/// `onComplete` runs before this call returns, on the calling thread, as
/// Java's `MockConsumer.commitAsync` invokes it inline.
///
/// Blocking; callable from inside a listener or an `onComplete`.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_async_with_offsets_callback`
/// - `callback` - as for `kafka_consumer_Consumer_commit_async_with_offsets_callback`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async_with_offsets_callback`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle, `offsets` a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one, and `callback` a live callback
/// handle. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let Some(client) = inner.client() else {
        // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
        return unsafe { deliver_unit(Err(destroyed()), out_err) };
    };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    // Not kept alive while the operation runs: the handle holds the consumer weakly.
    drop(client);
    let h = inner.handle.clone();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe {
        deliver_unit(
            inner.run_blocking(
                "kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback",
                cancellation,
                async move { h.commit_async_with_offsets_callback(offsets, callback).await },
            ),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` and the `onComplete` calls the operation
/// triggers (on a `MockConsumer` handle, this commit's own `onComplete`
/// first) are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - as for `kafka_consumer_Consumer_commit_async_with_offsets_callback`
/// - `callback` - as for `kafka_consumer_Consumer_commit_async_with_offsets_callback`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_commit_async_with_offsets_callback`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments and
    // building the adapter come first and hand nothing over; the body hands `cb` over only as the
    // last step of `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing
    // can panic, or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its
    // last action. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    offsets: *const kafka_Map_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = inner
        .client
        .upgrade()
        .map(|client| unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) });
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_commit_async_with_offsets_callback_cb",
        cancellation,
        async move {
            match callback {
                Some(callback) => h.commit_async_with_offsets_callback(offsets, callback).await,
                None => Err(destroyed()),
            }
        },
        move |client, result| deliver_void(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(box_error(error), opaque.get()) },
    )
}

/// Returns `assignment()`: a list of `kafka_common_TopicPartition_t *`,
/// sorted by topic and partition.
///
/// On a closed consumer the Rust call panics with Java's `IllegalStateException` message, as
/// `kafka_consumer_Consumer_assignment` does; the panic reaches the `_err` twin's `out_err` as an
/// `IllegalStateError` whose message begins `Rust panic caught at the FFI boundary in`, and the
/// call returns `NULL`.
///
/// # Returns
///
/// `assignment()`: a list of `kafka_common_TopicPartition_t *`,
/// sorted by topic and partition.
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_assignment(
    self_: *const kafka_consumer_ConsumerHandle_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // the only use of the reference, as `inner` requires.
    sorted_topic_partition_list(unsafe { inner(self_, "self_") }.handle.assignment().iter())
}

/// Returns `paused()`: a list of `kafka_common_TopicPartition_t *`,
/// sorted.
///
/// On a closed consumer the Rust call panics with Java's `IllegalStateException` message, as
/// `kafka_consumer_Consumer_paused` does; the panic reaches the `_err` twin's `out_err` as an
/// `IllegalStateError` whose message begins `Rust panic caught at the FFI boundary in`, and the
/// call returns `NULL`.
///
/// # Returns
///
/// `paused()`: a list of `kafka_common_TopicPartition_t *`,
/// sorted.
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_paused(
    self_: *const kafka_consumer_ConsumerHandle_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // the only use of the reference, as `inner` requires.
    sorted_topic_partition_list(unsafe { inner(self_, "self_") }.handle.paused().iter())
}

/// Returns `groupMetadata()`. Read through the shared
/// group-metadata slot, so it answers from inside a listener while the
/// consumer's own call is in flight.
///
/// On a closed consumer the Rust call panics with Java's `IllegalStateException` message, and on
/// a consumer without `group.id` with Java's `InvalidGroupIdException` message, as
/// `kafka_consumer_Consumer_group_metadata` does; the panic reaches the `_err` twin's `out_err` as
/// an `IllegalStateError` whose message begins `Rust panic caught at the FFI boundary in`, and the
/// call returns `NULL`.
///
/// # Returns
///
/// `groupMetadata()`. Read through the shared
/// group-metadata slot, so it answers from inside a listener while the
/// consumer's own call is in flight.
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned handle is owned by the caller, freed with
/// `kafka_consumer_ConsumerGroupMetadata_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_group_metadata(
    self_: *const kafka_consumer_ConsumerHandle_t,
) -> *mut kafka_consumer_ConsumerGroupMetadata_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // the only use of the reference, as `inner` requires.
    box_group_metadata(unsafe { inner(self_, "self_") }.handle.group_metadata())
}

/// `currentLag(TopicPartition topicPartition)`: Java's `OptionalLong` as a
/// presence flag, as `kafka_consumer_Consumer_current_lag`: 1 with the lag
/// stored in `*out_lag`, or 0 for `OptionalLong.empty()`, leaving `*out_lag`
/// unwritten.
///
/// Blocking; callable from inside a listener. On failure the error is stored in
/// `*out_err` and 0 returned, `*out_lag` unwritten; the caller tells an empty
/// lag from a failure by `*out_err`.
///
/// # Parameters
///
/// - `topic_partition` - as for `kafka_consumer_Consumer_current_lag`
/// - `out_lag` - as for `kafka_consumer_Consumer_current_lag`
///
/// # Returns
///
/// As `kafka_consumer_Consumer_current_lag`.
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_current_lag`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// `self_` must be a live handle, `topic_partition` a valid handle, `out_lag`
/// a valid pointer to write to and `out_err` a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_current_lag(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic_partition: *const kafka_common_TopicPartition_t,
    out_lag: *mut i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i8 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic_partition` is a valid topic-partition handle,
    // alive for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(topic_partition, "topic_partition") }.clone();
    let h = inner.handle.clone();
    let result = inner.run_blocking("kafka_consumer_ConsumerHandle_current_lag", cancellation, async move {
        h.current_lag(&partition).await
    });
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result
    // to, as `deliver_value` requires, and `out_lag` a valid pointer to write the lag to, as
    // `present_lag` requires.
    unsafe { deliver_value(result, out_err, |lag| present_lag(lag, out_lag)) }
}

/// The completion of the `_cb` twin: `present` 1 with the `lag`, or `present` 0
/// and a `lag` of 0 for `OptionalLong.empty()`, beside a null `error` on
/// success; `present` 0 and a `lag` of 0 beside an owned `error` otherwise.
pub type kafka_consumer_ConsumerHandle_current_lag_cb_t =
    Option<unsafe extern "C" fn(present: i8, lag: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: `cb` is queued for
/// `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic_partition` - as for `kafka_consumer_Consumer_current_lag`
/// - `cb` - the completion, as `kafka_consumer_ConsumerHandle_current_lag_cb_t` documents
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - as `kafka_consumer_Consumer_current_lag`;
/// - `kafka_common_Error_is_local_concurrent_modification_error` outside a callback
///   the consumer is running;
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is destroyed.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of
    // `HandleInner::run_cb`: to the task `Client::spawn` registers, after which nothing can panic,
    // or, once the consumer is destroyed, to the inline fallback, which fires `cb` as its last
    // action. So `cb` has not fired for this `opaque`, as `deliver_panic_optional_i64` requires.
    unsafe { deliver_panic_optional_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_current_lag_cb(
    self_: *const kafka_consumer_ConsumerHandle_t,
    topic_partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_ConsumerHandle_current_lag_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `inner` requires.
    let inner = unsafe { inner(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic_partition` is a valid topic-partition handle,
    // alive for this expression, as `topic_partition_ref` requires; the value is cloned.
    let partition = unsafe { topic_partition_ref(topic_partition, "topic_partition") }.clone();
    let h = inner.handle.clone();
    let opaque = SendPtr(opaque);
    inner.run_cb(
        "kafka_consumer_ConsumerHandle_current_lag_cb",
        cancellation,
        async move { h.current_lag(&partition).await },
        move |client, result| deliver_optional_i64(client, cb, opaque, result),
        // SAFETY: `cb` and `opaque` are this call's own arguments, and `cb` is valid per this
        // function's `# Safety`. `run_cb` calls this fallback only when the consumer is gone and
        // nothing was spawned, so `deliver` never runs and `cb` fires here exactly once, with an
        // owned error.
        |error| unsafe { cb(0, 0, box_error(error), opaque.get()) },
    )
}

/// `wakeup()`: as `kafka_consumer_Consumer_wakeup`, from any thread.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_wakeup(self_: *const kafka_consumer_ConsumerHandle_t) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // the only use of the reference, as `inner` requires.
    unsafe { inner(self_, "self_") }.handle.wakeup();
}

/// Frees the handle; null is a no-op. The consumer is unaffected.
///
/// # Safety
///
/// `self_` must be null or an owned handle not yet destroyed, that no other
/// call uses at the same time, not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_ConsumerHandle_destroy(self_: *mut kafka_consumer_ConsumerHandle_t) {
    if !self_.is_null() {
        // SAFETY: Per this function's `# Safety`, `self_` (non-null, checked above) is an owned
        // handle not yet destroyed, i.e. a `Box<HandleInner>` from `box_consumer_handle`, that no
        // other call uses at the same time, so taking it back and dropping it frees it exactly
        // once. It holds the client weakly, so the consumer is unaffected.
        drop(unsafe { Box::from_raw(self_ as *mut HandleInner) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A NULL `self_` reaches `cb` once, on the calling thread, with Java's error (see
    /// `completion_sink`).
    #[test]
    fn test_null_self_delivers_the_null_pointer_error_to_cb() {
        use crate::ffi::precondition::{Delivered, assert_null_self_delivered, record_delivery};
        let delivered = Delivered::default();
        // SAFETY: Test code: a NULL handle, the recorder and a live `Delivered`.
        unsafe {
            kafka_consumer_ConsumerHandle_commit_sync_cb(
                std::ptr::null(),
                std::ptr::null(),
                Some(record_delivery),
                &delivered as *const Delivered as *mut c_void,
            )
        };
        assert_null_self_delivered(&delivered);
    }
}
