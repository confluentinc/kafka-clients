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

//! C bindings for `org.apache.kafka.clients.consumer` (CLAUDE.md §4).
//!
//! # Handles
//!
//! `kafka_consumer_Consumer_t` is the interface handle, every operation of
//! the `Consumer` trait takes it. It is never owned: the class handles
//! `kafka_consumer_KafkaConsumer_t` and `kafka_consumer_MockConsumer_t` are,
//! freed with `kafka_consumer_KafkaConsumer_destroy` /
//! `kafka_consumer_MockConsumer_destroy`, and their `__as_Consumer` returns a
//! borrowed view valid until the class handle is destroyed. All three point
//! at the same thing: a [`ConsumerClassHandle`] whose first field is the
//! shared [`Client`].
//!
//! # Threading
//!
//! Java's `KafkaConsumer` is not safe for multi-threaded access and reports
//! a concurrent call with `ConcurrentModificationException`; the handle
//! keeps that contract with a single-owner flag ([`Client::acquire`]). Every
//! operation that takes `&mut self` in Rust takes `kafka_consumer_Consumer_t *`
//! and holds the flag for its duration — the blocking form while it runs on
//! the calling thread, the `_cb` form until its operation ends, released just
//! before the completion is queued, so a caller that runs the completion and
//! makes its next call never finds the flag still held. The
//! sync getters Java guards with `acquire()` (`assignment`, `subscription`,
//! `paused`, `currentLag`, `groupMetadata`) take the flag for the call and,
//! when another call holds it, fail with the same
//! `LOCAL_CONCURRENT_MODIFICATION` through their trailing `out_err`, returning
//! their value otherwise. `metrics`, which Java does not guard, reads through
//! the `ConsumerHandle`. `wakeup` and the `ConsumerHandle` never touch the
//! consumer itself and are callable at any time; the handle's async
//! operations have their own guard, admitting a call only while the
//! consumer runs a callback (see `consumer_handle.rs`).
//!
//! # Callbacks (CLAUDE.md §4 rule 5)
//!
//! A blocking operation invokes the interface methods it triggers
//! (`ConsumerRebalanceListener`, `OffsetCommitCallback`) directly on the
//! calling thread, as Java does; a `_cb` operation queues them on the
//! client's callbacks vector, which [`kafka_consumer_Consumer__execute_callbacks`]
//! runs on the pumping thread, and queues its own completion the same way.
//! Those interface methods are `async` in Rust, so their C functions return
//! `void`, take a trailing `int64_t callback_id` and report through
//! [`kafka_consumer_Consumer__set_callback_result`], from inside the
//! function or later from any thread; the operation waits for that report
//! (a C implementation that never reports hangs it, as a Java listener that
//! never returns would).
//!
//! # Destroy
//!
//! `_destroy` on a class handle never blocks and never runs a callback
//! (CLAUDE.md §4): it releases the handle, drops the queued listener and
//! commit-callback invocations and `_cb` completions without invoking them
//! (each freeing what it owns), and returns. Each callback therefore fires at
//! most once, and exactly once when the caller closes the consumer and pumps
//! [`kafka_consumer_Consumer__execute_callbacks`] until its completion fired
//! before it destroys it. `_destroy` never waits: called while one of the
//! caller's functions runs on another thread (the notify hook, a C
//! deserializer), or on a thread inside the consumer (inside a listener or
//! commit callback it runs, its notify hook, a C deserializer, or any other
//! call on its handle or on a `ConsumerHandle` of it), it fails as a type
//! precondition and leaves the handle as it was ([`ClientGate`]). Once it
//! returned, none of them runs on a consumer
//! thread and none starts. Anything called on the handle after `_destroy`, a
//! late [`kafka_consumer_Consumer__set_callback_result`] included, is the
//! caller's error, which cannot be detected.
//!
//! The consumer then finishes on its own, on its runtime: an operation still
//! running is woken, and a `KafkaConsumer` is closed as `close()` closes it,
//! with no listener or commit callback invoked, since those run only inside
//! the consumer's own calls (a listener or callback the close would invoke
//! counts as returned): within the default close timeout the member leaves
//! its group, and the offsets are committed when `enable.auto.commit` is set,
//! as Java's `close()` does. A C deserializer is not called after `_destroy`.
//! The runtime stops by itself once that work and the tasks of the `_cb`
//! calls still running are gone. A `MockConsumer` is not closed: Java's
//! `MockConsumer.close()` only marks it closed.
//!
//! # Generic types
//!
//! `K` and `V` are `void *` produced by the deserializers passed to
//! `kafka_consumer_KafkaConsumer_new`; with a `NULL` deserializer they are
//! `kafka_Bytes_t *` owned by the records (see `consumer_record`).

#![expect(non_camel_case_types)]

pub(crate) mod close_options;
pub(crate) mod consumer_config;
pub(crate) mod consumer_group_metadata;
pub(crate) mod consumer_handle;
pub(crate) mod consumer_partition_assignor;
pub(crate) mod consumer_rebalance_listener;
pub(crate) mod consumer_record;
pub(crate) mod consumer_records;
pub(crate) mod group_protocol;
pub(crate) mod kafka_consumer;
pub(crate) mod mock_consumer;
pub(crate) mod offset_and_metadata;
pub(crate) mod offset_and_timestamp;
pub(crate) mod offset_commit_callback;
pub(crate) mod subscription_pattern;

use crate::ffi::precondition::{fail, require_fn, require_ref, require_str};
use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::common::Error;
use crate::consumer::{ConsumerHandle, KafkaConsumer, MockConsumer};
use crate::ffi::callback_queue::{CallbackJob, CallbackQueue, SendPtr};
use crate::ffi::callback_result::{CallbackResults, INVOKER_RESULTS};
use crate::ffi::cancellation_token::{Cancellation, kafka_CancellationToken_t, register};
use crate::ffi::client_gate::ClientGate;
use crate::ffi::common::metrics::metrics_view::{box_metrics_view, kafka_common_metrics_MetricsView_t};
use crate::ffi::common::partition_info::partition_info_list;
use crate::ffi::common::topic_partition::{
    kafka_common_TopicPartition_t, list_topic_partitions, map_topic_partition_i64, sorted_topic_partition_list,
    topic_partition_i64_map, topic_partition_ref,
};
use crate::ffi::common::{
    ClientRuntime, box_error, catch_task_panic, deliver_panic, deliver_panic_i64, deliver_panic_optional_i64,
    deliver_panic_value, init_default_logger, kafka_common_Error_t, take_error,
};
use crate::ffi::common::{deliver_unit, deliver_value};
use crate::ffi::consumer::close_options::{close_options_ref, kafka_consumer_CloseOptions_t};
use crate::ffi::consumer::consumer_group_metadata::box_group_metadata;
pub(crate) use crate::ffi::consumer::consumer_group_metadata::{
    group_metadata_for_call, kafka_consumer_ConsumerGroupMetadata_t,
};
use crate::ffi::consumer::consumer_handle::{box_consumer_handle, kafka_consumer_ConsumerHandle_t};
use crate::ffi::consumer::consumer_rebalance_listener::{kafka_consumer_ConsumerRebalanceListener_t, listener_adapter};
use crate::ffi::consumer::consumer_records::{box_consumer_records, kafka_consumer_ConsumerRecords_t};
pub(crate) use crate::ffi::consumer::offset_and_metadata::{
    OffsetAndMetadataInner, box_offset_and_metadata, kafka_consumer_OffsetAndMetadata_destroy,
    kafka_consumer_OffsetAndMetadata_t, offset_and_metadata_ref,
};
use crate::ffi::consumer::offset_and_metadata::{map_offset_and_metadata, nullable_offset_and_metadata_map};
use crate::ffi::consumer::offset_and_timestamp::offset_and_timestamp_map;
use crate::ffi::consumer::offset_commit_callback::{commit_callback_adapter, kafka_consumer_OffsetCommitCallback_t};
use crate::ffi::consumer::subscription_pattern::{kafka_consumer_SubscriptionPattern_t, subscription_pattern_ref};
use crate::ffi::ffi_guard;
use crate::ffi::util::{
    GenericValue, box_string_keyed_map, c_str_to_string, kafka_List_destroy, kafka_List_t, kafka_Map_t, list_strings,
    sorted_string_list,
};

/// Opaque handle to a `Consumer<K, V>`, keys and values being `void *`. It is
/// never owned: it is the borrowed view returned by
/// `kafka_consumer_KafkaConsumer__as_Consumer` or
/// `kafka_consumer_MockConsumer__as_Consumer`, valid until that class handle
/// is destroyed. As Java's `KafkaConsumer`, it is not safe for multi-threaded
/// access: a call made while another call holds the consumer fails with
/// `kafka_common_Error_is_local_concurrent_modification_error`; `wakeup`,
/// `metrics` and the `ConsumerHandle` may be used at any time.
#[repr(C)]
pub struct kafka_consumer_Consumer_t {
    _private: [u8; 0],
}

/// The consumer behind the boundary: keys and values are the C caller's
/// `void *`s. The dyn-compatible [`crate::consumer::DynConsumer`], since
/// `Consumer` returns unboxed futures and is not dyn-compatible.
pub(crate) type DynConsumer = dyn crate::consumer::DynConsumer<GenericValue, GenericValue>;

/// A pinned, sendable operation future borrowing the consumer.
pub(crate) type OpFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

/// What a handle wraps: the `KafkaConsumer`, or the mock, kept concrete so
/// `kafka_consumer_MockConsumer_*` can reach its inherent methods.
pub(crate) enum ConsumerKind {
    Async(Box<KafkaConsumer<GenericValue, GenericValue>>),
    Mock(Box<MockConsumer<GenericValue, GenericValue>>),
}

impl ConsumerKind {
    fn as_dyn(&self) -> &DynConsumer {
        match self {
            Self::Async(consumer) => &**consumer,
            Self::Mock(mock) => &**mock,
        }
    }

    fn as_dyn_mut(&mut self) -> &mut DynConsumer {
        match self {
            Self::Async(consumer) => &mut **consumer,
            Self::Mock(mock) => &mut **mock,
        }
    }
}

/// How the interface methods an operation triggers reach C:
/// directly on the calling thread while a blocking operation runs,
/// queued otherwise. Shared with the listener and callback adapters, which
/// hold it instead of the [`Client`] so they never keep the consumer alive.
pub(crate) struct Delivery {
    queue: CallbackQueue,
    blocking: AtomicBool,
    /// The consumer's pending interface calls, by the id they report with
    /// through [`kafka_consumer_Consumer__set_callback_result`]. An `Arc`,
    /// so a report and a queued invocation keep it alive without keeping
    /// the rest of the delivery (and its queue) alive.
    results: Arc<CallbackResults>,
}

/// Where [`Delivery::invoke`] sends the interface methods a
/// `ConsumerHandle` operation triggers, set for the task that drives the
/// operation (`consumer_handle`'s `HandleInner::run_blocking` /
/// `run_cb`).
///
/// No Java counterpart (DoD #7): a Java callback calling the consumer back
/// runs the nested callbacks on its own thread, inside the call
/// (`AsyncKafkaConsumer.commit()` runs `executeCallbacks()` first). A
/// handle operation runs on a task of the runtime instead (a nested
/// `block_on` is forbidden there), so without a route the callbacks its
/// commit drains would run on that task's worker thread whenever a blocking
/// consumer operation has the blocking flag set.
#[derive(Clone)]
pub(crate) enum InvokeRoute {
    /// To the thread waiting for a blocking handle operation, which runs it
    /// there.
    Caller(Arc<dyn Fn(CallbackJob) + Send + Sync>),
    /// To the callbacks vector, for a `_cb` handle operation.
    Queue,
}

tokio::task_local! {
    /// The route of the handle operation the current task drives, if any.
    pub(crate) static INVOKE_ROUTE: InvokeRoute;
}

impl Delivery {
    /// Runs `job` now when a blocking operation is on the calling thread,
    /// queues it otherwise. Inside a `ConsumerHandle` operation the
    /// operation's [`InvokeRoute`] decides instead: the thread waiting for a
    /// blocking one runs it, a `_cb` one queues it.
    pub(crate) fn invoke(&self, job: CallbackJob) {
        match INVOKE_ROUTE.try_with(InvokeRoute::clone) {
            Ok(InvokeRoute::Caller(send)) => send(job),
            Ok(InvokeRoute::Queue) => self.queue.push(job),
            Err(_) if self.blocking.load(Ordering::Acquire) => job(),
            Err(_) => self.queue.push(job),
        }
    }

    /// The registry the invocations this delivery runs report to.
    pub(crate) fn results(&self) -> &Arc<CallbackResults> {
        &self.results
    }

    /// Whether the consumer's handle was destroyed: no interface method is
    /// invoked any more, the listener and commit callback adapters return
    /// at once as if the method had returned (see [`ConsumerClassHandle::destroy`]).
    pub(crate) fn is_released(&self) -> bool {
        self.queue.is_released()
    }

    #[cfg(test)]
    pub(crate) fn queue(&self) -> &CallbackQueue {
        &self.queue
    }

    #[cfg(test)]
    pub(crate) fn for_tests(queue: CallbackQueue) -> Self {
        Self {
            queue,
            blocking: AtomicBool::new(false),
            results: Arc::new(CallbackResults::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_blocking_for_tests(&self, blocking: bool) {
        self.blocking.store(blocking, Ordering::Release);
    }
}

/// The state a `kafka_consumer_Consumer_t` points at, shared through an
/// `Arc` between the class handle and the tasks `_cb` operations spawn, so
/// a task never outlives what it uses.
pub(crate) struct Client {
    /// Exclusive access is granted by [`Self::acquire`], never by the type.
    consumer: UnsafeCell<ConsumerKind>,
    /// Java's single-owner check (`KafkaConsumer.acquire`).
    busy: AtomicBool,
    delivery: Arc<Delivery>,
    /// The runtime, kept by this state: the consumer's own until its
    /// background task ended ([`ClientRuntime::retire`]).
    runtime: Arc<ClientRuntime>,
    /// Cancelled once a `KafkaConsumer`'s background task ended
    /// ([`KafkaConsumer::network_thread_stopped`]); `None` for the mock, which
    /// has none.
    stopped: Option<tokio_util::sync::CancellationToken>,
    /// The consumer's reentrancy handle, also what `wakeup` goes through
    /// so it never touches the consumer an operation may be borrowing.
    handle: ConsumerHandle,
    /// Whether the `void *`s are `kafka_Bytes_t`s the records own (a `NULL`
    /// deserializer on that side).
    owns: Owns,
}

/// Which of a record's `void *`s are `kafka_Bytes_t`s the record owns.
#[derive(Clone, Copy)]
pub(crate) struct Owns {
    pub(crate) key: bool,
    pub(crate) value: bool,
}

// SAFETY: `Send` is a bound every field already meets on its own: `UnsafeCell<ConsumerKind>` is
// `Send` because `ConsumerKind` is, and so is every other field, so this impl only restates what
// the compiler derives.
unsafe impl Send for Client {}
// SAFETY: `Sync` is the bound `UnsafeCell<ConsumerKind>` lacks; every other field is `Sync` on its
// own. The cell is reached only through `BusyGuard::kind_mut`, and a `BusyGuard` exists only while
// it holds `busy`: `acquire` takes the flag with a compare-and-swap (`AcqRel`) and the guard's drop
// clears it (`Release`), so at most one thread reaches the cell at a time and each sees the
// previous holder's writes. `ConsumerKind` is `Send`, so that thread may be any thread.
unsafe impl Sync for Client {}

/// Releases the single-owner flag when dropped.
pub(crate) struct BusyGuard(Arc<Client>);

impl BusyGuard {
    /// The consumer this guard grants exclusive access to; the borrow is
    /// tied to the guard, so it cannot outlive the single-owner flag.
    pub(crate) fn consumer_mut(&mut self) -> &mut DynConsumer {
        self.kind_mut().as_dyn_mut()
    }

    /// The concrete consumer, for the mock's inherent methods.
    pub(crate) fn kind_mut(&mut self) -> &mut ConsumerKind {
        // SAFETY: `acquire` hands out one guard at a time, and `&mut self`
        // makes this the only borrow taken through it.
        unsafe { &mut *self.0.consumer.get() }
    }
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.0.busy.store(false, Ordering::Release);
    }
}

impl Client {
    /// Takes the single-owner flag, or fails with the
    /// `ConcurrentModificationException` translation Java throws.
    pub(crate) fn acquire(self: &Arc<Self>) -> Result<BusyGuard, Error> {
        match self.busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => Ok(BusyGuard(Arc::clone(self))),
            Err(_) => Err(Error::local_concurrent_modification(
                "KafkaConsumer is not safe for multi-threaded access.",
            )),
        }
    }

    pub(crate) fn delivery(&self) -> &Arc<Delivery> {
        &self.delivery
    }

    pub(crate) fn handle(&self) -> &ConsumerHandle {
        &self.handle
    }

    pub(crate) fn owns(&self) -> Owns {
        self.owns
    }

    /// Spawns `future` on the runtime the client uses now
    /// ([`ClientRuntime::spawn`]). The task holds that runtime, which
    /// therefore runs until it ends, also when the class handle is destroyed
    /// or the client retired first.
    pub(crate) fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // The callback the task queues is owed from now (`CallbackQueue::outstanding`).
        let ticket = self.delivery.queue.ticket();
        drop(self.runtime.spawn(async move {
            future.await;
            drop(ticket);
        }));
    }

    /// After a close returned: moves the client to the runtime of closed
    /// clients ([`ClientRuntime::retire`]) when its background task has
    /// already ended, so a normal close leaves no thread of the client's own
    /// behind; a close that returned before that (a wakeup, an interrupt, a
    /// close timeout) leaves it to the watcher [`ConsumerClassHandle::new`]
    /// started. The mock has no background task: its close retires it.
    fn retire_after_close(&self) {
        if self.stopped.as_ref().is_none_or(|stopped| stopped.is_cancelled()) {
            self.runtime.retire();
        }
    }

    /// Drives `future` on the calling thread with the blocking flag set, so
    /// the interface methods it triggers run there too (see the module docs).
    /// The flag is cleared even when `future` panics.
    pub(crate) fn block_on<F: Future>(&self, future: F) -> F::Output {
        let _blocking = BlockingGuard::set(&self.delivery);
        self.runtime.block_on(future)
    }
}

/// Holds [`Delivery`]'s blocking flag for one [`Client::block_on`] and clears
/// it when dropped.
///
/// No Java counterpart (DoD #7): Java calls the listener on the thread
/// inside the blocking method and has nothing to reset. Here the flag routes
/// every interface method an operation triggers, and a panic inside the
/// operation unwinds to the entry point's `#[ffi_guard]`, which keeps the
/// handle usable. A reset written after the `block_on` would be skipped by
/// that unwind, leaving the flag set, and every later listener or
/// `OffsetCommitCallback` would then run inline on whatever thread delivered
/// it, a tokio worker for a `_cb` operation, instead of being queued for
/// `__execute_callbacks`.
struct BlockingGuard<'a>(&'a Delivery);

impl<'a> BlockingGuard<'a> {
    fn set(delivery: &'a Delivery) -> Self {
        delivery.blocking.store(true, Ordering::Release);
        Self(delivery)
    }
}

impl Drop for BlockingGuard<'_> {
    fn drop(&mut self) {
        self.0.blocking.store(false, Ordering::Release);
    }
}

/// The class handle behind `kafka_consumer_KafkaConsumer_t`,
/// `kafka_consumer_MockConsumer_t` and their `kafka_consumer_Consumer_t`
/// views: the shared client, which owns the runtime that drives it.
/// `#[repr(C)]` with the client first, so the `Consumer_t` pointer is the
/// handle pointer and [`client_ref`] reads the `Arc` straight from it.
#[repr(C)]
pub(crate) struct ConsumerClassHandle {
    client: Arc<Client>,
}

impl ConsumerClassHandle {
    /// Builds the consumer with `make`, inside the context of a fresh
    /// multi-thread runtime (an `AsyncKafkaConsumer` spawns its background
    /// task on construction).
    ///
    /// `gate` is the consumer's gate ([`ClientGate`]), which its notify hook
    /// and its C deserializers enter: `destroy` releases it, and they are not
    /// called after it.
    pub(crate) fn new(
        owns: Owns,
        gate: Arc<ClientGate>,
        make: impl FnOnce() -> Result<ConsumerKind, Error>,
    ) -> Result<Box<Self>, Error> {
        init_default_logger();
        let runtime = ClientRuntime::new("kafka-consumer-ffi");
        let kind = {
            let threads = runtime.running();
            let _enter = threads.enter();
            make()?
        };
        let handle = kind.as_dyn().handle();
        let stopped = match &kind {
            ConsumerKind::Async(consumer) => Some(consumer.network_thread_stopped()),
            ConsumerKind::Mock(_) => None,
        };
        if let Some(stopped) = &stopped {
            runtime.retire_runtime_when_stopped(stopped.clone());
        }
        let client = Arc::new(Client {
            consumer: UnsafeCell::new(kind),
            busy: AtomicBool::new(false),
            delivery: Arc::new(Delivery {
                queue: CallbackQueue::with_gate(gate),
                blocking: AtomicBool::new(false),
                results: Arc::new(CallbackResults::new()),
            }),
            runtime,
            stopped,
            handle,
            owns,
        });
        Ok(Box::new(Self { client }))
    }

    /// The `Consumer` view of this handle (see the module docs).
    pub(crate) fn as_consumer(&self) -> *mut kafka_consumer_Consumer_t {
        self as *const Self as *mut kafka_consumer_Consumer_t
    }

    /// The runtime of this handle, for a test that watches it stop once the
    /// handle is destroyed.
    #[cfg(test)]
    pub(crate) fn runtime_for_test(&self) -> std::sync::Weak<crate::ffi::common::RuntimeThreads> {
        self.client.runtime.own_threads_for_test()
    }

    /// Releases the handle without waiting and without running a callback:
    /// the queued callbacks and `_cb` completions are dropped, as is every one
    /// queued later, and no interface method of the consumer (a listener, a
    /// commit callback, a C deserializer) is invoked any more; the invocations
    /// awaiting their report count as returned. An operation still running
    /// is woken. A task on the client's runtime then closes a `KafkaConsumer`
    /// as `close()` closes it, without a callback (see the module docs,
    /// "Destroy"), and drops it; the runtime stops once that task and the
    /// tasks of the `_cb` calls still running are gone ([`ClientRuntime`]).
    /// A mock with no operation in flight has no work left: it is dropped
    /// before this returns.
    ///
    /// # Safety
    ///
    /// `handle` must be an owned handle, the `Box::into_raw` of a
    /// `Box<ConsumerClassHandle>` not yet destroyed, that no call on another
    /// thread uses at the same time; it is freed here, unless the calling
    /// thread is inside a call on the consumer (a callback, a C function of
    /// the caller's, an export on the handle) or a C function of the caller's
    /// (the notify hook, a C deserializer) runs on another thread: that is a
    /// type precondition of `export`, the `_destroy` calling this, which then
    /// fails without waiting and leaves the handle as it was
    /// ([`ClientGate::release`]).
    pub(crate) unsafe fn destroy(handle: *mut Self, export: &str) {
        // SAFETY: Per this function's `# Safety`, `handle` is a live handle, read here only.
        let live = unsafe { &*handle };
        let queue = &live.client.delivery.queue;
        if let Err(error) = queue.release_gate(export, crate::ffi::client_gate::handle_range(live)) {
            fail(error);
        }
        // SAFETY: Per this function's `# Safety`, `handle` is the `Box::into_raw` of a
        // `Box<ConsumerClassHandle>` not yet destroyed, so taking it back frees it exactly once; no
        // call on the calling thread uses it (the release above refused one).
        let Self { mut client } = *unsafe { Box::from_raw(handle) };
        client.delivery.queue.release();
        client.delivery.results.release();
        // A mock has no background work to finish: with no operation of it in flight it is
        // dropped here, what it holds (an exception set to be thrown, say) with it.
        if Arc::get_mut(&mut client).is_some_and(|only| matches!(only.consumer.get_mut(), ConsumerKind::Mock(_))) {
            client.delivery.queue.mark_client_stopped();
            drop(client);
            return;
        }
        let releasing = Arc::clone(&client);
        client.runtime.spawn(async move {
            close_released(&releasing).await;
            releasing.delivery.queue.mark_client_stopped();
        });
    }
}

/// What a consumer's `destroy` leaves running: wakes an operation still
/// holding the consumer until it lets it go, then closes a `KafkaConsumer`
/// as `close()` closes it (Java's default close: the group is left, the
/// offsets are committed when auto-commit is enabled, within the default
/// close timeout), with no listener or commit callback invoked, since those
/// run only inside the consumer's own calls. The mock is not closed: Java's
/// `MockConsumer.close()` only marks it closed.
async fn close_released(client: &Arc<Client>) {
    let mut guard = loop {
        match client.acquire() {
            Ok(guard) => break guard,
            Err(_) => {
                // Wakes the operation in flight (`wakeup` goes through the reentrancy handle,
                // never the consumer the operation borrows), which then returns `WakeupError`.
                client.handle.wakeup();
                tokio::time::sleep(Duration::from_millis(10)).await;
            },
        }
    };
    if !matches!(guard.kind_mut(), ConsumerKind::Async(_)) {
        return;
    }
    for _ in 0..2 {
        match catch_task_panic("kafka_consumer_KafkaConsumer_destroy", guard.consumer_mut().close()).await {
            // A wakeup the operation woken above did not take ends this close at once: the token
            // is rotated, so the second close runs.
            Err(error) if error.is_wakeup_error() => continue,
            Err(error) => log::warn!("Closing the consumer after its handle was destroyed failed: {error}"),
            Ok(()) => {},
        }
        return;
    }
}

/// The client behind a consumer handle.
///
/// # Safety
///
/// `consumer` must point at a live [`ConsumerClassHandle`], kept alive for
/// `'a`: an `__as_Consumer` view, or a `kafka_consumer_KafkaConsumer_t` /
/// `kafka_consumer_MockConsumer_t` cast to `kafka_consumer_Consumer_t` (the
/// same pointer, see [`ConsumerClassHandle::as_consumer`]).
pub(crate) unsafe fn client_ref<'a>(
    consumer: *const kafka_consumer_Consumer_t,
    param: &'static str,
) -> &'a Arc<Client> {
    // SAFETY: Per this function's `# Safety`, `consumer` points at a live `ConsumerClassHandle`
    // kept alive for `'a`: every pointer the doc lists is that handle's address.
    // `ConsumerClassHandle` is `#[repr(C)]` with `client: Arc<Client>` as its first field, so the
    // address is that field's, and a shared reference to it is valid for `'a`. Nothing takes a
    // `&mut` to the handle while it is live: only its destroy takes it back, which the destroy docs
    // exclude while another call uses the handle.
    unsafe { require_ref::<_, Arc<Client>>(consumer, param) }
}

/// Where the guard of a `_cb` entry point delivers a caught panic: the
/// consumer's callbacks vector, or the calling thread when `consumer` is NULL,
/// so a NULL handle still reaches `cb` once, with Java's error (see
/// [`deliver_panic`]).
///
/// # Safety
///
/// `consumer` must be NULL or a live handle, as [`client_ref`] describes; the
/// sink holds its own `Arc` to the client, so it may outlive the call.
pub(crate) unsafe fn completion_sink(consumer: *const kafka_consumer_Consumer_t) -> impl FnOnce(CallbackJob) {
    // SAFETY: Per this function's `# Safety`, a non-NULL `consumer` is a live handle, as
    // `client_ref` requires; the reference is used only to clone the `Arc`, so the sink does not
    // borrow the handle.
    let client = (!consumer.is_null()).then(|| Arc::clone(unsafe { client_ref(consumer, "consumer") }));
    move |job| match client {
        Some(client) => client.delivery.queue.push(job),
        None => job(),
    }
}

pub(crate) fn error_slot(result: Result<(), Error>) -> *mut kafka_common_Error_t {
    result.err().map_or(std::ptr::null_mut(), box_error)
}

/// A Java `Duration` in milliseconds; negative fails as Java's
/// `IllegalArgumentException("Timeout must not be negative")`.
pub(crate) fn ms(timeout: i64) -> Result<Duration, Error> {
    u64::try_from(timeout)
        .map(Duration::from_millis)
        .map_err(|_| Error::local_illegal_argument("Timeout must not be negative"))
}

// ---------------------------------------------------------------------------
// Callback results (CLAUDE.md §4 rule 3: async interface methods)
// ---------------------------------------------------------------------------

/// Reports the result of an async interface method (`ConsumerRebalanceListener`,
/// `OffsetCommitCallback`) invoked with `callback_id`: once the
/// callback finishes, the Rust task that invoked it completes with this
/// report. The double underscore marks a function derived by convention, with
/// no Java counterpart.
///
/// `error` is `NULL` for success; otherwise it is an owned
/// `kafka_common_Error_t *` that Rust takes over, and `result` is then
/// ignored and stays the caller's. On success `result` is the method's return
/// value, which Rust takes over as the method's `_fn_t` documents; for a
/// `void` method it is ignored, so pass `NULL`. Every method the consumer
/// invokes is `void` in Java (`ConsumerRebalanceListener`'s three methods,
/// `OffsetCommitCallback.onComplete`).
///
/// `self_` is the consumer that invoked the method: each consumer keeps its
/// own ids. A method invoked through `kafka_consumer_ConsumerRebalanceListener_on_partitions_*`
/// or `kafka_consumer_OffsetCommitCallback_on_complete*`, which have no
/// consumer, is reported the same way; its id says so and `self_` is then
/// not read, so it may be any consumer or `NULL`.
///
/// Callable from inside the method or later, from any thread, but never once
/// `kafka_consumer_KafkaConsumer_destroy` or `kafka_consumer_MockConsumer_destroy`
/// was called: the destroy counts the methods still unreported as returned. A
/// second report for the same id, or one for an id the consumer did not
/// issue, is ignored: its error is freed and its `result` is not taken.
///
/// # Parameters
///
/// - `callback_id` - the id the method was invoked with
/// - `result` - the method's return value; ignored, as every method the consumer
///   invokes is `void`: pass `NULL`
/// - `error` - `NULL`, or the error the method raised
///
/// # Safety
///
/// `self_` must be the live consumer handle that issued `callback_id`
/// (unless an invoker issued it, see above), `error` null or a valid owned
/// error not used afterwards, and `result` what the method's `_fn_t`
/// documents for a successful report.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer__set_callback_result(
    self_: *const kafka_consumer_Consumer_t,
    callback_id: i64,
    result: *mut c_void,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `error` is null or a valid owned error not used
    // afterwards, i.e. a `box_error` handle the C side hands over here, as `take_error` requires.
    let error = unsafe { take_error(error) };
    // `result` is only passed on: the sink registered under `callback_id` takes it over as its
    // method's `_fn_t` documents, which this function's `# Safety` has the caller follow.
    if CallbackResults::is_tagged(callback_id) {
        INVOKER_RESULTS.complete(callback_id, result, error);
    } else {
        // SAFETY: Per this function's `# Safety`, `self_` is the live consumer handle that issued
        // the untagged `callback_id`, as `client_ref` requires, alive for this call.
        unsafe { client_ref(self_, "self_") }
            .delivery
            .results()
            .complete(callback_id, result, error);
    }
}

// ---------------------------------------------------------------------------
// Operation plumbing
// ---------------------------------------------------------------------------

/// Runs an operation on the calling thread under the single-owner flag.
///
/// # Safety
///
/// `self_` must be a live handle, as [`client_ref`] describes, kept alive for
/// this call.
unsafe fn run<T, F>(self_: *mut kafka_consumer_Consumer_t, cancellation: Cancellation, f: F) -> Result<T, Error>
where
    F: for<'a> FnOnce(&'a mut DynConsumer) -> OpFuture<'a, T>,
{
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `client_ref` requires. Exclusive access to the consumer comes from `acquire`, not from
    // this reference.
    let client = unsafe { client_ref(self_, "self_") };
    let mut guard = client.acquire()?;
    // A cancellation stops the operation at its next interrupt point (see
    // `ffi::cancellation_token`), as Java's `InterruptException` does: the events it submitted run
    // on in the background task, and the single-owner flag is released with `guard`. A listener
    // or callback the operation invoked has reported by then, since no interrupt point runs while
    // one is outstanding, so no later operation can overtake it.
    client.block_on(cancellation.run(f(guard.consumer_mut())))
}

/// [`run`] for a close, then [`Client::retire_after_close`].
///
/// # Safety
///
/// As [`run`].
unsafe fn run_close<F>(self_: *mut kafka_consumer_Consumer_t, cancellation: Cancellation, f: F) -> Result<(), Error>
where
    F: for<'a> FnOnce(&'a mut DynConsumer) -> OpFuture<'a, ()>,
{
    // SAFETY: As this function's `# Safety`.
    let result = unsafe { run(self_, cancellation, f) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `client_ref` requires.
    unsafe { client_ref(self_, "self_") }.retire_after_close();
    result
}

/// Runs an operation on the client's runtime under the single-owner flag
/// and hands its result to `deliver`, which queues the completion; a
/// rejected call is delivered the same way, and a panic inside the operation
/// is delivered as the [`panic_error`](crate::ffi::common::panic_error) of
/// `fn_name`, the entry point.
///
/// # Safety
///
/// `self_` must be a live handle, as [`client_ref`] describes, kept alive for
/// this call; the task it spawns holds its own `Arc` to the client.
unsafe fn run_cb<T, F, D>(
    fn_name: &'static str,
    self_: *mut kafka_consumer_Consumer_t,
    cancellation: Cancellation,
    f: F,
    deliver: D,
) where
    T: Send + 'static,
    F: for<'a> FnOnce(&'a mut DynConsumer) -> OpFuture<'a, T> + Send + 'static,
    D: FnOnce(&Client, Result<T, Error>) + Send + 'static,
{
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this call, as
    // `client_ref` requires; the reference is used only before this function returns: `acquire`,
    // `deliver` on a rejection, and the `Arc` clones the task holds.
    let client = unsafe { client_ref(self_, "self_") };
    match client.acquire() {
        Err(error) => deliver(client, Err(error)),
        Ok(mut guard) => {
            let client = Arc::clone(client);
            let task_client = Arc::clone(&client);
            client.spawn(async move {
                let op = catch_task_panic(fn_name, f(guard.consumer_mut()));
                // The flag is held until the operation stopped, after the interface methods it
                // invoked reported, so a call it lets in meanwhile is refused as concurrent.
                let result = cancellation.run(op).await;
                // Release the flag before queuing: the queue's notify hook can wake a caller
                // that runs this completion and calls again before this task would get past
                // the push, and that call must not be rejected as concurrent.
                drop(guard);
                deliver(&task_client, result);
            });
        },
    }
}

type VoidCb = unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void);
type I64Cb = unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void);

fn deliver_void(client: &Client, cb: VoidCb, opaque: SendPtr, result: Result<(), Error>) {
    client
        .delivery
        .queue
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to a `_cb` entry point: every
        // caller of `deliver_void` (the `deliver` closure a `_cb` entry point hands `run_cb` or
        // `HandleInner::run_cb`, which run it at most once, and
        // `kafka_consumer_MockConsumer_rebalance_cb`, on one path only) passes them on unchanged,
        // so calling `cb` with `opaque` is the completion that caller waits for, and `cb` is still
        // valid, as each entry point's `# Safety` requires it to stay valid until it fires.
        // `error_slot` returns null or a fresh `box_error` handle, owned by no one else, so handing
        // it to `cb` transfers its ownership, as the entry point's `_cb_t` documents; the job is a
        // `FnOnce`, so `cb` fires exactly once.
        .push(Box::new(move || unsafe { cb(error_slot(result), opaque.get()) }));
}

fn deliver_i64(client: &Client, cb: I64Cb, opaque: SendPtr, result: Result<i64, Error>) {
    client.delivery.queue.push(Box::new(move || match result {
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to a `_cb` entry point: every
        // caller of `deliver_i64` (the `deliver` closure a `_cb` entry point hands `run_cb` or
        // `HandleInner::run_cb`, which run it at most once) passes them on unchanged, so calling
        // `cb` with `opaque` is the completion that caller waits for, and `cb` is still valid, as
        // each entry point's `# Safety` requires it to stay valid until it fires. The job is a
        // `FnOnce` and runs one arm, so `cb` fires exactly once; here with the value and a null
        // error.
        Ok(value) => unsafe { cb(value, std::ptr::null_mut(), opaque.get()) },
        // SAFETY: As the `Ok` arm; the error is the fresh `box_error` handle, owned by no one else,
        // so handing it to `cb` transfers its ownership, as the entry point's `_cb_t` documents.
        Err(error) => unsafe { cb(-1, box_error(error), opaque.get()) },
    }));
}

type OptionalI64Cb =
    unsafe extern "C" fn(present: i8, value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void);

/// Delivers a Java `OptionalLong` to a `_cb` completion: `present` 1 with the
/// value, or `present` 0 with a value of 0 when it is empty or the call failed.
fn deliver_optional_i64(client: &Client, cb: OptionalI64Cb, opaque: SendPtr, result: Result<Option<i64>, Error>) {
    client.delivery.queue.push(Box::new(move || match result {
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to a `_cb` entry point: every
        // caller of `deliver_optional_i64` (the `deliver` closure a `_cb` entry point hands
        // `run_cb` or `HandleInner::run_cb`, which run it at most once) passes them on unchanged,
        // so calling `cb` with `opaque` is the completion that caller waits for, and `cb` is still
        // valid, as each entry point's `# Safety` requires it to stay valid until it fires. The job
        // is a `FnOnce` and runs one arm, so `cb` fires exactly once; here with a null error.
        Ok(Some(value)) => unsafe { cb(1, value, std::ptr::null_mut(), opaque.get()) },
        // SAFETY: As the first arm.
        Ok(None) => unsafe { cb(0, 0, std::ptr::null_mut(), opaque.get()) },
        // SAFETY: As the first arm; the error is the fresh `box_error` handle, owned by no one
        // else, so handing it to `cb` transfers its ownership, as the entry point's `_cb_t`
        // documents.
        Err(error) => unsafe { cb(0, 0, box_error(error), opaque.get()) },
    }));
}

fn deliver_ptr<T, P>(
    client: &Client,
    cb: unsafe extern "C" fn(value: *mut P, error: *mut kafka_common_Error_t, opaque: *mut c_void),
    opaque: SendPtr,
    result: Result<T, Error>,
    to_ptr: impl FnOnce(T) -> *mut P + Send + 'static,
) where
    T: Send + 'static,
    P: 'static,
{
    client.delivery.queue.push(Box::new(move || match result {
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to a `_cb` entry point: every
        // caller of `deliver_ptr` (the `deliver` closure a `_cb` entry point hands `run_cb` or
        // `HandleInner::run_cb`, which run it at most once) passes them on unchanged, so calling
        // `cb` with `opaque` is the completion that caller waits for, and `cb` is still valid, as
        // each entry point's `# Safety` requires it to stay valid until it fires. Each caller's
        // `to_ptr` boxes a fresh handle (`box_consumer_records` or one of the list and map
        // builders), owned by no one else, so handing it to `cb` with a null error transfers its
        // ownership, as the entry point's `_cb_t` documents. The job is a `FnOnce` and runs one
        // arm, so `cb` fires exactly once.
        Ok(value) => unsafe { cb(to_ptr(value), std::ptr::null_mut(), opaque.get()) },
        // SAFETY: As the `Ok` arm, with a null value; the error is the fresh `box_error` handle,
        // owned by no one else, so handing it to `cb` transfers its ownership, as the entry point's
        // `_cb_t` documents.
        Err(error) => unsafe { cb(std::ptr::null_mut(), box_error(error), opaque.get()) },
    }));
}

// ---------------------------------------------------------------------------
// Subscription
// ---------------------------------------------------------------------------

/// `assign(Collection<TopicPartition>)`: `partitions` is a list of
/// `kafka_common_TopicPartition_t *`, copied during the call.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partitions` - The list of partitions to assign this consumer
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If partitions is `NULL` or contains
///   `NULL` or empty topics
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics or pattern (without a subsequent call to `kafka_consumer_Consumer_unsubscribe`)
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic partitions collection to assign to cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_assign(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument(
            "Topic partitions collection to assign to cannot be null",
        ));
    }
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.assign(partitions).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_assign_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The list of partitions to assign this consumer
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If partitions is `NULL` or contains
///   `NULL` or empty topics
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics or pattern (without a subsequent call to `kafka_consumer_Consumer_unsubscribe`)
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_assign_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_assign_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument(
            "Topic partitions collection to assign to cannot be null",
        ));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_assign_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.assign(partitions).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `subscribe(Collection<String> topics)`: `topics` is a list of
/// `char *`, copied during the call. A successful call replaces the listener
/// registered by an earlier `subscribe_*`, releasing its `self`, except that on
/// a `KafkaConsumer` an empty `topics` is `unsubscribe()`, which keeps it.
/// After a failed call the caller keeps that `self` alive: a `KafkaConsumer`
/// may still call it.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `topics` - The list of topics to subscribe to
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If topics is `NULL` or contains `NULL` or
///   empty elements
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   pattern, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic collection to subscribe to cannot be null") if `topics` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `topics` must be a valid list of NUL-terminated
/// `char *`. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_topics(
    self_: *mut kafka_consumer_Consumer_t,
    topics: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if topics.is_null() {
        fail(Error::local_illegal_argument("Topic collection to subscribe to cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of NUL-terminated `char *`,
    // as `list_strings` requires; the strings are copied, so the borrow lasts for this call only.
    let topics = unsafe { list_strings(topics, "topics") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.subscribe_with_topics(topics).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_subscribe_with_topics_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topics` - The list of topics to subscribe to
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If topics is `NULL` or contains `NULL` or
///   empty elements
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   pattern, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_topics_cb(
    self_: *mut kafka_consumer_Consumer_t,
    topics: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_subscribe_with_topics_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if topics.is_null() {
        fail(Error::local_illegal_argument("Topic collection to subscribe to cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of NUL-terminated `char *`,
    // as `list_strings` requires; the strings are copied, so the borrow lasts for this call only.
    let topics = unsafe { list_strings(topics, "topics") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_subscribe_with_topics_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.subscribe_with_topics(topics).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `subscribe(Collection<String> topics, ConsumerRebalanceListener listener)`:
/// the listener registration is copied during the call (its handle may
/// be destroyed afterwards); its `self` must stay alive until a later
/// successful `subscribe_*` replaces it, or the consumer is destroyed. A
/// `KafkaConsumer` also releases it when `close` returns, and its empty
/// `topics` is `unsubscribe()`, which keeps the earlier listener and does not
/// register this one. A `MockConsumer` keeps it after `close`: its `rebalance`
/// and `lose_partitions` still call it, as Java's mock does.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `topics` - The list of topics to subscribe to
/// - `listener` - Non-`NULL` listener instance to get notifications on partition
///   assignment/revocation for the subscribed topics
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If topics is `NULL` or contains `NULL` or
///   empty elements, or if listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   pattern, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("RebalanceListener cannot be null") if `listener` is `NULL`.
/// - `LocalIllegalArgumentError` ("Topic collection to subscribe to cannot be null") if `topics` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `topics` must be a valid list of NUL-terminated
/// `char *`. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_topics_listener(
    self_: *mut kafka_consumer_Consumer_t,
    topics: *const kafka_List_t,
    listener: *mut kafka_consumer_ConsumerRebalanceListener_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if listener.is_null() {
        fail(Error::local_illegal_argument("RebalanceListener cannot be null"));
    }
    if topics.is_null() {
        fail(Error::local_illegal_argument("Topic collection to subscribe to cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of NUL-terminated `char *`,
    // as `list_strings` requires; the strings are copied, so the borrow lasts for this call only.
    let topics = unsafe { list_strings(topics, "topics") };
    // SAFETY: Per this function's `# Safety`, `listener` is a live listener handle, as
    // `listener_adapter` requires; the registration is copied, so the handle is borrowed for this
    // call only. Its `self` stays alive until the registration is released, as
    // `kafka_consumer_ConsumerRebalanceListener_new` documents.
    let listener = unsafe { listener_adapter(listener, Arc::clone(client.delivery())) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.subscribe_with_topics_listener(topics, listener).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_subscribe_with_topics_listener_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topics` - The list of topics to subscribe to
/// - `listener` - Non-`NULL` listener instance to get notifications on partition
///   assignment/revocation for the subscribed topics
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If topics is `NULL` or contains `NULL` or
///   empty elements, or if listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   pattern, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_topics_listener_cb(
    self_: *mut kafka_consumer_Consumer_t,
    topics: *const kafka_List_t,
    listener: *mut kafka_consumer_ConsumerRebalanceListener_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_subscribe_with_topics_listener_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if listener.is_null() {
        fail(Error::local_illegal_argument("RebalanceListener cannot be null"));
    }
    if topics.is_null() {
        fail(Error::local_illegal_argument("Topic collection to subscribe to cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topics` is a valid list of NUL-terminated `char *`,
    // as `list_strings` requires; the strings are copied, so the borrow lasts for this call only.
    let topics = unsafe { list_strings(topics, "topics") };
    // SAFETY: Per this function's `# Safety`, `listener` is a live listener handle, as
    // `listener_adapter` requires; the registration is copied, so the handle is borrowed for this
    // call only. Its `self` stays alive until the registration is released, as
    // `kafka_consumer_ConsumerRebalanceListener_new` documents.
    let listener = unsafe { listener_adapter(listener, Arc::clone(client.delivery())) };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_subscribe_with_topics_listener_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.subscribe_with_topics_listener(topics, listener).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `subscribe(SubscriptionPattern pattern)`: the pattern is copied
/// during the call.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `pattern` - Pattern to subscribe to
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If pattern or listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Topic pattern to subscribe to cannot be null") if `pattern` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_pattern(
    self_: *mut kafka_consumer_Consumer_t,
    pattern: *const kafka_consumer_SubscriptionPattern_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if pattern.is_null() {
        fail(Error::local_illegal_argument("Topic pattern to subscribe to cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `pattern` is a valid subscription-pattern handle,
    // alive for this expression, the only use of the reference, as `subscription_pattern_ref`
    // requires; the value is cloned.
    let pattern = unsafe { subscription_pattern_ref(pattern, "pattern") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.subscribe_with_pattern(pattern).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_subscribe_with_pattern_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `pattern` - Pattern to subscribe to
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If pattern or listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_pattern_cb(
    self_: *mut kafka_consumer_Consumer_t,
    pattern: *const kafka_consumer_SubscriptionPattern_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_subscribe_with_pattern_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if pattern.is_null() {
        fail(Error::local_illegal_argument("Topic pattern to subscribe to cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `pattern` is a valid subscription-pattern handle,
    // alive for this expression, the only use of the reference, as `subscription_pattern_ref`
    // requires; the value is cloned.
    let pattern = unsafe { subscription_pattern_ref(pattern, "pattern") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_subscribe_with_pattern_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.subscribe_with_pattern(pattern).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `subscribe(SubscriptionPattern pattern, ConsumerRebalanceListener listener)`;
/// see `subscribe_with_topics_listener` for the listener's lifetime.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `pattern` - Pattern to subscribe to
/// - `listener` - Non-`NULL` listener instance to get notifications on partition
///   assignment/revocation for the subscribed topics
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If pattern or listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("RebalanceListener cannot be null") if `listener` is `NULL`.
/// - `LocalIllegalArgumentError` ("Topic pattern to subscribe to cannot be null") if `pattern` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_pattern_listener(
    self_: *mut kafka_consumer_Consumer_t,
    pattern: *const kafka_consumer_SubscriptionPattern_t,
    listener: *mut kafka_consumer_ConsumerRebalanceListener_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if listener.is_null() {
        fail(Error::local_illegal_argument("RebalanceListener cannot be null"));
    }
    if pattern.is_null() {
        fail(Error::local_illegal_argument("Topic pattern to subscribe to cannot be null"));
    }
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `pattern` is a valid subscription-pattern handle,
    // alive for this expression, the only use of the reference, as `subscription_pattern_ref`
    // requires; the value is cloned.
    let pattern = unsafe { subscription_pattern_ref(pattern, "pattern") }.clone();
    // SAFETY: Per this function's `# Safety`, `listener` is a live listener handle, as
    // `listener_adapter` requires; the registration is copied, so the handle is borrowed for this
    // call only. Its `self` stays alive until the registration is released, as
    // `kafka_consumer_ConsumerRebalanceListener_new` documents.
    let listener = unsafe { listener_adapter(listener, Arc::clone(client.delivery())) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.subscribe_with_pattern_listener(pattern, listener).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_subscribe_with_pattern_listener_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `pattern` - Pattern to subscribe to
/// - `listener` - Non-`NULL` listener instance to get notifications on partition
///   assignment/revocation for the subscribed topics
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If pattern or listener is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` If `subscribe()` is called previously with
///   topics, or assign is called previously (without a subsequent call to
///   `kafka_consumer_Consumer_unsubscribe`), or if not configured at-least one partition assignment
///   strategy
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscribe_with_pattern_listener_cb(
    self_: *mut kafka_consumer_Consumer_t,
    pattern: *const kafka_consumer_SubscriptionPattern_t,
    listener: *mut kafka_consumer_ConsumerRebalanceListener_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_subscribe_with_pattern_listener_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if listener.is_null() {
        fail(Error::local_illegal_argument("RebalanceListener cannot be null"));
    }
    if pattern.is_null() {
        fail(Error::local_illegal_argument("Topic pattern to subscribe to cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `pattern` is a valid subscription-pattern handle,
    // alive for this expression, the only use of the reference, as `subscription_pattern_ref`
    // requires; the value is cloned.
    let pattern = unsafe { subscription_pattern_ref(pattern, "pattern") }.clone();
    // SAFETY: Per this function's `# Safety`, `listener` is a live listener handle, as
    // `listener_adapter` requires; the registration is copied, so the handle is borrowed for this
    // call only. Its `self` stays alive until the registration is released, as
    // `kafka_consumer_ConsumerRebalanceListener_new` documents.
    let listener = unsafe { listener_adapter(listener, Arc::clone(client.delivery())) };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_subscribe_with_pattern_listener_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.subscribe_with_pattern_listener(pattern, listener).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `unsubscribe()`: invokes `onPartitionsLost` / `onPartitionsRevoked` as
/// Java does, and keeps the registered listener, which `close` may still call.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Errors
///
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. rebalance
///   callback errors)
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_unsubscribe(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| Box::pin(async move { c.unsubscribe().await })),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_unsubscribe_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. rebalance
///   callback errors)
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_unsubscribe_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_unsubscribe_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_unsubscribe_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.unsubscribe().await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

// ---------------------------------------------------------------------------
// Poll
// ---------------------------------------------------------------------------

/// `poll(Duration timeout)`: `timeout` in milliseconds (negative fails as
/// Java's `IllegalArgumentException`).
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `timeout` - The maximum time to block (must not be greater than `Long::MAX_VALUE`
///   milliseconds)
///
/// # Returns
///
/// map of topic to records since the last fetch for the subscribed list of topics and partitions
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if the offset for a partition or set of
///   partitions is undefined or out of range and no offset reset policy has been configured
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if caller lacks Read access to any of the
///   subscribed topics or to the configured groupId. See the error for more details
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. invalid groupId
///   or session timeout, errors deserializing key/value pairs, your rebalance callback thrown
///   errors, or any new error cases in future versions)
/// - `kafka_common_Error_is_local_illegal_argument_error` if the timeout value is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer is not subscribed to any
///   topics or manually assigned any partitions to consume from
/// - `kafka_common_Error_is_invalid_topic_error` if the current subscription contains any invalid
///   topic (per `Topic::validate`)
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature. Also, if the consumer attempts to
///   subscribe to a SubscriptionPattern via `subscribe` or `subscribe` and the broker doesn't
///   support this feature.
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer instance gets fenced by
///   broker.
///
/// # Translation notes
///
/// WARNING: no `ArithmeticException`: `timeout` is an `int64_t` of milliseconds, so it cannot
/// exceed `Long.MAX_VALUE` milliseconds.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned records are owned by the caller, freed with
/// `kafka_consumer_ConsumerRecords_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_poll(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_consumer_ConsumerRecords_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    let owns = client.owns();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.poll(ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result to,
    // as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |records| box_consumer_records(records, owns.key, owns.value)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_poll_cb_t = Option<
    unsafe extern "C" fn(
        value: *mut kafka_consumer_ConsumerRecords_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ),
>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `timeout` - The maximum time to block (must not be greater than `Long::MAX_VALUE`
///   milliseconds)
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if the offset for a partition or set of
///   partitions is undefined or out of range and no offset reset policy has been configured
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if caller lacks Read access to any of the
///   subscribed topics or to the configured groupId. See the error for more details
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. invalid groupId
///   or session timeout, errors deserializing key/value pairs, your rebalance callback thrown
///   errors, or any new error cases in future versions)
/// - `kafka_common_Error_is_local_illegal_argument_error` if the timeout value is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer is not subscribed to any
///   topics or manually assigned any partitions to consume from
/// - `kafka_common_Error_is_invalid_topic_error` if the current subscription contains any invalid
///   topic (per `Topic::validate`)
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature. Also, if the consumer attempts to
///   subscribe to a SubscriptionPattern via `subscribe` or `subscribe` and the broker doesn't
///   support this feature.
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer instance gets fenced by
///   broker.
///
/// # Translation notes
///
/// WARNING: no `ArithmeticException`: `timeout` is an `int64_t` of milliseconds, so it cannot
/// exceed `Long.MAX_VALUE` milliseconds.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
///
/// The records `cb` receives are owned by `cb`, freed with
/// `kafka_consumer_ConsumerRecords_destroy`.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_poll_cb(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_poll_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    let owns = client.owns();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_poll_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.poll(ms(timeout)?).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |records| {
                    box_consumer_records(records, owns.key, owns.value)
                })
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Commit
// ---------------------------------------------------------------------------

/// `commitSync()`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This fatal error can only occur if you are using automatic group management with
///   `subscribe`, or if there is an active group with the same `group.id` which is using group
///   management. In such cases, when you are trying to commit to partitions that are no longer
///   assigned to this consumer because the consumer is for example no longer part of the group this
///   error would be thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout specified by `default.api.timeout.ms`
///   expires before successful completion of the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| Box::pin(async move { c.commit_sync().await })),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_sync_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This fatal error can only occur if you are using automatic group management with
///   `subscribe`, or if there is an active group with the same `group.id` which is using group
///   management. In such cases, when you are trying to commit to partitions that are no longer
///   assigned to this consumer because the consumer is for example no longer part of the group this
///   error would be thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout specified by `default.api.timeout.ms`
///   expires before successful completion of the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_sync_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_sync_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_sync().await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitSync(Duration timeout)`: `timeout` in milliseconds.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `timeout` - The maximum amount of time to await completion of the offset commit
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.commit_sync_with_timeout(ms(timeout)?).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_sync_with_timeout_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `timeout` - The maximum amount of time to await completion of the offset commit
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_sync_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_sync_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_sync_with_timeout(ms(timeout)?).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitSync(Map<TopicPartition, OffsetAndMetadata> offsets)`: a map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`,
/// copied during the call.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `offsets` must be a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one. `out_err` must be a valid slot
/// pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_offsets(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.commit_sync_with_offsets(offsets).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_sync_with_offsets_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_offsets_cb(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_sync_with_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_sync_with_offsets_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_sync_with_offsets(offsets).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
/// - `timeout` - The maximum amount of time to await completion of the offset commit
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `offsets` must be a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one. `out_err` must be a valid slot
/// pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_offsets_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.commit_sync_with_offsets_timeout(offsets, ms(timeout)?).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_sync_with_offsets_timeout_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
/// - `timeout` - The maximum amount of time to await completion of the offset commit
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried. This can only occur if you are using automatic group management with `subscribe`, or
///   if there is an active group with the same `group.id` which is using group management. In such
///   cases, when you are trying to commit to partitions that are no longer assigned to this
///   consumer because the consumer is for example no longer part of the group this error would be
///   thrown.
/// - `kafka_common_Error_is_rebalance_in_progress_error` if the consumer instance is in the middle
///   of a rebalance so it is not yet determined which partitions would be assigned to the consumer.
///   In such cases you can first complete the rebalance by calling `kafka_consumer_Consumer_poll`
///   and commit can be reconsidered afterwards. NOTE when you reconsider committing after the
///   rebalance, the assigned partitions may have changed, and also for those partitions that are
///   still assigned their fetch positions may have changed too if more records are returned from
///   the `kafka_consumer_Consumer_poll` call, so when you retry committing you should consider
///   updating the passed in `offset` parameter.
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the committed offset is negative
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors (e.g. if offset
///   metadata is too large or if the topic does not exist).
/// - `kafka_common_Error_is_timeout_error` if the timeout expires before successful completion of
///   the offset commit
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_sync_with_offsets_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_sync_with_offsets_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_sync_with_offsets_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_sync_with_offsets_timeout(offsets, ms(timeout)?).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitAsync()`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| Box::pin(async move { c.commit_async().await })),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_async_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_async_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_async_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_async().await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitAsync(OffsetCommitCallback callback)`: the callback
/// registration is copied during the call; its `self` must stay alive
/// until `onComplete` has fired (or the consumer is destroyed).
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `callback` - Callback to invoke when the commit completes
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async_with_callback(
    self_: *mut kafka_consumer_Consumer_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.commit_async_with_callback(callback).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_async_with_callback_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `callback` - Callback to invoke when the commit completes
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async_with_callback_cb(
    self_: *mut kafka_consumer_Consumer_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_async_with_callback_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_async_with_callback_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_async_with_callback(callback).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `commitAsync(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback callback)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
/// - `callback` - Callback to invoke when the commit completes
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `offsets` must be a valid map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one. `out_err` must be a valid slot
/// pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async_with_offsets_callback(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.commit_async_with_offsets_callback(offsets, callback).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_commit_async_with_offsets_callback_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `offsets` - A map of offsets by partition with associated metadata. This map will be copied
///   internally, so it is safe to mutate the map after returning.
/// - `callback` - Callback to invoke when the commit completes
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_fenced_instance_id_error` if this consumer is using the classic group
///   protocol and this instance gets fenced by broker.
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_commit_async_with_offsets_callback_cb(
    self_: *mut kafka_consumer_Consumer_t,
    offsets: *const kafka_Map_t,
    callback: *mut kafka_consumer_OffsetCommitCallback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_commit_async_with_offsets_callback_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a valid map of
    // `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *` that no other
    // call mutates during this one, as `map_offset_and_metadata` requires; the entries are copied,
    // so the borrow lasts for this call only.
    let offsets = unsafe { map_offset_and_metadata(offsets, "offsets") };
    // SAFETY: Per this function's `# Safety`, `callback` is a live callback handle, as
    // `commit_callback_adapter` requires; the registration is copied, so the handle is borrowed for
    // this call only. Its `self` stays alive until `onComplete` fires, as
    // `kafka_consumer_OffsetCommitCallback_new` documents.
    let callback = unsafe { commit_callback_adapter(callback, Arc::clone(client.delivery())) };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_commit_async_with_offsets_callback_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.commit_async_with_offsets_callback(offsets, callback).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

// ---------------------------------------------------------------------------
// Seek / position
// ---------------------------------------------------------------------------

/// `seek(TopicPartition partition, long offset)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partition` - the TopicPartition on which the seek will be performed.
/// - `offset` - the next offset returned by poll().
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if the provided offset is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_with_offset(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    offset: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.seek_with_offset(partition, offset).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_seek_with_offset_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - the TopicPartition on which the seek will be performed.
/// - `offset` - the next offset returned by poll().
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if the provided offset is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_with_offset_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    offset: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_seek_with_offset_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_seek_with_offset_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.seek_with_offset(partition, offset).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `seek(TopicPartition partition, OffsetAndMetadata offsetAndMetadata)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partition` - the TopicPartition on which the seek will be performed.
/// - `offset_and_metadata` - the next offset returned by poll(), with its
///   leader epoch.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if the provided offset is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_with_offset_and_metadata(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    offset_and_metadata: *const kafka_consumer_OffsetAndMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `offset_and_metadata` is a valid offset-and-metadata
    // handle, alive for this expression, the only use of the reference, as
    // `offset_and_metadata_ref` requires; the value is cloned.
    let offset_and_metadata = unsafe { offset_and_metadata_ref(offset_and_metadata, "offset_and_metadata") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.seek_with_offset_and_metadata(partition, offset_and_metadata).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_seek_with_offset_and_metadata_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - the TopicPartition on which the seek will be performed.
/// - `offset_and_metadata` - the next offset returned by poll(), with its
///   leader epoch.
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if the provided offset is negative
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_with_offset_and_metadata_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    offset_and_metadata: *const kafka_consumer_OffsetAndMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_seek_with_offset_and_metadata_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `offset_and_metadata` is a valid offset-and-metadata
    // handle, alive for this expression, the only use of the reference, as
    // `offset_and_metadata_ref` requires; the value is cloned.
    let offset_and_metadata = unsafe { offset_and_metadata_ref(offset_and_metadata, "offset_and_metadata") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_seek_with_offset_and_metadata_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.seek_with_offset_and_metadata(partition, offset_and_metadata).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `seekToBeginning(Collection<TopicPartition>)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partitions` - The partitions to seek
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `partitions` is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Partitions collection cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_to_beginning(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.seek_to_beginning(&partitions).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_seek_to_beginning_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions to seek
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `partitions` is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_to_beginning_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_seek_to_beginning_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_seek_to_beginning_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.seek_to_beginning(&partitions).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `seekToEnd(Collection<TopicPartition>)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partitions` - The partitions to seek
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `partitions` is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Partitions collection cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_to_end(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.seek_to_end(&partitions).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_seek_to_end_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions to seek
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` if `partitions` is `NULL`
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_seek_to_end_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_seek_to_end_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_illegal_argument("Partitions collection cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_seek_to_end_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.seek_to_end(&partitions).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `position(TopicPartition partition)`.
///
/// Blocking; the value is returned; on failure the error
/// is stored in `*out_err`.
///
/// # Parameters
///
/// - `partition` - The partition to get the position for
///
/// # Returns
///
/// The current position of the consumer (that is, the offset of the next record to be fetched)
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if no offset is currently defined for
///   the partition
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the position cannot be determined before the timeout
///   specified by `default.api.timeout.ms` expires
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_position(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i64 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.position(&partition).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result
    // to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |v| v) }
}

/// The completion of the `_cb` twin: `value` on success, `-1` beside
/// an owned `error` otherwise.
pub type kafka_consumer_Consumer_position_cb_t =
    Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - The partition to get the position for
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if no offset is currently defined for
///   the partition
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the position cannot be determined before the timeout
///   specified by `default.api.timeout.ms` expires
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_i64` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_i64` requires.
    unsafe { deliver_panic_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_position_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_position_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_position_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.position(&partition).await }),
            move |client, result| deliver_i64(client, cb, opaque, result),
        )
    }
}

/// `position(TopicPartition partition, Duration timeout)`.
///
/// Blocking; the value is returned; on failure the error
/// is stored in `*out_err`.
///
/// # Parameters
///
/// - `partition` - The partition to get the position for
/// - `timeout` - The maximum amount of time to await determination of the current position
///
/// # Returns
///
/// The current position of the consumer (that is, the offset of the next record to be fetched)
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if no offset is currently defined for
///   the partition
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_timeout_error` if the position cannot be determined before the passed
///   timeout expires
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_position_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i64 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.position_with_timeout(&partition, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to
    // write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |v| v) }
}

/// The completion of the `_cb` twin: `value` on success, `-1` beside
/// an owned `error` otherwise.
pub type kafka_consumer_Consumer_position_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partition` - The partition to get the position for
/// - `timeout` - The maximum amount of time to await determination of the current position
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the provided TopicPartition is not
///   assigned to this consumer
/// - `kafka_common_Error_is_consumer_invalid_offset_error` if no offset is currently defined for
///   the partition
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_timeout_error` if the position cannot be determined before the passed
///   timeout expires
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_i64` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_i64` requires.
    unsafe { deliver_panic_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_position_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partition: *const kafka_common_TopicPartition_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_position_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partition` is a valid topic-partition handle, alive
    // for this expression, the only use of the reference, as `topic_partition_ref` requires; the
    // value is cloned.
    let partition = unsafe { topic_partition_ref(partition, "partition") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_position_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.position_with_timeout(&partition, ms(timeout)?).await }),
            move |client, result| deliver_i64(client, cb, opaque, result),
        )
    }
}

/// `committed(Set<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - The partitions to check
///
/// # Returns
///
/// The latest committed offsets for the given partitions; `NULL` will be returned for the partition
/// if there is no such message.
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the committed offset cannot be found before the
///   timeout specified by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_committed(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.committed(&partitions).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| nullable_offset_and_metadata_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_committed_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions to check
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` if the consumer attempts to fetch stable
///   offsets when the broker doesn't support this feature
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the committed offset cannot be found before the
///   timeout specified by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_committed_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_committed_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_committed_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.committed(&partitions).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| {
                    nullable_offset_and_metadata_map(&offsets)
                })
            },
        )
    }
}

/// `committed(Set<TopicPartition> partitions, Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - The partitions to check
/// - `timeout` - The maximum amount of time to await the latest committed offsets
///
/// # Returns
///
/// The latest committed offsets for the given partitions; `NULL` will be returned for the partition
/// if there is no such message.
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the committed offset cannot be found before
///   expiration of the timeout
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_committed_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.committed_with_timeout(&partitions, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to
    // write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| nullable_offset_and_metadata_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_committed_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions to check
/// - `timeout` - The maximum amount of time to await the latest committed offsets
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic or to the
///   configured groupId. See the error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the committed offset cannot be found before
///   expiration of the timeout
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_committed_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_committed_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_committed_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.committed_with_timeout(&partitions, ms(timeout)?).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| {
                    nullable_offset_and_metadata_map(&offsets)
                })
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

/// `Map<String, List<PartitionInfo>>` as an owned map of owned `char *` to
/// owned `kafka_List_t *` of owned `kafka_common_PartitionInfo_t *`, topics
/// sorted.
pub(crate) fn topic_partition_info_map(topics: HashMap<String, Vec<crate::common::PartitionInfo>>) -> *mut kafka_Map_t {
    let mut entries: Vec<_> = topics.into_iter().collect();
    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    box_string_keyed_map(
        entries
            .into_iter()
            .map(|(topic, infos)| (topic, partition_info_list(&infos) as *mut c_void)),
        Some(destroy_list_element),
    )
}

/// Frees a list handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned list handle not yet destroyed.
unsafe fn destroy_list_element(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned list handle not yet destroyed,
    // which is what `kafka_List_destroy` requires.
    unsafe { kafka_List_destroy(element as *mut kafka_List_t) }
}

/// `partitionsFor(String topic)`: a list of `kafka_common_PartitionInfo_t *`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
///
/// # Returns
///
/// The list of partitions, which will be empty when the given topic is not found. Note: when both
/// the broker config `auto.create.topics.enable` and the consumer config `allow.auto.create.topics`
/// are `true`, this method may return an empty list even though the topic is being auto-created in
/// the background. Callers should not assume the topic does not exist based solely on an empty
/// result.
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `topic` must be a NUL-terminated string. `out_err`
/// must be a valid slot pointing at null.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_partitions_for(
    self_: *mut kafka_consumer_Consumer_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.partitions_for(&topic).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |infos| partition_info_list(&infos)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_partitions_for_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_List_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_partitions_for_cb(
    self_: *mut kafka_consumer_Consumer_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_partitions_for_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_partitions_for_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.partitions_for(&topic).await }),
            move |client, result| deliver_ptr(client, cb, opaque, result, move |infos| partition_info_list(&infos)),
        )
    }
}

/// `partitionsFor(String topic, Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
/// - `timeout` - The maximum of time to await topic metadata
///
/// # Returns
///
/// The list of partitions, which will be empty when the given topic is not found. Note: when both
/// the broker config `auto.create.topics.enable` and the consumer config `allow.auto.create.topics`
/// are `true`, this method may return an empty list even though the topic is being auto-created in
/// the background. Callers should not assume the topic does not exist based solely on an empty
/// result.
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_timeout_error` if topic metadata cannot be fetched before expiration of
///   the passed timeout
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `topic` must be a NUL-terminated string. `out_err`
/// must be a valid slot pointing at null.
///
/// The returned list is owned by the caller, freed with `kafka_List_destroy`, which also frees its
/// elements.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_partitions_for_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    topic: *const c_char,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.partitions_for_with_timeout(&topic, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer
    // to write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |infos| partition_info_list(&infos)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_partitions_for_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_List_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
/// - `timeout` - The maximum of time to await topic metadata
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_timeout_error` if topic metadata cannot be fetched before expiration of
///   the passed timeout
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_partitions_for_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    topic: *const c_char,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_partitions_for_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires; it is copied.
    let topic = unsafe { require_str(topic, "topic") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_partitions_for_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.partitions_for_with_timeout(&topic, ms(timeout)?).await }),
            move |client, result| deliver_ptr(client, cb, opaque, result, move |infos| partition_info_list(&infos)),
        )
    }
}

/// `listTopics()`: a map of `char *` to `kafka_List_t *` of
/// `kafka_common_PartitionInfo_t *`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Returns
///
/// The map of topics and its partitions
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_list_topics(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe { run(self_, cancellation, move |c| Box::pin(async move { c.list_topics().await })) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, topic_partition_info_map) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_list_topics_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_list_topics_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_list_topics_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_list_topics_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.list_topics().await }),
            move |client, result| deliver_ptr(client, cb, opaque, result, topic_partition_info_map),
        )
    }
}

/// `listTopics(Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `timeout` - The maximum time this operation will block to fetch topic metadata
///
/// # Returns
///
/// The map of topics and its partitions
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_timeout_error` if the topic metadata could not be fetched before
///   expiration of the passed timeout
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values, the lists' elements included.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_list_topics_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_Map_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.list_topics_with_timeout(ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to
    // write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, topic_partition_info_map) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_list_topics_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `timeout` - The maximum time this operation will block to fetch topic metadata
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_timeout_error` if the topic metadata could not be fetched before
///   expiration of the passed timeout
/// - `kafka_common_Error_is_kafka_error` for any other unrecoverable errors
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_list_topics_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_list_topics_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_list_topics_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.list_topics_with_timeout(ms(timeout)?).await }),
            move |client, result| deliver_ptr(client, cb, opaque, result, topic_partition_info_map),
        )
    }
}

/// `offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch)`: the
/// input maps `kafka_common_TopicPartition_t *` to `int64_t *`; the result
/// maps `kafka_common_TopicPartition_t *` to
/// `kafka_consumer_OffsetAndTimestamp_t *`, `NULL` for an unresolved partition.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `timestamps_to_search` - the mapping from partition to the timestamp to look up.
///
/// # Returns
///
/// a mapping from partition to the timestamp and offset of the first message with timestamp greater
/// than or equal to the target timestamp. If the timestamp and offset for a specific partition
/// cannot be found within the default timeout, and no corresponding message exists, the entry in
/// the returned map will be `NULL`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the target timestamp is negative
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_unsupported_version_error` if the broker does not support looking up
///   the offsets by timestamp
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Panics
///
/// - `LocalNullPointerError` ("Timestamps to search cannot be null") if `timestamps_to_search` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `timestamps_to_search` must be a valid map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`. `out_err` must be a valid
/// slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_offsets_for_times(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.offsets_for_times(timestamps_to_search).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| offset_and_timestamp_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_offsets_for_times_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
/// `cb` receives the map of the blocking form, `NULL` for an unresolved partition.
///
/// # Parameters
///
/// - `timestamps_to_search` - the mapping from partition to the timestamp to look up.
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the target timestamp is negative
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires.
/// - `kafka_common_Error_is_unsupported_version_error` if the broker does not support looking up
///   the offsets by timestamp
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_offsets_for_times_cb(
    self_: *mut kafka_consumer_Consumer_t,
    timestamps_to_search: *const kafka_Map_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_offsets_for_times_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_offsets_for_times_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.offsets_for_times(timestamps_to_search).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| offset_and_timestamp_map(&offsets))
            },
        )
    }
}

/// `offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch, Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `timestamps_to_search` - the mapping from partition to the timestamp to look up.
/// - `timeout` - The maximum amount of time to await retrieval of the offsets
///
/// # Returns
///
/// a mapping from partition to the timestamp and offset of the first message with timestamp greater
/// than or equal to the target timestamp. If the timestamp and offset for a specific partition
/// cannot be found within timeout, and no corresponding message exists, the entry in the returned
/// map will be `NULL`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the target timestamp is negative
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the passed timeout
/// - `kafka_common_Error_is_unsupported_version_error` if the broker does not support looking up
///   the offsets by timestamp
///
/// # Panics
///
/// - `LocalNullPointerError` ("Timestamps to search cannot be null") if `timestamps_to_search` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `timestamps_to_search` must be a valid map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`. `out_err` must be a valid
/// slot pointing at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_offsets_for_times_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.offsets_for_times_with_timeout(timestamps_to_search, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid
    // pointer to write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| offset_and_timestamp_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_offsets_for_times_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
/// `cb` receives the map of the blocking form, `NULL` for an unresolved partition.
///
/// # Parameters
///
/// - `timestamps_to_search` - the mapping from partition to the timestamp to look up.
/// - `timeout` - The maximum amount of time to await retrieval of the offsets
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_local_illegal_argument_error` if the target timestamp is negative
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the passed timeout
/// - `kafka_common_Error_is_unsupported_version_error` if the broker does not support looking up
///   the offsets by timestamp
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_offsets_for_times_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    timestamps_to_search: *const kafka_Map_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_offsets_for_times_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if timestamps_to_search.is_null() {
        fail(Error::local_null_pointer("Timestamps to search cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `timestamps_to_search` is a valid map of
    // `kafka_common_TopicPartition_t *` to `int64_t *`, as `map_topic_partition_i64` requires; the
    // entries are copied, so the borrow lasts for this call only.
    let timestamps_to_search = unsafe { map_topic_partition_i64(timestamps_to_search, "timestamps_to_search") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_offsets_for_times_with_timeout_cb",
            self_,
            cancellation,
            move |c| {
                Box::pin(async move { c.offsets_for_times_with_timeout(timestamps_to_search, ms(timeout)?).await })
            },
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| offset_and_timestamp_map(&offsets))
            },
        )
    }
}

/// `beginningOffsets(Collection<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the earliest offsets.
///
/// # Returns
///
/// The earliest available offsets for the given partitions
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the configured `default.api.timeout.ms`
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_beginning_offsets(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.beginning_offsets(&partitions).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write
    // the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_beginning_offsets_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the earliest offsets.
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the configured `default.api.timeout.ms`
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_beginning_offsets_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_beginning_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_beginning_offsets_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.beginning_offsets(&partitions).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets))
            },
        )
    }
}

/// `beginningOffsets(Collection<TopicPartition> partitions, Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the earliest offsets
/// - `timeout` - The maximum amount of time to await retrieval of the beginning offsets
///
/// # Returns
///
/// The earliest available offsets for the given partitions, and it will return empty map if zero
/// timeout is provided
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the passed timeout
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_beginning_offsets_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.beginning_offsets_with_timeout(&partitions, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid
    // pointer to write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_beginning_offsets_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the earliest offsets
/// - `timeout` - The maximum amount of time to await retrieval of the beginning offsets
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before
///   expiration of the passed timeout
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_beginning_offsets_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_beginning_offsets_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_beginning_offsets_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.beginning_offsets_with_timeout(&partitions, ms(timeout)?).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets))
            },
        )
    }
}

/// `endOffsets(Collection<TopicPartition> partitions)`: a map of
/// `kafka_common_TopicPartition_t *` to `int64_t *`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the end offsets.
///
/// # Returns
///
/// The end offsets for the given partitions.
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_end_offsets(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.end_offsets(&partitions).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_end_offsets_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the end offsets.
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offset metadata could not be fetched before the
///   amount of time allocated by `default.api.timeout.ms` expires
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_end_offsets_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_end_offsets_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_end_offsets_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.end_offsets(&partitions).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets))
            },
        )
    }
}

/// `endOffsets(Collection<TopicPartition> partitions, Duration timeout)`.
///
/// Blocking; on failure the error is stored in `*out_err`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the end offsets.
/// - `timeout` - The maximum amount of time to await retrieval of the end offsets
///
/// # Returns
///
/// The end offsets for the given partitions, and it will return empty map if zero timeout is
/// provided
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offsets could not be fetched before expiration of
///   the passed timeout
///
/// # Panics
///
/// - `LocalNullPointerError` ("Partitions cannot be null") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
///
/// The returned map is owned by the caller, freed with `kafka_Map_destroy`, which also frees its
/// keys and values.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_end_offsets_with_timeout(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.end_offsets_with_timeout(&partitions, ms(timeout)?).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to
    // write the result to, as `deliver_value` requires.
    unsafe { deliver_value(result, out_err, |offsets| topic_partition_i64_map(&offsets)) }
}

/// The completion of the `_cb` twin: the owned `value` on success,
/// `NULL` beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_end_offsets_with_timeout_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_Map_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - the partitions to get the end offsets.
/// - `timeout` - The maximum amount of time to await retrieval of the end offsets
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the topic(s). See the error
///   for more details
/// - `kafka_common_Error_is_timeout_error` if the offsets could not be fetched before expiration of
///   the passed timeout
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
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_ptr` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_end_offsets_with_timeout_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_end_offsets_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("Partitions cannot be null"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_end_offsets_with_timeout_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.end_offsets_with_timeout(&partitions, ms(timeout)?).await }),
            move |client, result| {
                deliver_ptr(client, cb, opaque, result, move |offsets| topic_partition_i64_map(&offsets))
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Flow control / lifecycle
// ---------------------------------------------------------------------------

/// `pause(Collection<TopicPartition>)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partitions` - The partitions which should be paused
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Panics
///
/// - `LocalNullPointerError` ("The partitions to pause must be nonnull") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_pause(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.pause(&partitions).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_pause_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions which should be paused
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_pause_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_pause_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to pause must be nonnull"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_pause_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.pause(&partitions).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `resume(Collection<TopicPartition>)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `partitions` - The partitions which should be resumed
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Panics
///
/// - `LocalNullPointerError` ("The partitions to resume must be nonnull") if `partitions` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `partitions` must be a valid list of
/// `kafka_common_TopicPartition_t *`. `out_err` must be a valid slot pointing
/// at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_resume(
    self_: *mut kafka_consumer_Consumer_t,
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
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.resume(&partitions).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_resume_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `partitions` - The partitions which should be resumed
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if any of the provided partitions are not
///   currently assigned to this consumer
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_resume_cb(
    self_: *mut kafka_consumer_Consumer_t,
    partitions: *const kafka_List_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_resume_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    if partitions.is_null() {
        fail(Error::local_null_pointer("The partitions to resume must be nonnull"));
    }
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `partitions` is a valid list of
    // `kafka_common_TopicPartition_t *`, as `list_topic_partitions` requires; the values are
    // cloned, so the borrow lasts for this call only.
    let partitions = unsafe { list_topic_partitions(partitions, "partitions") };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_resume_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.resume(&partitions).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `enforceRebalance()`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer does not use group
///   subscription
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_enforce_rebalance(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.enforce_rebalance().await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_enforce_rebalance_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer does not use group
///   subscription
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_enforce_rebalance_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_enforce_rebalance_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_enforce_rebalance_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.enforce_rebalance().await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `enforceRebalance(String reason)`.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// # Parameters
///
/// - `reason` - The reason why the new rebalance is needed.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer does not use group
///   subscription
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `reason` must be a NUL-terminated string. `out_err`
/// must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_enforce_rebalance_with_reason(
    self_: *mut kafka_consumer_Consumer_t,
    reason: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `reason` is a NUL-terminated string, as
    // `c_str_to_string` requires; it is copied.
    let reason = unsafe { c_str_to_string(reason) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run(self_, cancellation, move |c| {
                Box::pin(async move { c.enforce_rebalance_with_reason(&reason).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_enforce_rebalance_with_reason_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `reason` - The reason why the new rebalance is needed.
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the consumer does not use group
///   subscription
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_enforce_rebalance_with_reason_cb(
    self_: *mut kafka_consumer_Consumer_t,
    reason: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_enforce_rebalance_with_reason_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `reason` is a NUL-terminated string, as
    // `c_str_to_string` requires; it is copied.
    let reason = unsafe { c_str_to_string(reason) };
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_enforce_rebalance_with_reason_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.enforce_rebalance_with_reason(&reason).await }),
            move |client, result| deliver_void(client, cb, opaque, result),
        )
    }
}

/// `close()`: `close(CloseOptions)` with the defaults. The handle stays
/// valid, to be destroyed afterwards.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// A cancelled `cancellation_token` stops the close's waits from then on, as
/// Java's interrupt does; the close goes on and reports the first one's
/// `kafka_common_Error_is_interrupt_error` error unless an earlier one came first.
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other error during close (e.g., errors thrown from
///   rebalance callbacks or commit callbacks from previous asynchronous commits)
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_close(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run_close(self_, cancellation, move |c| Box::pin(async move { c.close().await })),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_close_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// A cancelled `cancellation_token` stops the close's waits from then on, as
/// Java's interrupt does; the close goes on and reports the first one's
/// `kafka_common_Error_is_interrupt_error` error unless an earlier one came first.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other error during close (e.g., errors thrown from
///   rebalance callbacks or commit callbacks from previous asynchronous commits)
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_close_cb(
    self_: *mut kafka_consumer_Consumer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_close_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_close_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.close().await }),
            move |client, result| {
                client.retire_after_close();
                deliver_void(client, cb, opaque, result)
            },
        )
    }
}

/// `close(CloseOptions options)`: the options are copied during the call.
///
/// Blocking: the interface methods it triggers
/// run on the calling thread. A call while another operation is in
/// flight fails with the `ConcurrentModificationException`
/// translation (`LocalConcurrentModification`).
///
/// A cancelled `cancellation_token` stops the close's waits from then on, as
/// Java's interrupt does; the close goes on and reports the first one's
/// `kafka_common_Error_is_interrupt_error` error unless an earlier one came first.
///
/// # Parameters
///
/// - `options` - see `kafka_consumer_CloseOptions_t`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If the `option` timeout is negative
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other error during close (e.g., errors thrown from
///   rebalance callbacks or commit callbacks from previous asynchronous commits)
///
/// # Safety
///
/// `self_` must be a live consumer handle and the other parameters valid for
/// their documented types. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_close_with_options(
    self_: *mut kafka_consumer_Consumer_t,
    options: *const kafka_consumer_CloseOptions_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `options` is a valid close-options handle, alive for
    // this expression, the only use of the reference; no setter runs on it meanwhile, since the
    // setters' `# Safety` excludes any other call using the handle at the same time, so
    // `close_options_ref`'s requirement holds. The value is cloned.
    let options = unsafe { close_options_ref(options, "options") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    unsafe {
        deliver_unit(
            run_close(self_, cancellation, move |c| {
                Box::pin(async move { c.close_with_options(options).await })
            }),
            out_err,
        )
    }
}

/// The completion of the `_cb` twin: `error` is `NULL` on success,
/// owned otherwise.
pub type kafka_consumer_Consumer_close_with_options_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// A cancelled `cancellation_token` stops the close's waits from then on, as
/// Java's interrupt does; the close goes on and reports the first one's
/// `kafka_common_Error_is_interrupt_error` error unless an earlier one came first.
///
/// # Parameters
///
/// - `options` - see `kafka_consumer_CloseOptions_t`
/// - `cb` - the completion, receiving the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_argument_error` If the `option` timeout is negative
/// - `kafka_common_Error_is_wakeup_error` if `kafka_consumer_Consumer_wakeup` is called before or
///   while this function is called
/// - `kafka_common_Error_is_interrupt_error` if the calling thread is interrupted before or while
///   this function is called
/// - `kafka_common_Error_is_kafka_error` for any other error during close (e.g., errors thrown from
///   rebalance callbacks or commit callbacks from previous asynchronous commits)
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_void` queues when `acquire` fails, or to the task `Client::spawn` registers;
    // nothing that can panic runs after either. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_close_with_options_cb(
    self_: *mut kafka_consumer_Consumer_t,
    options: *const kafka_consumer_CloseOptions_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_close_with_options_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `options` is a valid close-options handle, alive for
    // this expression, the only use of the reference; no setter runs on it meanwhile, since the
    // setters' `# Safety` excludes any other call using the handle at the same time, so
    // `close_options_ref`'s requirement holds. The value is cloned.
    let options = unsafe { close_options_ref(options, "options") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_close_with_options_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.close_with_options(options).await }),
            move |client, result| {
                client.retire_after_close();
                deliver_void(client, cb, opaque, result)
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Sync methods
// ---------------------------------------------------------------------------

/// Reads the consumer under the single-owner flag, or fails with the
/// `LOCAL_CONCURRENT_MODIFICATION` Java's `acquire()` throws when another
/// call holds it (see the module docs).
///
/// # Safety
///
/// `self_` must be a live handle, as [`client_ref`] describes, kept alive for
/// this call.
unsafe fn read<T>(self_: *mut kafka_consumer_Consumer_t, f: impl FnOnce(&mut DynConsumer) -> T) -> Result<T, Error> {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `client_ref` requires. Exclusive access to the consumer comes from `acquire`, not from
    // this reference.
    let client = unsafe { client_ref(self_, "self_") };
    let mut guard = client.acquire()?;
    Ok(f(guard.consumer_mut()))
}

/// Get the set of partitions currently assigned to this consumer.
///
/// # Returns
///
/// An immutable snapshot of the set of partitions currently assigned to this consumer,
/// sorted by topic and partition
///
/// # Errors
///
/// - `kafka_common_Error_is_local_concurrent_modification_error` while another call
///   holds the consumer, as Java's `acquire()` fails
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is closed:
///   the Rust panic, caught
///
/// # Safety
///
/// `self_` must be a live handle and `out_err` a valid slot pointing at null. The
/// list of `kafka_common_TopicPartition_t *` is owned by the caller.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_assignment(
    self_: *mut kafka_consumer_Consumer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `read` requires.
    let assignment = unsafe { read(self_, |c| c.assignment()) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(assignment, out_err, |a| sorted_topic_partition_list(a.iter())) }
}

/// Get the current subscription.
///
/// # Returns
///
/// An immutable snapshot of the set of topics currently subscribed to, sorted
///
/// # Errors
///
/// - `kafka_common_Error_is_local_concurrent_modification_error` while another call
///   holds the consumer, as Java's `acquire()` fails
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is closed:
///   the Rust panic, caught
///
/// # Safety
///
/// `self_` must be a live handle and `out_err` a valid slot pointing at null. The
/// list of `char *` is owned by the caller.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_subscription(
    self_: *mut kafka_consumer_Consumer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `read` requires.
    let subscription = unsafe { read(self_, |c| c.subscription()) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(subscription, out_err, |s| sorted_string_list(s.iter())) }
}

/// Get the set of partitions that were previously paused by a call to
/// `kafka_consumer_Consumer_pause`.
///
/// # Returns
///
/// The set of paused partitions, sorted
///
/// # Errors
///
/// - `kafka_common_Error_is_local_concurrent_modification_error` while another call
///   holds the consumer, as Java's `acquire()` fails
/// - `kafka_common_Error_is_local_illegal_state_error` once the consumer is closed:
///   the Rust panic, caught
///
/// # Safety
///
/// `self_` must be a live handle and `out_err` a valid slot pointing at null. The
/// list of `kafka_common_TopicPartition_t *` is owned by the caller.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_paused(
    self_: *mut kafka_consumer_Consumer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `read` requires.
    let paused = unsafe { read(self_, |c| c.paused()) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result
    // to, as `deliver_value` requires.
    unsafe { deliver_value(paused, out_err, |p| sorted_topic_partition_list(p.iter())) }
}

/// Get the consumer's current lag on the partition. Returns an "empty" lag if
/// the lag is not known, for example if there is no position yet, or if the end
/// offset is not known yet.
///
/// This method uses locally cached metadata. If the log end offset is not known
/// yet, it triggers a request to fetch the log end offset, but returns
/// immediately.
///
/// # Parameters
///
/// - `topic_partition` - The partition to get the lag for.
/// - `out_lag` - receives the lag, when it is known
///
/// # Returns
///
/// This `Consumer` instance's current lag for the given partition: 1 with the lag
/// in `*out_lag`, or 0 for an empty lag (or a failure), `*out_lag` then left
/// unwritten.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the `topicPartition` is
///   not assigned, or the consumer is closed
/// - `kafka_common_Error_is_local_concurrent_modification_error` while another call
///   holds the consumer, as Java's `acquire()` fails
///
/// # Translation notes
///
/// The lag can be negative, so a flag tells an empty one from a value.
///
/// # Safety
///
/// `self_` must be a live consumer handle, `topic_partition` a valid handle,
/// `out_lag` a valid pointer to write to and `out_err` a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_current_lag(
    self_: *mut kafka_consumer_Consumer_t,
    topic_partition: *const kafka_common_TopicPartition_t,
    out_lag: *mut i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> i8 {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // Blocking: it waits for the background task to answer its `CurrentLagEvent`, as Java's
    // `addAndGet`.
    // SAFETY: Per this function's `# Safety`, `topic_partition` is a valid topic-partition handle,
    // alive for this expression, the only use of the reference, as `topic_partition_ref` requires;
    // the value is cloned.
    let partition = unsafe { topic_partition_ref(topic_partition, "topic_partition") }.clone();
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, kept alive for
    // this call, as `run` requires.
    let result = unsafe {
        run(self_, cancellation, move |c| {
            Box::pin(async move { c.current_lag(&partition).await })
        })
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the result
    // to, as `deliver_value` requires, and `out_lag` a valid pointer to write the lag to.
    unsafe { deliver_value(result, out_err, |lag| present_lag(lag, out_lag)) }
}

/// Stores a present lag in `*out_lag` and returns the presence flag of the
/// blocking `current_lag` entry points: 1 when present, 0 when empty.
///
/// # Safety
///
/// `out_lag` must be a valid pointer to write to.
pub(crate) unsafe fn present_lag(lag: Option<i64>, out_lag: *mut i64) -> i8 {
    match lag {
        Some(lag) => {
            // SAFETY: Per this function's `# Safety`, `out_lag` is a valid pointer to write to.
            unsafe { out_lag.write(lag) };
            1
        },
        None => 0,
    }
}

/// The completion of the `_cb` twin: `present` 1 with the `lag`, or `present` 0
/// and a `lag` of 0 for `OptionalLong.empty()`, beside a null `error` on
/// success; `present` 0 and a `lag` of 0 beside an owned `error` otherwise.
pub type kafka_consumer_Consumer_current_lag_cb_t =
    Option<unsafe extern "C" fn(present: i8, lag: i64, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The non-blocking twin: the operation runs
/// on the client's runtime, the interface methods it triggers and
/// `cb` itself are queued for `kafka_consumer_Consumer__execute_callbacks`.
///
/// # Parameters
///
/// - `topic_partition` - The partition to get the lag for.
/// - `cb` - the completion, receiving the value and the error, `NULL` on success
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if the `topicPartition` is not assigned
///
/// # Safety
///
/// As the blocking form; `cb` must stay valid until it fires.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading the arguments comes
    // first and hands nothing over; the body hands `cb` over only as the last step of `run_cb`: to
    // the job `deliver_optional_i64` queues when `acquire` fails, or to the task `Client::spawn`
    // registers; nothing that can panic runs after either. So `cb` has not fired for this
    // `opaque`, as `deliver_panic_optional_i64` requires.
    unsafe { deliver_panic_optional_i64(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_current_lag_cb(
    self_: *mut kafka_consumer_Consumer_t,
    topic_partition: *const kafka_common_TopicPartition_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_consumer_Consumer_current_lag_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `topic_partition` is a valid topic-partition handle,
    // alive for this expression, the only use of the reference, as `topic_partition_ref` requires;
    // the value is cloned.
    let partition = unsafe { topic_partition_ref(topic_partition, "topic_partition") }.clone();
    let opaque = SendPtr(opaque);
    // SAFETY: Per this function's `# Safety`, `self_` is a live consumer handle, as `run_cb`
    // requires; `run_cb` uses it only before it returns, cloning the `Arc` for the task it spawns.
    unsafe {
        run_cb(
            "kafka_consumer_Consumer_current_lag_cb",
            self_,
            cancellation,
            move |c| Box::pin(async move { c.current_lag(&partition).await }),
            move |client, result| deliver_optional_i64(client, cb, opaque, result),
        )
    }
}

/// Get the metrics kept by the consumer.
///
/// The returned map is an unmodifiable live view of the metrics. Changes to the
/// underlying metrics will be reflected in the returned map.
///
/// # Returns
///
/// An unmodifiable live view of the map of metrics currently maintained by the
/// consumer, from `kafka_common_MetricName_t *` to
/// `kafka_common_metrics_KafkaMetric_t *`.
///
/// # Safety
///
/// `self_` must be a live handle. The returned view is owned by the caller,
/// freed with `kafka_common_metrics_MetricsView_destroy`, and stays valid after
/// the consumer is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_metrics(
    self_: *const kafka_consumer_Consumer_t,
) -> *mut kafka_common_metrics_MetricsView_t {
    // Read through the consumer's handle, not the single-owner flag, so it answers while another
    // call holds the consumer: Java's `AsyncKafkaConsumer.metrics()` takes no `acquire()`.
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // as `client_ref` requires; the handle it reads through is shared state, never the consumer an
    // operation may be borrowing.
    box_metrics_view(unsafe { client_ref(self_, "self_") }.handle().metrics())
}

/// Return the current group metadata associated with this consumer.
///
/// # Returns
///
/// consumer group metadata
///
/// # Errors
///
/// - `kafka_common_Error_is_local_concurrent_modification_error` while another call
///   holds the consumer, as Java's `acquire()` fails
/// - `kafka_common_Error_is_local_illegal_state_error` once closed, or with
///   `InvalidGroupIdError`'s message without a group (a caught panic)
///
/// # Safety
///
/// `self_` must be a live handle and `out_err` a valid slot pointing at null. The
/// metadata is owned by the caller, freed with
/// `kafka_consumer_ConsumerGroupMetadata_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_group_metadata(
    self_: *mut kafka_consumer_Consumer_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_consumer_ConsumerGroupMetadata_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, kept alive for this call,
    // as `read` requires.
    let metadata = unsafe { read(self_, |c| box_group_metadata(c.group_metadata())) };
    // SAFETY: Per this function's `# Safety`, `out_err` is a valid pointer to write the
    // result to, as `deliver_value` requires.
    unsafe { deliver_value(metadata, out_err, |m| m) }
}

/// `wakeup()`: interrupts the operation in flight (or the next one) with
/// the `WakeupException` translation. Callable from any thread, at any time.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_wakeup(self_: *const kafka_consumer_Consumer_t) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // as `client_ref` requires. `wakeup` goes through the reentrancy handle, never the consumer, so
    // it needs no `acquire` and may run while an operation holds the guard; `Client` is `Sync`.
    unsafe { client_ref(self_, "self_") }.handle.wakeup();
}

/// Returns the reentrancy handle a listener calls the consumer back
/// through, usable after the consumer is destroyed, when its operations
/// fail.
///
/// The handle is outside the consumer's single-owner flag but has its own
/// guard: on a `KafkaConsumer` its async operations are admitted only while
/// the consumer is running a callback (a `ConsumerRebalanceListener` method
/// or an `OffsetCommitCallback`), and otherwise store the
/// `LOCAL_CONCURRENT_MODIFICATION` error Java's `acquire()` throws. `wakeup`
/// and the sync reads work from any thread at any time. A `MockConsumer`
/// handle is not gated, as Java's `MockConsumer` has no `acquire()`.
///
/// # Returns
///
/// The reentrancy handle a listener calls the consumer back
/// through, usable after the consumer is destroyed, when its operations
/// fail.
///
/// # Safety
///
/// `self_` must be a live handle.
///
/// The returned handle is owned by the caller, freed with `kafka_consumer_ConsumerHandle_destroy`.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer_handle(
    self_: *const kafka_consumer_Consumer_t,
) -> *mut kafka_consumer_ConsumerHandle_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this call, as
    // `client_ref` requires; `box_consumer_handle` keeps only a `Weak` to the client, so the new
    // handle does not borrow `self_`.
    box_consumer_handle(unsafe { client_ref(self_, "self_") })
}

// ---------------------------------------------------------------------------
// Callback pump (CLAUDE.md §4 rule 5)
// ---------------------------------------------------------------------------

/// Fired once, from a Rust task, each time the client's callbacks vector
/// goes from empty to non-empty; it may only schedule a call to
/// [`kafka_consumer_Consumer__execute_callbacks`], never run callbacks.
pub type kafka_consumer_Consumer_callbacks_notify_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

/// Runs the queued callbacks serially on the calling thread. Concurrent calls are
/// serialized.
///
/// # Returns
///
/// How many callbacks ran; 0 for a nested call from inside a callback.
///
/// # Safety
///
/// `self_` must be a live handle.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer__execute_callbacks(self_: *const kafka_consumer_Consumer_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, as `client_ref` requires,
    // alive for this call: a callback of the drain cannot destroy it (the client gate refuses a
    // `_destroy` inside a call on the client).
    unsafe { client_ref(self_, "self_") }.delivery.queue.execute()
}

/// Installs the hook fired once each time the callback vector goes from
/// empty to non-empty (see
/// [`kafka_consumer_Consumer_callbacks_notify_fn_t`]).
///
/// # Parameters
///
/// - `notify` - the hook
/// - `opaque` - passed to `notify`
///
/// # Safety
///
/// `self_` must be a live handle; `opaque` stays valid while the hook is
/// installed and until a call of it in flight returns: a later call of this
/// function does not wait for one.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_consumer_Consumer__set_callbacks_notify(
    self_: *const kafka_consumer_Consumer_t,
    notify: kafka_consumer_Consumer_callbacks_notify_fn_t,
    opaque: *mut c_void,
) {
    let notify = require_fn(notify, "notify");
    // SAFETY: Per this function's `# Safety`, `self_` is a live handle, alive for this expression,
    // as `client_ref` requires. `notify` and `opaque` are stored as a pair, and `opaque` stays
    // valid while the hook is installed and until a call in flight returns, which
    // `CallbackQueue::notify_if` relies on when it fires the hook after releasing the
    // registration's lock.
    unsafe { client_ref(self_, "self_") }
        .delivery
        .queue
        .set_notify(Some(notify), opaque);
}

#[cfg(test)]
mod tests {
    use std::ptr;

    /// A NULL `self_` reaches `cb` once, on the calling thread, with Java's error (see
    /// `completion_sink`).
    #[test]
    fn test_null_self_delivers_the_null_pointer_error_to_cb() {
        use crate::ffi::precondition::{Delivered, assert_null_self_delivered, record_delivery};
        let delivered = Delivered::default();
        // SAFETY: Test code: a NULL handle, the recorder and a live `Delivered`.
        unsafe {
            kafka_consumer_Consumer_unsubscribe_cb(
                std::ptr::null_mut(),
                std::ptr::null(),
                Some(record_delivery),
                &delivered as *const Delivered as *mut c_void,
            )
        };
        assert_null_self_delivered(&delivered);
    }

    use super::*;
    use crate::ffi::callback_result::{ResultSink, void_sink};
    use crate::ffi::consumer::mock_consumer::{
        kafka_consumer_MockConsumer__as_Consumer, kafka_consumer_MockConsumer_destroy, kafka_consumer_MockConsumer_new,
        kafka_consumer_MockConsumer_t,
    };

    /// A mock consumer handle and its `Consumer` view.
    fn new_mock() -> (*mut kafka_consumer_MockConsumer_t, *const kafka_consumer_Consumer_t) {
        let mut error = ptr::null_mut();
        // SAFETY: Test code: a NUL-terminated literal and a valid slot pointing at null.
        let mock = unsafe { kafka_consumer_MockConsumer_new(c"earliest".as_ptr(), &mut error) };
        assert!(error.is_null());
        // SAFETY: Test code: `mock` is the live handle just created.
        (mock, unsafe { kafka_consumer_MockConsumer__as_Consumer(mock) })
    }

    /// Registers `sink` with the consumer's own registry, as its adapters do.
    fn register(consumer: *const kafka_consumer_Consumer_t, sink: ResultSink) -> i64 {
        // SAFETY: Test code: `consumer` is a live handle for the expression.
        unsafe { client_ref(consumer, "consumer") }.delivery.results().register(sink)
    }

    fn channel_sink() -> (ResultSink, std::sync::mpsc::Receiver<Result<(), Error>>) {
        let (tx, rx) = std::sync::mpsc::channel();
        (void_sink(move |r| tx.send(r).unwrap()), rx)
    }

    #[test]
    fn callback_results_are_delivered_once() {
        let (mock, consumer) = new_mock();
        let (sink, rx) = channel_sink();
        let id = register(consumer, sink);
        // SAFETY: Test code: `consumer` is the live handle that issued `id`, `error` is null and the
        // void sink does not take `result`.
        unsafe { kafka_consumer_Consumer__set_callback_result(consumer, id, ptr::null_mut(), ptr::null_mut()) };
        assert!(rx.recv().unwrap().is_ok());
        // A repeated report is ignored and its error freed.
        // SAFETY: Test code: as above, with `error` an owned handle, handed over.
        unsafe {
            kafka_consumer_Consumer__set_callback_result(
                consumer,
                id,
                ptr::null_mut(),
                box_error(Error::timeout("repeated")),
            )
        };
        assert!(rx.try_recv().is_err());
        // SAFETY: Test code: `mock` is a live handle, destroyed once here.
        unsafe { kafka_consumer_MockConsumer_destroy(mock) };
    }

    #[test]
    fn a_reported_error_wins_over_the_value() {
        let (mock, consumer) = new_mock();
        let (sink, rx) = channel_sink();
        let id = register(consumer, sink);
        let mut value = 0_u8;
        // SAFETY: Test code: `consumer` is the live handle that issued `id`; `error` is an owned
        // handle, handed over, and the sink ignores `result`, which stays this test's.
        unsafe {
            kafka_consumer_Consumer__set_callback_result(
                consumer,
                id,
                ptr::addr_of_mut!(value) as *mut c_void,
                box_error(Error::timeout("failed")),
            )
        };
        assert_eq!(rx.recv().unwrap().unwrap_err().message(), "failed");
        // SAFETY: Test code: `mock` is a live handle, destroyed once here.
        unsafe { kafka_consumer_MockConsumer_destroy(mock) };
    }

    /// Each consumer keeps its own ids: one reported to another consumer is
    /// ignored there and stays pending on its own.
    #[test]
    fn ids_are_per_consumer() {
        let (mock_a, a) = new_mock();
        let (mock_b, b) = new_mock();
        let (sink, rx) = channel_sink();
        let id = register(a, sink);
        // SAFETY: Test code: `b` is a live handle; the id is not one of its own, which the function
        // ignores, freeing the owned error.
        unsafe {
            kafka_consumer_Consumer__set_callback_result(b, id, ptr::null_mut(), box_error(Error::timeout("wrong")))
        };
        assert!(rx.try_recv().is_err(), "not delivered through another consumer");
        // SAFETY: Test code: `a` is the live handle that issued `id`, with a null error and value.
        unsafe { kafka_consumer_Consumer__set_callback_result(a, id, ptr::null_mut(), ptr::null_mut()) };
        assert!(rx.recv().unwrap().is_ok());
        // SAFETY: Test code: each handle is live and destroyed once here.
        unsafe {
            kafka_consumer_MockConsumer_destroy(mock_a);
            kafka_consumer_MockConsumer_destroy(mock_b);
        }
    }

    /// An invoker's id is routed by its tag, whatever consumer, or `NULL`,
    /// the report names.
    #[test]
    fn invoker_ids_need_no_consumer() {
        let (mock, consumer) = new_mock();
        for named in [ptr::null(), consumer] {
            let (sink, rx) = channel_sink();
            let id = INVOKER_RESULTS.register(sink);
            // SAFETY: Test code: `id` is an invoker's, so the consumer handle is not read; `error` is
            // null and the void sink does not take `result`.
            unsafe { kafka_consumer_Consumer__set_callback_result(named, id, ptr::null_mut(), ptr::null_mut()) };
            assert!(rx.recv().unwrap().is_ok());
        }
        // SAFETY: Test code: `mock` is a live handle, destroyed once here.
        unsafe { kafka_consumer_MockConsumer_destroy(mock) };
    }

    #[test]
    fn negative_timeout_is_the_java_illegal_argument() {
        let error = ms(-1).unwrap_err();
        assert!(error.is_local_illegal_argument_error());
        assert_eq!(error.message(), "Timeout must not be negative");
        assert_eq!(ms(10).unwrap(), Duration::from_millis(10));
    }
}
