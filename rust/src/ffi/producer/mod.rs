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

//! C bindings for `org.apache.kafka.clients.producer` (CLAUDE.md §4).
//!
//! # Shape
//!
//! `kafka_producer_Producer_t` is the `Producer` trait: one invoker per
//! method, taking the interface handle first. Nothing constructs an owned
//! `Producer_t`, so it has no `_new` and no `_destroy`: the two classes
//! implementing it, [`kafka_producer_KafkaProducer_t`] and
//! [`kafka_producer_MockProducer_t`], are built by their own constructors,
//! freed by their own `_destroy`, and reached as a `Producer` through their
//! `__as_Producer` borrowed view (CLAUDE.md §4 rule 3). The class handles
//! also expose the inherent delegates Java declares on the class
//! (`KafkaProducer_init_transactions`, ...), which forward to the interface
//! invokers.
//!
//! Key and value are `void *` (§4, "Generic types"). A producer built with
//! `NULL` serializers reads them as `kafka_Bytes_t *`; otherwise the C
//! `kafka_common_serialization_Serializer_t` passed at construction turns
//! them into bytes.
//!
//! # Blocking and `_cb` entry points (§4 rule 5)
//!
//! Every method that is `async` in Rust has a blocking form, driven to
//! completion on the calling thread, and a `_cb` twin that queues the
//! completion onto the producer's callback vector:
//! `kafka_producer_Producer__execute_callbacks` runs the queued callbacks
//! serially on the calling thread and
//! `kafka_producer_Producer__set_callbacks_notify` installs the hook fired
//! once each time the vector goes from empty to non-empty. An asynchronous
//! delivery callback (`kafka_producer_Callback_new_async`) is fired by the
//! producer's background task and is therefore always queued, whichever
//! `send` form registered it; a synchronous one
//! (`kafka_producer_Callback_new`) is called by the producer itself, where
//! the record completes (see "Synchronous delivery callbacks"). A blocking
//! entry point invokes interface methods
//! (serializers, partitioner) directly on the calling thread; a `_cb` entry
//! point invokes C serializers on the runtime, never on the calling thread
//! (see "`send_cb` tries the producer first" for the partitioner and the
//! built-in serializers), so C implementations must be thread-safe.
//!
//! The blocking forms drive the runtime from the calling thread with
//! `block_on`. Called on a thread that is already inside the runtime (a C
//! interface method running on a worker, a synchronous delivery callback),
//! a blocking form leaves the runtime for its wait (`ffi::kafka_future`'s
//! `block_on`), so the thread blocks as Java's would and the other tasks go
//! on; the `_cb` forms never block. The exception is the submission task of
//! `send_cb` (below), which runs the C serializers and partitioner of a
//! queued record, and the synchronous delivery callback of one that fails
//! inside its send: a blocking `flush` or transaction call made there would
//! wait for that very task to hand over the records queued behind it, so it
//! fails at once with a `LocalIllegalState` error, and a blocking `close` goes
//! on without handing them over (they are refused by the closed producer);
//! the `_cb` forms work there. That synchronous callback, on the submission
//! task or on the task a waiting record got, is moreover taken for one the
//! I/O task called, as it runs inside no call of the caller's: on a
//! `KafkaProducer` both forms of `flush` fail there as inside any delivery
//! callback, before the check above, a `close` closes with a zero timeout
//! and a blocking commit or abort does not wait for the reports of the
//! transaction's asynchronous callbacks, where Java, running it inside `send` on the
//! caller's thread,
//! flushes and keeps the timeout. An asynchronous delivery callback runs on
//! the thread pumping the queue, never on a worker. Either kind of callback
//! may call both forms, within what Java allows from a callback (below).
//!
//! # Synchronous delivery callbacks (`ffi::producer::callback`)
//!
//! A callback registered with `kafka_producer_Callback_new` is Java's
//! `onCompletion`: the producer calls it where the record completes, on its
//! I/O task, before the record's future completes, and it is complete when it
//! returns. It is neither queued nor reported, so everything the next section
//! says about reports concerns the asynchronous form only: `flush`, the
//! transaction commit and abort and `close` return after the synchronous
//! callbacks of their records because the producer completes a batch only
//! after calling them, as in Java. A record that fails inside `send` has it
//! called inside that `send`, on the thread running it; a `MockProducer`
//! calls it inside the call that completes the record. The call is made
//! inside the producer's gate ([`ClientGate`]): a `_destroy` from inside it,
//! or while it runs on a producer thread, fails, and no call is made once
//! the producer is destroyed.
//!
//! On the I/O task the calling thread is the producer's own, which the
//! producer treats as Java treats its I/O thread ([`Client::in_callback`]):
//! `flush` fails, `close` closes as for a zero timeout, and a blocking call
//! that needs the I/O task waits out its bound.
//!
//! # Asynchronous delivery callbacks report (`ffi::producer::callback`)
//!
//! Java runs `Callback.onCompletion` on the producer's I/O thread before the
//! record's future completes, so `flush()`, `commitTransaction()`,
//! `abortTransaction()` and `close()` return after the callbacks of the
//! records they wait for. C's callback runs later, on the pumping thread, so
//! it reports that it finished through
//! [`kafka_producer_Producer__set_callback_result`], with the `callback_id`
//! it was invoked with; the producer keeps one registry of those ids
//! (`ffi::callback_result::CallbackResults`). With a callback, the future a
//! `send_with_callback(_cb)` hands out completes only on that report, with
//! the record's own outcome; `flush` waits, once the Rust operation
//! succeeded, for the reports of every callback queued before it ended, the
//! commit and abort wait for them before they acknowledge their EndTxn result
//! (Java's EndTxn waits for the batches, which complete after their
//! callbacks ran), and `close` waits for them without a bound once the
//! producer is closed, as Java's `close` joins its I/O thread after
//! `forceClose()`.
//! While a blocking form waits it runs the queued callbacks on the calling
//! thread, as does `kafka_common_KafkaFuture_get` on a future a callback
//! backs, so a caller pumping the queue on that one thread does not wait for
//! itself; the `_cb` forms only wait.
//!
//! For a `KafkaProducer`, those report waits stand inside the Java interrupt
//! point of the operation (a batch's callbacks run on Java's I/O thread
//! before its wait ends), and a cancel stops them at once, as Java's interrupt
//! does: no queued callback starts after the cancel, a callback running on
//! the calling thread finishes first (the blocking form returns when it
//! returns), and a wait for another thread's pump stops at once. A `flush`
//! cancelled while its batches' callbacks have not reported throws "Flush
//! interrupted."; a `commit_transaction` or `abort_transaction` cancelled
//! while its transaction's batches' callbacks have not reported throws "Received
//! interrupt while awaiting EndTxn(true)" (or `false`) with its result
//! unacknowledged, so a retry of the same operation picks it up and another
//! operation is refused, as after Java's interrupt (that wait is bounded by
//! `max.block.ms`, as Java's); a cancelled `close` does not wait for the
//! force-closed I/O task, nor for the pending reports, and reports the
//! interrupt once the rest of the close is done. A `KafkaFuture_get` on a
//! send's future stops the same way. The callbacks that have not
//! reported still fire once, later, unless the producer is destroyed first:
//! the application keeps pumping
//! `kafka_producer_Producer__execute_callbacks` to receive them (a second,
//! ordinary close joins the I/O task), keeps each callback's `self_` alive until it fired, and
//! reports each through `__set_callback_result` as usual. The reports of
//! records that failed inside `send`, whose callbacks Java runs in `send`, are
//! no interrupt point of a `flush`, nor of a commit or an abort. A
//! `MockProducer`'s `flush`, `close`, commit and abort have no interrupt
//! point.
//!
//! From inside a delivery callback, as from Java's I/O thread: a
//! `KafkaProducer`'s `flush` fails (Java's "KafkaProducer.flush() invocation
//! inside a callback is not permitted because it may lead to deadlock."),
//! its `close` with a positive timeout closes as for zero, with Java's
//! warning, and `close` does not wait for the reports, nor do the blocking
//! commit and abort, since the callback running cannot report before it
//! returns. A blocking `get` of the callback's own record's future waits
//! forever, as Java's does.
//!
//! # Ordering between `send_cb` and the control operations
//!
//! When both of the producer's serializers are built-in, `send_cb` first
//! tries the producer on the calling thread, without waiting: a record the
//! producer takes, or refuses, at once is done there, and `cb` fires inside
//! the call (see below). Only a record the producer would have to wait for,
//! on metadata or on buffer memory, is *queued*. When either serializer is a
//! C implementation, every record is queued and `cb` fires later, through the
//! callback vector, a closed producer's refusal included.
//! A per-producer submission task takes the queued records in FIFO order and
//! tries each again on the producer without waiting. One it still has to
//! wait for moves to a task of its own, which runs Java's blocking `send` for
//! it, so the records behind it are not held back: Java's `send` blocking on
//! one thread holds back no other thread's records. Such a task is a
//! per-record spawn, but only for a record that has to wait, as many as Java
//! would have blocked threads.
//!
//! `flush`, `close` and every transaction-control operation first drain the
//! queue, so every `send_cb` that had returned to the caller before the
//! operation began has been handed to the producer: registered, refused, or
//! waiting inside it on its own task. A registered record is in the
//! operation: `commit_transaction` commits it and `abort_transaction`
//! discards it, through the producer's own accumulator handling
//! (`producer-transactions.md` §13). A waiting record is not: it is a `send`
//! still in progress, which the operation does not wait for, as Java's
//! `flush()` and `commitTransaction()` do not wait for a `send` blocked on
//! another thread, and `close` fails it with "Producer closed while send in
//! progress", as Java's does. A caller that wants each record in the next
//! operation, and its records reaching the producer in sending order, waits
//! for a record's completion before it goes on, as Java's `send` makes its
//! caller wait; the Python client does. A `send_cb` racing concurrently on
//! another thread is not ordered against the operation, the same ambiguity
//! Java has for a `send` racing `commitTransaction`. A `send_cb` keeps the
//! key and value `void *` (and, without serializers, the bytes they point
//! at) borrowed until its completion callback fires.
//!
//! A timed `close(Duration)` spends at most its timeout in total, the drain
//! included, as Java's timeout bounds the caller's whole wait: it drains for at
//! most the timeout and then closes with the time left. A record still queued
//! when the drain gives up reaches a closed producer and fails through its
//! completion, as a Java `send` after `close` does, and one waiting inside the
//! producer when it closes fails with "Producer closed while send in
//! progress". A plain `close()` (`Long.MAX_VALUE`) and `flush` drain without a
//! bound.
//!
//! # `send_cb` tries the producer first
//!
//! Java's `send` blocks for up to `max.block.ms` on metadata and on buffer
//! memory. `send_cb` and `send_with_callback_cb` spare the caller that wait
//! without a thread hop and a queued completion for every record: when both
//! of the producer's serializers are built-in (a `NULL` handle or a built-in
//! class, which never wait), they run the producer's non-blocking `try_send`
//! (crate-internal, with no Java counterpart) on the calling thread, invoking
//! the partitioner there, and
//!
//!   - fire `cb` inside the call, with the owned future, when the producer
//!     took the record at once (`TrySendOutcome::Accepted`);
//!   - queue the record for the submission task when the producer would have
//!     had to wait (`TrySendOutcome::WouldBlock`): the task tries it again
//!     and otherwise waits for it on a task of its own, and `cb` fires later,
//!     through the callback vector, with the future or the error;
//!   - fire `cb` inside the call, with the error, when the producer refused
//!     the record (a closed producer, a serialization failure).
//!
//! So `cb` fires exactly once either way, and a caller tells a record done
//! inside the call from a queued one only by when `cb` fires. Fired inside
//! the call, `cb` runs on the calling thread, which may hold what the caller
//! holds across the call: the Python binding holds its interpreter lock and
//! re-enters it there. The key and value `void *` are read during the call
//! when the record is taken or refused at once, and stay borrowed until `cb`
//! fires when it is queued. A caught panic in the body is reported through
//! `cb` too, queued, as by every `_cb` entry point.
//!
//! When either serializer is a C implementation, the calling thread does not
//! try the producer: a serializer registered with
//! `kafka_common_serialization_Serializer_new_async` may report from the very
//! thread that called `send_cb` (a single-threaded event loop), so
//! `try_send`, which awaits both serializers, would block the caller until
//! they are done, or forever. Every record then goes to the submission task, which awaits the
//! serializers on the runtime, and `cb` fires later, through the callback
//! vector. The choice is made once, when the producer is built.
//!
//! When it is tried first, the producer is tried whatever the queue holds, so
//! a record taken at once can reach the producer before one queued earlier,
//! by this caller or by another. That is Java's order: records are ordered
//! by when they reach the accumulator, and a `send` blocking on metadata or
//! on buffer memory holds back its own caller's next record, nothing else. A
//! caller that wants its records in sending order therefore waits for a
//! queued record's `cb` before its next send, as Java's `send` would have
//! made it wait; the queue then holds at most one record per such caller.
//!
//! # Destroy
//!
//! `_destroy` on a class handle never blocks and never runs a callback
//! (CLAUDE.md §4): it releases the handle, drops the queued callbacks and
//! `_cb` completions without invoking them (each freeing what it owns), and
//! returns. Each callback therefore fires at most once, and exactly once
//! when the caller closes the producer and pumps
//! `kafka_producer_Producer__execute_callbacks` until every callback fired
//! before it destroys it. A delivery callback still awaiting its report
//! counts as reported, so the record's future completes with the record's
//! outcome. `_destroy` never waits: called while one of the caller's
//! functions runs on another thread (the notify hook, a C serializer or
//! partitioner), or on a thread inside the producer (inside a callback it
//! runs, its notify hook, a C serializer or partitioner, or any other call on
//! its handle), it fails as a type precondition and leaves the handle as it
//! was ([`ClientGate`]). Once it returned, none of them runs on a producer
//! thread and none starts. Anything called on the handle after `_destroy`, a
//! late `kafka_producer_Producer__set_callback_result` included, is the
//! caller's error, which cannot be detected.
//!
//! The producer's event loop then finishes on its own, on its runtime, as
//! Java's I/O thread goes on after its producer was collected: the records
//! still queued by `send_cb` are handed over, a `KafkaProducer` the caller did
//! not close is closed as `close()` closes it (the buffered records are sent
//! with the usual retries, each within `delivery.timeout.ms`, and an open
//! transaction is aborted), and the producer is dropped. A C serializer or
//! partitioner is not called after `_destroy`: a record that still needs one
//! fails. The runtime stops by itself once that work, the tasks of the `_cb`
//! calls still running and every `kafka_common_KafkaFuture_t` of the producer
//! are gone; a future keeps it running, so its blocking `get` and `is_done`
//! still answer (see `ffi::kafka_future`).

#![expect(non_camel_case_types)]

pub(crate) mod callback;
pub(crate) mod kafka_producer;
pub(crate) mod mock_producer;
pub(crate) mod partitioner;
pub(crate) mod producer_config;
pub(crate) mod producer_record;
pub(crate) mod record_metadata;
pub(crate) mod round_robin_partitioner;

use crate::ffi::precondition::{Required, fail, require_fn, require_map, require_ref, require_str_or};
use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;

use crate::common::errors::InterruptError;
use crate::common::internals::{KafkaFutureImpl, first_poll};
use crate::common::{Error, TopicPartition};
use crate::consumer::OffsetAndMetadata;
use crate::ffi::callback_queue::{CallbackJob, CallbackQueue, SendPtr, Ticket};
use crate::ffi::callback_result::{CallbackResults, INVOKER_RESULTS, Mark, Scope};
use crate::ffi::cancellation_token::{Cancellation, interrupted, kafka_CancellationToken_t, register};
use crate::ffi::client_gate::ClientGate;
use crate::ffi::common::deliver_unit;
use crate::ffi::common::fail_with;
use crate::ffi::common::metrics::metrics_view::{box_metrics_view, kafka_common_metrics_MetricsView_t};
use crate::ffi::common::partition_info::{box_partition_info, kafka_common_PartitionInfo_destroy};
use crate::ffi::common::store_error;
use crate::ffi::common::topic_partition::topic_partition_ref;
use crate::ffi::common::{
    CallbackThrow, ClientRuntime, box_error, catch_task_panic, deliver_panic, deliver_panic_value, init_default_logger,
    kafka_common_Error_t, take_error,
};
use crate::ffi::consumer::{
    group_metadata_for_call, kafka_consumer_ConsumerGroupMetadata_t, kafka_consumer_OffsetAndMetadata_t,
    offset_and_metadata_ref,
};
use crate::ffi::ffi_guard;
use crate::ffi::kafka_future::{
    FfiValue, FutureOwner, box_record_send_future, box_send_future, kafka_common_KafkaFuture_t,
};
use crate::ffi::producer::callback::{
    SyncDeliveryTarget, in_send, kafka_producer_Callback_t, on_io_task_callback, sync_callback_data,
    take_delivery_callback,
};
use crate::ffi::producer::kafka_producer::passthrough_bytes;
use crate::ffi::producer::producer_record::{
    GenericRecord, kafka_producer_ProducerRecord_t, producer_record_with_opaque,
};
use crate::ffi::util::{GenericValue, box_list, kafka_List_t, kafka_Map_t};
use crate::producer::callback::{InlineCallback, InlineCallbackTarget, RecordCallback};
use crate::producer::{
    Callback, DynTrySend, EndTransaction, EndTransactionWait, PinnedSend, RecordMetadata, TrySendOutcome,
    with_invoked_from_callback,
};

/// The `Producer` every C handle drives: `void *` key and value, with the
/// non-blocking send of [`DynTrySend`] beside the
/// [`DynProducer`](crate::producer::DynProducer) methods.
pub(crate) type DynProducerGv = dyn DynTrySend<GenericValue, GenericValue>;

/// Opaque handle to the `Producer` interface: a borrowed view obtained from
/// `kafka_producer_KafkaProducer__as_Producer` or
/// `kafka_producer_MockProducer__as_Producer`, valid until that class handle
/// is destroyed.
#[repr(C)]
pub struct kafka_producer_Producer_t {
    _private: [u8; 0],
}

// ---------------------------------------------------------------------------
// Client state shared by the class handle and its tasks
// ---------------------------------------------------------------------------

/// What the submission task receives.
enum SubmitRequest {
    /// A `send_cb` to hand to the producer.
    Send {
        record: GenericRecord,
        callback: Option<Box<dyn Callback>>,
        /// The future `callback`'s report completes (see [`delivery_callback`]).
        completion: Option<DeliveryCompletion>,
        /// The wait of the `send_cb` that queued it.
        cancellation: Cancellation,
        cb: Required<kafka_producer_Producer_send_cb_t>,
        opaque: SendPtr,
        /// The record's own opaque, for the metadata of its future.
        record_opaque: usize,
        /// `cb`'s completion is owed from the queueing on (`CallbackQueue::outstanding`).
        ticket: Ticket,
    },
    /// A marker placed behind a set of queued sends.
    ///
    /// Signals `ack` once reached. FIFO delivery is what makes it a barrier:
    /// the task is done with each send before it takes the next item, the
    /// record registered, refused or moved to a task of its own to wait
    /// inside the producer (see [`submission_loop`]), so dequeuing this marker
    /// means everything ahead of it has been handed to the producer. It does
    /// not wait for a record still waiting there: that is a `send` in
    /// progress, which Java's `flush()` and `commitTransaction()` do not wait
    /// for either.
    Barrier { ack: tokio::sync::oneshot::Sender<()> },
}

/// The state a `kafka_producer_Producer_t` points at, shared through an
/// `Arc` between the class handle and every task it spawned, so a task
/// never outlives what it uses.
pub(crate) struct Client {
    /// The class handle's producer. Weak, so what `destroy` leaves running
    /// drops the producer itself once it closed it, while this state lives on
    /// in the tasks still running (see [`ProducerHandle::destroy`]); it
    /// upgrades until then.
    producer: Weak<DynProducerGv>,
    /// The runtime, kept by this state and by the producer's futures: the
    /// producer's own until its sender ended ([`Self::retire`]).
    runtime: Arc<ClientRuntime>,
    /// Cancelled once a `KafkaProducer`'s sender task ended
    /// ([`KafkaProducer::sender_stopped`]); `None` for the mock, which has
    /// none.
    stopped: Option<tokio_util::sync::CancellationToken>,
    queue: Arc<CallbackQueue>,
    /// `runtime` and `queue` behind one reference, which the future of each
    /// record sent holds (see [`box_record_future`]).
    future_owner: Arc<FutureOwner>,
    /// The delivery callbacks awaiting their `__set_callback_result` report
    /// (see `ffi::producer::callback`).
    results: Arc<CallbackResults>,
    /// What calls the synchronous delivery callback of the records sent
    /// with one, where they complete (see `ffi::producer::callback`): one for
    /// every record, so such a send allocates no callback.
    sync_target: Arc<dyn InlineCallbackTarget>,
    /// `None` once `destroy` has asked the submission task to stop.
    submit_tx: Mutex<Option<UnboundedSender<SubmitRequest>>>,
    /// The submission task reading `submit_tx`, awaited by what `destroy`
    /// leaves running before it closes the producer (see
    /// [`ProducerHandle::destroy`]); replaced by [`Self::retire`].
    submission: Mutex<Option<JoinHandle<()>>>,
    /// The ids of the submission tasks (the first one, and the one
    /// [`Self::retire`] started), so that a drain called on one fails instead
    /// of waiting for itself (see [`Client::drain_submitted_sends`]).
    submission_tasks: Mutex<Vec<tokio::task::Id>>,
    /// Test-only: a test holding this lock parks the submission task before
    /// each handover, with the request dequeued, to observe what happens
    /// while a send is queued (see
    /// `tests::send_cb_takes_a_record_at_once_while_one_is_queued_before_it`).
    #[cfg(test)]
    submission_gate: tokio::sync::Mutex<()>,
    /// Java's `TransactionManager` is not safe for concurrent control calls;
    /// the flag turns a concurrent call into a `ConcurrentModificationException`.
    txn_control_busy: AtomicBool,
    /// Test-only: the tasks [`Self::spawn`] started, so a test can tell when
    /// they ended.
    #[cfg(test)]
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Whether `close(Duration)` checks its timeout as `KafkaProducer.close`
    /// does: it rejects a negative one (`KafkaProducer#close`) and, called
    /// from a delivery callback, overrides a positive one to zero
    /// (`KafkaProducer#close`). Java's `MockProducer.close(Duration)`
    /// never reads the timeout (`MockProducer#close(Duration)`), so the mock's
    /// view passes a negative one on as zero and never overrides it. Also
    /// whether a cancel during the wait for the delivery reports is an
    /// interrupt ([`OnCancel`]): `MockProducer#flush` and `#close` run their
    /// callbacks inline and have no interrupt point.
    follows_kafka_producer_close: bool,
    /// Whether `send_cb` tries the producer on the calling thread before
    /// queueing the record: true when both serializers are built-in (a
    /// `NULL` handle, a built-in class), which complete at once; false when
    /// either is a C implementation, which `send_cb` must not wait for on the
    /// calling thread (see the module docs, "`send_cb` tries the producer
    /// first"). Fixed when the producer is built, so no record pays the check.
    tries_send_inline: bool,
    /// Whether both serializers are the `NULL` pass-through, so a blocking
    /// send hands the producer the bytes and runs no serializer
    /// ([`DynTrySend::drive_send_serialized_with_callback`]). Fixed when the
    /// producer is built.
    sends_serialized: bool,
}

impl Client {
    /// Spawns `future` on the runtime the client uses now
    /// ([`ClientRuntime::spawn`]). The task holds that runtime, which
    /// therefore runs until it ends, also when the class handle is destroyed
    /// or the client retired first.
    fn spawn<F>(self: &Arc<Self>, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // The callback the task queues is owed from now (`CallbackQueue::outstanding`).
        let ticket = self.queue.ticket();
        let task = self.runtime.spawn(async move {
            future.await;
            drop(ticket);
        });
        #[cfg(test)]
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner).push(task);
        #[cfg(not(test))]
        drop(task);
    }

    /// The producer, while the class handle is live, which every entry point
    /// but `__set_callback_result` requires; after `destroy` dropped it, a
    /// `LocalIllegalState` error.
    fn producer(&self) -> Result<Arc<DynProducerGv>, Error> {
        self.producer
            .upgrade()
            .ok_or_else(|| Error::local_illegal_state("Cannot perform operation after producer has been destroyed"))
    }

    /// [`Self::producer`] for a blocking export, borrowed for its call: no
    /// reference is counted, which a send would otherwise do twice per record.
    ///
    /// # Safety
    ///
    /// The caller is inside an export called on the producer's live class
    /// handle and does not keep the reference past that call: the handle holds
    /// the producer's one strong reference until `_destroy`, which no other
    /// thread calls during the call (its `# Safety`) and which fails on this
    /// thread inside it.
    unsafe fn producer_in_call(&self) -> Result<&DynProducerGv, Error> {
        if self.producer.strong_count() == 0 {
            return Err(Error::local_illegal_state(
                "Cannot perform operation after producer has been destroyed",
            ));
        }
        // SAFETY: Per this function's `# Safety`, the class handle's strong reference keeps the
        // producer alive for the call the returned reference is used in.
        Ok(unsafe { &*self.producer.as_ptr() })
    }

    /// Whether the calling thread is running one of this producer's queued
    /// callbacks, or a synchronous delivery callback the producer called from
    /// its I/O task: Java's `Thread.currentThread() == this.ioThread`, the
    /// thread Java's delivery callbacks run on (`KafkaProducer#flush`,
    /// `KafkaProducer#close(Duration)`).
    fn in_callback(&self) -> bool {
        self.queue.is_executing_on_current_thread() || on_io_task_callback(self.queue.gate())
    }

    /// Fails as `KafkaProducer.flush()` does when called from a delivery
    /// callback (`KafkaProducer#flush`), logging the message as Java
    /// does; `MockProducer.flush()` makes no such check. A flush there would
    /// wait for the report of the callback it runs in, which cannot come
    /// before the callback returns.
    fn check_flush_outside_callback(&self, in_callback: bool) -> Result<(), Error> {
        const MESSAGE: &str =
            "KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.";
        if in_callback && self.follows_kafka_producer_close {
            log::error!("{MESSAGE}");
            return Err(Error::kafka_message(MESSAGE));
        }
        Ok(())
    }

    /// Waits, on the calling thread, until every delivery callback of `scope`
    /// queued before `mark` has reported, running the queued callbacks on
    /// this thread meanwhile, outside the runtime, so a caller that pumps the
    /// queue itself on one thread does not wait for its own pump.
    fn wait_reported_blocking(&self, mark: Mark, scope: Scope) {
        loop {
            self.queue.execute();
            let reported = self.runtime.block_on(async {
                // Both branches are cancellation-safe: `wait_reported` leaves nothing behind, and a
                // push that races `pushed` leaves its permit for the next round.
                tokio::select! {
                    biased;
                    () = self.results.wait_reported_in(mark, scope) => true,
                    () = self.queue.pushed() => false,
                }
            });
            if reported {
                return;
            }
        }
    }

    /// [`Self::wait_reported_blocking`] for the reports of `scope`, unless
    /// `cancellation` is cancelled or `deadline` passes first.
    ///
    /// A cancel stops the wait at once: no queued callback starts after it
    /// (those left stay queued for a later `__execute_callbacks`, each still
    /// firing once), a callback running on this thread finishes first (a
    /// running C method is never cut off), and a wait for another thread's
    /// pump stops at once. A cancel that came while this thread ran
    /// callbacks wins over the reports they made, as Java's wait was
    /// interrupted while its I/O thread still ran them; otherwise, when both
    /// are in, `first` decides, as Java's wait does (see
    /// `ffi::cancellation_token`).
    fn wait_reported_unless_cancelled_blocking(
        &self,
        mark: Mark,
        scope: Scope,
        cancellation: &Cancellation,
        first: First,
        deadline: Option<Instant>,
    ) -> Waited {
        let stop = || cancellation.is_cancelled();
        loop {
            let mut idle = pin!(self.queue.idle());
            idle.as_mut().enable();
            let busy = match self.queue.execute_unless(&stop) {
                Some(ran) if ran > 0 && cancellation.is_cancelled() => return Waited::Cancelled,
                Some(_) => false,
                None => true,
            };
            let outcome = self.runtime.block_on(async {
                let timeout = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                        None => std::future::pending().await,
                    }
                };
                // Every branch is cancellation-safe: `wait_reported_in` leaves nothing behind,
                // `cancelled` and `idle` only observe, the timer is a latch, and a push that races
                // `pushed` leaves its permit for the next round.
                match first {
                    First::Interrupt => tokio::select! {
                        biased;
                        () = cancellation.cancelled() => Some(Waited::Cancelled),
                        () = self.results.wait_reported_in(mark, scope) => Some(Waited::Reported),
                        () = timeout => Some(Waited::TimedOut),
                        () = self.queue.pushed() => None,
                        () = &mut idle, if busy => None,
                    },
                    First::Result => tokio::select! {
                        biased;
                        () = self.results.wait_reported_in(mark, scope) => Some(Waited::Reported),
                        () = cancellation.cancelled() => Some(Waited::Cancelled),
                        () = timeout => Some(Waited::TimedOut),
                        () = self.queue.pushed() => None,
                        () = &mut idle, if busy => None,
                    },
                }
            });
            if let Some(waited) = outcome {
                return waited;
            }
        }
    }

    /// The `_cb` form of [`Self::wait_reported_unless_cancelled_blocking`]:
    /// waits on the task, without running the queued callbacks, which the
    /// caller pumps.
    async fn wait_reported_unless_cancelled(
        &self,
        mark: Mark,
        scope: Scope,
        cancellation: &Cancellation,
        first: First,
        deadline: Option<Instant>,
    ) -> Waited {
        let timeout = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                None => std::future::pending().await,
            }
        };
        // Every branch is cancellation-safe (see `wait_reported_unless_cancelled_blocking`).
        match first {
            First::Interrupt => tokio::select! {
                biased;
                () = cancellation.cancelled() => Waited::Cancelled,
                () = self.results.wait_reported_in(mark, scope) => Waited::Reported,
                () = timeout => Waited::TimedOut,
            },
            First::Result => tokio::select! {
                biased;
                () = self.results.wait_reported_in(mark, scope) => Waited::Reported,
                () = cancellation.cancelled() => Waited::Cancelled,
                () = timeout => Waited::TimedOut,
            },
        }
    }

    /// The end of a `KafkaProducer`'s commit or abort whose EndTxn result
    /// `completed`, on the calling thread: waits for the reports of the
    /// transaction's batches, then acknowledges the result. Java's
    /// `TransactionalRequestResult#await` spans those callbacks (the EndTxn
    /// waits for the batches, which complete after their callbacks ran), so a
    /// cancel before they reported throws Java's `InterruptException` with the
    /// result unacknowledged, and a retry of the operation picks it up; the
    /// wait is bounded by the operation's `max.block.ms`. The reports of
    /// records that failed inside `send`, whose callbacks Java ran in `send`,
    /// are waited for after it, as by a `flush`. From inside a delivery
    /// callback it does not wait, since that callback cannot report before it
    /// returns.
    fn acknowledge_end_transaction_blocking(
        &self,
        producer: &DynProducerGv,
        completed: &EndTransactionWait,
        in_callback: bool,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if !completed.is_successful() || in_callback {
            return producer.acknowledge_end_transaction(completed);
        }
        let mark = self.results.mark();
        match self.wait_reported_unless_cancelled_blocking(
            mark,
            Scope::Deferred,
            cancellation,
            First::Interrupt,
            Some(completed.deadline()),
        ) {
            Waited::Reported => {},
            Waited::Cancelled => return Err(completed.interrupt_error()),
            Waited::TimedOut => return Err(completed.timeout_error()),
        }
        let result = producer.acknowledge_end_transaction(completed);
        self.wait_reported_blocking(mark, Scope::All);
        result
    }

    /// The `_cb` form of [`Self::acknowledge_end_transaction_blocking`]: waits
    /// on the task, without running the queued callbacks.
    async fn acknowledge_end_transaction(
        &self,
        producer: &DynProducerGv,
        completed: &EndTransactionWait,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        if !completed.is_successful() {
            return producer.acknowledge_end_transaction(completed);
        }
        let mark = self.results.mark();
        match self
            .wait_reported_unless_cancelled(
                mark,
                Scope::Deferred,
                cancellation,
                First::Interrupt,
                Some(completed.deadline()),
            )
            .await
        {
            Waited::Reported => {},
            Waited::Cancelled => return Err(completed.interrupt_error()),
            Waited::TimedOut => return Err(completed.timeout_error()),
        }
        let result = producer.acknowledge_end_transaction(completed);
        self.results.wait_reported(mark).await;
        result
    }

    /// Completes, after `result`, the wait `wait` asks for on the calling
    /// thread (see [`ReportWait`]); from inside a delivery callback it does
    /// not wait, since that callback cannot report before it returns.
    ///
    /// A cancellation does not end this wait, which is no interrupt point: it
    /// serves a `MockProducer`'s commit and abort, which Java's mock ends
    /// without a wait, so the operation is over and its outcome is reported.
    fn wait_for_reports_blocking(
        &self,
        result: Result<(), Error>,
        wait: ReportWait,
        in_callback: bool,
    ) -> Result<(), Error> {
        if wait.applies(&result) && !in_callback {
            self.wait_reported_blocking(self.results.mark(), Scope::All);
        }
        result
    }

    /// The `_cb` form of [`Self::wait_for_reports_blocking`]: waits on the
    /// task, without running the queued callbacks, which the caller pumps.
    async fn wait_for_reports(
        &self,
        result: Result<(), Error>,
        wait: ReportWait,
        in_callback: bool,
    ) -> Result<(), Error> {
        if wait.applies(&result) && !in_callback {
            self.results.wait_reported(self.results.mark()).await;
        }
        result
    }

    /// The `_cb` form of [`with_drain`]'s wait for the delivery reports after
    /// `result`, on the task, without running the queued callbacks.
    async fn wait_after(
        &self,
        result: Result<(), Error>,
        on_cancel: OnCancel,
        cancellation: &Cancellation,
    ) -> Result<(), Error> {
        let mark = self.results.mark();
        match on_cancel.plan(self.follows_kafka_producer_close, &result, &self.results, mark, cancellation) {
            ReportPlan::Done => return result,
            ReportPlan::Interrupted => return on_cancel.interrupted(result),
            ReportPlan::Wait => {},
            ReportPlan::WaitUnlessCancelled(scope) => {
                let waited = self
                    .wait_reported_unless_cancelled(mark, scope, cancellation, on_cancel.first(), None)
                    .await;
                if !matches!(waited, Waited::Reported) {
                    return on_cancel.interrupted(result);
                }
            },
        }
        self.results.wait_reported(mark).await;
        result
    }

    /// Waits until every `send_cb` that had returned before this call was
    /// handed to the producer: registered, refused, or waiting inside it on a
    /// task of its own, which this does not wait for (see the module docs).
    ///
    /// Fails at once on the submission task itself (a C serializer,
    /// partitioner or synchronous delivery callback that a queued `send_cb`
    /// record runs there and that calls a blocking form): the task would have
    /// to read the barrier this pushes while it waits for it.
    async fn drain_submitted_sends(&self) -> Result<(), Error> {
        if self.on_submission_task() {
            return Err(Error::local_illegal_state(SUBMISSION_TASK_DRAIN));
        }
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        // A poisoned lock still holds a valid sender: its holders only read
        // or take it.
        let sent = match &*self.submit_tx.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(tx) => tx.send(SubmitRequest::Barrier { ack: ack_tx }).is_ok(),
            // What `destroy` left running stopped the queue, and hands over
            // everything queued before it closes the producer: a `_cb` task
            // still running has nothing left to wait for.
            None => return Ok(()),
        };
        if !sent {
            return Err(Error::local_illegal_state(
                "the producer's send-submission task has stopped; records queued by send_cb were dropped without \
                 being produced and their callbacks will never fire",
            ));
        }
        ack_rx.await.map_err(|_| {
            Error::local_illegal_state(
                "the producer's send-submission task stopped while ordering queued sends; records queued by send_cb \
                 may not have been produced",
            )
        })
    }

    /// Whether the caller runs on the submission task, which hands the
    /// `send_cb` records to the producer. A blocking form keeps the task id of
    /// the thread it blocks, so this holds inside its wait too.
    fn on_submission_task(&self) -> bool {
        tokio::task::try_id().is_some_and(|current| {
            self.submission_tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&current)
        })
    }

    /// Moves the client to the runtime of closed clients once its producer's
    /// sender ended ([`ClientRuntime::retire`]). While `destroy` has not
    /// stopped the submission queue, the submission task is replaced by one
    /// on that runtime, which first awaits the old one, so the `send_cb`
    /// records queued before go first and the old task, ending with its
    /// channel, no longer holds the producer's own runtime. Nothing when the
    /// client was retired already.
    fn retire(self: &Arc<Self>) {
        let mut submit_tx = self.submit_tx.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.runtime.retire() || submit_tx.is_none() {
            return;
        }
        let previous = self.submission.lock().unwrap_or_else(PoisonError::into_inner).take();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        // The old task ends once it handed over what it holds: its channel is closed here.
        *submit_tx = Some(tx);
        let client = Arc::clone(self);
        let task = self.runtime.spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            submission_loop(client, rx).await;
        });
        self.submission_tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(task.id());
        *self.submission.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
    }

    /// After a close ended: [`Self::retire`] when the producer's sender has
    /// already ended, so a normal close leaves no thread of the producer's
    /// own behind; a close that returned before that (from a delivery
    /// callback, or cancelled) leaves it to the watcher [`ProducerHandle::new`]
    /// started. The mock has no sender: its close retires it.
    fn retire_after_close(self: &Arc<Self>) {
        if self.stopped.as_ref().is_none_or(|stopped| stopped.is_cancelled()) {
            self.retire();
        }
    }

    /// Takes the transaction-control flag, or fails as Java does when two
    /// control calls overlap.
    fn acquire_txn_control(&self) -> Result<(), Error> {
        self.txn_control_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| {
                Error::local_concurrent_modification(
                    "Transactional methods of KafkaProducer are not safe for concurrent access.",
                )
            })
    }

    /// Queues the completion of a `void` operation.
    fn deliver(
        &self,
        cb: Required<kafka_producer_Producer_init_transactions_cb_t>,
        opaque: SendPtr,
        result: Result<(), Error>,
    ) {
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to a `_cb` entry point: each
        // caller of `deliver` (`with_txn_control_cb`, `with_drain_cb`,
        // `kafka_producer_Producer_close_with_timeout_cb`) passes them on unchanged and delivers
        // them on one path only, so calling `cb` with `opaque` is the completion the caller is
        // waiting for. `error` is null or a fresh `box_error` handle made inside the job (so a job
        // a released queue drops frees the `Error` with it), owned by no one else, so handing it to
        // `cb` transfers its ownership, as `kafka_producer_Producer_init_transactions_cb_t`
        // documents; the job is a `FnOnce`, so `cb` fires at most once.
        self.queue.push(Box::new(move || unsafe {
            cb(result.err().map_or(std::ptr::null_mut(), box_error), opaque.get())
        }));
    }
}

/// The error of a blocking `flush` or transaction call made on the
/// submission task (see [`Client::drain_submitted_sends`]).
const SUBMISSION_TASK_DRAIN: &str = "A blocking flush or transaction call of a producer is not permitted from a C \
                                     serializer, partitioner or delivery callback that a record sent with send_cb \
                                     runs on the producer's send-submission task, because it would wait for that \
                                     task; use its _cb form there.";

/// Whether an operation, once done, waits for the reports of the delivery
/// callbacks queued before it ended (see `ffi::producer::callback`): Java runs
/// the callbacks on the I/O thread before a record's future completes, so
/// `flush()` and `commitTransaction()` / `abortTransaction()` (which flush)
/// return after them, and `close()` joins that thread.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReportWait {
    /// No wait (`initTransactions`, `beginTransaction`,
    /// `sendOffsetsToTransaction`).
    No,
    /// After a successful operation (`flush`, `commitTransaction`,
    /// `abortTransaction`).
    OnSuccess,
    /// Whatever the operation's outcome, without a bound: Java's `close`
    /// joins the I/O thread after `forceClose()` (`KafkaProducer#close`),
    /// a failure being thrown after it.
    Always,
}

impl ReportWait {
    fn applies(self, result: &Result<(), Error>) -> bool {
        match self {
            ReportWait::No => false,
            ReportWait::OnSuccess => result.is_ok(),
            ReportWait::Always => true,
        }
    }
}

/// Releases the transaction-control flag on every exit path, a panic
/// included.
struct TxnControlGuard(Arc<Client>);

impl Drop for TxnControlGuard {
    fn drop(&mut self) {
        self.0.txn_control_busy.store(false, Ordering::Release);
    }
}

/// The per-producer submission task: hands the `send_cb` records to the
/// producer in FIFO order, one task per producer (CLAUDE.md §13). It tries
/// each record without waiting: a record the producer takes, or refuses, is
/// delivered here, and one it would have to wait for moves to a
/// [`send_waiter`] of its own, so the task never awaits a record's wait and
/// the records behind it are not held back. Ends when the class handle is
/// destroyed and drops the sender.
async fn submission_loop(client: Arc<Client>, mut rx: UnboundedReceiver<SubmitRequest>) {
    while let Some(request) = rx.recv().await {
        let (record, callback, completion, cancellation, cb, opaque, record_opaque, ticket) = match request {
            SubmitRequest::Send { record, callback, completion, cancellation, cb, opaque, record_opaque, ticket } => {
                (record, callback, completion, cancellation, cb, opaque, record_opaque, ticket)
            },
            SubmitRequest::Barrier { ack } => {
                let _ = ack.send(());
                continue;
            },
        };
        // Test-only: parks here while a test holds the gate (see `Client`).
        #[cfg(test)]
        drop(client.submission_gate.lock().await);
        // Kept for the waiter, since `try_send` consumes the record and hands
        // back only the callback; the key and value are `void *`, so the clone
        // copies the topic and the headers, on a path that already pays a
        // thread hop per record.
        let waiting = record.clone();
        // A cancel acts only at the interrupt points of the send (its wait for metadata or buffer
        // memory, which `try_send` never takes and `send_waiter` does), as on a Java thread that
        // was interrupted before `send` (see `ffi::cancellation_token`).
        let outcome = catch_task_panic(
            "kafka_producer_Producer_send_with_callback_cb",
            cancellation.run(async { in_send(client.producer()?.try_send(record, callback)).await }),
        )
        .await;
        match outcome {
            Ok(TrySendOutcome::Accepted(future)) => {
                deliver_send(&client, cb, opaque, Ok((future, completion, record_opaque)))
            },
            Ok(TrySendOutcome::WouldBlock(callback)) => client.spawn(send_waiter(
                Arc::clone(&client),
                waiting,
                callback.map(RecordCallback::into_boxed),
                completion,
                cancellation,
                cb,
                opaque,
                record_opaque,
            )),
            Err(error) => deliver_send(&client, cb, opaque, Err(error)),
        }
        // Queued here, or owed by the waiter's own ticket.
        drop(ticket);
    }
}

/// A record the producer would have had to wait for, on metadata or on buffer
/// memory: Java's blocking `send`, for up to `max.block.ms`, run on a task of
/// its own so that it holds back no other record, as a Java `send` blocking on
/// one thread holds back no other thread's (see [`submission_loop`]). The
/// drains do not wait for it, since Java's `flush()` and `commitTransaction()`
/// do not wait for a `send` in progress either, and `close` fails it as Java's
/// does, with "Producer closed while send in progress". A spawn per record,
/// but only for a record that has to wait, never for one the producer takes at
/// once.
///
/// `callback` is the one `try_send` handed back un-invoked.
#[expect(
    clippy::too_many_arguments,
    reason = "the fields of the `SubmitRequest::Send` it continues"
)]
async fn send_waiter(
    client: Arc<Client>,
    record: GenericRecord,
    callback: Option<Box<dyn Callback>>,
    completion: Option<DeliveryCompletion>,
    cancellation: Cancellation,
    cb: Required<kafka_producer_Producer_send_cb_t>,
    opaque: SendPtr,
    record_opaque: usize,
) {
    let result = catch_task_panic(
        "kafka_producer_Producer_send_with_callback_cb",
        cancellation.run(async { in_send(client.producer()?.send_with_callback(record, callback)).await }),
    )
    .await;
    deliver_send(&client, cb, opaque, result.map(|future| (future, completion, record_opaque)));
}

/// The record's future type the Rust producer returns.
type RecordFuture = crate::common::KafkaFuture<RecordMetadata>;
/// Completes the C future of a record sent with a delivery callback, once the
/// callback has run, with the record's metadata handle.
type DeliveryCompletion = KafkaFutureImpl<Arc<FfiValue>>;

/// Queues the completion of a `send`: the future handle on success, the
/// error otherwise. On `Err` the Rust producer owns the delivery-callback
/// obligation (it fires the callback itself when the record was registered),
/// so nothing is fired here.
fn deliver_send(
    client: &Arc<Client>,
    cb: Required<kafka_producer_Producer_send_cb_t>,
    opaque: SendPtr,
    result: Result<(RecordFuture, Option<DeliveryCompletion>, usize), Error>,
) {
    // The handles are made inside the job, so a job a released queue drops
    // frees the future and the error with it.
    let owner = Arc::clone(&client.future_owner);
    client.queue.push(Box::new(move || {
        let (value, error) = match result {
            Ok((future, completion, record_opaque)) => (
                box_record_future(owner, future, completion, record_opaque),
                std::ptr::null_mut(),
            ),
            Err(error) => (std::ptr::null_mut(), box_error(error)),
        };
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to
        // `kafka_producer_Producer_send_with_callback_cb` (or to `send_cb`, which forwards to it),
        // which, the producer having had to wait for the record, `queue_send` puts in one
        // `SubmitRequest::Send`, which `submission_loop` delivers here once, itself or through the
        // one `send_waiter` it moves the record to (when the channel refuses the request,
        // `queue_send` calls `cb` itself instead), so calling `cb` with `opaque` is the completion
        // the caller is waiting for. `value` and `error` are each null or the fresh future or
        // error handle made just above, owned by no one else, so handing them to `cb` transfers
        // their ownership, as `kafka_producer_Producer_send_cb_t` documents; the job is a
        // `FnOnce`, so `cb` fires at most once.
        unsafe { cb(value, error, opaque.get()) }
    }));
}

impl Client {
    /// The C future a `send` hands out (see [`box_record_future`]).
    fn box_send_future(
        &self,
        future: RecordFuture,
        completion: Option<DeliveryCompletion>,
        opaque: usize,
    ) -> *mut kafka_common_KafkaFuture_t {
        box_record_future(Arc::clone(&self.future_owner), future, completion, opaque)
    }
}

/// The C future a `send` hands out: the producer's own future for a record
/// sent without a delivery callback or with a synchronous one, its metadata
/// handle carrying the record's `opaque`; or, with an asynchronous callback,
/// the future its report completes (`completion`, see [`delivery_callback`]),
/// whose blocking `get` runs the queued callbacks while it waits. Either
/// checks a cancel first, as `FutureRecordMetadata#get` does. It keeps the
/// runtime of `owner` running while it is held.
fn box_record_future(
    owner: Arc<FutureOwner>,
    future: RecordFuture,
    completion: Option<DeliveryCompletion>,
    opaque: usize,
) -> *mut kafka_common_KafkaFuture_t {
    match completion {
        None => box_record_send_future(future, opaque, owner),
        // The report completes it with the very metadata value the callback received.
        Some(completion) => {
            box_send_future(completion.future(), Arc::clone(&owner.runtime), Arc::clone(&owner.queue), true)
        },
    }
}

/// The class handle behind `kafka_producer_KafkaProducer_t` and
/// `kafka_producer_MockProducer_t`: the concrete producer and the shared
/// client state, which owns the runtime that drives both.
pub(crate) struct ProducerHandle<P: ?Sized> {
    /// The producer's one strong reference ([`Client::producer`] is weak).
    producer: Arc<P>,
    /// The `kafka_producer_Producer_t` view is the address of this field in
    /// the boxed handle.
    client: Arc<Client>,
}

impl<P> ProducerHandle<P>
where
    P: DynTrySend<GenericValue, GenericValue> + 'static,
{
    /// Builds the producer with `make`, inside the context of a fresh
    /// multi-thread runtime (a `KafkaProducer` spawns its Sender task on
    /// construction), and wraps it with the runtime and the submission task.
    ///
    /// `follows_kafka_producer_close` is true for a `KafkaProducer`, whose
    /// `close(Duration)` rejects a negative timeout and, from a delivery
    /// callback, overrides a positive one to zero, and whose `flush()` fails
    /// from a delivery callback; false for the mock, which does neither (see
    /// [`Client::follows_kafka_producer_close`]).
    ///
    /// `tries_send_inline` is false when a serializer of the producer is a C
    /// implementation (see [`Client::tries_send_inline`]); `sends_serialized`
    /// is true when both are the `NULL` pass-through (see
    /// [`Client::sends_serialized`]).
    ///
    /// `gate` is the producer's gate ([`ClientGate`]), which its notify hook
    /// and its C interfaces (its C serializers' and C partitioner's adapters)
    /// enter: [`Self::release`] releases it, and they are not called after it.
    pub(crate) fn new(
        make: impl FnOnce() -> Result<P, Error>,
        follows_kafka_producer_close: bool,
        tries_send_inline: bool,
        sends_serialized: bool,
        gate: Arc<ClientGate>,
    ) -> Result<Box<Self>, Error> {
        init_default_logger();
        let runtime = ClientRuntime::new("kafka-producer-ffi");
        let producer = {
            let threads = runtime.running();
            let _enter = threads.enter();
            Arc::new(make()?)
        };
        let (submit_tx, submit_rx) = tokio::sync::mpsc::unbounded_channel();
        let dyn_producer: Arc<DynProducerGv> = Arc::clone(&producer) as Arc<DynProducerGv>;
        let queue = Arc::new(CallbackQueue::with_gate(gate));
        let results = Arc::new(CallbackResults::new());
        let stopped = dyn_producer.sender_stopped();
        let client = Arc::new(Client {
            producer: Arc::downgrade(&dyn_producer),
            future_owner: Arc::new(FutureOwner { runtime: Arc::clone(&runtime), queue: Arc::clone(&queue) }),
            runtime,
            stopped,
            sync_target: Arc::new(SyncDeliveryTarget::new(Arc::clone(queue.gate()))),
            queue,
            results,
            submit_tx: Mutex::new(Some(submit_tx)),
            submission: Mutex::new(None),
            submission_tasks: Mutex::new(Vec::new()),
            #[cfg(test)]
            submission_gate: tokio::sync::Mutex::new(()),
            txn_control_busy: AtomicBool::new(false),
            #[cfg(test)]
            tasks: Mutex::new(Vec::new()),
            follows_kafka_producer_close,
            tries_send_inline,
            sends_serialized,
        });
        let submission = client.runtime.spawn(submission_loop(Arc::clone(&client), submit_rx));
        // Set before any request can reach the task, since none is queued before `new` returns.
        client
            .submission_tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(submission.id());
        *client.submission.lock().unwrap_or_else(PoisonError::into_inner) = Some(submission);
        if let Some(stopped) = &client.stopped {
            // Weak, so the watcher keeps nothing alive: the runtime it runs on stops as before
            // once the client and its futures are gone, dropping it.
            let watched = Arc::downgrade(&client);
            client.runtime.retire_when_stopped(stopped.clone(), move || {
                if let Some(client) = watched.upgrade() {
                    client.retire();
                }
            });
        }
        Ok(Box::new(Self { producer, client }))
    }

    /// The concrete producer.
    pub(crate) fn producer(&self) -> &P {
        &self.producer
    }

    /// The concrete producer, owned, for a test that reads it beside the
    /// calls it makes on the handle.
    #[cfg(test)]
    pub(crate) fn producer_arc(&self) -> Arc<P> {
        Arc::clone(&self.producer)
    }

    /// The `Producer` view of this handle (see the module docs).
    pub(crate) fn as_producer(&self) -> *const kafka_producer_Producer_t {
        &self.client as *const Arc<Client> as *const kafka_producer_Producer_t
    }

    /// The runtime of this handle, for a test that watches it stop once the
    /// handle is destroyed.
    #[cfg(test)]
    pub(crate) fn runtime_for_test(&self) -> std::sync::Weak<crate::ffi::common::RuntimeThreads> {
        self.client.runtime.own_threads_for_test()
    }

    /// Releases the producer's gate for `export`, its `_destroy`, which then
    /// calls [`Self::destroy`]: fails, leaving the handle as it was, while the
    /// calling thread is inside a call, callback or C function of the
    /// producer, or a C function of the caller's (the notify hook, a C
    /// serializer or partitioner) runs on one of its threads
    /// ([`ClientGate::release`]).
    pub(crate) fn release(&self, export: &str) -> Result<(), Error> {
        self.client
            .queue
            .release_gate(export, crate::ffi::client_gate::handle_range(self))
    }

    /// Releases the handle without waiting and without running a callback
    /// (see the module docs, "Destroy"): the queued callbacks and `_cb`
    /// completions are dropped, as is every one queued later; the delivery
    /// callbacks awaiting their report count as reported, so each record's
    /// future completes with the record's outcome; the producer's C
    /// interfaces are no longer called. A task on the client's runtime then
    /// hands the records still queued by `send_cb` to the producer, closes a
    /// `KafkaProducer` the caller did not close, as `close()` closes it, and
    /// drops the producer; the runtime stops once that task, the tasks of
    /// the `_cb` calls still running and every future of the producer are
    /// gone ([`ClientRuntime`]). A mock with nothing on its way to it and no
    /// operation in flight has no work left: it is dropped before this
    /// returns.
    ///
    /// The caller released the producer's gate first ([`Self::release`]).
    pub(crate) fn destroy(self) {
        let Self { mut producer, client } = self;
        debug_assert!(client.queue.gate().is_released());
        client.queue.release();
        client.results.release();
        // A mock has no background work to finish: with no record on its way to it and no
        // operation of it in flight, it is dropped here, what it holds (an error set to be
        // thrown, say) with it. The submission task then ends with its channel.
        if !producer.has_unclosed_sender()
            && !client.follows_kafka_producer_close
            && client.queue.outstanding() == 0
            && Arc::get_mut(&mut producer).is_some()
        {
            drop(producer);
            drop(client.submit_tx.lock().unwrap_or_else(PoisonError::into_inner).take());
            client.queue.mark_client_stopped();
            return;
        }
        let releasing = Arc::clone(&client);
        client.runtime.spawn(async move {
            // Every `send_cb` that had returned is handed over before the close, as by `close()`.
            // The task is taken after the channel: a retire then no longer replaces it.
            drop(releasing.submit_tx.lock().unwrap_or_else(PoisonError::into_inner).take());
            let submission = releasing.submission.lock().unwrap_or_else(PoisonError::into_inner).take();
            if let Some(submission) = submission {
                let _ = submission.await;
            }
            // A `KafkaProducer` the caller did not close: its sender sends the records it holds,
            // each within `delivery.timeout.ms`, and aborts an open transaction, as Java's I/O
            // thread goes on after its producer was collected.
            if producer.has_unclosed_sender()
                && let Err(error) = catch_task_panic("kafka_producer_KafkaProducer_destroy", producer.close()).await
            {
                log::warn!("Closing the producer after its handle was destroyed failed: {error}");
            }
            // A close stopped at its join (cancelled, or made from a delivery callback) left the
            // sender running: the records it aborts complete before the client is reported stopped.
            producer.join_unjoined_sender().await;
            drop(producer);
            releasing.queue.mark_client_stopped();
        });
    }
}

/// The client behind an interface handle.
///
/// # Safety
///
/// `producer` must be a live view from an `__as_Producer` function, kept
/// alive for `'a`.
unsafe fn client_ref<'a>(producer: *const kafka_producer_Producer_t, param: &'static str) -> &'a Arc<Client> {
    // SAFETY: Per this function's `# Safety`, `producer` is a live view from an `__as_Producer`
    // function, kept alive for `'a`. Both such functions return `ProducerHandle::as_producer`, the
    // address of the `Arc<Client>` boxed in the class handle's `client` field, so the cast reads
    // that `Arc<Client>`, which lives as long as the class handle. It is only ever read, never
    // written, so the shared reference is sound.
    unsafe { require_ref::<_, Arc<Client>>(producer, param) }
}

/// Where the guard of a `_cb` entry point delivers a caught panic: the
/// producer's callbacks vector, or the calling thread when `producer` is NULL,
/// so a NULL handle still reaches `cb` once, with Java's error (see
/// [`deliver_panic`]).
///
/// # Safety
///
/// `producer` must be NULL or a live view from an `__as_Producer` function.
pub(crate) unsafe fn completion_sink(producer: *const kafka_producer_Producer_t) -> impl FnOnce(CallbackJob) {
    // SAFETY: Per this function's `# Safety`, a non-NULL `producer` is a live view, as
    // `client_ref` requires; the reference is used only to clone the `Arc`, within this statement.
    let client = (!producer.is_null()).then(|| Arc::clone(unsafe { client_ref(producer, "producer") }));
    move |job| match client {
        Some(client) => client.queue.push(job),
        None => job(),
    }
}

/// Runs a transaction-control operation on the calling thread: takes the
/// flag, drains the submission queue, runs `op`, then releases the flag and
/// waits as `wait` asks (see [`Client::wait_for_reports_blocking`]). An
/// error is stored in `*out_err`.
///
/// # Safety
///
/// `out_err` must be as `store_error` requires.
unsafe fn with_txn_control<F, Fut>(
    client: &Arc<Client>,
    wait: ReportWait,
    cancellation: Cancellation,
    out_err: *mut *mut kafka_common_Error_t,
    op: F,
) where
    F: FnOnce(Arc<DynProducerGv>) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    if let Err(error) = client.acquire_txn_control() {
        // SAFETY: Per this function's `# Safety`, `out_err` is as `store_error` requires.
        return unsafe { store_error(out_err, error) };
    }
    let in_callback = client.in_callback();
    let result = {
        let _guard = TxnControlGuard(Arc::clone(client));
        // A cancellation stops the operation at its `TransactionalRequestResult` wait, before
        // its result was acknowledged, so the request goes on in the producer as after Java's
        // `InterruptException` and a retried call picks up its cached result; the drain, which
        // hands over what Java's sends did before the call, is no interrupt point.
        client.producer().and_then(|producer| {
            client.runtime.block_on(cancellation.run(async {
                client.drain_submitted_sends().await?;
                op(producer).await
            }))
        })
    };
    let result = client.wait_for_reports_blocking(result, wait, in_callback);
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// The `_cb` form of [`with_txn_control`]: the drain, `op` and the wait run
/// on a spawned task and the result is queued; a panic on the task is queued
/// as the [`panic_error`](crate::ffi::common::panic_error) of `fn_name`, the
/// entry point. The wait does not run the queued callbacks (the caller pumps
/// them) and so happens from a delivery callback too: it cannot block it.
fn with_txn_control_cb<F, Fut>(
    fn_name: &'static str,
    client: &Arc<Client>,
    wait: ReportWait,
    cancellation: Cancellation,
    cb: Required<kafka_producer_Producer_init_transactions_cb_t>,
    opaque: *mut c_void,
    op: F,
) where
    F: FnOnce(Arc<DynProducerGv>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + Send,
{
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    let opaque = SendPtr(opaque);
    if let Err(error) = client.acquire_txn_control() {
        client.deliver(cb, opaque, Err(error));
        return;
    }
    let guard = TxnControlGuard(Arc::clone(client));
    let task_client = Arc::clone(client);
    client.spawn(async move {
        let result = catch_task_panic(
            fn_name,
            cancellation.run(async {
                let _guard = guard;
                task_client.drain_submitted_sends().await?;
                op(task_client.producer()?).await
            }),
        )
        .await;
        let result = task_client.wait_for_reports(result, wait, false).await;
        task_client.deliver(cb, opaque, result);
    });
}

/// `commitTransaction` (`committed`) or `abortTransaction`, blocking: takes
/// the flag, drains the submission queue and runs the operation up to the
/// completion of its EndTxn result, releases the flag, then waits for the
/// transaction's delivery reports and acknowledges the result
/// ([`Client::acknowledge_end_transaction_blocking`]). A `MockProducer`'s
/// operation ends at once and waits for the reports as
/// [`with_txn_control`] does. An error is stored in `*out_err`.
///
/// # Safety
///
/// `out_err` must be as `store_error` requires.
unsafe fn with_end_transaction(
    client: &Arc<Client>,
    committed: bool,
    cancellation: Cancellation,
    out_err: *mut *mut kafka_common_Error_t,
) {
    if let Err(error) = client.acquire_txn_control() {
        // SAFETY: Per this function's `# Safety`, `out_err` is as `store_error` requires.
        return unsafe { store_error(out_err, error) };
    }
    let in_callback = client.in_callback();
    let ended = {
        let _guard = TxnControlGuard(Arc::clone(client));
        // As in `with_txn_control`: a cancellation stops the operation at its
        // `TransactionalRequestResult` wait, before its result was acknowledged.
        client.producer().and_then(|producer| {
            let ended = client.runtime.block_on(cancellation.run(async {
                client.drain_submitted_sends().await?;
                producer.end_transaction(committed).await
            }))?;
            Ok((producer, ended))
        })
    };
    let result = match ended {
        Ok((producer, EndTransaction::Completed(completed))) => {
            client.acknowledge_end_transaction_blocking(&*producer, &completed, in_callback, &cancellation)
        },
        Ok((_, EndTransaction::Ended)) => client.wait_for_reports_blocking(Ok(()), ReportWait::OnSuccess, in_callback),
        Err(error) => Err(error),
    };
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// The `_cb` form of [`with_end_transaction`]: everything runs on a spawned
/// task and the result is queued; a panic on the task is queued as the
/// [`panic_error`](crate::ffi::common::panic_error) of `fn_name`, the entry
/// point. The wait does not run the queued callbacks (the caller pumps them)
/// and so happens from a delivery callback too: it cannot block it.
fn with_end_transaction_cb(
    fn_name: &'static str,
    client: &Arc<Client>,
    committed: bool,
    cancellation: Cancellation,
    cb: Required<kafka_producer_Producer_init_transactions_cb_t>,
    opaque: *mut c_void,
) {
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    let opaque = SendPtr(opaque);
    if let Err(error) = client.acquire_txn_control() {
        client.deliver(cb, opaque, Err(error));
        return;
    }
    let guard = TxnControlGuard(Arc::clone(client));
    let task_client = Arc::clone(client);
    client.spawn(async move {
        let result = catch_task_panic(fn_name, async {
            let (producer, ended) = cancellation
                .run(async {
                    let _guard = guard;
                    task_client.drain_submitted_sends().await?;
                    let producer = task_client.producer()?;
                    let ended = producer.end_transaction(committed).await?;
                    Ok::<_, Error>((producer, ended))
                })
                .await?;
            match ended {
                EndTransaction::Completed(completed) => {
                    task_client
                        .acknowledge_end_transaction(&*producer, &completed, &cancellation)
                        .await
                },
                EndTransaction::Ended => task_client.wait_for_reports(Ok(()), ReportWait::OnSuccess, false).await,
            }
        })
        .await;
        task_client.deliver(cb, opaque, result);
    });
}

/// How long a [`with_drain`] operation may wait for the submission queue.
#[derive(Clone, Copy)]
enum DrainBound {
    /// Until every queued `send_cb` was handed over (`flush`, `close()`).
    Unbounded,
    /// At most this long; the operation gets the time left (`close(Duration)`).
    Within(Duration),
}

impl Client {
    /// Drains the submission queue within `bound` and returns the time left
    /// of it (`Duration::MAX` when unbounded).
    ///
    /// Giving up on the drain is cancel-safe: the drain has only queued a
    /// `Barrier` and awaits its oneshot, so a late ack is discarded, and the
    /// records still queued are handed over afterwards, to a producer that by
    /// then refuses them.
    async fn drain_within(&self, bound: DrainBound) -> Result<Duration, Error> {
        match bound {
            DrainBound::Unbounded => self.drain_submitted_sends().await.map(|()| Duration::MAX),
            DrainBound::Within(timeout) => {
                let start = Instant::now();
                if let Ok(result) = tokio::time::timeout(timeout, self.drain_submitted_sends()).await {
                    result?;
                }
                Ok(timeout.saturating_sub(start.elapsed()))
            },
        }
    }
}

/// Runs a non-transactional `void` operation after draining the submission
/// queue within `bound`, on the calling thread, then waits as `wait` asks
/// (see [`Client::wait_for_reports_blocking`]); `op` gets the time left of
/// `bound`. `in_callback` is [`Client::in_callback`], read by the caller.
///
/// A cancellation interrupts the operation at its interrupt points (see
/// `ffi::cancellation_token`); a close goes on after one, as Java's does. The
/// wait for the delivery reports is part of the operation's last interrupt
/// point ([`OnCancel`]).
fn with_drain<F, Fut>(
    client: &Arc<Client>,
    bound: DrainBound,
    wait: ReportWait,
    in_callback: bool,
    cancellation: Cancellation,
    on_cancel: OnCancel,
    op: F,
) -> Result<(), Error>
where
    F: FnOnce(Arc<DynProducerGv>, Duration) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + Send + 'static,
{
    // On the submission task the drain could only end after this call returned: a close goes on
    // without it, as one whose bounded drain ran out of time, while a flush fails in the drain.
    let skips_drain = matches!(on_cancel, OnCancel::Close) && client.on_submission_task();
    let result = client.producer().and_then(|producer| {
        let task_client = Arc::clone(client);
        // The drain hands over the `send_cb` records, which Java's sends did before the call:
        // no interrupt point.
        let drained = async move {
            let left = match (skips_drain, bound) {
                (true, DrainBound::Unbounded) => Duration::MAX,
                (true, DrainBound::Within(timeout)) => timeout,
                (false, bound) => task_client.drain_within(bound).await?,
            };
            // From a delivery callback a `KafkaProducer`'s close does not join its I/O task, as
            // Java's does not from the I/O thread.
            with_invoked_from_callback(in_callback, op(producer, left)).await
        };
        client.runtime.block_on(cancellation.run(drained))
    });
    if !(wait.applies(&result) && !in_callback) {
        return result;
    }
    let mark = client.results.mark();
    match on_cancel.plan(
        client.follows_kafka_producer_close,
        &result,
        &client.results,
        mark,
        &cancellation,
    ) {
        ReportPlan::Done => return result,
        ReportPlan::Interrupted => return on_cancel.interrupted(result),
        ReportPlan::Wait => {},
        ReportPlan::WaitUnlessCancelled(scope) => {
            let waited =
                client.wait_reported_unless_cancelled_blocking(mark, scope, &cancellation, on_cancel.first(), None);
            if !matches!(waited, Waited::Reported) {
                return on_cancel.interrupted(result);
            }
        },
    }
    client.wait_reported_blocking(mark, Scope::All);
    result
}

/// Where a waiting producer operation's wait for the C delivery reports
/// stands in its Java interrupt points: those callbacks run on Java's I/O
/// thread inside the operation's last wait, so a cancel while they report is a
/// cancel at that wait, which stops at once, as Java's does, leaving the
/// callbacks to fire later through `__execute_callbacks`. Only a
/// `KafkaProducer`'s: `MockProducer#flush` and `#close` run the callbacks
/// inline, with no interrupt point.
#[derive(Clone, Copy)]
enum OnCancel {
    /// `flush`: inside `KafkaProducer#flush`'s `awaitFlushCompletion`, as a
    /// batch's callbacks run before its `ProduceRequestResult` completes; a
    /// cancel before or during the wait for the batches' pending reports
    /// throws "Flush interrupted." at once, as `CountDownLatch#await` checks the
    /// interrupt first. The reports of records that failed inside `send`
    /// ([`Scope::Deferred`] leaves them out), whose callbacks Java ran in
    /// `send`, are waited for after that, outside the interrupt point.
    Flush,
    /// `close`: inside the `KafkaProducer#close` join of the I/O thread. An
    /// interrupted join already ended the close without waiting. While a
    /// report is pending, Java's close is still in that join (the I/O thread
    /// runs a batch's callbacks before it ends), so a cancel before or during
    /// the wait for the pending reports gives the join's interrupt at once,
    /// in place of an error the rest of the close recorded (the serializers'
    /// close, which Rust runs before this wait and Java after its joins); with
    /// no report pending the close keeps its outcome, as `Thread#join`
    /// returns for a thread that ended. The wait covers the reports of
    /// records that failed inside `send` too ([`Scope::All`]): Java ran those
    /// callbacks in `send`, on the thread the interrupt targets, so an
    /// interrupt that came while they ran is still set at the close's first
    /// join, which throws; the binding cannot tell a cancel that came while
    /// such a callback ran from one that came after, and keeps the first.
    Close,
}

/// Which of the reports and a cancel a report wait answers when both are in:
/// Java's `CountDownLatch#await` checks the interrupt first, `Thread#join` its
/// thread first (see `ffi::cancellation_token`).
#[derive(Clone, Copy)]
enum First {
    Result,
    Interrupt,
}

/// How a cancellable report wait ended.
enum Waited {
    Reported,
    Cancelled,
    TimedOut,
}

/// How a waiting producer operation waits for the C delivery reports once its
/// Rust operation ended ([`OnCancel::plan`]).
enum ReportPlan {
    /// It does not wait: the operation was interrupted.
    Done,
    /// It reports [`OnCancel::interrupted`] at once.
    Interrupted,
    /// It waits for every report, uninterruptibly.
    Wait,
    /// It waits for the reports of the scope unless the token is cancelled
    /// first, then for every report.
    WaitUnlessCancelled(Scope),
}

impl OnCancel {
    /// How the operation, which ended with `result`, waits for the reports
    /// `results` registered before `mark`; only a `KafkaProducer`
    /// (`kafka_producer`) has the interrupt point.
    fn plan(
        self,
        kafka_producer: bool,
        result: &Result<(), Error>,
        results: &CallbackResults,
        mark: Mark,
        cancellation: &Cancellation,
    ) -> ReportPlan {
        if !kafka_producer {
            return ReportPlan::Wait;
        }
        match self {
            Self::Flush if results.reported_before_in(mark, Scope::Deferred) => ReportPlan::Wait,
            Self::Flush if cancellation.is_cancelled() => ReportPlan::Interrupted,
            Self::Flush => ReportPlan::WaitUnlessCancelled(Scope::Deferred),
            Self::Close if result.as_ref().is_err_and(Error::is_interrupt_error) => ReportPlan::Done,
            Self::Close if results.reported_before_in(mark, Scope::All) => ReportPlan::Wait,
            Self::Close if cancellation.is_cancelled() => ReportPlan::Interrupted,
            Self::Close => ReportPlan::WaitUnlessCancelled(Scope::All),
        }
    }

    /// The outcome of an operation that ended with `result` and was then
    /// interrupted at its wait for the reports: a flush keeps an earlier
    /// error, a close reports the interrupt of its join.
    fn interrupted(self, result: Result<(), Error>) -> Result<(), Error> {
        match (result, self) {
            (Ok(()), Self::Flush) => Err(Error::Interrupt(InterruptError::new("Flush interrupted."))),
            (result, Self::Flush) => result,
            // Java records the join's interrupt first, before every error of the rest of its close.
            (_, Self::Close) => Err(interrupted()),
        }
    }

    /// Which of the reports and a cancel the operation's wait answers first:
    /// `ProduceRequestResult#await` checks the interrupt first,
    /// `Thread#join` the thread.
    fn first(self) -> First {
        match self {
            Self::Flush => First::Interrupt,
            Self::Close => First::Result,
        }
    }
}

/// The `_cb` form of [`with_drain`], whose wait runs on the task without
/// running the queued callbacks; a panic on the task is queued as the
/// [`panic_error`](crate::ffi::common::panic_error) of `fn_name`, the entry
/// point.
#[expect(clippy::too_many_arguments)]
fn with_drain_cb<F, Fut>(
    fn_name: &'static str,
    client: &Arc<Client>,
    bound: DrainBound,
    wait: ReportWait,
    in_callback: bool,
    cancellation: Cancellation,
    on_cancel: OnCancel,
    cb: Required<kafka_producer_Producer_init_transactions_cb_t>,
    opaque: *mut c_void,
    op: F,
) where
    F: FnOnce(Arc<DynProducerGv>, Duration) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Error>> + Send,
{
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    let opaque = SendPtr(opaque);
    let task_client = Arc::clone(client);
    client.spawn(async move {
        let op = catch_task_panic(fn_name, async {
            let left = task_client.drain_within(bound).await?;
            // As in `with_drain`.
            with_invoked_from_callback(in_callback, op(task_client.producer()?, left)).await
        });
        let result = cancellation.run(op).await;
        let result = if wait.applies(&result) && !in_callback {
            task_client.wait_after(result, on_cancel, &cancellation).await
        } else {
            result
        };
        if matches!(on_cancel, OnCancel::Close) {
            task_client.retire_after_close();
        }
        task_client.deliver(cb, opaque, result);
    });
}

/// Reads a `kafka_Map_t` of `kafka_common_TopicPartition_t *` to
/// `kafka_consumer_OffsetAndMetadata_t *`.
///
/// # Safety
///
/// `offsets` must be a live map whose keys and values are live handles of
/// those types, and no other call may mutate it during this one.
unsafe fn offsets_map(offsets: *const kafka_Map_t) -> HashMap<TopicPartition, OffsetAndMetadata> {
    // SAFETY: Per this function's `# Safety`, `offsets` is a live map that no other call mutates
    // during this one, as `require_map` requires; the entries are read only within this expression.
    unsafe { require_map(offsets, "offsets") }
        .iter()
        .map(|&(tp, oam)| {
            (
                // SAFETY: Per this function's `# Safety`, every key of `offsets` is a live
                // topic-partition handle, as `topic_partition_ref` requires; the reference is only
                // cloned.
                unsafe { topic_partition_ref(tp as *const _, "tp") }.clone(),
                // SAFETY: Per this function's `# Safety`, every value of `offsets` is a live
                // offset-and-metadata handle, as `offset_and_metadata_ref` requires; the reference
                // is only cloned.
                unsafe { offset_and_metadata_ref(oam as *const kafka_consumer_OffsetAndMetadata_t, "oam") }.clone(),
            )
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Callback typedefs
// ---------------------------------------------------------------------------

/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_init_transactions_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_begin_transaction_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_send_offsets_to_transaction_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_commit_transaction_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_abort_transaction_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_flush_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_close_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `void` operation: `error` is `NULL` on success and owned
/// by the callee otherwise.
pub type kafka_producer_Producer_close_with_timeout_cb_t =
    Option<unsafe extern "C" fn(error: *mut kafka_common_Error_t, opaque: *mut c_void)>;
/// Completion of a `send`: `value` is the owned
/// `kafka_common_KafkaFuture_t *` resolving to a
/// `kafka_producer_RecordMetadata_t *` borrowed from the future (`NULL` on
/// failure), `error` the owned failure (`NULL` on success).
pub type kafka_producer_Producer_send_cb_t = Option<
    unsafe extern "C" fn(value: *mut kafka_common_KafkaFuture_t, error: *mut kafka_common_Error_t, opaque: *mut c_void),
>;
/// Completion of a `send`: `value` is the owned
/// `kafka_common_KafkaFuture_t *` resolving to a
/// `kafka_producer_RecordMetadata_t *` borrowed from the future (`NULL` on
/// failure), `error` the owned failure (`NULL` on success).
pub type kafka_producer_Producer_send_with_callback_cb_t = Option<
    unsafe extern "C" fn(value: *mut kafka_common_KafkaFuture_t, error: *mut kafka_common_Error_t, opaque: *mut c_void),
>;

/// Completion of `partitions_for`: `value` is the owned `kafka_List_t *` of
/// owned `kafka_common_PartitionInfo_t *` (`NULL` on failure).
pub type kafka_producer_Producer_partitions_for_cb_t =
    Option<unsafe extern "C" fn(value: *mut kafka_List_t, error: *mut kafka_common_Error_t, opaque: *mut c_void)>;

/// The hook fired once each time the callback vector goes from empty to
/// non-empty, from a Rust task: it may only schedule a later
/// [`kafka_producer_Producer__execute_callbacks`], never run callbacks.
pub type kafka_producer_Producer_callbacks_notify_fn_t = Option<unsafe extern "C" fn(opaque: *mut c_void)>;

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

/// `Producer.initTransactions()`, blocking.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no `transactional.id` has been configured
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` error indicating that the configured
///   transactional.id is not authorized, or the idempotent producer id is unavailable. See the
///   error for more details. User may retry this function call after fixing the permission.
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for initialize the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_init_transactions(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `out_err` is as `with_txn_control` requires.
    unsafe {
        with_txn_control(
            client_ref(self_, "self_"),
            ReportWait::No,
            cancellation,
            out_err,
            |p| async move { p.init_transactions().await },
        )
    }
}

/// `Producer.initTransactions()`, completion queued.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no `transactional.id` has been configured
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` error indicating that the configured
///   transactional.id is not authorized, or the idempotent producer id is unavailable. See the
///   error for more details. User may retry this function call after fixing the permission.
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for initialize the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as the last step of `with_txn_control_cb`: to `Client::deliver` before its early return,
    // or to the task `Client::spawn` registers, after which nothing can panic. So `cb` has not
    // fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_init_transactions_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_init_transactions_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    with_txn_control_cb(
        "kafka_producer_Producer_init_transactions_cb",
        // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
        // `with_txn_control_cb` uses the reference only before it returns, cloning the `Arc` for
        // the task it spawns.
        unsafe { client_ref(self_, "self_") },
        ReportWait::No,
        cancellation,
        cb,
        opaque,
        |p| async move { p.init_transactions().await },
    );
}

/// `Producer.beginTransaction()`: synchronous in Java and Rust, still
/// ordered after the sends that returned before it, like every control
/// operation.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no `transactional.id` has been configured
///   or if `kafka_producer_Producer_init_transactions` has not yet been invoked
/// - `kafka_common_Error_is_producer_fenced_error` if another producer with the same
///   transactional.id is active
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   `transactional.id` is not authorized. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_begin_transaction(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `out_err` is as `with_txn_control` requires.
    unsafe {
        with_txn_control(
            client_ref(self_, "self_"),
            ReportWait::No,
            cancellation,
            out_err,
            |p| async move { p.begin_transaction() },
        )
    }
}

/// `Producer.beginTransaction()`, completion queued: ordered after the queued
/// `send_cb`s like the blocking form, without blocking the caller on them.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no `transactional.id` has been configured
///   or if `kafka_producer_Producer_init_transactions` has not yet been invoked
/// - `kafka_common_Error_is_producer_fenced_error` if another producer with the same
///   transactional.id is active
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   `transactional.id` is not authorized. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as the last step of `with_txn_control_cb`: to `Client::deliver` before its early return,
    // or to the task `Client::spawn` registers, after which nothing can panic. So `cb` has not
    // fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_begin_transaction_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_begin_transaction_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    with_txn_control_cb(
        "kafka_producer_Producer_begin_transaction_cb",
        // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
        // `with_txn_control_cb` uses the reference only before it returns, cloning the `Arc` for
        // the task it spawns.
        unsafe { client_ref(self_, "self_") },
        ReportWait::No,
        cancellation,
        cb,
        opaque,
        |p| async move { p.begin_transaction() },
    );
}

/// `Producer.sendOffsetsToTransaction(Map<TopicPartition, OffsetAndMetadata>,
/// ConsumerGroupMetadata)`, blocking: `offsets` maps
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// and is copied during the call.
///
/// # Parameters
///
/// - `offsets` - the offsets to commit, the next message your application will consume for each
///   partition
/// - `group_metadata` - the consumer group metadata, extracted from the consumer via
///   `kafka_consumer_Consumer_group_metadata`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started.
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0) or the broker doesn't
///   support the latest version of transactional API with all consumer group metadata (i.e. if its
///   version is lower than 2.5.0).
/// - `kafka_common_Error_is_unsupported_for_message_format_error` fatal error indicating the
///   message format used for the offsets topic on the broker does not support transactions
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized, or the consumer group id is not authorized.
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried (e.g. if the consumer has been kicked out of the group). Users should handle this by
///   aborting the transaction.
/// - `kafka_common_Error_is_fenced_instance_id_error` if this producer instance gets fenced by
///   broker due to a mis-configured consumer instance id within group metadata.
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal or
///   abortable error, or for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the combined time taken for resolving topic metadata
///   and sending the offsets has surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Panics
///
/// - `LocalIllegalArgumentError` ("Consumer group metadata could not be null") if `group_metadata` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live view, `offsets` a live map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one, and `group_metadata` a live
/// handle. `out_err` must be a valid slot pointing at null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send_offsets_to_transaction(
    self_: *const kafka_producer_Producer_t,
    offsets: *const kafka_Map_t,
    group_metadata: *const kafka_consumer_ConsumerGroupMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // Java's `KafkaProducer.throwIfInvalidGroupMetadata` runs before `offsets` is read.
    if group_metadata.is_null() {
        fail(Error::local_illegal_argument("Consumer group metadata could not be null"));
    }
    // SAFETY: Per this function's `# Safety`, `group_metadata` is a live handle, as
    // `group_metadata_for_call` requires. A C implementation is read here, on the calling thread,
    // so the producer never calls a function of the caller's on its own threads.
    let metadata = unsafe { group_metadata_for_call(group_metadata, "group_metadata") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a live map of topic-partition to
    // offset-and-metadata handles that no other call mutates during this one, as `offsets_map`
    // requires.
    let offsets = unsafe { offsets_map(offsets) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `out_err` is as `with_txn_control` requires.
    unsafe {
        with_txn_control(
            client_ref(self_, "self_"),
            ReportWait::No,
            cancellation,
            out_err,
            |p| async move { p.send_offsets_to_transaction(offsets, &*metadata).await },
        )
    }
}

/// `Producer.sendOffsetsToTransaction(...)`, completion queued.
///
/// # Parameters
///
/// - `offsets` - the offsets to commit, the next message your application will consume for each
///   partition
/// - `group_metadata` - the consumer group metadata, extracted from the consumer via
///   `kafka_consumer_Consumer_group_metadata`
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started.
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0) or the broker doesn't
///   support the latest version of transactional API with all consumer group metadata (i.e. if its
///   version is lower than 2.5.0).
/// - `kafka_common_Error_is_unsupported_for_message_format_error` fatal error indicating the
///   message format used for the offsets topic on the broker does not support transactions
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized, or the consumer group id is not authorized.
/// - `kafka_common_Error_is_consumer_commit_failed_error` if the commit failed and cannot be
///   retried (e.g. if the consumer has been kicked out of the group). Users should handle this by
///   aborting the transaction.
/// - `kafka_common_Error_is_fenced_instance_id_error` if this producer instance gets fenced by
///   broker due to a mis-configured consumer instance id within group metadata.
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal or
///   abortable error, or for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the combined time taken for resolving topic metadata
///   and sending the offsets has surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
///
/// # Safety
///
/// `self_` must be a live view, `offsets` a live map of
/// `kafka_common_TopicPartition_t *` to `kafka_consumer_OffsetAndMetadata_t *`
/// that no other call mutates during this one, and `group_metadata` a live
/// handle.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading `offsets` and
    // `group_metadata` comes first and hands nothing over; the body hands `cb` over only as the
    // last step of `with_txn_control_cb`: to `Client::deliver` before its early return, or to the
    // task `Client::spawn` registers, after which nothing can panic. So `cb` has not fired for this
    // `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send_offsets_to_transaction_cb(
    self_: *const kafka_producer_Producer_t,
    offsets: *const kafka_Map_t,
    group_metadata: *const kafka_consumer_ConsumerGroupMetadata_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_send_offsets_to_transaction_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // Java's `KafkaProducer.throwIfInvalidGroupMetadata` runs before `offsets` is read.
    if group_metadata.is_null() {
        fail(Error::local_illegal_argument("Consumer group metadata could not be null"));
    }
    // SAFETY: Per this function's `# Safety`, `group_metadata` is a live handle, as
    // `group_metadata_for_call` requires. A C implementation is read here, on the calling thread,
    // so the producer never calls a function of the caller's on its own threads.
    let metadata = unsafe { group_metadata_for_call(group_metadata, "group_metadata") };
    // SAFETY: Per this function's `# Safety`, `offsets` is a live map of topic-partition to
    // offset-and-metadata handles that no other call mutates during this one, as `offsets_map`
    // requires.
    let offsets = unsafe { offsets_map(offsets) };
    with_txn_control_cb(
        "kafka_producer_Producer_send_offsets_to_transaction_cb",
        // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
        // `with_txn_control_cb` uses the reference only before it returns, cloning the `Arc` for
        // the task it spawns.
        unsafe { client_ref(self_, "self_") },
        ReportWait::No,
        cancellation,
        cb,
        opaque,
        |p| async move { p.send_offsets_to_transaction(offsets, &*metadata).await },
    );
}

/// `Producer.commitTransaction()`, blocking.
///
/// Before it acknowledges its result it waits until the delivery callbacks of
/// the transaction's records finished, as Java's `commitTransaction` returns
/// after the callbacks of the records it flushes; called from inside a
/// delivery callback it does not wait for them, since that callback cannot
/// finish before it returns. A cancel there returns the interrupt and a
/// retry picks the result up.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized. See the error for more details
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal or
///   abortable error, or for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for committing the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_commit_transaction(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `out_err` is as `with_txn_control` requires.
    unsafe { with_end_transaction(client_ref(self_, "self_"), true, cancellation, out_err) }
}

/// `Producer.commitTransaction()`, completion queued.
///
/// Before it acknowledges its result the completion waits for the reports
/// of the delivery callbacks of the transaction's records, made through
/// [`kafka_producer_Producer__set_callback_result`]; it does not run them. A
/// cancel there delivers the interrupt and a retry picks the result up.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized. See the error for more details
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal or
///   abortable error, or for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for committing the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as the last step of `with_txn_control_cb`: to `Client::deliver` before its early return,
    // or to the task `Client::spawn` registers, after which nothing can panic. So `cb` has not
    // fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_commit_transaction_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_commit_transaction_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    with_end_transaction_cb(
        "kafka_producer_Producer_commit_transaction_cb",
        // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
        // `with_end_transaction_cb` uses the reference only before it returns, cloning the `Arc`
        // for the task it spawns.
        unsafe { client_ref(self_, "self_") },
        true,
        cancellation,
        cb,
        opaque,
    );
}

/// `Producer.abortTransaction()`, blocking.
///
/// Before it acknowledges its result it waits until the delivery callbacks of
/// the transaction's records finished, as Java's `abortTransaction` returns
/// after the callbacks of the records it aborts; called from inside a
/// delivery callback it does not wait for them, since that callback cannot
/// finish before it returns. A cancel there returns the interrupt and a
/// retry picks the result up.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for aborting the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_abort_transaction(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `out_err` is as `with_txn_control` requires.
    unsafe { with_end_transaction(client_ref(self_, "self_"), false, cancellation, out_err) }
}

/// `Producer.abortTransaction()`, completion queued.
///
/// Before it acknowledges its result the completion waits for the reports
/// of the delivery callbacks of the transaction's records, made through
/// [`kafka_producer_Producer__set_callback_result`]; it does not run them. A
/// cancel there delivers the interrupt and a retry picks the result up.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if no transactional.id has been configured
///   or no transaction has been started
/// - `kafka_common_Error_is_producer_fenced_error` fatal error indicating another producer with the
///   same transactional.id is active
/// - `kafka_common_Error_is_invalid_producer_epoch_error` if the producer has attempted to produce
///   with an old epoch to the partition leader. See the error for more details
/// - `kafka_common_Error_is_unsupported_version_error` fatal error indicating the broker does not
///   support transactions (i.e. if its version is lower than 0.11.0.0)
/// - `kafka_common_Error_is_authorization_error` fatal error indicating that the configured
///   transactional.id is not authorized. See the error for more details
/// - `kafka_common_Error_is_kafka_error` if the producer has encountered a previous fatal error or
///   for any other unexpected error
/// - `kafka_common_Error_is_timeout_error` if the time taken for aborting the transaction has
///   surpassed `max.block.ms`.
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as the last step of `with_txn_control_cb`: to `Client::deliver` before its early return,
    // or to the task `Client::spawn` registers, after which nothing can panic. So `cb` has not
    // fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_abort_transaction_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_abort_transaction_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    with_end_transaction_cb(
        "kafka_producer_Producer_abort_transaction_cb",
        // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
        // `with_end_transaction_cb` uses the reference only before it returns, cloning the `Arc`
        // for the task it spawns.
        unsafe { client_ref(self_, "self_") },
        false,
        cancellation,
        cb,
        opaque,
    );
}

// ---------------------------------------------------------------------------
// Send
// ---------------------------------------------------------------------------

/// `Producer.send(ProducerRecord)`, blocking until the record is registered
/// (serialized, partitioned and appended to a batch): returns a
/// `kafka_common_KafkaFuture_t` resolving to a
/// `kafka_producer_RecordMetadata_t *`.
///
/// # Parameters
///
/// - `record` - The record to send. If the topic or the partition specified in it cannot be found
///   in metadata within `max.block.ms`, the returned future will time out when retrieved.
///
/// # Returns
///
/// A future which will eventually contain the response information.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if a transactional.id has been configured
///   and no transaction has been started, or when send is invoked after producer has been closed.
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_serialization_error` If the key or value are not valid objects given
///   the configured serializers
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` If a Kafka related error occurs that does not belong to
///   the public API errors.
///
/// # Safety
///
/// `self_` and `record` must be live handles and `out_err` a valid slot
/// pointing at null.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`; the
/// `kafka_producer_RecordMetadata_t *` it resolves to is borrowed from the future, valid until the
/// future is destroyed. The record stays the caller's; its key and value `void *` are read during
/// the call.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send(
    self_: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, `record` a live handle and
    // `out_err` a valid slot, and a null `callback` is allowed, which is what
    // `kafka_producer_Producer_send_with_callback`'s `# Safety` asks for.
    unsafe {
        kafka_producer_Producer_send_with_callback(self_, record, std::ptr::null_mut(), cancellation_token, out_err)
    }
}

/// `Producer.send(ProducerRecord)`, completed through `cb` with the owned
/// future, or the error: when both serializers are built-in, the producer is
/// tried on the calling thread first, and `cb` fires inside this call when it
/// takes or refuses the record at once; a record it would have to wait for,
/// and every record of a producer with a C serializer, is copied and queued
/// for the submission task, and `cb` fires later, through the callback
/// vector, once the record was handed to the producer (see
/// [`kafka_producer_Producer_send_with_callback_cb`]). A
/// C serializer is thus never invoked on the calling thread, and an
/// asynchronous one may report from it once this call returned. The
/// record's key and value `void *` are read during the call in the first
/// case and stay borrowed until `cb` fires in the second.
///
/// # Parameters
///
/// - `record` - The record to send. If the topic or the partition specified in it cannot be found
///   in metadata within `max.block.ms`, the returned future will time out when retrieved.
/// - `cb` - the completion, receiving the future or the error
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if a transactional.id has been configured
///   and no transaction has been started, or when send is invoked after producer has been closed.
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_serialization_error` If the key or value are not valid objects given
///   the configured serializers
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` If a Kafka related error occurs that does not belong to
///   the public API errors.
///
/// # Translation notes
///
/// WARNING: a queued record runs its C serializers and its C partitioner on a
/// task of the producer's, where Java's `send` runs them on the caller's
/// thread. When that is the submission task (not the record's own, which it
/// gets once it waits for metadata or memory), a blocking `flush` or
/// transaction call made from them fails with a
/// `kafka_common_Error_is_local_illegal_state_error` error, as it would wait
/// for that task, and a blocking `close` closes without the records queued
/// behind it, which the closed producer refuses; Java's calls complete, its
/// `close` after the earlier sends. The `_cb` forms work there.
///
/// # Safety
///
/// `self_` and `record` must be live handles.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body's one step, the
    // call to `kafka_producer_Producer_send_with_callback_cb`, delivers `cb` itself (a panic inside
    // it included) before it returns. So `cb` has not fired for this `opaque`, as
    // `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send_cb(
    self_: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_send_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view and `record` a live handle,
    // and a null `callback` is allowed, which is what
    // `kafka_producer_Producer_send_with_callback_cb`'s `# Safety` asks for.
    unsafe {
        kafka_producer_Producer_send_with_callback_cb(
            self_,
            record,
            std::ptr::null_mut(),
            cancellation_token,
            cb,
            opaque,
        )
    }
}

/// `Producer.send(ProducerRecord, Callback)`, blocking as
/// [`kafka_producer_Producer_send`]; `callback` (`NULL` for none) is a
/// `kafka_producer_Callback_t` whose `on_completion` is called when the
/// record is acknowledged or fails, exactly once, where the callback's
/// constructor says. The callback's `self` must stay alive until then. A
/// synchronous `callback` (`kafka_producer_Callback_new`) stays the caller's
/// and serves every send it is passed to; any other one is consumed by the
/// call, whatever its outcome (an error in `*out_err` included): the caller
/// must not use it or pass it to `kafka_producer_Callback_destroy`
/// afterwards.
///
/// With a callback, the delivered future completes with the record's
/// outcome only once the callback finished, as Java completes the future
/// after `onCompletion` returned; an error the callback reports on the I/O
/// task is logged and leaves that outcome unchanged. An error a synchronous
/// `callback` stores while this call runs it (for a record that fails inside
/// the send, or that a `MockProducer` completes inside it) is stored in
/// `*out_err`, as Java's `send` throws what the callback throws. From
/// inside the record's own callback a `kafka_common_KafkaFuture_get` on it
/// waits forever, as Java's `get` does on the I/O thread.
///
/// When this call stores an error in `*out_err`, the callback may still fire
/// later, exactly once, if the record had reached the accumulator: as in Java's
/// `doSend`, the record is appended with its callback before
/// `maybeAddPartition` fails (for example a send outside a transaction), and it
/// completes with its batch. A record rejected before the append never fires
/// it. The caller cannot tell the two apart, so after an error the callback's
/// `self` must stay alive until `_destroy`.
///
/// # Parameters
///
/// - `record` - The record to send. If the topic or the partition specified in it cannot be found
///   in metadata within `max.block.ms`, the returned future will time out when retrieved.
/// - `callback` - A user-supplied callback to execute when the record has been acknowledged by the
///   server (`NULL` indicates no callback)
///
/// # Returns
///
/// A future which will eventually contain the response information.
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if a transactional.id has been configured
///   and no transaction has been started, or when send is invoked after producer has been closed.
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_serialization_error` If the key or value are not valid objects given
///   the configured serializers
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` If a Kafka related error occurs that does not belong to
///   the public API errors.
///
/// # Safety
///
/// `self_` and `record` must be live handles, `callback` null or a live
/// handle, `out_err` a valid slot pointing at null. A `callback` from
/// `kafka_producer_Callback_new` stays the caller's, reusable and freed with
/// `kafka_producer_Callback_destroy`; an asynchronous one, which only the
/// bindings header declares, is consumed by the call.
///
/// The returned future is owned by the caller, freed with `kafka_common_KafkaFuture_destroy`; the
/// `kafka_producer_RecordMetadata_t *` it resolves to is borrowed from the future, valid until the
/// future is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send_with_callback(
    self_: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    callback: *mut kafka_producer_Callback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_common_KafkaFuture_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `record` is a live handle, as
    // `producer_record_with_opaque` requires; the reference is used only during this call, which
    // sends the record as it is, cloning it only for a producer that takes it by value.
    let (record, opaque) = unsafe { producer_record_with_opaque(record, "record") };
    // SAFETY: Per this function's `# Safety`, `callback` is null or a live handle, as
    // `delivery_callback` requires.
    let (callback, completion) = unsafe { delivery_callback(client, callback, opaque) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, so this export runs on the
    // producer's live class handle, and `producer` is used only within this call, as
    // `producer_in_call` requires.
    let sent = unsafe { client.producer_in_call() }.and_then(|producer| {
        // Whether the send may be polled first outside the runtime and the scopes below: it
        // calls no interface method (no serializer, no partitioner), it has no token whose
        // cancel could reach it, and a callback it fires within the call is not one whose report
        // `in_send` marks (an asynchronous one).
        let first_outside = client.sends_serialized
            && !cancellation.is_registered()
            && !matches!(callback, Some(RecordCallback::Boxed(_)))
            && producer.sends_serialized_directly();
        // The producer's own future, pinned in place rather than boxed: one allocation fewer per
        // record on the C binding's send path (CLAUDE.md §13).
        let mut drive = |mut send: PinnedSend<'_>| {
            // A send that waits for nothing, the usual one, completes here without entering the
            // runtime or a scope; one that has to wait stops before its wait and goes on below.
            // So does a send made from a delivery callback on the I/O task, which is inside the
            // runtime: polled here it needs nothing of it.
            if first_outside && let Poll::Ready(sent) = first_poll::poll_once(send.as_mut()) {
                return sent;
            }
            // A cancellation stops the send at its interrupt points, its wait for metadata or
            // buffer memory, with an `InterruptError` returned as itself: the record is not sent,
            // as after Java's `InterruptException`.
            let mut op = pin!(cancellation.run(async move { in_send(send).await }));
            // A send that waits for nothing is done at its first poll: poll it once here, inside
            // the runtime's context (its timers, `Handle::current`), and enter `block_on` only
            // when it has to wait, resuming the same future. A caller inside a runtime goes
            // straight to `block_on`, which leaves the runtime for the wait.
            // One read of the client's runtime serves the poll and the wait.
            let threads = client.runtime.running();
            if tokio::runtime::Handle::try_current().is_err() {
                let first = {
                    let _enter = threads.enter();
                    op.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                };
                if let Poll::Ready(sent) = first {
                    return sent;
                }
            }
            crate::ffi::kafka_future::block_on(&threads, op)
        };
        if client.sends_serialized {
            // Both serializers pass the bytes through: hand the producer the bytes, so no
            // serializer runs.
            producer.drive_send_serialized_with_callback(
                record,
                passthrough_bytes,
                passthrough_bytes,
                callback,
                &mut drive,
            )
        } else {
            producer.drive_send_with_callback(record.clone(), callback.map(RecordCallback::into_boxed), &mut drive)
        }
    });
    match sent {
        Ok(future) => client.box_send_future(future, completion, opaque),
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => unsafe { fail_with(out_err, error) },
    }
}

/// `Producer.send(ProducerRecord, Callback)`, completed through `cb` as
/// [`kafka_producer_Producer_send_cb`]: when both serializers are built-in,
/// the producer is tried on the calling thread first, without waiting, and
/// `cb` fires inside this call, on the calling thread, with the future when
/// the producer takes the record at once and with the error when it refuses
/// it (a closed producer among the refusals); a record the producer would
/// have to wait for is queued, and `cb` fires later, through the callback
/// vector, once the submission task handed it over. When either serializer
/// is a C implementation, every record is queued that way, so a C serializer
/// is never invoked or waited for on the calling thread: an asynchronous one
/// may report from it after this call returned.
///
/// When `cb` receives an error, `callback` may still fire later, exactly
/// once, if the record had reached the accumulator, as for
/// [`kafka_producer_Producer_send_with_callback`]; so after an error the
/// callback's `self` must stay alive until `_destroy`. A record the producer
/// would have had to wait for is queued with its callback un-invoked: the
/// callback fires, once, when the queued send resolves the record. With a
/// callback, the future `cb` receives completes once the callback reported,
/// as for [`kafka_producer_Producer_send_with_callback`], and `cb` receives
/// the error a synchronous `callback` stores for a record that fails inside
/// its send, or that a `MockProducer` completes inside it: inside this call
/// when the record was tried on the calling thread, later for a queued one.
///
/// As there, a synchronous `callback` (`kafka_producer_Callback_new`) stays
/// the caller's and serves every send it is passed to; an asynchronous one is
/// consumed by the call, whatever its outcome (an error delivered to `cb`
/// included): the caller must not use it or pass it to
/// `kafka_producer_Callback_destroy` afterwards.
///
/// # Parameters
///
/// - `record` - The record to send. If the topic or the partition specified in it cannot be found
///   in metadata within `max.block.ms`, the returned future will time out when retrieved.
/// - `callback` - A user-supplied callback to execute when the record has been acknowledged by the
///   server (`NULL` indicates no callback)
/// - `cb` - the completion, receiving the future or the error
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_local_illegal_state_error` if a transactional.id has been configured
///   and no transaction has been started, or when send is invoked after producer has been closed.
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_serialization_error` If the key or value are not valid objects given
///   the configured serializers
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` If a Kafka related error occurs that does not belong to
///   the public API errors.
///
/// # Translation notes
///
/// WARNING: a queued record runs its C serializers, its C partitioner and,
/// when it fails inside its send, a synchronous `callback` on a task of the
/// producer's, where Java's `send` runs them on the caller's thread. When
/// that is the submission task (not the record's own, which it gets once it
/// waits for metadata or memory), a blocking transaction call made from
/// them, or a blocking `flush` made from the serializers or the partitioner
/// (from the callback too on a `MockProducer`), fails with a
/// `kafka_common_Error_is_local_illegal_state_error` error, as it would wait
/// for that task, and a blocking `close` closes without the records queued
/// behind it, which the closed producer refuses; Java's calls complete, its
/// `close` after the earlier sends. The `_cb` forms work there.
///
/// WARNING: that synchronous `callback` counts, on either task, as one called
/// on the I/O thread. On a `KafkaProducer`, both forms of `flush` fail there
/// with `kafka_common_Error_is_kafka_error`, as inside any delivery callback,
/// a `close` closes with a zero timeout, aborting the records still buffered,
/// and a blocking commit or abort returns without waiting for the
/// transaction's asynchronous callbacks; Java flushes, keeps the timeout and returns after
/// the callbacks.
///
/// # Safety
///
/// `self_` and `record` must be live handles, `callback` null or a live
/// handle. A `callback` from `kafka_producer_Callback_new` stays the caller's,
/// reusable and freed with `kafka_producer_Callback_destroy`; one from
/// `kafka_producer_Callback_new_async` is consumed by the call.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Every path through the
    // body ends by firing `cb` once (`complete_send_now`) or by handing it over once to
    // `queue_send`, after which nothing can panic: in the request the submission channel
    // accepts or, when the channel refuses it (dropping it unfired), by calling it. So `cb` has
    // not fired for this `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_send_with_callback_cb(
    self_: *const kafka_producer_Producer_t,
    record: *const kafka_producer_ProducerRecord_t,
    callback: *mut kafka_producer_Callback_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_send_with_callback_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call.
    let client = unsafe { client_ref(self_, "self_") };
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    // SAFETY: Per this function's `# Safety`, `record` is a live handle, as
    // `producer_record_with_opaque` requires; the reference is only cloned, within this call.
    let (record, record_opaque) = unsafe { producer_record_with_opaque(record, "record") };
    // SAFETY: Per this function's `# Safety`, `callback` is null or a live handle, as
    // `delivery_callback` requires.
    let (callback, completion) = unsafe { delivery_callback(client, callback, record_opaque) };
    // This path keeps a boxed callback: the record may wait on the submission task.
    let callback = callback.map(RecordCallback::into_boxed);
    let producer = match client.producer() {
        Ok(producer) => producer,
        // SAFETY: `cb` and `opaque` are the pair the C caller passed, neither fired nor handed
        // over yet, as `complete_send_now` requires.
        Err(error) => return unsafe { complete_send_now(cb, opaque, Err(error)) },
    };
    if !client.tries_send_inline {
        // A C serializer is waited for on the runtime, by the submission task,
        // never on this thread (see the module docs, "`send_cb` tries the
        // producer first").
        return queue_send(
            client,
            record.clone(),
            callback,
            completion,
            cancellation,
            cb,
            opaque,
            record_opaque,
        );
    }
    // Tried first whatever the queue holds: a queued record does not hold this
    // one back (see the module docs, "`send_cb` tries the producer first").
    let taken = record.clone();
    let tried = std::panic::catch_unwind(AssertUnwindSafe(|| {
        client
            .runtime
            .block_on(cancellation.run(async move { in_send(producer.try_send(taken, callback)).await }))
    }));
    let outcome = match tried {
        Ok(outcome) => outcome,
        // What a synchronous callback stored for a record that failed, or that a `MockProducer`
        // completed, inside this try, as Java's `send` throws what the callback throws: this
        // send's error, delivered inside the call like any other refusal. The guard's `on_panic`
        // would queue `cb` instead.
        Err(payload) => match payload.downcast::<CallbackThrow>() {
            Ok(thrown) => Err(thrown.0),
            Err(payload) => std::panic::resume_unwind(payload),
        },
    };
    let callback = match outcome {
        Ok(TrySendOutcome::Accepted(future)) => {
            let future = client.box_send_future(future, completion, record_opaque);
            // SAFETY: as above: `cb` and `opaque` are the caller's pair, neither fired nor handed
            // over yet.
            return unsafe { complete_send_now(cb, opaque, Ok(future)) };
        },
        Ok(TrySendOutcome::WouldBlock(callback)) => callback.map(RecordCallback::into_boxed),
        // SAFETY: as above.
        Err(error) => return unsafe { complete_send_now(cb, opaque, Err(error)) },
    };
    // The producer would have waited: the record goes to the submission task,
    // which tries it again and otherwise waits for it on a task of its own,
    // and `cb` fires once the record was handed over or refused.
    queue_send(
        client,
        record.clone(),
        callback,
        completion,
        cancellation,
        cb,
        opaque,
        record_opaque,
    );
}

/// Queues a record the producer would have had to wait for, for the
/// submission task, which tries it again on the producer and delivers `cb`
/// (see [`submission_loop`]); when the task is gone, the producer having been
/// destroyed, delivers `cb` the error itself, during the call. `record_opaque`
/// is the record's opaque, which the metadata of its future carries.
#[expect(
    clippy::too_many_arguments,
    reason = "the fields of the `SubmitRequest::Send` it builds"
)]
fn queue_send(
    client: &Arc<Client>,
    record: GenericRecord,
    callback: Option<Box<dyn Callback>>,
    completion: Option<DeliveryCompletion>,
    cancellation: Cancellation,
    cb: Required<kafka_producer_Producer_send_cb_t>,
    opaque: *mut c_void,
    record_opaque: usize,
) {
    let opaque = SendPtr(opaque);
    // A poisoned lock still holds a valid sender (see `drain_submitted_sends`).
    let sent = match &*client.submit_tx.lock().unwrap_or_else(PoisonError::into_inner) {
        Some(tx) => tx
            .send(SubmitRequest::Send {
                record,
                callback,
                completion,
                cancellation,
                cb,
                opaque,
                record_opaque,
                ticket: client.queue.ticket(),
            })
            .is_ok(),
        None => false,
    };
    if !sent {
        let error = Error::local_illegal_state("Cannot perform operation after producer has been closed");
        // SAFETY: `cb` and `opaque` are the pair the C caller passed, and the channel refused the
        // request that carried them (dropping it unfired), so they are neither fired nor handed
        // over, as `complete_send_now` requires.
        unsafe { complete_send_now(cb, opaque.get(), Err(error)) };
    }
}

/// Fires `cb` during the call, on the calling thread, for a record that is
/// done without the submission task: with the owned future handle when the
/// producer took it at once (`Ok`), with the owned error when the producer,
/// or a submission channel already gone, refused it (`Err`). Not through the
/// callback vector: a caller that holds its interpreter lock across the call
/// (the Python binding does) then never queues a completion, whose notify
/// hook would wait for that lock, from inside it.
///
/// # Safety
///
/// `cb` and `opaque` must be the pair a C caller passed to
/// [`kafka_producer_Producer_send_with_callback_cb`], not yet fired and not
/// handed over to the submission task.
unsafe fn complete_send_now(
    cb: Required<kafka_producer_Producer_send_cb_t>,
    opaque: *mut c_void,
    result: Result<*mut kafka_common_KafkaFuture_t, Error>,
) {
    let (value, error) = match result {
        Ok(future) => (future, std::ptr::null_mut()),
        Err(error) => (std::ptr::null_mut(), box_error(error)),
    };
    // SAFETY: Per this function's `# Safety`, `cb` and `opaque` are the caller's pair, neither
    // fired nor handed over, so this is their one completion. `value` and `error` are each null
    // or a fresh handle owned by no one else, so handing them to `cb` transfers their ownership,
    // as `kafka_producer_Producer_send_cb_t` documents.
    unsafe { cb(value, error, opaque) };
}

/// The Rust delivery callback queuing a C `on_completion` for a record sent
/// with `opaque` (see `ffi::producer::callback`); nothing without a callback.
/// A synchronous handle is only read and gives the inline form, which
/// allocates nothing; an asynchronous one is consumed into a boxed callback,
/// with the completion its report resolves, which backs the record's C
/// future.
///
/// # Safety
///
/// `callback` must be null or a live handle; an asynchronous one is consumed
/// here.
unsafe fn delivery_callback(
    client: &Arc<Client>,
    callback: *mut kafka_producer_Callback_t,
    opaque: usize,
) -> (Option<RecordCallback>, Option<DeliveryCompletion>) {
    if callback.is_null() {
        return (None, None);
    }
    // SAFETY: Per this function's `# Safety`, `callback` is a live handle, since it is not null,
    // as `sync_callback_data` requires.
    if let Some(data) = unsafe { sync_callback_data(callback, opaque) } {
        let target = Arc::clone(&client.sync_target);
        return (Some(RecordCallback::Inline(InlineCallback { target, data })), None);
    }
    let completion = KafkaFutureImpl::new();
    // SAFETY: Per this function's `# Safety`, `callback` is a live handle, since it is not null, which
    // the caller does not use again, as `take_delivery_callback` requires.
    let callback = unsafe {
        take_delivery_callback(
            callback,
            Arc::clone(&client.queue),
            Arc::clone(&client.results),
            completion.clone(),
            opaque,
        )
    };
    (Some(RecordCallback::Boxed(callback)), Some(completion))
}

// ---------------------------------------------------------------------------
// Flush, partitions, metrics, close
// ---------------------------------------------------------------------------

/// `Producer.flush()`, blocking; ordered after the sends that returned before
/// it.
///
/// Returns once every record sent before it completed and every delivery
/// callback of those records finished, as Java's `flush()` returns after the
/// callbacks ran on the I/O thread.
///
/// From inside a delivery callback of a `KafkaProducer` it fails with
/// `kafka_common_Error_KAFKA` ("KafkaProducer.flush() invocation inside a
/// callback is not permitted because it may lead to deadlock."), as in
/// Java; a `MockProducer`, whose Java `flush()` makes no such check,
/// completes its records and returns without waiting for the reports.
///
/// A cancelled `cancellation_token` fails it at once with "Flush
/// interrupted." while a record is in flight or its delivery callback has not
/// finished (once a callback running on the calling thread returned); that
/// callback still fires later. The callbacks
/// of records that failed inside `send` are no interrupt point. A
/// `MockProducer`'s flush has none.
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_kafka_error` If the method is invoked inside a `kafka_producer_Producer_send_with_callback` callback
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_flush(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    let in_callback = client.in_callback();
    if let Err(error) = client.check_flush_outside_callback(in_callback) {
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        return unsafe { fail_with(out_err, error) };
    }
    let result = with_drain(
        client,
        DrainBound::Unbounded,
        ReportWait::OnSuccess,
        in_callback,
        cancellation.clone(),
        OnCancel::Flush,
        |p, _| async move { p.flush().await },
    );
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// `Producer.flush()`, completion queued: `cb` fires once every record sent
/// before it completed and every delivery callback of those records
/// reported, as for [`kafka_producer_Producer_flush`]. The wait does not run
/// the queued callbacks: the caller pumps them. Called from inside a
/// delivery callback of a `KafkaProducer`, `cb` receives the error the
/// blocking form returns there. A cancelled `cancellation_token` is handled as
/// by [`kafka_producer_Producer_flush`].
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked
/// - `kafka_common_Error_is_kafka_error` If the method is invoked inside a `kafka_producer_Producer_send_with_callback` callback
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as its last step: to `Client::deliver` before its early return, or as the last step of
    // `with_drain_cb`, to the task `Client::spawn` registers, after which nothing can panic. So `cb`
    // has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_flush_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_flush_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `with_drain_cb` uses the reference only before it returns, cloning the `Arc` for the task it
    // spawns.
    let client = unsafe { client_ref(self_, "self_") };
    if let Err(error) = client.check_flush_outside_callback(client.in_callback()) {
        client.deliver(cb, SendPtr(opaque), Err(error));
        return;
    }
    with_drain_cb(
        "kafka_producer_Producer_flush_cb",
        client,
        DrainBound::Unbounded,
        ReportWait::OnSuccess,
        false,
        cancellation.clone(),
        OnCancel::Flush,
        cb,
        opaque,
        |p, _| async move { p.flush().await },
    );
}

/// Get the partition metadata for the given topic. This can be used for custom partitioning.
///
/// This will attempt to refresh metadata until it finds the topic in it, or the configured
/// `max.block.ms` expires.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
///
/// # Returns
///
/// The list of partitions, of `kafka_common_PartitionInfo_t *`.
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
/// - `kafka_common_Error_is_timeout_error` if the topic cannot be found in metadata within
///   `max.block.ms`
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` for all Kafka-related errors, including the case where
///   this method is called after producer close
///
/// # Panics
///
/// - `LocalNullPointerError` ("topic cannot be null") if `topic` is `NULL`.
///
/// # Safety
///
/// `self_` must be a live view, `topic` a NUL-terminated string and `out_err` a
/// valid slot pointing at null. The returned list and its elements are owned by
/// the caller.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_partitions_for(
    self_: *const kafka_producer_Producer_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) -> *mut kafka_List_t {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires.
    let topic = unsafe { require_str_or(topic, "topic", || Error::local_null_pointer("topic cannot be null")) };
    let infos = client.producer().and_then(|producer| {
        client
            .runtime
            .block_on(cancellation.run(async move { producer.partitions_for(&topic).await }))
    });
    match infos {
        Ok(infos) => partition_info_list(infos),
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => unsafe { fail_with(out_err, error) },
    }
}

/// Get the partition metadata for the given topic. This can be used for custom partitioning.
///
/// This will attempt to refresh metadata until it finds the topic in it, or the configured
/// `max.block.ms` expires.
///
/// # Parameters
///
/// - `topic` - The topic to get partition metadata for
/// - `cb` - the completion, receiving the list of partitions or the error
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_authentication_error` if authentication fails. See the error for more
///   details
/// - `kafka_common_Error_is_authorization_error` if not authorized to the specified topic. See the
///   error for more details
/// - `kafka_common_Error_is_interrupt_error` if the thread is interrupted while blocked
/// - `kafka_common_Error_is_timeout_error` if the topic cannot be found in metadata within
///   `max.block.ms`
/// - `kafka_common_Error_is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers
///   fails within `bootstrap.resolve.timeout.ms`
/// - `kafka_common_Error_is_kafka_error` for all Kafka-related errors, including the case where
///   this method is called after producer close
///
/// # Safety
///
/// `self_` must be a live view and `topic` a NUL-terminated string. The list `cb`
/// receives and its elements are owned by `cb`.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Reading `self_` and `topic`
    // comes first and hands nothing over; the body hands `cb` over only as its last step, to the
    // task `Client::spawn` registers, after which nothing can panic. So `cb` has not fired for this
    // `opaque`, as `deliver_panic_value` requires.
    unsafe { deliver_panic_value(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_partitions_for_cb(
    self_: *const kafka_producer_Producer_t,
    topic: *const c_char,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_partitions_for_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call, the task getting its own `Arc`.
    let client = unsafe { client_ref(self_, "self_") };
    // SAFETY: Per this function's `# Safety`, `topic` is a NUL-terminated string, as
    // `require_str` requires.
    let topic = unsafe { require_str_or(topic, "topic", || Error::local_null_pointer("topic cannot be null")) };
    let opaque = SendPtr(opaque);
    let task_client = Arc::clone(client);
    #[cfg(test)]
    crate::ffi::common::fail_point::hit();
    client.spawn(async move {
        let result = catch_task_panic(
            "kafka_producer_Producer_partitions_for_cb",
            cancellation.run(async { task_client.producer()?.partitions_for(&topic).await }),
        )
        .await;
        let (value, error) = match result {
            Ok(infos) => (partition_info_list(infos), std::ptr::null_mut()),
            Err(error) => (std::ptr::null_mut(), box_error(error)),
        };
        let value = SendPtr(value as *mut c_void);
        let error = SendPtr(error as *mut c_void);
        // SAFETY: `cb` and `opaque` are the pair the C caller passed to this entry point, moved
        // into this one task, which pushes this one job, so calling `cb` with `opaque` is the
        // completion the caller is waiting for. `value` and `error` are each null or the fresh
        // `box_list` / `box_error` handle above, owned by no one else, so handing them to `cb`
        // transfers their ownership, as `kafka_producer_Producer_partitions_for_cb_t` documents;
        // the job is a `FnOnce`, so `cb` fires exactly once.
        task_client.queue.push(Box::new(move || unsafe {
            cb(
                value.get() as *mut kafka_List_t,
                error.get() as *mut kafka_common_Error_t,
                opaque.get(),
            )
        }));
    });
}

fn partition_info_list(infos: Vec<crate::common::PartitionInfo>) -> *mut kafka_List_t {
    let elements = infos.into_iter().map(|info| box_partition_info(info) as *mut c_void).collect();
    box_list(elements, Some(destroy_partition_info))
}

/// Frees a partition-info handle held as a `void *` container element.
///
/// # Safety
///
/// `element` must be an owned partition-info handle not yet destroyed.
unsafe fn destroy_partition_info(element: *mut c_void) {
    // SAFETY: Per this function's `# Safety`, `element` is an owned partition-info handle not yet
    // destroyed, which is what `kafka_common_PartitionInfo_destroy` requires.
    unsafe { kafka_common_PartitionInfo_destroy(element as *mut _) }
}

/// Get the full set of internal metrics maintained by the producer.
///
/// The returned map is an unmodifiable live view of the metrics. Changes to the
/// underlying metrics will be reflected in the returned map.
///
/// # Returns
///
/// An unmodifiable live view of the map of metrics currently maintained by the
/// producer, from `kafka_common_MetricName_t *` to
/// `kafka_common_metrics_KafkaMetric_t *`.
///
/// # Safety
///
/// `self_` must be a live view. The returned view is owned by the caller, freed
/// with `kafka_common_metrics_MetricsView_destroy`, and stays valid after the
/// producer is destroyed.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_metrics(
    self_: *const kafka_producer_Producer_t,
) -> *mut kafka_common_metrics_MetricsView_t {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call.
    let client = unsafe { client_ref(self_, "self_") };
    box_metrics_view(client.producer().map(|producer| producer.metrics()).unwrap_or_default())
}

/// `Producer.close()`, blocking: `close(Duration.ofMillis(Long.MAX_VALUE))`,
/// ordered after the sends that returned before it. The handle stays valid,
/// to be destroyed afterwards.
///
/// Once the producer is closed it waits, without a bound, until every
/// delivery callback of the records sent by then finished, as Java's `close`
/// joins the I/O thread its callbacks run on. From inside a delivery
/// callback it does not wait, and a
/// `KafkaProducer` closes as for a zero timeout, as Java does there (see
/// [`kafka_producer_Producer_close_with_timeout`]).
///
/// A cancelled `cancellation_token` stops the close's join of the I/O task or
/// its wait for the delivery callbacks at once (once a callback running on
/// the calling thread returned), also when it came before that wait while a
/// callback was pending; the close goes on and reports a
/// `kafka_common_Error_is_interrupt_error` error, which Java records before
/// its close's other errors. The callbacks that have not finished still fire
/// later; a second, ordinary close
/// joins the I/O task. A `MockProducer`'s close has no interrupt point.
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked.
/// - `kafka_common_Error_is_kafka_error` If an unexpected error occurs while trying to close the
///   client, this error should be treated as fatal and indicate the client is no longer usable.
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_close(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    let in_callback = client.in_callback();
    let result = match untimed_close_override(client, in_callback) {
        None => with_drain(
            client,
            DrainBound::Unbounded,
            ReportWait::Always,
            in_callback,
            cancellation.clone(),
            OnCancel::Close,
            |p, _| async move { p.close().await },
        ),
        Some(timeout) => with_drain(
            client,
            DrainBound::Within(timeout),
            ReportWait::Always,
            in_callback,
            cancellation.clone(),
            OnCancel::Close,
            |p, left| async move { p.close_with_timeout(left).await },
        ),
    };
    client.retire_after_close();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// `Producer.close()`, completion queued: `cb` fires once the producer is
/// closed and every delivery callback queued by then reported, as for
/// [`kafka_producer_Producer_close`]; that wait does not run the queued
/// callbacks, which the caller pumps. Called from inside a delivery
/// callback, `cb` does not wait for the reports, and a `KafkaProducer`
/// closes as for a zero timeout.
///
/// A cancelled `cancellation_token` stops the close's join of the I/O task or
/// its wait for the delivery reports at once, also when it came before that
/// wait while a report was pending; the close goes on and reports a
/// `kafka_common_Error_is_interrupt_error` error, which Java records before
/// its close's other errors. The callbacks not reported yet fire later, through
/// `kafka_producer_Producer__execute_callbacks`; a second, ordinary close
/// joins the I/O task. A `MockProducer`'s close has no interrupt point.
///
/// # Parameters
///
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked.
/// - `kafka_common_Error_is_kafka_error` If an unexpected error occurs while trying to close the
///   client, this error should be treated as fatal and indicate the client is no longer usable.
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. The body hands `cb` over
    // only as the last step of `with_drain_cb`, to the task `Client::spawn` registers, after which
    // nothing can panic. So `cb` has not fired for this `opaque`, as `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_close_cb(
    self_: *const kafka_producer_Producer_t,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_close_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `with_drain_cb` uses the reference only before it returns, cloning the `Arc` for the task it
    // spawns.
    let client = unsafe { client_ref(self_, "self_") };
    let in_callback = client.in_callback();
    match untimed_close_override(client, in_callback) {
        None => with_drain_cb(
            "kafka_producer_Producer_close_cb",
            client,
            DrainBound::Unbounded,
            ReportWait::Always,
            in_callback,
            cancellation.clone(),
            OnCancel::Close,
            cb,
            opaque,
            |p, _| async move { p.close().await },
        ),
        Some(timeout) => with_drain_cb(
            "kafka_producer_Producer_close_cb",
            client,
            DrainBound::Within(timeout),
            ReportWait::Always,
            in_callback,
            cancellation.clone(),
            OnCancel::Close,
            cb,
            opaque,
            |p, left| async move { p.close_with_timeout(left).await },
        ),
    }
}

/// `Producer.close(Duration timeout)`, blocking; `timeout` in milliseconds.
///
/// This method waits up to `timeout` for the producer to complete the sending of all incomplete
/// requests.
///
/// If the producer is unable to complete all requests before the timeout expires, this method will
/// fail any unsent and unacknowledged records immediately. It will also abort the ongoing transaction
/// if it's not already completing.
///
/// If invoked from within a `Callback` this method will not block and will be equivalent to a zero
/// `timeout`. This is done since no further sending will happen while blocking the I/O thread of the
/// producer.
///
/// # Parameters
///
/// - `timeout` - The maximum time to wait for producer to complete any pending requests. The value
///   should be non-negative. Specifying a timeout of zero means do not wait for pending send
///   requests to complete.
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked.
/// - `kafka_common_Error_is_kafka_error` If an unexpected error occurs while trying to close the
///   client, this error should be treated as fatal and indicate the client is no longer usable.
/// - `kafka_common_Error_is_local_illegal_argument_error` If the `timeout` is negative.
///
/// # Translation notes
///
/// The sends still queued drain within `timeout`, the close takes the time left, then the
/// delivery callbacks finish, waited for here outside one. A `MockProducer` reads a negative
/// `timeout` as zero, with no interrupt point. A cancel stops the join and the wait for the
/// callbacks at once; the close goes on, and the pending callbacks fire later; a
/// second, ordinary close joins the I/O task.
///
/// # Safety
///
/// `self_` must be a live view. `out_err` must be a valid slot pointing at
/// null.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_close_with_timeout(
    self_: *const kafka_producer_Producer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    out_err: *mut *mut kafka_common_Error_t,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires.
    let client = unsafe { client_ref(self_, "self_") };
    let in_callback = client.in_callback();
    let timeout = match close_timeout(client, timeout, in_callback) {
        Ok(timeout) => timeout,
        // SAFETY: Per this function's `# Safety`, `out_err` is as `fail_with` requires.
        Err(error) => return unsafe { fail_with(out_err, error) },
    };
    let result = with_drain(
        client,
        DrainBound::Within(timeout),
        ReportWait::Always,
        in_callback,
        cancellation.clone(),
        OnCancel::Close,
        |p, left| async move { p.close_with_timeout(left).await },
    );
    client.retire_after_close();
    // SAFETY: Per this function's `# Safety`, `out_err` is as `deliver_unit` requires.
    unsafe { deliver_unit(result, out_err) }
}

/// `Producer.close(Duration timeout)`, completion queued; the bounded drain,
/// a negative `timeout` and a call from inside a delivery callback are
/// handled as by [`kafka_producer_Producer_close_with_timeout`], a rejected
/// timeout delivered through `cb`. The wait for the reports does not run the
/// queued callbacks: the caller pumps them.
///
/// A cancelled `cancellation_token` stops the close's join of the I/O task or
/// its wait for the delivery reports at once, also when it came before that
/// wait while a report was pending; the close goes on and reports a
/// `kafka_common_Error_is_interrupt_error` error, which Java records before
/// its close's other errors. The callbacks not reported yet fire later, through
/// `kafka_producer_Producer__execute_callbacks`; a second, ordinary close
/// joins the I/O task. A `MockProducer`'s close has no interrupt point.
///
/// # Parameters
///
/// - `timeout` - The maximum time to wait for producer to complete any pending requests. The value
///   should be non-negative. Specifying a timeout of zero means do not wait for pending send
///   requests to complete.
/// - `cb` - the completion, receiving the error or `NULL`
/// - `opaque` - passed to `cb`
///
/// # Errors
///
/// - `kafka_common_Error_is_interrupt_error` If the thread is interrupted while blocked.
/// - `kafka_common_Error_is_kafka_error` If an unexpected error occurs while trying to close the
///   client, this error should be treated as fatal and indicate the client is no longer usable.
/// - `kafka_common_Error_is_local_illegal_argument_error` If the `timeout` is negative.
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard(on_panic = |err| {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `completion_sink`
    // requires. The guard runs this only when the body did not return. Computing the timeout hands
    // nothing over; the body hands `cb` over only as its last step: as the last step of
    // `with_drain_cb`, to the task `Client::spawn` registers, after which nothing can panic, or,
    // for a rejected timeout, to `Client::deliver`. So `cb` has not fired for this `opaque`, as
    // `deliver_panic` requires.
    unsafe { deliver_panic(completion_sink(self_), cb, opaque, err) }
})]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer_close_with_timeout_cb(
    self_: *const kafka_producer_Producer_t,
    timeout: i64,
    cancellation_token: *const kafka_CancellationToken_t,
    cb: kafka_producer_Producer_close_with_timeout_cb_t,
    opaque: *mut c_void,
) {
    // SAFETY: By the header's cancellation-token contract, `cancellation_token` is `NULL` or a
    // live token, alive for this call, as `register` requires.
    let cancellation = unsafe { register(cancellation_token) };
    let cb = require_fn(cb, "cb");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires;
    // `client` is used only during the call.
    let client = unsafe { client_ref(self_, "self_") };
    let in_callback = client.in_callback();
    match close_timeout(client, timeout, in_callback) {
        Ok(timeout) => {
            with_drain_cb(
                "kafka_producer_Producer_close_with_timeout_cb",
                client,
                DrainBound::Within(timeout),
                ReportWait::Always,
                in_callback,
                cancellation.clone(),
                OnCancel::Close,
                cb,
                opaque,
                |p, left| async move { p.close_with_timeout(left).await },
            );
        },
        Err(error) => client.deliver(cb, SendPtr(opaque), Err(error)),
    }
}

/// The `Duration` for a `close(Duration)` timeout in milliseconds, as
/// `KafkaProducer.close(Duration, boolean)` reads it
/// (`KafkaProducer#close`): a negative one is an error, and a
/// positive one from inside a delivery callback is overridden to zero, with
/// Java's warning. The mock passes a negative one on as zero and never
/// overrides (see [`Client::follows_kafka_producer_close`]).
fn close_timeout(client: &Client, timeout: i64, in_callback: bool) -> Result<Duration, Error> {
    match u64::try_from(timeout) {
        Ok(millis) if millis > 0 && in_callback && client.follows_kafka_producer_close => {
            warn_close_timeout_override(timeout);
            Ok(Duration::ZERO)
        },
        Ok(millis) => Ok(Duration::from_millis(millis)),
        Err(_) if client.follows_kafka_producer_close => {
            Err(Error::local_illegal_argument("The timeout cannot be negative."))
        },
        Err(_) => Ok(Duration::ZERO),
    }
}

/// The timeout an untimed `close()` closes with instead, if any: Java's
/// `close()` is `close(Duration.ofMillis(Long.MAX_VALUE))`
/// (`KafkaProducer#close`), so from inside a delivery callback of a
/// `KafkaProducer` it is overridden to zero like any positive timeout.
fn untimed_close_override(client: &Client, in_callback: bool) -> Option<Duration> {
    (in_callback && client.follows_kafka_producer_close).then(|| {
        warn_close_timeout_override(i64::MAX);
        Duration::ZERO
    })
}

/// Java's warning when a delivery callback closes its producer with a
/// positive timeout (`KafkaProducer#close(Duration)`).
fn warn_close_timeout_override(timeout_ms: i64) {
    log::warn!(
        "Overriding close timeout {timeout_ms} ms to 0 ms in order to prevent useless blocking due to self-join. \
         This means you have incorrectly invoked close with a non-zero timeout from the producer call-back."
    );
}

// ---------------------------------------------------------------------------
// Callback pump
// ---------------------------------------------------------------------------

/// Runs the queued callbacks serially on the calling thread.
///
/// # Returns
///
/// How many callbacks ran.
///
/// # Safety
///
/// `self_` must be a live view.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer__execute_callbacks(self_: *const kafka_producer_Producer_t) -> i32 {
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires,
    // alive for this call: a callback of the drain cannot destroy it (the client gate refuses a
    // `_destroy` inside a call on the client).
    unsafe { client_ref(self_, "self_") }.queue.execute()
}

/// Installs the hook fired once each time the callback vector goes from
/// empty to non-empty (see
/// [`kafka_producer_Producer_callbacks_notify_fn_t`]).
///
/// # Parameters
///
/// - `notify` - the hook
/// - `opaque` - passed to `notify`
///
/// # Safety
///
/// `self_` must be a live view; `opaque` stays valid while the hook is
/// installed and until a call of it in flight returns: a later call of this
/// function does not wait for one.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer__set_callbacks_notify(
    self_: *const kafka_producer_Producer_t,
    notify: kafka_producer_Producer_callbacks_notify_fn_t,
    opaque: *mut c_void,
) {
    let notify = require_fn(notify, "notify");
    // SAFETY: Per this function's `# Safety`, `self_` is a live view, as `client_ref` requires, and
    // `opaque` stays valid while the hook is installed and until a call in flight returns, which is
    // what the hook call in `CallbackQueue::notify_if`, made after the registration's lock is
    // released, relies on: `notify` and `opaque` are stored together.
    unsafe { client_ref(self_, "self_") }.queue.set_notify(Some(notify), opaque);
}

/// Reports the result of a delivery callback invoked with `callback_id`:
/// the `kafka_producer_Callback_on_completion_async_fn_t` of a
/// `send_with_callback` / `send_with_callback_cb`. The double underscore
/// marks a function derived by convention, with no Java counterpart.
///
/// `error` is `NULL` when the callback returned normally; otherwise it is an
/// owned `kafka_common_Error_t *` that Rust takes over: the error the
/// callback raised, Java's `onCompletion` throwing, which is logged
/// ("Error executing user-provided callback on message for topic-partition
/// '<topic>-<partition>'") and freed, and fails nothing, as in Java's
/// `ProducerBatch.completeFutureAndFireCallbacks`, for every record (see
/// `kafka_producer_Callback_new_async` for the two cases where Java's throw
/// leaves the call instead). `Callback.onCompletion`
/// is `void`, so `result` is ignored: pass `NULL`.
///
/// The report completes the record's C future (with the record's own
/// outcome, whatever the report) and releases the waits of `flush`,
/// `commit_transaction`, `abort_transaction` and `close` for this callback.
///
/// `self_` is the producer that invoked the callback: each producer keeps
/// its own ids. A callback invoked through `kafka_producer_Callback_on_completion*`,
/// which has no producer, is reported the same way; its id says so and
/// `self_` is then not read, so it may be any producer or `NULL`.
///
/// Callable from inside the callback or later, from any thread, but never
/// once `kafka_producer_KafkaProducer_destroy` or
/// `kafka_producer_MockProducer_destroy` was called: the destroy completes
/// the callbacks still unreported as if each had reported success. A second
/// report for the same id, or one for an id the producer did not issue, is
/// ignored: its error is freed.
///
/// # Parameters
///
/// - `callback_id` - the id the callback was invoked with
/// - `result` - ignored, as `Callback.onCompletion` is `void`: pass `NULL`
/// - `error` - `NULL`, or the error the callback raised
///
/// # Safety
///
/// `self_` must be a live view of the producer that issued `callback_id`
/// (unless an invoker issued it, see above), and `error` null or a valid
/// owned error not used afterwards.
#[ffi_guard]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn kafka_producer_Producer__set_callback_result(
    self_: *const kafka_producer_Producer_t,
    callback_id: i64,
    result: *mut c_void,
    error: *mut kafka_common_Error_t,
) {
    // SAFETY: Per this function's `# Safety`, `error` is null or a valid owned error not used
    // afterwards, i.e. a `box_error` handle the C side hands over here, as `take_error` requires.
    let error = unsafe { take_error(error) };
    // `result` is only passed on: a delivery callback's sink ignores it (`void_sink`).
    if CallbackResults::is_tagged(callback_id) {
        INVOKER_RESULTS.complete(callback_id, result, error);
    } else {
        // SAFETY: Per this function's `# Safety`, `self_` is a live view of the producer that
        // issued the untagged `callback_id`, as `client_ref` requires: a report is never made once
        // the destroy was called, which frees the view at once (`ProducerHandle::destroy`). The
        // reference is used only to read the registry's address and clone its `Arc`, before the
        // report is delivered.
        let client = unsafe { client_ref(self_, "self_") };
        // The delivery whose callback is running on this thread takes the report without the
        // registry's lock.
        let Err(error) = callback::report_in_call(Arc::as_ptr(&client.results), callback_id, error) else {
            return;
        };
        let results = Arc::clone(&client.results);
        results.complete(callback_id, result, error);
    }
}

#[cfg(test)]
mod cancellation_tests;
#[cfg(test)]
mod destroy_precondition_tests;

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::atomic::AtomicI32;

    use super::*;
    use crate::ffi::common::fail_point;
    use crate::ffi::common::panic_probe::{Probe, on_error, on_value};
    use crate::ffi::common::{kafka_common_Error_destroy, kafka_common_Error_message};
    use crate::ffi::kafka_future::{
        kafka_common_KafkaFuture_destroy, kafka_common_KafkaFuture_get, kafka_common_KafkaFuture_get_cb,
        kafka_common_KafkaFuture_get_with_timeout, kafka_common_KafkaFuture_t,
    };
    use crate::ffi::producer::callback::kafka_producer_Callback_new_async;
    use crate::ffi::producer::mock_producer::{
        kafka_producer_MockProducer__as_Producer, kafka_producer_MockProducer_closed,
        kafka_producer_MockProducer_destroy, kafka_producer_MockProducer_history,
        kafka_producer_MockProducer_with_auto_complete,
    };
    use crate::ffi::producer::producer_record::producer_record_ref;
    use crate::ffi::producer::producer_record::{
        kafka_producer_ProducerRecord_destroy, kafka_producer_ProducerRecord_new, kafka_producer_ProducerRecord_value,
    };
    use crate::ffi::producer::record_metadata::{
        kafka_producer_RecordMetadata_offset, kafka_producer_RecordMetadata_t,
    };
    use crate::ffi::util::{c_str_to_string, kafka_List_destroy, kafka_List_get, kafka_List_size};

    /// Records a `void` completion's outcome: `None` for success, the
    /// error's message otherwise.
    unsafe extern "C" fn record_outcome(error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        let outcome = if error.is_null() {
            None
        } else {
            // SAFETY: a non-null `error` is owned by this completion.
            let message = unsafe { c_str_to_string(kafka_common_Error_message(error)) };
            // SAFETY: as above; freed once.
            unsafe { kafka_common_Error_destroy(error) };
            Some(message)
        };
        // SAFETY: `opaque` is the test's slot, alive until the callbacks ran.
        *unsafe { &*(opaque as *const Mutex<Vec<Option<String>>>) }.lock().unwrap() = vec![outcome];
    }

    /// A NULL `self_` reaches `cb` once, on the calling thread, with Java's error (see
    /// `completion_sink`).
    #[test]
    fn test_null_self_delivers_the_null_pointer_error_to_cb() {
        use crate::ffi::precondition::{Delivered, assert_null_self_delivered, record_delivery};
        let delivered = Delivered::default();
        // SAFETY: Test code: a NULL handle, the recorder and a live `Delivered`.
        unsafe {
            kafka_producer_Producer_flush_cb(
                std::ptr::null(),
                std::ptr::null(),
                Some(record_delivery),
                &delivered as *const Delivered as *mut c_void,
            )
        };
        assert_null_self_delivered(&delivered);
    }

    /// Java's `MockProducer.close(Duration)` never reads the timeout
    /// (`MockProducer#close(Duration)`), so the mock closes on a negative one
    /// instead of rejecting it as `KafkaProducer` does; both forms.
    #[test]
    fn mock_close_with_timeout_treats_a_negative_timeout_as_zero() {
        // SAFETY: every handle is live until it is destroyed below, and `err` is a valid slot
        // pointing at null.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close_with_timeout(view, -1, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            assert_eq!(kafka_producer_MockProducer_closed(mock), 1);
            kafka_producer_MockProducer_destroy(mock);

            let outcome = Mutex::new(Vec::new());
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            kafka_producer_Producer_close_with_timeout_cb(
                view,
                -1,
                std::ptr::null(),
                Some(record_outcome),
                &outcome as *const Mutex<Vec<Option<String>>> as *mut c_void,
            );
            while outcome.lock().unwrap().is_empty() {
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::yield_now();
            }
            assert_eq!(*outcome.lock().unwrap(), [None]);
            assert_eq!(kafka_producer_MockProducer_closed(mock), 1);
            kafka_producer_MockProducer_destroy(mock);
        }
    }

    unsafe extern "C" fn count_send(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        assert!(error.is_null());
        // SAFETY: `value` is the future this completion owns.
        unsafe { kafka_common_KafkaFuture_destroy(value) };
        // SAFETY: `opaque` is the test's counter, alive until destroy returns.
        unsafe { &*(opaque as *const AtomicI32) }.fetch_add(1, Ordering::SeqCst);
    }

    unsafe extern "C" fn record_refused_send(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        assert!(value.is_null());
        // SAFETY: `error` is the error this completion owns; it is read, then freed once.
        let message = unsafe { c_str_to_string(kafka_common_Error_message(error)) };
        // SAFETY: as above.
        unsafe { kafka_common_Error_destroy(error) };
        // SAFETY: `opaque` is the test's slot, alive until the test ends.
        let fired = unsafe { &*(opaque as *const Mutex<Vec<(String, std::thread::ThreadId)>>) };
        fired.lock().unwrap().push((message, std::thread::current().id()));
    }

    /// A panic that poisoned the client's locks does not stop `_destroy` or
    /// what it leaves running: the submission task is still stopped, the
    /// queued send's completion is dropped unfired, and the runtime stops. The
    /// record is queued through `queue_send`, as `send_cb` queues one the
    /// producer would have waited for; the mock takes every record at once.
    #[test]
    fn destroy_tolerates_poisoned_locks() {
        use crate::ffi::common::release_probe::wait_stopped;
        let sends = AtomicI32::new(0);
        let topic = CString::new("topic").unwrap();
        // SAFETY: every handle is live until it is destroyed below.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let stopped = client_ref(view, "view").runtime.own_threads_for_test();
            queue_send(
                client_ref(view, "view"),
                producer_record_ref(record, "record").clone(),
                None,
                None,
                Cancellation::none(),
                count_send,
                &sends as *const AtomicI32 as *mut c_void,
                0,
            );

            let client = Arc::clone(client_ref(view, "view"));
            let poisoner = std::thread::spawn(move || {
                let _tasks = client.tasks.lock().unwrap();
                let _submit_tx = client.submit_tx.lock().unwrap();
                panic!("poison the client's locks");
            });
            assert!(poisoner.join().is_err());
            let client = client_ref(view, "view");
            assert!(client.tasks.is_poisoned());
            assert!(client.submit_tx.is_poisoned());

            kafka_producer_MockProducer_destroy(mock);
            wait_stopped(stopped);
            assert_eq!(sends.load(Ordering::SeqCst), 0, "no completion fires after the destroy");
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// A `_cb` body that panics before handing its completion over delivers
    /// the panic once, queued: nothing fires until `__execute_callbacks`, which
    /// runs exactly one completion, of each callback shape the producer has.
    #[test]
    fn a_panicking_cb_body_queues_one_panic_completion() {
        let topic = CString::new("topic").unwrap();
        // SAFETY: every handle is live until it is destroyed below, and `err` is a valid slot
        // pointing at null.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());

            let flush = Probe::default();
            fail_point::arm();
            kafka_producer_Producer_flush_cb(view, std::ptr::null(), Some(on_error), flush.as_opaque());
            let commit = Probe::default();
            fail_point::arm();
            kafka_producer_Producer_commit_transaction_cb(view, std::ptr::null(), Some(on_error), commit.as_opaque());
            let partitions = Probe::default();
            fail_point::arm();
            kafka_producer_Producer_partitions_for_cb(
                view,
                topic.as_ptr(),
                std::ptr::null(),
                Some(on_value),
                partitions.as_opaque(),
            );
            let send = Probe::default();
            fail_point::arm();
            kafka_producer_Producer_send_cb(view, record, std::ptr::null(), Some(on_value), send.as_opaque());

            for probe in [&flush, &commit, &partitions, &send] {
                assert!(probe.fired().is_empty(), "queued, not fired");
            }
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 4);
            flush.assert_one_panic("kafka_producer_Producer_flush_cb", fail_point::MESSAGE);
            commit.assert_one_panic("kafka_producer_Producer_commit_transaction_cb", fail_point::MESSAGE);
            partitions.assert_one_panic("kafka_producer_Producer_partitions_for_cb", fail_point::MESSAGE);
            send.assert_one_panic("kafka_producer_Producer_send_with_callback_cb", fail_point::MESSAGE);

            // The send panicked before it was counted, so a flush does not
            // wait for it, and the transaction-control flag was never taken.
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            std::thread::sleep(Duration::from_millis(20));
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0);
            kafka_producer_MockProducer_destroy(mock);
            for probe in [&flush, &commit, &partitions, &send] {
                assert_eq!(probe.fired().len(), 1, "no second completion");
            }
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// A record queued after a panic poisoned the submission lock is still
    /// submitted: the lock guards only the sender, which a panic cannot leave
    /// invalid. Queued through `queue_send`, as `send_cb` queues a record the
    /// producer would have waited for; the mock takes every record at once.
    #[test]
    fn a_queued_send_tolerates_a_poisoned_submission_lock() {
        let sends = AtomicI32::new(0);
        let topic = CString::new("topic").unwrap();
        // SAFETY: every handle is live until it is destroyed below, and `err` is a valid slot
        // pointing at null.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let client = Arc::clone(client_ref(view, "view"));
            let poisoner = std::thread::spawn(move || {
                let _submit_tx = client.submit_tx.lock().unwrap();
                panic!("poison the submission lock");
            });
            assert!(poisoner.join().is_err());
            assert!(client_ref(view, "view").submit_tx.is_poisoned());

            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            queue_send(
                client_ref(view, "view"),
                producer_record_ref(record, "record").clone(),
                None,
                None,
                Cancellation::none(),
                count_send,
                &sends as *const AtomicI32 as *mut c_void,
                0,
            );
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_flush(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            while sends.load(Ordering::SeqCst) == 0 {
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::yield_now();
            }
            kafka_producer_MockProducer_destroy(mock);
            assert_eq!(sends.load(Ordering::SeqCst), 1);
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// A `KafkaFuture_get_cb` still waiting on a send the mock never completes
    /// is dropped by the producer's `_destroy`, its callback never fired; a
    /// `get_cb` after it fires inline with the destroyed-client error. The
    /// future keeps the runtime running until it is destroyed.
    #[test]
    fn destroy_drops_a_waiting_future_get_cb() {
        use crate::ffi::common::release_probe::wait_stopped;
        let topic = CString::new("topic").unwrap();
        let seen: Mutex<Vec<Option<String>>> = Mutex::new(Vec::new());
        // SAFETY: every handle is live until it is destroyed below, and `err` is a valid slot
        // pointing at null.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let stopped = client_ref(view, "view").runtime.own_threads_for_test();
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let mut err = std::ptr::null_mut();
            let future = kafka_producer_Producer_send(view, record, std::ptr::null(), &mut err);
            assert!(err.is_null());
            let opaque = &seen as *const Mutex<Vec<Option<String>>> as *mut c_void;
            kafka_common_KafkaFuture_get_cb(future, std::ptr::null(), Some(record_future), opaque);
            std::thread::sleep(Duration::from_millis(20));
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0, "still waiting");
            assert!(seen.lock().unwrap().is_empty());

            kafka_producer_MockProducer_destroy(mock);
            std::thread::sleep(Duration::from_millis(50));
            assert!(seen.lock().unwrap().is_empty(), "dropped, not fired");
            kafka_common_KafkaFuture_get_cb(future, std::ptr::null(), Some(record_future), opaque);
            let destroyed = Some("The client was destroyed before the future completed".to_string());
            assert_eq!(*seen.lock().unwrap(), [destroyed]);
            assert!(stopped.upgrade().is_some(), "the future keeps the runtime");
            kafka_common_KafkaFuture_destroy(future);
            wait_stopped(stopped);
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// A blocking `KafkaFuture_get`, timed or not, still waiting on a send the
    /// mock never completes returns with the destroyed-client error once what
    /// the producer's `_destroy` left running has ended.
    #[test]
    fn destroy_releases_a_blocking_get_on_a_pending_record() {
        // `send` waits on the record alone; `send_with_callback` drains the
        // callback queue meanwhile (`resolve_draining`).
        for with_callback in [false, true] {
            destroy_releases_a_blocking_get_on_a_pending_record_with(with_callback);
        }
    }

    /// A delivery callback that never reports (the mock never completes the
    /// record, so it never fires either).
    unsafe extern "C" fn unreported(
        _self: *mut c_void,
        _metadata: *const kafka_producer_RecordMetadata_t,
        _error: *const kafka_common_Error_t,
        _callback_id: i64,
    ) {
    }

    fn destroy_releases_a_blocking_get_on_a_pending_record_with(with_callback: bool) {
        struct Future(*mut kafka_common_KafkaFuture_t);
        // SAFETY: a future handle may be used from any thread (`ffi::kafka_future`).
        unsafe impl Send for Future {}
        // SAFETY: as above; the getters only borrow it.
        unsafe impl Sync for Future {}

        let topic = CString::new("topic").unwrap();
        // SAFETY: every handle is live until it is destroyed below, and each `err` is a valid
        // slot pointing at null. The future outlives both getter threads, joined before it is
        // destroyed.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(0);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            let mut err = std::ptr::null_mut();
            let future = Future(match with_callback {
                true => {
                    let callback = kafka_producer_Callback_new_async(std::ptr::null_mut(), Some(unreported));
                    kafka_producer_Producer_send_with_callback(view, record, callback, std::ptr::null(), &mut err)
                },
                false => kafka_producer_Producer_send(view, record, std::ptr::null(), &mut err),
            });
            assert!(err.is_null());
            let outcome = |error: *mut kafka_common_Error_t| {
                assert!(!error.is_null(), "the record never completes");
                // A non-null `error` is owned by the caller; freed once.
                let message = c_str_to_string(kafka_common_Error_message(error));
                kafka_common_Error_destroy(error);
                message
            };
            let (untimed, timed) = std::thread::scope(|scope| {
                let future = &future;
                let untimed = scope.spawn(move || {
                    let mut err = std::ptr::null_mut();
                    // `future` is live until the scope ends; `err` points at null.
                    let value = kafka_common_KafkaFuture_get(future.0, std::ptr::null(), &mut err);
                    assert!(value.is_null());
                    outcome(err)
                });
                let timed = scope.spawn(move || {
                    let mut err = std::ptr::null_mut();
                    let value = kafka_common_KafkaFuture_get_with_timeout(future.0, 60_000, std::ptr::null(), &mut err);
                    assert!(value.is_null());
                    outcome(err)
                });
                std::thread::sleep(Duration::from_millis(300));
                // Checked after the destroy: the scope joins the getters, which only it releases.
                let waiting = !untimed.is_finished() && !timed.is_finished();
                kafka_producer_MockProducer_destroy(mock);
                assert!(waiting, "still waiting before the destroy");
                (untimed.join().unwrap(), timed.join().unwrap())
            });
            let destroyed = "The client was destroyed before the future completed";
            assert_eq!(untimed, destroyed, "with_callback={with_callback}");
            assert_eq!(timed, destroyed, "with_callback={with_callback}");
            kafka_common_KafkaFuture_destroy(future.0);
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// Records a `KafkaFuture_get_cb` completion's error message, or `None`.
    unsafe extern "C" fn record_future(value: *mut c_void, error: *mut kafka_common_Error_t, opaque: *mut c_void) {
        let outcome = if error.is_null() {
            None
        } else {
            assert!(value.is_null());
            // SAFETY: a non-null `error` is owned by this completion.
            let message = unsafe { c_str_to_string(kafka_common_Error_message(error)) };
            // SAFETY: as above; freed once.
            unsafe { kafka_common_Error_destroy(error) };
            Some(message)
        };
        // SAFETY: `opaque` is the test's slot, alive until the test ends.
        unsafe { &*(opaque as *const Mutex<Vec<Option<String>>>) }
            .lock()
            .unwrap()
            .push(outcome);
    }

    /// `send_cb` on a producer that can take the record at once — the mock
    /// always can — fires `cb` inside the call, on the calling thread, with
    /// the record's future; nothing is queued, so `__execute_callbacks` has
    /// nothing to run.
    #[test]
    fn send_cb_fires_its_completion_inside_the_call_for_a_record_taken_at_once() {
        let topic = CString::new("topic").unwrap();
        let seen: Mutex<Vec<i64>> = Mutex::new(Vec::new());
        // SAFETY: every handle is live until it is destroyed below, and `seen` outlives the one
        // completion that writes it.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            kafka_producer_Producer_send_cb(
                view,
                record,
                std::ptr::null(),
                Some(record_send_offset),
                &seen as *const Mutex<Vec<i64>> as *mut c_void,
            );
            assert_eq!(
                *seen.lock().unwrap(),
                [0],
                "taken at once: `cb` fired inside the call, with the done future"
            );

            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 1);
            kafka_List_destroy(history);
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0, "nothing was queued");
            kafka_producer_MockProducer_destroy(mock);
            assert_eq!(seen.lock().unwrap().len(), 1, "not a second time on destroy");
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// `send_cb` on a closed producer refuses the record inside the call:
    /// `cb` receives the error on the calling thread, before the call
    /// returns, and nothing is queued, so a caller holding its interpreter
    /// lock across the call never fires the notify hook from inside it.
    #[test]
    fn send_cb_on_a_closed_producer_fires_its_completion_inside_the_call() {
        let topic = CString::new("topic").unwrap();
        let fired = Mutex::new(Vec::<(String, std::thread::ThreadId)>::new());
        // SAFETY: every handle is live until it is destroyed below, `err` is a valid slot pointing
        // at null, and `fired` outlives the one completion that writes it.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let mut err = std::ptr::null_mut();
            kafka_producer_Producer_close(view, std::ptr::null(), &raw mut err);
            assert!(err.is_null());
            let record = kafka_producer_ProducerRecord_new(topic.as_ptr(), std::ptr::null());
            kafka_producer_Producer_send_cb(
                view,
                record,
                std::ptr::null(),
                Some(record_refused_send),
                &fired as *const Mutex<Vec<(String, std::thread::ThreadId)>> as *mut c_void,
            );
            assert_eq!(
                *fired.lock().unwrap(),
                [("MockProducer is already closed.".to_owned(), std::thread::current().id())],
                "refused at once: `cb` fired inside the call, on this thread"
            );
            assert_eq!(kafka_producer_Producer__execute_callbacks(view), 0, "nothing was queued");
            kafka_producer_MockProducer_destroy(mock);
            assert_eq!(fired.lock().unwrap().len(), 1, "not a second time on destroy");
            kafka_producer_ProducerRecord_destroy(record);
        }
    }

    /// Records the offset of a `send_cb` completion's future, which the mock
    /// assigns in handover order.
    unsafe extern "C" fn record_send_offset(
        value: *mut kafka_common_KafkaFuture_t,
        error: *mut kafka_common_Error_t,
        opaque: *mut c_void,
    ) {
        assert!(error.is_null());
        let mut err = std::ptr::null_mut();
        // SAFETY: `value` is the done future this completion owns; the metadata is borrowed from
        // it until it is destroyed, once, here.
        let offset = unsafe {
            let metadata = kafka_common_KafkaFuture_get(value, std::ptr::null(), &raw mut err)
                as *const kafka_producer_RecordMetadata_t;
            assert!(err.is_null());
            let offset = kafka_producer_RecordMetadata_offset(metadata);
            kafka_common_KafkaFuture_destroy(value);
            offset
        };
        // SAFETY: `opaque` is the test's list, alive until the callbacks ran.
        unsafe { &*(opaque as *const Mutex<Vec<i64>>) }.lock().unwrap().push(offset);
    }

    /// `send_cb` tries the producer first whatever the queue holds: while a
    /// record the producer had to wait for sits in the submission queue, the
    /// next record is taken at once, the producer (the mock) being able to
    /// take it, and reaches the producer before the queued one. The order is
    /// Java's, the one records reach the producer in; a caller that wants its
    /// own records in sending order waits for a queued record's `cb` before
    /// its next send. The mock never has to wait, so the first record is
    /// queued through `queue_send`, as `send_with_callback_cb` queues one the
    /// producer would have waited for.
    #[test]
    fn send_cb_takes_a_record_at_once_while_one_is_queued_before_it() {
        let topic = CString::new("topic").unwrap();
        let (first, second) = (1_i32, 2_i32);
        let seen: Mutex<Vec<i64>> = Mutex::new(Vec::new());
        // SAFETY: every handle is live until it is destroyed below, `first`, `second` and `seen`
        // outlive every callback and every read of the mock's history, and the gate guard is
        // dropped before the mock is destroyed.
        unsafe {
            let mock = kafka_producer_MockProducer_with_auto_complete(1);
            let view = kafka_producer_MockProducer__as_Producer(mock);
            let client = client_ref(view, "view");
            let records = [
                kafka_producer_ProducerRecord_new(topic.as_ptr(), &first as *const i32 as *const c_void),
                kafka_producer_ProducerRecord_new(topic.as_ptr(), &second as *const i32 as *const c_void),
            ];
            let seen_ptr = &seen as *const Mutex<Vec<i64>> as *mut c_void;

            // The gate parks the submission task on the first record: queued,
            // dequeued, not handed over.
            let gate = client.submission_gate.try_lock().expect("the gate is free");
            queue_send(
                client,
                producer_record_ref(records[0], "value").clone(),
                None,
                None,
                Cancellation::none(),
                record_send_offset,
                seen_ptr,
                0,
            );

            // The mock takes the second record at once, although one is queued before it.
            kafka_producer_Producer_send_cb(view, records[1], std::ptr::null(), Some(record_send_offset), seen_ptr);
            assert_eq!(
                *seen.lock().unwrap(),
                [0],
                "taken at once, not queued behind the first record: the first to reach the producer"
            );
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 1, "only the second record reached the producer");
            assert_eq!(
                kafka_producer_ProducerRecord_value(kafka_List_get(history, 0) as *const _),
                &second as *const i32 as *mut c_void
            );
            kafka_List_destroy(history);
            assert_eq!(
                kafka_producer_Producer__execute_callbacks(view),
                0,
                "the first record is still parked"
            );

            // Released, the task hands the first record over: the second to reach the producer.
            drop(gate);
            while seen.lock().unwrap().len() < 2 {
                kafka_producer_Producer__execute_callbacks(view);
                std::thread::yield_now();
            }
            assert_eq!(*seen.lock().unwrap(), [0, 1], "the first record got the second offset");
            let history = kafka_producer_MockProducer_history(mock);
            assert_eq!(kafka_List_size(history), 2);
            assert_eq!(
                kafka_producer_ProducerRecord_value(kafka_List_get(history, 1) as *const _),
                &first as *const i32 as *mut c_void
            );
            kafka_List_destroy(history);

            kafka_producer_MockProducer_destroy(mock);
            for record in records {
                kafka_producer_ProducerRecord_destroy(record);
            }
        }
    }
}
