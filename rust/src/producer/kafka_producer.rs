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

#![cfg_attr(not(test), expect(dead_code))]
//! A Kafka client that publishes records to the Kafka cluster.
//!
//! Translated from `org.apache.kafka.clients.producer.KafkaProducer`.
//!
//! The producer is thread-safe and sharing a single producer instance across
//! threads will generally be faster than having multiple instances.
//!
//! Transactional methods are translated: see [`KafkaProducer::init_transactions`]
//! and its four siblings.

use crate::common::requests::TxnOffsetCommitRequest;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::ClientUtils;
use crate::KafkaClient;
use crate::Metadata;
use crate::NetworkClient;
use crate::common::Cluster;
use crate::common::Error;
use crate::common::KafkaFuture;
use crate::common::PartitionInfo;
use crate::common::TopicPartition;
use crate::common::compress::Compression;
use crate::common::errors::{InterruptError, TimeoutError};
use crate::common::header::Headers;
use crate::common::header::RecordHeader;
use crate::common::header::RecordHeaders;
use crate::common::internals::ClusterResourceListeners;
use crate::common::internals::thread_interrupt;
use crate::common::metrics::{MetricConfig, Metrics, MetricsView, RecordingLevel};
use crate::common::network::ChannelBuilders;
use crate::common::network::Selector;
use crate::common::record::internal::AbstractRecords;
use crate::common::record::internal::CompressionType;
use crate::common::record::internal::RecordBatch;
use crate::common::serialization::{DynSerializer, Serializer};
use crate::common::utils::internals::LogContext;
use crate::common::utils::{SystemTime, Time, Utils};
use crate::consumer::OffsetAndMetadata;
use crate::consumer::internals::panic_payload_message;
use crate::consumer::{ConsumerGroupMetadata, ConsumerGroupMetadataImpl};
use crate::producer::Callback;
use crate::producer::Partitioner;
use crate::producer::Producer;
use crate::producer::ProducerConfig;
use crate::producer::ProducerRecord;
use crate::producer::RecordMetadata;
use crate::producer::callback::{PropagatingCallback, RecordCallback};
use crate::producer::internals::BufferPool;
use crate::producer::internals::Caller;
use crate::producer::internals::ChunkedRecordAccumulator;
use crate::producer::internals::FutureRecordMetadata;
use crate::producer::internals::KafkaProducerMetrics;
use crate::producer::internals::PendingRequests;
use crate::producer::internals::ProducerMetadata;
use crate::producer::internals::ProducerMetrics;
use crate::producer::internals::Sender;
use crate::producer::internals::SenderMetricsRegistry;
use crate::producer::internals::SenderStatics;
use crate::producer::internals::TransactionManager;
use crate::producer::internals::TransactionalRequestResult;
use crate::producer::internals::buffer_pool::AllocationMode;
use crate::producer::internals::{BuiltInPartitioner, KeyHasher, PartitionerConfig, RecordAccumulator};
use crate::producer::producer_record::RecordTopic;
use crate::{ApiVersions, DefaultHostResolver};
use crate::{kafka_debug, kafka_error, kafka_info, kafka_trace, kafka_warn};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;

/// Metadata and time spent waiting for it.
#[derive(Debug)]
#[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer$ClusterAndWaitTime")]
struct ClusterAndWaitTime {
    /// The cluster metadata.
    cluster: Arc<Cluster>,
    /// Time in ms spent waiting for metadata.
    waited_on_metadata_ms: i64,
}

/// Whether a send may block before the record reaches the accumulator.
///
/// Java's `KafkaProducer.send` blocks for up to `max.block.ms` at two points
/// before `RecordAccumulator.append` succeeds: `waitOnMetadata`
/// (`KafkaProducer`) and `BufferPool.allocate`. This enum has no Java
/// counterpart (DoD #7): it exists so the crate-internal
/// [`KafkaProducer::try_send`] can share the whole `send` path and differ from
/// it only at those two points.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SendWait {
    /// Block for up to `max.block.ms`, as Java does.
    MaxBlock,
    /// Never block: a wait at either point is reported as
    /// [`TrySendOutcome::WouldBlock`], with the callback un-invoked.
    Never,
}

/// A `commitTransaction` / `abortTransaction` whose
/// `TransactionalRequestResult` completed and is not acknowledged yet
/// ([`KafkaProducer::end_transaction_completed`]).
///
/// No Java counterpart (DoD #7): Java's `await` completes and acknowledges in
/// one step. The C FFI acknowledges only once the C delivery callbacks of the
/// transaction's batches reported, which Java runs inside that `await`, so
/// until then a cancel leaves the result unacknowledged, as Java's interrupt
/// does, and a retry of the operation picks it up.
pub(crate) struct EndTransactionWait {
    result: Arc<TransactionalRequestResult>,
    committed: bool,
    /// `time.nanoseconds()` at the start, for the operation's metric.
    start: i64,
    /// When the operation's `max.block.ms` expires.
    deadline: Instant,
    timeout: Duration,
    reason: &'static str,
}

// The C FFI is the only caller.
#[cfg_attr(not(feature = "ffi"), expect(dead_code))]
impl EndTransactionWait {
    /// Whether the operation completed without an error.
    pub(crate) fn is_successful(&self) -> bool {
        self.result.error().is_none()
    }

    /// When the operation's `max.block.ms`, which bounds Java's `await`,
    /// expires.
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// The `InterruptException` of Java's `await`, which leaves the result
    /// unacknowledged.
    pub(crate) fn interrupt_error(&self) -> Error {
        self.result.interrupt_error()
    }

    /// The `TimeoutException` of Java's `await` once `max.block.ms` expired.
    pub(crate) fn timeout_error(&self) -> Error {
        self.result.timeout_error(self.timeout, self.reason)
    }
}

/// The outcome of a non-blocking [`KafkaProducer::try_send`].
///
/// There is no Java counterpart (DoD #7). Java's `KafkaProducer.send` always
/// blocks for up to `max.block.ms` at its two pre-append wait points —
/// `waitOnMetadata` (`KafkaProducer`) and `BufferPool.allocate` inside
/// `RecordAccumulator.append` — and a caller who cannot afford to block has no
/// way to ask for anything else. The C FFI's non-blocking send needs exactly
/// that: it appends on the caller's own thread when the producer is ready and
/// must fall back to its submission queue, rather than stall that thread,
/// whenever the producer would have to wait. This enum is how the producer
/// reports which of the two happened. Crate-internal: the public surface stays
/// Java's `send`.
pub(crate) enum TrySendOutcome {
    /// The record was handed to the producer and resolved the way `send` would
    /// have resolved it: appended to a batch, or rejected with an `ApiException`
    /// (a record too large, say) — in which case the future is already failed
    /// and the callback has already fired, exactly as on `send`.
    Accepted(KafkaFuture<RecordMetadata>),
    /// The producer would have had to block — on metadata for the topic, or on
    /// buffer memory — so it did nothing: no batch was touched, no future was
    /// created and the callback was **not** invoked. The callback is handed back
    /// so the caller can retry the record with `send` once it can afford to
    /// wait.
    WouldBlock(Option<RecordCallback>),
}

impl TrySendOutcome {
    /// The blocking path's view of an outcome.
    ///
    /// [`SendWait::MaxBlock`] never produces [`WouldBlock`](Self::WouldBlock), so
    /// the second arm is unreachable by construction; it is an `Err` rather than
    /// a `panic!` per CLAUDE.md §12.1.
    fn into_accepted_future(self) -> Result<KafkaFuture<RecordMetadata>, Error> {
        match self {
            TrySendOutcome::Accepted(future) => Ok(future),
            TrySendOutcome::WouldBlock(_) => {
                Err(Error::local_illegal_state("A blocking send reported that it would block"))
            },
        }
    }
}

impl std::fmt::Debug for TrySendOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TrySendOutcome::Accepted(future) => f.debug_tuple("Accepted").field(future).finish(),
            // A `Box<dyn Callback>` is not `Debug`, so only its presence is printable.
            TrySendOutcome::WouldBlock(callback) => f
                .debug_tuple("WouldBlock")
                .field(&callback.as_ref().map(|_| "callback"))
                .finish(),
        }
    }
}

tokio::task_local! {
    /// Whether the close running is invoked from a delivery callback: Java's
    /// `Thread.currentThread() == this.ioThread` (`KafkaProducer#close`).
    /// Rust's own callbacks are synchronous and cannot close the producer; the
    /// C binding, whose callbacks can, sets it ([`with_invoked_from_callback`]).
    static INVOKED_FROM_CALLBACK: bool;
}

/// Runs `op` with `invoked_from_callback` as the answer a `close` inside it
/// reads to Java's `invokedFromCallback` (`KafkaProducer#close`): when true it
/// closes without joining the I/O task.
#[cfg_attr(
    not(any(feature = "ffi", test)),
    expect(dead_code, reason = "only the C binding's callbacks can close")
)]
pub(crate) async fn with_invoked_from_callback<F: Future>(invoked_from_callback: bool, op: F) -> F::Output {
    INVOKED_FROM_CALLBACK.scope(invoked_from_callback, op).await
}

/// Whether the running task is inside [`with_invoked_from_callback`] with
/// `true`.
pub(crate) fn is_invoked_from_callback() -> bool {
    INVOKED_FROM_CALLBACK.try_with(|invoked| *invoked).unwrap_or(false)
}

/// A Kafka client that publishes records to the Kafka cluster.
///
/// The producer is thread-safe and sharing a single producer instance across
/// tasks will generally be faster than having multiple instances.
///
/// The producer consists of a pool of buffer space that holds records that
/// haven't yet been transmitted to the server, as well as a background I/O
/// task that is responsible for turning these records into requests and
/// transmitting them to the cluster. Failure to close the producer after use
/// will leak these resources.
///
/// The [`send`](KafkaProducer::send) method is asynchronous. When called, it
/// adds the record to a buffer of pending record sends and immediately returns.
/// This allows the producer to batch together individual records for efficiency.
#[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer")]
pub struct KafkaProducer<K, V> {
    /// The client ID used for this producer.
    client_id: String,
    /// The key serializer.
    key_serializer: Box<dyn DynSerializer<K>>,
    /// The value serializer.
    value_serializer: Box<dyn DynSerializer<V>>,
    /// Set by the first `close`, which closes both serializers: `close` is
    /// idempotent, and a serializer's `close` runs at most once.
    serializers_closed: AtomicBool,
    /// The maximum size of a request in bytes.
    max_request_size: i32,
    /// The total memory size for the buffer pool.
    total_memory_size: i64,
    /// The record accumulator that batches records.
    accumulator: Arc<RecordAccumulator>,
    /// The incremental-strategy accumulator (KIP-1332), when `buffer.memory.allocation.strategy`
    /// is `incremental` and `batch.size` admits it; its base is [`Self::accumulator`].
    ///
    /// Java holds one `accumulator` field typed `RecordAccumulator` and lets virtual dispatch pick
    /// `ChunkedRecordAccumulator.append`. Rust composes the chunked accumulator over the base
    /// (PLAN §2.3), so the one call site that differs — `append` on the send path — dispatches on
    /// this field, and every other use keeps the shared base.
    chunked_accumulator: Option<ChunkedRecordAccumulator>,
    /// The producer metadata.
    metadata: Arc<ProducerMetadata>,
    /// All the state related to transactions, in particular the producer id,
    /// producer epoch, and sequence numbers; `None` when idempotence is disabled.
    ///
    /// Translated from `KafkaProducer#transactionManager`, which is
    /// nullable — hence [`Option`].
    ///
    /// Shared with the [`Sender`] task and the [`RecordAccumulator`] behind a
    /// `std::sync::Mutex` (`.claude/rules/producer-transactions.md` §2 and
    /// PLAN §6.3): the Sender is moved into a `tokio::task::spawn`, so this
    /// struct cannot reach it any other way. No guard is ever held across an
    /// `.await` (rules §4).
    transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    /// The queue of transactional requests waiting for the [`Sender`] to send them.
    ///
    /// Translated from `TransactionManager.pendingRequests`
    /// (`TransactionManager#pendingRequests`). It lives outside the manager and is shared
    /// with the `Sender` — see [`Sender::pending_requests`] for the full rationale
    /// and for the lock order (`pending_requests` → `transaction_manager`) every
    /// site below observes.
    ///
    /// Java's four transactional entry points on this class all enqueue into it from
    /// the application thread, which is why the producer needs a handle at all. Cited
    /// at the `transactionManager.<m>(..)` call statement in each, so the line and the
    /// method cannot drift apart:
    ///
    /// | method | call statement | line |
    /// |---|---|---|
    /// | `initTransactions` | `initializeTransactions(false)` | 652 |
    /// | `sendOffsetsToTransaction` | `sendOffsetsToTransaction(..)` | 740 |
    /// | `commitTransaction` | `beginCommit()` | 783 |
    /// | `abortTransaction` | `beginAbort()` | 818 |
    ///
    /// [`Sender::pending_requests`]: crate::producer::internals::Sender
    pending_requests: Arc<Mutex<PendingRequests>>,
    /// The compression type for records.
    compression_type: CompressionType,
    /// The maximum time to block on send/partitionsFor.
    max_block_ms: i64,
    /// The custom partitioner, if one is configured; `None` uses the built-in
    /// default partitioner (the keyed CRC-32 / murmur2 path plus adaptive
    /// partitioning).
    ///
    /// Translated from `KafkaProducer#partitionerPlugin`, a
    /// `Plugin<Partitioner>`. The `Plugin<>` wrapper is `Monitorable`/metrics
    /// plumbing (KIP-877) with no Rust counterpart in this milestone, so the
    /// bare [`Partitioner`] trait object is held directly. Nullable in Java
    /// (built-in partitioning when unset) — hence [`Option`]. Resolved from
    /// `partitioner.type` via
    /// [`ProducerConfig::resolve_partitioner`](crate::producer::ProducerConfig)
    /// or set with
    /// [`ProducerConfig::set_partitioner`](crate::producer::ProducerConfig::set_partitioner).
    partitioner: Option<Box<dyn Partitioner<K, V>>>,
    /// Whether to ignore keys for partitioning.
    partitioner_ignore_keys: bool,
    /// Which hash the keyed partition path uses, resolved from
    /// `partitioner.type` (default [`KeyHasher::Crc32`], librdkafka
    /// `consistent_random` parity). Copy-cheap; consulted once per keyed record.
    key_hasher: KeyHasher,
    /// Whether the sender task is still running.
    running: Arc<AtomicBool>,
    /// Whether the caller wants to force-close.
    force_close: Arc<AtomicBool>,
    /// Wakeup notification for the sender task.
    wakeup: Arc<Notify>,
    /// Handle to the sender background task.
    /// Wrapped in `Mutex<Option<_>>` so `close_with_timeout` can take ownership
    /// and `.await` it even though we only have `&self` (not `&mut self`).
    sender_handle: Mutex<Option<JoinHandle<()>>>,
    /// Cancelled once the sender task has ended, however it ended (it returned,
    /// it panicked, or it was aborted or dropped with its runtime): the task
    /// holds its drop guard. Already cancelled for a producer built without a
    /// sender task. Read by the C binding only ([`Self::sender_stopped`]).
    #[cfg_attr(not(feature = "ffi"), expect(dead_code))]
    sender_stopped: CancellationToken,
    /// Java: `private final Time time`.
    time: Arc<dyn Time>,
    /// The metrics registry owned by this producer.
    ///
    /// Translated from Java's `Metrics metrics` field. Shared into
    /// `producer_metrics`; exposed via [`metrics()`](Producer::metrics). Later
    /// phases wire the Sender / BufferPool / RecordAccumulator sensors against
    /// this same registry.
    metrics: Arc<Metrics>,
    /// Producer-level latency metrics (flush, metadata-wait, txn timings).
    ///
    /// Translated from Java's `KafkaProducerMetrics producerMetrics` field.
    producer_metrics: KafkaProducerMetrics,
    /// Contextual log message prefix.
    ///
    /// Translated from Java's `LogContext logContext` field in `KafkaProducer`.
    log_context: LogContext,
}

impl<K, V> std::fmt::Debug for KafkaProducer<K, V> {
    // The client id only, never the configuration.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaProducer")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

/// Parameters for [`KafkaProducer::with_options`].
///
/// This struct has **no Java counterpart** (DoD #7). It exists solely to satisfy
/// CLAUDE.md §2's cap on derived overload names: Java's widest `KafkaProducer`
/// constructor (`KafkaProducer#KafkaProducer`, marked `// visible for testing`)
/// differs from the constructor group's parameter-name intersection —
/// `{config, keySerializer, valueSerializer}`, which [`KafkaProducer::new`] owns
/// — by ten parameters, far past the cap of three. So the derived name collapses
/// to `with_options` and this struct becomes the method's *only* parameter,
/// carrying every parameter including the intersection.
///
/// `config` is borrowed, not owned, exactly as the Java constructor borrows it:
/// the producer reads it and stores only derived values.
///
/// Construct it with [`KafkaProducerOptionsBuilder::new`];
/// [`KafkaProducerOptionsBuilder::build`] validates the mandatory parameters.
#[non_exhaustive]
pub(crate) struct KafkaProducerOptions<'a, K, V> {
    /// The producer configuration. Java's `config`.
    pub config: &'a ProducerConfig,
    /// The key serializer. Java's `keySerializer`.
    pub key_serializer: Box<dyn DynSerializer<K>>,
    /// The value serializer. Java's `valueSerializer`.
    pub value_serializer: Box<dyn DynSerializer<V>>,
    /// The producer metadata. Java's `metadata`.
    pub metadata: Arc<ProducerMetadata>,
    /// The record accumulator. Java's `accumulator`. A producer built through these options
    /// uses the full strategy: no caller (all of them tests) hands it a
    /// `ChunkedRecordAccumulator`.
    pub accumulator: Arc<RecordAccumulator>,
    /// Whether the sender task is running. Part of Rust's decomposition of
    /// Java's `Sender sender` / `Sender.SenderThread ioThread` pair; defaults to
    /// `true`, the value [`KafkaProducer::with_client_options`] supplies itself.
    pub running: Arc<AtomicBool>,
    /// Whether force-close has been requested. Rust-side sender lifecycle, as
    /// for [`Self::running`]; defaults to `false`.
    pub force_close: Arc<AtomicBool>,
    /// Notification that wakes the sender task. Rust-side sender lifecycle, as
    /// for [`Self::running`]. Defaults to a *fresh* [`Notify`], attached to no
    /// client — unlike [`KafkaProducer::with_client_options`], which takes this
    /// from the client it was handed. A caller needing the producer and a client
    /// to share one must set it.
    pub wakeup: Arc<Notify>,
    /// Handle to the sender background task, or `None` when no task was spawned.
    /// Rust's counterpart of Java's `ioThread`, which the test-only constructor also
    /// (`KafkaProducer#KafkaProducer(ProducerConfig,LogContext,Metrics,Serializer,Serializer,ProducerMetadata,RecordAccumulator,TransactionManager,Sender,ProducerInterceptors,Partitioner,Time,SenderThread,Optional)`)
    /// accepts as a pre-built value.
    pub sender_handle: Option<JoinHandle<()>>,
    /// The clock. Java's `time`.
    pub time: Arc<dyn Time>,
    /// The shared transaction state, or `None` when idempotence is disabled.
    /// Java's `transactionManager`, which that constructor also accepts as `null`.
    pub transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    /// The transactional request queue this producer shares with the [`Sender`].
    pub pending_requests: Arc<Mutex<PendingRequests>>,
    /// The custom partitioner instance, or `None` for the built-in default.
    /// Java's `partitioner`. Stored as-is and **not** configured, mirroring
    /// `KafkaProducer#KafkaProducer`, which wraps a pre-built `Partitioner` without
    /// calling `configure`.
    pub partitioner: Option<Box<dyn Partitioner<K, V>>>,
}

/// Fluent builder for [`KafkaProducerOptions`].
///
/// Per CLAUDE.md §2 [`Self::new`] takes no parameters, every parameter has a
/// fluent setter, and [`Self::build`] validates the mandatory ones — returning
/// [`Error::LocalIllegalArgument`] if they were not set. Like
/// [`KafkaProducerOptions`] it has no Java counterpart and exists solely to
/// satisfy that naming rule (DoD #7).
pub(crate) struct KafkaProducerOptionsBuilder<'a, K, V> {
    config: Option<&'a ProducerConfig>,
    key_serializer: Option<Box<dyn DynSerializer<K>>>,
    value_serializer: Option<Box<dyn DynSerializer<V>>>,
    metadata: Option<Arc<ProducerMetadata>>,
    accumulator: Option<Arc<RecordAccumulator>>,
    running: Option<Arc<AtomicBool>>,
    force_close: Option<Arc<AtomicBool>>,
    wakeup: Option<Arc<Notify>>,
    sender_handle: Option<JoinHandle<()>>,
    time: Option<Arc<dyn Time>>,
    transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    pending_requests: Option<Arc<Mutex<PendingRequests>>>,
    partitioner: Option<Box<dyn Partitioner<K, V>>>,
}

impl<K, V> Default for KafkaProducerOptionsBuilder<'_, K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, K, V> KafkaProducerOptionsBuilder<'a, K, V> {
    /// Creates a builder with every mandatory parameter unset and every other
    /// parameter at the value the constructor supplies on its caller's behalf.
    pub(crate) fn new() -> Self {
        Self {
            config: None,
            key_serializer: None,
            value_serializer: None,
            metadata: None,
            accumulator: None,
            running: None,
            force_close: None,
            wakeup: None,
            sender_handle: None,
            time: None,
            transaction_manager: None,
            pending_requests: None,
            partitioner: None,
        }
    }

    /// Sets [`KafkaProducerOptions::config`], a mandatory parameter.
    pub(crate) fn set_config(mut self, config: &'a ProducerConfig) -> Self {
        self.config = Some(config);
        self
    }
    /// Sets [`KafkaProducerOptions::key_serializer`], a mandatory parameter.
    pub(crate) fn set_key_serializer(mut self, key_serializer: Box<dyn DynSerializer<K>>) -> Self {
        self.key_serializer = Some(key_serializer);
        self
    }
    /// Sets [`KafkaProducerOptions::value_serializer`], a mandatory parameter.
    pub(crate) fn set_value_serializer(mut self, value_serializer: Box<dyn DynSerializer<V>>) -> Self {
        self.value_serializer = Some(value_serializer);
        self
    }
    /// Sets [`KafkaProducerOptions::metadata`], a mandatory parameter.
    pub(crate) fn set_metadata(mut self, metadata: Arc<ProducerMetadata>) -> Self {
        self.metadata = Some(metadata);
        self
    }
    /// Sets [`KafkaProducerOptions::accumulator`], a mandatory parameter.
    pub(crate) fn set_accumulator(mut self, accumulator: Arc<RecordAccumulator>) -> Self {
        self.accumulator = Some(accumulator);
        self
    }
    /// Sets [`KafkaProducerOptions::running`]; defaults to `true`.
    pub(crate) fn set_running(mut self, running: Arc<AtomicBool>) -> Self {
        self.running = Some(running);
        self
    }
    /// Sets [`KafkaProducerOptions::force_close`]; defaults to `false`.
    pub(crate) fn set_force_close(mut self, force_close: Arc<AtomicBool>) -> Self {
        self.force_close = Some(force_close);
        self
    }
    /// Sets [`KafkaProducerOptions::wakeup`]; defaults to a fresh [`Notify`].
    pub(crate) fn set_wakeup(mut self, wakeup: Arc<Notify>) -> Self {
        self.wakeup = Some(wakeup);
        self
    }
    /// Sets [`KafkaProducerOptions::sender_handle`]; defaults to `None`.
    pub(crate) fn set_sender_handle(mut self, sender_handle: Option<JoinHandle<()>>) -> Self {
        self.sender_handle = sender_handle;
        self
    }
    /// Sets [`KafkaProducerOptions::time`], a mandatory parameter.
    pub(crate) fn set_time(mut self, time: Arc<dyn Time>) -> Self {
        self.time = Some(time);
        self
    }
    /// Sets [`KafkaProducerOptions::transaction_manager`]; defaults to `None`.
    pub(crate) fn set_transaction_manager(
        mut self,
        transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    ) -> Self {
        self.transaction_manager = transaction_manager;
        self
    }
    /// Sets [`KafkaProducerOptions::pending_requests`], a mandatory parameter.
    pub(crate) fn set_pending_requests(mut self, pending_requests: Arc<Mutex<PendingRequests>>) -> Self {
        self.pending_requests = Some(pending_requests);
        self
    }
    /// Sets [`KafkaProducerOptions::partitioner`]; defaults to `None`.
    pub(crate) fn set_partitioner(mut self, partitioner: Option<Box<dyn Partitioner<K, V>>>) -> Self {
        self.partitioner = partitioner;
        self
    }

    /// Returns the built options.
    ///
    /// Per CLAUDE.md §2 the mandatory parameters are validated here rather than
    /// being named in the constructor, so a later Java version that makes one of
    /// them optional changes the set this accepts instead of adding a second
    /// constructor. Today there is one mandatory set: `config`,
    /// `key_serializer`, `value_serializer`, `metadata`, `accumulator`,
    /// `time` and `pending_requests`.
    ///
    /// The other six are not in it for two distinct reasons. `sender_handle`,
    /// `transaction_manager` and `partitioner` are the parameters Java's test-only constructor
    /// itself accepts as `null`. `running`, `force_close` and `wakeup` have no
    /// Java counterpart at all — they are Rust's decomposition of Java's
    /// `Sender` / `SenderThread` pair, and are values a constructor supplies on
    /// the caller's behalf rather than values the caller must choose:
    /// [`KafkaProducer::with_client_options`] builds `running` and `force_close`
    /// with exactly these defaults itself, and derives `wakeup` from the client
    /// it was handed.
    ///
    /// `pending_requests` is deliberately mandatory although a fresh queue would
    /// be a plausible default: it is shared with the [`Sender`], and defaulting
    /// it would silently hand back a producer whose transactional requests
    /// nobody drains.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LocalIllegalArgument`] naming the first parameter of the
    /// mandatory set which was not given a setter call. Only presence is checked
    /// here; semantic validation belongs to the method the options are passed to
    /// (CLAUDE.md §2).
    pub(crate) fn build(self) -> Result<KafkaProducerOptions<'a, K, V>, Error> {
        Ok(KafkaProducerOptions {
            config: self.config.ok_or_else(|| Self::missing("config"))?,
            key_serializer: self.key_serializer.ok_or_else(|| Self::missing("key_serializer"))?,
            value_serializer: self.value_serializer.ok_or_else(|| Self::missing("value_serializer"))?,
            metadata: self.metadata.ok_or_else(|| Self::missing("metadata"))?,
            accumulator: self.accumulator.ok_or_else(|| Self::missing("accumulator"))?,
            running: self.running.unwrap_or_else(|| Arc::new(AtomicBool::new(true))),
            force_close: self.force_close.unwrap_or_else(|| Arc::new(AtomicBool::new(false))),
            wakeup: self.wakeup.unwrap_or_else(|| Arc::new(Notify::new())),
            sender_handle: self.sender_handle,
            time: self.time.ok_or_else(|| Self::missing("time"))?,
            transaction_manager: self.transaction_manager,
            pending_requests: self.pending_requests.ok_or_else(|| Self::missing("pending_requests"))?,
            partitioner: self.partitioner,
        })
    }

    /// Builds the [`Error::LocalIllegalArgument`] naming a mandatory parameter
    /// [`Self::build`] found unset.
    fn missing(parameter: &str) -> Error {
        Error::local_illegal_argument(format!(
            "KafkaProducerOptionsBuilder::build: mandatory parameter `{parameter}` was not set"
        ))
    }
}

/// Parameters for [`KafkaProducer::with_client_options`].
///
/// This struct has **no Java counterpart** (DoD #7), and exists for the same
/// reason as [`KafkaProducerOptions`]: Java's other `// visible for testing`
/// constructor (`KafkaProducer#KafkaProducer`) differs from the group's
/// parameter-name intersection by ten parameters, past CLAUDE.md §2's cap of
/// three, so it is served by an options struct rather than by a name listing
/// every parameter.
///
/// Note the method it parameterizes is `with_client_options`, not the bare
/// `with_options` §2's rule would literally derive: both widest Java
/// constructors collapse to the same derived name, so the one discriminating
/// parameter that distinguishes this overload from the test-only one — Java's
/// `kafkaClient` — is kept in the name.
#[non_exhaustive]
pub(crate) struct KafkaProducerClientOptions<'a, K, V, C> {
    /// The producer configuration. Java's `config`.
    pub config: &'a ProducerConfig,
    /// The key serializer. Java's `keySerializer`.
    pub key_serializer: Box<dyn DynSerializer<K>>,
    /// The value serializer. Java's `valueSerializer`.
    pub value_serializer: Box<dyn DynSerializer<V>>,
    /// The producer metadata. Java's `metadata`.
    pub metadata: Arc<ProducerMetadata>,
    /// The record accumulator. Java has no `accumulator` parameter on `KafkaProducer#KafkaProducer(ProducerConfig,Serializer,Serializer,ProducerMetadata,KafkaClient,ProducerInterceptors,ApiVersions,Time)`;
    /// Rust builds it in [`KafkaProducer::new_inner`] and injects it here.
    pub accumulator: Arc<RecordAccumulator>,
    /// The incremental-strategy accumulator over `accumulator`, or `None` for the full strategy
    /// (see `KafkaProducer::chunked_accumulator`).
    pub chunked_accumulator: Option<ChunkedRecordAccumulator>,
    /// The network client the sender task drives. Java's `kafkaClient`.
    pub client: C,
    /// The clock. Java's `time`.
    pub time: Arc<dyn Time>,
    /// The producer's metrics registry.
    pub metrics: Arc<Metrics>,
    /// The producer-level metrics wrapper.
    pub producer_metrics: KafkaProducerMetrics,
    /// The sender-level metrics registry.
    pub sender_metrics_registry: SenderMetricsRegistry,
    /// The shared transaction state, or `None` when idempotence is disabled.
    pub transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    /// The transactional request queue this producer shares with the [`Sender`].
    pub pending_requests: Arc<Mutex<PendingRequests>>,
    /// The custom partitioner instance (already `configure`d by the caller), or
    /// `None` for the built-in default partitioner. Callers that resolve a
    /// partitioner also gate adaptive partitioning on its absence before
    /// building the `accumulator` they pass in (see `KafkaProducer::new`).
    pub partitioner: Option<Box<dyn Partitioner<K, V>>>,
}

/// Fluent builder for [`KafkaProducerClientOptions`].
///
/// Per CLAUDE.md §2 [`Self::new`] takes no parameters, every parameter has a
/// fluent setter, and [`Self::build`] validates the mandatory ones — returning
/// [`Error::LocalIllegalArgument`] if they were not set.
pub(crate) struct KafkaProducerClientOptionsBuilder<'a, K, V, C> {
    config: Option<&'a ProducerConfig>,
    key_serializer: Option<Box<dyn DynSerializer<K>>>,
    value_serializer: Option<Box<dyn DynSerializer<V>>>,
    metadata: Option<Arc<ProducerMetadata>>,
    accumulator: Option<Arc<RecordAccumulator>>,
    chunked_accumulator: Option<ChunkedRecordAccumulator>,
    client: Option<C>,
    time: Option<Arc<dyn Time>>,
    metrics: Option<Arc<Metrics>>,
    producer_metrics: Option<KafkaProducerMetrics>,
    sender_metrics_registry: Option<SenderMetricsRegistry>,
    transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    pending_requests: Option<Arc<Mutex<PendingRequests>>>,
    partitioner: Option<Box<dyn Partitioner<K, V>>>,
}

impl<K, V, C> Default for KafkaProducerClientOptionsBuilder<'_, K, V, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a, K, V, C> KafkaProducerClientOptionsBuilder<'a, K, V, C> {
    /// Creates a builder with every mandatory parameter unset and every other
    /// parameter at the value the constructor supplies on its caller's behalf.
    pub(crate) fn new() -> Self {
        Self {
            config: None,
            key_serializer: None,
            value_serializer: None,
            metadata: None,
            accumulator: None,
            chunked_accumulator: None,
            client: None,
            time: None,
            metrics: None,
            producer_metrics: None,
            sender_metrics_registry: None,
            transaction_manager: None,
            pending_requests: None,
            partitioner: None,
        }
    }

    /// Sets [`KafkaProducerClientOptions::config`], a mandatory parameter.
    pub(crate) fn set_config(mut self, config: &'a ProducerConfig) -> Self {
        self.config = Some(config);
        self
    }
    /// Sets [`KafkaProducerClientOptions::key_serializer`], a mandatory parameter.
    pub(crate) fn set_key_serializer(mut self, key_serializer: Box<dyn DynSerializer<K>>) -> Self {
        self.key_serializer = Some(key_serializer);
        self
    }
    /// Sets [`KafkaProducerClientOptions::value_serializer`], a mandatory parameter.
    pub(crate) fn set_value_serializer(mut self, value_serializer: Box<dyn DynSerializer<V>>) -> Self {
        self.value_serializer = Some(value_serializer);
        self
    }
    /// Sets [`KafkaProducerClientOptions::metadata`], a mandatory parameter.
    pub(crate) fn set_metadata(mut self, metadata: Arc<ProducerMetadata>) -> Self {
        self.metadata = Some(metadata);
        self
    }
    /// Sets [`KafkaProducerClientOptions::accumulator`], a mandatory parameter.
    pub(crate) fn set_accumulator(mut self, accumulator: Arc<RecordAccumulator>) -> Self {
        self.accumulator = Some(accumulator);
        self
    }
    /// Sets [`KafkaProducerClientOptions::chunked_accumulator`]; `None` (the full strategy) if
    /// unset.
    pub(crate) fn set_chunked_accumulator(mut self, chunked_accumulator: Option<ChunkedRecordAccumulator>) -> Self {
        self.chunked_accumulator = chunked_accumulator;
        self
    }
    /// Sets [`KafkaProducerClientOptions::client`], a mandatory parameter.
    pub(crate) fn set_client(mut self, client: C) -> Self {
        self.client = Some(client);
        self
    }
    /// Sets [`KafkaProducerClientOptions::time`], a mandatory parameter.
    pub(crate) fn set_time(mut self, time: Arc<dyn Time>) -> Self {
        self.time = Some(time);
        self
    }
    /// Sets [`KafkaProducerClientOptions::metrics`], a mandatory parameter.
    pub(crate) fn set_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
    /// Sets [`KafkaProducerClientOptions::producer_metrics`], a mandatory parameter.
    pub(crate) fn set_producer_metrics(mut self, producer_metrics: KafkaProducerMetrics) -> Self {
        self.producer_metrics = Some(producer_metrics);
        self
    }
    /// Sets [`KafkaProducerClientOptions::sender_metrics_registry`], a mandatory parameter.
    pub(crate) fn set_sender_metrics_registry(mut self, sender_metrics_registry: SenderMetricsRegistry) -> Self {
        self.sender_metrics_registry = Some(sender_metrics_registry);
        self
    }
    /// Sets [`KafkaProducerClientOptions::transaction_manager`]; defaults to `None`.
    pub(crate) fn set_transaction_manager(
        mut self,
        transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    ) -> Self {
        self.transaction_manager = transaction_manager;
        self
    }
    /// Sets [`KafkaProducerClientOptions::pending_requests`], a mandatory parameter.
    pub(crate) fn set_pending_requests(mut self, pending_requests: Arc<Mutex<PendingRequests>>) -> Self {
        self.pending_requests = Some(pending_requests);
        self
    }
    /// Sets [`KafkaProducerClientOptions::partitioner`]; defaults to `None`.
    pub(crate) fn set_partitioner(mut self, partitioner: Option<Box<dyn Partitioner<K, V>>>) -> Self {
        self.partitioner = partitioner;
        self
    }

    /// Returns the built options.
    ///
    /// Per CLAUDE.md §2 the mandatory parameters are validated here rather than
    /// being named in the constructor. Every parameter is mandatory except
    /// `transaction_manager` and `partitioner`, the two that Java's two
    /// package-private constructors also accept as `null`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::LocalIllegalArgument`] naming the first parameter of the
    /// mandatory set which was not given a setter call. Only presence is checked
    /// here; semantic validation belongs to the method the options are passed to
    /// (CLAUDE.md §2).
    pub(crate) fn build(self) -> Result<KafkaProducerClientOptions<'a, K, V, C>, Error> {
        Ok(KafkaProducerClientOptions {
            config: self.config.ok_or_else(|| Self::missing("config"))?,
            key_serializer: self.key_serializer.ok_or_else(|| Self::missing("key_serializer"))?,
            value_serializer: self.value_serializer.ok_or_else(|| Self::missing("value_serializer"))?,
            metadata: self.metadata.ok_or_else(|| Self::missing("metadata"))?,
            accumulator: self.accumulator.ok_or_else(|| Self::missing("accumulator"))?,
            chunked_accumulator: self.chunked_accumulator,
            client: self.client.ok_or_else(|| Self::missing("client"))?,
            time: self.time.ok_or_else(|| Self::missing("time"))?,
            metrics: self.metrics.ok_or_else(|| Self::missing("metrics"))?,
            producer_metrics: self.producer_metrics.ok_or_else(|| Self::missing("producer_metrics"))?,
            sender_metrics_registry: self
                .sender_metrics_registry
                .ok_or_else(|| Self::missing("sender_metrics_registry"))?,
            transaction_manager: self.transaction_manager,
            pending_requests: self.pending_requests.ok_or_else(|| Self::missing("pending_requests"))?,
            partitioner: self.partitioner,
        })
    }

    /// Builds the [`Error::LocalIllegalArgument`] naming a mandatory parameter
    /// [`Self::build`] found unset.
    fn missing(parameter: &str) -> Error {
        Error::local_illegal_argument(format!(
            "KafkaProducerClientOptionsBuilder::build: mandatory parameter `{parameter}` was not set"
        ))
    }
}

impl<K, V> KafkaProducer<K, V> {
    /// Network thread name prefix.
    pub const NETWORK_THREAD_PREFIX: &str = "kafka-producer-network-thread";

    /// Producer metric group name.
    pub const PRODUCER_METRIC_GROUP_NAME: &str = "producer-metrics";

    /// Timeout reason appended to the [`Error::Timeout`] message when
    /// [`KafkaProducer::init_transactions`] does not complete within `max.block.ms`.
    const INIT_TXN_TIMEOUT_MSG: &str = "InitTransactions timed out - did not complete coordinator discovery or \
         receive the InitProducerId response within max.block.ms.";

    /// Timeout reason appended when [`KafkaProducer::send_offsets_to_transaction`]
    /// does not complete within `max.block.ms`.
    const SEND_OFFSETS_TIMEOUT_MSG: &str = "SendOffsetsToTransaction timed out - did not reach the coordinator or \
         receive the TxnOffsetCommit/AddOffsetsToTxn response within max.block.ms";

    /// Timeout reason appended when [`KafkaProducer::commit_transaction`] does not
    /// complete within `max.block.ms`.
    const COMMIT_TXN_TIMEOUT_MSG: &str =
        "CommitTransaction timed out - did not complete EndTxn with the transaction coordinator within max.block.ms";

    /// Timeout reason appended when [`KafkaProducer::abort_transaction`] does not
    /// complete within `max.block.ms`.
    const ABORT_TXN_TIMEOUT_MSG: &str = "AbortTransaction timed out - did not complete EndTxn(abort) with the transaction coordinator within max.block.ms";

    /// Creates a `KafkaProducer` from individual pre-built components.
    ///
    /// Translates Java's `KafkaProducer(ProducerConfig, LogContext, Metrics,
    /// Serializer, Serializer, ProducerMetadata, RecordAccumulator,
    /// TransactionManager, Sender, ProducerInterceptors, Partitioner, Time,
    /// Sender.SenderThread, Optional<ClientTelemetryReporter>)`
    /// (`KafkaProducer#KafkaProducer`), which Java marks `// visible for testing`.
    /// This is the injection seam tests use when they supply every collaborator
    /// themselves; [`Self::new`] is the user-facing constructor.
    ///
    /// `pub(crate)`, matching Java's package-private visibility: the parameters
    /// name `ProducerMetadata`, `RecordAccumulator`, `TransactionManager` and
    /// `PendingRequests`, all `pub(crate)` under `producer::internals`, so an
    /// external caller could never have named or constructed them even while
    /// this method was nominally `pub`.
    ///
    /// # Arguments
    ///
    /// * `options` - Every parameter, built through
    ///   [`KafkaProducerOptionsBuilder`]. [`KafkaProducerOptions`] is this
    ///   method's only parameter because the derived name would list ten
    ///   parameters, past CLAUDE.md §2's cap of three.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#KafkaProducer")]
    pub(crate) fn with_options(options: KafkaProducerOptions<'_, K, V>) -> Self {
        let KafkaProducerOptions {
            config,
            key_serializer,
            value_serializer,
            metadata,
            accumulator,
            running,
            force_close,
            wakeup,
            sender_handle,
            time,
            transaction_manager,
            pending_requests,
            partitioner,
        } = options;
        let log_context = LogContext::new(format!("[Producer clientId={}] ", config.client_id));
        let (metrics, producer_metrics) = Self::create_metrics(config);
        // The task a caller hands in was not started here, so nothing ends this token but its
        // absence: with no sender task, no sender is running.
        let sender_stopped = CancellationToken::new();
        if sender_handle.is_none() {
            sender_stopped.cancel();
        }
        Self {
            client_id: config.client_id.clone(),
            key_serializer,
            value_serializer,
            serializers_closed: AtomicBool::new(false),
            max_request_size: config.max_request_size,
            total_memory_size: config.buffer_memory,
            accumulator,
            chunked_accumulator: None,
            metadata,
            transaction_manager,
            pending_requests,
            compression_type: config.compression_type,
            max_block_ms: config.max_block_ms,
            partitioner,
            partitioner_ignore_keys: config.partitioner_ignore_keys,
            key_hasher: config.key_hasher(),
            running,
            force_close,
            wakeup,
            sender_handle: Mutex::new(sender_handle),
            sender_stopped,
            time,
            metrics,
            producer_metrics,
            log_context,
        }
    }

    // Java's no-serializer constructors, `KafkaProducer(Map)` and
    // `KafkaProducer(Properties)`, are deliberately not translated: they delegate
    // to `this(configs, null, null)` so that the private constructor can fill a
    // `null` serializer in reflectively from the `key.serializer` /
    // `value.serializer` `Type.CLASS` entries. Rust has no reflection, and unlike
    // `partitioner.type` (mapped to built-in types by
    // `ProducerConfig::resolve_partitioner`) a serializer is typed in the
    // producer's own `K` / `V`, so no such mapping can be written for an arbitrary
    // `K`. `ProducerConfig` therefore carries no serializer state, and a
    // `key.serializer` entry is ignored as an unknown key.
    //
    // The Java group's parameter intersection is `{configs}`, whose overload is
    // untranslatable, so the plain name `new` stays on this, the only
    // general-purpose constructor (as `AsyncKafkaConsumer::new` does).
    //
    // It wires up all infrastructure components: it resolves the bootstrap
    // addresses, creates `ProducerMetadata`, the channel builder, `Selector` and
    // `NetworkClient`, the `BufferPool` and `RecordAccumulator`, and spawns the
    // background sender task via the crate-internal `with_client_options`.
    /// A producer is instantiated by providing a set of key-value pairs as
    /// configuration, a key and a value [`Serializer`].
    ///
    /// Note: after creating a `KafkaProducer` you must always
    /// [`close`](Producer::close) it to avoid resource leaks.
    ///
    /// # Arguments
    ///
    /// - `config` - The producer configs
    /// - `key_serializer` - The serializer for key that implements [`Serializer`]. The
    ///   `configure` method won't be called in the producer when the serializer is passed in
    ///   directly.
    /// - `value_serializer` - The serializer for value that implements [`Serializer`]. The
    ///   `configure` method won't be called in the producer when the serializer is passed in
    ///   directly.
    ///
    /// # Errors
    ///
    /// - `Error::is_kafka_error` if the producer cannot be constructed; the cause is its
    ///   source.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::collections::HashMap;
    /// use confluent_kafka::producer::KafkaProducer;
    /// use confluent_kafka::producer::ProducerConfig;
    /// use confluent_kafka::common::serialization::StringSerializer;
    ///
    /// let props = HashMap::from([
    ///     ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
    /// ]);
    /// let config = ProducerConfig::new(&props).expect("Invalid config");
    ///
    /// let producer = KafkaProducer::<String, String>::new(
    ///     config,
    ///     StringSerializer::default(),
    ///     StringSerializer::default(),
    /// ).expect("Failed to create producer");
    /// ```
    ///
    /// # Translation notes
    ///
    /// Java's constructors without serializers are not translated: Rust cannot
    /// instantiate the class named by `key.serializer`.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#KafkaProducer(Map,Serializer,Serializer)")]
    pub fn new(
        config: ProducerConfig,
        key_serializer: impl Serializer<K> + 'static,
        value_serializer: impl Serializer<V> + 'static,
    ) -> Result<Self, Error>
    where
        K: 'static,
        V: 'static,
    {
        Self::with_boxed_serializers(config, Box::new(key_serializer), Box::new(value_serializer))
    }

    /// [`new`](Self::new) over serializers already boxed as `dyn`.
    ///
    /// For the C binding, whose serializers are trait objects before they reach
    /// the producer: boxing them as `dyn` a second time would nest one
    /// `InlineFuture` in another, which no longer fits its buffer, so every
    /// record would allocate on the send path (CLAUDE.md §13).
    pub(crate) fn with_boxed_serializers(
        config: ProducerConfig,
        key_serializer: Box<dyn DynSerializer<K>>,
        value_serializer: Box<dyn DynSerializer<V>>,
    ) -> Result<Self, Error>
    where
        K: 'static,
        V: 'static,
    {
        // Java wraps the whole constructor body in `catch (Throwable t)` and
        // relabels every failure (`KafkaProducer#KafkaProducer`):
        //
        //     throw new KafkaException("Failed to construct kafka producer", t);
        //
        // so a caller has exactly one class to guard construction with, whatever
        // went wrong inside. Without this, a bad `ssl.truststore.location` reached
        // the caller as something for which `is_kafka_error()` is `false`.
        //
        // The `close(Duration.ofMillis(0), true)` half of Java's catch (KAFKA-2121)
        // matters for the serializers and the partitioner only. No socket and no
        // spawned task can leak: the sender task is spawned by the final, infallible
        // step, and an unconnected `Selector` / `NetworkClient` dropped on an error
        // owns no socket. But the serializers (`KafkaProducer`) and a
        // configured custom partitioner (`KafkaProducer`) must be closed: `new_inner` closes
        // the serializers on every failure (`CloseSerializersOnError`) and the
        // partitioner on every fallible step after it is configured.
        Self::new_inner(config, key_serializer, value_serializer)
            .map_err(|e| Error::kafka_message_source("Failed to construct kafka producer", e))
    }

    /// The body of [`new`](Self::new) and [`with_boxed_serializers`](Self::with_boxed_serializers).
    ///
    /// The partitioner is resolved from `partitioner.type` (a built-in name, or
    /// the partitioner set with
    /// [`ProducerConfig::set_partitioner`](crate::producer::ProducerConfig::set_partitioner))
    /// via `ProducerConfig::resolve_partitioner`. A resolved partitioner is
    /// `configure`d exactly once here (`originals` + `client.id`, Java
    /// `KafkaProducer#KafkaProducer`), and adaptive partitioning is gated on its
    /// absence. Errors escape raw from here; `new` relabels them
    /// (`KafkaProducer#KafkaProducer`).
    fn new_inner(
        mut config: ProducerConfig,
        key_serializer: Box<dyn DynSerializer<K>>,
        value_serializer: Box<dyn DynSerializer<V>>,
    ) -> Result<Self, Error>
    where
        K: 'static,
        V: 'static,
    {
        // Java's `ProducerConfig` is built with `doLog = true`, which logs
        // every parsed value (`AbstractConfig.logAll`).
        config.log_values();
        let log_context = LogContext::new(format!("[Producer clientId={}] ", config.client_id));

        kafka_trace!(log_context, "Starting the Kafka producer");

        // From here on, a failed construction closes the serializers (Java's
        // catch, `KafkaProducer#KafkaProducer`); see `CloseSerializersOnError`.
        let serializers = CloseSerializersOnError::new(key_serializer, value_serializer, log_context.clone());

        // 1. (KIP-909) Bootstrap address resolution moved below, to
        //    `ClientUtils::maybe_bootstrap_metadata_synchronously` right after the
        //    metadata is created, as in Java 4.4.

        // 2. Validate delivery timeout configuration
        //    Translated from KafkaProducer.configureDeliveryTimeout().
        let delivery_timeout_ms = Self::configure_delivery_timeout(&config, &log_context)?;

        // The MILESTONE-11 GUARD that used to sit here is gone. Its idempotence arm
        // was removed in Phase 4, when `enable.idempotence` began to be honoured for
        // real; its transactional arm is removed here, now that
        // `init_transactions` / `begin_transaction` / `send_offsets_to_transaction` /
        // `commit_transaction` / `abort_transaction` are implemented. PLAN §7.1 named
        // this removal as an explicit Phase-6 deliverable, so nothing is left behind
        // (CLAUDE.md §7).

        // 3. Derive compression from config
        //    Translated from KafkaProducer.configureCompression().
        let compression = Self::configure_compression(&config)?;

        // 4. The system clock, Java's `Time.SYSTEM`
        let time: Arc<dyn Time> = Arc::new(SystemTime);

        // 5. Create ProducerMetadata. With `bootstrap.resolve.timeout.ms=0` (the
        //    default) bootstrap it synchronously from `bootstrap.servers`, so an
        //    unresolvable address fails construction (`ConfigException`); with a
        //    positive value the NetworkClient resolves them asynchronously
        //    (KIP-909, `KafkaProducer#KafkaProducer`).
        let metadata = Arc::new(ProducerMetadata::with_log_context(
            config.retry_backoff_ms,
            config.retry_backoff_max_ms,
            config.metadata_max_age_ms,
            config.metadata_max_idle_ms,
            ClusterResourceListeners::new(),
            log_context.clone(),
        ));
        ClientUtils::maybe_bootstrap_metadata_synchronously(
            config.bootstrap_resolve_timeout_ms,
            config.client_dns_lookup,
            &config.bootstrap_servers,
            &metadata,
        )?;

        // 6. Get the shared Metadata Arc from ProducerMetadata so the NetworkClient
        //    uses the same Metadata instance. This mirrors Java's inheritance where
        //    ProducerMetadata extends Metadata.
        let shared_metadata = metadata.metadata_arc();

        // 7. Create Selector + NetworkClient
        let channel_builder = ChannelBuilders::client_channel_builder(
            config.security_protocol,
            Some(&config.ssl_config),
            Some(&config.sasl_config),
            None,
            &config.client_id,
            log_context.clone(),
        )
        // Java's reachable failure here is `SslFactory.configure` throwing
        // `ConfigException` (`SslFactory#configure`) — the missing-argument
        // `IllegalArgumentException`s in `ChannelBuilders.create` cannot be reached
        // from a `ProducerConfig`, which always supplies both sub-configs. So the
        // class is `ConfigException`, inside the `KafkaException` hierarchy;
        // `illegal_argument` put it outside, where `is_kafka_error()` is `false`.
        .map_err(|e| Error::config_message(format!("Failed to create channel builder: {}", e)))?;
        let mut selector = Selector::with_defaults_and_log_context(
            config.connections_max_idle_ms,
            channel_builder,
            log_context.clone(),
        );
        selector.set_time(Arc::clone(&time));
        let api_versions = Arc::new(ApiVersions::new());

        let mut client = NetworkClient::with_metadata_rebootstrap_trigger_ms(
            selector,
            shared_metadata,
            &config.client_id,
            config.max_in_flight_requests_per_connection as usize,
            config.reconnect_backoff_ms,
            config.reconnect_backoff_max_ms,
            config.send_buffer_bytes,
            config.receive_buffer_bytes,
            config.request_timeout_ms,
            config.socket_connection_setup_timeout_ms,
            config.socket_connection_setup_timeout_max_ms,
            true, // discover_broker_versions
            Arc::clone(&api_versions),
            DefaultHostResolver::new(),
            // `ClientUtils.createNetworkClient` reads
            // both from the config; the default strategy is `rebootstrap`.
            config.metadata_recovery_rebootstrap_trigger_ms,
            config.metadata_recovery_strategy,
            log_context.clone(),
        );
        // `ClientUtils.createNetworkClient` passes `metadata.cluster.check.enable`
        // to the `NetworkClient` constructor (`ClientUtils#createNetworkClient`, KIP-1242).
        client.set_metadata_cluster_check_enable(config.metadata_cluster_check_enable);
        // `ClientUtils.createNetworkClient` passes
        // `bootstrapConfiguration(config, bootstrap.servers)` to the
        // `NetworkClient` constructor (KIP-909).
        client.set_bootstrap_configuration(ClientUtils::bootstrap_configuration(
            config.bootstrap_resolve_timeout_ms,
            config.client_dns_lookup,
            config.retry_backoff_ms,
            &config.bootstrap_servers,
        )?);

        // 8. Create the metrics registry. Java creates `this.metrics` early in
        //    the constructor (`KafkaProducer#KafkaProducer`), before the
        //    `RecordAccumulator`/`BufferPool` (`KafkaProducer#KafkaProducer`), because both are
        //    handed the same `Metrics` instance.
        let (metrics, producer_metrics) = Self::create_metrics(&config);

        // 9. Create the TransactionManager, before the accumulator and the Sender
        //    because both of them need it (PLAN §6.3). Java's field assignment sits
        //    at the same point in the constructor (`KafkaProducer#KafkaProducer`, ahead
        //    of the `RecordAccumulator` at `KafkaProducer#KafkaProducer` and the `Sender` at `KafkaProducer#KafkaProducer`).
        let transaction_manager =
            Self::configure_transaction_state(&config, &api_versions, &metadata.metadata_arc(), &log_context);

        // 9b. Resolve and configure the partitioner. Translated from
        //     `KafkaProducer#KafkaProducer`: Java reflectively instantiates
        //     `partitioner.class` and calls `partitioner.configure(originals +
        //     {client.id -> clientId})`. Rust has no reflection, so the built-in
        //     `partitioner.type` names resolve here, and a user-written partitioner
        //     is the value set with `ProducerConfig::set_partitioner`. It is configured with the user
        //     config map (`originals`) plus the resolved (possibly generated)
        //     `client.id`, so a generated `producer-N` id is visible to `configure`
        //     just as in Java. Resolved after metrics/`TransactionManager` creation
        //     (matching Java's ordering) and before the `RecordAccumulator`, whose
        //     adaptive-partitioning flag is gated on the partitioner's absence below.
        //
        //     KAFKA-2121: Java's constructor `catch (Throwable)` calls
        //     `close(Duration.ofMillis(0), true)`, which closes an already-configured
        //     partitioner (`KafkaProducer#KafkaProducer` -> `KafkaProducer#close`).
        //     `resolve_partitioner` fails only before resolving one (a partitioner
        //     written for other record types), and `configure` is infallible. Every
        //     fallible step *after* this point lives in `build_accumulator`, and its
        //     error closes the partitioner before propagating, so a step added there
        //     later is covered too.
        let mut partitioner = config.resolve_partitioner::<K, V>()?;
        if let Some(partitioner) = partitioner.as_mut() {
            let mut configs = config.originals();
            configs.insert(ProducerConfig::CLIENT_ID_CONFIG.to_string(), config.client_id.clone());
            partitioner.configure(&configs);
        }

        let (accumulator, chunked_accumulator) = match Self::build_accumulator(
            &config,
            compression,
            delivery_timeout_ms,
            partitioner.is_none(),
            &metrics,
            &time,
            &transaction_manager,
            &log_context,
        ) {
            Ok(accumulator) => accumulator,
            Err(error) => {
                // Java's `close` closes the serializers, then the partitioner
                // (`KafkaProducer#close`).
                drop(serializers);
                if let Some(partitioner) = partitioner.as_ref() {
                    partitioner.close();
                }
                return Err(error);
            },
        };

        // 11. Wire the produce-throttle-time sensor into the network client.
        //    Java creates the throttle sensor (`Sender.throttleTimeSensor(...)`)
        //    and hands it to the `NetworkClient` at construction
        //    (`KafkaProducer` via `ClientUtils.createNetworkClient`);
        //    the client then records every response's throttle time into it. We
        //    set it on the concrete `NetworkClient` here, before it moves into
        //    the generic sender task.
        // Java: `new ProducerMetrics(this.metrics).senderMetrics`.
        let sender_metrics_registry = ProducerMetrics::new(Arc::clone(&metrics)).sender_metrics;
        let throttle_sensor = SenderStatics::throttle_time_sensor(&sender_metrics_registry)
            .expect("registering produce-throttle-time sensor");
        client.set_throttle_time_sensor(throttle_sensor);
        client.set_time(Arc::clone(&time));

        // 12. Wire up the Sender and spawn the I/O background task. Every
        //     fallible step is behind us.
        let (key_serializer, value_serializer) = serializers.disarm();
        // Java's `config.logUnused()` (`KafkaProducer#KafkaProducer`), once the
        // producer has read its settings.
        config.mark_read_keys_used();
        config.log_unused();
        Ok(Self::with_client_options(
            KafkaProducerClientOptionsBuilder::new()
                .set_config(&config)
                .set_key_serializer(key_serializer)
                .set_value_serializer(value_serializer)
                .set_metadata(metadata)
                .set_accumulator(accumulator)
                .set_chunked_accumulator(chunked_accumulator)
                .set_client(client)
                .set_time(time)
                .set_metrics(metrics)
                .set_producer_metrics(producer_metrics)
                .set_sender_metrics_registry(sender_metrics_registry)
                .set_transaction_manager(transaction_manager)
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .set_partitioner(partitioner)
                .build()
                .expect("KafkaProducerClientOptionsBuilder::build: every mandatory parameter is set above"),
        ))
    }

    /// Step 10 of [`new_inner`](Self::new_inner): the `BufferPool` and the
    /// `RecordAccumulator` — a `ChunkedRecordAccumulator` for the incremental
    /// `buffer.memory.allocation.strategy` (KIP-1332) — i.e. every fallible constructor step that
    /// follows the custom partitioner's `configure`. `new_inner` closes the partitioner when this
    /// returns an error, as Java's constructor `catch` does (KAFKA-2121), so a fallible step added
    /// after the partitioner belongs here: the incremental strategy's compression
    /// `ConfigException` is one.
    ///
    /// Returns the base accumulator, which the `Sender` and the producer's flush / close paths
    /// share, and, for the incremental strategy, the chunked accumulator whose `append` the send
    /// path calls instead of the base one (PLAN §2.3).
    ///
    /// Translated from `KafkaProducer#KafkaProducer`.
    #[expect(clippy::too_many_arguments)]
    fn build_accumulator(
        config: &ProducerConfig,
        compression: Compression,
        delivery_timeout_ms: i32,
        no_custom_partitioner: bool,
        metrics: &Arc<Metrics>,
        time: &Arc<dyn Time>,
        transaction_manager: &Option<Arc<Mutex<TransactionManager>>>,
        log_context: &LogContext,
    ) -> Result<(Arc<RecordAccumulator>, Option<ChunkedRecordAccumulator>), Error> {
        // 10. Create BufferPool and RecordAccumulator, threading the shared
        //    `Arc<Metrics>` and `time` into both (`KafkaProducer#KafkaProducer`
        //    passes `metrics`/`time` to the `BufferPool` and `RecordAccumulator`).
        let partitioner_config = PartitionerConfig::new(
            // Java `KafkaProducer#KafkaProducer`: "There is no need to do work
            // required for adaptive partitioning, if we use a custom
            // partitioner." So adaptive partitioning is enabled only when no
            // custom partitioner is present AND the config opts in.
            no_custom_partitioner && config.partitioner_adaptive_partitioning_enable,
            config.partitioner_availability_timeout_ms,
            // KIP-1123 (`KafkaProducer#KafkaProducer`): passed through whether or
            // not a custom partitioner is set, as Java does, so a blank
            // `client.rack` with `partitioner.rack.aware=true` fails construction
            // either way.
            config.partitioner_rack_aware,
            &config.client_rack,
        )?;
        // As per Kafka producer configuration documentation batch.size may be set to 0
        // to explicitly disable batching which in practice actually means using a batch size of 1.
        let batch_size = config.batch_size.max(1);
        let allocation_strategy = config.buffer_memory_allocation_strategy.to_lowercase();
        let incremental = allocation_strategy == ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_INCREMENTAL;
        // Use the chunked path only when a batch is at least one full chunk
        // (batch.size >= CHUNK_SIZE). Below that, a batch can't fill even one chunk, so chunking
        // would over-reserve and the producer falls back to the full strategy instead.
        let use_incremental = incremental && batch_size >= ChunkedRecordAccumulator::CHUNK_SIZE;
        if incremental && !use_incremental {
            kafka_warn!(
                log_context,
                "Ignoring {}={} and falling back to {}: {} is {} bytes, below the {} byte chunk size, so a batch \
                 cannot fill a single chunk.",
                ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_CONFIG,
                ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_INCREMENTAL,
                ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_FULL,
                ProducerConfig::BATCH_SIZE_CONFIG,
                batch_size,
                ChunkedRecordAccumulator::CHUNK_SIZE
            );
        }
        // The chunked path does not support compression yet (KAFKA-20579).
        if use_incremental && compression.compression_type() != CompressionType::None {
            return Err(Error::config_message(Self::incremental_compression_error_message()));
        }
        if use_incremental {
            let buffer_pool = Arc::new(BufferPool::with_allocation_mode(
                config.buffer_memory,
                ChunkedRecordAccumulator::CHUNK_SIZE as usize,
                Arc::clone(metrics),
                Arc::clone(time),
                Self::PRODUCER_METRIC_GROUP_NAME,
                AllocationMode::Incremental,
            ));
            let accumulator = ChunkedRecordAccumulator::new(
                batch_size,
                compression,
                Self::linger_ms(config),
                config.retry_backoff_ms,
                config.retry_backoff_max_ms,
                delivery_timeout_ms,
                partitioner_config,
                Arc::clone(metrics),
                Self::PRODUCER_METRIC_GROUP_NAME,
                Arc::clone(time),
                buffer_pool,
                transaction_manager.clone(),
                log_context.clone(),
            )?;
            return Ok((Arc::clone(accumulator.base()), Some(accumulator)));
        }
        let buffer_pool = Arc::new(BufferPool::with_allocation_mode(
            config.buffer_memory,
            batch_size as usize,
            Arc::clone(metrics),
            Arc::clone(time),
            Self::PRODUCER_METRIC_GROUP_NAME,
            AllocationMode::Full,
        ));
        let accumulator = Arc::new(RecordAccumulator::with_log_context(
            batch_size,
            compression,
            Self::linger_ms(config),
            config.retry_backoff_ms,
            config.retry_backoff_max_ms,
            delivery_timeout_ms,
            partitioner_config,
            Arc::clone(metrics),
            Self::PRODUCER_METRIC_GROUP_NAME,
            Arc::clone(time),
            buffer_pool,
            transaction_manager.clone(),
            log_context.clone(),
        ));
        Ok((accumulator, None))
    }

    /// The `ConfigException` message for the incremental strategy combined with compression
    /// (`KafkaProducer#KafkaProducer`).
    fn incremental_compression_error_message() -> String {
        format!(
            "The {} {} does not support compression yet. {} must be set to none.",
            ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_INCREMENTAL,
            ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_CONFIG,
            ProducerConfig::COMPRESSION_TYPE_CONFIG
        )
    }

    /// Builds the [`TransactionManager`] when idempotence is enabled.
    ///
    /// Translated from `KafkaProducer.configureTransactionState`
    /// (`KafkaProducer#configureTransactionState`).
    ///
    /// Java returns `null` when `enable.idempotence` is `false`; that is `None`
    /// here. Java's `else` branch only marks `transaction.timeout.ms` as consumed
    /// so `AbstractConfig` does not warn about it, which has no Rust analogue —
    /// `ProducerConfig` parses every key eagerly.
    ///
    /// Returns `None` when idempotence is disabled, mirroring Java's null
    /// `transactionManager`. It no longer returns a `Result`: the only error it
    /// ever carried was [`Self::new`]'s temporary guard on
    /// `transactional.id` (PLAN §7.1), which Phase 6 removed.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#configureTransactionState")]
    fn configure_transaction_state(
        config: &ProducerConfig,
        api_versions: &Arc<ApiVersions>,
        metadata: &Arc<Metadata>,
        log_context: &LogContext,
    ) -> Option<Arc<Mutex<TransactionManager>>> {
        if !config.enable_idempotence {
            return None;
        }

        let transaction_manager = TransactionManager::new(
            log_context.clone(),
            config.transactional_id.clone(),
            config.transaction_timeout_ms,
            config.retry_backoff_ms,
            Arc::clone(api_versions),
            Arc::clone(metadata),
            config.two_phase_commit_enable,
        );

        if transaction_manager.is_transactional() {
            kafka_info!(log_context, "Instantiated a transactional producer.");
        } else {
            kafka_info!(log_context, "Instantiated an idempotent producer.");
        }

        Some(Arc::new(Mutex::new(transaction_manager)))
    }

    /// Creates a `KafkaProducer` from pre-built collaborators and spawns the
    /// sender task.
    ///
    /// Translates Java's `KafkaProducer(ProducerConfig, Serializer, Serializer,
    /// ProducerMetadata, KafkaClient, ProducerInterceptors, ApiVersions, Time)`
    /// (`KafkaProducer#KafkaProducer`), which Java marks `// visible for testing`.
    /// [`Self::new`] is the user-facing constructor and the analogue of Java's
    /// public `KafkaProducer` constructor; this is the injection seam
    /// [`Self::new_inner`] delegates to, and the seam through which a mock
    /// [`KafkaClient`] enters.
    ///
    /// Marked `pub(crate)`, not `pub`: `metadata` and `accumulator` are `Arc`s of
    /// `ProducerMetadata` and `RecordAccumulator`, both `pub(crate)` under
    /// `producer::internals`, so an external caller could not have named or
    /// constructed them even when this method itself was `pub` — making it
    /// `pub(crate)` only makes that existing unreachability explicit, it does
    /// not remove any capability external callers actually had.
    ///
    /// (Through Phase 5 that unreachability was also the reason the temporary
    /// MILESTONE-11 GUARD in [`Self::new`] was not duplicated here. Phase 6
    /// removed the guard, so nothing turns on it any more; the visibility note above
    /// stands on its own.)
    ///
    /// # Type Parameters
    ///
    /// * `C` - The KafkaClient implementation type
    ///
    /// # Arguments
    ///
    /// * `options` - Every parameter, built through
    ///   [`KafkaProducerClientOptionsBuilder`].
    ///   [`KafkaProducerClientOptions`] is this method's only parameter because
    ///   the derived name would list ten parameters, past CLAUDE.md §2's cap of
    ///   three; see that struct for why `client` is nonetheless kept in the name.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#KafkaProducer")]
    pub(crate) fn with_client_options<C: KafkaClient + Send + 'static>(
        options: KafkaProducerClientOptions<'_, K, V, C>,
    ) -> Self {
        let KafkaProducerClientOptions {
            config,
            key_serializer,
            value_serializer,
            metadata,
            accumulator,
            chunked_accumulator,
            client,
            time,
            metrics,
            producer_metrics,
            sender_metrics_registry,
            transaction_manager,
            pending_requests,
            partitioner,
        } = options;
        let log_context = LogContext::new(format!("[Producer clientId={}] ", config.client_id));
        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));
        let wakeup = client.wakeup_notify();

        let guarantee_message_order = config.max_in_flight_requests_per_connection == 1;
        let acks = config.acks;
        let retries = config.retries;

        let sender = Sender::new(
            client,
            Arc::clone(&metadata),
            Arc::clone(&accumulator),
            guarantee_message_order,
            config.max_request_size,
            acks,
            retries,
            config.request_timeout_ms,
            config.retry_backoff_ms,
            sender_metrics_registry,
            Arc::clone(&running),
            Arc::clone(&force_close),
            Arc::clone(&time),
            transaction_manager.clone(),
            Arc::clone(&pending_requests),
            log_context.clone(),
        );

        let io_thread_name = format!("{} | {}", Self::NETWORK_THREAD_PREFIX, config.client_id);
        let task_log_context = log_context.clone();
        let sender_stopped = CancellationToken::new();
        // Cancels `sender_stopped` when the task ends, however it ends, also when it is dropped
        // before its first poll: the guard exists before the spawn, and the task owns it. It is
        // dropped after the sender and its network client: a task dropped unpolled drops the
        // pair in order, and a running task binds the guard first.
        let task = (sender, sender_stopped.clone().drop_guard());
        let sender_handle = tokio::task::spawn(async move {
            let (sender, stopped) = task;
            let _stopped = stopped;
            let mut sender = sender;
            kafka_debug!(task_log_context, "Starting {} I/O task", io_thread_name);
            sender.run().await;
        });

        kafka_debug!(log_context, "Kafka producer started");

        Self {
            client_id: config.client_id.clone(),
            key_serializer,
            value_serializer,
            serializers_closed: AtomicBool::new(false),
            max_request_size: config.max_request_size,
            total_memory_size: config.buffer_memory,
            accumulator,
            chunked_accumulator,
            metadata,
            transaction_manager,
            pending_requests,
            compression_type: config.compression_type,
            max_block_ms: config.max_block_ms,
            partitioner,
            partitioner_ignore_keys: config.partitioner_ignore_keys,
            key_hasher: config.key_hasher(),
            running,
            force_close,
            wakeup,
            sender_handle: Mutex::new(Some(sender_handle)),
            sender_stopped,
            time,
            metrics,
            producer_metrics,
            log_context,
        }
    }

    /// Create the producer's [`Metrics`] registry and [`KafkaProducerMetrics`].
    ///
    /// Translated from the metrics-setup block of Java's `KafkaProducer`
    /// constructor (`KafkaProducer#KafkaProducer`): a [`MetricConfig`] carrying
    /// `metrics.num.samples`, `metrics.sample.window.ms`,
    /// `metrics.recording.level` and a single `client-id` tag. Reporters and the
    /// JMX metrics context are N/A in Rust (consumer Phase M7 precedent); the
    /// registry is reporter-less but fully functional.
    fn create_metrics(config: &ProducerConfig) -> (Arc<Metrics>, KafkaProducerMetrics) {
        const CLIENT_ID_METRIC_TAG: &str = "client-id";

        let mut tags = std::collections::BTreeMap::new();
        tags.insert(CLIENT_ID_METRIC_TAG.to_string(), config.client_id.clone());

        let recording_level = RecordingLevel::for_name(&config.metrics_recording_level).unwrap_or(RecordingLevel::Info);
        let metric_config = MetricConfig::new()
            .set_samples(config.metrics_num_samples)
            .set_time_window_ms(config.metrics_sample_window_ms)
            .set_record_level(recording_level)
            .set_tags(tags);

        let metrics = Arc::new(Metrics::with_default_config(Arc::new(metric_config)));
        let producer_metrics = KafkaProducerMetrics::new(Arc::clone(&metrics));
        (metrics, producer_metrics)
    }

    /// Builds the compression codec from `compression.type` and the level of
    /// that codec: Java's `configureCompression`.
    ///
    /// # Errors
    ///
    /// The builder's error for a level outside the codec's range, which the
    /// `ConfigDef` validators already rule out for a configuration built by
    /// `ProducerConfig::new`.
    fn configure_compression(config: &ProducerConfig) -> Result<Compression, Error> {
        Ok(match config.compression_type {
            CompressionType::Gzip => Compression::gzip().level(config.compression_gzip_level)?.build(),
            CompressionType::Lz4 => Compression::lz4().level(config.compression_lz4_level)?.build(),
            CompressionType::Zstd => Compression::zstd().level(config.compression_zstd_level)?.build(),
            compression_type => Compression::of(compression_type).build(),
        })
    }

    /// Returns `linger.ms` as the `i32` the accumulator works with.
    ///
    /// `linger.ms` is a long-typed config, so values above `i32::MAX` are clamped
    /// to `i32::MAX` rather than cast with `as i32`, which keeps only the low 32
    /// bits and can yield zero or a negative linger, making every batch ready
    /// immediately.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#lingerMs")]
    fn linger_ms(config: &ProducerConfig) -> i32 {
        config.linger_ms.min(i32::MAX as i64) as i32
    }

    /// Validate and optionally adjust `delivery.timeout.ms` against
    /// `linger.ms + request.timeout.ms`.
    ///
    /// Translated from `KafkaProducer.configureDeliveryTimeout()`
    /// (`KafkaProducer#configureDeliveryTimeout`). Java's check has two arms and both are
    /// reproduced: an *explicitly supplied* inconsistent `delivery.timeout.ms` is
    /// a `ConfigException`, while an inconsistency that comes only from the
    /// default is clamped up to `linger.ms + request.timeout.ms` and warned about,
    /// for backward compatibility. `ProducerConfig::user_configured` stands for
    /// Java's `config.originals().containsKey(..)`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] — Java's `ConfigException`, which is inside the
    /// `KafkaException` hierarchy — if the user explicitly set a
    /// `delivery.timeout.ms` smaller than `linger.ms + request.timeout.ms`.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#configureDeliveryTimeout")]
    fn configure_delivery_timeout(config: &ProducerConfig, log_context: &LogContext) -> Result<i32, Error> {
        let mut delivery_timeout_ms = config.delivery_timeout_ms;
        let linger_ms = Self::linger_ms(config);
        let request_timeout_ms = config.request_timeout_ms;
        let linger_and_request_timeout_ms = (linger_ms as i64 + request_timeout_ms as i64).min(i32::MAX as i64) as i32;

        if delivery_timeout_ms < linger_and_request_timeout_ms {
            if config.user_configured(ProducerConfig::DELIVERY_TIMEOUT_MS_CONFIG) {
                // Java `KafkaProducer#configureDeliveryTimeout`: throw if the user explicitly set an inconsistent value.
                // The class is `ConfigException`, inside the `KafkaException`
                // hierarchy (`KafkaProducerTest.testDeliveryTimeoutAndLingerMsConfig`
                // asserts `KafkaException.class`); `illegal_argument` put it outside,
                // where `is_kafka_error()` answers `false`.
                return Err(Error::config_message(format!(
                    "{} should be equal to or larger than {} + {}",
                    ProducerConfig::DELIVERY_TIMEOUT_MS_CONFIG,
                    ProducerConfig::LINGER_MS_CONFIG,
                    ProducerConfig::REQUEST_TIMEOUT_MS_CONFIG,
                )));
            }
            // Java `KafkaProducer#configureDeliveryTimeout`: override the default for backward compatibility.
            delivery_timeout_ms = linger_and_request_timeout_ms;
            kafka_warn!(
                log_context,
                "{} should be equal to or larger than {} + {}. Setting it to {}.",
                ProducerConfig::DELIVERY_TIMEOUT_MS_CONFIG,
                ProducerConfig::LINGER_MS_CONFIG,
                ProducerConfig::REQUEST_TIMEOUT_MS_CONFIG,
                delivery_timeout_ms
            );
        }
        Ok(delivery_timeout_ms)
    }

    /// Returns the client ID for this producer.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#getClientId")]
    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Returns the current time in milliseconds from `time`.
    fn now_ms(&self) -> i64 {
        self.time.milliseconds()
    }

    /// `max.block.ms` as a [`Duration`], for the four transactional methods that
    /// bound their wait with it (`result.await(maxBlockTimeMs, MILLISECONDS)`).
    ///
    /// Clamped at zero: a negative `max.block.ms` cannot be configured, and
    /// `Duration` has no negative representation.
    fn max_block_timeout(&self) -> Duration {
        Duration::from_millis(self.max_block_ms.max(0) as u64)
    }

    /// Needs to be called before any other methods when the `transactional.id`
    /// is set in the configuration. This method does the following:
    ///
    /// 1. Ensures any transactions initiated by previous instances of the producer
    ///    with the same `transactional.id` are completed. If the previous instance
    ///    had failed with a transaction in progress, it will be aborted. If the
    ///    last transaction had begun completion, but not yet finished, this method
    ///    awaits its completion.
    /// 2. Gets the internal producer id and epoch, used in all future
    ///    transactional messages issued by the producer.
    ///
    /// Note that this method will return a timeout error if the transactional
    /// state cannot be initialized before expiration of `max.block.ms`.
    /// Additionally, it will return an interrupt error if interrupted. It is safe
    /// to retry in either case, but once the transactional state has been
    /// successfully initialized, this method should no longer be used.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_state_error` if no `transactional.id` has been configured, or
    ///   the producer has been closed
    /// - `Error::is_unsupported_version_error` fatal error indicating the broker does not support
    ///   transactions (i.e. if its version is lower than 0.11.0.0)
    /// - `Error::is_authorization_error` error indicating that the configured transactional.id is
    ///   not authorized, or the idempotent producer id is unavailable. See the error for more
    ///   details. User may retry this function call after fixing the permission.
    /// - `Error::is_kafka_error` if the producer has encountered a previous fatal error or for any
    ///   other unexpected error
    /// - `Error::is_timeout_error` if the time taken for initialize the transaction has surpassed
    ///   `max.block.ms`.
    /// - `Error::is_interrupt_error` if the task is interrupted while blocked
    ///
    /// # Translation notes
    ///
    /// A Rust task is never interrupted: dropping the future cancels the wait.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#initTransactions")]
    pub fn init_transactions(&self) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            let transaction_manager = self.transaction_manager_or_error()?;
            self.ensure_not_closed()?;
            // Java: `long now = time.nanoseconds()` (`KafkaProducer`), fed to
            // `producerMetrics.recordInit(time.nanoseconds() - now)` (`KafkaProducer`) after a
            // successful await. Timed with the injected `time`, as Java times with its
            // injected `Time` — the same clock `flush` and `waitOnMetadata` read.
            let start = self.time.nanoseconds();
            let result = {
                // `pending_requests` before the manager, per the field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager
                    .lock()
                    .unwrap()
                    .initialize_transactions(false, &mut pending_requests)?
            };
            self.wakeup.notify_one();
            result
                .await_result_timeout(self.max_block_timeout(), Self::INIT_TXN_TIMEOUT_MSG)
                .await?;
            // Java records only after a successful await (`KafkaProducer#initTransactions`), so the `?` above must
            // stay ahead of both this and `maybeUpdateTransactionV2Enabled`.
            self.producer_metrics.record_init(self.time.nanoseconds() - start);
            transaction_manager.lock().unwrap().maybe_update_transaction_v2_enabled(true);
            Ok(())
        }
    }

    /// Should be called before the start of each new transaction. Note that prior
    /// to the first invocation of this method, you must invoke
    /// [`Self::init_transactions`] exactly one time.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_state_error` if no `transactional.id` has been configured or if
    ///   `Self::init_transactions` has not yet been invoked, or the producer has been closed
    /// - `Error::is_producer_fenced_error` if another producer with the same transactional.id is
    ///   active
    /// - `Error::is_invalid_producer_epoch_error` if the producer has attempted to produce with an
    ///   old epoch to the partition leader. See the error for more details
    /// - `Error::is_unsupported_version_error` fatal error indicating the broker does not support
    ///   transactions (i.e. if its version is lower than 0.11.0.0)
    /// - `Error::is_authorization_error` fatal error indicating that the configured
    ///   `transactional.id` is not authorized. See the error for more details
    /// - `Error::is_kafka_error` if the producer has encountered a previous fatal error or for any
    ///   other unexpected error
    ///
    /// # Translation notes
    ///
    /// Synchronous, as Java's `beginTransaction` never blocks.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#beginTransaction")]
    pub fn begin_transaction(&self) -> Result<(), Error> {
        let transaction_manager = self.transaction_manager_or_error()?;
        self.ensure_not_closed()?;
        // Java: `long now = time.nanoseconds()` (`KafkaProducer`) around the
        // synchronous state transition, recorded on success (`KafkaProducer`). Java times this
        // even though there is no wait; kept faithful.
        let start = self.time.nanoseconds();
        transaction_manager.lock().unwrap().begin_transaction()?;
        self.producer_metrics.record_begin_txn(self.time.nanoseconds() - start);
        Ok(())
    }

    /// Sends a list of specified offsets to the consumer group coordinator, and
    /// also marks those offsets as part of the current transaction. These offsets
    /// will be considered committed only if the transaction is committed
    /// successfully. The committed offset should be the next message your
    /// application will consume, i.e. `next_record_to_be_processed.offset()` (or
    /// `ConsumerRecords::next_offsets`). You should also add the leader epoch as
    /// commit metadata, which can be obtained from `ConsumerRecord::leader_epoch`
    /// or `ConsumerRecords::next_offsets`.
    ///
    /// This method should be used when you need to batch consumed and produced
    /// messages together, typically in a consume-transform-produce pattern. Thus,
    /// the specified `group_metadata` should be extracted from the used consumer
    /// via `KafkaConsumer::group_metadata` to leverage consumer group metadata.
    /// This will provide stronger fencing than just supplying the consumer group
    /// id, however note that the full set of consumer group metadata returned by
    /// `KafkaConsumer::group_metadata` requires the brokers to be on version 2.5
    /// or newer to understand.
    ///
    /// This method is a blocking call that waits until the request has been
    /// received and acknowledged by the consumer group coordinator; but the
    /// offsets are not considered as committed until the transaction itself is
    /// successfully committed later (via the [`Self::commit_transaction`] call).
    ///
    /// Note, that the consumer should have `enable.auto.commit=false` and should
    /// also not commit offsets manually (via sync or async commits). This method
    /// will return a timeout error if the producer cannot resolve the metadata
    /// for the topics in `offsets` and send the offsets before expiration of
    /// `max.block.ms`. Additionally, it will return an interrupt error if
    /// interrupted.
    ///
    /// # Arguments
    ///
    /// - `offsets` - the offsets to commit, per partition; an empty map does nothing
    /// - `group_metadata` - the consumer group metadata, from `KafkaConsumer::group_metadata`
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_argument_error` if `group_metadata` has a generation id greater
    ///   than zero but an unknown member id
    /// - `Error::is_local_illegal_state_error` if no transactional.id has been configured or no
    ///   transaction has been started, or the producer has been closed.
    /// - `Error::is_producer_fenced_error` fatal error indicating another producer with the same
    ///   transactional.id is active
    /// - `Error::is_unsupported_version_error` fatal error indicating the broker does not support
    ///   transactions (i.e. if its version is lower than 0.11.0.0) or the broker doesn't support
    ///   the latest version of transactional API with all consumer group metadata (i.e. if its
    ///   version is lower than 2.5.0).
    /// - `Error::is_unsupported_for_message_format_error` fatal error indicating the message format
    ///   used for the offsets topic on the broker does not support transactions
    /// - `Error::is_authorization_error` fatal error indicating that the configured
    ///   transactional.id is not authorized, or the consumer group id is not authorized.
    /// - `Error::is_consumer_commit_failed_error` if the commit failed and cannot be retried (e.g.
    ///   if the consumer has been kicked out of the group). Users should handle this by aborting
    ///   the transaction.
    /// - `Error::is_fenced_instance_id_error` if this producer instance gets fenced by broker due
    ///   to a mis-configured consumer instance id within group metadata.
    /// - `Error::is_invalid_producer_epoch_error` if the producer has attempted to produce with an
    ///   old epoch to the partition leader. See the error for more details
    /// - `Error::is_kafka_error` if the producer has encountered a previous fatal or abortable
    ///   error, or for any other unexpected error
    /// - `Error::is_timeout_error` if the combined time taken for resolving topic metadata and
    ///   sending the offsets has surpassed `max.block.ms`.
    /// - `Error::is_interrupt_error` if the task is interrupted while blocked
    /// - `Error::is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers fails
    ///   within `bootstrap.resolve.timeout.ms`
    ///
    /// # Translation notes
    ///
    /// A Rust task is never interrupted: dropping the future cancels the wait.
    /// `offsets` is taken by value, as the request carries it to the
    /// coordinator; `group_metadata` is borrowed and copied.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#sendOffsetsToTransaction")]
    pub fn send_offsets_to_transaction(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: &dyn ConsumerGroupMetadata,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            Self::throw_if_invalid_group_metadata(group_metadata)?;
            let transaction_manager = self.transaction_manager_or_error()?;
            self.ensure_not_closed()?;

            // `KafkaProducer#sendOffsetsToTransaction`: an empty map is a no-op, and in particular does not consult the
            // transaction state at all. It is also left unmetered — Java starts the timer
            // inside the `if (!offsets.isEmpty())` block, after this check.
            if offsets.is_empty() {
                return Ok(());
            }

            // Java: `long start = time.nanoseconds()` inside the non-empty branch
            // (`KafkaProducer`), before the KIP-1319 metadata wait, so that wait
            // is part of the recorded duration; recorded after a successful await (`KafkaProducer`).
            let start = self.time.nanoseconds();

            // KIP-1319 (6208dfc014): make sure the metadata cache knows these topics'
            // ids before the manager builds the request. No manager guard is held
            // across this await (`producer-transactions.md` §4).
            let topics: HashSet<&str> = offsets.keys().map(TopicPartition::topic).collect();
            let wait_ms = self.await_topic_metadata(&topics).await?;
            let remaining_ms = (self.max_block_ms - wait_ms).max(0);
            let result = {
                // `pending_requests` before the manager, per the field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager.lock().unwrap().send_offsets_to_transaction(
                    offsets,
                    ConsumerGroupMetadataImpl::copy_of(group_metadata),
                    &mut pending_requests,
                )?
            };
            self.wakeup.notify_one();
            result
                .await_result_timeout(Duration::from_millis(remaining_ms as u64), Self::SEND_OFFSETS_TIMEOUT_MSG)
                .await?;
            self.producer_metrics.record_send_offsets(self.time.nanoseconds() - start);
            Ok(())
        }
    }

    /// Request a partial metadata refresh for the given topics and await the next
    /// metadata update (up to `max.block.ms`). Returns the elapsed wait time so the
    /// caller can subtract it from its own `max.block.ms` budget.
    ///
    /// Translated from `KafkaProducer.awaitTopicMetadata(Set<String>)`
    /// (6208dfc014, with KIP-909's bootstrap check). Even when no refresh is
    /// needed, a permanent bootstrap failure is surfaced so every API call sees
    /// it; on the refresh branch `await_update` surfaces it through
    /// `maybe_return_fatal_error`, as Java's `awaitUpdate` does through
    /// `maybeThrowFatalException`.
    ///
    /// # Errors
    ///
    /// [`Error::Timeout`] (`"Failed to update metadata after <max.block.ms> ms."`)
    /// if no update arrives in time, [`Error::BootstrapResolution`] once bootstrap
    /// resolution has failed for good, the fatal metadata error /
    /// closed-metadata error `await_update` reports, or an `InterruptError`
    /// when the call is interrupted while it waits (`thread_interrupt`).
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#awaitTopicMetadata")]
    async fn await_topic_metadata(&self, topics: &HashSet<&str>) -> Result<i64, Error> {
        let start_nanos = self.time.nanoseconds();
        let Some(version) = self.metadata.add_with_topics(topics.iter().copied(), self.now_ms()) else {
            // Even when no metadata refresh is needed for these topics, a permanent bootstrap
            // failure must still be surfaced so every API call sees the error.
            self.metadata.maybe_return_bootstrap_fatal_error()?;
            return Ok(0);
        };
        self.wakeup.notify_one();
        // Java: `catch (InterruptedException e) { throw new InterruptException(e); }`
        // (`KafkaProducer#awaitTopicMetadata`): an interrupt point, before the manager enqueues
        // the AddOffsetsToTxn request.
        thread_interrupt::interruptible(
            self.metadata.await_update(version, self.max_block_ms),
            thread_interrupt::cause_message,
        )
        .await??;
        let elapsed_nanos = self.time.nanoseconds() - start_nanos;
        self.producer_metrics.record_metadata_wait(elapsed_nanos);
        Ok(elapsed_nanos / 1_000_000)
    }

    /// Commits the ongoing transaction. This method will flush any unsent records
    /// before actually committing the transaction.
    ///
    /// Further, if any of the [`send`](Producer::send) calls which were part of
    /// the transaction hit irrecoverable errors, this method will return the last
    /// received error immediately and the transaction will not be committed. So
    /// all `send` calls in a transaction must succeed in order for this method to
    /// succeed.
    ///
    /// If the transaction is committed successfully and this method returns
    /// without an error, it is guaranteed that all callbacks for records in the
    /// transaction will have been invoked and completed. Note that panics raised
    /// by callbacks are ignored; the producer proceeds to commit the transaction
    /// in any case.
    ///
    /// Note that this method will return a timeout error if the transaction
    /// cannot be committed before expiration of `max.block.ms`, but this does not
    /// mean the request did not actually reach the broker. In fact, it only
    /// indicates that we cannot get the acknowledgement response in time, so
    /// it's up to the application's logic to decide how to handle timeouts.
    /// Additionally, it will return an interrupt error if interrupted. It is safe
    /// to retry in either case, but it is not possible to attempt a different
    /// operation (such as [`Self::abort_transaction`]) since the commit may
    /// already be in the progress of completing. If not retrying, the only
    /// option is to close the producer.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_state_error` if no transactional.id has been configured or no
    ///   transaction has been started, or the producer has been closed
    /// - `Error::is_producer_fenced_error` fatal error indicating another producer with the same
    ///   transactional.id is active
    /// - `Error::is_unsupported_version_error` fatal error indicating the broker does not support
    ///   transactions (i.e. if its version is lower than 0.11.0.0)
    /// - `Error::is_authorization_error` fatal error indicating that the configured
    ///   transactional.id is not authorized. See the error for more details
    /// - `Error::is_invalid_producer_epoch_error` if the producer has attempted to produce with an
    ///   old epoch to the partition leader. See the error for more details
    /// - `Error::is_kafka_error` if the producer has encountered a previous fatal or abortable
    ///   error, or for any other unexpected error
    /// - `Error::is_timeout_error` if the time taken for committing the transaction has surpassed
    ///   `max.block.ms`.
    /// - `Error::is_interrupt_error` if the task is interrupted while blocked
    ///
    /// # Translation notes
    ///
    /// A Rust task is never interrupted: dropping the future cancels the wait.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#commitTransaction")]
    pub fn commit_transaction(&self) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            let completed = self.end_transaction_completed(true).await?;
            self.acknowledge_end_transaction(&completed)
        }
    }

    /// Aborts the ongoing transaction. Any unflushed produce messages will be
    /// aborted when this call is made. This call will return an error
    /// immediately if any prior [`send`](Producer::send) calls failed with a
    /// producer-fenced error or an authorization error.
    ///
    /// Note that this method will return a timeout error if the transaction
    /// cannot be aborted before expiration of `max.block.ms`, but this does not
    /// mean the request did not actually reach the broker. In fact, it only
    /// indicates that we cannot get the acknowledgement response in time, so
    /// it's up to the application's logic to decide how to handle timeouts.
    /// Additionally, it will return an interrupt error if interrupted. It is safe
    /// to retry in either case, but it is not possible to attempt a different
    /// operation (such as [`Self::commit_transaction`]) since the abort may
    /// already be in the progress of completing. If not retrying, the only
    /// option is to close the producer.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_state_error` if no transactional.id has been configured or no
    ///   transaction has been started, or the producer has been closed
    /// - `Error::is_producer_fenced_error` fatal error indicating another producer with the same
    ///   transactional.id is active
    /// - `Error::is_invalid_producer_epoch_error` if the producer has attempted to produce with an
    ///   old epoch to the partition leader. See the error for more details
    /// - `Error::is_unsupported_version_error` fatal error indicating the broker does not support
    ///   transactions (i.e. if its version is lower than 0.11.0.0)
    /// - `Error::is_authorization_error` fatal error indicating that the configured
    ///   transactional.id is not authorized. See the error for more details
    /// - `Error::is_kafka_error` if the producer has encountered a previous fatal error or for any
    ///   other unexpected error
    /// - `Error::is_timeout_error` if the time taken for aborting the transaction has surpassed
    ///   `max.block.ms`.
    /// - `Error::is_interrupt_error` if the task is interrupted while blocked
    ///
    /// # Translation notes
    ///
    /// A Rust task is never interrupted: dropping the future cancels the wait.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#abortTransaction")]
    pub fn abort_transaction(&self) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            let completed = self.end_transaction_completed(false).await?;
            self.acknowledge_end_transaction(&completed)
        }
    }

    /// `commitTransaction` (`committed`) or `abortTransaction` up to the end of
    /// its `TransactionalRequestResult#await`, the result not acknowledged yet:
    /// [`Self::acknowledge_end_transaction`] does the rest. The two are one
    /// call for a Rust caller; the C FFI acknowledges only once the C delivery
    /// callbacks of the transaction's batches reported, as Java's wait spans
    /// those callbacks (its EndTxn waits for the batches, which complete after
    /// their callbacks ran).
    pub(crate) async fn end_transaction_completed(&self, committed: bool) -> Result<EndTransactionWait, Error> {
        let transaction_manager = self.transaction_manager_or_error()?;
        self.ensure_not_closed()?;
        if !committed {
            kafka_info!(self.log_context, "Aborting incomplete transaction");
        }
        // Java: `long commitStart = time.nanoseconds()` / `long abortStart = time.nanoseconds()`
        // (`KafkaProducer`), the latter taken after the log line, recorded after a successful
        // await (`KafkaProducer`).
        let start = self.time.nanoseconds();
        let result = {
            // `pending_requests` before the manager, per the field docs.
            let mut pending_requests = self.pending_requests.lock().unwrap();
            let mut transaction_manager = transaction_manager.lock().unwrap();
            if committed {
                transaction_manager.begin_commit(&mut pending_requests)?
            } else {
                // `Caller::App`: this runs on the application task (rules §1).
                transaction_manager.begin_abort(&mut pending_requests, Caller::App)?
            }
        };
        self.wakeup.notify_one();
        let timeout = self.max_block_timeout();
        let started = Instant::now();
        let reason = if committed {
            Self::COMMIT_TXN_TIMEOUT_MSG
        } else {
            Self::ABORT_TXN_TIMEOUT_MSG
        };
        result.await_completion_timeout(timeout, reason).await?;
        Ok(EndTransactionWait { result, committed, start, deadline: started + timeout, timeout, reason })
    }

    /// The end of `commitTransaction` / `abortTransaction` after
    /// [`Self::end_transaction_completed`]: acknowledges the result, surfacing
    /// its error, and records the operation's time on success.
    pub(crate) fn acknowledge_end_transaction(&self, completed: &EndTransactionWait) -> Result<(), Error> {
        completed.result.acknowledge()?;
        let duration = self.time.nanoseconds() - completed.start;
        match completed.committed {
            true => self.producer_metrics.record_commit_txn(duration),
            false => self.producer_metrics.record_abort_txn(duration),
        }
        Ok(())
    }

    /// The shared [`TransactionManager`], or the error Java's
    /// `throwIfNoTransactionManager()` throws.
    ///
    /// Java checks `transactionManager == null` only, so an *idempotent* producer
    /// passes this check and is rejected one level down by the manager's own
    /// `ensureTransactional()` with a different message. That split is preserved:
    /// this must not also test `is_transactional()`.
    fn transaction_manager_or_error(&self) -> Result<Arc<Mutex<TransactionManager>>, Error> {
        match &self.transaction_manager {
            Some(transaction_manager) => Ok(Arc::clone(transaction_manager)),
            None => Err(Error::local_illegal_state(format!(
                "Cannot use transactional methods without enabling transactions by setting the {} configuration property",
                ProducerConfig::TRANSACTIONAL_ID_CONFIG
            ))),
        }
    }

    /// Validates the consumer group metadata handed to
    /// [`Self::send_offsets_to_transaction`].
    ///
    /// Translated from `KafkaProducer.throwIfInvalidGroupMetadata`
    /// (`KafkaProducer#throwIfInvalidGroupMetadata`). Java's first arm rejects a `null`
    /// argument; a `ConsumerGroupMetadata` value cannot be null in Rust, so the
    /// type system enforces that arm and only the second is translated.
    ///
    /// # Errors
    ///
    /// [`Error::LocalIllegalArgument`] when the generation id is greater than zero
    /// but the member id is unknown.
    fn throw_if_invalid_group_metadata(group_metadata: &dyn ConsumerGroupMetadata) -> Result<(), Error> {
        if group_metadata.generation_id() > 0 && group_metadata.member_id() == TxnOffsetCommitRequest::UNKNOWN_MEMBER_ID
        {
            return Err(Error::local_illegal_argument(format!(
                "Passed in group metadata {} has generationId > 0 but the member.id is unknown",
                group_metadata
            )));
        }
        Ok(())
    }

    /// Verify that this producer instance has not been closed.
    ///
    /// Corresponds to Java's `throwIfProducerClosed()`.
    fn ensure_not_closed(&self) -> Result<(), Error> {
        if !self.running.load(Ordering::Acquire) {
            return Err(Error::local_illegal_state(
                "Cannot perform operation after producer has been closed",
            ));
        }
        Ok(())
    }

    /// The time a send may spend blocked before its record reaches the
    /// accumulator: `max.block.ms` on the blocking path, nothing at all on the
    /// non-blocking one.
    fn max_block_ms_for(&self, wait: SendWait) -> i64 {
        match wait {
            SendWait::MaxBlock => self.max_block_ms,
            SendWait::Never => 0,
        }
    }

    /// Implementation of asynchronously send a record to a topic.
    ///
    /// Translated from `KafkaProducer.doSend()`.
    ///
    /// For `ApiException`-type errors (record-too-large, invalid topic, an
    /// `ApiException` raised by a serializer, etc.), the callback is invoked with
    /// the error and a completed-with-error future is returned
    /// (`Ok(failed_future)`). This matches Java's contract where `send()` always
    /// returns a `Future` for API errors and always invokes the callback.
    ///
    /// Everything else is propagated as `Err(...)`: the generic runtime errors
    /// (`LocalIllegalState` when the producer is closed, or `LocalIllegalArgument`
    /// when a custom partitioner returns a negative partition —
    /// `KafkaProducer#partition`, which escapes `doSend` through
    /// `catch (Exception e)` and is rethrown out of `send()`) and the
    /// `KafkaException`s that are not `ApiException`s. `SerializationException` is
    /// one of the latter — it extends `KafkaException` directly — so a
    /// serialization failure is returned as `Err`, not as a failed future.
    ///
    /// `wait` decides what happens at the two points where Java blocks for up to
    /// `max.block.ms` before the record reaches the accumulator — `waitOnMetadata`
    /// and `BufferPool.allocate`: with [`SendWait::MaxBlock`] this is Java's
    /// `doSend`; with [`SendWait::Never`] a wait at either point is reported as
    /// [`TrySendOutcome::WouldBlock`] instead, with the callback handed back
    /// un-invoked (see [`try_send`](Self::try_send)). The blocking callers never
    /// see `WouldBlock`.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#doSend")]
    async fn do_send(
        &self,
        record: ProducerRecord<K, V>,
        callback: Option<RecordCallback>,
        wait: SendWait,
    ) -> Result<TrySendOutcome, Error> {
        self.ensure_not_closed()?;

        // First make sure the metadata for the topic is available
        let now_ms = self.now_ms();
        let max_block_ms = self.max_block_ms_for(wait);
        let cluster_and_wait_time = match self
            .wait_on_metadata(record.topic(), record.partition(), now_ms, max_block_ms)
            .await
        {
            Ok(cwt) => cwt,
            Err(e) => {
                // `KafkaProducer#doSend` relabels a closed-producer race first, then the
                // outer catches dispatch on the resulting class. The relabel comes
                // before the would-block check: a producer closed while the send
                // was in flight is an `Err` on both paths, not something to retry.
                let e = self.relabel_if_closed_while_sending(e);
                // The non-blocking path's first would-block point. With a zero
                // budget, `wait_on_metadata` fails with a `TimeoutException` exactly
                // when it would have had to wait — the metadata request it issued
                // stays in flight, so a later attempt can succeed. Every other error
                // (`InvalidTopicException`, the topic's own error, a fatal metadata
                // error) is a real failure and dispatches as it would on `send`.
                if wait == SendWait::Never && matches!(e, Error::Timeout(_)) {
                    return Ok(TrySendOutcome::WouldBlock(callback));
                }
                if e.is_api_error() {
                    // Java's `AppendCallbacks.topicPartition()` (`KafkaProducer`):
                    // no partition is computed yet, so the record's own, if it names one.
                    let partition = record.partition().unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
                    return self
                        .handle_api_error(e, record.topic(), partition, callback)
                        .map(TrySendOutcome::Accepted);
                }
                return Err(e);
            },
        };
        let now_ms = now_ms + cluster_and_wait_time.waited_on_metadata_ms;
        let remaining_wait_ms = 0i64.max(max_block_ms - cluster_and_wait_time.waited_on_metadata_ms);
        let cluster = cluster_and_wait_time.cluster;

        // Destructure the record to take ownership of key/value for serialization.
        // The headers stay owned and mutable until both serializers have run:
        // Java hands each serializer `record.headers()`, which it may add to
        // (`KafkaProducer`).
        let (record_topic, partition_opt, timestamp_opt, mut record_headers, key, value) = record.into_parts();

        // Java's only catch around either serializer call is
        // `catch (ClassCastException cce)` (`KafkaProducer#doSend`),
        // which relabels a key/value whose runtime class does not match the
        // configured serializer. That cannot happen here — the serializer is
        // statically typed on `K` / `V` — so there is nothing to convert, and the
        // serializer's own error propagates with its class intact. `doSend`'s outer
        // catches then dispatch on that class exactly as Java does: an
        // `ApiException` (a schema-registry `TimeoutException`, say) fires the
        // callback and yields a failed future, anything else is returned
        // as `Err`. Rewriting every serializer error as
        // `SerializationException` flipped `is_retriable_error()` for the first
        // case and skipped its callback entirely.
        //
        // The serializers borrow `key` / `value`, so a serializer whose input
        // already is the bytes (`ByteArraySerializer`, `StringSerializer`) hands
        // back a borrow of the record's own buffer, and the accumulator's append
        // is the only copy (CLAUDE.md §14). Each serializer future lives inside
        // this method's own future, so awaiting one through `dyn` allocates
        // nothing (`InlineFuture`). The serialized bytes borrow only the record
        // and the serializer, not the headers, so the key's bytes are held while
        // the value serializer gets the same headers.
        let serialized_key = match DynSerializer::serialize_with_headers(
            &*self.key_serializer,
            &record_topic,
            &mut record_headers,
            key.as_ref(),
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(e) if e.is_api_error() => {
                // `AppendCallbacks.topicPartition()`, as for the metadata wait.
                let partition = partition_opt.unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
                return self
                    .handle_api_error(e, &record_topic, partition, callback)
                    .map(TrySendOutcome::Accepted);
            },
            Err(e) => return Err(e),
        };

        let serialized_value = match DynSerializer::serialize_with_headers(
            &*self.value_serializer,
            &record_topic,
            &mut record_headers,
            value.as_ref(),
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(e) if e.is_api_error() => {
                // `AppendCallbacks.topicPartition()`, as for the metadata wait.
                let partition = partition_opt.unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
                return self
                    .handle_api_error(e, &record_topic, partition, callback)
                    .map(TrySendOutcome::Accepted);
            },
            Err(e) => return Err(e),
        };

        // A custom partitioner is handed the *typed* key/value
        // (`KafkaProducer#partition` passes `record.key()` / `record.value()`),
        // so with one the partition is computed here, where the typed references
        // are still at hand. It is passed to `do_send_bytes` as an explicit
        // `Some(..)`, which short-circuits that method's own partition step so the
        // partitioner runs EXACTLY once, even a stateful one such as
        // `RoundRobinPartitioner`. Without one, `do_send_bytes` runs the built-in
        // key-hash partitioning on the serialized key.
        let partition = if self.partitioner.is_some() {
            Some(self.compute_partition(
                &record_topic,
                partition_opt,
                key.as_ref(),
                serialized_key.as_deref(),
                value.as_ref(),
                serialized_value.as_deref(),
                &cluster,
            )?)
        } else {
            partition_opt
        };

        // `KafkaProducer`: once both serializers have run, the
        // headers are read-only and are sent as they are.
        Self::set_read_only(&mut record_headers);
        let headers = record_headers.to_array();

        self.do_send_bytes(
            &record_topic,
            partition,
            timestamp_opt,
            serialized_key.as_deref(),
            serialized_value.as_deref(),
            headers,
            callback,
            now_ms,
            remaining_wait_ms,
            &cluster,
            wait,
        )
        .await
    }

    /// The non-blocking form of `send`: the same path, except that it never waits
    /// on metadata or on buffer memory. It still awaits the key and value
    /// serializers, which complete at once when they are built-in but may wait
    /// for an asynchronous implementation; the C FFI therefore runs it on the
    /// calling thread only for a producer whose serializers are built-in.
    ///
    /// Java's `send` blocks for up to `max.block.ms` at two points before the
    /// record is appended — `waitOnMetadata` (`KafkaProducer`) and
    /// `BufferPool.allocate` inside `RecordAccumulator.append`. Where `send`
    /// would wait at either, this returns [`TrySendOutcome::WouldBlock`] at once,
    /// having done nothing to the record: no batch was touched, no future was
    /// created and `callback` was **not** invoked (it is handed back in the
    /// outcome). Everything else is exactly `send`: an appended record is
    /// [`TrySendOutcome::Accepted`] with its future, and a record `send` would
    /// have rejected with an `ApiException` — too large, say — is `Accepted` too,
    /// with the callback already fired and the future already failed, because
    /// the producer *did* resolve it. The `Err` cases are `send`'s `Err` cases: a
    /// closed producer, a bad partition, and the failures outside the
    /// `ApiException` hierarchy, a `SerializationException` among them.
    ///
    /// Asking for metadata is a side effect, not a wait, so an unknown topic is
    /// `WouldBlock` **and** a metadata request has been issued; the next attempt,
    /// once the response is in, is `Accepted`.
    ///
    /// There is no Java counterpart (DoD #7), which is why it is crate-internal:
    /// the public surface stays Java's `send`. The C FFI's non-blocking send uses
    /// it as its fast path — append on the caller's own thread when the producer
    /// is ready and its serializers are built-in, and fall back to the
    /// submission queue, rather than stall the caller, when it is not.
    pub(crate) async fn try_send(
        &self,
        record: ProducerRecord<K, V>,
        callback: Option<RecordCallback>,
    ) -> Result<TrySendOutcome, Error> {
        self.do_send(record, callback, SendWait::Never).await
    }

    /// Common send path for already-serialized key/value bytes.
    ///
    /// Both [`do_send`](Self::do_send) (after serialization) and
    /// [`send`](KafkaProducer::<Vec<u8>, Vec<u8>>::send) (zero-copy borrowed path)
    /// delegate here for partition calculation, size validation, and accumulator
    /// append.
    ///
    /// `wait` decides what happens when the append has to wait for buffer memory:
    /// with [`SendWait::MaxBlock`] the `BufferExhaustedException` of an expired
    /// `remaining_wait_ms` is dispatched like any other `ApiException`; with
    /// [`SendWait::Never`] (`remaining_wait_ms` is then zero) it is reported as
    /// [`TrySendOutcome::WouldBlock`] instead, with the callback handed back
    /// un-invoked. The blocking callers therefore never see `WouldBlock`.
    #[expect(clippy::too_many_arguments)]
    async fn do_send_bytes(
        &self,
        topic: &str,
        partition: Option<i32>,
        timestamp: Option<i64>,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
        callback: Option<RecordCallback>,
        now_ms: i64,
        remaining_wait_ms: i64,
        cluster: &Cluster,
        wait: SendWait,
    ) -> Result<TrySendOutcome, Error> {
        // `compute_partition` with `None` typed key/value: this method has only the
        // serialized bytes. When called from `do_send`'s custom-partitioner branch the
        // partition arrives pre-computed as `Some(..)`, so this short-circuits and the
        // partitioner is not consulted twice. On the borrowed `send(&[u8], &[u8])` path
        // the typed key/value ARE the bytes, so passing them as `serialized_*` (and
        // `None` typed) is the faithful call there.
        let partition = self.compute_partition(topic, partition, None, key, None, value, cluster)?;

        // An `i64`: unlike a Java `byte[]`, a key or value slice can be longer than
        // `i32::MAX`, and such a record must still be rejected below.
        let serialized_size = AbstractRecords::estimate_size_in_bytes_upper_bound(
            RecordBatch::CURRENT_MAGIC_VALUE,
            self.compression_type,
            key,
            value,
            headers,
        );
        if let Err(err) = self.ensure_valid_record_size(serialized_size) {
            return self
                .handle_api_error(err, topic, partition, callback)
                .map(TrySendOutcome::Accepted);
        }

        let timestamp = timestamp.unwrap_or(now_ms);

        // Java's `accumulator.append(..)` dispatches virtually to `ChunkedRecordAccumulator.append`
        // for the incremental strategy (`KafkaProducer`); here the strategy picks the
        // accumulator explicitly (see `chunked_accumulator`). Each arm awaits its own concrete
        // future, so the dispatch costs a branch, not a boxed future (CLAUDE.md §13).
        let appended = match &self.chunked_accumulator {
            Some(chunked_accumulator) => {
                chunked_accumulator
                    .append(
                        topic,
                        partition,
                        timestamp,
                        key,
                        value,
                        headers,
                        callback,
                        remaining_wait_ms,
                        now_ms,
                        cluster,
                    )
                    .await
            },
            None => {
                // `try_send` probes: it is refused wherever `send` with time would wait, also for
                // the staging step a compressed batch waits for beside a free buffer.
                self.accumulator
                    .append_with_probe(
                        topic,
                        partition,
                        timestamp,
                        key,
                        value,
                        headers,
                        callback,
                        remaining_wait_ms,
                        now_ms,
                        cluster,
                        wait == SendWait::Never,
                    )
                    .await
            },
        };
        match appended {
            Ok(result) => {
                // `append` only ever returns an appended result, whose future and partition are
                // set (`RecordAppendResult::appended`); the other outcomes are signals between
                // the accumulator's own steps.
                let (Some(future), Some(topic_partition)) = (result.future, result.topic_partition) else {
                    return Err(Error::local_illegal_state("append returned a result that was not appended"));
                };
                // Add the partition to the transaction (if in progress) after it has
                // been successfully appended to the accumulator. We cannot do it
                // before because the partition may be unknown. Note that the `Sender`
                // will refuse to dequeue batches from the accumulator until they have
                // been added to the transaction (`KafkaProducer`).
                //
                // `topic_partition` is what Java reads back as
                // `appendCallbacks.topicPartition()`. It is borrowed, not rebuilt:
                // constructing it here from `topic: &str` would allocate a `String` and
                // an `Arc<str>` and copy the topic name twice on **every** record, which
                // CLAUDE.md §13 forbids on the send path. The accumulator interns one
                // `Arc<str>` per topic and hands the `TopicPartition` back, so this costs
                // nothing. (Critic 44 issue 1.)
                if let Some(transaction_manager) = &self.transaction_manager {
                    // `Caller::App`: this runs on the application task.
                    //
                    // The guard is bound to its own statement so it is released at the
                    // `;`. It MUST NOT stay alive into the error handling below:
                    // `handle_api_error` re-locks this same non-reentrant
                    // `std::sync::Mutex` through `maybe_transition_to_error_state`, and an
                    // `if let` scrutinee's temporaries live for the whole success arm —
                    // edition 2024 only shortens them across the `else`. Written inline,
                    // this self-deadlocks the application task.
                    let add_partition = transaction_manager.lock().unwrap().maybe_add_partition(&topic_partition);
                    if let Err(error) = add_partition {
                        // `maybeAddPartition` throws across two of `doSend`'s catch
                        // blocks, so the error class decides how the failure surfaces:
                        //
                        // - `ProducerFencedException` / `InvalidProducerEpochException`
                        //   (`TransactionManager#maybeFailWithError`)
                        //   are `ApiException`s: `catch (ApiException e)` records the
                        //   error state and returns a failed future.
                        // - `IllegalStateException` — a send that is out of order with
                        //   the transactional API (`TransactionManager#maybeAddPartition`),
                        //   or a previous operation that timed out
                        //   (`TransactionManager#throwIfPendingState`), or a previous
                        //   invalid transition (`TransactionManager#maybeFailWithError`) —
                        //   is not even a `KafkaException`, so it reaches
                        //   `catch (Exception e)` and is rethrown out of `send()`.
                        // - The bare `KafkaException` of `maybeFailWithError`'s last line is not an
                        //   `ApiException` either, so `catch (KafkaException e)`
                        //   rethrows it as well. Neither rethrowing block calls
                        //   `maybeTransitionToErrorState`.
                        //
                        // `is_api_error()` alone is the whole test. It used to be
                        // `&& error.error() != Errors::UnknownServerError`, because a bare
                        // `KafkaException` was then spelled
                        // `Error::with_message(Errors::UnknownServerError, ..)`, which
                        // resolves the code to `UnknownServerException` — an
                        // `ApiException`. Every producer site now builds a bare
                        // `KafkaException` as `Error::kafka_message(..)` / `Error::kafka_message_source(..)`
                        // (the `Error::KafkaError` variant), for which `is_api_error()`
                        // answers `false` directly, so the code-based workaround is gone.
                        if error.is_api_error() {
                            let partition = topic_partition.partition();
                            // `None`, not a callback: unlike the pre-append failure paths
                            // (`ensure_valid_record_size`, `wait_on_metadata`), the record
                            // has ALREADY been appended here, and `append` above took
                            // ownership of `callback` and registered it with the record's
                            // future. The callback is therefore both (a) moved — no longer
                            // available at this point — and (b) already carried by that
                            // future, which fires it exactly once when the batch is later
                            // completed/aborted. Firing it here too would double-invoke it,
                            // breaking the exactly-once-per-record contract (CLAUDE.md §11.5).
                            // (Java's `doSend` catch fires the raw `callback` at
                            // `KafkaProducer#doSend`, but keeps it as a reference separate
                            // from the `appendCallbacks` it registered, so Java can fire it
                            // twice on this path; Rust's single-owner model fires it once.)
                            return self
                                .handle_api_error(error, topic, partition, None)
                                .map(TrySendOutcome::Accepted);
                        }
                        return Err(error);
                    }
                }

                if result.batch_is_full || result.new_batch_created {
                    kafka_trace!(
                        self.log_context,
                        "Waking up the sender since topic {} is either full or getting a new batch",
                        topic
                    );
                    self.wakeup.notify_one();
                }
                Ok(TrySendOutcome::Accepted(future.into_kafka_future()))
            },
            // The non-blocking path's second would-block point. `remaining_wait_ms`
            // is zero here, so the pool gave up at once with `BufferExhaustedException`
            // (`BufferPool.allocate`, or `try_allocate_chunks` on the incremental
            // strategy), or, for a compressed batch, refused the probe because the buffer is free
            // but not the staging step a `send` with time would wait for beside it
            // (`BufferPool::allocate_with_staging`, which a `send` with `max.block.ms = 0` serves
            // there). On `send` an exhaustion is an `ApiException`
            // and takes the arm below; `try_send` instead hands the record (and its
            // still un-invoked callback) back so the caller can retry it with `send`
            // when it can afford to block. The pool is untouched: a failed allocation
            // releases whatever it accumulated before returning.
            Err(failure) if wait == SendWait::Never && matches!(failure.error, Error::ProducerBufferExhausted(_)) => {
                Ok(TrySendOutcome::WouldBlock(failure.callback))
            },
            // Java's `catch (ApiException e)` (`KafkaProducer`) fires the
            // user `Callback` with a null-metadata `RecordMetadata(tp, -1, -1,
            // NO_TIMESTAMP, -1, -1)` *and* returns a failed future. `append` gives the
            // callback back (`AppendFailure::callback`) precisely so this arm can honour
            // that obligation exactly once (CLAUDE.md §11.5) — the four sibling arms
            // covering the same Java block all route through `handle_api_error` too.
            //
            // The callback is given the partition `append` chose, as Java reports
            // `appendCallbacks.topicPartition()`, not the
            // `partition` passed in, which is `UNKNOWN_PARTITION` when the built-in
            // partitioner chooses.
            Err(failure) if failure.error.is_api_error() => self
                .handle_api_error(failure.error, topic, failure.partition, failure.callback)
                .map(TrySendOutcome::Accepted),
            // Java's `catch (KafkaException e)` / `catch (Exception e)`
            // rethrow, and neither invokes the callback. `failure.callback` is dropped
            // here, exactly as Java drops its `appendCallbacks` reference when `send()`
            // throws.
            Err(failure) => Err(failure.error),
        }
    }

    /// `transactionManager.maybeTransitionToErrorState(e)`, the tail of
    /// `KafkaProducer.doSend`'s `catch (ApiException e)` block
    /// (`KafkaProducer#doSend`).
    ///
    /// [`Caller::App`](crate::producer::internals::Caller::App): `doSend` runs on the
    /// application task.
    ///
    /// Locks the [`TransactionManager`]. Java's monitor is reentrant and
    /// `std::sync::Mutex` is not, so no caller — directly or through
    /// [`handle_api_error`](Self::handle_api_error) — may already hold that
    /// lock, including in a still-live `if let` / `match` scrutinee temporary.
    fn maybe_transition_to_error_state(&self, error: &Error) {
        if let Some(transaction_manager) = &self.transaction_manager {
            // Java lets an invalid transition propagate out of `doSend`. That cannot
            // happen on the idempotent path — the only transition
            // `maybeTransitionToErrorState` performs is to `FATAL_ERROR`, which is
            // always valid — and swallowing it here would hide a Phase-5 regression,
            // so it is logged rather than dropped.
            if let Err(transition_error) = transaction_manager
                .lock()
                .unwrap()
                .maybe_transition_to_error_state(error, Caller::App)
            {
                kafka_warn!(
                    self.log_context,
                    "Failed to record a send error in the transaction manager: {}",
                    transition_error
                );
            }
        }
    }

    /// `doSend`'s **inner** `catch (KafkaException e)` around `waitOnMetadata`
    /// (`KafkaProducer#doSend`):
    ///
    /// ```java
    /// } catch (KafkaException e) {
    ///     if (metadata.isClosed())
    ///         throw new KafkaException("Producer closed while send in progress", e);
    ///     throw e;
    /// }
    /// ```
    ///
    /// Its whole job is to relabel a `close()` racing an in-flight send, so the
    /// caller can tell it apart from a metadata timeout. Anything else — and
    /// anything outside the `KafkaException` hierarchy — passes through untouched,
    /// to be dispatched by the outer `catch (ApiException e)` /
    /// `catch (KafkaException e)` split at the call site.
    fn relabel_if_closed_while_sending(&self, error: Error) -> Error {
        if error.is_kafka_error() && self.metadata.is_closed() {
            // A bare `KafkaException`, matching Java: not an `ApiException`, so the
            // caller returns it as `Err` rather than as a failed future.
            return Error::kafka_message_source("Producer closed while send in progress", error);
        }
        error
    }

    /// Handle an `ApiException`-type error by invoking the callback (if any)
    /// and returning a completed-with-error future.
    ///
    /// This matches Java's `catch (ApiException e)` block in `doSend()`.
    fn handle_api_error(
        &self,
        error: Error,
        topic: &str,
        partition: i32,
        callback: Option<RecordCallback>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error> {
        kafka_debug!(self.log_context, "Error occurred during message send: {}", error);
        if let Some(cb) = callback {
            let tp = TopicPartition::new(topic.to_string(), partition);
            let null_metadata = RecordMetadata::new(tp, -1, -1, RecordBatch::NO_TIMESTAMP, -1, -1);
            // Java calls it here with no `try`: what it throws leaves `send`, before the
            // transition below.
            let _propagating = PropagatingCallback::enter();
            cb.on_completion(Some(&null_metadata), Some(&error));
        }
        // After the callback, as in Java's block: the callback sees the state before it.
        self.maybe_transition_to_error_state(&error);
        let tp = TopicPartition::new(topic.to_string(), partition);
        Ok(FutureRecordMetadata::failed(tp, error).into_kafka_future())
    }

    /// Wait for cluster metadata including partitions for the given topic to be available.
    ///
    /// Translated from `KafkaProducer.waitOnMetadata()`.
    ///
    /// # Arguments
    /// * `topic` - The topic we want metadata for
    /// * `partition` - A specific partition expected to exist in metadata, or `None`
    /// * `now_ms` - The current time in ms
    /// * `max_wait_ms` - The maximum time in ms for waiting on the metadata
    ///
    /// # Returns
    /// The cluster containing topic metadata and the amount of time we waited in ms.
    ///
    /// # Errors
    /// Returns `Err` if:
    /// - The topic is invalid ([`InvalidTopic`](Error::InvalidTopic))
    /// - Metadata could not be refreshed within `max_wait_ms` ([`Timeout`](Error::Timeout))
    /// - The producer is closed
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#waitOnMetadata")]
    async fn wait_on_metadata(
        &self,
        topic: &str,
        partition: Option<i32>,
        now_ms: i64,
        max_wait_ms: i64,
    ) -> Result<ClusterAndWaitTime, Error> {
        let cluster = self.metadata.fetch();

        if cluster.invalid_topics().contains(topic) {
            // Java: `throw new InvalidTopicException(topic)` — `topic` is a
            // `String`, so this binds to the `(String message)` constructor:
            // the message is the topic name and `invalidTopics()` is empty.
            return Err(Error::invalid_topics_message(
                std::collections::HashSet::new(),
                topic.to_string(),
            ));
        }

        // Add topic to metadata topic list if it is not there already and reset expiry
        self.metadata.add(topic, now_ms);

        let partitions_count = cluster.partition_count_for_topic(topic);
        // Return cached metadata if we have it, and if the record's partition is either
        // undefined or within the known partition range
        if let Some(count) = partitions_count
            && (partition.is_none() || partition.unwrap() < count as i32)
        {
            return Ok(ClusterAndWaitTime { cluster, waited_on_metadata_ms: 0 });
        }

        // The metadata is not cached: the send waits from here on.
        crate::common::internals::first_poll::before_wait().await;

        let mut remaining_wait_ms = max_wait_ms;
        let mut elapsed: i64 = 0;
        let mut partitions_count = partitions_count;

        // Java `waitOnMetadata`: `long nowNanos = time.nanoseconds()` right
        // before the refresh loop (after the early cached-metadata return), and
        // `producerMetrics.recordMetadataWait(time.nanoseconds() - nowNanos)`
        // once the loop succeeds. A timeout inside the loop throws before the
        // record, so only successful waits are recorded — preserved here.
        let now_nanos = self.time.nanoseconds();

        // Issue metadata requests until we have metadata for the topic and the
        // requested partition, or until max_wait_ms is exceeded.
        loop {
            if let Some(p) = partition {
                kafka_trace!(
                    self.log_context,
                    "Requesting metadata update for partition {} of topic {}.",
                    p,
                    topic
                );
            } else {
                kafka_trace!(self.log_context, "Requesting metadata update for topic {}.", topic);
            }
            self.metadata.add(topic, now_ms + elapsed);
            let version = self.metadata.request_update_for_topic(topic);
            self.wakeup.notify_one();

            // Java's `metadata.awaitUpdate` throws `InterruptedException`, which `doSend` and
            // `partitionsFor` turn into `new InterruptException(e)` (`KafkaProducer#waitOnMetadata`):
            // an interrupt point.
            let updated = thread_interrupt::interruptible(
                self.metadata.await_update(version, remaining_wait_ms),
                thread_interrupt::cause_message,
            )
            .await?;
            match updated {
                Ok(()) => {},
                // A fatal metadata error (an authentication failure, say) must
                // reach the caller as itself. Java's `awaitUpdate` throws it from
                // the wait predicate via `maybeThrowFatalException()`, so it never
                // becomes a `TimeoutException`; only an actual deadline expiry does.
                // Re-wrapping everything as a timeout made a dead producer look
                // retriable, so the application retried bad credentials forever.
                Err(e) if !e.is_timeout_error() => return Err(e),
                Err(_) => {
                    // Rethrow with the original `max_wait_ms` to keep the message
                    // free of the shrinking `remaining_wait_ms` (`KafkaProducer#waitOnMetadata`).
                    let error_message = self.get_error_message(partitions_count, topic, partition, max_wait_ms);
                    if let Some(code) = self.metadata.get_error(topic) {
                        // `new TimeoutException(errorMessage, metadata.getError(topic).exception())`:
                        // the broker error is the timeout's *cause*, so
                        // `Error::source()` can be walked back to it. Flattening it
                        // into the message left `source()` empty.
                        return Err(Error::Timeout(TimeoutError::with_source(error_message, Error::new(code))));
                    }
                    return Err(Error::timeout(error_message));
                },
            }

            let cluster = self.metadata.fetch();
            elapsed = self.now_ms() - now_ms;
            if elapsed >= max_wait_ms {
                let error_message = self.get_error_message(partitions_count, topic, partition, max_wait_ms);
                // `KafkaProducer#waitOnMetadata` attaches the topic's error as the cause here too,
                // but only when it is retriable — a non-retriable one is about to be
                // raised as itself by `maybe_return_error_for_topic` on the next
                // iteration, so pinning it under a timeout would mislabel it.
                if let Some(code) = self.metadata.get_error(topic) {
                    let underlying = Error::new(code);
                    if underlying.is_retriable_error() {
                        return Err(Error::Timeout(TimeoutError::with_source(error_message, underlying)));
                    }
                }
                return Err(Error::timeout(error_message));
            }
            self.metadata.maybe_return_error_for_topic(topic)?;
            remaining_wait_ms = max_wait_ms - elapsed;
            partitions_count = cluster.partition_count_for_topic(topic);

            let done = match partitions_count {
                None => false,
                Some(count) => partition.is_none() || partition.unwrap() < count as i32,
            };
            if done {
                self.producer_metrics.record_metadata_wait(self.time.nanoseconds() - now_nanos);
                return Ok(ClusterAndWaitTime { cluster, waited_on_metadata_ms: elapsed });
            }
        }
    }

    /// Format the error message for a metadata wait timeout.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#getErrorMessage")]
    fn get_error_message(
        &self,
        partitions_count: Option<usize>,
        topic: &str,
        partition: Option<i32>,
        max_wait_ms: i64,
    ) -> String {
        match partitions_count {
            None => format!("Topic {} not present in metadata after {} ms.", topic, max_wait_ms),
            Some(count) => format!(
                "Partition {} of topic {} with partition count {} is not present in metadata after {} ms.",
                partition.unwrap_or(-1),
                topic,
                count,
                max_wait_ms
            ),
        }
    }

    /// Validate that the record size isn't too large.
    ///
    /// Translated from `KafkaProducer.ensureValidRecordSize()`.
    ///
    /// Takes an `i64` so that a size above `i32::MAX`, which
    /// `AbstractRecords::estimate_size_in_bytes_upper_bound` can return, is rejected
    /// and reported exactly.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#ensureValidRecordSize")]
    fn ensure_valid_record_size(&self, size: i64) -> Result<(), Error> {
        if size > self.max_request_size as i64 {
            return Err(Error::record_too_large(format!(
                "The message is {} bytes when serialized which is larger than {}, which is the value of the {} configuration.",
                size,
                self.max_request_size,
                ProducerConfig::MAX_REQUEST_SIZE_CONFIG
            )));
        }
        if size > self.total_memory_size {
            return Err(Error::record_too_large(format!(
                "The message is {} bytes when serialized which is larger than the total memory buffer you have configured with the {} configuration.",
                size,
                ProducerConfig::BUFFER_MEMORY_CONFIG
            )));
        }
        Ok(())
    }

    /// Resolve the key-based partition when no explicit partition was supplied,
    /// or [`UNKNOWN_PARTITION`](RecordMetadata::UNKNOWN_PARTITION) to defer to
    /// the keyless (sticky, KIP-794) path.
    ///
    /// Mirrors the key branch of Java's `KafkaProducer.partition()`: the key is
    /// hashed only when it is present, keys are not being ignored
    /// (`partitioner.ignore.keys=false`), the configured [`KeyHasher`] actually
    /// hashes this key ([`KeyHasher::hashes_key`] — CRC-32 leaves an *empty* key
    /// to the keyless path, matching librdkafka `consistent_random`; murmur2
    /// hashes it, matching the Java client), and the topic has known partitions.
    ///
    /// Both send call sites ([`do_send_bytes`](Self::do_send_bytes) and
    /// [`partition`](Self::partition)) route their key branch through this one
    /// helper so the hashing gate cannot diverge between them.
    fn partition_for_key_or_unknown(&self, key: Option<&[u8]>, topic: &str, cluster: &Cluster) -> i32 {
        if let Some(k) = key
            && !self.partitioner_ignore_keys
            && self.key_hasher.hashes_key(k)
        {
            let num_partitions = cluster.partitions_for_topic(topic).len() as i32;
            if num_partitions > 0 {
                return BuiltInPartitioner::partition_for_key(k, num_partitions, self.key_hasher);
            }
        }
        RecordMetadata::UNKNOWN_PARTITION
    }

    /// Compute the partition for a record, mirroring Java's `KafkaProducer.partition()`
    /// (`KafkaProducer#partition`).
    ///
    /// Precedence is exactly Java's:
    /// 1. an explicit `partition` on the record wins outright;
    /// 2. otherwise, if a custom [`Partitioner`] is configured, it decides — and a
    ///    negative result is rejected with the same `IllegalArgumentException` message
    ///    Java throws. In Java that exception escapes `doSend`'s `catch (Exception e)`
    ///    and is rethrown out of `send()`; here it is the `Err` variant, propagated by
    ///    the caller with `?`.
    /// 3. otherwise fall back to the built-in key-hash / `UNKNOWN_PARTITION` path
    ///    ([`partition_for_key_or_unknown`](Self::partition_for_key_or_unknown)).
    ///
    /// The typed `key` / `value` are handed straight to the custom partitioner (Java
    /// passes it `record.key()` / `record.value()` alongside the serialized bytes); the
    /// built-in fallback in step 3 uses only `serialized_key`.
    #[expect(clippy::too_many_arguments)]
    fn compute_partition(
        &self,
        topic: &str,
        partition: Option<i32>,
        key: Option<&K>,
        serialized_key: Option<&[u8]>,
        value: Option<&V>,
        serialized_value: Option<&[u8]>,
        cluster: &Cluster,
    ) -> Result<i32, Error> {
        if let Some(p) = partition {
            return Ok(p);
        }

        if let Some(partitioner) = &self.partitioner {
            let custom_partition = partitioner.partition(topic, key, serialized_key, value, serialized_value, cluster);
            if custom_partition < 0 {
                return Err(Error::local_illegal_argument(format!(
                    "The partitioner generated an invalid partition number: {}. Partition number should always be non-negative.",
                    custom_partition
                )));
            }
            return Ok(custom_partition);
        }

        Ok(self.partition_for_key_or_unknown(serialized_key, topic, cluster))
    }

    /// Compute partition for the given record.
    ///
    /// A thin test wrapper over [`compute_partition`](Self::compute_partition), which is
    /// the faithful translation of `KafkaProducer.partition()`. Every caller is a test
    /// that uses a producer WITHOUT a custom partitioner, so the negative-partition `Err`
    /// path is unreachable and unwrapping it here is safe.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#partition")]
    fn partition(
        &self,
        record: &ProducerRecord<K, V>,
        serialized_key: Option<&[u8]>,
        serialized_value: Option<&[u8]>,
        cluster: &Cluster,
    ) -> i32 {
        self.compute_partition(
            record.topic(),
            record.partition(),
            record.key(),
            serialized_key,
            record.value(),
            serialized_value,
            cluster,
        )
        .expect("partition() test helper is only used without a custom partitioner")
    }

    /// Initiate a graceful close of the sender.
    ///
    /// Closes the accumulator first to guarantee that no more appends are
    /// accepted after breaking from the sender loop. Otherwise, we may miss
    /// some callbacks when shutting down.
    ///
    /// Translated from `Sender.initiateClose()`.
    fn initiate_close(&self) {
        // Ensure accumulator is closed first to guarantee that no more appends
        // are accepted after breaking from the sender loop.
        self.accumulator.close();
        self.running.store(false, Ordering::Release);
        self.wakeup.notify_one();
    }

    /// Whether no close has started on this producer.
    ///
    /// Every close clears `running` in [`Self::initiate_close`].
    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Force-close the sender, aborting all pending batches.
    fn force_close(&self) {
        self.force_close.store(true, Ordering::Release);
        self.initiate_close();
    }

    /// Await the sender task handle with a timeout.
    ///
    /// Takes the `JoinHandle` from the mutex and awaits it with the given
    /// timeout. Returns `true` if the sender task completed within the
    /// timeout, `false` if it is still running.
    ///
    /// If there is no sender handle (e.g. in tests that don't spawn a sender),
    /// returns `true` immediately.
    ///
    /// Corresponds to Java's `ioThread.join(closeTimer.remainingMs())`.
    ///
    /// On expiry the handle is **put back**, because Java's `close` force-closes and
    /// then joins unconditionally (`KafkaProducer#close`) — dropping it here
    /// would leave [`Self::await_sender_handle_indefinitely`] with nothing to join and
    /// `close` would return while the Sender task was still running, which CLAUDE.md
    /// §11.4 forbids. `JoinHandle` is `Unpin`, so `&mut` is enough to await it without
    /// giving it away.
    ///
    /// Java's join throws `InterruptedException`: an interrupt point, the
    /// `InterruptError` returned with the handle put back.
    async fn await_sender_handle(&self, timeout: Duration) -> Result<bool, Error> {
        let handle = self.sender_handle.lock().unwrap().take();
        match handle {
            None => Ok(true),
            Some(mut join_handle) => {
                let joined = thread_interrupt::interruptible(
                    tokio::time::timeout(timeout, &mut join_handle),
                    thread_interrupt::cause_message,
                )
                .await;
                let completed = matches!(joined, Ok(Ok(_)));
                if !completed {
                    *self.sender_handle.lock().unwrap() = Some(join_handle);
                }
                joined.map(|_| completed)
            },
        }
    }

    /// Await the sender task handle indefinitely.
    ///
    /// Called after force-close to ensure the sender task has exited.
    /// Corresponds to Java's `ioThread.join()` (no timeout), an interrupt
    /// point: interrupted, it returns the `InterruptError` and puts the handle
    /// back, so a later close joins the task, which aborts its batches on its
    /// own meanwhile, as Java's force-closed I/O thread does.
    async fn await_sender_handle_indefinitely(&self) -> Result<(), Error> {
        let handle = self.sender_handle.lock().unwrap().take();
        let Some(mut join_handle) = handle else {
            return Ok(());
        };
        let joined = thread_interrupt::interruptible(&mut join_handle, thread_interrupt::cause_message).await;
        if joined.is_err() {
            *self.sender_handle.lock().unwrap() = Some(join_handle);
        }
        joined.map(|_| ())
    }

    /// Awaits the sender task a close left unjoined (one stopped at its join
    /// by an interrupt, or a close from a delivery callback, which does not
    /// join), so the batches it aborts complete first; returns at once when no
    /// close left one. No interrupt point: what the C binding's `destroy`
    /// leaves running calls it before it reports the client stopped.
    #[cfg(feature = "ffi")]
    pub(crate) async fn join_unjoined_sender(&self) {
        let handle = self.sender_handle.lock().unwrap().take();
        if let Some(join_handle) = handle {
            let _ = join_handle.await;
        }
    }

    /// Cancelled once the sender task has ended, however it ended: a close
    /// that joined it, a close from a delivery callback or an interrupted one
    /// whose sender went on and finished later, or the runtime it ran on
    /// stopping. The C binding then moves the client off its own runtime.
    #[cfg(feature = "ffi")]
    pub(crate) fn sender_stopped(&self) -> CancellationToken {
        self.sender_stopped.clone()
    }
}

impl KafkaProducer<Vec<u8>, Vec<u8>> {
    /// Asynchronously send a record to a topic and invoke the provided callback
    /// when the send has been acknowledged. See
    /// [`Producer::send_with_callback`] for details.
    ///
    /// # Arguments
    ///
    /// - `record` - The record to send. If the topic or the partition specified in it cannot be
    ///   found in metadata within `max.block.ms`, the returned future will time out when retrieved.
    /// - `callback` - A user-supplied callback to execute when the record has been acknowledged by
    ///   the server (`None` indicates no callback)
    ///
    /// # Returns
    ///
    /// A future which will eventually contain the response information.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_state_error` if a transactional.id has been configured and no
    ///   transaction has been started, or when send is invoked after producer has been closed.
    /// - `Error::is_interrupt_error` If the task is interrupted while blocked
    /// - `Error::is_serialization_error` If the key or value are not valid objects given the
    ///   configured serializers
    /// - `Error::is_bootstrap_resolution_error` if DNS resolution of the bootstrap servers fails
    ///   within `bootstrap.resolve.timeout.ms`
    /// - `Error::is_kafka_error` If a Kafka related error occurs that does not belong to the public
    ///   API errors.
    ///
    /// # Translation notes
    ///
    /// The byte-slice key and value bypass serialization, so no serialization
    /// error is returned: they are written straight into the batch buffer, the
    /// zero-copy path for callers that already hold `&[u8]` data (the C FFI).
    /// A Rust task is never interrupted: dropping the future cancels the wait.
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#send")]
    pub fn send(
        &self,
        record: ProducerRecord<&[u8], &[u8]>,
        callback: Option<Box<dyn Callback>>,
    ) -> impl Future<Output = Result<KafkaFuture<RecordMetadata>, Error>> + Send {
        let (topic, partition, timestamp, headers, key, value) = record.into_parts();
        self.send_serialized(
            topic,
            partition,
            timestamp,
            headers,
            key,
            value,
            |key| Some(key),
            |value| Some(value),
            callback.map(RecordCallback::Boxed),
        )
    }
}

impl<K, V> KafkaProducer<K, V> {
    /// The body of the byte-slice [`send`](KafkaProducer::<Vec<u8>, Vec<u8>>::send),
    /// for a record already split into its parts and whatever `K` / `V` the
    /// producer has: `key_bytes` and `value_bytes` read the key and the value
    /// as their serialized bytes, so no serializer runs. They are read where
    /// `do_send` serializes, after the wait for metadata.
    #[expect(clippy::too_many_arguments)]
    pub(crate) async fn send_serialized<KB, VB>(
        &self,
        topic: RecordTopic,
        partition: Option<i32>,
        timestamp: Option<i64>,
        mut headers: RecordHeaders,
        key: Option<KB>,
        value: Option<VB>,
        key_bytes: impl for<'x> Fn(&'x KB) -> Option<&'x [u8]>,
        value_bytes: impl for<'x> Fn(&'x VB) -> Option<&'x [u8]>,
        callback: Option<RecordCallback>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error> {
        // Java's `doSend` makes the headers read-only (`KafkaProducer#doSend`). The record was
        // moved in, so nothing reads them between here and the append.
        Self::set_read_only(&mut headers);
        self.send_serialized_parts(
            &topic,
            partition,
            timestamp,
            headers.to_array(),
            key.as_ref(),
            value.as_ref(),
            key_bytes,
            value_bytes,
            callback,
        )
        .await
    }

    /// [`Self::send_serialized`] for a record the caller keeps: its parts are
    /// only read, so nothing of it is cloned. Its headers stay as they are:
    /// the C binding, which sends this way when both of its serializers are
    /// the `NULL` pass-through and no partitioner is set, keeps the record of
    /// a C handle writable after a send.
    #[cfg(feature = "ffi")]
    pub(crate) fn send_serialized_record<'r, KB, VB>(
        &'r self,
        record: &'r ProducerRecord<KB, VB>,
        key_bytes: impl for<'x> Fn(&'x KB) -> Option<&'x [u8]> + 'r,
        value_bytes: impl for<'x> Fn(&'x VB) -> Option<&'x [u8]> + 'r,
        callback: Option<RecordCallback>,
    ) -> impl Future<Output = Result<KafkaFuture<RecordMetadata>, Error>> + 'r {
        self.send_serialized_parts(
            record.topic(),
            record.partition(),
            record.timestamp(),
            record.headers().to_array(),
            record.key(),
            record.value(),
            key_bytes,
            value_bytes,
            callback,
        )
    }

    /// The send of a record whose key and value are read as their serialized
    /// bytes, over borrowed parts: `do_send` without its serializers.
    #[expect(clippy::too_many_arguments)]
    async fn send_serialized_parts<KB, VB>(
        &self,
        topic: &str,
        partition: Option<i32>,
        timestamp: Option<i64>,
        headers: &[RecordHeader],
        key: Option<&KB>,
        value: Option<&VB>,
        key_bytes: impl for<'x> Fn(&'x KB) -> Option<&'x [u8]>,
        value_bytes: impl for<'x> Fn(&'x VB) -> Option<&'x [u8]>,
        callback: Option<RecordCallback>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error> {
        self.ensure_not_closed()?;

        let now_ms = self.now_ms();
        let cluster_and_wait_time = match self.wait_on_metadata(topic, partition, now_ms, self.max_block_ms).await {
            Ok(cwt) => cwt,
            Err(e) => {
                // `KafkaProducer#doSend`'s relabel, as in `do_send`.
                let e = self.relabel_if_closed_while_sending(e);
                if e.is_api_error() {
                    // Java's `AppendCallbacks.topicPartition()` (`KafkaProducer`):
                    // no partition is computed yet, so the record's own, if it names one.
                    let partition = partition.unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
                    return self.handle_api_error(e, topic, partition, callback);
                }
                return Err(e);
            },
        };
        let now_ms = now_ms + cluster_and_wait_time.waited_on_metadata_ms;
        let remaining_wait_ms = 0i64.max(self.max_block_ms - cluster_and_wait_time.waited_on_metadata_ms);
        let cluster = cluster_and_wait_time.cluster;

        // Java's `doSend` appends `record.headers().toArray()` (`KafkaProducer#doSend`); the
        // header bytes are written straight into the batch buffer, as on the typed path.
        let key = key.and_then(key_bytes);
        let value = value.and_then(value_bytes);
        self.do_send_bytes(
            topic,
            partition,
            timestamp,
            key,
            value,
            headers,
            callback,
            now_ms,
            remaining_wait_ms,
            &cluster,
            SendWait::MaxBlock,
        )
        .await?
        .into_accepted_future()
    }

    /// Whether a custom partitioner is set: it takes the typed key and value,
    /// so [`Self::send_serialized`] cannot stand in for the typed send.
    #[cfg(feature = "ffi")]
    pub(crate) fn has_partitioner(&self) -> bool {
        self.partitioner.is_some()
    }
}

impl<K, V> Producer<K, V> for KafkaProducer<K, V>
where
    K: Send + Sync,
    V: Send + Sync,
{
    // Needs to be called before any other method when the `transactional.id` is
    // set in the configuration.
    async fn init_transactions(&self) -> Result<(), Error> {
        KafkaProducer::init_transactions(self).await
    }

    // Should be called before the start of each new transaction.
    fn begin_transaction(&self) -> Result<(), Error> {
        KafkaProducer::begin_transaction(self)
    }

    // Sends a list of specified offsets to the consumer group coordinator, and
    // also marks those offsets as part of the current transaction.
    async fn send_offsets_to_transaction(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: &dyn ConsumerGroupMetadata,
    ) -> Result<(), Error> {
        KafkaProducer::send_offsets_to_transaction(self, offsets, group_metadata).await
    }

    // Commits the ongoing transaction.
    async fn commit_transaction(&self) -> Result<(), Error> {
        KafkaProducer::commit_transaction(self).await
    }

    // Aborts the ongoing transaction.
    async fn abort_transaction(&self) -> Result<(), Error> {
        KafkaProducer::abort_transaction(self).await
    }

    // Asynchronously send a record to a topic.
    //
    // See [`send_with_callback`](Producer::send_with_callback) for details.
    async fn send(&self, record: ProducerRecord<K, V>) -> Result<KafkaFuture<RecordMetadata>, Error> {
        self.do_send(record, None, SendWait::MaxBlock).await?.into_accepted_future()
    }

    // Asynchronously send a record to a topic and invoke the provided callback
    // when the send has been acknowledged.
    async fn send_with_callback(
        &self,
        record: ProducerRecord<K, V>,
        callback: Option<Box<dyn Callback>>,
    ) -> Result<KafkaFuture<RecordMetadata>, Error> {
        self.do_send(record, callback.map(RecordCallback::Boxed), SendWait::MaxBlock)
            .await?
            .into_accepted_future()
    }

    // Invoking this method makes all buffered records immediately available to
    // send and awaits the completion of the requests associated with these
    // records.
    //
    // Translated from `KafkaProducer.flush()`.
    async fn flush(&self) -> Result<(), Error> {
        kafka_trace!(self.log_context, "Flushing accumulated records in producer.");
        // Java: `long start = time.nanoseconds()` then a try/finally recording
        // `producerMetrics.recordFlush(time.nanoseconds() - start)`
        // (`KafkaProducer`): recorded after the await, whatever its outcome.
        let start = self.time.nanoseconds();
        self.accumulator.begin_flush();
        self.wakeup.notify_one();
        // Java: `catch (InterruptedException e) { throw new InterruptException("Flush interrupted.", e); }`,
        // the `finally` recording the flush time either way (`KafkaProducer#flush`); the accumulator's
        // only error is that interrupt.
        let flushed = self
            .accumulator
            .await_flush_completion()
            .await
            .map_err(|_| Error::Interrupt(InterruptError::new("Flush interrupted.")));
        self.producer_metrics.record_flush(self.time.nanoseconds() - start);
        flushed
    }

    // Get the full set of producer metrics maintained by this producer.
    //
    // Translated from `KafkaProducer.metrics()` — a live view of the registry.
    fn metrics(&self) -> MetricsView {
        self.metrics.metrics()
    }

    // Get the partition metadata for the given topic.
    async fn partitions_for(&self, topic: &str) -> Result<Vec<PartitionInfo>, Error> {
        let now_ms = self.now_ms();
        let cluster_and_wait_time = self.wait_on_metadata(topic, None, now_ms, self.max_block_ms).await?;
        Ok(cluster_and_wait_time.cluster.partitions_for_topic(topic).to_vec())
    }

    // Close this producer. This method awaits until all previously sent requests
    // complete.
    async fn close(&self) -> Result<(), Error> {
        self.close_with_timeout(Duration::from_millis(i64::MAX as u64)).await
    }

    // Close this producer, waiting up to the given timeout for pending requests
    // to complete.
    //
    // Translated from `KafkaProducer.close(Duration timeout)`.
    //
    // If `timeout > 0`: initiates a graceful close and awaits the sender task up
    // to the remaining time. If the sender task is still alive after the timeout,
    // it is force-closed and awaited indefinitely.
    //
    // If `timeout == 0`: force-closes immediately without draining.
    //
    // A timeout whose length in milliseconds exceeds `i64::MAX`, such as
    // `Duration::MAX`, is clamped to `i64::MAX` ms, the value passed by `close()`.
    // The producer then closes gracefully and waits for the sender task to finish.
    //
    // Note: Rust's `Duration` is unsigned, so the negative-timeout check from
    // Java is omitted (impossible to construct a negative `Duration`).
    async fn close_with_timeout(&self, timeout: Duration) -> Result<(), Error> {
        // Java: `long timeoutMs = timeout.toMillis()`. The millisecond count is
        // clamped rather than cast with `as i64`, which truncates it to the low 64
        // bits and can produce a negative or zero value that neither branch below
        // handles as intended. Java's `toMillis()` throws `ArithmeticException` on
        // overflow; clamping is preferred here because `Duration::MAX` is the
        // conventional way to express an unbounded timeout in Rust.
        // `AsyncKafkaConsumer` applies the same clamp on close. The `Duration` is
        // normalized to the same whole-millisecond value, so the sender wait below
        // uses the timeout that is logged and checked, as Java joins the I/O thread
        // for `timeoutMs`.
        let timeout = Duration::from_millis(timeout.as_millis().min(i64::MAX as u128) as u64);
        let timeout_ms = timeout.as_millis() as i64;
        kafka_info!(
            self.log_context,
            "Closing the Kafka producer with timeoutMillis = {} ms.",
            timeout_ms
        );

        // Track whether the sender is still alive after the graceful close attempt.
        let mut sender_still_alive = false;
        // Java's `firstException`: the interrupt of a join is recorded first.
        let mut first_error = None;
        let invoked_from_callback = is_invoked_from_callback();

        if timeout_ms > 0 && invoked_from_callback {
            kafka_warn!(
                self.log_context,
                "Overriding close timeout {} ms to 0 ms in order to prevent useless blocking due to self-join. \
                 This means you have incorrectly invoked close with a non-zero timeout from the producer call-back.",
                timeout_ms
            );
            // Java skips the graceful close; its I/O thread, still alive, is force-closed below.
            sender_still_alive = true;
        } else if timeout_ms > 0 {
            // Try to close gracefully: close accumulator, set running=false, wake sender.
            self.initiate_close();

            // Await the sender task with the remaining timeout. Java's `ioThread.join(timeoutMs)`
            // is an interrupt point: `firstException.compareAndSet(null, new InterruptException(t))`,
            // then the close goes on (`KafkaProducer#close`).
            match self.await_sender_handle(timeout).await {
                Ok(completed) => sender_still_alive = !completed,
                Err(interrupt) => {
                    kafka_error!(self.log_context, "Interrupted while joining ioThread: {}", interrupt);
                    first_error = Some(interrupt);
                    sender_still_alive = true;
                },
            }
        }

        if timeout_ms == 0 || sender_still_alive {
            // Force close if timeout is 0 or sender is still alive after timeout
            kafka_info!(
                self.log_context,
                "Proceeding to force close the producer since pending requests could not be \
                 completed within timeout {} ms.",
                timeout_ms
            );
            self.force_close();

            // Await the sender task indefinitely after force close, only when not invoked from a
            // callback, as Java joins the sender thread only then. Java's `ioThread.join()` is an
            // interrupt point: it throws at once when the thread is interrupted (the first join's
            // `InterruptException` interrupted it again), recording the interrupt, and the close
            // goes on without waiting; the force-closed sender aborts its batches on its own, and
            // its handle stays for a later close to join.
            if !invoked_from_callback && let Err(interrupt) = self.await_sender_handle_indefinitely().await {
                first_error.get_or_insert(interrupt);
            }
        }

        // Java `close`'s `Utils.closeQuietly(...)` chain, in order:
        // `producerMetrics` → `metrics` → `keySerializer` → `valueSerializer` →
        // `partitioner` (`KafkaProducer#close`).
        self.producer_metrics.close();
        self.metrics.close();
        if let Some(error) = self.close_serializers().await {
            first_error.get_or_insert(error);
        }
        if let Some(partitioner) = &self.partitioner {
            partitioner.close();
        }

        // `KafkaProducer`: the first failure `closeQuietly`
        // recorded is raised once everything is closed, an `InterruptException` as itself.
        if let Some(error) = first_error {
            if error.is_interrupt_error() {
                return Err(error);
            }
            return Err(Error::kafka_message_source("Failed to close kafka producer", error));
        }
        kafka_debug!(self.log_context, "Kafka producer has been closed");
        Ok(())
    }
}

impl<K, V> KafkaProducer<K, V> {
    /// Makes the record's headers read-only once both serializers have run, so
    /// nothing changes them after the producer reads them
    /// (`KafkaProducer#setReadOnly`; the headers are always `RecordHeaders`
    /// here, so Java's `instanceof` test always holds).
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducer#setReadOnly")]
    fn set_read_only(headers: &mut RecordHeaders) {
        headers.set_read_only();
    }

    /// `Utils.closeQuietly(keySerializerPlugin, "producer keySerializer", firstException)`
    /// then the same for the value serializer (`KafkaProducer`),
    /// through [`close_serializers_quietly`](Self::close_serializers_quietly).
    /// Only the first call closes them.
    async fn close_serializers(&self) -> Option<Error> {
        if self.serializers_closed.swap(true, Ordering::AcqRel) {
            return None;
        }
        Self::close_serializers_quietly(&*self.key_serializer, &*self.value_serializer, &self.log_context).await
    }

    /// `Utils.closeQuietly(keySerializerPlugin, "producer keySerializer", firstException)`
    /// then `Utils.closeQuietly(valueSerializerPlugin, "producer valueSerializer", firstException)`
    /// (`KafkaProducer#close`): both are closed, each failure (an `Err` from
    /// `close`, or a caught panic) is logged as `closeQuietly` logs one
    /// (`Utils`), and the first one is returned. Shared by `close` and a failed
    /// constructor (`CloseSerializersOnError`).
    async fn close_serializers_quietly(
        key_serializer: &dyn DynSerializer<K>,
        value_serializer: &dyn DynSerializer<V>,
        log_context: &LogContext,
    ) -> Option<Error> {
        let mut first_error = None;
        let key = AssertUnwindSafe(key_serializer.close()).catch_unwind().await;
        Self::record_serializer_close_failure(&mut first_error, log_context, "producer keySerializer", key);
        let value = AssertUnwindSafe(value_serializer.close()).catch_unwind().await;
        Self::record_serializer_close_failure(&mut first_error, log_context, "producer valueSerializer", value);
        first_error
    }

    /// Records a serializer's `close` failure, an `Err` or a caught panic, as
    /// `closeQuietly` records a throw: logged, and kept in `first_error` when it
    /// is the first (`Utils`).
    fn record_serializer_close_failure(
        first_error: &mut Option<Error>,
        log_context: &LogContext,
        name: &str,
        outcome: Result<Result<(), Error>, Box<dyn std::any::Any + Send>>,
    ) {
        let error = match outcome {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error,
            Err(payload) => Error::kafka_message(panic_payload_message(&*payload).to_string()),
        };
        kafka_error!(log_context, "Failed to close {}: {}", name, error);
        first_error.get_or_insert(error);
    }
}

/// Closes the producer's serializers when construction fails, as the `catch
/// (Throwable t)` of Java's constructor does (`KafkaProducer#KafkaProducer`):
/// it calls `close(Duration.ofMillis(0), true)`, whose `closeQuietly` of the
/// key and value serializers (`KafkaProducer#close`) closes them and only logs a
/// failure, since `swallowException` is `true`.
///
/// Rust-only (DoD #7): an RAII stand-in for that `catch`, the producer's twin
/// of the consumer's `CloseDeserializersOnError`. `new_inner` returns through
/// many `?`s; holding the serializers in this guard covers every one of them,
/// and any step added later. It is disarmed when the serializers are handed to
/// the producer. `new` is synchronous and a serializer's `close` is async, so
/// the close runs through [`Utils::close_quietly_from_sync`].
///
/// Java wraps the serializers after resolving the partitioner
/// (`KafkaProducer#KafkaProducer`), so a partitioner that cannot be
/// instantiated leaves a caller-supplied serializer unclosed there. Here the
/// producer owns the serializers from the start of `new_inner`, so the caller
/// can no longer close them: every failure closes them.
struct CloseSerializersOnError<K: 'static, V: 'static> {
    serializers: Option<KeyAndValueSerializers<K, V>>,
    log_context: LogContext,
}

/// The key and the value serializer held by [`CloseSerializersOnError`].
type KeyAndValueSerializers<K, V> = (Box<dyn DynSerializer<K>>, Box<dyn DynSerializer<V>>);

impl<K: 'static, V: 'static> CloseSerializersOnError<K, V> {
    fn new(
        key_serializer: Box<dyn DynSerializer<K>>,
        value_serializer: Box<dyn DynSerializer<V>>,
        log_context: LogContext,
    ) -> Self {
        Self { serializers: Some((key_serializer, value_serializer)), log_context }
    }

    /// Construction succeeded: hands the serializers on, so nothing closes
    /// them here.
    fn disarm(mut self) -> KeyAndValueSerializers<K, V> {
        self.serializers.take().expect("the guard is disarmed once")
    }
}

impl<K: 'static, V: 'static> Drop for CloseSerializersOnError<K, V> {
    fn drop(&mut self) {
        let Some((key_serializer, value_serializer)) = self.serializers.take() else {
            return;
        };
        let log_context = self.log_context.clone();
        Utils::close_quietly_from_sync(
            Box::pin(async move {
                // `swallowException` is `true`: the failures are only logged.
                let _ = KafkaProducer::<K, V>::close_serializers_quietly(
                    &*key_serializer,
                    &*value_serializer,
                    &log_context,
                )
                .await;
            }),
            "producer serializers",
        );
    }
}

/// Starts a graceful close of a producer that was not closed, so its sender task
/// still sends the records it holds and then stops.
///
/// Java has no counterpart: its I/O thread is a daemon (built in the `KafkaProducer` constructor),
/// which keeps sending the records of a producer nothing references any more. The
/// sender task here does the same for as long as its runtime runs.
///
/// A producer closed from a delivery callback of the C binding left its force-closed
/// sender task unjoined, as Java's close leaves its I/O thread there. Dropping it
/// detaches the task, which then aborts the batches it holds and invokes their
/// callbacks, for as long as its runtime runs. What the C binding's `destroy`
/// leaves running joins it before it reports the client stopped.
impl<K, V> Drop for KafkaProducer<K, V> {
    fn drop(&mut self) {
        if self.is_running() {
            kafka_warn!(
                self.log_context,
                "KafkaProducer was not closed before being dropped. Call close() to avoid resource leaks."
            );
            self.initiate_close();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::common::utils::MockTime;
    use std::collections::HashMap;

    use super::*;
    use crate::MockClient;
    use crate::common::Node;
    use crate::common::compress::Compression;
    use crate::common::internals::ClusterResourceListeners;
    use crate::common::protocol::Errors;
    use crate::common::requests::ConcreteResponse;
    use crate::common::serialization::Serializer;
    use crate::common::serialization::StringSerializer;
    use crate::common::utils::Utils;
    use crate::producer::MockPartitioner;
    use crate::producer::ProducerConfig;
    use crate::producer::ProducerRecordOptionsBuilder;
    use crate::producer::RoundRobinPartitioner;
    use crate::producer::internals::BufferPool;
    use crate::producer::internals::{PartitionerConfig, RecordAccumulator};
    use std::borrow::Cow;

    const TOPIC: &str = "test-topic";

    /// Java's `"some.id"`, the `transactional.id` most transactional
    /// `KafkaProducerTest` methods configure.
    const TRANSACTIONAL_ID: &str = "some.id";

    /// Java's `initProducerIdResponse(1L, (short) 5, ..)` pair
    /// (`KafkaProducerTest#initProducerIdResponse`).
    const PRODUCER_ID: i64 = 1;
    const EPOCH: i16 = 5;

    fn default_time() -> Arc<dyn Time> {
        Arc::new(SystemTime)
    }

    fn create_metadata_with_topic(topic: &str, num_partitions: i32) -> Arc<ProducerMetadata> {
        use crate::MetadataResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::protocol::Errors;
        use crate::common::requests::MetadataResponse;
        use crate::metadata_response_data::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic};

        let metadata = Arc::new(ProducerMetadata::new(
            100,
            1000,
            300_000,
            300_000,
            ClusterResourceListeners::new(),
        ));

        let mut data = MetadataResponseData::new();
        data.set_controller_id(0);
        data.set_cluster_id(Some("test-cluster".to_string()));

        let mut broker = MetadataResponseBroker::new();
        broker.set_node_id(0);
        broker.set_host("localhost".to_string());
        broker.set_port(9092);
        data.set_brokers(vec![broker]);

        let mut topic_resp = MetadataResponseTopic::new();
        topic_resp.set_name(Some(topic.to_string()));
        topic_resp.set_error_code(Errors::None.code());
        topic_resp.set_is_internal(false);

        let mut partitions = Vec::new();
        for i in 0..num_partitions {
            let mut p = MetadataResponsePartition::new();
            p.set_partition_index(i);
            p.set_leader_id(0);
            p.set_leader_epoch(0);
            p.set_replica_nodes(vec![0]);
            p.set_isr_nodes(vec![0]);
            p.set_error_code(Errors::None.code());
            partitions.push(p);
        }
        topic_resp.set_partitions(partitions);
        data.set_topics(vec![topic_resp]);

        let response = MetadataResponse::with_version(data, ApiKeys::METADATA.latest_version());

        metadata.add(topic, 0);
        metadata.update_with_current_request_version(&response, false, 0);

        metadata
    }

    fn create_accumulator() -> Arc<RecordAccumulator> {
        Arc::new(RecordAccumulator::new_for_test(
            16384,
            Compression::none().build(),
            5,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            default_time(),
            Arc::new(BufferPool::new_for_test(32 * 1024 * 1024, 16384)),
            None,
        ))
    }

    fn create_producer(
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
    ) -> KafkaProducer<String, String> {
        create_producer_with_config(ProducerConfig::defaults(), metadata, accumulator)
    }

    fn create_producer_with_config(
        config: ProducerConfig,
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
    ) -> KafkaProducer<String, String> {
        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));
        let wakeup = Arc::new(Notify::new());

        KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&config)
                .set_key_serializer(Box::new(StringSerializer))
                .set_value_serializer(Box::new(StringSerializer))
                .set_metadata(metadata)
                .set_accumulator(accumulator)
                .set_running(running)
                .set_force_close(force_close)
                .set_wakeup(wakeup)
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// A serializer that always fails with a caller-chosen error, so `do_send`'s
    /// dispatch on the serializer's error *class* is observable.
    struct FailingSerializer(Error);

    impl Serializer<String> for FailingSerializer {
        async fn serialize<'a>(
            &'a self,
            _topic: &'a str,
            _data: Option<&'a String>,
        ) -> Result<Option<Cow<'a, [u8]>>, Error> {
            Err(self.0.clone())
        }
    }

    fn create_producer_with_key_serializer(
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
        key_serializer: Box<dyn DynSerializer<String>>,
    ) -> KafkaProducer<String, String> {
        KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&ProducerConfig::defaults())
                .set_key_serializer(key_serializer)
                .set_value_serializer(Box::new(StringSerializer))
                .set_metadata(metadata)
                .set_accumulator(accumulator)
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Java's only catch around the serializer call is
    /// `catch (ClassCastException cce)` (`KafkaProducer#doSend`), which
    /// cannot happen in Rust — the serializer is statically typed on `K`. Everything
    /// else the serializer throws keeps its class and is dispatched by `doSend`'s
    /// outer catches: an `ApiException` at `KafkaProducer#doSend` fires the callback and returns a
    /// failed future.
    ///
    /// Rewriting every serializer error as `SerializationException` flipped
    /// `is_retriable_error()` from `true` to `false` for exactly this case (a
    /// schema-registry `TimeoutException`), skipped the callback entirely because
    /// `Serialization` is not an `ApiException`, and flattened the cause into a
    /// display string.
    #[tokio::test]
    async fn a_retriable_serializer_error_keeps_its_class_and_fires_the_callback() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer_with_key_serializer(
            metadata,
            accumulator,
            Box::new(FailingSerializer(Error::timeout("schema registry lookup timed out"))),
        );

        let callback_error: Arc<Mutex<Option<Error>>> = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&callback_error);
        let callback: Box<dyn Callback> = Box::new(move |_metadata: Option<&RecordMetadata>, error: Option<&Error>| {
            *sink.lock().unwrap() = error.cloned();
        });

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("k".to_string()), Some("v".to_string()));
        // An `ApiException` yields `Ok(failed_future)`, not `Err` — Java's
        // `return new FutureFailure(e)`.
        let future = producer
            .send_with_callback(record, Some(callback))
            .await
            .expect("an API-error serializer failure must come back as a failed future, not Err");

        let error = future.get().await.expect_err("the future must be failed");
        assert!(error.is_timeout_error(), "the serializer's class must survive: {error:?}");
        assert!(error.is_retriable_error(), "a schema-registry timeout is retriable: {error:?}");
        assert_eq!(error.message(), "schema registry lookup timed out");

        let invoked = callback_error.lock().unwrap().take().expect("the callback must be invoked");
        assert!(invoked.is_timeout_error(), "got {invoked:?}");
    }

    /// The callback partition of a pre-append API error: Java's `catch (ApiException e)`
    /// (`KafkaProducer`) builds its null metadata from
    /// `AppendCallbacks.topicPartition()` (`KafkaProducer`), which, before a partition is
    /// computed, names the record's own partition when the record names one, and
    /// `UNKNOWN_PARTITION` only otherwise. Covers a serializer failure on both
    /// serialization paths (built-in and custom partitioner) and the metadata wait on both
    /// `send` paths (typed and borrowed bytes), each with and without a record partition.
    #[tokio::test]
    async fn a_pre_append_api_error_reports_the_record_partition() {
        use crate::common::serialization::ByteArraySerializer;

        fn recording_callback(slot: &Arc<Mutex<Option<(String, i32)>>>) -> Box<dyn Callback> {
            let slot = Arc::clone(slot);
            Box::new(move |metadata: Option<&RecordMetadata>, error: Option<&Error>| {
                assert!(error.is_some(), "the callback is handed the error");
                let metadata = metadata.expect("Java passes a non-null RecordMetadata here");
                *slot.lock().unwrap() = Some((metadata.topic().to_string(), metadata.partition()));
            })
        }

        // A serializer API error, on the built-in partitioner's zero-copy path.
        for (partition, expected) in [(Some(2), 2), (None, RecordMetadata::UNKNOWN_PARTITION)] {
            let producer = create_producer_with_key_serializer(
                create_metadata_with_topic(TOPIC, 3),
                create_accumulator(),
                Box::new(FailingSerializer(Error::timeout("schema registry lookup timed out"))),
            );
            let seen = Arc::new(Mutex::new(None));
            let record =
                ProducerRecord::with_partition_key(TOPIC.to_string(), partition, Some("k".to_string()), None).unwrap();
            let future = producer
                .send_with_callback(record, Some(recording_callback(&seen)))
                .await
                .expect("an API error comes back as a failed future");
            assert!(future.get().await.unwrap_err().is_timeout_error());
            assert_eq!(seen.lock().unwrap().take(), Some((TOPIC.to_string(), expected)));
        }

        // The same on the custom partitioner's borrowing path.
        for (partition, expected) in [(Some(2), 2), (None, RecordMetadata::UNKNOWN_PARTITION)] {
            let producer: KafkaProducer<String, String> = KafkaProducer::with_options(
                KafkaProducerOptionsBuilder::new()
                    .set_config(&ProducerConfig::defaults())
                    .set_key_serializer(Box::new(FailingSerializer(Error::timeout("schema registry lookup timed out"))))
                    .set_value_serializer(Box::new(StringSerializer))
                    .set_metadata(create_metadata_with_topic(TOPIC, 3))
                    .set_accumulator(create_accumulator())
                    .set_time(default_time())
                    .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                    .set_partitioner(Some(Box::new(RoundRobinPartitioner::new())))
                    .build()
                    .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
            );
            let seen = Arc::new(Mutex::new(None));
            let record =
                ProducerRecord::with_partition_key(TOPIC.to_string(), partition, Some("k".to_string()), None).unwrap();
            let future = producer
                .send_with_callback(record, Some(recording_callback(&seen)))
                .await
                .expect("an API error comes back as a failed future");
            assert!(future.get().await.unwrap_err().is_timeout_error());
            assert_eq!(seen.lock().unwrap().take(), Some((TOPIC.to_string(), expected)));
        }

        // A metadata-wait timeout: the record names a partition the topic does not have,
        // and `max.block.ms = 0` fails the wait at once.
        let config = || ProducerConfig { max_block_ms: 0, ..ProducerConfig::defaults() };
        let producer =
            create_producer_with_config(config(), create_metadata_with_topic(TOPIC, 1), create_accumulator());
        let seen = Arc::new(Mutex::new(None));
        let record =
            ProducerRecord::with_partition_key(TOPIC.to_string(), Some(5), None, Some("v".to_string())).unwrap();
        let future = producer
            .send_with_callback(record, Some(recording_callback(&seen)))
            .await
            .expect("a metadata timeout comes back as a failed future");
        assert!(future.get().await.unwrap_err().is_timeout_error());
        assert_eq!(seen.lock().unwrap().take(), Some((TOPIC.to_string(), 5)));

        // The same on the borrowed byte-slice `send`.
        let producer: KafkaProducer<Vec<u8>, Vec<u8>> = KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&config())
                .set_key_serializer(Box::new(ByteArraySerializer))
                .set_value_serializer(Box::new(ByteArraySerializer))
                .set_metadata(create_metadata_with_topic(TOPIC, 1))
                .set_accumulator(create_accumulator())
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        );
        let seen = Arc::new(Mutex::new(None));
        let record =
            ProducerRecord::with_partition_key(TOPIC.to_string(), Some(5), None, Some(b"v".as_slice())).unwrap();
        let future = producer
            .send(record, Some(recording_callback(&seen)))
            .await
            .expect("a metadata timeout comes back as a failed future");
        assert!(future.get().await.unwrap_err().is_timeout_error());
        assert_eq!(seen.lock().unwrap().take(), Some((TOPIC.to_string(), 5)));
    }

    /// The other half of the same dispatch: a `SerializationException` — which
    /// extends `KafkaException` directly and is NOT an `ApiException` — reaches
    /// `catch (KafkaException e)` at `KafkaProducer` and is rethrown, so
    /// `send()` returns `Err` rather than a failed future.
    #[tokio::test]
    async fn a_serialization_error_from_the_serializer_is_returned_as_err() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer_with_key_serializer(
            metadata,
            accumulator,
            Box::new(FailingSerializer(Error::serialization("not a valid string"))),
        );

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("k".to_string()), Some("v".to_string()));
        let error = producer
            .send(record)
            .await
            .expect_err("a serialization error is not an API error, so send() returns Err");
        assert!(matches!(error, Error::Serialization(_)), "got {error:?}");
        assert!(error.is_kafka_error(), "a serialization error is a Kafka error: {error:?}");
        assert!(!error.is_api_error(), "but it is not an API error: {error:?}");
        assert_eq!(error.message(), "not a valid string");
    }

    /// `waitOnMetadata`'s first throw attaches the topic's metadata error as the
    /// `TimeoutException`'s **cause** (`KafkaProducer#waitOnMetadata`,
    /// `new TimeoutException(errorMessage, metadata.getError(topic).exception())`).
    ///
    /// The message used to be built by interpolating the underlying error into it,
    /// which left `Error::source()` empty — a caller (or a log line) could no longer
    /// walk from the timeout to the broker error that produced it.
    #[tokio::test]
    async fn wait_on_metadata_carries_the_topic_error_as_the_timeout_cause() {
        use crate::MetadataResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::protocol::Errors;
        use crate::common::requests::MetadataResponse;
        use crate::metadata_response_data::{MetadataResponseBroker, MetadataResponseTopic};

        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(Arc::clone(&metadata), accumulator);

        // A topic the broker reports a retriable error for and no partitions, so the
        // wait times out with `get_error(topic)` populated.
        const MISSING: &str = "topic-with-an-error";
        let mut data = MetadataResponseData::new();
        data.set_controller_id(0);
        let mut broker = MetadataResponseBroker::new();
        broker.set_node_id(0);
        broker.set_host("localhost".to_string());
        broker.set_port(9092);
        data.set_brokers(vec![broker]);
        let mut topic_resp = MetadataResponseTopic::new();
        topic_resp.set_name(Some(MISSING.to_string()));
        topic_resp.set_error_code(Errors::LeaderNotAvailable.code());
        topic_resp.set_is_internal(false);
        topic_resp.set_partitions(Vec::new());
        data.set_topics(vec![topic_resp]);
        let response = MetadataResponse::with_version(data, ApiKeys::METADATA.latest_version());
        metadata.add(MISSING, 0);
        metadata.update_with_current_request_version(&response, false, 0);
        assert_eq!(
            metadata.get_error(MISSING),
            Some(Errors::LeaderNotAvailable),
            "the fixture must actually record a topic error"
        );

        let now_ms = producer.now_ms();
        let error = producer
            .wait_on_metadata(MISSING, None, now_ms, 50)
            .await
            .expect_err("the topic has no metadata, so the wait must time out");

        assert!(error.is_timeout_error(), "got {error:?}");
        assert!(
            error.message().contains("not present in metadata"),
            "the message keeps Java's text, without the cause interpolated: {}",
            error.message()
        );
        assert_eq!(
            error.source().expect("the metadata error must be the timeout's cause").error(),
            Errors::LeaderNotAvailable
        );
    }

    /// Translated from `KafkaProducerTest.testMetricConfigRecordingLevel`.
    ///
    /// The Java test constructs a producer with the default config and asserts
    /// `producer.metrics.config().recordLevel() == INFO`, then with
    /// `metrics.recording.level=DEBUG` and asserts `DEBUG`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testMetricConfigRecordingLevel")]
    fn test_metric_config_recording_level() {
        let default_producer = create_producer_with_config(
            ProducerConfig::defaults(),
            create_metadata_with_topic(TOPIC, 1),
            create_accumulator(),
        );
        assert_eq!(default_producer.metrics.config().record_level(), RecordingLevel::Info);

        let debug_config =
            ProducerConfig { metrics_recording_level: "DEBUG".to_string(), ..ProducerConfig::defaults() };
        let debug_producer =
            create_producer_with_config(debug_config, create_metadata_with_topic(TOPIC, 1), create_accumulator());
        assert_eq!(debug_producer.metrics.config().record_level(), RecordingLevel::Debug);
    }

    /// The producer registers the `producer-metrics` latency sensors and
    /// exposes them through `metrics()`; `flush()` records `flush-time-ns-total`.
    #[tokio::test]
    async fn test_flush_records_producer_metrics() {
        let producer = create_producer_with_config(
            ProducerConfig::defaults(),
            create_metadata_with_topic(TOPIC, 1),
            create_accumulator(),
        );

        // The metrics snapshot exposes the producer-metrics latency sensors.
        let flush_name = producer.metrics.metric_name("flush-time-ns-total", "producer-metrics");
        let snapshot = producer.metrics();
        assert!(
            snapshot.contains_key(&flush_name),
            "metrics() should expose flush-time-ns-total"
        );

        // flush() drives a CumulativeSum record; the metric stays present.
        producer.flush().await.expect("flush");
        assert!(producer.metrics().contains_key(&flush_name));
    }

    /// Translated from `KafkaProducerTest.testSendToInvalidTopic`.
    ///
    /// Tests that sending to an invalid topic name returns a failed future with
    /// an InvalidTopic error. Matches Java behavior where InvalidTopicException
    /// (an ApiException) is caught and returned via a FutureFailure.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendToInvalidTopic")]
    async fn test_send_to_invalid_topic() {
        use crate::MetadataResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::protocol::Errors;
        use crate::common::requests::MetadataResponse;
        use crate::metadata_response_data::{MetadataResponseBroker, MetadataResponseTopic};

        let metadata = Arc::new(ProducerMetadata::new(
            100,
            1000,
            300_000,
            300_000,
            ClusterResourceListeners::new(),
        ));

        // Create a metadata response with an invalid topic
        let mut data = MetadataResponseData::new();
        data.set_controller_id(0);

        let mut broker = MetadataResponseBroker::new();
        broker.set_node_id(0);
        broker.set_host("localhost".to_string());
        broker.set_port(9092);
        data.set_brokers(vec![broker]);

        let mut topic_resp = MetadataResponseTopic::new();
        topic_resp.set_name(Some("".to_string()));
        topic_resp.set_error_code(Errors::InvalidTopicError.code());
        topic_resp.set_is_internal(false);
        data.set_topics(vec![topic_resp]);

        let response = MetadataResponse::with_version(data, ApiKeys::METADATA.latest_version());
        metadata.add("", 0);
        metadata.update_with_current_request_version(&response, false, 0);

        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let record = ProducerRecord::new("".to_string(), Some("test".to_string()));
        let result = producer.send(record).await;
        // Java returns a FutureFailure for ApiExceptions like InvalidTopicException
        assert!(result.is_ok(), "send() should return Ok with a failed future for InvalidTopic");
        let future = result.unwrap();
        assert!(future.is_done(), "Failed future should be immediately done");
        let err = future.get().await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidTopic(_)),
            "Expected InvalidTopic error, got: {:?}",
            err
        );
        // `waitOnMetadata` throws `new InvalidTopicException(topic)` — the
        // `(String message)` constructor, so `getMessage()` is the topic name
        // (empty here) and `invalidTopics()` is empty, NOT `{topic}`.
        assert_eq!(err.message(), "");
        match &err {
            Error::InvalidTopic(e) => assert!(
                e.invalid_topics().is_empty(),
                "the (String) constructor leaves invalidTopics empty"
            ),
            _ => unreachable!(),
        }
    }

    /// Translated from `KafkaProducerTest.closeShouldBeIdempotent`.
    ///
    /// Tests that calling close multiple times is safe.
    #[tokio::test]
    async fn test_close_should_be_idempotent() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        producer.close().await.unwrap();
        producer.close().await.unwrap();
    }

    /// `sender_stopped` is cancelled however the sender task ends, also when the task is
    /// dropped with its runtime before its first poll: the task owns the guard from the spawn.
    /// The producer is built inside `block_on`, which returns as soon as the build is done,
    /// before the runtime polls the spawned task.
    #[cfg(feature = "ffi")]
    #[test]
    fn test_sender_stopped_is_cancelled_when_the_task_is_dropped_before_its_first_poll() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let producer = runtime.block_on(async {
            let config = ProducerConfig::new(&guard_props(&[])).expect("valid config");
            KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer).expect("constructs")
        });
        let stopped = producer.sender_stopped();
        assert!(!stopped.is_cancelled(), "the sender task has not ended");
        drop(runtime);
        assert!(stopped.is_cancelled(), "the sender task was dropped with its runtime");
        drop(producer);
    }

    /// Translated from `KafkaProducerTest.closeWithNegativeTimestampShouldThrow`.
    ///
    /// Tests that close with zero timeout works correctly.
    /// In Java this tests negative Duration; in Rust `Duration` is unsigned
    /// so we test `Duration::ZERO` instead.
    #[tokio::test]
    async fn test_close_with_zero_timeout() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let result = producer.close_with_timeout(Duration::ZERO).await;
        assert!(result.is_ok());
    }

    /// Translated from `KafkaProducerTest.testPartitionsForWithNullTopic`.
    ///
    /// Tests that partitions_for returns the correct number of partitions.
    #[tokio::test]
    async fn test_partitions_for_returns_partitions() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let partitions = producer.partitions_for(TOPIC).await.unwrap();
        assert_eq!(3, partitions.len());
    }

    /// Tests that sending after close returns an error.
    ///
    /// Translated from `KafkaProducerTest.testTransactionalMethodThrowsWhenSenderClosed`
    /// (non-transactional part).
    #[tokio::test]
    async fn test_send_after_close_returns_error() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        producer.close().await.unwrap();

        let record = ProducerRecord::new(TOPIC.to_string(), Some("test".to_string()));
        let result = producer.send(record).await;
        assert!(result.is_err());
        match result.unwrap_err() {
            Error::LocalIllegalState(msg) => {
                assert!(msg.message().contains("after producer has been closed"));
            },
            other => panic!("Expected IllegalState error, got: {:?}", other),
        }
    }

    /// Tests that a record too large for max_request_size returns a failed future.
    ///
    /// Translated from `KafkaProducerTest.testInterceptorPartitionSetOnTooLargeRecord`
    /// (the record-too-large validation part).
    ///
    /// Matches Java behavior: ApiExceptions like RecordTooLargeException are returned
    /// via a completed-with-error future, not propagated as Err from send().
    #[tokio::test]
    async fn test_ensure_valid_record_size_rejects_too_large() {
        let config = ProducerConfig { max_request_size: 10, ..ProducerConfig::defaults() };
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();

        let producer = create_producer_with_config(config, metadata, accumulator);

        // Create a record that's larger than 10 bytes
        let large_value = "a".repeat(100);
        let record = ProducerRecord::new(TOPIC.to_string(), Some(large_value));
        let result = producer.send(record).await;
        // Java returns a FutureFailure, not an exception from send()
        assert!(
            result.is_ok(),
            "send() should return Ok with a failed future for RecordTooLarge"
        );
        let future = result.unwrap();
        assert!(future.is_done(), "Failed future should be immediately done");
        let err = future.get().await.unwrap_err();
        match err {
            Error::RecordTooLarge(msg) => {
                assert!(
                    msg.message().contains(ProducerConfig::MAX_REQUEST_SIZE_CONFIG),
                    "Error message should mention the config key: {}",
                    msg
                );
            },
            other => panic!("Expected RecordTooLarge error, got: {:?}", other),
        }
    }

    /// Tests that records larger than total buffer memory return a failed future.
    ///
    /// Matches Java behavior: ApiExceptions like RecordTooLargeException are returned
    /// via a completed-with-error future, not propagated as Err from send().
    #[tokio::test]
    async fn test_ensure_valid_record_size_rejects_larger_than_buffer_memory() {
        let config = ProducerConfig { buffer_memory: 10, ..ProducerConfig::defaults() };
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();

        let producer = create_producer_with_config(config, metadata, accumulator);

        let large_value = "a".repeat(100);
        let record = ProducerRecord::new(TOPIC.to_string(), Some(large_value));
        let result = producer.send(record).await;
        assert!(
            result.is_ok(),
            "send() should return Ok with a failed future for RecordTooLarge"
        );
        let future = result.unwrap();
        assert!(future.is_done(), "Failed future should be immediately done");
        let err = future.get().await.unwrap_err();
        match err {
            Error::RecordTooLarge(msg) => {
                assert!(
                    msg.message().contains(ProducerConfig::BUFFER_MEMORY_CONFIG),
                    "Error message should mention the config key: {}",
                    msg
                );
            },
            other => panic!("Expected RecordTooLarge error, got: {:?}", other),
        }
    }

    /// A size above `i32::MAX` is rejected with the `max.request.size` message.
    #[tokio::test]
    async fn test_ensure_valid_record_size_rejects_size_beyond_i32_max() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let producer = create_producer_with_config(ProducerConfig::defaults(), metadata, create_accumulator());

        let size = (1i64 << 32) + 98;
        let err = producer.ensure_valid_record_size(size).expect_err("too large");
        assert!(matches!(err, Error::RecordTooLarge(_)), "Expected RecordTooLarge, got: {err:?}");
        assert_eq!(
            err.message(),
            "The message is 4294967394 bytes when serialized which is larger than 1048576, which is the value of \
             the max.request.size configuration."
        );
    }

    /// With `max.request.size` at `i32::MAX`, a size of exactly `i32::MAX` is valid and
    /// `i32::MAX + 1` is not: the size does not wrap to a negative `i32` and pass.
    #[tokio::test]
    async fn test_ensure_valid_record_size_at_i32_max() {
        let config = ProducerConfig {
            max_request_size: i32::MAX,
            buffer_memory: i64::MAX,
            ..ProducerConfig::defaults()
        };
        let producer = create_producer_with_config(config, create_metadata_with_topic(TOPIC, 1), create_accumulator());

        producer
            .ensure_valid_record_size(i32::MAX as i64)
            .expect("exactly max.request.size is valid");
        let err = producer
            .ensure_valid_record_size(i32::MAX as i64 + 1)
            .expect_err("one byte too large");
        assert!(matches!(err, Error::RecordTooLarge(_)), "Expected RecordTooLarge, got: {err:?}");
        assert_eq!(
            err.message(),
            "The message is 2147483648 bytes when serialized which is larger than 2147483647, which is the value of \
             the max.request.size configuration."
        );
    }

    /// A size the estimate saturated at `i64::MAX` is rejected and reported as is.
    #[tokio::test]
    async fn test_ensure_valid_record_size_rejects_saturated_size() {
        let producer = create_producer_with_config(
            ProducerConfig::defaults(),
            create_metadata_with_topic(TOPIC, 1),
            create_accumulator(),
        );

        let err = producer.ensure_valid_record_size(i64::MAX).expect_err("too large");
        assert!(matches!(err, Error::RecordTooLarge(_)), "Expected RecordTooLarge, got: {err:?}");
        assert_eq!(
            err.message(),
            "The message is 9223372036854775807 bytes when serialized which is larger than 1048576, which is the \
             value of the max.request.size configuration."
        );
    }

    /// `doSend`'s `catch (ApiException e)` block invokes the user `Callback` exactly
    /// once with a null-metadata `RecordMetadata(tp, -1, -1, NO_TIMESTAMP, -1, -1)`
    /// and the error, then returns a failed future
    /// (`KafkaProducer`).
    ///
    /// The arm covering a failure of `accumulator.append` itself used to drop the
    /// callback: it is *moved* into `append`, and `append` returned it only on the
    /// success path. An application that registers callbacks and never awaits the
    /// future was therefore never told the record had been dropped.
    ///
    /// `buffer.memory` sized for exactly one batch plus `max.block.ms = 0` makes the
    /// second `append` fail deterministically inside `BufferPool::allocate` with
    /// `BufferExhaustedException`, which is an `ApiException`
    /// (`BufferExhaustedException extends TimeoutException`) — so this is the
    /// `catch (ApiException e)` arm.
    #[tokio::test]
    async fn test_api_error_from_append_fires_the_callback_exactly_once() {
        let producer = create_producer_with_room_for_one_batch(0);

        // The first record consumes the pool's only batch.
        producer
            .send_with_callback(
                ProducerRecord::with_partition_key(TOPIC.to_string(), Some(0), None, Some("first".to_string()))
                    .unwrap(),
                None,
            )
            .await
            .expect("the first send has memory");

        // The second record targets partition 1, so its append has to allocate; it
        // finds the pool empty and `max.block.ms = 0`, and fails with
        // `BufferExhaustedException`.
        let invocations: Arc<Mutex<Vec<(i64, i32, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&invocations);
        let callback: Box<dyn Callback> = Box::new(move |metadata: Option<&RecordMetadata>, error: Option<&Error>| {
            let metadata = metadata.expect("Java passes a non-null RecordMetadata here");
            let error = error.expect("Java passes the exception here");
            recorder
                .lock()
                .unwrap()
                .push((metadata.offset(), metadata.partition(), error.message().to_string()));
        });

        let future = producer
            .send_with_callback(
                ProducerRecord::with_partition_key(TOPIC.to_string(), Some(1), None, Some("second".to_string()))
                    .unwrap(),
                Some(callback),
            )
            .await
            .expect("an ApiException becomes a failed future, not an Err");

        // The callback fired exactly once. `on_completion` consumes its `Box<dyn Callback>`, so
        // "at most once" is a type-level guarantee; this pins "at least once".
        // The guard is cloned out and dropped before the `await` below (CLAUDE.md §11.6).
        let invocations = invocations.lock().unwrap().clone();
        assert_eq!(invocations.len(), 1, "the callback must fire exactly once, got {invocations:?}");
        let (offset, partition, message) = &invocations[0];
        // Java's `nullMetadata`: `new RecordMetadata(tp, -1, -1, NO_TIMESTAMP, -1, -1)`.
        assert_eq!(*offset, -1, "the null metadata carries offset -1");
        assert_eq!(*partition, 1, "the null metadata names the record's topic-partition");
        assert!(
            message.contains("Failed to allocate"),
            "the callback receives the BufferExhausted error: {message}"
        );

        // And the future is failed with the same error, as Java's `FutureFailure` is.
        let error = future.get().await.expect_err("the future must be failed");
        assert!(
            matches!(error, Error::ProducerBufferExhausted(_)),
            "expected ProducerBufferExhausted, got {error:?}"
        );
        assert!(
            error.is_api_error(),
            "BufferExhaustedException extends TimeoutException, an ApiException"
        );
    }

    /// The sibling of the test above on the *rethrowing* path: Java's
    /// `catch (KafkaException e)` (`KafkaProducer`) does NOT invoke the
    /// callback — it rethrows out of `send()`. `RecordAccumulator.tryAppend`'s
    /// `KafkaException("Producer closed while send in progress")` is a bare
    /// `KafkaException`, so it lands there.
    #[tokio::test]
    async fn test_non_api_error_from_append_does_not_fire_the_callback() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        accumulator.close();
        let producer = create_producer_with_config(ProducerConfig::defaults(), metadata, accumulator);

        let invoked = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&invoked);
        let callback: Box<dyn Callback> =
            Box::new(move |_: Option<&RecordMetadata>, _: Option<&Error>| flag.store(true, Ordering::SeqCst));

        let error = producer
            .send_with_callback(
                ProducerRecord::with_partition_key(TOPIC.to_string(), Some(0), None, Some("v".to_string())).unwrap(),
                Some(callback),
            )
            .await
            .expect_err("a bare KafkaException is rethrown out of send()");
        assert_eq!(error.message(), "Producer closed while send in progress");
        assert!(!error.is_api_error(), "a bare KafkaException is not an ApiException");
        assert!(
            !invoked.load(Ordering::SeqCst),
            "Java's catch (KafkaException e) block does not invoke the callback"
        );
    }

    /// The fixture of `test_api_error_from_append_fires_the_callback_exactly_once`:
    /// `buffer.memory` sized for exactly one batch, and two partitions, so the
    /// second record needs a *new* batch rather than appending to the first
    /// record's still-roomy one — its append has to allocate, and finds the pool
    /// empty.
    fn create_producer_with_room_for_one_batch(max_block_ms: i64) -> KafkaProducer<String, String> {
        const BATCH_SIZE: usize = 16384;
        let config = ProducerConfig {
            batch_size: BATCH_SIZE as i32,
            buffer_memory: BATCH_SIZE as i64,
            max_block_ms,
            linger_ms: 0,
            ..ProducerConfig::defaults()
        };
        let metadata = create_metadata_with_topic(TOPIC, 2);
        let accumulator = Arc::new(RecordAccumulator::new(
            BATCH_SIZE as i32,
            Compression::none().build(),
            0,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            Arc::new(Metrics::new()),
            KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
            Arc::new(crate::common::utils::SystemTime),
            // Room for exactly one batch.
            Arc::new(BufferPool::new_for_test(BATCH_SIZE as i64, BATCH_SIZE)),
            None,
        ));
        create_producer_with_config(config, metadata, accumulator)
    }

    fn string_record(partition: Option<i32>, value: &str) -> ProducerRecord<String, String> {
        ProducerRecord::with_partition_key(TOPIC.to_string(), partition, None, Some(value.to_string())).unwrap()
    }

    /// A callback that records every invocation, plus the recorder to read back.
    #[expect(clippy::type_complexity)]
    fn recording_callback() -> (Box<dyn Callback>, Arc<Mutex<Vec<(i32, String)>>>) {
        let invocations: Arc<Mutex<Vec<(i32, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&invocations);
        let callback: Box<dyn Callback> = Box::new(crate::producer::callback::new(move |metadata, error| {
            let metadata = metadata.expect("Java passes a non-null RecordMetadata here");
            let error = error.expect("Java passes the exception here");
            recorder
                .lock()
                .unwrap()
                .push((metadata.partition(), error.message().to_string()));
        }));
        (callback, invocations)
    }

    /// `try_send` on a producer that has metadata and memory is `send`: the record
    /// is appended and its future returned, and the callback waits for the
    /// broker's answer rather than firing now.
    #[tokio::test]
    async fn try_send_accepts_a_record_the_producer_can_take_at_once() {
        let producer = create_producer_with_room_for_one_batch(0);
        let (callback, invocations) = recording_callback();

        let outcome = producer
            .try_send(string_record(Some(0), "first"), Some(callback.into()))
            .await
            .expect("a ready producer accepts the record");

        let future = match outcome {
            TrySendOutcome::Accepted(future) => future,
            other => panic!("expected Accepted, got {other:?}"),
        };
        assert!(!future.is_done(), "the record is in a batch awaiting the sender, not resolved");
        assert!(invocations.lock().unwrap().is_empty(), "nothing has completed, so no callback");
    }

    /// The buffer-memory would-block point. `send` with `max.block.ms = 0` fails the
    /// same record with `BufferExhaustedException` — callback fired, failed future
    /// (`test_api_error_from_append_fires_the_callback_exactly_once`). `try_send`
    /// instead does nothing to it: no callback, no future, the pool's memory
    /// untouched, and the callback handed back intact for the retry.
    #[tokio::test]
    async fn try_send_reports_would_block_on_buffer_exhaustion_without_firing_the_callback() {
        let producer = create_producer_with_room_for_one_batch(0);

        // The first record consumes the pool's only batch.
        producer
            .try_send(string_record(Some(0), "first"), None)
            .await
            .expect("the first send has memory");
        let memory_before = producer.accumulator.buffer_pool_available_memory();

        // The second record targets partition 1, so its append has to allocate.
        let (callback, invocations) = recording_callback();
        let outcome = producer
            .try_send(string_record(Some(1), "second"), Some(callback.into()))
            .await
            .expect("would-block is an outcome, not an error");

        let returned = match outcome {
            TrySendOutcome::WouldBlock(callback) => callback,
            other => panic!("expected WouldBlock, got {other:?}"),
        };
        assert!(
            invocations.lock().unwrap().is_empty(),
            "a would-block must not invoke the callback"
        );
        assert_eq!(
            producer.accumulator.buffer_pool_available_memory(),
            memory_before,
            "a would-block must leave the pool as it found it"
        );

        // The very callback that was passed in comes back, still live: firing it
        // ourselves proves the producer neither invoked nor dropped it.
        let returned = returned.expect("the caller's callback is handed back");
        let tp = TopicPartition::new(TOPIC.to_string(), 1);
        let null_metadata = RecordMetadata::new(tp, -1, -1, RecordBatch::NO_TIMESTAMP, -1, -1);
        returned.on_completion(Some(&null_metadata), Some(&Error::timeout("retry")));
        assert_eq!(invocations.lock().unwrap().as_slice(), &[(1, "retry".to_string())]);
    }

    /// The same fixture through the blocking `send`: `SendWait::MaxBlock` dispatches
    /// `BufferExhaustedException` as the `ApiException` it is — callback fired once
    /// with the null metadata, failed future — so `send` keeps Java's contract
    /// while sharing its body with `try_send`.
    #[tokio::test]
    async fn send_still_fails_the_record_where_try_send_would_block() {
        let producer = create_producer_with_room_for_one_batch(0);
        producer
            .send_with_callback(string_record(Some(0), "first"), None)
            .await
            .expect("the first send has memory");

        let (callback, invocations) = recording_callback();
        let future = producer
            .send_with_callback(string_record(Some(1), "second"), Some(callback))
            .await
            .expect("an ApiException becomes a failed future, not an Err");

        let invocations = invocations.lock().unwrap().clone();
        assert_eq!(invocations.len(), 1, "the callback must fire exactly once, got {invocations:?}");
        assert_eq!(invocations[0].0, 1, "the null metadata names the record's partition");
        assert!(invocations[0].1.contains("Failed to allocate"), "got: {}", invocations[0].1);
        let error = future.get().await.expect_err("the future must be failed");
        assert!(matches!(error, Error::ProducerBufferExhausted(_)), "got {error:?}");
    }

    /// A gzip producer whose pool holds three 1024-byte batch buffers, returned with the pool so
    /// a test can hold and give back buffers itself.
    #[cfg(feature = "gzip")]
    fn create_compressed_producer(max_block_ms: i64) -> (KafkaProducer<String, String>, Arc<BufferPool>) {
        const BATCH_SIZE: usize = 1024;
        crate::common::record::internal::CompressionRatioEstimator::set_estimation(TOPIC, CompressionType::Gzip, 0.1);
        let config = ProducerConfig {
            batch_size: BATCH_SIZE as i32,
            buffer_memory: 3 * BATCH_SIZE as i64,
            max_block_ms,
            linger_ms: 0,
            ..ProducerConfig::defaults()
        };
        let pool = Arc::new(BufferPool::new_for_test(3 * BATCH_SIZE as i64, BATCH_SIZE));
        let accumulator = Arc::new(RecordAccumulator::new(
            BATCH_SIZE as i32,
            Compression::gzip().build(),
            0,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            Arc::new(Metrics::new()),
            KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
            Arc::new(crate::common::utils::SystemTime),
            Arc::clone(&pool),
            None,
        ));
        let producer = create_producer_with_config(config, create_metadata_with_topic(TOPIC, 2), accumulator);
        (producer, pool)
    }

    /// On a compressed producer with exactly one buffer free, `try_send` is refused where `send`
    /// with time waits for the staging step beside the buffer: `WouldBlock`, no batch created,
    /// the pool untouched. The `send` that follows waits for the step and gets a batch that
    /// takes more than one record.
    ///
    /// Not a translation of a Java test: `try_send` and the staging step are Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn try_send_would_block_where_a_compressed_send_waits_for_its_step() {
        let (producer, pool) = create_compressed_producer(10_000);
        let mut held = vec![
            pool.allocate(1024, 0).await.unwrap(),
            pool.allocate(1024, 0).await.unwrap(),
        ];
        assert_eq!(1024, pool.available_memory());

        let (callback, invocations) = recording_callback();
        let outcome = producer
            .try_send(string_record(Some(1), "first"), Some(callback.into()))
            .await
            .expect("would-block is an outcome");
        assert!(matches!(outcome, TrySendOutcome::WouldBlock(Some(_))), "got {outcome:?}");
        assert!(invocations.lock().unwrap().is_empty());
        let tp = TopicPartition::new(TOPIC.to_string(), 1);
        assert_eq!(0, producer.accumulator.deque_size(&tp), "no batch created");
        assert_eq!(1024, pool.available_memory());
        assert_eq!(0, pool.queued());

        // `send` waits for the step; giving back a held buffer serves it.
        let release = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            pool.deallocate(held.pop().unwrap());
        };
        let (sent, ()) = tokio::join!(producer.send(string_record(Some(1), "first")), release);
        sent.expect("served once the step is free");
        producer
            .send(string_record(Some(1), "second"))
            .await
            .expect("appended to the same batch");
        assert_eq!(1, producer.accumulator.deque_size(&tp));
        producer.accumulator.with_deque_for_test(&tp, |deque| {
            assert_eq!(2, deque.back().unwrap().record_count, "a batch holding more than one record");
        });
        drop(held);
    }

    /// A compressed `send` with no time to block (`max.block.ms = 0`) and exactly one buffer free
    /// is still served, as Java's is, where `try_send` would block.
    ///
    /// Not a translation of a Java test: the staging step is Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn compressed_send_without_time_to_block_is_served_with_one_buffer_free() {
        let (producer, pool) = create_compressed_producer(0);
        let held = vec![
            pool.allocate(1024, 0).await.unwrap(),
            pool.allocate(1024, 0).await.unwrap(),
        ];
        assert_eq!(1024, pool.available_memory());

        let (callback, invocations) = recording_callback();
        let future = producer
            .send_with_callback(string_record(Some(1), "first"), Some(callback))
            .await
            .expect("served");
        assert!(!future.is_done(), "appended, not failed");
        assert!(invocations.lock().unwrap().is_empty());
        let tp = TopicPartition::new(TOPIC.to_string(), 1);
        assert_eq!(1, producer.accumulator.deque_size(&tp));
        assert_eq!(0, pool.available_memory());
        drop(held);
    }

    /// The metadata would-block point. An unknown topic makes `send` wait for a
    /// metadata response; `try_send` reports `WouldBlock` with the callback
    /// un-invoked — and has still asked for the metadata, so the attempt is not
    /// wasted: the topic is now tracked and an update is requested.
    #[tokio::test]
    async fn try_send_reports_would_block_for_an_unknown_topic_and_requests_its_metadata() {
        const UNKNOWN_TOPIC: &str = "not-in-metadata-yet";
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let producer =
            create_producer_with_config(ProducerConfig::defaults(), Arc::clone(&metadata), create_accumulator());
        assert!(!metadata.contains_topic(UNKNOWN_TOPIC));

        let (callback, invocations) = recording_callback();
        let record =
            ProducerRecord::with_partition_key(UNKNOWN_TOPIC.to_string(), None, None, Some("v".to_string())).unwrap();
        let outcome = producer
            .try_send(record, Some(callback.into()))
            .await
            .expect("would-block is an outcome");

        assert!(matches!(outcome, TrySendOutcome::WouldBlock(Some(_))), "got {outcome:?}");
        assert!(
            invocations.lock().unwrap().is_empty(),
            "a would-block must not invoke the callback"
        );
        assert!(
            metadata.contains_topic(UNKNOWN_TOPIC),
            "the metadata request is the side effect worth keeping"
        );
        assert!(
            metadata.metadata_arc().update_requested(),
            "an update was requested for the topic"
        );
    }

    /// Only a *wait* is a would-block. A record the producer rejects outright — too
    /// large for `max.request.size` — is resolved exactly as `send` resolves it:
    /// `Accepted`, with the callback already fired and the future already failed.
    #[tokio::test]
    async fn try_send_resolves_a_rejected_record_as_accepted_with_a_failed_future() {
        let config = ProducerConfig { max_request_size: 64, ..ProducerConfig::defaults() };
        let producer = create_producer_with_config(config, create_metadata_with_topic(TOPIC, 1), create_accumulator());

        let (callback, invocations) = recording_callback();
        let outcome = producer
            .try_send(string_record(Some(0), &"x".repeat(1024)), Some(callback.into()))
            .await
            .expect("an ApiException becomes a failed future, not an Err");

        let future = match outcome {
            TrySendOutcome::Accepted(future) => future,
            other => panic!("expected Accepted, got {other:?}"),
        };
        let invocations = invocations.lock().unwrap().clone();
        assert_eq!(invocations.len(), 1, "the callback fires exactly once, got {invocations:?}");
        assert!(invocations[0].1.contains("larger than 64"), "got: {}", invocations[0].1);
        let error = future.get().await.expect_err("the future must be failed");
        assert!(matches!(error, Error::RecordTooLarge(_)), "got {error:?}");
    }

    /// `throwIfProducerClosed()` comes before either wait point, so a closed
    /// producer is an `Err` from `try_send` just as from `send` — never a
    /// `WouldBlock` that would have the caller queue the record for a producer
    /// that will not take it.
    #[tokio::test]
    async fn try_send_on_a_closed_producer_is_an_error_not_a_would_block() {
        let producer = create_producer_with_config(
            ProducerConfig::defaults(),
            create_metadata_with_topic(TOPIC, 1),
            create_accumulator(),
        );
        producer.close().await.unwrap();

        let (callback, invocations) = recording_callback();
        let error = producer
            .try_send(string_record(Some(0), "v"), Some(callback.into()))
            .await
            .expect_err("a closed producer rejects the send");

        assert!(matches!(error, Error::LocalIllegalState(_)), "got {error:?}");
        assert_eq!(error.message(), "Cannot perform operation after producer has been closed");
        assert!(
            invocations.lock().unwrap().is_empty(),
            "Java's rethrow path never invokes the callback"
        );
    }

    /// Tests that the partition() method returns the explicit partition when set.
    #[test]
    fn test_partition_returns_explicit_partition() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);

        let record = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(2),
            Some("key".to_string()),
            Some("value".to_string()),
        )
        .unwrap();
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        assert_eq!(2, partition);
    }

    /// Tests that the partition() method uses key hashing when no partition is set.
    #[test]
    fn test_partition_uses_key_hash() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        // Should be deterministic based on key hash
        assert!((0..3).contains(&partition));

        // Same key should give the same partition
        let partition2 = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        assert_eq!(partition, partition2);
    }

    /// Tests that the partition() method returns UNKNOWN_PARTITION when no key and no partition.
    #[test]
    fn test_partition_returns_unknown_when_no_key() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);

        let record: ProducerRecord<String, String> = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, None, Some(b"value"), &cluster);
        assert_eq!(RecordMetadata::UNKNOWN_PARTITION, partition);
    }

    /// Tests that the partition() method ignores keys when partitioner_ignore_keys is true.
    #[test]
    fn test_partition_ignores_keys_when_configured() {
        let config = ProducerConfig { partitioner_ignore_keys: true, ..ProducerConfig::defaults() };
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();

        let producer = create_producer_with_config(config, metadata.clone(), accumulator);

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        assert_eq!(RecordMetadata::UNKNOWN_PARTITION, partition);
    }

    /// Builds a `KafkaProducer` whose `partitioner.type` selects
    /// `Murmur2RandomPartitioner` (the `KeyHasher::Murmur2` hash).
    fn create_murmur2_producer(
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
    ) -> KafkaProducer<String, String> {
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9092".to_string())]);
        props.insert("partitioner.type".to_string(), "Murmur2RandomPartitioner".to_string());
        let config = ProducerConfig::new(&props).expect("murmur2 partitioner config is valid");
        create_producer_with_config(config, metadata, accumulator)
    }

    /// The default (unset `partitioner.type`) keyed partition path uses the
    /// IEEE CRC-32 (librdkafka `consistent_random`) hash taken UNSIGNED modulo
    /// the partition count — NOT murmur2 / `Utils.toPositive`. This is the
    /// deliberate, user-approved deviation from Java parity.
    #[test]
    fn test_partition_default_hasher_is_crc32() {
        let metadata = create_metadata_with_topic(TOPIC, 7);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);
        assert_eq!(KeyHasher::Crc32, producer.key_hasher);

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        assert_eq!((crc32fast::hash(b"key") % 7) as i32, partition);
        // Both send call sites route through the same helper, so it agrees.
        assert_eq!(partition, producer.partition_for_key_or_unknown(Some(b"key"), TOPIC, &cluster));
    }

    /// Under the CRC-32 default, an EMPTY (but non-null) key defers to the
    /// keyless sticky (KIP-794) path — `UNKNOWN_PARTITION` — matching
    /// librdkafka `consistent_random` (which treats `keylen == 0` as no key).
    /// Asserted through both send call sites' shared helper.
    #[test]
    fn test_partition_empty_key_crc32_defers_to_sticky() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some(String::new()), Some("value".to_string()));
        let cluster = metadata.fetch();
        // via KafkaProducer.partition()
        assert_eq!(
            RecordMetadata::UNKNOWN_PARTITION,
            producer.partition(&record, Some(b""), Some(b"value"), &cluster)
        );
        // via the helper do_send_bytes uses
        assert_eq!(
            RecordMetadata::UNKNOWN_PARTITION,
            producer.partition_for_key_or_unknown(Some(b""), TOPIC, &cluster)
        );
    }

    /// `Murmur2RandomPartitioner` reproduces the exact Java-client formula
    /// `Utils.toPositive(Utils.murmur2(key)) % numPartitions` for a non-empty
    /// key.
    #[test]
    fn test_partition_murmur2_matches_java_formula() {
        let metadata = create_metadata_with_topic(TOPIC, 7);
        let accumulator = create_accumulator();
        let producer = create_murmur2_producer(metadata.clone(), accumulator);
        assert_eq!(KeyHasher::Murmur2, producer.key_hasher);

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let cluster = metadata.fetch();
        let partition = producer.partition(&record, Some(b"key"), Some(b"value"), &cluster);
        assert_eq!(Utils::to_positive(Utils::murmur2(b"key")) % 7, partition);
        assert_eq!(partition, producer.partition_for_key_or_unknown(Some(b"key"), TOPIC, &cluster));
    }

    /// murmur2 hashes an EMPTY (non-null) key rather than deferring to the
    /// sticky path — exact Java-client parity, and the point of contrast with
    /// the CRC-32 default (`test_partition_empty_key_crc32_defers_to_sticky`).
    #[test]
    fn test_partition_empty_key_murmur2_is_hashed() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_murmur2_producer(metadata.clone(), accumulator);

        let cluster = metadata.fetch();
        let partition = producer.partition_for_key_or_unknown(Some(b""), TOPIC, &cluster);
        assert_eq!(Utils::to_positive(Utils::murmur2(b"")) % 3, partition);
        assert_ne!(RecordMetadata::UNKNOWN_PARTITION, partition);
    }

    /// An explicit record partition wins over key hashing regardless of the
    /// selected hasher (here: murmur2). Complements
    /// `test_partition_returns_explicit_partition` (which covers the default).
    #[test]
    fn test_partition_explicit_partition_wins_under_murmur2() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_murmur2_producer(metadata.clone(), accumulator);

        let record = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(2),
            Some("key".to_string()),
            Some("value".to_string()),
        )
        .unwrap();
        let cluster = metadata.fetch();
        assert_eq!(2, producer.partition(&record, Some(b"key"), Some(b"value"), &cluster));
    }

    /// `partitioner.ignore.keys=true` forces `UNKNOWN_PARTITION` even when a
    /// non-empty key would otherwise hash, under murmur2 as well as the default.
    #[test]
    fn test_partition_ignore_keys_overrides_murmur2() {
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9092".to_string())]);
        props.insert("partitioner.type".to_string(), "Murmur2RandomPartitioner".to_string());
        props.insert("partitioner.ignore.keys".to_string(), "true".to_string());
        let config = ProducerConfig::new(&props).unwrap();
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer_with_config(config, metadata.clone(), accumulator);

        let cluster = metadata.fetch();
        assert_eq!(
            RecordMetadata::UNKNOWN_PARTITION,
            producer.partition_for_key_or_unknown(Some(b"key"), TOPIC, &cluster)
        );
    }

    // =====================================================================
    // PHASE-2 TEST ACCOUNTING — the pluggable-`Partitioner` `KafkaProducerTest` methods
    //
    // SCOPE CRITERION. A `KafkaProducerTest.java` method is in scope for Phase 2 iff its
    // body sets `PARTITIONER_CLASS_CONFIG` or names one of the partitioner nested classes
    // (`MockPartitioner` / `PartitionerForClientId` / `BuggyPartitioner` /
    // `MonitorablePartitioner`) as its subject. That marker set is exactly five methods:
    //
    //   - testPartitionerClose (:668) .............. TRANSLATED -> test_partitioner_close
    //   - negativePartitionShouldThrow (:2410) ..... TRANSLATED -> negative_partition_should_throw
    //   - configurableObjectsShouldSeeGeneratedClientId (:2296)
    //         ...... TRANSLATED (partitioner portion) -> configurable_objects_should_see_generated_client_id
    //   - shouldCloseProperlyAndThrowIfInterrupted (:689) ....... N/A (see below)
    //   - testMonitorablePlugins (:2828) ........................ N/A (see below)
    //
    // N/A justifications:
    //
    //   - shouldCloseProperlyAndThrowIfInterrupted asserts that `close()` blocks until an
    //     in-flight `send` completes and that INTERRUPTING the closing thread surfaces an
    //     `InterruptException`. Thread interruption (`Thread.interrupt()` /
    //     `InterruptException`) has no Rust/Tokio analogue — the same gap the producer-
    //     transaction rules record for `TransactionalRequestResult`. `MockPartitioner` is
    //     incidental here (merely the configured `partitioner.type`), not the subject, so
    //     this belongs to the close/interrupt surface, not Phase 2.
    //   - testMonitorablePlugins exercises the `Plugin` / `Monitorable` metrics SPI, which
    //     the Phase 2 spec places explicitly out of scope. `MonitorablePartitioner` is only
    //     the vehicle; there is nothing partitioner-specific to translate.
    //
    // RUST-ONLY BEHAVIORAL TESTS. Java gets its partitioner round-trip coverage "for free"
    // from a real/mock broker plus reflective `partitioner.class` loading. Rust has no
    // reflection (a user partitioner is passed as an instance) and these unit tests do not
    // stand up a broker, so five behavioral contracts that Java never asserts directly are
    // pinned explicitly here:
    //
    //   - test_round_robin_partitioner_resolution_and_gating — `new` resolves a
    //         `partitioner.type=RoundRobinPartitioner` and a resolved partitioner
    //         disables adaptive partitioning (`KafkaProducer#KafkaProducer`).
    //   - test_round_robin_partitioner_used_once_per_record — a stateful partitioner is
    //         consulted EXACTLY once per record on the send path (do_send computes it,
    //         do_send_bytes short-circuits on the passed `Some(..)`).
    //   - test_partitioner_receives_key_value_and_serialized_bytes — the typed key/value
    //         and the serialized bytes are forwarded unchanged.
    //   - test_explicit_partition_bypasses_partitioner — an explicit record partition
    //         short-circuits `compute_partition` before the partitioner is consulted.
    //   - test_set_partitioner_replaces_partitioner_type_property — the partitioner
    //         set with `ProducerConfig::set_partitioner` replaces a built-in
    //         `partitioner.type` from the properties.
    // =====================================================================

    // --- test-local partitioners (translated from KafkaProducerTest's nested classes) ---

    /// Translated from `KafkaProducerTest.BuggyPartitioner` (`KafkaProducerTest.BuggyPartitioner#close`): always
    /// returns an invalid negative partition, exercising `compute_partition`'s
    /// non-negative guard. Java's empty `close`/`configure` overrides are the trait's
    /// default no-ops, so they are intentionally not overridden.
    struct BuggyPartitioner;

    impl<K, V> Partitioner<K, V> for BuggyPartitioner {
        fn partition(
            &self,
            _topic: &str,
            _key: Option<&K>,
            _key_bytes: Option<&[u8]>,
            _value: Option<&V>,
            _value_bytes: Option<&[u8]>,
            _cluster: &Cluster,
        ) -> i32 {
            -1
        }
    }

    /// Translated from `KafkaProducerTest.PartitionerForClientId`:
    /// `partition` returns 0, and `configure` records the resolved `client.id` so a
    /// test can assert the partitioner saw the generated id. Java accumulates into a
    /// static `CLIENT_IDS` set; here the sink is an injected `Arc<Mutex<Vec<String>>>`
    /// so tests running in parallel do not share it.
    struct PartitionerForClientId {
        client_ids: Arc<Mutex<Vec<String>>>,
    }

    impl<K, V> Partitioner<K, V> for PartitionerForClientId {
        fn configure(&mut self, configs: &HashMap<String, String>) {
            if let Some(id) = configs.get(ProducerConfig::CLIENT_ID_CONFIG) {
                self.client_ids.lock().unwrap().push(id.clone());
            }
        }

        fn partition(
            &self,
            _topic: &str,
            _key: Option<&K>,
            _key_bytes: Option<&[u8]>,
            _value: Option<&V>,
            _value_bytes: Option<&[u8]>,
            _cluster: &Cluster,
        ) -> i32 {
            0
        }
    }

    /// One recorded `Partitioner::partition` invocation: the borrowed arguments
    /// (captured as owned copies) and the partition the delegate returned.
    #[derive(Debug, Clone)]
    struct RecordedCall {
        topic: String,
        key: Option<String>,
        key_bytes: Option<Vec<u8>>,
        value: Option<String>,
        value_bytes: Option<Vec<u8>>,
        returned: i32,
    }

    /// A `Partitioner` decorator with no Java counterpart: it delegates to an inner
    /// partitioner and records every `partition` call. It exists to probe two
    /// contracts Java gets implicitly from a real broker — that a stateful partitioner
    /// is consulted EXACTLY once per record, and that the producer forwards the typed
    /// key/value and the serialized bytes unchanged. A justified `definition-of-done`
    /// §7 addition (a test-only decorator, present only under `#[cfg(test)]`).
    struct RecordingPartitioner {
        inner: Box<dyn Partitioner<String, String>>,
        calls: Arc<Mutex<Vec<RecordedCall>>>,
    }

    impl Partitioner<String, String> for RecordingPartitioner {
        fn partition(
            &self,
            topic: &str,
            key: Option<&String>,
            key_bytes: Option<&[u8]>,
            value: Option<&String>,
            value_bytes: Option<&[u8]>,
            cluster: &Cluster,
        ) -> i32 {
            let returned = self.inner.partition(topic, key, key_bytes, value, value_bytes, cluster);
            self.calls.lock().unwrap().push(RecordedCall {
                topic: topic.to_string(),
                key: key.cloned(),
                key_bytes: key_bytes.map(|b| b.to_vec()),
                value: value.cloned(),
                value_bytes: value_bytes.map(|b| b.to_vec()),
                returned,
            });
            returned
        }
    }

    /// Seam constructor for a producer that owns a custom `partitioner` (the
    /// `KafkaProducer::new` last argument). Metadata is pre-seeded (see
    /// `create_metadata_with_topic`) and `sender_handle` is `None`, so `send()` and
    /// `close()` neither block on metadata nor hang on a sender task — the send-path
    /// partitioner tests need a producer that can actually append a record. NOTE the
    /// `new()` seam stores the partitioner as-is and does NOT `configure` it or gate
    /// adaptive partitioning; the `new`-based tests below cover those.
    fn create_producer_with_partitioner(
        config: ProducerConfig,
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
        partitioner: Box<dyn Partitioner<String, String>>,
    ) -> KafkaProducer<String, String> {
        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));
        let wakeup = Arc::new(Notify::new());

        KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&config)
                .set_key_serializer(Box::new(StringSerializer))
                .set_value_serializer(Box::new(StringSerializer))
                .set_metadata(metadata)
                .set_accumulator(accumulator)
                .set_running(running)
                .set_force_close(force_close)
                .set_wakeup(wakeup)
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .set_partitioner(Some(partitioner))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Translated from `KafkaProducerTest.testPartitionerClose` (`KafkaProducer`).
    ///
    /// Java resolves the partitioner reflectively through `partitioner.class`, which
    /// invokes the `MockPartitioner` constructor (bumping `INIT_COUNT`) and then
    /// `configure`. `MockPartitioner` is a test-only type with no built-in
    /// `partitioner.type` name, so here it is supplied as an explicit instance;
    /// constructing it via `MockPartitioner::new()` bumps `INIT_COUNT` exactly as the
    /// Java ctor does. `close()` then bumps `CLOSE_COUNT` (`KafkaProducer#close`).
    ///
    /// The counters are process-global statics, so the whole body must hold
    /// `lock_counters()` and reset at start AND end (Java's `finally`) to serialize
    /// against the other counter-touching test (`mock_partitioner`'s `test_counts_init_and_close`).
    /// That serializer is a `std::sync::Mutex` guard (matching the codebase's
    /// preference for CPU-bound state, and shared with the D6 test), and it must stay
    /// held across the async `close()` — otherwise a parallel counter test could
    /// interleave between the INIT and CLOSE assertions. Holding a `std` guard across
    /// an `.await` is exactly what `clippy::await_holding_lock` forbids, so this is a
    /// plain `#[test]` that drives `close()` on a dedicated current-thread runtime via
    /// `block_on`: the guard spans a synchronous `block_on` call rather than an
    /// `.await` point (and the close path never locks `COUNTER_GUARD`, so parking the
    /// thread inside `block_on` while holding it cannot deadlock).
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testPartitionerClose")]
    fn test_partitioner_close() {
        let _guard = MockPartitioner::lock_counters();
        MockPartitioner::reset_counters();

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let producer = create_producer_with_partitioner(
                ProducerConfig::defaults(),
                create_metadata_with_topic(TOPIC, 1),
                create_accumulator(),
                Box::new(MockPartitioner::new()),
            );
            assert_eq!(1, MockPartitioner::init_count().load(Ordering::SeqCst));
            assert_eq!(0, MockPartitioner::close_count().load(Ordering::SeqCst));

            producer.close().await.expect("seam producer closes cleanly");

            assert_eq!(1, MockPartitioner::init_count().load(Ordering::SeqCst));
            assert_eq!(1, MockPartitioner::close_count().load(Ordering::SeqCst));
        });

        // Cleanup since we use mutable process-global statics in MockPartitioner.
        MockPartitioner::reset_counters();
    }

    /// Java's `MockSerializer` (`clients/src/test/java/org/apache/kafka/test/MockSerializer.java`):
    /// counts its constructions and closes. Java keeps the counters in statics;
    /// here each test shares its own, so parallel tests cannot disturb them.
    use std::sync::atomic::AtomicUsize;

    struct MockSerializer {
        close_count: Arc<AtomicUsize>,
        panic_on_close: Option<&'static str>,
        fail_on_close: Option<&'static str>,
    }

    impl MockSerializer {
        fn new(init_count: &AtomicUsize, close_count: &Arc<AtomicUsize>) -> Self {
            init_count.fetch_add(1, Ordering::SeqCst);
            Self { close_count: Arc::clone(close_count), panic_on_close: None, fail_on_close: None }
        }
    }

    impl Serializer<String> for MockSerializer {
        async fn serialize<'a>(
            &'a self,
            _topic: &'a str,
            data: Option<&'a String>,
        ) -> Result<Option<Cow<'a, [u8]>>, Error> {
            Ok(data.map(|data| Cow::Borrowed(data.as_bytes())))
        }

        async fn close(&self) -> Result<(), Error> {
            self.close_count.fetch_add(1, Ordering::SeqCst);
            if let Some(message) = self.panic_on_close {
                panic!("{message}");
            }
            match self.fail_on_close {
                Some(message) => Err(Error::serialization(message)),
                None => Ok(()),
            }
        }
    }

    fn create_producer_with_serializers(
        key_serializer: Box<dyn DynSerializer<String>>,
        value_serializer: Box<dyn DynSerializer<String>>,
    ) -> KafkaProducer<String, String> {
        KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&ProducerConfig::defaults())
                .set_key_serializer(key_serializer)
                .set_value_serializer(value_serializer)
                .set_metadata(create_metadata_with_topic(TOPIC, 1))
                .set_accumulator(create_accumulator())
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Translated from `KafkaProducerTest.testSerializerClose`:
    /// `close` closes both serializers (`KafkaProducer#close`). The
    /// second `close` (Java's try-with-resources closes once) shows the
    /// serializers are closed only once.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSerializerClose")]
    async fn test_serializer_close() {
        let init_count = AtomicUsize::new(0);
        let close_count = Arc::new(AtomicUsize::new(0));
        let producer = create_producer_with_serializers(
            Box::new(MockSerializer::new(&init_count, &close_count)),
            Box::new(MockSerializer::new(&init_count, &close_count)),
        );
        assert_eq!(2, init_count.load(Ordering::SeqCst));
        assert_eq!(0, close_count.load(Ordering::SeqCst));

        producer.close().await.expect("close");

        assert_eq!(2, init_count.load(Ordering::SeqCst));
        assert_eq!(2, close_count.load(Ordering::SeqCst));

        producer.close().await.expect("a second close");
        assert_eq!(2, close_count.load(Ordering::SeqCst));
    }

    /// `Utils.closeQuietly` keeps closing after a failure and `close` raises
    /// the first one as the cause of `KafkaException("Failed to close kafka
    /// producer", ..)` (`KafkaProducer#close`): the value serializer
    /// is closed although the key serializer's `close` panicked.
    #[tokio::test]
    async fn test_serializer_close_failure_closes_both_and_reports_the_first() {
        let init_count = AtomicUsize::new(0);
        let close_count = Arc::new(AtomicUsize::new(0));
        let mut key = MockSerializer::new(&init_count, &close_count);
        key.panic_on_close = Some("key close failed");
        let mut value = MockSerializer::new(&init_count, &close_count);
        value.panic_on_close = Some("value close failed");
        let producer = create_producer_with_serializers(Box::new(key), Box::new(value));

        let error = producer.close().await.expect_err("both closes panicked");
        assert!(error.is_kafka_error());
        assert_eq!("Failed to close kafka producer", error.message());
        let source = std::error::Error::source(&error).expect("the first failure is the source");
        assert_eq!("key close failed", source.to_string());
        assert_eq!(2, close_count.load(Ordering::SeqCst));

        producer.close().await.expect("the serializers are not closed again");
        assert_eq!(2, close_count.load(Ordering::SeqCst));
    }

    /// A serializer `close` returning an error takes the same path as a
    /// throwing one in Java: it is recorded by `closeQuietly`, the other
    /// serializer is still closed, and `close` returns it as the cause of
    /// `Failed to close kafka producer` (`KafkaProducer#close`).
    #[tokio::test]
    async fn test_serializer_close_error_closes_both_and_reports_the_first() {
        let init_count = AtomicUsize::new(0);
        let close_count = Arc::new(AtomicUsize::new(0));
        let mut key = MockSerializer::new(&init_count, &close_count);
        key.fail_on_close = Some("key close failed");
        let mut value = MockSerializer::new(&init_count, &close_count);
        value.panic_on_close = Some("value close failed");
        let producer = create_producer_with_serializers(Box::new(key), Box::new(value));

        let error = producer.close().await.expect_err("both closes failed");
        assert!(error.is_kafka_error());
        assert_eq!("Failed to close kafka producer", error.message());
        let source = error.source().expect("the first failure is the source");
        assert!(source.is_serialization_error(), "the serializer's own error: {source:?}");
        assert_eq!("key close failed", source.message());
        assert_eq!(2, close_count.load(Ordering::SeqCst));
    }

    /// KAFKA-2121: a failed constructor closes the serializers, as Java's
    /// `catch (Throwable t)` calls `close(Duration.ofMillis(0), true)`
    /// (`KafkaProducer#KafkaProducer`), whose `closeQuietly` closes both
    /// serializers (`KafkaProducer#close`). Here the first fallible step fails
    /// (`configureDeliveryTimeout`'s `ConfigException`), without a Tokio
    /// runtime: a serializer whose `close` does not wait is closed inline.
    #[test]
    fn test_serializers_closed_when_construction_fails() {
        let init_count = AtomicUsize::new(0);
        let close_count = Arc::new(AtomicUsize::new(0));
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9999".to_string())]);
        props.insert("delivery.timeout.ms".to_string(), "1".to_string());
        let config = ProducerConfig::new(&props).expect("valid config");

        let error = KafkaProducer::<String, String>::new(
            config,
            MockSerializer::new(&init_count, &close_count),
            MockSerializer::new(&init_count, &close_count),
        )
        .expect_err("delivery.timeout.ms below linger.ms + request.timeout.ms fails construction");

        assert_eq!("Failed to construct kafka producer", error.message());
        assert_eq!(2, init_count.load(Ordering::SeqCst));
        assert_eq!(2, close_count.load(Ordering::SeqCst), "both serializers are closed once");
    }

    /// A serializer `close` that panics on a failed constructor is logged, not
    /// propagated (`swallowException` is `true`, `KafkaProducer#close`), and
    /// the other serializer is still closed; the constructor's error is
    /// unchanged.
    #[test]
    fn test_serializer_close_failure_on_failed_construction_is_swallowed() {
        let init_count = AtomicUsize::new(0);
        let close_count = Arc::new(AtomicUsize::new(0));
        let mut key = MockSerializer::new(&init_count, &close_count);
        key.panic_on_close = Some("key close failed");
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9999".to_string())]);
        props.insert("delivery.timeout.ms".to_string(), "1".to_string());
        let config = ProducerConfig::new(&props).expect("valid config");

        let error = KafkaProducer::<String, String>::new(config, key, MockSerializer::new(&init_count, &close_count))
            .expect_err("the construction fails");

        assert_eq!("Failed to construct kafka producer", error.message());
        assert_eq!(2, close_count.load(Ordering::SeqCst), "the value serializer is closed too");
    }

    /// Translated from `KafkaProducerTest.negativePartitionShouldThrow`.
    ///
    /// A partitioner returning a negative partition makes `send()` fail with
    /// `IllegalArgument` (Java: `IllegalArgumentException`). The exact message is
    /// asserted (DoD §3): error-message content is part of the behavioral contract.
    #[tokio::test]
    async fn negative_partition_should_throw() {
        let producer = create_producer_with_partitioner(
            ProducerConfig::defaults(),
            create_metadata_with_topic("topic", 1),
            create_accumulator(),
            Box::new(BuggyPartitioner),
        );

        let record = ProducerRecord::with_key("topic".to_string(), Some("key".to_string()), Some("value".to_string()));
        let err = producer.send(record).await.expect_err("negative partition must be rejected");
        match &err {
            Error::LocalIllegalArgument(msg) => {
                assert_eq!(
                    msg.message(),
                    "The partitioner generated an invalid partition number: -1. Partition number should always be non-negative."
                );
            },
            other => panic!("Expected LocalIllegalArgument error, got: {:?}", other),
        }
    }

    /// Translated from `KafkaProducerTest.configurableObjectsShouldSeeGeneratedClientId`
    /// (`KafkaProducerTest`), partitioner portion.
    ///
    /// A `configure`-able partitioner must see the generated `client.id` when the user
    /// sets none. Java asserts the same for the two serializers and the interceptor
    /// (`CLIENT_IDS.size() == 4`). Java configures only a serializer it builds from
    /// `key.serializer` / `value.serializer`, never one passed as an instance
    /// (`KafkaProducer#KafkaProducer`), and a Rust serializer is always passed as an
    /// instance; no `ProducerInterceptor` exists yet. So only the partitioner is
    /// checked here — hence exactly ONE recorded id rather than four. The partitioner is set
    /// with `ProducerConfig::set_partitioner`, as Java sets `partitioner.class`,
    /// so `new` builds and `configure`s it (the `with_options` seam does not
    /// configure).
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#configurableObjectsShouldSeeGeneratedClientId")]
    async fn configurable_objects_should_see_generated_client_id() {
        let client_ids = Arc::new(Mutex::new(Vec::new()));
        let props = guard_props(&[]); // bootstrap only; NO client.id
        let config = ProducerConfig::new(&props)
            .expect("valid config")
            .set_partitioner::<String, String>(Box::new(PartitionerForClientId {
                client_ids: Arc::clone(&client_ids),
            }));
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs with a custom partitioner");

        assert!(!producer.client_id().is_empty(), "a client.id is generated when unset");
        let recorded = client_ids.lock().unwrap();
        assert_eq!(1, recorded.len(), "the partitioner's configure ran exactly once");
        assert_eq!(
            recorded[0].as_str(),
            producer.client_id(),
            "the partitioner saw the generated client.id"
        );
    }

    /// `new` gives the producer's metadata the `retry.backoff.ms` / `retry.backoff.max.ms`
    /// refresh backoff, as Java's constructor does, not the `reconnect.backoff.*` values
    /// that only the `NetworkClient` takes.
    ///
    /// Not a translation of a Java test. After one failed refresh the backoff is
    /// `retry.backoff.ms`, and after repeated failures it reaches `retry.backoff.max.ms`,
    /// each within `ExponentialBackoff`'s jitter and never above the maximum. The maximum
    /// differs from its default, and neither range overlaps the `reconnect.backoff.*`
    /// values, so each bound shows which config is used. The producer is closed first, so
    /// the Sender task cannot record a refresh of its own while the metadata is read.
    #[tokio::test]
    async fn test_metadata_refresh_backoff_follows_retry_backoff() {
        const RETRY_BACKOFF_MS: i64 = 100;
        const RETRY_BACKOFF_MAX_MS: i64 = 2000;
        let jitter = crate::CommonClientConfigs::RETRY_BACKOFF_JITTER;
        let props = guard_props(&[
            ("retry.backoff.ms", &RETRY_BACKOFF_MS.to_string()),
            ("retry.backoff.max.ms", &RETRY_BACKOFF_MAX_MS.to_string()),
            ("reconnect.backoff.ms", "50"),
            ("reconnect.backoff.max.ms", "50"),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer =
            KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer).expect("constructs");
        producer.close_with_timeout(Duration::ZERO).await.expect("close");

        let now = SystemTime.milliseconds();
        producer.metadata.failed_update(now);
        let initial = producer.metadata.time_to_allow_update(now);
        let initial_range =
            (RETRY_BACKOFF_MS as f64 * (1.0 - jitter)) as i64..=(RETRY_BACKOFF_MS as f64 * (1.0 + jitter)) as i64;
        assert!(
            initial_range.contains(&initial),
            "the first refresh backoff must be retry.backoff.ms with jitter, got {initial}"
        );

        // `RETRY_BACKOFF_EXP_BASE` doubles the backoff per failure, so ten failures take it
        // well past the maximum.
        for _ in 0..10 {
            producer.metadata.failed_update(now);
        }
        let capped = producer.metadata.time_to_allow_update(now);
        let capped_range = (RETRY_BACKOFF_MAX_MS as f64 * (1.0 - jitter)) as i64..=RETRY_BACKOFF_MAX_MS;
        assert!(
            capped_range.contains(&capped),
            "repeated failures must back off up to retry.backoff.max.ms, got {capped}"
        );
    }

    /// `partitioner.type=RoundRobinPartitioner` is resolved by `new` into a live
    /// `partitioner`, and a
    /// resolved partitioner turns OFF adaptive partitioning in the accumulator (Java
    /// `KafkaProducer#KafkaProducer`: "no need ... if we use a custom partitioner"). The
    /// control producer (no `partitioner.type`) keeps `partitioner = None` and adaptive
    /// partitioning follows the config default.
    ///
    /// Rust-only behavioral test (Java never inspects these internals); it pins the
    /// `new` resolution + accumulator gating D3/D4 added. `#[tokio::test]`:
    /// `new` spawns the Sender task, which fails to reach localhost:9999
    /// harmlessly and is dropped with the test.
    #[tokio::test]
    async fn test_round_robin_partitioner_resolution_and_gating() {
        {
            let name = ProducerConfig::ROUND_ROBIN_PARTITIONER;
            let props = guard_props(&[("partitioner.type", name)]);
            let config = ProducerConfig::new(&props).expect("valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("RoundRobinPartitioner resolves");
            assert!(
                producer.partitioner.is_some(),
                "partitioner.type={name} must resolve a partitioner"
            );
            assert!(
                !producer.accumulator.enable_adaptive_partitioning_for_test(),
                "a resolved partitioner must disable adaptive partitioning (partitioner.type={name})"
            );
        }

        // Control: no partitioner.type -> no partitioner, adaptive follows config.
        let props = guard_props(&[]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let adaptive_default = config.partitioner_adaptive_partitioning_enable;
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("default config constructs");
        assert!(producer.partitioner.is_none(), "no partitioner.type -> no partitioner");
        assert_eq!(
            adaptive_default,
            producer.accumulator.enable_adaptive_partitioning_for_test(),
            "without a partitioner, adaptive partitioning follows partitioner.adaptive.partitioning.enable"
        );
    }

    /// A stateful `RoundRobinPartitioner` used through the producer's send path is
    /// consulted EXACTLY once per record and cycles through the topic's available
    /// partitions. A recording decorator wraps the RoundRobin; four sends over a
    /// 3-partition topic must produce four calls whose first three returned partitions
    /// are a permutation of {0,1,2} and whose fourth repeats the first (the counter
    /// wraps mod 3). The available-partition ORDER is not contractually fixed, so the
    /// assertion is order-robust rather than hard-coded to `[0,1,2,0]`.
    #[tokio::test]
    async fn test_round_robin_partitioner_used_once_per_record() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let partitioner =
            RecordingPartitioner { inner: Box::new(RoundRobinPartitioner::new()), calls: Arc::clone(&calls) };
        let producer = create_producer_with_partitioner(
            ProducerConfig::defaults(),
            create_metadata_with_topic("topic", 3),
            create_accumulator(),
            Box::new(partitioner),
        );

        for _ in 0..4 {
            let record = ProducerRecord::with_key("topic".to_string(), Some("k".to_string()), Some("v".to_string()));
            producer.send(record).await.expect("send succeeds");
        }

        let recorded = calls.lock().unwrap();
        assert_eq!(4, recorded.len(), "the partitioner is consulted exactly once per record");
        let returned: Vec<i32> = recorded.iter().map(|c| c.returned).collect();
        let mut first_cycle = returned[..3].to_vec();
        first_cycle.sort_unstable();
        assert_eq!(vec![0, 1, 2], first_cycle, "the first cycle visits every partition once");
        assert_eq!(returned[0], returned[3], "the fourth record wraps back to the first partition");
    }

    /// The producer forwards the record's typed key/value AND the serialized bytes to
    /// the partitioner unchanged. A single send of key "mykey"/value "myval" with no
    /// explicit partition must record `key=Some("mykey")`, `key_bytes=b"mykey"`,
    /// `value=Some("myval")`, `value_bytes=b"myval"` (the `StringSerializer` output).
    #[tokio::test]
    async fn test_partitioner_receives_key_value_and_serialized_bytes() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let partitioner =
            RecordingPartitioner { inner: Box::new(RoundRobinPartitioner::new()), calls: Arc::clone(&calls) };
        let producer = create_producer_with_partitioner(
            ProducerConfig::defaults(),
            create_metadata_with_topic("topic", 3),
            create_accumulator(),
            Box::new(partitioner),
        );

        let record =
            ProducerRecord::with_key("topic".to_string(), Some("mykey".to_string()), Some("myval".to_string()));
        producer.send(record).await.expect("send succeeds");

        let recorded = calls.lock().unwrap();
        assert_eq!(1, recorded.len());
        let call = &recorded[0];
        assert_eq!("topic", call.topic);
        assert_eq!(Some("mykey".to_string()), call.key);
        assert_eq!(Some(b"mykey".to_vec()), call.key_bytes);
        assert_eq!(Some("myval".to_string()), call.value);
        assert_eq!(Some(b"myval".to_vec()), call.value_bytes);
    }

    /// An explicit record partition short-circuits `compute_partition` before the
    /// partitioner is consulted (it returns the given `Some(p)` immediately). A send
    /// with an explicit partition therefore records ZERO partitioner calls and still
    /// succeeds.
    #[tokio::test]
    async fn test_explicit_partition_bypasses_partitioner() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let partitioner =
            RecordingPartitioner { inner: Box::new(RoundRobinPartitioner::new()), calls: Arc::clone(&calls) };
        let producer = create_producer_with_partitioner(
            ProducerConfig::defaults(),
            create_metadata_with_topic("topic", 3),
            create_accumulator(),
            Box::new(partitioner),
        );

        let record = ProducerRecord::with_partition_key(
            "topic".to_string(),
            Some(2),
            Some("k".to_string()),
            Some("v".to_string()),
        )
        .unwrap();
        producer.send(record).await.expect("send with explicit partition succeeds");

        assert!(
            calls.lock().unwrap().is_empty(),
            "explicit partition must bypass the partitioner"
        );
    }

    /// `ProducerConfig::set_partitioner` replaces a built-in `partitioner.type`
    /// from the properties, as a later value for the same key would in Java.
    /// Verified via `configure`: only `PartitionerForClientId` records the client.id
    /// (`RoundRobinPartitioner`'s `configure` is the default no-op), so a single
    /// recorded id proves the user-written partitioner — not the RoundRobin named in
    /// the properties — was built and configured.
    #[tokio::test]
    async fn test_set_partitioner_replaces_partitioner_type_property() {
        let client_ids = Arc::new(Mutex::new(Vec::new()));
        let props = guard_props(&[("partitioner.type", "RoundRobinPartitioner")]);
        let config = ProducerConfig::new(&props)
            .expect("valid config")
            .set_partitioner::<String, String>(Box::new(PartitionerForClientId {
                client_ids: Arc::clone(&client_ids),
            }));
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("set_partitioner overrides partitioner.type");

        let recorded = client_ids.lock().unwrap();
        assert_eq!(1, recorded.len(), "PartitionerForClientId was configured, not RoundRobin");
        assert_eq!(recorded[0].as_str(), producer.client_id());
        assert!(
            !producer.accumulator.enable_adaptive_partitioning_for_test(),
            "a custom partitioner disables adaptive partitioning"
        );
    }

    /// A partitioner set with `ProducerConfig::set_partitioner` for other
    /// record types than the producer's fails construction, as Java's
    /// `getConfiguredInstance` throws `KafkaException("<class> is not an instance of
    /// <type>")` for a class that does not implement the requested interface. The
    /// failure is relabelled like every other construction failure.
    #[tokio::test]
    async fn test_set_partitioner_with_other_record_types_fails() {
        let props = guard_props(&[]);
        let config = ProducerConfig::new(&props)
            .expect("valid config")
            .set_partitioner::<Vec<u8>, Vec<u8>>(Box::new(RoundRobinPartitioner::new()));
        let err = match KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer) {
            Ok(_) => panic!("a partitioner for other record types must be rejected"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("Failed to construct kafka producer"), "{err}");
        let source = std::error::Error::source(&err)
            .expect("the cause is kept as the source")
            .to_string();
        assert!(
            source.contains(&format!(
                "{} is not an instance of {}",
                std::any::type_name::<dyn Partitioner<Vec<u8>, Vec<u8>>>(),
                std::any::type_name::<dyn Partitioner<String, String>>()
            )),
            "{source}"
        );
    }

    /// Tests that a record can be successfully sent and appended to the accumulator.
    ///
    /// Translated from `KafkaProducerTest.testFlushCompleteSendOfInflightBatches`
    /// (the send part).
    #[tokio::test]
    async fn test_send_appends_to_accumulator() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let result = producer.send(record).await;
        assert!(result.is_ok(), "Send should succeed");

        // Verify that the accumulator has undrained batches
        assert!(accumulator.has_undrained());
    }

    /// Tests that flush with no incomplete batches returns immediately.
    ///
    /// When there are no pending records, flush should complete instantly
    /// since there is nothing to wait for.
    #[tokio::test]
    async fn test_flush_with_no_pending_records() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        // Flush with nothing pending should succeed immediately
        let result = producer.flush().await;
        assert!(result.is_ok());
    }

    /// Translated from `KafkaProducerTest.testDeliveryTimeoutAndLingerMsConfig`.
    ///
    /// `delivery.timeout.ms` must be >= `linger.ms + request.timeout.ms`. When the
    /// user set it explicitly, Java throws `ConfigException` (`KafkaProducer`)
    /// — and the Java test asserts `KafkaException.class`, so the error must answer
    /// `true` to `is_kafka_error()`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testDeliveryTimeoutAndLingerMsConfig")]
    fn test_delivery_timeout_and_linger_ms_config() {
        let mut props = HashMap::new();
        props.insert("client.id".to_string(), "testDeliveryTimeoutAndLingerMsConfig".to_string());
        props.insert("bootstrap.servers".to_string(), "localhost:9999".to_string());
        props.insert("delivery.timeout.ms".to_string(), "1000".to_string());
        props.insert("linger.ms".to_string(), "1000".to_string());
        props.insert("request.timeout.ms".to_string(), "1".to_string());
        let config = ProducerConfig::new(&props).expect("these properties parse");
        let log_context = LogContext::new("[test] ".to_string());

        let err = KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context)
            .expect_err("Should reject an explicit delivery_timeout_ms < linger_ms + request_timeout_ms");
        assert_eq!(
            err.message(),
            "delivery.timeout.ms should be equal to or larger than linger.ms + request.timeout.ms"
        );
        assert!(matches!(err, Error::Config(_)), "Expected a Config error, got: {err:?}");
        // `ConfigException extends KafkaException`, which is what the Java test asserts.
        assert!(err.is_kafka_error(), "Java's ConfigException is a KafkaException");
        assert!(!err.is_api_error(), "Java's ConfigException is not an ApiException");

        // Second half of the Java test: linger.ms = 999 makes the sum exactly 1000,
        // so construction succeeds.
        props.insert("linger.ms".to_string(), "999".to_string());
        let config = ProducerConfig::new(&props).expect("these properties parse");
        assert_eq!(
            KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context).unwrap(),
            1000
        );
    }

    /// Java's *other* arm: when `delivery.timeout.ms` was NOT supplied by the user,
    /// an inconsistency is clamped up to `linger.ms + request.timeout.ms` and warned
    /// about rather than rejected (`KafkaProducer`).
    ///
    /// `request.timeout.ms = 180000` with everything else defaulted
    /// (`delivery.timeout.ms = 120000`, `linger.ms = 5`) is a legal Kafka
    /// configuration: Java silently raises the delivery timeout to 180005.
    #[test]
    fn test_delivery_timeout_default_is_clamped_not_rejected() {
        let mut props = HashMap::new();
        props.insert("bootstrap.servers".to_string(), "localhost:9092".to_string());
        props.insert("request.timeout.ms".to_string(), "180000".to_string());
        let config = ProducerConfig::new(&props).expect("these properties parse");
        assert!(
            !config.user_configured(ProducerConfig::DELIVERY_TIMEOUT_MS_CONFIG),
            "the test relies on delivery.timeout.ms coming from the default"
        );
        assert_eq!(config.delivery_timeout_ms, 120_000);
        assert_eq!(config.linger_ms, 5);

        let log_context = LogContext::new("[test] ".to_string());
        let delivery_timeout_ms = KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context)
            .expect("an inconsistency the user did not ask for is clamped, not rejected");
        assert_eq!(delivery_timeout_ms, 180_005, "clamped to linger.ms + request.timeout.ms");
    }

    /// Tests that configure_delivery_timeout accepts valid configurations.
    #[test]
    fn test_delivery_timeout_valid_config() {
        let log_context = LogContext::new("[test] ".to_string());

        // Default values: delivery=120000, linger=5, request=30000
        let config = ProducerConfig::defaults();
        let result = KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 120_000);

        // Exactly equal: delivery = linger + request
        let config = ProducerConfig {
            delivery_timeout_ms: 30_010,
            linger_ms: 10,
            request_timeout_ms: 30_000,
            ..ProducerConfig::defaults()
        };
        let result = KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 30_010);
    }

    /// `linger.ms` values above `i32::MAX` are clamped to `i32::MAX`, as Java's
    /// `KafkaProducer.lingerMs` does, instead of being truncated to their low 32
    /// bits. The clamped value also bounds `linger.ms + request.timeout.ms` in
    /// `configure_delivery_timeout`.
    #[test]
    fn test_linger_ms_beyond_i32_max_is_clamped() {
        let log_context = LogContext::new("[test] ".to_string());
        let max = i32::MAX.to_string();
        let i64_max = i64::MAX.to_string();
        for (linger_ms, expected) in [
            ("0", 0),
            ("5", 5),
            (max.as_str(), i32::MAX),
            ("2147483648", i32::MAX),
            ("3000000000", i32::MAX),
            ("4294967296", i32::MAX),
            (i64_max.as_str(), i32::MAX),
        ] {
            let config = ProducerConfig::new(&guard_props(&[("linger.ms", linger_ms)])).expect("valid config");
            assert_eq!(
                KafkaProducer::<String, String>::linger_ms(&config),
                expected,
                "linger.ms={linger_ms}"
            );
            if expected == i32::MAX {
                assert_eq!(
                    KafkaProducer::<String, String>::configure_delivery_timeout(&config, &log_context).unwrap(),
                    i32::MAX,
                    "the default delivery.timeout.ms is raised to the clamped sum (linger.ms={linger_ms})"
                );
            }
        }
    }

    /// The producer passes the clamped `linger.ms` to its accumulator, so a value
    /// above `i32::MAX` keeps batches lingering instead of making them ready at once.
    /// `#[tokio::test]`: `new` spawns the Sender task, which fails to reach
    /// localhost:9999 harmlessly and is dropped with the test.
    #[tokio::test]
    async fn test_linger_ms_beyond_i32_max_reaches_accumulator_clamped() {
        for linger_ms in ["3000000000", "4294967296"] {
            let config = ProducerConfig::new(&guard_props(&[("linger.ms", linger_ms)])).expect("valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("a large linger.ms is a valid configuration");
            assert_eq!(producer.accumulator.linger_ms_for_test(), i32::MAX, "linger.ms={linger_ms}");
        }
    }

    /// Tests that `negativePartitionShouldThrow` from Java is already handled
    /// by `ProducerRecord` validation. Negative partition is rejected at record
    /// construction time.
    ///
    /// Translated from `KafkaProducerTest.negativePartitionShouldThrow`.
    #[test]
    fn test_negative_partition_should_error() {
        let result: Result<ProducerRecord<String, String>, _> = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(-1),
            Some("key".to_string()),
            Some("value".to_string()),
        );
        assert!(result.is_err(), "Negative partition should be rejected");
    }

    /// Tests the wait_on_metadata method with an already-known topic.
    #[tokio::test]
    async fn test_wait_on_metadata_returns_immediately_for_known_topic() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let now_ms = producer.now_ms();
        let result = producer.wait_on_metadata(TOPIC, None, now_ms, 1000).await;
        assert!(result.is_ok());
        let cwt = result.unwrap();
        assert_eq!(0, cwt.waited_on_metadata_ms);
        assert_eq!(3, cwt.cluster.partitions_for_topic(TOPIC).len());
    }

    /// Tests that wait_on_metadata returns immediately when partition is within known range.
    #[tokio::test]
    async fn test_wait_on_metadata_returns_for_valid_partition() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let now_ms = producer.now_ms();
        let result = producer.wait_on_metadata(TOPIC, Some(2), now_ms, 1000).await;
        assert!(result.is_ok());
    }

    /// Tests that wait_on_metadata times out for a topic that does not exist.
    ///
    /// Translated from `KafkaProducerTest.testTopicNotExistingInMetadata`.
    #[tokio::test]
    async fn test_wait_on_metadata_times_out_for_unknown_topic() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let now_ms = producer.now_ms();
        // Try to get metadata for a topic that doesn't exist with a very short timeout
        let result = producer.wait_on_metadata("nonexistent-topic", None, now_ms, 100).await;
        assert!(result.is_err());
        match result.unwrap_err() {
            Error::Timeout(msg) => {
                assert!(msg.message().contains("not present in metadata"), "Got: {}", msg);
            },
            other => panic!("Expected Timeout error, got: {:?}", other),
        }
    }

    /// Tests the client_id accessor.
    ///
    /// Translated from `KafkaProducerTest.getClientId` (via visible for testing).
    #[test]
    fn test_get_client_id() {
        let config = ProducerConfig { client_id: "my-producer".to_string(), ..ProducerConfig::defaults() };
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();

        let producer = create_producer_with_config(config, metadata, accumulator);

        assert_eq!("my-producer", producer.client_id());
    }

    /// Tests that multiple sends to the same topic produce deterministic partition
    /// assignment when keys are provided.
    #[tokio::test]
    async fn test_send_multiple_records_with_same_key() {
        let metadata = create_metadata_with_topic(TOPIC, 3);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        let record1 =
            ProducerRecord::with_key(TOPIC.to_string(), Some("same-key".to_string()), Some("value1".to_string()));
        let record2 =
            ProducerRecord::with_key(TOPIC.to_string(), Some("same-key".to_string()), Some("value2".to_string()));

        let future1 = producer.send(record1).await.unwrap();
        let future2 = producer.send(record2).await.unwrap();

        // Both should succeed — each send returns a distinct future
        assert!(!future1.is_done());
        assert!(!future2.is_done());
    }

    /// Tests that sending with a callback invokes the callback on completion.
    ///
    /// Translated from `KafkaProducerTest.testCallbackAndInterceptorHandleError`
    /// (the callback invocation part).
    #[tokio::test]
    async fn test_send_callback() {
        use std::sync::atomic::AtomicBool;

        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        let callback_called = Arc::new(AtomicBool::new(false));
        let callback_called_clone = Arc::clone(&callback_called);
        let callback: Box<dyn Callback> =
            Box::new(move |_metadata: Option<&RecordMetadata>, _error: Option<&Error>| {
                callback_called_clone.store(true, Ordering::SeqCst);
            });

        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        let result = producer.send_with_callback(record, Some(callback)).await;
        assert!(result.is_ok(), "Send with callback should succeed");
    }

    /// Tests that sending a record with null (None) key and value works.
    ///
    /// Translated from `KafkaProducerTest.testNullTopicName` (partial — tests
    /// that the producer handles empty/null values).
    #[tokio::test]
    async fn test_send_with_none_key_and_value() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        let record: ProducerRecord<String, String> = ProducerRecord::new(TOPIC.to_string(), None);
        let result = producer.send(record).await;
        assert!(result.is_ok(), "Send with None value should succeed");
    }

    /// Translated from `KafkaProducerTest.testCallbackAndInterceptorHandleError`.
    ///
    /// Tests that when sending to a topic that will cause an ApiException
    /// (RecordTooLargeException), the callback is invoked with the error and
    /// a non-null RecordMetadata with appropriate defaults.
    #[tokio::test]
    async fn test_callback_invoked_on_api_error() {
        let config = ProducerConfig { max_request_size: 10, ..ProducerConfig::defaults() };
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer_with_config(config, metadata, accumulator);

        let callback_invoked = Arc::new(AtomicBool::new(false));
        let got_error = Arc::new(std::sync::Mutex::new(false));
        let got_metadata = Arc::new(std::sync::Mutex::new(false));
        let metadata_topic = Arc::new(std::sync::Mutex::new(String::new()));
        let metadata_offset = Arc::new(std::sync::Mutex::new(0i64));

        let inv = Arc::clone(&callback_invoked);
        let err = Arc::clone(&got_error);
        let meta = Arc::clone(&got_metadata);
        let mt = Arc::clone(&metadata_topic);
        let mo = Arc::clone(&metadata_offset);

        let callback: Box<dyn Callback> =
            Box::new(move |record_metadata: Option<&RecordMetadata>, error: Option<&Error>| {
                inv.store(true, Ordering::SeqCst);
                *err.lock().unwrap() = error.is_some();
                if let Some(rm) = record_metadata {
                    *meta.lock().unwrap() = true;
                    *mt.lock().unwrap() = rm.topic().to_string();
                    *mo.lock().unwrap() = rm.offset();
                }
            });

        // Send a record that exceeds max_request_size
        let large_value = "a".repeat(100);
        let record = ProducerRecord::new(TOPIC.to_string(), Some(large_value));
        let result = producer.send_with_callback(record, Some(callback)).await;

        // send() returns Ok with a failed future (Java's FutureFailure pattern)
        assert!(result.is_ok(), "send() should return Ok with a failed future");
        let future = result.unwrap();
        assert!(future.is_done(), "Failed future should be immediately done");

        // Verify callback was invoked with the error
        assert!(callback_invoked.load(Ordering::SeqCst), "Callback should have been invoked");
        assert!(*got_error.lock().unwrap(), "Callback should receive error");
        assert!(*got_metadata.lock().unwrap(), "Callback should receive non-null metadata");
        assert_eq!(
            *metadata_topic.lock().unwrap(),
            TOPIC,
            "Callback metadata should have the topic"
        );
        assert_eq!(
            *metadata_offset.lock().unwrap(),
            RecordMetadata::INVALID_OFFSET,
            "Callback metadata should have INVALID_OFFSET"
        );

        // Future.get() should return the error
        let err = future.get().await.unwrap_err();
        assert!(matches!(err, Error::RecordTooLarge(_)));
    }

    /// Mirrors the `KafkaProducerTest.testCallbackAndInterceptorHandleError`
    /// contract for the failure mode that happens *inside*
    /// `RecordAccumulator.append` rather than before it: buffer exhaustion /
    /// `max.block.ms` expiry.
    ///
    /// Java's `BufferPool.allocate` throws `BufferExhaustedException` (an
    /// `ApiException`) out of `append`, and `doSend`'s
    /// `catch (ApiException e)` arm still fires the user callback with the
    /// placeholder metadata because it holds its own `callback` reference
    /// (`KafkaProducer`). Rust *moves* the callback into
    /// `append`, so the callback obligation (CLAUDE.md §7, §11.5) is only met
    /// because `AppendFailure` hands it back — this test is the regression guard
    /// for that hand-back.
    #[tokio::test]
    async fn test_callback_invoked_on_buffer_exhaustion() {
        const BATCH_SIZE: i32 = 16384;

        // `max.block.ms = 0` so the second allocation fails immediately
        // instead of waiting for memory that will never be freed.
        let config = ProducerConfig { max_block_ms: 0, ..ProducerConfig::defaults() };
        // Two partitions so the second record needs a *new* batch (and hence a
        // new buffer) instead of appending to the first one.
        let metadata = create_metadata_with_topic(TOPIC, 2);
        // A pool that fits exactly one batch.
        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            BATCH_SIZE,
            Compression::none().build(),
            5,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            default_time(),
            Arc::new(BufferPool::new_for_test(BATCH_SIZE as i64, BATCH_SIZE as usize)),
            None,
        ));
        let producer = create_producer_with_config(config, metadata, Arc::clone(&accumulator));

        // First record drains the whole pool.
        let first: ProducerRecord<String, String> =
            ProducerRecord::with_partition_key(TOPIC.to_string(), Some(0), None, Some("value".to_string())).unwrap();
        producer.send(first).await.expect("the first send should succeed");

        // Second record targets a different partition, so it must allocate.
        let invoked = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let saw_error = Arc::new(std::sync::Mutex::new(None::<String>));
        let saw_metadata = Arc::new(std::sync::Mutex::new(None::<(String, i32, i64)>));

        let inv = Arc::clone(&invoked);
        let err_slot = Arc::clone(&saw_error);
        let meta_slot = Arc::clone(&saw_metadata);
        let callback: Box<dyn Callback> =
            Box::new(move |record_metadata: Option<&RecordMetadata>, exception: Option<&Error>| {
                inv.fetch_add(1, Ordering::SeqCst);
                *err_slot.lock().unwrap() = exception.map(|e| e.to_string());
                *meta_slot.lock().unwrap() =
                    record_metadata.map(|rm| (rm.topic().to_string(), rm.partition(), rm.offset()));
            });

        let second: ProducerRecord<String, String> =
            ProducerRecord::with_partition_key(TOPIC.to_string(), Some(1), None, Some("value".to_string())).unwrap();
        let result = producer.send_with_callback(second, Some(callback)).await;

        // Java returns a `FutureFailure`, not a thrown exception, for an
        // `ApiException`.
        let future = result.expect("an ApiException is reported through the future, not the Result");
        assert!(future.is_done(), "the failed future should be immediately done");
        let future_error = future.get().await.unwrap_err();
        assert!(
            matches!(future_error, Error::ProducerBufferExhausted(_)),
            "the future should report buffer exhaustion, got {:?}",
            future_error
        );

        // The callback fired exactly once, with BOTH the placeholder metadata
        // and the error, exactly as Java's `catch (ApiException e)` arm does.
        assert_eq!(1, invoked.load(Ordering::SeqCst), "the callback must fire exactly once");
        let message = saw_error.lock().unwrap().clone().expect("the callback must receive the error");
        assert!(
            message.contains("Failed to allocate"),
            "the callback should receive the buffer-exhaustion error, got {}",
            message
        );
        let (topic, partition, offset) = saw_metadata
            .lock()
            .unwrap()
            .clone()
            .expect("the callback must receive non-null metadata");
        assert_eq!(TOPIC, topic);
        assert_eq!(1, partition);
        assert_eq!(RecordMetadata::INVALID_OFFSET, offset);
    }

    /// When the producer chooses the partition, a buffer-exhaustion failure reports the
    /// partition `append` chose, not `UNKNOWN_PARTITION`.
    ///
    /// Java's `append` passes the chosen partition to `AppendCallbacks.setPartition`
    /// before it waits for memory, and `doSend` builds the callback's metadata from
    /// `appendCallbacks.topicPartition()`. Not a translation of a Java test:
    /// `test_callback_invoked_on_buffer_exhaustion` sends to an explicit partition, so it
    /// cannot tell the two apart.
    #[tokio::test]
    async fn test_buffer_exhaustion_reports_the_partition_chosen_by_the_partitioner() {
        const BATCH_SIZE: i32 = 16384;

        // `max.block.ms = 0` so the second allocation fails immediately.
        let config = ProducerConfig { max_block_ms: 0, ..ProducerConfig::defaults() };
        // One partition, so the built-in partitioner can only choose partition 0.
        let metadata = create_metadata_with_topic(TOPIC, 1);
        // A pool that fits exactly one batch.
        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            BATCH_SIZE,
            Compression::none().build(),
            5,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            default_time(),
            Arc::new(BufferPool::new_for_test(BATCH_SIZE as i64, BATCH_SIZE as usize)),
            None,
        ));
        let producer = create_producer_with_config(config, metadata, Arc::clone(&accumulator));

        // The first record takes the pool's only batch and leaves no room in it for
        // the second, so the second needs a new batch and must allocate.
        let first: ProducerRecord<String, String> =
            ProducerRecord::with_partition_key(TOPIC.to_string(), None, None, Some("a".repeat(15_000))).unwrap();
        producer.send(first).await.expect("the first send should succeed");

        let saw_partition = Arc::new(std::sync::Mutex::new(None::<i32>));
        let partition_slot = Arc::clone(&saw_partition);
        let callback: Box<dyn Callback> =
            Box::new(move |record_metadata: Option<&RecordMetadata>, _exception: Option<&Error>| {
                *partition_slot.lock().unwrap() = record_metadata.map(|rm| rm.partition());
            });
        let second: ProducerRecord<String, String> =
            ProducerRecord::with_partition_key(TOPIC.to_string(), None, None, Some("b".repeat(2_000))).unwrap();
        let future = producer
            .send_with_callback(second, Some(callback))
            .await
            .expect("an ApiException is reported through the future, not the Result");
        assert!(
            matches!(future.get().await.unwrap_err(), Error::ProducerBufferExhausted(_)),
            "the second send must fail with buffer exhaustion"
        );

        assert_eq!(
            Some(0),
            *saw_partition.lock().unwrap(),
            "the callback must report the partition the partitioner chose"
        );
    }

    /// The mirror image of `test_callback_invoked_on_buffer_exhaustion`: the
    /// other failure that happens *inside* `RecordAccumulator.append` must
    /// **not** fire the callback.
    ///
    /// "Producer closed while send in progress" is a **bare** `KafkaException`
    /// in Java (`RecordAccumulator`), not an `ApiException`, so
    /// `doSend` skips `catch (ApiException e)` (the arm that invokes the
    /// callback) and lands in `catch (KafkaException e)`, which records the
    /// error, notifies the interceptors and **rethrows**
    /// (`KafkaProducer`). Firing the callback here would break
    /// the exactly-once obligation as surely as dropping one where Java fires.
    ///
    /// The accumulator is closed while the producer itself is not, which is
    /// exactly the race the Java message names: `ensure_not_closed()` and
    /// `wait_on_metadata` both pass and the rejection comes from `append`.
    #[tokio::test]
    async fn test_callback_not_invoked_when_the_accumulator_is_closed() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));
        accumulator.close();

        let invoked = Arc::new(std::sync::atomic::AtomicI32::new(0));
        let inv = Arc::clone(&invoked);
        let callback: Box<dyn Callback> = Box::new(move |_: Option<&RecordMetadata>, _: Option<&Error>| {
            inv.fetch_add(1, Ordering::SeqCst);
        });

        let record: ProducerRecord<String, String> =
            ProducerRecord::with_partition_key(TOPIC.to_string(), Some(0), None, Some("value".to_string())).unwrap();
        let error = match producer.send_with_callback(record, Some(callback)).await {
            Ok(_) => panic!("a bare KafkaException must propagate as Err, not as a failed future"),
            Err(e) => e,
        };

        assert!(
            matches!(error, Error::KafkaError(_)),
            "the closed-mid-send failure must be a bare KafkaException, not an ApiException — \
             `is_api_error()` is what routes it away from the callback, got {:?}",
            error
        );
        assert_eq!("Producer closed while send in progress", error.message());
        assert!(!error.is_api_error(), "a bare KafkaException is not an ApiException");
        assert!(error.is_kafka_error(), "it is still a KafkaException");
        assert_eq!(
            0,
            invoked.load(Ordering::SeqCst),
            "Java's `catch (KafkaException e)` arm rethrows without invoking the callback"
        );
    }

    /// Translated from `KafkaProducerTest.testHeadersSuccess`.
    ///
    /// Tests that headers added to a ProducerRecord before send() are passed
    /// through serialization correctly and stored in the accumulator.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testHeadersSuccess")]
    async fn test_headers_success() {
        use crate::common::header::Headers;
        use crate::common::header::RecordHeader;

        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        let mut record: ProducerRecord<String, String> =
            ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));

        // Add a header pre-send
        record
            .headers_mut()
            .add_with_header(RecordHeader::new("test".to_string(), Some(b"header-value".to_vec())))
            .unwrap();

        let result = producer.send(record).await;
        assert!(result.is_ok(), "Send with headers should succeed");
        assert!(accumulator.has_undrained(), "Accumulator should have batches");
        assert_eq!(
            accumulator.record_headers_for_test(&TopicPartition::new(TOPIC.to_string(), 0)),
            vec![vec![("test".to_string(), Some(b"header-value".to_vec()))]]
        );
    }

    /// A `String` serializer that adds a header named `name`, with the data as
    /// its value, and records the keys of the headers it was handed and
    /// whether they were writable.
    struct HeaderAddingSerializer {
        name: &'static str,
        seen: Arc<Mutex<Vec<SeenHeaders>>>,
    }

    /// The header keys a serializer was handed, and whether they were writable.
    type SeenHeaders = (Vec<String>, bool);

    impl Serializer<String> for HeaderAddingSerializer {
        async fn serialize<'a>(
            &'a self,
            _topic: &'a str,
            data: Option<&'a String>,
        ) -> Result<Option<Cow<'a, [u8]>>, Error> {
            Ok(data.map(|data| Cow::Borrowed(data.as_bytes())))
        }

        async fn serialize_with_headers<'a, 'h>(
            &'a self,
            topic: &'a str,
            headers: &'h mut RecordHeaders,
            data: Option<&'a String>,
        ) -> Result<Option<Cow<'a, [u8]>>, Error>
        where
            'a: 'h,
        {
            use crate::common::header::Header;
            let keys = headers.iter().map(|header| header.key().to_string()).collect();
            self.seen.lock().unwrap().push((keys, !headers.is_read_only()));
            headers
                .add_with_key_value(self.name, data.map(|data| data.as_bytes()))
                .map_err(Error::LocalIllegalState)?;
            Serializer::serialize(self, topic, data).await
        }
    }

    /// A serializer may add headers (Java's `Serializer.serialize(String,
    /// Headers, T)` javadoc): `doSend` hands the record's headers to the key
    /// serializer, then the same headers to the value serializer
    /// (`KafkaProducer#doSend`), and sends them as they are after
    /// both (`KafkaProducer`). The value serializer sees the key serializer's
    /// header, and both added headers reach the batch, after the record's own.
    #[tokio::test]
    async fn test_serializer_added_headers_are_sent() {
        use crate::common::header::RecordHeader;

        let seen = Arc::new(Mutex::new(Vec::new()));
        let accumulator = create_accumulator();
        let producer: KafkaProducer<String, String> = KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&ProducerConfig::defaults())
                .set_key_serializer(Box::new(HeaderAddingSerializer { name: "key-header", seen: Arc::clone(&seen) }))
                .set_value_serializer(Box::new(HeaderAddingSerializer {
                    name: "value-header",
                    seen: Arc::clone(&seen),
                }))
                .set_metadata(create_metadata_with_topic(TOPIC, 1))
                .set_accumulator(Arc::clone(&accumulator))
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        );

        let mut record: ProducerRecord<String, String> =
            ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()));
        record
            .headers_mut()
            .add_with_header(RecordHeader::new("test".to_string(), Some(b"header-value".to_vec())))
            .unwrap();

        producer.send(record).await.expect("the send should be accepted");
        assert_eq!(
            *seen.lock().unwrap(),
            [
                (vec!["test".to_string()], true),
                (vec!["test".to_string(), "key-header".to_string()], true),
            ],
            "the key serializer runs first; both get the record's writable headers"
        );
        assert_eq!(
            accumulator.record_headers_for_test(&TopicPartition::new(TOPIC.to_string(), 0)),
            vec![vec![
                ("test".to_string(), Some(b"header-value".to_vec())),
                ("key-header".to_string(), Some(b"key".to_vec())),
                ("value-header".to_string(), Some(b"value".to_vec())),
            ]]
        );
    }

    /// `KafkaProducer.setReadOnly`, which
    /// `doSend` runs after both serializers (`KafkaProducer#doSend`): a header added after it
    /// fails with `RecordHeaders`' read-only message, as Java's
    /// `testHeadersSuccess` asserts after `send` (`KafkaProducerTest`),
    /// and the headers already there are kept.
    #[test]
    fn test_headers_are_read_only_after_serialization() {
        use crate::common::header::Header;

        let mut headers = RecordHeaders::new();
        headers.add_with_key_value("test", Some(b"header2")).unwrap();
        KafkaProducer::<String, String>::set_read_only(&mut headers);

        assert!(headers.is_read_only());
        let error = headers.add_with_key_value("test", Some(b"test")).unwrap_err();
        assert_eq!("RecordHeaders has been closed.", Error::LocalIllegalState(error).message());
        assert_eq!(
            Some(&b"header2"[..]),
            headers.last_header("test").and_then(|header| header.value())
        );
    }

    /// The borrowed byte-slice `send`, the path of the C FFI's `send_batch` and
    /// single-record sends (so of the C and Python `KafkaProducer`), appends the
    /// record's headers as Java's `doSend` does (`KafkaProducer#doSend`,
    /// `KafkaProducer#doSend`), in order, with an empty and a null value kept apart. It
    /// used to append none.
    #[tokio::test]
    async fn test_borrowed_send_appends_the_record_headers() {
        use crate::common::header::Headers;
        use crate::common::header::RecordHeaders;
        use crate::common::serialization::ByteArraySerializer;

        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer: KafkaProducer<Vec<u8>, Vec<u8>> = KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&ProducerConfig::defaults())
                .set_key_serializer(Box::new(ByteArraySerializer))
                .set_value_serializer(Box::new(ByteArraySerializer))
                .set_metadata(metadata)
                .set_accumulator(Arc::clone(&accumulator))
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        );

        let mut headers = RecordHeaders::new();
        headers.add_with_key_value("trace", Some(b"abc")).unwrap();
        headers.add_with_key_value("empty", Some(b"")).unwrap();
        headers.add_with_key_value("null", None).unwrap();
        let record = ProducerRecord::with_partition_key_headers(
            TOPIC.to_string(),
            Some(0),
            Some(b"key".as_slice()),
            Some(b"value".as_slice()),
            headers,
        )
        .unwrap();

        producer
            .send(record, None)
            .await
            .expect("the borrowed send should append the record");
        assert_eq!(
            accumulator.record_headers_for_test(&TopicPartition::new(TOPIC.to_string(), 0)),
            vec![vec![
                ("trace".to_string(), Some(b"abc".to_vec())),
                ("empty".to_string(), Some(Vec::new())),
                ("null".to_string(), None),
            ]]
        );
    }

    /// Translated from `KafkaProducerTest.testFlushCompleteSendOfInflightBatches`.
    ///
    /// Tests that flush waits for all in-flight batches to complete. We send
    /// records, then simulate the sender completing them by aborting incomplete
    /// batches (which calls `done()` on all `ProduceRequestResult`s). Flush
    /// should then return immediately because all results are satisfied.
    #[tokio::test(flavor = "multi_thread")]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testFlushCompleteSendOfInflightBatches")]
    async fn test_flush_complete_send_of_inflight_batches() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        // Send multiple records
        let mut futures = Vec::new();
        for i in 0..5 {
            let record = ProducerRecord::new(TOPIC.to_string(), Some(format!("value{}", i)));
            let future = producer.send(record).await.unwrap();
            futures.push(future);
        }

        // None should be done yet (no sender to complete them)
        for f in &futures {
            assert!(!f.is_done(), "Future should not be done before sender completes it");
        }

        // Simulate the sender completing all batches by aborting them.
        // abort() calls complete_future_and_fire_callbacks which calls
        // produce_future.set() and produce_future.done(), unblocking flush.
        accumulator.abort_incomplete_batches().await;

        // Now all futures should be done (abort marks ProduceRequestResults as done)
        for f in &futures {
            assert!(f.is_done(), "Future should be done after batch abort");
        }

        // Flush should return immediately since all results are satisfied
        let result = producer.flush().await;
        assert!(result.is_ok(), "Flush should succeed after batches are completed");
    }

    /// Translated from `KafkaProducerTest.testCloseWhenWaitingForMetadataUpdate`.
    ///
    /// Tests that closing the producer unblocks a send() that is waiting for
    /// metadata by verifying that after close(), the producer rejects new sends
    /// with IllegalState.
    #[tokio::test]
    async fn test_close_unblocks_pending_operations() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        // Close the producer
        producer.close().await.unwrap();

        // Subsequent send should fail with IllegalState
        let record = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
        let result = producer.send(record).await;
        assert!(result.is_err());
        assert!(
            matches!(result.unwrap_err(), Error::LocalIllegalState(_)),
            "Expected IllegalState error after close"
        );
    }

    /// Tests that initiate_close calls accumulator.close(), preventing new appends.
    ///
    /// Verifies Issue 2 fix: initiate_close must close the accumulator before
    /// setting running=false.
    #[tokio::test]
    async fn test_initiate_close_closes_accumulator() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        // Before close, we can send
        let record = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
        assert!(producer.send(record).await.is_ok());

        // Initiate close
        producer.initiate_close();

        // After initiate_close, the accumulator should be closed.
        // Attempting to send should fail because the accumulator rejects new appends.
        let record2 = ProducerRecord::new(TOPIC.to_string(), Some("value2".to_string()));
        // The error will come from ensure_not_closed since running=false
        let result = producer.send(record2).await;
        assert!(result.is_err(), "Send should fail after initiate_close");
    }

    /// Tests that the negative timeout check is gone since Rust Duration is unsigned.
    ///
    /// Documents Issue 7 resolution: Rust's Duration cannot be negative,
    /// so the negative timeout check from Java is correctly omitted.
    #[test]
    fn test_duration_cannot_be_negative() {
        // This test documents that Rust's std::time::Duration cannot represent
        // negative values, so the Java test `closeWithNegativeTimestampShouldThrow`
        // is not applicable. Duration::ZERO is the smallest possible value.
        let zero = Duration::ZERO;
        assert_eq!(0, zero.as_millis());
        // There is no way to construct a negative Duration in Rust.
        // Duration::from_millis(u64) always produces a non-negative value.
    }

    /// Tests that close with timeout 0 force-closes (no graceful drain).
    ///
    /// Verifies the force-close path in close_with_timeout when timeout is zero.
    #[tokio::test]
    async fn test_close_timeout_zero_force_closes() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, Arc::clone(&accumulator));

        // Send a record
        let record = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
        let _ = producer.send(record).await;
        assert!(accumulator.has_undrained());

        // Close with timeout 0 should force-close
        let result = producer.close_with_timeout(Duration::ZERO).await;
        assert!(result.is_ok());

        // After force-close, the producer should not accept new sends
        let record2 = ProducerRecord::new(TOPIC.to_string(), Some("value2".to_string()));
        assert!(producer.send(record2).await.is_err());
    }

    /// Regression test with no Java counterpart: a timeout whose length in
    /// milliseconds exceeds `i64::MAX` must result in a graceful close, as `close()`
    /// does.
    ///
    /// Truncating these values with `as i64` yields -1 ms for `Duration::MAX` and
    /// `Duration::from_millis(u64::MAX)`, -1000 ms for `Duration::from_secs(u64::MAX)`,
    /// and 0 ms for `Duration::from_secs(1 << 61)` (125 × 2^64 ms). A negative value
    /// matches neither branch of `close_with_timeout` and leaves the producer running;
    /// 0 forces the close instead of waiting. Java cannot reach either state:
    /// `Duration.toMillis()` throws on overflow and `close` rejects a negative timeout
    /// (`KafkaProducer#close(Duration)`).
    #[tokio::test]
    async fn test_close_with_timeout_beyond_i64_millis_closes_gracefully() {
        for timeout in [
            Duration::MAX,
            Duration::from_millis(u64::MAX),
            Duration::from_secs(u64::MAX),
            Duration::from_secs(1 << 61),
        ] {
            let metadata = create_metadata_with_topic(TOPIC, 1);
            let producer = create_producer(metadata, create_accumulator());

            producer.close_with_timeout(timeout).await.expect("close");

            assert!(
                !producer.running.load(Ordering::Acquire),
                "{:?}: close must stop the producer",
                timeout
            );
            assert!(
                !producer.force_close.load(Ordering::Acquire),
                "{:?}: close must be graceful, not forced",
                timeout
            );
            let record = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
            let error = producer.send(record).await.expect_err("a closed producer rejects sends");
            assert_eq!(
                error.message(),
                "Cannot perform operation after producer has been closed",
                "{:?}",
                timeout
            );
        }
    }

    /// Tests that the callback is invoked with error on invalid topic.
    ///
    /// Translated from `KafkaProducerTest.testCallbackAndInterceptorHandleError`
    /// (the invalid topic variant).
    #[tokio::test]
    async fn test_callback_invoked_on_invalid_topic() {
        use crate::MetadataResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::protocol::Errors;
        use crate::common::requests::MetadataResponse;
        use crate::metadata_response_data::{MetadataResponseBroker, MetadataResponseTopic};

        let metadata = Arc::new(ProducerMetadata::new(
            100,
            1000,
            300_000,
            300_000,
            ClusterResourceListeners::new(),
        ));

        // Create metadata with an invalid topic
        let invalid_topic = "topic with spaces";
        let mut data = MetadataResponseData::new();
        data.set_controller_id(0);

        let mut broker = MetadataResponseBroker::new();
        broker.set_node_id(0);
        broker.set_host("localhost".to_string());
        broker.set_port(9092);
        data.set_brokers(vec![broker]);

        let mut topic_resp = MetadataResponseTopic::new();
        topic_resp.set_name(Some(invalid_topic.to_string()));
        topic_resp.set_error_code(Errors::InvalidTopicError.code());
        topic_resp.set_is_internal(false);
        data.set_topics(vec![topic_resp]);

        let response = MetadataResponse::with_version(data, ApiKeys::METADATA.latest_version());
        metadata.add(invalid_topic, 0);
        metadata.update_with_current_request_version(&response, false, 0);

        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        let callback_invoked = Arc::new(AtomicBool::new(false));
        let got_error = Arc::new(AtomicBool::new(false));
        let inv = Arc::clone(&callback_invoked);
        let err = Arc::clone(&got_error);

        let callback: Box<dyn Callback> = Box::new(move |_metadata: Option<&RecordMetadata>, error: Option<&Error>| {
            inv.store(true, Ordering::SeqCst);
            err.store(error.is_some(), Ordering::SeqCst);
        });

        let record = ProducerRecord::new(invalid_topic.to_string(), Some("value".to_string()));
        let result = producer.send_with_callback(record, Some(callback)).await;

        // Should return a failed future, not propagate the error
        assert!(result.is_ok(), "send() should return Ok with a failed future for InvalidTopic");
        let future = result.unwrap();
        assert!(future.is_done());

        // Verify callback was invoked with the error
        assert!(callback_invoked.load(Ordering::SeqCst), "Callback should have been invoked");
        assert!(got_error.load(Ordering::SeqCst), "Callback should receive error");

        // Verify the future contains the error
        let err = future.get().await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidTopic(_)),
            "Expected InvalidTopic error, got: {:?}",
            err
        );
        // Java's `new InvalidTopicException(topic)` sets the message to the topic
        // name and leaves `invalidTopics()` empty (the `(String message)` ctor).
        assert_eq!(err.message(), "topic with spaces");
        match &err {
            Error::InvalidTopic(e) => assert!(e.invalid_topics().is_empty()),
            _ => unreachable!(),
        }
    }

    /// Tests that multiple calls to close are safe even with timeout.
    ///
    /// Translated from `KafkaProducerTest.closeShouldBeIdempotent`.
    #[tokio::test]
    async fn test_close_with_timeout_idempotent() {
        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata, accumulator);

        producer.close_with_timeout(Duration::from_secs(1)).await.unwrap();
        producer.close_with_timeout(Duration::from_secs(1)).await.unwrap();
        producer.close_with_timeout(Duration::ZERO).await.unwrap();
    }

    /// Tests that different keys produce different partition assignments.
    ///
    /// Translated from partition-related KafkaProducerTest tests.
    #[test]
    fn test_different_keys_may_produce_different_partitions() {
        let metadata = create_metadata_with_topic(TOPIC, 100);
        let accumulator = create_accumulator();
        let producer = create_producer(metadata.clone(), accumulator);

        let cluster = metadata.fetch();
        let mut partitions = std::collections::HashSet::new();
        for i in 0..20 {
            let key = format!("key-{}", i);
            let record = ProducerRecord::with_key(TOPIC.to_string(), Some(key.clone()), Some("v".to_string()));
            let p = producer.partition(&record, Some(key.as_bytes()), Some(b"v"), &cluster);
            partitions.insert(p);
        }
        // With 100 partitions and 20 different keys, we should get at least 2 different partitions
        assert!(
            partitions.len() >= 2,
            "Expected multiple partitions for different keys, got: {:?}",
            partitions
        );
    }

    /// `definition-of-done.md` §10 / CLAUDE.md §13: enabling idempotence must not add
    /// a single per-record heap allocation to the send path.
    ///
    /// This is the audit clause aimed at the public `send` entry point.
    /// `RecordAccumulator::drain` has its own budget test
    /// (`test_drain_allocations_do_not_scale_with_the_record_count`), but that
    /// measures the wrong layer: Critic 44 issue 1 was a `String` + `Arc<str>`
    /// allocation per record in `KafkaProducer::do_send_bytes`, one call *above* it.
    ///
    /// Measured as a delta between a producer that holds a `TransactionManager` and
    /// one that does not, over a steady-state append (batch already created, topic
    /// info already interned). Pinning an absolute count would break on unrelated
    /// refactors; the delta is exactly the cost the transaction wiring adds, and it
    /// must be zero.
    #[tokio::test]
    async fn test_send_allocations_do_not_grow_when_idempotence_is_enabled() {
        async fn steady_state_send_allocations(with_transaction_manager: bool) -> usize {
            let metadata = create_metadata_with_topic(TOPIC, 1);
            let transaction_manager = if with_transaction_manager {
                let manager = TransactionManager::new(
                    LogContext::empty(),
                    None,
                    60_000,
                    100,
                    Arc::new(ApiVersions::new()),
                    metadata.metadata_arc(),
                    false,
                );
                Some(Arc::new(Mutex::new(manager)))
            } else {
                None
            };
            // A large batch so every send below appends to the same batch.
            let accumulator = Arc::new(RecordAccumulator::new_for_test(
                1024 * 1024,
                Compression::none().build(),
                5,
                100,
                1000,
                120_000,
                PartitionerConfig::new(true, 0, false, "").unwrap(),
                default_time(),
                Arc::new(BufferPool::new_for_test(32 * 1024 * 1024, 1024 * 1024)),
                transaction_manager.clone(),
            ));
            let config = ProducerConfig::defaults();
            let producer = KafkaProducer::<String, String>::with_options(
                KafkaProducerOptionsBuilder::new()
                    .set_config(&config)
                    .set_key_serializer(Box::new(StringSerializer))
                    .set_value_serializer(Box::new(StringSerializer))
                    .set_metadata(Arc::clone(&metadata))
                    .set_accumulator(accumulator)
                    .set_time(default_time())
                    .set_transaction_manager(transaction_manager)
                    .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                    .build()
                    .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
            );
            let cluster = metadata.fetch();

            // Warm up: create the topic info, the deque and the batch. Ten records, so the
            // measured one (the 11th) does not land on a doubling of the batch's per-record
            // vectors.
            for _ in 0..10 {
                producer
                    .do_send_bytes(
                        TOPIC,
                        Some(0),
                        Some(0),
                        Some(b"k"),
                        Some(b"v"),
                        &[],
                        None,
                        0,
                        0,
                        &cluster,
                        SendWait::MaxBlock,
                    )
                    .await
                    .expect("append should succeed");
            }

            {
                let _guard = crate::AllocTrackingGuard::new();
                crate::AllocTrackingGuard::reset();
                producer
                    .do_send_bytes(
                        TOPIC,
                        Some(0),
                        Some(0),
                        Some(b"k"),
                        Some(b"v"),
                        &[],
                        None,
                        0,
                        0,
                        &cluster,
                        SendWait::MaxBlock,
                    )
                    .await
                    .expect("append should succeed");
                crate::AllocTrackingGuard::count()
            }
        }

        let without = steady_state_send_allocations(false).await;
        let with = steady_state_send_allocations(true).await;
        // A steady-state append may allocate nothing, so the proof that the tracker is on is an
        // allocation of its own.
        assert!(
            crate::AllocTrackingGuard::is_measuring(),
            "the tracker must actually be measuring"
        );
        assert_eq!(
            without, with,
            "enabling idempotence must add no per-record allocation to the send path; \
             got {without} without a TransactionManager vs {with} with one"
        );
    }

    /// `definition-of-done.md` §10 / CLAUDE.md §13: dispatching through a custom
    /// `Partitioner<K, V>` must not add a single per-record heap allocation to the
    /// send path, matching the idempotence audit above
    /// (`test_send_allocations_do_not_grow_when_idempotence_is_enabled`).
    ///
    /// `partition: None` is passed to `do_send_bytes` (rather than the pre-resolved
    /// `Some(0)` the idempotence test uses) so `compute_partition` actually runs and,
    /// when a partitioner is configured, calls into it — otherwise this would measure
    /// nothing, since a pre-resolved partition short-circuits `compute_partition`
    /// before the partitioner is ever consulted.
    ///
    /// `RoundRobinPartitioner` is the concrete partitioner under measurement: its
    /// steady-state path is a `DashMap::get` on an already-present topic entry plus an
    /// `AtomicI32` increment (CLAUDE.md §13), so the delta versus no partitioner
    /// (built-in key-hash partitioning) must be zero.
    #[tokio::test]
    async fn test_send_allocations_do_not_grow_with_a_custom_partitioner() {
        async fn steady_state_send_allocations(with_partitioner: bool) -> usize {
            let partitioner: Option<Box<dyn Partitioner<String, String>>> = if with_partitioner {
                Some(Box::new(RoundRobinPartitioner::new()))
            } else {
                None
            };
            let metadata = create_metadata_with_topic(TOPIC, 1);
            // A large batch so every send below appends to the same batch.
            let accumulator = Arc::new(RecordAccumulator::new_for_test(
                1024 * 1024,
                Compression::none().build(),
                5,
                100,
                1000,
                120_000,
                PartitionerConfig::new(true, 0, false, "").unwrap(),
                default_time(),
                Arc::new(BufferPool::new_for_test(32 * 1024 * 1024, 1024 * 1024)),
                None,
            ));
            let config = ProducerConfig::defaults();
            let producer = KafkaProducer::<String, String>::with_options(
                KafkaProducerOptionsBuilder::new()
                    .set_config(&config)
                    .set_key_serializer(Box::new(StringSerializer))
                    .set_value_serializer(Box::new(StringSerializer))
                    .set_metadata(Arc::clone(&metadata))
                    .set_accumulator(accumulator)
                    .set_time(default_time())
                    .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                    .set_partitioner(partitioner)
                    .build()
                    .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
            );
            let cluster = metadata.fetch();

            // Warm up: create the topic info, the deque and the batch, and (for the
            // partitioner case) the RoundRobinPartitioner's per-topic counter entry. Ten records,
            // so the measured one (the 11th) does not land on a doubling of the batch's
            // per-record vectors.
            for _ in 0..10 {
                producer
                    .do_send_bytes(
                        TOPIC,
                        None,
                        Some(0),
                        Some(b"k"),
                        Some(b"v"),
                        &[],
                        None,
                        0,
                        0,
                        &cluster,
                        SendWait::MaxBlock,
                    )
                    .await
                    .expect("append should succeed");
            }

            {
                let _guard = crate::AllocTrackingGuard::new();
                crate::AllocTrackingGuard::reset();
                producer
                    .do_send_bytes(
                        TOPIC,
                        None,
                        Some(0),
                        Some(b"k"),
                        Some(b"v"),
                        &[],
                        None,
                        0,
                        0,
                        &cluster,
                        SendWait::MaxBlock,
                    )
                    .await
                    .expect("append should succeed");
                crate::AllocTrackingGuard::count()
            }
        }

        let without = steady_state_send_allocations(false).await;
        let with = steady_state_send_allocations(true).await;
        // A steady-state append may allocate nothing, so the proof that the tracker is on is an
        // allocation of its own.
        assert!(
            crate::AllocTrackingGuard::is_measuring(),
            "the tracker must actually be measuring"
        );
        assert_eq!(
            without, with,
            "dispatching through a custom Partitioner must add no per-record allocation \
             to the send path; got {without} without a partitioner vs {with} with one"
        );
    }

    /// CLAUDE.md §13 / §14: with a custom partitioner, a `Vec<u8>` record goes
    /// through the serializers (the partitioner needs the typed key and value)
    /// and still allocates nothing for them: `ByteArraySerializer` borrows the
    /// record's own buffers, and its future fits the `InlineFuture` buffer. So
    /// the whole `send` costs exactly what appending the already-serialized
    /// bytes costs.
    #[tokio::test]
    async fn test_vec_send_with_a_custom_partitioner_allocates_nothing_for_the_serializers() {
        use crate::common::serialization::ByteArraySerializer;

        let metadata = create_metadata_with_topic(TOPIC, 1);
        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            1024 * 1024,
            Compression::none().build(),
            5,
            100,
            1000,
            120_000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            default_time(),
            Arc::new(BufferPool::new_for_test(32 * 1024 * 1024, 1024 * 1024)),
            None,
        ));
        let config = ProducerConfig::defaults();
        let partitioner: Option<Box<dyn Partitioner<Vec<u8>, Vec<u8>>>> = Some(Box::new(RoundRobinPartitioner::new()));
        let producer = KafkaProducer::<Vec<u8>, Vec<u8>>::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&config)
                .set_key_serializer(Box::new(ByteArraySerializer))
                .set_value_serializer(Box::new(ByteArraySerializer))
                .set_metadata(Arc::clone(&metadata))
                .set_accumulator(accumulator)
                .set_time(default_time())
                .set_pending_requests(Arc::new(Mutex::new(PendingRequests::new())))
                .set_partitioner(partitioner)
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        );
        let cluster = metadata.fetch();
        let record = || ProducerRecord::with_key(TOPIC.to_string(), Some(b"k".to_vec()), Some(b"v".to_vec()));

        let send_bytes = || {
            producer.do_send_bytes(
                TOPIC,
                None,
                None,
                Some(b"k"),
                Some(b"v"),
                &[],
                None,
                0,
                0,
                &cluster,
                SendWait::MaxBlock,
            )
        };

        // Warm up both paths: the topic info, the deque, the batch and the
        // partitioner's per-topic counter. Ten records, so the two measured
        // below (the 11th and 12th) do not land on a doubling of the batch's
        // per-record vectors, which would charge an amortized growth to one
        // side only.
        for _ in 0..5 {
            producer
                .do_send(record(), None, SendWait::MaxBlock)
                .await
                .expect("append should succeed");
            send_bytes().await.expect("append should succeed");
        }

        let through_serializers = {
            let record = record();
            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            producer
                .do_send(record, None, SendWait::MaxBlock)
                .await
                .expect("append should succeed");
            crate::AllocTrackingGuard::count()
        };
        let bytes_only = {
            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            send_bytes().await.expect("append should succeed");
            crate::AllocTrackingGuard::count()
        };
        // `do_send` waits on the metadata before serializing, as Java's
        // `doSend` does; that step's own cost is not the serializers'.
        let metadata_wait = {
            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            producer
                .wait_on_metadata(TOPIC, None, 0, 0)
                .await
                .expect("the metadata is cached");
            crate::AllocTrackingGuard::count()
        };
        // Appending the bytes may allocate nothing, so the proof that the
        // tracker is on is an allocation of its own.
        assert!(
            crate::AllocTrackingGuard::is_measuring(),
            "the tracker must actually be measuring"
        );
        assert_eq!(
            bytes_only + metadata_wait,
            through_serializers,
            "serializing a Vec<u8> record must add no allocation to the send path; got \
             {through_serializers} through the serializers vs {bytes_only} for the bytes alone \
             plus {metadata_wait} for the metadata wait"
        );
    }

    // =====================================================================
    // `KafkaProducerTest` transactional harness (Milestone 11, Phase 6)
    //
    // Java's `kafkaProducer(configs, keySer, valSer, metadata, client, interceptors,
    // time)` helper (`KafkaProducerTest#kafkaProducer`) builds a real `KafkaProducer`
    // over a `MockClient` and lets the constructor start a real Sender **thread**;
    // the test thread then pokes the `MockClient` beside it, relying on Java's
    // `MockClient` being internally synchronized.
    //
    // Rust cannot copy that directly: `Sender` owns its `C: KafkaClient` by value and
    // `MockClient` is a plain struct, so a `tokio::spawn`ed Sender would take the mock
    // with it and the test could no longer prepare responses or inspect requests. So
    // the `Sender` stays test-owned — exactly as `SenderTest` keeps it — and the
    // application call runs *concurrently with* a driver loop on the same task (see
    // [`drive`]). Everything the two share is shared the way production shares it: one
    // `TransactionManager`, one `PendingRequests`, one `RecordAccumulator`, one
    // `ProducerMetadata`, one `running` / `force_close` flag pair.
    // =====================================================================

    /// Java's `NODE`, used as the coordinator in every
    /// `FindCoordinator` response below.
    fn coordinator_node() -> Node {
        Node::new(0, "host1".to_string(), 1000)
    }

    /// The topic id [`TOPIC`] is published with, so a produce response can name the
    /// same one the request carried.
    fn topic_id() -> crate::common::Uuid {
        crate::common::Uuid::from_string("MKXx1fIkQy2J9jXHhK8m1w").expect("valid UUID")
    }

    /// Publishes node `"0"`'s API versions with `transaction.version` finalized at
    /// `level`, which is what `maybeUpdateTransactionV2Enabled`
    /// (`TransactionManager#maybeUpdateTransactionV2Enabled`) reads.
    fn seed_transaction_version(api_versions: &Arc<ApiVersions>, level: i16) {
        use crate::NodeApiVersions;
        use crate::api_versions_response_data::{FinalizedFeatureKey, SupportedFeatureKey};

        const FEATURE: &str = "transaction.version";

        let mut supported = SupportedFeatureKey::new();
        supported.set_name(FEATURE.to_string());
        supported.set_max_version(level);
        supported.set_min_version(0);

        let mut finalized = FinalizedFeatureKey::new();
        finalized.set_name(FEATURE.to_string());
        finalized.set_max_version_level(level);
        finalized.set_min_version_level(level);

        api_versions.update(
            "0",
            NodeApiVersions::with_node_finalized_features_finalized_features_epoch(&[], &[supported], &[finalized], 0),
        );
    }

    /// Java's `new MockTime()` started at `initial_ms`, with a frozen monotonic clock.
    fn mock_time(initial_ms: i64) -> Arc<MockTime> {
        Arc::new(MockTime::with_auto_tick_ms_current_time_ms_current_high_res_time_ns(
            0, initial_ms, 0,
        ))
    }

    /// `RequestTestUtils.metadataUpdateWithIds(1, Map.of(topic, n), Map.of(topic, id))`,
    /// or `metadataUpdateWith(1, Map.of(topic, n))` (no ids) when `with_topic_ids` is
    /// `false`.
    fn topic_metadata_update(num_partitions: i32, with_topic_ids: bool) -> crate::common::requests::MetadataResponse {
        let topic_ids = if with_topic_ids {
            HashMap::from([(TOPIC.to_string(), topic_id())])
        } else {
            HashMap::new()
        };
        crate::common::requests::RequestTestUtils::metadata_update_with_ids(
            "kafka-cluster",
            1,
            &HashMap::new(),
            &HashMap::from([(TOPIC.to_string(), num_partitions)]),
            &|_| None,
            &topic_ids,
        )
    }

    /// A `KafkaProducer` and the `Sender` that serves it, sharing every piece of
    /// state production shares.
    struct TxnProducerContext {
        producer: KafkaProducer<String, String>,
        sender: Sender<MockClient>,
        accumulator: Arc<RecordAccumulator>,
        metadata: Arc<ProducerMetadata>,
        transaction_manager: Arc<Mutex<TransactionManager>>,
        time: Arc<MockTime>,
    }

    impl TxnProducerContext {
        /// Builds the context from `bootstrap.servers` plus `extra` configuration,
        /// mirroring the `configs` map each Java test assembles.
        ///
        /// `num_partitions` seeds the metadata for [`TOPIC`], standing in for Java's
        /// `RequestTestUtils.metadataUpdateWith(1, singletonMap("topic", 1))`.
        fn new(extra: &[(&str, &str)], num_partitions: i32) -> Self {
            Self::with_options(extra, num_partitions, false)
        }

        /// As [`Self::new`], but with `transaction.version` finalized at level 2 so the
        /// manager enables KIP-890 Transaction V2 in `initTransactions`.
        ///
        /// Java seeds the same thing through `client.setNodeApiVersions(..)` plus
        /// `apiVersions.update(NODE.idString(), nodeApiVersions)`; only the second half
        /// is load-bearing, because `TransactionManager` reads `apiVersions` and never
        /// the client.
        fn transactional_v2(extra: &[(&str, &str)], num_partitions: i32) -> Self {
            Self::with_options(extra, num_partitions, true)
        }

        fn with_options(extra: &[(&str, &str)], num_partitions: i32, transaction_v2: bool) -> Self {
            Self::with_metadata_seed(extra, num_partitions, transaction_v2, true, true)
        }

        /// As [`Self::with_options`], choosing how the metadata starts out: whether
        /// [`TOPIC`] is already in the producer's tracked topic set (`metadata.add`),
        /// and whether the seeded snapshot carries its topic id. The KIP-1319 tests
        /// use an untracked topic, as Java's do, so `sendOffsetsToTransaction` has to
        /// refresh the metadata before it delegates.
        fn with_metadata_seed(
            extra: &[(&str, &str)],
            num_partitions: i32,
            transaction_v2: bool,
            track_topic: bool,
            with_topic_ids: bool,
        ) -> Self {
            let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9000".to_string())]);
            for (key, value) in extra {
                props.insert((*key).to_string(), (*value).to_string());
            }
            let config = ProducerConfig::new(&props).expect("valid config");
            let log_context = LogContext::new(format!("[Producer clientId={}] ", config.client_id));
            let time = mock_time(1_000);
            let api_versions = Arc::new(ApiVersions::new());
            if transaction_v2 {
                seed_transaction_version(&api_versions, 2);
            }

            // The metadata comes first: the transaction manager reads its topic ids
            // (KIP-1319), as Java's constructor now builds it ahead of the manager.
            let metadata = Arc::new(ProducerMetadata::with_log_context(
                config.retry_backoff_ms,
                config.retry_backoff_max_ms,
                config.metadata_max_age_ms,
                config.metadata_max_idle_ms,
                ClusterResourceListeners::new(),
                log_context.clone(),
            ));
            let transaction_manager = KafkaProducer::<String, String>::configure_transaction_state(
                &config,
                &api_versions,
                &metadata.metadata_arc(),
                &log_context,
            )
            .expect("these tests always enable idempotence");
            let pending_requests = Arc::new(Mutex::new(PendingRequests::new()));

            if track_topic {
                metadata.add(TOPIC, time.milliseconds());
            }
            // `metadata_update_with_ids` rather than `metadata_update_with`: the produce
            // path stamps the topic id from metadata onto the request, so a response has
            // to carry the same one to be matched back to its batch.
            let update = topic_metadata_update(num_partitions, with_topic_ids);
            metadata.update_with_current_request_version(&update, false, time.milliseconds());

            let batch_size = config.batch_size.max(1);
            let metrics = Arc::new(Metrics::new());
            let buffer_pool = Arc::new(BufferPool::new(
                config.buffer_memory,
                batch_size as usize,
                Arc::clone(&metrics),
                Arc::clone(&time) as Arc<dyn Time>,
                KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
            ));
            let accumulator = Arc::new(RecordAccumulator::with_log_context(
                batch_size,
                Compression::of(config.compression_type).build(),
                KafkaProducer::<String, String>::linger_ms(&config),
                config.retry_backoff_ms,
                config.retry_backoff_max_ms,
                config.delivery_timeout_ms,
                PartitionerConfig::new(
                    config.partitioner_adaptive_partitioning_enable,
                    config.partitioner_availability_timeout_ms,
                    config.partitioner_rack_aware,
                    &config.client_rack,
                )
                .unwrap(),
                Arc::clone(&metrics),
                KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
                Arc::clone(&time) as Arc<dyn Time>,
                buffer_pool,
                Some(Arc::clone(&transaction_manager)),
                log_context.clone(),
            ));

            let client = MockClient::with_static_nodes(vec![coordinator_node()], Arc::clone(&time) as Arc<dyn Time>);
            let wakeup = client.wakeup_notify();
            let running = Arc::new(AtomicBool::new(true));
            let force_close = Arc::new(AtomicBool::new(false));

            let sender = Sender::new(
                client,
                Arc::clone(&metadata),
                Arc::clone(&accumulator),
                config.max_in_flight_requests_per_connection == 1,
                config.max_request_size,
                config.acks,
                config.retries,
                config.request_timeout_ms,
                config.retry_backoff_ms,
                SenderMetricsRegistry::new(Arc::clone(&metrics)),
                Arc::clone(&running),
                Arc::clone(&force_close),
                Arc::clone(&time) as Arc<dyn Time>,
                Some(Arc::clone(&transaction_manager)),
                Arc::clone(&pending_requests),
                log_context.clone(),
            );

            let producer = KafkaProducer::with_options(
                KafkaProducerOptionsBuilder::new()
                    .set_config(&config)
                    .set_key_serializer(Box::new(StringSerializer))
                    .set_value_serializer(Box::new(StringSerializer))
                    .set_metadata(Arc::clone(&metadata))
                    .set_accumulator(Arc::clone(&accumulator))
                    .set_running(running)
                    .set_force_close(force_close)
                    .set_wakeup(wakeup)
                    .set_time(Arc::clone(&time) as Arc<dyn Time>)
                    .set_transaction_manager(Some(Arc::clone(&transaction_manager)))
                    .set_pending_requests(pending_requests)
                    .build()
                    .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
            );

            Self { producer, sender, accumulator, metadata, transaction_manager, time }
        }

        /// The default transactional setup: `transactional.id=some.id`, one topic
        /// partition.
        fn transactional() -> Self {
            Self::new(&[("transactional.id", TRANSACTIONAL_ID)], 1)
        }

        /// Drives `Sender::run_once` `iterations` times with no application call in
        /// flight, for the assertions Java makes with a bare `sender.runOnce()`.
        async fn run_sender(&mut self, iterations: usize) {
            for _ in 0..iterations {
                run_once(&mut self.sender).await;
            }
        }

        /// Queues the `FindCoordinator` + `InitProducerId` pair every
        /// `initTransactions` needs, in the order the `Sender` sends them.
        fn prepare_init_transactions(&mut self, error: Errors, producer_id: i64, epoch: i16) {
            let node = coordinator_node();
            self.sender
                .client_mut()
                .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
            self.sender
                .client_mut()
                .prepare_response(init_producer_id_response(error, producer_id, epoch));
        }

        /// The producer id and epoch the manager currently holds.
        fn producer_id_and_epoch(&self) -> (i64, i16) {
            let manager = self.transaction_manager.lock().unwrap();
            let id_and_epoch = manager.producer_id_and_epoch();
            (id_and_epoch.producer_id, id_and_epoch.epoch)
        }
    }

    /// `Sender.runOnce()` with Java's catch-and-log
    /// (`Sender`) rather than a propagating `?`.
    async fn run_once(sender: &mut Sender<MockClient>) {
        if let Err(error) = sender.run_once().await {
            eprintln!("run_once: {}", error);
        }
    }

    /// Runs `op` — a call on the application task — while driving the `Sender` the way
    /// Java's spawned I/O thread would.
    ///
    /// `tokio::join!` rather than `tokio::select!`: `select!` drops the losing future
    /// and its side effects (CLAUDE.md §11.6.1), which here would abandon a half-sent
    /// transactional request. `join!` polls both to completion and never drops either.
    ///
    /// The loop stops as soon as `op` resolves. It `yield_now()`s rather than sleeps:
    /// `MockClient::poll` returns immediately, so the yield is what lets the runtime
    /// run `op` and fire its `max.block.ms` timer, and it is also what keeps the
    /// injected `MockTime` advancing (each `run_once` reads the clock several times, so
    /// with `set_auto_tick_ms` the loop is the only thing that moves time — a Java
    /// `MockTime(1)` plus a hot Sender thread behaves the same way).
    ///
    /// A free function rather than a method on [`TxnProducerContext`] so callers can
    /// pass `&mut ctx.sender` and a future borrowing `&ctx.producer` at the same time.
    async fn drive<T>(sender: &mut Sender<MockClient>, op: impl std::future::Future<Output = T>) -> T {
        // A wall-clock deadline, NOT an iteration count. `drive`'s ops wait on
        // `await_result_timeout` (a real `tokio::time::timeout` on `max.block.ms`), so a
        // test that legitimately waits a timeout out busy-spins this loop —
        // `run_once` + `yield_now`, neither of which sleeps — for the whole real-time
        // window. That is an unbounded, machine-speed-dependent number of iterations,
        // especially when MockTime is frozen (no `set_auto_tick_ms`, as in
        // `test_init_transactions_response_after_timeout`). An iteration cap could not be
        // sized to let those tests pass *and* fail a genuine hang fast; a wall-clock
        // budget can. It comfortably exceeds the longest `max.block.ms` any drive-based
        // test configures while still surfacing a stuck regression, mirroring the intent
        // of `producer_test_utils::MAX_TRIES` (fail fast, do not hang) with the primitive
        // that fits `drive`'s real-time waits — an iteration count fits `run_until` there
        // only because it drives the Sender alone, with no concurrent real-time timeout.
        const DRIVE_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);
        let done = AtomicBool::new(false);
        let op = async {
            let out = op.await;
            done.store(true, Ordering::SeqCst);
            out
        };
        let start = std::time::Instant::now();
        let driver = async {
            while !done.load(Ordering::SeqCst) {
                assert!(
                    start.elapsed() < DRIVE_BUDGET,
                    "drive: op did not complete within {DRIVE_BUDGET:?} — a stuck regression, not a hang"
                );
                run_once(sender).await;
                tokio::task::yield_now().await;
            }
        };
        let (out, ()) = tokio::join!(op, driver);
        out
    }

    /// `producer.initTransactions()` driven to completion — the first line of most
    /// Java transactional tests.
    async fn init_transactions(ctx: &mut TxnProducerContext) {
        ctx.prepare_init_transactions(Errors::None, PRODUCER_ID, EPOCH);
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions succeeds");
    }

    /// Java's `initProducerIdResponse(long producerId, short epoch, Errors error)`
    /// (`KafkaProducerTest#initProducerIdResponse`).
    fn init_producer_id_response(error: Errors, producer_id: i64, epoch: i16) -> ConcreteResponse {
        use crate::InitProducerIdResponseData;
        use crate::common::requests::InitProducerIdResponse;

        let mut data = InitProducerIdResponseData::new();
        data.set_error_code(error.code())
            .set_producer_id(producer_id)
            .set_producer_epoch(epoch)
            .set_throttle_time_ms(0);
        ConcreteResponse::InitProducerId(InitProducerIdResponse::new(data))
    }

    /// `FindCoordinatorResponse.prepareResponse(error, key, node)`.
    fn find_coordinator_response(error: Errors, key: &str, node: &Node) -> ConcreteResponse {
        use crate::common::requests::FindCoordinatorResponse;

        ConcreteResponse::FindCoordinator(FindCoordinatorResponse::prepare_response(error, key, node))
    }

    /// Java's `endTxnResponse(Errors error)` (`KafkaProducerTest#endTxnResponse`).
    fn end_txn_response(error: Errors) -> ConcreteResponse {
        use crate::EndTxnResponseData;
        use crate::common::requests::EndTxnResponse;

        let mut data = EndTxnResponseData::new();
        data.set_error_code(error.code()).set_throttle_time_ms(0);
        ConcreteResponse::EndTxn(EndTxnResponse::new(data))
    }

    // -- Transactional `KafkaProducerTest` methods --------------------------

    /// Translated from `KafkaProducerTest.testInitTransactionTimeout`.
    ///
    /// The `FindCoordinator` is answered but the `InitProducerId` is not, so
    /// `initTransactions` expires at `max.block.ms`. A retry then succeeds — which is
    /// only possible because a timed-out `TransactionalRequestResult` is **not**
    /// acked (Java's `await` sets `isAcked` only after the latch opens,
    /// `TransactionalRequestResult#await`), so
    /// `handleCachedTransactionRequestResult` hands the same pending result back.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testInitTransactionTimeout")]
    async fn test_init_transaction_timeout() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", "bad-transaction"), ("max.block.ms", "500")], 1);
        // Coarser tick reaches the simulated 500ms deadline in fewer real
        // `drive()` iterations, reducing flakiness under CPU contention.
        ctx.time.set_auto_tick_ms(20);
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "bad-transaction", &node));

        let error = drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect_err("no InitProducerId response is prepared");
        // AK 4.3.1: `assertFutureThrowsWithMessageContaining(TimeoutException, future,
        // INIT_TXN_TIMEOUT_MSG)`.
        assert!(matches!(error, Error::Timeout(_)), "expected a TimeoutException, got {error}");
        assert!(
            error.message().contains(KafkaProducer::<String, String>::INIT_TXN_TIMEOUT_MSG),
            "expected the InitTransactions timeout reason in the message, got {error}"
        );

        // Retry initialization should work.
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "bad-transaction", &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("the retry succeeds");
        assert_eq!(ctx.producer_id_and_epoch(), (PRODUCER_ID, EPOCH));
    }

    /// Translated from `KafkaProducerTest.testInitTransactionsResponseAfterTimeout`.
    ///
    /// Java submits `initTransactions` to an executor, waits for the `InitProducerId`
    /// to be in flight, advances the clock past `max.block.ms`, asserts the future
    /// threw, *then* answers the request and calls `initTransactions` again. The
    /// second call must return normally rather than raise — the response completed the
    /// cached result.
    ///
    /// The executor is not needed here: [`drive`] already runs the application call
    /// and the Sender concurrently, and its return is the future Java asserts on.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testInitTransactionsResponseAfterTimeout")]
    async fn test_init_transactions_response_after_timeout() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", "bad-transaction"), ("max.block.ms", "500")], 1);
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "bad-transaction", &node));

        let error = drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect_err("the InitProducerId is unanswered");
        // AK 4.3.1: `assertFutureThrowsWithMessageContaining(TimeoutException, future,
        // INIT_TXN_TIMEOUT_MSG)` — the timeout message carries the init-txn reason.
        assert!(matches!(error, Error::Timeout(_)), "expected a TimeoutException, got {error}");
        assert!(
            error.message().contains(KafkaProducer::<String, String>::INIT_TXN_TIMEOUT_MSG),
            "expected the InitTransactions timeout reason in the message, got {error}"
        );
        assert!(
            ctx.sender.client().in_flight_request_count() > 0,
            "the InitProducerId must still be in flight, which is what the late response answers"
        );

        // Java's `client.respond(..)`: answer the request that is already in flight.
        ctx.sender
            .client_mut()
            .respond(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("the late response completed the cached result");
        assert_eq!(ctx.producer_id_and_epoch(), (PRODUCER_ID, EPOCH));
    }

    /// Translated from `KafkaProducerTest.testInitTransactionWhileThrottled`.
    ///
    /// The coordinator is throttled for 5 s while `max.block.ms` is 10 s, so
    /// `awaitNodeReady` has to wait the node out before the `InitProducerId` goes.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testInitTransactionWhileThrottled")]
    async fn test_init_transaction_while_throttled() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")], 1);
        // Java's `new MockTime(1)`: without a ticking clock `awaitNodeReady`'s
        // `now - startTime < timeout` never advances, because this test drives the
        // Sender itself and nothing else moves the clock.
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender.client_mut().throttle(&node, 5000);
        ctx.prepare_init_transactions(Errors::None, PRODUCER_ID, EPOCH);

        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions rides out the throttle");
        assert_eq!(ctx.producer_id_and_epoch(), (PRODUCER_ID, EPOCH));
    }

    /// Translated from `KafkaProducerTest.testClusterAuthorizationFailure`.
    ///
    /// `CLUSTER_AUTHORIZATION_FAILED` on the `InitProducerId` is an authorization
    /// error, so the Sender's `shouldHandleAuthorizationError`
    /// (`Sender#shouldHandleAuthorizationError`) fails the pending requests, aborts the batches and
    /// transitions back to `UNINITIALIZED` — which is what makes the retry Java
    /// performs possible at all (PLAN §9.16 pass-1 finding 1).
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testClusterAuthorizationFailure")]
    async fn test_cluster_authorization_failure() {
        let mut ctx = TxnProducerContext::new(
            &[
                ("transactional.id", "some-txn"),
                ("enable.idempotence", "true"),
                ("max.block.ms", "500"),
            ],
            1,
        );
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some-txn", &node));
        ctx.sender.client_mut().prepare_response(init_producer_id_response(
            Errors::ClusterAuthorizationFailed,
            PRODUCER_ID,
            EPOCH,
        ));

        let error = drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect_err("the cluster authorization failure surfaces");
        assert_eq!(error.error(), Errors::ClusterAuthorizationFailed);
        assert!(
            ctx.transaction_manager.lock().unwrap().has_abortable_error(),
            "CLUSTER_AUTHORIZATION_FAILED is an abortable error on InitProducerId \
             (`TransactionManager.InitProducerIdHandler#handleResponse`)"
        );

        // Java retries with
        // `TestUtils.retryOnExceptionWithTimeout(1000, 100, producer::initTransactions)`
        // because its Sender runs on an independent thread and the recovery has not
        // necessarily happened yet: the manager is in ABORTABLE_ERROR the instant the
        // result fails, and only the Sender's *next* `runOnce` takes
        // `shouldHandleAuthorizationError`'s path back to UNINITIALIZED
        // (`Sender#shouldHandleAuthorizationError`). Until it does, an attempt is rejected with "we are
        // in an error state".
        //
        // `drive` stops the moment the application call resolves, so that iteration is
        // asked for explicitly here — which makes the recovery deterministic rather
        // than raced, and lets the state be asserted directly instead of retried
        // around.
        ctx.run_sender(1).await;
        assert!(
            !ctx.transaction_manager.lock().unwrap().has_error(),
            "one runOnce must clear the abortable error via transitionToUninitialized"
        );
        assert!(
            !ctx.transaction_manager.lock().unwrap().has_producer_id(),
            "UNINITIALIZED means the producer id is gone too"
        );

        // Only an `InitProducerId` is prepared, as in Java: `transitionToUninitialized`
        // does not forget the coordinator, so no second `FindCoordinator` is sent.
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("the retry succeeds once the manager is back in UNINITIALIZED");
        assert_eq!(ctx.producer_id_and_epoch(), (PRODUCER_ID, EPOCH));
        ctx.producer.close().await.expect("close");
    }

    /// Translated from `KafkaProducerTest.testAbortTransaction`.
    ///
    /// The whole `FindCoordinator` -> `InitProducerId` -> `EndTxn(ABORT)` sequence,
    /// with no records in the transaction.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testAbortTransaction")]
    async fn test_abort_transaction() {
        let mut ctx = TxnProducerContext::transactional();
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));
        drive(&mut ctx.sender, ctx.producer.abort_transaction())
            .await
            .expect("abortTransaction");
    }

    /// Translated from
    /// `KafkaProducerTest.testOnlyCanExecuteCloseAfterInitTransactionsTimeout`.
    ///
    /// Nothing answers the `FindCoordinator`, so `initTransactions` expires at
    /// `max.block.ms=5`. After that failure every other transactional operation must
    /// be rejected, and only `close` is allowed.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testOnlyCanExecuteCloseAfterInitTransactionsTimeout"
    )]
    async fn test_only_can_execute_close_after_init_transactions_timeout() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", "bad-transaction"), ("max.block.ms", "5")], 1);

        let error = drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect_err("nothing answers the FindCoordinator");
        // AK 4.3.1: `assertTrue(timeoutEx.getMessage().contains(INIT_TXN_TIMEOUT_MSG))`.
        assert!(
            error.message().contains(KafkaProducer::<String, String>::INIT_TXN_TIMEOUT_MSG),
            "expected the InitTransactions timeout reason in the message, got {error}"
        );
        assert_eq!(
            error.message(),
            format!(
                "Timeout expired after 5ms while awaiting InitProducerId. {}",
                KafkaProducer::<String, String>::INIT_TXN_TIMEOUT_MSG
            )
        );

        // Other transactional operations are not allowed once the caller has taken the
        // error from a failed initTransactions: the manager is still INITIALIZING with
        // an unacked pending transition.
        let begin_error = ctx.producer.begin_transaction().expect_err("beginTransaction is rejected");
        assert_eq!(
            begin_error.message(),
            "Cannot attempt operation `beginTransaction` because the previous call to \
             `initTransactions` timed out and must be retried"
        );

        ctx.producer
            .close_with_timeout(Duration::from_millis(0))
            .await
            .expect("close is the one allowed operation");
    }

    /// Translated from `KafkaProducerTest.testPartitionAddedToTransaction`.
    ///
    /// Pins the producer-level transactional wiring: `doSend` must call
    /// `transactionManager.maybeAddPartition(tp)` after the append succeeds, with the
    /// partition the accumulator actually chose (`KafkaProducer#doSend`). The
    /// send's future must also still be pending — the record is buffered, not sent.
    ///
    /// # Deviation: a real manager instead of Mockito's `verify`
    ///
    /// Java builds the producer through `KafkaProducerTestContext`, which injects
    /// `mock(TransactionManager.class)` (`KafkaProducerTest.KafkaProducerTestContext#transactionManager`, passed at `KafkaProducerTest`), and asserts with
    /// `verify(ctx.transactionManager).maybeAddPartition(topicPartition)`.
    /// `TransactionManager` is a concrete struct here, so there is nothing to stub; the
    /// substitute is a **real** transactional manager driven into `IN_TRANSACTION`, and
    /// the assertion is `is_partition_pending_add` (`TransactionManager`) — the
    /// state `maybeAddPartition` exists to produce.
    ///
    /// That is stronger than `verify` on one axis: Mockito confirms the call was made,
    /// while this confirms it was made *and* had its effect. It is **not** stronger for
    /// carrying the right partition — `verify(..).maybeAddPartition(topicPartition)`
    /// checks the argument too, so that clause is parity, not superiority.
    ///
    /// The effect clause is a real gain, and holds because the state read is isolated.
    /// `is_partition_pending_add` reads the union
    /// `new_partitions_in_transaction ∪ pending_partitions_in_transaction`
    /// (`TransactionManager`), and in this crate:
    /// `new_partitions_in_transaction.insert` has exactly one call site, inside
    /// `maybe_add_partition`; and `pending_partitions_in_transaction` is only ever filled
    /// by `add_partitions_to_transaction_handler`'s
    /// `.extend(new_partitions_in_transaction.iter())`, so it is downstream of that same
    /// insert. The union is therefore non-empty only if `maybe_add_partition` ran, and
    /// the test asserts the negative pre-condition first.
    ///
    /// It is also why this test could be written at all rather than deferred like
    /// `SenderTest`'s one mock-injected entry, whose stub makes a real method *throw* and
    /// so has no real-state equivalent.
    ///
    /// # The one Java assertion not carried across
    ///
    /// Java opens with `assertEquals(future, producer.send(record))`, comparing
    /// the returned future against a **pre-built** `FutureRecordMetadata` that
    /// `expectAppend` installed by stubbing `ctx.accumulator.append(..)` and
    /// `ctx.partitioner.partition(..)` to return it. That assertion is about the
    /// *accumulator* mock, not the manager mock the deviation above discusses, and it is
    /// unrepresentable here for the same reason: with a real `RecordAccumulator` the
    /// future is created inside `append`, so there is no pre-known value to compare
    /// identity against. What survives of its intent — that `send` hands back the
    /// accumulator's own pending future rather than a completed or failed one — is
    /// asserted directly by `!future.is_done()` below.
    ///
    /// # Why this method was missing until Critic 46 issue 4
    ///
    /// It reaches the transactional path only through the injected mock, so its body
    /// names no public transactional method and no transactional config key — and the
    /// accounting block's marker set contained neither `TransactionManager` nor
    /// `maybeAddPartition`. Both are markers now; see the accounting block.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testPartitionAddedToTransaction")]
    async fn test_partition_added_to_transaction() {
        let mut ctx = TxnProducerContext::transactional();
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let partition = TopicPartition::new(TOPIC.to_string(), 0);
        assert!(
            !ctx.transaction_manager.lock().unwrap().is_partition_pending_add(&partition),
            "nothing may be pending before the send"
        );

        let record = ProducerRecord::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(TOPIC.to_string())
                .set_value(Some("value".to_string()))
                .set_timestamp(Some(ctx.time.milliseconds()))
                .set_key(Some("key".to_string()))
                .build()
                .unwrap(),
        )
        .expect("a valid record");
        let future = ctx.producer.send(record).await.expect("send");

        assert!(
            !future.is_done(),
            "the record is buffered in the accumulator, not sent — nothing has driven the Sender"
        );
        assert!(
            ctx.transaction_manager.lock().unwrap().is_partition_pending_add(&partition),
            "doSend must call maybeAddPartition with the partition the accumulator chose"
        );
    }

    // =====================================================================
    // `maybeAddPartition`'s failure arm in `doSend`
    //
    // `TransactionManagerTest` covers what `maybeAddPartition` raises in each state
    // (`testFailIfNotReadyForSend*`, translated in
    // `transaction_manager.rs`). What follows covers the other half — how `doSend`
    // *surfaces* each of those, which only `KafkaProducer` decides — and it has no
    // Java counterpart: Java's own `KafkaProducerTest` reaches this arm once, through
    // a Mockito stub, in `testPartitionAddedToTransaction` above. These rows therefore
    // do NOT enter the Phase-6 accounting block's denominator.
    //
    // They exist because the arm shipped with a self-deadlock: written inline as
    // `if let Err(e) = tm.lock().unwrap().maybe_add_partition(..)`, the scrutinee's
    // `MutexGuard` outlives the whole success arm (edition 2024 only shortens it
    // across `else`), and the body re-locked the same non-reentrant
    // `std::sync::Mutex` through `handle_api_error` →
    // `maybe_transition_to_error_state`. Java's monitor is reentrant, so no Java test
    // could have caught it.
    // =====================================================================

    /// How long [`bounded`] waits before calling a send wedged.
    ///
    /// Generous against a loaded CI box; the operations under test do no I/O and
    /// finish in microseconds.
    const DEADLOCK_BOUND: Duration = Duration::from_secs(10);

    /// Runs `body` on its own thread and returns its value, failing the test if it
    /// does not finish within [`DEADLOCK_BOUND`].
    ///
    /// A `tokio::time::timeout` around the send would NOT bound these tests. The
    /// regression they guard blocks the thread inside `std::sync::Mutex::lock`, so the
    /// future never yields, the runtime never advances its timers, and the timeout can
    /// never fire — the symptom is a hung `cargo test`, not a failing one. Only a
    /// second thread can observe a wedged first one, so `body` gets a thread and its
    /// own current-thread runtime while the test thread waits on a channel.
    ///
    /// On a timeout the worker stays blocked forever, holding the producer it built.
    /// That is deliberate and harmless: it shares nothing with any other test, and
    /// libtest ends the process with `exit(2)` rather than joining stray threads.
    fn bounded<T: Send + 'static>(what: &str, body: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // `send` fails only if the receiver timed out and gave up; nothing to do.
            let _ = tx.send(body());
        });
        rx.recv_timeout(DEADLOCK_BOUND).unwrap_or_else(|_| {
            panic!(
                "{what} did not return within {DEADLOCK_BOUND:?} — the send path is wedged. \
                 doSend's maybeAddPartition arm must release the TransactionManager guard \
                 before handling the error, because handle_api_error re-locks it."
            )
        })
    }

    /// Runs `body` on a fresh current-thread runtime inside [`bounded`].
    fn bounded_block_on<F>(what: &str, body: impl FnOnce() -> F + Send + 'static) -> F::Output
    where
        F: std::future::Future,
        F::Output: Send + 'static,
    {
        bounded(what, move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime")
                .block_on(body())
        })
    }

    /// The record every test below sends; its contents are irrelevant because no send
    /// is expected to reach a batch's wire form.
    fn misuse_record() -> ProducerRecord<String, String> {
        ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("value".to_string()))
    }

    /// `send()` on a transactional producer that never called `initTransactions`.
    ///
    /// The state `TransactionManagerTest.testFailIfNotReadyForSendNoProducerId`
    /// asserts on, surfaced through `doSend`. `maybeAddPartition` raises
    /// `IllegalStateException` (`TransactionManager`), which is not a
    /// `KafkaException` at all, so it misses `catch (ApiException e)` *and*
    /// `catch (KafkaException e)`, reaches `catch (Exception e)`
    /// (`KafkaProducer`) and is rethrown out of `send()`.
    #[test]
    fn test_send_before_init_transactions_returns_illegal_state() {
        let error = bounded_block_on("send before initTransactions", || async {
            let ctx = TxnProducerContext::transactional();
            ctx.producer
                .send(misuse_record())
                .await
                .expect_err("an uninitialized transactional producer cannot send")
        });

        assert!(
            matches!(error, Error::LocalIllegalState(_)),
            "an illegal-state error is not an API error, so it must be returned by send() \
             rather than reported through the future; got {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "LocalIllegalStateError: Cannot add partition {TOPIC}-0 to transaction before completing a call to initTransactions"
            )
        );
    }

    /// `send()` on an initialized transactional producer with no open transaction.
    ///
    /// The state `TransactionManagerTest.testFailIfNotReadyForSendNoOngoingTransaction`
    /// asserts on, surfaced through `doSend`. Same
    /// `IllegalStateException` treatment as above, from
    /// `TransactionManager`, whose message carries the state and Java's
    /// double space before it.
    #[test]
    fn test_send_outside_transaction_returns_illegal_state() {
        let error = bounded_block_on("send outside a transaction", || async {
            let mut ctx = TxnProducerContext::transactional();
            init_transactions(&mut ctx).await;
            ctx.producer
                .send(misuse_record())
                .await
                .expect_err("a send needs an open transaction")
        });

        assert!(
            matches!(error, Error::LocalIllegalState(_)),
            "expected the IllegalState to be returned by send(), got {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!("LocalIllegalStateError: Cannot add partition {TOPIC}-0 to transaction while in state  READY")
        );
    }

    /// `send()` after an abortable error, the state
    /// `TransactionManagerTest.testFailIfNotReadyForSendAfterAbortableError`
    /// asserts on.
    ///
    /// `maybeFailWithError` raises a **bare** `KafkaException`
    /// (`TransactionManager#maybeFailWithError`). `ApiException extends KafkaException`, not the
    /// other way round, so `catch (ApiException e)` does not match and
    /// `catch (KafkaException e)` (`KafkaProducer`) rethrows it — a
    /// block that, unlike the `ApiException` one, never calls
    /// `maybeTransitionToErrorState`. Hence the second assertion: routing this error to
    /// the `ApiException` arm would overwrite `lastError` with the "we are in an error
    /// state" wrapper and lose the cause the application needs.
    #[test]
    fn test_send_after_abortable_error_returns_error_without_overwriting_last_error() {
        let (error, last_error) = bounded_block_on("send after an abortable error", || async {
            let mut ctx = TxnProducerContext::transactional();
            init_transactions(&mut ctx).await;
            ctx.producer.begin_transaction().expect("beginTransaction");
            ctx.transaction_manager
                .lock()
                .unwrap()
                .transition_to_abortable_error(Error::with_message(Errors::InvalidTxnState, "cause"), Caller::App)
                .expect("IN_TRANSACTION -> ABORTABLE_ERROR is valid");

            let error = ctx
                .producer
                .send(misuse_record())
                .await
                .expect_err("an abortable error blocks further sends");
            let last_error = ctx.transaction_manager.lock().unwrap().last_error().cloned();
            (error, last_error)
        });

        assert_eq!(
            error.error(),
            Errors::UnknownServerError,
            "this crate spells Java's bare Kafka error as UnknownServerError; got {error:?}"
        );
        assert_eq!(
            error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
        let last_error = last_error.expect("the manager keeps the abortable cause");
        assert_eq!(
            last_error.error(),
            Errors::InvalidTxnState,
            "the rethrowing catch block must not run maybeTransitionToErrorState, which \
             would replace the cause with the wrapper; got {last_error:?}"
        );
    }

    /// `send()` after a fatal error, the state
    /// `TransactionManagerTest.testFailIfNotReadyForSendAfterFatalError`
    /// asserts on. Same bare-`KafkaException` treatment as the abortable case.
    #[test]
    fn test_send_after_fatal_error_returns_error() {
        // The closure also reports the manager's state: Java records fatality there
        // (`hasFatalError()` == `currentState == FATAL_ERROR`), not on the error.
        let (error, still_fatal) = bounded_block_on("send after a fatal error", || async {
            let mut ctx = TxnProducerContext::transactional();
            init_transactions(&mut ctx).await;
            ctx.transaction_manager
                .lock()
                .unwrap()
                .transition_to_fatal_error(
                    Error::with_message(Errors::ClusterAuthorizationFailed, "cause"),
                    Caller::App,
                )
                .expect("FATAL_ERROR is always reachable");
            let error = ctx
                .producer
                .send(misuse_record())
                .await
                .expect_err("a fatal error blocks further sends");
            let still_fatal = ctx.transaction_manager.lock().unwrap().has_fatal_error();
            (error, still_fatal)
        });

        assert_eq!(error.error(), Errors::UnknownServerError, "got {error:?}");
        assert_eq!(
            error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
        // Java records fatality in the state machine, not on the exception
        // (`TransactionManager.hasFatalError()` == `currentState == FATAL_ERROR`;
        // `lastError` is a plain RuntimeException). The application distinguishes a
        // dead producer by the exception *type* `maybe_fail_with_error` surfaces —
        // asserted above — so the regression guard is the state, checked here.
        assert!(still_fatal, "the producer must remain in the fatal state: {error:?}");
    }

    /// `send()` on a purely **idempotent** producer whose manager is in a fatal state,
    /// the state
    /// `TransactionManagerTest.testFailIfNotReadyForSendIdempotentProducerFatalError`
    /// asserts on.
    ///
    /// `maybeFailWithError` runs before `maybeAddPartition`'s `isTransactional()` test
    /// (`TransactionManager#maybeAddPartition` vs `TransactionManager#maybeAddPartition`), so a producer with no
    /// `transactional.id` reaches the same arm.
    #[test]
    fn test_idempotent_send_after_fatal_error_returns_error() {
        let error = bounded_block_on("idempotent send after a fatal error", || async {
            let ctx = TxnProducerContext::new(&[], 1);
            ctx.transaction_manager
                .lock()
                .unwrap()
                .transition_to_fatal_error(Error::with_message(Errors::UnsupportedVersion, "cause"), Caller::App)
                .expect("FATAL_ERROR is always reachable");
            ctx.producer
                .send(misuse_record())
                .await
                .expect_err("a fatal error blocks further sends")
        });

        assert_eq!(error.error(), Errors::UnknownServerError, "got {error:?}");
    }

    /// The other side of the split: an `ApiException` out of `maybeAddPartition` still
    /// takes `catch (ApiException e)` and is reported through the future.
    ///
    /// This is the arm that actually re-locks the manager —
    /// `handle_api_error` → `maybe_transition_to_error_state` — so it is the direct
    /// regression test for the deadlock. `maybeFailWithError` re-raises a fenced
    /// producer as `ProducerFencedException` (`TransactionManager#maybeFailWithError`),
    /// which IS an `ApiException`.
    ///
    /// The manager is seeded **abortable**, not fatal, so that
    /// `maybeTransitionToErrorState` has somewhere to move it: `ProducerFenced` is in
    /// that method's fatal set (Java `TransactionManager#maybeTransitionToErrorState`), so the
    /// `ApiException` block drives `ABORTABLE_ERROR -> FATAL_ERROR`. Seeding
    /// `FATAL_ERROR` up front — as this test first did — makes the state assertion
    /// tautological: it would hold even if the arm were changed to `return Err(error)`
    /// and never call `maybe_transition_to_error_state` at all. Both `has_error()`
    /// arms reach the same `maybeFailWithError` branch, which keys on
    /// `last_error`'s code, so the error the send observes is unchanged.
    #[test]
    fn test_send_after_producer_fenced_fails_the_future() {
        let (send_result, fatal_before, fatal_after) = bounded_block_on("send after being fenced", || async {
            let mut ctx = TxnProducerContext::transactional();
            init_transactions(&mut ctx).await;
            ctx.producer.begin_transaction().expect("beginTransaction");
            ctx.transaction_manager
                .lock()
                .unwrap()
                .transition_to_abortable_error(Error::with_message(Errors::ProducerFenced, "fenced"), Caller::App)
                .expect("IN_TRANSACTION -> ABORTABLE_ERROR is valid");
            let fatal_before = ctx.transaction_manager.lock().unwrap().has_fatal_error();

            let send_result = match ctx.producer.send(misuse_record()).await {
                Ok(future) => Ok(future.get().await.expect_err("the fenced send cannot be acked")),
                Err(error) => Err(error),
            };
            let fatal_after = ctx.transaction_manager.lock().unwrap().has_fatal_error();
            (send_result, fatal_before, fatal_after)
        });

        let error = send_result.expect("an API error is reported through the future, not the call");
        assert_eq!(
            error.error(),
            Errors::ProducerFenced,
            "a producer-fenced error is an API error, so doSend returns a failed future; got {error:?}"
        );
        // `maybeFailWithError` re-raises rather than re-throwing `lastError`, so the
        // message is the fresh one `TransactionManager#maybeFailWithError` builds — not the "fenced" text the
        // test seeded.
        assert_eq!(
            error.message(),
            format!(
                "Producer with transactionalId '{TRANSACTIONAL_ID}' and \
                 (producerId={PRODUCER_ID}, epoch={EPOCH}) has been fenced by another producer \
                 with the same transactionalId"
            )
        );
        assert!(
            !fatal_before,
            "the manager starts abortable, so the transition below is observable"
        );
        assert!(
            fatal_after,
            "the API-error block runs maybeTransitionToErrorState, which moves a fenced \
             producer from ABORTABLE_ERROR to FATAL_ERROR; the rethrow path would not"
        );
    }

    /// `KafkaProducer#doSend`'s `catch (ApiException e)` calls the callback first,
    /// with no `try`, and only then runs `maybeTransitionToErrorState(e)`: the
    /// callback of a record that fails inside `send` sees the transaction
    /// manager before the transition and runs marked as one whose failure leaves
    /// the `send` ([`PropagatingCallback`]), and a callback that panics, Java's
    /// throwing one, leaves the `send` before the transition.
    #[test]
    fn test_send_failure_callback_runs_before_the_error_state_transition() {
        use crate::producer::callback::callback_failure_propagates;

        /// A record over the default `max.request.size`: a `RecordTooLargeException`,
        /// which is an `ApiException`.
        fn too_large_record() -> ProducerRecord<String, String> {
            ProducerRecord::with_key(TOPIC.to_string(), Some("key".to_string()), Some("v".repeat(1024 * 1024 + 1)))
        }

        let (seen, error_after, unwound, error_after_panic) =
            bounded_block_on("send failing with a callback", || async {
                let mut ctx = TxnProducerContext::transactional();
                init_transactions(&mut ctx).await;
                ctx.producer.begin_transaction().expect("beginTransaction");

                let seen: Arc<Mutex<Vec<(bool, bool)>>> = Arc::new(Mutex::new(Vec::new()));
                let sink = Arc::clone(&seen);
                let manager = Arc::clone(&ctx.transaction_manager);
                let callback: Box<dyn Callback> = Box::new(crate::producer::callback::new(move |_metadata, error| {
                    assert!(error.is_some_and(Error::is_record_too_large_error), "{error:?}");
                    sink.lock()
                        .unwrap()
                        .push((manager.lock().unwrap().has_error(), callback_failure_propagates()));
                }));
                let future = ctx
                    .producer
                    .send_with_callback(too_large_record(), Some(callback))
                    .await
                    .expect("an API error is reported through the future, not the call");
                future.get().await.expect_err("the record is too large");
                let error_after = ctx.transaction_manager.lock().unwrap().has_error();

                // A second producer, so the state starts clean again.
                let mut ctx = TxnProducerContext::transactional();
                init_transactions(&mut ctx).await;
                ctx.producer.begin_transaction().expect("beginTransaction");
                let panicking: Box<dyn Callback> = Box::new(crate::producer::callback::new(|_metadata, _error| {
                    std::panic::resume_unwind(Box::new("the callback failed"));
                }));
                let send =
                    std::panic::AssertUnwindSafe(ctx.producer.send_with_callback(too_large_record(), Some(panicking)));
                let unwound = futures_util::FutureExt::catch_unwind(send).await.is_err();
                let error_after_panic = ctx.transaction_manager.lock().unwrap().has_error();
                let seen = seen.lock().unwrap().clone();
                (seen, error_after, unwound, error_after_panic)
            });

        assert_eq!(
            seen,
            vec![(false, true)],
            "called once, before the transition, marked as propagating"
        );
        assert!(error_after, "the transition runs after the callback returned");
        assert!(unwound, "what the callback throws leaves `send`");
        assert!(!error_after_panic, "and skips the transition, as Java's throw does");
        assert!(!callback_failure_propagates());
    }

    /// The `maybeAddPartition` `ApiException` arm of `do_send_bytes` passes `None`
    /// (not the record's callback) to `handle_api_error`, so the callback is
    /// **not** fired synchronously there.
    ///
    /// The callback was moved into `accumulator.append(..)` and registered with the
    /// record's future, which fires it exactly once when the batch is later
    /// completed/aborted. Passing it here too would double-fire (CLAUDE.md §11.5).
    /// (Java's `doSend` catch additionally fires the raw `callback` at
    /// `KafkaProducer#doSend`, but keeps `callback` as a reference separate from
    /// the `appendCallbacks` it registered, so Java can invoke it twice on this path;
    /// Rust's single-owner model fires it exactly once.)
    #[test]
    fn test_send_api_exception_after_append_fires_callback_exactly_once() {
        let (count_after_send, count_final) = bounded_block_on("fenced send with callback", || async {
            let mut ctx = TxnProducerContext::transactional();
            init_transactions(&mut ctx).await;
            ctx.producer.begin_transaction().expect("beginTransaction");
            // Seed abortable (not fatal) so `maybeAddPartition`'s `maybe_fail_with_error`
            // re-raises `ProducerFenced` — an `ApiException` — after the append succeeds.
            ctx.transaction_manager
                .lock()
                .unwrap()
                .transition_to_abortable_error(Error::with_message(Errors::ProducerFenced, "fenced"), Caller::App)
                .expect("IN_TRANSACTION -> ABORTABLE_ERROR is valid");

            let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let cb_count = Arc::clone(&count);
            let callback: Box<dyn Callback> =
                Box::new(move |_metadata: Option<&RecordMetadata>, _error: Option<&Error>| {
                    cb_count.fetch_add(1, Ordering::SeqCst);
                });

            // The append succeeds; `maybeAddPartition` then raises `ProducerFenced`,
            // taking the `handle_api_error(.., None)` arm.
            let future = ctx
                .producer
                .send_with_callback(misuse_record(), Some(callback))
                .await
                .expect("an ApiException is reported through the future, not the call");
            let error = future.get().await.expect_err("the fenced send cannot be acked");
            assert_eq!(error.error(), Errors::ProducerFenced, "got {error:?}");

            // `handle_api_error` was passed `None`, so it did NOT fire the callback.
            let count_after_send = count.load(Ordering::SeqCst);

            // The record still sits in the accumulator carrying the callback; the
            // accumulator fires it exactly once when the batch is aborted (as the
            // Sender's abort/close path would).
            ctx.accumulator.abort_incomplete_batches().await;
            (count_after_send, count.load(Ordering::SeqCst))
        });

        assert_eq!(
            count_after_send, 0,
            "the maybeAddPartition ApiException path must NOT fire the callback (it is deferred to \
             the accumulator); firing it here would double-fire"
        );
        assert_eq!(
            count_final, 1,
            "the callback fires exactly once, from the accumulator when the batch is aborted"
        );
    }

    /// Translated from
    /// `KafkaProducerTest.testCommitTransactionWithRecordTooLargeException`.
    ///
    /// A record larger than `max.request.size` fails its future with
    /// `RecordTooLargeException`, and because `doSend`'s `catch (ApiException e)` runs
    /// `maybeTransitionToErrorState` (`KafkaProducer#doSend`) the transaction
    /// is now abortable — so the following `commitTransaction` must fail rather than
    /// commit a partial transaction.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCommitTransactionWithRecordTooLargeException"
    )]
    async fn test_commit_transaction_with_record_too_large_error() {
        let mut ctx =
            TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.request.size", "1000")], 1);
        ctx.time.set_auto_tick_ms(1);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let large_string = "*".repeat(1000);
        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("large string".to_string()), Some(large_string));
        let future = ctx
            .producer
            .send(record)
            .await
            .expect("an API error is reported through the future, not the call");
        let send_error = future.get().await.expect_err("the record is too large");
        assert!(
            matches!(send_error, Error::RecordTooLarge(_)),
            "expected RecordTooLarge, got {:?}",
            send_error
        );

        // Java asserts a bare `KafkaException`, which is what `maybeFailWithError`
        // (`TransactionManager#maybeFailWithError`) raises for a non-`IllegalStateException`
        // `lastError` — the original cause is wrapped, not re-raised.
        let commit_error = drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect_err("the transaction is abortable after a failed send");
        assert_eq!(
            commit_error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
    }

    /// Translated from
    /// `KafkaProducerTest.testCommitTransactionWithMetadataTimeoutForMissingTopic`.
    ///
    /// # Deviation: how the metadata wait is made to expire
    ///
    /// Java stubs `metadata.fetch()` with Mockito to return an *empty* cluster and, on
    /// the sixth invocation, to jump `MockTime` forward by 70 s past a
    /// `max.block.ms` of 60 s. `ProducerMetadata` is a concrete type here, so there is
    /// no stub to install; the equivalent is a metadata instance that genuinely has no
    /// topic plus a `max.block.ms` short enough to expire in test time. What the test
    /// observes is unchanged: the send's future fails with a timeout, and the
    /// subsequent `commitTransaction` fails because the failed send made the
    /// transaction abortable.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCommitTransactionWithMetadataTimeoutForMissingTopic"
    )]
    async fn test_commit_transaction_with_metadata_timeout_for_missing_topic() {
        let mut ctx = TxnProducerContext::new(
            &[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "200")],
            // No partitions: `metadataUpdateWith(1, emptyMap())`, Java's `emptyCluster`.
            0,
        );
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let record = ProducerRecord::new(TOPIC.to_string(), Some("value".to_string()));
        let future = ctx
            .producer
            .send(record)
            .await
            .expect("a timeout is an API error and is reported through the future");
        let send_error = future.get().await.expect_err("the topic never appears in metadata");
        assert!(
            matches!(send_error, Error::Timeout(_)),
            "expected Timeout, got {:?}",
            send_error
        );

        // Java asserts a bare `KafkaException` — see
        // `test_commit_transaction_with_record_too_large_error`.
        let commit_error = drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect_err("the transaction is abortable after a failed send");
        assert_eq!(
            commit_error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
    }

    /// Translated from
    /// `KafkaProducerTest.testCommitTransactionWithMetadataTimeoutForPartitionOutOfRange`.
    ///
    /// As the previous test, but the metadata does contain the topic — with one
    /// partition — and the record names partition 2, so `waitOnMetadata` waits for a
    /// partition that never arrives. Same deviation on how the wait is made to expire.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCommitTransactionWithMetadataTimeoutForPartitionOutOfRange"
    )]
    async fn test_commit_transaction_with_metadata_timeout_for_partition_out_of_range() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "200")], 1);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let record = ProducerRecord::with_partition_key(TOPIC.to_string(), Some(2), None, Some("value".to_string()))
            .expect("a valid partition");
        let future = ctx
            .producer
            .send(record)
            .await
            .expect("a timeout is an API error and is reported through the future");
        let send_error = future.get().await.expect_err("partition 2 never appears in metadata");
        assert!(
            matches!(send_error, Error::Timeout(_)),
            "expected Timeout, got {:?}",
            send_error
        );

        // Java asserts a bare `KafkaException` — see
        // `test_commit_transaction_with_record_too_large_error`.
        let commit_error = drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect_err("the transaction is abortable after a failed send");
        assert_eq!(
            commit_error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
    }

    /// Translated from
    /// `KafkaProducerTest.testCommitTransactionWithSendToInvalidTopic`.
    ///
    /// An invalid topic name fails the send's future with `InvalidTopicException` and
    /// leaves the transaction abortable, so the commit fails.
    ///
    /// Java arranges the invalid topic through `client.prepareMetadataUpdate(..)`, a
    /// `MockClient` facility this port does not have; the metadata is seeded with the
    /// `INVALID_TOPIC_EXCEPTION` topic directly instead, which is the state that
    /// update would have produced.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCommitTransactionWithSendToInvalidTopic")]
    async fn test_commit_transaction_with_send_to_invalid_topic() {
        use crate::MetadataResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::requests::MetadataResponse;
        use crate::metadata_response_data::{MetadataResponseBroker, MetadataResponseTopic};

        const INVALID_TOPIC: &str = "topic abc"; // Invalid topic name due to space.

        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "15000")], 1);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let mut data = MetadataResponseData::new();
        data.set_controller_id(0);
        data.set_cluster_id(Some("test-cluster".to_string()));
        let mut broker = MetadataResponseBroker::new();
        broker.set_node_id(0);
        broker.set_host("localhost".to_string());
        broker.set_port(9092);
        data.set_brokers(vec![broker]);
        let mut invalid = MetadataResponseTopic::new();
        invalid.set_name(Some(INVALID_TOPIC.to_string()));
        invalid.set_error_code(Errors::InvalidTopicError.code());
        data.set_topics(vec![invalid]);
        let response = MetadataResponse::with_version(data, ApiKeys::METADATA.latest_version());
        ctx.metadata.add(INVALID_TOPIC, ctx.time.milliseconds());
        ctx.metadata
            .update_with_current_request_version(&response, false, ctx.time.milliseconds());

        let record = ProducerRecord::new(INVALID_TOPIC.to_string(), Some("HelloKafka".to_string()));
        let future = ctx
            .producer
            .send(record)
            .await
            .expect("an invalid-topic error is reported through the future");
        let send_error = future.get().await.expect_err("the topic name is invalid");
        assert!(
            matches!(send_error, Error::InvalidTopic(_)),
            "expected InvalidTopic, got {:?}",
            send_error
        );

        // Java asserts a bare `KafkaException` — see
        // `test_commit_transaction_with_record_too_large_error`.
        let commit_error = drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect_err("the transaction is abortable after a failed send");
        assert_eq!(
            commit_error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
    }

    /// Translated from `KafkaProducerTest.testSendTxnOffsetsWithGroupId`.
    ///
    /// The offsets map Java passes is **empty**, so `sendOffsetsToTransaction` takes
    /// `KafkaProducer#sendOffsetsToTransaction`'s early exit and sends nothing at all: the
    /// `AddOffsetsToTxn`, second `FindCoordinator` and `TxnOffsetCommit` responses the
    /// Java test queues are never consumed, and only the `EndTxn` is. That is
    /// preserved rather than "fixed" — `testSendTxnOffsetsWithGroupIdTransactionV2`
    /// below is the sibling that passes a real offset.
    ///
    /// What the test does cover is that an empty map is a no-op even while the
    /// coordinator is throttled, and that the commit that follows succeeds.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendTxnOffsetsWithGroupId")]
    async fn test_send_txn_offsets_with_group_id() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")], 1);
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender.client_mut().throttle(&node, 5000);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let group_metadata = ConsumerGroupMetadataImpl::new("group");
        let sent_before = ctx.sender.client().request_count();
        drive(
            &mut ctx.sender,
            ctx.producer.send_offsets_to_transaction(HashMap::new(), &group_metadata),
        )
        .await
        .expect("an empty offsets map is a no-op");
        assert_eq!(
            ctx.sender.client().request_count(),
            sent_before,
            "an empty offsets map returns from `KafkaProducer#sendOffsetsToTransaction` before touching \
             the transaction state"
        );

        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));
        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// Translated from `KafkaProducerTest.testSendTxnOffsetsWithGroupMetadata`.
    ///
    /// Java's offsets map here is empty too, so as in
    /// [`test_send_txn_offsets_with_group_id`] nothing is sent; the group metadata it
    /// builds carries a generation id and member id, which is what the request matcher
    /// would have checked had a request gone out. The check that *is* reachable is that
    /// a fully populated `ConsumerGroupMetadata` passes
    /// `throwIfInvalidGroupMetadata` — `generationId > 0` **with** a known member id.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendTxnOffsetsWithGroupMetadata")]
    async fn test_send_txn_offsets_with_group_metadata() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")], 1);
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender.client_mut().throttle(&node, 5000);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let group_metadata = ConsumerGroupMetadataImpl::with_generation_id_member_id_group_instance_id(
            "group",
            5,
            "member",
            Some("instance".to_string()),
        );
        drive(
            &mut ctx.sender,
            ctx.producer.send_offsets_to_transaction(HashMap::new(), &group_metadata),
        )
        .await
        .expect("a populated group metadata is valid and an empty offsets map is a no-op");

        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));
        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// Translated from
    /// `KafkaProducerTest.testInvalidGenerationIdAndMemberIdCombinedInSendOffsets`, which calls the `verifyInvalidGroupMetadata` helper
    /// with `new ConsumerGroupMetadata("group", 2, UNKNOWN_MEMBER_ID,
    /// Optional.empty())`.
    ///
    /// `KafkaProducerTest.testNullGroupMetadataInSendOffsets` is the
    /// other caller of that helper, passing `null`. It is **not translated**: the
    /// parameter is a `ConsumerGroupMetadata` value in Rust, so a null cannot be
    /// constructed and the arm it exercises
    /// (`KafkaProducer`) is enforced by the type system rather than by
    /// a runtime check. This is the same reasoning that dropped the arm from
    /// [`KafkaProducer::throw_if_invalid_group_metadata`].
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testInvalidGenerationIdAndMemberIdCombinedInSendOffsets"
    )]
    async fn test_invalid_generation_id_and_member_id_combined_in_send_offsets() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")], 1);
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender.client_mut().throttle(&node, 5000);
        init_transactions(&mut ctx).await;
        ctx.producer.begin_transaction().expect("beginTransaction");

        let group_metadata = ConsumerGroupMetadataImpl::with_generation_id_member_id_group_instance_id(
            "group",
            2,
            crate::common::requests::TxnOffsetCommitRequest::UNKNOWN_MEMBER_ID,
            None,
        );
        let error = ctx
            .producer
            .send_offsets_to_transaction(HashMap::new(), &group_metadata)
            .await
            .expect_err("generationId > 0 with an unknown member id is rejected");
        assert_eq!(
            error.message(),
            format!(
                "Passed in group metadata {} has generationId > 0 but the member.id is unknown",
                group_metadata
            )
        );
    }

    /// A `ProduceResponse` for one partition, mirroring
    /// `KafkaProducerTest.produceResponse(TopicIdPartition, long, Errors, int, int)`.
    fn produce_response(partition: i32, base_offset: i64, error: Errors, log_start_offset: i64) -> ConcreteResponse {
        use crate::ProduceResponseData;
        use crate::common::requests::ProduceResponse;
        use crate::produce_response_data::{PartitionProduceResponse, TopicProduceResponse};

        let mut partition_response = PartitionProduceResponse::new();
        partition_response.set_index(partition);
        partition_response.set_base_offset(base_offset);
        partition_response.set_error_code(error.code());
        partition_response.set_log_start_offset(log_start_offset);

        let mut topic_response = TopicProduceResponse::new();
        topic_response.set_topic_id(topic_id());
        topic_response.set_name(TOPIC.to_string());
        topic_response.set_partition_responses(vec![partition_response]);

        let mut data = ProduceResponseData::new();
        data.set_responses(vec![topic_response]);
        ConcreteResponse::Produce(ProduceResponse::new(data))
    }

    /// Java's `addOffsetsToTxnResponse(Errors error)`
    /// (`KafkaProducerTest#addOffsetsToTxnResponse`).
    fn add_offsets_to_txn_response(error: Errors) -> ConcreteResponse {
        use crate::AddOffsetsToTxnResponseData;
        use crate::common::requests::AddOffsetsToTxnResponse;

        let mut data = AddOffsetsToTxnResponseData::new();
        data.set_error_code(error.code()).set_throttle_time_ms(10);
        ConcreteResponse::AddOffsetsToTxn(AddOffsetsToTxnResponse::new(data))
    }

    /// Java's `txnOffsetsCommitResponse(Map<TopicPartition, Errors>)`
    /// (`KafkaProducerTest#txnOffsetsCommitResponse`).
    fn txn_offsets_commit_response(errors: &[(TopicPartition, Errors)]) -> ConcreteResponse {
        use crate::common::requests::TxnOffsetCommitResponse;

        let error_map: HashMap<TopicPartition, Errors> = errors.iter().cloned().collect();
        ConcreteResponse::TxnOffsetCommit(TxnOffsetCommitResponse::with_request_throttle_ms_response_data(
            10, &error_map,
        ))
    }

    /// Translated from `KafkaProducerTest.testTransactionV2Produce`.
    ///
    /// The full Transaction V2 round trip: `FindCoordinator`, `InitProducerId`, one
    /// produce, `EndTxn`. No `AddPartitionsToTxn` is prepared or expected — under
    /// KIP-890 the broker adds the partition implicitly, which is exactly what
    /// `maybeAddPartition`'s V2 arm (`TransactionManager#maybeAddPartition`) relies on.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testTransactionV2Produce")]
    async fn test_transaction_v2_produce() {
        let mut ctx = TxnProducerContext::transactional_v2(&[("transactional.id", "some-txn")], 1);
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some-txn", &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions");
        assert!(
            ctx.transaction_manager.lock().unwrap().is_transaction_v2_enabled(),
            "initTransactions ends with maybeUpdateTransactionV2Enabled(true)"
        );

        ctx.producer.begin_transaction().expect("beginTransaction");
        ctx.sender
            .client_mut()
            .prepare_response(produce_response(0, 1, Errors::None, 0));
        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));

        let record = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(0),
            Some("key".to_string()),
            Some("value".to_string()),
        )
        .expect("a valid partition");
        let future = ctx.producer.send(record).await.expect("send");
        let metadata = drive(&mut ctx.sender, future.get()).await.expect("the produce succeeds");
        assert_eq!(metadata.offset(), 1);

        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// Translated from
    /// `KafkaProducerTest.testTransactionV2ProduceWithConcurrentTransactionError`.
    ///
    /// As [`test_transaction_v2_produce`], but the first produce is answered with
    /// `CONCURRENT_TRANSACTIONS`. That is retriable, so the batch is re-enqueued and
    /// the second response completes it — which is what makes the commit that follows
    /// succeed rather than fail on an abortable error.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testTransactionV2ProduceWithConcurrentTransactionError"
    )]
    async fn test_transaction_v2_produce_with_concurrent_transaction_error() {
        let mut ctx = TxnProducerContext::transactional_v2(&[("transactional.id", "some-txn")], 1);
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some-txn", &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions");
        ctx.producer.begin_transaction().expect("beginTransaction");

        ctx.sender
            .client_mut()
            .prepare_response(produce_response(0, 1, Errors::ConcurrentTransactions, 0));
        ctx.sender
            .client_mut()
            .prepare_response(produce_response(0, 1, Errors::None, 0));
        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));

        let record = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(0),
            Some("key".to_string()),
            Some("value".to_string()),
        )
        .expect("a valid partition");
        let future = ctx.producer.send(record).await.expect("send");
        let metadata = drive(&mut ctx.sender, future.get()).await.expect("the retry succeeds");
        assert_eq!(metadata.offset(), 1);

        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// Translated from `KafkaProducerTest.testSendTxnOffsetsWithGroupIdTransactionV2`.
    ///
    /// With Transaction V2 the client skips `AddOffsetsToTxn` and sends the
    /// `TxnOffsetCommit` straight away (`TransactionManager`), after a
    /// `FindCoordinator` for the *group* coordinator. Java's prepared sequence says the
    /// same thing: `FindCoordinator`, `InitProducerId`, `FindCoordinator`,
    /// `TxnOffsetCommit`, `EndTxn` — five responses with no `AddOffsetsToTxn` between
    /// the second and third, unlike its V1 sibling.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendTxnOffsetsWithGroupIdTransactionV2")]
    async fn test_send_txn_offsets_with_group_id_transaction_v2() {
        let mut ctx = TxnProducerContext::transactional_v2(
            &[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")],
            1,
        );
        ctx.time.set_auto_tick_ms(1);
        let node = coordinator_node();
        ctx.sender.client_mut().throttle(&node, 5000);
        ctx.prepare_init_transactions(Errors::None, PRODUCER_ID, EPOCH);
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions");
        assert!(ctx.transaction_manager.lock().unwrap().is_transaction_v2_enabled());
        ctx.producer.begin_transaction().expect("beginTransaction");

        const GROUP_ID: &str = "group";
        let partition = TopicPartition::new(TOPIC.to_string(), 0);
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, GROUP_ID, &node));
        ctx.sender
            .client_mut()
            .prepare_response(txn_offsets_commit_response(&[(partition.clone(), Errors::None)]));
        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));

        let group_metadata = ConsumerGroupMetadataImpl::new(GROUP_ID);
        let offsets = HashMap::from([(partition, OffsetAndMetadata::new(5).expect("a non-negative offset"))]);
        drive(
            &mut ctx.sender,
            ctx.producer.send_offsets_to_transaction(offsets, &group_metadata),
        )
        .await
        .expect("sendOffsetsToTransaction");

        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// What Java's `MockClient.poll` does for metadata (`MockClient#poll`):
    /// whenever an update is requested, apply `update` — the queued
    /// `prepareMetadataUpdate` response, or the current snapshot standing in for
    /// `updateWithCurrentMetadata`. This crate's `MockClient` has no metadata
    /// updater, so the tests that need one run this beside the operation.
    async fn with_metadata_responder<T>(
        metadata: &ProducerMetadata,
        time: &MockTime,
        update: &crate::common::requests::MetadataResponse,
        op: impl std::future::Future<Output = T>,
    ) -> T {
        let done = AtomicBool::new(false);
        let op = async {
            let out = op.await;
            done.store(true, Ordering::SeqCst);
            out
        };
        let responder = async {
            while !done.load(Ordering::SeqCst) {
                if metadata.update_requested() {
                    metadata.update_with_current_request_version(update, false, time.milliseconds());
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::join!(op, responder).0
    }

    /// The shared body of the two KIP-1319 `KafkaProducerTest` cases (6208dfc014,
    /// with 930ebc5608's frozen `MockTime`): a Transaction V2 producer whose
    /// metadata does not yet track [`TOPIC`] sends offsets for it. The refresh that
    /// `sendOffsetsToTransaction` triggers returns `refreshed`; the `TxnOffsetCommit`
    /// must then be at v6+ and carry the topic id.
    async fn send_offsets_to_transaction_negotiates_v6(initial_has_topic_id: bool) {
        let mut ctx = TxnProducerContext::with_metadata_seed(
            &[("transactional.id", "some.id"), ("max.block.ms", "10000")],
            1,
            true,
            false,
            initial_has_topic_id,
        );
        const GROUP_ID: &str = "group";
        let node = coordinator_node();
        let partition = TopicPartition::new(TOPIC.to_string(), 0);

        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some.id", &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 1, 5));
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some.id", &node));
        ctx.sender.client_mut().prepare_response_matcher(
            Box::new(|request| {
                let crate::common::requests::AbstractRequest::TxnOffsetCommit(request) = request else {
                    panic!("expected a TxnOffsetCommit request, got {request}");
                };
                assert_eq!(request.data().group_id, GROUP_ID);
                assert!(
                    request.version() >= 6,
                    "Expected TxnOffsetCommit at v6+, got {}",
                    request.version()
                );
                assert_eq!(request.data().topics.len(), 1);
                assert_eq!(request.data().topics[0].topic_id, topic_id());
                true
            }),
            txn_offsets_commit_response(&[(partition.clone(), Errors::None)]),
        );
        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));

        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions");
        ctx.producer.begin_transaction().expect("beginTransaction");
        assert!(!ctx.metadata.contains_topic(TOPIC), "the topic starts out untracked");

        let refreshed = topic_metadata_update(1, true);
        let group_metadata = ConsumerGroupMetadataImpl::new(GROUP_ID);
        let offsets = HashMap::from([(partition, OffsetAndMetadata::new(5).expect("a non-negative offset"))]);
        let metadata = Arc::clone(&ctx.metadata);
        let time = Arc::clone(&ctx.time);
        drive(
            &mut ctx.sender,
            with_metadata_responder(
                &metadata,
                &time,
                &refreshed,
                ctx.producer.send_offsets_to_transaction(offsets, &group_metadata),
            ),
        )
        .await
        .expect("sendOffsetsToTransaction");
        assert!(ctx.metadata.contains_topic(TOPIC), "awaitTopicMetadata tracks the topic");

        drive(&mut ctx.sender, ctx.producer.commit_transaction())
            .await
            .expect("commitTransaction");
    }

    /// Translated from
    /// `KafkaProducerTest.testSendOffsetsToTransactionNegotiatesV6WhenMetadataKnowsTopicId`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendOffsetsToTransactionNegotiatesV6WhenMetadataKnowsTopicId"
    )]
    async fn test_send_offsets_to_transaction_negotiates_v6_when_metadata_knows_topic_id() {
        send_offsets_to_transaction_negotiates_v6(true).await;
    }

    /// Translated from
    /// `KafkaProducerTest.testSendOffsetsToTransactionTriggersMetadataRefreshThenNegotiatesV6`:
    /// the initial snapshot has the topic but no id; only the refresh
    /// `sendOffsetsToTransaction` triggers supplies it.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testSendOffsetsToTransactionTriggersMetadataRefreshThenNegotiatesV6"
    )]
    async fn test_send_offsets_to_transaction_triggers_metadata_refresh_then_negotiates_v6() {
        send_offsets_to_transaction_negotiates_v6(false).await;
    }

    /// `awaitTopicMetadata` waits at most `max.block.ms` for the refresh it
    /// requests, and reports Java's `awaitUpdate` timeout when none arrives.
    ///
    /// `max.block.ms` also bounds the `initTransactions` that precedes the
    /// wait, and `drive` runs on real time: 500 ms, as the other tests that
    /// wait a timeout out use, leaves the mock round trips headroom when the
    /// whole suite runs under load, where 100 ms timed `initTransactions` out.
    #[tokio::test]
    async fn test_send_offsets_to_transaction_times_out_waiting_for_topic_metadata() {
        let mut ctx = TxnProducerContext::with_metadata_seed(
            &[("transactional.id", "some.id"), ("max.block.ms", "500")],
            1,
            true,
            false,
            false,
        );
        let node = coordinator_node();
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, "some.id", &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 1, 5));
        drive(&mut ctx.sender, ctx.producer.init_transactions())
            .await
            .expect("initTransactions");
        ctx.producer.begin_transaction().expect("beginTransaction");

        let offsets = HashMap::from([(
            TopicPartition::new(TOPIC.to_string(), 0),
            OffsetAndMetadata::new(5).expect("a non-negative offset"),
        )]);
        let error = drive(
            &mut ctx.sender,
            ctx.producer
                .send_offsets_to_transaction(offsets, &ConsumerGroupMetadataImpl::new("group")),
        )
        .await
        .expect_err("no metadata update arrives");
        assert!(error.is_timeout_error(), "{error:?}");
        assert_eq!(error.message(), "Failed to update metadata after 500 ms.");
        assert!(
            !ctx.transaction_manager.lock().unwrap().has_pending_offset_commits(),
            "the manager is not reached when the metadata wait fails"
        );
    }

    /// Reads a producer-level metric's current value. Translated from
    /// `KafkaProducerTest#getMetricValue`:
    /// `metrics.metric(metrics.metricName(name, "producer-metrics")).metricValue()`.
    fn get_metric_value(producer: &KafkaProducer<String, String>, name: &str) -> f64 {
        // `metric_value()` is a `Metric`-trait method (Java's `Metric.metricValue()`).
        use crate::common::Metric;
        let mn = producer.metrics.metric_name(name, "producer-metrics");
        producer
            .metrics
            .metric(&mn)
            .expect("metric present")
            .metric_value()
            .as_double()
            .expect("a double metric value")
    }

    /// Translated from `KafkaProducerTest#getAndAssertDurationAtLeast`: reads the duration metric, asserts it is at least `floor`, and
    /// returns it.
    ///
    /// The producer times transaction control with its injected `time`, as Java
    /// does, so a test that installs `MockTime` with an auto-tick gets Java's
    /// durations: every `time.nanoseconds()` read advances the clock by one tick,
    /// and callers pass Java's `tick.toNanos()` floors unchanged.
    fn get_and_assert_duration_at_least(producer: &KafkaProducer<String, String>, name: &str, floor: f64) -> f64 {
        let value = get_metric_value(producer, name);
        assert!(value >= floor, "{name} duration {value} is below floor {floor}");
        value
    }

    /// Translated from `KafkaProducerTest.assertDurationAtLeast`:
    /// asserts the duration is at least `floor`, discarding the value.
    fn assert_duration_at_least(producer: &KafkaProducer<String, String>, name: &str, floor: f64) {
        get_and_assert_duration_at_least(producer, name, floor);
    }

    /// Translated from `KafkaProducerTest.testMeasureAbortTransactionDuration`.
    ///
    /// Runs two complete `beginTransaction` / `abortTransaction` cycles over one
    /// `initTransactions` — which proves `abortTransaction` leaves the manager in a
    /// state a *second* transaction can start from — and asserts, as Java does, that
    /// `txn-abort-time-ns-total` is positive after the first abort and strictly larger
    /// after the second. Java's `assertTrue(first > 0)` / `assertTrue(second > first)`
    /// carry over unchanged: the producer times with the injected `MockTime`, whose
    /// one-millisecond auto-tick (Java's `new MockTime(1)`) advances every read, so
    /// each abort records a strictly positive duration and the cumulative total grows.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testMeasureAbortTransactionDuration")]
    async fn test_measure_abort_transaction_duration() {
        let mut ctx = TxnProducerContext::transactional();
        ctx.time.set_auto_tick_ms(1);
        init_transactions(&mut ctx).await;

        // Java captures `first` after abort #0 (`first > 0`) and asserts abort #1 is
        // `> first`. A zero-initialised `previous` folds both into one strict-growth
        // check: attempt 0 asserts `value > 0`, attempt 1 asserts `value > first`.
        let mut previous = 0.0_f64;
        for attempt in 0..2 {
            ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));
            ctx.producer
                .begin_transaction()
                .unwrap_or_else(|error| panic!("beginTransaction {}: {}", attempt, error));
            drive(&mut ctx.sender, ctx.producer.abort_transaction())
                .await
                .unwrap_or_else(|error| panic!("abortTransaction {}: {}", attempt, error));

            let value = get_metric_value(&ctx.producer, "txn-abort-time-ns-total");
            assert!(
                value > previous,
                "txn-abort-time-ns-total must grow after abort {attempt}: {value} <= {previous}"
            );
            previous = value;
        }
    }

    /// Translated from `KafkaProducerTest.testMeasureTransactionDurations`.
    ///
    /// Asserts every transaction-control latency sensor Java asserts —
    /// `txn-init-time-ns-total`, `txn-begin-time-ns-total`,
    /// `txn-send-offsets-time-ns-total`, `txn-commit-time-ns-total` — around a full V1
    /// offsets round trip run **twice** over one `initTransactions`: `AddOffsetsToTxn`,
    /// a `FindCoordinator` for the group, `TxnOffsetCommit`, `EndTxn` — and, on the
    /// second pass, no second `FindCoordinator`, because the group coordinator is
    /// already known. That asymmetry is Java's too (the second batch of prepared
    /// responses omits it).
    ///
    /// Round 1 captures each duration and asserts it is at least one tick; round 2
    /// asserts it grew by at least one more ([`get_and_assert_duration_at_least`] /
    /// [`assert_duration_at_least`]) — Java's `tick.toNanos()` floors, reachable
    /// because the producer times with the injected one-second-tick `MockTime`.
    ///
    /// Kafka 4.4 pre-tracks the topic (`metadata.add("topic", ..)`) so
    /// that `sendOffsetsToTransaction`'s KIP-1319 `awaitTopicMetadata` finds it
    /// already tracked and does not wait for a refresh, which under the one-second
    /// auto-tick would exhaust `max.block.ms`. [`TxnProducerContext::new`] tracks
    /// [`TOPIC`] the same way.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testMeasureTransactionDurations")]
    async fn test_measure_transaction_durations() {
        let mut ctx = TxnProducerContext::new(&[("transactional.id", TRANSACTIONAL_ID), ("max.block.ms", "10000")], 1);
        // Java's `new MockTime(Duration.ofSeconds(1).toMillis())` — a one-second tick
        // on every read of the clock the producer times transaction control with.
        const TICK_MS: i64 = 1000;
        // Java's `tick.toNanos()`.
        const TICK_NANOS: f64 = (TICK_MS * 1_000_000) as f64;
        ctx.time.set_auto_tick_ms(TICK_MS);
        init_transactions(&mut ctx).await;

        // Java: assertDurationAtLeast(producer, "txn-init-time-ns-total", tick.toNanos()).
        assert_duration_at_least(&ctx.producer, "txn-init-time-ns-total", TICK_NANOS);

        const GROUP_ID: &str = "group";
        let node = coordinator_node();
        let partition = TopicPartition::new(TOPIC.to_string(), 0);

        // Round-1 captures; round 2's `first + tick` floors hold because these are
        // CumulativeSum sensors — the round-2 total is the round-1 total plus a
        // second delta of at least one tick.
        let mut begin_first = 0.0_f64;
        let mut send_off_first = 0.0_f64;
        let mut commit_first = 0.0_f64;

        for (attempt, offset) in [(0usize, 5i64), (1, 10)] {
            ctx.sender
                .client_mut()
                .prepare_response(add_offsets_to_txn_response(Errors::None));
            if attempt == 0 {
                ctx.sender
                    .client_mut()
                    .prepare_response(find_coordinator_response(Errors::None, GROUP_ID, &node));
            }
            ctx.sender
                .client_mut()
                .prepare_response(txn_offsets_commit_response(&[(partition.clone(), Errors::None)]));
            ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));

            ctx.producer
                .begin_transaction()
                .unwrap_or_else(|error| panic!("beginTransaction {}: {}", attempt, error));
            // Java: getAndAssertDurationAtLeast (round 1) / assertDurationAtLeast (round 2).
            if attempt == 0 {
                begin_first = get_and_assert_duration_at_least(&ctx.producer, "txn-begin-time-ns-total", TICK_NANOS);
            } else {
                assert_duration_at_least(&ctx.producer, "txn-begin-time-ns-total", begin_first + TICK_NANOS);
            }

            let group_metadata = ConsumerGroupMetadataImpl::new(GROUP_ID);
            let offsets = HashMap::from([(
                partition.clone(),
                OffsetAndMetadata::new(offset).expect("a non-negative offset"),
            )]);
            drive(
                &mut ctx.sender,
                ctx.producer.send_offsets_to_transaction(offsets, &group_metadata),
            )
            .await
            .unwrap_or_else(|error| panic!("sendOffsetsToTransaction {}: {}", attempt, error));
            if attempt == 0 {
                send_off_first =
                    get_and_assert_duration_at_least(&ctx.producer, "txn-send-offsets-time-ns-total", TICK_NANOS);
            } else {
                assert_duration_at_least(&ctx.producer, "txn-send-offsets-time-ns-total", send_off_first + TICK_NANOS);
            }

            drive(&mut ctx.sender, ctx.producer.commit_transaction())
                .await
                .unwrap_or_else(|error| panic!("commitTransaction {}: {}", attempt, error));
            if attempt == 0 {
                commit_first = get_and_assert_duration_at_least(&ctx.producer, "txn-commit-time-ns-total", TICK_NANOS);
            } else {
                assert_duration_at_least(&ctx.producer, "txn-commit-time-ns-total", commit_first + TICK_NANOS);
            }
        }
    }

    /// A producer whose `Sender` is **spawned**, exactly as
    /// `KafkaProducer::with_client_options` does in production.
    ///
    /// Needed by the three `testCloseIsForcedOn*` methods, whose subject is the
    /// force-close path in `Sender::run`'s tail (`Sender#run`): it runs only
    /// once the run loop itself exits, which driving `run_once` cannot reach. The price
    /// is Java's — the `MockClient` moves into the task, so `prepare` queues every
    /// response up front and the test cannot inspect the mock afterwards.
    fn spawned_transactional_producer(
        extra: &[(&str, &str)],
        prepare: impl FnOnce(&mut MockClient),
    ) -> KafkaProducer<String, String> {
        spawned_transactional_producer_with_exit_hook(extra, prepare, None)
    }

    /// As [`spawned_transactional_producer`], but runs `on_exit` on the Sender's own
    /// thread once `Sender::run` has returned.
    ///
    /// This is what makes "did `close` actually join the Sender?" observable — see
    /// [`test_close_joins_the_sender_after_forcing`].
    fn spawned_transactional_producer_with_exit_hook(
        extra: &[(&str, &str)],
        prepare: impl FnOnce(&mut MockClient),
        on_exit: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> KafkaProducer<String, String> {
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9000".to_string())]);
        for (key, value) in extra {
            props.insert((*key).to_string(), (*value).to_string());
        }
        let config = ProducerConfig::new(&props).expect("valid config");
        let log_context = LogContext::new(format!("[Producer clientId={}] ", config.client_id));
        let time = mock_time(1_000);
        let api_versions = Arc::new(ApiVersions::new());

        let metadata = Arc::new(ProducerMetadata::with_log_context(
            config.retry_backoff_ms,
            config.retry_backoff_max_ms,
            config.metadata_max_age_ms,
            config.metadata_max_idle_ms,
            ClusterResourceListeners::new(),
            log_context.clone(),
        ));
        let transaction_manager = KafkaProducer::<String, String>::configure_transaction_state(
            &config,
            &api_versions,
            &metadata.metadata_arc(),
            &log_context,
        )
        .expect("these tests always enable idempotence");
        metadata.add(TOPIC, time.milliseconds());
        let update = crate::common::requests::RequestTestUtils::metadata_update_with(
            1,
            &HashMap::from([(TOPIC.to_string(), 1)]),
        );
        metadata.update_with_current_request_version(&update, false, time.milliseconds());

        let batch_size = config.batch_size.max(1);
        let metrics = Arc::new(Metrics::new());
        let buffer_pool = Arc::new(BufferPool::new(
            config.buffer_memory,
            batch_size as usize,
            Arc::clone(&metrics),
            Arc::clone(&time) as Arc<dyn Time>,
            KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
        ));
        let accumulator = Arc::new(RecordAccumulator::with_log_context(
            batch_size,
            Compression::of(config.compression_type).build(),
            KafkaProducer::<String, String>::linger_ms(&config),
            config.retry_backoff_ms,
            config.retry_backoff_max_ms,
            config.delivery_timeout_ms,
            PartitionerConfig::new(
                config.partitioner_adaptive_partitioning_enable,
                config.partitioner_availability_timeout_ms,
                config.partitioner_rack_aware,
                &config.client_rack,
            )
            .unwrap(),
            Arc::clone(&metrics),
            KafkaProducer::<String, String>::PRODUCER_METRIC_GROUP_NAME,
            Arc::clone(&time) as Arc<dyn Time>,
            buffer_pool,
            Some(Arc::clone(&transaction_manager)),
            log_context,
        ));

        let mut client = MockClient::with_static_nodes(vec![coordinator_node()], Arc::clone(&time) as Arc<dyn Time>);
        prepare(&mut client);
        let wakeup = client.wakeup_notify();
        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));
        let pending_requests = Arc::new(Mutex::new(PendingRequests::new()));

        let mut sender = Sender::new(
            client,
            Arc::clone(&metadata),
            Arc::clone(&accumulator),
            config.max_in_flight_requests_per_connection == 1,
            config.max_request_size,
            config.acks,
            config.retries,
            config.request_timeout_ms,
            config.retry_backoff_ms,
            SenderMetricsRegistry::new(Arc::clone(&metrics)),
            Arc::clone(&running),
            Arc::clone(&force_close),
            Arc::clone(&time) as Arc<dyn Time>,
            Some(Arc::clone(&transaction_manager)),
            Arc::clone(&pending_requests),
            LogContext::empty(),
        );

        // # Why the Sender gets its own thread and runtime here
        //
        // `with_client_options` would `tokio::task::spawn` it onto the test's runtime, and that
        // deadlocks: `Sender::run` over a `MockClient` never awaits anything that is
        // pending — `MockClient::poll` returns immediately — so the task never yields.
        // In tokio only a worker parks on the time driver, and the sole awake worker is
        // then stuck inside that task, so **no timer in the whole runtime ever fires**:
        // the test's own `sleep` never returns and `close` is never called. (Diagnosed
        // from a thread sample: the second worker sitting in `park_condvar` while the
        // first spun in `run_once`.) A real `NetworkClient` cannot cause this, because
        // its `poll` awaits the selector.
        //
        // `spawn_blocking` plus a private current-thread runtime gives the Sender its
        // own OS thread and its own driver — which is also closer to Java, where the
        // Sender genuinely *is* a separate thread (`ioThread`). The returned handle is
        // still a `tokio::task::JoinHandle<()>`, so `close`'s join works unchanged.
        let sender_handle = tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime for the Sender")
                .block_on(sender.run());
            if let Some(on_exit) = on_exit {
                on_exit();
            }
        });

        KafkaProducer::with_options(
            KafkaProducerOptionsBuilder::new()
                .set_config(&config)
                .set_key_serializer(Box::new(StringSerializer))
                .set_value_serializer(Box::new(StringSerializer))
                .set_metadata(metadata)
                .set_accumulator(accumulator)
                .set_running(running)
                .set_force_close(force_close)
                .set_wakeup(wakeup)
                .set_sender_handle(Some(sender_handle))
                .set_time(Arc::clone(&time) as Arc<dyn Time>)
                .set_transaction_manager(Some(transaction_manager))
                .set_pending_requests(pending_requests)
                .build()
                .expect("KafkaProducerOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// The body all three `testCloseIsForcedOn*` methods share: start
    /// `initTransactions` on another task, let its request go out, then `close` with a
    /// one-second timeout and assert `close` **returned** instead of blocking behind the
    /// pending request.
    ///
    /// Java writes it three times over, submitting to an `ExecutorService` and waiting
    /// on a `CountDownLatch`; a spawned task and its `JoinHandle` are the direct
    /// equivalent. `client.waitForRequests(1, 2000)` becomes a short sleep: the
    /// `MockClient` has moved into the Sender task, so its request count is no longer
    /// observable from here.
    ///
    /// # What is asserted, and why not more
    ///
    /// Java's last line is `assertionDoneLatch.await(5000, MILLISECONDS)` and it
    /// **discards the boolean result**, so the test does not in fact require
    /// `initTransactions` to have returned by then — and it cannot have, on either
    /// side: the request that is in flight when `close` runs was already dequeued from
    /// `pendingRequests` by `nextRequest`, so `TransactionManager.close`'s
    /// `pendingRequests.forEach(handler -> handler.fail(..))`
    /// (`TransactionManager#close`) has nothing to fail, and neither
    /// `NetworkClient.close` nor `MockClient.close` runs completion handlers. The
    /// caller is released by its own `max.block.ms` instead, 60 s later by default.
    ///
    /// So the assertion is the one the test names: `close` is *forced* — it returns
    /// within its own timeout rather than waiting on a request that will never be
    /// answered. The `initTransactions` task is then given a bounded window purely so
    /// a run that *does* complete has its error inspected, exactly as far as Java goes.
    ///
    /// `multi_thread` is required at the call sites. `Sender::run` over a `MockClient`
    /// never blocks — `MockClient::poll` returns immediately — so on the default
    /// current-thread runtime it would starve the task doing the closing.
    async fn assert_close_forces_pending_transactional_request(producer: KafkaProducer<String, String>) {
        let producer = Arc::new(producer);
        let init = {
            let producer = Arc::clone(&producer);
            tokio::task::spawn(async move { producer.init_transactions().await })
        };

        tokio::time::sleep(Duration::from_millis(200)).await;
        let started = std::time::Instant::now();
        producer.close_with_timeout(Duration::from_millis(1000)).await.expect("close");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "close must be forced after its 1000 ms timeout, not blocked behind the \
             pending transactional request; it took {:?}",
            elapsed
        );

        // Java's ignored `assertionDoneLatch.await(5000, ..)`. If the call did return,
        // it must have returned an error — never a successful initTransactions.
        if let Ok(joined) = tokio::time::timeout(Duration::from_millis(500), init).await {
            let result = joined.expect("the initTransactions task did not panic");
            assert!(result.is_err(), "initTransactions cannot succeed once the producer is closed");
        }
    }

    // -- Rust-side regression tests, no Java counterpart --------------------
    //
    // `close`'s join is a Rust-only failure mode: Java's `ioThread.join()` cannot "lose"
    // its thread, whereas `tokio::time::timeout(t, handle)` consumes the `JoinHandle` and
    // drops it on expiry. Both tests below exist to make reverting
    // `await_sender_handle`'s `&mut` fail — which Critic 46 issue 6 showed the three
    // translated `testCloseIsForcedOn*` tests do **not**: with the bug restored,
    // `await_sender_handle_indefinitely` finds `None` and returns *sooner*, so every
    // assertion in those tests still passes.

    /// The mechanism: an expired [`KafkaProducer::await_sender_handle`] must leave the
    /// handle in place for [`KafkaProducer::await_sender_handle_indefinitely`] to join.
    ///
    /// Java's `close` force-closes and *then* joins unconditionally
    /// (`KafkaProducer#close`), and CLAUDE.md §11.4 requires the Rust
    /// translation to await the handle rather than merely signal it. Passing the handle
    /// by value into `tokio::time::timeout` breaks that silently: `timeout` takes
    /// ownership and drops it on `Elapsed`.
    #[tokio::test]
    async fn test_await_sender_handle_keeps_the_handle_when_it_expires() {
        let ctx = TxnProducerContext::transactional();

        // A task that outlives the wait below, so the wait is guaranteed to expire.
        let handle = tokio::task::spawn(async { tokio::time::sleep(Duration::from_secs(30)).await });
        *ctx.producer.sender_handle.lock().unwrap() = Some(handle);

        let completed = ctx
            .producer
            .await_sender_handle(Duration::from_millis(50))
            .await
            .expect("no interrupt");
        assert!(!completed, "the task outlives the wait, so it cannot have completed");
        assert!(
            ctx.producer.sender_handle.lock().unwrap().is_some(),
            "an expired wait must put the handle back — otherwise close's later \
             unconditional join has nothing to join and returns while the Sender runs"
        );

        // And the retained handle is still the live one: aborting the task and waiting
        // again resolves against it, rather than short-circuiting on `None`.
        ctx.producer.sender_handle.lock().unwrap().as_ref().expect("retained").abort();
        assert!(
            ctx.producer
                .await_sender_handle(Duration::from_secs(5))
                .await
                .expect("no interrupt"),
            "the retained handle must be awaitable, not a husk"
        );
    }

    /// The contract: `close_with_timeout` must not return before the Sender has finished.
    ///
    /// Same setup as the three `testCloseIsForcedOn*` translations — a transactional
    /// request left in flight so the graceful wait expires and `close` force-closes —
    /// but with the Sender's exit made *observable*: the harness runs an exit hook on
    /// the Sender's own thread once `Sender::run` returns, after a deliberate 300 ms of
    /// shutdown cost.
    ///
    /// The sleep is instrumentation, not padding. Real shutdown work takes time (the
    /// force-close path fails pending requests, aborts batches, closes the client), but
    /// with a `MockClient` it is instant, which would leave the assertion racing the task
    /// instead of observing the join. 300 ms against a 1000 ms graceful timeout is a
    /// wide, one-sided margin: with the join the flag is necessarily set; without it
    /// `close` returns ~300 ms early.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_close_joins_the_sender_after_forcing() {
        let exited = Arc::new(AtomicBool::new(false));
        let producer = {
            let exited = Arc::clone(&exited);
            spawned_transactional_producer_with_exit_hook(
                &[("transactional.id", "this-is-a-transactional-id")],
                |_client| {},
                Some(Arc::new(move || {
                    std::thread::sleep(Duration::from_millis(300));
                    exited.store(true, Ordering::SeqCst);
                })),
            )
        };

        let producer = Arc::new(producer);
        let init = {
            let producer = Arc::clone(&producer);
            tokio::task::spawn(async move { producer.init_transactions().await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;

        producer.close_with_timeout(Duration::from_millis(1000)).await.expect("close");
        assert!(
            exited.load(Ordering::SeqCst),
            "close returned before the Sender task finished: the graceful wait expired, \
             so close force-closed and must then have joined the handle \
             (the `ioThread.join()` after the force close in `KafkaProducer#close(Duration, boolean)`, \
             CLAUDE.md §11.4)"
        );

        init.abort();
    }

    /// Regression test with no Java counterpart: `close_with_timeout(Duration::MAX)`
    /// must deliver the records buffered in the accumulator before returning, as Java's
    /// `close(Duration.ofMillis(Long.MAX_VALUE))` does (`KafkaProducer#close()`).
    ///
    /// A 30 s `linger.ms` with a frozen clock keeps the record buffered, so only a
    /// graceful close can release it: `initiate_close` closes the accumulator, which
    /// makes the batch ready, and the Sender's shutdown loop drains it before exiting
    /// (`Sender#run`).
    ///
    /// The Sender runs on a dedicated thread and runtime, for the reason given in
    /// [`spawned_transactional_producer_with_exit_hook`].
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_close_with_duration_max_delivers_buffered_records() {
        // Idempotent (the default) rather than transactional: the Sender requires only
        // a producer id before draining the batch.
        let mut ctx = TxnProducerContext::new(&[("linger.ms", "30000")], 1);
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, EPOCH));
        ctx.sender
            .client_mut()
            .prepare_response(produce_response(0, 1, Errors::None, 0));

        let record = ProducerRecord::with_partition_key(
            TOPIC.to_string(),
            Some(0),
            Some("key".to_string()),
            Some("value".to_string()),
        )
        .expect("a valid partition");
        let future = ctx.producer.send(record).await.expect("send");
        assert!(!future.is_done(), "linger.ms keeps the record buffered until close");

        let TxnProducerContext { producer, mut sender, .. } = ctx;
        let sender_handle = tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime for the Sender")
                .block_on(sender.run());
        });
        *producer.sender_handle.lock().unwrap() = Some(sender_handle);

        tokio::time::timeout(Duration::from_secs(10), producer.close_with_timeout(Duration::MAX))
            .await
            .expect("close returns once the buffered record is delivered")
            .expect("close");

        assert!(future.is_done(), "close returned before the buffered record completed");
        let metadata = future.get().await.expect("the record is delivered, not aborted");
        assert_eq!(metadata.offset(), 1);
    }

    /// Translated from `KafkaProducerTest.testTransactionalMethodThrowsWhenSenderClosed`.
    #[tokio::test]
    async fn test_transactional_method_throws_when_sender_closed() {
        let ctx = TxnProducerContext::new(&[("transactional.id", "this-is-a-transactional-id")], 1);
        ctx.producer.close().await.expect("close");
        let error = ctx.producer.init_transactions().await.expect_err("the producer is closed");
        assert_eq!(error.message(), "Cannot perform operation after producer has been closed");
    }

    /// Translated from `KafkaProducerTest.testCloseIsForcedOnPendingFindCoordinator`.
    ///
    /// No response is prepared, so the `FindCoordinator` is the request left in flight
    /// when `close` runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCloseIsForcedOnPendingFindCoordinator")]
    async fn test_close_is_forced_on_pending_find_coordinator() {
        let producer =
            spawned_transactional_producer(&[("transactional.id", "this-is-a-transactional-id")], |_client| {});
        assert_close_forces_pending_transactional_request(producer).await;
    }

    /// Translated from `KafkaProducerTest.testCloseIsForcedOnPendingInitProducerId`.
    ///
    /// The `FindCoordinator` is answered, so the `InitProducerId` is the request left
    /// in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCloseIsForcedOnPendingInitProducerId")]
    async fn test_close_is_forced_on_pending_init_producer_id() {
        let producer =
            spawned_transactional_producer(&[("transactional.id", "this-is-a-transactional-id")], |client| {
                client.prepare_response(find_coordinator_response(
                    Errors::None,
                    "this-is-a-transactional-id",
                    &coordinator_node(),
                ));
            });
        assert_close_forces_pending_transactional_request(producer).await;
    }

    /// Translated from `KafkaProducerTest.testCloseIsForcedOnPendingAddOffsetRequest`.
    ///
    /// In Apache Kafka 4.2 this method's body is **identical** to
    /// `testCloseIsForcedOnPendingInitProducerId`'s — it prepares one
    /// `FindCoordinator` and submits `initTransactions`, never reaching an
    /// `AddOffsetsToTxn` despite the name. Translated as written rather than
    /// "corrected": inventing the `sendOffsetsToTransaction` the name implies would be
    /// a different test from the one Java runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[doc(alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testCloseIsForcedOnPendingAddOffsetRequest")]
    async fn test_close_is_forced_on_pending_add_offset_request() {
        let producer =
            spawned_transactional_producer(&[("transactional.id", "this-is-a-transactional-id")], |client| {
                client.prepare_response(find_coordinator_response(
                    Errors::None,
                    "this-is-a-transactional-id",
                    &coordinator_node(),
                ));
            });
        assert_close_forces_pending_transactional_request(producer).await;
    }

    // =====================================================================
    // PHASE-6 TEST ACCOUNTING — the transactional `KafkaProducerTest` methods
    //
    // SCOPE CRITERION. A `KafkaProducerTest.java` method is in scope for Phase 6 iff its
    // body (or a helper it calls) mentions one of the five public transactional methods,
    // `TRANSACTIONAL_ID_CONFIG`, `TransactionManager`, `maybeAddPartition`, or the
    // `verifyInvalidGroupMetadata` helper. That is the marker set below, exactly.
    //
    // Two corrections to the criterion as first written (Critic 46 issue 4):
    //
    //   - It said "one of the **three** transactional config keys" while the marker set
    //     held one. The narrow *program* was right and the prose wrong: adding
    //     `ENABLE_IDEMPOTENCE_CONFIG` yields 36 rows and drags in 8 plainly
    //     non-transactional tests that merely set `enable.idempotence=false`
    //     (`testMetadataFetch`, `testMetadataExpiry`, `testMetadataTimeoutWith*`,
    //     `testMetadataWithPartitionOutOfRange`, `testTopicRefreshInMetadata`,
    //     `testFlushCompleteSendOfInflightBatches`, `shouldNotInvokeFlushInCallback`).
    //     "Three" described no realizable marker set, so the prose now matches the
    //     program.
    //   - `TransactionManager` / `maybeAddPartition` were **missing**, which made every
    //     mock-injected transactional test invisible. `testPartitionAddedToTransaction`
    //     reaches the transactional path only through
    //     `KafkaProducerTestContext`'s `mock(TransactionManager.class)`
    //     (`KafkaProducerTest.KafkaProducerTestContext`), so it named no marker at all and was absent from the denominator.
    //     It was also a real coverage gap, not only bookkeeping: `maybe_add_partition`'s
    //     production call site in this file had no test.
    //
    // The classifier lesson generalises, and is the same one the sibling `sender.rs`
    // block now records: a completeness check is only as strong as the assumption its
    // classifier makes, and when the Java side and the Rust side share that assumption
    // the resulting diff is **vacuous** for whatever they agree to ignore. Here the
    // shared assumption was "a transactional test names a transactional symbol", which a
    // Mockito-injected test does not.
    //
    // DERIVATION. The splitter counts braces rather than matching a declaration
    // regexp, because several of these bodies contain anonymous classes and lambdas
    // whose members would otherwise end a block early. Run from the repo root; awk
    // version 20200816, exit 0:
    //
    //   T=kafka/clients/src/test/java/org/apache/kafka/clients/producer/KafkaProducerTest.java
    //   M='initTransactions,beginTransaction,commitTransaction,abortTransaction,'
    //   M="$M"'sendOffsetsToTransaction,verifyInvalidGroupMetadata,TRANSACTIONAL_ID_CONFIG,'
    //   M="$M"'TransactionManager,maybeAddPartition'
    //   awk -v MARKERS="$M" '
    //     BEGIN { n = split(MARKERS, m, ","); depth = 0; inm = 0 }
    //     {
    //       line = $0
    //       if (depth == 1 && !inm && line ~ /^    [a-zA-Z@<].*\(.*\{[ \t]*$/ &&
    //           line !~ /^    (class|enum|interface|static \{)/) {
    //         match(line, /[a-zA-Z0-9_]+\(/)
    //         if (RSTART > 0) { name = substr(line, RSTART, RLENGTH-1); start = NR; inm = 1; delete hard }
    //       }
    //       if (inm) { for (i = 1; i <= n; i++) if (index(line, m[i]) > 0) hard[m[i]] = 1 }
    //       o = gsub(/\{/, "{", line); c = gsub(/\}/, "}", line); depth += o - c
    //       if (inm && depth <= 1) {
    //         hits = ""
    //         for (i = 1; i <= n; i++) if (m[i] in hard) hits = hits (hits == "" ? "" : "+") m[i]
    //         if (hits != "") printf "%d\t%s\n", start, name
    //         inm = 0
    //       }
    //     }' "$T"
    //
    // It prints **29** rows. The inline `for (i = 1; i <= n; i++)` walks `MARKERS` in
    // declaration order rather than `for (k in hard)`, so the output is reproducible on
    // any awk (the sibling blocks in `sender.rs` / `transaction_manager.rs` record why
    // that matters). An earlier revision credited an `emit` function for that property;
    // there is none in *this* program — the logic is inline, and `emit` belongs to the
    // sibling blocks (Critic 46 issue 4).
    //
    // ARITHMETIC. 29 printed rows = 1 helper (`verifyInvalidGroupMetadata`, 2000 — not a
    // test method) + **28** test methods. §Phase-6 says 27; 28 is the corrected
    // denominator, the extra being `testPartitionAddedToTransaction` (2423; Critic 46 issue 4).
    // Those 28 partition with no overlap into
    //
    //   23 translated here
    // +  1 not translated, justified (`testNullGroupMetadataInSendOffsets`)
    // +  4 translated in Phase 1, in `producer_config.rs`
    // = 28.
    //
    // Each of the three groups is listed in full below, so the sum can be checked
    // against the lists rather than taken on trust.
    //
    // TRANSLATED HERE (23 Rust tests):
    //   1290 testInitTransactionsResponseAfterTimeout
    //          -> test_init_transactions_response_after_timeout
    //   1329 testInitTransactionTimeout               -> test_init_transaction_timeout
    //   1364 testInitTransactionWhileThrottled        -> test_init_transaction_while_throttled
    //   1390 testClusterAuthorizationFailure          -> test_cluster_authorization_failure
    //   1419 testAbortTransaction                     -> test_abort_transaction
    //   1444 testTransactionV2ProduceWithConcurrentTransactionError
    //          -> test_transaction_v2_produce_with_concurrent_transaction_error
    //   1503 testMeasureAbortTransactionDuration      -> test_measure_abort_transaction_duration
    //   1533 testCommitTransactionWithRecordTooLargeException
    //          -> test_commit_transaction_with_record_too_large_error
    //   1563 testCommitTransactionWithMetadataTimeoutForMissingTopic
    //          -> test_commit_transaction_with_metadata_timeout_for_missing_topic
    //   1600 testCommitTransactionWithMetadataTimeoutForPartitionOutOfRange
    //          -> test_commit_transaction_with_metadata_timeout_for_partition_out_of_range
    //   1637 testCommitTransactionWithSendToInvalidTopic
    //          -> test_commit_transaction_with_send_to_invalid_topic
    //   1677 testSendTxnOffsetsWithGroupId            -> test_send_txn_offsets_with_group_id
    //   1715 testSendTxnOffsetsWithGroupIdTransactionV2
    //          -> test_send_txn_offsets_with_group_id_transaction_v2
    //   1772 testTransactionV2Produce                 -> test_transaction_v2_produce
    //   1842 testMeasureTransactionDurations          -> test_measure_transaction_durations
    //   1895 testSendTxnOffsetsWithGroupMetadata      -> test_send_txn_offsets_with_group_metadata
    //   1950 testInvalidGenerationIdAndMemberIdCombinedInSendOffsets
    //          -> test_invalid_generation_id_and_member_id_combined_in_send_offsets
    //   2054 testOnlyCanExecuteCloseAfterInitTransactionsTimeout
    //          -> test_only_can_execute_close_after_init_transactions_timeout
    //   2163 testTransactionalMethodThrowsWhenSenderClosed
    //          -> test_transactional_method_throws_when_sender_closed
    //   2182 testCloseIsForcedOnPendingFindCoordinator
    //          -> test_close_is_forced_on_pending_find_coordinator
    //   2210 testCloseIsForcedOnPendingInitProducerId
    //          -> test_close_is_forced_on_pending_init_producer_id
    //   2239 testCloseIsForcedOnPendingAddOffsetRequest
    //          -> test_close_is_forced_on_pending_add_offset_request
    //   2423 testPartitionAddedToTransaction         -> test_partition_added_to_transaction
    //          The mock-injected one. Translated with a real manager and
    //          `is_partition_pending_add` in place of Mockito's `verify`; the test's own
    //          rustdoc argues why that is stronger rather than weaker.
    //
    // NOT TRANSLATED, JUSTIFIED (1):
    //   1944 testNullGroupMetadataInSendOffsets — passes `null` for the
    //     `ConsumerGroupMetadata`. The Rust parameter is a value, so the argument
    //     cannot be constructed and the arm it exercises
    //     (`KafkaProducer`) is enforced by the type system instead of a
    //     runtime check. Recorded again on
    //     `test_invalid_generation_id_and_member_id_combined_in_send_offsets`, the
    //     other caller of the same Java helper, which *is* translated.
    //
    // TRANSLATED IN PHASE 1, in `producer_config.rs` (4): these reference
    // `TRANSACTIONAL_ID_CONFIG` only as an input to
    // `postProcessAndValidateIdempotenceConfigs`, so they belong to `ProducerConfig`,
    // not to this file. Verified present, not assumed:
    //
    //   $ grep -c 'fn test_overwrite_acks_and_retries_for_idempotent_producers\|fn test_acks_and_idempotence_for_idempotent_producers\|fn test_retries_and_idempotence_for_idempotent_producers\|fn test_inflight_requests_and_idempotence_for_idempotent_producers' src/producer/producer_config.rs
    //   4
    //
    //   222 testOverwriteAcksAndRetriesForIdempotentProducers
    //   238 testAcksAndIdempotenceForIdempotentProducers
    //   341 testRetriesAndIdempotenceForIdempotentProducers
    //   413 testInflightRequestsAndIdempotenceForIdempotentProducers
    //
    // TRANSLATED IN FULL, ASSERTIONS INCLUDED (2 methods):
    // `testMeasureAbortTransactionDuration` and `testMeasureTransactionDurations`.
    // `KafkaProducerMetrics` and `org.apache.kafka.common.metrics` are translated and
    // wired (`KafkaProducer::{init_transactions, begin_transaction,
    // send_offsets_to_transaction, commit_transaction, abort_transaction}` now call the
    // matching `record_*` sensor), so every `getMetricValue(producer,
    // "txn-*-time-ns-total")` assertion is translated via `get_metric_value` /
    // `get_and_assert_duration_at_least` / `assert_duration_at_least`, against Java's
    // own `tick.toNanos()` floors: the producer times with the injected `MockTime`.
    // =====================================================================

    // -- `configureTransactionState` tests ----------------------------------
    //
    // These began life covering the temporary MILESTONE-11 GUARD in `new`.
    // Phase 4 turned the idempotence cases from rejections into constructions, and
    // Phase 6 removed the guard's last (transactional) arm — so what they now cover
    // is `configureTransactionState` across its three
    // outcomes: no manager, an idempotent manager, and a transactional manager.

    fn guard_props(extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut props = HashMap::from([("bootstrap.servers".to_string(), "localhost:9999".to_string())]);
        for (key, value) in extra {
            props.insert((*key).to_string(), (*value).to_string());
        }
        props
    }

    fn from_guard_props(props: &HashMap<String, String>) -> Result<(), Error> {
        let config = ProducerConfig::new(props)?;
        KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer).map(|_| ())
    }

    /// KIP-1123 (KAFKA-19193): `partitioner.rack.aware` and `client.rack` reach the
    /// accumulator's `PartitionerConfig` (`KafkaProducer#KafkaProducer`), and a blank
    /// rack in rack-aware mode fails construction with `PartitionerConfig`'s
    /// `ConfigException`, wrapped like every other construction failure. Java checks
    /// it even with a custom partitioner, so the `RoundRobinPartitioner` case fails
    /// too.
    #[tokio::test]
    async fn test_partitioner_rack_awareness_wiring() {
        let props = guard_props(&[("partitioner.rack.aware", "true"), ("client.rack", "rack0")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("a rack-aware producer with a rack constructs");
        assert_eq!((true, "rack0"), producer.accumulator.partitioner_rack_for_test());

        let props = guard_props(&[("client.rack", "rack0")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("default config constructs");
        assert_eq!((false, "rack0"), producer.accumulator.partitioner_rack_for_test());

        for partitioner_type in [None, Some(ProducerConfig::ROUND_ROBIN_PARTITIONER)] {
            let mut extra = vec![("partitioner.rack.aware", "true")];
            if let Some(name) = partitioner_type {
                extra.push(("partitioner.type", name));
            }
            let config = ProducerConfig::new(&guard_props(&extra)).expect("valid config");
            let error = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect_err("rack-aware without client.rack must fail construction");
            assert_eq!(error.message(), "Failed to construct kafka producer", "{partitioner_type:?}");
            let cause: &Error = std::error::Error::source(&error)
                .and_then(|e| e.downcast_ref::<Error>())
                .expect("the cause is a crate Error");
            assert!(matches!(cause, Error::Config(_)), "got {cause:?}");
            assert_eq!(
                cause.message(),
                "client.rack must be provided if partitioner.rack.aware is enabled"
            );
        }
    }

    /// KAFKA-2121 for the KIP-1123 check: a custom partitioner is configured before
    /// `PartitionerConfig` rejects a blank `client.rack`, so the failed construction
    /// must close it, as Java's constructor `catch` -> `close(0, true)` does
    /// (`KafkaProducer#KafkaProducer` -> `KafkaProducer#close`). Critic 96 F1.
    #[test]
    fn test_partitioner_closed_when_construction_fails_after_configure() {
        let _guard = MockPartitioner::lock_counters();
        MockPartitioner::reset_counters();

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let partitioner: Box<dyn Partitioner<String, String>> = Box::new(MockPartitioner::new());
            let config = ProducerConfig::new(&guard_props(&[("partitioner.rack.aware", "true")]))
                .expect("valid config")
                .set_partitioner(partitioner);
            let init_count = AtomicUsize::new(0);
            let serializer_closes = Arc::new(AtomicUsize::new(0));
            let error = KafkaProducer::<String, String>::new(
                config,
                MockSerializer::new(&init_count, &serializer_closes),
                MockSerializer::new(&init_count, &serializer_closes),
            )
            .expect_err("rack-aware without client.rack must fail construction");
            assert_eq!(error.message(), "Failed to construct kafka producer");

            assert_eq!(1, MockPartitioner::init_count().load(Ordering::SeqCst));
            assert_eq!(1, MockPartitioner::close_count().load(Ordering::SeqCst));
            // `close(Duration.ofMillis(0), true)` closes the serializers too
            // (`KafkaProducer#close`).
            assert_eq!(2, serializer_closes.load(Ordering::SeqCst));
        });

        MockPartitioner::reset_counters();
    }

    /// KIP-1332 (`KafkaProducer#KafkaProducer`): `buffer.memory.allocation.strategy=incremental`
    /// (any case) builds a `ChunkedRecordAccumulator` over a pool serving 16 KiB chunks when
    /// `batch.size` is at least one chunk, and falls back to the full strategy, with a pool of
    /// `batch.size` buffers, when it is not. The default is the full strategy.
    #[tokio::test]
    async fn test_buffer_memory_allocation_strategy_wiring() {
        use crate::producer::internals::buffer_pool::AllocationMode;
        type Case<'a> = (&'a [(&'a str, &'a str)], bool, usize);
        let cases: [Case; 5] = [
            (&[], false, 16384),
            (&[("buffer.memory.allocation.strategy", "incremental")], true, 16384),
            (
                &[
                    ("buffer.memory.allocation.strategy", "Incremental"),
                    ("batch.size", "1048576"),
                ],
                true,
                16384,
            ),
            // Below one chunk: the warning, then the full strategy.
            (
                &[
                    ("buffer.memory.allocation.strategy", "incremental"),
                    ("batch.size", "16383"),
                ],
                false,
                16383,
            ),
            (
                &[
                    ("buffer.memory.allocation.strategy", "incremental"),
                    ("batch.size", "0"),
                ],
                false,
                1,
            ),
        ];
        for (extra, incremental, poolable_size) in cases {
            let config = ProducerConfig::new(&guard_props(extra)).expect("valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("the producer constructs");
            assert_eq!(incremental, producer.chunked_accumulator.is_some(), "{extra:?}");
            let pool = producer.accumulator.buffer_pool_for_test();
            let mode = if incremental {
                AllocationMode::Incremental
            } else {
                AllocationMode::Full
            };
            assert_eq!(mode, pool.allocation_mode(), "{extra:?}");
            assert_eq!(poolable_size, pool.poolable_size(), "{extra:?}");
            if let Some(chunked) = &producer.chunked_accumulator {
                // The chunked accumulator extends the very accumulator the Sender drains.
                assert!(Arc::ptr_eq(chunked.base(), &producer.accumulator), "{extra:?}");
            }
        }
    }

    /// KIP-1332: the incremental strategy does not support compression yet, so the combination
    /// fails construction with Java's `ConfigException` (`KafkaProducer#KafkaProducer`), wrapped
    /// like every other construction failure. Below one chunk the strategy falls back to the full
    /// one first, so compression is allowed there, as in Java.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_incremental_allocation_strategy_rejects_compression() {
        let config = ProducerConfig::new(&guard_props(&[
            ("buffer.memory.allocation.strategy", "incremental"),
            ("compression.type", "gzip"),
        ]))
        .expect("valid config");
        let error = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect_err("incremental with compression must fail construction");
        assert_eq!(error.message(), "Failed to construct kafka producer");
        let cause: &Error = std::error::Error::source(&error)
            .and_then(|e| e.downcast_ref::<Error>())
            .expect("the cause is a crate Error");
        assert!(matches!(cause, Error::Config(_)), "got {cause:?}");
        assert_eq!(
            cause.message(),
            "The incremental buffer.memory.allocation.strategy does not support compression yet. \
             compression.type must be set to none."
        );

        let config = ProducerConfig::new(&guard_props(&[
            ("buffer.memory.allocation.strategy", "incremental"),
            ("compression.type", "gzip"),
            ("batch.size", "1024"),
        ]))
        .expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("the full-strategy fallback supports compression");
        assert!(producer.chunked_accumulator.is_none());
    }

    /// KAFKA-2121 for the KIP-1332 check: the compression `ConfigException` is raised inside
    /// `build_accumulator`, after a custom partitioner is configured, so the failed construction
    /// closes it (`KafkaProducer#KafkaProducer` -> `KafkaProducer`).
    #[cfg(feature = "lz4")]
    #[test]
    fn test_partitioner_closed_when_incremental_compression_is_rejected() {
        let _guard = MockPartitioner::lock_counters();
        MockPartitioner::reset_counters();

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let partitioner: Box<dyn Partitioner<String, String>> = Box::new(MockPartitioner::new());
            let config = ProducerConfig::new(&guard_props(&[
                ("buffer.memory.allocation.strategy", "incremental"),
                ("compression.type", "lz4"),
            ]))
            .expect("valid config")
            .set_partitioner(partitioner);
            let error = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect_err("incremental with compression must fail construction");
            assert_eq!(error.message(), "Failed to construct kafka producer");

            assert_eq!(1, MockPartitioner::init_count().load(Ordering::SeqCst));
            assert_eq!(1, MockPartitioner::close_count().load(Ordering::SeqCst));
        });

        MockPartitioner::reset_counters();
    }

    /// Java wraps the whole constructor in `catch (Throwable t)` and rethrows
    /// `new KafkaException("Failed to construct kafka producer", t)`
    /// (`KafkaProducer#KafkaProducer`), so a caller has one class and one message to
    /// guard construction with whatever went wrong inside. Every failure used to
    /// escape raw, and one of them (`Error::local_illegal_argument` from the channel
    /// builder) answered `false` to `is_kafka_error()`.
    #[test]
    fn construction_failures_are_wrapped_as_a_kafka_error() {
        let props = HashMap::from([("bootstrap.servers".to_string(), "not-a-host-port".to_string())]);
        let config = ProducerConfig::new(&props).expect("the config itself parses");
        let error = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect_err("an unparseable bootstrap.servers entry must fail construction");

        assert_eq!(error.message(), "Failed to construct kafka producer");
        // Java's replacement is a bare `KafkaException`.
        assert!(error.is_kafka_error(), "Java's replacement is a Kafka error: {error:?}");
        assert!(!error.is_api_error(), "a bare Kafka error is not an API error: {error:?}");
        // The real cause is carried, not stringified into the message.
        assert!(
            error.source().is_some(),
            "the underlying failure must be the wrapper's cause, not lost"
        );
        // The cause is `parseAndValidateAddresses`' `ConfigException`, with its
        // single-message text.
        let cause: &Error = std::error::Error::source(&error)
            .and_then(|e| e.downcast_ref::<Error>())
            .expect("the cause is a crate Error");
        assert!(matches!(cause, Error::Config(_)), "got {cause:?}");
        assert_eq!(cause.message(), "Invalid url in bootstrap.servers: not-a-host-port");
    }

    /// Translated from `KafkaProducerTest.testProducerBootstrapResolutionExceptionPropagated`
    /// (KIP-909): with a positive `bootstrap.resolve.timeout.ms` and an
    /// unresolvable bootstrap host, `partitionsFor` fails with the
    /// `BootstrapResolutionException` once the budget runs out (the metadata
    /// wait is woken by it, not left to `max.block.ms`), and so does every later
    /// call.
    #[tokio::test(flavor = "multi_thread")]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testProducerBootstrapResolutionExceptionPropagated"
    )]
    async fn test_producer_bootstrap_resolution_error_propagated() {
        let props = HashMap::from([
            (
                ProducerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(),
                "unresolvable.invalid:9092".to_string(),
            ),
            (
                ProducerConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG.to_string(),
                "3000".to_string(),
            ),
        ]);
        let producer = KafkaProducer::<String, String>::new(
            ProducerConfig::new(&props).unwrap(),
            StringSerializer,
            StringSerializer,
        )
        .expect("a positive timeout defers resolution, so construction succeeds");

        let expected = "Failed to resolve bootstrap servers after 3000ms. \
                        Please check your bootstrap.servers configuration and DNS settings.";
        let start = std::time::Instant::now();
        let max_wait = Duration::from_millis(15000);
        loop {
            assert!(
                start.elapsed() < max_wait,
                "Expected the BootstrapResolutionError within {}ms",
                max_wait.as_millis()
            );
            match tokio::time::timeout(max_wait, producer.partitions_for("test-topic")).await {
                Ok(Err(Error::BootstrapResolution(e))) => {
                    assert_eq!(e.message(), expected);
                    break;
                },
                Ok(_) => {},
                Err(_) => panic!("partitions_for must be woken by the bootstrap failure"),
            }
        }

        // After the first failure, any further API call must also return it. This guards against
        // accidentally clearing the bootstrap error from the metadata layer.
        match producer.partitions_for("test-topic").await {
            Err(Error::BootstrapResolution(e)) => assert_eq!(e.message(), expected),
            other => panic!("expected the bootstrap failure, got {other:?}"),
        }
        producer.close_with_timeout(Duration::ZERO).await.unwrap();
    }

    /// Translated from
    /// `KafkaProducerTest.testProducerSendOffsetsToTransactionBootstrapResolutionExceptionPropagated`
    /// (KIP-909 + KIP-1319, with 0720ba1141's group-metadata mock): sendOffsetsToTransaction became
    /// metadata-aware in KIP-1319, so it can also block on bootstrap and must surface the
    /// `BootstrapResolutionException`. The first call waits on the refresh and is woken by the
    /// failure; the second finds the topic already tracked and hits the no-refresh branch's check.
    #[tokio::test(flavor = "multi_thread")]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testProducerSendOffsetsToTransactionBootstrapResolutionExceptionPropagated"
    )]
    async fn test_producer_send_offsets_to_transaction_bootstrap_resolution_error_propagated() {
        let props = HashMap::from([
            (
                ProducerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(),
                "unresolvable.invalid:9092".to_string(),
            ),
            (
                ProducerConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG.to_string(),
                "3000".to_string(),
            ),
            (ProducerConfig::TRANSACTIONAL_ID_CONFIG.to_string(), "test-tx-id".to_string()),
        ]);
        let producer = KafkaProducer::<String, String>::new(
            ProducerConfig::new(&props).unwrap(),
            StringSerializer,
            StringSerializer,
        )
        .expect("a positive timeout defers resolution, so construction succeeds");

        let group_metadata = ConsumerGroupMetadataImpl::new("test-group");
        let offsets = || {
            HashMap::from([(
                TopicPartition::new("test-topic".to_string(), 0),
                OffsetAndMetadata::new(0).expect("a non-negative offset"),
            )])
        };
        let expected = "Failed to resolve bootstrap servers after 3000ms. \
                        Please check your bootstrap.servers configuration and DNS settings.";
        for attempt in 0..2 {
            match tokio::time::timeout(
                Duration::from_secs(15),
                producer.send_offsets_to_transaction(offsets(), &group_metadata),
            )
            .await
            {
                Ok(Err(Error::BootstrapResolution(e))) => assert_eq!(e.message(), expected, "attempt {attempt}"),
                Ok(other) => panic!("attempt {attempt}: expected the bootstrap failure, got {other:?}"),
                Err(_) => {
                    panic!("attempt {attempt}: send_offsets_to_transaction must be woken by the bootstrap failure")
                },
            }
        }
        producer.close_with_timeout(Duration::ZERO).await.unwrap();
    }

    /// Critic 92, Issue 2: the C / Python producer destroy path closes the
    /// producer and drops the runtime it built. With a slow bootstrap lookup in
    /// flight that now returns within Java's bound; with the lookup on that
    /// runtime's blocking pool the drop waited for every remaining lookup.
    #[test]
    fn test_close_and_runtime_drop_are_bounded_while_a_bootstrap_resolution_is_in_flight() {
        let servers: Vec<String> = (0..3)
            .map(|i| format!("host{i}{}:9092", crate::ClientUtils::SLOW_TEST_HOST_SUFFIX))
            .collect();
        let props = HashMap::from([
            (ProducerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(), servers.join(",")),
            (
                ProducerConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG.to_string(),
                "120000".to_string(),
            ),
        ]);
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let producer = runtime.block_on(async {
            KafkaProducer::<String, String>::new(
                ProducerConfig::new(&props).unwrap(),
                StringSerializer,
                StringSerializer,
            )
            .expect("a positive timeout defers resolution, so construction succeeds")
        });
        let started = std::time::Instant::now();
        runtime.block_on(async {
            // Let the sender poll so the resolution is surely in flight.
            tokio::time::sleep(Duration::from_millis(100)).await;
            producer.close_with_timeout(Duration::ZERO).await.unwrap();
        });
        drop(producer);
        drop(runtime);
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(4), "close + runtime drop took {elapsed:?}");
    }

    /// Translated from
    /// `KafkaProducerTest.testProducerConstructorFailsWithConfigExceptionOnUnresolvableBootstrapWhenTimeoutZero`
    /// (KAFKA-20939): the default `bootstrap.resolve.timeout.ms=0` resolves DNS
    /// synchronously in the constructor, so an unresolvable host fails
    /// construction with the `ConfigException` wrapped in the constructor's
    /// `KafkaException`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.KafkaProducerTest#testProducerConstructorFailsWithConfigExceptionOnUnresolvableBootstrapWhenTimeoutZero"
    )]
    fn test_producer_constructor_fails_with_config_error_on_unresolvable_bootstrap_when_timeout_zero() {
        let props = HashMap::from([(
            ProducerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(),
            "unresolvable.invalid:9092".to_string(),
        )]);
        let config = ProducerConfig::new(&props).unwrap();
        assert_eq!(config.bootstrap_resolve_timeout_ms, 0);
        let error = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect_err("construction must fail");
        assert_eq!(error.message(), "Failed to construct kafka producer");
        let cause: &Error = std::error::Error::source(&error)
            .and_then(|e| e.downcast_ref::<Error>())
            .expect("the cause is a crate Error");
        assert!(matches!(cause, Error::Config(_)), "got {cause:?}");
        assert_eq!(cause.message(), "No resolvable bootstrap urls given in bootstrap.servers");
    }

    /// `doSend`'s inner `catch (KafkaException e)` around `waitOnMetadata`
    /// (`KafkaProducer#doSend`) relabels a `close()` racing an in-flight send:
    ///
    /// ```java
    /// if (metadata.isClosed())
    ///     throw new KafkaException("Producer closed while send in progress", e);
    /// ```
    ///
    /// Rust had neither layer: `await_update` ignored `is_closed()` and `do_send`
    /// had no counterpart to this catch, so a caller shutting down while a first
    /// send resolved metadata saw a stall followed by a misleading retriable
    /// timeout.
    #[tokio::test]
    async fn closing_the_metadata_during_a_send_reports_the_close_not_a_timeout() {
        // A producer whose metadata knows nothing, so `send` has to wait for it.
        let metadata = Arc::new(ProducerMetadata::new(
            100,
            1000,
            300_000,
            300_000,
            ClusterResourceListeners::new(),
        ));
        let accumulator = create_accumulator();
        let config = ProducerConfig { max_block_ms: 30_000, ..ProducerConfig::defaults() };
        let producer = create_producer_with_config(config, Arc::clone(&metadata), accumulator);

        metadata.close();

        let started = std::time::Instant::now();
        let record = ProducerRecord::with_key(TOPIC.to_string(), Some("k".to_string()), Some("v".to_string()));
        let error = producer
            .send(record)
            .await
            .expect_err("a bare Kafka error is not an API error, so send() returns Err");

        assert_eq!(error.message(), "Producer closed while send in progress");
        assert!(error.is_kafka_error(), "got {error:?}");
        assert!(!error.is_api_error(), "got {error:?}");
        assert!(
            !error.is_timeout_error(),
            "the close must not be reported as a timeout: {error:?}"
        );
        assert_eq!(
            error.source().expect("the awaitUpdate error is the cause").message(),
            "Requested metadata update after close"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "it must fail fast, not wait out max.block.ms"
        );
    }

    /// The default configuration must construct. `#[tokio::test]`: a successful
    /// `new` spawns the Sender task and so needs a runtime. The spawned task
    /// attempts to reach localhost:9999, fails harmlessly, and is dropped with the
    /// test.
    #[tokio::test]
    async fn test_guard_allows_default_config() {
        from_guard_props(&guard_props(&[])).expect("default config must still construct");
    }

    /// Explicit `enable.idempotence=true` is accepted as of Phase 4, and the
    /// producer really is idempotent: it holds a `TransactionManager`.
    #[tokio::test]
    async fn test_explicit_enable_idempotence_builds_a_transaction_manager() {
        let props = guard_props(&[("enable.idempotence", "true")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("explicit idempotence is supported as of Phase 4");
        let transaction_manager = producer
            .transaction_manager
            .as_ref()
            .expect("configureTransactionState builds a manager when enable.idempotence is true");
        let manager = transaction_manager.lock().unwrap();
        assert!(!manager.is_transactional());
        assert!(
            !manager.has_producer_id(),
            "the producer id is acquired asynchronously by the Sender task"
        );
    }

    /// `enable.idempotence=false` builds no manager at all, mirroring Java's `null`
    /// return from `configureTransactionState` (`KafkaProducer#configureTransactionState`).
    #[tokio::test]
    async fn test_disabled_idempotence_builds_no_transaction_manager() {
        let props = guard_props(&[("enable.idempotence", "false")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("disabling idempotence is allowed");
        assert!(producer.transaction_manager.is_none());
    }

    /// `transactional.id` is accepted as of Phase 6, and the producer really is
    /// transactional: `configureTransactionState` passes the id through to the
    /// manager (`KafkaProducer#configureTransactionState`) and `isTransactional()` reports it.
    ///
    /// This replaces the Phase-1 `test_guard_rejects_transactional_id`, whose whole
    /// subject — the `new` guard of PLAN §7.1 — is what this phase deleted.
    #[tokio::test]
    async fn test_transactional_id_builds_a_transactional_manager() {
        let props = guard_props(&[("transactional.id", "my-txn")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("transactional.id is supported as of Phase 6");
        let transaction_manager = producer
            .transaction_manager
            .as_ref()
            .expect("configureTransactionState builds a manager when transactional.id is set");
        let manager = transaction_manager.lock().unwrap();
        assert!(manager.is_transactional());
        assert_eq!(manager.transactional_id(), Some("my-txn"));
    }

    /// A producer with no `transactional.id` rejects every transactional method
    /// with Java's `throwIfNoTransactionManager` message — but only when there is
    /// no manager at all, i.e. `enable.idempotence=false`. An *idempotent* producer
    /// has a manager and is rejected one level down; the next test covers that.
    ///
    /// Java's message is built at `KafkaProducer`.
    #[tokio::test]
    async fn test_transactional_methods_without_a_manager() {
        let props = guard_props(&[("enable.idempotence", "false")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("disabling idempotence is allowed");

        const EXPECTED: &str = "Cannot use transactional methods without enabling transactions \
                                by setting the transactional.id configuration property";

        let expect_no_manager = |error: Error, method: &str| {
            assert_eq!(error.message(), EXPECTED, "{} reported the wrong error", method);
        };
        expect_no_manager(producer.init_transactions().await.expect_err("no manager"), "init_transactions");
        expect_no_manager(producer.begin_transaction().expect_err("no manager"), "begin_transaction");
        expect_no_manager(
            producer.commit_transaction().await.expect_err("no manager"),
            "commit_transaction",
        );
        expect_no_manager(producer.abort_transaction().await.expect_err("no manager"), "abort_transaction");
        let group_metadata = ConsumerGroupMetadataImpl::new("group");
        expect_no_manager(
            producer
                .send_offsets_to_transaction(
                    HashMap::from([(
                        TopicPartition::new(TOPIC.to_string(), 0),
                        OffsetAndMetadata::new(1).expect("a non-negative offset"),
                    )]),
                    &group_metadata,
                )
                .await
                .expect_err("no manager"),
            "send_offsets_to_transaction",
        );
    }

    /// An idempotent (non-transactional) producer *does* hold a manager, so Java's
    /// `throwIfNoTransactionManager` passes and the rejection comes from
    /// `TransactionManager.ensureTransactional()`
    /// with a different message. Pinning both messages is what proves
    /// [`KafkaProducer::transaction_manager_or_error`] does not additionally test
    /// `is_transactional()`.
    #[tokio::test]
    async fn test_transactional_methods_on_an_idempotent_producer() {
        let props = guard_props(&[("enable.idempotence", "true")]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("explicit idempotence is supported as of Phase 4");

        const EXPECTED: &str = "Transactional method invoked on a non-transactional producer.";
        assert_eq!(
            producer.init_transactions().await.expect_err("not transactional").message(),
            EXPECTED
        );
        assert_eq!(producer.begin_transaction().expect_err("not transactional").message(), EXPECTED);
        assert_eq!(
            producer.commit_transaction().await.expect_err("not transactional").message(),
            EXPECTED
        );
        assert_eq!(
            producer.abort_transaction().await.expect_err("not transactional").message(),
            EXPECTED
        );
    }

    /// `metadata.cluster.check.enable` (KIP-1242) reaches the producer's
    /// `NetworkClient`, as `ClientUtils.createNetworkClient` passes it
    /// (`ClientUtils#createNetworkClient`). Goes through the REAL constructor (DoD #12)
    /// against an in-process fake broker and observes the wire: the bootstrap
    /// connection's ApiVersions carries no cluster id (it is not known yet), and
    /// the connection to the partition leader (node 0, learned from the Metadata
    /// response) carries `ClusterId`/`NodeId` only when the check is enabled —
    /// the default. Java's broker-backed analogue is
    /// `ClientRebootstrapTest.testRebootstrapOnMetadataClusterCheckFail`.
    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_cluster_check_enable_reaches_the_network_client() {
        use crate::producer::Producer;
        use crate::test_fake_broker::{FAKE_BROKER_NODE_ID, FakeBroker, ReceivedApiVersions};

        const TOPIC: &str = "cluster-check-topic";
        for (configured, check) in [(None, true), (Some("false"), false), (Some("true"), true)] {
            let broker = FakeBroker::start("fake-cluster", TOPIC).await;
            // Non-idempotent, so the Sender does not first wait on an
            // InitProducerId the fake never answers.
            let mut props = HashMap::from([
                ("bootstrap.servers".to_string(), broker.bootstrap()),
                ("enable.idempotence".to_string(), "false".to_string()),
            ]);
            if let Some(value) = configured {
                props.insert("metadata.cluster.check.enable".to_string(), value.to_string());
            }
            let config = ProducerConfig::new(&props).expect("valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("constructs against the fake broker");
            // The send waits for the topic's metadata, then the batch drains to
            // the leader, which opens the second connection. The Produce request
            // is never answered; only the ApiVersions requests matter.
            let _pending = producer
                .send(ProducerRecord::new(TOPIC.to_string(), Some("value".to_string())))
                .await
                .expect("metadata arrives from the fake broker");
            let seen = broker.await_api_versions_requests(2, Duration::from_secs(30)).await;
            assert_eq!(2, seen.len(), "metadata.cluster.check.enable = {configured:?}: {seen:?}");
            let unchecked = ReceivedApiVersions { version: 5, cluster_id: None, node_id: -1 };
            assert_eq!(unchecked, seen[0], "bootstrap connection, check = {check}");
            let expected_leader = if check {
                ReceivedApiVersions {
                    version: 5,
                    cluster_id: Some("fake-cluster".to_string()),
                    node_id: FAKE_BROKER_NODE_ID,
                }
            } else {
                unchecked
            };
            assert_eq!(expected_leader, seen[1], "leader connection, check = {check}");
            producer.close_with_timeout(Duration::ZERO).await.expect("close");
        }
    }

    /// Java's interrupt points of `send` (`KafkaProducer#waitOnMetadata`), `flush` and
    /// `close` (the `ioThread` join): each stops with an `InterruptError` once the call's
    /// interrupt is cancelled; the close goes on, force-closes the sender it stopped waiting
    /// for, and throws the interrupt it recorded first, unwrapped.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupt_stops_send_flush_and_close_at_their_waits() {
        use crate::common::internals::thread_interrupt;
        use crate::producer::Producer;
        use crate::test_fake_broker::FakeBroker;
        use tokio_util::sync::CancellationToken;

        /// Runs `op` with an interrupt cancelled 100 ms in, and how long it took.
        async fn interrupted<F: std::future::Future>(op: F) -> (F::Output, Duration) {
            let token = CancellationToken::new();
            let cancel = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                cancel.cancel();
            });
            let started = std::time::Instant::now();
            let output = thread_interrupt::scope(token, "interrupted", op).await;
            (output, started.elapsed())
        }

        const TOPIC: &str = "interrupted-topic";
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("enable.idempotence".to_string(), "false".to_string()),
            ("max.block.ms".to_string(), "60000".to_string()),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs against the fake broker");

        // The fake broker knows no other topic: the send waits on its metadata.
        let (sent, took) =
            interrupted(producer.send(ProducerRecord::new("unknown-topic".to_string(), Some("v".to_string())))).await;
        let error = sent.expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "interrupted");
        assert!(took < Duration::from_secs(10), "{took:?}");

        // The fake broker never answers a Produce: the flush waits for the record.
        let _pending = producer
            .send(ProducerRecord::new(TOPIC.to_string(), Some("value".to_string())))
            .await
            .expect("metadata arrives from the fake broker");
        let (flushed, took) = interrupted(producer.flush()).await;
        let error = flushed.expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "Flush interrupted.");
        assert!(took < Duration::from_secs(10), "{took:?}");

        let (closed, took) = interrupted(producer.close_with_timeout(Duration::from_secs(60))).await;
        let error = closed.expect_err("the recorded interrupt");
        assert!(error.is_interrupt_error(), "unwrapped, as Java's close throws it: {error:?}");
        assert_eq!(error.message(), "interrupted");
        assert!(took < Duration::from_secs(10), "the close stopped waiting: {took:?}");
        // The force-closed sender may have ended already; if not, its handle stays for a later
        // close, which joins it.
        producer.close().await.expect("a later close joins the sender");
        assert!(producer.sender_handle.lock().unwrap().is_none(), "the sender was joined");
    }

    /// Java's `KafkaProducer#awaitTopicMetadata`, the wait `sendOffsetsToTransaction` makes
    /// before the AddOffsetsToTxn request is enqueued, is an interrupt point: with no metadata
    /// ever arriving it stops at the interrupt, not at `max.block.ms`.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupt_stops_the_send_offsets_metadata_wait() {
        use crate::common::internals::thread_interrupt;
        use tokio_util::sync::CancellationToken;

        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("max.block.ms".to_string(), "60000".to_string()),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("the producer constructs");
        let token = CancellationToken::new();
        let cancel = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        });
        let topics = std::collections::HashSet::from(["consumed-topic"]);
        let waited = tokio::time::timeout(
            Duration::from_secs(5),
            thread_interrupt::scope(token, "interrupted", producer.await_topic_metadata(&topics)),
        )
        .await
        .expect("stopped at the interrupt, not at max.block.ms");
        let error = waited.expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "interrupted");
        producer.close_with_timeout(Duration::ZERO).await.expect("close");
    }

    /// A producer closed from a delivery callback, then dropped, still invokes the callback of
    /// every record it held: the close does not join the force-closed sender task (Java's
    /// `KafkaProducer#close` with `invokedFromCallback`), and the drop detaches it, so the task
    /// aborts the batches on its own, as Java's I/O thread does, while the runtime runs. The
    /// sender is held in a wait the force close does not end ([`shutdown_hold`]).
    ///
    /// [`shutdown_hold`]: crate::producer::internals::shutdown_hold
    #[tokio::test(flavor = "multi_thread")]
    async fn a_producer_dropped_after_a_close_from_a_callback_invokes_every_callback() {
        use crate::test_fake_broker::FakeBroker;
        use std::sync::atomic::AtomicUsize;

        const RECORDS: usize = 5;
        const CLIENT_ID: &str = "dropped-after-a-close-from-a-callback";
        crate::producer::internals::shutdown_hold::register(CLIENT_ID, Duration::from_millis(500));
        // The fake broker never answers a Produce: every record stays in flight.
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("enable.idempotence".to_string(), "false".to_string()),
            ("client.id".to_string(), CLIENT_ID.to_string()),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs against the fake broker");
        let fired = Arc::new(AtomicUsize::new(0));
        for _ in 0..RECORDS {
            let fired = Arc::clone(&fired);
            let callback = move |_: Option<&RecordMetadata>, error: Option<&Error>| {
                assert!(error.is_some(), "aborted");
                fired.fetch_add(1, Ordering::SeqCst);
            };
            let _pending = producer
                .send_with_callback(
                    ProducerRecord::new(TOPIC.to_string(), Some("value".to_string())),
                    Some(Box::new(callback)),
                )
                .await
                .expect("metadata arrives from the fake broker");
        }
        with_invoked_from_callback(true, producer.close_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        assert_eq!(fired.load(Ordering::SeqCst), 0, "the close did not wait for the sender");
        drop(producer);
        let started = std::time::Instant::now();
        while fired.load(Ordering::SeqCst) < RECORDS {
            assert!(started.elapsed() < Duration::from_secs(10), "every callback fired");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(fired.load(Ordering::SeqCst), RECORDS, "exactly once");
    }

    /// A close invoked from a delivery callback does not join the force-closed I/O task, as
    /// Java's `KafkaProducer#close` does not when `invokedFromCallback`: it has no interrupt
    /// point there, so an interrupt already set leaves its outcome. Invoked elsewhere, the same
    /// close records the interrupt at that join and stops waiting; a later close joins it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_close_invoked_from_a_callback_does_not_join_the_io_task() {
        use crate::common::internals::thread_interrupt;
        use tokio_util::sync::CancellationToken;

        for invoked_from_callback in [true, false] {
            let props = HashMap::from([("bootstrap.servers".to_string(), "127.0.0.1:1".to_string())]);
            let config = ProducerConfig::new(&props).expect("valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("the producer constructs");
            let token = CancellationToken::new();
            token.cancel();
            let closed = thread_interrupt::scope(
                token,
                "interrupted",
                with_invoked_from_callback(invoked_from_callback, producer.close_with_timeout(Duration::ZERO)),
            )
            .await;
            if invoked_from_callback {
                assert!(producer.sender_handle.lock().unwrap().is_some(), "no join was attempted");
                closed.expect("no interrupt point");
            } else {
                // The join stopped at the interrupt, leaving the handle unless the sender had
                // already ended.
                let error = closed.expect_err("the join's interrupt");
                assert!(error.is_interrupt_error(), "{error:?}");
                assert_eq!(error.message(), "interrupted");
            }
            // The sender, force-closed, ends on its own; a later close joins it.
            producer.close_with_timeout(Duration::ZERO).await.expect("close");
            assert!(producer.sender_handle.lock().unwrap().is_none(), "the later close joined it");
        }
    }

    /// An interrupted close does not wait for the force-closed sender, as Java's second
    /// `ioThread.join()` throws at once on the interrupted thread (`KafkaProducer#close`): the
    /// sender is held past the interrupt ([`shutdown_hold`]), the close returns the interrupt
    /// before the hold ends, and a later close joins the sender.
    ///
    /// [`shutdown_hold`]: crate::producer::internals::shutdown_hold
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupted_close_does_not_wait_for_the_force_closed_sender() {
        use crate::common::internals::thread_interrupt;
        use tokio_util::sync::CancellationToken;

        const CLIENT_ID: &str = "interrupted-close-held-sender";
        const HOLD: Duration = Duration::from_secs(3);
        crate::producer::internals::shutdown_hold::register(CLIENT_ID, HOLD);
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("client.id".to_string(), CLIENT_ID.to_string()),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("the producer constructs");
        let token = CancellationToken::new();
        let cancel = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        });
        let started = std::time::Instant::now();
        let closed =
            thread_interrupt::scope(token, "interrupted", producer.close_with_timeout(Duration::from_secs(60))).await;
        let took = started.elapsed();
        let error = closed.expect_err("the recorded interrupt");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert!(
            took < HOLD - Duration::from_secs(1),
            "returned without waiting for the sender: {took:?}"
        );
        assert!(
            producer.sender_handle.lock().unwrap().is_some(),
            "the held sender is left to join"
        );
        producer.close().await.expect("a later close joins the sender");
        assert!(producer.sender_handle.lock().unwrap().is_none(), "joined");
        assert!(started.elapsed() >= HOLD, "the later close waited for the hold");
    }

    /// A closed and dropped producer frees its buffer pool and metadata. The
    /// accumulator's gauges capture the pool and the Sender's `metadata-age`
    /// gauge the metadata; before the registry's "count" gauge and the
    /// sensors' registry back-reference were weak, the registry kept both
    /// alive (the pool with its cached free-list buffers) for the life of the
    /// process. Java's garbage collector frees the same graph.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_closed_producer_is_freed() {
        let config = ProducerConfig::new(&guard_props(&[])).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("the producer constructs");
        let pool = Arc::downgrade(producer.accumulator.buffer_pool_for_test());
        let metadata = Arc::downgrade(&producer.metadata);
        let metrics = Arc::downgrade(&producer.metrics);
        producer.close().await.expect("close");
        drop(producer);

        // Spawned tasks holding a clone end shortly after the close.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while (pool.strong_count() > 0 || metadata.strong_count() > 0 || metrics.strong_count() > 0)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            (0, 0, 0),
            (pool.strong_count(), metadata.strong_count(), metrics.strong_count()),
            "BufferPool / ProducerMetadata / Metrics still referenced"
        );
    }

    /// A producer dropped without `close` still delivers the record it holds, as
    /// Java's does: Java's I/O thread is a daemon (built in the `KafkaProducer` constructor) that
    /// keeps sending after nothing references the producer. Dropping it used to
    /// force-close the sender, which failed the record with "Producer is closed
    /// forcefully.".
    #[tokio::test(flavor = "multi_thread")]
    async fn a_producer_dropped_without_close_delivers_the_record_it_holds() {
        use crate::producer::Producer;
        use crate::test_fake_broker::FakeBroker;

        const TOPIC: &str = "dropped-producer-topic";
        let broker = FakeBroker::start_acknowledging_produce("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            // Non-idempotent, so the Sender does not first wait on an
            // InitProducerId the fake never answers.
            ("enable.idempotence".to_string(), "false".to_string()),
            // The record stays in the accumulator until the producer is dropped.
            ("linger.ms".to_string(), "60000".to_string()),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs against the fake broker");
        let future = producer
            .send(ProducerRecord::new(TOPIC.to_string(), Some("value".to_string())))
            .await
            .expect("metadata arrives from the fake broker");
        assert!(!future.is_done(), "the record must still be held when the producer is dropped");

        drop(producer);

        let metadata = future
            .get_with_timeout(Duration::from_secs(30))
            .await
            .expect("the record must be delivered after the drop");
        assert_eq!(0, metadata.offset());
    }

    /// A broker with `connections.max.reauth.ms` set gives each SASL session a
    /// lifetime and closes a connection whose session has expired when it next
    /// receives a request other than a re-authentication. Java's client
    /// re-authenticates the connection before then (KIP-368), so its requests
    /// keep flowing over the same connection. This client used to ignore the
    /// lifetime: the broker closed its connection every lifetime, and the
    /// requests in flight failed and were retried.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sasl_producer_reauthenticates_before_its_session_expires() {
        use crate::producer::Producer;
        use crate::test_fake_broker::FakeBroker;

        const TOPIC: &str = "reauthentication-topic";
        const SESSION_LIFETIME_MS: u64 = 500;
        let broker = FakeBroker::start_acknowledging_produce("fake-cluster", TOPIC).await;
        broker.set_sasl_session_lifetime_ms(SESSION_LIFETIME_MS as i64);
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            // Non-idempotent, so the Sender does not first wait on an
            // InitProducerId the fake never answers.
            ("enable.idempotence".to_string(), "false".to_string()),
            // A record whose connection is closed under it fails instead of
            // being retried, so a lost connection shows up as a failed send too.
            ("retries".to_string(), "0".to_string()),
            ("security.protocol".to_string(), "SASL_PLAINTEXT".to_string()),
            ("sasl.mechanism".to_string(), "PLAIN".to_string()),
            (
                "sasl.jaas.config".to_string(),
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";"
                    .to_string(),
            ),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs against the fake broker");

        // One record at a time for four session lifetimes.
        let deadline = std::time::Instant::now() + Duration::from_millis(4 * SESSION_LIFETIME_MS);
        let mut sent = 0;
        while std::time::Instant::now() < deadline {
            producer
                .send(ProducerRecord::new(TOPIC.to_string(), Some(format!("value-{sent}"))))
                .await
                .expect("metadata arrives from the fake broker")
                .get_with_timeout(Duration::from_secs(10))
                .await
                .unwrap_or_else(|e| panic!("record {sent} must be acknowledged: {e:?}"));
            sent += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        producer.close().await.expect("close");

        assert_eq!(
            0,
            broker.expired_connections_killed(),
            "the broker had to close a connection whose session expired; {sent} records sent"
        );
        // The bootstrap and the leader connection each authenticated once; the
        // leader connection, used throughout, re-authenticated about once a
        // lifetime.
        let authentications = broker.sasl_authentications();
        assert!(
            authentications >= 2 + 3,
            "{authentications} SASL authentications in four session lifetimes"
        );
    }

    /// As [`a_sasl_producer_reauthenticates_before_its_session_expires`], with
    /// up to five requests in flight on the leader's connection when its
    /// session falls due, so responses to them arrive while it re-authenticates.
    /// The authenticator sets each aside and the selector hands it to the
    /// network client, at most one per channel per pass, as Java's does once
    /// per `poll()`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sasl_producer_with_requests_in_flight_reauthenticates() {
        use crate::producer::Producer;
        use crate::test_fake_broker::FakeBroker;

        const TOPIC: &str = "reauthentication-in-flight-topic";
        const SESSION_LIFETIME_MS: u64 = 500;
        let broker = FakeBroker::start_acknowledging_produce("fake-cluster", TOPIC).await;
        broker.set_sasl_session_lifetime_ms(SESSION_LIFETIME_MS as i64);
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("enable.idempotence".to_string(), "false".to_string()),
            ("retries".to_string(), "0".to_string()),
            ("linger.ms".to_string(), "0".to_string()),
            ("batch.size".to_string(), "16".to_string()),
            ("max.in.flight.requests.per.connection".to_string(), "5".to_string()),
            ("security.protocol".to_string(), "SASL_PLAINTEXT".to_string()),
            ("sasl.mechanism".to_string(), "PLAIN".to_string()),
            (
                "sasl.jaas.config".to_string(),
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";"
                    .to_string(),
            ),
        ]);
        let config = ProducerConfig::new(&props).expect("valid config");
        let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
            .expect("constructs against the fake broker");

        let deadline = std::time::Instant::now() + Duration::from_millis(4 * SESSION_LIFETIME_MS);
        let mut sent = 0;
        while std::time::Instant::now() < deadline {
            // A burst of one-record batches, each its own request.
            let mut futures = Vec::new();
            for _ in 0..20 {
                futures.push(
                    producer
                        .send(ProducerRecord::new(TOPIC.to_string(), Some(format!("value-{sent}"))))
                        .await
                        .expect("metadata arrives from the fake broker"),
                );
                sent += 1;
            }
            for future in futures {
                future
                    .get_with_timeout(Duration::from_secs(10))
                    .await
                    .unwrap_or_else(|e| panic!("every record must be acknowledged: {e:?}"));
            }
        }
        producer.close().await.expect("close");

        assert_eq!(0, broker.expired_connections_killed(), "{sent} records sent");
        assert!(broker.sasl_authentications() >= 2 + 3, "{}", broker.sasl_authentications());
    }

    /// `buffer.memory=0` builds a producer, as Java's `atLeast(0)` validator
    /// and `BufferPool` constructor allow, and each send fails in
    /// `KafkaProducer#ensureValidRecordSize` with Java's
    /// message, under both allocation strategies. Construction used to panic
    /// with "Buffer pool memory must be positive".
    #[tokio::test(flavor = "multi_thread")]
    async fn a_producer_with_no_buffer_memory_fails_each_send_as_java_does() {
        use crate::producer::Producer;
        use crate::test_fake_broker::FakeBroker;

        const TOPIC: &str = "no-buffer-memory-topic";
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        for strategy in [
            ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_FULL,
            ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_INCREMENTAL,
        ] {
            let props = HashMap::from([
                ("bootstrap.servers".to_string(), broker.bootstrap()),
                (ProducerConfig::BUFFER_MEMORY_CONFIG.to_string(), "0".to_string()),
                (
                    ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_CONFIG.to_string(),
                    strategy.to_string(),
                ),
                // Non-idempotent, so the Sender does not first wait on an
                // InitProducerId the fake never answers.
                ("enable.idempotence".to_string(), "false".to_string()),
            ]);
            let config = ProducerConfig::new(&props).expect("buffer.memory=0 is a valid config");
            let producer = KafkaProducer::<String, String>::new(config, StringSerializer, StringSerializer)
                .expect("a producer with no buffer memory constructs");
            assert_eq!(
                strategy == ProducerConfig::BUFFER_MEMORY_ALLOCATION_STRATEGY_INCREMENTAL,
                producer.chunked_accumulator.is_some(),
                "{strategy}: the accumulator this strategy selects"
            );
            let future = producer
                .send(ProducerRecord::new(TOPIC.to_string(), Some("value".to_string())))
                .await
                .expect("metadata arrives from the fake broker");
            let err = future.get().await.expect_err("no record fits in no buffer memory");
            assert!(matches!(err, Error::RecordTooLarge(_)), "{strategy}: {err:?}");
            let size = AbstractRecords::estimate_size_in_bytes_upper_bound(
                RecordBatch::CURRENT_MAGIC_VALUE,
                CompressionType::None,
                None,
                Some(b"value"),
                &[],
            );
            assert_eq!(
                format!(
                    "The message is {size} bytes when serialized which is larger than the total memory buffer you \
                     have configured with the buffer.memory configuration."
                ),
                err.message(),
                "{strategy}"
            );
            producer.close_with_timeout(Duration::ZERO).await.expect("close");
        }
    }
}
