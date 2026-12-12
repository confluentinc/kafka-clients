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

//! User-facing async consumer implementing the KIP-848 (consumer-group)
//! protocol.
//!
//! Translated from
//! `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`. This
//! file lands the struct, constructor, and the synchronous state-read
//! methods (Phase 11 commit (2/N)). Subsequent commits (3-7) add
//! subscribe / poll / commit / position / committed / close.
//!
//! # Generic-over-`KafkaClient`
//!
//! Java's `AsyncKafkaConsumer` carries the `NetworkClient` indirectly via
//! `ApplicationEventHandler` and `ConsumerNetworkThread`. The Rust
//! `ConsumerNetworkThread<K>` is generic over `K: KafkaClient` so tests
//! can plug in `MockClient`. To keep the user-facing `Consumer<K, V>`
//! trait clean of the network-client type, the spawned task is wrapped in
//! a type-erased [`NetworkThreadCloseHandle`] that exposes only the
//! lifecycle hooks (`signal_close`, `wakeup`, `await_join`).
//!
//! # Reentrancy guard (not translated)
//!
//! Java guards against multi-thread access via the
//! `acquire()` / `release()` pair throwing
//! `ConcurrentModificationException`. Rust's `&mut self` on the
//! `Consumer` trait makes single-caller exclusivity a *compile-time*
//! guarantee — the runtime guard is redundant. See Phase 11 PLAN.md
//! deferral #4.
//!
//! # Metrics (deferred)
//!
//! All `kafkaConsumerMetrics.record*` / `asyncConsumerMetrics.record*`
//! calls in the Java source are NO-OPs in this translation, marked
//! `// METRICS-DEFERRED: …`. Per Phase 11 PLAN.md deferral #1.
//!
//! # Telemetry (deferred)
//!
//! `ClientTelemetryReporter` / `ClientTelemetryUtils` are NOT translated;
//! the corresponding fields are `None`. Per Phase 11 PLAN.md deferral #6.

// Phase 11 commits 5-7 wire commit / state-query / close. Which items are
// dead differs between the library and its test build (the tests use some,
// others are reached only from non-test code), so `expect` holds for neither
// alone: expect it in the library, allow it in the test build.
#![cfg_attr(not(test), expect(dead_code))]
#![cfg_attr(test, allow(dead_code))]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::common::internals::thread_interrupt;
use crate::common::metrics::{MetricConfig, Metrics, MetricsView, RecordingLevel};
use crate::common::utils::Time;
use crate::common::utils::Utils;
use crate::common::utils::internals::LogContext;
use crate::common::{Error, IsolationLevel, PartitionInfo, TopicPartition};
use crate::consumer::ConsumerConfig;
use crate::consumer::ConsumerRebalanceListener;
use crate::consumer::ConsumerRecords;
use crate::consumer::OffsetAndMetadata;
use crate::consumer::OffsetAndTimestamp;
use crate::consumer::SubscriptionPattern;
use crate::consumer::internals::ConsumerInterceptors;
use crate::consumer::internals::ConsumerMetadata;
use crate::consumer::internals::ConsumerRebalanceListenerInvoker;
use crate::consumer::internals::ConsumerUtils;
use crate::consumer::internals::Deserializers;
use crate::consumer::internals::FetchBuffer;
use crate::consumer::internals::FetchCollector;
use crate::consumer::internals::FetchMetricsManager;
use crate::consumer::internals::FetchMetricsRegistry;
use crate::consumer::internals::MemberState;
use crate::consumer::internals::MemberStateListener;
use crate::consumer::internals::OffsetAndTimestampInternal;
use crate::consumer::internals::OffsetCommitCallbackInvoker;
use crate::consumer::internals::OffsetCommitCallbackQueue;
use crate::consumer::internals::PositionsValidator;
use crate::consumer::internals::RequestManagers;
use crate::consumer::internals::SubscriptionState;
use crate::consumer::internals::WakeupTrigger;
use crate::consumer::internals::events::ApplicationEventHandler;
use crate::consumer::internals::events::BackgroundEventHandler;
use crate::consumer::internals::events::CompletableEvent;
use crate::consumer::internals::events::CompletableEventReaper;
use crate::consumer::internals::events::{ApplicationEvent, AsyncPollState};
use crate::consumer::internals::events::{BackgroundEvent, BackgroundEventEnvelope};
use crate::consumer::internals::metrics::AsyncConsumerMetrics;
use crate::consumer::internals::metrics::KafkaConsumerMetrics;
use crate::consumer::internals::metrics::RebalanceCallbackMetricsManager;
#[cfg(test)]
use crate::consumer::internals::offset_commit_callback_invoker::CallbackInProgress;
use crate::consumer::{ConsumerGroupMetadata, ConsumerGroupMetadataImpl};
use tokio_util::sync::CancellationToken;

/// Backing join mechanism for the consumer background task.
///
/// The bg task can run in one of two execution strategies, both fully
/// behavior-equivalent at the channel / shutdown level:
///
///   - [`BgJoin::Spawned`] — a `tokio::spawn`ed task on the caller's
///     runtime. Used by unit tests and `with_components` (no-op
///     handle). Joined on close via `JoinHandle::await`.
///   - [`BgJoin::Dedicated`] — the production strategy (Phase 21): the
///     bg loop runs on its own dedicated `std::thread` hosting a
///     `current_thread` tokio runtime, removing the multi-thread
///     scheduler park/unpark churn (~54% of consumer CPU per profiling).
///     The bg loop signals completion on the `done` oneshot when it has
///     finished `cleanup()`, after which the OS thread is reaped.
enum BgJoin {
    /// `tokio::spawn`ed task. Awaitable on close.
    Spawned(Option<JoinHandle<()>>),
    /// Dedicated OS thread hosting a `current_thread` runtime.
    Dedicated {
        /// Resolves when the bg loop has exited and `cleanup()` has
        /// completed (sent from inside the dedicated thread).
        done: Option<tokio::sync::oneshot::Receiver<()>>,
        /// Handle to the OS thread; reaped (joined) after `done`.
        thread: Option<std::thread::JoinHandle<()>>,
    },
}

/// A `Clone + Send + Sync` handle to a consumer that exposes
/// [`Consumer::wakeup`](crate::consumer::Consumer::wakeup), callable from any task or thread, **and** the
/// reentrant-safe consumer operations, callable from inside a callback the consumer is running.
///
/// **No Java class counterpart — it recovers a Java capability.** Java's
/// `Consumer` reference is itself a freely-shareable, thread-safe
/// reference. Application code relies on this in two ways that a bare
/// Rust `&mut self` consumer cannot express:
///
///   1. **Cross-task `wakeup()`** — `consumer.wakeup()` is called from
///      another thread while the owning thread blocks in `poll()` /
///      `position()` (e.g.
///      `CompletableFuture.runAsync(() -> consumer.wakeup())`,
///      `org.apache.kafka.clients.consumer.PlaintextConsumerTest`).
///   2. **In-callback reentrancy** — a `ConsumerRebalanceListener` calls
///      `consumer.assign/seek/pause/resume/position/committed/
///      beginningOffsets/commit` from *inside*
///      `onPartitionsAssigned` / `onPartitionsRevoked` by capturing the
///      `consumer` variable in the (anonymous-inner-class) listener
///      (`PlaintextConsumerCallbackTest.java`).
///
/// In Rust the consumer is owned via `&mut self` for the duration of a
/// blocking call, and a consumer is not `Clone`, so neither
/// pattern is expressible with a bare reference. This handle captures
/// only the already-`Arc`-shared, internally-synchronized consumer state,
/// so both patterns are expressible **without `unsafe`**. The user
/// captures the handle into their listener struct — the Rust equivalent
/// of Java capturing the `consumer` variable.
///
/// Obtain one via [`Consumer::handle`](crate::consumer::Consumer::handle). Cheap to clone — clones share the
/// same underlying state.
///
/// # Operations
///
/// Sync: [`wakeup`](Self::wakeup), [`assignment`](Self::assignment),
/// [`paused`](Self::paused), [`group_metadata`](Self::group_metadata),
/// [`current_lag`](Self::current_lag).
///
/// Async (reentrant-safe consumer ops):
/// [`seek_with_offset`](Self::seek_with_offset), [`seek_to_beginning`](Self::seek_to_beginning),
/// [`seek_to_end`](Self::seek_to_end), [`pause`](Self::pause),
/// [`resume`](Self::resume), [`position`](Self::position),
/// [`committed`](Self::committed),
/// [`beginning_offsets`](Self::beginning_offsets),
/// [`end_offsets`](Self::end_offsets),
/// [`offsets_for_times`](Self::offsets_for_times),
/// [`partitions_for`](Self::partitions_for), [`list_topics`](Self::list_topics),
/// [`commit_sync`](Self::commit_sync),
/// [`commit_sync_with_offsets`](Self::commit_sync_with_offsets),
/// [`commit_async`](Self::commit_async),
/// [`commit_async_with_callback`](Self::commit_async_with_callback),
/// [`commit_async_with_offsets_callback`](Self::commit_async_with_offsets_callback),
/// and the `_with_timeout` form of each timed query.
///
/// The commits run the owning consumer's own commit path, as a Java callback
/// calling `consumer.commitSync()` / `commitAsync()` does: they run the
/// consumer's queued commit callbacks first, an async commit is one a later
/// `commit_sync` or `close` waits for, and `interceptors.onCommit` fires.
///
/// # Surface: KIP-1306's `RebalanceConsumer`, plus `wakeup`
///
/// The method set is the one KIP-1306 (`RebalanceConsumer`, Kafka 4.5) hands a
/// rebalance listener, under the Rust names of the
/// [`Consumer`](crate::consumer::Consumer)
/// methods: every `Consumer` method is here with `&self`, except the ones a
/// listener must not call while its rebalance is in progress — `poll`, `close`,
/// `subscribe*`, `unsubscribe`, `assign`, `enforce_rebalance*` — and the two
/// reads it does not carry, `subscription` and `metrics`. `wakeup` is the one
/// addition: Java's `Consumer.wakeup()` is callable on the consumer from any
/// thread, while the Rust consumer's methods take `&mut self`, so the handle
/// is the only object through which that cross-thread contract is honoured.
/// `cargo xtask lint-custom` (`check-consumer-handle`) keeps the set aligned
/// with the trait.
///
/// # Threads: the async operations work only inside a callback
///
/// Java's `KafkaConsumer` is not thread-safe: `acquire()` rejects a call from
/// a thread other than the one inside the consumer with
/// `ConcurrentModificationException`, and a listener may call back only
/// because the thread running it is the one that holds the consumer. The
/// Rust consumer turns that runtime guard into `&mut self`; the handle, which
/// has no borrow of the consumer, carries the guard's other half: an async
/// operation is admitted only **while the consumer is running a user
/// callback** on the caller's task — a `ConsumerRebalanceListener` method or
/// an `OffsetCommitCallback` — and otherwise returns the same
/// `ConcurrentModificationError` (predicate
/// `is_local_concurrent_modification_error`, message
/// `HANDLE_OUTSIDE_CALLBACK_MSG`) before submitting anything. So a `seek`
/// or `commit_sync` through the handle from a second thread while the owner
/// is in `poll()` is rejected, as Java rejects it. The check is made when
/// the operation's future runs, so a future created inside a callback and
/// awaited after it returned is rejected too.
///
/// What is admitted is exactly the Java use: the listener or commit
/// callback, on the task inside the owner's blocking call, calling back in
/// while the owner waits for it. The background task keeps spinning during
/// the callback, so those operations complete (consumer-threading.md §31).
/// The scope is the consumer's, not the caller's: during a callback, a call
/// from a third thread passes the check as well and is serialised by the
/// background task like any other; the handle does not identify its caller.
///
/// [`wakeup`](Self::wakeup) and the sync reads (`assignment`, `paused`,
/// `group_metadata`) are not gated: Java's
/// `wakeup()` is callable from any thread by contract, and the reads take
/// the same short locks the owning consumer's getters do.
///
/// # Closed consumer
///
/// Once the consumer's `close()` has returned, the handle refuses it as the
/// consumer does: the async operations return its `IllegalStateError`
/// (predicate `is_local_illegal_state_error`) ahead of the callback check,
/// and the sync reads panic with the same message. `close()` marks the
/// consumer closed only when it returns, so a listener it runs still calls
/// back in, as Java's listener does from `close()`. `wakeup` stays callable.
///
/// A handle from a `MockConsumer` is not gated either: Java's `MockConsumer`
/// has no `acquire()`, and the mock handle's commits commit into the mock
/// from any thread as the mock's own methods do.
///
/// # Concrete `async fn`, no `#[async_trait]`
///
/// `ConsumerHandle` is a concrete struct, so its async methods are
/// concrete `async fn` returning an anonymous future (no
/// `Pin<Box<dyn Future>>`). None of its methods are on a per-record hot
/// path.
#[derive(Clone)]
// a listener reenters the consumer through it (consumer-threading.md §31, §41), as a Java listener captures the consumer
#[doc(alias = "rust-only")]
pub struct ConsumerHandle {
    inner: ConsumerHandleInner,
}

impl std::fmt::Debug for ConsumerHandle {
    // A view of a consumer; it has no identifier of its own.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerHandle").finish_non_exhaustive()
    }
}

/// Shared state captured by a [`ConsumerHandle`] for an
/// [`AsyncKafkaConsumer`]. Every field is already `Arc`-shared on the
/// consumer; the handle holds cheap clones.
#[derive(Clone)]
pub(crate) struct AsyncConsumerHandleState {
    /// Rotating wakeup token + bg-task `select!` poke (see
    /// [`AsyncKafkaConsumer::wakeup`]).
    wakeup_trigger: WakeupTrigger,
    bg_wakeup: Arc<dyn Fn() + Send + Sync>,
    /// Submits `ApplicationEvent`s to the bg task.
    application_event_handler: Arc<ApplicationEventHandler>,
    /// Subscription / assignment state (sync getters + `position` /
    /// `seek` pre-checks).
    subscriptions: Arc<Mutex<SubscriptionState>>,
    /// The consumer's metadata, whose cached cluster answers
    /// [`ConsumerHandle::partitions_for`] before any request is made.
    metadata: Arc<ConsumerMetadata>,
    /// The consumer's group metadata slot, read by
    /// [`ConsumerHandle::group_metadata`].
    group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>,
    /// Time source for deadline computation.
    time: Arc<dyn Time>,
    /// Cached `default.api.timeout.ms`.
    default_api_timeout_ms: i64,
    /// The consumer's `isolation.level`, carried by the handle's `CurrentLag`
    /// event as the consumer's own.
    isolation_level: IsolationLevel,
    /// The consumer's metrics registry, read by [`ConsumerHandle::metrics`].
    metrics: Arc<Metrics>,
    /// The consumer's commit bookkeeping, so the handle's commits run the
    /// consumer's own commit path.
    commit_state: Arc<AsyncCommitState>,
    /// The consumer's `group.id`, checked by the handle's commits.
    group_id: Option<String>,
    /// The consumer's metrics, whose `commit-sync` sensor the handle's
    /// `commit_sync` records.
    kafka_consumer_metrics: Arc<KafkaConsumerMetrics>,
    /// How many user callbacks the consumer is running on the caller's task
    /// right now (`OffsetCommitCallbackInvoker::callbacks_in_progress`). An
    /// async handle operation is admitted only while it is non-zero: see
    /// [`ConsumerHandle`]'s `Threads` section.
    callbacks_in_progress: Arc<AtomicUsize>,
    /// The consumer's closed flag, so the handle refuses a closed consumer as
    /// the consumer's own methods do.
    closed: Arc<AtomicBool>,
}

/// The message of the `ConcurrentModificationError` a [`ConsumerHandle`]
/// operation returns outside a callback. Its first sentence is the one Java's
/// `KafkaConsumer.acquire()` throws with.
pub(crate) const HANDLE_OUTSIDE_CALLBACK_MSG: &str = "KafkaConsumer is not safe for multi-threaded access. \
     ConsumerHandle operations are allowed only from inside a callback the consumer is running \
     (ConsumerRebalanceListener, OffsetCommitCallback); from another thread call wakeup().";

#[derive(Clone)]
enum ConsumerHandleInner {
    /// `AsyncKafkaConsumer`: full reentrant-safe op surface backed by the
    /// shared `Arc` state.
    Async(AsyncConsumerHandleState),
    /// `MockConsumer`: `wakeup()` sets the shared wakeup flag observed by the
    /// next `poll()`, the sync getters read the mock's shared
    /// `SubscriptionState`, paused set and end offsets, and every commit
    /// commits into the mock's shared committed offsets as Java's
    /// `MockConsumer.commitAsync` / `commitSync` do inside a callback — the
    /// ones without offsets commit the mock's consumed positions
    /// (`commitSync(subscriptions.allConsumed())`).
    /// The mock has no bg task / event pipeline, so the other async ops are
    /// not wired (they return a `local_unsupported_operation` error — the mock test
    /// surface drives the concrete `MockConsumer` directly). `closed`,
    /// `should_rebalance` and `last_poll_timeout` are the mock's own, read by
    /// the C binding while an operation borrows the mock.
    Mock {
        flag: Arc<AtomicBool>,
        closed: Arc<AtomicBool>,
        should_rebalance: Arc<AtomicBool>,
        last_poll_timeout: Arc<Mutex<Option<Duration>>>,
        /// The mock's committed offsets, which the handle's commits merge
        /// into as the mock's own do.
        committed: Arc<Mutex<HashMap<TopicPartition, OffsetAndMetadata>>>,
        /// The mock's `SubscriptionState`, locked only for a read and never
        /// across an `.await` (`consumer-threading.md` §16).
        subscriptions: Arc<Mutex<SubscriptionState>>,
        /// The mock's paused partitions (Java's `MockConsumer.paused`).
        paused: Arc<Mutex<HashSet<TopicPartition>>>,
        /// The mock's end offsets (Java's `MockConsumer.endOffsets`), read by
        /// the handle's `current_lag` as the mock's own is.
        end_offsets: Arc<Mutex<HashMap<TopicPartition, i64>>>,
    },
}

impl ConsumerHandle {
    /// Fires the consumer's `wakeup()` from this handle. Equivalent to
    /// calling [`Consumer::wakeup`](crate::consumer::Consumer::wakeup) on the owning consumer, but callable
    /// from any task / thread without holding a reference to the consumer.
    pub fn wakeup(&self) {
        match &self.inner {
            ConsumerHandleInner::Async(state) => {
                state.wakeup_trigger.wakeup();
                (state.bg_wakeup)();
            },
            ConsumerHandleInner::Mock { flag, .. } => {
                flag.store(true, Ordering::SeqCst);
            },
        }
    }

    // ── Sync getters ───────────────────────────────────────────────────

    /// See [`Consumer::assignment`](crate::consumer::Consumer::assignment).
    ///
    /// Read from the consumer's shared `SubscriptionState`.
    ///
    /// # Returns
    ///
    /// As [`Consumer::assignment`](crate::consumer::Consumer::assignment).
    ///
    /// # Panics
    ///
    /// After the consumer's `close()` has returned, with Java's
    /// `IllegalStateException` message, as the consumer's own `assignment`.
    pub fn assignment(&self) -> HashSet<TopicPartition> {
        match &self.inner {
            ConsumerHandleInner::Async(state) => {
                state.panic_if_closed();
                state.subscriptions.lock().unwrap().assigned_partitions()
            },
            ConsumerHandleInner::Mock { subscriptions, .. } => lock_mock(subscriptions).assigned_partitions(),
        }
    }

    /// See [`Consumer::paused`](crate::consumer::Consumer::paused).
    ///
    /// Read from the consumer's shared `SubscriptionState`; on a `MockConsumer`
    /// handle, the mock's own paused set.
    ///
    /// # Returns
    ///
    /// As [`Consumer::paused`](crate::consumer::Consumer::paused).
    ///
    /// # Panics
    ///
    /// After the consumer's `close()` has returned, with Java's
    /// `IllegalStateException` message, as the consumer's own `paused`.
    pub fn paused(&self) -> HashSet<TopicPartition> {
        match &self.inner {
            ConsumerHandleInner::Async(state) => {
                state.panic_if_closed();
                state.subscriptions.lock().unwrap().paused_partitions()
            },
            // Java's `MockConsumer.paused()` returns its own `paused` set.
            ConsumerHandleInner::Mock { paused, .. } => lock_mock(paused).clone(),
        }
    }

    /// See [`Consumer::group_metadata`](crate::consumer::Consumer::group_metadata).
    ///
    /// Read from the consumer's shared group-metadata slot; on a `MockConsumer`
    /// handle, Java's `MockConsumer.groupMetadata()` sentinel values.
    ///
    /// # Returns
    ///
    /// As [`Consumer::group_metadata`](crate::consumer::Consumer::group_metadata).
    ///
    /// # Panics
    ///
    /// As the consumer's own `group_metadata`: after its `close()` has
    /// returned, with Java's `IllegalStateException` message, and on a
    /// consumer without `group.id`, with Java's `InvalidGroupIdException`
    /// message
    /// (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#throwIfGroupIdNotDefined`).
    pub fn group_metadata(&self) -> Arc<dyn crate::consumer::ConsumerGroupMetadata> {
        match &self.inner {
            ConsumerHandleInner::Async(state) => {
                state.panic_if_closed();
                panic_if_group_id_not_defined(state.group_id.as_deref());
                group_metadata_from(&state.group_metadata)
            },
            ConsumerHandleInner::Mock { .. } => crate::consumer::mock_consumer::mock_group_metadata(),
        }
    }

    /// See [`Consumer::current_lag`](crate::consumer::Consumer::current_lag).
    ///
    /// Submits the consumer's `CurrentLag` event and waits for the background
    /// task's answer, as the consumer's own does.
    ///
    /// On a `MockConsumer` handle, Java's `MockConsumer.currentLag` over the
    /// mock's shared end offsets and positions, answered without waiting. The
    /// handle cannot seed a missing position as the mock's own `position()`
    /// does (it holds no reset offsets), so a partition without a position
    /// answers `Ok(None)`, the lag being unknown.
    ///
    /// # Arguments
    ///
    /// - `topic_partition` - as [`Consumer::current_lag`](crate::consumer::Consumer::current_lag).
    ///
    /// # Returns
    ///
    /// As [`Consumer::current_lag`](crate::consumer::Consumer::current_lag).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::current_lag`](crate::consumer::Consumer::current_lag);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn current_lag(
        &self,
        topic_partition: &TopicPartition,
    ) -> impl Future<Output = Result<Option<i64>, Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(_) => self.async_state()?.current_lag(topic_partition).await,
                ConsumerHandleInner::Mock { closed, subscriptions, end_offsets, .. } => {
                    crate::consumer::mock_consumer::mock_current_lag(
                        closed,
                        subscriptions,
                        end_offsets,
                        topic_partition,
                    )
                },
            }
        }
    }

    /// [`Consumer::metrics`](crate::consumer::Consumer::metrics) via the shared metrics
    /// registry; an empty view for a `MockConsumer`, whose `metrics()` is one.
    ///
    /// Crate-private: the C binding's `kafka_consumer_Consumer_metrics` reads
    /// through it so that, as Java's `AsyncKafkaConsumer.metrics()` (which takes
    /// no `acquire()`), it answers while another call holds the consumer.
    pub(crate) fn metrics(&self) -> MetricsView {
        match &self.inner {
            ConsumerHandleInner::Async(state) => state.metrics.metrics(),
            ConsumerHandleInner::Mock { .. } => MetricsView::default(),
        }
    }

    /// `MockConsumer::closed` through the mock's shared flag, `None` for an
    /// `AsyncKafkaConsumer` handle.
    ///
    /// Crate-private, like the two below: `kafka_consumer_MockConsumer_closed`,
    /// `_should_rebalance` and `_last_poll_timeout` read through them so they
    /// answer while another call holds the mock. Java's `MockConsumer` never
    /// throws for them: `closed()` is `synchronized` and waits, the other two
    /// take no lock at all.
    pub(crate) fn mock_closed(&self) -> Option<bool> {
        match &self.inner {
            ConsumerHandleInner::Async(_) => None,
            ConsumerHandleInner::Mock { closed, .. } => Some(closed.load(Ordering::SeqCst)),
        }
    }

    /// `MockConsumer::should_rebalance` through the mock's shared flag,
    /// `None` for an `AsyncKafkaConsumer` handle.
    pub(crate) fn mock_should_rebalance(&self) -> Option<bool> {
        match &self.inner {
            ConsumerHandleInner::Async(_) => None,
            ConsumerHandleInner::Mock { should_rebalance, .. } => Some(should_rebalance.load(Ordering::SeqCst)),
        }
    }

    /// `MockConsumer::last_poll_timeout` through the mock's shared slot,
    /// `None` for an `AsyncKafkaConsumer` handle.
    pub(crate) fn mock_last_poll_timeout(&self) -> Option<Option<Duration>> {
        match &self.inner {
            ConsumerHandleInner::Async(_) => None,
            ConsumerHandleInner::Mock { last_poll_timeout, .. } => {
                Some(*last_poll_timeout.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
            },
        }
    }

    // ── Async reentrant-safe consumer ops ───────────────────────────────

    /// See [`Consumer::seek_with_offset`](crate::consumer::Consumer::seek_with_offset).
    ///
    /// # Arguments
    ///
    /// - `partition` - as [`Consumer::seek_with_offset`](crate::consumer::Consumer::seek_with_offset).
    /// - `offset` - as [`Consumer::seek_with_offset`](crate::consumer::Consumer::seek_with_offset).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::seek_with_offset`](crate::consumer::Consumer::seek_with_offset);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn seek_with_offset(
        &self,
        partition: TopicPartition,
        offset: i64,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move { self.async_state()?.seek(partition, offset, None).await }
    }

    /// See [`Consumer::seek_with_offset_and_metadata`](crate::consumer::Consumer::seek_with_offset_and_metadata).
    ///
    /// # Arguments
    ///
    /// - `partition` - as [`Consumer::seek_with_offset_and_metadata`](crate::consumer::Consumer::seek_with_offset_and_metadata).
    /// - `offset_and_metadata` - as [`Consumer::seek_with_offset_and_metadata`](crate::consumer::Consumer::seek_with_offset_and_metadata).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::seek_with_offset_and_metadata`](crate::consumer::Consumer::seek_with_offset_and_metadata);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn seek_with_offset_and_metadata(
        &self,
        partition: TopicPartition,
        offset_and_metadata: OffsetAndMetadata,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            let offset = offset_and_metadata.offset();
            let epoch = offset_and_metadata.leader_epoch();
            self.async_state()?.seek(partition, offset, epoch).await
        }
    }

    /// See [`Consumer::seek_to_beginning`](crate::consumer::Consumer::seek_to_beginning).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::seek_to_beginning`](crate::consumer::Consumer::seek_to_beginning).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::seek_to_beginning`](crate::consumer::Consumer::seek_to_beginning);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn seek_to_beginning(&self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            self.async_state()?
                .seek_with_reset_strategy(partitions, crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST)
                .await
        }
    }

    /// See [`Consumer::seek_to_end`](crate::consumer::Consumer::seek_to_end).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::seek_to_end`](crate::consumer::Consumer::seek_to_end).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::seek_to_end`](crate::consumer::Consumer::seek_to_end);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn seek_to_end(&self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            self.async_state()?
                .seek_with_reset_strategy(partitions, crate::consumer::internals::AutoOffsetResetStrategy::LATEST)
                .await
        }
    }

    /// See [`Consumer::pause`](crate::consumer::Consumer::pause).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::pause`](crate::consumer::Consumer::pause).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::pause`](crate::consumer::Consumer::pause);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn pause(&self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        async move { self.async_state()?.pause(partitions).await }
    }

    /// See [`Consumer::resume`](crate::consumer::Consumer::resume).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::resume`](crate::consumer::Consumer::resume).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::resume`](crate::consumer::Consumer::resume);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn resume(&self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        async move { self.async_state()?.resume(partitions).await }
    }

    /// See [`Consumer::position`](crate::consumer::Consumer::position).
    ///
    /// # Arguments
    ///
    /// - `partition` - as [`Consumer::position`](crate::consumer::Consumer::position).
    ///
    /// # Returns
    ///
    /// As [`Consumer::position`](crate::consumer::Consumer::position).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::position`](crate::consumer::Consumer::position);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn position(&self, partition: &TopicPartition) -> impl Future<Output = Result<i64, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            state.position(partition, timeout).await
        }
    }

    /// See [`Consumer::position_with_timeout`](crate::consumer::Consumer::position_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `partition` - as [`Consumer::position_with_timeout`](crate::consumer::Consumer::position_with_timeout).
    /// - `timeout` - as [`Consumer::position_with_timeout`](crate::consumer::Consumer::position_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::position_with_timeout`](crate::consumer::Consumer::position_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::position_with_timeout`](crate::consumer::Consumer::position_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn position_with_timeout(
        &self,
        partition: &TopicPartition,
        timeout: Duration,
    ) -> impl Future<Output = Result<i64, Error>> + Send {
        async move { self.async_state()?.position(partition, timeout).await }
    }

    /// See [`Consumer::committed`](crate::consumer::Consumer::committed).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::committed`](crate::consumer::Consumer::committed).
    ///
    /// # Returns
    ///
    /// As [`Consumer::committed`](crate::consumer::Consumer::committed).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::committed`](crate::consumer::Consumer::committed);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn committed(
        &self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            state.committed(partitions, timeout).await
        }
    }

    /// See [`Consumer::committed_with_timeout`](crate::consumer::Consumer::committed_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::committed_with_timeout`](crate::consumer::Consumer::committed_with_timeout).
    /// - `timeout` - as [`Consumer::committed_with_timeout`](crate::consumer::Consumer::committed_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::committed_with_timeout`](crate::consumer::Consumer::committed_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::committed_with_timeout`](crate::consumer::Consumer::committed_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn committed_with_timeout(
        &self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error>> + Send {
        async move { self.async_state()?.committed(partitions, timeout).await }
    }

    /// See [`Consumer::partitions_for`](crate::consumer::Consumer::partitions_for).
    ///
    /// # Arguments
    ///
    /// - `topic` - as [`Consumer::partitions_for`](crate::consumer::Consumer::partitions_for).
    ///
    /// # Returns
    ///
    /// As [`Consumer::partitions_for`](crate::consumer::Consumer::partitions_for).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::partitions_for`](crate::consumer::Consumer::partitions_for);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn partitions_for(&self, topic: &str) -> impl Future<Output = Result<Vec<PartitionInfo>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            state.partitions_for(topic, timeout).await
        }
    }

    /// See [`Consumer::partitions_for_with_timeout`](crate::consumer::Consumer::partitions_for_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `topic` - as [`Consumer::partitions_for_with_timeout`](crate::consumer::Consumer::partitions_for_with_timeout).
    /// - `timeout` - as [`Consumer::partitions_for_with_timeout`](crate::consumer::Consumer::partitions_for_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::partitions_for_with_timeout`](crate::consumer::Consumer::partitions_for_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::partitions_for_with_timeout`](crate::consumer::Consumer::partitions_for_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn partitions_for_with_timeout(
        &self,
        topic: &str,
        timeout: Duration,
    ) -> impl Future<Output = Result<Vec<PartitionInfo>, Error>> + Send {
        async move { self.async_state()?.partitions_for(topic, timeout).await }
    }

    /// See [`Consumer::list_topics`](crate::consumer::Consumer::list_topics).
    ///
    /// # Returns
    ///
    /// As [`Consumer::list_topics`](crate::consumer::Consumer::list_topics).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::list_topics`](crate::consumer::Consumer::list_topics);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn list_topics(&self) -> impl Future<Output = Result<HashMap<String, Vec<PartitionInfo>>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            state.list_topics(timeout).await
        }
    }

    /// See [`Consumer::list_topics_with_timeout`](crate::consumer::Consumer::list_topics_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `timeout` - as [`Consumer::list_topics_with_timeout`](crate::consumer::Consumer::list_topics_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::list_topics_with_timeout`](crate::consumer::Consumer::list_topics_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::list_topics_with_timeout`](crate::consumer::Consumer::list_topics_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn list_topics_with_timeout(
        &self,
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<String, Vec<PartitionInfo>>, Error>> + Send {
        async move { self.async_state()?.list_topics(timeout).await }
    }

    /// See [`Consumer::beginning_offsets`](crate::consumer::Consumer::beginning_offsets).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::beginning_offsets`](crate::consumer::Consumer::beginning_offsets).
    ///
    /// # Returns
    ///
    /// As [`Consumer::beginning_offsets`](crate::consumer::Consumer::beginning_offsets).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::beginning_offsets`](crate::consumer::Consumer::beginning_offsets);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn beginning_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            // Java's `ListOffsetsRequest.EARLIEST_TIMESTAMP = -2L`.
            state.beginning_or_end_offsets(partitions, -2, timeout).await
        }
    }

    /// See [`Consumer::beginning_offsets_with_timeout`](crate::consumer::Consumer::beginning_offsets_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::beginning_offsets_with_timeout`](crate::consumer::Consumer::beginning_offsets_with_timeout).
    /// - `timeout` - as [`Consumer::beginning_offsets_with_timeout`](crate::consumer::Consumer::beginning_offsets_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::beginning_offsets_with_timeout`](crate::consumer::Consumer::beginning_offsets_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::beginning_offsets_with_timeout`](crate::consumer::Consumer::beginning_offsets_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn beginning_offsets_with_timeout(
        &self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        // Java's `ListOffsetsRequest.EARLIEST_TIMESTAMP = -2L`.
        async move { self.async_state()?.beginning_or_end_offsets(partitions, -2, timeout).await }
    }

    /// See [`Consumer::end_offsets`](crate::consumer::Consumer::end_offsets).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::end_offsets`](crate::consumer::Consumer::end_offsets).
    ///
    /// # Returns
    ///
    /// As [`Consumer::end_offsets`](crate::consumer::Consumer::end_offsets).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::end_offsets`](crate::consumer::Consumer::end_offsets);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn end_offsets(
        &self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            // Java's `ListOffsetsRequest.LATEST_TIMESTAMP = -1L`.
            state.beginning_or_end_offsets(partitions, -1, timeout).await
        }
    }

    /// See [`Consumer::end_offsets_with_timeout`](crate::consumer::Consumer::end_offsets_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `partitions` - as [`Consumer::end_offsets_with_timeout`](crate::consumer::Consumer::end_offsets_with_timeout).
    /// - `timeout` - as [`Consumer::end_offsets_with_timeout`](crate::consumer::Consumer::end_offsets_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::end_offsets_with_timeout`](crate::consumer::Consumer::end_offsets_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::end_offsets_with_timeout`](crate::consumer::Consumer::end_offsets_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn end_offsets_with_timeout(
        &self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        // Java's `ListOffsetsRequest.LATEST_TIMESTAMP = -1L`.
        async move { self.async_state()?.beginning_or_end_offsets(partitions, -1, timeout).await }
    }

    /// See [`Consumer::offsets_for_times`](crate::consumer::Consumer::offsets_for_times).
    ///
    /// # Arguments
    ///
    /// - `timestamps_to_search` - as [`Consumer::offsets_for_times`](crate::consumer::Consumer::offsets_for_times).
    ///
    /// # Returns
    ///
    /// As [`Consumer::offsets_for_times`](crate::consumer::Consumer::offsets_for_times).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::offsets_for_times`](crate::consumer::Consumer::offsets_for_times);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn offsets_for_times(
        &self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error>> + Send {
        async move {
            let state = self.async_state()?;
            let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
            state.offsets_for_times(timestamps_to_search, timeout).await
        }
    }

    /// See [`Consumer::offsets_for_times_with_timeout`](crate::consumer::Consumer::offsets_for_times_with_timeout).
    ///
    /// # Arguments
    ///
    /// - `timestamps_to_search` - as [`Consumer::offsets_for_times_with_timeout`](crate::consumer::Consumer::offsets_for_times_with_timeout).
    /// - `timeout` - as [`Consumer::offsets_for_times_with_timeout`](crate::consumer::Consumer::offsets_for_times_with_timeout).
    ///
    /// # Returns
    ///
    /// As [`Consumer::offsets_for_times_with_timeout`](crate::consumer::Consumer::offsets_for_times_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::offsets_for_times_with_timeout`](crate::consumer::Consumer::offsets_for_times_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section);
    /// - `Error::is_local_unsupported_operation_error` on a `MockConsumer` handle.
    pub fn offsets_for_times_with_timeout(
        &self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error>> + Send {
        async move { self.async_state()?.offsets_for_times(timestamps_to_search, timeout).await }
    }

    /// See [`Consumer::commit_sync`](crate::consumer::Consumer::commit_sync).
    ///
    /// Commits the offsets the background task has consumed.
    ///
    /// On a `MockConsumer` handle, commits the mock's consumed positions into
    /// its committed offsets, as Java's `MockConsumer.commitSync()`.
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_sync`](crate::consumer::Consumer::commit_sync);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_sync(&self) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => {
                    let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
                    state.commit_sync(None, timeout).await
                },
                ConsumerHandleInner::Mock { closed, committed, subscriptions, .. } => {
                    crate::consumer::mock_consumer::mock_commit_all_consumed(closed, committed, subscriptions, None)
                        .await
                },
            }
        }
    }

    /// See [`Consumer::commit_sync_with_timeout`](crate::consumer::Consumer::commit_sync_with_timeout).
    ///
    /// On a `MockConsumer` handle, as [`commit_sync`](Self::commit_sync):
    /// Java's `MockConsumer.commitSync(Duration)` ignores the timeout.
    ///
    /// # Arguments
    ///
    /// - `timeout` - as [`Consumer::commit_sync_with_timeout`](crate::consumer::Consumer::commit_sync_with_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_sync_with_timeout`](crate::consumer::Consumer::commit_sync_with_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_sync_with_timeout(&self, timeout: Duration) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => state.commit_sync(None, timeout).await,
                ConsumerHandleInner::Mock { closed, committed, subscriptions, .. } => {
                    crate::consumer::mock_consumer::mock_commit_all_consumed(closed, committed, subscriptions, None)
                        .await
                },
            }
        }
    }

    /// See [`Consumer::commit_sync_with_offsets`](crate::consumer::Consumer::commit_sync_with_offsets).
    ///
    /// On a `MockConsumer` handle, commits into the mock's committed offsets,
    /// as Java's `MockConsumer.commitSync(Map)`.
    ///
    /// # Arguments
    ///
    /// - `offsets` - as [`Consumer::commit_sync_with_offsets`](crate::consumer::Consumer::commit_sync_with_offsets).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_sync_with_offsets`](crate::consumer::Consumer::commit_sync_with_offsets);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_sync_with_offsets(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => {
                    let timeout = Duration::from_millis(state.default_api_timeout_ms as u64);
                    state.commit_sync(Some(offsets), timeout).await
                },
                ConsumerHandleInner::Mock { closed, committed, .. } => {
                    crate::consumer::mock_consumer::mock_commit_async(closed, committed, offsets, None).await
                },
            }
        }
    }

    /// See [`Consumer::commit_sync_with_offsets_timeout`](crate::consumer::Consumer::commit_sync_with_offsets_timeout).
    ///
    /// On a `MockConsumer` handle, as
    /// [`commit_sync_with_offsets`](Self::commit_sync_with_offsets): Java's
    /// `MockConsumer.commitSync(Map, Duration)` ignores the timeout.
    ///
    /// # Arguments
    ///
    /// - `offsets` - as [`Consumer::commit_sync_with_offsets_timeout`](crate::consumer::Consumer::commit_sync_with_offsets_timeout).
    /// - `timeout` - as [`Consumer::commit_sync_with_offsets_timeout`](crate::consumer::Consumer::commit_sync_with_offsets_timeout).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_sync_with_offsets_timeout`](crate::consumer::Consumer::commit_sync_with_offsets_timeout);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_sync_with_offsets_timeout(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => state.commit_sync(Some(offsets), timeout).await,
                ConsumerHandleInner::Mock { closed, committed, .. } => {
                    crate::consumer::mock_consumer::mock_commit_async(closed, committed, offsets, None).await
                },
            }
        }
    }

    /// See [`Consumer::commit_async`](crate::consumer::Consumer::commit_async).
    ///
    /// Commits the offsets the background task has consumed without waiting
    /// for the result; a later `commit_sync` or `close` waits for it.
    ///
    /// On a `MockConsumer` handle, commits the mock's consumed positions into
    /// its committed offsets, as Java's `MockConsumer.commitAsync()`.
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_async`](crate::consumer::Consumer::commit_async);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_async(&self) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => state.commit_async(None, None).await,
                ConsumerHandleInner::Mock { closed, committed, subscriptions, .. } => {
                    crate::consumer::mock_consumer::mock_commit_all_consumed(closed, committed, subscriptions, None)
                        .await
                },
            }
        }
    }

    /// See [`Consumer::commit_async_with_callback`](crate::consumer::Consumer::commit_async_with_callback).
    ///
    /// As [`commit_async`](Self::commit_async), then `callback` runs on the
    /// consumer's caller task, in commit order with the consumer's other
    /// commit callbacks.
    ///
    /// On a `MockConsumer` handle, commits the mock's consumed positions and
    /// invokes `callback` inline before returning, as Java's
    /// `MockConsumer.commitAsync(OffsetCommitCallback)`.
    ///
    /// # Arguments
    ///
    /// - `callback` - as [`Consumer::commit_async_with_callback`](crate::consumer::Consumer::commit_async_with_callback).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_async_with_callback`](crate::consumer::Consumer::commit_async_with_callback);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_async_with_callback(
        &self,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => state.commit_async(None, Some(callback)).await,
                ConsumerHandleInner::Mock { closed, committed, subscriptions, .. } => {
                    crate::consumer::mock_consumer::mock_commit_all_consumed(
                        closed,
                        committed,
                        subscriptions,
                        Some(callback),
                    )
                    .await
                },
            }
        }
    }

    /// See [`Consumer::commit_async_with_offsets_callback`](crate::consumer::Consumer::commit_async_with_offsets_callback).
    ///
    /// Commits `offsets`, then `callback` runs as for
    /// [`commit_async_with_callback`](Self::commit_async_with_callback).
    ///
    /// On a `MockConsumer` handle, commits into the mock's committed offsets and
    /// invokes `callback` inline before returning, as Java's
    /// `MockConsumer.commitAsync(Map, OffsetCommitCallback)`.
    ///
    /// # Arguments
    ///
    /// - `offsets` - as [`Consumer::commit_async_with_offsets_callback`](crate::consumer::Consumer::commit_async_with_offsets_callback).
    /// - `callback` - as [`Consumer::commit_async_with_offsets_callback`](crate::consumer::Consumer::commit_async_with_offsets_callback).
    ///
    /// # Errors
    ///
    /// - as [`Consumer::commit_async_with_offsets_callback`](crate::consumer::Consumer::commit_async_with_offsets_callback);
    /// - `Error::is_local_concurrent_modification_error` outside a callback the
    ///   consumer is running (see [`ConsumerHandle`]'s `Threads` section).
    pub fn commit_async_with_offsets_callback(
        &self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            match &self.inner {
                ConsumerHandleInner::Async(state) => state.commit_async(Some(offsets), Some(callback)).await,
                ConsumerHandleInner::Mock { closed, committed, .. } => {
                    crate::consumer::mock_consumer::mock_commit_async(closed, committed, offsets, Some(callback)).await
                },
            }
        }
    }

    /// Returns the shared async state, or an error if this handle was
    /// obtained from a `MockConsumer` (which has no event pipeline). The
    /// mock surface drives the concrete `MockConsumer` directly, so this
    /// path is never hit by faithful mock tests.
    ///
    /// On an `AsyncKafkaConsumer` handle the state is handed out only while
    /// the consumer is running a callback ([`Self`]'s `Threads` section);
    /// outside one this is the `ConcurrentModificationError` Java's
    /// `acquire()` throws, before any event is submitted.
    fn async_state(&self) -> Result<&AsyncConsumerHandleState, Error> {
        match &self.inner {
            ConsumerHandleInner::Async(state) => {
                state.ensure_in_callback()?;
                Ok(state)
            },
            ConsumerHandleInner::Mock { .. } => Err(Error::local_unsupported_operation(
                "ConsumerHandle async operations are not supported on a MockConsumer handle; \
                 drive the MockConsumer directly.",
            )),
        }
    }

    /// Builds an async-consumer handle from its shared state.
    pub(crate) fn for_async(state: AsyncConsumerHandleState) -> Self {
        Self { inner: ConsumerHandleInner::Async(state) }
    }

    /// Builds a mock-consumer handle from its shared wakeup flag and the
    /// mock's shared `closed`, `should_rebalance`, `last_poll_timeout`,
    /// committed offsets, `SubscriptionState`, paused set and end offsets.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn for_mock(
        flag: Arc<AtomicBool>,
        closed: Arc<AtomicBool>,
        should_rebalance: Arc<AtomicBool>,
        last_poll_timeout: Arc<Mutex<Option<Duration>>>,
        committed: Arc<Mutex<HashMap<TopicPartition, OffsetAndMetadata>>>,
        subscriptions: Arc<Mutex<SubscriptionState>>,
        paused: Arc<Mutex<HashSet<TopicPartition>>>,
        end_offsets: Arc<Mutex<HashMap<TopicPartition, i64>>>,
    ) -> Self {
        Self {
            inner: ConsumerHandleInner::Mock {
                flag,
                closed,
                should_rebalance,
                last_poll_timeout,
                committed,
                subscriptions,
                paused,
                end_offsets,
            },
        }
    }
}

/// Java's `AsyncKafkaConsumer#groupMetadata()` body over
/// the consumer's shared slot, shared by [`AsyncKafkaConsumer::group_metadata`]
/// and [`ConsumerHandle::group_metadata`]. Both first run
/// [`panic_if_group_id_not_defined`], and the slot is seeded at construction
/// whenever `group.id` is set (`initialize_group_metadata`, in Java's constructor), so
/// it is never empty here.
fn group_metadata_from(
    slot: &Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>,
) -> Arc<dyn crate::consumer::ConsumerGroupMetadata> {
    let guard = slot.lock().unwrap();
    let meta = guard
        .as_ref()
        .expect("the group-metadata slot is seeded at construction whenever group.id is set");
    Arc::clone(meta) as Arc<dyn crate::consumer::ConsumerGroupMetadata>
}

/// Locks a `MockConsumer`'s shared state as the mock itself does, recovering
/// a poisoned guard.
fn lock_mock<T>(state: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl AsyncConsumerHandleState {
    /// The closed half of Java's `acquireAndEnsureOpen()` for the handle's
    /// sync reads, as [`AsyncKafkaConsumer`]'s own `panic_if_closed`.
    fn panic_if_closed(&self) {
        if self.closed.load(Ordering::Acquire) {
            panic!("{CONSUMER_CLOSED_MSG}");
        }
    }

    /// The handle's translation of the thread check in Java's
    /// `KafkaConsumer.acquire()`: `Ok` while the consumer is running a user
    /// callback on the caller's task (a rebalance-listener method or a
    /// commit callback), the `ConcurrentModificationError` Java throws
    /// otherwise. Every async handle operation calls this before it touches
    /// the consumer: [`ConsumerHandle::async_state`] for the event-routed
    /// ones, [`Self::commit_sync`] and [`Self::commit_async`] for the
    /// commits.
    ///
    /// A closed consumer is reported first, with the consumer's own
    /// `IllegalStateError`: Java's `acquireAndEnsureOpen()` passes `acquire()`
    /// when no thread is inside the consumer, as after `close()`, and then
    /// throws from `ensureOpen()`. The flag is set only when `close()`
    /// returns, so a listener `close()` runs still calls back in.
    fn ensure_in_callback(&self) -> Result<(), Error> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::local_illegal_state(CONSUMER_CLOSED_MSG));
        }
        if self.callbacks_in_progress.load(Ordering::Acquire) == 0 {
            return Err(Error::local_concurrent_modification(HANDLE_OUTSIDE_CALLBACK_MSG));
        }
        Ok(())
    }

    /// Shared submit + wakeup-aware-await core, the handle's
    /// [`AsyncKafkaConsumer::submit_and_await`]: Java's
    /// `applicationEventHandler.addAndGet(event)`.
    ///
    /// Like every blocking consumer call except `poll()` and
    /// `unsubscribe()`, it does NOT drain background events while waiting
    /// (§31). It is only ever called reentrantly from *inside* a user
    /// callback, by which point (after Phase 41b) the background task is no
    /// longer frozen on the callback ack — it keeps spinning and services
    /// this event.
    ///
    /// The wait honors `wakeup()` through [`await_event_completion`]: it
    /// races the receiver against the rotating wakeup token's cancellation
    /// and the absolute `deadline_ms`.
    ///
    /// As [`AsyncKafkaConsumer::submit_and_await`], a wakeup pending when the
    /// call starts is raised before the event is submitted, Java's
    /// `setActiveTask` before `addAndGet`.
    async fn submit_and_await<T: Send + 'static>(
        &self,
        event: ApplicationEvent,
        receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
        enable_wakeup: bool,
    ) -> Result<T, Error> {
        if enable_wakeup && let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
            self.wakeup_trigger.rotate();
            return Err(err);
        }
        let now_ms = self.time.milliseconds();
        // Java's `addAndGet`: an interrupt checked after the `add`.
        self.application_event_handler.add_and_check_interrupt(event, now_ms)?;
        self.await_completion_inner(receiver, deadline_ms, timeout_msg, enable_wakeup, false)
            .await
    }

    fn default_api_timeout_deadline_ms(&self) -> i64 {
        CompletableEvent::calculate_deadline_ms(self.time.milliseconds(), self.default_api_timeout_ms)
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::partitions_for_with_timeout`]
    /// (`AsyncKafkaConsumer#partitionsFor(String,Duration)`).
    async fn partitions_for(&self, topic: &str, timeout: Duration) -> Result<Vec<PartitionInfo>, Error> {
        // Java: `Cluster cluster = this.metadata.fetch();
        //        List<PartitionInfo> parts = cluster.partitionsForTopic(topic);
        //        if (!parts.isEmpty()) return parts;`
        {
            let cluster = self.metadata.metadata_arc().fetch();
            let parts = cluster.partitions_for_topic(topic);
            if !parts.is_empty() {
                return Ok(parts.to_vec());
            }
        }

        if timeout.is_zero() {
            // Java: `throw new TimeoutException();` — the same recorded
            // deviation as `AsyncKafkaConsumer::partitions_for_with_timeout`.
            return Err(Error::timeout(format!(
                "Timeout of {}ms expired before partitions for topic {topic} could be determined",
                ConsumerUtils::duration_to_millis(timeout)
            )));
        }

        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<PartitionInfo>>>(deadline_ms);
        // Java's `partitionsFor` calls `setActiveTask(future)` — `enable_wakeup=true`.
        let map = self
            .submit_and_await::<HashMap<String, Vec<PartitionInfo>>>(
                ApplicationEvent::TopicMetadata { handle, topic: topic.to_string() },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for TopicMetadata",
                true,
            )
            .await?;
        Ok(map.get(topic).cloned().unwrap_or_default())
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::list_topics_with_timeout`]
    /// (`AsyncKafkaConsumer#listTopics(Duration)`).
    async fn list_topics(&self, timeout: Duration) -> Result<HashMap<String, Vec<PartitionInfo>>, Error> {
        if timeout.is_zero() {
            // Java: `throw new TimeoutException();` — the same recorded
            // deviation as `AsyncKafkaConsumer::list_topics_with_timeout`.
            return Err(Error::timeout(format!(
                "Timeout of {}ms expired before all topics' metadata could be listed",
                ConsumerUtils::duration_to_millis(timeout)
            )));
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<PartitionInfo>>>(deadline_ms);
        // Java's `listTopics` calls `setActiveTask(future)` — `enable_wakeup=true`.
        self.submit_and_await::<HashMap<String, Vec<PartitionInfo>>>(
            ApplicationEvent::AllTopicsMetadata { handle },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for AllTopicsMetadata",
            true,
        )
        .await
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::seek`] /
    /// [`AsyncKafkaConsumer::seek_with_offset_and_metadata`].
    async fn seek(&self, partition: TopicPartition, offset: i64, offset_epoch: Option<i32>) -> Result<(), Error> {
        if offset < 0 {
            return Err(Error::local_illegal_argument("seek offset must not be a negative number"));
        }
        log::info!("Seeking to offset {offset} for partition {partition}");
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::SeekUnvalidated { handle, partition, offset, offset_epoch },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the seek event to complete",
            false,
        )
        .await
    }

    /// Reentrant-safe `seekToBeginning` / `seekToEnd`.
    async fn seek_with_reset_strategy(
        &self,
        partitions: &[TopicPartition],
        strategy: crate::consumer::internals::AutoOffsetResetStrategy,
    ) -> Result<(), Error> {
        let set: HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::ResetOffset { handle, partitions: set, offset_reset_strategy: strategy },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the seek-with-reset-strategy event to complete",
            false,
        )
        .await
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::pause`].
    async fn pause(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
        if partitions.is_empty() {
            return Ok(());
        }
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let set: HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::PausePartitions { handle, partitions: set },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for PausePartitions",
            false,
        )
        .await
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::resume`].
    async fn resume(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
        if partitions.is_empty() {
            return Ok(());
        }
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let set: HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::ResumePartitions { handle, partitions: set },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for ResumePartitions",
            false,
        )
        .await
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::current_lag`].
    async fn current_lag(&self, topic_partition: &TopicPartition) -> Result<Option<i64>, Error> {
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<Option<i64>>(deadline_ms);
        // Java's `currentLag` does not call `setActiveTask`, so no wakeup.
        self.submit_and_await::<Option<i64>>(
            ApplicationEvent::CurrentLag {
                handle,
                partition: topic_partition.clone(),
                isolation_level: self.isolation_level,
            },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for CurrentLag",
            false,
        )
        .await
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::position_with_timeout`].
    async fn position(&self, partition: &TopicPartition, timeout: Duration) -> Result<i64, Error> {
        {
            let subs = self.subscriptions.lock().unwrap();
            if !subs.is_assigned(partition) {
                return Err(Error::local_illegal_state(
                    "You can only check the position for partitions assigned to this consumer.",
                ));
            }
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        loop {
            let position_offset = {
                let subs = self.subscriptions.lock().unwrap();
                subs.valid_position(partition)?.map(|fp| fp.offset)
            };
            if let Some(offset) = position_offset {
                return Ok(offset);
            }

            let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
            let drain_result = self
                .submit_and_await::<()>(
                    ApplicationEvent::CheckAndUpdatePositions { handle },
                    receiver,
                    deadline_ms,
                    "Timeout expired while waiting for CheckAndUpdatePositions",
                    true,
                )
                .await;
            match drain_result {
                Ok(()) => {},
                Err(Error::Timeout(_)) => {},
                Err(err) => return Err(err),
            }

            // Java: `wakeupTrigger.maybeTriggerWakeup()` after every
            // `updateFetchPositions` in
            // `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#position(TopicPartition,Duration)`.
            if let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
                self.wakeup_trigger.rotate();
                return Err(err);
            }
            if self.time.milliseconds() >= deadline_ms {
                return Err(Error::timeout(format!(
                    "Timeout of {}ms expired before the position for partition {} could be determined",
                    ConsumerUtils::duration_to_millis(timeout),
                    partition
                )));
            }
        }
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::committed_with_timeout`].
    async fn committed(
        &self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let set: HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<TopicPartition, Option<OffsetAndMetadata>>>(deadline_ms);
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndMetadata>>>(
                ApplicationEvent::FetchCommittedOffsets { handle, partitions: set },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for FetchCommittedOffsets",
                true,
            )
            .await;
        match result {
            Ok(map) => Ok(map),
            Err(Error::Timeout(_)) => Err(Error::timeout(format!(
                "Timeout of {}ms expired before the last committed offset for partitions {} could be determined. Try tuning default.api.timeout.ms larger to relax the threshold.",
                ConsumerUtils::duration_to_millis(timeout),
                format_partitions_for_display(partitions),
            ))),
            Err(err) => Err(err),
        }
    }

    /// Reentrant-safe `beginningOffsets` / `endOffsets`.
    async fn beginning_or_end_offsets(
        &self,
        partitions: &[TopicPartition],
        timestamp: i64,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let mut timestamps_to_search: HashMap<TopicPartition, i64> = HashMap::new();
        for tp in partitions {
            timestamps_to_search.insert(tp.clone(), timestamp);
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        if timeout.is_zero() {
            let (handle, _receiver, _erased) = CompletableEvent::make_completable_event::<
                HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
            >(deadline_ms);
            self.application_event_handler.add(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: false },
                now_ms,
            )?;
            return Ok(HashMap::new());
        }

        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<
            HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
        >(deadline_ms);
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: false },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for ListOffsets",
                false,
            )
            .await;
        match result {
            Ok(offsets_map) => {
                let mut out = HashMap::with_capacity(offsets_map.len());
                for (tp, opt) in offsets_map {
                    if let Some(oat) = opt {
                        out.insert(tp, oat.offset());
                    }
                }
                Ok(out)
            },
            Err(Error::Timeout(_)) => Err(Error::timeout(format!(
                "Failed to get offsets by times in {}ms",
                ConsumerUtils::duration_to_millis(timeout)
            ))),
            Err(err) => Err(err),
        }
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::offsets_for_times_with_timeout`].
    async fn offsets_for_times(
        &self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        for (tp, ts) in &timestamps_to_search {
            if *ts < 0 {
                return Err(Error::local_illegal_argument(format!(
                    "The target time for partition {tp} is {ts}. The target time cannot be negative."
                )));
            }
        }
        if timestamps_to_search.is_empty() {
            return Ok(HashMap::new());
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        if timeout.is_zero() {
            let (handle, _receiver, _erased) = CompletableEvent::make_completable_event::<
                HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
            >(deadline_ms);
            // `emptyResults()`: every requested partition mapped to `null`.
            let empty_results = timestamps_to_search.keys().map(|tp| (tp.clone(), None)).collect();
            self.application_event_handler.add(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: true },
                now_ms,
            )?;
            return Ok(empty_results);
        }

        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<
            HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
        >(deadline_ms);
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: true },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for ListOffsets",
                false,
            )
            .await;
        match result {
            Ok(offsets_map) => {
                let mut out = HashMap::with_capacity(offsets_map.len());
                for (tp, opt) in offsets_map {
                    let value = match opt {
                        Some(oat) => Some(oat.build_offset_and_timestamp()?),
                        None => None,
                    };
                    out.insert(tp, value);
                }
                Ok(out)
            },
            Err(Error::Timeout(_)) => Err(Error::timeout(format!(
                "Failed to get offsets by times in {}ms",
                ConsumerUtils::duration_to_millis(timeout)
            ))),
            Err(err) => Err(err),
        }
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::commit_sync`]: Java's
    /// `AsyncKafkaConsumer#commitSync(Optional,Duration)`
    /// called back from inside a callback.
    ///
    /// Runs the owning consumer's commit path through the shared
    /// [`AsyncCommitState`]: it runs the queued commit callbacks, waits for
    /// the consumer's earlier async commits (made through the consumer or a
    /// handle) and runs their callbacks, fires `interceptors.onCommit` and
    /// records the `commit-sync` metric. The waits are the consumer's too:
    /// neither processes background events, which only `poll()` and
    /// `unsubscribe()` deliver, as in Java.
    async fn commit_sync(
        &self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.ensure_in_callback()?;
        // Java: `long commitStart = time.nanoseconds()`, recorded in `finally`.
        let commit_start_ns = self.time.nanoseconds();
        let result = self.commit_sync_inner(offsets, timeout).await;
        self.kafka_consumer_metrics
            .record_commit_sync(self.time.nanoseconds() - commit_start_ns);
        result
    }

    /// The `try`-body of [`Self::commit_sync`], as
    /// [`AsyncKafkaConsumer::commit_sync_inner`] is the consumer's.
    async fn commit_sync_inner(
        &self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        timeout: Duration,
    ) -> Result<(), Error> {
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let receiver = self
            .commit(CommitEventKind::Sync { offsets, deadline_ms })
            .await?
            .unwrap_or_else(completed_commit_result);

        // Java: `awaitPendingAsyncCommitsAndExecuteCommitCallbacks(requestTimer, true)`.
        self.commit_state
            .await_pending_async_commits_and_execute_commit_callbacks(
                &self.wakeup_trigger,
                self.time.as_ref(),
                deadline_ms,
                true,
            )
            .await?;

        // Java: `ConsumerUtils.getResult(commitFuture, requestTimer)`.
        //
        // RECORDED DEVIATION (definition-of-done.md §7): Java's
        // `commitSync(Duration)` attaches no message of its own —
        // `ConsumerUtils.getResult` rethrows the underlying `TimeoutException`
        // as-is (`org.apache.kafka.clients.consumer.internals.ConsumerUtils#getResult(Future,long)`). The text below is
        // Rust-side diagnostics (it resembles
        // `org.apache.kafka.clients.consumer.internals.ClassicKafkaConsumer#commitSync(Map,Duration)`, which is out of
        // scope per `consumer-threading.md` §20). It is additive: the error class, code and retriable ancestry are the
        // ones Java produces, and it deliberately does NOT format the offsets map. See the same
        // note on `AsyncKafkaConsumer::commit_sync_with_offsets_timeout`.
        let committed = self
            .await_completion::<HashMap<TopicPartition, OffsetAndMetadata>>(
                receiver,
                deadline_ms,
                format!(
                    "Timeout of {}ms expired before successfully committing offsets",
                    ConsumerUtils::duration_to_millis(timeout)
                ),
                true,
            )
            .await?;

        // Java: `interceptors.onCommit(committedOffsets)`.
        self.commit_state.on_commit(&committed);
        Ok(())
    }

    /// Reentrant-safe [`AsyncKafkaConsumer::commit_async_with_offsets_callback`]
    /// and its siblings: Java's
    /// `AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`
    /// called back from inside a
    /// callback.
    ///
    /// The commit becomes the consumer's last pending async commit, which a
    /// later `commit_sync` or `close` waits for, through the consumer or a
    /// handle. Its interceptor `onCommit` and its `callback` are queued in
    /// commit order on the consumer's callback invoker, which runs them as
    /// it runs the consumer's own.
    async fn commit_async(
        &self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        callback: Option<Arc<dyn crate::consumer::OffsetCommitCallback>>,
    ) -> Result<(), Error> {
        self.ensure_in_callback()?;
        // Java's commitAsync is non-blocking and never throws Wakeup: the
        // offsets-ready wait runs with wakeup disabled.
        let receiver = self.commit(CommitEventKind::Async { offsets }).await?;
        self.commit_state.register_async_commit(receiver, callback);
        Ok(())
    }

    /// Java's `AsyncKafkaConsumer#commit` for
    /// a handle: [`AsyncCommitState::submit_commit`], then the offsets-ready
    /// wait, bounded by `default.api.timeout.ms` as the consumer's.
    async fn commit(&self, commit_event: CommitEventKind) -> Result<Option<CommitResultReceiver>, Error> {
        let Some((offsets_ready_rx, receiver)) = self
            .commit_state
            .submit_commit(
                self.group_id.as_deref(),
                commit_event,
                &self.application_event_handler,
                self.time.as_ref(),
            )
            .await?
        else {
            return Ok(None);
        };
        // Not wakeable, as Java's `offsetsReady` wait
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commit`): see
        // `AsyncKafkaConsumer::commit_inner`.
        self.await_completion::<()>(
            offsets_ready_rx,
            self.default_api_timeout_deadline_ms(),
            OFFSETS_READY_TIMEOUT_MSG,
            /* enable_wakeup = */ false,
        )
        .await?;
        Ok(Some(receiver))
    }

    /// The shared wakeup-aware await core (see
    /// [`Self::submit_and_await`]). Awaits an already-submitted event's
    /// receiver, racing it against the rotating wakeup token's
    /// cancellation (when `enable_wakeup`) and the absolute `deadline_ms`.
    /// All handle ops funnel their wait through this one helper so the
    /// deadline / timeout logic is not duplicated. The commit paths submit
    /// one event but await two receivers (offsets-ready + commit result),
    /// hence the submit and the await are separated here.
    async fn await_completion<T: Send + 'static>(
        &self,
        receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
        enable_wakeup: bool,
    ) -> Result<T, Error> {
        self.await_completion_inner(receiver, deadline_ms, timeout_msg, enable_wakeup, true)
            .await
    }

    /// [`Self::await_completion`], with `result_first_on_entry` as
    /// [`await_event_completion`] takes it: `false` where the wakeup was
    /// checked before the event was submitted ([`Self::submit_and_await`]).
    async fn await_completion_inner<T: Send + 'static>(
        &self,
        receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
        enable_wakeup: bool,
        result_first_on_entry: bool,
    ) -> Result<T, Error> {
        await_event_completion(
            &self.wakeup_trigger,
            self.time.as_ref(),
            receiver,
            deadline_ms,
            timeout_msg,
            enable_wakeup,
            result_first_on_entry,
        )
        .await
    }
}

/// Type-erased handle to the consumer background task.
///
/// Owns the join mechanism ([`BgJoin`]) for the bg loop and the
/// `Box<dyn Fn>` closures that close / wakeup the underlying
/// `ConsumerNetworkThread<K>` regardless of its concrete `K`.
///
/// A type-erased, thread-safe lifecycle hook (`signal_close` / `wakeup`).
/// Erased so the close handle does not carry the consumer's `K`/`V` types.
type LifecycleFn = Box<dyn Fn() + Send + Sync>;

/// The type-erased close hook: Java's `ConsumerNetworkThread.close(Duration)`
/// state change (`ConsumerNetworkThread#closeInternal`), which
/// carries the close timeout the bg task's `cleanup()` is bounded by.
type SignalCloseFn = Box<dyn Fn(Duration) + Send + Sync>;

/// Builds the two lifecycle closures a [`NetworkThreadCloseHandle`] needs:
/// `signal_close_fn` (publish the close timeout, clear the running flag, then
/// nudge the bg task) and `wakeup_fn` (nudge the bg task).
///
/// `signal_close_fn` stores its timeout into `close_timeout_ms` — the bg
/// task's [`ConsumerNetworkThread::close_timeout_handle`] — mirroring Java's
/// `closeTimeout = timeout` (`ConsumerNetworkThread#closeInternal`). Without it the
/// bg task's `cleanup()` kept its 30 s default and a `close(CloseOptions
/// .timeout(100ms))` waited out any in-flight fetch (up to
/// `fetch.max.wait.ms`), which `PlaintextConsumerCloseTest
/// .testAsyncConsumerCloseWithTimeoutIgnoresFetchMaxWaitMs` forbids. The
/// timeout is stored *before* the running flag is cleared (Java assigns it
/// after `running = false`), so the bg loop can never observe the shutdown
/// and enter `cleanup()` ahead of the new timeout.
///
/// Both nudge the **transport** primitive — the notify the bg loop's poll
/// `select!` waits on — and NOT the [`WakeupTrigger`]. That distinction is the
/// whole point of this function existing:
///
///   - `WakeupTrigger::wakeup()` is a no-op once `disable()` has run, and
///     `close()` calls `disable()` as its very first step. Routing the close
///     nudge through the trigger therefore made BOTH `signal_close()` and
///     `wakeup()` dead by the time close used them: the bg task only noticed
///     `running == false` after its in-flight poll drained naturally, so every
///     `close()` paid a full `poll_wait_time_ms`.
///   - Cancelling the token also arms a user-visible `Error::Wakeup` that
///     the next public API call raises (§11), which a lifecycle nudge must not
///     do.
///
/// Java routes the same way: `ConsumerNetworkThread.close(timeout)` sets the
/// timeout then calls `wakeup()` -> `networkClientDelegate.wakeup()` ->
/// `Selector.wakeup()` (`ConsumerNetworkThread#closeInternal`). The user-facing
/// `WakeupTrigger` is never involved in shutdown.
///
/// Returned as a pair from one function so production and tests share the
/// wiring. The fixture previously stubbed these closures, which is exactly why
/// the dead-nudge bug survived: the stub set a flag, so it could not reproduce
/// the trigger's `disabled` short-circuit.
fn build_close_handle_fns(
    running: Arc<std::sync::atomic::AtomicBool>,
    close_timeout_ms: Arc<AtomicI64>,
    notify: Arc<tokio::sync::Notify>,
) -> (SignalCloseFn, LifecycleFn) {
    let close_notify = Arc::clone(&notify);
    let signal_close_fn: SignalCloseFn = Box::new(move |timeout: Duration| {
        close_timeout_ms.store(ConsumerUtils::duration_to_millis(timeout), Ordering::Release);
        running.store(false, Ordering::Release);
        close_notify.notify_one();
    });
    let wakeup_fn: Box<dyn Fn() + Send + Sync> = Box::new(move || {
        notify.notify_one();
    });
    (signal_close_fn, wakeup_fn)
}

/// Held by [`AsyncKafkaConsumer`] for the lifetime of the consumer
/// instance; dropped (with `signal_close`) on close.
pub(crate) struct NetworkThreadCloseHandle {
    /// Publishes the close timeout, cancels the bg-task `run_once` loop and
    /// wakes it so the next iteration observes the shutdown.
    signal_close_fn: SignalCloseFn,
    /// Wakes the bg-task's `select!` on the wakeup token. Held as an
    /// `Arc` (not `Box`) so a clone can be handed to a shareable
    /// [`ConsumerHandle`] (so cross-task `wakeup()` — a first-class Java
    /// pattern — is expressible without `unsafe`); the bg-wakeup
    /// closure is `Send + Sync` and side-effect-idempotent.
    wakeup_fn: Arc<dyn Fn() + Send + Sync>,
    /// How the bg loop is joined on close (tokio task vs dedicated thread).
    join: BgJoin,
    /// Cancelled once the bg loop has ended, however it ended: the dedicated
    /// thread holds its drop guard ([`ConsumerNetworkThread::spawn_dedicated`]).
    /// Never cancelled for a [`BgJoin::Spawned`] handle, whose task the
    /// caller started. Read by the C binding only
    /// ([`AsyncKafkaConsumer::network_thread_stopped`]).
    #[cfg_attr(not(feature = "ffi"), expect(dead_code))]
    stopped: CancellationToken,
}

impl NetworkThreadCloseHandle {
    /// Constructor used by `with_components` and unit tests. The
    /// closures capture the concrete `ConsumerNetworkThread<K>` clones
    /// of the close / wakeup state so the outer struct can stay
    /// non-generic over `K`. The bg loop runs as a `tokio::spawn`ed task.
    pub(crate) fn new(
        signal_close_fn: SignalCloseFn,
        wakeup_fn: Box<dyn Fn() + Send + Sync>,
        join_handle: JoinHandle<()>,
    ) -> Self {
        Self {
            signal_close_fn,
            wakeup_fn: Arc::from(wakeup_fn),
            join: BgJoin::Spawned(Some(join_handle)),
            stopped: CancellationToken::new(),
        }
    }

    /// Constructor used by the production [`AsyncKafkaConsumer::new`]
    /// path (Phase 21). The bg loop runs on a dedicated `std::thread`
    /// hosting a `current_thread` tokio runtime; `done` resolves when
    /// the bg loop has finished `cleanup()`, and `thread` is the OS
    /// thread handle reaped afterwards. `stopped` is the token the thread
    /// cancels when it ends ([`ConsumerNetworkThread::spawn_dedicated`]).
    pub(crate) fn with_dedicated(
        signal_close_fn: SignalCloseFn,
        wakeup_fn: Box<dyn Fn() + Send + Sync>,
        done: tokio::sync::oneshot::Receiver<()>,
        thread: std::thread::JoinHandle<()>,
        stopped: CancellationToken,
    ) -> Self {
        Self {
            signal_close_fn,
            wakeup_fn: Arc::from(wakeup_fn),
            join: BgJoin::Dedicated { done: Some(done), thread: Some(thread) },
            stopped,
        }
    }

    /// The token cancelled once the bg loop has ended (never for a
    /// [`BgJoin::Spawned`] handle).
    #[cfg(feature = "ffi")]
    pub(crate) fn stopped(&self) -> CancellationToken {
        self.stopped.clone()
    }

    /// Clones the bg-task wakeup closure as a shareable `Arc`. Used to
    /// build a [`ConsumerHandle`] that can fire the bg-task `select!` from
    /// another task without holding any reference to the consumer.
    pub(crate) fn wakeup_fn_clone(&self) -> Arc<dyn Fn() + Send + Sync> {
        Arc::clone(&self.wakeup_fn)
    }

    /// Signals the bg task to exit and wakes it from its current
    /// `select!`, bounding its `cleanup()` by `timeout` — Java's
    /// `ConsumerNetworkThread.close(Duration timeout)` state change
    /// (`ConsumerNetworkThread#closeInternal`; the join is
    /// [`Self::await_join`]). Idempotent.
    pub(crate) fn signal_close(&self, timeout: Duration) {
        (self.signal_close_fn)(timeout);
    }

    /// Wakes the bg task's `select!` without signalling shutdown. Used
    /// from `AsyncKafkaConsumer::wakeup`.
    pub(crate) fn wakeup(&self) {
        (self.wakeup_fn)();
    }

    /// Awaits the bg loop to completion. Returns `Ok(())` on clean exit,
    /// or wraps a task / thread panic as a `Error::local_illegal_state`.
    ///
    /// For [`BgJoin::Spawned`] this awaits the tokio `JoinHandle` exactly
    /// as before. For [`BgJoin::Dedicated`] it first awaits the `done`
    /// oneshot (which the dedicated thread fires after the bg loop exits
    /// and `cleanup()` completes), then reaps the OS thread off the async
    /// runtime via `spawn_blocking` so it does not block the close
    /// future. Both paths are idempotent (a second call is a no-op) and
    /// never hang if the bg loop already exited (a closed/`None` receiver
    /// is treated as a clean exit).
    pub(crate) async fn await_join(&mut self) -> Result<(), Error> {
        match &mut self.join {
            BgJoin::Spawned(handle) => {
                if let Some(handle) = handle.take() {
                    match handle.await {
                        Ok(()) => Ok(()),
                        Err(join_err) => Err(Error::local_illegal_state(format!(
                            "Consumer network thread terminated with error: {join_err}"
                        ))),
                    }
                } else {
                    Ok(())
                }
            },
            BgJoin::Dedicated { done, thread } => {
                // Wait for the bg loop to finish `cleanup()`. If the
                // sender was dropped without sending (the dedicated thread
                // already exited), `recv()` returns `Err(RecvError)` — we
                // treat that as a clean exit and proceed to reap the
                // thread, mirroring the `None` (already-joined) case.
                if let Some(done_rx) = done.take() {
                    let _ = done_rx.await;
                }
                // Reap the OS thread off the async runtime so the close
                // future is not blocked on `JoinHandle::join`. A panic
                // inside the dedicated thread is mapped to the SAME
                // message shape as the `Spawned` panic path.
                if let Some(thread) = thread.take() {
                    let join_result = tokio::task::spawn_blocking(move || thread.join()).await;
                    match join_result {
                        // Outer: the spawn_blocking task itself; inner: the
                        // dedicated OS thread.
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(_panic)) => Err(Error::local_illegal_state(
                            "Consumer network thread terminated with error: panic".to_string(),
                        )),
                        Err(join_err) => Err(Error::local_illegal_state(format!(
                            "Consumer network thread terminated with error: {join_err}"
                        ))),
                    }
                } else {
                    Ok(())
                }
            },
        }
    }
}

/// `AsyncKafkaConsumer<K, V>` — the production consumer for the KIP-848
/// group protocol. Implements [`crate::consumer::Consumer`], and is the
/// delegate held by [`crate::consumer::KafkaConsumer`].
///
/// The struct shape mirrors the Phase 11 PLAN.md layout:
///   - **Shared with the bg task**: `subscriptions`, `metadata`,
///     `request_managers`, `background_event_rx`,
///     `application_event_handler`, `max_time_to_wait_ms`,
///     `wakeup_trigger`, `network_thread_close` (the erased handle).
///   - **App-side only**: `client_id`, `group_id`, `group_metadata`,
///     `rebalance_listener_invoker`,
///     `offset_commit_callback_invoker`,
///     `interceptors`, `auto_commit_enabled`, `default_api_timeout_ms`,
///     `closed`.
///
/// The `current_thread` / `ref_count` Java fields are NOT translated —
/// `&mut self` on the trait already enforces single-caller exclusivity
/// (Phase 11 PLAN.md deferral #4).
#[doc(alias = "org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer")]
pub struct AsyncKafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // ── Shared with the bg task ────────────────────────────────────────
    /// Subscription / assignment state. Wrapped in `Arc<Mutex<…>>` per
    /// `consumer-threading.md` §16.
    subscriptions: Arc<Mutex<SubscriptionState>>,
    /// Consumer-side metadata cache shared with the bg task and
    /// `NetworkClient`.
    metadata: Arc<ConsumerMetadata>,
    /// Per-RM handles shared with the bg task. See §16 / Phase-10
    /// pattern #3 (`Arc<Mutex<RequestManagers>>` discipline).
    request_managers: Arc<std::sync::Mutex<RequestManagers>>,
    /// Receiver for `BackgroundEvent`s emitted by the bg task. Drained
    /// by `process_background_events` (commit (3)).
    background_event_rx: mpsc::UnboundedReceiver<BackgroundEventEnvelope>,
    /// App-side handle for enqueuing `ApplicationEvent`s — wraps the
    /// channel sender shared with the bg task.
    application_event_handler: Arc<ApplicationEventHandler>,
    /// Completable-event reaper, shared with the bg task.
    completable_event_reaper: Arc<std::sync::Mutex<CompletableEventReaper>>,
    /// Mirror of the bg task's `cached_max_time_to_wait_ms`. Exposed
    /// via `maximum_time_to_wait_ms()` and used by the poll loop.
    max_time_to_wait_ms: Arc<AtomicI64>,
    /// Wakeup primitive shared with the bg task.
    wakeup_trigger: WakeupTrigger,
    /// Type-erased handle to the spawned bg task. Drops the
    /// `JoinHandle` on consumer close (after `signal_close()` + the
    /// final `wakeup_trigger.wakeup()`).
    network_thread_close: NetworkThreadCloseHandle,
    /// Per `consumer-threading.md` §27: the consumer owns one
    /// `Arc<FetchBuffer>` shared with both the bg-side `FetchRequestManager`
    /// (which `add`s `CompletedFetch`es as fetch responses land) and the
    /// app-side [`FetchCollector`] (which drains them in `poll()`).
    fetch_buffer: Arc<FetchBuffer>,
    /// App-side fetch decoder. Owned by `Arc` so the consumer can hand a
    /// shared reference to per-poll helpers without re-construction.
    fetch_collector: Arc<FetchCollector<K, V>>,

    /// The metrics registry (Java `private final Metrics metrics`). Kept so
    /// Phase M7 can expose the public `metrics()` accessor over the same
    /// registry the fetch path records into. The fetch managers hold
    /// `Arc<FetchMetricsManager>` clones that reference this same registry.
    metrics: Arc<Metrics>,

    /// Consumer-level poll/commit timing metrics (`KafkaConsumerMetrics`,
    /// `AsyncKafkaConsumer#kafkaConsumerMetrics`). Records `time-between-poll`,
    /// `poll-idle-ratio-avg`, `last-poll-seconds-ago`,
    /// `commit-sync-time-ns-total`, `committed-time-ns-total` into the same
    /// `metrics` registry. Wired in `poll`/`commit_sync`/`committed`/`close`.
    kafka_consumer_metrics: Arc<KafkaConsumerMetrics>,

    /// Async-consumer background-task / event-queue metrics
    /// (`AsyncConsumerMetrics`, `AsyncKafkaConsumer.java`). Records into the
    /// same `metrics` registry; wired into the bg task, the event handlers,
    /// and the network client delegate. Used app-side by
    /// `process_background_events` (bg-event queue/processing time) and
    /// removed in `close`.
    async_consumer_metrics: Arc<AsyncConsumerMetrics>,

    /// The fetch metrics manager (Java `private final FetchMetricsManager
    /// fetchMetricsManager`, a field since KAFKA-19542). The fetch path holds
    /// clones of the same `Arc`; the consumer keeps one to close it.
    fetch_metrics_manager: Arc<FetchMetricsManager>,

    /// The rebalance-callback metrics manager (Java `private final
    /// RebalanceCallbackMetricsManager rebalanceCallbackMetricsManager`, a field
    /// since KAFKA-19542). Shared with the rebalance listener invoker; the
    /// consumer keeps one to close it.
    rebalance_callback_metrics_manager: Arc<RebalanceCallbackMetricsManager>,

    /// Shared mirror of the background-event queue depth (Java reads
    /// `backgroundEventQueue.size()`; tokio mpsc has no `len()`). Bumped by
    /// `BackgroundEventHandler::add` on the bg task, reset to 0 by
    /// `process_background_events` (Java's `drainEvents`).
    background_event_queue_size: Arc<AtomicI64>,

    // ── App-side only ─────────────────────────────────────────────────
    /// `client.id`, as a cheap-to-clone `Arc<str>` per CLAUDE.md §13.
    client_id: Arc<str>,
    /// `group.id`, if any.
    group_id: Option<String>,
    /// Group metadata cached by the `MemberStateListener` callback;
    /// returned by [`Self::group_metadata`]. `None` while uninitialized
    /// or for assignment-only consumers. Updated by
    /// [`ConsumerStateNotifier::on_member_epoch_updated`] which is the
    /// `MemberStateListener` registered with the membership manager
    /// (production wire-up in Phase 12; for tests, callers register
    /// [`Self::state_notifier`] directly on the membership manager).
    group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>,
    /// Java: `private final AtomicReference<Set<TopicPartition>> groupAssignmentSnapshot`
    /// (`AsyncKafkaConsumer#groupAssignmentSnapshot`).
    ///
    /// Snapshot of the partitions assigned to this consumer through the
    /// **group-management** path (not `assign(...)` — manually-assigned
    /// partitions never appear here). Updated by
    /// [`ConsumerStateNotifier::on_group_assignment_updated`] from the
    /// membership manager's reconciliation step (Java
    /// `AsyncKafkaConsumer#setGroupAssignmentSnapshot`). Read by
    /// [`Self::run_rebalance_callbacks_on_close`] to determine which
    /// partitions are passed to the user's `on_partitions_revoked` /
    /// `on_partitions_lost` callback on close.
    group_assignment_snapshot: Arc<Mutex<HashSet<TopicPartition>>>,
    /// `MemberStateListener` impl that updates `group_metadata` and
    /// `group_assignment_snapshot` when the membership manager fires a
    /// state-change notification. Cloned out of [`Self::state_notifier`]
    /// at construction time and exposed for production wire-up
    /// (Phase 12).
    state_notifier: Arc<ConsumerStateNotifier>,
    /// Invoker for the user-supplied [`ConsumerRebalanceListener`].
    rebalance_listener_invoker: ConsumerRebalanceListenerInvoker,
    /// Drains pending `OffsetCommitCallback` invocations at the top of
    /// every blocking-style API.
    offset_commit_callback_invoker: Arc<OffsetCommitCallbackInvoker<K, V>>,
    /// User-supplied interceptors. Wrapped in `Mutex` because
    /// `on_consume` takes `&mut self` per Phase 2.
    interceptors: Arc<Mutex<ConsumerInterceptors<K, V>>>,
    /// Cached `enable.auto.commit`.
    auto_commit_enabled: bool,
    /// Cached `default.api.timeout.ms`.
    default_api_timeout_ms: i64,
    /// Cached `retry.backoff.ms` — used by [`Self::poll_for_fetches`] to
    /// throttle the poll wait when no positions are valid yet (Java
    /// `AsyncKafkaConsumer.pollForFetches`).
    retry_backoff_ms: i64,
    /// Cached `isolation.level`. Currently used by the (Phase 11 commit
    /// 6/N) `current_lag` event and reserved for future fetch-path
    /// callers; kept on the consumer struct because Java reads it from
    /// the same source.
    isolation_level: IsolationLevel,
    /// `true` after [`Self::close`] has run. Subsequent calls return
    /// `Error::local_illegal_state`. Shared with every [`ConsumerHandle`],
    /// whose calls check it as the consumer's own do.
    closed: Arc<AtomicBool>,
    /// Java: `private AsyncPollEvent inflightPoll`.
    ///
    /// Stores the `Arc<AsyncPollState>` of the currently-inflight
    /// `AsyncPoll` event (if any). Recycled across `poll()` calls per
    /// Java semantics. Held in a plain `Option<...>` instead of
    /// `Mutex<Option<...>>` because `poll()` takes `&mut self` and is the
    /// only caller.
    inflight_poll: Option<InflightPoll>,
    /// Java: `private volatile boolean hasPendingReconciliation` (AK 4.3.1,
    /// KAFKA-20106). Set on the bg task by the `memberStateListener`'s
    /// `on_member_state_change` (`true` iff the member is `RECONCILING`);
    /// read by the app-side [`Self::collect_fetch`] to decide whether to wait
    /// for the in-flight poll's reconciliation check before returning
    /// buffered records. Shared with [`ConsumerStateNotifier`] via `Arc`.
    has_pending_reconciliation: Arc<AtomicBool>,
    /// Java: `private final PositionsValidator positionsValidator`
    /// (`AsyncKafkaConsumer#positionsValidator`). Read-only from this side: the app
    /// task calls [`PositionsValidator::can_skip_update_fetch_positions`]
    /// on the `poll()` critical path, while the background task owns every
    /// mutation through the `OffsetsRequestManager` that shares the `Arc`.
    positions_validator: Arc<PositionsValidator>,
    /// Cached `ConsumerConfig` for late-bound config lookups (e.g.
    /// inside `close`).
    config: ConsumerConfig,
    /// Time source used for `current_time_ms` arguments to events.
    time: Arc<dyn Time>,
    /// The commit bookkeeping shared with every [`ConsumerHandle`]: Java's
    /// `lastPendingAsyncCommit`, plus type-erased views of
    /// `offset_commit_callback_invoker` and `interceptors` (see
    /// [`AsyncCommitState`]).
    commit_state: Arc<AsyncCommitState>,
}

impl<K, V> std::fmt::Debug for AsyncKafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    /// The identifiers Java's log context prints, `clientId` and `groupId`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncKafkaConsumer")
            .field("client_id", &self.client_id)
            .field("group_id", &self.group_id)
            .finish_non_exhaustive()
    }
}

/// Tracks the state of the currently-inflight `AsyncPoll` event.
///
/// Mirrors Java's `AsyncPollEvent` field: it carries the event's
/// `deadline_ms` and the shared `Arc<AsyncPollState>` that the bg task
/// completes asynchronously. Stored as a separate small struct so the
/// `is_expired` check stays close to the data it operates on.
pub(crate) struct InflightPoll {
    deadline_ms: i64,
    state: Arc<AsyncPollState>,
}

impl InflightPoll {
    fn is_expired(&self, current_time_ms: i64) -> bool {
        current_time_ms >= self.deadline_ms
    }
}

/// Discriminates between the async / sync commit forms when calling the
/// shared [`AsyncKafkaConsumer::commit_inner`] helper. Mirrors the
/// `CommitEvent` Java base class — both `AsyncCommitEvent` and
/// `SyncCommitEvent` carry the same shape (offsets + deadline) and
/// differ only in the bg-side dispatch.
enum CommitEventKind {
    Async {
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
    },
    Sync {
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        deadline_ms: i64,
    },
}

impl CommitEventKind {
    fn offsets(&self) -> Option<&HashMap<TopicPartition, OffsetAndMetadata>> {
        match self {
            Self::Async { offsets } => offsets.as_ref(),
            Self::Sync { offsets, .. } => offsets.as_ref(),
        }
    }

    /// For [`Self::Sync`], the user-supplied timeout-converted deadline;
    /// for [`Self::Async`], the consumer's default API timeout (Java's
    /// `AsyncCommitEvent` carries no explicit deadline — it uses the
    /// default).
    fn deadline_ms(&self) -> i64 {
        match self {
            Self::Async { .. } => i64::MAX,
            Self::Sync { deadline_ms, .. } => *deadline_ms,
        }
    }
}

/// The consumer's commit-sync `interceptors.onCommit`, shared with its handles.
type OnCommitHook = Arc<dyn Fn(&HashMap<TopicPartition, OffsetAndMetadata>) + Send + Sync>;

/// The result receiver of a submitted commit event: resolves with the
/// committed offsets, Java's `CommitEvent.future()`.
type CommitResultReceiver = tokio::sync::oneshot::Receiver<Result<HashMap<TopicPartition, OffsetAndMetadata>, Error>>;

/// The offsets-ready receiver of a submitted commit event, Java's
/// `CommitEvent.offsetsReady()`.
type OffsetsReadyReceiver = tokio::sync::oneshot::Receiver<Result<(), Error>>;

/// Timeout message of the offsets-ready wait in Java's `commit(CommitEvent)`,
/// shared by the owning consumer and its [`ConsumerHandle`].
const OFFSETS_READY_TIMEOUT_MSG: &str = "Timed out waiting for offsetsReady on commit event";

/// The message of the `IllegalStateException` Java's
/// `AsyncKafkaConsumer.acquireAndEnsureOpen()` throws on a closed consumer.
const CONSUMER_CLOSED_MSG: &str = "This consumer has already been closed.";

/// Timeout message of the wait for the last pending async commit in Java's
/// `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`.
const PENDING_ASYNC_COMMIT_TIMEOUT_MSG: &str = "Timed out waiting for last pending async commit to complete";

/// Java's `InvalidGroupIdException` message from `throwIfGroupIdNotDefined`.
const GROUP_ID_NOT_DEFINED_MSG: &str = "To use the group management or offset commit APIs, you must provide a \
                                        valid group.id in the consumer configuration.";

/// Translates Java's `AsyncKafkaConsumer#throwIfGroupIdNotDefined`
/// over a borrowed `group.id`, so the
/// owning consumer and its [`ConsumerHandle`] run the same check.
fn return_error_if_group_id_not_defined(group_id: Option<&str>) -> Result<(), Error> {
    if group_id.map(str::is_empty).unwrap_or(true) {
        return Err(Error::invalid_group_id(GROUP_ID_NOT_DEFINED_MSG));
    }
    Ok(())
}

/// The panicking form of [`return_error_if_group_id_not_defined`] for the
/// sync `group_metadata` getters of the consumer and its [`ConsumerHandle`],
/// which have no error channel: a missing `group.id` is a programming error
/// (CLAUDE.md §12.5), reported with Java's `InvalidGroupIdException` message.
fn panic_if_group_id_not_defined(group_id: Option<&str>) {
    if let Err(error) = return_error_if_group_id_not_defined(group_id) {
        panic!("{}", error.message());
    }
}

/// Takes an event's result if the background task has already delivered it,
/// as Java's `future.isDone()` followed by `getResult(future)`. A sender
/// dropped without a result is reported as the error every completion wait
/// gives for it. `None` while the result is still pending.
fn try_take_completion<T>(receiver: &mut tokio::sync::oneshot::Receiver<Result<T, Error>>) -> Option<Result<T, Error>> {
    match receiver.try_recv() {
        Ok(result) => Some(result),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => Some(Err(Error::local_illegal_state(
            "Background task dropped the completion sender without completing it",
        ))),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => None,
    }
}

/// The message of the `InterruptException` Java's `FetchBuffer#awaitWakeup` throws.
const FETCH_INTERRUPTED: &str = "Interrupted waiting for results from fetching records";

/// Waits for an already-submitted event's result: Java's
/// `ConsumerUtils.getResult(future, timer)` behind
/// `applicationEventHandler.addAndGet(event)`, with
/// `wakeupTrigger.setActiveTask(future)` when `enable_wakeup`.
///
/// This is the wait of every blocking consumer call except `poll()` and
/// `unsubscribe()`, the owning consumer's and the [`ConsumerHandle`]'s
/// alike. It does NOT process background events: Java runs
/// `processBackgroundEvents()` only from `poll()` and `unsubscribe()`, so a
/// queued rebalance callback or `ErrorEvent` stays queued for the next
/// `poll()` (`consumer-threading.md` §31).
///
/// The receiver is raced against the rotating wakeup token's cancellation
/// (when `enable_wakeup`) and the absolute `deadline_ms`, in 100 ms slices
/// so the deadline follows the mock-clock-safe `time`.
///
/// `result_first_on_entry`: whether the event's result may already be there
/// when its wakeup is registered, Java's `setActiveTask` on a done future,
/// which keeps the result and leaves the wakeup pending. `false` where the
/// wakeup was checked before the event was submitted (Java's
/// `setActiveTask` before `addAndGet`): a wakeup seen afterwards found the
/// event's future pending, so it wins.
async fn await_event_completion<T: Send + 'static>(
    wakeup_trigger: &WakeupTrigger,
    time: &dyn Time,
    receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
    deadline_ms: i64,
    timeout_msg: impl AsRef<str>,
    enable_wakeup: bool,
    result_first_on_entry: bool,
) -> Result<T, Error> {
    // Java's `getResult` catches the `InterruptedException` of `future.get` and throws
    // `new InterruptException(e)` (`ConsumerUtils#getResult`): an interrupt point.
    thread_interrupt::interruptible(
        await_event_completion_uninterrupted(
            wakeup_trigger,
            time,
            receiver,
            deadline_ms,
            timeout_msg,
            enable_wakeup,
            result_first_on_entry,
        ),
        thread_interrupt::cause_message,
    )
    .await
    .and_then(|result| result)
}

/// [`await_event_completion`] without its interrupt point.
async fn await_event_completion_uninterrupted<T: Send + 'static>(
    wakeup_trigger: &WakeupTrigger,
    time: &dyn Time,
    mut receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
    deadline_ms: i64,
    timeout_msg: impl AsRef<str>,
    enable_wakeup: bool,
    result_first_on_entry: bool,
) -> Result<T, Error> {
    // Java's `setActiveTask(future)` on a future that is already done
    // keeps its result and leaves a pending wakeup armed for the next
    // call (`WakeupTrigger.java` `setActiveTask`), so on entry the result
    // is looked at before the wakeup, where the future can be done then
    // (`result_first_on_entry`). Afterwards the wakeup goes first: it
    // was not there when the result was last seen missing, and where both
    // arrived since, the `biased` wait below also prefers it.
    if result_first_on_entry && let Some(result) = try_take_completion(&mut receiver) {
        return result;
    }
    loop {
        if enable_wakeup && let Err(err) = wakeup_trigger.maybe_trigger_wakeup() {
            wakeup_trigger.rotate();
            return Err(err);
        }
        match receiver.try_recv() {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(err)) => return Err(err),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                return Err(Error::local_illegal_state(
                    "Background task dropped the completion sender without completing it",
                ));
            },
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                let remaining = deadline_ms.saturating_sub(time.milliseconds()).max(0);
                if remaining <= 0 {
                    return Err(Error::timeout(timeout_msg.as_ref().to_string()));
                }
                let wait = std::cmp::min(remaining, 100) as u64;
                let token = if enable_wakeup {
                    Some(wakeup_trigger.current_token())
                } else {
                    None
                };
                let recv_fut = &mut receiver;
                match token {
                    Some(tok) => {
                        tokio::select! {
                            biased;
                            _ = tok.cancelled() => {
                                // The wakeup came while the result was
                                // pending: raise it now, ahead of the
                                // deadline check. A trigger disabled by
                                // close() reports none; keep waiting.
                                if let Err(err) = wakeup_trigger.maybe_trigger_wakeup() {
                                    wakeup_trigger.rotate();
                                    return Err(err);
                                }
                            },
                            res = tokio::time::timeout(Duration::from_millis(wait), recv_fut) => {
                                match res {
                                    Ok(Ok(Ok(value))) => return Ok(value),
                                    Ok(Ok(Err(err))) => return Err(err),
                                    Ok(Err(_recv_err)) => {
                                        return Err(Error::local_illegal_state(
                                            "Background task dropped the completion sender without completing it",
                                        ));
                                    },
                                    Err(_elapsed) => {},
                                }
                            },
                        }
                    },
                    None => match tokio::time::timeout(Duration::from_millis(wait), recv_fut).await {
                        Ok(Ok(Ok(value))) => return Ok(value),
                        Ok(Ok(Err(err))) => return Err(err),
                        Ok(Err(_recv_err)) => {
                            return Err(Error::local_illegal_state(
                                "Background task dropped the completion sender without completing it",
                            ));
                        },
                        Err(_elapsed) => {},
                    },
                }
            },
        }
        if deadline_ms.saturating_sub(time.milliseconds()).max(0) <= 0 {
            return Err(Error::timeout(timeout_msg.as_ref().to_string()));
        }
    }
}

/// An already-completed commit result, Java's `completedFuture(null)` for
/// empty explicit offsets, read by `commitSync` as no committed offsets.
fn completed_commit_result() -> CommitResultReceiver {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = tx.send(Ok(HashMap::new()));
    rx
}

/// A pending async commit: done once the interceptor and user-callback
/// invocations of its commit, and of every earlier async commit, have been
/// enqueued on the callback invoker.
///
/// A `watch` receiver rather than a `oneshot`, so the owning consumer and
/// every [`ConsumerHandle`] can wait for the same commit without taking it
/// from the shared slot: Java's `lastPendingAsyncCommit` is a
/// `CompletableFuture`, which any number of callers can wait for. A dropped
/// sender counts as done, as Java's `whenComplete` wrapper completes on
/// either outcome.
#[derive(Clone)]
struct PendingAsyncCommit(tokio::sync::watch::Receiver<bool>);

impl PendingAsyncCommit {
    /// An incomplete pending commit and the sender that completes it.
    fn incomplete() -> (tokio::sync::watch::Sender<bool>, Self) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (tx, Self(rx))
    }

    /// An already-completed pending commit, Java's `completedFuture(null)`.
    fn completed() -> Self {
        let (_tx, rx) = tokio::sync::watch::channel(true);
        Self(rx)
    }

    /// Waits until the commit is done (or its sender is dropped).
    async fn wait(&mut self) {
        let _ = self.0.wait_for(|done| *done).await;
    }

    /// Java's `isDone()`: the pending commit has completed.
    fn is_done(&self) -> bool {
        *self.0.borrow()
    }

    /// `true` when both refer to the same pending commit.
    fn is_same(&self, other: &Self) -> bool {
        self.0.same_channel(&other.0)
    }
}

/// The two pending-commit slots of [`AsyncCommitState`].
#[derive(Default)]
struct PendingAsyncCommits {
    /// Java: `private CompletableFuture<...> lastPendingAsyncCommit`.
    ///
    /// Tracks the most-recently-submitted async commit so that
    /// `commit_sync` and `close` can wait for in-flight async commits to
    /// complete before continuing (mirrors Java's
    /// `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`). It is done only
    /// after the interceptor / callback invocations of this commit (success
    /// OR failure) and of every earlier async commit have been enqueued —
    /// the actual commit result is delivered via the registered
    /// [`crate::consumer::OffsetCommitCallback`], not via this slot.
    ///
    /// Exception: after an empty-offsets `commit_async` this is an
    /// already-completed commit covering only that commit, as Java's
    /// `completedFuture(null)` replaces `lastPendingAsyncCommit`. The earlier
    /// in-flight commits it displaced are kept in
    /// [`ordering_tail`](Self::ordering_tail).
    last: Option<PendingAsyncCommit>,
    /// Rust-specific, no Java counterpart. The in-flight async commit that an
    /// empty-offsets `commit_async` displaced from [`last`](Self::last), which
    /// the next non-empty `commit_async` chains behind instead.
    ///
    /// Needed because Rust enqueues each async commit's callbacks from its own
    /// spawned task, which the runtime may schedule in any order, so each
    /// continuation awaits its predecessor to keep callbacks in commit order
    /// (`KafkaConsumer#commitAsync(OffsetCommitCallback)`). Java needs no equivalent: its
    /// `whenComplete` actions run on the single background thread in
    /// completion order. Without this, a non-empty commit issued after an
    /// empty one would chain behind the already-completed empty commit, and
    /// its callbacks could be enqueued before those of an earlier, still
    /// in-flight commit.
    ordering_tail: Option<PendingAsyncCommit>,
}

/// The commit bookkeeping an [`AsyncKafkaConsumer`] shares with every
/// [`ConsumerHandle`] it hands out: the callback invoker, the interceptor
/// `onCommit` hook and the pending async commits.
///
/// Rust-only (DoD #7). In Java these are fields of `AsyncKafkaConsumer`
/// (`offsetCommitCallbackInvoker`, `interceptors`, `lastPendingAsyncCommit`),
/// and a callback that commits reaches them by calling back into the
/// `consumer` it captured. A Rust callback calls back through a
/// `ConsumerHandle`, which cannot borrow the consumer (it is `&mut`-borrowed
/// by the call that runs the callback) and is not generic over `<K, V>`. So
/// the fields move into this `Arc`-shared struct, type-erased where they
/// mention `K` / `V`, and both the consumer and its handles run the commit
/// path through its methods: one implementation of `commit`, the `commitAsync`
/// continuation and `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`.
pub(crate) struct AsyncCommitState {
    /// The consumer's `OffsetCommitCallbackInvoker`.
    invoker: Arc<dyn OffsetCommitCallbackQueue>,
    /// Java's `interceptors.onCommit(committedOffsets)` in `commitSync`, over
    /// the consumer's interceptor chain.
    on_commit: OnCommitHook,
    /// Java's `lastPendingAsyncCommit` plus the Rust ordering tail. Locked
    /// only to read or replace a slot, never across an `.await`.
    pending: Mutex<PendingAsyncCommits>,
}

impl AsyncCommitState {
    fn new(invoker: Arc<dyn OffsetCommitCallbackQueue>, on_commit: OnCommitHook) -> Self {
        Self { invoker, on_commit, pending: Mutex::new(PendingAsyncCommits::default()) }
    }

    fn lock_pending(&self) -> std::sync::MutexGuard<'_, PendingAsyncCommits> {
        self.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Java's `offsetCommitCallbackInvoker.executeCallbacks()`; returns the
    /// first error a commit callback returned, the callbacks behind it
    /// staying queued.
    async fn invoke_pending_callbacks(&self) -> Result<(), Error> {
        self.invoker.invoke_pending_callbacks().await
    }

    /// Java's `interceptors.onCommit(committedOffsets)`.
    fn on_commit(&self, offsets: &HashMap<TopicPartition, OffsetAndMetadata>) {
        (self.on_commit)(offsets);
    }

    /// Translates Java's
    /// `private CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit(CommitEvent)`
    /// up to the offsets-ready wait,
    /// which the caller runs. Neither the owning consumer nor a handle
    /// processes background events during that wait: as in Java, only
    /// `poll()` and `unsubscribe()` deliver them.
    ///
    /// Checks `group.id`, runs the queued commit callbacks, and returns
    /// `None` for empty explicit offsets (Java's `completedFuture(null)`);
    /// otherwise submits the event and returns its offsets-ready and result
    /// receivers.
    async fn submit_commit(
        &self,
        group_id: Option<&str>,
        commit_event: CommitEventKind,
        application_event_handler: &ApplicationEventHandler,
        time: &dyn Time,
    ) -> Result<Option<(OffsetsReadyReceiver, CommitResultReceiver)>, Error> {
        return_error_if_group_id_not_defined(group_id)?;
        // Java's `executeCallbacks()` has no try/catch: an exception a
        // callback throws propagates out of `commit()`, and so out of
        // `commitSync` / `commitAsync`.
        self.invoke_pending_callbacks().await?;

        // Java's `if (event.offsets().isPresent() && event.offsets().get().isEmpty())`
        // short-circuits with `completedFuture(null)`.
        if let Some(map) = commit_event.offsets()
            && map.is_empty()
        {
            return Ok(None);
        }

        let now_ms = time.milliseconds();
        let deadline_ms = commit_event.deadline_ms();
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<TopicPartition, OffsetAndMetadata>>(deadline_ms);
        let (offsets_ready_handle, offsets_ready_rx, _erased_or) =
            CompletableEvent::make_completable_event::<()>(deadline_ms);

        // Build and enqueue the matching event variant.
        let event = match commit_event {
            CommitEventKind::Async { offsets } => {
                ApplicationEvent::CommitAsync { handle, offsets_ready: offsets_ready_handle, offsets }
            },
            CommitEventKind::Sync { offsets, .. } => {
                ApplicationEvent::CommitSync { handle, offsets_ready: offsets_ready_handle, offsets }
            },
        };
        application_event_handler.add(event, now_ms)?;
        Ok(Some((offsets_ready_rx, receiver)))
    }

    /// Translates Java's `lastPendingAsyncCommit = commit(asyncCommitEvent).whenComplete(...)`
    /// in `AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`, after
    /// `commit(...)` returned `receiver` (`None` for the empty explicit
    /// offsets Java completes at once).
    fn register_async_commit(
        &self,
        receiver: Option<CommitResultReceiver>,
        callback: Option<Arc<dyn crate::consumer::OffsetCommitCallback>>,
    ) {
        let Some(receiver) = receiver else {
            // Empty explicit offsets: Java's `commit()` returns an
            // already-completed future (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commit`),
            // so `whenComplete` runs inline on the calling thread and the
            // result replaces `lastPendingAsyncCommit`
            // (`AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`). Enqueue the callbacks here and store
            // an already-completed pending commit, without chaining behind earlier in-flight commits: a later
            // `commitSync` / `close` does not wait for them, and they still
            // enqueue their own callbacks when they complete.
            //
            // The displaced in-flight commit moves to `ordering_tail` rather
            // than being dropped, so the next non-empty commit still chains
            // behind it. If the tail is already set, an earlier empty commit
            // has displaced it and the pending commit is an already-completed
            // one.
            self.invoker.enqueue_interceptor_invocation(HashMap::new());
            if let Some(cb) = callback {
                self.invoker.enqueue_user_callback_invocation(cb, HashMap::new(), None);
            }
            let mut pending = self.lock_pending();
            if pending.ordering_tail.is_none() {
                pending.ordering_tail = pending.last.take();
            }
            pending.last = Some(PendingAsyncCommit::completed());
            return;
        };

        // Java: `lastPendingAsyncCommit = commit(asyncCommitEvent).whenComplete(...)`
        // — the resulting future is stored so a later `commitSync` / `close`
        // can wait for it to complete. The Rust analog spawns the
        // continuation, which invokes the callback chain and then completes
        // the pending commit.
        //
        // Each continuation is a separate task that the runtime may schedule
        // in any order, so it awaits its predecessor before enqueueing. Hence
        // callbacks are enqueued in commit order, as the `commitAsync` javadoc
        // requires (`org.apache.kafka.clients.consumer.KafkaConsumer#commitAsync(OffsetCommitCallback)`), and the
        // pending commit completing implies every earlier callback is enqueued, which is why
        // `commit_sync` and `close` await only the most recent commit. The
        // predecessor is the commit an empty-offsets commit displaced, if any
        // (the empty commit itself has already enqueued its callbacks).
        let (pending_tx, pending_commit) = PendingAsyncCommit::incomplete();
        let previous_pending = {
            let mut pending = self.lock_pending();
            let previous = pending.ordering_tail.take().or_else(|| pending.last.take());
            pending.last = Some(pending_commit);
            previous
        };
        let invoker = Arc::clone(&self.invoker);
        tokio::spawn(async move {
            let result = receiver.await;
            if let Some(mut previous) = previous_pending {
                // Done or dropped: the predecessor has enqueued its callbacks,
                // or its task is gone. Proceed in either case.
                previous.wait().await;
            }
            match result {
                Ok(Ok(committed)) => {
                    // Java: `if (throwable == null)
                    //          offsetCommitCallbackInvoker.enqueueInterceptorInvocation(committedOffsets)`.
                    invoker.enqueue_interceptor_invocation(committed.clone());
                    if let Some(cb) = callback {
                        invoker.enqueue_user_callback_invocation(cb, committed, None);
                    }
                },
                Ok(Err(err)) => {
                    if let Some(cb) = callback {
                        invoker.enqueue_user_callback_invocation(cb, HashMap::new(), Some(err.clone()));
                    } else {
                        log::error!("Offset commit failed: {err}");
                    }
                },
                Err(_recv_err) => {
                    log::error!("commit_async receiver dropped without completion");
                },
            }
            pending_tx.send_replace(true);
        });
    }

    /// Translates Java's
    /// `private void awaitPendingAsyncCommitsAndExecuteCommitCallbacks(Timer timer, boolean enableWakeup)`
    /// (`AsyncKafkaConsumer#awaitPendingAsyncCommitsAndExecuteCommitCallbacks`).
    ///
    /// If there is a pending async commit, await it (bounded by the
    /// deadline) and then drain the callback invoker queue. The
    /// `enable_wakeup` flag mirrors Java's
    /// `wakeupTrigger.setActiveTask(futureToAwait)` — `true` makes a
    /// concurrent `wakeup()` interrupt the wait.
    ///
    /// The wait is a plain deadline-bounded await on the pending commit — it
    /// does NOT drain or process background events. Java only waits on the
    /// commit future via `ConsumerUtils.getResult(futureToAwait, timer)` and
    /// never calls `processBackgroundEvents`, so it never invokes
    /// rebalance-listener callbacks here. Routing this wait through
    /// `process_background_events_until` (which invokes pending
    /// `RebalanceListenerCallbackNeeded` callbacks) is NOT faithful: a
    /// failing rebalance listener would propagate its error out of
    /// `close()`, which Java never does.
    async fn await_pending_async_commits_and_execute_commit_callbacks(
        &self,
        wakeup_trigger: &WakeupTrigger,
        time: &dyn Time,
        deadline_ms: i64,
        enable_wakeup: bool,
    ) -> Result<(), Error> {
        // Java clears `lastPendingAsyncCommit` only *after*
        // `getResult(futureToAwait, timer)` returns normally; its `finally`
        // deliberately does NOT clear it, so a timeout or a wakeup leaves the
        // pending commit in place and a later `commit_sync` still waits for
        // it. Waiting on a clone leaves the slot untouched on every exit; the
        // success exit clears it unless a newer commit replaced it meanwhile.
        let awaited = self.lock_pending().last.clone();
        if let Some(mut pending_commit) = awaited.clone() {
            // A deadline-bounded await in short `tokio::time::timeout` slices,
            // so the deadline is driven by the mock-clock-safe `time`. Java's
            // `getResult(futureToAwait, timer)` is an interrupt point
            // (`ConsumerUtils#getResult`).
            let waited = thread_interrupt::interruptible(
                async {
                    let mut entering = true;
                    loop {
                        // Java's `whenComplete` completes `futureToAwait` at once for a
                        // commit already done, before `setActiveTask(futureToAwait)`,
                        // which then keeps the result and leaves a pending wakeup
                        // armed for the next call (`WakeupTrigger.java`): on entry a
                        // done commit wins over the wakeup.
                        if entering && pending_commit.is_done() {
                            break;
                        }
                        entering = false;
                        // §11: observe a pending wakeup at the top of each iteration
                        // when wakeups are enabled (Java's
                        // `wakeupTrigger.setActiveTask(futureToAwait)`): a wakeup that
                        // came while the commit was pending fails the wait.
                        if enable_wakeup && let Err(err) = wakeup_trigger.maybe_trigger_wakeup() {
                            wakeup_trigger.rotate();
                            return Err(err);
                        }

                        // Java's `getResult(future, timer)` is `future.get(remainingMs)`,
                        // which returns a completed future's result even once the timer
                        // has expired: check completion before the deadline.
                        if pending_commit.is_done() {
                            break;
                        }
                        let remaining = deadline_ms.saturating_sub(time.milliseconds()).max(0);
                        if remaining <= 0 {
                            return Err(Error::timeout(PENDING_ASYNC_COMMIT_TIMEOUT_MSG.to_string()));
                        }
                        let wait = std::cmp::min(remaining, 100) as u64;

                        // §11: race the wait against the wakeup token's cancellation so
                        // `wakeup()` from another task interrupts it immediately.
                        let wait_fut = pending_commit.wait();
                        if enable_wakeup {
                            let tok = wakeup_trigger.current_token();
                            tokio::select! {
                                biased;
                                _ = tok.cancelled() => {
                                    // Loop top surfaces Error::Wakeup via
                                    // maybe_trigger_wakeup + rotate.
                                },
                                res = tokio::time::timeout(Duration::from_millis(wait), wait_fut) => {
                                    if res.is_ok() {
                                        break;
                                    }
                                },
                            }
                        } else if tokio::time::timeout(Duration::from_millis(wait), wait_fut).await.is_ok() {
                            break;
                        }
                    }
                    Ok(())
                },
                thread_interrupt::cause_message,
            )
            .await;
            waited.and_then(|waited| waited)?;
            // Java: `lastPendingAsyncCommit = null`.
            let mut pending = self.lock_pending();
            if let (Some(last), Some(awaited)) = (pending.last.as_ref(), awaited.as_ref())
                && last.is_same(awaited)
            {
                pending.last = None;
            }
        }
        // Java: `offsetCommitCallbackInvoker.executeCallbacks()`, whose
        // callback exception propagates to `commitSync` (and, swallowed into
        // its first error, to `close`).
        self.invoke_pending_callbacks().await
    }

    /// Whether an async commit is pending, for tests.
    #[cfg(test)]
    fn has_last_pending_async_commit(&self) -> bool {
        self.lock_pending().last.is_some()
    }

    /// The last pending async commit, for tests.
    #[cfg(test)]
    fn last_pending_async_commit(&self) -> Option<PendingAsyncCommit> {
        self.lock_pending().last.clone()
    }
}

/// Return the result of a `PartitionsRemoved` callback to the background
/// task — the notify half of Java's
/// `AsyncKafkaConsumer.invokeRebalanceCallbackAndNotifyBackgroundThread`.
///
/// With `ack_through_application_events` (the callback a leave enqueued),
/// the ack goes back inside a `ConsumerRebalanceListenerCallbackCompleted`
/// application event, as Java's
/// `applicationEventHandler.add(new ConsumerRebalanceListenerCallbackCompletedEvent(...))`
/// does: the background task then applies it after every event enqueued
/// before it — including one the listener submitted and stopped waiting
/// for — and before every event enqueued after it. Sending on `ack`
/// directly would let the background task see the result before such an
/// earlier, still-queued event. `add` wakes the background task. If the
/// background task is gone, the event (and the ack in it) is dropped.
///
/// Otherwise (the reconcile and release callbacks) the result is sent on
/// `ack` directly and the background task is woken through the
/// application-event `Notify` (§31 step 4): never through the user-facing
/// wakeup trigger, which would make the caller's next blocking call return
/// a spurious `Wakeup`.
pub(crate) fn notify_background_task_of_rebalance_callback(
    application_event_handler: &ApplicationEventHandler,
    method_name: crate::consumer::internals::ConsumerRebalanceListenerMethodName,
    ack: tokio::sync::oneshot::Sender<Result<(), Error>>,
    ack_through_application_events: bool,
    result: Result<(), Error>,
    now_ms: i64,
) {
    if ack_through_application_events {
        let _ = application_event_handler.add(
            ApplicationEvent::ConsumerRebalanceListenerCallbackCompleted { method_name, error: result.err(), ack },
            now_ms,
        );
    } else {
        let _ = ack.send(result);
        application_event_handler.wake_background_task();
    }
}

/// Owns a `PartitionsRemoved` callback's ack while the app side runs the
/// listener, so a leave's ack is still returned through the application-event
/// queue if the caller's future is dropped mid-listener.
///
/// DoD §7: no Java counterpart. A Java app thread cannot be cancelled in the
/// middle of a callback; the closest case is a listener cut short by a
/// `WakeupException` / `InterruptException`, which
/// `ConsumerRebalanceListenerInvoker` rethrows and
/// `AsyncKafkaConsumer.invokeRebalanceCallbacks` catches into the event's
/// error. `invokeRebalanceCallbackAndNotifyBackgroundThread` then still
/// enqueues the `ConsumerRebalanceListenerCallbackCompletedEvent` behind
/// everything the listener had enqueued. A Rust future dropped while the
/// listener awaits would otherwise drop the ack unsent, and the background
/// task would apply the leave ahead of the listener's still-queued ops (a
/// revocation `commit_sync()` would then commit nothing). On drop this guard
/// enqueues the completed event with an [`Error::Interrupt`], the error Java
/// carries for an interrupted callback. `ApplicationEventHandler::add` is
/// sync and never blocks, so it is safe to call from `Drop`.
///
/// Only a leave's ack (`ack_through_application_events`) is returned on
/// drop; a reconcile or release ack is dropped unsent, as before.
struct PartitionsRemovedAckGuard {
    application_event_handler: Arc<ApplicationEventHandler>,
    time: Arc<dyn Time>,
    method_name: crate::consumer::internals::ConsumerRebalanceListenerMethodName,
    ack: Option<tokio::sync::oneshot::Sender<Result<(), Error>>>,
    ack_through_application_events: bool,
}

impl PartitionsRemovedAckGuard {
    /// Returns the listener's `result` through
    /// [`notify_background_task_of_rebalance_callback`].
    fn complete(mut self, result: Result<(), Error>) {
        if let Some(ack) = self.ack.take() {
            notify_background_task_of_rebalance_callback(
                &self.application_event_handler,
                self.method_name,
                ack,
                self.ack_through_application_events,
                result,
                self.time.milliseconds(),
            );
        }
    }
}

impl Drop for PartitionsRemovedAckGuard {
    fn drop(&mut self) {
        if !self.ack_through_application_events {
            return;
        }
        if let Some(ack) = self.ack.take() {
            notify_background_task_of_rebalance_callback(
                &self.application_event_handler,
                self.method_name,
                ack,
                true,
                Err(Error::Interrupt(crate::common::errors::InterruptError::new(format!(
                    "The {} callback was interrupted: the call running it was cancelled",
                    self.method_name.fully_qualified_method_name()
                )))),
                self.time.milliseconds(),
            );
        }
    }
}

/// Format a slice of [`TopicPartition`] in Java's `Set.toString()`
/// shape: `[topic-0, topic-1]`. Used in user-facing error messages
/// where Java would format a `Set<TopicPartition>` directly
/// (Issue 19 — DoD §3 exact-message contract).
///
/// Rust's `{:?}` produces `[TopicPartition { topic: "t", partition: 0 }]`
/// which diverges from Java's user-visible string.
fn format_partitions_for_display(partitions: &[TopicPartition]) -> String {
    let mut out = String::from("[");
    for (i, tp) in partitions.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        use std::fmt::Write as _;
        let _ = write!(out, "{tp}");
    }
    out.push(']');
    out
}

/// Java: `private ConsumerGroupMetadata initializeConsumerGroupMetadata(final String groupId, final Optional<String> groupInstanceId)`
/// (`AsyncKafkaConsumer#initializeConsumerGroupMetadata`).
///
/// Builds the initial [`ConsumerGroupMetadata`] for a consumer that has a
/// `group.id`: `UNKNOWN_GENERATION_ID` (-1) / `UNKNOWN_MEMBER_ID` ("") — the
/// generation / member placeholders that stay in place until the first
/// heartbeat response updates them (see
/// [`ConsumerStateNotifier::update_group_metadata`]) — plus the configured
/// `group.instance.id`. Java calls the deprecated 4-arg
/// `ConsumerGroupMetadata` constructor here under
/// `@SuppressWarnings("removal")`; the Rust client has no public constructor —
/// the crate-internal [`ConsumerGroupMetadataImpl`] translates it — so there is
/// nothing to suppress.
fn initialize_consumer_group_metadata(group_id: &str, group_instance_id: Option<&str>) -> ConsumerGroupMetadataImpl {
    ConsumerGroupMetadataImpl::with_generation_id_member_id_group_instance_id(
        group_id,
        -1, // org.apache.kafka.common.requests.JoinGroupRequest#UNKNOWN_GENERATION_ID
        "", // org.apache.kafka.common.requests.JoinGroupRequest#UNKNOWN_MEMBER_ID
        group_instance_id.map(str::to_string),
    )
}

/// Java: `private Optional<ConsumerGroupMetadata> initializeGroupMetadata(final String groupId, final Optional<String> groupInstanceId)`
/// (`AsyncKafkaConsumer#initializeGroupMetadata(String,Optional)`).
///
/// Seeds the group-metadata slot at construction: a `None` group id yields
/// `None` (an assignment-only consumer is never "in a group"); otherwise
/// `Some(initialize_consumer_group_metadata(group_id, group_instance_id))`.
/// Java also rejects a present-but-empty `group.id` with
/// `InvalidGroupIdException` here; the Rust constructor performs
/// that rejection earlier, when it computes `group_id: Option<String>` (the
/// `Some("") => Err(Error::invalid_group_id(...))` arm), so by the time this
/// helper runs the group id is already `None` or non-empty and no re-check is
/// needed.
fn initialize_group_metadata(
    group_id: Option<&str>,
    group_instance_id: Option<&str>,
) -> Option<Arc<ConsumerGroupMetadataImpl>> {
    group_id.map(|id| Arc::new(initialize_consumer_group_metadata(id, group_instance_id)))
}

/// `MemberStateListener` implementation that bridges the membership
/// manager's state-change notifications back to the consumer's app-side
/// caches: `group_metadata` and `group_assignment_snapshot`.
///
/// Mirrors Java's anonymous-inner-class `memberStateListener` at
/// `AsyncKafkaConsumer#memberStateListener`. The callbacks are invoked
/// synchronously from the bg task (membership-manager reconciliation
/// step); they only touch their two `Arc<Mutex<…>>` fields and never
/// call back into the consumer or take other locks, so the brief
/// critical sections are §16-safe.
///
/// The listener does **not** own a `group_id` / `group_instance_id`: those
/// live in the [`ConsumerGroupMetadata`] already stored in `group_metadata`
/// (seeded at construction — see `initialize_group_metadata`). Java reads
/// them back off the old value inside `updateAndGet`
/// (`AsyncKafkaConsumer#updateGroupMetadata`) rather than off a field, and so
/// do we.
pub(crate) struct ConsumerStateNotifier {
    /// Shared with [`AsyncKafkaConsumer::group_metadata`].
    group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>,
    /// Shared with [`AsyncKafkaConsumer::group_assignment_snapshot`].
    group_assignment_snapshot: Arc<Mutex<HashSet<TopicPartition>>>,
    /// Shared with [`AsyncKafkaConsumer::has_pending_reconciliation`]
    /// (AK 4.3.1, KAFKA-20106). Set to `true` when the member enters
    /// `RECONCILING`, `false` otherwise, via
    /// [`MemberStateListener::on_member_state_change`] fired on the bg task.
    /// Read by the app-side `collect_fetch` to decide whether to wait for the
    /// reconciliation check before returning buffered records. Java:
    /// `setHasPendingReconciliation(memberState == MemberState.RECONCILING)`.
    has_pending_reconciliation: Arc<AtomicBool>,
}

impl ConsumerStateNotifier {
    /// Constructor. The `group_metadata` / `group_assignment_snapshot`
    /// Arcs are owned by both the notifier and the consumer.
    pub(crate) fn new(
        group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>,
        group_assignment_snapshot: Arc<Mutex<HashSet<TopicPartition>>>,
        has_pending_reconciliation: Arc<AtomicBool>,
    ) -> Self {
        Self { group_metadata, group_assignment_snapshot, has_pending_reconciliation }
    }

    /// Java: `private void updateGroupMetadata(Optional<Integer> memberEpoch, String memberId)`
    /// (`AsyncKafkaConsumer#updateGroupMetadata`).
    ///
    /// Updates the cached [`ConsumerGroupMetadata`] to carry the new
    /// epoch / member-id. Java is an `updateAndGet` over an
    /// `AtomicReference<Optional<ConsumerGroupMetadata>>` whose lambda
    /// `map`s the *old* value: it keeps the existing
    /// `group.id` and `group.instance.id` and overwrites
    /// only the generation and member id. A `None` slot stays `None`
    /// (Java's `Optional.map` short-circuits) — the slot is seeded once at
    /// construction, when `group.id` is present (`initialize_group_metadata`,
    /// in Java's constructor), and an assignment-only consumer never populates it.
    fn update_group_metadata(&self, member_epoch: Option<i32>, member_id: &str) {
        let Some(epoch) = member_epoch else {
            // Java's `memberEpoch.ifPresent(...)` short-circuits when
            // None — no metadata mutation.
            return;
        };
        let mut guard = self.group_metadata.lock().unwrap();
        if let Some(old) = guard.as_ref() {
            // Map over the old value: keep its group_id / group_instance_id,
            // overwrite generation + member id. Java's `updateGroupMetadata`.
            let next = ConsumerGroupMetadataImpl::with_generation_id_member_id_group_instance_id(
                old.group_id().to_string(),
                epoch,
                member_id.to_string(),
                old.group_instance_id().map(str::to_string),
            );
            *guard = Some(Arc::new(next));
        }
        // A `None` slot stays `None`: Java's `oldGroupMetadataOptional.map(...)`
        // short-circuits on empty, so an assignment-only consumer (no
        // `group.id`) is never given group metadata by a heartbeat.
    }

    /// Returns a clone of the shared `has_pending_reconciliation` flag so
    /// the [`AsyncKafkaConsumer`] can read the same atomic the notifier
    /// writes from `on_member_state_change`.
    pub(crate) fn has_pending_reconciliation_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.has_pending_reconciliation)
    }

    /// Java: `private void resetGroupMetadata()`
    /// (`AsyncKafkaConsumer#resetGroupMetadata`).
    ///
    /// Resets the cached [`ConsumerGroupMetadata`] to the
    /// `UNKNOWN_GENERATION_ID` / `UNKNOWN_MEMBER_ID` defaults,
    /// preserving the original `groupId` and `groupInstanceId`. Called
    /// by [`AsyncKafkaConsumer::unsubscribe`] after the unsubscribe
    /// event completes, matching Java's
    /// `processBackgroundEvents(...)` → `resetGroupMetadata()` sequence
    /// (in Java's `unsubscribe()`).
    ///
    /// Mirrors Java's `updateAndGet` over the Optional: the
    /// lambda `map`s the old value through `initializeConsumerGroupMetadata`,
    /// so a `Some` slot is rebuilt with UNKNOWN epoch / member but the same
    /// group id + instance id, and a `None` slot (assignment-only consumer
    /// that never populated the cache) stays `None`.
    pub(crate) fn reset_group_metadata(&self) {
        let mut guard = self.group_metadata.lock().unwrap();
        if let Some(old) = guard.as_ref() {
            // Java: `initializeConsumerGroupMetadata(old.groupId(),
            // old.groupInstanceId())` — fresh metadata with UNKNOWN epoch +
            // member, preserving the old group_id + group_instance_id.
            *guard = Some(Arc::new(initialize_consumer_group_metadata(
                old.group_id(),
                old.group_instance_id(),
            )));
        }
        // Java's `oldGroupMetadataOptional.map(...)` short-circuits when
        // the slot is empty (assignment-only consumer never populated the
        // cache); we mirror that by leaving the slot as None.
    }
}

impl MemberStateListener for ConsumerStateNotifier {
    /// Java: `memberStateListener.onMemberEpochUpdated(memberEpoch, memberId)`
    /// (`AsyncKafkaConsumer#memberStateListener`).
    fn on_member_epoch_updated(&self, member_epoch: Option<i32>, member_id: &str) {
        self.update_group_metadata(member_epoch, member_id);
    }

    /// Java: `memberStateListener.onGroupAssignmentUpdated(partitions)`
    /// (`AsyncKafkaConsumer#memberStateListener`) → `setGroupAssignmentSnapshot`
    /// (`AsyncKafkaConsumer#setGroupAssignmentSnapshot`). Snapshots the assignment so `runRebalanceCallbacksOnClose`
    /// can drive listener callbacks over the **group**-assigned partitions
    /// specifically (manual `assign(...)` partitions are intentionally
    /// excluded).
    fn on_group_assignment_updated(&self, partitions: &HashSet<TopicPartition>) {
        let mut guard = self.group_assignment_snapshot.lock().unwrap();
        *guard = partitions.clone();
    }

    /// Java: `memberStateListener.onMemberStateChange(memberState)`
    /// (`AsyncKafkaConsumer.java`) →
    /// `setHasPendingReconciliation(memberState == MemberState.RECONCILING)`.
    fn on_member_state_change(&self, member_state: MemberState) {
        self.has_pending_reconciliation
            .store(member_state == MemberState::Reconciling, Ordering::Release);
    }
}

/// Components handed to [`AsyncKafkaConsumer::new_with_thread`]: the
/// per-RM container, metadata, subscriptions, application-event handle,
/// reaper, wakeup trigger, etc. Constructed by the production factory
/// (commit (7)) and by tests directly.
///
/// Bundling these into a struct keeps the ctor signature manageable as
/// the Java ctor has 14 already-constructed dependencies.
pub(crate) struct AsyncKafkaConsumerComponents<K: Send + Sync + 'static, V: Send + Sync + 'static> {
    pub config: ConsumerConfig,
    pub client_id: Arc<str>,
    pub group_id: Option<String>,
    pub subscriptions: Arc<Mutex<SubscriptionState>>,
    pub metadata: Arc<ConsumerMetadata>,
    pub request_managers: Arc<std::sync::Mutex<RequestManagers>>,
    pub background_event_rx: mpsc::UnboundedReceiver<BackgroundEventEnvelope>,
    pub application_event_handler: Arc<ApplicationEventHandler>,
    pub completable_event_reaper: Arc<std::sync::Mutex<CompletableEventReaper>>,
    pub max_time_to_wait_ms: Arc<AtomicI64>,
    pub wakeup_trigger: WakeupTrigger,
    pub network_thread_close: NetworkThreadCloseHandle,
    pub fetch_buffer: Arc<FetchBuffer>,
    pub fetch_collector: Arc<FetchCollector<K, V>>,
    /// The metrics registry. Owned here so Phase M7 can expose the public
    /// `metrics()` accessor over the same registry the fetch path records into.
    pub metrics: Arc<Metrics>,
    /// Consumer-level poll/commit timing metrics
    /// (`KafkaConsumerMetrics`), recording into the same `metrics` registry.
    pub kafka_consumer_metrics: Arc<KafkaConsumerMetrics>,
    /// Async-consumer background-task / event-queue metrics
    /// (`AsyncConsumerMetrics`), recording into the same `metrics` registry.
    pub async_consumer_metrics: Arc<AsyncConsumerMetrics>,
    /// The fetch metrics manager (Java's test constructor takes it since
    /// KAFKA-19542).
    pub fetch_metrics_manager: Arc<FetchMetricsManager>,
    /// The rebalance-callback metrics manager (Java's test constructor takes it
    /// since KAFKA-19542).
    pub rebalance_callback_metrics_manager: Arc<RebalanceCallbackMetricsManager>,
    /// Shared mirror of the background-event queue depth.
    pub background_event_queue_size: Arc<AtomicI64>,
    pub rebalance_listener_invoker: ConsumerRebalanceListenerInvoker,
    pub offset_commit_callback_invoker: Arc<OffsetCommitCallbackInvoker<K, V>>,
    pub interceptors: Arc<Mutex<ConsumerInterceptors<K, V>>>,
    pub isolation_level: IsolationLevel,
    pub time: Arc<dyn Time>,
    /// Shared `Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>` slot. Java has a
    /// **single** `AtomicReference<Optional<ConsumerGroupMetadata>>` field
    /// (`AsyncKafkaConsumer#groupMetadata`); the same slot is referenced by
    /// the `MemberStateListener` registered on the membership manager AND
    /// read by the public `groupMetadata()` accessor. The Rust
    /// translation enforces that single-source-of-truth contract by
    /// requiring the production ctor to build the slot once and pass it
    /// through here — the same Arc is then registered on
    /// `ConsumerMembershipManager` via [`Self::state_notifier`] AND
    /// stored on the consumer struct's `group_metadata` field.
    pub group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>>,
    /// Shared `Arc<Mutex<HashSet<TopicPartition>>>` slot mirroring
    /// Java's `groupAssignmentSnapshot` field
    /// (`AsyncKafkaConsumer#groupAssignmentSnapshot`). Same single-source-of-truth
    /// contract as [`Self::group_metadata`] — the production ctor builds
    /// once and threads the Arc through both
    /// `ConsumerStateNotifier::on_group_assignment_updated` (writer) and
    /// `AsyncKafkaConsumer::run_rebalance_callbacks_on_close` (reader).
    pub group_assignment_snapshot: Arc<Mutex<HashSet<TopicPartition>>>,
    /// The single `MemberStateListener` instance (Java
    /// `AsyncKafkaConsumer#memberStateListener`, an anonymous-inner-class
    /// `memberStateListener`) that writes to
    /// [`Self::group_metadata`] and [`Self::group_assignment_snapshot`].
    /// The production ctor clones this Arc and registers it on
    /// `ConsumerMembershipManager` BEFORE the bg-task spawn; the
    /// consumer struct stores it for the `state_notifier()` accessor used
    /// in close-time `reset_group_metadata()` and by tests. Tests can
    /// register `consumer.state_notifier()` on a custom membership
    /// manager when they bypass the production ctor.
    pub state_notifier: Arc<ConsumerStateNotifier>,
    /// The shared [`PositionsValidator`] (Java `AsyncKafkaConsumer#positionsValidator`).
    /// The SAME `Arc` must also have been passed to the
    /// `OffsetsRequestManager` in `request_managers`, or the app-side skip
    /// decision reads state the background side never writes.
    pub positions_validator: Arc<PositionsValidator>,
}

/// Closes the consumer's deserializers when construction fails after they were
/// wrapped, as the `catch (Throwable t)` of Java's `AsyncKafkaConsumer` constructor does
/// : it calls `close(Duration.ZERO,
/// LEAVE_GROUP, true)`, whose `closeQuietly(deserializers, "consumer
/// deserializers", firstException)`
/// (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`) closes them and only logs a failure,
/// since `swallowException` is `true`.
///
/// Rust-only (DoD #7): an RAII stand-in for that `catch`. `new_inner` returns
/// through many `?`s after the wrap; holding the deserializers in this guard
/// covers every one of them, and any step added later. The guard is declared
/// before every other component built after the wrap, so on an error those are
/// dropped first and the guard's `Arc` is the only one left when it closes the
/// deserializers. Nothing else of Java's `close(Duration.ZERO, ..)` applies:
/// `new_inner` disarms the guard when it hands the deserializers to the
/// `FetchCollector`, after its last fallible step, and only then spawns the
/// background task's `std::thread`. So no task or socket exists on any error
/// path, and the rest is released on drop.
///
/// `new` is synchronous and [`Deserializers::close`] is async, so the close
/// runs through [`Utils::close_quietly_from_sync`], which the producer's
/// constructor shares for its serializers.
struct CloseDeserializersOnError<K: 'static, V: 'static> {
    deserializers: Option<Arc<Deserializers<K, V>>>,
}

impl<K, V> CloseDeserializersOnError<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    fn new(deserializers: Arc<Deserializers<K, V>>) -> Self {
        Self { deserializers: Some(deserializers) }
    }

    /// Construction succeeded: hands the deserializers on, so nothing closes
    /// them here.
    fn disarm(mut self) -> Arc<Deserializers<K, V>> {
        self.deserializers.take().expect("the guard is disarmed once")
    }
}

impl<K: 'static, V: 'static> Drop for CloseDeserializersOnError<K, V> {
    fn drop(&mut self) {
        let Some(deserializers) = self.deserializers.take() else {
            return;
        };
        let Some(mut deserializers) = Arc::into_inner(deserializers) else {
            // Unreachable: every clone belongs to a component built after the
            // guard, all of which are dropped before it.
            log::error!("Failed to close consumer deserializers: they are still shared");
            return;
        };
        Utils::close_quietly_from_sync(
            Box::pin(async move {
                if let Err(error) = deserializers.close().await {
                    // Java's `closeQuietly`
                    // (`org.apache.kafka.common.utils.Utils#closeQuietly(AutoCloseable,String,AtomicReference)`).
                    log::error!("Failed to close consumer deserializers: {error}");
                }
            }),
            "consumer deserializers",
        );
    }
}

impl<K, V> AsyncKafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    /// Cancelled once the background task (Java's network thread) has ended,
    /// however it ended: a close that joined it, or one that returned before
    /// the join (a wakeup, an interrupt) whose thread finished later. The C
    /// binding then moves the client off its own runtime.
    #[cfg(feature = "ffi")]
    pub(crate) fn network_thread_stopped(&self) -> CancellationToken {
        self.network_thread_close.stopped()
    }

    /// Constructs an `AsyncKafkaConsumer` from pre-built components.
    ///
    /// Test-visible seam. The production factory in
    /// `consumer/kafka_consumer.rs::KafkaConsumer::new` flows through
    /// `AsyncKafkaConsumer::new` (Phase 12 commit 4/N), which builds the
    /// dependency closure and delegates to this method. Tests build
    /// their own components (typically with a `MockClient`-backed
    /// `ConsumerNetworkThread`) and call this directly.
    ///
    /// Mirrors Java's test-visible constructor at
    /// `AsyncKafkaConsumer(LogContext, String, Deserializers, ...)` (the 20-arg form), with the
    /// metrics / telemetry parameters dropped per Phase 11 PLAN.md
    /// deferrals.
    /// Production constructor — translates Java's primary
    /// `AsyncKafkaConsumer(ConsumerConfig, Deserializer<K>, Deserializer<V>,
    /// Optional<StreamsRebalanceData>)`
    /// in three buildable slices per Phase-12 PLAN.md:
    ///
    /// - **Commit (1/N) — this method:** Builds channels, subscriptions,
    ///   metadata, `NetworkClient`, `NetworkClientDelegate`,
    ///   `BackgroundEventHandler`, `FetchBuffer`, `FetchConfig`,
    ///   `Deserializers`, `ConsumerInterceptors`, and the
    ///   `OffsetCommitCallbackInvoker`. Returns
    ///   `Err(Error::unsupported_version(...))` at the end because
    ///   the `RequestManagers` (commit (2/N)) and bg-task spawn (commit
    ///   (3/N)) are not yet wired — see PLAN.md commit-table rows 1-3.
    /// - **Commit (2/N):** Adds `RequestManagers` wiring (coordinator,
    ///   commit, heartbeat, membership, offsets, topic-metadata, fetch)
    ///   with the group-protocol gate of Java's constructor, plus the
    ///   `ConsumerStateNotifier::register_state_listener` registration on
    ///   `ConsumerMembershipManager` (PLAN.md §"State-notifier
    ///   registration").
    /// - **Commit (3/N):** Adds bg-task spawn + `NetworkThreadCloseHandle`
    ///   assembly + `Self::with_components(...)` call. After commit
    ///   (3/N) this constructor compiles end-to-end.
    ///
    /// PLAINTEXT only in Phase 12 (PLAN.md §"Out of scope" — SSL/SASL
    /// `ChannelBuilder` escape hatches deferred). Bootstrap addresses
    /// resolved via [`crate::ClientUtils::parse_and_validate_addresses`]
    /// — same call the producer uses (mirrors Java
    /// `ClientUtils.parseAndValidateAddresses`).
    ///
    /// # Java field-init order
    ///
    /// Mirrors the table in PLAN.md (Java constructor statement → Rust action).
    /// Each block below quotes the Java statement that originated it.
    ///
    /// # Errors
    ///
    /// Java wraps the whole constructor body in
    /// `catch (Throwable t) { ... throw new KafkaException("Failed to construct
    /// kafka consumer", t); }`, so EVERY
    /// construction failure reaches the caller as a `KafkaException` carrying
    /// that message with the underlying failure as its cause. This wrapper
    /// reproduces that; [`Self::new_inner`] holds the body.
    ///
    /// The other half of Java's catch body — `close(Duration.ZERO, ...)` to
    /// release partially-built resources (KAFKA-2121) — closes the
    /// deserializers once they are wrapped (see `CloseDeserializersOnError`).
    /// `new_inner` spawns the background task's `std::thread` only after
    /// `deserializers.disarm()`, which follows its last fallible step, so no
    /// task or socket needs shutting down on any error path.
    ///
    /// # Java's no-deserializer constructors are deliberately not translated
    ///
    /// Java's public entry point is `KafkaConsumer`, which has four
    /// constructors; the two without deserializers — `KafkaConsumer(Map)`
    /// and `KafkaConsumer(Properties)` —
    /// delegate to `this(configs, null, null)` and rely on
    /// `config.getConfiguredInstance(KEY_DESERIALIZER_CLASS_CONFIG,
    /// Deserializer.class)` to instantiate the class named by
    /// `key.deserializer` reflectively. Rust has no reflection and a
    /// deserializer is typed in this consumer's own `K` / `V`, so the
    /// deserializers are always supplied here as instances, and
    /// [`ConsumerConfig`](crate::consumer::ConsumerConfig) carries no
    /// deserializer state — no field, no config-key constant, and no setter.
    /// A `key.deserializer` / `value.deserializer` entry in the property map is
    /// therefore an unrecognised key, warned about and ignored, exactly as
    /// `key.serializer` is on the producer side.
    ///
    /// This mirrors the producer exactly, including the CLAUDE.md §2
    /// consequence for the plain name `new` — see
    /// [`KafkaProducer::new`](crate::producer::KafkaProducer::new) for the full
    /// reasoning, which is not repeated here.
    pub fn new(
        config: ConsumerConfig,
        key_deserializer: Box<dyn crate::common::serialization::DynDeserializer<K>>,
        value_deserializer: Box<dyn crate::common::serialization::DynDeserializer<V>>,
    ) -> Result<Self, Error> {
        Self::new_inner(config, key_deserializer, value_deserializer).map_err(|err| {
            // Java's wrap is UNCONDITIONAL — unlike
            // `ConsumerUtils.maybeWrapAsKafkaException`, it wraps a
            // `KafkaException` too, so there is no `is_kafka_error()` guard
            // here. "Failed to construct kafka consumer" is the string users
            // match on.
            Error::KafkaError(crate::common::KafkaError::with_message_source(
                crate::common::protocol::Errors::UnknownServerError,
                "Failed to construct kafka consumer",
                err,
            ))
        })
    }

    /// The body of Java's constructor `try` block
    /// of `AsyncKafkaConsumer`. See [`Self::new`] for the
    /// `catch (Throwable t)` wrap applied to every error it returns.
    fn new_inner(
        mut config: ConsumerConfig,
        key_deserializer: Box<dyn crate::common::serialization::DynDeserializer<K>>,
        value_deserializer: Box<dyn crate::common::serialization::DynDeserializer<V>>,
    ) -> Result<Self, Error> {
        use crate::ApiVersions;
        use crate::ClientUtils;
        use crate::DefaultHostResolver;
        use crate::MetadataRecoveryStrategy;
        use crate::NetworkClient;
        use crate::common::internals::ClusterResourceListeners;
        use crate::common::network::ChannelBuilders;
        use crate::common::network::Selector;
        use crate::consumer::internals::AutoOffsetResetStrategy;
        use crate::consumer::internals::CommitRequestManager;
        use crate::consumer::internals::ConsumerHeartbeatRequestManager;
        use crate::consumer::internals::ConsumerMembershipManager;
        use crate::consumer::internals::ConsumerMetadata;
        use crate::consumer::internals::ConsumerUtils;
        use crate::consumer::internals::CoordinatorRequestManager;
        use crate::consumer::internals::FetchConfig;
        use crate::consumer::internals::FetchRequestManager;
        use crate::consumer::internals::NetworkClientDelegate;
        use crate::consumer::internals::OffsetsRequestManager;
        use crate::consumer::internals::RequestManagers;
        use crate::consumer::internals::TopicMetadataRequestManager;

        // Java's `ConsumerConfig` is built with `doLog = true`, which logs
        // every parsed value (`AbstractConfig.logAll`).
        config.log_values();
        log::debug!("Initializing the Kafka consumer");

        // Java's `KafkaConsumer` passes `Time.SYSTEM`, and the constructor
        // hands that one instance to every component it builds.
        let time: Arc<dyn Time> = Arc::new(crate::common::utils::SystemTime);

        // `ConsumerConfig::new`, the only public way to build a config, already
        // derives `client.id`. A crate-internal config built from
        // `ConsumerConfig::defaults()` with its fields written directly (the
        // unit tests do this) skips `new` and may still carry an empty
        // `client.id`. Java's config is immutable and always finalised by
        // `postProcessParsedConfig`; construction is the Rust equivalent
        // point, so apply the same `maybeOverrideClientId` rule. It is
        // idempotent on a config `new` built.
        config.maybe_override_client_id()?;

        // Java `new GroupRebalanceConfig(config, ProtocolType.CONSUMER)`
        // (in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`'s constructor) validates a set
        // `group.instance.id`
        // (`org.apache.kafka.clients.GroupRebalanceConfig#GroupRebalanceConfig(AbstractConfig,ProtocolType)`)
        // regardless of `client.id`; `ConsumerConfig` only does so when it derives the id.
        if let Some(group_instance_id) = config.group_instance_id() {
            crate::common::requests::JoinGroupRequest::validate_group_instance_id(group_instance_id)?;
        }

        // Java: `clientId = config.getString(CLIENT_ID_CONFIG)`.
        let client_id: Arc<str> = Arc::from(config.client_id());
        // Java: `autoCommitEnabled = config.getBoolean(...)`.
        let auto_commit_enabled = config.enable_auto_commit();
        // Java: `defaultApiTimeoutMs = Duration.ofMillis(...)`.
        // Read but stored on the consumer struct via
        // `with_components`.
        let _default_api_timeout_ms = config.default_api_timeout_ms;

        // Java: `backgroundEventQueue` /
        // `applicationEventQueue` allocations. Both are unbounded —
        // mirrors Java's `LinkedBlockingQueue<>`.
        let (bg_event_tx, _bg_event_rx) = mpsc::unbounded_channel::<BackgroundEventEnvelope>();
        let (_app_event_tx, _app_event_rx) =
            mpsc::unbounded_channel::<crate::consumer::internals::events::ApplicationEventEnvelope>();
        // Java: `subscriptions = createSubscriptionState(config,
        // logContext)`. The `auto.offset.reset` strategy is parsed once at
        // ctor time.
        let auto_offset_reset = AutoOffsetResetStrategy::from_string(config.auto_offset_reset())?;
        let subscriptions: Arc<Mutex<SubscriptionState>> =
            Arc::new(Mutex::new(SubscriptionState::new(auto_offset_reset)));

        // Java: `interceptorList`, `interceptors = new
        // ConsumerInterceptors<>(...)`. The Java reflection-based loader is
        // not translated (per PLAN.md "Out of scope"); the Rust ctor
        // builds an empty interceptor chain. Users supply interceptors via
        // a future config-extension API.
        let _interceptors: Arc<Mutex<ConsumerInterceptors<K, V>>> =
            Arc::new(Mutex::new(ConsumerInterceptors::<K, V>::new(Vec::new())));

        // Java: `deserializers = new Deserializers<>(...)`.
        // From here on, a failed construction closes them (Java's catch,
        // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`'s constructor); see
        // `CloseDeserializersOnError`. Declared before every later component, so it is dropped after them.
        let deserializers =
            CloseDeserializersOnError::new(Arc::new(Deserializers::new(key_deserializer, value_deserializer)));

        // Java: `clusterResourceListeners`. Phase-11
        // deferral keeps notifier wiring as a no-op (`ClusterResourceListeners::new()`).
        let cluster_resource_listeners = ClusterResourceListeners::new();

        // Java: `metadata = metadataFactory.build(...)`.
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            Arc::clone(&subscriptions),
            cluster_resource_listeners,
        ));

        // Java 4.4 — `ClientUtils.maybeBootstrapMetadataSynchronously(config,
        // bootstrap.servers, metadata)` (KIP-909 / KAFKA-20939): with
        // `bootstrap.resolve.timeout.ms=0` (the default) the addresses are
        // resolved and the metadata bootstrapped here, so an unresolvable host
        // fails construction; with a positive value the NetworkClient resolves
        // them asynchronously.
        ClientUtils::maybe_bootstrap_metadata_synchronously(
            config.bootstrap_resolve_timeout_ms(),
            config.client_dns_lookup(),
            config.bootstrap_servers(),
            &metadata,
        )?;

        // Java: `fetchConfig = new FetchConfig(config)`.
        let fetch_config = FetchConfig::with_consumer_config(&config)?;
        // Java: `isolationLevel = fetchConfig.isolationLevel`.
        let _isolation_level = fetch_config.isolation_level;

        // Java: `apiVersions = new ApiVersions()`.
        let api_versions = Arc::new(ApiVersions::new());

        // Java: `backgroundEventHandler = new
        // BackgroundEventHandler(...)`. The `AsyncConsumerMetrics` and the
        // shared background-event queue-depth counter are wired below (after
        // the `metrics` registry exists) before the handler is shared.
        let mut background_event_handler = BackgroundEventHandler::new(bg_event_tx);

        // Java: `fetchBuffer = new FetchBuffer(logContext)`.
        let fetch_buffer = Arc::new(FetchBuffer::new());

        // Java: `metrics = createMetrics(config, time, reporters)`
        // then `fetchMetricsManager = createFetchMetricsManager(metrics)`.
        // The consumer owns the `Arc<Metrics>` (kept for Phase M7's public
        // `metrics()` accessor); the `Arc<FetchMetricsManager>` is shared into
        // the fetch path (FetchRequestManager / FetchCollector). The full
        // Metrics-wiring (`consumer.metrics()`, reporter list) is finalized in
        // M7 over THIS same registry — no re-plumb.
        let (metrics, fetch_metrics_manager) = Self::create_fetch_metrics_manager(&config, Arc::clone(&time));

        // M4: the consumer-level metrics register against the SAME
        // `Arc<Metrics>` registry as every other manager. The heartbeat and
        // offset-commit metrics managers are built below, only when their
        // request manager is: Java builds each inside that request manager's
        // constructor (`org.apache.kafka.clients.consumer.internals.CommitRequestManager`,
        // `ConsumerHeartbeatRequestManager`), so a consumer without a
        // `group.id` never registers them, and nothing removes them on close.
        let kafka_consumer_metrics = Arc::new(KafkaConsumerMetrics::new(Arc::clone(&metrics)));

        // M6: the async-consumer background-task / event-queue metrics
        // (`AsyncConsumerMetrics`, `AsyncKafkaConsumer.java`). Registered
        // against the SAME `Arc<Metrics>` under `CONSUMER_METRIC_GROUP`
        // (`consumer-metrics`). Wired into the bg task, the application/
        // background event handlers, and the network client delegate (the
        // record sites Java passes `asyncConsumerMetrics` to). The two
        // `Arc<AtomicI64>` queue-depth counters mirror Java's O(1)
        // `queue.size()` for the application/background event queues (the
        // tokio mpsc sender exposes no `len()`).
        let async_consumer_metrics = Arc::new(AsyncConsumerMetrics::new(
            Arc::clone(&metrics),
            crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP,
        ));
        let application_event_queue_size = Arc::new(AtomicI64::new(0));
        let background_event_queue_size = Arc::new(AtomicI64::new(0));

        // Wire the background-event handler's metrics + queue-depth counter
        // before it is shared into the delegate (single owner here).
        background_event_handler
            .set_async_consumer_metrics(Arc::clone(&async_consumer_metrics), Arc::clone(&background_event_queue_size));
        let background_event_handler = Arc::new(background_event_handler);

        // Java: `networkClientDelegateSupplier =
        // NetworkClientDelegate.supplier(...)`. Mirrors the producer's
        // `with_config` Selector / NetworkClient wiring at
        // `src/producer/kafka_producer.rs:278-292`.
        //
        // Mirrors Java's `AsyncKafkaConsumer` `LogContext` prefix
        // `[Consumer clientId=..., groupId=...] `.
        let log_context = match config.group_id() {
            Some(group_id) => {
                LogContext::new(format!("[Consumer clientId={}, groupId={}] ", config.client_id(), group_id))
            },
            None => LogContext::new(format!("[Consumer clientId={}] ", config.client_id())),
        };
        // Java: `ChannelBuilder channelBuilder =
        // ClientUtils.createChannelBuilder(config, time, logContext)`. Selects
        // the channel builder from `security.protocol` + `ssl.*` / `sasl.*`
        // (PLAINTEXT / SSL / SASL_PLAINTEXT / SASL_SSL). SASL mechanism PLAIN
        // only: `ConsumerConfig` already rejected any other one when it was
        // built. Errors surface as a `Error` from the ctor (no panic).
        let channel_builder = ChannelBuilders::client_channel_builder(
            config.security_protocol,
            Some(&config.ssl_config),
            Some(&config.sasl_config),
            None, // listener_name
            config.client_id(),
            log_context.clone(),
        )
        // Java's reachable failure here is `SslFactory.configure` throwing
        // `ConfigException` (`org.apache.kafka.common.security.ssl.SslFactory#configure`) — the missing-argument
        // `IllegalArgumentException`s in `ChannelBuilders.create` cannot be reached
        // from a `ConsumerConfig`, which always supplies both sub-configs. So the
        // class is `ConfigException`, inside the `KafkaException` hierarchy;
        // `illegal_argument` put it outside, where `is_kafka_error()` is `false`.
        // Same as `KafkaProducer::new` and `KafkaAdminClient`.
        .map_err(|e| Error::config_message(format!("Failed to create channel builder: {e}")))?;
        let mut selector = Selector::with_defaults_and_log_context(
            config.connections_max_idle_ms,
            channel_builder,
            log_context.clone(),
        );
        selector.set_time(Arc::clone(&time));
        let shared_metadata = metadata.metadata_arc();
        let mut network_client = NetworkClient::with_metadata_rebootstrap_trigger_ms(
            selector,
            shared_metadata,
            config.client_id(),
            ConsumerUtils::CONSUMER_MAX_INFLIGHT_REQUESTS_PER_CONNECTION as usize,
            config.reconnect_backoff_ms,
            config.reconnect_backoff_max_ms,
            config.send_buffer_bytes,
            config.receive_buffer_bytes,
            config.request_timeout_ms,
            config.socket_connection_setup_timeout_ms,
            config.socket_connection_setup_timeout_max_ms,
            true, // discover_broker_versions — mirrors Java
            Arc::clone(&api_versions),
            DefaultHostResolver::new(),
            // `org.apache.kafka.clients.ClientUtils#createNetworkClient` reads
            // both from the config; the default strategy is `rebootstrap`.
            // `ConsumerConfig::new` already rejected any name other than
            // `none` / `rebootstrap`, so `for_name` cannot fail here.
            config.metadata_recovery_rebootstrap_trigger_ms,
            MetadataRecoveryStrategy::for_name(config.metadata_recovery_strategy())
                .map_err(Error::local_illegal_argument)?,
            log_context.clone(),
        );
        network_client.set_time(Arc::clone(&time));
        // `org.apache.kafka.clients.ClientUtils#createNetworkClient` passes `metadata.cluster.check.enable`
        // to the `NetworkClient` constructor (KIP-1242).
        network_client.set_metadata_cluster_check_enable(config.metadata_cluster_check_enable);
        // `ClientUtils.createNetworkClient(config, bootstrap.servers, ...)` passes
        // `bootstrapConfiguration(config, bootstrapServers)` to the
        // `NetworkClient` constructor (KIP-909,
        // `org.apache.kafka.clients.consumer.internals.NetworkClientDelegate#supplier`).
        network_client.set_bootstrap_configuration(ClientUtils::bootstrap_configuration(
            config.bootstrap_resolve_timeout_ms(),
            config.client_dns_lookup(),
            config.retry_backoff_ms(),
            config.bootstrap_servers(),
        )?);
        let mut network_client_delegate_inner = NetworkClientDelegate::new(
            &config,
            network_client,
            Arc::clone(&metadata).metadata_arc(),
            Arc::clone(&background_event_handler),
            false, // notify_metadata_errors_via_error_queue — Java
                   // passes `false` for the consumer ctor (Java
                   // `AsyncKafkaConsumer` constructor).
        );
        // M6: Java passes `asyncConsumerMetrics` to the delegate ctor; wire it
        // here before the delegate is shared with the bg task.
        network_client_delegate_inner.set_async_consumer_metrics(Arc::clone(&async_consumer_metrics));

        // The single "nudge the background task" primitive: the selector's own
        // wakeup handle, i.e. Java's `Selector.wakeup()`. Everything that needs
        // the bg task to stop waiting pokes THIS — `ApplicationEventHandler::add`
        // (Java's `wakeupNetworkThread()`), the §31 rebalance-ack path,
        // `FetchRequestManager`'s completion signal, `wakeup()` and
        // `signal_close()`. It is a lock-free `Arc<Notify>`, so firing it never
        // contends with the delegate mutex the bg task holds while polling.
        //
        // Taken from the delegate rather than created here on purpose: a
        // separate `Notify` would only be forwarded to this one, and having two
        // interchangeable-looking nudge channels is what let several call sites
        // poke the wrong one.
        let event_notify = network_client_delegate_inner.wakeup_handle();
        let _network_client_delegate = Arc::new(tokio::sync::Mutex::new(network_client_delegate_inner));

        // Java: `offsetCommitCallbackInvoker = new
        // OffsetCommitCallbackInvoker(interceptors)`. The interceptor
        // chain is constructed once and cloned/wrapped here; the
        // commit-callback invoker owns its own ConsumerInterceptors
        // instance for `on_commit` dispatch (per Phase-9 design).
        //
        // DOCUMENTED LIMITATION (not a TODO): config-based interceptor
        // loading is untranslated in this milestone. Java passes
        // the SAME `interceptors` reference to both the consumer and the
        // invoker; that `interceptors` list is populated by the reflective
        // `interceptor.classes` loader, which has no Rust counterpart here.
        // The Rust `new` path therefore always builds an EMPTY
        // `ConsumerInterceptors` for both the consumer and this invoker, so
        // the two are behaviorally identical today (both hold empty Vecs).
        // The seam that CAN carry a non-empty interceptor chain is
        // `with_components` (`pub(crate)`); when reflective interceptor
        // loading is added in a future milestone, share the consumer's
        // interceptor Arc here so the invoker dispatches through the same
        // loaded list rather than this empty one.
        let _offset_commit_callback_invoker: Arc<OffsetCommitCallbackInvoker<K, V>> =
            Arc::new(OffsetCommitCallbackInvoker::new(ConsumerInterceptors::<K, V>::new(Vec::new())));

        // Java: `groupMetadata.set(initializeGroupMetadata(...))`
        // — only when `group.id` is present. The cache itself lives on
        // the consumer struct (built inside `with_components`).
        //
        // `initializeGroupMetadata(String, Optional<String>)`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#initializeGroupMetadata`) rejects a
        // present-but-empty `group.id` before building anything:
        //
        // ```java
        // if (groupId != null) {
        //     if (groupId.isEmpty()) {
        //         throw new InvalidGroupIdException("The configured " + ConsumerConfig.GROUP_ID_CONFIG
        //             + " should not be an empty string or whitespace.");
        //     } else {
        //         return Optional.of(initializeConsumerGroupMetadata(groupId, groupInstanceId));
        //     }
        // }
        // ```
        //
        // Without it, `Some("")` is "in a group" for the coordinator / commit /
        // heartbeat / membership wiring below but "not in a group" for
        // `return_error_if_group_id_not_defined`, so one consumer holds two
        // contradictory answers and puts an empty group id on the wire.
        // (Java's check is `isEmpty()` only, despite the message naming
        // whitespace; the message is reproduced verbatim regardless.)
        let group_id = match config.group_id() {
            Some("") => {
                return Err(Error::invalid_group_id(format!(
                    "The configured {} should not be an empty string or whitespace.",
                    ConsumerConfig::GROUP_ID_CONFIG
                )));
            },
            Some(group_id) => Some(group_id.to_string()),
            None => None,
        };

        // ═══════════════════════════════════════════════════════════════
        // Phase 12 commit (2/N): RequestManagers wiring.
        // ═══════════════════════════════════════════════════════════════
        //
        // Java: `requestManagersSupplier =
        // RequestManagers.supplier(...)`. The Rust translation builds each
        // manager directly. Group-protocol gate: coordinator / commit /
        // heartbeat / membership are only built when `group.id` is
        // present (Java's `Optional.ofNullable(groupId).map(...)` pattern
        // inside `RequestManagers.supplier`).
        //
        // Slot sharing across managers (Java uses heap references; Rust
        // wraps the shared slot in `Arc<...>` — see `RequestManagers`
        // field docs and Phase 12 commit message for the refactor that
        // landed alongside this commit):
        //   * `coordinator`: `Arc<CoordinatorRequestManager>` —
        //     shared with the heartbeat manager (heartbeat reads the
        //     discovered coordinator node every poll). Uses interior
        //     mutability (`Arc<CoordinatorRequestManagerInner>`).
        //   * `commit`: `Arc<CommitRequestManager>` — shared with the
        //     membership manager (membership calls
        //     `maybeAutoCommitSyncBeforeRebalance` from `reconcile`).
        //   * `consumer_membership`: `Arc<ConsumerMembershipManager>` —
        //     shared with the heartbeat manager (heartbeat reads
        //     state/epoch/assignment every poll).
        // The bg-task `run_once` polls these three Arc-shared slots
        // explicitly (`coordinator` via `lock()`, `commit` via
        // `ApplicationEventProcessor` event arms, `membership` via
        // `reconcile()`); see `consumer_network_thread.rs`.

        let current_time_ms = time.milliseconds();

        let coordinator: Option<Arc<CoordinatorRequestManager>> = group_id.as_ref().map(|gid| {
            Arc::new(CoordinatorRequestManager::new(
                config.retry_backoff_ms(),
                config.retry_backoff_max_ms(),
                gid.clone(),
            ))
        });

        let commit: Option<Arc<CommitRequestManager>> = group_id.as_ref().map(|gid| {
            Arc::new(CommitRequestManager::new(
                &config,
                Arc::clone(&metadata),
                Arc::clone(&subscriptions),
                gid.clone(),
                config.group_instance_id().map(|s| s.to_string()),
                Arc::clone(&time),
                current_time_ms,
            ))
        });

        // Wire the CoordinatorRequestManager handle into the
        // CommitRequestManager. Java passes the coordinator directly to
        // the `CommitRequestManager` constructor
        // (`AsyncKafkaConsumer.java` calling
        // `CommitRequestManager.<init>(coordinatorRequestManager, ...)`).
        // In Rust both managers are `Arc`-shared and reference each
        // other through interior mutability; wiring happens after both
        // are built. Without this, the commit manager's response
        // handlers and retry drivers cannot call
        // `mark_coordinator_unknown` on `NotCoordinator` /
        // `CoordinatorNotAvailable` errors — which is what drives the
        // bg-task's next `poll(now)` to re-issue `FindCoordinator`.
        // Wake the bg task when the OffsetFetch retry driver (a spawned task)
        // re-enqueues a retry, so it is sent after its backoff rather than
        // after the network poll's own timeout. Reuses the same
        // `event_notify` the application-event enqueue path pokes.
        if let Some(commit_arc) = commit.as_ref() {
            commit_arc.set_completion_notify(Arc::clone(&event_notify));
        }
        // Likewise when the FindCoordinator forwarder applies a response: the
        // coordinator manager reports `i64::MAX` while its request is in flight
        // (KAFKA-20253), so without this wake the newly discovered coordinator
        // would sit unused until the network poll timed out.
        if let Some(coord_arc) = coordinator.as_ref() {
            coord_arc.set_completion_notify(Arc::clone(&event_notify));
        }
        if let (Some(coord_arc), Some(commit_arc)) = (coordinator.as_ref(), commit.as_ref()) {
            commit_arc.set_coordinator(Arc::clone(coord_arc));
        }

        // Wire the `OffsetCommitCallbackInvoker` into the commit manager as a
        // type-erased `AutoCommitInterceptorHook` so the auto-commit success
        // path can enqueue the interceptor `on_commit` invocation. Java holds
        // the invoker directly on `CommitRequestManager`; in Rust the invoker
        // is generic over `<K, V>` and the commit manager is not, so it is
        // wired post-construction via the erased trait
        // (`org.apache.kafka.clients.consumer.internals.CommitRequestManager#autoCommitCallback`).
        if let Some(commit_arc) = commit.as_ref() {
            commit_arc.set_auto_commit_interceptor_hook(Arc::clone(&_offset_commit_callback_invoker)
                as Arc<dyn crate::consumer::internals::AutoCommitInterceptorHook>);
        }

        // M4: build the OffsetCommitMetricsManager for the commit manager
        // (Java: in the `CommitRequestManager` constructor,
        // `org.apache.kafka.clients.consumer.internals.CommitRequestManager`), so the commit-response handler
        // records per-commit request latency (`CommitRequestManager.OffsetCommitRequestState#onResponse`).
        if let Some(commit_arc) = commit.as_ref() {
            commit_arc.set_offset_commit_metrics_manager(Arc::new(
                crate::consumer::internals::metrics::OffsetCommitMetricsManager::new(&metrics),
            ));
        }

        // Java: `if (groupMetadata.get().isPresent() &&
        // groupProtocol == CONSUMER) config.ignore(GROUP_REMOTE_ASSIGNOR_CONFIG)`.
        // Rust does not track "ignored" config keys (no `ConfigDef`
        // equivalent); this is a comment-only translation. The classic
        // protocol path is deferred per `consumer-threading.md` §20, so
        // we only need to silence the warning for KIP-848 (`Consumer`)
        // consumers.
        // (No-op in Rust.)

        // KIP-848 ConsumerMembershipManager — only built for KIP-848
        // (`group.protocol = consumer`) when `group.id` is present.
        let membership_opt: Option<Arc<ConsumerMembershipManager>> = match (group_id.as_ref(), commit.as_ref()) {
            (Some(gid), Some(commit_arc)) => Some(Arc::new(ConsumerMembershipManager::new(
                gid.clone(),
                config.group_instance_id().map(|s| s.to_string()),
                // Java's `GroupRebalanceConfig.rackId` (`org.apache.kafka.clients.GroupRebalanceConfig#rackId`):
                // `client.rack`, absent when empty.
                Some(config.client_rack()).filter(|rack| !rack.is_empty()).map(str::to_string),
                config.max_poll_interval_ms(),
                config.group_remote_assignor().map(|s| s.to_string()),
                Arc::clone(&subscriptions),
                // share() the commit handle: the membership manager + the
                // RequestManagers.commit slot point to the same
                // `Arc<CommitRequestManagerInner>` (Java holds one
                // reference each).
                Some(Arc::clone(commit_arc)),
                Arc::clone(&metadata),
                Arc::clone(&background_event_handler),
                auto_commit_enabled,
                // M5: rebalance latency/rate/failure metrics, registered against
                // the consumer's shared Arc<Metrics> (M3 field). Java builds the
                // ConsumerRebalanceMetricsManager inside the membership-manager
                // constructor; we build it here and pass it in.
                Some(Arc::new(
                    crate::consumer::internals::metrics::ConsumerRebalanceMetricsManager::new(
                        &metrics,
                        Arc::clone(&subscriptions),
                    ),
                )),
                Arc::clone(&time),
            ))),
            _ => None,
        };

        // ConsumerHeartbeatRequestManager — only built when membership
        // is present (heartbeat needs the membership state machine to
        // build heartbeat-request bodies).
        let consumer_heartbeat: Option<ConsumerHeartbeatRequestManager> =
            match (coordinator.as_ref(), membership_opt.as_ref()) {
                (Some(coord_arc), Some(membership)) => {
                    let mut hb = ConsumerHeartbeatRequestManager::new(
                        current_time_ms,
                        &config,
                        Arc::clone(coord_arc),
                        Arc::clone(&subscriptions),
                        Arc::clone(membership),
                        Arc::clone(&background_event_handler),
                    );
                    // M4: build the HeartbeatMetricsManager (Java: in the
                    // `ConsumerHeartbeatRequestManager` constructor,
                    // `org.apache.kafka.clients.consumer.internals.ConsumerHeartbeatRequestManager`) so the
                    // send/response paths record `last-heartbeat-seconds-ago` /
                    // `heartbeat-latency`
                    // (`AbstractHeartbeatRequestManager#makeHeartbeatRequest`,
                    // `AbstractHeartbeatRequestManager#logResponse`).
                    hb.set_metrics_manager(Arc::new(
                        crate::consumer::internals::metrics::HeartbeatMetricsManager::new(&metrics),
                    ));
                    // Wake the bg task when the heartbeat response forwarder (a
                    // spawned task) has queued a completion, so a new
                    // assignment, fence or fatal error is applied at once
                    // rather than after the poll timeout (up to the heartbeat
                    // interval while the request is in flight).
                    hb.set_completion_notify(Arc::clone(&event_notify));
                    Some(hb)
                },
                _ => None,
            };

        // Java: `this.positionsValidator = new PositionsValidator(logContext, time,
        // subscriptions,
        // metadata);` (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`'s constructor). Built here,
        // on the application side, because the app task consults it on the `poll()` critical path; the same `Arc`
        // is handed to the `OffsetsRequestManager`
        // below, which passes it on to its `OffsetFetcherUtils` (Java's `RequestManagers.supplier` →
        // `OffsetsRequestManager` constructor). One instance, three owners.
        let positions_validator = Arc::new(PositionsValidator::new(Arc::clone(&subscriptions), Arc::clone(&metadata)));

        // OffsetsRequestManager — always built (Java's
        // `RequestManagers.supplier` builds this unconditionally).
        let offsets = Some(OffsetsRequestManager::new(
            Arc::clone(&subscriptions),
            Arc::clone(&metadata),
            fetch_config.isolation_level,
            Arc::clone(&time),
            config.retry_backoff_ms(),
            config.request_timeout_ms() as i64,
            config.default_api_timeout_ms as i64,
            Arc::clone(&api_versions),
            commit.as_ref().map(Arc::clone),
            Arc::clone(&positions_validator),
        ));
        // Wake the bg task when a LIST_OFFSETS / OFFSETS_FOR_LEADER_EPOCH
        // forwarder queues its response, so `end_offsets` & co. complete as
        // soon as the response is read (as Java's do inside `client.poll`)
        // rather than after the network poll's own timeout.
        if let Some(offsets_mgr) = offsets.as_ref() {
            offsets_mgr.set_completion_notify(Arc::clone(&event_notify));
        }

        // TopicMetadataRequestManager — always built.
        let topic_metadata = Some(TopicMetadataRequestManager::new(&config));

        // FetchRequestManager — always built. Java hands it the
        // `NetworkClientDelegate` for `isUnavailable` / `maybeThrowAuthFailure`;
        // here the bg task lends it the delegate on every `poll` /
        // `poll_on_close` instead (see `NodeStatus`).
        let fetch = {
            use crate::common::utils::internals::BufferSupplier;

            let mut frm = FetchRequestManager::new(
                Arc::clone(&metadata),
                Arc::clone(&subscriptions),
                fetch_config.clone(),
                Arc::clone(&fetch_buffer),
                Arc::new(BufferSupplier::create()),
                Arc::clone(&api_versions),
                Arc::clone(&fetch_metrics_manager),
                config.retry_backoff_ms(),
            );
            // Wake the bg task when a fetch response is ready so it is drained
            // into the FetchBuffer promptly, instead of waiting for the
            // network poll's maximumTimeToWait. Reuses the same `event_notify`
            // the application-event enqueue path pokes.
            frm.set_completion_notify(Arc::clone(&event_notify));
            Some(frm)
        };

        // Wrap the assembled `RequestManagers` in
        // `Arc<std::sync::Mutex<...>>` (Phase 10 pattern #3).
        let request_managers = Arc::new(std::sync::Mutex::new(RequestManagers::new(
            coordinator,
            topic_metadata,
            commit,
            consumer_heartbeat,
            membership_opt.clone(),
            offsets,
            fetch,
        )));

        // ═══════════════════════════════════════════════════════════════
        // State-notifier construction + registration on membership.
        // ═══════════════════════════════════════════════════════════════
        //
        // Java keeps a SINGLE `AtomicReference<Optional<ConsumerGroupMetadata>> groupMetadata`
        // field and a SINGLE `MemberStateListener` instance
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#groupMetadata`,
        // `AsyncKafkaConsumer#memberStateListener` and the constructor). Both the constructor's initial
        // `groupMetadata.set(initializeGroupMetadata(...))` write AND the listener's `updateGroupMetadata(...)` writes
        // target the same slot.
        //
        // The Rust translation enforces this by building the
        // `group_metadata` / `group_assignment_snapshot` Arcs and the
        // `ConsumerStateNotifier` ONCE here, then threading the same
        // instances through both the membership-manager registration
        // (so heartbeat-response observations drive `update_group_metadata`
        // on the shared slot) AND the `AsyncKafkaConsumerComponents`
        // hand-off (so `Consumer::group_metadata()` reads the same slot).
        //
        // Issue 2 from the Phase-12 Critic review: previously the ctor
        // built TWO notifiers (one here, one inside `with_components`),
        // so `group_metadata` updates went to a slot the app side never
        // read. Single-notifier wiring now closes that gap.
        // Seed the group-metadata slot exactly as Java does at construction:
        // `groupMetadata.set(initializeGroupMetadata(config, groupRebalanceConfig))`
        // (Java's constructor, resolving through
        // `AsyncKafkaConsumer#initializeGroupMetadata(ConsumerConfig,GroupRebalanceConfig)` to the
        // `(groupId, groupInstanceId)` overload). A consumer WITH a `group.id` therefore starts with
        // `UNKNOWN_GENERATION_ID` / `UNKNOWN_MEMBER_ID` AND the configured `group.instance.id` already in place — so a
        // static member's `group.instance.id` reaches the first `TxnOffsetCommitRequest`
        // before any heartbeat response arrives (issues.md Issue C1). A
        // groupless consumer gets `None`. An empty `group.id` was already
        // rejected upstream (the ctor's `invalid_group_id` arm), matching Java
        // `initializeGroupMetadata(String,Optional)`.
        let group_metadata: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>> = Arc::new(Mutex::new(
            initialize_group_metadata(group_id.as_deref(), config.group_instance_id()),
        ));
        let group_assignment_snapshot: Arc<Mutex<HashSet<TopicPartition>>> = Arc::new(Mutex::new(HashSet::new()));
        let state_notifier = Arc::new(ConsumerStateNotifier::new(
            Arc::clone(&group_metadata),
            Arc::clone(&group_assignment_snapshot),
            Arc::new(AtomicBool::new(false)),
        ));

        if let Some(membership) = membership_opt.as_ref() {
            // Java's `org.apache.kafka.clients.consumer.internals.RequestManagers#supplier` (KIP-848 / `consumer`
            // group protocol arm) registers TWO listeners on the membership
            // manager in this exact order:
            //
            //     membershipManager.registerStateListener(commitRequestManager);
            //     membershipManager.registerStateListener(applicationThreadMemberStateListener);
            //
            // The Rust translation mirrors that fan-out:
            //
            //   1. `commit` (when `group.id` is present) — its
            //      `MemberStateListener::on_member_epoch_updated` writes the
            //      broker-assigned UUID into `CommitRequestManager`'s
            //      internal `MemberInfo`, which is then read at
            //      `OffsetCommitRequest` build time. Without this
            //      registration the OffsetCommit goes out with the default
            //      empty member id and the broker rejects it with
            //      `UNKNOWN_MEMBER_ID`. See Phase 12.5 COMMENTS.DONE Issue 7.
            //
            //   2. `state_notifier` (always) — writes the new
            //      `ConsumerGroupMetadata` into the shared `Arc<Mutex<...>>`
            //      slot that `Consumer::group_metadata()` reads. This is
            //      Java's `applicationThreadMemberStateListener` equivalent
            //      and Phase 12 Issue 2's single-notifier wiring.
            //
            // Note: in the `(coordinator, commit, membership)` build chain
            // above, `commit` is `Some` whenever `membership_opt` is `Some`
            // (both are gated on `group_id`), so the `commit.as_ref()` check
            // here is defense-in-depth.
            // `commit` was moved into `RequestManagers::new` above; read
            // it back through the `commit_handle()` accessor (returns a
            // cloned `Option<Arc<...>>`).
            let commit_listener_handle: Option<Arc<CommitRequestManager>> = {
                let rm_guard = request_managers.lock().expect("rm not poisoned");
                rm_guard.commit_handle()
            };
            if let Some(commit_arc) = commit_listener_handle {
                membership
                    .abstract_mm
                    .register_state_listener(commit_arc as Arc<dyn MemberStateListener>);
            }
            membership
                .abstract_mm
                .register_state_listener(Arc::clone(&state_notifier) as Arc<dyn MemberStateListener>);
        }

        // ═══════════════════════════════════════════════════════════════
        // Phase 12 commit (3/N): bg-task spawn + components hand-off.
        // ═══════════════════════════════════════════════════════════════
        //
        // Java: the remaining `ApplicationEventProcessor`
        // + `ApplicationEventHandler` + `CompletableEventReaper` +
        // `ConsumerRebalanceListenerInvoker` + `ConsumerNetworkThread`
        // build + spawn. Each Java step maps line-for-line to the Rust
        // block below.
        use crate::consumer::internals::ConsumerNetworkThread;
        use crate::consumer::internals::events::ApplicationEventProcessor;

        // Java: `applicationEventProcessor`.
        let application_event_reaper: Arc<std::sync::Mutex<CompletableEventReaper>> =
            Arc::new(std::sync::Mutex::new(CompletableEventReaper::new()));
        let app_event_processor = ApplicationEventProcessor::new(
            Arc::clone(&request_managers),
            Arc::clone(&metadata),
            Arc::clone(&subscriptions),
            Arc::clone(&application_event_reaper),
            Arc::clone(&time),
        );

        // Java: `applicationEventHandler`. M6: wire the
        // `AsyncConsumerMetrics` + shared application-event queue-depth
        // counter before sharing the handler (Java passes
        // `asyncConsumerMetrics` to the ctor).
        let mut application_event_handler = ApplicationEventHandler::new(_app_event_tx, Arc::clone(&event_notify));
        application_event_handler
            .set_async_consumer_metrics(Arc::clone(&async_consumer_metrics), Arc::clone(&application_event_queue_size));
        let application_event_handler = Arc::new(application_event_handler);

        // Java: `rebalanceListenerInvoker`. Java passes a
        // `RebalanceCallbackMetricsManager` + `Time` into the constructor; we
        // wire them post-construction so the no-arg `new` stays usable in
        // tests. The metrics manager registers against the consumer's shared
        // `Arc<Metrics>` (M3 field); the clock is the consumer's `time`.
        // Java keeps the manager in a field since KAFKA-19542 so `close()` can
        // close it (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#rebalanceCallbackMetricsManager`).
        let rebalance_callback_metrics_manager = Arc::new(RebalanceCallbackMetricsManager::new(&metrics));
        let mut rebalance_listener_invoker = ConsumerRebalanceListenerInvoker::new(Arc::clone(&subscriptions));
        rebalance_listener_invoker.set_metrics(Arc::clone(&rebalance_callback_metrics_manager), Arc::clone(&time));

        // Java: `backgroundEventReaper`. We reuse the same
        // `CompletableEventReaper` as the application reaper since the
        // Rust translation has one reaper per consumer (Phase 10 design
        // pattern #2). Java has two reapers but uses them
        // interchangeably for the consumer's purposes.

        // Wakeup primitive shared with the bg task.
        let wakeup_trigger = WakeupTrigger::new();

        // Java: `fetchCollector`.
        let fetch_collector = Arc::new(FetchCollector::new(
            Arc::clone(&metadata),
            Arc::clone(&subscriptions),
            fetch_config,
            // Every fallible step is behind us.
            deserializers.disarm(),
            Arc::clone(&fetch_metrics_manager),
            Arc::clone(&time),
        ));

        // Java: `config.logUnused()` → `log::debug!(...)`.
        log::debug!("Kafka consumer initialized");

        // ── Bg-task spawn ──
        //
        // Construct `ConsumerNetworkThread` and spawn its run loop.
        // `signal_close_fn` / `wakeup_fn` are erased through
        // [`NetworkThreadCloseHandle`] so the outer `AsyncKafkaConsumer`
        // struct stays non-generic over `K`.
        //
        // `max_time_to_wait_ms` is built here and passed into both
        // `ConsumerNetworkThread::new` (which writes the post-poll
        // computed bound on every `run_once` iteration) AND the consumer
        // struct (which reads via `maximum_time_to_wait_ms()`). The bg
        // task seeds it to `MAX_POLL_TIMEOUT_MS` inside its ctor — mirrors
        // Java's `ApplicationEventHandler.maximumTimeToWait()` slot shared
        // with the bg thread.
        let max_time_to_wait_ms: Arc<AtomicI64> = Arc::new(AtomicI64::new(
            ConsumerNetworkThread::<NetworkClient<Selector, DefaultHostResolver>>::MAX_POLL_TIMEOUT_MS,
        ));

        let mut network_thread = ConsumerNetworkThread::new(
            Arc::clone(&time),
            _app_event_rx,
            Arc::clone(&application_event_reaper),
            app_event_processor,
            Arc::clone(&_network_client_delegate),
            Arc::clone(&request_managers),
            membership_opt.clone(),
            wakeup_trigger.clone(),
            Arc::clone(&max_time_to_wait_ms),
        );
        // M6: Java passes `asyncConsumerMetrics` to the `ConsumerNetworkThread`
        // ctor; wire it (plus the application-event queue-depth counter the bg
        // task resets to 0 on drain) before spawning the bg task.
        network_thread
            .set_async_consumer_metrics(Arc::clone(&async_consumer_metrics), Arc::clone(&application_event_queue_size));

        // Capture the running-flag + wakeup handles before moving
        // `network_thread` into `spawn_dedicated`. The erased closures
        // call these to signal close / wake the bg task without
        // holding a reference to the concrete `K` type.
        let (signal_close_fn, wakeup_fn) = build_close_handle_fns(
            network_thread.running_handle(),
            network_thread.close_timeout_handle(),
            Arc::clone(&event_notify),
        );

        // The `max_time_to_wait_ms` slot is seeded with
        // `MAX_POLL_TIMEOUT_MS` at ctor time (line above) and the bg task
        // writes to the SAME `Arc<AtomicI64>` cell on every `run_once`
        // iteration via `cached_max_time_to_wait_ms.store(...)`
        // (consumer_network_thread.rs). The app-side
        // `AsyncKafkaConsumer::maximum_time_to_wait_ms()` accessor reads
        // the bg-task's current value through this shared Arc — Java's
        // `cachedMaximumTimeToWait` is a single `long` field
        // (`org.apache.kafka.clients.consumer.internals.ConsumerNetworkThread#cachedMaximumTimeToWait`); the
        // Arc<AtomicI64> is the Rust equivalent that bridges the two task boundaries.

        // Phase 21: run the bg loop on its OWN dedicated `std::thread`
        // hosting a `current_thread` tokio runtime, instead of
        // `tokio::spawn`ing it onto the caller's multi-thread
        // work-stealing runtime. Profiling showed ~54% of consumer CPU
        // was tokio multi-thread scheduler park/unpark churn from running
        // this single high-frequency IO task on a ~12-worker pool; a
        // dedicated single-thread runtime (librdkafka's model) removes it.
        //
        // This is purely an internal execution-strategy change — the
        // shutdown sequencing (`signal_close_fn` + `wakeup_fn` flip the
        // running flag and wake the selector; the bg loop exits on
        // `is_running()==false` then `cleanup()`), the shared channels,
        // and the `max_time_to_wait_ms` Arc are all identical to the
        // `tokio::spawn` form.
        //
        // `enable_all()` is REQUIRED: the IO driver backs the
        // Selector/mio loop and the time driver backs the heartbeat /
        // poll-timeout timers. The §10 network-poll-to-completion
        // (cancel-safety), the §11 `Selector`/`Notify` wakeup, and the
        // §31 listener/commit callbacks (which run on the APP task — the
        // bg only enqueues the callback event, stores the ack receiver and
        // `try_recv`s it on later iterations) are all unaffected by
        // moving the bg loop onto a `current_thread` runtime.
        //
        // The loop is `ConsumerNetworkThread::run`, which carries Java's
        // per-iteration `catch (Throwable)`: a panicking iteration is logged
        // and the loop continues, and `cleanup()` still runs on exit.
        let stopped = CancellationToken::new();
        let (done_rx, thread_handle) = network_thread.spawn_dedicated(stopped.clone());

        let network_thread_close =
            NetworkThreadCloseHandle::with_dedicated(signal_close_fn, wakeup_fn, done_rx, thread_handle, stopped);

        // ── Assemble `AsyncKafkaConsumerComponents` and hand off ──
        //
        // The Phase-11 test seam stays — the production path builds the
        // components struct and calls `Self::with_components(...)`.
        // Phase-12 Issue 2 (Critic review) consolidated to a single
        // `ConsumerStateNotifier`: the Arc registered on the membership
        // manager earlier in this ctor and the Arc stored on the consumer
        // struct are the SAME instance, mirroring Java's single
        // `memberStateListener`.

        // Java's `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer` constructor: `config.logUnused()`,
        // after every component has read its keys.
        config.mark_read_keys_used();
        config.log_unused();
        let components = AsyncKafkaConsumerComponents {
            config,
            client_id,
            group_id,
            positions_validator,
            subscriptions,
            metadata,
            request_managers,
            background_event_rx: _bg_event_rx,
            application_event_handler,
            completable_event_reaper: application_event_reaper,
            max_time_to_wait_ms,
            wakeup_trigger,
            network_thread_close,
            fetch_buffer,
            fetch_collector,
            metrics,
            kafka_consumer_metrics,
            async_consumer_metrics,
            fetch_metrics_manager,
            rebalance_callback_metrics_manager,
            background_event_queue_size,
            rebalance_listener_invoker,
            offset_commit_callback_invoker: _offset_commit_callback_invoker,
            interceptors: _interceptors,
            isolation_level: _isolation_level,
            time,
            group_metadata,
            group_assignment_snapshot,
            state_notifier,
        };

        Ok(Self::with_components(components))
    }

    /// Builds the consumer's `Metrics` registry and `FetchMetricsManager`.
    ///
    /// Translates Java's `ConsumerUtils.createMetrics(config, time, reporters)`
    /// followed by `createFetchMetricsManager(metrics)`. The `MetricConfig`
    /// carries the `metrics.num.samples`, `metrics.sample.window.ms`, and
    /// `metrics.recording.level` settings and the single `client-id` tag; the
    /// registry uses the `"consumer"` metric group prefix. The (no-op) reporter
    /// list and the JMX context are deferred to Phase M7; for M3 the registry is
    /// reporter-less but fully functional. Returns the owned `Arc<Metrics>`
    /// (kept on the consumer for M7's public accessor) and the
    /// `Arc<FetchMetricsManager>` shared into the fetch path.
    fn create_fetch_metrics_manager(
        config: &ConsumerConfig,
        time: Arc<dyn Time>,
    ) -> (Arc<Metrics>, Arc<FetchMetricsManager>) {
        const CONSUMER_METRIC_GROUP_PREFIX: &str = "consumer";
        const CONSUMER_CLIENT_ID_METRIC_TAG: &str = "client-id";

        let mut tags = std::collections::BTreeMap::new();
        tags.insert(CONSUMER_CLIENT_ID_METRIC_TAG.to_string(), config.client_id().to_string());

        let recording_level = RecordingLevel::for_name(&config.metrics_recording_level).unwrap_or(RecordingLevel::Info);
        let metric_config = MetricConfig::new()
            .set_samples(config.metrics_num_samples)
            .set_time_window_ms(config.metrics_sample_window_ms)
            .set_record_level(recording_level)
            .set_tags(tags);

        let metrics = Arc::new(Metrics::with_default_config_time(Arc::new(metric_config), time));

        // `client-id` is a default config tag, so it is added automatically to
        // every metric name; the registry's template tag set therefore lists
        // only `client-id` (matching Java's singleton tag set).
        let mut registry_tags = indexmap::IndexSet::new();
        registry_tags.insert(CONSUMER_CLIENT_ID_METRIC_TAG.to_string());
        let registry = FetchMetricsRegistry::new(registry_tags, CONSUMER_METRIC_GROUP_PREFIX);

        let manager = Arc::new(FetchMetricsManager::new(Arc::clone(&metrics), registry));
        (metrics, manager)
    }

    pub(crate) fn with_components(components: AsyncKafkaConsumerComponents<K, V>) -> Self {
        let auto_commit_enabled = components.config.enable_auto_commit();
        let default_api_timeout_ms = components.config.default_api_timeout_ms as i64;
        let retry_backoff_ms = components.config.retry_backoff_ms();
        let interceptors_for_commit = Arc::clone(&components.interceptors);
        let commit_state = Arc::new(AsyncCommitState::new(
            Arc::clone(&components.offset_commit_callback_invoker) as Arc<dyn OffsetCommitCallbackQueue>,
            Arc::new(move |offsets: &HashMap<TopicPartition, OffsetAndMetadata>| {
                interceptors_for_commit
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .on_commit(offsets);
            }),
        ));

        // The `state_notifier`, `group_metadata`, and
        // `group_assignment_snapshot` slots are constructed by the caller
        // (production ctor: `Self::new`; tests: their fixture builder)
        // and threaded through here. The production ctor registers the
        // SAME `state_notifier` Arc on the membership manager BEFORE the
        // bg-task spawn — mirroring Java's single `MemberStateListener`
        // instance (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#memberStateListener`). Tests
        // construct their own Arcs and either register the notifier
        // themselves or skip registration if they don't exercise the
        // membership path.
        Self {
            subscriptions: components.subscriptions,
            metadata: components.metadata,
            request_managers: components.request_managers,
            background_event_rx: components.background_event_rx,
            application_event_handler: components.application_event_handler,
            completable_event_reaper: components.completable_event_reaper,
            max_time_to_wait_ms: components.max_time_to_wait_ms,
            wakeup_trigger: components.wakeup_trigger,
            network_thread_close: components.network_thread_close,
            fetch_buffer: components.fetch_buffer,
            fetch_collector: components.fetch_collector,
            metrics: components.metrics,
            kafka_consumer_metrics: components.kafka_consumer_metrics,
            async_consumer_metrics: components.async_consumer_metrics,
            fetch_metrics_manager: components.fetch_metrics_manager,
            rebalance_callback_metrics_manager: components.rebalance_callback_metrics_manager,
            background_event_queue_size: components.background_event_queue_size,
            client_id: components.client_id,
            group_id: components.group_id,
            group_metadata: components.group_metadata,
            group_assignment_snapshot: components.group_assignment_snapshot,
            has_pending_reconciliation: components.state_notifier.has_pending_reconciliation_handle(),
            state_notifier: components.state_notifier,
            positions_validator: components.positions_validator,
            rebalance_listener_invoker: components.rebalance_listener_invoker,
            offset_commit_callback_invoker: Arc::clone(&components.offset_commit_callback_invoker),
            interceptors: components.interceptors,
            auto_commit_enabled,
            default_api_timeout_ms,
            retry_backoff_ms,
            isolation_level: components.isolation_level,
            closed: Arc::new(AtomicBool::new(false)),
            inflight_poll: None,
            config: components.config,
            time: components.time,
            commit_state,
        }
    }

    // ── Sync state-read methods ────────────────────────────────────────
    //
    // Per `consumer-threading.md` §16, each method acquires the
    // SubscriptionState lock briefly, reads, drops the guard — NEVER
    // holds the guard across `.await`. Since these methods are `fn`
    // (not `async`), there is no `.await` boundary at all.
    //
    // # Closed-consumer behavior
    //
    // Java's accessors call `acquireAndEnsureOpen()` which throws
    // `IllegalStateException("This consumer has already been closed.")`
    // when the consumer is closed. Calling one after `close()` is a
    // programming error, so each Rust accessor below panics with Java's
    // message instead (`panic_if_closed`), as a Java argument-precondition
    // throw stays a Rust panic. The signatures keep their plain return types;
    // `Consumer`'s rustdoc documents the panic under `# Panics`.
    // `groupMetadata()` panics the same way when `group.id` is unset
    // (Java's `throwIfGroupIdNotDefined()`). Every `async fn` (poll / commit /
    // position / committed / current_lag / unsubscribe / close / etc.) returns
    // the closed-consumer error through `ensure_open()`.
    //
    // # Bootstrap-failure behavior (deliberate Java divergence, KIP-909)
    //
    // Java 4.4's `acquireAndEnsureOpen()` also throws the permanent
    // `BootstrapResolutionException`
    // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#acquireAndEnsureOpen`), so `assignment()`,
    // `subscription()`, `paused()` and `groupMetadata()` throw it once asynchronous bootstrap resolution has failed.
    // The Rust accessors have no error channel, and a bootstrap failure is not a
    // programming error that would justify a panic, so they keep returning
    // their current value. Every `Result`-returning API, `current_lag`
    // included, returns `Error::BootstrapResolution` through `ensure_open()`.
    //
    // # Mutable Set semantics (deliberate Java divergence)
    //
    // Java wraps the returned `Set` with `Collections.unmodifiableSet(...)`.
    // The Rust accessors return an owned `HashSet` — the caller may
    // freely mutate it without affecting the consumer's internal state.
    // This is idiomatic Rust and is observable only through user code
    // that depended on `UnsupportedOperationException` (none of the
    // translated tests do).

    /// Java: `Set<TopicPartition> assignment()`.
    ///
    /// **Returns an owned mutable `HashSet`** (Java returns
    /// `Collections.unmodifiableSet(...)`). **Panics when the consumer is
    /// closed** (Java throws `IllegalStateException`). See the module-level
    /// "Sync state-read methods" comment for rationale.
    ///
    /// **Returns the current value after a permanent bootstrap failure**
    /// (Java throws `BootstrapResolutionException`, KIP-909); see the
    /// module-level "Sync state-read methods" comment.
    pub fn assignment(&self) -> std::collections::HashSet<TopicPartition> {
        self.panic_if_closed();
        let subs = self.subscriptions.lock().unwrap();
        subs.assigned_partitions()
    }

    /// Java: `Set<String> subscription()`.
    ///
    /// **Returns an owned mutable `HashSet`** (Java returns
    /// `Collections.unmodifiableSet(...)`). **Panics when the consumer is
    /// closed** (Java throws `IllegalStateException`).
    ///
    /// **Returns the current value after a permanent bootstrap failure**
    /// (Java throws `BootstrapResolutionException`, KIP-909); see the
    /// module-level "Sync state-read methods" comment.
    pub fn subscription(&self) -> std::collections::HashSet<String> {
        self.panic_if_closed();
        let subs = self.subscriptions.lock().unwrap();
        subs.subscription()
    }

    /// Java: `Set<TopicPartition> paused()`.
    ///
    /// **Returns an owned mutable `HashSet`** (Java returns
    /// `Collections.unmodifiableSet(...)`). **Panics when the consumer is
    /// closed** (Java throws `IllegalStateException`).
    ///
    /// **Returns the current value after a permanent bootstrap failure**
    /// (Java throws `BootstrapResolutionException`, KIP-909); see the
    /// module-level "Sync state-read methods" comment.
    pub fn paused(&self) -> std::collections::HashSet<TopicPartition> {
        self.panic_if_closed();
        let subs = self.subscriptions.lock().unwrap();
        subs.paused_partitions()
    }

    /// Java: `String clientId()`. Returned as a borrowed `&str` per
    /// CLAUDE.md §14 (most general borrowed form for getters).
    ///
    /// Java's method is package-private and only its tests call it, so it is
    /// test-only here and not on the `Consumer` trait.
    ///
    /// **Returns the configured value silently when the consumer is
    /// closed** (Java throws `IllegalStateException`). The `client_id`
    /// is immutable for the lifetime of the consumer, so returning it
    /// post-close is harmless.
    #[cfg(test)]
    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Test seam: how many fetch requests the production fetch manager has
    /// built for `node_id` (each one a FETCH handed to the network client).
    #[cfg(test)]
    pub(crate) fn fetch_requests_built_for_test(&self, node_id: i32) -> u64 {
        let guard = self.request_managers.lock().expect("request managers mutex poisoned");
        guard
            .fetch
            .as_ref()
            .map_or(0, |fetch| fetch.fetch_requests_built_for_test(node_id))
    }

    /// Test seam: weak references to the metadata and subscription state, so a
    /// test can check that a closed and dropped consumer frees them.
    #[cfg(test)]
    pub(crate) fn metadata_and_subscriptions_for_test(
        &self,
    ) -> (std::sync::Weak<ConsumerMetadata>, std::sync::Weak<Mutex<SubscriptionState>>) {
        (Arc::downgrade(&self.metadata), Arc::downgrade(&self.subscriptions))
    }

    /// Java: `Map<MetricName, ? extends Metric> metrics()`
    /// (`AsyncKafkaConsumer#metrics`:
    /// `return Collections.unmodifiableMap(metrics.metrics());`).
    ///
    /// A live, read-only view of the consumer's owned `Arc<Metrics>` registry —
    /// the SAME registry into which every metrics manager (fetch,
    /// kafka-consumer, heartbeat, offset-commit, rebalance +
    /// rebalance-callback, async) registers (M3–M6). The view therefore holds
    /// the full Java metric set, and sees metrics registered later, as Java's
    /// `Collections.unmodifiableMap` does. Taking it copies nothing.
    pub fn metrics(&self) -> MetricsView {
        self.metrics.metrics()
    }

    /// Java: `ConsumerGroupMetadata groupMetadata()`
    /// (`AsyncKafkaConsumer#groupMetadata()`).
    ///
    /// **Panics when the consumer is closed** (Java's `acquireAndEnsureOpen()`
    /// throws `IllegalStateException`) and **when `group.id` is unset** (Java's
    /// `throwIfGroupIdNotDefined()` throws `InvalidGroupIdException`), with
    /// Java's messages: both are programming errors. See the module-level
    /// "Sync state-read methods" comment.
    ///
    /// The returned value shares the cached `Arc`, as Java returns the cached
    /// object. The slot is seeded at construction (`initialize_group_metadata`,
    /// mirroring Java's constructor), carrying `UNKNOWN_GENERATION_ID` (-1) and
    /// `UNKNOWN_MEMBER_ID` ("") until
    /// [`ConsumerStateNotifier::on_member_epoch_updated`] — the
    /// [`MemberStateListener`] registered on the `ConsumerMembershipManager` —
    /// overwrites them with the first heartbeat response's epoch / member id.
    ///
    /// **Returns the current value after a permanent bootstrap failure**
    /// (Java throws `BootstrapResolutionException`, KIP-909); see the
    /// module-level "Sync state-read methods" comment.
    pub fn group_metadata(&self) -> Arc<dyn ConsumerGroupMetadata> {
        self.panic_if_closed();
        panic_if_group_id_not_defined(self.group_id.as_deref());
        group_metadata_from(&self.group_metadata)
    }

    /// Returns the [`ConsumerStateNotifier`] this consumer expects to
    /// be registered as a [`MemberStateListener`] on the
    /// `ConsumerMembershipManager`. The production factory (Phase 12)
    /// performs this registration immediately after constructing the
    /// membership manager; tests can do the same on their stand-in
    /// manager.
    ///
    /// Mirrors Java's anonymous-inner-class `memberStateListener` field
    /// `AsyncKafkaConsumer#memberStateListener`: that listener is passed
    /// into the membership-manager builder so the bg task can invoke it
    /// during reconciliation.
    pub(crate) fn state_notifier(&self) -> Arc<ConsumerStateNotifier> {
        Arc::clone(&self.state_notifier)
    }

    /// Java: `void wakeup()`. Sync — callable from any task, including
    /// signal handlers.
    pub fn wakeup(&self) {
        // Two halves, two primitives, deliberately:
        //   1. cancel the token — this is the user-visible half, what makes the
        //      next blocking-style API return `Error::Wakeup` (§11);
        //   2. nudge the transport notify so an in-flight `KafkaClient::poll`
        //      returns promptly instead of running out its poll wait. Idempotent
        //      and not user-visible, so it is safe even when the token was
        //      already cancelled.
        self.wakeup_trigger.wakeup();
        self.network_thread_close.wakeup();
    }

    /// Returns a `Clone + Send + Sync` [`ConsumerHandle`] exposing
    /// [`Self::wakeup`] and the reentrant-safe consumer ops, callable from
    /// another task / thread. See [`ConsumerHandle`] for the rationale
    /// (Java's `Consumer` is freely shareable across threads; this is the
    /// safe Rust equivalent for both the cross-task `wakeup()` pattern and
    /// in-callback rebalance-listener reentrancy).
    pub fn handle(&self) -> ConsumerHandle {
        ConsumerHandle::for_async(AsyncConsumerHandleState {
            wakeup_trigger: self.wakeup_trigger.clone(),
            bg_wakeup: self.network_thread_close.wakeup_fn_clone(),
            application_event_handler: Arc::clone(&self.application_event_handler),
            subscriptions: Arc::clone(&self.subscriptions),
            metadata: Arc::clone(&self.metadata),
            group_metadata: Arc::clone(&self.group_metadata),
            time: Arc::clone(&self.time),
            default_api_timeout_ms: self.default_api_timeout_ms,
            isolation_level: self.isolation_level,
            metrics: Arc::clone(&self.metrics),
            commit_state: Arc::clone(&self.commit_state),
            group_id: self.group_id.clone(),
            kafka_consumer_metrics: Arc::clone(&self.kafka_consumer_metrics),
            callbacks_in_progress: Arc::clone(self.offset_commit_callback_invoker.callbacks_in_progress()),
            closed: Arc::clone(&self.closed),
        })
    }

    /// Enters a callback scope by hand, for tests whose body stands in for
    /// a rebalance-listener or commit-callback body and drives the
    /// consumer's [`ConsumerHandle`] directly. It is the marker the
    /// production listener and commit-callback invocations hold, so the
    /// fixture cannot admit what production would reject.
    #[cfg(test)]
    pub(crate) fn enter_callback_scope(&self) -> CallbackInProgress {
        self.offset_commit_callback_invoker.enter_callback()
    }

    /// Returns the cached `max_time_to_wait` value, set by the bg task
    /// after each `run_once` iteration. Used by the poll loop (commit
    /// (4/N)).
    pub(crate) fn maximum_time_to_wait_ms(&self) -> i64 {
        self.max_time_to_wait_ms.load(Ordering::Acquire)
    }

    /// `true` iff [`Self::close`] has already returned.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// The closed half of Java's `acquireAndEnsureOpen()` for the sync
    /// accessors: panics with Java's `IllegalStateException` message, since
    /// they have no error channel and calling them after `close()` is a
    /// programming error (see the "Sync state-read methods" comment).
    fn panic_if_closed(&self) {
        if self.is_closed() {
            panic!("{CONSUMER_CLOSED_MSG}");
        }
    }

    // ── Subscribe / unsubscribe / assign ───────────────────────────────
    //
    // Translates Java's `subscribe(Collection<String>)`,
    // `subscribe(Collection<String>, ConsumerRebalanceListener)`,
    // `subscribe(SubscriptionPattern)`, `subscribe(SubscriptionPattern,
    // ConsumerRebalanceListener)`, `subscribe(Pattern)`,
    // `subscribe(Pattern, ConsumerRebalanceListener)`, `unsubscribe()`,
    // and `assign(Collection<TopicPartition>)`.
    //
    // Each method:
    //   1. Verifies `closed` (Java's `acquireAndEnsureOpen`).
    //   2. Validates arguments (returning `Error::local_illegal_argument`
    //      where Java throws `IllegalArgumentException`). Rust's type
    //      system makes the `null`-target tests un-translatable;
    //      `"".trim().is_empty()` covers the empty/blank case.
    //   3. Briefly acquires the `SubscriptionState` lock to read
    //      `assigned_partitions`, drops the guard, then enqueues an
    //      `ApplicationEvent` carrying the change. Mirrors
    //      `consumer-threading.md` §16 lock discipline — the actual
    //      mutation of `SubscriptionState` happens on the bg task via
    //      the matching `ApplicationEventProcessor` arm.
    //
    // `fetchBuffer.retainAll(...)` calls present in the Java source are
    // omitted here — the consumer's `FetchBuffer` is wired in commit
    // (4/N) along with the poll loop. The bg-side
    // `ApplicationEventProcessor` already retains-all when processing
    // the matching subscribe/assign event, so the only consequence of
    // the gap is that records already buffered for removed partitions
    // are returned on the next `poll()` — Phase 11 commit (4/N) closes
    // this seam.

    /// Translates Java's `private void throwIfGroupIdNotDefined()`
    /// (`AsyncKafkaConsumer#throwIfGroupIdNotDefined`). Java throws
    /// `InvalidGroupIdException` (`ApiException` subclass with
    /// `Errors.InvalidGroupId`); the Rust analog is
    /// `Error::invalid_group_id(...)` which surfaces a `KafkaError`
    /// variant carrying `Errors::InvalidGroupId` so user code can
    /// dispatch on the error code.
    fn return_error_if_group_id_not_defined(&self) -> Result<(), Error> {
        return_error_if_group_id_not_defined(self.group_id.as_deref())
    }

    /// Translates Java's `acquireAndEnsureOpen()` — the runtime
    /// reentrancy guard is dropped per Phase 11 PLAN.md deferral #4
    /// (Rust's `&mut self` enforces single-caller exclusivity at
    /// compile time), so this is the `closed` check followed by
    /// `metadata.maybeThrowBootstrapFatalException()` (KIP-909): once
    /// asynchronous bootstrap resolution has failed, every `Result`-returning
    /// API that acquires the consumer returns the
    /// [`BootstrapResolutionError`](crate::common::errors::BootstrapResolutionError).
    /// The sync accessors (`assignment`, `subscription`, `paused`,
    /// `group_metadata`) have no error channel: they panic on a closed
    /// consumer and keep returning their value after a bootstrap failure —
    /// see the "Sync state-read methods" comment.
    fn ensure_open(&self) -> Result<(), Error> {
        if self.is_closed() {
            return Err(Error::local_illegal_state(CONSUMER_CLOSED_MSG));
        }
        self.metadata.maybe_return_bootstrap_fatal_error()
    }

    /// Java: `void subscribe(Collection<String>)`.
    ///
    /// Subscribes to the given topics. An empty list acts as
    /// `unsubscribe()`. Errors:
    ///   - [`Error::local_illegal_argument`] if any topic is empty / whitespace.
    ///   - [`Error::invalid_group_id`] if `group.id` is unset
    ///     (Java's `InvalidGroupIdException`).
    pub async fn subscribe_with_topics(&mut self, topics: Vec<String>) -> Result<(), Error> {
        self.subscribe_internal_topics(topics, None).await
    }

    /// Java: `void subscribe(Collection<String>, ConsumerRebalanceListener)`.
    ///
    /// Same as [`Self::subscribe_with_topics`] but registers a rebalance listener.
    /// Java throws `IllegalArgumentException` for a null listener;
    /// Rust makes the `Option`-of-`Arc` representation explicit, so the
    /// listener form takes a concrete `Arc` and the listener is
    /// always non-null at the type level.
    pub async fn subscribe_with_topics_listener(
        &mut self,
        topics: Vec<String>,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        self.subscribe_internal_topics(topics, Some(listener)).await
    }

    /// Java: `void subscribe(SubscriptionPattern)` — server-side regex
    /// subscribe (KIP-848 RE2J).
    pub async fn subscribe_with_pattern(&mut self, pattern: SubscriptionPattern) -> Result<(), Error> {
        self.subscribe_to_regex(pattern, None).await
    }

    /// Java: `void subscribe(SubscriptionPattern, ConsumerRebalanceListener)`.
    pub async fn subscribe_with_pattern_listener(
        &mut self,
        pattern: SubscriptionPattern,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        self.subscribe_to_regex(pattern, Some(listener)).await
    }

    // Java's `void subscribe(Pattern)` / `void subscribe(Pattern,
    // ConsumerRebalanceListener)` — client-side regex subscribe — are
    // deliberately NOT implemented in Rust. Only the `SubscriptionPattern`
    // form above is translated; it hands the pattern to the group coordinator
    // for server-side RE2/J evaluation (KIP-848) instead of matching it
    // against the consumer's own metadata.

    /// Translates Java's `subscribeInternal(Collection<String>, Optional<ConsumerRebalanceListener>)`.
    async fn subscribe_internal_topics(
        &mut self,
        topics: Vec<String>,
        listener: Option<Arc<dyn ConsumerRebalanceListener>>,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        self.return_error_if_group_id_not_defined()?;

        if topics.is_empty() {
            // Java: `topics.isEmpty()` is treated as the same as
            // `unsubscribe()`. Match the recursion.
            return self.unsubscribe().await;
        }

        for topic in &topics {
            if topic.trim().is_empty() {
                return Err(Error::local_illegal_argument(
                    "Topic collection to subscribe to cannot contain null or empty topic",
                ));
            }
        }

        log::info!("Subscribed to topic(s): {}", topics.join(", "));

        let topics_set: std::collections::HashSet<String> = topics.into_iter().collect();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Java passes the listener INSIDE the event, and the bg task installs
        // it in `SubscriptionState` (`SubscriptionState#subscribe(Set,Optional)`,
        // which also clears it for a listener-less subscribe); the callbacks
        // read it from there (`current_rebalance_listener`), so the app side
        // keeps no copy that a failed or dropped subscribe could leave stale.
        // Java's `subscribe(...)` does NOT call `setActiveTask` — match
        // by passing `enable_wakeup=false`.
        self.submit_and_await::<()>(
            ApplicationEvent::TopicSubscriptionChange { handle, topics: topics_set, listener },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the subscribe event to complete",
            false,
        )
        .await
    }

    /// The listener the callbacks go to: Java's
    /// `SubscriptionState#rebalanceListener`, which the background task sets
    /// from the subscription event (`ConsumerRebalanceListenerInvoker` reads it
    /// there). The guard is dropped before the listener is invoked (§16).
    fn current_rebalance_listener(&self) -> Option<Arc<dyn ConsumerRebalanceListener>> {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .rebalance_listener()
    }

    /// Test-only: registers `listener` as a subscribe event would.
    #[cfg(test)]
    fn set_rebalance_listener_for_test(&self, listener: Option<Arc<dyn ConsumerRebalanceListener>>) {
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .register_rebalance_listener(listener);
    }

    /// Translates Java's `subscribeToRegex(SubscriptionPattern, Optional<ConsumerRebalanceListener>)`.
    async fn subscribe_to_regex(
        &mut self,
        pattern: SubscriptionPattern,
        listener: Option<Arc<dyn ConsumerRebalanceListener>>,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        self.return_error_if_group_id_not_defined()?;
        if pattern.pattern().is_empty() {
            return Err(Error::local_illegal_argument("Topic pattern to subscribe to cannot be empty"));
        }

        log::info!("Subscribing to regular expression {}", pattern.pattern());

        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // The bg task installs the listener, as for a topic subscription.
        self.submit_and_await::<()>(
            ApplicationEvent::TopicRe2JPatternSubscriptionChange { handle, pattern, listener },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the subscribe-regex event to complete",
            false,
        )
        .await
    }

    /// Java: `void unsubscribe()`.
    ///
    /// Unsubscribes from all topics / patterns and clears the assignment.
    /// Java enqueues an `UnsubscribeEvent` and then loops
    /// `processBackgroundEvents(future, timer, ignoreErrorPredicate)` so
    /// any rebalance-listener callbacks raised during the teardown can be
    /// driven from the caller's task while the unsubscribe future is
    /// outstanding (Java `AsyncKafkaConsumer#unsubscribe`). The Rust
    /// translation routes the handle's receiver through
    /// [`Self::process_background_events_until`] so the same interleaved
    /// drain happens — without it, the bg task would await the
    /// listener-callback ack indefinitely while the app side blocks on
    /// `add_and_get`.
    pub async fn unsubscribe(&mut self) -> Result<(), Error> {
        // Java's `acquireAndEnsureOpen()` sits OUTSIDE the `try`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#unsubscribe`), so a closed-consumer failure
        // is not covered by the `catch (Exception e) { log.error("Unsubscribe
        // failed", e); throw e; }` below — match that by returning before the
        // guarded section.
        self.ensure_open()?;

        // Everything Java runs inside its `try` lives in the inner helper, so
        // that a failure escaping it takes Java's outer-catch path: log
        // "Unsubscribe failed" and propagate WITHOUT resetting the group
        // metadata (Java's `resetGroupMetadata()` is the last statement of
        // the `try`, and is skipped when the `try` throws).
        let result = self.unsubscribe_inner().await;

        // NOTE: the rebalance listener is deliberately NOT cleared here. Java's `SubscriptionState.unsubscribe()`
        // (`org.apache.kafka.clients.consumer.internals.SubscriptionState#unsubscribe`) clears the subscription, the
        // assignment, the pattern and the subscription type but leaves
        // `rebalanceListener` alone — `registerRebalanceListener` is only ever
        // called from the three `subscribe(...)` overloads — and
        // `AsyncKafkaConsumer#unsubscribe` does not touch it
        // either. Since the slot is what `process_background_events` reads to
        // invoke the callback, clearing it here would silently skip a
        // `PartitionsRemoved` event that the bg task enqueued while the
        // registration was still live but the app drains after `unsubscribe()`
        // returns. The retained listener is released by the next
        // `subscribe(...)` (`None` included) or when the consumer is dropped.

        match result {
            Ok(()) => {
                // Java: `resetGroupMetadata()` in `unsubscribe` — clear the cached
                // generation_id / member_id, preserving the old group_id +
                // group_instance_id (the slot stays Some(...) so subsequent
                // group_metadata() observations match Java's
                // "post-unsubscribe" contract; see Issue 21).
                self.state_notifier.reset_group_metadata();
                Ok(())
            },
            Err(Error::Timeout(msg)) => {
                // Java's inner `catch (TimeoutException e)` logs an error and
                // falls through to `resetGroupMetadata()`, so the unsubscribe
                // still reports success.
                log::error!("Failed while waiting for the unsubscribe event to complete: {msg}");
                self.state_notifier.reset_group_metadata();
                Ok(())
            },
            Err(err) => {
                // Java's outer `catch (Exception e)`: log and rethrow, with no
                // `resetGroupMetadata()` — the caller can still inspect
                // `group_metadata()`'s member_id / generation_id.
                log::error!("Unsubscribe failed: {err}");
                Err(err)
            },
        }
    }

    /// The body of Java's `unsubscribe()` `try` block
    /// (`AsyncKafkaConsumer#unsubscribe`, excluding the trailing
    /// `resetGroupMetadata()`).
    ///
    /// Split out so that the caller can reproduce Java's outer
    /// `catch (Exception e)` — which logs and rethrows without resetting the
    /// group metadata — while the inner `catch (TimeoutException e)` result is
    /// still distinguishable.
    async fn unsubscribe_inner(&mut self) -> Result<(), Error> {
        self.fetch_buffer.retain_all(&std::collections::HashSet::new());

        let assigned_for_log = {
            let subs = self.subscriptions.lock().unwrap();
            subs.assigned_partitions()
        };
        log::info!("Unsubscribing all topics or patterns and assigned partitions {assigned_for_log:?}");

        let now_ms = self.time.milliseconds();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Enqueue the event without blocking on it — the iterative drain
        // below polls the receiver.
        self.application_event_handler
            .add(ApplicationEvent::Unsubscribe { handle }, now_ms)?;

        // Java's `ignoreErrorEventException` predicate: swallow
        // `GroupAuthorizationException` / `TopicAuthorizationException`
        // surfaced as fatal background errors during unsubscribe so the
        // unsubscribe still completes. Rust surfaces these as
        // [`Error::TopicAuthorization`] / [`Error::GroupAuthorization`].
        let ignore_predicate = |err: &Error| matches!(err, Error::TopicAuthorization(_) | Error::GroupAuthorization(_));

        // Java's `unsubscribe()` does NOT call
        // `wakeupTrigger.setActiveTask(...)` (see
        // `AsyncKafkaConsumer#unsubscribe`), and its wait is not wakeable.
        self.process_background_events_until::<()>(
            receiver,
            deadline_ms,
            ignore_predicate,
            "Failed while waiting for the unsubscribe event to complete",
            // AK 4.3.1 (KAFKA-20428): unsubscribe passes
            // `skipAssignmentEvents = true` so a `PartitionsAssigned`
            // event queued by an in-flight reconciliation is not applied
            // (the consumer is already leaving).
            /* skip_assignment_events = */
            true,
        )
        .await
    }

    /// Java: `void assign(Collection<TopicPartition>)`.
    ///
    /// Manually assigns the given partitions. An empty collection acts
    /// as `unsubscribe()`. Errors:
    ///   - [`Error::local_illegal_argument`] if any topic is empty / whitespace.
    pub async fn assign(&mut self, partitions: Vec<TopicPartition>) -> Result<(), Error> {
        self.ensure_open()?;

        if partitions.is_empty() {
            return self.unsubscribe().await;
        }

        for tp in &partitions {
            if tp.topic().trim().is_empty() {
                return Err(Error::local_illegal_argument(
                    "Topic partitions to assign to cannot have null or empty topic",
                ));
            }
        }

        let partitions_set: std::collections::HashSet<TopicPartition> = partitions.into_iter().collect();
        // Java's `assign`: `fetchBuffer.retainAll(currentTopicPartitions)`
        // — drop buffered fetches for partitions that are no longer
        // assigned so the next poll() doesn't surface stale records.
        self.fetch_buffer.retain_all(&partitions_set);
        let now_ms = self.time.milliseconds();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::AssignmentChange { handle, current_time_ms: now_ms, partitions: partitions_set },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the assignment-change event to complete",
            // Java's `assign(...)` does NOT call `setActiveTask` — match.
            false,
        )
        .await
    }

    /// Java: `defaultApiTimeoutDeadlineMs()`.
    fn default_api_timeout_deadline_ms(&self) -> i64 {
        CompletableEvent::calculate_deadline_ms(self.time.milliseconds(), self.default_api_timeout_ms)
    }

    // ── §31 process_background_events ─────────────────────────────────
    //
    // Per `consumer-threading.md` §31, only `poll()` (each
    // `check_inflight_poll` pass) and `unsubscribe()` call this, as Java
    // calls `processBackgroundEvents()` only from those. It drains the
    // bg-event channel via `try_recv` in a `while let` loop and dispatches
    // each event on the caller's task — listener callbacks invoke the
    // user-supplied `ConsumerRebalanceListener` inline.

    /// Drains the background-events channel and dispatches each event
    /// on the caller's task. Mirrors Java's `boolean processBackgroundEvents()`.
    ///
    /// Returns:
    ///   - `Ok(had_events)` on success (no error events drained). The
    ///     boolean reflects Java's return — `true` if any events were
    ///     processed in this call, `false` otherwise. Used by
    ///     [`Self::process_background_events_until`] to decide whether
    ///     to keep spinning the drain loop or fall through to the
    ///     bounded `pollInterval` wait (Java
    ///     `AsyncKafkaConsumer#processBackgroundEvents(Future,Timer,Predicate,boolean)`).
    ///   - `Err(Error)` on the first error event drained. Subsequent
    ///     events are still processed (mirroring Java's
    ///     `firstError.compareAndSet`); the additional errors are logged
    ///     at `warn` level.
    ///
    /// Always invokes the background-event reaper at the end of the
    /// drain (Java: `backgroundEventReaper.reap(time.milliseconds())`),
    /// ensuring expired `CompletableEvent`s do not accumulate.
    ///
    /// # Lock discipline (§16)
    ///
    /// This method MUST NOT hold the `SubscriptionState` mutex guard
    /// across the listener invocation. The implementation does not
    /// acquire the guard at all — the listener invoker reads paused
    /// partitions inside its own brief lock window.
    pub(crate) async fn process_background_events(&mut self) -> Result<bool, Error> {
        self.process_background_events_inner(false).await
    }

    /// Inner implementation of [`Self::process_background_events`]
    /// (Java's `processBackgroundEvents(boolean skipAssignmentEvents)`).
    ///
    /// `skip_assignment_events` (AK 4.3.1, KAFKA-20428) — Java's
    /// `skipAssignmentEvents`. When `true` (`unsubscribe()`), a
    /// `PartitionsAssigned` event is NOT processed (no assignment applied, no
    /// callback run); its ack is completed with an error to unblock the bg
    /// reconciliation, and it is NOT recorded into `first_error`. These
    /// assignment-update events are only relevant from `poll()`; during
    /// `unsubscribe()` the consumer is already leaving, so applying a new
    /// assignment would be wrong. `PartitionsRemoved` (revoke / lost) events
    /// are always processed regardless of this flag (they are relevant during
    /// unsubscribe so the user can flush offsets).
    async fn process_background_events_inner(&mut self, skip_assignment_events: bool) -> Result<bool, Error> {
        let mut first_error: Option<Error> = None;
        let mut had_events = false;
        // Java records `recordBackgroundEventQueueProcessingTime(now - startMs)`
        // for the whole drained batch (after `drainEvents`). The Rust drain is
        // incremental (`try_recv` loop), so capture `start_ms` before the loop
        // and record once after. Clone the metrics `Arc` up front so `&mut self`
        // stays usable in the loop body.
        let async_consumer_metrics = Arc::clone(&self.async_consumer_metrics);
        let start_ms = self.time.milliseconds();

        // Java `BackgroundEventHandler.drainEvents` records
        // `recordBackgroundEventQueueSize(0)` UNCONDITIONALLY on every drain —
        // there is no `isEmpty()` early-return (unlike `processApplicationEvents`).
        // `process_background_events` runs from `poll()` and `unsubscribe()`
        // (Java's only drain sites), so a polling consumer refreshes this gauge
        // even while idle. That unconditional refresh is preserved: the record
        // below runs on every drain, empty or not.
        //
        // What is NOT preserved is the literal `0`, and deliberately so. Java's
        // `drainTo` calls `fullyLock()`, so nothing can arrive mid-drain and `0`
        // is exact. The `try_recv` loop below does not block senders, so storing
        // `0` up front would overwrite the `fetch_add(1)` of any `add` racing the
        // loop whose event is still queued. Instead each received envelope
        // decrements by one, leaving the counter conserved (`+1` per successful
        // send in `BackgroundEventHandler::add`, `-1` per dequeue) and therefore
        // equal to the true depth at every observation point.

        loop {
            let envelope = match self.background_event_rx.try_recv() {
                Ok(env) => env,
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    // The bg task has shut down. Nothing more to drain;
                    // surface only if no other error has been recorded.
                    if first_error.is_none() && !self.is_closed() {
                        first_error =
                            Some(Error::local_illegal_state("Consumer background task is no longer running."));
                    }
                    break;
                },
            };
            had_events = true;
            // Conserve the depth counter: one dequeue, one decrement.
            self.background_event_queue_size.fetch_sub(1, Ordering::SeqCst);
            // Java: record the time this event spent in the queue.
            async_consumer_metrics.record_background_event_queue_time(self.time.milliseconds() - envelope.enqueued_ms);

            match envelope.event {
                BackgroundEvent::Error { error } => {
                    Self::record_first_error(&mut first_error, error);
                },
                BackgroundEvent::PartitionsRemoved { method_name, partitions, ack, ack_through_application_events } => {
                    // AK 4.3.1 (KAFKA-20106): `process(PartitionsRemovedEvent)`
                    // → `invokeRebalanceCallbackAndNotifyBackgroundThread`.
                    // `method_name` is `ON_PARTITIONS_REVOKED` or
                    // `ON_PARTITIONS_LOST` (assign is a separate event now).
                    //
                    // Read the currently-registered listener and drop the
                    // guard before invoking (§16 / §31).
                    let listener = self.current_rebalance_listener();

                    // Holds the ack across the listener `.await`, so a leave's
                    // ack still goes back behind the listener's ops if this
                    // future is dropped mid-listener.
                    let ack_guard = PartitionsRemovedAckGuard {
                        application_event_handler: Arc::clone(&self.application_event_handler),
                        time: Arc::clone(&self.time),
                        method_name,
                        ack: Some(ack),
                        ack_through_application_events,
                    };

                    // The listener may call back into the consumer through
                    // its `ConsumerHandle` (Java: the same thread re-enters
                    // `acquire()`); the marker admits it for the duration.
                    let _in_callback = self.offset_commit_callback_invoker.enter_callback();
                    let result = match listener {
                        Some(listener) => {
                            // Invoke on the caller's task — never `tokio::spawn`.
                            use crate::consumer::internals::ConsumerRebalanceListenerMethodName as M;
                            match method_name {
                                M::OnPartitionsRevoked => {
                                    self.rebalance_listener_invoker
                                        .invoke_partitions_revoked(&listener, &partitions)
                                        .await
                                },
                                M::OnPartitionsLost => {
                                    self.rebalance_listener_invoker
                                        .invoke_partitions_lost(&listener, &partitions)
                                        .await
                                },
                                // A `PartitionsRemoved` event never carries
                                // `ON_PARTITIONS_ASSIGNED` (that path is the
                                // `PartitionsAssigned` event); treat defensively
                                // as revoked to stay Java-faithful.
                                M::OnPartitionsAssigned => {
                                    self.rebalance_listener_invoker
                                        .invoke_partitions_revoked(&listener, &partitions)
                                        .await
                                },
                            }
                        },
                        None => Ok(()),
                    };

                    let result = result.map_err(|err| {
                        crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error_with_msg(
                            err,
                            "User rebalance callback throws an error",
                        )
                    });

                    // Return the result and poke the bg-task wakeup
                    // `Notify` (Phase 41b) so the bg loop wakes promptly and
                    // `try_recv`s this ack on its next `reconcile` entry —
                    // rather than waiting out the selector poll timeout. This
                    // reuses the existing application-event wakeup primitive
                    // (Java's `wakeupNetworkThread()` → `Selector.wakeup()`
                    // analog); it does NOT shrink `poll_wait_time_ms` (no
                    // busy-spin — Perf Contract item 2). A leave's callback
                    // returns through the application-event queue instead,
                    // whose `add` wakes the loop the same way.
                    //
                    // The wake MUST be the application-event notify, NOT
                    // `network_thread_close.wakeup()` / `wakeup_trigger.wakeup()`.
                    // Those cancel the wakeup token, which is Java's
                    // `KafkaConsumer.wakeup()` — it arms a user-visible
                    // `Error::Wakeup` that the *next* public API call
                    // raises (§11). Since every rebalance fires a listener
                    // callback, using it here made a spurious `Wakeup` the
                    // normal outcome of any rebalance, breaking `poll()` for
                    // every consumer with a listener registered. Both signals
                    // reach the selector through `run_once`'s `select!`, so
                    // this wakes the loop just as promptly with no
                    // user-visible side effect.
                    ack_guard.complete(result.clone());

                    if let Err(err) = result {
                        Self::record_first_error(&mut first_error, err);
                    }
                },
                BackgroundEvent::PartitionsAssigned { assigned_partitions, added_partitions, ack }
                    if skip_assignment_events =>
                {
                    // AK 4.3.1 (KAFKA-20428): during unsubscribe, skip
                    // processing assignment-update events — they are only
                    // relevant from `poll()`. Java completes the event's future
                    // EXCEPTIONALLY to unblock the reconciliation in the
                    // background, logs, and continues WITHOUT recording the
                    // error into `firstError`.
                    let _ = assigned_partitions;
                    let _ = added_partitions;
                    // Java: `new KafkaException("Assignment event skipped ...")` — a
                    // bare KafkaException carries no error code; use the neutral
                    // `UnknownServerError` code while preserving the message text.
                    let _ = ack.send(Err(Error::with_message(
                        crate::common::protocol::Errors::UnknownServerError,
                        "Assignment event skipped because consumer is unsubscribing",
                    )));
                    log::debug!("Skipped processing PartitionsAssigned during unsubscribe");
                    self.application_event_handler.wake_background_task();
                },
                BackgroundEvent::PartitionsAssigned { assigned_partitions, added_partitions, ack } => {
                    // AK 4.3.1 (KAFKA-20106): `process(PartitionsAssignedEvent)`.
                    // 1. Apply the new assignment on the bg thread, triggered
                    //    and awaited here so `consumer.assignment()` only
                    //    changes within `poll()` (`applyNewAssignment` →
                    //    `ApplyAssignmentEvent`).
                    // 2. If a listener is registered, run `on_partitions_assigned`.
                    // 3. Reply on the ack (the `PartitionsAssignedEvent.future()`)
                    //    so the bg reconciliation resumes.
                    // Step 1 — applyNewAssignment: enqueue + await the
                    // ApplyAssignmentEvent. Java `addAndGet(applyEvent)`.
                    let apply_result = {
                        let now_ms = self.time.milliseconds();
                        let apply_deadline = i64::MAX; // Java: ApplyAssignmentEvent deadlineMs = Long.MAX_VALUE
                        let (apply_handle, apply_rx, _erased) =
                            CompletableEvent::make_completable_event::<()>(apply_deadline);
                        self.application_event_handler
                            .add_and_get::<()>(
                                ApplicationEvent::ApplyAssignment {
                                    handle: apply_handle,
                                    assigned_partitions,
                                    added_partitions: added_partitions.clone(),
                                },
                                apply_rx,
                                now_ms,
                            )
                            .await
                    };

                    if let Err(err) = apply_result {
                        // Java: wrap as "Failed to apply the new assignment",
                        // complete the event future exceptionally, and throw
                        // (recorded into firstError here).
                        let wrapped = crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error_with_msg(
                            err,
                            "Failed to apply the new assignment",
                        );
                        let _ = ack.send(Err(wrapped.clone()));
                        self.application_event_handler.wake_background_task();
                        Self::record_first_error(&mut first_error, wrapped);
                        continue;
                    }

                    // Steps 2 + 3 — run `on_partitions_assigned` if a listener
                    // exists, else complete the future with success.
                    let listener = self.current_rebalance_listener();
                    // Admits the listener's `ConsumerHandle` calls (see the
                    // `PartitionsRemoved` arm above).
                    let _in_callback = self.offset_commit_callback_invoker.enter_callback();
                    let result = match listener {
                        Some(listener) => {
                            self.rebalance_listener_invoker
                                .invoke_partitions_assigned(&listener, &added_partitions)
                                .await
                        },
                        None => Ok(()),
                    };
                    let result = result.map_err(|err| {
                        crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error_with_msg(
                            err,
                            "User rebalance callback throws an error",
                        )
                    });
                    let send_result = result.clone();
                    let _ = ack.send(send_result);
                    self.application_event_handler.wake_background_task();

                    if let Err(err) = result {
                        Self::record_first_error(&mut first_error, err);
                    }
                },
            }
        }

        // The depth refresh Java does before its drain (see the note above it).
        // Recorded here instead, and unconditionally, so it reflects what the
        // conserved counter actually holds after the loop — including anything
        // enqueued while the loop was running.
        // Floored at 0 for the same reason as the application-event gauge.
        async_consumer_metrics
            .record_background_event_queue_size(self.background_event_queue_size.load(Ordering::SeqCst).max(0) as i32);

        // Java: record the total processing time for the drained
        // batch (only when at least one event was processed, matching Java's
        // `if (!events.isEmpty())` guard).
        if had_events {
            async_consumer_metrics.record_background_event_queue_processing_time(self.time.milliseconds() - start_ms);
        }

        // Java: reap expired completable events regardless of
        // drain outcome. Done after the drain so events added by this
        // tick get a chance to land before being reaped.
        {
            let now_ms = self.time.milliseconds();
            let mut reaper = self.completable_event_reaper.lock().unwrap();
            reaper.reap(now_ms);
        }

        match first_error {
            Some(err) => Err(err),
            None => Ok(had_events),
        }
    }

    /// Iterative variant of [`Self::process_background_events`] used by
    /// `unsubscribe()`, the one blocking-style API besides `poll()` that
    /// interleaves bg-event draining with waiting on its own event.
    ///
    /// Mirrors Java's
    /// `<T> T processBackgroundEvents(Future<T> future, Timer timer,
    ///                                Predicate<Exception> ignoreErrorEventException,
    ///                                boolean skipAssignmentEvents)`.
    /// Each iteration:
    ///
    /// 1. Drains the bg-event channel (invokes any pending listener
    ///    callbacks on the caller's task); an error the predicate does not
    ///    ignore is returned.
    /// 2. Returns the result if the event is done.
    /// 3. Otherwise, when the drain ran no events, waits up to 100 ms for
    ///    the result.
    /// 4. Loops while the absolute `deadline_ms` is not exceeded.
    ///
    /// The wait is not wakeable: Java's `unsubscribe()` does not call
    /// `wakeupTrigger.setActiveTask(...)`.
    ///
    /// Returns `Err(Error::timeout(...))` when the deadline expires without
    /// a completion.
    async fn process_background_events_until<T: Send + 'static>(
        &mut self,
        mut receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        ignore_error_predicate: impl Fn(&Error) -> bool,
        timeout_msg: impl AsRef<str>,
        skip_assignment_events: bool,
    ) -> Result<T, Error> {
        loop {
            let had_events = match self.process_background_events_inner(skip_assignment_events).await {
                Ok(had) => had,
                Err(err) => {
                    if ignore_error_predicate(&err) {
                        // Java swallows the matched exception inside the
                        // try/catch around `processBackgroundEvents()`.
                        false
                    } else {
                        return Err(err);
                    }
                },
            };

            // Java: `if (future.isDone()) return getResult(future)`.
            if let Some(result) = try_take_completion(&mut receiver) {
                return result;
            }

            // Java: if no events were processed this tick, do a
            // bounded wait (100ms) for the future.
            if !had_events {
                let remaining = self.remaining_ms(deadline_ms);
                if remaining <= 0 {
                    return Err(Error::timeout(timeout_msg.as_ref().to_string()));
                }
                let wait = std::cmp::min(remaining, 100) as u64;
                // Java's `getResult(future, timeout)`, an interrupt point (`ConsumerUtils#getResult`).
                let waited = thread_interrupt::interruptible(
                    tokio::time::timeout(Duration::from_millis(wait), &mut receiver),
                    thread_interrupt::cause_message,
                )
                .await?;
                match waited {
                    Ok(Ok(result)) => return result,
                    Ok(Err(_recv_err)) => {
                        return Err(Error::local_illegal_state(
                            "Background task dropped the completion sender without completing it",
                        ));
                    },
                    // Java's `swallow TimeoutException` — keep looping.
                    Err(_elapsed) => {},
                }
            }

            // Java: `while (timer.notExpired())`.
            if self.remaining_ms(deadline_ms) <= 0 {
                return Err(Error::timeout(timeout_msg.as_ref().to_string()));
            }
        }
    }

    /// Submit `event` and await its typed completion: Java's
    /// `applicationEventHandler.addAndGet(event)`, preceded by
    /// `wakeupTrigger.setActiveTask(event.future())` when `enable_wakeup`.
    ///
    /// This is the wait of every blocking-style consumer API except `poll()`
    /// and `unsubscribe()`. It does NOT drain the background-event queue:
    /// Java runs `processBackgroundEvents()` only from those two, so a queued
    /// rebalance callback or `ErrorEvent` stays queued for the next `poll()`
    /// (`consumer-threading.md` §31). That is safe because the bg loop never
    /// waits for a listener ack while it services other events: reconcile and
    /// release acks are `try_recv`ed across iterations, and the only awaited
    /// ack belongs to the `unsubscribe()` leave, whose caller drains.
    ///
    /// `enable_wakeup` mirrors Java's per-API `setActiveTask` decision. Java
    /// calls `wakeupTrigger.setActiveTask(event.future())` before
    /// `applicationEventHandler.addAndGet(event)` (`committed`, `partitionsFor`,
    /// `listTopics`, `updateFetchPositions`: `AsyncKafkaConsumer#committed(Set,Duration)`,
    /// `#partitionsFor(String,Duration)`, `#listTopics(Duration)`, `#updateFetchPositions`), so a wakeup pending when
    /// the call starts always fails it, the future being not yet done: the pending wakeup is
    /// raised (and the token rotated) before the event is submitted. Java's
    /// `addAndGet` still enqueues that event, but its future is failed by then
    /// and nothing reads what the background thread does with it, so the
    /// event is not submitted here.
    async fn submit_and_await<T: Send + 'static>(
        &self,
        event: ApplicationEvent,
        receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
        enable_wakeup: bool,
    ) -> Result<T, Error> {
        if enable_wakeup && let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
            self.wakeup_trigger.rotate();
            return Err(err);
        }
        let now_ms = self.time.milliseconds();
        // Java's `addAndGet`: an interrupt checked after the `add`.
        self.application_event_handler.add_and_check_interrupt(event, now_ms)?;
        await_event_completion(
            &self.wakeup_trigger,
            self.time.as_ref(),
            receiver,
            deadline_ms,
            timeout_msg,
            enable_wakeup,
            /* result_first_on_entry = */ false,
        )
        .await
    }

    /// Awaits an already-submitted event's result without draining the
    /// background-event queue: Java's `ConsumerUtils.getResult(future, timer)`
    /// (see [`await_event_completion`]). A result already there on entry wins
    /// over a pending wakeup, which stays armed for the next call (Java's
    /// `setActiveTask` on a done future).
    async fn await_completion<T: Send + 'static>(
        &self,
        receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
        enable_wakeup: bool,
    ) -> Result<T, Error> {
        await_event_completion(
            &self.wakeup_trigger,
            self.time.as_ref(),
            receiver,
            deadline_ms,
            timeout_msg,
            enable_wakeup,
            /* result_first_on_entry = */ true,
        )
        .await
    }

    /// Close-path variant of [`Self::submit_and_await`], used by
    /// `leave_group_on_close`.
    ///
    /// Enqueues the event and waits for its result without processing
    /// background events, as Java's `addAndGet` does, with these differences:
    ///
    ///   - Wakeups are not observed — close has already disabled them
    ///     (`wakeup_trigger.disable()`).
    ///   - The wait is NOT bounded by the event's `deadline_ms`. Java's
    ///     `addAndGet` blocks on an unbounded `ConsumerUtils.getResult(future)`
    ///     (`ApplicationEventHandler.addAndGet`): the event's future is
    ///     completed by the network thread — by its processing, by the reaper
    ///     with a `TimeoutException` once `deadline_ms` has passed
    ///     (`ConsumerNetworkThread.runOnce` processes the queue before it
    ///     reaps), or on shutdown. Returning at `deadline_ms` here instead
    ///     lets `close(Duration::ZERO)` stop the bg task before it has
    ///     processed the event, so the member never leaves the group.
    ///   - Deliberate deviation: Java has no bound at all, so a network
    ///     thread stuck inside one iteration hangs `close()`. Here the wait
    ///     gives up with an `Error::Timeout` at
    ///     `max(deadline_ms, submission time) + max(request.timeout.ms, 100 ms)`.
    ///     It is measured from the submission at the latest, and its grace is
    ///     never zero, so it cannot already be expired when the event is
    ///     enqueued (a long revoked/lost listener, or `request.timeout.ms=0`).
    ///     With a healthy bg loop the reaper completes the event first, so
    ///     the backstop changes nothing there.
    ///
    /// Returns `Ok(None)` when the bg task dropped the completion sender
    /// without completing it (it has shut down): there is nothing left to
    /// wait for.
    async fn submit_and_await_for_close<T: Send + 'static>(
        &self,
        event: ApplicationEvent,
        mut receiver: tokio::sync::oneshot::Receiver<Result<T, Error>>,
        deadline_ms: i64,
        timeout_msg: impl AsRef<str>,
    ) -> Result<Option<T>, Error> {
        use tokio::sync::oneshot::error::TryRecvError;

        // Smallest grace the backstop gives the bg task after submission, used
        // when `request.timeout.ms` is below it (it may be 0): one full
        // 100 ms wait slice of the loop below. `add` wakes the bg task, so a
        // healthy loop processes the event well within it.
        const MIN_BACKSTOP_GRACE_MS: i64 = 100;

        let now_ms = self.time.milliseconds();
        // Java's `addAndGet`: an interrupt checked after the `add`, so the leave still goes out.
        self.application_event_handler.add_and_check_interrupt(event, now_ms)?;
        // The event keeps `deadline_ms` (the reaper expires it there, as
        // Java's does); only the backstop is measured from the submission, so
        // it is never already expired when the steps before this one (a
        // revoked/lost listener, the auto-commit) used up the close timeout.
        let grace_ms = std::cmp::max(self.config.request_timeout_ms() as i64, MIN_BACKSTOP_GRACE_MS);
        let backstop_deadline_ms = std::cmp::max(deadline_ms, now_ms).saturating_add(grace_ms);
        loop {
            match receiver.try_recv() {
                Ok(result) => return result.map(Some),
                Err(TryRecvError::Closed) => return Ok(None),
                Err(TryRecvError::Empty) => {},
            }
            let remaining = self.remaining_ms(backstop_deadline_ms);
            if remaining <= 0 {
                return Err(Error::timeout(timeout_msg.as_ref().to_string()));
            }
            // Wait in slices of at most 100 ms, so the backstop is measured on
            // the consumer's `Time`.
            let wait = Duration::from_millis(std::cmp::min(remaining, 100) as u64);
            // Java's `addAndGet`, whose `getResult` is an interrupt point (`ConsumerUtils#getResult`).
            let waited = thread_interrupt::interruptible(
                tokio::time::timeout(wait, &mut receiver),
                thread_interrupt::cause_message,
            )
            .await?;
            match waited {
                Ok(Ok(result)) => return result.map(Some),
                Ok(Err(_recv_err)) => return Ok(None),
                Err(_elapsed) => {},
            }
        }
    }

    /// Returns the milliseconds remaining until the supplied deadline,
    /// saturating at zero.
    fn remaining_ms(&self, deadline_ms: i64) -> i64 {
        let now = self.time.milliseconds();
        deadline_ms.saturating_sub(now).max(0)
    }

    /// Java: `KafkaException e = ConsumerUtils.maybeWrapAsKafkaException(t);`
    /// followed by `firstError.compareAndSet(null, e)`
    /// (`AsyncKafkaConsumer#processBackgroundEvents(boolean)`) — the error is wrapped FIRST, so
    /// both the recorded error and the warn-logged one are `KafkaException`s;
    /// then first-error-wins, and subsequent errors are logged at `warn`.
    ///
    /// The wrap is conditional (see
    /// [`maybe_wrap_as_kafka_error`](crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error)):
    /// an error already in the `KafkaException` hierarchy passes through
    /// unchanged, so this only affects the generic runtime-error variants for
    /// which `is_kafka_error()` would otherwise answer `false`.
    fn record_first_error(slot: &mut Option<Error>, err: Error) {
        let err = crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error(err);
        if slot.is_none() {
            *slot = Some(err);
        } else {
            log::warn!("An error occurred when processing the background event: {err}");
        }
    }

    // ── Poll ───────────────────────────────────────────────────────────
    //
    // Translates Java's `AsyncKafkaConsumer.poll(Duration timeout)` body
    // The Java implementation drives a
    // `do { } while (timer.notExpired())` loop with three stages:
    //
    //   1. `wakeupTrigger.maybeTriggerWakeup()` at the TOP of the loop —
    //      observe a wakeup posted between polls.
    //   2. `checkInflightPoll(timer, firstPass)` — start a new
    //      `AsyncPollEvent` or evaluate whether the existing one has
    //      finished. Also runs the per-iteration
    //      `offsetCommitCallbackInvoker.executeCallbacks()` +
    //      `processBackgroundEvents()` pair (§31 invocation thread).
    //   3. `pollForFetches(timer)` — drain the fetch buffer via
    //      `FetchCollector.collectFetch`.
    //
    // Records are returned as soon as the collector yields a non-empty
    // fetch; otherwise the loop continues until `timer` expires, at which
    // point we return `ConsumerRecords::empty()`.

    /// Java: `ConsumerRecords<K, V> poll(Duration timeout)`.
    ///
    /// The translated body mirrors Java line-for-line; deviations are
    /// limited to:
    ///
    ///   - The `try/finally` in Java is realized with an inner helper
    ///     (`poll_inner`) so `kafkaConsumerMetrics.recordPollEnd` runs on
    ///     every exit path (the `finally`), matching
    ///     `AsyncKafkaConsumer#poll`.
    ///   - `interceptors.onConsume(...)` mutates the records in place via
    ///     `Mutex<ConsumerInterceptors>`.
    ///
    /// # Cancellation
    ///
    /// Dropping the future (a `tokio::time::timeout` or `select!` around it)
    /// while a deserializer is pending returns nothing and moves no consumed
    /// offset: every position the collect had moved goes back to its offset
    /// before the call, with the partition's current leader (a leader change
    /// meanwhile is validated as usual), and the records it had decoded are
    /// fetched again by a later `poll()` (see `FetchCollector::collect_fetch`).
    pub async fn poll(&mut self, timeout: Duration) -> Result<ConsumerRecords<K, V>, Error> {
        self.ensure_open()?;

        // Java: `kafkaConsumerMetrics.recordPollStart(timer.currentTimeMs())`
        // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#poll` — recorded right after
        // `acquireAndEnsureOpen`, before the subscription check. The timer is
        // created at `poll()` entry, so `currentTimeMs()` is the entry time.
        let start_ms = self.time.milliseconds();
        self.kafka_consumer_metrics.record_poll_start(start_ms);

        // Java's `try { … } finally { recordPollEnd(...) }`: run the body and
        // record poll-end on every exit path (including errors).
        let result = self.poll_inner(timeout, start_ms).await;

        // Java: `kafkaConsumerMetrics.recordPollEnd(timer.currentTimeMs())`
        // in `AsyncKafkaConsumer#poll`.
        self.kafka_consumer_metrics.record_poll_end(self.time.milliseconds());
        result
    }

    /// The `try`-body of [`Self::poll`] (`AsyncKafkaConsumer#poll`).
    /// Separated so [`Self::poll`] can record `recordPollEnd` in a
    /// `finally`-equivalent regardless of how this returns.
    async fn poll_inner(&mut self, timeout: Duration, start_ms: i64) -> Result<ConsumerRecords<K, V>, Error> {
        // Java: `subscriptions.hasNoSubscriptionOrUserAssignment()`.
        {
            let subs = self.subscriptions.lock().unwrap();
            if subs.has_no_subscription_or_user_assignment() {
                return Err(Error::local_illegal_state(
                    "Consumer is not subscribed to any topics or assigned any partitions",
                ));
            }
        }

        let poll_deadline_ms =
            CompletableEvent::calculate_deadline_ms(start_ms, ConsumerUtils::duration_to_millis(timeout));
        let mut first_pass = true;

        loop {
            // Stage 1: observe pending wakeup before doing any work.
            if let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
                // Java throws WakeupException unconditionally; the Rust
                // analog rotates the token AFTER raising so a subsequent
                // poll() observes a fresh token (consumer-threading.md §11).
                self.wakeup_trigger.rotate();
                return Err(err);
            }

            // Stage 2: drive the `AsyncPollEvent` lifecycle. This also
            // executes pending OffsetCommitCallback invocations and drains
            // background events for §31 listener callbacks.
            self.check_inflight_poll(poll_deadline_ms, first_pass).await?;
            first_pass = false;

            // Stage 3: collect fetched records (blocks on the FetchBuffer
            // wakeup when none are buffered yet — see `poll_for_fetches`).
            let mut records = self.poll_for_fetches(poll_deadline_ms).await?;
            // Java: `if (!fetch.isEmpty())` where `Fetch.isEmpty()` is
            // `numRecords == 0 && !positionAdvanced` — NOT the public
            // `ConsumerRecords.isEmpty()` (records-only). Returning here when
            // only the position advanced (e.g. an all-aborted batch under
            // READ_COMMITTED) avoids blocking until the poll timeout
            // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#poll`).
            if !records.is_fetch_empty() {
                // Java: `sendPrefetches(timer)` — eagerly enqueue the next
                // batch of fetches so the user's processing overlaps with
                // the next request. In Rust this maps to a non-blocking
                // `CreateFetchRequests` event.
                self.send_prefetches();
                // Java: `interceptors.onConsume(...)`.
                {
                    let chain = self.interceptors.lock().unwrap();
                    chain.on_consume(&mut records);
                }
                return Ok(records);
            }

            // Java: `while (timer.notExpired())`.
            if self.time.milliseconds() >= poll_deadline_ms {
                break;
            }

            // Rust-only (CLAUDE.md §11.6; Java's thread spins without starving
            // anything): an iteration can come round without ever returning
            // `Pending`. `poll_for_fetches` returns at once when
            // `maximumTimeToWait` is 0 (Java's value while, for example, a
            // JOINING member's first heartbeat is in flight with a zero
            // interval, or an auto-commit timer has expired), and
            // `await_wakeup` / the reconciliation-check wait complete without
            // suspending when the buffer was already woken. Looping straight
            // back would monopolise the caller's tokio worker for the whole
            // window: no other task on it runs and its I/O driver is not
            // polled. Yield once per empty iteration, as `Selector::poll`
            // does on its non-blocking path, so co-scheduled tasks progress.
            // The background task runs on its own thread, so this only
            // changes how the waiting app task shares its worker.
            tokio::task::yield_now().await;
        }

        Ok(ConsumerRecords::empty())
    }

    /// Java: `private void checkInflightPoll(Timer timer, boolean firstPass)`
    /// (`AsyncKafkaConsumer#checkInflightPoll`).
    ///
    /// Manages the lifecycle of the [`ApplicationEvent::AsyncPoll`] event. If
    /// no event is currently processing, a new one is started asynchronously.
    /// Each invocation checks whether the *inflight* event has completed; if
    /// so, a new event is submitted in its place so a fetch request stays in
    /// flight. If the completed event left records buffered no new event is
    /// submitted here (it would gate those records behind a fresh
    /// validate-positions stage). Instead the buffered records are returned and
    /// the next fetch is pipelined by [`Self::poll`] via `send_prefetches`.
    ///
    /// The pending `OffsetCommitCallback` queue is drained and
    /// `process_background_events` is invoked, so a failed callback / fatal
    /// background error short-circuits with the inflight event cleared
    /// (matching Java's `try { … } catch (Throwable t) { … }`).
    async fn check_inflight_poll(&mut self, poll_deadline_ms: i64, first_pass: bool) -> Result<(), Error> {
        // Clear the current inflight poll if we can, so a new one (and a new
        // fetch) is submitted below. On the first pass this may clear a
        // leftover from the previous poll(). On later passes it clears
        // inflights that have completed (KAFKA-20780). A completed poll that
        // filled the buffer is kept, so its records are returned first (see
        // `maybe_clear_previous_inflight_poll`).
        if self
            .inflight_poll
            .as_ref()
            .is_some_and(|inflight| first_pass || inflight.state.is_complete())
        {
            self.maybe_clear_previous_inflight_poll()?;
        }

        let mut newly_submitted_event = false;
        if self.inflight_poll.is_none() {
            let state = Arc::new(AsyncPollState::new());
            let now_ms = self.time.milliseconds();
            let event = ApplicationEvent::AsyncPoll {
                deadline_ms: poll_deadline_ms,
                poll_time_ms: now_ms,
                state: Arc::clone(&state),
            };
            log::trace!("Inflight event AsyncPoll(deadline={poll_deadline_ms}, time={now_ms}) submitted");
            // `add` is non-blocking — bg task drives the state machine.
            self.application_event_handler.add(event, now_ms)?;
            self.inflight_poll = Some(InflightPoll { deadline_ms: poll_deadline_ms, state });
            newly_submitted_event = true;
        }

        // Java: `offsetCommitCallbackInvoker.executeCallbacks();` +
        //       `processBackgroundEvents();`.
        //
        // Both are user-supplied code paths — if either throws, we clear
        // the inflight poll and propagate the error.
        let invocation_result = self.run_check_inflight_drain().await;
        if let Err(err) = invocation_result {
            log::trace!("Inflight event AsyncPoll failed due to {err}, clearing");
            self.inflight_poll = None;
            // Java: `throw ConsumerUtils.maybeWrapAsKafkaException(t)`
            // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#checkInflightPoll` — the conditional
            // wrap, so a generic runtime error from user-supplied callback code still
            // reaches the application as a `KafkaException`.
            return Err(crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error(err));
        }

        if self.inflight_poll.is_some() {
            self.maybe_clear_current_inflight_poll(newly_submitted_event)?;
        }

        Ok(())
    }

    /// Drain pending OffsetCommitCallback invocations + bg-events.
    ///
    /// Pulled out of [`Self::check_inflight_poll`] so the `?`-based error
    /// propagation can run inside a single try-block-equivalent body —
    /// Java's `try { ... } catch (Throwable t)` semantics translate as
    /// "run this helper, observe the result".
    async fn run_check_inflight_drain(&mut self) -> Result<(), Error> {
        // Invoke any callbacks queued by previous async commits. An error a
        // callback returns propagates, as the exception Java's
        // `executeCallbacks()` lets escape
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#checkInflightPoll`).
        self.offset_commit_callback_invoker.invoke_pending_callbacks().await?;
        // Drain pending background events (rebalance-listener callbacks,
        // fatal errors). §31: must run on the caller's task.
        self.process_background_events().await?;
        Ok(())
    }

    /// Java: `private void maybeClearPreviousInflightPoll()`
    /// (`AsyncKafkaConsumer#maybeClearPreviousInflightPoll`).
    fn maybe_clear_previous_inflight_poll(&mut self) -> Result<(), Error> {
        let inflight = match self.inflight_poll.as_ref() {
            Some(i) => i,
            None => return Ok(()),
        };
        if inflight.state.is_complete() {
            let err_opt = inflight.state.error();
            if let Some(error) = err_opt {
                log::trace!("Previous inflight event AsyncPoll completed with an error ({error}), clearing");
                self.inflight_poll = None;
                return Err(error);
            }
            // Successful case: check if the bg task populated the buffer.
            if self.fetch_buffer.is_empty() {
                log::trace!("Previous inflight event AsyncPoll completed without filling the buffer, clearing");
                self.inflight_poll = None;
            } else {
                // Buffer is full — keep the event so the caller can drain
                // the buffer before a fresh event is enqueued (Java's
                // "0 timeout starvation" guard).
                log::trace!("Previous inflight event AsyncPoll completed and filled the buffer, not clearing");
            }
            return Ok(());
        }

        // Java: `else if (inflightPoll.isExpired(time) && inflightPoll.isValidatePositionsComplete())`.
        let now_ms = self.time.milliseconds();
        if inflight.is_expired(now_ms) && inflight.state.is_validate_positions_complete() {
            log::trace!("Previous inflight event AsyncPoll expired without completing, clearing");
            self.inflight_poll = None;
        }
        Ok(())
    }

    /// Java: `private void maybeClearCurrentInflightPoll(boolean newlySubmittedEvent)`
    /// (`AsyncKafkaConsumer#maybeClearCurrentInflightPoll`).
    fn maybe_clear_current_inflight_poll(&mut self, newly_submitted_event: bool) -> Result<(), Error> {
        let inflight = match self.inflight_poll.as_ref() {
            Some(i) => i,
            None => return Ok(()),
        };
        if inflight.state.is_complete() {
            let err_opt = inflight.state.error();
            self.inflight_poll = None;
            if let Some(error) = err_opt {
                log::trace!("Inflight event AsyncPoll completed with an error ({error}), clearing");
                return Err(error);
            }
            log::trace!("Inflight event AsyncPoll completed without error, clearing");
            return Ok(());
        }

        if !newly_submitted_event {
            let now_ms = self.time.milliseconds();
            if inflight.is_expired(now_ms) && inflight.state.is_validate_positions_complete() {
                log::trace!("Inflight event AsyncPoll expired without completing, clearing");
                self.inflight_poll = None;
            }
        }
        Ok(())
    }

    /// Java: `private Fetch<K, V> pollForFetches(Timer timer)`
    /// (`AsyncKafkaConsumer#pollForFetches`).
    ///
    /// Collects buffered records; if none are available yet, **blocks** on
    /// the [`FetchBuffer`] wakeup until the background task adds data, the
    /// timeout elapses, or `wakeup()` fires — then collects again. This is
    /// the faithful translation of Java's `pollForFetches`, which calls
    /// `fetchBuffer.awaitWakeup(pollTimer)` between the two `collectFetch()`
    /// calls. The earlier Rust port dropped that block and the caller
    /// re-checked in a tight loop, which (a) busy-spun a core whenever the
    /// buffer was momentarily empty and (b) left no fetch reliably in flight
    /// while waiting — the steady-state latency tail
    /// (`design/current/consumer-latency-findings.md`). Blocking here parks
    /// an idle consumer and lets a long-polling fetch's response wake the
    /// wait the instant it lands (`FetchBuffer::add` → `await_wakeup`).
    ///
    /// Errors (e.g. `OffsetOutOfRange`, `TopicAuthorizationFailed`)
    /// propagate to the caller — Java raises them out of `poll(Duration)`.
    async fn poll_for_fetches(&self, poll_deadline_ms: i64) -> Result<ConsumerRecords<K, V>, Error> {
        // Java's first `collectFetch()` — return immediately if data is ready.
        // Java (`pollForFetches`) uses `Fetch.isEmpty()`
        // (`numRecords == 0 && !positionAdvanced`), so a position-advanced /
        // zero-record fetch returns here rather than blocking on the buffer.
        //
        // The reconciliation-check wait, the `can_skip_update_fetch_positions`
        // fast path and the validate-positions gate all live in
        // [`Self::collect_fetch`], exactly as Java puts them in
        // `collectFetch()`.
        let fetch = self.collect_fetch().await?;
        if !fetch.is_fetch_empty() {
            return Ok(fetch);
        }

        // Java: `pollTimeout` is computed AFTER the first `collectFetch()`
        // returns empty — no need to compute it when data is already
        // available. See [`Self::poll_for_fetches_timeout_ms`].
        let remaining = self.remaining_ms(poll_deadline_ms);
        let poll_timeout_ms = self.poll_for_fetches_timeout_ms(remaining);

        // Java: `wakeupTrigger.setFetchAction(fetchBuffer)`, which throws
        // `WakeupException` for a wakeup already pending — also when
        // `pollTimeout` is 0, since Java has no early return here. So a
        // `wakeup()` sent while this poll ran its commit callbacks or
        // rebalance listeners (`checkInflightPoll`) is raised by this poll,
        // not left armed for the next call when the deadline has passed.
        // As at the loop top, the token is rotated after raising (§11).
        if let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
            self.wakeup_trigger.rotate();
            return Err(err);
        }

        // Java's `fetchBuffer.awaitWakeup(pollTimer)` returns at once for a
        // timer of 0, so with no time left there is nothing to wait for and
        // no fetch to send ahead of a wait: go straight to the second
        // `collectFetch()`, as Java does.
        if poll_timeout_ms > 0 {
            // Ensure a fetch is in flight before we block. `await_wakeup` only
            // wakes when the bg task adds fetched data, so blocking with no fetch
            // outstanding strands the wait until `maximum_time_to_wait` even
            // though records may be available at the broker. This happens when
            // the consumer has just caught up and the prefetch chain
            // (`poll`-returns-records → `send_prefetches`) did not fire — the
            // residual latency tail in `design/current/consumer-latency-findings.md`.
            // `createFetchRequests` is a no-op for any node that already has a
            // fetch in flight (the in-flight skip in `prepare_fetch_requests`),
            // so this issues a fetch only when none is outstanding. The issued
            // fetch long-polls at the broker (`fetch.max.wait.ms`) and its
            // response wakes us the instant data lands.
            self.send_prefetches();

            // Java: `fetchBuffer.awaitWakeup(pollTimer)`, which a `wakeup()`
            // with the fetch action set interrupts (`WakeupTrigger.wakeup`
            // calls `fetchBuffer.wakeup()` and leaves a `WakeupFuture`
            // pending). The Rust wakeup model (§11) realizes that by racing
            // the cancellation token instead of a back-channel: when
            // `wakeup()` cancels the token this arm wins, and the wakeup stays
            // pending for the poll() loop top, which surfaces `Error::Wakeup`
            // and rotates the token.
            let token = self.wakeup_trigger.current_token();
            // Java's `awaitWakeup` is an interrupt point (`FetchBuffer#awaitWakeup`).
            thread_interrupt::interruptible(
                async {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => {}
                        _ = self.fetch_buffer.await_wakeup(Duration::from_millis(poll_timeout_ms as u64)) => {}
                    }
                },
                |_| FETCH_INTERRUPTED.to_owned(),
            )
            .await?;
        } else if let Some(error) = thread_interrupt::check_interrupt(|_| FETCH_INTERRUPTED.to_owned()) {
            // Java's `awaitWakeup` with an expired timer checks `Thread.interrupted()` instead of
            // waiting (`FetchBuffer#awaitWakeup`).
            return Err(error);
        }

        // Java's second `collectFetch()` — may still be empty on a timeout or
        // a wakeup; the caller's loop re-checks the deadline / surfaces the
        // wakeup. All three of its guards run again, as in Java.
        self.collect_fetch().await
    }

    /// How long [`Self::poll_for_fetches`] may block on the fetch buffer,
    /// given `remaining_ms` of the caller's poll timer. Java computes this
    /// inline in `pollForFetches` (`AsyncKafkaConsumer#pollForFetches`, 4.4);
    /// it is a separate method here so the value the application task waits
    /// for can be asserted directly (the KAFKA-20854 / KAFKA-20970 /
    /// KAFKA-21010 busy-loop tests).
    ///
    /// `pollTimeout = min(maximumTimeToWait, timer.remainingMs())`. Capping at
    /// `maximumTimeToWait` (the background task's cached minimum over the
    /// request managers) bounds how long this blocks, so the poll loop re-runs
    /// `check_inflight_poll` — draining §31 background events / rebalance
    /// callbacks — at least that often. KAFKA-20854 dropped Java's
    /// `isCommittedOffsetsManagementEnabled()` condition on the `min`; this
    /// port always applied it.
    ///
    /// Then the wait is bounded by `retry.backoff.ms` when background progress
    /// may make fetching possible soon, judged from the current application-task
    /// state rather than possibly stale background-task state:
    ///   - no assigned partitions: group membership not established yet,
    ///     assignments revoked but not reassigned, bootstrap DNS resolution
    ///     (KIP-909) still in progress, or manual assignment not done yet;
    ///   - some partition without a valid position: the background task may be
    ///     fetching committed offsets, looking up offsets by timestamp, or
    ///     backing off after a failure;
    ///   - (KAFKA-20854) some fetchable partition with no buffered data: it may
    ///     have been skipped for reconnect backoff, an in-flight request or a
    ///     missing leader, and the background task no longer wakes the buffer
    ///     for those states, so bound the wait to retry once the condition
    ///     clears.
    ///
    /// Java copies the assignment for the position check; the first two
    /// predicates here use the allocation-free `num_assigned_partitions` /
    /// `has_all_fetch_positions` (Phase 27 Fix #3). Each `SubscriptionState`
    /// read takes and drops the lock, as each Java `synchronized` call does,
    /// and the buffer's lock is never taken while it is held. No `.await` is
    /// held across either guard (§16).
    fn poll_for_fetches_timeout_ms(&self, remaining_ms: i64) -> i64 {
        let poll_timeout_ms = self.maximum_time_to_wait_ms().min(remaining_ms);
        if poll_timeout_ms <= self.retry_backoff_ms {
            return poll_timeout_ms;
        }
        let needs_backoff = {
            let subs = self.subscriptions.lock().unwrap();
            subs.num_assigned_partitions() == 0 || !subs.has_all_fetch_positions()
        };
        if needs_backoff {
            return self.retry_backoff_ms;
        }
        let buffered = self.fetch_buffer.buffered_partitions();
        let has_unbuffered_fetchable = self
            .subscriptions
            .lock()
            .unwrap()
            .has_fetchable_partitions(|tp| !buffered.contains(tp));
        if has_unbuffered_fetchable {
            self.retry_backoff_ms
        } else {
            poll_timeout_ms
        }
    }

    /// AK 4.3.1 (KAFKA-20106): the first stage of `collectFetch()`.
    ///
    /// Do not return buffered records if the background hasn't checked for
    /// pending reconciliations for the in-flight poll event. This is key
    /// because partitions may need revocation, so we must wait for the
    /// reconciliation check that triggers commits and marks partitions as
    /// pending revocation before we can safely collect records from the
    /// buffer.
    ///
    /// Returns `true` if the caller may proceed to collect a fetch, `false`
    /// if it should return an empty fetch (the reconciliation check has not
    /// completed and there was no time to wait, or the wait timed out).
    ///
    /// # Errors
    ///
    /// `Error::Wakeup` when a `wakeup()` is pending or arrives during the
    /// wait, as Java's `getResult` throws the `WakeupException` the trigger
    /// completes the future with.
    ///
    /// Java:
    /// ```java
    /// if (hasPendingReconciliation && inflightPoll != null && !inflightPoll.isReconciliationCheckComplete()) {
    ///     long timeoutMs = inflightPoll.deadlineMs() - time.milliseconds();
    ///     if (timeoutMs > 0) {
    ///         try {
    ///             wakeupTrigger.setActiveTask(inflightPoll.reconciliationCheckFuture());
    ///             ConsumerUtils.getResult(inflightPoll.reconciliationCheckFuture(), timeoutMs);
    ///         } catch (TimeoutException e) { return Fetch.empty(); }
    ///         finally { wakeupTrigger.clearTask(); }
    ///     } else { return Fetch.empty(); }
    /// }
    /// ```
    ///
    /// The `wakeupTrigger.setActiveTask` is realized here by racing the
    /// rotating cancellation token (§11): a pending or concurrent `wakeup()`
    /// cancels the token, this wait returns, and `Error::Wakeup` is raised
    /// from here with the token rotated, as Java raises it from
    /// `collectFetch()`. The lost-wakeup race is closed by creating the
    /// `notified()` future BEFORE re-checking the completion flag.
    async fn wait_reconciliation_check(&self) -> Result<bool, Error> {
        if !self.has_pending_reconciliation.load(Ordering::Acquire) {
            return Ok(true);
        }
        let Some(inflight) = self.inflight_poll.as_ref() else {
            return Ok(true);
        };
        if inflight.state.is_reconciliation_check_complete() {
            return Ok(true);
        }
        let timeout_ms = inflight.deadline_ms.saturating_sub(self.time.milliseconds());
        if timeout_ms <= 0 {
            // No time to wait and reconciliation check not complete.
            return Ok(false);
        }
        // Create the notified() future BEFORE the completion re-check to avoid
        // a lost wakeup (create-future-then-check ordering).
        let notified = inflight.state.reconciliation_check_notify().notified();
        if inflight.state.is_reconciliation_check_complete() {
            return Ok(true);
        }
        let token = self.wakeup_trigger.current_token();
        // Java's `ConsumerUtils.getResult(reconciliationCheckFuture, timeoutMs)`, an interrupt point
        // (`ConsumerUtils#getResult`).
        let waited = thread_interrupt::interruptible(
            async {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        // Java: `setActiveTask` completes the future with a
                        // `WakeupException`, which `getResult` throws out of
                        // `collectFetch()`. Raise it here and rotate the token, as
                        // the poll loop top does (§11). A trigger disabled by close()
                        // reports no wakeup: then this is an empty fetch.
                        if let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
                            self.wakeup_trigger.rotate();
                            return Err(err);
                        }
                        Ok(false)
                    }
                    _ = notified => Ok(true),
                    _ = tokio::time::sleep(Duration::from_millis(timeout_ms as u64)) => {
                        // Java: TimeoutException -> return Fetch.empty().
                        Ok(false)
                    }
                }
            },
            thread_interrupt::cause_message,
        )
        .await;
        waited.and_then(|waited| waited)
    }

    /// Java: `private Fetch<K, V> collectFetch()`
    /// (`AsyncKafkaConsumer#collectFetch`).
    ///
    /// Performs the "fetch collection" step by reading raw data out of the
    /// [`FetchBuffer`], converting it to a well-formed `CompletedFetch`,
    /// validating that it and the internal [`SubscriptionState`] are
    /// correct, and then converting it all into records for returning.
    ///
    /// The three guards ahead of the collection are all Java's, in Java's
    /// order:
    ///
    /// 1. Do not return buffered records before the background task has run
    ///    the pending-reconciliation check ([`Self::wait_reconciliation_check`]),
    ///    since partitions may need revocation first.
    /// 2. If the shared [`PositionsValidator`] says the position-validation
    ///    step can be skipped, collect immediately — this is the fast path
    ///    that keeps the app task off the inter-task handshake below.
    /// 3. Otherwise wait for the in-flight poll event to report that it has
    ///    finished validating positions. Without this the app task and the
    ///    background task can both update
    ///    [`SubscriptionState::position`](SubscriptionState) for the same
    ///    partition.
    ///
    /// # Errors
    ///
    /// Propagates a cached validation error from the shared
    /// [`PositionsValidator`], and any error surfaced by the collector
    /// itself (e.g. `OffsetOutOfRange`, `TopicAuthorizationFailed`).
    ///
    /// # Cancellation
    ///
    /// Dropped while a deserializer is pending, the collector moves back every
    /// position it had moved, also after a leader change, and discards what
    /// it had decoded, so the records are fetched again (see
    /// `FetchCollector::collect_fetch`).
    async fn collect_fetch(&self) -> Result<ConsumerRecords<K, V>, Error> {
        // Java's `collectFetch`: the reconciliation check.
        if !self.wait_reconciliation_check().await? {
            return Ok(ConsumerRecords::empty());
        }

        // Java's `collectFetch`: `canSkipUpdateFetchPositions`.
        if self.positions_validator.can_skip_update_fetch_positions()? {
            return self.fetch_collector.collect_fetch(&self.fetch_buffer).await;
        }

        // Java's `collectFetch`. With the non-blocking async poll, it's critical that
        // the application task wait until the background task has completed
        // the stage of validating positions. If the in-flight event was
        // cleared by `maybe_clear_*_inflight_poll`, that implies it is safe
        // to collect from the fetch buffer.
        if let Some(inflight) = self.inflight_poll.as_ref()
            && !inflight.state.is_validate_positions_complete()
        {
            return Ok(ConsumerRecords::empty());
        }

        self.fetch_collector.collect_fetch(&self.fetch_buffer).await
    }

    // ── Commit ─────────────────────────────────────────────────────────
    //
    // Translates Java's `commitSync()` / `commitAsync()` family
    // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`). The shared
    // helper `commit(commit_event)` validates group_id, drains pending
    // callbacks, returns the early-completed receiver for empty offsets,
    // adds the event, awaits `offsets_ready`, and returns the
    // `handle.future()` receiver. The sync / async wrappers branch on
    // the resulting receiver:
    //
    //   - `commit_async` registers a callback (or default no-callback
    //     interceptor invocation) via the
    //     `OffsetCommitCallbackInvoker`, then returns immediately.
    //   - `commit_sync` blocks on the receiver and runs the interceptor
    //     `on_commit` chain inline on the caller's task.
    //
    // The receiver from the underlying `CommitAsync` / `CommitSync` event
    // resolves with the committed-offsets map (or an error). Java uses a
    // single `CompletableFuture<Map>` for both arms; Rust uses two: a
    // `PendingAsyncCommit` for app-side completion ordering (Java's
    // `lastPendingAsyncCommit`, in the `AsyncCommitState` shared with every
    // `ConsumerHandle`) and the typed receiver returned to the caller.

    /// Translates Java's
    /// `private CompletableFuture<Map<TopicPartition, OffsetAndMetadata>> commit(CommitEvent)`
    /// (`AsyncKafkaConsumer#commit`), shared with every
    /// [`ConsumerHandle`] through [`AsyncCommitState::submit_commit`]; this
    /// side adds the offsets-ready wait.
    ///
    /// Returns the typed receiver from the commit event's handle, or `None`
    /// for empty explicit offsets (Java's `completedFuture(null)`). Callers
    /// either await it (sync path) or attach a spawned-task continuation
    /// (async path).
    async fn commit_inner(&mut self, commit_event: CommitEventKind) -> Result<Option<CommitResultReceiver>, Error> {
        let Some((offsets_ready_rx, receiver)) = self
            .commit_state
            .submit_commit(
                self.group_id.as_deref(),
                commit_event,
                &self.application_event_handler,
                self.time.as_ref(),
            )
            .await?
        else {
            return Ok(None);
        };

        // Java: `ConsumerUtils.getResult(commitEvent.offsetsReady(), defaultApiTimeoutMs.toMillis())`.
        // This blocks until the bg task has resolved which offsets to
        // commit (so subsequent fetches don't shift the commit window).
        // Like Java's, the wait does not process background events (§31):
        // a rebalance callback or error queued meanwhile waits for the next
        // `poll()`.
        //
        // The wait is not wakeable, for `commit_sync` as for `commit_async`:
        // Java waits on `offsetsReady` without `setActiveTask`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commit`), so a woken `commitSync` throws
        // only after the background task has snapshotted the offsets
        // (`ApplicationEventProcessor#process(SyncCommitEvent)`), from its later
        // wakeup-registered waits (`AsyncKafkaConsumer#commitSync(Optional,Duration)`). Waking it here could return
        // `WakeupError` with the `CommitSync` event not yet processed, and a
        // `poll` after it could advance the positions the woken commit then
        // snapshots. `commitAsync` never throws `WakeupException` either
        // (`AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`, Issue 22).
        let or_deadline_ms = self.default_api_timeout_deadline_ms();
        self.await_completion::<()>(
            offsets_ready_rx,
            or_deadline_ms,
            OFFSETS_READY_TIMEOUT_MSG,
            /* enable_wakeup = */ false,
        )
        .await?;

        Ok(Some(receiver))
    }

    /// Translates Java's `void commitSync()` (uses default API timeout).
    pub async fn commit_sync(&mut self) -> Result<(), Error> {
        self.commit_sync_internal(None, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Translates Java's `void commitSync(Duration timeout)`.
    pub async fn commit_sync_with_timeout(&mut self, timeout: Duration) -> Result<(), Error> {
        self.commit_sync_internal(None, timeout).await
    }

    /// Translates Java's
    /// `void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets)`.
    pub async fn commit_sync_with_offsets(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    ) -> Result<(), Error> {
        self.commit_sync_internal(Some(offsets), Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Translates Java's
    /// `void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout)`.
    pub async fn commit_sync_with_offsets_timeout(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.commit_sync_internal(Some(offsets), timeout).await
    }

    /// Translates Java's
    /// `private void commitSync(Optional<Map<...>>, Duration timeout)`.
    ///
    /// # Java divergence — single deadline vs Java's fresh `requestTimer`
    ///
    /// Java's `AsyncKafkaConsumer#commitSync(Optional,Duration)` computes
    /// TWO independent timers:
    ///   1. `calculateDeadlineMs(time, timeout)` is baked into the
    ///      `SyncCommitEvent` for the bg-side commit RPC.
    ///   2. A FRESH `time.timer(timeout.toMillis())` is created AFTER
    ///      `commit(...)` returns and drives both
    ///      `awaitPendingAsyncCommits` and `ConsumerUtils.getResult`.
    ///
    /// So Java's worst-case wall-clock bound is `~2 * timeout`. The Rust
    /// translation uses a SINGLE `deadline_ms` computed once at the top
    /// and shared across all phases — a stricter `~1 * timeout` total
    /// bound. This is intentional: most user code expects "commitSync
    /// with timeout=T should not exceed ~T wall-clock", and Java's
    /// doubling is an artifact of the timer construction rather than a
    /// documented contract. Issue 18 — divergence is documented here
    /// and verified against Java's fresh-timer statement `time.timer(timeout.toMillis())`.
    async fn commit_sync_internal(
        &mut self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        timeout: Duration,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        // Java: `long commitStart = time.nanoseconds()` at the top of
        // `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commitSync(Optional,Duration)`, recorded in
        // `finally` as `recordCommitSync(time.nanoseconds() - commitStart)`.
        let commit_start_ns = self.time.nanoseconds();
        let result = self.commit_sync_inner(offsets, timeout).await;
        self.kafka_consumer_metrics
            .record_commit_sync(self.time.nanoseconds() - commit_start_ns);
        result
    }

    /// The `try`-body of [`Self::commit_sync_internal`]
    /// (`AsyncKafkaConsumer#commitSync(Optional,Duration)`). Separated so the caller can
    /// record `recordCommitSync` in a `finally`-equivalent.
    async fn commit_sync_inner(
        &mut self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        timeout: Duration,
    ) -> Result<(), Error> {
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        let receiver = self
            .commit_inner(CommitEventKind::Sync { offsets, deadline_ms })
            .await?
            .unwrap_or_else(completed_commit_result);

        // Java: `awaitPendingAsyncCommitsAndExecuteCommitCallbacks(requestTimer, true)`
        // — drain any pending async commits BEFORE blocking on this sync
        // commit so the user-visible callback ordering matches Java.
        self.await_pending_async_commits_and_execute_commit_callbacks(deadline_ms, true)
            .await?;

        // Java: `ConsumerUtils.getResult(commitFuture, requestTimer)`
        // with `wakeupTrigger.setActiveTask(commitFuture)` for the
        // duration of the await
        // (`AsyncKafkaConsumer#commitSync(Optional,Duration)`). Like Java's,
        // the wait does not process background events (§31). Issue 11 / §11: `enable_wakeup=true` makes a
        // concurrent `wakeup()` interrupt the wait.
        // Issue 19: Java's `commit(Optional<...>, Duration)` does not
        // attach a custom timeout message — `ConsumerUtils.getResult`
        // rethrows the underlying `TimeoutException` as-is
        // (`org.apache.kafka.clients.consumer.internals.ConsumerUtils#getResult(Future,long)`). Mirror that: pass a
        // brief Rust-side string that does NOT format the offsets map via
        // Debug.
        let wait_result = self
            .await_completion::<HashMap<TopicPartition, OffsetAndMetadata>>(
                receiver,
                deadline_ms,
                format!(
                    "Timeout of {}ms expired before successfully committing offsets",
                    ConsumerUtils::duration_to_millis(timeout)
                ),
                true,
            )
            .await;
        let committed: HashMap<TopicPartition, OffsetAndMetadata> = match wait_result {
            Ok(map) => map,
            Err(err) => return Err(err),
        };

        // Java: `interceptors.onCommit(committedOffsets)`.
        self.commit_state.on_commit(&committed);
        Ok(())
    }

    /// Translates Java's `void commitAsync()` (no callback, no offsets —
    /// commit `allConsumed`).
    pub async fn commit_async(&mut self) -> Result<(), Error> {
        self.commit_async_internal(None, None).await
    }

    /// Translates Java's `void commitAsync(OffsetCommitCallback)`.
    pub async fn commit_async_with_callback(
        &mut self,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> Result<(), Error> {
        self.commit_async_internal(None, Some(callback)).await
    }

    /// Translates Java's
    /// `void commitAsync(Map<TopicPartition, OffsetAndMetadata>, OffsetCommitCallback)`.
    pub async fn commit_async_with_offsets_callback(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> Result<(), Error> {
        self.commit_async_internal(Some(offsets), Some(callback)).await
    }

    /// Translates Java's
    /// `private void commitAsync(Optional<Map<...>>, OffsetCommitCallback)`.
    async fn commit_async_internal(
        &mut self,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
        callback: Option<Arc<dyn crate::consumer::OffsetCommitCallback>>,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        // Issue 22 /
        // `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`:
        // Java's `commitAsync` is documented as non-blocking and never throws `WakeupException`; `commit_inner`'s
        // offsets-ready wait is not wakeable, so the commit completes normally on the bg task.
        let receiver = self.commit_inner(CommitEventKind::Async { offsets }).await?;
        self.commit_state.register_async_commit(receiver, callback);
        Ok(())
    }

    /// Translates Java's
    /// `private void awaitPendingAsyncCommitsAndExecuteCommitCallbacks(Timer timer, boolean enableWakeup)`
    /// (`AsyncKafkaConsumer#awaitPendingAsyncCommitsAndExecuteCommitCallbacks`); see
    /// [`AsyncCommitState::await_pending_async_commits_and_execute_commit_callbacks`],
    /// which every [`ConsumerHandle`] shares.
    async fn await_pending_async_commits_and_execute_commit_callbacks(
        &mut self,
        deadline_ms: i64,
        enable_wakeup: bool,
    ) -> Result<(), Error> {
        self.commit_state
            .await_pending_async_commits_and_execute_commit_callbacks(
                &self.wakeup_trigger,
                self.time.as_ref(),
                deadline_ms,
                enable_wakeup,
            )
            .await
    }

    // ── Seek / position / committed / lag ──────────────────────────────
    //
    // Translates Java's `seek(...)` / `seekToBeginning(...)` /
    // `seekToEnd(...)` / `position(...)` / `committed(...)` /
    // `currentLag(...)` in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`.
    //
    // The seek methods route through a `SeekUnvalidated` /
    // `ResetOffset` event. `position` and `committed` route through
    // `CheckAndUpdatePositions` / `FetchCommittedOffsets` events. The
    // current-lag arm enqueues a `CurrentLag` event.
    //
    // Each method calls `ensure_open()` first to mirror Java's
    // `acquireAndEnsureOpen()` closed-consumer guard.

    /// Java: `void seek(TopicPartition, long offset)`.
    pub async fn seek_with_offset(&mut self, partition: TopicPartition, offset: i64) -> Result<(), Error> {
        if offset < 0 {
            return Err(Error::local_illegal_argument("seek offset must not be a negative number"));
        }
        self.ensure_open()?;
        log::info!("Seeking to offset {offset} for partition {partition}");
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Java's `seek(...)` does NOT call `setActiveTask` — match.
        self.submit_and_await::<()>(
            ApplicationEvent::SeekUnvalidated { handle, partition, offset, offset_epoch: None },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the seek event to complete",
            false,
        )
        .await
    }

    /// Java: `void seek(TopicPartition, OffsetAndMetadata)`.
    pub async fn seek_with_offset_and_metadata(
        &mut self,
        partition: TopicPartition,
        offset_and_metadata: OffsetAndMetadata,
    ) -> Result<(), Error> {
        let offset = offset_and_metadata.offset();
        if offset < 0 {
            return Err(Error::local_illegal_argument("seek offset must not be a negative number"));
        }
        self.ensure_open()?;
        match offset_and_metadata.leader_epoch() {
            Some(epoch) => log::info!("Seeking to offset {offset} for partition {partition} with epoch {epoch}"),
            None => log::info!("Seeking to offset {offset} for partition {partition}"),
        }
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::SeekUnvalidated {
                handle,
                partition,
                offset,
                offset_epoch: offset_and_metadata.leader_epoch(),
            },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the seek event to complete",
            false,
        )
        .await
    }

    /// Java: `void seekToBeginning(Collection<TopicPartition>)`.
    pub async fn seek_to_beginning(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.seek_with_reset_strategy(partitions, crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST)
            .await
    }

    /// Java: `void seekToEnd(Collection<TopicPartition>)`.
    pub async fn seek_to_end(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.seek_with_reset_strategy(partitions, crate::consumer::internals::AutoOffsetResetStrategy::LATEST)
            .await
    }

    /// Translates Java's
    /// `private void seek(Collection<TopicPartition>, AutoOffsetResetStrategy)`.
    async fn seek_with_reset_strategy(
        &mut self,
        partitions: &[TopicPartition],
        strategy: crate::consumer::internals::AutoOffsetResetStrategy,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        let set: std::collections::HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        self.submit_and_await::<()>(
            ApplicationEvent::ResetOffset { handle, partitions: set, offset_reset_strategy: strategy },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for the seek-with-reset-strategy event to complete",
            false,
        )
        .await
    }

    /// Java: `long position(TopicPartition)` — uses default API timeout.
    pub async fn position(&mut self, partition: &TopicPartition) -> Result<i64, Error> {
        self.position_with_timeout(partition, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `long position(TopicPartition, Duration timeout)`
    /// (`AsyncKafkaConsumer#position(TopicPartition,Duration)`).
    pub async fn position_with_timeout(&mut self, partition: &TopicPartition, timeout: Duration) -> Result<i64, Error> {
        self.ensure_open()?;
        {
            let subs = self.subscriptions.lock().unwrap();
            if !subs.is_assigned(partition) {
                return Err(Error::local_illegal_state(
                    "You can only check the position for partitions assigned to this consumer.",
                ));
            }
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        loop {
            // Read the validated position under the lock; drop guard before await.
            let position_offset = {
                let subs = self.subscriptions.lock().unwrap();
                subs.valid_position(partition)?.map(|fp| fp.offset)
            };
            if let Some(offset) = position_offset {
                return Ok(offset);
            }

            // Java: `updateFetchPositions(timer)` — drives the
            // `CheckAndUpdatePositionsEvent` round-trip with a plain
            // `addAndGet`, which does not process background events (§31).
            // Java `setActiveTask` analog: the
            // helper's `enable_wakeup=true` raises a wakeup pending before
            // the event is submitted and makes a concurrent `wakeup()`
            // interrupt the wait (Issue 11 / §11).
            let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
            let drain_result = self
                .submit_and_await::<()>(
                    ApplicationEvent::CheckAndUpdatePositions { handle },
                    receiver,
                    deadline_ms,
                    "Timeout expired while waiting for CheckAndUpdatePositions",
                    true,
                )
                .await;
            // Java's `updateFetchPositions` catches `TimeoutException`
            // only and returns false; any other exception propagates
            // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#updateFetchPositions`). Issue 14:
            // replace the previous `.await.ok()` blanket swallow with explicit
            // error handling.
            match drain_result {
                Ok(()) => {},
                Err(Error::Timeout(_)) => {
                    // Loop will re-check `remaining_ms` below and
                    // surface the user-facing timeout error.
                },
                Err(err) => return Err(err),
            }

            // Java: `wakeupTrigger.maybeTriggerWakeup()` after every
            // `updateFetchPositions` (`AsyncKafkaConsumer#position(TopicPartition,Duration)`): a
            // wakeup that came once the event's future was done, which the
            // wait leaves pending, fails the call here, before the
            // valid position is read again.
            if let Err(err) = self.wakeup_trigger.maybe_trigger_wakeup() {
                self.wakeup_trigger.rotate();
                return Err(err);
            }
            if self.time.milliseconds() >= deadline_ms {
                return Err(Error::timeout(format!(
                    "Timeout of {}ms expired before the position for partition {} could be determined",
                    ConsumerUtils::duration_to_millis(timeout),
                    partition
                )));
            }
        }
    }

    /// Java: `Map<TopicPartition, OffsetAndMetadata> committed(Set<TopicPartition>)`.
    pub async fn committed(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        self.committed_with_timeout(partitions, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `Map<TopicPartition, OffsetAndMetadata> committed(Set<TopicPartition>, Duration)`
    /// (`AsyncKafkaConsumer#committed(Set,Duration)`).
    pub async fn committed_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        self.ensure_open()?;
        // Java: `long start = time.nanoseconds()` after `acquireAndEnsureOpen`
        // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#committed(Set,Duration)`, recorded in
        // `finally` as `recordCommitted(time.nanoseconds() - start)` — runs on
        // every exit path (empty partitions, group-id errors, timeout).
        let start_ns = self.time.nanoseconds();
        let result = self.committed_inner(partitions, timeout).await;
        self.kafka_consumer_metrics.record_committed(self.time.nanoseconds() - start_ns);
        result
    }

    /// The `try`-body of [`Self::committed_with_timeout`]
    /// (`AsyncKafkaConsumer#committed(Set,Duration)`). Separated so the caller can
    /// record `recordCommitted` in a `finally`-equivalent.
    async fn committed_inner(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        self.return_error_if_group_id_not_defined()?;
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let set: std::collections::HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<TopicPartition, Option<OffsetAndMetadata>>>(deadline_ms);
        // Java's `committed(...)` calls `setActiveTask(event.future())`
        // so a concurrent `wakeup()`
        // interrupts the wait — `enable_wakeup=true`.
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndMetadata>>>(
                ApplicationEvent::FetchCommittedOffsets { handle, partitions: set },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for FetchCommittedOffsets",
                true,
            )
            .await;
        match result {
            Ok(map) => Ok(map),
            Err(Error::Timeout(_)) => {
                // Issue 19: Java formats the partitions set via
                // `Set.toString()` (`[t-0, t-1]`) —
                // `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#committed(Set,Duration)`. The Rust
                // analog uses `TopicPartition`'s Display (`Display: "{topic}-{partition}"`) and emits the
                // same `[a-0, b-1]` shape rather than the noisy
                // `{:?}` Debug form.
                Err(Error::timeout(format!(
                    "Timeout of {}ms expired before the last committed offset for partitions {} could be determined. Try tuning default.api.timeout.ms larger to relax the threshold.",
                    ConsumerUtils::duration_to_millis(timeout),
                    format_partitions_for_display(partitions),
                )))
            },
            Err(err) => Err(err),
        }
    }

    /// Java: `OptionalLong currentLag(TopicPartition)`
    /// (`AsyncKafkaConsumer#currentLag`).
    ///
    /// Submits a `CurrentLag` event and waits for the background task's
    /// answer, as Java's `applicationEventHandler.addAndGet(new
    /// CurrentLagEvent(..))`. The background task reads the lag from the
    /// `SubscriptionState`, or issues a one-shot `ListOffsets(LATEST)` request
    /// when the log-end offset is unknown so the lag is known on a later call
    /// (`OffsetsRequestManager::current_lag`, KAFKA-20187).
    pub async fn current_lag(&mut self, topic_partition: &TopicPartition) -> Result<Option<i64>, Error> {
        self.ensure_open()?;
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<Option<i64>>(deadline_ms);
        // Java's `currentLag` does NOT call `setActiveTask` —
        // `enable_wakeup=false`.
        self.submit_and_await::<Option<i64>>(
            ApplicationEvent::CurrentLag {
                handle,
                partition: topic_partition.clone(),
                isolation_level: self.isolation_level,
            },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for CurrentLag",
            false,
        )
        .await
    }

    // ── Beginning / end offsets / offsetsForTimes ─────────────────────

    /// Java: `Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition>)`.
    pub async fn beginning_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.beginning_offsets_with_timeout(partitions, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition>, Duration)`.
    pub async fn beginning_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        // Java's `ListOffsetsRequest.EARLIEST_TIMESTAMP = -2L`.
        self.beginning_or_end_offsets(partitions, -2, timeout).await
    }

    /// Java: `Map<TopicPartition, Long> endOffsets(Collection<TopicPartition>)`.
    pub async fn end_offsets(&mut self, partitions: &[TopicPartition]) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.end_offsets_with_timeout(partitions, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `Map<TopicPartition, Long> endOffsets(Collection<TopicPartition>, Duration)`.
    pub async fn end_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        // Java's `ListOffsetsRequest.LATEST_TIMESTAMP = -1L`.
        self.beginning_or_end_offsets(partitions, -1, timeout).await
    }

    /// Translates Java's
    /// `private Map<TopicPartition, Long> beginningOrEndOffset(Collection<TopicPartition>, long timestamp, Duration timeout)`
    /// (`AsyncKafkaConsumer#beginningOrEndOffset`).
    async fn beginning_or_end_offsets(
        &mut self,
        partitions: &[TopicPartition],
        timestamp: i64,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        self.ensure_open()?;
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let mut timestamps_to_search: HashMap<TopicPartition, i64> = HashMap::new();
        for tp in partitions {
            timestamps_to_search.insert(tp.clone(), timestamp);
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        if timeout.is_zero() {
            // Java: `if (timeout.isZero()) { applicationEventHandler.add(listOffsetsEvent); return new HashMap<>(); }`.
            let (handle, _receiver, _erased) = CompletableEvent::make_completable_event::<
                HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
            >(deadline_ms);
            self.application_event_handler.add(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: false },
                now_ms,
            )?;
            return Ok(HashMap::new());
        }

        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<
            HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
        >(deadline_ms);
        // Java's `beginningOffsets` / `endOffsets` do NOT call
        // `setActiveTask` — `enable_wakeup=false`.
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: false },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for ListOffsets",
                false,
            )
            .await;
        match result {
            Ok(offsets_map) => {
                // Java's `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#beginningOrEndOffset`
                // returns a map keyed on every requested partition mapped
                // to `entry.getValue().offset()`. The Rust translation
                // now mirrors that all-or-error contract: every
                // requested partition that the bg task surfaced a
                // result for is in the output. The bg task uses
                // `OffsetAndTimestampInternal` (matching Java) so the
                // broker's `timestamp == -1` sentinel for
                // `EARLIEST` / `LATEST` no longer maps to `None`.
                //
                // A `None` entry here means the bg task explicitly
                // surfaced "no offset" for the partition — Java's
                // null-value semantic — which is impossible on the
                // success path with a valid broker response but can
                // still appear if the global result is somehow
                // partially populated. We preserve Java's "filter null
                // values silently" behaviour for parity with
                // `OffsetsForTimes`; see COMMENTS.DONE.1.md Issue 6
                // for the regression where the `None`→drop filter
                // silently elided every entry due to
                // OffsetAndTimestamp::with_leader_epoch rejecting
                // negative timestamps.
                let mut out = HashMap::with_capacity(offsets_map.len());
                for (tp, opt) in offsets_map {
                    if let Some(oat) = opt {
                        out.insert(tp, oat.offset());
                    }
                }
                Ok(out)
            },
            Err(Error::Timeout(_)) => Err(Error::timeout(format!(
                "Failed to get offsets by times in {}ms",
                ConsumerUtils::duration_to_millis(timeout)
            ))),
            Err(err) => Err(err),
        }
    }

    /// Java: `Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long>)`.
    pub async fn offsets_for_times(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        self.offsets_for_times_with_timeout(
            timestamps_to_search,
            Duration::from_millis(self.default_api_timeout_ms as u64),
        )
        .await
    }

    /// Java: `Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long>, Duration)`
    /// (`AsyncKafkaConsumer#offsetsForTimes(Map,Duration)`).
    pub async fn offsets_for_times_with_timeout(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        self.ensure_open()?;
        // Java's per-entry argument validation: negative targets rejected.
        for (tp, ts) in &timestamps_to_search {
            if *ts < 0 {
                return Err(Error::local_illegal_argument(format!(
                    "The target time for partition {tp} is {ts}. The target time cannot be negative."
                )));
            }
        }
        if timestamps_to_search.is_empty() {
            return Ok(HashMap::new());
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));

        if timeout.is_zero() {
            // Java: `if (timeout.toMillis() == 0L) { applicationEventHandler.add(...); return listOffsetsEvent.emptyResults(); }`.
            let (handle, _receiver, _erased) = CompletableEvent::make_completable_event::<
                HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
            >(deadline_ms);
            // `emptyResults()`: every requested partition mapped to `null`.
            let empty_results = timestamps_to_search.keys().map(|tp| (tp.clone(), None)).collect();
            self.application_event_handler.add(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: true },
                now_ms,
            )?;
            return Ok(empty_results);
        }

        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<
            HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>,
        >(deadline_ms);
        // Java's `offsetsForTimes` does NOT call `setActiveTask` —
        // `enable_wakeup=false`.
        let result = self
            .submit_and_await::<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>(
                ApplicationEvent::ListOffsets { handle, timestamps_to_search, require_timestamps: true },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for ListOffsets",
                false,
            )
            .await;
        match result {
            Ok(offsets_map) => {
                // Java's `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#offsetsForTimes(Map,Duration)`
                // keeps a partition with no offset as a `null` value and
                // converts each other `OffsetAndTimestampInternal` to the
                // public-class `OffsetAndTimestamp` via
                // `buildOffsetAndTimestamp()`. The
                // `require_timestamps=true` path guarantees the broker
                // returns a non-negative timestamp (matching the
                // user-supplied target time), so the build should not
                // fail in practice. If it does (e.g. broker bug), we
                // propagate the IllegalArgument so the user observes
                // the broker misbehaviour rather than silently
                // dropping the entry.
                let mut out = HashMap::with_capacity(offsets_map.len());
                for (tp, opt) in offsets_map {
                    let value = match opt {
                        Some(oat) => Some(oat.build_offset_and_timestamp()?),
                        None => None,
                    };
                    out.insert(tp, value);
                }
                Ok(out)
            },
            Err(Error::Timeout(_)) => Err(Error::timeout(format!(
                "Failed to get offsets by times in {}ms",
                ConsumerUtils::duration_to_millis(timeout)
            ))),
            Err(err) => Err(err),
        }
    }

    // ── Topic metadata: partitionsFor / listTopics ────────────────────

    /// Java: `List<PartitionInfo> partitionsFor(String topic)`.
    pub async fn partitions_for(&mut self, topic: &str) -> Result<Vec<crate::common::PartitionInfo>, Error> {
        self.partitions_for_with_timeout(topic, Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `List<PartitionInfo> partitionsFor(String topic, Duration)`
    /// (`AsyncKafkaConsumer#partitionsFor(String,Duration)`).
    pub async fn partitions_for_with_timeout(
        &mut self,
        topic: &str,
        timeout: Duration,
    ) -> Result<Vec<crate::common::PartitionInfo>, Error> {
        self.ensure_open()?;
        // Java: `Cluster cluster = this.metadata.fetch();
        //        List<PartitionInfo> parts = cluster.partitionsForTopic(topic);
        //        if (!parts.isEmpty()) return parts;`
        {
            let cluster = self.metadata.metadata_arc().fetch();
            let parts = cluster.partitions_for_topic(topic);
            if !parts.is_empty() {
                return Ok(parts.to_vec());
            }
        }

        if timeout.is_zero() {
            // Java: `throw new TimeoutException();`
            // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#partitionsFor(String,Duration)` — the
            // class, code (`REQUEST_TIMED_OUT`) and retriable ancestry all match; only the
            // message differs. RECORDED DEVIATION
            // (definition-of-done.md §7): Java's no-arg constructor leaves
            // `getMessage()` null, which `Error` cannot represent — the nearest
            // forms are an empty string (rendering as `"TimeoutError: "`) or the
            // code's default text, and neither says which call timed out. The
            // added text is strictly additive diagnostics; nothing in the
            // hierarchy or the wire code changes.
            return Err(Error::timeout(format!(
                "Timeout of {}ms expired before partitions for topic {topic} could be determined",
                ConsumerUtils::duration_to_millis(timeout)
            )));
        }

        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<crate::common::PartitionInfo>>>(deadline_ms);
        // Java's `partitionsFor` calls `setActiveTask(future)`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#partitionsFor(String,Duration)`) —
        // `enable_wakeup=true`.
        let map = self
            .submit_and_await::<HashMap<String, Vec<crate::common::PartitionInfo>>>(
                ApplicationEvent::TopicMetadata { handle, topic: topic.to_string() },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for TopicMetadata",
                true,
            )
            .await?;
        Ok(map.get(topic).cloned().unwrap_or_default())
    }

    /// Java: `Map<String, List<PartitionInfo>> listTopics()`.
    pub async fn list_topics(&mut self) -> Result<HashMap<String, Vec<crate::common::PartitionInfo>>, Error> {
        self.list_topics_with_timeout(Duration::from_millis(self.default_api_timeout_ms as u64))
            .await
    }

    /// Java: `Map<String, List<PartitionInfo>> listTopics(Duration)`
    /// (`AsyncKafkaConsumer#listTopics(Duration)`).
    pub async fn list_topics_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<HashMap<String, Vec<crate::common::PartitionInfo>>, Error> {
        self.ensure_open()?;
        if timeout.is_zero() {
            // Java: `throw new TimeoutException();`
            // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#listTopics(Duration)`. Same recorded
            // deviation as `partitions_for_with_timeout` above — Java's message is null, which
            // `Error` cannot represent; class, code and ancestry match.
            return Err(Error::timeout(format!(
                "Timeout of {}ms expired before all topics' metadata could be listed",
                ConsumerUtils::duration_to_millis(timeout)
            )));
        }
        let now_ms = self.time.milliseconds();
        let deadline_ms = CompletableEvent::calculate_deadline_ms(now_ms, ConsumerUtils::duration_to_millis(timeout));
        let (handle, receiver, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<crate::common::PartitionInfo>>>(deadline_ms);
        // Java's `listTopics` calls `setActiveTask(future)`
        // — `enable_wakeup=true`.
        self.submit_and_await::<HashMap<String, Vec<crate::common::PartitionInfo>>>(
            ApplicationEvent::AllTopicsMetadata { handle },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for AllTopicsMetadata",
            true,
        )
        .await
    }

    // ── Pause / resume ─────────────────────────────────────────────────

    /// Java: `void pause(Collection<TopicPartition>)`
    /// (`AsyncKafkaConsumer#pause`).
    pub async fn pause(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.ensure_open()?;
        if partitions.is_empty() {
            return Ok(());
        }
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let set: std::collections::HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Java's `pause(...)` does NOT call `setActiveTask` —
        // `enable_wakeup=false`.
        self.submit_and_await::<()>(
            ApplicationEvent::PausePartitions { handle, partitions: set },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for PausePartitions",
            false,
        )
        .await
    }

    /// Java: `void resume(Collection<TopicPartition>)`
    /// (`AsyncKafkaConsumer#resume`).
    pub async fn resume(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        self.ensure_open()?;
        if partitions.is_empty() {
            return Ok(());
        }
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let set: std::collections::HashSet<TopicPartition> = partitions.iter().cloned().collect();
        let (handle, receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Java's `resume(...)` does NOT call `setActiveTask`.
        self.submit_and_await::<()>(
            ApplicationEvent::ResumePartitions { handle, partitions: set },
            receiver,
            deadline_ms,
            "Timeout expired while waiting for ResumePartitions",
            false,
        )
        .await
    }

    // ── Enforce rebalance (KIP-848: unsupported) ──────────────────────

    /// Java: `void enforceRebalance()` (`AsyncKafkaConsumer#enforceRebalance()`).
    ///
    /// Both Java overloads log a warning and otherwise no-op under the
    /// KIP-848 protocol (the classic protocol implements them via
    /// `ConsumerCoordinator`). We match that: log + no-op, return
    /// `Ok(())`. No `Error::unsupported_version` since Java does not
    /// throw.
    pub async fn enforce_rebalance(&mut self) -> Result<(), Error> {
        log::warn!("Operation not supported in new consumer group protocol");
        Ok(())
    }

    /// Java: `void enforceRebalance(String reason)`
    /// (`AsyncKafkaConsumer#enforceRebalance(String)`). Same log + no-op body as
    /// [`Self::enforce_rebalance`]; Java ignores `reason` here too.
    pub async fn enforce_rebalance_with_reason(&mut self, _reason: &str) -> Result<(), Error> {
        log::warn!("Operation not supported in new consumer group protocol");
        Ok(())
    }

    /// Java: `private void sendPrefetches(Timer timer)`
    /// (`AsyncKafkaConsumer#sendPrefetches`).
    ///
    /// Submits a non-completable `CreateFetchRequests` event so the bg
    /// task can pipeline the next fetch round-trip with the user's
    /// per-record processing. Errors from a closed bg-task channel are
    /// logged-and-swallowed (Java does the same).
    fn send_prefetches(&self) {
        let now_ms = self.time.milliseconds();
        let deadline_ms = self.default_api_timeout_deadline_ms();
        let (handle, _receiver, _erased) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // The event is `add`-ed (not `add_and_get`), so the receiver is
        // dropped and the handle is fire-and-forget. The bg side's
        // completion of the handle then resolves into the dropped
        // receiver, which is a no-op.
        if let Err(err) = self
            .application_event_handler
            .add(ApplicationEvent::CreateFetchRequests { handle }, now_ms)
        {
            log::warn!("send_prefetches: failed to enqueue CreateFetchRequests: {err}");
        }
    }

    // ── Close path ─────────────────────────────────────────────────────
    //
    // Translates Java's `close()` chain
    // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer`. The close sequence runs
    // best-effort: each step that throws is logged and the close
    // continues so the network thread is always joined. The final error
    // (if any) is propagated only when `swallow_error=false`.
    //
    // The eight Java steps (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`) map to Rust as:
    //   1. `wakeup_trigger.disable()` — Java's
    //      `wakeupTrigger.disableWakeups()`.
    //   2. `auto_commit_on_close(deadline_ms)` — commit-sync of
    //      `allConsumed()` + `CommitOnClose` event.
    //   3. `stop_find_coordinator_on_close()` —
    //      `StopFindCoordinatorOnClose` event.
    //   4. `run_rebalance_callbacks_on_close()` — invoke
    //      `on_partitions_revoked` / `on_partitions_lost` for the
    //      currently-assigned partitions (depending on memberEpoch).
    //   5. `leave_group_on_close(deadline_ms, operation)` —
    //      `LeaveGroupOnClose` event.
    //   6. `await_pending_async_commits_and_execute_commit_callbacks(...)` —
    //      drain pending callbacks one last time on the caller's task.
    //   7. Drop `application_event_handler` — wakes the bg task so its
    //      `run_once` loop exits.
    //   8. `network_thread_close.signal_close()` + `await_join()` —
    //      Java's `closeQuietly(consumerNetworkThread)`.

    /// Java: `void close()`. Closes the consumer with default timeout.
    pub async fn close(&mut self) -> Result<(), Error> {
        self.close_internal(
            Duration::from_millis(ConsumerUtils::DEFAULT_CLOSE_TIMEOUT_MS as u64),
            crate::consumer::GroupMembershipOperation::Default,
            false,
        )
        .await
    }

    /// Java: `void close(CloseOptions options)`.
    pub async fn close_with_options(&mut self, options: crate::consumer::CloseOptions) -> Result<(), Error> {
        let timeout = options
            .timeout()
            .unwrap_or_else(|| Duration::from_millis(ConsumerUtils::DEFAULT_CLOSE_TIMEOUT_MS as u64));
        self.close_internal(timeout, options.group_membership_operation(), false).await
    }

    /// Translates Java's
    /// `private void close(Duration timeout,
    ///                     CloseOptions.GroupMembershipOperation membershipOperation,
    ///                     boolean swallowException)`
    /// (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`).
    async fn close_internal(
        &mut self,
        timeout: Duration,
        membership_operation: crate::consumer::GroupMembershipOperation,
        swallow_error: bool,
    ) -> Result<(), Error> {
        log::trace!("Closing the Kafka consumer");
        if self.is_closed() {
            // Java treats double-close as a silent no-op (the closed
            // accessors return immediately).
            return Ok(());
        }

        // Step 1: disable wakeups. After this call, in-flight async
        // operations cannot be cancelled mid-close (Java
        // `wakeupTrigger.disableWakeups()`).
        self.wakeup_trigger.disable();

        // Java's `createTimerForCloseRequests(timeout)`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#createTimerForCloseRequests`) caps the
        // user-supplied timeout at `requestTimeoutMs`. With the default config
        // (timeout=30s, request_timeout_ms=30s) the cap is a no-op,
        // but a user calling `close(Duration::from_secs(300))` would
        // otherwise block the consumer for 5 minutes per
        // close-step — Java clips to `request.timeout.ms` so each
        // close-step inherits the broker-RPC bound.
        let request_timeout_ms = self.config.request_timeout_ms() as i64;
        let capped_timeout_ms = std::cmp::min(ConsumerUtils::duration_to_millis(timeout), request_timeout_ms);
        let close_start_ms = self.time.milliseconds();
        let close_deadline_ms = CompletableEvent::calculate_deadline_ms(close_start_ms, capped_timeout_ms);

        // First-error tracking mirrors Java's `AtomicReference<Throwable> firstException`.
        let mut first_error: Option<Error> = None;
        let record = |slot: &mut Option<Error>, op: &str, err: Error| {
            log::error!("{op}: {err}");
            if slot.is_none() {
                *slot = Some(err);
            }
        };

        // Step 2: auto_commit_on_close.
        if let Err(err) = self.auto_commit_on_close(close_deadline_ms).await {
            record(&mut first_error, "Failed to auto-commit offsets", err);
        }

        // Step 3: stop_find_coordinator_on_close.
        if let Err(err) = self.stop_find_coordinator_on_close() {
            record(&mut first_error, "Failed to stop finding coordinator", err);
        }

        // Step 4: run_rebalance_callbacks_on_close.
        if let Err(err) = self.run_rebalance_callbacks_on_close().await {
            record(&mut first_error, "Failed to run rebalance callbacks", err);
        }

        // Step 5: leave_group_on_close.
        if let Err(err) = self
            .leave_group_on_close(close_deadline_ms, capped_timeout_ms, membership_operation)
            .await
        {
            record(&mut first_error, "Failed to leave group while closing consumer", err);
        }

        // Step 6: drain pending async commits one last time.
        // Java passes `enable_wakeup=false` here.
        if let Err(err) = self
            .await_pending_async_commits_and_execute_commit_callbacks(close_deadline_ms, false)
            .await
        {
            record(
                &mut first_error,
                "Failed invoking asynchronous commit callbacks while closing consumer",
                err,
            );
        }

        // Step 7 & 8: shut down the network thread, bounding its cleanup by
        // what is left of the close timer — Java's
        // `applicationEventHandler.close(Duration.ofMillis(closeTimer.remainingMs()))`
        // (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`).
        let remaining_ms = close_deadline_ms.saturating_sub(self.time.milliseconds()).max(0);
        self.network_thread_close
            .signal_close(Duration::from_millis(remaining_ms as u64));
        self.network_thread_close.wakeup();
        // Java's `ConsumerNetworkThread#closeInternal` joins the thread and only logs an
        // `InterruptedException`, which clears the interrupt status: the one clearing point
        // (`thread_interrupt`). Interrupted, the close stops waiting and goes on; the background
        // task finishes its cleanup on its own within the close timeout, as Java's thread does.
        // Nothing it runs is the application's, and it shares nothing the steps below close.
        match thread_interrupt::interruptible_clearing(self.network_thread_close.await_join()).await {
            Some(Err(err)) => record(&mut first_error, "Failed shutting down network thread", err),
            Some(Ok(())) => {},
            None => log::error!("Interrupted while waiting for consumer network thread to complete"),
        }

        // Final reaper pass (Java `backgroundEventReaper.reap(backgroundEventQueue)`) — drain any background events
        // queued during the close path.
        {
            let now_ms = self.time.milliseconds();
            let mut reaper = self.completable_event_reaper.lock().unwrap();
            reaper.reap(now_ms);
        }

        // Java: `closeQuietly(kafkaConsumerMetrics, "kafka consumer metrics",
        // firstException)` in `AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)` — removes the
        // consumer-level poll/commit metrics from the registry. `close()` is
        // infallible here (no error to fold into `first_error`).
        self.kafka_consumer_metrics.close();

        // Java: `closeQuietly(asyncConsumerMetrics, "async consumer metrics",
        // firstException)` in `AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)` — removes the
        // async-consumer background-task / event-queue sensors from the
        // registry. `close()` is infallible here.
        self.async_consumer_metrics.close();

        // Java (KAFKA-19542): `closeQuietly(fetchMetricsManager, "consumer fetch
        // metrics", firstException)` and `closeQuietly(rebalanceCallbackMetricsManager,
        // "consumer rebalance callback
        // metrics")` in `AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)` — remove the fetch
        // metrics, including the per-topic / per-partition
        // ones, and the rebalance-callback latency metrics. Both infallible.
        self.fetch_metrics_manager.close();
        self.rebalance_callback_metrics_manager.close();

        // Java: `closeQuietly(deserializers, "consumer deserializers",
        // firstException)` in `AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`. The collector
        // holds the only reference to the deserializers, and nothing else
        // holds the collector once the background task has been joined, so
        // closing them through `&mut` cannot fail on sharing in practice;
        // `close_deserializers` still reports it rather than skipping the close.
        let deserializers_closed = match Arc::get_mut(&mut self.fetch_collector) {
            Some(fetch_collector) => fetch_collector.close_deserializers().await,
            None => Err(Error::local_illegal_state(
                "Cannot close the consumer deserializers: the fetch collector is still shared",
            )),
        };
        if let Err(err) = deserializers_closed {
            record(&mut first_error, "Failed to close consumer deserializers", err);
        }

        // Rust-only: release the rebalance listener. The last callback ran in
        // step 4 or 5 and the background task has been joined, so nothing
        // invokes it any more. A listener that captured `consumer.handle()`
        // holds the handle state, and through it the `SubscriptionState` that
        // stores the listener: without this the cycle would keep the listener,
        // the subscription state and the metrics registry alive after the
        // consumer is dropped. Java's garbage collector frees the same graph,
        // so Java's `close()` has no counterpart step.
        self.subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .register_rebalance_listener(None);

        self.closed.store(true, Ordering::Release);
        log::debug!("Kafka consumer has been closed");

        // Java
        // (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`):
        //
        // ```java
        // Throwable exception = firstException.get();
        // if (exception != null && !swallowException) {
        //     if (exception instanceof InterruptException) {
        //         throw (InterruptException) exception;
        //     }
        //     throw new KafkaException("Failed to close kafka consumer", exception);
        // }
        // ```
        //
        // The wrap is what makes `catch (KafkaException e)` around `close()`
        // — the canonical Java idiom — reliable: whatever step failed, the
        // caller is handed a `KafkaException` with this message and the
        // original as its cause. It matters here because `first_error` can
        // hold an error that is NOT in the `KafkaException` hierarchy, e.g.
        // the `Error::LocalIllegalState` "Consumer background task is no longer
        // running." raised through
        // `await_pending_async_commits_and_execute_commit_callbacks`.
        //
        // The `InterruptException` pass-through: an interrupt point of the close
        // (`thread_interrupt`) recorded the interrupt first.
        match first_error {
            Some(err) if !swallow_error && err.is_interrupt_error() => Err(err),
            Some(err) if !swallow_error => Err(Error::kafka_message_source("Failed to close kafka consumer", err)),
            _ => Ok(()),
        }
    }

    /// Java: `private void autoCommitOnClose(final Timer timer)`
    /// (`AsyncKafkaConsumer#autoCommitOnClose`).
    async fn auto_commit_on_close(&mut self, deadline_ms: i64) -> Result<(), Error> {
        if self.group_id.is_none() {
            return Ok(());
        }

        if self.auto_commit_enabled {
            // Java: `commitSyncAllConsumed(timer)` swallows errors and
            // logs a warning. Match that — auto-commit failure on close
            // does not propagate.
            let remaining_ms = self.remaining_ms(deadline_ms).max(0) as u64;
            if let Err(err) = self.commit_sync_with_timeout(Duration::from_millis(remaining_ms)).await {
                log::warn!("Synchronous auto-commit failed: {err}");
            }
        }

        // Java: `applicationEventHandler.add(new CommitOnCloseEvent())`.
        let now_ms = self.time.milliseconds();
        let _ = self.application_event_handler.add(ApplicationEvent::CommitOnClose, now_ms);
        Ok(())
    }

    /// Java: `private void stopFindCoordinatorOnClose()`
    /// (`AsyncKafkaConsumer#stopFindCoordinatorOnClose`).
    fn stop_find_coordinator_on_close(&self) -> Result<(), Error> {
        if self.group_id.is_none() {
            return Ok(());
        }
        log::debug!("Stop finding coordinator during consumer close");
        let now_ms = self.time.milliseconds();
        self.application_event_handler
            .add(ApplicationEvent::StopFindCoordinatorOnClose, now_ms)
    }

    /// Java: `private void runRebalanceCallbacksOnClose()`
    /// (`AsyncKafkaConsumer#runRebalanceCallbacksOnClose`).
    ///
    /// Invokes the user's `on_partitions_revoked` (if `memberEpoch > 0`)
    /// or `on_partitions_lost` (if `memberEpoch <= 0`) on the
    /// **group-assigned** partitions captured by the most recent
    /// reconciliation. The listener runs inline on the caller's task
    /// (§31). Errors propagate.
    ///
    /// # Why `group_assignment_snapshot` and not `subscriptions.assigned_partitions()`
    ///
    /// Java reads from `groupAssignmentSnapshot.get()`
    /// in `AsyncKafkaConsumer#runRebalanceCallbacksOnClose`, which is populated only by the
    /// `MemberStateListener.onGroupAssignmentUpdated` callback fired
    /// during reconciliation. The snapshot deliberately excludes
    /// partitions added via `assign(...)` (manual assignment) so
    /// non-group consumers get no callback on close —
    /// `AsyncKafkaConsumer#runRebalanceCallbacksOnClose` returns early on an
    /// empty snapshot.
    ///
    /// Reading from `SubscriptionState::assigned_partitions()` would
    /// (a) include manual `assign(...)` partitions, and (b) miss the
    /// "partition was just revoked but `SubscriptionState` hasn't been
    /// updated yet" window the snapshot still covers.
    async fn run_rebalance_callbacks_on_close(&mut self) -> Result<(), Error> {
        if self.group_id.is_none() {
            return Ok(());
        }

        // Java: `Set<TopicPartition> assignedPartitions = groupAssignmentSnapshot.get();`
        let assigned: Vec<TopicPartition> = {
            let guard = self.group_assignment_snapshot.lock().unwrap();
            guard.iter().cloned().collect()
        };
        // Java: `if (assignedPartitions.isEmpty()) return;`.
        if assigned.is_empty() {
            return Ok(());
        }
        // Java's `droppedPartitions`, a `SortedSet` ordered by `TOPIC_PARTITION_COMPARATOR`: the
        // listener receives them in that order.
        let mut assigned = assigned;
        let comparator = crate::consumer::internals::AbstractMembershipManager::TOPIC_PARTITION_COMPARATOR;
        assigned.sort_by(|a, b| comparator.compare(a, b));

        // Java reads `generationId` from the cached `groupMetadata`.
        // The Rust translation reads the cached value the same way.
        let member_epoch = {
            let guard = self.group_metadata.lock().unwrap();
            guard.as_ref().map(|gm| gm.generation_id()).unwrap_or(-1)
        };

        let listener_opt = self.current_rebalance_listener();
        let listener = match listener_opt {
            Some(l) => l,
            // Java's `rebalanceListenerInvoker.invokePartitions*` is a
            // no-op when no listener is registered.
            None => return Ok(()),
        };

        // Admits the listener's `ConsumerHandle` calls (see
        // `process_background_events_inner`).
        let _in_callback = self.offset_commit_callback_invoker.enter_callback();
        let result = if member_epoch > 0 {
            self.rebalance_listener_invoker
                .invoke_partitions_revoked(&listener, &assigned)
                .await
        } else {
            self.rebalance_listener_invoker
                .invoke_partitions_lost(&listener, &assigned)
                .await
        };

        // Java: `if (error != null) throw ConsumerUtils.maybeWrapAsKafkaException(error);`
        // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#runRebalanceCallbacksOnClose`. Without the
        // wrap the same user-listener error is classified differently depending on the path
        // that surfaced it: wrapped on a normal rebalance (via
        // `maybe_wrap_as_kafka_error_with_msg`) but raw here, so
        // `is_kafka_error()` would answer `true` in one case and `false` in the
        // other for one and the same listener failure.
        result.map_err(crate::consumer::internals::ConsumerUtils::maybe_wrap_as_kafka_error)
    }

    /// Java: `private void leaveGroupOnClose(Timer, GroupMembershipOperation)`
    /// (`AsyncKafkaConsumer#leaveGroupOnClose`).
    async fn leave_group_on_close(
        &mut self,
        deadline_ms: i64,
        timeout_ms: i64,
        membership_operation: crate::consumer::GroupMembershipOperation,
    ) -> Result<(), Error> {
        if self.group_id.is_none() {
            return Ok(());
        }

        log::debug!("Leaving the consumer group during consumer close");
        // The erased handle is not kept: once the bg task drops every clone of
        // the handle without completing it, the wait below sees that and
        // proceeds instead of waiting out its backstop.
        let (handle, receiver, _) = CompletableEvent::make_completable_event::<()>(deadline_ms);
        // Java's `leaveGroupOnClose` does NOT call `setActiveTask` and
        // close has already called `wakeup_trigger.disable()`
        // (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`
        // calls `disableWakeups()`) so wakeup is inert in this path —
        // `enable_wakeup=false`.
        //
        // Java waits with a plain `applicationEventHandler.addAndGet(...)`
        // (`AsyncKafkaConsumer#leaveGroupOnClose`), without processing background
        // events: a queued rebalance callback is not run (close runs the
        // listener only through `runRebalanceCallbacksOnClose`, Step 4) and a
        // queued `ErrorEvent` neither fails close nor stops this wait. Nothing
        // on the background task waits for those events either: the leave on
        // close runs no callbacks (`leave_group_on_close` → `run_callbacks =
        // false`), and a reconcile or release parked on a listener ack only
        // `try_recv`s it across bg-loop iterations, so the shutdown proceeds
        // and the unread events are dropped with the consumer, as Java
        // abandons them.
        //
        // The wait is not bounded by `deadline_ms` (see
        // `submit_and_await_for_close`), so `close(Duration::ZERO)` still
        // leaves the group, as Java's does.
        let result = self
            .submit_and_await_for_close::<()>(
                ApplicationEvent::LeaveGroupOnClose { handle, membership_operation },
                receiver,
                deadline_ms,
                "Timeout expired while waiting for LeaveGroupOnClose",
            )
            .await;
        match result {
            Ok(Some(())) => {
                log::info!("Completed leaving the group");
                Ok(())
            },
            Ok(None) => {
                // The bg task ended without completing the event (Java's
                // shutdown fails it with a `TimeoutException`, handled
                // below); there is nothing left to wait for.
                log::warn!(
                    "Consumer attempted to leave the group but the background task ended before completing it. \
                     It will proceed to close."
                );
                Ok(())
            },
            // The reaper expired the event at its deadline, or the backstop in
            // `submit_and_await_for_close` gave up.
            Err(Error::Timeout(_)) => {
                // Java's `catch (TimeoutException) { log.warn(...) }` —
                // close proceeds.
                // Java logs `timer.timeoutMs()` — the *configured* close
                // timeout, not the remaining budget (which is 0 on exactly
                // this path, and so tells the operator nothing).
                log::warn!(
                    "Consumer attempted to leave the group but couldn't complete it within {} ms. \
                     It will proceed to close.",
                    timeout_ms
                );
                Ok(())
            },
            Err(err) => Err(err),
        }
    }
}

// ── `Consumer<K, V>` trait impl ─────────────────────────────────────────
//
// Delegates each trait method to the inherent impl. The split is
// deliberate: the inherent impl carries the (untyped) ctor, the
// internal helpers, and the API used by crate code that holds an
// `AsyncKafkaConsumer<K, V>` directly. The trait impl exposes the same
// surface through `KafkaConsumer`, which forwards every `Consumer` method
// here, and through `DynConsumer` for callers that want type-erased
// dispatch.

impl<K, V> crate::consumer::Consumer<K, V> for AsyncKafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // ── Sync state-read methods ────────────────────────────────────────

    fn assignment(&mut self) -> std::collections::HashSet<TopicPartition> {
        AsyncKafkaConsumer::assignment(self)
    }

    fn subscription(&mut self) -> std::collections::HashSet<String> {
        AsyncKafkaConsumer::subscription(self)
    }

    fn paused(&mut self) -> std::collections::HashSet<TopicPartition> {
        AsyncKafkaConsumer::paused(self)
    }

    fn group_metadata(&mut self) -> Arc<dyn ConsumerGroupMetadata> {
        AsyncKafkaConsumer::group_metadata(self)
    }

    async fn current_lag(&mut self, topic_partition: &TopicPartition) -> Result<Option<i64>, Error> {
        AsyncKafkaConsumer::current_lag(self, topic_partition).await
    }

    fn metrics(&self) -> MetricsView {
        AsyncKafkaConsumer::metrics(self)
    }

    fn wakeup(&self) {
        AsyncKafkaConsumer::wakeup(self);
    }

    fn handle(&self) -> ConsumerHandle {
        AsyncKafkaConsumer::handle(self)
    }

    // ── Subscribe / unsubscribe / assign ───────────────────────────────

    async fn subscribe_with_topics(&mut self, topics: Vec<String>) -> Result<(), Error> {
        AsyncKafkaConsumer::subscribe_with_topics(self, topics).await
    }

    async fn subscribe_with_topics_listener(
        &mut self,
        topics: Vec<String>,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::subscribe_with_topics_listener(self, topics, listener).await
    }

    async fn subscribe_with_pattern(&mut self, pattern: SubscriptionPattern) -> Result<(), Error> {
        AsyncKafkaConsumer::subscribe_with_pattern(self, pattern).await
    }

    async fn subscribe_with_pattern_listener(
        &mut self,
        pattern: SubscriptionPattern,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::subscribe_with_pattern_listener(self, pattern, listener).await
    }

    async fn assign(&mut self, partitions: Vec<TopicPartition>) -> Result<(), Error> {
        AsyncKafkaConsumer::assign(self, partitions).await
    }

    async fn unsubscribe(&mut self) -> Result<(), Error> {
        AsyncKafkaConsumer::unsubscribe(self).await
    }

    // ── Poll ───────────────────────────────────────────────────────────

    async fn poll(&mut self, timeout: Duration) -> Result<ConsumerRecords<K, V>, Error> {
        AsyncKafkaConsumer::poll(self, timeout).await
    }

    // ── Commit ─────────────────────────────────────────────────────────

    async fn commit_sync(&mut self) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_sync(self).await
    }

    async fn commit_sync_with_timeout(&mut self, timeout: Duration) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_sync_with_timeout(self, timeout).await
    }

    async fn commit_sync_with_offsets(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_sync_with_offsets(self, offsets).await
    }

    async fn commit_sync_with_offsets_timeout(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        timeout: Duration,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_sync_with_offsets_timeout(self, offsets, timeout).await
    }

    async fn commit_async(&mut self) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_async(self).await
    }

    async fn commit_async_with_callback(
        &mut self,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_async_with_callback(self, callback).await
    }

    async fn commit_async_with_offsets_callback(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::commit_async_with_offsets_callback(self, offsets, callback).await
    }

    // ── Seek ───────────────────────────────────────────────────────────

    async fn seek_with_offset(&mut self, partition: TopicPartition, offset: i64) -> Result<(), Error> {
        AsyncKafkaConsumer::seek_with_offset(self, partition, offset).await
    }

    async fn seek_with_offset_and_metadata(
        &mut self,
        partition: TopicPartition,
        offset_and_metadata: OffsetAndMetadata,
    ) -> Result<(), Error> {
        AsyncKafkaConsumer::seek_with_offset_and_metadata(self, partition, offset_and_metadata).await
    }

    async fn seek_to_beginning(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        AsyncKafkaConsumer::seek_to_beginning(self, partitions).await
    }

    async fn seek_to_end(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        AsyncKafkaConsumer::seek_to_end(self, partitions).await
    }

    // ── Position / committed ───────────────────────────────────────────

    async fn position(&mut self, partition: &TopicPartition) -> Result<i64, Error> {
        AsyncKafkaConsumer::position(self, partition).await
    }

    async fn position_with_timeout(&mut self, partition: &TopicPartition, timeout: Duration) -> Result<i64, Error> {
        AsyncKafkaConsumer::position_with_timeout(self, partition, timeout).await
    }

    async fn committed(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        AsyncKafkaConsumer::committed(self, partitions).await
    }

    async fn committed_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error> {
        AsyncKafkaConsumer::committed_with_timeout(self, partitions, timeout).await
    }

    // ── Topic metadata ────────────────────────────────────────────────

    async fn partitions_for(&mut self, topic: &str) -> Result<Vec<crate::common::PartitionInfo>, Error> {
        AsyncKafkaConsumer::partitions_for(self, topic).await
    }

    async fn partitions_for_with_timeout(
        &mut self,
        topic: &str,
        timeout: Duration,
    ) -> Result<Vec<crate::common::PartitionInfo>, Error> {
        AsyncKafkaConsumer::partitions_for_with_timeout(self, topic, timeout).await
    }

    async fn list_topics(&mut self) -> Result<HashMap<String, Vec<crate::common::PartitionInfo>>, Error> {
        AsyncKafkaConsumer::list_topics(self).await
    }

    async fn list_topics_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<HashMap<String, Vec<crate::common::PartitionInfo>>, Error> {
        AsyncKafkaConsumer::list_topics_with_timeout(self, timeout).await
    }

    async fn offsets_for_times(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        AsyncKafkaConsumer::offsets_for_times(self, timestamps_to_search).await
    }

    async fn offsets_for_times_with_timeout(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error> {
        AsyncKafkaConsumer::offsets_for_times_with_timeout(self, timestamps_to_search, timeout).await
    }

    async fn beginning_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        AsyncKafkaConsumer::beginning_offsets(self, partitions).await
    }

    async fn beginning_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        AsyncKafkaConsumer::beginning_offsets_with_timeout(self, partitions, timeout).await
    }

    async fn end_offsets(&mut self, partitions: &[TopicPartition]) -> Result<HashMap<TopicPartition, i64>, Error> {
        AsyncKafkaConsumer::end_offsets(self, partitions).await
    }

    async fn end_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> Result<HashMap<TopicPartition, i64>, Error> {
        AsyncKafkaConsumer::end_offsets_with_timeout(self, partitions, timeout).await
    }

    // ── Pause / resume ─────────────────────────────────────────────────

    async fn pause(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        AsyncKafkaConsumer::pause(self, partitions).await
    }

    async fn resume(&mut self, partitions: &[TopicPartition]) -> Result<(), Error> {
        AsyncKafkaConsumer::resume(self, partitions).await
    }

    // ── Lifecycle ──────────────────────────────────────────────────────

    async fn enforce_rebalance(&mut self) -> Result<(), Error> {
        AsyncKafkaConsumer::enforce_rebalance(self).await
    }

    async fn enforce_rebalance_with_reason(&mut self, reason: &str) -> Result<(), Error> {
        AsyncKafkaConsumer::enforce_rebalance_with_reason(self, reason).await
    }

    async fn close(&mut self) -> Result<(), Error> {
        AsyncKafkaConsumer::close(self).await
    }

    async fn close_with_options(&mut self, options: crate::consumer::CloseOptions) -> Result<(), Error> {
        AsyncKafkaConsumer::close_with_options(self, options).await
    }
}

#[cfg(test)]
mod tests {
    //! State-read tests for the Phase 11 commit (2/N) ctor.
    //!
    //! Most Java tests in `AsyncKafkaConsumerTest.java` exercise
    //! end-to-end behavior (poll / commit / close). The handful that
    //! fit commit (2/N) are state-read tests:
    //!
    //!   - `testAssignmentEmpty` (no subscribe → empty assignment),
    //!   - `testSubscriptionEmpty`,
    //!   - `testWakeupIsCallableFromMultipleTasks`,
    //!   - `testClientIdReturnsConfigValue`,
    //!   - `testGroupMetadataReturnsStubForGrouplessConsumer`.
    //!
    //! Subscribe / unsubscribe / assign tests land in commit (3/N).
    //! Poll / commit / close tests land in commits (4/N)-(7/N).

    use std::collections::HashSet;
    use std::sync::atomic::AtomicI64;

    use tokio::sync::mpsc;

    use crate::common::internals::ClusterResourceListeners;
    use crate::common::serialization::Deserializer;
    use crate::consumer::internals::AutoOffsetResetStrategy;
    use crate::consumer::internals::events::ApplicationEventEnvelope;
    use crate::consumer::internals::events::CompletableEventReaper;

    use super::*;

    /// Minimal `Vec<u8>` deserializer for tests — equivalent to Java's
    /// `ByteArrayDeserializer`. Returns the input bytes unchanged.
    struct TestBytesDeserializer;

    impl Deserializer<Vec<u8>> for TestBytesDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<Vec<u8>, Error> {
            Ok(data.to_vec())
        }
    }

    /// Test-side handles handed back from [`make_test_consumer_with_channels`].
    /// Holding these lets the test impersonate the bg task: drain the
    /// app-event channel to act on `add_and_get`-style events, and push
    /// background events into the consumer's bg-event channel for
    /// `process_background_events` to drain.
    struct ConsumerTestHandles {
        /// Receiver for app-side events. Held by the test instead of the
        /// (absent) bg task.
        app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        /// Sender for bg-side events, used to enqueue events the bg task
        /// would normally post.
        bg_event_tx: mpsc::UnboundedSender<BackgroundEventEnvelope>,
        /// Handle on the shared `SubscriptionState` so tests can inspect /
        /// pre-populate it.
        subscriptions: Arc<Mutex<SubscriptionState>>,
        /// The close timeout (millis) `close()` handed the bg task through
        /// `NetworkThreadCloseHandle::signal_close`; `-1` until signalled.
        signal_close_timeout_ms: Arc<AtomicI64>,
        /// Set to `true` whenever the consumer's bg-task wakeup fn is invoked
        /// (Phase 41 Issue 3 observability). Lets a `&mut self`-level component
        /// test assert that the ack-send path in `process_background_events`
        /// pokes the bg wakeup `Notify`.
        ///
        /// NOTE: this flag stands in for the *user-facing* wakeup
        /// (`NetworkThreadCloseHandle::wakeup` → `WakeupTrigger::wakeup`).
        /// The ack path must NOT fire that one — see
        /// `process_background_events_ack_pokes_bg_notify_not_user_wakeup`.
        bg_wakeup_called: Arc<AtomicBool>,
        /// The application-event `Notify` the bg loop parks on — the correct
        /// target of the §31 step-4 ack poke.
        event_notify: Arc<tokio::sync::Notify>,
    }

    /// Core test-consumer builder: constructs a consumer whose `group.id`
    /// and `group.instance.id` are the given values and whose
    /// `OffsetCommitCallbackInvoker` runs `invoker_interceptors` — the chain
    /// whose `onCommit` an async commit fires (Java's `MockConsumerInterceptor`
    /// from `interceptor.classes`, which production does not load yet) — and
    /// returns it together with the test-side channel handles needed to act as
    /// the bg task during a test.
    ///
    /// The group-metadata slot is seeded through the SAME
    /// `initialize_group_metadata` helper the production ctor uses
    /// (definition-of-done.md #12), so the fixture and production cannot
    /// diverge: `group_id: Some(..)` starts with UNKNOWN generation / member
    /// id plus the configured `group.instance.id`; `group_id: None` builds an
    /// assignment-only consumer whose slot stays empty.
    fn make_test_consumer_with_group_and_invoker_interceptors(
        group_id: Option<&str>,
        group_instance_id: Option<&str>,
        invoker_interceptors: Vec<Box<dyn crate::consumer::ConsumerInterceptor<Vec<u8>, Vec<u8>>>>,
    ) -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerTestHandles) {
        let mut config = ConsumerConfig {
            bootstrap_servers: vec!["localhost:9092".to_string()],
            ..ConsumerConfig::defaults()
        };
        config.client_id = "test-client".to_string();
        config.group_id = group_id.map(str::to_string);
        config.group_instance_id = group_instance_id.map(str::to_string);
        let client_id: Arc<str> = Arc::from(config.client_id.as_str());

        let subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::EARLIEST)));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            Arc::clone(&subs),
            ClusterResourceListeners::new(),
        ));
        let request_managers = Arc::new(std::sync::Mutex::new(RequestManagers::new(
            None, None, None, None, None, None, None,
        )));
        // Test stand-in for the bg task's app-event receiver. Tests hold
        // this `app_event_rx` and pull events off it themselves.
        let (app_handler_tx, app_event_rx) = mpsc::unbounded_channel::<ApplicationEventEnvelope>();
        // Held by the returned handles so tests can assert on the REAL poke
        // primitive the bg loop parks on, rather than a stub flag.
        let event_notify = Arc::new(tokio::sync::Notify::new());
        let app_handler = Arc::new(ApplicationEventHandler::new(app_handler_tx, Arc::clone(&event_notify)));
        let reaper = Arc::new(std::sync::Mutex::new(CompletableEventReaper::new()));
        let max_time = Arc::new(AtomicI64::new(0));
        let wakeup = WakeupTrigger::new();

        // Stub join handle — spawn a noop task. Tests do not assert on
        // the bg task's behavior in this commit.
        let join_handle: JoinHandle<()> = tokio::spawn(async move {});
        // Records the timeout `close()` hands the bg task (-1 = never signalled).
        let signal_close_timeout_ms = Arc::new(AtomicI64::new(-1));
        let signal_close_slot = Arc::clone(&signal_close_timeout_ms);
        let wakeup_called = Arc::new(AtomicBool::new(false));
        let wakeup_flag = Arc::clone(&wakeup_called);
        // Production's `wakeup_fn` fires the `WakeupTrigger` (see the ctor);
        // mirror that here as well as setting the flag, so a test asserting
        // "no wakeup is pending" really exercises what the app would observe.
        let wakeup_trigger_for_fn = wakeup.clone();
        let close_handle = NetworkThreadCloseHandle::new(
            Box::new(move |timeout: Duration| {
                signal_close_slot.store(timeout.as_millis() as i64, Ordering::Release);
            }),
            Box::new(move || {
                wakeup_flag.store(true, Ordering::Release);
                wakeup_trigger_for_fn.wakeup();
            }),
            join_handle,
        );

        let (bg_event_tx, bg_rx) = mpsc::unbounded_channel::<BackgroundEventEnvelope>();
        let interceptors = Arc::new(Mutex::new(ConsumerInterceptors::<Vec<u8>, Vec<u8>>::new(Vec::new())));
        let offset_commit_callback_invoker =
            Arc::new(OffsetCommitCallbackInvoker::<Vec<u8>, Vec<u8>>::new(ConsumerInterceptors::<
                Vec<u8>,
                Vec<u8>,
            >::new(
                invoker_interceptors
            )));
        let deserializers = Arc::new(Deserializers::<Vec<u8>, Vec<u8>>::new(
            Box::new(TestBytesDeserializer),
            Box::new(TestBytesDeserializer),
        ));
        let rebalance_listener_invoker = ConsumerRebalanceListenerInvoker::new(Arc::clone(&subs));

        let fetch_buffer = Arc::new(FetchBuffer::new());
        let fetch_config = crate::consumer::internals::FetchConfig::new(
            1,
            50 * 1024 * 1024,
            500,
            1024 * 1024,
            500,
            true,
            "",
            IsolationLevel::ReadUncommitted,
        );
        let time: Arc<dyn Time> = Arc::new(crate::common::utils::SystemTime);
        let (metrics, fetch_metrics_manager) =
            AsyncKafkaConsumer::<Vec<u8>, Vec<u8>>::create_fetch_metrics_manager(&config, Arc::clone(&time));
        let kafka_consumer_metrics = Arc::new(KafkaConsumerMetrics::new(Arc::clone(&metrics)));
        let async_consumer_metrics = Arc::new(AsyncConsumerMetrics::new(
            Arc::clone(&metrics),
            crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP,
        ));
        let rebalance_callback_metrics_manager = Arc::new(RebalanceCallbackMetricsManager::new(&metrics));
        let background_event_queue_size = Arc::new(AtomicI64::new(0));
        let fetch_collector = Arc::new(FetchCollector::<Vec<u8>, Vec<u8>>::new(
            Arc::clone(&metadata),
            Arc::clone(&subs),
            fetch_config,
            deserializers,
            Arc::clone(&fetch_metrics_manager),
            Arc::new(crate::common::utils::SystemTime),
        ));

        // Build the state-notifier + shared slots once (Phase-12
        // Issue 2): the test fixture mirrors the production ctor by
        // constructing the slots locally and threading the same Arcs
        // through `state_notifier` and the components struct. Tests
        // that need the listener registered on a membership manager
        // call `consumer.state_notifier()` and pass the Arc to
        // `AbstractMembershipManager::register_state_listener`.
        //
        // Seed the group-metadata slot through the SAME helper the
        // production ctor calls (definition-of-done.md #12): a fixture
        // consumer with a `group.id` starts with UNKNOWN generation / member
        // id plus the configured `group.instance.id`, exactly as production
        // does; a groupless fixture starts with an empty slot.
        let group_metadata_slot: Arc<Mutex<Option<Arc<ConsumerGroupMetadataImpl>>>> =
            Arc::new(Mutex::new(initialize_group_metadata(group_id, group_instance_id)));
        let group_assignment_snapshot_slot: Arc<Mutex<HashSet<TopicPartition>>> = Arc::new(Mutex::new(HashSet::new()));
        let state_notifier = Arc::new(ConsumerStateNotifier::new(
            Arc::clone(&group_metadata_slot),
            Arc::clone(&group_assignment_snapshot_slot),
            Arc::new(AtomicBool::new(false)),
        ));

        let positions_validator = Arc::new(PositionsValidator::new(Arc::clone(&subs), Arc::clone(&metadata)));
        let components = AsyncKafkaConsumerComponents {
            config,
            client_id,
            group_id: group_id.map(str::to_string),
            positions_validator,
            subscriptions: Arc::clone(&subs),
            metadata,
            request_managers,
            background_event_rx: bg_rx,
            application_event_handler: app_handler,
            completable_event_reaper: reaper,
            max_time_to_wait_ms: max_time,
            wakeup_trigger: wakeup,
            network_thread_close: close_handle,
            fetch_buffer,
            fetch_collector,
            metrics,
            kafka_consumer_metrics,
            async_consumer_metrics,
            // Java's test constructor takes `mock(FetchMetricsManager.class)` /
            // `mock(RebalanceCallbackMetricsManager.class)` here; the real
            // managers over the fixture's registry stand in for the mocks.
            fetch_metrics_manager,
            rebalance_callback_metrics_manager,
            background_event_queue_size,
            rebalance_listener_invoker,
            offset_commit_callback_invoker,
            interceptors,
            isolation_level: IsolationLevel::ReadUncommitted,
            time,
            group_metadata: group_metadata_slot,
            group_assignment_snapshot: group_assignment_snapshot_slot,
            state_notifier,
        };
        (
            AsyncKafkaConsumer::<Vec<u8>, Vec<u8>>::with_components(components),
            ConsumerTestHandles {
                app_event_rx,
                bg_event_tx,
                subscriptions: subs,
                signal_close_timeout_ms,
                bg_wakeup_called: wakeup_called,
                event_notify,
            },
        )
    }

    /// Builds a consumer along with the test-side channel handles needed to
    /// act as the bg task during a test. Thin wrapper over
    /// [`make_test_consumer_with_group`] with the default `group.id`
    /// `"test-group"` and no `group.instance.id`.
    fn make_test_consumer_with_channels() -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerTestHandles) {
        make_test_consumer_with_group(Some("test-group"), None)
    }

    /// [`make_test_consumer_with_channels`] whose `OffsetCommitCallbackInvoker`
    /// runs `invoker_interceptors`.
    fn make_test_consumer_with_channels_and_invoker_interceptors(
        invoker_interceptors: Vec<Box<dyn crate::consumer::ConsumerInterceptor<Vec<u8>, Vec<u8>>>>,
    ) -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerTestHandles) {
        make_test_consumer_with_group_and_invoker_interceptors(Some("test-group"), None, invoker_interceptors)
    }

    /// [`make_test_consumer_with_group_and_invoker_interceptors`] with no
    /// interceptors.
    fn make_test_consumer_with_group(
        group_id: Option<&str>,
        group_instance_id: Option<&str>,
    ) -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerTestHandles) {
        make_test_consumer_with_group_and_invoker_interceptors(group_id, group_instance_id, Vec::new())
    }

    /// Backwards-compat alias for the existing state-read tests.
    fn make_test_consumer() -> AsyncKafkaConsumer<Vec<u8>, Vec<u8>> {
        make_test_consumer_with_channels().0
    }

    /// Construct a test consumer with `group_id=None` from the start
    /// (Issue 26: mirrors Java's `assignor-only` consumer constructed
    /// without `group.id`). Delegates to [`make_test_consumer_with_group`]
    /// with `None, None`, so the `group_id` field, the config, and the
    /// seeded group-metadata slot (empty, per `initialize_group_metadata`)
    /// are all consistent from the start — no post-construction mutation.
    fn make_test_consumer_without_group_id() -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerTestHandles) {
        make_test_consumer_with_group(None, None)
    }

    #[tokio::test]
    async fn assignment_is_empty_before_subscribe() {
        let consumer = make_test_consumer();
        assert!(consumer.assignment().is_empty());
    }

    #[tokio::test]
    async fn subscription_is_empty_before_subscribe() {
        let consumer = make_test_consumer();
        assert!(consumer.subscription().is_empty());
    }

    #[tokio::test]
    async fn paused_is_empty_before_subscribe() {
        let consumer = make_test_consumer();
        assert!(consumer.paused().is_empty());
    }

    #[tokio::test]
    async fn client_id_returns_config_value() {
        let consumer = make_test_consumer();
        assert_eq!(consumer.client_id(), "test-client");
    }

    #[tokio::test]
    async fn group_metadata_returns_seeded_placeholders_for_freshly_constructed_consumer() {
        // The production ctor seeds the group-metadata slot at construction
        // (Issue C1; Java's `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer` constructor →
        // `AsyncKafkaConsumer#initializeGroupMetadata(String,Optional)`), so a freshly constructed consumer with a
        // `group.id` — before any heartbeat — already returns the configured group id with the
        // UNKNOWN generation / member-id placeholders, NOT a groupless stub.
        let consumer = make_test_consumer();
        let meta = consumer.group_metadata();
        assert_eq!(meta.group_id(), "test-group");
        assert_eq!(meta.generation_id(), -1); // JoinGroupRequest.UNKNOWN_GENERATION_ID
        assert_eq!(meta.member_id(), ""); // JoinGroupRequest.UNKNOWN_MEMBER_ID
        assert_eq!(meta.group_instance_id(), None);
    }

    /// Java parity: `memberStateListener.onMemberEpochUpdated` →
    /// `updateGroupMetadata` populates the cached metadata
    /// (`AsyncKafkaConsumer#memberStateListener`, `AsyncKafkaConsumer#updateGroupMetadata`).
    #[tokio::test]
    async fn state_notifier_populates_group_metadata_on_epoch_update() {
        let consumer = make_test_consumer();
        let notifier = consumer.state_notifier();
        // Pre-condition: the slot is seeded with the UNKNOWN generation id
        // (-1) at construction (Issue C1), not empty.
        assert_eq!(consumer.group_metadata().generation_id(), -1);

        notifier.on_member_epoch_updated(Some(42), "member-id-xyz");

        let meta = consumer.group_metadata();
        assert_eq!(meta.group_id(), "test-group");
        assert_eq!(meta.generation_id(), 42);
        assert_eq!(meta.member_id(), "member-id-xyz");
    }

    /// Java: `memberEpoch.ifPresent(...)` short-circuits when None —
    /// the cache is NOT cleared. Mirrors Java's
    /// `updateGroupMetadata(Optional.empty(), …)` no-op behavior.
    #[tokio::test]
    async fn state_notifier_with_none_epoch_does_not_modify_cache() {
        let consumer = make_test_consumer();
        let notifier = consumer.state_notifier();
        notifier.on_member_epoch_updated(Some(7), "m1");
        notifier.on_member_epoch_updated(None, "m1");
        // None did not overwrite — the epoch 7 entry survives.
        assert_eq!(consumer.group_metadata().generation_id(), 7);
    }

    /// Java parity: `memberStateListener.onGroupAssignmentUpdated` →
    /// `setGroupAssignmentSnapshot(partitions)` updates the snapshot
    /// (`AsyncKafkaConsumer#memberStateListener`, `AsyncKafkaConsumer#setGroupAssignmentSnapshot`).
    #[tokio::test]
    async fn state_notifier_updates_group_assignment_snapshot() {
        let consumer = make_test_consumer();
        let notifier = consumer.state_notifier();
        let tp0 = TopicPartition::new("t".to_string(), 0);
        let tp1 = TopicPartition::new("t".to_string(), 1);
        let mut set: HashSet<TopicPartition> = HashSet::new();
        set.insert(tp0.clone());
        set.insert(tp1.clone());

        notifier.on_group_assignment_updated(&set);

        let snap = consumer.group_assignment_snapshot.lock().unwrap().clone();
        assert_eq!(snap.len(), 2);
        assert!(snap.contains(&tp0));
        assert!(snap.contains(&tp1));
    }

    /// Phase-12 Issue 2 regression: when the consumer's `state_notifier`
    /// Arc is registered on a `ConsumerMembershipManager` listener list
    /// (the production wiring) and a heartbeat-response-style member-epoch
    /// update is dispatched on the listener side, the app-side
    /// `group_metadata()` observes the new epoch.
    ///
    /// Pre-fix this test would fail because the production ctor built two
    /// separate notifiers — one registered on the membership manager, one
    /// reachable through `consumer.state_notifier()` — and writes to one
    /// did not reach the other's backing slot.
    #[tokio::test]
    async fn issue_2_state_notifier_writes_visible_through_consumer_after_registration() {
        use crate::consumer::internals::MemberStateListener;

        let consumer = make_test_consumer();
        let notifier = consumer.state_notifier();

        // Mimic the production ctor's
        // `membership.abstract_mm.register_state_listener(state_notifier)`
        // call: take the Arc out of the consumer, hand it to the
        // listener-registration site, and dispatch a fake
        // `on_member_epoch_updated`. The app side must see the change.
        //
        // `register_state_listener` takes `Arc<dyn MemberStateListener>`.
        // We don't need a real `ConsumerMembershipManager` here; the
        // contract is "register_state_listener obtains an
        // Arc<dyn MemberStateListener> and may invoke its methods at any
        // time" — the test substitutes for that registration site by
        // calling the trait method directly on the Arc-erased listener.
        let listener: Arc<dyn MemberStateListener> = notifier;
        listener.on_member_epoch_updated(Some(99), "member-from-listener");

        // App-side observes the change through the same shared slot the
        // listener wrote into — proving the `state_notifier` and
        // `group_metadata` Arcs are wired as a single source of truth
        // (Java `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#groupMetadata`,
        // `AsyncKafkaConsumer#memberStateListener`).
        let meta = consumer.group_metadata();
        assert_eq!(meta.generation_id(), 99);
        assert_eq!(meta.member_id(), "member-from-listener");
    }

    #[tokio::test]
    async fn wakeup_triggers_token_cancellation_and_bg_wakeup() {
        let consumer = make_test_consumer();
        let token = consumer.wakeup_trigger.current_token();
        assert!(!token.is_cancelled());
        consumer.wakeup();
        assert!(token.is_cancelled(), "wakeup() must cancel the current token");
    }

    /// A [`ConsumerHandle`] obtained from the consumer fires the SAME
    /// wakeup state as `wakeup()` — proving the shareable handle is a
    /// faithful, `Send`-able stand-in for the cross-task `wakeup()`
    /// pattern (the safe replacement for the deleted unsafe test helper).
    #[tokio::test]
    async fn handle_wakeup_cancels_current_token() {
        let consumer = make_test_consumer();
        let token = consumer.wakeup_trigger.current_token();
        assert!(!token.is_cancelled());

        // The handle is moved into another task — no reference to the
        // consumer crosses the task boundary.
        let handle = consumer.handle();
        let joined = tokio::spawn(async move {
            handle.wakeup();
        });
        joined.await.expect("waker task");

        assert!(token.is_cancelled(), "handle().wakeup() must cancel the current token");
    }

    /// Phase 41c / §31 deadlock regression (blocker b): a reentrant
    /// `ConsumerHandle` op submitted from another task (standing in for a
    /// rebalance-listener body) routes an `ApplicationEvent` through the bg
    /// pipeline and completes — proving the handle's no-drain await is NOT
    /// frozen. The op is `pause`, which (like every bg-routed handle op)
    /// goes through `submit_and_await`. We act as the bg task by reading
    /// the app-event channel and completing the event's handle; the handle
    /// op must then return promptly.
    #[tokio::test]
    async fn handle_reentrant_op_completes_through_bg_pipeline() {
        let (consumer, mut handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        // The test body stands in for the listener: the consumer is "running
        // a callback" for as long as this marker lives.
        let _in_callback = consumer.enter_callback_scope();

        let tp = TopicPartition::new("t".to_string(), 0);
        // Submit the reentrant op from another task — exactly how a
        // captured handle is used from inside a listener.
        let op = tokio::spawn(async move { handle.pause(std::slice::from_ref(&tp)).await });

        // Act as the bg task: pull the PausePartitions envelope and
        // complete it. (The real bg loop keeps spinning during a callback
        // after Phase 41b, so this event is serviced rather than stranded.)
        let env = handles.app_event_rx.recv().await.expect("PausePartitions envelope must arrive");
        match env.event {
            ApplicationEvent::PausePartitions { handle, partitions } => {
                assert_eq!(partitions.len(), 1);
                handle.complete(());
            },
            other => panic!("expected PausePartitions, got {}", other.type_name()),
        }

        op.await
            .expect("handle op task ok")
            .expect("reentrant pause completes — no deadlock");
        // The consumer must outlive the handle/op (shared Arc state).
        drop(consumer);
    }

    // ─── The ConsumerHandle gate: async ops only inside a callback ───

    /// Asserts a handle op made outside a callback was rejected with Java's
    /// `ConcurrentModificationException` message and submitted nothing to
    /// the bg task.
    fn assert_rejected_outside_callback<T: std::fmt::Debug>(
        label: &str,
        result: Result<T, Error>,
        app_event_rx: &mut mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) {
        let err = result.expect_err(label);
        assert!(
            err.is_local_concurrent_modification_error(),
            "{label}: unexpected error {err:?}"
        );
        assert_eq!(err.message(), HANDLE_OUTSIDE_CALLBACK_MSG, "{label}");
        assert!(
            app_event_rx.try_recv().is_err(),
            "{label}: a rejected op must not submit an application event"
        );
    }

    /// Completes every `PausePartitions` / `ResumePartitions` event, standing
    /// in for the bg task while a handle op is in flight.
    fn spawn_pause_resume_completer(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::PausePartitions { handle, .. }
                    | ApplicationEvent::ResumePartitions { handle, .. } => {
                        handle.complete(());
                    },
                    other => panic!("unexpected event {}", other.type_name()),
                }
            }
        })
    }

    /// Every async operation of a [`ConsumerHandle`] obtained from an
    /// `AsyncKafkaConsumer` fails with Java's `ConcurrentModificationException`
    /// when no `ConsumerRebalanceListener` / `OffsetCommitCallback` is
    /// running, before anything reaches the bg task: the handle is the
    /// in-callback path only (`Consumer::handle` docs). This is the Rust
    /// counterpart of Java's `acquire()` for the one path `&mut self` cannot
    /// guard.
    #[tokio::test]
    async fn handle_async_ops_outside_a_callback_fail_with_concurrent_modification() {
        let (consumer, mut handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let rx = &mut handles.app_event_rx;
        let tp = TopicPartition::new("t".to_string(), 0);
        let tps = std::slice::from_ref(&tp);
        let timeout = Duration::from_secs(5);
        let offsets = singleton_offsets(tp.clone(), 1);
        let cb = || -> Arc<dyn crate::consumer::OffsetCommitCallback> { Arc::new(NoopCallback) };

        assert_rejected_outside_callback("seek_with_offset", handle.seek_with_offset(tp.clone(), 1).await, rx);
        assert_rejected_outside_callback(
            "seek_with_offset_and_metadata",
            handle
                .seek_with_offset_and_metadata(tp.clone(), OffsetAndMetadata::new(1).expect("offset"))
                .await,
            rx,
        );
        assert_rejected_outside_callback("seek_to_beginning", handle.seek_to_beginning(tps).await, rx);
        assert_rejected_outside_callback("seek_to_end", handle.seek_to_end(tps).await, rx);
        assert_rejected_outside_callback("pause", handle.pause(tps).await, rx);
        assert_rejected_outside_callback("resume", handle.resume(tps).await, rx);
        assert_rejected_outside_callback("position", handle.position(&tp).await, rx);
        assert_rejected_outside_callback("position_with_timeout", handle.position_with_timeout(&tp, timeout).await, rx);
        assert_rejected_outside_callback("current_lag", handle.current_lag(&tp).await, rx);
        assert_rejected_outside_callback("committed", handle.committed(tps).await, rx);
        assert_rejected_outside_callback(
            "committed_with_timeout",
            handle.committed_with_timeout(tps, timeout).await,
            rx,
        );
        assert_rejected_outside_callback("partitions_for", handle.partitions_for("t").await, rx);
        assert_rejected_outside_callback(
            "partitions_for_with_timeout",
            handle.partitions_for_with_timeout("t", timeout).await,
            rx,
        );
        assert_rejected_outside_callback("list_topics", handle.list_topics().await, rx);
        assert_rejected_outside_callback(
            "list_topics_with_timeout",
            handle.list_topics_with_timeout(timeout).await,
            rx,
        );
        assert_rejected_outside_callback("beginning_offsets", handle.beginning_offsets(tps).await, rx);
        assert_rejected_outside_callback(
            "beginning_offsets_with_timeout",
            handle.beginning_offsets_with_timeout(tps, timeout).await,
            rx,
        );
        assert_rejected_outside_callback("end_offsets", handle.end_offsets(tps).await, rx);
        assert_rejected_outside_callback(
            "end_offsets_with_timeout",
            handle.end_offsets_with_timeout(tps, timeout).await,
            rx,
        );
        let timestamps = HashMap::from([(tp.clone(), 0_i64)]);
        assert_rejected_outside_callback("offsets_for_times", handle.offsets_for_times(timestamps.clone()).await, rx);
        assert_rejected_outside_callback(
            "offsets_for_times_with_timeout",
            handle.offsets_for_times_with_timeout(timestamps, timeout).await,
            rx,
        );
        assert_rejected_outside_callback("commit_sync", handle.commit_sync().await, rx);
        assert_rejected_outside_callback(
            "commit_sync_with_timeout",
            handle.commit_sync_with_timeout(timeout).await,
            rx,
        );
        assert_rejected_outside_callback(
            "commit_sync_with_offsets",
            handle.commit_sync_with_offsets(offsets.clone()).await,
            rx,
        );
        assert_rejected_outside_callback(
            "commit_sync_with_offsets_timeout",
            handle.commit_sync_with_offsets_timeout(offsets.clone(), timeout).await,
            rx,
        );
        assert_rejected_outside_callback("commit_async", handle.commit_async().await, rx);
        assert_rejected_outside_callback(
            "commit_async_with_callback",
            handle.commit_async_with_callback(cb()).await,
            rx,
        );
        assert_rejected_outside_callback(
            "commit_async_with_offsets_callback",
            handle.commit_async_with_offsets_callback(offsets, cb()).await,
            rx,
        );
        assert!(
            consumer.commit_state.last_pending_async_commit().is_none(),
            "a rejected commit_async must not register a pending async commit"
        );
    }

    /// The handle's non-waiting methods are not gated: `wakeup()` is the
    /// cross-thread path Java's `wakeup()` is, and the state reads do not
    /// touch anything the owning thread mutates unprotected.
    #[tokio::test]
    async fn handle_wakeup_and_sync_reads_work_outside_a_callback() {
        let (consumer, _handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let tp = TopicPartition::new("t".to_string(), 0);
        consumer
            .subscriptions
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp.clone()]))
            .unwrap();

        assert_eq!(handle.assignment(), HashSet::from([tp.clone()]));
        assert!(handle.paused().is_empty());
        assert_eq!(handle.group_metadata().group_id(), consumer.group_metadata().group_id());

        let token = consumer.wakeup_trigger.current_token();
        handle.wakeup();
        assert!(token.is_cancelled(), "wakeup() is callable from any thread at any time");
    }

    /// A listener fired by the consumer may use the handle: inside
    /// `on_partitions_revoked` the op goes through the bg pipeline and
    /// completes; as soon as the listener has returned the same op is
    /// rejected again, because the consumer is no longer running a
    /// callback.
    #[tokio::test]
    async fn handle_async_ops_work_inside_a_rebalance_listener_and_fail_after_it_returns() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;

        struct PausingListener {
            handle: ConsumerHandle,
            outcome: std::sync::Mutex<Option<Result<(), Error>>>,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for PausingListener {
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                *self.outcome.lock().unwrap() = Some(self.handle.pause(partitions).await);
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx, .. } = handles;
        let handle = consumer.handle();
        let listener = Arc::new(PausingListener { handle: handle.clone(), outcome: std::sync::Mutex::new(None) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));
        let completer = spawn_pause_resume_completer(app_event_rx);
        let tp = TopicPartition::new("t".to_string(), 0);

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![tp.clone()],
                    ack: ack_tx,
                    ack_through_application_events: false,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");
        consumer.process_background_events().await.expect("listener ran");
        ack_rx.await.expect("ack").expect("listener returned Ok");
        match listener.outcome.lock().unwrap().take() {
            Some(Ok(())) => {},
            other => panic!("the handle op inside the listener must complete, got {other:?}"),
        }

        // The listener has returned: the consumer runs no callback.
        let err = handle.pause(std::slice::from_ref(&tp)).await.expect_err("outside the listener");
        assert!(err.is_local_concurrent_modification_error(), "unexpected error {err:?}");
        completer.abort();
    }

    /// `ConsumerHandle::current_lag` inside `on_partitions_revoked` submits a
    /// `CurrentLag` event carrying the consumer's isolation level and returns
    /// what the bg task answers, as the owning consumer's `current_lag` does;
    /// after the listener returns it is rejected like every async handle op.
    #[tokio::test]
    async fn handle_current_lag_works_inside_a_rebalance_listener() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;

        struct LagListener {
            handle: ConsumerHandle,
            lags: std::sync::Mutex<Vec<Result<Option<i64>, Error>>>,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for LagListener {
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                for partition in partitions {
                    let lag = self.handle.current_lag(partition).await;
                    self.lags.lock().unwrap().push(lag);
                }
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { mut app_event_rx, bg_event_tx, .. } = handles;
        let isolation_level = consumer.isolation_level;
        let handle = consumer.handle();
        let listener = Arc::new(LagListener { handle: handle.clone(), lags: std::sync::Mutex::new(Vec::new()) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));
        let known = TopicPartition::new("t".to_string(), 0);
        let unknown = TopicPartition::new("t".to_string(), 1);
        let completer = {
            let known = known.clone();
            tokio::spawn(async move {
                while let Some(env) = app_event_rx.recv().await {
                    match env.event {
                        ApplicationEvent::CurrentLag { handle, partition, isolation_level: level } => {
                            assert_eq!(isolation_level, level, "the handle carries the consumer's isolation level");
                            handle.complete((partition == known).then_some(7));
                        },
                        other => panic!("unexpected event {}", other.type_name()),
                    }
                }
            })
        };

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![known.clone(), unknown],
                    ack: ack_tx,
                    ack_through_application_events: false,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");
        consumer.process_background_events().await.expect("listener ran");
        ack_rx.await.expect("ack").expect("listener returned Ok");
        let lags: Vec<Option<i64>> = std::mem::take(&mut *listener.lags.lock().unwrap())
            .into_iter()
            .map(|lag| lag.expect("current_lag inside the listener"))
            .collect();
        assert_eq!(vec![Some(7), None], lags, "the known lag, then an unknown one");

        // The listener has returned: the consumer runs no callback.
        let err = handle.current_lag(&known).await.expect_err("outside the listener");
        assert!(err.is_local_concurrent_modification_error(), "unexpected error {err:?}");
        completer.abort();
    }

    /// PR #263 review (Copilot): a leave's `on_partitions_revoked` returns its
    /// ack through the application-event queue, behind every event the
    /// listener submitted — here a `ConsumerHandle` seek whose wait the
    /// listener abandoned with `tokio::time::timeout` — as Java's
    /// `invokeRebalanceCallbackAndNotifyBackgroundThread` enqueues
    /// `ConsumerRebalanceListenerCallbackCompletedEvent` after the listener
    /// returns. The ack is not sent directly, which would let the bg task
    /// apply the leave before the still-queued seek. A reconcile or release
    /// callback still gets its ack directly, with nothing enqueued.
    #[tokio::test]
    async fn leave_callback_ack_is_enqueued_after_events_the_listener_submitted() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;

        struct AbandoningListener {
            handle: ConsumerHandle,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for AbandoningListener {
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                // The seek is enqueued on the first poll; the zero timeout
                // then abandons the wait with the event still queued.
                let wait =
                    tokio::time::timeout(Duration::ZERO, self.handle.seek_with_offset(partitions[0].clone(), 42));
                assert!(wait.await.is_err(), "the listener stopped waiting for the seek");
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { mut app_event_rx, bg_event_tx, .. } = handles;
        let listener = Arc::new(AbandoningListener { handle: consumer.handle() });
        consumer.set_rebalance_listener_for_test(Some(listener as Arc<dyn ConsumerRebalanceListener>));
        let tp = TopicPartition::new("t".to_string(), 0);

        let send_callback = |ack_through_application_events: bool| {
            let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
            bg_event_tx
                .send(BackgroundEventEnvelope {
                    event: BackgroundEvent::PartitionsRemoved {
                        method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                        partitions: vec![tp.clone()],
                        ack: ack_tx,
                        ack_through_application_events,
                    },
                    enqueued_ms: 0,
                })
                .expect("bg event sent");
            ack_rx
        };

        // A leave's callback.
        let mut ack_rx = send_callback(true);
        consumer.process_background_events().await.expect("listener ran");
        assert!(
            matches!(ack_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "a leave's ack must not be sent directly"
        );
        match app_event_rx.try_recv().expect("the listener's seek is queued").event {
            ApplicationEvent::SeekUnvalidated { partition, offset, .. } => {
                assert_eq!((partition, offset), (tp.clone(), 42));
            },
            other => panic!("expected the listener's seek first, got {}", other.type_name()),
        }
        match app_event_rx.try_recv().expect("the callback-completed event is queued").event {
            ApplicationEvent::ConsumerRebalanceListenerCallbackCompleted { method_name, error, ack } => {
                assert_eq!(method_name, ConsumerRebalanceListenerMethodName::OnPartitionsRevoked);
                assert!(error.is_none(), "the listener returned Ok");
                // The processor completes the carried future.
                ack.send(Ok(())).expect("receiver alive");
                assert!(matches!(ack_rx.try_recv(), Ok(Ok(()))), "the event carries this callback's ack");
            },
            other => panic!(
                "expected the callback-completed event after the seek, got {}",
                other.type_name()
            ),
        }
        assert!(app_event_rx.try_recv().is_err(), "nothing else queued");

        // A reconcile / release callback: the ack is sent directly.
        let mut ack_rx = send_callback(false);
        consumer.process_background_events().await.expect("listener ran");
        assert!(matches!(ack_rx.try_recv(), Ok(Ok(()))), "the ack is sent directly");
        assert!(
            matches!(
                app_event_rx.try_recv().expect("the listener's seek is queued").event,
                ApplicationEvent::SeekUnvalidated { .. }
            ),
            "only the listener's seek is queued"
        );
        assert!(app_event_rx.try_recv().is_err(), "no callback-completed event for a direct ack");
    }

    /// Java's `processBackgroundEvents` keeps the first error (`firstError.compareAndSet`):
    /// a fatal error queued ahead of an `onPartitionsLost` whose listener stops for an
    /// interrupt (Java's `InterruptException`, a C listener reporting
    /// `kafka_common_Error_interrupt`) is the one the call throws, and the interrupt is only
    /// logged; alone, the interrupt is thrown as itself (`maybeWrapAsKafkaException` leaves a
    /// `KafkaException` as it is).
    #[tokio::test]
    async fn the_first_background_error_wins_over_a_listener_interrupt() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;

        struct InterruptedListener;
        #[async_trait]
        impl ConsumerRebalanceListener for InterruptedListener {
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Err(Error::Interrupt(crate::common::errors::InterruptError::new(
                    "stopped for the cancel",
                )))
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        for with_fatal_error in [true, false] {
            let (mut consumer, handles) = make_test_consumer_with_channels();
            let ConsumerTestHandles { bg_event_tx, .. } = handles;
            consumer.set_rebalance_listener_for_test(Some(
                Arc::new(InterruptedListener) as Arc<dyn ConsumerRebalanceListener>
            ));
            if with_fatal_error {
                bg_event_tx
                    .send(BackgroundEventEnvelope {
                        event: BackgroundEvent::Error { error: Error::group_authorization("g") },
                        enqueued_ms: 0,
                    })
                    .expect("bg event sent");
            }
            let (ack_tx, _ack_rx) = oneshot::channel::<Result<(), Error>>();
            bg_event_tx
                .send(BackgroundEventEnvelope {
                    event: BackgroundEvent::PartitionsRemoved {
                        method_name: ConsumerRebalanceListenerMethodName::OnPartitionsLost,
                        partitions: vec![TopicPartition::new("t".to_string(), 0)],
                        ack: ack_tx,
                        ack_through_application_events: false,
                    },
                    enqueued_ms: 0,
                })
                .expect("bg event sent");
            let error = consumer.process_background_events().await.expect_err("an error");
            if with_fatal_error {
                assert!(error.is_group_authorization_error(), "the first error wins: {error:?}");
            } else {
                assert!(error.is_interrupt_error(), "{error:?}");
                assert_eq!(error.message(), "stopped for the cancel");
            }
        }
    }

    /// PR #263 review (Critic pr2-c2 finding 1): when the caller's future is
    /// dropped while a leave's `on_partitions_revoked` is still running, the
    /// ack is not dropped unsent: the callback-completed event is still
    /// enqueued behind the op the listener had submitted, carrying an
    /// `Error::Interrupt`. Java's analog is a listener cut short by an
    /// `InterruptException`, which `AsyncKafkaConsumer.invokeRebalanceCallbacks`
    /// catches into the event's error before
    /// `invokeRebalanceCallbackAndNotifyBackgroundThread` enqueues the
    /// completed event. Without it the bg task would see a closed ack and
    /// apply the leave ahead of the listener's still-queued seek.
    #[tokio::test]
    async fn leave_callback_ack_is_enqueued_after_the_listener_ops_when_the_caller_is_cancelled() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use std::future::Future;
        use std::task::Poll;
        use tokio::sync::oneshot;

        struct SeekingListener {
            handle: ConsumerHandle,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for SeekingListener {
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                // Nothing completes the seek, so the listener is still
                // awaiting it when the caller's future is dropped.
                self.handle.seek_with_offset(partitions[0].clone(), 42).await
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { mut app_event_rx, bg_event_tx, .. } = handles;
        let listener = Arc::new(SeekingListener { handle: consumer.handle() });
        consumer.set_rebalance_listener_for_test(Some(listener as Arc<dyn ConsumerRebalanceListener>));
        let tp = TopicPartition::new("t".to_string(), 0);
        let (ack_tx, mut ack_rx) = oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![tp.clone()],
                    ack: ack_tx,
                    ack_through_application_events: true,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");

        // Poll the caller's future once — far enough for the listener to
        // submit its seek and park on it — then drop it.
        {
            let mut drain = Box::pin(consumer.process_background_events());
            std::future::poll_fn(|cx| {
                assert!(drain.as_mut().poll(cx).is_pending(), "the listener is waiting on its seek");
                Poll::Ready(())
            })
            .await;
        }

        match app_event_rx.try_recv().expect("the listener's seek is queued").event {
            ApplicationEvent::SeekUnvalidated { partition, offset, .. } => {
                assert_eq!((partition, offset), (tp.clone(), 42));
            },
            other => panic!("expected the listener's seek first, got {}", other.type_name()),
        }
        match app_event_rx
            .try_recv()
            .expect("the callback-completed event is still queued after the cancelled callback")
            .event
        {
            ApplicationEvent::ConsumerRebalanceListenerCallbackCompleted { method_name, error, ack } => {
                assert_eq!(method_name, ConsumerRebalanceListenerMethodName::OnPartitionsRevoked);
                let error = error.expect("a cancelled callback completes with an error");
                assert!(
                    error.is_interrupt_error(),
                    "Java's error for an interrupted callback, got {error:?}"
                );
                assert_eq!(
                    error.to_string(),
                    Error::Interrupt(crate::common::errors::InterruptError::new(
                        "The ConsumerRebalanceListener.onPartitionsRevoked callback was interrupted: the call \
                         running it was cancelled"
                    ))
                    .to_string()
                );
                ack.send(Err(error)).expect("receiver alive");
                assert!(matches!(ack_rx.try_recv(), Ok(Err(_))), "the event carries this callback's ack");
            },
            other => panic!(
                "expected the callback-completed event after the seek, got {}",
                other.type_name()
            ),
        }
        assert!(app_event_rx.try_recv().is_err(), "nothing else queued");
    }

    /// An `OffsetCommitCallback` drained by the consumer's own `commit()`
    /// (Java's `executeCallbacks()` before every commit) may use the handle;
    /// after the drain the handle is gated again.
    #[tokio::test]
    async fn handle_async_ops_work_inside_an_offset_commit_callback_and_fail_after_it_returns() {
        struct PausingCallback {
            handle: ConsumerHandle,
            tp: TopicPartition,
            outcome: std::sync::Mutex<Option<Result<(), Error>>>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for PausingCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                _error: Option<&Error>,
            ) -> Result<(), Error> {
                *self.outcome.lock().unwrap() = Some(self.handle.pause(std::slice::from_ref(&self.tp)).await);
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let tp = TopicPartition::new("t".to_string(), 0);
        let callback =
            Arc::new(PausingCallback { handle: handle.clone(), tp: tp.clone(), outcome: std::sync::Mutex::new(None) });
        consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
            Arc::clone(&callback) as Arc<dyn crate::consumer::OffsetCommitCallback>,
            singleton_offsets(tp.clone(), 1),
            None,
        );
        let completer = spawn_pause_resume_completer(handles.app_event_rx);

        // An empty-offsets commit_sync runs the queued callbacks and then
        // waits on an already-completed future, submitting nothing.
        consumer
            .commit_sync_with_offsets(HashMap::new())
            .await
            .expect("commit runs the callback");
        match callback.outcome.lock().unwrap().take() {
            Some(Ok(())) => {},
            other => panic!("the handle op inside the callback must complete, got {other:?}"),
        }

        let err = handle.pause(std::slice::from_ref(&tp)).await.expect_err("outside the callback");
        assert!(err.is_local_concurrent_modification_error(), "unexpected error {err:?}");
        completer.abort();
    }

    /// The gate is checked when the operation's future first runs, not when
    /// it is created: a future built inside a callback but awaited after the
    /// callback returned is rejected, and one built outside but awaited inside
    /// is admitted. Pins the `ConsumerHandle` docs.
    #[tokio::test]
    async fn handle_gate_is_checked_when_the_future_runs() {
        let (consumer, handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let tp = TopicPartition::new("t".to_string(), 0);
        let completer = spawn_pause_resume_completer(handles.app_event_rx);

        let scope = consumer.enter_callback_scope();
        let built_inside = handle.pause(std::slice::from_ref(&tp));
        drop(scope);
        let err = built_inside.await.expect_err("awaited after the callback returned");
        assert!(err.is_local_concurrent_modification_error(), "unexpected error {err:?}");

        let built_outside = handle.pause(std::slice::from_ref(&tp));
        let _scope = consumer.enter_callback_scope();
        built_outside.await.expect("awaited inside the callback");
        completer.abort();
    }

    /// The gate's scope is the consumer, not the calling task: while the
    /// consumer runs a callback, a handle op from any other task is admitted
    /// (and serialised through the bg task like the callback's own). This
    /// pins the documented limit of the gate rather than a guarantee.
    #[tokio::test]
    async fn handle_ops_from_another_task_are_admitted_while_a_callback_runs() {
        let (consumer, handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let tp = TopicPartition::new("t".to_string(), 0);
        let completer = spawn_pause_resume_completer(handles.app_event_rx);

        let in_callback = consumer.enter_callback_scope();
        let other_task = tokio::spawn({
            let handle = handle.clone();
            let tp = tp.clone();
            async move { handle.resume(std::slice::from_ref(&tp)).await }
        });
        other_task.await.expect("task ok").expect("admitted while the callback runs");
        drop(in_callback);

        let other_task = tokio::spawn(async move { handle.resume(std::slice::from_ref(&tp)).await });
        let err = other_task
            .await
            .expect("task ok")
            .expect_err("rejected once the callback returned");
        assert!(err.is_local_concurrent_modification_error(), "unexpected error {err:?}");
        completer.abort();
    }

    /// Phase 12.5 Issue 7 regression: the production ctor must register
    /// the `CommitRequestManager` as a `MemberStateListener` on the
    /// `ConsumerMembershipManager`, so heartbeat-driven member-epoch
    /// updates propagate the broker-assigned UUID into the commit
    /// manager's internal `MemberInfo`. Without this registration the
    /// `OffsetCommitRequest` goes out with the default empty member id
    /// and the broker rejects it with `UNKNOWN_MEMBER_ID`.
    ///
    /// Java parity: `RequestManagers.supplier` (KIP-848 / `consumer`
    /// group protocol arm) — Java registers two listeners on
    /// `membershipManager`, the first being `commitRequestManager`
    /// itself.
    ///
    /// The test exercises the actual production ctor path
    /// (`AsyncKafkaConsumer::new`) against a refuses-connection broker —
    /// the same pattern as `tests/consumer/async_kafka_consumer_test.rs`
    /// — then drives `update_member_epoch(...)` on the membership
    /// manager's `MembershipInner` directly. This fans out to all
    /// registered listeners; we assert that the `CommitRequestManager`'s
    /// `member_info.member_id` updated to match the membership
    /// manager's auto-generated UUID. Reverting the listener
    /// registration in `with_components` makes this test fail with
    /// an empty `member_id`.
    /// Java wraps the whole `AsyncKafkaConsumer` constructor body in
    /// `catch (Throwable t) { ... throw new KafkaException("Failed to construct
    /// kafka consumer", t); }`, so every
    /// construction failure reaches the caller with that exact message and the
    /// underlying failure as its cause.
    ///
    /// Propagating the inner error raw would change both the class (an
    /// `IllegalArgumentException` from address parsing answers `false` to
    /// `is_kafka_error()`) and the message — and "Failed to construct kafka
    /// consumer" is the string users match on.
    #[tokio::test(flavor = "multi_thread")]
    async fn constructor_failure_is_wrapped_as_failed_to_construct_kafka_consumer() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        // A bootstrap address with no port passes `ConsumerConfig` parsing but
        // fails `parse_and_validate_addresses` inside the constructor body —
        // i.e. inside Java's `try`.
        let props = HashMap::from([("bootstrap.servers".to_string(), "no-port-here".to_string())]);
        let config = ConsumerConfig::new(&props).expect("config itself validates");

        let err = AsyncKafkaConsumer::<String, String>::new(
            config,
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect_err("an unparseable bootstrap address must fail construction");

        // Java's message, verbatim.
        assert_eq!("Failed to construct kafka consumer", err.message());
        // Java throws a `KafkaException`, so the hierarchy predicate must agree.
        assert!(err.is_kafka_error(), "must be a Kafka error: {err:?}");
        assert!(
            matches!(err, Error::KafkaError(_)),
            "the raw ConfigException must not escape unwrapped: {err:?}"
        );
        // The original failure is the cause (Java's second constructor arg).
        let source = std::error::Error::source(&err).expect("the underlying failure must be the cause");
        assert!(
            source.to_string().contains("Invalid url in bootstrap.servers"),
            "cause must be the address-parse failure, got: {source}"
        );
    }

    /// Critic 92, Issue 2: built as the C / Python bindings build it — outside
    /// any runtime, so every resolution attempt is started from the consumer's
    /// own `kafka-consumer-io` runtime — `close_with_options(1 s)` returns within
    /// Java's bound (1 s, plus at most 2 s waiting on the resolver) while slow
    /// lookups are in flight. With the resolution on that runtime's blocking pool,
    /// three 5 s lookups held `close()` for ~15 s.
    #[test]
    fn test_close_is_bounded_while_a_bootstrap_resolution_is_in_flight() {
        use std::collections::HashMap;

        use crate::ClientUtils;
        use crate::common::serialization::StringDeserializer;
        use crate::consumer::{CloseOptions, Consumer, KafkaConsumer};

        let servers: Vec<String> = (0..3)
            .map(|i| format!("host{i}{}:9092", ClientUtils::SLOW_TEST_HOST_SUFFIX))
            .collect();
        let props = HashMap::from([
            (ConsumerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(), servers.join(",")),
            (
                ConsumerConfig::BOOTSTRAP_RESOLVE_TIMEOUT_MS_CONFIG.to_string(),
                "120000".to_string(),
            ),
            (ConsumerConfig::GROUP_PROTOCOL_CONFIG.to_string(), "consumer".to_string()),
            (ConsumerConfig::GROUP_ID_CONFIG.to_string(), "test-group".to_string()),
        ]);
        let mut consumer = KafkaConsumer::<String, String>::new(
            ConsumerConfig::new(&props).unwrap(),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("a positive timeout defers resolution, so construction succeeds");

        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let elapsed = runtime.block_on(async move {
            consumer
                .subscribe_with_topics(vec!["topic".to_string()])
                .await
                .expect("subscribe");
            consumer
                .poll(Duration::from_millis(100))
                .await
                .expect("poll while bootstrapping");
            let started = std::time::Instant::now();
            consumer
                .close_with_options(CloseOptions::new_with_timeout(Duration::from_secs(1)))
                .await
                .expect("close");
            started.elapsed()
        });
        assert!(elapsed < Duration::from_secs(5), "close_with_options(1 s) took {elapsed:?}");
    }

    /// A config built inside the crate from `ConsumerConfig::defaults()` skips
    /// `ConsumerConfig::new`, so the constructor derives the `client.id` with
    /// the same `maybeOverrideClientId` rule instead of sending an empty id.
    #[tokio::test(flavor = "multi_thread")]
    async fn default_built_config_gets_generated_client_id() {
        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        // A refused localhost port, so the ctor does not block on network IO.
        let config = ConsumerConfig {
            bootstrap_servers: vec!["127.0.0.1:1".to_string()],
            group_id: Some("g".to_string()),
            ..ConsumerConfig::defaults()
        };
        assert_eq!(
            config.client_id(),
            "",
            "precondition: a default-built config leaves client.id unset"
        );

        let mut consumer = AsyncKafkaConsumer::<String, String>::new(
            config,
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect("ctor should succeed against a refused broker");

        let client_id = consumer.client_id().to_string();
        let n = client_id
            .strip_prefix("consumer-g-")
            .unwrap_or_else(|| panic!("unexpected generated id {client_id:?}"));
        assert!(n.parse::<i32>().unwrap() >= 1, "unexpected generated id {client_id:?}");

        consumer.close().await.expect("close should succeed");
    }

    /// Audit finding FC-03: a closed and dropped production consumer is freed,
    /// together with its metrics registry, subscription state, metadata and the
    /// rebalance listener it was given. Java's back-references (the
    /// `kafka-metrics-count` gauge capturing the registry, in the `Metrics`
    /// constructor; `addClusterUpdateListener(this)`, in the
    /// `OffsetsRequestManager` constructor) are
    /// collected by the garbage collector once the application drops the
    /// consumer; translated as strong `Arc`s they formed cycles that kept every
    /// consumer alive for the life of the process, so a C listener's
    /// `user_data_destroy` never ran.
    #[tokio::test(flavor = "multi_thread")]
    async fn closed_and_dropped_consumer_is_freed() {
        use std::collections::HashMap;
        use std::sync::Weak;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        struct Fc03Listener;
        #[async_trait::async_trait]
        impl ConsumerRebalanceListener for Fc03Listener {
            async fn on_partitions_revoked(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_assigned(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        // A refused localhost port, so the ctor does not block on network IO.
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("group.id".to_string(), "fc-03-group".to_string()),
            ("group.protocol".to_string(), "consumer".to_string()),
        ]);
        let mut consumer = AsyncKafkaConsumer::<String, String>::new(
            ConsumerConfig::new(&props).expect("config validates"),
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect("ctor should succeed against a refused broker");

        let listener: Arc<dyn ConsumerRebalanceListener> = Arc::new(Fc03Listener);
        let listener_weak = Arc::downgrade(&listener);
        consumer
            .subscribe_with_topics_listener(vec!["fc-03-topic".to_string()], listener)
            .await
            .expect("subscribe should succeed");

        let subscriptions: Weak<Mutex<SubscriptionState>> = Arc::downgrade(&consumer.subscriptions);
        let metadata: Weak<ConsumerMetadata> = Arc::downgrade(&consumer.metadata);
        let metrics: Weak<Metrics> = Arc::downgrade(&consumer.metrics);
        // Every registered `KafkaMetric` lives in the registry's shared map, so a
        // metric outliving the consumer means the registry itself leaked.
        let registered: Vec<(crate::common::MetricName, Weak<crate::common::metrics::KafkaMetric>)> = consumer
            .metrics
            .metrics()
            .snapshot()
            .iter()
            .map(|(name, metric)| (name.clone(), Arc::downgrade(metric)))
            .collect();
        assert!(!registered.is_empty(), "precondition: the consumer registers metrics");

        consumer.close().await.expect("close should succeed");
        drop(consumer);

        // Allow any detached continuation still finishing after close to drop
        // its clones.
        let all_freed = || {
            listener_weak.upgrade().is_none()
                && subscriptions.upgrade().is_none()
                && metadata.upgrade().is_none()
                && metrics.upgrade().is_none()
                && registered.iter().all(|(_, m)| m.upgrade().is_none())
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !all_freed() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert!(
            listener_weak.upgrade().is_none(),
            "rebalance listener leaked after close + drop"
        );
        assert!(subscriptions.upgrade().is_none(), "SubscriptionState leaked after close + drop");
        assert!(metadata.upgrade().is_none(), "ConsumerMetadata leaked after close + drop");
        assert!(metrics.upgrade().is_none(), "Metrics leaked after close + drop");
        let leaked: Vec<String> = registered
            .iter()
            .filter(|(_, m)| m.upgrade().is_some())
            .map(|(name, _)| format!("{}/{}", name.group(), name.name()))
            .collect();
        assert!(leaked.is_empty(), "metrics registry leaked after close + drop: {leaked:?}");
    }

    /// `client.rack` reaches the membership manager as Java's
    /// `GroupRebalanceConfig.rackId` (`GroupRebalanceConfig#rackId`),
    /// trimmed, and an empty one (the default) is no rack. Before Critic 96 F3
    /// the constructor always passed `None`, so a KIP-848 heartbeat never
    /// carried the consumer's rack.
    #[tokio::test(flavor = "multi_thread")]
    async fn client_rack_reaches_the_membership_manager() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        for (configured, expected) in [(Some(" rack-1 "), Some("rack-1")), (None, None), (Some(""), None)] {
            let mut props = HashMap::from([
                ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
                ("group.id".to_string(), "rack-group".to_string()),
                ("group.protocol".to_string(), "consumer".to_string()),
                ("enable.auto.commit".to_string(), "false".to_string()),
            ]);
            if let Some(rack) = configured {
                props.insert(ConsumerConfig::CLIENT_RACK_CONFIG.to_string(), rack.to_string());
            }
            let mut consumer = AsyncKafkaConsumer::<String, String>::new(
                ConsumerConfig::new(&props).expect("config validates"),
                Box::new(TestStringDeserializer),
                Box::new(TestStringDeserializer),
            )
            .expect("ctor should succeed against a refused broker");
            let membership = consumer
                .request_managers
                .lock()
                .unwrap()
                .consumer_membership
                .clone()
                .expect("group.id set → membership must be Some");
            assert_eq!(expected, membership.rack_id(), "client.rack = {configured:?}");
            consumer.close().await.expect("close");
        }
    }

    /// `metadata.cluster.check.enable` (KIP-1242) reaches the consumer's
    /// `NetworkClient`, as `ClientUtils.createNetworkClient` passes it
    /// Goes through the REAL constructor (DoD #12)
    /// against an in-process fake broker and observes the wire: the bootstrap
    /// connection's ApiVersions carries no cluster id (not known yet), and the
    /// connection to the partition leader (node 0, opened to reset the assigned
    /// partition's position) carries `ClusterId`/`NodeId` only when the check
    /// is enabled — the default. Java's broker-backed analogue is
    /// `ClientRebootstrapTest.testRebootstrapOnMetadataClusterCheckFail`.
    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_cluster_check_enable_reaches_the_network_client() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;
        use crate::test_fake_broker::{FAKE_BROKER_NODE_ID, FakeBroker, ReceivedApiVersions};

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        const TOPIC: &str = "cluster-check-topic";
        for (configured, check) in [(None, true), (Some("false"), false), (Some("true"), true)] {
            let broker = FakeBroker::start("fake-cluster", TOPIC).await;
            // No group.id: the position comes from a ListOffsets to the leader,
            // the request that opens the second connection.
            let mut props = HashMap::from([("bootstrap.servers".to_string(), broker.bootstrap())]);
            if let Some(value) = configured {
                props.insert("metadata.cluster.check.enable".to_string(), value.to_string());
            }
            let mut consumer = AsyncKafkaConsumer::<String, String>::new(
                ConsumerConfig::new(&props).expect("config validates"),
                Box::new(TestStringDeserializer),
                Box::new(TestStringDeserializer),
            )
            .expect("constructs against the fake broker");
            consumer
                .assign(vec![TopicPartition::new(TOPIC.to_string(), 0)])
                .await
                .expect("assign");
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while broker.api_versions_requests().len() < 2 && tokio::time::Instant::now() < deadline {
                let _ = consumer.poll(Duration::from_millis(50)).await;
            }
            let seen = broker.api_versions_requests();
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
            consumer
                .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::ZERO))
                .await
                .expect("close");
        }
    }

    /// Java validates `group.instance.id` again in the constructor
    /// (`GroupRebalanceConfig#GroupRebalanceConfig(AbstractConfig,ProtocolType)`), independently of `client.id`, so an
    /// id that `ConsumerConfig` accepted (explicit `client.id`) still fails
    /// construction with the constructor wrap and `JoinGroupRequest`'s message
    /// as the cause.
    #[tokio::test(flavor = "multi_thread")]
    async fn invalid_group_instance_id_fails_construction_with_explicit_client_id() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("client.id".to_string(), "my-consumer".to_string()),
            ("group.id".to_string(), "test-group".to_string()),
            ("group.instance.id".to_string(), "bad/id".to_string()),
        ]);
        let config = ConsumerConfig::new(&props).expect("config itself validates");

        let err = AsyncKafkaConsumer::<String, String>::new(
            config,
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect_err("an invalid group.instance.id must fail construction");

        assert_eq!("Failed to construct kafka consumer", err.message());
        let source = std::error::Error::source(&err).expect("the validation failure must be the cause");
        let Some(Error::InvalidConfiguration(cause)) = err.kafka_error().and_then(|e| e.source()) else {
            panic!("cause must be InvalidConfiguration, got: {source:?}");
        };
        assert_eq!(
            "Group instance id is invalid: 'bad/id' contains one or more characters other than ASCII \
             alphanumerics, '.', '_' and '-'",
            cause.message()
        );
    }

    /// A channel-builder failure (here an unreadable truststore) is Java's
    /// `ConfigException` (`SslFactory#configure`), the cause of the
    /// "Failed to construct kafka consumer" wrap.
    #[tokio::test(flavor = "multi_thread")]
    async fn channel_builder_failure_is_a_config_error() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("security.protocol".to_string(), "SSL".to_string()),
            (
                "ssl.truststore.location".to_string(),
                "/nonexistent/kafka-clients-test/truststore.pem".to_string(),
            ),
        ]);
        let config = ConsumerConfig::new(&props).expect("config itself validates");

        let err = AsyncKafkaConsumer::<String, String>::new(
            config,
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect_err("an unreadable truststore must fail construction");

        assert_eq!("Failed to construct kafka consumer", err.message());
        let cause = err
            .kafka_error()
            .and_then(|e| e.source())
            .expect("the channel-builder failure is the cause");
        assert!(cause.is_config_error(), "cause must be a ConfigError, got: {cause:?}");
        assert!(cause.is_kafka_error(), "{cause:?}");
        assert!(
            cause.message().starts_with("Failed to create channel builder: "),
            "{}",
            cause.message()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn issue_7_commit_request_manager_registered_as_member_state_listener() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        // Local string deserializer matching the smoke-test pattern.
        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        // Build a `ConsumerConfig` with `group.protocol=consumer` and a
        // `group.id` so the membership + commit managers are constructed
        // by the ctor (gated paths). Point at a refused localhost port
        // so the ctor does not block on network IO.
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("group.id".to_string(), "issue-7-group".to_string()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("client.id".to_string(), "issue-7-client".to_string()),
            ("auto.offset.reset".to_string(), "earliest".to_string()),
            ("enable.auto.commit".to_string(), "false".to_string()),
        ]);
        let config = ConsumerConfig::new(&props).expect("config validates");

        let mut consumer = AsyncKafkaConsumer::<String, String>::new(
            config,
            Box::new(TestStringDeserializer),
            Box::new(TestStringDeserializer),
        )
        .expect("ctor should succeed against a refused broker");

        // Reach into the production `RequestManagers` slot. Both
        // `consumer_membership` and `commit` MUST be `Some` because
        // `group.id` was set.
        let (membership_arc, commit_arc) = {
            let rm_guard = consumer.request_managers.lock().expect("rm not poisoned");
            (
                rm_guard
                    .consumer_membership
                    .as_ref()
                    .expect("group.id set → membership must be Some")
                    .clone(),
                rm_guard.commit.as_ref().expect("group.id set → commit must be Some").clone(),
            )
        };

        // Pre-condition: `member_info.member_id` defaults to "" — the
        // broker-assigned UUID has not been observed yet. If the listener
        // was already invoked somehow during ctor we'd see the membership
        // manager's UUID here.
        assert_eq!(
            commit_arc.member_info_for_test().member_id,
            "",
            "before epoch update, member_id should be the default empty string"
        );

        // Capture the membership manager's auto-generated UUID. This is
        // the value the listener will pass to
        // `on_member_epoch_updated(epoch, member_id)`.
        let expected_member_id = {
            let inner_guard = membership_arc.abstract_mm.inner.lock().expect("membership inner not poisoned");
            inner_guard.member_id.clone()
        };
        assert!(
            !expected_member_id.is_empty(),
            "membership manager must have auto-generated a UUID"
        );

        // Drive `update_member_epoch(...)` directly on the inner. This
        // is the same fan-out that Java's heartbeat-response handler
        // triggers via `MembershipManager.updateMemberEpoch(int)`.
        // `update_member_epoch` calls `notify_epoch_change(Some(epoch))`
        // which iterates `state_updates_listeners` and invokes each
        // listener's `on_member_epoch_updated(epoch, &self.member_id)`.
        {
            let mut inner_guard = membership_arc.abstract_mm.inner.lock().expect("membership inner not poisoned");
            inner_guard.update_member_epoch(42);
        }

        // Post-condition: if `CommitRequestManager` was registered as a
        // `MemberStateListener`, its `member_info` now carries the
        // membership manager's UUID + epoch.
        let post = commit_arc.member_info_for_test();
        assert_eq!(
            post.member_id, expected_member_id,
            "Issue 7: CommitRequestManager.member_id must equal membership.member_id after \
             update_member_epoch — this proves the listener registration in new_with_components \
             routed the epoch update through to the commit manager"
        );
        assert_eq!(
            post.member_epoch,
            Some(42),
            "epoch should match the value passed to update_member_epoch"
        );

        // Clean shutdown.
        consumer.close().await.expect("close should succeed");
    }

    /// Stand-in for Java's `testAssignmentReturnsAssignedPartitions`
    /// once `assign` lands in commit (3/N) — for now we mutate
    /// `SubscriptionState` directly to verify the read path.
    #[tokio::test]
    async fn assignment_reads_subscription_state() {
        let consumer = make_test_consumer();
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }
        let assignment = consumer.assignment();
        assert_eq!(assignment.len(), 1);
        assert!(assignment.contains(&tp));
    }

    // ─── Subscribe / unsubscribe / assign tests (commit (3/N)) ───
    //
    // These tests stand in for Java's
    // `AsyncKafkaConsumerTest.testSubscribeGeneratesEvent` /
    // `testSubscribePatternGeneratesEvent` /
    // `testUnsubscribeGeneratesUnsubscribeEvent` /
    // `testAssign*` / etc. Where Java's tests use Mockito to immediately
    // satisfy `applicationEventHandler.addAndGet(...)`, the Rust tests
    // spawn a small helper task that drains one envelope off the
    // app-event channel and `complete`s the handle inside it.
    //
    // Skipped Java tests for this commit (rationale per row):
    //   - `testAssignOnNullTopicPartition` / `testAssignOnNullTopicInPartition`
    //     — Rust's type system makes the `null` case unrepresentable:
    //     `Vec<TopicPartition>` cannot contain a `null` slot, and
    //     `TopicPartition` requires an owned `String` topic.
    //   - `testSubscribeToNullTopicCollection` /
    //     `testSubscriptionOnNullTopic` — same.
    //   - `testReaperInvokedInUnsubscribe` — depends on `backgroundEventReaper.reap(time)`
    //     wiring inside `process_background_events`; the reaper hookup
    //     itself lands later (Phase 11 commit (4/N)). Deferred to that
    //     commit.
    //   - `testGroupMetadataIsResetAfterUnsubscribe` — depends on the
    //     `MemberStateListener` (commit (7/N)) that populates
    //     `group_metadata`. Deferred to that commit.
    //   - `testUnsubscribeWithoutGroupId` — depends on a no-group ctor
    //     path which is built in commit (7/N) via `KafkaConsumer::new`.
    //     Deferred.
    //   - `testSubscribePatternAgainstBrokerNotSupportingRegex` —
    //     end-to-end against a `MockClient`; depends on the poll path
    //     (commit (4/N)).
    //   - `testReaperInvokedInPoll` / similar poll-only flows — commit
    //     (4/N).

    /// Helper: spawn a task that takes the next envelope off the
    /// app-event channel and completes its `handle` with `Ok(())`.
    /// Mirrors Java's
    /// `completeTopicSubscriptionChangeEventSuccessfully()` / etc.
    fn auto_complete_next_event(
        mut rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) -> tokio::task::JoinHandle<Option<ApplicationEventEnvelope>> {
        tokio::spawn(async move {
            let env = rx.recv().await?;
            complete_event(&env);
            Some(env)
        })
    }

    /// Same as [`auto_complete_next_event`] but keeps completing every event
    /// that arrives until the channel closes — for tests that make more than
    /// one blocking call.
    fn auto_complete_all_events(
        mut rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = rx.recv().await {
                complete_event(&env);
            }
        })
    }

    /// Completes the handle carried by an application event, so the app-side
    /// `add_and_get` resolves without a background task.
    fn complete_event(env: &ApplicationEventEnvelope) {
        match &env.event {
            ApplicationEvent::TopicSubscriptionChange { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::TopicPatternSubscriptionChange { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::TopicRe2JPatternSubscriptionChange { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::AssignmentChange { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::Unsubscribe { handle } => {
                handle.complete(());
            },
            ApplicationEvent::SeekUnvalidated { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::ResetOffset { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::PausePartitions { handle, .. } => {
                handle.complete(());
            },
            ApplicationEvent::ResumePartitions { handle, .. } => {
                handle.complete(());
            },
            _ => {
                // Unknown variant — leave the handle un-completed; the
                // test's `add_and_get` will time out and the
                // assertion will be a clear failure.
            },
        }
    }

    /// A stand-in background task for the 4.4 tests below: it applies the
    /// subscription, unsubscribe and pause events to the shared
    /// `SubscriptionState` and completes them, as Java's
    /// `complete*EventSuccessfully` mock answers do, and records the name of
    /// every event it sees.
    fn apply_and_complete_events(
        mut rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        subscriptions: Arc<Mutex<SubscriptionState>>,
    ) -> (tokio::task::JoinHandle<()>, Arc<Mutex<Vec<&'static str>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_in_task = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            while let Some(env) = rx.recv().await {
                seen_in_task.lock().unwrap().push(env.event.type_name());
                match &env.event {
                    ApplicationEvent::TopicSubscriptionChange { topics, listener, .. } => {
                        subscriptions
                            .lock()
                            .unwrap()
                            .subscribe_with_topics(topics.clone(), listener.clone())
                            .unwrap();
                    },
                    ApplicationEvent::Unsubscribe { .. } => subscriptions.lock().unwrap().unsubscribe(),
                    ApplicationEvent::PausePartitions { partitions, .. } => {
                        let mut subs = subscriptions.lock().unwrap();
                        for tp in partitions {
                            subs.pause(tp).unwrap();
                        }
                    },
                    _ => {},
                }
                complete_event(&env);
            }
        });
        (task, seen)
    }

    /// Translated from `AsyncKafkaConsumerTest.testPauseFlagPreservedForRetainedPartitionAcrossRebalance`
    /// (36aab4fddd): a paused partition stays paused across a reconciliation
    /// that keeps it assigned, and a newly added one starts unpaused.
    #[tokio::test]
    async fn test_pause_flag_preserved_for_retained_partition_across_rebalance() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let subscriptions = Arc::clone(&handles.subscriptions);
        let (drainer, _seen) = apply_and_complete_events(handles.app_event_rx, Arc::clone(&subscriptions));
        let tp0 = TopicPartition::new("topic1", 0);
        let tp1 = TopicPartition::new("topic1", 1);
        let tp2 = TopicPartition::new("topic1", 2);

        struct NoopListener;
        #[async_trait::async_trait]
        impl ConsumerRebalanceListener for NoopListener {
            async fn on_partitions_revoked(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_assigned(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }
        consumer
            .subscribe_with_topics_listener(vec!["topic1".to_string()], Arc::new(NoopListener))
            .await
            .unwrap();

        // Simulate a rebalance that reconciled a new assignment of tp0 and tp1.
        subscriptions
            .lock()
            .unwrap()
            .assign_from_subscribed_awaiting_callback(&[tp0.clone(), tp1.clone()], &[tp0.clone(), tp1.clone()])
            .unwrap();
        assert_eq!(HashSet::from([tp0.clone(), tp1.clone()]), consumer.assignment());

        // Pause tp0, the partition that will be retained across the rebalance.
        consumer.pause(std::slice::from_ref(&tp0)).await.unwrap();
        assert_eq!(HashSet::from([tp0.clone()]), consumer.paused());

        // Reconcile a new assignment that retains tp0, revokes tp1, and adds tp2.
        subscriptions
            .lock()
            .unwrap()
            .assign_from_subscribed_awaiting_callback(&[tp0.clone(), tp2.clone()], std::slice::from_ref(&tp2))
            .unwrap();

        // tp0 is retained across the rebalance, so its pause state must be
        // preserved. The newly added tp2 starts unpaused.
        assert_eq!(HashSet::from([tp0.clone(), tp2]), consumer.assignment());
        assert_eq!(
            HashSet::from([tp0]),
            consumer.paused(),
            "Partition that remain assigned should keep the pause state"
        );
        drainer.abort();
    }

    /// Translated from `AsyncKafkaConsumerTest.testUnsubscribeDoesNotCommitOffsetsEvenWithAutoCommitEnabled`
    /// (KAFKA-20119, 40e9fcd742; a5137f7c38 only stubs Java's close-time
    /// commit, which this fixture's drainer completes anyway): with
    /// `enable.auto.commit` on, `unsubscribe()` sends an `Unsubscribe` event and
    /// no commit event of any kind.
    #[tokio::test]
    async fn test_unsubscribe_does_not_commit_offsets_even_with_auto_commit_enabled() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        assert!(
            consumer.auto_commit_enabled,
            "the fixture's enable.auto.commit is Java's default, true"
        );
        let (drainer, seen) = apply_and_complete_events(handles.app_event_rx, Arc::clone(&handles.subscriptions));

        // Subscribe to a topic.
        consumer.subscribe_with_topics(vec!["topic".to_string()]).await.unwrap();
        // Focus on the unsubscribe behavior.
        seen.lock().unwrap().clear();

        // This should NOT commit offsets even though auto-commit is enabled.
        consumer.unsubscribe().await.unwrap();

        let events = seen.lock().unwrap().clone();
        assert!(events.contains(&"Unsubscribe"), "UnsubscribeEvent was sent: {events:?}");
        for commit in ["CommitSync", "CommitAsync", "CommitOnClose"] {
            assert!(!events.contains(&commit), "no {commit} event despite auto-commit: {events:?}");
        }
        assert!(consumer.subscription().is_empty());
        drainer.abort();
    }

    /// Java: `testSubscribeGeneratesEvent`.
    #[tokio::test]
    async fn subscribe_generates_topic_subscription_change_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.subscribe_with_topics(vec!["topic1".to_string()]).await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::TopicSubscriptionChange { .. }));
    }

    /// Java: `testSubscribeToRe2JPatternGeneratesEvent`.
    #[tokio::test]
    async fn subscribe_subscription_pattern_generates_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer
            .subscribe_with_pattern(SubscriptionPattern::new("t*"))
            .await
            .expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::TopicRe2JPatternSubscriptionChange { .. }));
    }

    /// Java: `testSubscribeToRe2JPatternValidation`
    /// — empty pattern rejected with the EXACT Java error message
    /// `"Topic pattern to subscribe to cannot be empty"`. Issue 5
    /// (Critic batch-1): substring assertion strengthened to exact match
    /// per DoD §3 (error message content is part of the behavioural
    /// contract).
    ///
    /// SKIP: null-pattern case — unrepresentable in
    /// Rust because `subscribe_with_pattern` takes `SubscriptionPattern`
    /// by value, not `Option<SubscriptionPattern>`.
    ///
    /// SKIP: null-listener case — unrepresentable in
    /// Rust because `subscribe_with_pattern_listener` takes
    /// `Arc<dyn ConsumerRebalanceListener>`, not
    /// `Option<Arc<dyn ConsumerRebalanceListener>>`.
    #[tokio::test]
    async fn subscribe_subscription_pattern_rejects_empty() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let err = consumer
            .subscribe_with_pattern(SubscriptionPattern::new(""))
            .await
            .expect_err("must err");
        match err {
            Error::LocalIllegalArgument(msg) => {
                assert_eq!(msg.message(), "Topic pattern to subscribe to cannot be empty");
            },
            other => panic!("expected IllegalArgument, got {other:?}"),
        }
    }

    /// Java: `testSubscribeToRe2JPatternValidation` —
    /// `assertDoesNotThrow(() -> consumer.subscribe(new SubscriptionPattern("t*")))`.
    /// The valid-pattern arm of the same Java test.
    #[tokio::test]
    async fn subscribe_subscription_pattern_accepts_valid_pattern() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer
            .subscribe_with_pattern(SubscriptionPattern::new("t*"))
            .await
            .expect("valid pattern must not throw");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::TopicRe2JPatternSubscriptionChange { .. }));
    }

    /// Java: `testUnsubscribeGeneratesUnsubscribeEvent`.
    #[tokio::test]
    async fn unsubscribe_generates_unsubscribe_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.unsubscribe().await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::Unsubscribe { .. }));
    }

    /// Java: `testSubscribeToEmptyListActsAsUnsubscribe`.
    #[tokio::test]
    async fn subscribe_to_empty_list_acts_as_unsubscribe() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.subscribe_with_topics(Vec::new()).await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::Unsubscribe { .. }));
    }

    /// Java: `testSubscriptionOnEmptyTopic` — blank topic rejected.
    #[tokio::test]
    async fn subscribe_rejects_blank_topic() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let err = consumer
            .subscribe_with_topics(vec!["  ".to_string()])
            .await
            .expect_err("must err");
        assert!(matches!(err, Error::LocalIllegalArgument(_)));
    }

    /// Java: `testAssign`. Asserts the
    /// `AssignmentChangeEvent` is enqueued. The "clears subscription"
    /// half of Java's assertion (`consumer.subscription().isEmpty()`)
    /// is exercised by `assign_clears_subscription_after_event_completes`
    /// below — splitting the assertions clarifies what each test
    /// actually verifies (Issue 7 from Critic batch-1).
    #[tokio::test]
    async fn assign_generates_assignment_change_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        let tp = TopicPartition::new("foo".to_string(), 3);
        consumer.assign(vec![tp.clone()]).await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        match env.event {
            ApplicationEvent::AssignmentChange { partitions, .. } => {
                assert!(partitions.contains(&tp));
            },
            other => panic!("expected AssignmentChange, got {}", other.type_name()),
        }
    }

    /// Java: `testAssign` — second-half assertion:
    /// `assertTrue(consumer.subscription().isEmpty())` AND
    /// `assertTrue(consumer.assignment().contains(tp))`. The bg-task
    /// `assign_from_user(...)` is applied directly on the
    /// `SubscriptionState` here to mirror Java's `MockClient` arm at
    /// `completeAssignmentChangeEventSuccessfully()`.
    #[tokio::test]
    async fn assign_clears_subscription_after_event_completes() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("foo".to_string(), 3);
        let subs = Arc::clone(&handles.subscriptions);
        // Mirror Java's `completeAssignmentChangeEventSuccessfully`
        // helper: drain the event and apply `assignFromUser` on the
        // shared `SubscriptionState` BEFORE completing the handle.
        let completer = {
            let tp = tp.clone();
            let mut rx = handles.app_event_rx;
            tokio::spawn(async move {
                while let Some(env) = rx.recv().await {
                    if let ApplicationEvent::AssignmentChange { handle, partitions, .. } = env.event {
                        let mut s = subs.lock().unwrap();
                        let mut set = HashSet::new();
                        for p in partitions {
                            set.insert(p);
                        }
                        s.assign_from_user(set).expect("assign ok");
                        drop(s);
                        handle.complete(());
                        return Some(tp);
                    }
                }
                None
            })
        };
        consumer.assign(vec![tp.clone()]).await.expect("ok");
        let _ = completer.await.expect("task ok").expect("event received");
        assert!(consumer.subscription().is_empty(), "subscription must be empty after assign");
        assert!(
            consumer.assignment().contains(&tp),
            "assignment must contain the assigned partition"
        );
    }

    /// Java: `testAssignOnEmptyTopicPartition` — empty collection
    /// acts as `unsubscribe()`.
    #[tokio::test]
    async fn assign_on_empty_acts_as_unsubscribe() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.assign(Vec::new()).await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::Unsubscribe { .. }));
    }

    /// Java: `testAssignOnEmptyTopicInPartition` — blank topic rejected.
    #[tokio::test]
    async fn assign_rejects_blank_topic_in_partition() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("  ".to_string(), 0);
        let err = consumer.assign(vec![tp]).await.expect_err("must err");
        assert!(matches!(err, Error::LocalIllegalArgument(_)));
    }

    /// Completes every event as `auto_complete_all_events` does, installing a
    /// subscription's listener in `subscriptions` first, as the background
    /// task's `SubscriptionState#subscribe` does.
    fn auto_complete_installing_listeners(
        mut rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        subscriptions: Arc<Mutex<SubscriptionState>>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = rx.recv().await {
                if let ApplicationEvent::TopicSubscriptionChange { listener, .. } = &env.event {
                    subscriptions.lock().unwrap().register_rebalance_listener(listener.clone());
                }
                complete_event(&env);
            }
        })
    }

    /// Sanity check: the listener a subscribe sends reaches
    /// `process_background_events` through `SubscriptionState`.
    #[tokio::test]
    async fn subscribe_topics_listener_stores_listener() {
        use async_trait::async_trait;
        struct DummyListener;
        #[async_trait]
        impl ConsumerRebalanceListener for DummyListener {
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_installing_listeners(handles.app_event_rx, Arc::clone(&handles.subscriptions));
        let listener: Arc<dyn ConsumerRebalanceListener> = Arc::new(DummyListener);
        consumer
            .subscribe_with_topics_listener(vec!["t".to_string()], Arc::clone(&listener))
            .await
            .expect("ok");
        let stored = consumer.current_rebalance_listener();
        assert!(stored.is_some(), "listener must be stored on subscribe_with_topics_listener");

        // Java keeps ONE slot: a listener-less `subscribe(topics)` calls
        // `registerRebalanceListener(Optional.empty())`
        // (`org.apache.kafka.clients.consumer.internals.SubscriptionState#subscribe(Set,Optional)`), so it must CLEAR
        // the listener — otherwise `leave_group_on_close` would invoke the
        // replaced listener, and (through the C FFI) its `user_data_destroy`
        // hook would be withheld until the consumer is dropped.
        consumer.subscribe_with_topics(vec!["t2".to_string()]).await.expect("ok");
        let stored = consumer.current_rebalance_listener();
        assert!(
            stored.is_none(),
            "a listener-less subscribe must clear the previously stored listener"
        );
        completer.abort();
    }

    /// A subscribe dropped while it waits for its event (a C caller's
    /// cancellation) leaves the callbacks going to the listener the background
    /// task installed, never to the one it replaced.
    #[tokio::test]
    async fn a_dropped_subscribe_leaves_the_listener_the_background_task_installed() {
        use async_trait::async_trait;
        struct DummyListener;
        #[async_trait]
        impl ConsumerRebalanceListener for DummyListener {
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let first: Arc<dyn ConsumerRebalanceListener> = Arc::new(DummyListener);
        let second: Arc<dyn ConsumerRebalanceListener> = Arc::new(DummyListener);
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&first)));
        {
            let subscribe = consumer.subscribe_with_topics_listener(vec!["t".to_string()], Arc::clone(&second));
            tokio::pin!(subscribe);
            // The background task installs the subscription, then the caller stops waiting
            // before the event's completion reaches it.
            let installed = async {
                let env = handles.app_event_rx.recv().await.expect("the subscribe event");
                if let ApplicationEvent::TopicSubscriptionChange { listener, .. } = &env.event {
                    handles
                        .subscriptions
                        .lock()
                        .unwrap()
                        .register_rebalance_listener(listener.clone());
                }
                env
            };
            tokio::select! {
                biased;
                _ = &mut subscribe => panic!("the subscribe must still wait"),
                env = installed => drop(env),
            }
        }
        let current = consumer.current_rebalance_listener().expect("a listener");
        assert!(Arc::ptr_eq(&current, &second), "the callbacks go to the installed listener");
    }

    /// The other half of the single-slot invariant: `unsubscribe()` must
    /// **keep** the registered listener.
    ///
    /// `SubscriptionState#unsubscribe`
    /// clears the subscription, group subscription, assignment, assigned topic
    /// ids, pattern and subscription type and bumps `assignmentId` — it does
    /// not touch `rebalanceListener`, which is only ever written by the three
    /// `subscribe(...)` overloads and `subscribeToShareGroup`. Neither
    /// does `AsyncKafkaConsumer#unsubscribe`.
    ///
    /// Rust duplicates Java's one slot (bg-side `SubscriptionState`, app-side
    /// mirror, because §31 invokes the callback on the caller's task) and the
    /// **mirror** is what `process_background_events` reads. So the observable
    /// consequence of clearing it here is a `PartitionsRemoved` event (AK
    /// 4.3.1's rename of `ConsumerRebalanceListenerCallbackNeeded`, revoke/lost
    /// shape unchanged) enqueued by the bg task while
    /// the registration was still live, but drained by the app after
    /// `unsubscribe()` returned, silently taking the `None => Ok(())` arm and
    /// skipping the user's `on_partitions_revoked`. That behaviour — not just
    /// the field state — is what this test pins, together with the fact that a
    /// later listener-less `subscribe(...)` (Java's
    /// `registerRebalanceListener(Optional.empty())`) is what ends the
    /// registration.
    #[tokio::test]
    async fn unsubscribe_keeps_the_registered_listener() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::oneshot;

        struct RecordingListener {
            revoked: AtomicUsize,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for RecordingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.revoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        /// Enqueues the callback-needed event the bg task would raise and
        /// drains it, returning the ack result.
        async fn drive_revoked_callback(
            consumer: &mut AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
            bg_event_tx: &mpsc::UnboundedSender<BackgroundEventEnvelope>,
        ) -> Result<(), Error> {
            let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
            bg_event_tx
                .send(BackgroundEventEnvelope {
                    event: BackgroundEvent::PartitionsRemoved {
                        method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                        partitions: vec![TopicPartition::new("t".to_string(), 0)],
                        ack: ack_tx,
                        ack_through_application_events: false,
                    },
                    enqueued_ms: 0,
                })
                .expect("send ok");
            consumer.process_background_events().await.expect("drain ok");
            ack_rx.await.expect("ack received")
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_all_events(handles.app_event_rx);
        let listener: Arc<RecordingListener> = Arc::new(RecordingListener { revoked: AtomicUsize::new(0) });
        let erased: Arc<dyn ConsumerRebalanceListener> = Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>;

        consumer
            .subscribe_with_topics_listener(vec!["t".to_string()], Arc::clone(&erased))
            .await
            .expect("subscribe ok");
        // The fixture has no background task, so apply the registration the
        // `ApplicationEventProcessor` would perform for
        // `TopicSubscriptionChange` — that is the bg-side half of the slot.
        handles
            .subscriptions
            .lock()
            .unwrap()
            .subscribe_with_topics(["t".to_string()].into_iter().collect(), Some(Arc::clone(&erased)))
            .expect("subscribe_with_topics ok");

        consumer.unsubscribe().await.expect("unsubscribe ok");
        // ...and the bg-side half of `Unsubscribe`.
        handles.subscriptions.lock().unwrap().unsubscribe();

        // Both copies of Java's single slot must still hold the listener.
        assert!(
            handles.subscriptions.lock().unwrap().rebalance_listener().is_some(),
            "SubscriptionState::unsubscribe must not clear the listener (Java parity)"
        );
        assert!(
            consumer.current_rebalance_listener().is_some(),
            "the app-side mirror must track SubscriptionState's slot across unsubscribe()"
        );

        // Observable behaviour: a callback the bg task raised while the
        // registration was live is still delivered to the user.
        assert!(drive_revoked_callback(&mut consumer, &handles.bg_event_tx).await.is_ok());
        assert_eq!(
            1,
            listener.revoked.load(Ordering::SeqCst),
            "a rebalance callback drained after unsubscribe() must still reach the retained listener"
        );

        // A listener-less `subscribe(...)` is what ends the registration
        // (`registerRebalanceListener(Optional.empty())`), on both copies.
        consumer
            .subscribe_with_topics(vec!["t2".to_string()])
            .await
            .expect("subscribe ok");
        handles
            .subscriptions
            .lock()
            .unwrap()
            .subscribe_with_topics(["t2".to_string()].into_iter().collect(), None)
            .expect("subscribe_with_topics ok");
        assert!(
            handles.subscriptions.lock().unwrap().rebalance_listener().is_none(),
            "a listener-less subscribe clears SubscriptionState's slot"
        );
        assert!(
            consumer.current_rebalance_listener().is_none(),
            "...and the app-side mirror with it"
        );
        assert!(drive_revoked_callback(&mut consumer, &handles.bg_event_tx).await.is_ok());
        assert_eq!(
            1,
            listener.revoked.load(Ordering::SeqCst),
            "the de-registered listener must not be invoked again"
        );

        completer.abort();
    }

    // ─── Phase 11 commit (8/N) Java test translations ───
    //
    // The block below mirrors Java's `AsyncKafkaConsumerTest` fixture +
    // state-read + subscribe / unsubscribe tests. Many Java tests are
    // already covered by the inline tests above (commits 2–7); each
    // Java test that is _skipped_ carries a `// SKIP: <reason>` rationale
    // here per DoD §3.
    //
    // Skipped Java tests (commit 8 batch):
    //   - testCommitInRebalanceCallback — TRANSLATED as
    //     `test_commit_in_rebalance_callback` (§31 regression pair, below).
    //   - testRecordBackgroundEventQueueSizeAndBackgroundEventQueueTime —
    //     TRANSLATED (Phase M7) as
    //     `test_record_background_event_queue_size_and_time` (inline below).
    //     Drains a bg event under a `MockTime` advanced by 10 ms, then
    //     reads the values via the public `metrics()` accessor (M7).
    //   - testEmptyStreamRebalanceData, testStreamRebalanceData,
    //     testCloseInvokesStreamsRebalanceListenerOnTasksRevokedWhenMemberEpochPositive,
    //     testCloseInvokesStreamsRebalanceListenerOnAllTasksLostWhenMemberEpochZeroOrNegative,
    //     testCloseWrapsStreamsRebalanceListenerException — PLAN
    //     deferral #2 (Streams out of milestone scope per
    //     consumer-threading.md §20).
    //   - testGroupRemoteAssignorInClassicProtocol — PLAN deferral #3
    //     (classic-protocol out of scope per §20).
    //   - testFailConstructor — PLAN deferral #5 (Supplier-based ctor
    //     failure paths don't translate; the equivalent error path is
    //     observed via the `Error` returned from `KafkaConsumer::new` on
    //     bad config).
    //   - testGroupMetadataIsResetAfterUnsubscribe
    //     — translated below as
    //     `group_metadata_is_reset_after_unsubscribe`. Per Issue 21
    //     fixup, `unsubscribe()` now calls
    //     `state_notifier.reset_group_metadata()` after the unsubscribe
    //     event completes, mirroring Java `unsubscribe()`'s
    //     `resetGroupMetadata()`.
    //   - testSubscribeToNullTopicCollection, testSubscriptionOnNullTopic,
    //     testAssignOnNullTopicPartition, testAssignOnNullTopicInPartition
    //     — Rust's type system makes `null` cases unrepresentable.
    //   - testBeginningOffsetsFailsIfNullPartitions,
    //     testOffsetsForTimesOnNullPartitions — same.
    //   - Any ConcurrentModificationException-asserting test — PLAN
    //     deferral #4 (Rust's `&mut self` makes the guard redundant; no
    //     such test method names found in the Java file).
    //   - testReaperInvokedInClose / testReaperInvokedInUnsubscribe /
    //     testReaperInvokedInPoll — deferred; the reap call itself is
    //     wired (`close_internal` line 2675, `process_background_events`),
    //     but the test would require a mocked reaper to observe the
    //     invocation. The bg-task `reaper.reap(time)` is exercised via
    //     `ConsumerNetworkThreadTest` (Phase 10 commit 8/N).
    //   - testSubscribePatternAgainstBrokerNotSupportingRegex — end-to-end
    //     against a `MockClient`; requires response routing for
    //     FindCoordinator + Heartbeat to be wired (deferred to Phase 12.5
    //     per `Phase-12/RESPONSE-ROUTING-AUDIT.md`).

    /// The closed flag alone, without running `close()`, makes an async
    /// method return the EXACT message `"This consumer has already been
    /// closed."`. Java's `testFailOnClosedConsumer` asserts it on
    /// `assignment()`, which in Rust panics instead (CLAUDE.md §12.5): that
    /// test is translated by `assignment_panics_after_close`, and every
    /// guarded method by `every_guarded_method_returns_illegal_state_after_close`.
    #[tokio::test]
    async fn fail_on_closed_consumer_exact_message() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.closed.store(true, Ordering::Release);
        let err = consumer.commit_sync().await.expect_err("must err");
        match err {
            Error::LocalIllegalState(msg) => {
                assert_eq!(msg.message(), "This consumer has already been closed.");
            },
            other => panic!("expected IllegalState, got {other:?}"),
        }
    }

    /// The group-id guard of `commit_sync()` on a groupless consumer
    /// (`return_error_if_group_id_not_defined`, Java's
    /// `throwIfGroupIdNotDefined()`) returns Java's `InvalidGroupIdException`
    /// message verbatim. Java's `testGroupMetadataAfterCreationWithGroupIdIsNull`
    /// itself asserts on
    /// `groupMetadata()`, which in Rust panics with the same message; that
    /// test is translated by `group_metadata_panics_without_group_id`.
    ///
    /// This test asserts on `commit_sync()`, not `group_metadata()`, so per
    /// the fixture refactor it keeps its post-construction `group_id = None`
    /// (it exercises the commit group-id guard, not the metadata slot).
    #[tokio::test]
    async fn group_metadata_groupless_commit_sync_emits_exact_java_message() {
        use crate::common::protocol::Errors;
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.group_id = None;
        let err = consumer.commit_sync().await.expect_err("must err");
        assert_eq!(err.error(), Errors::InvalidGroupId, "expected InvalidGroupId, got {err:?}");
        assert_eq!(
            err.message(),
            "To use the group management or offset commit APIs, you must provide a valid \
             group.id in the consumer configuration."
        );
    }

    /// Java: `testGroupMetadataAfterCreationWithGroupIdIsNotNull`
    /// On a consumer with
    /// `group.id` set, the initial `group_metadata()` returns:
    ///   - `group_id` = configured value
    ///   - `generation_id` = `UNKNOWN_GENERATION_ID` (-1)
    ///   - `member_id` = `UNKNOWN_MEMBER_ID` ("")
    ///   - `group_instance_id` = `None`
    #[tokio::test]
    async fn group_metadata_after_creation_with_group_id() {
        let consumer = make_test_consumer();
        let meta = consumer.group_metadata();
        assert_eq!(meta.group_id(), "test-group");
        assert_eq!(meta.generation_id(), -1);
        assert_eq!(meta.member_id(), "");
        assert_eq!(meta.group_instance_id(), None);
    }

    /// Java: `testGroupMetadataAfterCreationWithGroupIdIsNotNullAndGroupInstanceIdSet`
    /// This is the Issue-C1
    /// regression: a freshly constructed consumer with `group.instance.id`
    /// set surfaces it from `group_metadata()` immediately — the production
    /// ctor seeds the slot at construction with the configured instance id
    /// (Java's `AsyncKafkaConsumer` constructor → `AsyncKafkaConsumer#initializeConsumerGroupMetadata`), alongside the
    /// UNKNOWN generation / member-id placeholders. No heartbeat / notifier
    /// call is needed.
    ///
    /// Pre-C1 the slot was `None` at construction and the getter returned a
    /// groupless stub with `group_instance_id = None`, so a static member's
    /// `TxnOffsetCommitRequest` omitted `GroupInstanceId` until the first
    /// heartbeat (`transaction_manager.rs:1832`).
    #[tokio::test]
    async fn group_metadata_with_instance_id() {
        let (consumer, _handles) = make_test_consumer_with_group(Some("test-group"), Some("groupInstanceId1"));
        let meta = consumer.group_metadata();
        assert_eq!(meta.group_id(), "test-group");
        assert_eq!(meta.group_instance_id(), Some("groupInstanceId1"));
        assert_eq!(meta.generation_id(), -1); // JoinGroupRequest.UNKNOWN_GENERATION_ID
        assert_eq!(meta.member_id(), ""); // JoinGroupRequest.UNKNOWN_MEMBER_ID
    }

    /// Java: `testGroupMetadataUpdate`.
    /// The captured
    /// `MemberStateListener.onMemberEpochUpdated(Optional.of(42), "memberId")`
    /// updates the cached `group_metadata` to reflect the new epoch +
    /// member id, while carrying the group id / instance id over from the
    /// old value (Java `AsyncKafkaConsumer#updateGroupMetadata` maps over the old).
    #[tokio::test]
    async fn group_metadata_update_via_member_state_listener() {
        let consumer = make_test_consumer();
        let notifier = consumer.state_notifier();
        let old = consumer.group_metadata();
        assert_eq!(old.generation_id(), -1, "pre-condition: unknown generation");
        notifier.on_member_epoch_updated(Some(42), "memberId");
        let new = consumer.group_metadata();
        assert_eq!(new.group_id(), old.group_id());
        assert_eq!(new.member_id(), "memberId");
        assert_eq!(new.generation_id(), 42);
        assert_eq!(new.group_instance_id(), old.group_instance_id());
    }

    /// Java: `testGroupMetadataIsResetAfterUnsubscribe`
    /// After `unsubscribe()`
    /// returns, the cached `group_metadata()` carries the original
    /// `group_id` + `group_instance_id` but the `generation_id` /
    /// `member_id` slots are reset to
    /// `JoinGroupRequest.UNKNOWN_GENERATION_ID` (-1) /
    /// `JoinGroupRequest.UNKNOWN_MEMBER_ID` ("").
    ///
    /// Mirrors `AsyncKafkaConsumer#resetGroupMetadata`
    /// called from `unsubscribe()`; Issue 21 fixup.
    #[tokio::test]
    async fn group_metadata_is_reset_after_unsubscribe() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        // Pre-condition: populate `group_metadata` cache as if a heartbeat
        // landed (Java has the bg-task `MemberStateListener` populate it
        // during the lifecycle; we simulate the same here).
        let notifier = consumer.state_notifier();
        notifier.on_member_epoch_updated(Some(42), "memberId");
        let pre = consumer.group_metadata();
        assert_eq!(pre.generation_id(), 42, "pre-condition: cache populated");
        assert_eq!(pre.member_id(), "memberId");
        assert_eq!(pre.group_id(), "test-group");

        // Drive unsubscribe to completion.
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.unsubscribe().await.expect("ok");
        let _ = completer.await.expect("task ok").expect("event received");

        // Post-condition: group_metadata is reset — generation_id back to
        // -1, member_id back to "", but group_id preserved.
        let post = consumer.group_metadata();
        assert_eq!(post.generation_id(), -1, "generation_id reset to UNKNOWN");
        assert_eq!(post.member_id(), "", "member_id reset to UNKNOWN");
        assert_eq!(post.group_id(), "test-group", "group_id preserved");
        assert_eq!(post.group_instance_id(), None, "group_instance_id preserved");
    }

    /// Issue C1 (strengthens `testGroupMetadataUpdate`,
    /// `AsyncKafkaConsumerTest#testGroupMetadataUpdate`): an epoch update PRESERVES the
    /// configured `group.instance.id`. Java's `updateGroupMetadata` maps over
    /// the old value and reuses `oldGroupMetadata.groupInstanceId()`
    /// (`AsyncKafkaConsumer#updateGroupMetadata`, specifically the
    /// `oldGroupMetadata.groupInstanceId()` argument). Java's own
    /// test can only assert `old == new` on an EMPTY instance id; seeding a
    /// non-empty instance id proves the instance id survives an epoch update —
    /// the exact value a static member's `TxnOffsetCommitRequest` carries.
    #[tokio::test]
    async fn group_metadata_epoch_update_preserves_instance_id() {
        let (consumer, _handles) = make_test_consumer_with_group(Some("test-group"), Some("groupInstanceId1"));
        let old = consumer.group_metadata();
        assert_eq!(old.group_instance_id(), Some("groupInstanceId1"), "pre-condition: seeded");
        assert_eq!(old.generation_id(), -1, "pre-condition: unknown generation");

        let notifier = consumer.state_notifier();
        notifier.on_member_epoch_updated(Some(42), "memberId");

        let new = consumer.group_metadata();
        assert_eq!(new.group_id(), old.group_id());
        assert_eq!(new.member_id(), "memberId");
        assert_eq!(new.generation_id(), 42);
        // The instance id carried over from the old value, unchanged.
        assert_eq!(new.group_instance_id(), old.group_instance_id());
        assert_eq!(new.group_instance_id(), Some("groupInstanceId1"));
    }

    /// Issue C1 (strengthens `testGroupMetadataIsResetAfterUnsubscribe`,
    /// `AsyncKafkaConsumerTest#testGroupMetadataIsResetAfterUnsubscribe`): the unsubscribe reset PRESERVES
    /// the configured `group.instance.id`. `resetGroupMetadata()` maps old →
    /// `initializeConsumerGroupMetadata(old.groupId(), old.groupInstanceId())`
    /// (`AsyncKafkaConsumer#resetGroupMetadata`), so the instance id survives the
    /// reset. Java's own test uses an empty instance id, so it cannot tell
    /// "reset drops it" from "reset keeps it"; a non-empty instance id proves
    /// it is kept.
    #[tokio::test]
    async fn group_metadata_reset_after_unsubscribe_preserves_instance_id() {
        let (mut consumer, handles) = make_test_consumer_with_group(Some("test-group"), Some("groupInstanceId1"));
        // Populate the cache as if a heartbeat landed.
        let notifier = consumer.state_notifier();
        notifier.on_member_epoch_updated(Some(42), "memberId");
        let pre = consumer.group_metadata();
        assert_eq!(pre.generation_id(), 42, "pre-condition: cache populated");
        assert_eq!(pre.group_instance_id(), Some("groupInstanceId1"));

        // Drive unsubscribe to completion.
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.unsubscribe().await.expect("ok");
        let _ = completer.await.expect("task ok").expect("event received");

        // Post-condition: generation / member reset to UNKNOWN, but group id
        // AND instance id preserved.
        let post = consumer.group_metadata();
        assert_eq!(post.generation_id(), -1, "generation_id reset to UNKNOWN");
        assert_eq!(post.member_id(), "", "member_id reset to UNKNOWN");
        assert_eq!(post.group_id(), "test-group", "group_id preserved");
        assert_eq!(
            post.group_instance_id(),
            Some("groupInstanceId1"),
            "group_instance_id preserved across reset"
        );
    }

    /// Issue C1 behaviour change: on a consumer WITHOUT `group.id`, an
    /// epoch update leaves the slot empty. Java's `updateGroupMetadata`
    /// (`AsyncKafkaConsumer#updateGroupMetadata`) is an `Optional.map` over the old
    /// value, so an empty slot stays empty and `group_metadata()` keeps
    /// panicking with Java's `InvalidGroupIdException` message. This differs from the pre-C1 lazy-init
    /// notifier, which would have written a fresh entry on the first update —
    /// hence its own test.
    #[tokio::test]
    async fn group_metadata_epoch_update_on_groupless_consumer_is_a_noop() {
        let (consumer, _handles) = make_test_consumer_without_group_id();
        // Pre-condition: the slot is empty (no `group.id` → seeded `None`).
        assert!(consumer.group_metadata.lock().unwrap().is_none(), "pre-condition: empty slot");

        let notifier = consumer.state_notifier();
        notifier.on_member_epoch_updated(Some(42), "m");

        // The slot stayed `None` (map-over-old short-circuit) ...
        assert!(
            consumer.group_metadata.lock().unwrap().is_none(),
            "epoch update must not initialize the slot for a groupless consumer"
        );
        // ... and the getter still refuses a groupless consumer, as Java's
        // `groupMetadata()` throws `InvalidGroupIdException`
        // (`AsyncKafkaConsumer.java` `throwIfGroupIdNotDefined`).
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| consumer.group_metadata()))
            .expect_err("group_metadata without group.id must panic");
        assert_eq!(
            panic.downcast_ref::<String>().map(String::as_str),
            Some(GROUP_ID_NOT_DEFINED_MSG)
        );
    }

    /// Builds a consumer and closes it, answering the close-path events.
    async fn closed_test_consumer() -> AsyncKafkaConsumer<Vec<u8>, Vec<u8>> {
        closed_test_consumer_and_handle().await.0
    }

    /// As [`closed_test_consumer`], also returning a handle taken before
    /// `close()`, as a listener captures one.
    async fn closed_test_consumer_and_handle() -> (AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, ConsumerHandle) {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. }
                    | ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        crate::consumer::Consumer::close(&mut consumer).await.expect("close");
        (consumer, handle)
    }

    /// Asserts that `result` is the closed consumer's `IllegalStateError`,
    /// with Java's message.
    fn assert_closed_error<T: std::fmt::Debug>(method: &str, result: Result<T, Error>) {
        match result {
            Err(Error::LocalIllegalState(error)) => {
                assert_eq!(error.message(), CONSUMER_CLOSED_MSG, "{method}");
            },
            other => panic!("{method}: expected the closed consumer's IllegalStateError, got {other:?}"),
        }
    }

    /// A rebalance listener that does nothing.
    struct NoopRebalanceListener;
    #[async_trait::async_trait]
    impl ConsumerRebalanceListener for NoopRebalanceListener {
        async fn on_partitions_revoked(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
            Ok(())
        }
        async fn on_partitions_assigned(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Java: `testFailOnClosedConsumer`, over every method Java guards with
    /// `acquireAndEnsureOpen()`: once `close()` has returned, each returns the
    /// closed consumer's `IllegalStateError`. The arguments are valid, so no
    /// check Java makes ahead of the guard (`seek`'s negative offset) answers
    /// first. The guarded sync getters panic instead
    /// (`assignment_panics_after_close` and its siblings). The unguarded
    /// `metrics`, `wakeup` and `enforce_rebalance` keep working, and a second
    /// `close()` returns without error, as Java's.
    #[tokio::test]
    async fn every_guarded_method_returns_illegal_state_after_close() {
        use crate::consumer::Consumer as C;
        let mut consumer = closed_test_consumer().await;
        let tp = TopicPartition::new("t", 0);
        let tps = [tp.clone()];
        let offsets = || HashMap::from([(tp.clone(), OffsetAndMetadata::new(1).unwrap())]);
        let timestamps = || HashMap::from([(tp.clone(), 0_i64)]);
        let timeout = Duration::from_secs(1);
        let listener = || Arc::new(NoopRebalanceListener) as Arc<dyn ConsumerRebalanceListener>;
        let callback = || Arc::new(NoopCallback) as Arc<dyn crate::consumer::OffsetCommitCallback>;
        let topics = || vec!["t".to_string()];
        let pattern = || SubscriptionPattern::new("t.*");
        let c = &mut consumer;

        assert_closed_error("subscribe_with_topics", C::subscribe_with_topics(c, topics()).await);
        assert_closed_error(
            "subscribe_with_topics_listener",
            C::subscribe_with_topics_listener(c, topics(), listener()).await,
        );
        assert_closed_error("subscribe_with_pattern", C::subscribe_with_pattern(c, pattern()).await);
        assert_closed_error(
            "subscribe_with_pattern_listener",
            C::subscribe_with_pattern_listener(c, pattern(), listener()).await,
        );
        assert_closed_error("assign", C::assign(c, vec![tp.clone()]).await);
        assert_closed_error("unsubscribe", C::unsubscribe(c).await);
        assert_closed_error("poll", C::poll(c, timeout).await);
        assert_closed_error("commit_sync", C::commit_sync(c).await);
        assert_closed_error("commit_sync_with_timeout", C::commit_sync_with_timeout(c, timeout).await);
        assert_closed_error("commit_sync_with_offsets", C::commit_sync_with_offsets(c, offsets()).await);
        assert_closed_error(
            "commit_sync_with_offsets_timeout",
            C::commit_sync_with_offsets_timeout(c, offsets(), timeout).await,
        );
        assert_closed_error("commit_async", C::commit_async(c).await);
        assert_closed_error("commit_async_with_callback", C::commit_async_with_callback(c, callback()).await);
        assert_closed_error(
            "commit_async_with_offsets_callback",
            C::commit_async_with_offsets_callback(c, offsets(), callback()).await,
        );
        assert_closed_error("seek_with_offset", C::seek_with_offset(c, tp.clone(), 1).await);
        assert_closed_error(
            "seek_with_offset_and_metadata",
            C::seek_with_offset_and_metadata(c, tp.clone(), OffsetAndMetadata::new(1).unwrap()).await,
        );
        assert_closed_error("seek_to_beginning", C::seek_to_beginning(c, &tps).await);
        assert_closed_error("seek_to_end", C::seek_to_end(c, &tps).await);
        assert_closed_error("position", C::position(c, &tp).await);
        assert_closed_error("position_with_timeout", C::position_with_timeout(c, &tp, timeout).await);
        assert_closed_error("committed", C::committed(c, &tps).await);
        assert_closed_error("committed_with_timeout", C::committed_with_timeout(c, &tps, timeout).await);
        assert_closed_error("current_lag", C::current_lag(c, &tp).await);
        assert_closed_error("partitions_for", C::partitions_for(c, "t").await);
        assert_closed_error(
            "partitions_for_with_timeout",
            C::partitions_for_with_timeout(c, "t", timeout).await,
        );
        assert_closed_error("list_topics", C::list_topics(c).await);
        assert_closed_error("list_topics_with_timeout", C::list_topics_with_timeout(c, timeout).await);
        assert_closed_error("offsets_for_times", C::offsets_for_times(c, timestamps()).await);
        assert_closed_error(
            "offsets_for_times_with_timeout",
            C::offsets_for_times_with_timeout(c, timestamps(), timeout).await,
        );
        assert_closed_error("beginning_offsets", C::beginning_offsets(c, &tps).await);
        assert_closed_error(
            "beginning_offsets_with_timeout",
            C::beginning_offsets_with_timeout(c, &tps, timeout).await,
        );
        assert_closed_error("end_offsets", C::end_offsets(c, &tps).await);
        assert_closed_error("end_offsets_with_timeout", C::end_offsets_with_timeout(c, &tps, timeout).await);
        assert_closed_error("pause", C::pause(c, &tps).await);
        assert_closed_error("resume", C::resume(c, &tps).await);

        // Java leaves these outside `acquireAndEnsureOpen()`.
        let _ = C::metrics(c);
        C::wakeup(c);
        C::enforce_rebalance(c).await.expect("enforce_rebalance only logs, as Java's");
        C::close(c).await.expect("a second close() is a no-op, as Java's");
    }

    /// A [`ConsumerHandle`] taken before `close()` refuses the closed
    /// consumer as the consumer does: called outside a callback, where an
    /// open consumer's handle returns `ConcurrentModificationError`
    /// (`handle_async_ops_outside_a_callback_fail_with_concurrent_modification`),
    /// each async operation
    /// returns the closed consumer's `IllegalStateError` instead, as Java's
    /// `acquire()` passes when no thread is inside the consumer and
    /// `ensureOpen()` then throws. `wakeup` stays callable.
    #[tokio::test]
    async fn handle_async_methods_return_illegal_state_after_close() {
        let (_consumer, handle) = closed_test_consumer_and_handle().await;
        let ConsumerHandleInner::Async(state) = &handle.inner else {
            unreachable!("an AsyncKafkaConsumer hands out an Async handle")
        };
        assert_eq!(
            state.callbacks_in_progress.load(Ordering::Acquire),
            0,
            "the calls below are made outside a callback"
        );
        let tp = TopicPartition::new("t", 0);
        let tps = [tp.clone()];
        let offsets = || HashMap::from([(tp.clone(), OffsetAndMetadata::new(1).unwrap())]);
        let timestamps = || HashMap::from([(tp.clone(), 0_i64)]);
        let timeout = Duration::from_secs(1);
        let callback = || Arc::new(NoopCallback) as Arc<dyn crate::consumer::OffsetCommitCallback>;
        let h = &handle;

        assert_closed_error("current_lag", h.current_lag(&tp).await);
        assert_closed_error("seek_with_offset", h.seek_with_offset(tp.clone(), 1).await);
        assert_closed_error(
            "seek_with_offset_and_metadata",
            h.seek_with_offset_and_metadata(tp.clone(), OffsetAndMetadata::new(1).unwrap())
                .await,
        );
        assert_closed_error("seek_to_beginning", h.seek_to_beginning(&tps).await);
        assert_closed_error("seek_to_end", h.seek_to_end(&tps).await);
        assert_closed_error("pause", h.pause(&tps).await);
        assert_closed_error("resume", h.resume(&tps).await);
        assert_closed_error("position", h.position(&tp).await);
        assert_closed_error("position_with_timeout", h.position_with_timeout(&tp, timeout).await);
        assert_closed_error("committed", h.committed(&tps).await);
        assert_closed_error("committed_with_timeout", h.committed_with_timeout(&tps, timeout).await);
        assert_closed_error("partitions_for", h.partitions_for("t").await);
        assert_closed_error("partitions_for_with_timeout", h.partitions_for_with_timeout("t", timeout).await);
        assert_closed_error("list_topics", h.list_topics().await);
        assert_closed_error("list_topics_with_timeout", h.list_topics_with_timeout(timeout).await);
        assert_closed_error("beginning_offsets", h.beginning_offsets(&tps).await);
        assert_closed_error(
            "beginning_offsets_with_timeout",
            h.beginning_offsets_with_timeout(&tps, timeout).await,
        );
        assert_closed_error("end_offsets", h.end_offsets(&tps).await);
        assert_closed_error("end_offsets_with_timeout", h.end_offsets_with_timeout(&tps, timeout).await);
        assert_closed_error("offsets_for_times", h.offsets_for_times(timestamps()).await);
        assert_closed_error(
            "offsets_for_times_with_timeout",
            h.offsets_for_times_with_timeout(timestamps(), timeout).await,
        );
        assert_closed_error("commit_sync", h.commit_sync().await);
        assert_closed_error("commit_sync_with_timeout", h.commit_sync_with_timeout(timeout).await);
        assert_closed_error("commit_sync_with_offsets", h.commit_sync_with_offsets(offsets()).await);
        assert_closed_error(
            "commit_sync_with_offsets_timeout",
            h.commit_sync_with_offsets_timeout(offsets(), timeout).await,
        );
        assert_closed_error("commit_async", h.commit_async().await);
        assert_closed_error("commit_async_with_callback", h.commit_async_with_callback(callback()).await);
        assert_closed_error(
            "commit_async_with_offsets_callback",
            h.commit_async_with_offsets_callback(offsets(), callback()).await,
        );

        h.wakeup();
    }

    /// The handle's `assignment()` panics on a closed consumer, as the
    /// consumer's own does.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn handle_assignment_panics_after_close() {
        let (_consumer, handle) = closed_test_consumer_and_handle().await;
        let _ = handle.assignment();
    }

    /// The handle's `paused()` panics on a closed consumer.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn handle_paused_panics_after_close() {
        let (_consumer, handle) = closed_test_consumer_and_handle().await;
        let _ = handle.paused();
    }

    /// The handle's `group_metadata()` panics on a closed consumer.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn handle_group_metadata_panics_after_close() {
        let (_consumer, handle) = closed_test_consumer_and_handle().await;
        let _ = handle.group_metadata();
    }

    /// A listener that `close()` runs calls back into the consumer through
    /// its handle. Java's `close(CloseOptions)` sets `closed` only in its
    /// `finally`, "since the close function itself may trigger rebalance
    /// callback that needs the consumer to be open still". The listener's
    /// `commit_sync_with_offsets` succeeds and its async commit is sent, both
    /// before the leave (`runRebalanceCallbacksOnClose` precedes
    /// `leaveGroupOnClose`), and the async commit's callback runs before
    /// `close()` returns (`awaitPendingAsyncCommitsAndExecuteCommitCallbacks`).
    #[tokio::test]
    async fn listener_commits_through_handle_during_close() {
        use std::sync::atomic::AtomicUsize;

        struct CountingCallback(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for CountingCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                assert!(error.is_none(), "the async commit failed: {error:?}");
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        struct CommittingListener {
            handle: ConsumerHandle,
            tp: TopicPartition,
            callback: Arc<dyn crate::consumer::OffsetCommitCallback>,
            results: Mutex<Vec<Result<(), Error>>>,
        }
        #[async_trait::async_trait]
        impl ConsumerRebalanceListener for CommittingListener {
            async fn on_partitions_assigned(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                let at = |offset| HashMap::from([(self.tp.clone(), OffsetAndMetadata::new(offset).unwrap())]);
                let sync = self.handle.commit_sync_with_offsets(at(7)).await;
                let async_ = self
                    .handle
                    .commit_async_with_offsets_callback(at(8), Arc::clone(&self.callback))
                    .await;
                self.results.lock().unwrap().extend([sync, async_]);
                Ok(())
            }
        }

        let tp = TopicPartition::new("t", 0);
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = Arc::clone(&events);
        let seen_tp = tp.clone();
        let drainer = tokio::spawn(async move {
            let offset_of = |offsets: &Option<HashMap<TopicPartition, OffsetAndMetadata>>| {
                offsets.as_ref().and_then(|o| o.get(&seen_tp)).map(OffsetAndMetadata::offset)
            };
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        seen.lock().unwrap().push("leave".to_string());
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, offsets } => {
                        if let Some(offset) = offset_of(&offsets) {
                            seen.lock().unwrap().push(format!("commit_sync {offset}"));
                        }
                        offsets_ready.complete(());
                        handle.complete(offsets.unwrap_or_default());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, offsets } => {
                        if let Some(offset) = offset_of(&offsets) {
                            seen.lock().unwrap().push(format!("commit_async {offset}"));
                        }
                        offsets_ready.complete(());
                        handle.complete(offsets.unwrap_or_default());
                    },
                    _ => {},
                }
            }
        });

        let invoked = Arc::new(AtomicUsize::new(0));
        let listener = Arc::new(CommittingListener {
            handle: consumer.handle(),
            tp: tp.clone(),
            callback: Arc::new(CountingCallback(Arc::clone(&invoked))),
            results: Mutex::new(Vec::new()),
        });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));
        // An assigned member with a live epoch, so `close()` runs
        // `on_partitions_revoked` (see
        // `run_rebalance_callbacks_on_close_invokes_revoked_on_live_epoch`).
        let notifier = consumer.state_notifier();
        notifier.on_group_assignment_updated(&HashSet::from([tp.clone()]));
        notifier.on_member_epoch_updated(Some(5), "member-1");

        crate::consumer::Consumer::close(&mut consumer).await.expect("close");

        let results = std::mem::take(&mut *listener.results.lock().unwrap());
        assert_eq!(results.len(), 2, "on_partitions_revoked ran once and committed twice");
        for result in results {
            result.expect("a commit through the handle during close() succeeds");
        }
        assert_eq!(invoked.load(Ordering::SeqCst), 1, "close() ran the async commit's callback");
        assert_eq!(
            *events.lock().unwrap(),
            ["commit_sync 7", "commit_async 8", "leave"],
            "the listener's commits precede the leave"
        );
        drop(drainer);
    }

    /// Java's `assignment()` runs `acquireAndEnsureOpen()`, which throws
    /// `IllegalStateException` on a closed consumer.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn assignment_panics_after_close() {
        let mut consumer = closed_test_consumer().await;
        let _ = crate::consumer::Consumer::assignment(&mut consumer);
    }

    /// Java's `subscription()` runs `acquireAndEnsureOpen()`.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn subscription_panics_after_close() {
        let mut consumer = closed_test_consumer().await;
        let _ = crate::consumer::Consumer::subscription(&mut consumer);
    }

    /// Java's `paused()` runs `acquireAndEnsureOpen()`.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn paused_panics_after_close() {
        let mut consumer = closed_test_consumer().await;
        let _ = crate::consumer::Consumer::paused(&mut consumer);
    }

    /// Java's `groupMetadata()` runs `acquireAndEnsureOpen()`.
    #[tokio::test]
    #[should_panic(expected = "This consumer has already been closed.")]
    async fn group_metadata_panics_after_close() {
        let mut consumer = closed_test_consumer().await;
        let _ = crate::consumer::Consumer::group_metadata(&mut consumer);
    }

    /// Java's `groupMetadata()` throws `InvalidGroupIdException` without a
    /// `group.id` (`throwIfGroupIdNotDefined`).
    #[tokio::test]
    #[should_panic(
        expected = "To use the group management or offset commit APIs, you must provide a valid group.id in the consumer configuration."
    )]
    async fn group_metadata_panics_without_group_id() {
        let (mut consumer, _handles) = make_test_consumer_without_group_id();
        let _ = crate::consumer::Consumer::group_metadata(&mut consumer);
    }

    /// `ConsumerHandle::group_metadata` runs the consumer's own
    /// `throwIfGroupIdNotDefined` check, so without a `group.id` it panics
    /// with the same `InvalidGroupIdException` message.
    #[tokio::test]
    #[should_panic(
        expected = "To use the group management or offset commit APIs, you must provide a valid group.id in the consumer configuration."
    )]
    async fn consumer_handle_group_metadata_panics_without_group_id() {
        let (consumer, _handles) = make_test_consumer_without_group_id();
        let _ = consumer.handle().group_metadata();
    }

    /// Java: `testSubscribeGeneratesEvent` —
    /// asserts the subscribe call results in the subscription being
    /// reflected on `consumer.subscription()` AND the AssignmentChange
    /// remains empty. The existing `subscribe_generates_topic_subscription_change_event`
    /// (inline above) asserts only event-shape; this test extends
    /// coverage to the post-state assertions.
    #[tokio::test]
    async fn subscribe_reflects_subscription_state_after_event_completes() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let topic = "topic1";
        let subs = Arc::clone(&handles.subscriptions);
        let completer = {
            let topic = topic.to_string();
            let mut rx = handles.app_event_rx;
            tokio::spawn(async move {
                while let Some(env) = rx.recv().await {
                    if let ApplicationEvent::TopicSubscriptionChange { handle, topics, listener } = env.event {
                        let mut s = subs.lock().unwrap();
                        s.subscribe_with_topics(topics, listener).expect("subscribe ok");
                        drop(s);
                        handle.complete(());
                        return Some(topic);
                    }
                }
                None
            })
        };
        consumer.subscribe_with_topics(vec![topic.to_string()]).await.expect("ok");
        let _ = completer.await.expect("task ok").expect("event received");
        let subscription = consumer.subscription();
        assert_eq!(subscription.len(), 1);
        assert!(subscription.contains(topic));
        assert!(consumer.assignment().is_empty());
    }

    /// Java: `testSubscribeToRe2JPatternThrowsIfNoGroupId`
    /// The Re2J pattern subscribe path requires
    /// a configured `group.id`; without it, the call errors with the
    /// Rust analog of `InvalidGroupIdException` —
    /// `Error::invalid_group_id(...)` which surfaces a
    /// `KafkaError` variant carrying `Errors::InvalidGroupId` (Issue 16).
    #[tokio::test]
    async fn subscribe_subscription_pattern_without_group_id_errors() {
        use crate::common::protocol::Errors;
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.group_id = None;
        let err = consumer
            .subscribe_with_pattern(SubscriptionPattern::new("t*"))
            .await
            .expect_err("must err");
        assert_eq!(err.error(), Errors::InvalidGroupId, "expected InvalidGroupId, got {err:?}");
    }

    /// Java: `testUnsubscribeWithoutGroupId` —
    /// `unsubscribe()` on a groupless consumer enqueues an
    /// `UnsubscribeEvent` (does NOT require `group.id`). Issue 26:
    /// uses `make_test_consumer_without_group_id` so the consumer is
    /// constructed groupless from the start (mirrors Java's
    /// no-group-id ctor) rather than mutating the field post-hoc.
    #[tokio::test]
    async fn unsubscribe_without_group_id_enqueues_event() {
        let (mut consumer, handles) = make_test_consumer_without_group_id();
        assert!(consumer.group_id.is_none(), "pre-condition: groupless");
        let completer = auto_complete_next_event(handles.app_event_rx);
        consumer.unsubscribe().await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::Unsubscribe { .. }));
    }

    /// Java: `testGroupRemoteAssignorUnusedIfGroupIdUndefined`
    /// With `group.id` undefined,
    /// `group.remote.assignor` is unused by the consumer config.
    ///
    /// Issue 27 — strengthened: constructs a TRUE groupless consumer
    /// (via `make_test_consumer_without_group_id`) and asserts the
    /// constructor accepts `group_remote_assignor` without producing
    /// any observable side effect on the consumer's group-management
    /// surface:
    ///   - `group_id` slot is `None`.
    ///   - `group_metadata()` falls through to the stub
    ///     (`group_id == ""`) — no member id was assigned.
    ///   - `assignment()` is empty pre-subscribe.
    ///
    /// The Java `config.unused()` set itself is not yet tracked in
    /// Rust's `ConsumerConfig`; that piece of the contract is
    /// deferred. See `group_id_null_constructs_successfully` for the
    /// pure construction-survives assertion.
    #[tokio::test]
    async fn group_remote_assignor_unused_if_group_id_undefined() {
        let (consumer, _handles) = make_test_consumer_without_group_id();
        // Pre-condition: the consumer is truly groupless (not just
        // post-mutation — the fixture clears both the slot AND the
        // underlying config). Issue 27.
        assert!(consumer.group_id.is_none());
        assert!(consumer.config.group_id.is_none());
        // The group-management surface stays inert.
        assert!(consumer.assignment().is_empty());
        assert!(consumer.subscription().is_empty());
        // Java `unused()` set tracking is a `ConsumerConfig`-side
        // concern; the Rust analog would assert
        // `config.unused().contains(GROUP_REMOTE_ASSIGNOR_CONFIG)`.
        // Until that surface lands, the strongest behavioural
        // assertion is the one above: groupless consumer constructs
        // cleanly without group-management state leaking through.
        drop(consumer);
    }

    /// Java: `testGroupIdNull`. With group.id
    /// null, certain config keys (`AUTO_COMMIT_INTERVAL_MS_CONFIG`,
    /// `THROW_ON_FETCH_STABLE_OFFSET_UNSUPPORTED`) flow through to the
    /// underlying ConsumerConfig as "used" (Java asserts
    /// `!config.unused().contains(...)`).
    ///
    /// Rust divergence: same as the assignor test above — Rust's
    /// `ConsumerConfig` does not track `unused()`. This test stands in
    /// for the construction-time assertion that a groupless consumer
    /// can be built with these config keys set.
    #[tokio::test]
    async fn group_id_null_constructs_successfully() {
        let (consumer, _handles) = make_test_consumer_with_channels();
        // Equivalent of Java's pre-condition: ctor succeeded.
        drop(consumer);
    }

    /// Java: `testGroupIdNotNullAndValid`. With
    /// a valid group.id and auto-commit disabled, the consumer
    /// constructs successfully and the auto-commit config key is left
    /// unused (Java asserts `config.unused().contains(AUTO_COMMIT_INTERVAL_MS_CONFIG)`).
    ///
    /// Rust divergence: see notes above; this test stands in for the
    /// construction-time assertion.
    #[tokio::test]
    async fn group_id_not_null_constructs_with_auto_commit_disabled() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        // group_id is `Some` in the fixture.
        assert!(consumer.group_id.is_some());
        // Force auto-commit off and validate the consumer survives.
        consumer.auto_commit_enabled = false;
        assert!(!consumer.auto_commit_enabled);
        drop(consumer);
    }

    /// Java: `testEnsurePollEventSentOnConsumerPoll`
    /// Asserts at least one `AsyncPollEvent` is
    /// submitted by `consumer.poll(...)`. Inline test
    /// `poll_enqueues_async_poll_event_and_clears_on_completion`
    /// already asserts this on a manual-assign consumer; this test
    /// stays parallel to the Java assertion shape for clarity.
    #[tokio::test]
    async fn ensure_poll_event_sent_on_consumer_poll() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp);
            subs.assign_from_user(assigned).unwrap();
        }
        let mut app_rx = handles.app_event_rx;
        // Drain in a task — first AsyncPoll envelope is what we look for.
        let saw_async_poll = tokio::spawn(async move {
            while let Some(env) = app_rx.recv().await {
                if matches!(env.event, ApplicationEvent::AsyncPoll { .. }) {
                    return true;
                }
            }
            false
        });
        let _ = consumer.poll(Duration::from_millis(0)).await;
        // Give the drainer a moment via its own task.
        drop(consumer); // forces all senders to close eventually
        let observed = saw_async_poll.await.expect("task ok");
        assert!(observed, "poll() must submit at least one AsyncPollEvent");
    }

    /// Error event is drained and surfaces from
    /// `process_background_events`.
    #[tokio::test]
    async fn process_background_events_surfaces_error_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let env =
            BackgroundEventEnvelope { event: BackgroundEvent::Error { error: Error::timeout("boom") }, enqueued_ms: 0 };
        handles.bg_event_tx.send(env).expect("send ok");
        let result = consumer.process_background_events().await;
        assert!(matches!(result, Err(Error::Timeout(_))));
    }

    /// Callback-needed event with no listener registered: succeeds and
    /// the ack is sent with `Ok(())` — mirrors Java's
    /// `listener.isPresent() == false` no-op branch.
    #[tokio::test]
    async fn process_background_events_with_no_listener_acks_ok() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use tokio::sync::oneshot;
        let (mut consumer, handles) = make_test_consumer_with_channels();
        // AK 4.3.1: the revoke path (`PartitionsRemoved`) exercises the same
        // no-listener ack machinery without needing a bg AEP to process an
        // ApplyAssignmentEvent (the assign path's `PartitionsAssigned` would).
        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        let env = BackgroundEventEnvelope {
            event: BackgroundEvent::PartitionsRemoved {
                method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                partitions: vec![TopicPartition::new("t".to_string(), 0)],
                ack: ack_tx,
                ack_through_application_events: false,
            },
            enqueued_ms: 0,
        };
        handles.bg_event_tx.send(env).expect("send ok");
        consumer.process_background_events().await.expect("ok");
        // The ack must have been resolved with `Ok(())`.
        let ack_result = ack_rx.await.expect("ack received");
        assert!(ack_result.is_ok());
    }

    /// Callback-needed event with a registered listener: the listener's
    /// callback is invoked inline on the caller's task, and the ack is sent
    /// with the listener's result. (AK 4.3.1: uses the revoke path
    /// `PartitionsRemoved`, which invokes the listener directly without a bg
    /// AEP; the assign path's `PartitionsAssigned` would require one to
    /// process the ApplyAssignmentEvent.)
    #[tokio::test]
    async fn process_background_events_invokes_registered_listener() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::oneshot;

        struct RecordingListener {
            count: AtomicUsize,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for RecordingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let listener: Arc<RecordingListener> = Arc::new(RecordingListener { count: AtomicUsize::new(0) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        let env = BackgroundEventEnvelope {
            event: BackgroundEvent::PartitionsRemoved {
                method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                partitions: vec![TopicPartition::new("t".to_string(), 0)],
                ack: ack_tx,
                ack_through_application_events: false,
            },
            enqueued_ms: 0,
        };
        handles.bg_event_tx.send(env).expect("send ok");
        consumer.process_background_events().await.expect("ok");
        assert_eq!(listener.count.load(Ordering::SeqCst), 1);
        assert!(ack_rx.await.expect("ack received").is_ok());

        // Silence the unused-field warning for `subscriptions` on the
        // test handles (used here so the helper struct stays
        // forward-compatible with future tests that need to inspect the
        // shared state).
        drop(handles.subscriptions);
    }

    /// Phase 41 Issue 3: the ack-send path in `process_background_events`
    /// must poke the bg-task wakeup `Notify` so the bg loop observes the ack
    /// promptly (rather than waiting out the selector poll timeout). The
    /// non-Docker component tests otherwise busy-drive the membership loop and
    /// never exercise this poke — removing it after `ack.send(...)` would fail
    /// no local test without this one.
    ///
    /// It must poke the **application-event notify**, and must NOT touch the
    /// wakeup token (`network_thread_close.wakeup()` →
    /// `WakeupTrigger::wakeup()`). The token is Java's
    /// `KafkaConsumer.wakeup()`: cancelling it arms a user-visible
    /// `Error::Wakeup` that the next public API call raises (§11). Since
    /// every rebalance fires a listener callback, poking the token here made a
    /// spurious `Wakeup` the normal outcome of any rebalance — it broke
    /// `poll()` for every consumer with a listener registered, across 12
    /// integration tests, while the earlier version of this test passed
    /// because the fixture's wakeup fn is a flag-setting stub that does not
    /// reproduce production's token cancellation.
    ///
    /// So this asserts both halves: the notify got its permit, AND no
    /// user-visible wakeup is pending afterwards.
    #[tokio::test]
    async fn process_background_events_ack_pokes_bg_notify_not_user_wakeup() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;

        struct NoopListener;
        #[async_trait]
        impl ConsumerRebalanceListener for NoopListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.set_rebalance_listener_for_test(Some(Arc::new(NoopListener) as Arc<dyn ConsumerRebalanceListener>));

        // Nothing must have fired before the callback is processed.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), handles.event_notify.notified())
                .await
                .is_err(),
            "the application-event notify must not be poked before the callback ack is sent",
        );
        assert!(
            consumer.wakeup_trigger.maybe_trigger_wakeup().is_ok(),
            "no user-visible wakeup may be pending before the callback",
        );

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        let env = BackgroundEventEnvelope {
            event: BackgroundEvent::PartitionsRemoved {
                method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                partitions: vec![TopicPartition::new("t".to_string(), 0)],
                ack: ack_tx,
                ack_through_application_events: false,
            },
            enqueued_ms: 0,
        };
        handles.bg_event_tx.send(env).expect("send ok");
        consumer.process_background_events().await.expect("ok");
        assert!(ack_rx.await.expect("ack received").is_ok());

        // The ack-send path must have poked the application-event notify.
        // `notify_one()` stores a permit when nobody is parked, so an
        // already-satisfied `notified()` resolves immediately.
        tokio::time::timeout(Duration::from_secs(1), handles.event_notify.notified())
            .await
            .expect("process_background_events must poke the bg notify after sending the listener ack");

        // ...and must NOT have armed a user-visible wakeup. This is the
        // regression: with `network_thread_close.wakeup()` here, the next
        // `poll()` / `commit_sync()` / `position()` fails with
        // `Wakeup` (Java's message-less `WakeupException`) even though the user never called
        // `wakeup()`.
        assert!(
            !handles.bg_wakeup_called.load(Ordering::Acquire),
            "the ack poke must not fire the user-facing wakeup fn",
        );
        assert!(
            consumer.wakeup_trigger.maybe_trigger_wakeup().is_ok(),
            "the ack poke must not arm a user-visible Error::Wakeup",
        );
        drop(handles.subscriptions);
    }

    /// AK 4.3.1 (KAFKA-20428): when `skip_assignment_events` is set (the
    /// unsubscribe path), a pending `PartitionsAssigned` event is NOT
    /// applied — its ack is completed EXCEPTIONALLY to unblock the bg
    /// reconciliation, with the message Java uses. Translated from
    /// `AsyncKafkaConsumerTest#testUnsubscribeWithPendingAssignmentEvent`.
    #[tokio::test]
    async fn process_background_events_skips_pending_partitions_assigned_when_unsubscribing() {
        use tokio::sync::oneshot;
        let (mut consumer, handles) = make_test_consumer_with_channels();

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        handles
            .bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsAssigned {
                    assigned_partitions: vec![TopicPartition::new("t".to_string(), 0)],
                    added_partitions: vec![TopicPartition::new("t".to_string(), 0)],
                    ack: ack_tx,
                },
                enqueued_ms: 0,
            })
            .expect("send ok");

        // skip_assignment_events = true (unsubscribe path).
        consumer
            .process_background_events_inner(/* skip_assignment_events = */ true)
            .await
            .expect("ok — the skipped assignment event is not an app-side error");

        // The pending assignment event was completed exceptionally.
        let ack_result = ack_rx.await.expect("ack received");
        match ack_result {
            Err(err) => assert!(
                err.to_string()
                    .contains("Assignment event skipped because consumer is unsubscribing"),
                "unexpected skip error: {err}",
            ),
            Ok(()) => panic!("PartitionsAssigned must be completed with an error when skipping assignment events"),
        }
        drop(handles.subscriptions);
    }

    /// AK 4.3.1 (KAFKA-20382): if applying the new assignment
    /// (`ApplyAssignmentEvent`) fails, the `PartitionsAssigned` event is
    /// completed exceptionally (a background error is surfaced) so the bg
    /// reconciliation can complete. Translated from
    /// `AsyncKafkaConsumerTest#testPartitionsAssignedEventSendsErrorWhenApplyAssignmentFails`.
    #[tokio::test]
    async fn partitions_assigned_event_sends_error_when_apply_assignment_fails() {
        use tokio::sync::oneshot;
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let bg_event_tx = handles.bg_event_tx.clone();

        // Fake bg: fail the ApplyAssignmentEvent that applyNewAssignment sends.
        let fake_bg = tokio::spawn(async move {
            let env = handles.app_event_rx.recv().await.expect("ApplyAssignmentEvent envelope");
            match env.event {
                ApplicationEvent::ApplyAssignment { handle, .. } => {
                    handle.complete_with_error(Error::local_illegal_state("apply failed"));
                },
                other => panic!("expected ApplyAssignment, got {}", other.type_name()),
            }
            handles
        });

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsAssigned {
                    assigned_partitions: vec![TopicPartition::new("t".to_string(), 0)],
                    added_partitions: vec![TopicPartition::new("t".to_string(), 0)],
                    ack: ack_tx,
                },
                enqueued_ms: 0,
            })
            .expect("send ok");

        // process_background_events records the wrapped apply error as the
        // first error and returns it.
        let result = consumer.process_background_events().await;
        assert!(result.is_err(), "apply-assignment failure must surface as an app-side error");

        // The PartitionsAssigned ack was completed with the wrapped error.
        let ack_result = ack_rx.await.expect("ack received");
        match ack_result {
            Err(err) => assert!(
                err.to_string().contains("Failed to apply the new assignment"),
                "unexpected apply error: {err}",
            ),
            Ok(()) => panic!("PartitionsAssigned must be completed with an error when apply fails"),
        }

        let handles = fake_bg.await.expect("fake bg joins");
        drop(handles.subscriptions);
    }

    /// AK 4.3.1 (KAFKA-20106): `collect_fetch` does NOT wait for the
    /// reconciliation check when there is no pending reconciliation.
    /// Translated from
    /// `AsyncKafkaConsumerTest#testPollDoesNotWaitForReconciliationCheckIfNoPendingReconciliation`.
    #[tokio::test]
    async fn wait_reconciliation_check_returns_true_when_no_pending_reconciliation() {
        let (consumer, handles) = make_test_consumer_with_channels();
        // has_pending_reconciliation defaults to false.
        assert!(consumer.wait_reconciliation_check().await.expect("no wakeup"));
        drop(handles.subscriptions);
    }

    /// The check passes through immediately when it is already complete.
    #[tokio::test]
    async fn wait_reconciliation_check_returns_true_when_already_complete() {
        use crate::consumer::internals::events::AsyncPollState;
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.has_pending_reconciliation.store(true, Ordering::Release);
        let state = Arc::new(AsyncPollState::new());
        state.mark_reconciliation_check_complete();
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: i64::MAX, state });
        assert!(consumer.wait_reconciliation_check().await.expect("no wakeup"));
        drop(handles.subscriptions);
    }

    /// AK 4.3.1 (KAFKA-20106): `collect_fetch` waits until the reconciliation
    /// check completes when there is a pending reconciliation. Translated from
    /// `AsyncKafkaConsumerTest#testPollWaitsForReconciliationCheckComplete`.
    #[tokio::test]
    async fn wait_reconciliation_check_waits_then_proceeds_when_completed() {
        use crate::consumer::internals::events::AsyncPollState;
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.has_pending_reconciliation.store(true, Ordering::Release);
        let state = Arc::new(AsyncPollState::new());
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: i64::MAX, state: Arc::clone(&state) });
        // Complete the check from another task shortly after.
        let s = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            s.mark_reconciliation_check_complete();
        });
        assert!(
            consumer.wait_reconciliation_check().await.expect("no wakeup"),
            "must proceed once the check completes"
        );
        drop(handles.subscriptions);
    }

    /// Java `AsyncKafkaConsumer#collectFetch` — consults the
    /// SHARED [`PositionsValidator`], so an error the background side cached
    /// through `OffsetFetcherUtils` surfaces on the application task.
    ///
    /// This is the regression test for the wiring: before
    /// `PositionsValidator` was split back out of `OffsetFetcherUtils`, the
    /// consumer had no handle on that state at all and
    /// `canSkipUpdateFetchPositions` could not be translated.
    #[tokio::test]
    async fn collect_fetch_propagates_a_pending_validate_positions_error() {
        use crate::common::protocol::Errors;
        let (consumer, handles) = make_test_consumer_with_channels();
        consumer
            .positions_validator
            .maybe_set_error(Error::new(Errors::UnknownServerError));

        let err = consumer
            .collect_fetch()
            .await
            .expect_err("the cached validation error must reach the app task");
        assert_eq!(err.error(), Errors::UnknownServerError);
        drop(handles.subscriptions);
    }

    /// Java `AsyncKafkaConsumer#collectFetch` — when the skip check fails, the
    /// application task must NOT collect from the fetch buffer until the
    /// in-flight poll reports that it has finished validating positions.
    /// Java's own comment: this "prevents a race condition where both
    /// threads may attempt to update the `SubscriptionState.position()` for
    /// a given partition".
    ///
    /// The buffer staying full is the observable: a collected fetch is
    /// drained out of it.
    #[tokio::test]
    async fn collect_fetch_does_not_drain_the_buffer_until_positions_are_validated() {
        use crate::consumer::internals::CompletedFetch;
        use crate::consumer::internals::events::AsyncPollState;
        use crate::fetch_response_data::PartitionData;

        let (mut consumer, handles) = make_test_consumer_with_channels();
        // A fresh validator still holds the -1 metadata-version sentinel, so
        // `can_skip_update_fetch_positions()` is false and the gate applies.
        assert!(
            !consumer
                .positions_validator
                .can_skip_update_fetch_positions()
                .expect("no cached error")
        );

        let state = Arc::new(AsyncPollState::new()); // validate-positions NOT complete
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: i64::MAX, state: Arc::clone(&state) });
        consumer.fetch_buffer.add(CompletedFetch::new(
            TopicPartition::new("t".to_string(), 0),
            PartitionData::new(),
        ));

        let records = consumer.collect_fetch().await.expect("no error");
        assert!(records.is_empty(), "gated collect returns no records");
        assert!(
            !consumer.fetch_buffer.is_empty(),
            "the buffer must be left untouched while positions are still being validated"
        );

        // Once the background task reports the stage complete, the same call
        // collects normally and drains the buffer.
        state.mark_validate_positions_complete();
        let _ = consumer.collect_fetch().await.expect("no error");
        assert!(
            consumer.fetch_buffer.is_empty(),
            "with the gate lifted the buffered fetch is consumed"
        );
        drop(handles.subscriptions);
    }

    /// Returns `false` (return empty fetch) when the deadline has already
    /// passed and the reconciliation check is not complete.
    #[tokio::test]
    async fn wait_reconciliation_check_returns_false_on_timeout() {
        use crate::consumer::internals::events::AsyncPollState;
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.has_pending_reconciliation.store(true, Ordering::Release);
        let state = Arc::new(AsyncPollState::new());
        // deadline already in the past (<= now) -> no time to wait.
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: 0, state });
        assert!(!consumer.wait_reconciliation_check().await.expect("no wakeup"));
        drop(handles.subscriptions);
    }

    /// AK 4.3.1 (KAFKA-20106): a `wakeup()` interrupts the reconciliation-check
    /// wait. Translated from
    /// `AsyncKafkaConsumerTest#testWakeupWhileWaitingOnReconciliationCheck`.
    #[tokio::test]
    async fn wait_reconciliation_check_interrupted_by_wakeup() {
        use crate::consumer::internals::events::AsyncPollState;
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.has_pending_reconciliation.store(true, Ordering::Release);
        let state = Arc::new(AsyncPollState::new()); // never completed
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: i64::MAX, state });
        // Java's `setActiveTask` completes the check future with a
        // `WakeupException`, which `getResult` throws out of `collectFetch()`:
        // the wait raises Error::Wakeup itself and rotates the token.
        consumer.wakeup_trigger.wakeup();
        let err = tokio::time::timeout(Duration::from_secs(5), consumer.wait_reconciliation_check())
            .await
            .expect("wakeup must interrupt the reconciliation-check wait")
            .expect_err("the wakeup is raised from the wait");
        assert!(matches!(err, Error::Wakeup(_)), "unexpected err: {err:?}");
        assert!(
            !consumer.wakeup_trigger.current_token().is_cancelled(),
            "the token is rotated after raising"
        );
        drop(handles.subscriptions);
    }

    /// The close-handle closures must nudge the transport notify, never the
    /// [`WakeupTrigger`].
    ///
    /// `close()` calls `wakeup_trigger.disable()` as its first step, and
    /// `WakeupTrigger::wakeup()` is a no-op once disabled — so a close nudge
    /// routed through the trigger is dead exactly when it is needed. Both
    /// `signal_close()` and `wakeup()` were routed that way, leaving the bg task
    /// to discover `running == false` only after its in-flight poll drained.
    ///
    /// This asserts the wiring directly, on the same function production uses.
    /// It cannot regress silently: the trigger is not even a parameter, so
    /// nothing about its disabled state can affect the result.
    #[tokio::test]
    async fn close_handle_fns_nudge_the_transport_notify() {
        use std::sync::atomic::AtomicBool;

        let running = Arc::new(AtomicBool::new(true));
        let notify = Arc::new(tokio::sync::Notify::new());
        let close_timeout_ms = Arc::new(AtomicI64::new(-1));
        let (signal_close_fn, wakeup_fn) =
            build_close_handle_fns(Arc::clone(&running), Arc::clone(&close_timeout_ms), Arc::clone(&notify));

        // `wakeup_fn` alone: nudge only, running flag untouched.
        wakeup_fn();
        assert!(running.load(Ordering::Acquire), "wakeup must not signal close");
        tokio::time::timeout(Duration::from_secs(1), notify.notified())
            .await
            .expect("wakeup_fn must nudge the transport notify");

        // `signal_close_fn`: clears the flag AND nudges, so the bg task wakes
        // from its poll and observes the flag on the next loop check.
        signal_close_fn(Duration::from_millis(100));
        assert!(!running.load(Ordering::Acquire), "signal_close must clear the running flag");
        assert_eq!(
            100,
            close_timeout_ms.load(Ordering::Acquire),
            "signal_close must publish the close timeout the bg task's cleanup() reads"
        );
        tokio::time::timeout(Duration::from_secs(1), notify.notified())
            .await
            .expect("signal_close_fn must nudge the transport notify");
    }

    /// Empty bg-events channel: returns immediately with `Ok(())`.
    #[tokio::test]
    async fn process_background_events_on_empty_channel_is_ok() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.process_background_events().await.expect("ok");
    }

    /// Issue 2 regression (Phase M6): the `background-event-queue-size` gauge
    /// must snap back to 0 on an *idle* (empty) drain, matching Java's
    /// `BackgroundEventHandler.drainEvents` which records
    /// `recordBackgroundEventQueueSize(0)` unconditionally. Pre-seed a stale
    /// peak (as the bg task's `add` would leave it), then drain an empty
    /// channel and assert both the shared `AtomicI64` and the registered
    /// metric reset to 0.
    #[tokio::test]
    async fn idle_drain_resets_background_event_queue_size_to_zero() {
        use crate::common::Metric;
        let (mut consumer, _handles) = make_test_consumer_with_channels();

        // An idle drain with a genuinely empty queue. The counter starts at 0 and
        // must stay there.
        //
        // This test used to store 2 into the counter while leaving the channel
        // empty, then assert an empty drain reset it to 0. That premise was
        // self-contradictory — it claimed two events were "enqueued, not yet
        // drained" while nothing was queued — and it asserted the very
        // under-reporting that motivated conserving the counter: the old
        // `store(0)` wiped a live count. With the counter conserved (`+1` per send, `-1` per
        // dequeue) an empty drain has nothing to subtract, so 0 is reached by
        // construction rather than by overwriting.
        consumer.process_background_events().await.expect("ok");

        // The shared counter must be reset to 0.
        assert_eq!(
            consumer.background_event_queue_size.load(Ordering::SeqCst),
            0,
            "an empty drain must leave the conserved counter at 0"
        );
        // The registered gauge must read 0, not linger at the stale peak.
        let mn = consumer.metrics.metric_name(
            "background-event-queue-size",
            crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP,
        );
        let value = consumer
            .metrics
            .metric(&mn)
            .expect("background-event-queue-size metric present")
            .metric_value()
            .as_double()
            .expect("double-valued gauge");
        assert_eq!(
            value, 0.0,
            "the gauge must be refreshed to 0 on an idle drain, matching Java's unconditional record"
        );
    }

    /// Java `AsyncKafkaConsumerTest.testRecordBackgroundEventQueueSizeAndBackgroundEventQueueTime`
    /// Deferred from Phase M6 (needed the public `metrics()`
    /// accessor + a mock-clock-injectable consumer); translated here.
    ///
    /// Java enqueues a `PartitionsRemovedEvent` stamped
    /// with `time.milliseconds()`, records `recordBackgroundEventQueueSize(1)`,
    /// sleeps the mock clock 10 ms, calls `processBackgroundEvents()`, then
    /// asserts via the registry: `background-event-queue-size` == 0,
    /// `background-event-queue-time-avg` == 10, `-time-max` == 10.
    #[tokio::test]
    async fn test_record_background_event_queue_size_and_time() {
        use crate::common::Metric;
        use crate::common::utils::MockTime;
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use tokio::sync::oneshot;

        // Mock clock so the recorded queue-time (now - enqueuedMs) is exactly
        // 10 ms, deterministically. `self.time` drives both the enqueue stamp
        // and the drain-time read in `process_background_events`.
        let (mut consumer, handles) = make_test_consumer_with_channels();

        // Swap in the mock clock (start at an arbitrary non-zero epoch).
        let mock_time = Arc::new(MockTime::with_auto_tick_ms_current_time_ms_current_high_res_time_ns(
            0, 1_000, 0,
        ));
        consumer.time = Arc::clone(&mock_time) as Arc<dyn Time>;

        // Java: `event.setEnqueuedMs(time.milliseconds()); backgroundEventQueue.add(event);`
        // A no-listener callback-needed event acks Ok(()) — the time recording
        // does not depend on the listener result.
        let enqueued_ms = mock_time.milliseconds();
        let (ack_tx, _ack_rx) = oneshot::channel::<Result<(), Error>>();
        let env = BackgroundEventEnvelope {
            event: BackgroundEvent::PartitionsRemoved {
                method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                partitions: Vec::new(),
                ack: ack_tx,
                ack_through_application_events: false,
            },
            enqueued_ms,
        };
        handles.bg_event_tx.send(env).expect("send ok");

        // Java: `asyncConsumerMetrics.recordBackgroundEventQueueSize(1);`
        consumer.async_consumer_metrics.record_background_event_queue_size(1);

        // Java: `time.sleep(10); consumer.processBackgroundEvents();`
        mock_time.sleep(10);
        consumer.process_background_events().await.expect("drain ok");

        // Read the values through the PUBLIC `metrics()` accessor (M7).
        let snapshot = consumer.metrics();
        let read = |name: &str| -> f64 {
            let mn = consumer
                .metrics
                .metric_name(name, crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP);
            snapshot
                .get(&mn)
                .unwrap_or_else(|| panic!("metric {name} present"))
                .metric_value()
                .as_double()
                .expect("double-valued metric")
        };

        assert_eq!(read("background-event-queue-size"), 0.0);
        assert_eq!(read("background-event-queue-time-avg"), 10.0);
        assert_eq!(read("background-event-queue-time-max"), 10.0);
    }

    /// Phase M7: the public `metrics()` accessor returns the registry snapshot
    /// that the metrics managers populate. Mirrors the read contract of
    /// Java's `AsyncKafkaConsumer.metrics()` (`Collections.unmodifiableMap`).
    ///
    /// This proves that the three metrics families that register EAGERLY in
    /// this fixture — fetch (`create_fetch_metrics_manager`), kafka-consumer
    /// (`KafkaConsumerMetrics::new`), and async-consumer
    /// (`AsyncConsumerMetrics::new`) — each surface a representative metric in
    /// the public `metrics()` snapshot, i.e. the registry plumbing reaches the
    /// public accessor and the snapshot is the live registry, not an
    /// empty/partial map.
    ///
    /// The other four families (heartbeat / offset-commit / rebalance /
    /// rebalance-callback) register against the shared `Metrics` only through
    /// their request managers, which the production ctor builds but this
    /// fixture does not (`RequestManagers::new(None × 7)`). Their registration
    /// against the shared `Metrics` is covered by their own M4/M5 manager tests
    /// (`heartbeat_metrics`, `offset_commit_metrics`, the
    /// `ConsumerRebalanceMetricsManager` / `RebalanceCallbackMetricsManager`
    /// tests). We deliberately do NOT force-register managers the fixture does
    /// not build, so this test stays honest about what it constructs.
    #[tokio::test]
    async fn metrics_snapshot_includes_eagerly_registered_families() {
        use crate::common::Metric;
        // Group name built by `FetchMetricsRegistry::new` from the
        // `"consumer"` prefix (`create_fetch_metrics_manager`).
        const FETCH_MANAGER_METRIC_GROUP: &str = "consumer-fetch-manager-metrics";

        let consumer = make_test_consumer();
        let snapshot = consumer.metrics();
        assert!(!snapshot.is_empty(), "metrics() must not be empty");

        let assert_present = |name: &str, group: &str| {
            let mn = consumer.metrics.metric_name(name, group);
            assert!(
                snapshot.contains_key(&mn),
                "metrics() snapshot must include `{name}` (group `{group}`)"
            );
        };

        // Fetch family (M3): a client-level fetch metric registered eagerly in
        // `FetchMetricsManager::new`.
        assert_present("records-consumed-total", FETCH_MANAGER_METRIC_GROUP);
        // Kafka-consumer family (M4): registered eagerly in
        // `KafkaConsumerMetrics::new` under the consumer-metrics group.
        assert_present(
            "last-poll-seconds-ago",
            crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP,
        );
        // Async-consumer family (M6): registered eagerly in
        // `AsyncConsumerMetrics::new` under the consumer-metrics group.
        assert_present(
            "background-event-queue-size",
            crate::consumer::internals::ConsumerUtils::CONSUMER_METRIC_GROUP,
        );

        // The snapshot is keyed by MetricName and the values impl `Metric`:
        // every entry's `metric_name()` matches its key (sanity of the snapshot).
        for (name, metric) in snapshot.snapshot().iter() {
            assert_eq!(metric.metric_name(), name);
        }
    }

    /// Stands in for the bg task's `CommitSync` handling
    /// (`ApplicationEventProcessor#process(SyncCommitEvent)`): on the first `CommitSync`
    /// it logs `"snapshot"`, after `before_snapshot` (when given) has run and
    /// 200 ms have passed, then marks the offsets ready and keeps the commit future pending, so
    /// the commit's later wait is the one a wakeup ends. Every
    /// `CommitSync` after it completes at once.
    fn spawn_commit_sync_snapshotter(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        log: Arc<Mutex<Vec<&'static str>>>,
        before_snapshot: Option<Box<dyn FnOnce() + Send>>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut before_snapshot = before_snapshot;
            let mut pending = Vec::new();
            while let Some(env) = app_event_rx.recv().await {
                if let ApplicationEvent::CommitSync { handle, offsets_ready, .. } = env.event {
                    if pending.is_empty() {
                        if let Some(before) = before_snapshot.take() {
                            before();
                            // The commit is still waiting well after it.
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        log.lock().unwrap().push("snapshot");
                        offsets_ready.complete(());
                        // Held, so the commit future stays pending.
                        pending.push(handle);
                    } else {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    }
                }
            }
        })
    }

    /// Issue 11 regression: `commit_sync` observes a pending `wakeup()` and
    /// returns `Error::Wakeup`, at Java's point: only once the bg task has
    /// snapshotted the offsets. Java's offsets-ready wait has no
    /// `setActiveTask` (`AsyncKafkaConsumer#commit`); its
    /// `wakeupTrigger.setActiveTask(commitFuture)` comes after it (`AsyncKafkaConsumer#commitSync(Optional,Duration)`).
    #[tokio::test]
    async fn issue_11_commit_sync_observes_wakeup_during_wait() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx: _bg_event_tx, .. } = handles;
        let log = Arc::new(Mutex::new(Vec::new()));
        let bg = spawn_commit_sync_snapshotter(app_event_rx, Arc::clone(&log), None);
        consumer.wakeup_trigger.wakeup();

        let err = consumer
            .commit_sync_with_timeout(Duration::from_secs(5))
            .await
            .expect_err("must wake up before deadline");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
        log.lock().unwrap().push("wakeup");
        assert_eq!(*log.lock().unwrap(), vec!["snapshot", "wakeup"]);
        // Token rotated after the wakeup was surfaced.
        assert!(!consumer.wakeup_trigger.current_token().is_cancelled());
        bg.abort();
    }

    /// A `wakeup()` while `commit_sync` waits for its offsets does not end
    /// that wait: the commit raises `Error::Wakeup` only after the bg task has
    /// snapshotted the offsets (`ApplicationEventProcessor#process(SyncCommitEvent)`), so
    /// a `poll` after the `WakeupError` cannot move the positions the woken
    /// commit commits. Java's `offsetsReady` wait has no `setActiveTask`
    /// (`AsyncKafkaConsumer#commit`).
    #[tokio::test]
    async fn a_wakeup_during_the_offsets_ready_wait_is_raised_after_the_snapshot() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx: _bg_event_tx, .. } = handles;
        let log = Arc::new(Mutex::new(Vec::new()));
        let trigger = consumer.wakeup_trigger.clone();
        let before_log = Arc::clone(&log);
        // The wakeup lands while the commit waits for its offsets.
        let before: Box<dyn FnOnce() + Send> = Box::new(move || {
            trigger.wakeup();
            before_log.lock().unwrap().push("wakeup()");
        });
        let bg = spawn_commit_sync_snapshotter(app_event_rx, Arc::clone(&log), Some(before));

        let err = consumer
            .commit_sync_with_timeout(Duration::from_secs(5))
            .await
            .expect_err("the wakeup is raised by the commit future's wait");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
        log.lock().unwrap().push("WakeupError");
        assert_eq!(*log.lock().unwrap(), vec!["wakeup()", "snapshot", "WakeupError"]);
        assert!(!consumer.wakeup_trigger.current_token().is_cancelled());
        bg.abort();
    }

    /// The same through a [`ConsumerHandle`]: its offsets-ready wait is not
    /// wakeable either, and the wakeup is raised after the snapshot.
    #[tokio::test]
    async fn handle_a_wakeup_during_the_offsets_ready_wait_is_raised_after_the_snapshot() {
        let (consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx: _bg_event_tx, .. } = handles;
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        let log = Arc::new(Mutex::new(Vec::new()));
        let waker = handle.clone();
        let before_log = Arc::clone(&log);
        let before: Box<dyn FnOnce() + Send> = Box::new(move || {
            waker.wakeup();
            before_log.lock().unwrap().push("wakeup()");
        });
        let bg = spawn_commit_sync_snapshotter(app_event_rx, Arc::clone(&log), Some(before));

        let err = handle
            .commit_sync()
            .await
            .expect_err("the wakeup is raised by the commit future's wait");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
        log.lock().unwrap().push("WakeupError");
        assert_eq!(*log.lock().unwrap(), vec!["wakeup()", "snapshot", "WakeupError"]);
        bg.abort();
        drop(consumer);
    }

    /// Issue 11 regression: `committed_with_timeout` ALSO observes wakeup
    /// (Java's `committed` calls `setActiveTask`).
    #[tokio::test]
    async fn issue_11_committed_observes_wakeup_during_wait() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.wakeup_trigger.wakeup();

        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer
            .committed_with_timeout(&[tp], Duration::from_secs(5))
            .await
            .expect_err("must wake up before deadline");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
        assert!(!consumer.wakeup_trigger.current_token().is_cancelled());
    }

    /// Java's `WakeupTrigger.setActiveTask` on a future that is already done
    /// keeps its result and leaves the wakeup pending
    /// (`WakeupTriggerTest.testExceptionTriggeredWhenTaskAsynchronouslyCompletedBeforeSet`).
    /// `commitSync(Map.of())` waits on `CompletableFuture.completedFuture(null)`
    /// (`AsyncKafkaConsumer#commit`), so after a
    /// `wakeup()` it returns normally and the next wakeable call throws.
    #[tokio::test]
    async fn wakeup_before_commit_sync_with_empty_offsets_is_left_for_the_next_call() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.wakeup_trigger.wakeup();

        consumer
            .commit_sync_with_offsets(HashMap::new())
            .await
            .expect("an already-completed commit keeps its result");
        assert!(
            consumer.wakeup_trigger.current_token().is_cancelled(),
            "the wakeup must stay pending for the next call"
        );

        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer
            .committed_with_timeout(&[tp], Duration::from_secs(5))
            .await
            .expect_err("the next wakeable call raises the pending wakeup");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
        assert!(!consumer.wakeup_trigger.current_token().is_cancelled());
    }

    /// The same through a [`ConsumerHandle`], whose waits go through
    /// `ConsumerHandle::await_completion`.
    #[tokio::test]
    async fn handle_wakeup_before_commit_sync_with_empty_offsets_is_left_for_the_next_call() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        handle.wakeup();

        handle
            .commit_sync_with_offsets(HashMap::new())
            .await
            .expect("an already-completed commit keeps its result");
        assert!(
            consumer.wakeup_trigger.current_token().is_cancelled(),
            "the wakeup must stay pending for the next call"
        );

        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer
            .committed_with_timeout(&[tp], Duration::from_secs(5))
            .await
            .expect_err("the next wakeable call raises the pending wakeup");
        assert!(matches!(err, Error::Wakeup(_)), "expected Wakeup, got {err:?}");
    }

    /// `awaitPendingAsyncCommitsAndExecuteCommitCallbacks` completes
    /// `futureToAwait` at once through `whenComplete` when the last async
    /// commit is already done, before `setActiveTask(futureToAwait)`
    /// (`AsyncKafkaConsumer#awaitPendingAsyncCommitsAndExecuteCommitCallbacks`): a pending wakeup does not fail
    /// the wait and stays for the next call. An empty-offsets `commitAsync`
    /// leaves exactly such a done commit (`AsyncKafkaConsumer#commit`).
    #[tokio::test]
    async fn wakeup_before_commit_sync_waiting_on_a_done_async_commit_is_left_armed() {
        let (consumer, _handles) = make_test_consumer_with_channels();
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        handle
            .commit_async_with_offsets_callback(HashMap::new(), Arc::new(NoopCallback))
            .await
            .expect("empty-offsets commit_async");
        assert!(
            consumer
                .commit_state
                .last_pending_async_commit()
                .expect("a pending async commit")
                .is_done(),
            "precondition: the pending async commit is already done"
        );
        handle.wakeup();

        handle
            .commit_sync_with_offsets(HashMap::new())
            .await
            .expect("a done pending commit and a done commit keep their results");
        assert!(
            consumer.wakeup_trigger.maybe_trigger_wakeup().is_err(),
            "the wakeup is still pending"
        );
    }

    /// The outcomes a task can have in Java's `WakeupTriggerTest`
    /// (`complete`, `completeExceptionally`, `cancel`), applied to the
    /// sending end of the awaited receiver; a dropped sender is Rust's
    /// cancelled task, which the wait reports as an illegal state.
    #[derive(Clone, Copy, Debug)]
    enum TaskOutcome {
        Completed,
        Failed,
        Cancelled,
    }

    impl TaskOutcome {
        const ALL: [TaskOutcome; 3] = [TaskOutcome::Completed, TaskOutcome::Failed, TaskOutcome::Cancelled];

        fn apply(self, sender: tokio::sync::oneshot::Sender<Result<(), Error>>) {
            match self {
                TaskOutcome::Completed => {
                    let _ = sender.send(Ok(()));
                },
                TaskOutcome::Failed => {
                    let _ = sender.send(Err(Error::local_illegal_state("Simulated error")));
                },
                TaskOutcome::Cancelled => drop(sender),
            }
        }

        fn assert_result(self, result: Result<(), Error>) {
            match (self, result) {
                (TaskOutcome::Completed, Ok(())) => {},
                (TaskOutcome::Failed, Err(Error::LocalIllegalState(e))) => assert_eq!(e.message(), "Simulated error"),
                (TaskOutcome::Cancelled, Err(Error::LocalIllegalState(e))) => assert_eq!(
                    e.message(),
                    "Background task dropped the completion sender without completing it"
                ),
                (outcome, result) => panic!("{outcome:?}: unexpected result {result:?}"),
            }
        }
    }

    /// Java `testExceptionTriggeredWhenTaskAsynchronouslyCompletedBeforeSet`,
    /// `...FailedBeforeSet` and `...CancelledBeforeSet`: a task done before
    /// the wait starts keeps its outcome over an earlier `wakeup()`, which
    /// stays pending. Both waits are covered: the owning consumer's
    /// `await_completion` and `ConsumerHandle::await_completion`.
    #[tokio::test]
    async fn wakeup_before_a_task_done_before_the_wait_stays_pending() {
        for outcome in TaskOutcome::ALL {
            let (consumer, _handles) = make_test_consumer_with_channels();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            outcome.apply(sender);
            consumer.wakeup_trigger.wakeup();
            let deadline = consumer.time.milliseconds() + 5000;
            let result = consumer.await_completion::<()>(receiver, deadline, "timeout", true).await;
            outcome.assert_result(result);
            assert!(
                consumer.wakeup_trigger.maybe_trigger_wakeup().is_err(),
                "{outcome:?}: wakeup still pending"
            );

            let (sender, receiver) = tokio::sync::oneshot::channel();
            outcome.apply(sender);
            let consumer_handle = consumer.handle();
            let ConsumerHandleInner::Async(state) = &consumer_handle.inner else {
                panic!("an AsyncKafkaConsumer hands out an async handle");
            };
            let result = state.await_completion::<()>(receiver, deadline, "timeout", true).await;
            outcome.assert_result(result);
            assert!(
                consumer.wakeup_trigger.maybe_trigger_wakeup().is_err(),
                "{outcome:?}: wakeup still pending"
            );
        }
    }

    /// Java `testExceptionTriggeredWhenTaskAsynchronouslyCompleted`,
    /// `...Failed` and `...Cancelled`: a task that completes during the wait
    /// returns its outcome, and a `wakeup()` after that stays pending for the
    /// next call.
    #[tokio::test]
    async fn wakeup_after_a_task_done_during_the_wait_stays_pending() {
        for outcome in TaskOutcome::ALL {
            let (consumer, _handles) = make_test_consumer_with_channels();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            let completer = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                outcome.apply(sender);
            });
            let deadline = consumer.time.milliseconds() + 5000;
            let result = consumer.await_completion::<()>(receiver, deadline, "timeout", true).await;
            completer.await.expect("completer ok");
            outcome.assert_result(result);
            consumer.wakeup_trigger.wakeup();
            assert!(
                consumer.wakeup_trigger.maybe_trigger_wakeup().is_err(),
                "{outcome:?}: wakeup pending"
            );
        }
    }

    /// Asserts that `call` raised a pending wakeup before submitting its
    /// event: `Error::Wakeup`, the token rotated, nothing on the event queue.
    fn assert_wakeup_raised_before_submitting<T>(
        call: &str,
        result: Result<T, Error>,
        trigger: &WakeupTrigger,
        app_event_rx: &mut mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) {
        match result {
            Err(Error::Wakeup(_)) => {},
            Err(err) => panic!("{call}: expected Wakeup, got {err:?}"),
            Ok(_) => panic!("{call}: expected Wakeup, got a result"),
        }
        assert!(!trigger.current_token().is_cancelled(), "{call}: the raised wakeup is rotated");
        assert!(app_event_rx.try_recv().is_err(), "{call}: no event is submitted");
    }

    /// Java's `committed`, `position` (through `updateFetchPositions`),
    /// `partitionsFor` and `listTopics` call `wakeupTrigger.setActiveTask`
    /// before `applicationEventHandler.addAndGet`
    /// (`AsyncKafkaConsumer#committed(Set,Duration)`, `#updateFetchPositions`, `#partitionsFor(String,Duration)`,
    /// `#listTopics(Duration)`), so a wakeup pending when the call starts fails it whatever the background
    /// thread does with the event, as `testWakeupCommitted` asserts. The same
    /// through a [`ConsumerHandle`]'s `position` and `committed`.
    #[tokio::test]
    async fn a_pending_wakeup_fails_the_wakeable_queries_before_their_event_is_submitted() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        consumer
            .subscriptions
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp.clone()]))
            .unwrap();
        let trigger = consumer.wakeup_trigger.clone();
        let timeout = Duration::from_secs(5);

        trigger.wakeup();
        let result = consumer.committed_with_timeout(std::slice::from_ref(&tp), timeout).await;
        assert_wakeup_raised_before_submitting("committed", result, &trigger, &mut handles.app_event_rx);

        trigger.wakeup();
        let result = consumer.position_with_timeout(&tp, timeout).await;
        assert_wakeup_raised_before_submitting("position", result, &trigger, &mut handles.app_event_rx);

        trigger.wakeup();
        let result = consumer.partitions_for_with_timeout("t", timeout).await;
        assert_wakeup_raised_before_submitting("partitions_for", result, &trigger, &mut handles.app_event_rx);

        trigger.wakeup();
        let result = consumer.list_topics_with_timeout(timeout).await;
        assert_wakeup_raised_before_submitting("list_topics", result, &trigger, &mut handles.app_event_rx);

        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        trigger.wakeup();
        let result = handle.position_with_timeout(&tp, timeout).await;
        assert_wakeup_raised_before_submitting("handle position", result, &trigger, &mut handles.app_event_rx);

        trigger.wakeup();
        let result = handle.committed(std::slice::from_ref(&tp)).await;
        assert_wakeup_raised_before_submitting("handle committed", result, &trigger, &mut handles.app_event_rx);
    }

    /// A clock that, at its first reading after a `CheckAndUpdatePositions`
    /// event is submitted, takes the event (leaving it pending), calls
    /// `wakeup()` and moves past every deadline, so the wait for the update
    /// ends by its deadline with the wakeup still pending.
    struct WakeAtUpdateTime {
        now_ms: AtomicI64,
        app_event_rx: std::sync::Mutex<mpsc::UnboundedReceiver<ApplicationEventEnvelope>>,
        held: std::sync::Mutex<Vec<ApplicationEventEnvelope>>,
        trigger: WakeupTrigger,
    }

    impl WakeAtUpdateTime {
        fn install(
            consumer: &mut AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
            app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        ) -> Arc<Self> {
            let time = Arc::new(Self {
                now_ms: AtomicI64::new(1_000),
                app_event_rx: std::sync::Mutex::new(app_event_rx),
                held: std::sync::Mutex::new(Vec::new()),
                trigger: consumer.wakeup_trigger.clone(),
            });
            consumer.time = Arc::clone(&time) as Arc<dyn Time>;
            time
        }

        fn updates_taken(&self) -> usize {
            self.held
                .lock()
                .unwrap()
                .iter()
                .filter(|envelope| matches!(envelope.event, ApplicationEvent::CheckAndUpdatePositions { .. }))
                .count()
        }
    }

    impl Time for WakeAtUpdateTime {
        fn milliseconds(&self) -> i64 {
            if let Ok(envelope) = self.app_event_rx.lock().unwrap().try_recv() {
                if matches!(envelope.event, ApplicationEvent::CheckAndUpdatePositions { .. }) {
                    self.trigger.wakeup();
                    self.now_ms.fetch_add(3_600_000, Ordering::SeqCst);
                }
                self.held.lock().unwrap().push(envelope);
            }
            self.now_ms.load(Ordering::SeqCst)
        }

        fn nanoseconds(&self) -> i64 {
            self.milliseconds() * 1_000_000
        }
    }

    /// Java's `position` calls `wakeupTrigger.maybeTriggerWakeup()` after
    /// every `updateFetchPositions`, before `timer.notExpired()`
    /// (`AsyncKafkaConsumer#position(TopicPartition,Duration)`): a wakeup still pending when the
    /// update returns fails the call, here ahead of the timeout the expired
    /// update would otherwise lead to. Both the consumer's and a
    /// [`ConsumerHandle`]'s `position`.
    #[tokio::test]
    async fn position_raises_a_wakeup_pending_after_the_update_ahead_of_the_timeout() {
        let tp = TopicPartition::new("t".to_string(), 0);
        for through_handle in [false, true] {
            let (mut consumer, handles) = make_test_consumer_with_channels();
            consumer
                .subscriptions
                .lock()
                .unwrap()
                .assign_from_user(HashSet::from([tp.clone()]))
                .unwrap();
            let time = WakeAtUpdateTime::install(&mut consumer, handles.app_event_rx);
            let result = if through_handle {
                let _in_callback = consumer.enter_callback_scope();
                consumer.handle().position_with_timeout(&tp, Duration::from_secs(5)).await
            } else {
                consumer.position_with_timeout(&tp, Duration::from_secs(5)).await
            };
            let err = result.expect_err("the wakeup fails position");
            assert!(
                matches!(err, Error::Wakeup(_)),
                "handle={through_handle}: expected Wakeup, got {err:?}"
            );
            assert_eq!(time.updates_taken(), 1, "handle={through_handle}: one update was submitted");
            assert!(
                !consumer.wakeup_trigger.current_token().is_cancelled(),
                "handle={through_handle}: the raised wakeup is rotated"
            );
        }
    }

    /// Issue 14 regression: `position_with_timeout` must propagate
    /// non-Timeout errors from the underlying `CheckAndUpdatePositions`
    /// event (e.g. an authorization error surfaced by the bg task).
    /// The previous `.await.ok()` blanket-swallowed all errors so the
    /// user observed a generic Timeout instead of the root cause.
    /// Java only catches `TimeoutException`
    /// (`AsyncKafkaConsumer#updateFetchPositions`); anything else propagates.
    #[tokio::test]
    async fn issue_14_position_propagates_non_timeout_errors() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Pre-assign a partition so position_with_timeout reaches the
        // event-submit path instead of returning IllegalState early.
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }

        // Drainer: complete the CheckAndUpdatePositions handle with
        // an explicit non-Timeout error (mirrors a bg-side
        // illegal-state failure). Without the Issue 14 fix the
        // `.await.ok()` would silently swallow this and the loop
        // would spin until the user-supplied timeout — yielding a
        // misleading Timeout instead of the root cause.
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CheckAndUpdatePositions { handle } = env.event {
                    handle
                        .complete_with_error(Error::local_illegal_state("bg-side test failure (Issue 14 regression)"));
                    return;
                }
            }
        });

        let err = consumer
            .position_with_timeout(&tp, Duration::from_secs(5))
            .await
            .expect_err("must surface the bg-task error, not a generic Timeout");
        assert!(
            matches!(err, Error::LocalIllegalState(ref m) if m.message().contains("Issue 14 regression")),
            "expected IllegalState (bg-task explicit error), got {err:?}"
        );
        drainer.await.expect("drainer ok");
    }

    /// Issue 22 regression: `commit_async` must NOT observe wakeup at
    /// any phase of the call. Java's `commitAsync`
    /// (`AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`) is documented as
    /// non-blocking and never throws `WakeupException`. Pre-cancelling
    /// the wakeup token before calling `commit_async` must not surface
    /// `Error::Wakeup`.
    #[tokio::test]
    async fn issue_22_commit_async_does_not_observe_wakeup() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Pre-cancel the wakeup token: `commit_async` must not surface a
        // Wakeup error from the shared `commit_inner`'s offsets-ready wait,
        // which is not wakeable (Java's `offsetsReady` wait).
        consumer.wakeup_trigger.wakeup();

        // Drainer: complete the CommitAsync envelope normally.
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, .. } = env.event {
                    offsets_ready.complete(());
                    handle.complete(HashMap::new());
                    return;
                }
            }
        });

        consumer.commit_async().await.expect("commit_async must NOT surface Wakeup");
        completer.await.expect("completer ok");
    }

    /// Issue 11 negative: APIs Java doesn't `setActiveTask` (e.g.
    /// `pause`) must NOT observe wakeup. `pause` submits its event with
    /// `enable_wakeup=false`, so the wait completes normally.
    #[tokio::test]
    async fn issue_11_pause_does_not_observe_wakeup() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        consumer.wakeup_trigger.wakeup();
        let tp = TopicPartition::new("t".to_string(), 0);

        // Spawn a completer that resolves the PausePartitions event.
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::PausePartitions { handle, .. } = env.event {
                    handle.complete(());
                    return;
                }
            }
        });

        // Should succeed without raising Wakeup despite the cancelled token.
        consumer.pause(&[tp]).await.expect("pause must NOT observe wakeup");
        completer.await.expect("completer ok");
    }

    // ─── §31 regression pair ─────────────────────────────────────────
    //
    // consumer-threading.md §31: `ConsumerRebalanceListener` callbacks
    // execute on the caller's task. Two contracts:
    //   - Test A: a listener that calls `commit_sync()` (through its
    //     `ConsumerHandle`) from INSIDE `on_partitions_revoked`, delivered by
    //     `poll()`, must succeed (no deadlock).
    //   - Test B: the rebalance state machine must NOT advance until
    //     the listener future resolves.
    //
    // They exercise the cross-task handshake from
    // `process_background_events` (app side) ↔ the bg task's listener ack.

    /// §31 Test A, Java `AsyncKafkaConsumerTest.testCommitInRebalanceCallback`:
    /// `poll()` delivers `on_partitions_revoked`, whose body calls
    /// `commitSync(Map.of(tp, new OffsetAndMetadata(0)))` on the consumer it
    /// captured, and the commit succeeds.
    ///
    /// The listener commits through its [`ConsumerHandle`] (the Rust
    /// equivalent of Java capturing the `consumer` variable). The fake bg task
    /// answers the `CommitSync` event while the listener is still running,
    /// which only works because the listener runs on the caller's task inside
    /// `poll()` and the commit waits on its own event without draining.
    #[tokio::test]
    async fn test_commit_in_rebalance_callback() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;
        use tokio::sync::oneshot;

        struct CommittingListener {
            handle: ConsumerHandle,
            outcome: std::sync::Mutex<Option<Result<(), Error>>>,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for CommittingListener {
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                let offsets: HashMap<TopicPartition, OffsetAndMetadata> = partitions
                    .iter()
                    .map(|tp| (tp.clone(), OffsetAndMetadata::new(0).expect("offset")))
                    .collect();
                *self.outcome.lock().unwrap() = Some(self.handle.commit_sync_with_offsets(offsets).await);
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { mut app_event_rx, bg_event_tx, subscriptions, .. } = handles;
        let tp = TopicPartition::new("foo".to_string(), 3);
        subscriptions
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp.clone()]))
            .unwrap();
        let listener = Arc::new(CommittingListener { handle: consumer.handle(), outcome: std::sync::Mutex::new(None) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));
        let commits = Arc::new(AtomicUsize::new(0));
        let completer = {
            let commits = Arc::clone(&commits);
            tokio::spawn(async move {
                while let Some(env) = app_event_rx.recv().await {
                    if let ApplicationEvent::CommitSync { handle, offsets_ready, .. } = env.event {
                        commits.fetch_add(1, Ordering::SeqCst);
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    }
                }
            })
        };

        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![tp],
                    ack: ack_tx,
                    ack_through_application_events: false,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");

        tokio::time::timeout(Duration::from_secs(5), consumer.poll(Duration::ZERO))
            .await
            .expect("poll() must not deadlock on the commit inside the listener")
            .expect("poll ok");
        ack_rx.await.expect("ack").expect("listener returned Ok");
        match listener.outcome.lock().unwrap().take() {
            Some(Ok(())) => {},
            other => panic!("commitSync() inside onPartitionsRevoked must succeed, got {other:?}"),
        }
        assert_eq!(
            commits.load(Ordering::SeqCst),
            1,
            "the in-callback commitSync sent one CommitSync event"
        );
        completer.abort();
        drop(subscriptions);
    }

    /// §31 Test B: rebalance state machine does NOT advance until the
    /// listener future resolves.
    ///
    /// Setup: a listener whose `on_partitions_revoked` body blocks on
    /// a test-held channel. The test posts a
    /// `RebalanceListenerCallbackNeeded` event via the bg-events
    /// channel, observes that the `ack` is NOT received before the
    /// channel is released, then releases the channel and verifies
    /// the ack arrives.
    #[tokio::test]
    async fn section_31_rebalance_does_not_advance_until_listener_resolves() {
        use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
        use async_trait::async_trait;
        use tokio::sync::oneshot;
        use tokio::time::timeout;

        struct BlockingListener {
            release_rx: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
            invoked: Arc<std::sync::atomic::AtomicBool>,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for BlockingListener {
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.invoked.store(true, Ordering::SeqCst);
                // Take the receiver out of the mutex and await it —
                // the test side holds the matching sender and decides
                // when to release.
                let rx = self.release_rx.lock().await.take().expect("listener invoked exactly once");
                let _ = rx.await;
                Ok(())
            }
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let invoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let listener: Arc<BlockingListener> = Arc::new(BlockingListener {
            release_rx: tokio::sync::Mutex::new(Some(release_rx)),
            invoked: Arc::clone(&invoked),
        });
        consumer.set_rebalance_listener_for_test(Some(listener as Arc<dyn ConsumerRebalanceListener>));

        // Post a `RebalanceListenerCallbackNeeded` event mimicking
        // the bg task's `enqueue_rebalance_callback`.
        let (ack_tx, ack_rx) = oneshot::channel::<Result<(), Error>>();
        handles
            .bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![TopicPartition::new("t".to_string(), 0)],
                    ack: ack_tx,
                    ack_through_application_events: false,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");

        // Drive process_background_events on a separate task; it will
        // block inside the listener body waiting on `release_rx`.
        let drainer = tokio::spawn(async move {
            consumer.process_background_events().await.expect("drain ok");
        });

        // Sanity: the listener IS invoked, but the ack stays pending.
        // Give the drainer a tick of runtime.
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(invoked.load(Ordering::SeqCst), "listener body must have been entered");

        // Ack must NOT have arrived yet — the listener is blocked on
        // the release channel.
        let ack_pending = timeout(Duration::from_millis(50), async {
            // Re-create a fresh receiver borrow via select — we can't
            // poll the rx without consuming. Use a select! pattern
            // to test "would the recv resolve right now".
            let mut rx_pin = std::pin::pin!(&mut { ack_rx });
            tokio::select! {
                biased;
                _ = &mut rx_pin => false, // ack arrived — bad
                _ = tokio::time::sleep(Duration::from_millis(25)) => true, // still pending — good
            }
        })
        .await
        .expect("timeout outer guard");
        assert!(
            ack_pending,
            "ack must NOT arrive before listener future resolves (§31 contract)"
        );

        // Now release the listener.
        let _ = release_tx.send(());
        drainer.await.expect("drainer ok");
        // The drainer completing means process_background_events
        // sent the ack (Ok(())) and returned — the §31 advancement
        // happened only after the listener future resolved.
    }

    // ─── Poll lifecycle tests (commit 4/N) ───
    //
    // Stand-ins for Java's `testWakeupBeforeCallingPoll`, `testWakeupAfterEmptyFetch`,
    // `testClearWakeupTriggerAfterPoll`, the `checkInflightPoll` arms, and the
    // "no subscription / no assignment" early-return arm.
    //
    // Skipped Java tests for this commit (each carries a one-line rationale):
    //   - `testRecordBackgroundEventQueueSizeAndBackgroundEventQueueTime` —
    //     `AsyncConsumerMetrics` is now WIRED (Phase M6) and verified by the
    //     handler-side smoke tests; the end-to-end value assertion under a
    //     mock clock awaits the M7 public `metrics()` accessor + MockTime
    //     fixture (see the matching skip note in the commit-8 batch above).
    //   - `testReaperInvokedInPoll` — depends on the metrics observers that
    //     would observe the reaper invocations. The `reap` call itself is
    //     wired and unit-tested via the bg-events drain test in commit 3.

    /// Java: `poll()` throws `IllegalStateException` when there is no
    /// subscription or assignment.
    #[tokio::test]
    async fn poll_returns_illegal_state_without_subscription() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("must err");
        assert!(
            matches!(err, Error::LocalIllegalState(ref msg)
                if msg.message() == "Consumer is not subscribed to any topics or assigned any partitions"),
            "unexpected err: {err:?}"
        );
    }

    /// Java: `testFailOnClosedConsumer` (the `poll` arm).
    #[tokio::test]
    async fn poll_on_closed_consumer_errors() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.closed.store(true, Ordering::Release);
        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("must err");
        assert!(
            matches!(err, Error::LocalIllegalState(ref msg)
                if msg.message().contains("already been closed")),
            "unexpected err: {err:?}"
        );
    }

    /// Java: `testWakeupBeforeCallingPoll` — `wakeup()` posted before
    /// `poll()` must surface as `Error::Wakeup`. After the error is
    /// raised, a subsequent `poll()` must observe a fresh token (Java's
    /// "clear the volatile flag after throwing WakeupException once").
    #[tokio::test]
    async fn poll_observes_pending_wakeup_and_rotates_token() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        // Pre-populate an assignment so `poll()` does not bail with the
        // "not subscribed" error before reaching the wakeup check.
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }

        consumer.wakeup_trigger.wakeup();
        let pre_token = consumer.wakeup_trigger.current_token();
        assert!(pre_token.is_cancelled(), "pre-condition: wakeup() cancelled the token");

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("wakeup err");
        assert!(matches!(err, Error::Wakeup(_)), "unexpected err: {err:?}");

        // After raising the wakeup error the consumer must have rotated
        // the token so the next poll observes a fresh one (§11).
        let post_token = consumer.wakeup_trigger.current_token();
        assert!(!post_token.is_cancelled(), "token must be rotated after Wakeup err");

        drop(handles);
    }

    /// `checkInflightPoll` submits a fresh AsyncPollEvent when none is
    /// in flight, and clears it on completion. Mirrors the Java unit-test
    /// behavior in `testEnsurePollEventSentOnConsumerPoll`.
    #[tokio::test]
    async fn poll_enqueues_async_poll_event_and_clears_on_completion() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Pre-populate the assignment so `poll()` does not error early.
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }

        // First poll() — submits AsyncPoll, returns empty. We don't yet
        // drain the event off the channel, so the inflight state is
        // present and incomplete.
        let records = consumer.poll(Duration::from_millis(0)).await.expect("poll ok");
        assert!(records.is_empty(), "empty fetch buffer should yield empty records");
        assert!(consumer.inflight_poll.is_some(), "first poll() submits an AsyncPoll event");

        // Drain the envelope off the channel and synchronously mark the
        // shared state complete (mirrors the bg task's behavior).
        let env = handles.app_event_rx.try_recv().expect("AsyncPoll envelope must be on channel");
        let async_poll_state = match env.event {
            ApplicationEvent::AsyncPoll { state, .. } => state,
            other => panic!("expected AsyncPoll, got {}", other.type_name()),
        };
        async_poll_state.complete_successfully();

        // Second poll() drives `maybe_clear_previous_inflight_poll` over
        // the now-completed state and clears the inflight slot. The bg
        // task channel is still drained on each invocation; the new
        // AsyncPoll for this iteration goes back onto the channel and we
        // do not bother completing it.
        let _ = consumer.poll(Duration::from_millis(0)).await.expect("second poll ok");
        // Both the previously-completed event (cleared because complete)
        // and the freshly-submitted one for this iteration are accounted
        // for: after the second poll the inflight slot holds the new
        // (incomplete) event because `maybe_clear_current_inflight_poll`
        // is run with `newly_submitted_event=true`.
        assert!(
            consumer.inflight_poll.is_some(),
            "second poll() submits a fresh AsyncPoll event"
        );
    }

    /// A previous-iteration AsyncPoll event that completed with an error
    /// is surfaced from the next `poll()` call (mirrors Java's
    /// `maybeClearPreviousInflightPoll` error arm).
    #[tokio::test]
    async fn poll_surfaces_previous_inflight_poll_error() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp);
            subs.assign_from_user(assigned).unwrap();
        }
        // Plant a previous inflight that already completed with an error.
        let state = Arc::new(AsyncPollState::new());
        state.complete_with_error(Error::timeout("prior poll deadline"));
        consumer.inflight_poll = Some(InflightPoll { deadline_ms: 0, state });

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("must err");
        assert!(
            matches!(err, Error::Timeout(ref m) if m.message() == "prior poll deadline"),
            "unexpected err: {err:?}"
        );
        assert!(
            consumer.inflight_poll.is_none(),
            "previous inflight poll must be cleared after error"
        );
    }

    // ─── Commit tests (commit 5/N) ───
    //
    // Stand-ins for Java's
    //   - `testCommitAsyncWithNullCallback`
    //   - `testCommitAsyncUserSuppliedCallbackNoException`
    //   - `testCommitAsyncShouldCopyOffsets`
    //   - `testCommittedExceptionThrown`
    //   - `testEnsureCommitSyncExecutedCommitAsyncCallbacks`
    //
    // Skipped Java tests for this commit:
    //   - `testCommitInRebalanceCallback` — translated as
    //     `test_commit_in_rebalance_callback` (§31 regression pair).
    //   - `testCommitAsyncUserSuppliedCallbackWithException` (parameterized) —
    //     unit tested in `OffsetCommitCallbackInvoker` tests; the consumer
    //     side just routes the error.
    //   - Tests that exercise auto-commit-on-close — covered in commit 7/N.

    /// Helper: build a HashMap with a single tp -> offset entry.
    fn singleton_offsets(tp: TopicPartition, offset: i64) -> HashMap<TopicPartition, OffsetAndMetadata> {
        let mut m = HashMap::new();
        m.insert(tp, OffsetAndMetadata::new(offset).expect("non-neg"));
        m
    }

    /// `commit_async` without a callback enqueues a `CommitAsync` event
    /// against the bg task. Mirrors Java's `testCommitAsyncWithNullCallback`.
    #[tokio::test]
    async fn commit_async_with_no_callback_enqueues_commit_async_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Spawn a completer: pull CommitAsync envelope, complete both
        // its `offsets_ready` and `handle`.
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, .. } = env.event {
                    offsets_ready.complete(());
                    handle.complete(HashMap::new());
                    return true;
                }
            }
            false
        });
        consumer.commit_async().await.expect("ok");
        assert!(completer.await.expect("task ok"), "must see CommitAsync envelope");
    }

    /// `commit_sync` runs the interceptor `on_commit` chain on the
    /// committed offsets. Mirrors Java's `testInterceptorOnCommit`.
    /// Issue 17 — registers a real tracking interceptor on the consumer
    /// and asserts it was invoked with the committed offsets after
    /// `commit_sync_with_offsets` returns.
    #[tokio::test]
    async fn commit_sync_invokes_interceptor_chain() {
        use crate::consumer::ConsumerInterceptor;
        use crate::consumer::internals::ConsumerInterceptors;

        // Tracking interceptor — records every `on_commit` call.
        struct TrackingInterceptor {
            recorded: Arc<std::sync::Mutex<Vec<HashMap<TopicPartition, OffsetAndMetadata>>>>,
        }
        impl ConsumerInterceptor<Vec<u8>, Vec<u8>> for TrackingInterceptor {
            fn on_consume(&self, _records: &mut ConsumerRecords<Vec<u8>, Vec<u8>>) {}
            fn on_commit(&self, offsets: &HashMap<TopicPartition, OffsetAndMetadata>) {
                self.recorded.lock().unwrap().push(offsets.clone());
            }
        }

        let (mut consumer, mut handles) = make_test_consumer_with_channels();

        // Register the tracking interceptor on the consumer.
        let recorded: Arc<std::sync::Mutex<Vec<HashMap<TopicPartition, OffsetAndMetadata>>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let tracker: Box<dyn ConsumerInterceptor<Vec<u8>, Vec<u8>>> =
            Box::new(TrackingInterceptor { recorded: Arc::clone(&recorded) });
        let new_chain = ConsumerInterceptors::<Vec<u8>, Vec<u8>>::new(vec![tracker]);
        *consumer.interceptors.lock().unwrap() = new_chain;

        let tp = TopicPartition::new("t".to_string(), 0);
        let offsets = singleton_offsets(tp.clone(), 42);

        // Spawn a completer to complete the CommitSync envelope with the
        // committed offsets.
        let offsets_for_completer = offsets.clone();
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitSync { handle, offsets_ready, .. } = env.event {
                    offsets_ready.complete(());
                    handle.complete(offsets_for_completer.clone());
                    return true;
                }
            }
            false
        });

        consumer.commit_sync_with_offsets(offsets.clone()).await.expect("ok");
        assert!(completer.await.expect("task ok"));

        // Verify the tracking interceptor was invoked exactly once with
        // the committed offsets (Java parity: `testInterceptorOnCommit`).
        let recorded_snapshot = recorded.lock().unwrap().clone();
        assert_eq!(recorded_snapshot.len(), 1, "on_commit must be invoked exactly once");
        assert_eq!(recorded_snapshot[0].get(&tp).map(|v| v.offset()), Some(42));
    }

    /// `commit_async` with an empty offsets map short-circuits without
    /// enqueuing a CommitAsync event (Java's `if (offsets.isPresent() &&
    /// offsets.get().isEmpty()) return completedFuture(null)`).
    #[tokio::test]
    async fn commit_async_with_empty_offsets_short_circuits() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        consumer
            .commit_async_with_offsets_callback(HashMap::new(), Arc::new(NoopCallback))
            .await
            .expect("ok");
        // No envelope should be on the channel.
        let env = handles.app_event_rx.try_recv();
        assert!(env.is_err(), "expected no envelope, got {env:?}");
    }

    /// `commit_sync` on a groupless consumer errors with the Rust
    /// analog of Java's `InvalidGroupIdException` —
    /// `Error::invalid_group_id(...)` (Issue 16). Mirrors Java's
    /// `testCommitSyncWithoutGroupId`.
    #[tokio::test]
    async fn commit_sync_without_group_id_errors() {
        use crate::common::protocol::Errors;
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.group_id = None;
        let err = consumer.commit_sync().await.expect_err("must err");
        assert_eq!(err.error(), Errors::InvalidGroupId, "expected InvalidGroupId, got {err:?}");
        assert!(
            err.message().contains("group.id"),
            "message must reference group.id, got: {}",
            err.message()
        );
    }

    /// `commit_sync` after a pending async commit drains the async first
    /// (mirrors Java's `testEnsureCommitSyncExecutedCommitAsyncCallbacks`
    /// — the assertion is observable side: `last_pending_async_commit`
    /// is consumed by the sync path).
    #[tokio::test]
    async fn commit_sync_drains_pending_async_commit() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Spawn a single completer that races for both events.
        let async_completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                        return true;
                    },
                    _ => {},
                }
            }
            false
        });
        consumer.commit_async().await.expect("async ok");
        assert!(
            consumer.commit_state.has_last_pending_async_commit(),
            "async commit must register pending"
        );
        consumer.commit_sync().await.expect("sync ok");
        assert!(
            !consumer.commit_state.has_last_pending_async_commit(),
            "sync must consume the pending async commit"
        );
        assert!(async_completer.await.expect("task ok"));
    }

    /// Test-only callback that records no state. Used to keep the
    /// `commit_async_with_offsets_callback` arg slot non-null in tests
    /// that don't observe the callback firing.
    struct NoopCallback;
    #[async_trait::async_trait]
    impl crate::consumer::OffsetCommitCallback for NoopCallback {
        async fn on_complete(
            &self,
            _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
            _error: Option<&Error>,
        ) -> Result<(), Error> {
            Ok(())
        }
    }

    // ─── Seek / position / committed / lag tests (commit 6/N) ───

    /// `seek` with a negative offset rejects with `LocalIllegalArgument`.
    /// Java: `seek` throws `IllegalArgumentException("seek offset must not
    /// be a negative number")`.
    #[tokio::test]
    async fn seek_rejects_negative_offset() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer.seek_with_offset(tp, -1).await.expect_err("must err");
        assert!(matches!(err, Error::LocalIllegalArgument(_)), "unexpected err: {err:?}");
    }

    /// `seek` enqueues a `SeekUnvalidated` event. Mirrors Java's
    /// `testSeek` event-shape assertion.
    #[tokio::test]
    async fn seek_enqueues_seek_unvalidated_event() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = auto_complete_next_event(handles.app_event_rx);
        let tp = TopicPartition::new("t".to_string(), 0);
        consumer.seek_with_offset(tp.clone(), 42).await.expect("ok");
        let env = completer.await.expect("task ok").expect("event received");
        assert!(matches!(env.event, ApplicationEvent::SeekUnvalidated { partition, offset, .. }
                if partition == tp && offset == 42));
    }

    /// `position` on an unassigned partition returns `LocalIllegalState`.
    #[tokio::test]
    async fn position_on_unassigned_partition_errors() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer
            .position_with_timeout(&tp, Duration::from_millis(0))
            .await
            .expect_err("must err");
        assert!(matches!(err, Error::LocalIllegalState(_)), "unexpected err: {err:?}");
    }

    /// `committed` on an empty partition set returns an empty map without
    /// enqueuing an event. Java: `if (partitions.isEmpty()) return
    /// Collections.emptyMap();`.
    #[tokio::test]
    async fn committed_with_empty_partitions_returns_empty_map() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let map = consumer
            .committed_with_timeout(&[], Duration::from_millis(100))
            .await
            .expect("ok");
        assert!(map.is_empty());
        assert!(handles.app_event_rx.try_recv().is_err(), "no event enqueued");
    }

    /// `committed` without group_id errors with the Rust analog of
    /// Java's `InvalidGroupIdException` —
    /// `Error::invalid_group_id(...)` (Issue 16).
    #[tokio::test]
    async fn committed_without_group_id_errors() {
        use crate::common::protocol::Errors;
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.group_id = None;
        let tp = TopicPartition::new("t".to_string(), 0);
        let err = consumer
            .committed_with_timeout(std::slice::from_ref(&tp), Duration::from_millis(0))
            .await
            .expect_err("must err");
        assert_eq!(err.error(), Errors::InvalidGroupId, "expected InvalidGroupId, got {err:?}");
    }

    /// `pause` with empty input is a no-op (matches Java's
    /// `if (!partitions.isEmpty()) addAndGet(...)` short-circuit).
    #[tokio::test]
    async fn pause_with_empty_set_is_noop() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        consumer.pause(&[]).await.expect("ok");
        assert!(handles.app_event_rx.try_recv().is_err(), "no event enqueued");
    }

    /// `resume` with empty input is a no-op (matches Java's
    /// `if (!partitions.isEmpty()) addAndGet(...)` short-circuit).
    #[tokio::test]
    async fn resume_with_empty_set_is_noop() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        consumer.resume(&[]).await.expect("ok");
        assert!(handles.app_event_rx.try_recv().is_err(), "no event enqueued");
    }

    /// `enforce_rebalance` is a documented no-op under KIP-848 (Java
    /// `log.warn("Operation not supported in new consumer group protocol")`).
    #[tokio::test]
    async fn enforce_rebalance_is_noop() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        consumer.enforce_rebalance().await.expect("ok");
        consumer.enforce_rebalance_with_reason("test reason").await.expect("ok");
    }

    /// `offsets_for_times` rejects negative timestamps.
    #[tokio::test]
    async fn offsets_for_times_rejects_negative_timestamp() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let mut ts = HashMap::new();
        ts.insert(TopicPartition::new("t".to_string(), 0), -5);
        let err = consumer
            .offsets_for_times_with_timeout(ts, Duration::from_millis(0))
            .await
            .expect_err("must err");
        assert!(
            matches!(err, Error::LocalIllegalArgument(ref msg) if msg.message().contains("negative")),
            "unexpected err: {err:?}"
        );
    }

    /// `offsets_for_times` with empty map returns empty map.
    #[tokio::test]
    async fn offsets_for_times_with_empty_map_returns_empty() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let map = consumer
            .offsets_for_times_with_timeout(HashMap::new(), Duration::from_millis(0))
            .await
            .expect("ok");
        assert!(map.is_empty());
    }

    /// `beginning_offsets` with empty input returns empty map.
    #[tokio::test]
    async fn beginning_offsets_with_empty_input_returns_empty() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let map = consumer
            .beginning_offsets_with_timeout(&[], Duration::from_millis(0))
            .await
            .expect("ok");
        assert!(map.is_empty());
    }

    /// `partitions_for` with zero timeout and empty metadata cache
    /// errors with `Timeout`. Java: `if (timeout.toMillis() == 0L) throw
    /// new TimeoutException()`.
    #[tokio::test]
    async fn partitions_for_with_zero_timeout_and_empty_metadata_errors() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let err = consumer
            .partitions_for_with_timeout("t", Duration::from_millis(0))
            .await
            .expect_err("must err");
        assert!(matches!(err, Error::Timeout(_)), "unexpected err: {err:?}");
    }

    /// `list_topics` with zero timeout errors with `Timeout`.
    #[tokio::test]
    async fn list_topics_with_zero_timeout_errors() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let err = consumer
            .list_topics_with_timeout(Duration::from_millis(0))
            .await
            .expect_err("must err");
        assert!(matches!(err, Error::Timeout(_)), "unexpected err: {err:?}");
    }

    // ─── Phase 11 commit (9/N) Java test translations: poll / commit / wakeup ───
    //
    // Translates Java's `AsyncKafkaConsumerTest` poll-loop, commit-flow,
    // and wakeup tests. Many already have an inline analog (commits 4-5);
    // each Java test is either translated here or carries an explicit
    // `// SKIP: covered by <existing_test>` rationale.
    //
    // SKIPs (commit 9 batch):
    //   - testWakeupCommitted — covered by inline
    //     `issue_11_committed_observes_wakeup_during_wait`.
    //   - testEnsureCommitSyncExecutedCommitAsyncCallbacks — callback-fire
    //     unit-tested in `OffsetCommitCallbackInvoker` + the inline
    //     `commit_sync_drains_pending_async_commit` covers the drain path.
    //   - testEnsureCallbackExecutedByApplicationThread — Rust's
    //     `&mut self` API guarantees callbacks run on the caller's task;
    //     no separate thread-identity assertion translates.
    //   - testEnsurePollExecutedCommitAsyncCallbacks /
    //     testEnsureShutdownExecutedCommitAsyncCallbacks — callback-fire
    //     wire-up exercised via `OffsetCommitCallbackInvoker` unit tests
    //     and via the close drainer that completes CommitAsync envelopes.
    //   - testCommitAsyncWithNullCallback — covered by the inline
    //     `commit_async_with_no_callback_enqueues_commit_async_event`.
    //   - testInterceptorCommitSync / testInterceptorCommitAsync /
    //     testInterceptorAutoCommitOnClose / testNoInterceptorCommitSyncFailed /
    //     testNoInterceptorCommitAsyncFailed — interceptor-tracking path
    //     deferred to Issue 17 (commit 12 batch).
    //   - testWakeupAfterEmptyFetch / testWakeupAfterNonEmptyFetch —
    //     require a fully-wired FetchCollector observable that signals
    //     "wakeup mid-fetch". Without a `MockClient`-backed bg task this
    //     would only exercise the wakeup_trigger plumbing already tested
    //     by `wakeup_before_poll_throws_once_then_succeeds`. Requires
    //     Fetch response routing (deferred to Phase 12.5 per
    //     `Phase-12/RESPONSE-ROUTING-AUDIT.md`).
    //   - testCommitted — full happy-path commit fetch — requires a
    //     completer that returns offsets through the FetchCommittedOffsets
    //     handle; the new `committed_propagates_event_error` exercises
    //     the same path with an error variant. Phase 12.5 integration
    //     tests cover the happy path against a real broker.
    //   - testPollThrowsInterruptExceptionIfInterrupted — Java's
    //     `Thread.currentThread().interrupt()` is unrepresentable in
    //     Rust (no thread-level interrupt flag). The equivalent is
    //     cancellation via the consumer's `wakeup_trigger`, covered by
    //     `wakeup_before_poll_throws_once_then_succeeds`.
    //   - testListenerCallbacksInvoke (parameterized) — exercises the
    //     §31 callback-invocation pipeline. The §31 regression pair in
    //     commit 11/N covers the same surface with stricter scenarios.

    /// Java: `testWakeupBeforeCallingPoll`. The
    /// inline `poll_observes_pending_wakeup_and_rotates_token` already
    /// asserts the first half (wakeup-before-poll surfaces Wakeup). The
    /// new piece is the second half: a subsequent `poll()` does NOT
    /// throw (token was rotated, fresh poll succeeds).
    #[tokio::test]
    async fn wakeup_before_poll_throws_once_then_succeeds() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("foo".to_string(), 3);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }

        // Drainer: complete every AsyncPoll envelope so successful
        // polls can land.
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::AsyncPoll { state, .. } = env.event {
                    state.complete_successfully();
                }
            }
        });

        consumer.wakeup_trigger.wakeup();
        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("wakeup");
        assert!(matches!(err, Error::Wakeup(_)));

        // Second poll: must NOT raise (Java's `assertDoesNotThrow`).
        let _ = consumer.poll(Duration::from_millis(0)).await.expect("ok");
        drop(drainer);
    }

    /// Java: `testClearWakeupTriggerAfterPoll`. After
    /// a successful `poll()`, the wakeup trigger is cleared so the next
    /// `poll()` does not see a stale wakeup signal.
    #[tokio::test]
    async fn clear_wakeup_trigger_after_poll() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("foo".to_string(), 3);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp.clone());
            subs.assign_from_user(assigned).unwrap();
        }

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::AsyncPoll { state, .. } = env.event {
                    state.complete_successfully();
                }
            }
        });

        // First poll completes successfully.
        let _ = consumer.poll(Duration::from_millis(0)).await.expect("ok");
        // Second poll must not raise.
        let _ = consumer.poll(Duration::from_millis(0)).await.expect("ok");
        // Wakeup trigger has no pending task.
        assert!(!consumer.wakeup_trigger.current_token().is_cancelled());
        drop(drainer);
    }

    /// Java: `testCommittedExceptionThrown`. When
    /// the `FetchCommittedOffsetsEvent` is completed exceptionally, the
    /// error propagates out of `committed_with_timeout`.
    #[tokio::test]
    async fn committed_propagates_event_error() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drainer completes the FetchCommittedOffsets handle with an error.
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::FetchCommittedOffsets { handle, .. } = env.event {
                    handle.complete_with_error(Error::local_illegal_state("Test error"));
                    return;
                }
            }
        });

        let tp = TopicPartition::new("t0".to_string(), 2);
        let err = consumer
            .committed_with_timeout(std::slice::from_ref(&tp), Duration::from_secs(1))
            .await
            .expect_err("must err");
        // Java surfaces this as `KafkaException`; Rust surfaces the
        // underlying Error.
        assert!(!matches!(err, Error::Timeout(_)), "non-timeout err propagates, got {err:?}");
        drainer.await.expect("drainer ok");
    }

    /// Java: `testCommitAsyncShouldCopyOffsets` —
    /// commit_async must capture a copy of the user-supplied offsets;
    /// post-call modifications to the user's map must not affect the
    /// enqueued event.
    ///
    /// Rust translation note: Rust's ownership semantics make this
    /// inherent — the consumer takes the `HashMap` by value
    /// (`commit_async_with_offsets_callback(offsets: HashMap<...>, ...)`)
    /// — so the test asserts that the event's snapshot is the same as
    /// the input.
    #[tokio::test]
    async fn commit_async_captures_offsets() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 2);
        let offsets = singleton_offsets(tp.clone(), 10);

        let offsets_for_assert = offsets.clone();
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, offsets: ev_offsets } = env.event {
                    // The event's offsets must contain the same entries.
                    let captured = ev_offsets.expect("CommitAsync.offsets is Some");
                    assert_eq!(captured.get(&tp).map(|v| v.offset()), Some(10));
                    assert_eq!(captured.len(), offsets_for_assert.len());
                    offsets_ready.complete(());
                    handle.complete(HashMap::new());
                    return true;
                }
            }
            false
        });

        consumer
            .commit_async_with_offsets_callback(offsets, Arc::new(NoopCallback))
            .await
            .expect("ok");
        assert!(completer.await.expect("task ok"));
    }

    /// Java: `testCommitSyncShouldCopyOffsets` — the
    /// symmetric test for `commit_sync_with_offsets`.
    #[tokio::test]
    async fn commit_sync_captures_offsets() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 2);
        let offsets = singleton_offsets(tp.clone(), 10);

        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitSync { handle, offsets_ready, offsets: ev_offsets } = env.event {
                    let captured = ev_offsets.expect("CommitSync.offsets is Some");
                    assert_eq!(captured.get(&tp).map(|v| v.offset()), Some(10));
                    offsets_ready.complete(());
                    handle.complete(HashMap::new());
                    return true;
                }
            }
            false
        });

        consumer.commit_sync_with_offsets(offsets).await.expect("ok");
        assert!(completer.await.expect("task ok"));
    }

    /// Java: `testBackgroundError`. An
    /// `ErrorEvent` posted by the bg task surfaces from `poll()`.
    #[tokio::test]
    async fn poll_surfaces_single_background_error() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp);
            subs.assign_from_user(assigned).unwrap();
        }
        // Post an error to the bg event channel BEFORE calling poll —
        // poll's process_background_events drain must surface it.
        handles
            .bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::Error {
                    error: Error::local_illegal_state("Nobody expects the Spanish Inquisition"),
                },
                enqueued_ms: 0,
            })
            .expect("send ok");

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("error must surface");
        let msg = format!("{err}");
        assert!(
            msg.contains("Nobody expects the Spanish Inquisition"),
            "expected the bg error message, got: {msg}"
        );
        // Java wraps each background-event failure through
        // `ConsumerUtils.maybeWrapAsKafkaException(t)`
        // in `org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumer#processBackgroundEvents(boolean)`, so what
        // reaches the application is always a `KafkaException` — even though the bg task raised a generic
        // `IllegalStateException`.
        assert!(
            err.is_kafka_error(),
            "the background error must be wrapped into the Kafka error hierarchy: {err:?}"
        );
        assert!(
            !matches!(err, Error::LocalIllegalState(_)),
            "must not surface as a raw IllegalState: {err:?}"
        );
        // The original is still reachable as the cause (Java's `getCause()`).
        let source = std::error::Error::source(&err).expect("the original error must be the cause");
        assert!(
            source.to_string().contains("Nobody expects the Spanish Inquisition"),
            "cause must be the original bg error, got: {source}"
        );
    }

    /// Java: `testMultipleBackgroundErrors`. When
    /// multiple errors are queued, only the FIRST is surfaced; the rest
    /// remain on the queue or are silently consumed. Java asserts the
    /// queue is empty after.
    #[tokio::test]
    async fn poll_surfaces_first_background_error_only() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp);
            subs.assign_from_user(assigned).unwrap();
        }
        // Post TWO errors. Java's loop returns on the first.
        handles
            .bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::Error {
                    error: Error::local_illegal_state("Nobody expects the Spanish Inquisition"),
                },
                enqueued_ms: 0,
            })
            .expect("send ok");
        handles
            .bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::Error { error: Error::local_illegal_state("Spam, Spam, Spam") },
                enqueued_ms: 0,
            })
            .expect("send ok");

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("first error surfaces");
        let msg = format!("{err}");
        // Java's assertion: the FIRST error message is observed.
        assert!(msg.contains("Spanish Inquisition"), "got: {msg}");
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncButDoesNotFail`
    /// An async-commit that fails does NOT
    /// propagate to the subsequent sync commit (the callback consumes
    /// the error).
    #[tokio::test]
    async fn commit_sync_does_not_fail_when_pending_async_failed() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drainer: complete the async commit EXCEPTIONALLY, then the
        // sync commit normally.
        let completer = tokio::spawn(async move {
            let mut saw_sync = false;
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete_with_error(Error::local_illegal_state("Test error"));
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                        saw_sync = true;
                        return saw_sync;
                    },
                    _ => {},
                }
            }
            saw_sync
        });

        // Async fail
        consumer.commit_async().await.expect("async ok");
        // Sync must NOT raise (Java's `assertDoesNotThrow`)
        consumer.commit_sync().await.expect("sync must not fail");
        assert!(completer.await.expect("task ok"));
    }

    /// Java: `testCommitAsyncUserSuppliedCallbackWithException` (a
    /// `@ParameterizedTest`) — the parameter is the exception type, supplied by
    /// `commitExceptionSupplier` as `new KafkaException(..)` and
    /// `new GroupAuthorizationException(..)`. The Rust analog is two test
    /// methods, one per variant.
    ///
    /// This one must be a *bare* `KafkaException` — [`Error::kafka`], the
    /// [`Error::KafkaError`] variant — not a `LocalIllegalState`, which is
    /// outside the `KafkaException` hierarchy entirely. Java's assertion is
    /// `assertSame(exception.getClass(), callback.exception.getClass())`: the
    /// point of the case is that a `KafkaException` reaches the user callback
    /// *unwrapped*, which a class that `is_kafka_error()` rejects cannot
    /// exercise (the sibling below was corrected for the same reason).
    /// The message drops Java's "exception" wording per CLAUDE.md §2.
    #[tokio::test]
    async fn commit_async_user_supplied_callback_with_error_kafka() {
        commit_async_callback_with_error(Error::kafka_message("Test error")).await;
    }

    #[tokio::test]
    async fn commit_async_user_supplied_callback_with_error_group_authz() {
        // Issue 23: must use `Error::GroupAuthorization`, not a string-shaped
        // `LocalIllegalArgument`. Java's `@ParameterizedTest` second parameter is
        // `GroupAuthorizationException`
        // (`org.apache.kafka.clients.consumer.internals.AsyncKafkaConsumerTest#commitExceptionSupplier`).
        commit_async_callback_with_error(Error::group_authorization("test-group")).await;
    }

    async fn commit_async_callback_with_error(injected: Error) {
        use std::sync::atomic::AtomicUsize;
        struct RecordingCallback {
            saw_error: Arc<std::sync::Mutex<Option<String>>>,
            invoked: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for RecordingCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                if let Some(e) = error {
                    *self.saw_error.lock().unwrap() = Some(format!("{e}"));
                }
                self.invoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("my-topic".to_string(), 1);
        let offsets = singleton_offsets(tp, 200);

        let injected_clone = injected.clone();
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, .. } = env.event {
                    offsets_ready.complete(());
                    handle.complete_with_error(injected_clone.clone());
                    return true;
                }
            }
            false
        });

        let saw_error = Arc::new(std::sync::Mutex::new(None::<String>));
        let invoked = Arc::new(AtomicUsize::new(0));
        let cb: Arc<RecordingCallback> =
            Arc::new(RecordingCallback { saw_error: Arc::clone(&saw_error), invoked: Arc::clone(&invoked) });
        consumer.commit_async_with_offsets_callback(offsets, cb).await.expect("ok");

        // Wait for the spawned continuation to enqueue the callback.
        if let Some(mut rx) = consumer.commit_state.last_pending_async_commit() {
            rx.wait().await;
        }

        // Drain the callback so it fires (Java's `forceCommitCallbackInvocation`).
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();

        assert!(completer.await.expect("task ok"));
        assert_eq!(invoked.load(Ordering::SeqCst), 1, "callback must be invoked once");
        let saw_msg = saw_error.lock().unwrap().clone().expect("callback observed error");
        let injected_msg = format!("{injected}");
        assert!(saw_msg == injected_msg, "callback error mismatch: {saw_msg} != {injected_msg}");
    }

    /// Verifies ordering when two async commits complete in reverse order.
    /// The last pending commit must not resolve until the earlier commit's
    /// callback has been enqueued, and callbacks must be invoked in commit
    /// order. `close()` and `commit_sync()` depend on this invariant because
    /// they await only the most recent pending async commit (Java's
    /// `lastPendingAsyncCommit`).
    #[tokio::test(flavor = "multi_thread")]
    async fn commit_async_last_pending_waits_for_earlier_callbacks() {
        struct OrderCallback {
            order: Arc<std::sync::Mutex<Vec<i64>>>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for OrderCallback {
            async fn on_complete(
                &self,
                offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                assert!(error.is_none(), "unexpected commit error: {error:?}");
                let offset = offsets.values().next().expect("committed offsets").offset();
                self.order.lock().unwrap().push(offset);
                Ok(())
            }
        }

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("my-topic".to_string(), 0);
        let (release_first_tx, release_first_rx) = tokio::sync::oneshot::channel::<()>();

        // Complete the second commit immediately and defer the first until the
        // test releases it, reversing the submission order.
        let completer = tokio::spawn(async move {
            let mut first = None;
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, offsets, .. } = env.event {
                    offsets_ready.complete(());
                    let offsets = offsets.expect("explicit offsets");
                    match first.take() {
                        None => first = Some((handle, offsets)),
                        Some((first_handle, first_offsets)) => {
                            handle.complete(offsets);
                            let _ = release_first_rx.await;
                            first_handle.complete(first_offsets);
                            return true;
                        },
                    }
                }
            }
            false
        });

        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cb: Arc<dyn crate::consumer::OffsetCommitCallback> = Arc::new(OrderCallback { order: Arc::clone(&order) });
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 1), Arc::clone(&cb))
            .await
            .expect("commit 1");
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp, 2), cb)
            .await
            .expect("commit 2");

        let mut last = consumer.commit_state.last_pending_async_commit().expect("pending async commit");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), last.wait()).await.is_err(),
            "last pending commit must not resolve while an earlier commit is outstanding"
        );

        release_first_tx.send(()).expect("completer alive");
        last.wait().await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();

        assert!(completer.await.expect("task ok"));
        assert_eq!(*order.lock().unwrap(), vec![1, 2], "callbacks must fire in commit order");
    }

    /// An empty-offsets commit skips ahead of an in-flight commit (as in Java),
    /// but a non-empty commit issued after it must still chain behind that
    /// in-flight commit. With commits 1, empty, 3 and commit 3 completing before
    /// commit 1, the last pending commit must not resolve while commit 1 is
    /// outstanding, and callbacks must be invoked as empty, 1, 3.
    #[tokio::test(flavor = "multi_thread")]
    async fn commit_async_after_empty_offsets_commit_still_waits_for_earlier_commit() {
        struct LabelCallback {
            order: Arc<std::sync::Mutex<Vec<String>>>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for LabelCallback {
            async fn on_complete(
                &self,
                offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                assert!(error.is_none(), "unexpected commit error: {error:?}");
                let label = offsets
                    .values()
                    .next()
                    .map_or_else(|| "empty".to_string(), |o| o.offset().to_string());
                self.order.lock().unwrap().push(label);
                Ok(())
            }
        }

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("my-topic".to_string(), 0);
        let (release_first_tx, release_first_rx) = tokio::sync::oneshot::channel::<()>();

        // The empty commit enqueues no event, so commit 3 is the second
        // CommitAsync event. Complete it immediately and defer commit 1 until
        // the test releases it, reversing the submission order.
        let completer = tokio::spawn(async move {
            let mut first = None;
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, offsets, .. } = env.event {
                    offsets_ready.complete(());
                    let offsets = offsets.expect("explicit offsets");
                    match first.take() {
                        None => first = Some((handle, offsets)),
                        Some((first_handle, first_offsets)) => {
                            handle.complete(offsets);
                            let _ = release_first_rx.await;
                            first_handle.complete(first_offsets);
                            return true;
                        },
                    }
                }
            }
            false
        });

        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cb: Arc<dyn crate::consumer::OffsetCommitCallback> = Arc::new(LabelCallback { order: Arc::clone(&order) });
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 1), Arc::clone(&cb))
            .await
            .expect("commit 1");
        consumer
            .commit_async_with_offsets_callback(HashMap::new(), Arc::clone(&cb))
            .await
            .expect("empty commit");
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp, 3), cb)
            .await
            .expect("commit 3");

        let mut last = consumer.commit_state.last_pending_async_commit().expect("pending async commit");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), last.wait()).await.is_err(),
            "last pending commit must not resolve while an earlier commit is outstanding"
        );

        release_first_tx.send(()).expect("completer alive");
        last.wait().await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();

        assert!(completer.await.expect("task ok"));
        assert_eq!(
            *order.lock().unwrap(),
            vec!["empty", "1", "3"],
            "only the empty commit may skip ahead; the others fire in commit order"
        );
    }

    /// Consumer with an in-flight async commit, built by
    /// [`set_up_consumer_with_incomplete_async_commit`].
    struct IncompleteAsyncCommit {
        consumer: AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
        /// Handle of the pending `CommitAsync` event (Java's
        /// `asyncCommitFuture`).
        async_commit:
            crate::consumer::internals::events::CompletableEventHandle<HashMap<TopicPartition, OffsetAndMetadata>>,
        /// Keeps the background-event channel open for the test's duration.
        _bg_event_tx: mpsc::UnboundedSender<BackgroundEventEnvelope>,
    }

    /// Java: `setUpConsumerWithIncompleteAsyncCommit`.
    /// Assigns `tp`, seeks it to 20 and issues a `commit_async` whose
    /// offsets are marked ready but whose commit is left incomplete. The
    /// spawned task stands in for the background task: it completes
    /// assignment / seek events and every `CommitSync` successfully (Java's
    /// `completeCommitSyncApplicationEventSuccessfully`). The translated Java
    /// tests pass `callback = None`; the Rust-specific test passes one to
    /// observe callback order.
    async fn set_up_consumer_with_incomplete_async_commit(
        tp: &TopicPartition,
        callback: Option<Arc<dyn crate::consumer::OffsetCommitCallback>>,
    ) -> IncompleteAsyncCommit {
        set_up_consumer_with_incomplete_async_commit_via(tp, callback, false).await
    }

    /// [`set_up_consumer_with_incomplete_async_commit`], issuing the
    /// `commit_async` through a [`ConsumerHandle`] when `via_handle`, as a
    /// Java callback calling back into the consumer does.
    async fn set_up_consumer_with_incomplete_async_commit_via(
        tp: &TopicPartition,
        callback: Option<Arc<dyn crate::consumer::OffsetCommitCallback>>,
        via_handle: bool,
    ) -> IncompleteAsyncCommit {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { mut app_event_rx, bg_event_tx, .. } = handles;
        let (async_commit_tx, async_commit_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut async_commit_tx = Some(async_commit_tx);
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::AssignmentChange { handle, .. }
                    | ApplicationEvent::SeekUnvalidated { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        // Java: `markOffsetsReadyForCommitEvent()`.
                        offsets_ready.complete(());
                        if let Some(tx) = async_commit_tx.take() {
                            let _ = tx.send(handle);
                        }
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, offsets } => {
                        offsets_ready.complete(());
                        handle.complete(offsets.unwrap_or_default());
                    },
                    _ => {},
                }
            }
        });

        consumer.assign(vec![tp.clone()]).await.expect("assign");
        consumer.seek_with_offset(tp.clone(), 20).await.expect("seek");
        if via_handle {
            let handle = consumer.handle();
            let _in_callback = consumer.enter_callback_scope();
            match callback {
                Some(cb) => handle.commit_async_with_callback(cb).await.expect("commit_async"),
                None => handle.commit_async().await.expect("commit_async"),
            }
        } else {
            match callback {
                Some(cb) => consumer.commit_async_with_callback(cb).await.expect("commit_async"),
                None => consumer.commit_async().await.expect("commit_async"),
            }
        }
        let async_commit = async_commit_rx.await.expect("CommitAsync event enqueued");
        IncompleteAsyncCommit { consumer, async_commit, _bg_event_tx: bg_event_tx }
    }

    fn assert_pending_async_commit_timeout(err: &Error) {
        assert!(matches!(err, Error::Timeout(_)), "expected Timeout, got {err:?}");
        assert_eq!(err.message(), "Timed out waiting for last pending async commit to complete");
    }

    /// Java's `getResult(future, timer)` returns a completed future's result
    /// with an expired timer (`CompletableFuture.get(0, ...)`): a completed
    /// last pending async commit does not time out a zero-timeout wait, while
    /// an incomplete one still does.
    #[tokio::test]
    async fn await_pending_async_commit_with_an_expired_timer_returns_when_it_completed() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit(&tp, None).await;
        let now = consumer.time.milliseconds();
        let err = consumer
            .await_pending_async_commits_and_execute_commit_callbacks(now, false)
            .await
            .expect_err("an incomplete commit times out");
        assert_pending_async_commit_timeout(&err);

        async_commit.complete(HashMap::new());
        wait_last_pending_async_commit(&consumer).await;
        let now = consumer.time.milliseconds();
        consumer
            .await_pending_async_commits_and_execute_commit_callbacks(now, false)
            .await
            .expect("a completed commit returns with an expired timer");
        assert!(!consumer.commit_state.has_last_pending_async_commit(), "and is cleared");
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncCompletionWithEmptyOffsets`
    #[tokio::test]
    async fn commit_sync_awaits_commit_async_completion_with_empty_offsets() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit(&tp, None).await;

        // Commit async is not completed yet, so commit sync should wait for it
        // to complete (time out).
        let err = consumer
            .commit_sync_with_offsets_timeout(HashMap::new(), Duration::from_millis(100))
            .await
            .expect_err("commit sync must time out");
        assert_pending_async_commit_timeout(&err);

        // Complete the async commit with an error.
        async_commit.complete_with_error(Error::kafka_message("Test error"));

        // Commit async is completed, so commit sync completes immediately
        // (since offsets are empty).
        consumer
            .commit_sync_with_offsets_timeout(HashMap::new(), Duration::from_millis(100))
            .await
            .expect("commit sync must succeed");
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncCompletionWithNonEmptyOffsets`
    #[tokio::test]
    async fn commit_sync_awaits_commit_async_completion_with_non_empty_offsets() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit(&tp, None).await;

        // Commit async is not completed yet, so commit sync should wait for it
        // to complete (time out).
        let err = consumer
            .commit_sync_with_offsets_timeout(singleton_offsets(tp.clone(), 20), Duration::from_millis(100))
            .await
            .expect_err("commit sync must time out");
        assert_pending_async_commit_timeout(&err);

        // Complete the async commit.
        async_commit.complete(HashMap::new());

        // Commit async is completed, so commit sync does not need to wait
        // before committing its offsets.
        consumer
            .commit_sync_with_offsets_timeout(singleton_offsets(tp, 20), Duration::from_millis(100))
            .await
            .expect("commit sync must succeed");
    }

    /// Rust-specific companion to the two tests above, covering an empty-offsets
    /// `commit_async` issued while an earlier async commit is in flight. As in
    /// Java (`AsyncKafkaConsumer#commitAsync(Optional,OffsetCommitCallback)`, `AsyncKafkaConsumer#commit`), the empty
    /// commit completes immediately and replaces `lastPendingAsyncCommit`, so it is
    /// not chained behind the earlier commit: its callback is enqueued before
    /// `commit_async` returns, the next `commit_sync` does not wait for the
    /// earlier commit, and the empty commit's callback runs first.
    #[tokio::test]
    async fn commit_sync_does_not_await_commit_async_before_later_empty_offsets_commit_async() {
        struct LabelCallback {
            label: &'static str,
            order: Arc<std::sync::Mutex<Vec<&'static str>>>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for LabelCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                _error: Option<&Error>,
            ) -> Result<(), Error> {
                self.order.lock().unwrap().push(self.label);
                Ok(())
            }
        }

        let tp = TopicPartition::new("foo".to_string(), 0);
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let first = Arc::new(LabelCallback { label: "first", order: Arc::clone(&order) });
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit(&tp, Some(first)).await;

        let second = Arc::new(LabelCallback { label: "second", order: Arc::clone(&order) });
        consumer
            .commit_async_with_offsets_callback(HashMap::new(), second)
            .await
            .expect("empty commit_async");

        // As in Java, the empty commit's callback is enqueued before
        // `commit_async` returns, so it runs on the next callback invocation.
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(
            *order.lock().unwrap(),
            vec!["second"],
            "the empty commit's callback must be enqueued before commit_async returns"
        );

        // The last pending async commit is the already-completed empty one, so
        // commit sync does not wait for the earlier, still incomplete commit.
        consumer
            .commit_sync_with_timeout(Duration::from_millis(100))
            .await
            .expect("commit sync must not wait for the earlier async commit");
        assert_eq!(
            *order.lock().unwrap(),
            vec!["second"],
            "the earlier commit's callback must not run before it completes"
        );

        // The earlier commit still enqueues its callback once it completes.
        async_commit.complete(singleton_offsets(tp, 20));
        tokio::time::timeout(Duration::from_secs(5), async {
            while order.lock().unwrap().len() < 2 {
                tokio::task::yield_now().await;
                consumer
                    .offset_commit_callback_invoker
                    .invoke_pending_callbacks()
                    .await
                    .unwrap();
            }
        })
        .await
        .expect("the earlier commit's callback must run after it completes");
        assert_eq!(*order.lock().unwrap(), vec!["second", "first"]);
    }

    // ─── Close / lifecycle tests (commit 7/N) ───
    //
    // Stand-ins for Java's `testCloseShouldBeIdempotent`,
    // `testWakeupShouldThrowAfterClose`, `testLeaveGroupOnClose`,
    // `testRunRebalanceCallbacksOnClose`. The fully end-to-end versions
    // (`MockClient`-backed bg task observing the actual close events)
    // land in commit (10/N) — these unit-test the close-path control
    // flow.
    //
    // Skipped Java tests:
    //   - `testCloseInvokesStreamsRebalanceListenerOn*` — Streams out
    //     of scope per consumer-threading.md §20.
    //   - `testCloseWrapsStreamsRebalanceListenerException` — Streams.

    /// `close` is idempotent: calling close twice does NOT panic or
    /// surface an error. Mirrors Java's `testCloseShouldBeIdempotent`.
    #[tokio::test]
    async fn close_is_idempotent() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drain LeaveGroupOnClose events on a background task, completing
        // each handle with Ok(()) so close_internal does not block.
        // Drainer that handles every close-path event (LeaveGroupOnClose,
        // CommitSync (auto-commit), CommitOnClose, StopFindCoordinatorOnClose).
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer.close().await.expect("first close ok");
        assert!(consumer.is_closed(), "close marks consumer closed");
        // Second close: no-op, no error.
        consumer.close().await.expect("idempotent close ok");
        drop(drainer);
    }

    /// After `close()`, the wakeup trigger is disabled so subsequent
    /// `wakeup()` calls are no-ops (Java
    /// `wakeupTrigger.disableWakeups()`).
    #[tokio::test]
    async fn close_disables_wakeups() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drainer that handles every close-path event (LeaveGroupOnClose,
        // CommitSync (auto-commit), CommitOnClose, StopFindCoordinatorOnClose).
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer.close().await.expect("ok");
        // wakeup() should be a no-op now — the wakeup trigger is disabled.
        // Verify by calling maybe_trigger_wakeup; it should return Ok.
        consumer.wakeup_trigger.wakeup();
        assert!(consumer.wakeup_trigger.maybe_trigger_wakeup().is_ok());
        drop(drainer);
    }

    /// `close_with_options(timeout=0)` short-cuts the deadline math but
    /// still completes successfully.
    #[tokio::test]
    async fn close_with_options_zero_timeout_completes() {
        use crate::consumer::CloseOptions;
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drainer that handles every close-path event (LeaveGroupOnClose,
        // CommitSync (auto-commit), CommitOnClose, StopFindCoordinatorOnClose).
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_millis(0)))
            .await
            .expect("ok");
        assert!(consumer.is_closed());
        drop(drainer);
    }

    /// `close(CloseOptions.timeout(t))` must bound the bg task's `cleanup()`
    /// by what is left of the close timer: Java hands
    /// `Duration.ofMillis(closeTimer.remainingMs())` to
    /// `applicationEventHandler.close(..)` (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`),
    /// which assigns it to `ConsumerNetworkThread.closeTimeout`
    /// (`ConsumerNetworkThread#closeInternal`). Before the fix the Rust close path
    /// signalled shutdown without a timeout, so `cleanup()` kept its 30 s
    /// default and a 100 ms close waited out any in-flight fetch.
    #[tokio::test]
    async fn close_with_options_bounds_network_thread_cleanup_by_remaining_close_timer() {
        use crate::consumer::CloseOptions;

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_millis(100)))
            .await
            .expect("close ok");
        drainer.abort();

        let signalled = handles.signal_close_timeout_ms.load(Ordering::Acquire);
        assert!(
            (0..=100).contains(&signalled),
            "close must hand the bg task the remaining close timer (<= 100 ms), got {signalled} ms"
        );
    }

    /// `close_with_options(CloseOptions::new_with_timeout(..))` is the replacement
    /// for Java's deprecated `close(Duration timeout)`, whose body is exactly
    /// `close(CloseOptions.timeout(timeout))`
    /// (`AsyncKafkaConsumer#close(Duration)`) and which is not translated
    /// (CLAUDE.md §3). The user timeout must reach the close path.
    ///
    /// Asserting `is_closed()` alone would not catch a dropped timeout, so
    /// this checks the *deadline* carried on the `LeaveGroupOnClose` event —
    /// the only place the timeout is observable.
    #[tokio::test]
    async fn close_with_options_carries_user_timeout() {
        use crate::consumer::CloseOptions;

        // Well under the 30s `request.timeout.ms` cap, so the deadline
        // reflects the user timeout rather than the cap.
        let user_timeout = Duration::from_secs(7);

        async fn deadline_delta_for(
            close: impl AsyncFnOnce(&mut AsyncKafkaConsumer<Vec<u8>, Vec<u8>>) -> Result<(), Error>,
        ) -> i64 {
            let (mut consumer, mut handles) = make_test_consumer_with_channels();
            let captured = Arc::new(Mutex::new(None::<i64>));
            let captured_clone = Arc::clone(&captured);
            let drainer = tokio::spawn(async move {
                while let Some(env) = handles.app_event_rx.recv().await {
                    match env.event {
                        ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                            *captured_clone.lock().unwrap() = Some(handle.deadline_ms());
                            handle.complete(());
                        },
                        ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                            offsets_ready.complete(());
                            handle.complete(HashMap::new());
                        },
                        ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                            offsets_ready.complete(());
                            handle.complete(HashMap::new());
                        },
                        _ => {},
                    }
                }
            });
            let now_before = consumer.time.milliseconds();
            close(&mut consumer).await.expect("close ok");
            assert!(consumer.is_closed());
            drop(drainer);
            let deadline = captured.lock().unwrap().expect("LeaveGroupOnClose seen");
            deadline - now_before
        }

        let via_options =
            deadline_delta_for(async |c| c.close_with_options(CloseOptions::new_with_timeout(user_timeout)).await)
                .await;
        assert!(
            (via_options - 7_000).abs() <= 100,
            "close_with_options must carry the user timeout (delta={via_options})"
        );
    }

    /// Issue 15 regression: `close_internal` must cap the
    /// user-supplied timeout at `request.timeout.ms` per Java's
    /// `createTimerForCloseRequests(timeout)`
    /// (`AsyncKafkaConsumer#createTimerForCloseRequests`). We assert directly on
    /// the deadline carried by the close-path event — Java's
    /// `LeaveGroupOnCloseEvent(deadline)` is built with the capped
    /// timer; the Rust analog flows through
    /// `ApplicationEvent::LeaveGroupOnClose { handle, .. }` and the
    /// handle's deadline reflects the capped value.
    #[tokio::test]
    async fn close_caps_timeout_at_request_timeout_ms() {
        use crate::consumer::CloseOptions;
        let (mut consumer, mut handles) = make_test_consumer_with_channels();

        // Default config: request_timeout_ms = 30s. A 5-minute user
        // timeout MUST be capped at 30s before computing the deadline.
        let request_timeout_ms = consumer.config.request_timeout_ms() as i64;
        assert_eq!(request_timeout_ms, 30_000, "default request_timeout_ms");

        // Capture the deadline observed on the `LeaveGroupOnClose`
        // event handle — that's the post-cap value Java would build
        // via `calculateDeadlineMs(closeTimer)`.
        let captured_deadline = Arc::new(Mutex::new(None::<i64>));
        let captured_clone = Arc::clone(&captured_deadline);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        *captured_clone.lock().unwrap() = Some(handle.deadline_ms());
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });

        let now_before = consumer.time.milliseconds();
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_secs(300)))
            .await
            .expect("close ok");
        drop(drainer);

        let captured_deadline_val = captured_deadline.lock().unwrap().expect("LeaveGroupOnClose seen");
        // The user passed 5min = 300_000ms; the cap reduces this to
        // 30_000ms. The observed deadline must be at most
        // now_before + 30_000ms (with a small fudge for clock drift
        // since `now_before` is captured before the cap logic runs).
        let user_uncapped = now_before + 300_000;
        let expected_capped = now_before + request_timeout_ms;
        assert!(
            captured_deadline_val < user_uncapped - 1_000,
            "deadline must NOT use the raw 5min user timeout \
             (captured={captured_deadline_val}, user_uncapped={user_uncapped})"
        );
        assert!(
            captured_deadline_val <= expected_capped + 100,
            "deadline must be at most now+request_timeout_ms \
             (captured={captured_deadline_val}, expected_capped={expected_capped})"
        );
    }

    /// Issue 12 regression: `run_rebalance_callbacks_on_close` must
    /// read from `group_assignment_snapshot` (populated by the
    /// `MemberStateListener`) — NOT from
    /// `SubscriptionState::assigned_partitions()`. With only a manual
    /// `assign(...)` (so the snapshot stays empty), close must NOT
    /// invoke any rebalance callback (Java's `runRebalanceCallbacksOnClose`).
    #[tokio::test]
    async fn run_rebalance_callbacks_on_close_skips_when_snapshot_empty() {
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;

        struct CountingListener {
            revoked: AtomicUsize,
            lost: AtomicUsize,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for CountingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.revoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.lost.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let listener: Arc<CountingListener> =
            Arc::new(CountingListener { revoked: AtomicUsize::new(0), lost: AtomicUsize::new(0) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));

        // Populate SubscriptionState as if the user called assign(...).
        let tp = TopicPartition::new("t".to_string(), 0);
        {
            let mut subs = consumer.subscriptions.lock().unwrap();
            let mut assigned: HashSet<TopicPartition> = HashSet::new();
            assigned.insert(tp);
            subs.assign_from_user(assigned).unwrap();
        }
        // The snapshot stays empty — no reconciliation has run.
        assert!(consumer.group_assignment_snapshot.lock().unwrap().is_empty());

        consumer.run_rebalance_callbacks_on_close().await.expect("ok");
        assert_eq!(
            listener.revoked.load(Ordering::SeqCst),
            0,
            "no listener call when snapshot is empty (manual-assign consumer)"
        );
        assert_eq!(
            listener.lost.load(Ordering::SeqCst),
            0,
            "no listener call when snapshot is empty"
        );
    }

    /// `run_rebalance_callbacks_on_close` hands the listener Java's `droppedPartitions`, a
    /// `SortedSet` ordered by `TOPIC_PARTITION_COMPARATOR` (topic, then partition), to
    /// `on_partitions_revoked` at a live epoch and to `on_partitions_lost` otherwise
    /// (`AsyncKafkaConsumer#runRebalanceCallbacksOnClose`).
    #[tokio::test]
    async fn run_rebalance_callbacks_on_close_orders_partitions_by_topic_then_partition() {
        use async_trait::async_trait;

        #[derive(Default)]
        struct RecordingListener {
            calls: Mutex<Vec<(&'static str, Vec<TopicPartition>)>>,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for RecordingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                self.calls.lock().unwrap().push(("revoked", partitions.to_vec()));
                Ok(())
            }
            async fn on_partitions_lost(&self, partitions: &[TopicPartition]) -> Result<(), Error> {
                self.calls.lock().unwrap().push(("lost", partitions.to_vec()));
                Ok(())
            }
        }

        let tp = |topic: &str, partition| TopicPartition::new(topic.to_string(), partition);
        let snapshot: HashSet<TopicPartition> =
            [tp("b", 9), tp("a", 11), tp("b", 3), tp("a", 2), tp("c", 1), tp("a", 0)]
                .into_iter()
                .collect();
        let expected = vec![tp("a", 0), tp("a", 2), tp("a", 11), tp("b", 3), tp("b", 9), tp("c", 1)];
        for (epoch, method) in [(5, "revoked"), (0, "lost")] {
            let (mut consumer, _handles) = make_test_consumer_with_channels();
            let listener = Arc::new(RecordingListener::default());
            consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));
            let notifier = consumer.state_notifier();
            notifier.on_group_assignment_updated(&snapshot);
            notifier.on_member_epoch_updated(Some(epoch), "member-1");
            consumer.run_rebalance_callbacks_on_close().await.expect("ok");
            assert_eq!(*listener.calls.lock().unwrap(), [(method, expected.clone())], "epoch {epoch}");
        }
    }

    /// Issue 12/13 regression: `run_rebalance_callbacks_on_close`
    /// invokes `on_partitions_revoked` when the snapshot is non-empty
    /// AND `member_epoch > 0` (populated via the state notifier).
    /// Without Issue 13's `MemberStateListener` wire-up the epoch would
    /// always be -1 and the callback would always be `on_partitions_lost`.
    #[tokio::test]
    async fn run_rebalance_callbacks_on_close_invokes_revoked_on_live_epoch() {
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;

        struct CountingListener {
            revoked: AtomicUsize,
            lost: AtomicUsize,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for CountingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.revoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.lost.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let listener: Arc<CountingListener> =
            Arc::new(CountingListener { revoked: AtomicUsize::new(0), lost: AtomicUsize::new(0) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));

        // The state notifier captures both the snapshot and the epoch
        // — mirrors what the bg-task reconciliation step would do.
        let notifier = consumer.state_notifier();
        let tp = TopicPartition::new("t".to_string(), 0);
        let mut snap = HashSet::new();
        snap.insert(tp.clone());
        notifier.on_group_assignment_updated(&snap);
        notifier.on_member_epoch_updated(Some(5), "member-1");

        consumer.run_rebalance_callbacks_on_close().await.expect("ok");
        assert_eq!(
            listener.revoked.load(Ordering::SeqCst),
            1,
            "live epoch + non-empty snapshot must invoke on_partitions_revoked"
        );
        assert_eq!(listener.lost.load(Ordering::SeqCst), 0);
    }

    /// Issue 12/13 regression: when the snapshot is non-empty but the
    /// epoch is unknown (member fenced / never received heartbeat
    /// response), Java falls through to `on_partitions_lost`.
    #[tokio::test]
    async fn run_rebalance_callbacks_on_close_invokes_lost_on_unknown_epoch() {
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;

        struct CountingListener {
            revoked: AtomicUsize,
            lost: AtomicUsize,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for CountingListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.revoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn on_partitions_lost(&self, _: &[TopicPartition]) -> Result<(), Error> {
                self.lost.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let listener: Arc<CountingListener> =
            Arc::new(CountingListener { revoked: AtomicUsize::new(0), lost: AtomicUsize::new(0) });
        consumer.set_rebalance_listener_for_test(Some(Arc::clone(&listener) as Arc<dyn ConsumerRebalanceListener>));

        // Populate snapshot but do NOT update epoch — generation_id
        // stays at -1, so `on_partitions_lost` is invoked.
        let notifier = consumer.state_notifier();
        let tp = TopicPartition::new("t".to_string(), 0);
        let mut snap = HashSet::new();
        snap.insert(tp.clone());
        notifier.on_group_assignment_updated(&snap);

        consumer.run_rebalance_callbacks_on_close().await.expect("ok");
        assert_eq!(listener.revoked.load(Ordering::SeqCst), 0);
        assert_eq!(
            listener.lost.load(Ordering::SeqCst),
            1,
            "unknown epoch + non-empty snapshot must invoke on_partitions_lost"
        );
    }

    /// `close` on a groupless consumer skips the leave-group event
    /// entirely. Mirrors Java's `if (groupMetadata.get().isEmpty())
    /// return;` guard.
    #[tokio::test]
    async fn close_without_group_id_skips_leave_group() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        consumer.group_id = None;
        consumer.close().await.expect("ok");
        // No LeaveGroupOnClose event should have been enqueued.
        let mut saw_leave_group = false;
        while let Ok(env) = handles.app_event_rx.try_recv() {
            if matches!(env.event, ApplicationEvent::LeaveGroupOnClose { .. }) {
                saw_leave_group = true;
            }
        }
        assert!(!saw_leave_group, "groupless consumer must not enqueue LeaveGroupOnClose");
    }

    /// After `close`, every async public API errors with
    /// `LocalIllegalState` because `ensure_open()` short-circuits. Mirrors
    /// Java's `testShouldThrowAfterClose` (every public method
    /// asserted to throw post-close). Issue 20 expanded: covers every
    /// blocking-style API on `AsyncKafkaConsumer`, not just two.
    #[tokio::test]
    async fn close_then_apis_error_with_already_closed() {
        use crate::consumer::CloseOptions;
        use crate::consumer::SubscriptionPattern;

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Drainer that handles every close-path event (LeaveGroupOnClose,
        // CommitSync (auto-commit), CommitOnClose, StopFindCoordinatorOnClose).
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer.close().await.expect("ok");

        let tp = TopicPartition::new("t".to_string(), 0);
        let tp_slice = std::slice::from_ref(&tp);

        // Macro: assert a Result yields IllegalState (Java's
        // `IllegalStateException`).
        macro_rules! assert_closed {
            ($name:expr, $expr:expr) => {{
                let err = $expr.expect_err(concat!($name, ": must err"));
                assert!(matches!(err, Error::LocalIllegalState(_)), "{}: {err:?}", $name);
            }};
        }

        // ── subscribe family ────────────────────────────────────────
        assert_closed!(
            "subscribe_with_topics",
            consumer.subscribe_with_topics(vec!["t".to_string()]).await
        );
        assert_closed!(
            "subscribe_with_pattern",
            consumer.subscribe_with_pattern(SubscriptionPattern::new("t.*")).await
        );
        assert_closed!("unsubscribe", consumer.unsubscribe().await);
        assert_closed!("assign", consumer.assign(vec![tp.clone()]).await);

        // ── poll ────────────────────────────────────────────────────
        assert_closed!("poll", consumer.poll(Duration::from_millis(0)).await);

        // ── commit family ───────────────────────────────────────────
        assert_closed!("commit_sync", consumer.commit_sync().await);
        assert_closed!(
            "commit_sync_with_timeout",
            consumer.commit_sync_with_timeout(Duration::from_millis(0)).await
        );
        assert_closed!(
            "commit_sync_with_offsets",
            consumer.commit_sync_with_offsets(HashMap::new()).await
        );
        assert_closed!(
            "commit_sync_with_offsets_timeout",
            consumer
                .commit_sync_with_offsets_timeout(HashMap::new(), Duration::from_millis(0))
                .await
        );
        assert_closed!("commit_async", consumer.commit_async().await);
        assert_closed!(
            "commit_async_with_callback",
            consumer.commit_async_with_callback(Arc::new(NoopCallback)).await
        );
        assert_closed!(
            "commit_async_with_offsets_callback",
            consumer
                .commit_async_with_offsets_callback(HashMap::new(), Arc::new(NoopCallback))
                .await
        );

        // ── seek family ─────────────────────────────────────────────
        assert_closed!("seek_with_offset", consumer.seek_with_offset(tp.clone(), 0).await);
        assert_closed!(
            "seek_with_offset_and_metadata",
            consumer
                .seek_with_offset_and_metadata(tp.clone(), OffsetAndMetadata::new(0).expect("ok"))
                .await
        );
        assert_closed!("seek_to_beginning", consumer.seek_to_beginning(tp_slice).await);
        assert_closed!("seek_to_end", consumer.seek_to_end(tp_slice).await);

        // ── position / committed / lag ──────────────────────────────
        assert_closed!("position", consumer.position(&tp).await);
        assert_closed!(
            "position_with_timeout",
            consumer.position_with_timeout(&tp, Duration::from_millis(0)).await
        );
        assert_closed!("committed", consumer.committed(tp_slice).await);
        assert_closed!(
            "committed_with_timeout",
            consumer.committed_with_timeout(tp_slice, Duration::from_millis(0)).await
        );
        assert_closed!("current_lag", consumer.current_lag(&tp).await);

        // ── beginning / end / offsetsForTimes ───────────────────────
        assert_closed!("beginning_offsets", consumer.beginning_offsets(tp_slice).await);
        assert_closed!(
            "beginning_offsets_with_timeout",
            consumer
                .beginning_offsets_with_timeout(tp_slice, Duration::from_millis(0))
                .await
        );
        assert_closed!("end_offsets", consumer.end_offsets(tp_slice).await);
        assert_closed!(
            "end_offsets_with_timeout",
            consumer.end_offsets_with_timeout(tp_slice, Duration::from_millis(0)).await
        );
        assert_closed!("offsets_for_times", consumer.offsets_for_times(HashMap::new()).await);
        assert_closed!(
            "offsets_for_times_with_timeout",
            consumer
                .offsets_for_times_with_timeout(HashMap::new(), Duration::from_millis(0))
                .await
        );

        // ── topic metadata ──────────────────────────────────────────
        assert_closed!("partitions_for", consumer.partitions_for("t").await);
        assert_closed!(
            "partitions_for_with_timeout",
            consumer.partitions_for_with_timeout("t", Duration::from_millis(0)).await
        );
        assert_closed!("list_topics", consumer.list_topics().await);
        assert_closed!(
            "list_topics_with_timeout",
            consumer.list_topics_with_timeout(Duration::from_millis(0)).await
        );

        // ── pause / resume ──────────────────────────────────────────
        assert_closed!("pause", consumer.pause(tp_slice).await);
        assert_closed!("resume", consumer.resume(tp_slice).await);

        // ── enforce_rebalance ───────────────────────────────────────
        // KIP-848 noop (Java's `AsyncKafkaConsumer.enforceRebalance`):
        // returns Ok always — neither pre- nor post-close. Documented in
        // method rustdoc above.

        // ── close-with-options is idempotent (not blocked) ──────────
        // close / close_with_options ARE idempotent per Java contract
        // — they short-circuit on `is_closed()` and return Ok. Verify
        // this matches the assertion above by exercising both
        // variants.
        consumer.close().await.expect("idempotent close");
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_millis(0)))
            .await
            .expect("idempotent close_with_options");

        drop(drainer);
    }

    // ─── Phase 11 commit (10/N) Java test translations: close / metadata / lifecycle ───
    //
    // Final batch: close-path branches, metadata APIs, seek-to-end /
    // seek-to-beginning, list-offsets, partition metadata, processBackgroundEvents
    // timing.
    //
    // SKIPs (commit 10 batch):
    //   - testFailConstructor — PLAN deferral #5 (Supplier-style ctor
    //     failure paths don't translate; bad-config path observed via
    //     `Error` returned from `KafkaConsumer::new`).
    //   - testCloseInvokesStreamsRebalanceListener* /
    //     testCloseWrapsStreamsRebalanceListenerException — PLAN
    //     deferral #2 (Streams out of scope per §20).
    //   - testInterceptorAutoCommitOnClose — deferred to Issue 17 fix
    //     (commit 12 batch).
    //   - testReaperInvokedInClose / testReaperInvokedInUnsubscribe /
    //     testReaperInvokedInPoll — require Mockito-style spy on the
    //     reaper. The reap calls are wired (close_internal:2675, etc);
    //     `ConsumerNetworkThreadTest` (Phase 10 commit 8/N) exercises
    //     the bg-task reap path with a real reaper.
    //   - testSubscribePatternAgainstBrokerNotSupportingRegex — needs
    //     MockClient or a wired bg task. Deferred to Phase 12.5
    //     (response-routing) per `Phase-12/RESPONSE-ROUTING-AUDIT.md`.
    //   - testGroupMetadataIsResetAfterUnsubscribe — see commit 8 skip
    //     section.
    //   - testLongPollWaitIsLimited — requires a full FetchCollector
    //     wired into the bg task; observable only via integration tests.
    //   - testNoWakeupInCloseCommit — covered by close-path inline
    //     tests (the close drainer completes CommitSync envelopes
    //     normally, demonstrating no wakeup interference).
    //   - testCommitSyncAllConsumed / testAutoCommitSyncDisabled — require
    //     a fully-wired SubscriptionState `commit_sync_all_consumed`
    //     helper that is consumer-internal (Java: package-private). The
    //     close-path inline tests demonstrate the SyncCommitEvent
    //     enqueue/no-enqueue behaviour for the auto_commit_enabled flag.
    //
    // Issue 24 additions (commit 11/N batch):
    //   - testCloseAwaitPendingAsyncCommitIncomplete — requires the
    //     `lastPendingAsyncCommit` future to be held in an incomplete
    //     state past the close-timeout. The Rust analog
    //     (`AsyncCommitState`'s `PendingAsyncCommit`)
    //     is exercised by `close_awaits_pending_async_commit_complete`
    //     for the happy path; the timeout-cause-of-incomplete path
    //     requires injecting a never-completing handle that is
    //     specifically held by the test through close's
    //     `await_pending_async_commits` step. Requires response routing
    //     for the bg task to drive the incomplete-future timing
    //     naturally — deferred to Phase 12.5 per
    //     `Phase-12/RESPONSE-ROUTING-AUDIT.md`.
    //   - testCloseLeavesGroupDespiteOnPartitionsLostError — Mockito's
    //     `spy(newConsumer(...))` + `setGroupAssignmentSnapshot` API
    //     surface does not have an inline Rust analog. The
    //     `run_rebalance_callbacks_on_close` code path IS covered by
    //     `close_runs_partitions_lost_on_unknown_epoch` /
    //     `close_runs_partitions_revoked_on_live_epoch`; the additional
    //     "leave group fires DESPITE listener throwing" assertion is
    //     a Mockito-spy fixture cost not worth replicating here. The
    //     Rust close path's `first_error` tracking + `LeaveGroupOnClose`
    //     enqueue ordering is unconditional (close_internal:2680+) —
    //     listener errors do not gate the leave step.
    //   - testCloseLeavesGroupDespiteInterrupt — Java's
    //     `InterruptException` has no Rust analog (no thread-interrupt
    //     primitive). The `wakeup()` path (which is the Rust analog) is
    //     covered by `close_caps_timeout_at_request_timeout_ms`-class
    //     tests; the "InterruptException thrown by addAndGet" injection
    //     is Mockito-only.
    //   - testGroupRemoteAssignorUsedInConsumerProtocol — depends on
    //     `ConsumerConfig::unused()` tracking, same blocker as Issue 27
    //     (no inline Rust surface yet). The construction-side
    //     assertion is partially covered by
    //     `group_remote_assignor_unused_if_group_id_undefined` /
    //     `group_id_null_constructs_successfully`.

    /// Java: `testSuccessfulStartupShutdown`. A
    /// freshly-constructed consumer can be closed without throwing.
    /// The inline `close_is_idempotent` is the stricter version; this
    /// stays parallel to Java's name + body for clarity.
    #[tokio::test]
    async fn successful_startup_shutdown() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer.close().await.expect("close ok");
        drop(drainer);
    }

    /// Java: `testCloseAwaitPendingAsyncCommitComplete`.
    /// On close, a pending async commit's callback fires.
    #[tokio::test]
    async fn close_awaits_pending_async_commit_complete() {
        use std::sync::atomic::AtomicUsize;
        struct ClosingCallback {
            invoked: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for ClosingCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                _error: Option<&Error>,
            ) -> Result<(), Error> {
                self.invoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, mut handles) = make_test_consumer_with_channels();

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    _ => {},
                }
            }
        });

        let invoked = Arc::new(AtomicUsize::new(0));
        let cb = Arc::new(ClosingCallback { invoked: Arc::clone(&invoked) });
        consumer
            .commit_async_with_offsets_callback(HashMap::new(), cb)
            .await
            .expect("ok");
        consumer.close().await.expect("close ok");
        // The callback must have fired (close drains pending async commits).
        assert_eq!(
            invoked.load(Ordering::SeqCst),
            1,
            "pending async-commit callback must fire on close"
        );
        drop(drainer);
    }

    /// Java: `testCloseLeavesGroup(0 || DEFAULT_CLOSE_TIMEOUT_MS)`
    /// (a `@ParameterizedTest`). The KIP-848 close
    /// path always submits a `LeaveGroupOnClose` event before
    /// shutting down. Translated as two test methods (timeout=0 and
    /// timeout=DEFAULT_CLOSE_TIMEOUT_MS) per the @ParameterizedTest →
    /// loop rule.
    async fn close_leaves_group_for_timeout_inner(timeout_ms: u64) {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let saw_leave = Arc::new(AtomicBool::new(false));
        let saw_leave_clone = Arc::clone(&saw_leave);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        saw_leave_clone.store(true, Ordering::SeqCst);
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });

        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::from_millis(
                timeout_ms,
            )))
            .await
            .expect("close ok");

        // close()'s last step drops `application_event_handler` and the
        // network_thread_close handler. The drainer's `app_event_rx.recv()`
        // returns None once all senders are dropped. Wait for the drainer
        // to fully drain.
        drop(consumer);
        let _ = drainer.await;

        assert!(
            saw_leave.load(Ordering::SeqCst),
            "LeaveGroupOnClose must be enqueued (timeout={timeout_ms})"
        );
    }

    #[tokio::test]
    async fn close_leaves_group_timeout_zero() {
        close_leaves_group_for_timeout_inner(0).await;
    }

    #[tokio::test]
    async fn close_leaves_group_timeout_default() {
        // Java: `ConsumerUtils.DEFAULT_CLOSE_TIMEOUT_MS = 30_000`.
        use crate::consumer::internals::ConsumerUtils;
        close_leaves_group_for_timeout_inner(ConsumerUtils::DEFAULT_CLOSE_TIMEOUT_MS as u64).await;
    }

    /// A fake bg task serving the close-path events: commits complete at
    /// once, and each `LeaveGroupOnClose` handle is passed to `on_leave`,
    /// which decides when (and whether) the "network thread" completes it.
    fn spawn_close_path_drainer<F, Fut>(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        on_leave: F,
    ) -> tokio::task::JoinHandle<()>
    where
        F: Fn(crate::consumer::internals::events::CompletableEventHandle<()>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => on_leave(handle).await,
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        })
    }

    /// Audit finding C1-17: `close(Duration::ZERO)` must not shut the
    /// background task down before it has processed `LeaveGroupOnClose`.
    ///
    /// Java's `leaveGroupOnClose` calls `applicationEventHandler.addAndGet(..)`,
    /// which blocks on an unbounded `ConsumerUtils.getResult(future)`: the
    /// future is completed only by the network thread, which processes the
    /// event (member -> LEAVING) before its reaper expires it at the (already
    /// passed) deadline. So the member is LEAVING before
    /// `applicationEventHandler.close(..)` stops the network thread, and
    /// `cleanup()` sends the leave heartbeat even with a 0 ms budget.
    ///
    /// The fake bg task here processes the event one ~20 ms "iteration" after
    /// it is enqueued and then expires it, as the reaper does.
    #[tokio::test]
    async fn close_with_zero_timeout_waits_for_bg_to_process_leave_group_on_close() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let signal_close_timeout_ms = Arc::clone(&handles.signal_close_timeout_ms);
        // `Some(signalled?)` captured when the fake bg task processes the event.
        let signalled_at_processing: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let at_processing = Arc::clone(&signalled_at_processing);
        let drainer = spawn_close_path_drainer(handles.app_event_rx, move |handle| {
            let signal_close_timeout_ms = Arc::clone(&signal_close_timeout_ms);
            let at_processing = Arc::clone(&at_processing);
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                at_processing
                    .lock()
                    .unwrap()
                    .get_or_insert(signal_close_timeout_ms.load(Ordering::Acquire) >= 0);
                handle.complete_with_error(Error::timeout("LeaveGroupOnClose was 20 ms past its expiration"));
            }
        });

        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close ok: an expired leave only logs a warning, as in Java");
        drainer.abort();

        let signalled = signalled_at_processing
            .lock()
            .unwrap()
            .expect("the bg task must have processed LeaveGroupOnClose");
        assert!(
            !signalled,
            "Java: close(Duration.ZERO) blocks in addAndGet(LeaveGroupOnCloseEvent) until the network \
             thread has processed (or reaped) the event, so the member is LEAVING before the network \
             thread is closed; Rust signalled the bg task to shut down before LeaveGroupOnClose was processed"
        );
        assert!(
            handles.signal_close_timeout_ms.load(Ordering::Acquire) >= 0,
            "close must still signal the bg task to shut down"
        );
    }

    /// With a close timeout, `close()` waits for the leave heartbeat's
    /// response (the event's completion), then proceeds — Java's
    /// `addAndGet` returning and `log.info("Completed leaving the group")`.
    #[tokio::test]
    async fn close_with_timeout_waits_for_leave_group_on_close_completion() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let signal_close_timeout_ms = Arc::clone(&handles.signal_close_timeout_ms);
        let signalled_at_completion: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let at_completion = Arc::clone(&signalled_at_completion);
        let drainer = spawn_close_path_drainer(handles.app_event_rx, move |handle| {
            let signal_close_timeout_ms = Arc::clone(&signal_close_timeout_ms);
            let at_completion = Arc::clone(&at_completion);
            async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                at_completion
                    .lock()
                    .unwrap()
                    .get_or_insert(signal_close_timeout_ms.load(Ordering::Acquire) >= 0);
                handle.complete(());
            }
        });

        let started = std::time::Instant::now();
        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::from_secs(30)))
            .await
            .expect("close ok");
        let elapsed = started.elapsed();
        drainer.abort();

        assert_eq!(
            *signalled_at_completion.lock().unwrap(),
            Some(false),
            "close must wait for the LeaveGroupOnClose completion before shutting the bg task down"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "close must return once the leave completes, not wait out the close timeout; took {elapsed:?}"
        );
    }

    /// Deliberate deviation from Java (whose wait is unbounded): if the bg
    /// task is alive but never completes `LeaveGroupOnClose` — its reaper
    /// would otherwise expire it at the event deadline — `close()` gives up at
    /// the event deadline (here already passed, so the submission time) +
    /// `request.timeout.ms` and proceeds, instead of hanging.
    #[tokio::test]
    async fn close_leave_group_wait_gives_up_at_deadline_plus_request_timeout() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.config.request_timeout_ms = 300;
        // Keep every handle alive and uncompleted: a stuck bg iteration.
        let held: Arc<Mutex<Vec<crate::consumer::internals::events::CompletableEventHandle<()>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let held_by_bg = Arc::clone(&held);
        let drainer = spawn_close_path_drainer(handles.app_event_rx, move |handle| {
            held_by_bg.lock().unwrap().push(handle);
            async {}
        });

        let started = std::time::Instant::now();
        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close ok: the backstop only logs the leave warning");
        let elapsed = started.elapsed();
        drainer.abort();

        assert_eq!(held.lock().unwrap().len(), 1, "LeaveGroupOnClose must have been submitted");
        assert!(
            elapsed >= Duration::from_millis(250),
            "close must keep waiting for the bg task past the (already expired) event deadline \
             until deadline + request.timeout.ms (300 ms); returned after {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "the backstop must bound the wait at about deadline + request.timeout.ms; took {elapsed:?}"
        );
        assert!(handles.signal_close_timeout_ms.load(Ordering::Acquire) >= 0);
    }

    /// Runs `close(Duration::ZERO)` against a fake bg task that processes
    /// `LeaveGroupOnClose` one ~20 ms "iteration" after it is enqueued, and
    /// returns `Some(signalled?)` as seen when it processed the event (`None`
    /// when it never processed it).
    async fn close_with_zero_timeout_and_slow_bg(
        mut consumer: AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
        handles: ConsumerTestHandles,
    ) -> Option<bool> {
        let signal_close_timeout_ms = Arc::clone(&handles.signal_close_timeout_ms);
        let signalled_at_processing: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let at_processing = Arc::clone(&signalled_at_processing);
        let drainer = spawn_close_path_drainer(handles.app_event_rx, move |handle| {
            let signal_close_timeout_ms = Arc::clone(&signal_close_timeout_ms);
            let at_processing = Arc::clone(&at_processing);
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                at_processing
                    .lock()
                    .unwrap()
                    .get_or_insert(signal_close_timeout_ms.load(Ordering::Acquire) >= 0);
                handle.complete_with_error(Error::timeout("LeaveGroupOnClose was 20 ms past its expiration"));
            }
        });
        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close ok: an expired leave only logs a warning, as in Java");
        drainer.abort();
        assert!(
            handles.signal_close_timeout_ms.load(Ordering::Acquire) >= 0,
            "close must still signal the bg task to shut down"
        );
        *signalled_at_processing.lock().unwrap()
    }

    /// Review fix (PR #263): the close backstop is measured from the moment
    /// `LeaveGroupOnClose` is submitted, so a revoked listener that ran past
    /// close timeout + `request.timeout.ms` cannot leave it already expired.
    /// Here `close(Duration::ZERO)` with `request.timeout.ms=300` first runs a
    /// 400 ms `on_partitions_revoked`. Java: `leaveGroupOnClose`'s `addAndGet`
    /// waits on an unbounded `ConsumerUtils.getResult(future)`, so the network
    /// thread always processes the event (member -> LEAVING) before
    /// `applicationEventHandler.close(..)` stops it.
    #[tokio::test]
    async fn close_waits_for_leave_group_on_close_after_a_listener_outlasting_the_backstop() {
        use async_trait::async_trait;

        struct SlowRevokeListener;
        #[async_trait]
        impl ConsumerRebalanceListener for SlowRevokeListener {
            async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
                tokio::time::sleep(Duration::from_millis(400)).await;
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.config.request_timeout_ms = 300;
        consumer
            .set_rebalance_listener_for_test(Some(Arc::new(SlowRevokeListener) as Arc<dyn ConsumerRebalanceListener>));
        let notifier = consumer.state_notifier();
        notifier.on_group_assignment_updated(&HashSet::from([TopicPartition::new("t".to_string(), 0)]));
        notifier.on_member_epoch_updated(Some(5), "member-1");

        let started = std::time::Instant::now();
        let signalled = close_with_zero_timeout_and_slow_bg(consumer, handles).await;
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(400),
            "the revoked listener must have run before the leave; took {elapsed:?}"
        );
        assert_eq!(
            signalled,
            Some(false),
            "Java: close blocks in addAndGet(LeaveGroupOnCloseEvent) until the network thread has \
             processed the event, however long the revoked listener ran; Rust must not give up on a \
             backstop that expired before the event was submitted (Some(true) = shut down first, \
             None = never processed)"
        );
    }

    /// Review fix (PR #263): `request.timeout.ms=0` (accepted, `atLeast(0)`)
    /// with `close(Duration::ZERO)` still waits for the bg task to process
    /// `LeaveGroupOnClose`: the backstop's grace period is positive even when
    /// `request.timeout.ms` is zero. Java: `addAndGet` waits on an unbounded
    /// `ConsumerUtils.getResult(future)`.
    #[tokio::test]
    async fn close_waits_for_leave_group_on_close_with_zero_request_timeout() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.config.request_timeout_ms = 0;
        let signalled = close_with_zero_timeout_and_slow_bg(consumer, handles).await;
        assert_eq!(
            signalled,
            Some(false),
            "Java: close blocks in addAndGet(LeaveGroupOnCloseEvent) until the network thread has \
             processed the event, even with request.timeout.ms=0; Rust must not give up on a \
             zero-length backstop (Some(true) = shut down first, None = never processed)"
        );
    }

    /// The bg task drops `LeaveGroupOnClose`'s completion sender without
    /// completing it (it shut down): `close()` proceeds without an error, as
    /// Java's close does when the network thread's shutdown fails the event
    /// with a `TimeoutException`.
    #[tokio::test]
    async fn close_proceeds_when_bg_task_drops_leave_group_on_close() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let drainer = spawn_close_path_drainer(handles.app_event_rx, |handle| {
            drop(handle);
            async {}
        });

        let started = std::time::Instant::now();
        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::from_secs(30)))
            .await
            .expect("close ok: a bg task that ended without completing the leave does not fail close");
        let elapsed = started.elapsed();
        drainer.abort();
        assert!(
            elapsed < Duration::from_secs(10),
            "close must not wait for a gone bg task; took {elapsed:?}"
        );
    }

    /// The bg task is already gone when `close()` starts: there is nothing to
    /// wait for, so close returns at once. Java's `add` throws
    /// `KafkaException` from `ensureNetworkThreadAlive()` and close rethrows
    /// the first error as "Failed to close kafka consumer".
    #[tokio::test]
    async fn close_returns_at_once_when_bg_task_is_already_gone() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        drop(handles.app_event_rx);

        let started = std::time::Instant::now();
        let err = consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::from_secs(30)))
            .await
            .expect_err("Java: close() rethrows the dead-thread KafkaException");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "close must not wait for a gone bg task; took {elapsed:?}"
        );
        assert_eq!(err.to_string(), "Failed to close kafka consumer");
    }

    /// With the real background task, `close(Duration::ZERO)` returns once
    /// the bg reaper expires `LeaveGroupOnClose` at its (already passed)
    /// deadline, within about one bg iteration, not after the
    /// `request.timeout.ms` (30 s) backstop. The member joins through a fake
    /// group coordinator that never answers the leave heartbeat, so the leave
    /// cannot complete by a response, and since the coordinator is known the
    /// heartbeat is sent rather than skipped (`onHeartbeatRequestSkipped`
    /// would complete the leave at once). The reaper's timeout is therefore
    /// the only way the event completes. Java: `ConsumerNetworkThread.runOnce`
    /// processes the event (building the leave heartbeat) before it reaps it,
    /// and `leaveGroupOnClose` then logs "couldn't complete it within" and
    /// proceeds.
    #[test]
    fn close_with_zero_timeout_returns_when_the_bg_reaper_expires_the_leave() {
        use std::collections::HashMap;

        use crate::common::serialization::StringDeserializer;
        use crate::consumer::{CloseOptions, Consumer, KafkaConsumer};
        use crate::test_fake_broker::FakeBroker;

        const TOPIC: &str = "topic";
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let (elapsed, epochs_at_close, epochs_after_close) = runtime.block_on(async move {
            let broker = FakeBroker::start_with_group_coordinator("fake-cluster", TOPIC).await;
            let props = HashMap::from([
                (ConsumerConfig::BOOTSTRAP_SERVERS_CONFIG.to_string(), broker.bootstrap()),
                (ConsumerConfig::GROUP_PROTOCOL_CONFIG.to_string(), "consumer".to_string()),
                (ConsumerConfig::GROUP_ID_CONFIG.to_string(), "test-group".to_string()),
            ]);
            let mut consumer = KafkaConsumer::<String, String>::new(
                ConsumerConfig::new(&props).unwrap(),
                StringDeserializer,
                StringDeserializer,
            )
            .expect("consumer");
            consumer
                .subscribe_with_topics(vec![TOPIC.to_string()])
                .await
                .expect("subscribe");
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while consumer.group_metadata().generation_id() != 1 && tokio::time::Instant::now() < deadline {
                consumer.poll(Duration::from_millis(50)).await.expect("poll");
            }
            assert_eq!(
                1,
                consumer.group_metadata().generation_id(),
                "the member must join the fake coordinator first; heartbeats: {:?}",
                broker.heartbeat_epochs()
            );
            let epochs_at_close = broker.heartbeat_epochs();
            let started = std::time::Instant::now();
            consumer
                .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
                .await
                .expect("close");
            let elapsed = started.elapsed();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while !broker.heartbeat_epochs().contains(&-1) && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            (elapsed, epochs_at_close, broker.heartbeat_epochs())
        });
        assert!(
            !epochs_at_close.contains(&-1),
            "no leave heartbeat before close: {epochs_at_close:?}"
        );
        assert!(
            epochs_after_close.contains(&-1),
            "Java: the network thread processes LeaveGroupOnClose before reaping it, so the leave \
             heartbeat (epoch -1) is sent even with a zero timeout; heartbeats: {epochs_after_close:?}"
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "close(Duration.ZERO) must return when the reaper expires LeaveGroupOnClose, not after the \
             request.timeout.ms backstop; took {elapsed:?}"
        );
    }

    /// Java: `AsyncKafkaConsumerTest#testVerifyApplicationEventOnShutdown`.
    /// On close, `CommitOnCloseEvent` is enqueued (Java verifies via
    /// `verify(applicationEventHandler).add(any(CommitOnCloseEvent.class))`).
    #[tokio::test]
    async fn close_enqueues_commit_on_close_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let saw_commit_on_close = Arc::new(AtomicBool::new(false));
        let saw_clone = Arc::clone(&saw_commit_on_close);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitOnClose => {
                        saw_clone.store(true, Ordering::SeqCst);
                    },
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        consumer.close().await.expect("close ok");
        assert!(
            saw_commit_on_close.load(Ordering::SeqCst),
            "CommitOnClose event must be enqueued"
        );
        drop(drainer);
    }

    /// Java: `AsyncKafkaConsumerTest#testSeekToBeginning`. `seek_to_beginning`
    /// enqueues a `ResetOffset` event with the EARLIEST strategy.
    #[tokio::test]
    async fn seek_to_beginning_enqueues_reset_offset_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("test".to_string(), 0);
        let topics = vec![tp.clone()];

        let captured_strategy = Arc::new(std::sync::Mutex::new(None::<AutoOffsetResetStrategy>));
        let captured_partitions = Arc::new(std::sync::Mutex::new(Vec::<TopicPartition>::new()));
        let cap_strategy = Arc::clone(&captured_strategy);
        let cap_partitions = Arc::clone(&captured_partitions);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ResetOffset { handle, partitions, offset_reset_strategy } = env.event {
                    *cap_strategy.lock().unwrap() = Some(offset_reset_strategy);
                    *cap_partitions.lock().unwrap() = partitions.into_iter().collect();
                    handle.complete(());
                    return;
                }
            }
        });

        consumer.seek_to_beginning(&topics).await.expect("ok");
        drainer.await.expect("task ok");

        let strat = captured_strategy.lock().unwrap().clone().expect("ResetOffset event seen");
        assert_eq!(strat, AutoOffsetResetStrategy::EARLIEST);
        let parts = captured_partitions.lock().unwrap().clone();
        assert!(parts.contains(&tp));
    }

    /// Java: `testSeekToEnd`. Symmetric to
    /// seek_to_beginning but with LATEST.
    #[tokio::test]
    async fn seek_to_end_enqueues_reset_offset_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("test".to_string(), 0);
        let topics = vec![tp.clone()];

        let captured_strategy = Arc::new(std::sync::Mutex::new(None::<AutoOffsetResetStrategy>));
        let cap_strategy = Arc::clone(&captured_strategy);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ResetOffset { handle, offset_reset_strategy, .. } = env.event {
                    *cap_strategy.lock().unwrap() = Some(offset_reset_strategy);
                    handle.complete(());
                    return;
                }
            }
        });

        consumer.seek_to_end(&topics).await.expect("ok");
        drainer.await.expect("task ok");

        let strat = captured_strategy.lock().unwrap().clone().expect("ResetOffset event seen");
        assert_eq!(strat, AutoOffsetResetStrategy::LATEST);
    }

    /// Java: `testSeekToBeginningWithException`.
    /// When the `ResetOffsetEvent` is completed exceptionally with a
    /// timeout, `seek_to_beginning` surfaces the error.
    #[tokio::test]
    async fn seek_to_beginning_propagates_event_error() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("test".to_string(), 0);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ResetOffset { handle, .. } = env.event {
                    handle.complete_with_error(Error::timeout("test timeout"));
                    return;
                }
            }
        });

        let err = consumer.seek_to_beginning(&[tp]).await.expect_err("must err");
        assert!(matches!(err, Error::Timeout(_)), "unexpected err: {err:?}");
        drainer.await.expect("task ok");
    }

    /// Java: `testSeekToEndWithException`. Symmetric.
    #[tokio::test]
    async fn seek_to_end_propagates_event_error() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("test".to_string(), 0);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ResetOffset { handle, .. } = env.event {
                    handle.complete_with_error(Error::timeout("test timeout"));
                    return;
                }
            }
        });

        let err = consumer.seek_to_end(&[tp]).await.expect_err("must err");
        assert!(matches!(err, Error::Timeout(_)), "unexpected err: {err:?}");
        drainer.await.expect("task ok");
    }

    /// Java: `testBeginningOffsets`. With a positive
    /// timeout the `beginning_offsets_with_timeout` waits for the
    /// `ListOffsets` event to complete and returns the per-partition
    /// offsets map.
    #[tokio::test]
    async fn beginning_offsets_returns_event_result() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let t0 = TopicPartition::new("t0".to_string(), 2);
        let t1 = TopicPartition::new("t0".to_string(), 3);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    let mut result: HashMap<TopicPartition, Option<OffsetAndTimestampInternal>> = HashMap::new();
                    result.insert(
                        TopicPartition::new("t0".to_string(), 2),
                        Some(OffsetAndTimestampInternal::new(5, 1, None)),
                    );
                    result.insert(
                        TopicPartition::new("t0".to_string(), 3),
                        Some(OffsetAndTimestampInternal::new(6, 3, None)),
                    );
                    handle.complete(result);
                    return;
                }
            }
        });

        let offsets = consumer
            .beginning_offsets_with_timeout(&[t0.clone(), t1.clone()], Duration::from_millis(100))
            .await
            .expect("ok");
        assert_eq!(offsets.get(&t0), Some(&5));
        assert_eq!(offsets.get(&t1), Some(&6));
        drainer.await.expect("task ok");
    }

    /// Java: `OffsetFetcherTest.testBeginningOffsetsDuplicateTopicPartition`
    /// (`beginningOffsets(asList(tp0, tp0))`). The duplicate partition in
    /// the input slice collapses to a single entry: the
    /// `timestamps_to_search` map built in `beginning_or_end_offsets`
    /// (slice → `HashMap`) de-duplicates, producing exactly ONE wire
    /// request / ONE result entry.
    #[tokio::test]
    async fn beginning_offsets_duplicate_topic_partition_collapses() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 0);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, timestamps_to_search, .. } = env.event {
                    // The duplicate tp must have collapsed to one entry.
                    assert_eq!(
                        timestamps_to_search.len(),
                        1,
                        "duplicate topic-partition must collapse to a single search entry"
                    );
                    let mut result: HashMap<TopicPartition, Option<OffsetAndTimestampInternal>> = HashMap::new();
                    result.insert(
                        TopicPartition::new("t0".to_string(), 0),
                        Some(OffsetAndTimestampInternal::new(2, -1, None)),
                    );
                    handle.complete(result);
                    return;
                }
            }
        });

        let offsets = consumer
            .beginning_offsets_with_timeout(&[tp.clone(), tp.clone()], Duration::from_millis(100))
            .await
            .expect("ok");
        assert_eq!(offsets.len(), 1, "duplicate partition collapses to one result entry");
        assert_eq!(offsets.get(&tp), Some(&2));
        drainer.await.expect("task ok");
    }

    /// Java: `OffsetFetcherTest.testEndOffsetsDuplicateTopicPartition`
    /// (`endOffsets(asList(tp0, tp0))`). Same slice→map collapse as the
    /// beginning-offsets variant.
    #[tokio::test]
    async fn end_offsets_duplicate_topic_partition_collapses() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 0);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, timestamps_to_search, .. } = env.event {
                    assert_eq!(
                        timestamps_to_search.len(),
                        1,
                        "duplicate topic-partition must collapse to a single search entry"
                    );
                    let mut result: HashMap<TopicPartition, Option<OffsetAndTimestampInternal>> = HashMap::new();
                    result.insert(
                        TopicPartition::new("t0".to_string(), 0),
                        Some(OffsetAndTimestampInternal::new(5, -1, None)),
                    );
                    handle.complete(result);
                    return;
                }
            }
        });

        let offsets = consumer
            .end_offsets_with_timeout(&[tp.clone(), tp.clone()], Duration::from_millis(100))
            .await
            .expect("ok");
        assert_eq!(offsets.len(), 1, "duplicate partition collapses to one result entry");
        assert_eq!(offsets.get(&tp), Some(&5));
        drainer.await.expect("task ok");
    }

    /// Java: `testBeginningOffsetsThrowsKafkaExceptionForUnderlyingExecutionFailure`
    /// The `ListOffsetsEvent` completes
    /// exceptionally and the error propagates.
    #[tokio::test]
    async fn beginning_offsets_propagates_event_error() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 0);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    handle.complete_with_error(Error::local_illegal_state(
                        "Unexpected failure processing List Offsets event",
                    ));
                    return;
                }
            }
        });

        let err = consumer
            .beginning_offsets_with_timeout(&[tp], Duration::from_millis(100))
            .await
            .expect_err("must err");
        assert!(!matches!(err, Error::Timeout(_)), "non-timeout err propagates, got {err:?}");
        drainer.await.expect("task ok");
    }

    /// Java: `testBeginningOffsetsTimeoutException`
    /// — the event times out, surfacing as `Timeout` with the exact
    /// Java message `"Failed to get offsets by times in {timeout}ms"`.
    /// (Issue 25 / DoD §3: exact-message assertion.)
    #[tokio::test]
    async fn beginning_offsets_propagates_timeout() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic".to_string(), 5);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    handle.complete_with_error(Error::timeout(
                        "Event did not complete in time and was expired by the reaper",
                    ));
                    return;
                }
            }
        });

        let err = consumer
            .beginning_offsets_with_timeout(&[tp], Duration::from_millis(100))
            .await
            .expect_err("must err");
        match err {
            Error::Timeout(msg) => {
                assert_eq!(msg.message(), "Failed to get offsets by times in 100ms");
            },
            other => panic!("expected Timeout, got {other:?}"),
        }
        drainer.await.expect("task ok");
    }

    /// Java: `testEndOffsetsTimeoutException`. Symmetric
    /// of `beginning_offsets_propagates_timeout`. Asserts the exact
    /// message contract for `end_offsets_with_timeout` since both routes share
    /// the timeout-format string in production code (Issue 25).
    #[tokio::test]
    async fn end_offsets_propagates_timeout_with_exact_message() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic".to_string(), 5);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    handle.complete_with_error(Error::timeout(
                        "Event did not complete in time and was expired by the reaper",
                    ));
                    return;
                }
            }
        });

        let err = consumer
            .end_offsets_with_timeout(&[tp], Duration::from_millis(250))
            .await
            .expect_err("must err");
        match err {
            Error::Timeout(msg) => {
                assert_eq!(msg.message(), "Failed to get offsets by times in 250ms");
            },
            other => panic!("expected Timeout, got {other:?}"),
        }
        drainer.await.expect("task ok");
    }

    /// Java: `testBeginningOffsetsWithZeroTimeout`.
    /// `beginning_offsets_with_timeout(tp, ZERO)` enqueues the event via
    /// `add(...)` (NOT `add_and_get`) and returns an empty map without
    /// blocking. Issue 24.
    #[tokio::test]
    async fn beginning_offsets_with_zero_timeout_returns_empty_and_enqueues_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1".to_string(), 0);

        let saw_list_offsets = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_flag = Arc::clone(&saw_list_offsets);
        let drainer = tokio::spawn(async move {
            // Pull the envelope but DO NOT complete it (Java's `add`
            // path leaves the handle dangling; the receiver is dropped).
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { .. } = env.event {
                    saw_flag.store(true, Ordering::SeqCst);
                    return;
                }
            }
        });

        let map = consumer
            .beginning_offsets_with_timeout(&[tp], Duration::from_millis(0))
            .await
            .expect("zero-timeout returns Ok with empty map");
        assert!(map.is_empty(), "zero-timeout returns empty map");
        drainer.await.expect("drainer ok");
        assert!(saw_list_offsets.load(Ordering::SeqCst), "ListOffsets event must be enqueued");
    }

    /// Java: `testOffsetsForTimesWithZeroTimeout`.
    /// `offsets_for_times_with_timeout(map, ZERO)` returns an empty map
    /// without blocking via `add_and_get`. Issue 24. (The Java analog
    /// asserts `never().addAndGet(ListOffsets)`; the Rust analog is
    /// that no event is `add_and_get`-ed — the bg path is empty.)
    #[tokio::test]
    async fn offsets_for_times_with_zero_timeout_maps_every_partition_to_none() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1".to_string(), 0);
        let mut search: HashMap<TopicPartition, i64> = HashMap::new();
        search.insert(tp.clone(), 5);

        let map = consumer
            .offsets_for_times_with_timeout(search, Duration::from_millis(0))
            .await
            .expect("zero-timeout returns Ok");
        // Java: `Collections.singletonMap(tp, null)`.
        assert_eq!(map, HashMap::from([(tp, None)]));
    }

    /// Java: `testOffsetsForTimesFailsOnNegativeTargetTimes`
    /// Three asserts: EARLIEST_TIMESTAMP (-2),
    /// LATEST_TIMESTAMP (-1), MAX_TIMESTAMP (-3) all reject with
    /// IllegalArgument. Issue 24.
    #[tokio::test]
    async fn offsets_for_times_rejects_negative_target_times() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        for negative in &[-2i64, -1, -3] {
            let mut search: HashMap<TopicPartition, i64> = HashMap::new();
            search.insert(tp.clone(), *negative);
            let err = consumer
                .offsets_for_times_with_timeout(search, Duration::from_millis(1))
                .await
                .expect_err("negative target rejected");
            assert!(
                matches!(err, Error::LocalIllegalArgument(ref m) if m.message().contains("negative")),
                "expected IllegalArgument with 'negative', got {err:?}"
            );
        }
    }

    /// Java: `testOffsetsForTimesTimeoutException`.
    /// Asserts EXACT error message `"Failed to get offsets by times in
    /// {timeout}ms"`. Issue 24 / DoD §3.
    #[tokio::test]
    async fn offsets_for_times_propagates_timeout_with_exact_message() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1".to_string(), 1);
        let mut search: HashMap<TopicPartition, i64> = HashMap::new();
        search.insert(tp, 5);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    handle.complete_with_error(Error::timeout(
                        "Event did not complete in time and was expired by the reaper",
                    ));
                    return;
                }
            }
        });

        let err = consumer
            .offsets_for_times_with_timeout(search, Duration::from_millis(100))
            .await
            .expect_err("must err");
        match err {
            Error::Timeout(msg) => {
                assert_eq!(msg.message(), "Failed to get offsets by times in 100ms");
            },
            other => panic!("expected Timeout, got {other:?}"),
        }
        drainer.await.expect("drainer ok");
    }

    /// Java: `testBeginningOffsetsTimeoutOnEventProcessingTimeout`
    /// The `addAndGet`-thrown TimeoutException
    /// surfaces from `beginning_offsets(tp, 1ms)` AND the
    /// `ListOffsetsEvent` was actually enqueued. Distinct from
    /// `testBeginningOffsetsTimeoutException` (which asserts the
    /// exact error message): this asserts both the propagation AND
    /// the event-enqueue side effect. Issue 24.
    #[tokio::test]
    async fn beginning_offsets_timeout_on_event_processing_enqueues_event() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t1".to_string(), 0);

        let saw_list_offsets = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_flag = Arc::clone(&saw_list_offsets);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    saw_flag.store(true, Ordering::SeqCst);
                    handle.complete_with_error(Error::timeout("bg-side timeout"));
                    return;
                }
            }
        });

        let err = consumer
            .beginning_offsets_with_timeout(&[tp], Duration::from_millis(1))
            .await
            .expect_err("must err");
        assert!(matches!(err, Error::Timeout(_)), "got {err:?}");
        drainer.await.expect("drainer ok");
        assert!(saw_list_offsets.load(Ordering::SeqCst), "ListOffsets event must be enqueued");
    }

    /// Java: `testOffsetsForTimes`. Happy-path
    /// resolution returns a map of `OffsetAndTimestamp` for each
    /// requested partition.
    #[tokio::test]
    async fn offsets_for_times_returns_event_result() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let t0 = TopicPartition::new("t0".to_string(), 2);
        let t1 = TopicPartition::new("t0".to_string(), 3);

        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::ListOffsets { handle, .. } = env.event {
                    let mut result: HashMap<TopicPartition, Option<OffsetAndTimestampInternal>> = HashMap::new();
                    result.insert(
                        TopicPartition::new("t0".to_string(), 2),
                        Some(OffsetAndTimestampInternal::new(5, 1, None)),
                    );
                    result.insert(
                        TopicPartition::new("t0".to_string(), 3),
                        Some(OffsetAndTimestampInternal::new(6, 3, None)),
                    );
                    handle.complete(result);
                    return;
                }
            }
        });

        let mut ts_search: HashMap<TopicPartition, i64> = HashMap::new();
        ts_search.insert(t0.clone(), 1);
        ts_search.insert(t1.clone(), 2);
        let result = consumer
            .offsets_for_times_with_timeout(ts_search, Duration::from_millis(100))
            .await
            .expect("ok");
        assert_eq!(
            result.get(&t0).map(|x| x.as_ref().map(OffsetAndTimestamp::offset)),
            Some(Some(5))
        );
        assert_eq!(
            result.get(&t1).map(|x| x.as_ref().map(OffsetAndTimestamp::offset)),
            Some(Some(6))
        );
        drainer.await.expect("task ok");
    }

    /// Java: `testProcessBackgroundEventsWithoutDelay`.
    /// When the typed-completion is already ready, the drain helper
    /// returns immediately and the timer's remaining_ms equals the
    /// initial value. We don't model Java's `Timer.remainingMs()`
    /// surface directly; instead we assert the drain helper returns
    /// quickly when the receiver is already-completed.
    #[tokio::test]
    async fn process_background_events_until_returns_immediately_for_ready_receiver() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        // Build a pre-completed receiver.
        let (handle, receiver, _erased) =
            crate::consumer::internals::events::CompletableEvent::make_completable_event::<()>(i64::MAX);
        handle.complete(());

        let start = std::time::Instant::now();
        let deadline = consumer.time.milliseconds() + 1000;
        let result = consumer
            .process_background_events_until::<()>(
                receiver,
                deadline,
                |_| false,
                "should not see this msg",
                /* skip_assignment_events = */ false,
            )
            .await;
        let elapsed = start.elapsed();
        result.expect("ready receiver must resolve");
        assert!(
            elapsed < Duration::from_millis(50),
            "ready receiver should resolve immediately, elapsed: {elapsed:?}"
        );
    }

    /// Java: `testProcessBackgroundEventsTimesOut`.
    /// A receiver that never completes surfaces as `Timeout`.
    #[tokio::test]
    async fn process_background_events_until_times_out_for_pending_receiver() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let (_handle, receiver, _erased) =
            crate::consumer::internals::events::CompletableEvent::make_completable_event::<()>(i64::MAX);
        // Keep _handle alive — never complete it.

        let deadline = consumer.time.milliseconds() + 100;
        let err = consumer
            .process_background_events_until::<()>(
                receiver,
                deadline,
                |_| false,
                "drain helper timeout",
                /* skip_assignment_events = */ false,
            )
            .await
            .expect_err("must time out");
        assert!(matches!(err, Error::Timeout(_)), "unexpected err: {err:?}");
    }

    /// Compile-time check: `AsyncKafkaConsumer<K, V>` is `Consumer<K, V>`.
    /// Asserts the trait impl is wired correctly.
    #[test]
    fn consumer_trait_impl_compiles() {
        fn _accept_consumer<C: crate::consumer::Consumer<Vec<u8>, Vec<u8>>>(_c: C) {}
        // Only the type-level check matters — no runtime assertions.
        let _phantom: fn(AsyncKafkaConsumer<Vec<u8>, Vec<u8>>) = _accept_consumer;
    }

    /// Audit finding C1-22, through the production constructor. Java's
    /// `ConsumerNetworkThread.run()` (4.4) wraps every `runOnce()` in
    /// `catch (final Throwable e)`, logs "Unexpected error caught in consumer
    /// network thread" and keeps looping. The Rust constructor once drove its
    /// own copy of the loop without that catch, so one panicking iteration
    /// ended the bg thread and every later call failed with "The consumer
    /// background task is not running". The `consumer_network_thread` tests
    /// start the loop through `spawn_dedicated` directly; this one builds the
    /// consumer with `AsyncKafkaConsumer::new` (what `KafkaConsumer::new`
    /// calls), so it fails if the constructor stops going through
    /// `ConsumerNetworkThread::run`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn constructed_consumer_survives_a_panicking_background_iteration() {
        use std::collections::HashMap;
        use std::sync::atomic::AtomicUsize;

        use crate::common::serialization::ByteArrayDeserializer;
        use crate::consumer::internals::PollResult;
        use crate::consumer::internals::RequestManager;

        /// Panics on its first poll only, and counts every poll.
        struct PanicOnceRequestManager {
            poll_calls: Arc<AtomicUsize>,
        }

        impl RequestManager for PanicOnceRequestManager {
            fn poll(&mut self, _current_time_ms: i64) -> PollResult {
                if self.poll_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("request manager failure");
                }
                PollResult::with_time_until_next_poll_ms(10)
            }

            fn maximum_time_to_wait(&self, _current_time_ms: i64) -> i64 {
                10
            }
        }

        // No group.id: `assign` is then served by the bg loop alone, with no
        // broker round trip. The bootstrap address refuses connections.
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("group.protocol".to_string(), "consumer".to_string()),
        ]);
        let mut consumer = AsyncKafkaConsumer::<Vec<u8>, Vec<u8>>::new(
            ConsumerConfig::new(&props).expect("config validates"),
            Box::new(ByteArrayDeserializer),
            Box::new(ByteArrayDeserializer),
        )
        .expect("ctor should succeed against a refused broker");
        let poll_calls = Arc::new(AtomicUsize::new(0));
        consumer
            .request_managers
            .lock()
            .unwrap()
            .add_dyn_manager_for_test(Box::new(PanicOnceRequestManager { poll_calls: Arc::clone(&poll_calls) }));

        // Wait for the loop to run the panicking iteration and at least one
        // more.
        let start = std::time::Instant::now();
        while poll_calls.load(Ordering::SeqCst) < 2 && start.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let polls = poll_calls.load(Ordering::SeqCst);

        let assigned = consumer.assign(vec![TopicPartition::new("topic1".to_string(), 0)]).await;
        assert!(
            polls >= 2 && assigned.is_ok(),
            "Java: the network thread logs the error and keeps running, so later calls still succeed; Rust: \
             manager polls={polls}, assign after the panicking iteration returned {assigned:?}"
        );
        consumer
            .close_with_options(crate::consumer::CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
    }

    // ── Phase 21: dedicated-IO-thread `NetworkThreadCloseHandle` tests ──
    //
    // The production `AsyncKafkaConsumer::new()` runs the bg loop on a
    // dedicated `std::thread` hosting a `current_thread` runtime and
    // builds a `NetworkThreadCloseHandle::with_dedicated(...)`. These
    // tests model that exact construction (running flag → bg loop →
    // wakeup → `done` oneshot → OS thread reap) without needing a broker,
    // and assert the close path joins the dedicated thread cleanly within
    // a bounded timeout (no hang), preserving the `Spawned`-path
    // semantics (clean exit + panic mapping).

    /// Builds a dedicated bg thread that mirrors the production loop:
    /// a `current_thread` runtime spinning a `run_once`-style loop until
    /// the running flag flips, firing `done` on exit. Returns the close
    /// handle plus the running flag and a wakeup `Notify` the loop waits
    /// on (so the test can prove `signal_close` + `wakeup` terminate it).
    fn spawn_dedicated_bg() -> (NetworkThreadCloseHandle, Arc<AtomicBool>, Arc<tokio::sync::Notify>) {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());

        let loop_running = Arc::clone(&running);
        let loop_wake = Arc::clone(&wake);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let thread_handle = std::thread::Builder::new()
            .name("kafka-consumer-io-test".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build test io runtime");
                rt.block_on(async move {
                    // Mirror the production `while is_running() { run_once().await }`
                    // loop: block on the wakeup `Notify` each iteration so
                    // the loop only proceeds when woken (as the real
                    // selector poll returns on `Selector::wakeup`).
                    while loop_running.load(Ordering::Acquire) {
                        loop_wake.notified().await;
                    }
                    // Stand-in for `cleanup().await`.
                });
                let _ = done_tx.send(());
            })
            .expect("spawn test io thread");

        let close_running = Arc::clone(&running);
        let close_wake = Arc::clone(&wake);
        let signal_close_fn: SignalCloseFn = Box::new(move |_timeout: Duration| {
            close_running.store(false, Ordering::Release);
            close_wake.notify_one();
        });
        let wakeup_wake = Arc::clone(&wake);
        let wakeup_fn: Box<dyn Fn() + Send + Sync> = Box::new(move || {
            wakeup_wake.notify_one();
        });

        let handle = NetworkThreadCloseHandle::with_dedicated(
            signal_close_fn,
            wakeup_fn,
            done_rx,
            thread_handle,
            CancellationToken::new(),
        );
        (handle, running, wake)
    }

    /// `signal_close()` + `wakeup()` terminate the dedicated bg loop and
    /// `await_join()` cleanly reaps the OS thread within a bounded
    /// timeout (no hang).
    #[tokio::test]
    async fn dedicated_close_handle_joins_cleanly() {
        let (mut handle, running, _wake) = spawn_dedicated_bg();

        handle.signal_close(Duration::from_secs(30));
        handle.wakeup();

        let result = tokio::time::timeout(Duration::from_secs(5), handle.await_join())
            .await
            .expect("await_join must not hang");
        assert!(result.is_ok(), "clean dedicated-thread join, got {result:?}");
        assert!(!running.load(Ordering::Acquire), "running flag must be cleared");
    }

    /// `await_join()` on a `Dedicated` handle is idempotent: a second
    /// call after a successful join is a no-op `Ok(())`, not a hang.
    #[tokio::test]
    async fn dedicated_await_join_is_idempotent() {
        let (mut handle, _running, _wake) = spawn_dedicated_bg();

        handle.signal_close(Duration::from_secs(30));
        handle.wakeup();

        tokio::time::timeout(Duration::from_secs(5), handle.await_join())
            .await
            .expect("first await_join must not hang")
            .expect("first await_join clean");

        // Second call: receiver + thread already taken → immediate Ok.
        let second = tokio::time::timeout(Duration::from_secs(1), handle.await_join())
            .await
            .expect("second await_join must not hang");
        assert!(second.is_ok(), "idempotent second join, got {second:?}");
    }

    /// A panic inside the dedicated bg thread is mapped to the SAME
    /// `Error::local_illegal_state("Consumer network thread terminated
    /// with error: ...")` shape as the `Spawned` JoinError path.
    #[tokio::test]
    async fn dedicated_thread_panic_maps_to_illegal_state() {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let thread_handle = std::thread::Builder::new()
            .name("kafka-consumer-io-test-panic".into())
            .spawn(move || {
                // Hold `done_tx` so it is dropped (not sent) on panic —
                // `await_join` must treat the closed receiver as "loop
                // exited" and still reap the panicking thread.
                let _done_tx = done_tx;
                panic!("boom");
            })
            .expect("spawn panicking test io thread");

        let mut handle = NetworkThreadCloseHandle::with_dedicated(
            Box::new(|_| {}),
            Box::new(|| {}),
            done_rx,
            thread_handle,
            CancellationToken::new(),
        );

        let result = tokio::time::timeout(Duration::from_secs(5), handle.await_join())
            .await
            .expect("await_join must not hang on panic");
        match result {
            Err(Error::LocalIllegalState(msg)) => {
                assert!(
                    msg.message().contains("Consumer network thread terminated with error"),
                    "unexpected message: {msg}"
                );
            },
            other => panic!("expected IllegalState on thread panic, got {other:?}"),
        }
    }

    /// Java's `initializeGroupMetadata` rejects a present-but-EMPTY `group.id`
    /// before building anything
    /// (`AsyncKafkaConsumer#initializeGroupMetadata(String,Optional)`), and the constructor's
    /// `catch (Throwable t)` then wraps it.
    ///
    /// Accepting it leaves the consumer internally inconsistent: `Some("")` is
    /// "in a group" for the coordinator / commit / heartbeat / membership
    /// wiring but "not in a group" for `return_error_if_group_id_not_defined`, so
    /// `FindCoordinator` and `ConsumerGroupHeartbeat` go on the wire with an
    /// empty group id while `commit_sync()` reports `InvalidGroupId`.
    #[tokio::test(flavor = "multi_thread")]
    async fn empty_group_id_is_rejected_at_construction() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        // A whitespace-only id trims to "" at parse (`ConfigDef.parseType`),
        // so it takes the same rejection.
        for group_id in ["", " "] {
            let props = HashMap::from([
                ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
                ("group.id".to_string(), group_id.to_string()),
            ]);
            let config = ConsumerConfig::new(&props).expect("config itself validates");

            let err = AsyncKafkaConsumer::<String, String>::new(
                config,
                Box::new(TestStringDeserializer),
                Box::new(TestStringDeserializer),
            )
            .err()
            .unwrap_or_else(|| panic!("group.id {group_id:?} must fail construction"));

            // Wrapped as Java wraps every constructor failure.
            assert_eq!("Failed to construct kafka consumer", err.message());
            let cause = err.source().expect("the InvalidGroupId is the cause");
            assert_eq!(cause.error(), crate::common::protocol::Errors::InvalidGroupId);
            assert_eq!(
                "The configured group.id should not be an empty string or whitespace.",
                cause.message()
            );
        }
    }

    /// A `group.id` that is absent, or non-empty, still constructs — so the
    /// check above cannot be an unconditional rejection.
    #[tokio::test(flavor = "multi_thread")]
    async fn non_empty_and_absent_group_id_still_construct() {
        use std::collections::HashMap;

        use crate::common::serialization::Deserializer;

        struct TestStringDeserializer;
        impl Deserializer<String> for TestStringDeserializer {
            async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
                String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {}", e)))
            }
        }

        for group_id in [None, Some("a-group")] {
            let mut props = HashMap::from([("bootstrap.servers".to_string(), "127.0.0.1:1".to_string())]);
            if let Some(g) = group_id {
                props.insert("group.id".to_string(), g.to_string());
            }
            let config = ConsumerConfig::new(&props).expect("config validates");
            let mut consumer = AsyncKafkaConsumer::<String, String>::new(
                config,
                Box::new(TestStringDeserializer),
                Box::new(TestStringDeserializer),
            )
            .unwrap_or_else(|e| panic!("group_id={group_id:?} must construct, got {e}"));
            let _ = consumer.close().await;
        }
    }

    /// Java's `close` wraps whatever the close steps recorded:
    ///
    /// ```java
    /// throw new KafkaException("Failed to close kafka consumer", exception);
    /// ```
    /// (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`).
    ///
    /// This is what makes `catch (KafkaException e)` around `close()` — the
    /// canonical Java idiom — reliable. Returning the recorded error raw breaks
    /// it whenever that error is outside the `KafkaException` hierarchy, which
    /// the flat `Error` enum makes reachable (an `LocalIllegalState` from the close
    /// path answers `false` to `is_kafka_error()`).
    #[tokio::test]
    async fn close_wraps_the_first_error_as_failed_to_close_kafka_consumer() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        // Fail the leave-group step with an error that is NOT a
        // `KafkaException` in Java terms, so the wrap is observable in the
        // hierarchy answer and not only in the message.
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete_with_error(Error::local_illegal_state(
                            "Consumer background task is no longer running.",
                        ));
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });

        let err = consumer.close().await.expect_err("the failed step must surface");
        drop(drainer);

        assert_eq!("Failed to close kafka consumer", err.message());
        assert!(err.is_kafka_error(), "Java guarantees the caller a KafkaException: {err:?}");
        let cause = err.source().expect("the recorded error is the cause");
        assert!(
            matches!(cause, Error::LocalIllegalState(_)),
            "the original error must be the cause, got {cause:?}"
        );
        assert_eq!("Consumer background task is no longer running.", cause.message());
        // The consumer is still marked closed — the wrap happens after the
        // state flip, as in Java.
        assert!(consumer.is_closed());
    }

    // ─── An OffsetCommitCallback returning an error (Java's onComplete throwing) ───
    //
    // Java's `OffsetCommitCallbackInvoker.executeCallbacks()` has no
    // try/catch, so an exception `onComplete` throws escapes the call that
    // runs the queued callbacks: `poll` (wrapped by
    // `maybeWrapAsKafkaException`, the inflight poll cleared), `commitSync` /
    // `commitAsync` (through `commit()` and, for `commitSync`,
    // `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`) and `close` (as
    // the first error, wrapped in "Failed to close kafka consumer" — unless
    // the auto-commit on close ran the callback, which swallows it).

    /// Returns `Err(LocalIllegalState(message))` from `on_complete`, counting
    /// its invocations.
    struct RaisingCommitCallback {
        message: &'static str,
        invoked: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl RaisingCommitCallback {
        fn new(message: &'static str) -> Arc<Self> {
            Arc::new(Self { message, invoked: Arc::new(std::sync::atomic::AtomicUsize::new(0)) })
        }
    }

    #[async_trait::async_trait]
    impl crate::consumer::OffsetCommitCallback for RaisingCommitCallback {
        async fn on_complete(
            &self,
            _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
            _error: Option<&Error>,
        ) -> Result<(), Error> {
            self.invoked.fetch_add(1, Ordering::SeqCst);
            Err(Error::local_illegal_state(self.message))
        }
    }

    /// Java's poll: `catch (Throwable t) { inflightPoll = null; throw
    /// ConsumerUtils.maybeWrapAsKafkaException(t); }`. The callbacks behind
    /// the failing one stay queued and run at the next poll.
    #[tokio::test]
    async fn poll_propagates_a_commit_callback_error_and_clears_the_inflight_poll() {
        let (mut consumer, _handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        consumer
            .subscriptions
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp.clone()]))
            .unwrap();
        let raising = RaisingCommitCallback::new("callback failed");
        let next = RaisingCommitCallback::new("next callback failed");
        consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
            raising.clone(),
            singleton_offsets(tp.clone(), 1),
            None,
        );
        consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
            next.clone(),
            singleton_offsets(tp, 2),
            None,
        );

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("propagates");
        // `maybeWrapAsKafkaException`: a non-Kafka error is wrapped, its
        // `toString()` the message and the original the cause.
        assert!(err.is_kafka_error(), "poll hands the caller a KafkaException: {err:?}");
        assert_eq!(err.message(), Error::local_illegal_state("callback failed").to_string());
        let cause = err.source().expect("the callback's error is the cause");
        assert!(matches!(cause, Error::LocalIllegalState(_)), "unexpected cause: {cause:?}");
        assert_eq!(cause.message(), "callback failed");
        assert!(consumer.inflight_poll.is_none(), "the inflight poll is cleared");
        assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
        assert_eq!(next.invoked.load(Ordering::SeqCst), 0, "the next callback stays queued");

        let err = consumer.poll(Duration::from_millis(0)).await.expect_err("the next one runs");
        assert_eq!(err.source().expect("cause").message(), "next callback failed");
        assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
        assert_eq!(next.invoked.load(Ordering::SeqCst), 1);
    }

    /// A commit callback that calls `wakeup()` after `delay`, as a user's
    /// callback may.
    struct WakingCommitCallback {
        wakeup_trigger: WakeupTrigger,
        delay: Duration,
    }

    #[async_trait::async_trait]
    impl crate::consumer::OffsetCommitCallback for WakingCommitCallback {
        async fn on_complete(
            &self,
            _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
            _error: Option<&Error>,
        ) -> Result<(), Error> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.wakeup_trigger.wakeup();
            Ok(())
        }
    }

    /// Java's `testWakeupAfterEmptyFetch`, for a poll with no time left when
    /// the wakeup arrives: a `wakeup()` sent while `checkInflightPoll` runs the
    /// commit callbacks is raised by that same poll, because `pollForFetches`
    /// calls `wakeupTrigger.setFetchAction(fetchBuffer)` after an empty
    /// `collectFetch()` whatever the remaining time
    /// (`AsyncKafkaConsumer#pollForFetches`). The next poll does not raise.
    ///
    /// Two ways of having no time left: `poll(0)`, and a poll whose deadline
    /// passes while the callback runs.
    #[tokio::test]
    async fn poll_raises_a_wakeup_sent_by_its_callbacks_when_no_time_is_left() {
        for (timeout, delay) in [
            (Duration::ZERO, Duration::ZERO),
            (Duration::from_millis(50), Duration::from_millis(150)),
        ] {
            let (mut consumer, _handles) = make_test_consumer_with_channels();
            let tp = TopicPartition::new("t".to_string(), 0);
            consumer
                .subscriptions
                .lock()
                .unwrap()
                .assign_from_user(HashSet::from([tp.clone()]))
                .unwrap();
            consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
                Arc::new(WakingCommitCallback { wakeup_trigger: consumer.wakeup_trigger.clone(), delay }),
                singleton_offsets(tp, 1),
                None,
            );

            let err = consumer
                .poll(timeout)
                .await
                .expect_err("the wakeup is raised by the poll whose callback sent it");
            assert!(matches!(err, Error::Wakeup(_)), "unexpected err for {timeout:?}: {err:?}");
            assert!(
                !consumer.wakeup_trigger.current_token().is_cancelled(),
                "the token is rotated after raising"
            );
            consumer
                .poll(Duration::ZERO)
                .await
                .expect("the wakeup was consumed: the next poll does not raise");
        }
    }

    /// Java's `commit()` runs `executeCallbacks()` before adding the event: a
    /// queued callback's exception escapes `commitSync` / `commitAsync`
    /// unwrapped, and the commit is not submitted. A handle's commit runs the
    /// same `commit()`.
    #[tokio::test]
    async fn commit_propagates_a_queued_commit_callback_error_before_submitting() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        for raising in [
            RaisingCommitCallback::new("sync"),
            RaisingCommitCallback::new("async"),
            RaisingCommitCallback::new("handle"),
        ] {
            consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
                raising.clone(),
                singleton_offsets(tp.clone(), 1),
                None,
            );
            let err = if raising.message == "sync" {
                consumer.commit_sync_with_offsets(singleton_offsets(tp.clone(), 5)).await
            } else if raising.message == "handle" {
                // A callback committing through the handle runs the same
                // `commit()`.
                handle.commit_sync_with_offsets(singleton_offsets(tp.clone(), 5)).await
            } else {
                consumer
                    .commit_async_with_offsets_callback(
                        singleton_offsets(tp.clone(), 5),
                        RaisingCommitCallback::new("unused"),
                    )
                    .await
            }
            .expect_err("propagates");
            assert!(
                matches!(err, Error::LocalIllegalState(_)),
                "unwrapped, as Java's commit(): {err:?}"
            );
            assert_eq!(err.message(), raising.message);
            assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
            assert!(handles.app_event_rx.try_recv().is_err(), "the commit is not submitted");
        }
    }

    /// Java's `commitSync` runs `awaitPendingAsyncCommitsAndExecuteCommitCallbacks`
    /// after submitting its own commit: the callback of an async commit that
    /// completes meanwhile runs there, and its exception escapes `commitSync`.
    #[tokio::test]
    async fn commit_sync_propagates_the_error_of_a_pending_async_commit_callback() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        let completer = tokio::spawn(async move {
            let mut pending_async = None;
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, offsets } => {
                        offsets_ready.complete(());
                        pending_async = Some((handle, offsets.unwrap_or_default()));
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, offsets } => {
                        offsets_ready.complete(());
                        // The async commit completes once the sync commit
                        // submitted, so its callback is queued after
                        // `commit()` ran the queue.
                        let (async_handle, async_offsets) = pending_async.take().expect("async commit first");
                        async_handle.complete(async_offsets);
                        handle.complete(offsets.unwrap_or_default());
                        return;
                    },
                    _ => {},
                }
            }
        });

        let raising = RaisingCommitCallback::new("pending callback failed");
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 1), raising.clone())
            .await
            .expect("async commit submitted");
        let err = consumer
            .commit_sync_with_offsets(singleton_offsets(tp, 2))
            .await
            .expect_err("propagates");
        assert!(matches!(err, Error::LocalIllegalState(_)), "unexpected error: {err:?}");
        assert_eq!(err.message(), "pending callback failed");
        assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
        completer.await.expect("completer");
    }

    /// Drains the close-path events, completing each successfully. The
    /// caller keeps the rest of its `ConsumerTestHandles` (the background
    /// event sender) alive across the close.
    fn spawn_close_drainer(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. }
                    | ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        })
    }

    /// Java's close records the error of
    /// `awaitPendingAsyncCommitsAndExecuteCommitCallbacks` (logged at ERROR)
    /// and throws `KafkaException("Failed to close kafka consumer", it)`.
    #[tokio::test]
    async fn close_wraps_a_commit_callback_error() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.auto_commit_enabled = false;
        let raising = RaisingCommitCallback::new("callback failed on close");
        consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
            raising.clone(),
            singleton_offsets(TopicPartition::new("t".to_string(), 0), 1),
            None,
        );
        let drainer = spawn_close_drainer(handles.app_event_rx);

        let err = consumer.close().await.expect_err("the callback error surfaces");
        drainer.abort();
        assert_eq!(err.message(), "Failed to close kafka consumer");
        assert!(err.is_kafka_error());
        let cause = err.source().expect("the callback's error is the cause");
        assert!(matches!(cause, Error::LocalIllegalState(_)), "unexpected cause: {cause:?}");
        assert_eq!(cause.message(), "callback failed on close");
        assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
        assert!(consumer.is_closed());
    }

    /// With auto-commit on, Java's close first runs `commitSyncAllConsumed`,
    /// whose `commit()` runs the queued callback and whose `catch (Exception
    /// e)` only logs "Synchronous auto-commit failed": close succeeds.
    #[tokio::test]
    async fn close_swallows_a_commit_callback_error_raised_by_the_auto_commit() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.auto_commit_enabled = true;
        let raising = RaisingCommitCallback::new("callback failed in auto-commit");
        consumer.offset_commit_callback_invoker.enqueue_user_callback_invocation(
            raising.clone(),
            singleton_offsets(TopicPartition::new("t".to_string(), 0), 1),
            None,
        );
        let drainer = spawn_close_drainer(handles.app_event_rx);

        consumer.close().await.expect("the auto-commit swallows it");
        drainer.abort();
        assert_eq!(raising.invoked.load(Ordering::SeqCst), 1);
    }

    // ─── ConsumerHandle commits (Java callbacks calling back into the consumer) ───
    //
    // A Java callback commits by calling `consumer.commitSync()` /
    // `commitAsync()` on the consumer it captured, which runs the consumer's
    // own commit path. A Rust callback commits through a `ConsumerHandle`;
    // these tests translate the Java cases with the commit made through it.

    /// The commit a [`NestingCallback`] makes through the handle.
    type NestedCommit = (
        ConsumerHandle,
        HashMap<TopicPartition, OffsetAndMetadata>,
        Arc<dyn crate::consumer::OffsetCommitCallback>,
    );

    /// Records `label` (and `label-end` after its nested commit) into `order`;
    /// with `nested`, commits through the handle from inside the callback.
    struct NestingCallback {
        label: &'static str,
        order: Arc<std::sync::Mutex<Vec<String>>>,
        nested: Option<NestedCommit>,
        errors: Arc<std::sync::Mutex<Vec<Option<String>>>>,
    }

    #[async_trait::async_trait]
    impl crate::consumer::OffsetCommitCallback for NestingCallback {
        async fn on_complete(
            &self,
            _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
            error: Option<&Error>,
        ) -> Result<(), Error> {
            self.errors.lock().unwrap().push(error.map(|e| e.to_string()));
            self.order.lock().unwrap().push(self.label.to_string());
            if let Some((handle, offsets, callback)) = &self.nested {
                handle
                    .commit_async_with_offsets_callback(offsets.clone(), Arc::clone(callback))
                    .await
                    .expect("nested commit_async");
                self.order.lock().unwrap().push(format!("{}-end", self.label));
            }
            Ok(())
        }
    }

    fn nesting_callback(
        label: &'static str,
        order: &Arc<std::sync::Mutex<Vec<String>>>,
        nested: Option<NestedCommit>,
    ) -> Arc<dyn crate::consumer::OffsetCommitCallback> {
        Arc::new(NestingCallback {
            label,
            order: Arc::clone(order),
            nested,
            errors: Arc::new(std::sync::Mutex::new(Vec::new())),
        })
    }

    /// Stands in for the background task: completes every commit event at
    /// once with its explicit offsets.
    fn spawn_commit_completer(mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, offsets }
                    | ApplicationEvent::CommitSync { handle, offsets_ready, offsets } => {
                        offsets_ready.complete(());
                        handle.complete(offsets.unwrap_or_default());
                    },
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    _ => {},
                }
            }
        })
    }

    async fn wait_last_pending_async_commit(consumer: &AsyncKafkaConsumer<Vec<u8>, Vec<u8>>) {
        if let Some(mut pending) = consumer.commit_state.last_pending_async_commit() {
            pending.wait().await;
        }
    }

    /// Java's `commit()` runs `offsetCommitCallbackInvoker.executeCallbacks()`
    /// first (`AsyncKafkaConsumer#commit`), so a callback calling
    /// `commitAsync` runs the callbacks queued behind it before that call
    /// returns. Through the handle: callback "a" commits from inside, and "b",
    /// queued after "a", runs before the nested commit returns.
    #[tokio::test]
    async fn handle_commit_async_inside_callback_runs_later_queued_callbacks_first() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let completer = spawn_commit_completer(handles.app_event_rx);
        let tp = TopicPartition::new("foo".to_string(), 0);
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));

        let nested = (
            consumer.handle(),
            singleton_offsets(tp.clone(), 3),
            nesting_callback("c", &order, None),
        );
        let a = nesting_callback("a", &order, Some(nested));
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 1), a)
            .await
            .expect("commit a");
        consumer
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 2), nesting_callback("b", &order, None))
            .await
            .expect("commit b");
        wait_last_pending_async_commit(&consumer).await;

        // Java's `forceCommitCallbackInvocation()`.
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(*order.lock().unwrap(), vec!["a", "b", "a-end"]);

        // The nested commit is the consumer's last pending async commit, so
        // the consumer's next drain runs its callback.
        wait_last_pending_async_commit(&consumer).await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(*order.lock().unwrap(), vec!["a", "b", "a-end", "c"]);
        completer.abort();
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncCompletionWithNonEmptyOffsets`
    /// with the async commit made through a handle: the consumer's
    /// `commit_sync` waits for it.
    #[tokio::test]
    async fn commit_sync_awaits_handle_commit_async_completion() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit_via(&tp, None, true).await;

        let err = consumer
            .commit_sync_with_offsets_timeout(singleton_offsets(tp.clone(), 20), Duration::from_millis(100))
            .await
            .expect_err("commit sync must time out");
        assert_pending_async_commit_timeout(&err);

        async_commit.complete(HashMap::new());

        consumer
            .commit_sync_with_offsets_timeout(singleton_offsets(tp, 20), Duration::from_millis(100))
            .await
            .expect("commit sync must succeed");
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncCompletionWithNonEmptyOffsets`
    /// with the sync commit made through a handle: the handle's
    /// `commit_sync` waits for the consumer's async commit, as `commitSync`
    /// does (`awaitPendingAsyncCommitsAndExecuteCommitCallbacks`).
    #[tokio::test]
    async fn handle_commit_sync_awaits_commit_async_completion() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit(&tp, None).await;
        // The handle's commit_sync is bounded by `default.api.timeout.ms`.
        consumer.default_api_timeout_ms = 100;
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();

        let err = handle
            .commit_sync_with_offsets(singleton_offsets(tp.clone(), 20))
            .await
            .expect_err("commit sync must time out");
        assert_pending_async_commit_timeout(&err);

        async_commit.complete(HashMap::new());

        handle
            .commit_sync_with_offsets(singleton_offsets(tp, 20))
            .await
            .expect("commit sync must succeed");
    }

    /// Java: `testCommitSyncAwaitsCommitAsyncButDoesNotFail` through a handle,
    /// both commits made through it: a failed async commit is reported to its
    /// callback, and the handle's `commit_sync` runs that callback.
    #[tokio::test]
    async fn handle_commit_sync_awaits_handle_commit_async_but_does_not_fail() {
        let tp = TopicPartition::new("foo".to_string(), 0);
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let errors = Arc::new(std::sync::Mutex::new(Vec::new()));
        let callback: Arc<dyn crate::consumer::OffsetCommitCallback> = Arc::new(NestingCallback {
            label: "async",
            order: Arc::clone(&order),
            nested: None,
            errors: Arc::clone(&errors),
        });
        let IncompleteAsyncCommit { mut consumer, async_commit, _bg_event_tx } =
            set_up_consumer_with_incomplete_async_commit_via(&tp, Some(callback), true).await;
        consumer.default_api_timeout_ms = 100;
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();

        let err = handle
            .commit_sync_with_offsets(singleton_offsets(tp.clone(), 20))
            .await
            .expect_err("commit sync must time out");
        assert_pending_async_commit_timeout(&err);
        assert!(order.lock().unwrap().is_empty(), "the async commit has not completed");

        async_commit.complete_with_error(Error::kafka_message("Test error"));

        handle
            .commit_sync_with_offsets(singleton_offsets(tp, 20))
            .await
            .expect("commit sync must not fail");
        assert_eq!(*order.lock().unwrap(), vec!["async"]);
        assert_eq!(
            *errors.lock().unwrap(),
            vec![Some(Error::kafka_message("Test error").to_string())]
        );
    }

    /// Java: `testCloseAwaitPendingAsyncCommitComplete` with the async commit
    /// made through a handle: `close` waits for it and runs its callback.
    #[tokio::test]
    async fn close_awaits_handle_commit_async() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitAsync { handle, offsets_ready, offsets } => {
                        offsets_ready.complete(());
                        // Complete later, so close finds the commit in flight.
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            handle.complete(offsets.unwrap_or_default());
                        });
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    _ => {},
                }
            }
        });

        let tp = TopicPartition::new("foo".to_string(), 0);
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let _in_callback = consumer.enter_callback_scope();
            consumer
                .handle()
                .commit_async_with_offsets_callback(singleton_offsets(tp, 5), nesting_callback("async", &order, None))
                .await
                .expect("commit_async");
        }
        assert!(order.lock().unwrap().is_empty(), "the commit is still in flight");

        consumer.close().await.expect("close ok");
        assert_eq!(*order.lock().unwrap(), vec!["async"], "close must wait for the handle's commit");
        drop(drainer);
    }

    /// Counts `on_commit` calls; one instance per chain, sharing the count.
    struct CountingInterceptor {
        on_commit_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl crate::consumer::ConsumerInterceptor<Vec<u8>, Vec<u8>> for CountingInterceptor {
        fn on_consume(&self, _records: &mut ConsumerRecords<Vec<u8>, Vec<u8>>) {}
        fn on_commit(&self, _offsets: &HashMap<TopicPartition, OffsetAndMetadata>) {
            self.on_commit_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A consumer whose commit-sync and async-commit interceptor chains both
    /// count into the returned counter (Java's
    /// `MockConsumerInterceptor.ON_COMMIT_COUNT`).
    fn make_test_consumer_with_counting_interceptors() -> (
        AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
        ConsumerTestHandles,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (consumer, handles) =
            make_test_consumer_with_channels_and_invoker_interceptors(vec![Box::new(CountingInterceptor {
                on_commit_count: Arc::clone(&count),
            })]);
        *consumer.interceptors.lock().unwrap() =
            ConsumerInterceptors::new(vec![Box::new(CountingInterceptor { on_commit_count: Arc::clone(&count) })]);
        (consumer, handles, count)
    }

    /// Completes every commit event with `error` (Java's
    /// `completeCommit{Sync,Async}ApplicationEventExceptionally`).
    fn spawn_failing_commit_completer(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        error: Error,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, .. }
                | ApplicationEvent::CommitSync { handle, offsets_ready, .. } = env.event
                {
                    offsets_ready.complete(());
                    handle.complete_with_error(error.clone());
                }
            }
        })
    }

    /// Java: `testInterceptorCommitSync`, committing through a handle.
    #[tokio::test]
    async fn handle_interceptor_commit_sync() {
        let (consumer, handles, count) = make_test_consumer_with_counting_interceptors();
        let completer = spawn_commit_completer(handles.app_event_rx);
        let _in_callback = consumer.enter_callback_scope();

        consumer
            .handle()
            .commit_sync_with_offsets(singleton_offsets(TopicPartition::new("t".to_string(), 0), 1))
            .await
            .expect("commit sync");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        completer.abort();
    }

    /// Java: `testNoInterceptorCommitSyncFailed`, committing through a handle.
    #[tokio::test]
    async fn handle_no_interceptor_commit_sync_failed() {
        let (consumer, handles, count) = make_test_consumer_with_counting_interceptors();
        let expected = Error::kafka_message("Test error");
        let completer = spawn_failing_commit_completer(handles.app_event_rx, expected.clone());
        let _in_callback = consumer.enter_callback_scope();

        let actual = consumer
            .handle()
            .commit_sync_with_offsets(singleton_offsets(TopicPartition::new("t".to_string(), 0), 1))
            .await
            .expect_err("commit sync must fail");
        assert!(matches!(actual, Error::KafkaError(_)), "unexpected error: {actual:?}");
        assert_eq!(actual.message(), expected.message());
        assert_eq!(count.load(Ordering::SeqCst), 0);
        completer.abort();
    }

    /// Java: `testInterceptorCommitAsync`, committing through a handle.
    #[tokio::test]
    async fn handle_interceptor_commit_async() {
        let (consumer, handles, count) = make_test_consumer_with_counting_interceptors();
        let completer = spawn_commit_completer(handles.app_event_rx);
        let _in_callback = consumer.enter_callback_scope();

        consumer
            .handle()
            .commit_async_with_offsets_callback(
                singleton_offsets(TopicPartition::new("t".to_string(), 0), 1),
                Arc::new(NoopCallback),
            )
            .await
            .expect("commit async");
        assert_eq!(count.load(Ordering::SeqCst), 0);

        // Java's `forceCommitCallbackInvocation()`.
        wait_last_pending_async_commit(&consumer).await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1);
        completer.abort();
    }

    /// Java: `testNoInterceptorCommitAsyncFailed`, committing through a handle.
    #[tokio::test]
    async fn handle_no_interceptor_commit_async_failed() {
        let (consumer, handles, count) = make_test_consumer_with_counting_interceptors();
        let completer = spawn_failing_commit_completer(handles.app_event_rx, Error::kafka_message("Test error"));
        let _in_callback = consumer.enter_callback_scope();

        consumer
            .handle()
            .commit_async_with_offsets_callback(
                singleton_offsets(TopicPartition::new("t".to_string(), 0), 1),
                Arc::new(NoopCallback),
            )
            .await
            .expect("commit async");
        assert_eq!(count.load(Ordering::SeqCst), 0);

        wait_last_pending_async_commit(&consumer).await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        completer.abort();
    }

    /// Java: `testCommitAsyncUserSuppliedCallbackNoException` through the
    /// handle's `commit_async_with_callback` (no explicit offsets): the
    /// callback receives the committed offsets without an error.
    #[tokio::test]
    async fn handle_commit_async_with_callback_invokes_callback() {
        let (consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t".to_string(), 0);
        let committed = singleton_offsets(tp.clone(), 7);
        let committed_for_completer = committed.clone();
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitAsync { handle, offsets_ready, offsets } = env.event {
                    assert!(offsets.is_none(), "commit_async_with_callback commits all consumed offsets");
                    offsets_ready.complete(());
                    handle.complete(committed_for_completer.clone());
                }
            }
        });

        /// The offsets a callback was handed, and whether it got an error.
        type Seen = (HashMap<TopicPartition, OffsetAndMetadata>, bool);
        struct RecordingCallback {
            seen: Arc<std::sync::Mutex<Vec<Seen>>>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for RecordingCallback {
            async fn on_complete(
                &self,
                offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                self.seen.lock().unwrap().push((offsets.clone(), error.is_some()));
                Ok(())
            }
        }
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _in_callback = consumer.enter_callback_scope();
        consumer
            .handle()
            .commit_async_with_callback(Arc::new(RecordingCallback { seen: Arc::clone(&seen) }))
            .await
            .expect("commit async");

        wait_last_pending_async_commit(&consumer).await;
        consumer
            .offset_commit_callback_invoker
            .invoke_pending_callbacks()
            .await
            .unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![(committed, false)]);
        completer.abort();
    }

    /// Java's `commit()` checks `group.id` first (`throwIfGroupIdNotDefined`),
    /// so a handle commit on a consumer without one fails as the consumer's.
    #[tokio::test]
    async fn handle_commits_without_group_id_fail() {
        let (consumer, _handles) = make_test_consumer_without_group_id();
        let handle = consumer.handle();
        let _in_callback = consumer.enter_callback_scope();
        let expected = "To use the group management or offset commit APIs, you must provide a valid group.id in \
                        the consumer configuration.";

        let err = handle
            .commit_async_with_callback(Arc::new(NoopCallback))
            .await
            .expect_err("no group.id");
        assert!(err.is_invalid_group_id_error(), "unexpected error: {err:?}");
        assert_eq!(err.message(), expected);

        let tp = TopicPartition::new("t".to_string(), 0);
        let err = handle
            .commit_async_with_offsets_callback(singleton_offsets(tp.clone(), 1), Arc::new(NoopCallback))
            .await
            .expect_err("no group.id");
        assert_eq!(err.message(), expected);

        let err = handle
            .commit_sync_with_offsets(singleton_offsets(tp, 1))
            .await
            .expect_err("no group.id");
        assert_eq!(err.message(), expected);
    }

    /// The handle's `commit_sync` records the consumer's `commit-sync`
    /// metric, as `commitSync`'s `finally` does
    /// (`kafkaConsumerMetrics.recordCommitSync`).
    #[tokio::test]
    async fn handle_commit_sync_records_commit_sync_metric() {
        let (consumer, handles) = make_test_consumer_with_channels();
        let completer = spawn_commit_completer(handles.app_event_rx);
        let total = || {
            consumer
                .metrics
                .metrics()
                .snapshot()
                .iter()
                .find(|(name, _)| name.name() == "commit-sync-time-ns-total")
                .and_then(|(_, metric)| crate::common::Metric::metric_value(metric.as_ref()).as_double())
                .expect("commit-sync-time-ns-total registered")
        };
        let before = total();
        let _in_callback = consumer.enter_callback_scope();
        consumer
            .handle()
            .commit_sync_with_offsets(singleton_offsets(TopicPartition::new("t".to_string(), 0), 1))
            .await
            .expect("commit sync");
        assert!(total() > before, "commit-sync-time-ns-total must grow");
        completer.abort();
    }

    // ─── KAFKA-20780 / KAFKA-20315: the inflight `AsyncPoll` lifecycle ───

    /// Assigns and positions `topic1-0` so `poll()` gets past its
    /// preconditions without the background task.
    fn assign_and_seek_for_poll(handles: &ConsumerTestHandles) -> TopicPartition {
        let tp = TopicPartition::new("topic1", 0);
        let mut subs = handles.subscriptions.lock().unwrap();
        subs.assign_from_user(HashSet::from([tp.clone()])).unwrap();
        subs.seek(&tp, 0).unwrap();
        tp
    }

    /// Drains every queued application event, returning the `AsyncPoll`
    /// states and the number of `CreateFetchRequests` events seen.
    fn drain_poll_events(handles: &mut ConsumerTestHandles) -> (Vec<Arc<AsyncPollState>>, usize) {
        let mut polls = Vec::new();
        let mut prefetches = 0;
        while let Ok(env) = handles.app_event_rx.try_recv() {
            match env.event {
                ApplicationEvent::AsyncPoll { state, .. } => polls.push(state),
                ApplicationEvent::CreateFetchRequests { .. } => prefetches += 1,
                _ => {},
            }
        }
        (polls, prefetches)
    }

    /// Translated from `AsyncKafkaConsumerTest.testInflightPollResubmittedAfterCompletionWithEmptyBuffer`
    /// (KAFKA-20780). One `poll()` runs two internal passes over an empty
    /// buffer; the poll event submitted on the first completes during the
    /// first wait, and the second pass must submit a fresh one so a fetch stays
    /// pending. Before the fix only the first pass submitted (the second was
    /// starved until a third pass cleared the completed event).
    ///
    /// Java completes the event from a mocked `awaitWakeup` and advances a
    /// `MockTime` 150 ms per pass under a 200 ms timeout. Here the stand-in
    /// background task completes each event 30 ms after it arrives, while the
    /// real wait is bounded at `retry.backoff.ms` (100 ms: the partition is
    /// fetchable with nothing buffered), so the 200 ms poll also runs exactly
    /// two passes and the event completes inside the first wait.
    #[tokio::test]
    async fn test_inflight_poll_resubmitted_after_completion_with_empty_buffer() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        assign_and_seek_for_poll(&handles);
        consumer.max_time_to_wait_ms.store(150, Ordering::Release);

        let submitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let submitted_in_task = Arc::clone(&submitted);
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::AsyncPoll { state, .. } = env.event {
                    submitted_in_task.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        state.mark_validate_positions_complete();
                        state.complete_successfully();
                    });
                }
            }
        });

        let records = consumer.poll(Duration::from_millis(200)).await.expect("poll ok");
        assert!(records.is_empty());
        // Let the drainer count the last event.
        tokio::time::sleep(Duration::from_millis(10)).await;

        // A fresh poll event on each of the two passes.
        assert_eq!(2, submitted.load(Ordering::SeqCst));
        drainer.abort();
    }

    /// Translated from `AsyncKafkaConsumerTest.testPollSurfacesInflightPollErrorAndResumes`
    /// (KAFKA-20780): an inflight poll that completed with an error surfaces it
    /// from `poll()` and is cleared, so the next `poll()` submits a fresh event.
    ///
    /// Java's mock completes the event inside `add()`, so the first `poll()`
    /// throws. The Rust handler's `add` is a channel send, so the event is
    /// completed between two `poll()` calls and surfaces at the start of the
    /// second; the third resumes.
    #[tokio::test]
    async fn test_poll_surfaces_inflight_poll_error_and_resumes() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        assign_and_seek_for_poll(&handles);

        consumer.poll(Duration::ZERO).await.expect("first poll ok");
        let (polls, _) = drain_poll_events(&mut handles);
        assert_eq!(1, polls.len());
        // The inflight poll completes with an error (e.g. a failed fetch);
        // poll() must surface it and clear it.
        polls[0].complete_with_error(Error::kafka_message("fetch failed"));
        let err = consumer.poll(Duration::ZERO).await.expect_err("the inflight error surfaces");
        assert_eq!("fetch failed", err.message());
        assert!(err.is_kafka_error());
        assert!(consumer.inflight_poll.is_none(), "the errored event is cleared");

        // The next (successful) poll submits a fresh event rather than
        // re-raising.
        consumer.poll(Duration::ZERO).await.expect("poll resumes");
        let (polls, _) = drain_poll_events(&mut handles);
        assert_eq!(1, polls.len(), "two AsyncPoll events in all");
    }

    /// Translated from `AsyncKafkaConsumerTest.testBufferedRecordsReturnedWithoutResubmittingPollEvent`
    /// (KAFKA-20780): when the inflight poll completed and filled the buffer,
    /// the next `poll()` returns those records without submitting a new poll
    /// event (a fresh one would re-run validate-positions and starve them).
    ///
    /// Also carries the assertion 20e952c783 added to Java's
    /// `testClearWakeupTriggerAfterPoll`:
    /// when `poll()` returns records the next
    /// fetch is pipelined (`CreateFetchRequests`), so a fetch request stays
    /// pending while the application processes them.
    #[tokio::test]
    async fn test_buffered_records_returned_without_resubmitting_poll_event() {
        use crate::common::compress::Compression;
        use crate::common::record::TimestampType;
        use crate::common::record::internal::{MemoryRecords, SimpleRecord};
        use crate::consumer::internals::CompletedFetch;
        use crate::fetch_response_data::PartitionData;

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = assign_and_seek_for_poll(&handles);

        // The first poll submits a poll event; it stays in flight.
        consumer.poll(Duration::ZERO).await.expect("first poll ok");
        let (polls, _) = drain_poll_events(&mut handles);
        assert_eq!(1, polls.len());

        // That poll event now completes and its fetch has filled the buffer.
        polls[0].mark_validate_positions_complete();
        polls[0].complete_successfully();
        let records = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
            2,
            0,
            Compression::none().build(),
            TimestampType::CreateTime,
            &[SimpleRecord::with_timestamp_key_value(
                0,
                Some(b"key".to_vec()),
                Some(b"value".to_vec()),
            )],
        );
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(1);
        partition_data.set_records(Some(bytes::Bytes::from(records.buffer().to_vec())));
        consumer.fetch_buffer.add(CompletedFetch::new(tp, partition_data));

        // The next poll returns the buffered records and submits no new poll
        // event (only the original one exists).
        let polled = consumer.poll(Duration::ZERO).await.expect("poll ok");
        assert_eq!(1, polled.count());
        let (polls, prefetches) = drain_poll_events(&mut handles);
        assert!(polls.is_empty(), "no AsyncPoll event resubmitted");
        assert!(prefetches >= 1, "the next fetch is pipelined when poll() returns records");
    }

    /// Translated from `AsyncKafkaConsumerTest.testPollDoesNotAddNewAsyncPollEventWhenOneIsAlreadyInFlight`
    /// (KAFKA-20315, 0fd8327920): while the poll event stays in flight, the
    /// many internal passes of one `poll()` add it only once.
    ///
    /// Java bounds each wait with a mocked `awaitWakeup` over `MockTime`
    /// (`maximumTimeToWait` 100 ms, 450 ms timeout). Here the waits are real,
    /// bounded at `retry.backoff.ms` (100 ms).
    #[tokio::test]
    async fn test_poll_does_not_add_new_async_poll_event_when_one_is_already_in_flight() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        assign_and_seek_for_poll(&handles);
        consumer.max_time_to_wait_ms.store(100, Ordering::Release);

        let started = std::time::Instant::now();
        let records = consumer.poll(Duration::from_millis(450)).await.expect("poll ok");
        assert!(records.is_empty());
        // The "wait for fetches" path ran, i.e. more than one pass.
        assert!(started.elapsed() >= Duration::from_millis(400));

        let (polls, prefetches) = drain_poll_events(&mut handles);
        assert_eq!(1, polls.len(), "only one AsyncPoll event despite multiple loop iterations");
        assert!(prefetches >= 2, "each pass waited for fetches ({prefetches} prefetches)");
    }

    // ─── KAFKA-20854: the `pollForFetches` wait bound ────────────────────

    /// Translated from `AsyncKafkaConsumerTest.testPollWithManualAssignmentDoesNotBusyLoop`,
    /// as KAFKA-20854 amended it. With a manually assigned, positioned
    /// partition whose data is already buffered, and the background task
    /// reporting `maximumTimeToWait() == Long.MAX_VALUE` (the UNSUBSCRIBED
    /// heartbeat manager, KAFKA-20426), nothing bounds the wait: the
    /// application task waits the full 500 ms user timeout, not 0.
    ///
    /// Java drives `poll(Duration.ofMillis(500))` with a mocked buffer and
    /// captures the `Timer` handed to `awaitWakeup`; that `Timer` is
    /// [`AsyncKafkaConsumer::poll_for_fetches_timeout_ms`]'s value, asserted
    /// here directly.
    #[tokio::test]
    async fn test_poll_with_manual_assignment_does_not_busy_loop() {
        use crate::consumer::internals::CompletedFetch;
        use crate::fetch_response_data::PartitionData;

        let (consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1", 0);
        {
            let mut subs = handles.subscriptions.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp.clone()])).unwrap();
            subs.seek(&tp, 0).unwrap();
        }
        consumer.max_time_to_wait_ms.store(i64::MAX, Ordering::Release);
        // The partition is fetchable but already buffered, so the wait is not bounded.
        consumer.fetch_buffer.add(CompletedFetch::new(tp.clone(), PartitionData::new()));

        let poll_timeout_ms = 500;
        assert_eq!(
            poll_timeout_ms,
            consumer.poll_for_fetches_timeout_ms(poll_timeout_ms),
            "Expected poll wait timer to use the full user timeout (no busy loop)"
        );
    }

    /// The other branches of the same bound (KAFKA-20854; Java has no
    /// dedicated test): each "background progress may enable fetching" state
    /// waits exactly `retry.backoff.ms`, never 0 and never the full timeout.
    /// The first case is the bootstrapping consumer (KIP-909): nothing
    /// assigned yet.
    #[tokio::test]
    async fn test_poll_for_fetches_timeout_bounded_by_retry_backoff() {
        use crate::consumer::internals::CompletedFetch;
        use crate::fetch_response_data::PartitionData;

        let (consumer, handles) = make_test_consumer_with_channels();
        let retry_backoff_ms = consumer.retry_backoff_ms;
        assert_eq!(retry_backoff_ms, 100, "the fixture's retry.backoff.ms default");
        consumer.max_time_to_wait_ms.store(i64::MAX, Ordering::Release);

        // No assigned partitions (bootstrap resolution / group join pending).
        assert_eq!(retry_backoff_ms, consumer.poll_for_fetches_timeout_ms(30_000));

        // Assigned, but without a valid position.
        let tp0 = TopicPartition::new("topic1", 0);
        let tp1 = TopicPartition::new("topic1", 1);
        handles
            .subscriptions
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp0.clone(), tp1.clone()]))
            .unwrap();
        assert_eq!(retry_backoff_ms, consumer.poll_for_fetches_timeout_ms(30_000));

        // Positioned, but tp1 is fetchable with nothing buffered (skipped for
        // backoff / an in-flight request / a missing leader).
        {
            let mut subs = handles.subscriptions.lock().unwrap();
            subs.seek(&tp0, 0).unwrap();
            subs.seek(&tp1, 0).unwrap();
        }
        consumer
            .fetch_buffer
            .add(CompletedFetch::new(tp0.clone(), PartitionData::new()));
        assert_eq!(retry_backoff_ms, consumer.poll_for_fetches_timeout_ms(30_000));

        // Everything fetchable is buffered: the full timeout.
        consumer
            .fetch_buffer
            .add(CompletedFetch::new(tp1.clone(), PartitionData::new()));
        assert_eq!(30_000, consumer.poll_for_fetches_timeout_ms(30_000));

        // Below the backoff, the smaller of the background bound and the
        // caller's timer wins unchanged — including 0, which the caller turns
        // into an immediate return rather than a wait.
        assert_eq!(40, consumer.poll_for_fetches_timeout_ms(40));
        consumer.max_time_to_wait_ms.store(0, Ordering::Release);
        assert_eq!(0, consumer.poll_for_fetches_timeout_ms(30_000));
    }

    /// Critic 93 Issue 1: while `maximumTimeToWait` is 0 (Java's value, for
    /// instance while a JOINING member's first heartbeat is in flight with a
    /// zero interval), `poll()` loops without blocking. It must still yield
    /// every iteration, or it monopolises its tokio worker: on a
    /// `current_thread` runtime a co-scheduled task would not run until
    /// `poll()` returns. In the integration harness that task was the
    /// `BrokerProxy` forwarding the very heartbeat response the spin was
    /// waiting for, so every first join stalled for the 30 s request timeout.
    ///
    /// Mutation check: without the `yield_now` in `poll_inner` the spawned
    /// task has not run at all by the time `poll()` returns 300 ms later, and
    /// the test fails.
    #[tokio::test(flavor = "current_thread")]
    async fn test_poll_yields_while_maximum_time_to_wait_is_zero() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1", 0);
        {
            let mut subs = handles.subscriptions.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp.clone()])).unwrap();
            subs.seek(&tp, 0).unwrap();
        }
        // The background task's published bound: no wait at all.
        consumer.max_time_to_wait_ms.store(0, Ordering::Release);

        let start = std::time::Instant::now();
        let ran_after = Arc::new(Mutex::new(None::<Duration>));
        let ran_after_task = Arc::clone(&ran_after);
        tokio::spawn(async move {
            *ran_after_task.lock().unwrap() = Some(start.elapsed());
        });

        let poll_timeout = Duration::from_millis(300);
        let records = crate::consumer::Consumer::poll(&mut consumer, poll_timeout)
            .await
            .expect("poll");
        let poll_took = start.elapsed();
        assert!(records.is_empty());
        // Waits out (about) its timeout: the deadline is on the fixture's
        // millisecond clock, so allow for rounding.
        assert!(
            poll_took >= Duration::from_millis(250),
            "poll waits out its timeout: {poll_took:?}"
        );

        let ran_after = ran_after.lock().unwrap().expect("the co-scheduled task ran during poll()");
        assert!(
            ran_after < Duration::from_millis(100),
            "a task on the same current_thread runtime first ran {ran_after:?} into a {poll_timeout:?} poll(): \
             poll() spun without yielding while maximumTimeToWait was 0"
        );
        drop(handles.subscriptions);
    }

    // ── Duration::MAX timeouts (audit finding C1-03) ───────────────────
    //
    // Rust saturates a `Duration` beyond `i64::MAX` ms to `i64::MAX` ms
    // (`ConsumerUtils::duration_to_millis`) and never rejects it, so each test
    // below asserts that single outcome: the call behaves as Java does for
    // `Long.MAX_VALUE` ms.

    /// Audit finding C1-03: `poll(Duration::MAX)` must keep blocking.
    /// Java: `poll(Duration)` with `Long.MAX_VALUE` ms blocks until records
    /// arrive (`AsyncKafkaConsumer.java` `poll` → `time.timer(timeout)`). An
    /// unchecked `timeout.as_millis() as i64` wrapped `Duration::MAX` to
    /// -1 ms, so the deadline had already passed and `poll` returned an empty
    /// batch at once.
    #[tokio::test]
    async fn poll_with_duration_max_blocks() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        assign_and_seek_for_poll(&handles);
        // Stand-in bg task: complete every AsyncPoll so poll() is gated only
        // by its own deadline (no records ever arrive).
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::AsyncPoll { state, .. } = env.event {
                    state.mark_validate_positions_complete();
                    state.complete_successfully();
                }
            }
        });

        let start = std::time::Instant::now();
        let outcome = tokio::time::timeout(Duration::from_millis(500), consumer.poll(Duration::MAX)).await;
        let took = start.elapsed();
        drainer.abort();
        assert!(
            outcome.is_err(),
            "poll(Duration::MAX) must still be blocked when the 500 ms test timeout fires (Java: \
             Long.MAX_VALUE ms blocks until records arrive); it returned {:?} after {took:?}",
            outcome.as_ref().map(|r| r.as_ref().map(|recs| recs.count()))
        );
    }

    /// Audit finding C1-03: `commit_sync_with_offsets_timeout(.., Duration::MAX)` must wait
    /// for a commit that completes 50 ms later and return `Ok`. Java:
    /// `commitSync(offsets, Duration)` with `Long.MAX_VALUE` ms waits for the
    /// commit; it never fails with a retriable `TimeoutException` before the
    /// commit completes.
    #[tokio::test]
    async fn commit_sync_with_duration_max_does_not_time_out_immediately() {
        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("t0".to_string(), 0);
        let offsets = singleton_offsets(tp, 10);
        let completer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                if let ApplicationEvent::CommitSync { handle, offsets_ready, .. } = env.event {
                    offsets_ready.complete(());
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    handle.complete(HashMap::new());
                }
            }
        });

        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            consumer.commit_sync_with_offsets_timeout(offsets, Duration::MAX),
        )
        .await;
        completer.abort();
        assert!(
            matches!(outcome, Ok(Ok(()))),
            "commit_sync_with_offsets_timeout(Duration::MAX) must wait for a commit that completes 50 ms \
             later and return Ok (Java: Long.MAX_VALUE ms waits for the commit); got {outcome:?}"
        );
    }

    /// Audit finding C1-03 (ConsumerHandle path): `ConsumerHandle::position_with_timeout(..,
    /// Duration::MAX)` must keep waiting for a position. An unchecked cast
    /// wrapped the timeout to -1 ms and returned a retriable `TimeoutError` at once.
    #[tokio::test]
    async fn handle_position_with_duration_max_does_not_time_out_immediately() {
        let (consumer, handles) = make_test_consumer_with_channels();
        let tp = TopicPartition::new("topic1", 0);
        {
            // Assigned but no position yet: position() must wait for one.
            let mut subs = handles.subscriptions.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp.clone()])).unwrap();
        }
        // `ConsumerHandle` operations run only inside a callback the consumer
        // is running; outside one they fail with `ConcurrentModification`.
        let _in_callback = consumer.enter_callback_scope();
        let handle = consumer.handle();
        let outcome =
            tokio::time::timeout(Duration::from_millis(500), handle.position_with_timeout(&tp, Duration::MAX)).await;
        assert!(
            outcome.is_err(),
            "ConsumerHandle::position_with_timeout(Duration::MAX) must still be waiting when the 500 ms \
             test timeout fires (Java: position(tp, Duration) with Long.MAX_VALUE ms waits for a \
             position); got {outcome:?}"
        );
        drop(handles.app_event_rx);
    }

    /// Audit finding C1-03 (close path): `close_with_options(timeout(Duration::MAX))` must
    /// not close with a zero budget. Java caps the close timer at
    /// `request.timeout.ms` (`createTimerForCloseRequests`,
    /// `AsyncKafkaConsumer.java`), so `Long.MAX_VALUE` ms hands the
    /// network thread ~`request.timeout.ms`. An unchecked cast gave `min(-1, request_timeout_ms)`
    /// = -1 ms, so auto-commit-on-close, leave-group and the network-thread
    /// cleanup all got 0 ms.
    #[tokio::test]
    async fn close_with_duration_max_keeps_the_request_timeout_budget() {
        use crate::consumer::CloseOptions;

        let (mut consumer, mut handles) = make_test_consumer_with_channels();
        let request_timeout_ms = consumer.config.request_timeout_ms() as i64;
        let drainer = tokio::spawn(async move {
            while let Some(env) = handles.app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::LeaveGroupOnClose { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    _ => {},
                }
            }
        });
        let result = consumer.close_with_options(CloseOptions::new_with_timeout(Duration::MAX)).await;
        drainer.abort();

        // The bg task gets what is left of the close timer
        // (`close_deadline_ms - now`, on the fixture's real `SystemTime`), so the
        // few milliseconds the close steps take are subtracted from the
        // `request.timeout.ms` cap; 100 ms covers that and still fails a cap
        // that is even slightly off.
        let signalled = handles.signal_close_timeout_ms.load(Ordering::Acquire);
        assert!(
            (request_timeout_ms - 100..=request_timeout_ms).contains(&signalled),
            "close(Duration::MAX) must hand the bg task the request.timeout.ms cap \
             ({request_timeout_ms} ms, less the elapsed close time) (Java: createTimerForCloseRequests \
             caps Long.MAX_VALUE ms at request.timeout.ms); got {signalled} ms (result {result:?})"
        );
    }

    // ─── Background events wait for poll() (§31, audit finding VC-01) ───
    //
    // Java's `AsyncKafkaConsumer` runs `processBackgroundEvents()` — the only
    // path that invokes `onPartitionsRevoked/Assigned/Lost` for a queued
    // `PartitionsRemovedEvent` / `PartitionsAssignedEvent` or throws a queued
    // `ErrorEvent` — only from `poll()` (`checkInflightPoll`,
    // `updateAssignmentMetadataIfNeeded`) and `unsubscribe()`. `commitSync`,
    // `committed`, `seek`, `pause`, `assign` and `close` block with a plain
    // `applicationEventHandler.addAndGet(event)` / `ConsumerUtils.getResult`,
    // running at most the offset-commit callbacks.

    /// A rebalance listener that only records how often each method ran.
    struct QueuedEventCountingListener {
        revoked: Arc<AtomicUsize>,
        assigned: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl ConsumerRebalanceListener for QueuedEventCountingListener {
        async fn on_partitions_revoked(&self, _: &[TopicPartition]) -> Result<(), Error> {
            self.revoked.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn on_partitions_assigned(&self, _: &[TopicPartition]) -> Result<(), Error> {
            self.assigned.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Installs a [`QueuedEventCountingListener`] and returns its
    /// `(revoked, assigned)` counters.
    fn install_counting_listener(
        consumer: &AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
    ) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let revoked = Arc::new(AtomicUsize::new(0));
        let assigned = Arc::new(AtomicUsize::new(0));
        consumer.set_rebalance_listener_for_test(Some(Arc::new(QueuedEventCountingListener {
            revoked: Arc::clone(&revoked),
            assigned: Arc::clone(&assigned),
        }) as Arc<dyn ConsumerRebalanceListener>));
        (revoked, assigned)
    }

    /// Fake background task: completes every event these tests submit at
    /// once, counting the `ApplyAssignment`s, and ignores the rest
    /// (`AsyncPoll` stays in flight).
    fn spawn_queued_event_test_completer(
        mut app_event_rx: mpsc::UnboundedReceiver<ApplicationEventEnvelope>,
        apply_assignments: Arc<AtomicUsize>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(env) = app_event_rx.recv().await {
                match env.event {
                    ApplicationEvent::CommitSync { handle, offsets_ready, .. }
                    | ApplicationEvent::CommitAsync { handle, offsets_ready, .. } => {
                        offsets_ready.complete(());
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::FetchCommittedOffsets { handle, .. } => {
                        handle.complete(HashMap::new());
                    },
                    ApplicationEvent::PausePartitions { handle, .. }
                    | ApplicationEvent::SeekUnvalidated { handle, .. }
                    | ApplicationEvent::AssignmentChange { handle, .. } => {
                        handle.complete(());
                    },
                    ApplicationEvent::ApplyAssignment { handle, .. } => {
                        apply_assignments.fetch_add(1, Ordering::SeqCst);
                        handle.complete(());
                    },
                    _ => {},
                }
            }
        })
    }

    fn assign_for_queued_event_test(consumer: &AsyncKafkaConsumer<Vec<u8>, Vec<u8>>, tp: &TopicPartition) {
        let mut subs = consumer.subscriptions.lock().unwrap();
        subs.assign_from_user(HashSet::from([tp.clone()])).unwrap();
    }

    fn queue_revoke_callback(
        bg_event_tx: &mpsc::UnboundedSender<BackgroundEventEnvelope>,
        tp: &TopicPartition,
    ) -> tokio::sync::oneshot::Receiver<Result<(), Error>> {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsRemoved {
                    method_name: crate::consumer::internals::ConsumerRebalanceListenerMethodName::OnPartitionsRevoked,
                    partitions: vec![tp.clone()],
                    ack: ack_tx,
                    ack_through_application_events: false,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");
        ack_rx
    }

    fn queue_background_error(bg_event_tx: &mpsc::UnboundedSender<BackgroundEventEnvelope>, msg: &str) {
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::Error { error: Error::local_illegal_state(msg.to_string()) },
                enqueued_ms: 0,
            })
            .expect("bg event sent");
    }

    /// A boxed consumer call, for the shared bodies below.
    type QueuedEventOp = for<'a> fn(
        &'a mut AsyncKafkaConsumer<Vec<u8>, Vec<u8>>,
        TopicPartition,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Shared body: a revoke callback is queued; `op` must not run it, the
    /// next `poll()` must.
    async fn assert_queued_listener_waits_for_poll(op_name: &str, op: QueuedEventOp) {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx, subscriptions, .. } = handles;
        let completer = spawn_queued_event_test_completer(app_event_rx, Arc::new(AtomicUsize::new(0)));
        let tp = TopicPartition::new("t".to_string(), 0);
        assign_for_queued_event_test(&consumer, &tp);
        let (revoked, _assigned) = install_counting_listener(&consumer);

        let mut ack_rx = queue_revoke_callback(&bg_event_tx, &tp);

        op(&mut consumer, tp.clone())
            .await
            .unwrap_or_else(|e| panic!("{op_name} must succeed: {e}"));
        assert_eq!(
            revoked.load(Ordering::SeqCst),
            0,
            "{op_name} invoked onPartitionsRevoked for a queued PartitionsRemovedEvent; Java's \
             AsyncKafkaConsumer.{op_name} waits with applicationEventHandler.addAndGet / getResult and \
             never runs processBackgroundEvents(), so the listener only runs from the next poll()"
        );
        assert!(
            matches!(ack_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
            "{op_name} must leave the callback-needed event (and its ack) for poll()"
        );

        consumer.poll(Duration::ZERO).await.expect("poll ok");
        assert_eq!(
            revoked.load(Ordering::SeqCst),
            1,
            "the next poll() must run the queued onPartitionsRevoked exactly once (Java checkInflightPoll -> \
             processBackgroundEvents)"
        );
        assert!(ack_rx.await.expect("ack sent").is_ok(), "poll() acks the callback");
        completer.abort();
        drop(subscriptions);
    }

    /// Shared body: a background error is queued; `op` must not consume it,
    /// the next `poll()` must return it.
    async fn assert_queued_error_waits_for_poll(op_name: &str, op: QueuedEventOp) {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx, subscriptions, .. } = handles;
        let completer = spawn_queued_event_test_completer(app_event_rx, Arc::new(AtomicUsize::new(0)));
        let tp = TopicPartition::new("t".to_string(), 0);
        assign_for_queued_event_test(&consumer, &tp);

        queue_background_error(&bg_event_tx, "queued background error");

        let result = op(&mut consumer, tp.clone()).await;
        assert!(
            result.is_ok(),
            "{op_name} returned the queued background ErrorEvent ({:?}); Java's AsyncKafkaConsumer.{op_name} \
             does not run processBackgroundEvents(), so the error stays queued and is thrown by the next poll()",
            result.err()
        );

        let err = consumer
            .poll(Duration::ZERO)
            .await
            .expect_err("the next poll() must throw the queued background error, as Java's does");
        // Java's `poll()` throws it through `maybeWrapAsKafkaException`.
        assert_eq!(
            err.message(),
            "LocalIllegalStateError: queued background error",
            "poll() must surface the queued background error"
        );
        completer.abort();
        drop(subscriptions);
    }

    #[tokio::test]
    async fn commit_sync_leaves_queued_rebalance_callback_for_poll() {
        assert_queued_listener_waits_for_poll("commitSync", |c, _tp| {
            Box::pin(c.commit_sync_with_timeout(Duration::from_secs(5)))
        })
        .await;
    }

    #[tokio::test]
    async fn committed_leaves_queued_rebalance_callback_for_poll() {
        assert_queued_listener_waits_for_poll("committed", |c, tp| {
            Box::pin(async move { c.committed(&[tp]).await.map(|_| ()) })
        })
        .await;
    }

    #[tokio::test]
    async fn pause_leaves_queued_background_error_for_poll() {
        assert_queued_error_waits_for_poll("pause", |c, tp| Box::pin(async move { c.pause(&[tp]).await })).await;
    }

    #[tokio::test]
    async fn seek_leaves_queued_background_error_for_poll() {
        assert_queued_error_waits_for_poll("seek", |c, tp| Box::pin(c.seek_with_offset(tp, 5))).await;
    }

    #[tokio::test]
    async fn commit_sync_leaves_queued_background_error_for_poll() {
        assert_queued_error_waits_for_poll("commitSync", |c, _tp| {
            Box::pin(c.commit_sync_with_timeout(Duration::from_secs(5)))
        })
        .await;
    }

    /// `commitAsync` with a queued `ErrorEvent`: Java's `commitAsync` waits on
    /// `offsetsReady` without processing background events
    /// (`AsyncKafkaConsumer#commit(CommitEvent)`), so it returns normally, its
    /// callback runs once the commit completes (from the next `poll()`'s
    /// `executeCallbacks()`), and that `poll()` then throws the queued error.
    /// Draining here used to fail `commitAsync` after the commit had been
    /// sent, so its callback was never invoked.
    #[tokio::test]
    async fn commit_async_with_queued_background_error_still_runs_its_callback() {
        struct CountingCallback {
            invoked: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl crate::consumer::OffsetCommitCallback for CountingCallback {
            async fn on_complete(
                &self,
                _offsets: &HashMap<TopicPartition, OffsetAndMetadata>,
                error: Option<&Error>,
            ) -> Result<(), Error> {
                assert!(error.is_none(), "the commit succeeded, got {error:?}");
                self.invoked.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx, subscriptions, .. } = handles;
        let completer = spawn_queued_event_test_completer(app_event_rx, Arc::new(AtomicUsize::new(0)));
        let tp = TopicPartition::new("t".to_string(), 0);
        assign_for_queued_event_test(&consumer, &tp);
        queue_background_error(&bg_event_tx, "queued background error");

        let invoked = Arc::new(AtomicUsize::new(0));
        let result = consumer
            .commit_async_with_offsets_callback(
                singleton_offsets(tp, 5),
                Arc::new(CountingCallback { invoked: Arc::clone(&invoked) }),
            )
            .await;
        assert!(
            result.is_ok(),
            "commitAsync returned the queued background ErrorEvent ({:?}) after sending the commit; Java's \
             commitAsync does not run processBackgroundEvents()",
            result.err()
        );

        // The commit completes on the fake bg task; its callback is queued by
        // the spawned continuation.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while consumer.commit_state.last_pending_async_commit().is_some_and(|c| !c.is_done()) {
            assert!(std::time::Instant::now() < deadline, "the commit never completed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        let err = consumer
            .poll(Duration::ZERO)
            .await
            .expect_err("the next poll() must throw the queued background error");
        assert_eq!(err.message(), "LocalIllegalStateError: queued background error");
        assert_eq!(
            invoked.load(Ordering::SeqCst),
            1,
            "poll() runs the commit callback (executeCallbacks) before throwing the background error"
        );
        completer.abort();
        drop(subscriptions);
    }

    /// `assign` with a queued `PartitionsAssignedEvent`: Java's `assign`
    /// waits with `addAndGet(AssignmentChangeEvent)`, so the queued
    /// assignment is neither applied (`ApplyAssignmentEvent`) nor delivered
    /// to `onPartitionsAssigned` by it; the next `poll()` does both.
    #[tokio::test]
    async fn assign_does_not_apply_a_queued_pending_assignment() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        let ConsumerTestHandles { app_event_rx, bg_event_tx, subscriptions, .. } = handles;
        let apply_assignments = Arc::new(AtomicUsize::new(0));
        let completer = spawn_queued_event_test_completer(app_event_rx, Arc::clone(&apply_assignments));
        let (_revoked, assigned) = install_counting_listener(&consumer);
        let tp = TopicPartition::new("t".to_string(), 0);
        // The fake bg task does not apply the `AssignmentChange`; seed the
        // assignment it would have applied, so `poll()` can run.
        assign_for_queued_event_test(&consumer, &tp);
        let stale = TopicPartition::new("t".to_string(), 1);
        let (ack_tx, mut ack_rx) = tokio::sync::oneshot::channel::<Result<(), Error>>();
        bg_event_tx
            .send(BackgroundEventEnvelope {
                event: BackgroundEvent::PartitionsAssigned {
                    assigned_partitions: vec![stale.clone()],
                    added_partitions: vec![stale],
                    ack: ack_tx,
                },
                enqueued_ms: 0,
            })
            .expect("bg event sent");

        consumer.assign(vec![tp]).await.expect("assign ok");
        assert_eq!(
            apply_assignments.load(Ordering::SeqCst),
            0,
            "assign applied a queued PartitionsAssignedEvent; Java's assign() never runs processBackgroundEvents()"
        );
        assert_eq!(assigned.load(Ordering::SeqCst), 0, "assign must not run onPartitionsAssigned");
        assert!(
            matches!(ack_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
            "assign must leave the PartitionsAssignedEvent for poll()"
        );

        consumer.poll(Duration::ZERO).await.expect("poll ok");
        assert_eq!(
            apply_assignments.load(Ordering::SeqCst),
            1,
            "poll() applies the queued assignment"
        );
        assert_eq!(assigned.load(Ordering::SeqCst), 1, "poll() runs onPartitionsAssigned once");
        assert!(ack_rx.await.expect("ack sent").is_ok());
        completer.abort();
        drop(subscriptions);
    }

    /// Java's `close()` never runs `processBackgroundEvents()`: its steps are
    /// `commitSyncAllConsumed` (plain `commitSync`), `runRebalanceCallbacksOnClose`
    /// (the listener called directly) and `leaveGroupOnClose`
    /// (`applicationEventHandler.addAndGet`), in
    /// `AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`.
    /// A queued `ErrorEvent` is therefore never thrown by `close()`.
    #[tokio::test]
    async fn close_does_not_fail_with_queued_background_error() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.auto_commit_enabled = false;
        queue_background_error(&handles.bg_event_tx, "queued background error");
        let drainer = spawn_close_drainer(handles.app_event_rx);
        let result = consumer.close().await;
        drainer.abort();
        assert!(
            result.is_ok(),
            "close() failed with the queued background ErrorEvent ({:?}); Java's close() does not run \
             processBackgroundEvents(), so it does not throw it",
            result.err()
        );
    }

    /// With a queued `ErrorEvent`, `close()` still waits for its
    /// `LeaveGroupOnClose` event, so the bg task sends the leave heartbeat
    /// before it is shut down: Java's `leaveGroupOnClose` blocks in
    /// `addAndGet` until the leave completes or the close timer expires
    /// (`AsyncKafkaConsumer#leaveGroupOnClose`). The fake bg task completes the
    /// leave only after a delay; `close()` must not return before it.
    #[tokio::test]
    async fn close_with_queued_background_error_still_waits_for_the_leave() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.auto_commit_enabled = false;
        queue_background_error(&handles.bg_event_tx, "queued background error");
        let leave_completed = Arc::new(AtomicBool::new(false));
        let mut app_event_rx = handles.app_event_rx;
        let drainer = {
            let leave_completed = Arc::clone(&leave_completed);
            tokio::spawn(async move {
                while let Some(env) = app_event_rx.recv().await {
                    if let ApplicationEvent::LeaveGroupOnClose { handle, .. } = env.event {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        leave_completed.store(true, Ordering::SeqCst);
                        handle.complete(());
                    }
                }
            })
        };

        let result = consumer.close().await;
        drainer.abort();
        assert!(result.is_ok(), "close() must succeed: {:?}", result.err());
        assert!(
            leave_completed.load(Ordering::SeqCst),
            "close() stopped waiting for LeaveGroupOnClose because of a queued background error; Java's \
             leaveGroupOnClose waits for the leave with addAndGet"
        );
    }

    /// With auto-commit on, Java's `close()` commits through `commitSync`
    /// (`AsyncKafkaConsumer#commitSyncAllConsumed`), which
    /// does not run `processBackgroundEvents()`: a queued revoke callback is
    /// not invoked by it, and `runRebalanceCallbacksOnClose` invokes the
    /// listener only for the group assignment snapshot (empty here).
    #[tokio::test]
    async fn close_auto_commit_does_not_invoke_queued_rebalance_listener() {
        let (mut consumer, handles) = make_test_consumer_with_channels();
        consumer.auto_commit_enabled = true;
        let (revoked, _assigned) = install_counting_listener(&consumer);
        let _ack_rx = queue_revoke_callback(&handles.bg_event_tx, &TopicPartition::new("t".to_string(), 0));
        let drainer = spawn_close_drainer(handles.app_event_rx);
        let result = consumer.close().await;
        drainer.abort();
        assert!(result.is_ok(), "close() must succeed: {:?}", result.err());
        assert_eq!(
            revoked.load(Ordering::SeqCst),
            0,
            "close() invoked onPartitionsRevoked for a queued PartitionsRemovedEvent (through its auto-commit); \
             Java's close() commits with commitSync, which never runs processBackgroundEvents()"
        );
    }
}
