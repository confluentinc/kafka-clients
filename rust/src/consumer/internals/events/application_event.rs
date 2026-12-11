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

//! `ApplicationEvent` enum and envelope.
//!
//! Translates Java's `ApplicationEvent` abstract class + ~25 concrete
//! `*Event` subclasses (`AssignmentChangeEvent`, `CommitAsyncEvent`, …) into
//! a single Rust enum. The Java `Type` enum becomes the Rust variant
//! discriminant.
//!
//! **Scope** (per `design/history/Milestone-8/Phase-5/PLAN.md` "Out of
//! scope"):
//!
//!   * Share-consumer (`KIP-932`) variants are NOT translated.
//!   * Streams (`Streams*Event`) variants are NOT translated.
//!
//! See [`consumer-threading.md` §20](../../../../../../.claude/rules/consumer-threading.md)
//! for the full scope decision.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use regex::Regex;
use tokio::sync::{Notify, oneshot};

use crate::common::{Error, IsolationLevel, PartitionInfo, TopicPartition};
use crate::consumer::ConsumerRebalanceListener;
use crate::consumer::internals::AutoOffsetResetStrategy;
use crate::consumer::internals::ConsumerRebalanceListenerMethodName;
use crate::consumer::internals::OffsetAndTimestampInternal;
use crate::consumer::{GroupMembershipOperation, OffsetAndMetadata, SubscriptionPattern};

use super::CompletableEventHandle;

/// Single-enum translation of Java's `ApplicationEvent` hierarchy.
///
/// The variant discriminant takes the place of Java's `Type` enum.
/// `enqueued_ms` is stored on the [`ApplicationEventEnvelope`] wrapper
/// rather than on each variant, so the bg-task pattern matches stay free
/// of bookkeeping fields.
#[doc(alias = "org.apache.kafka.clients.consumer.internals.events.ApplicationEvent")]
pub(crate) enum ApplicationEvent {
    // ─── Non-completable events ───
    /// `CommitOnCloseEvent` — fire-and-forget commit during close.
    CommitOnClose,
    /// `StopFindCoordinatorOnCloseEvent` — tells the coordinator-finder
    /// to stop sending `FindCoordinator` requests during close.
    StopFindCoordinatorOnClose,
    /// `NewTopicsMetadataUpdateRequestEvent` — instructs the metadata
    /// manager to request metadata for newly-discovered topics. Java
    /// has no payload here either.
    NewTopicsMetadataUpdate,
    /// `ConsumerRebalanceListenerCallbackCompletedEvent` — app → bg
    /// half of the rebalance-listener handshake. The app side, after
    /// invoking the listener, sends this with the result.
    ///
    /// Sent for the callback a leave enqueued (a `PartitionsRemoved` event
    /// with `ack_through_application_events`); the reconcile and release
    /// callbacks still send on their `ack` directly.
    ConsumerRebalanceListenerCallbackCompleted {
        method_name: ConsumerRebalanceListenerMethodName,
        error: Option<Error>,
        /// Java's `future`: the callback event's ack, which the processor
        /// completes with `error` when it reaches this event.
        ack: oneshot::Sender<Result<(), Error>>,
    },
    /// `AsyncPollEvent` — pumps the membership / fetch state machine.
    ///
    /// Java's `AsyncPollEvent extends ApplicationEvent` (NOT
    /// `CompletableApplicationEvent`) and implements
    /// [`MetadataErrorNotifiable`]. It is a non-blocking two-stage state
    /// machine: the app side submits it but does not block on a future;
    /// instead it polls `state.is_complete()` and `state.error()` between
    /// iterations. See `AsyncPollEvent.java`.
    AsyncPoll {
        deadline_ms: i64,
        poll_time_ms: i64,
        state: Arc<AsyncPollState>,
    },

    // ─── Completable events ───
    /// `AssignmentChangeEvent` — `consumer.assign(...)`. Replaces the
    /// current assignment with `partitions`. Completable: the app side
    /// waits for the bg task to acknowledge the assignment change
    /// before returning from `assign()`.
    AssignmentChange {
        handle: CompletableEventHandle<()>,
        current_time_ms: i64,
        partitions: HashSet<TopicPartition>,
    },
    /// `LeaveGroupOnCloseEvent` — instructs the membership manager to
    /// send a final heartbeat with the `leave-group` epoch. The event
    /// is considered complete when the membership manager receives the
    /// heartbeat response that it has left the group.
    LeaveGroupOnClose {
        handle: CompletableEventHandle<()>,
        membership_operation: GroupMembershipOperation,
    },
    /// `UpdatePatternSubscriptionEvent` — forces a re-evaluation of the
    /// subscribed regex against the latest metadata. The app-side
    /// `subscribe(pattern)` path waits for completion before returning.
    UpdatePatternSubscription { handle: CompletableEventHandle<()> },
    /// `AsyncCommitEvent` — `consumer.commit_async(offsets)`.
    ///
    /// Mirrors Java's `CommitEvent` base class: `handle` carries the
    /// `Map<TopicPartition, OffsetAndMetadata>` that was actually
    /// committed (so the app side can re-confirm), `offsets_ready` is
    /// the secondary `CompletableFuture<Void>` the bg task completes
    /// once it has resolved which offsets to commit, and `offsets`
    /// being `None` means "commit all consumed" (Java's `Optional<Map>`).
    CommitAsync {
        handle: CompletableEventHandle<HashMap<TopicPartition, OffsetAndMetadata>>,
        offsets_ready: CompletableEventHandle<()>,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
    },
    /// `SyncCommitEvent` — `consumer.commit_sync(offsets, timeout)`.
    /// Same shape as [`CommitAsync`](Self::CommitAsync) — see its docs.
    CommitSync {
        handle: CompletableEventHandle<HashMap<TopicPartition, OffsetAndMetadata>>,
        offsets_ready: CompletableEventHandle<()>,
        offsets: Option<HashMap<TopicPartition, OffsetAndMetadata>>,
    },
    /// `FetchCommittedOffsetsEvent`.
    FetchCommittedOffsets {
        handle: CompletableEventHandle<HashMap<TopicPartition, Option<OffsetAndMetadata>>>,
        partitions: HashSet<TopicPartition>,
    },
    /// `ListOffsetsEvent`. Implements [`MetadataErrorNotifiable`].
    ///
    /// Returns
    /// `HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>` —
    /// matching Java's
    /// `Map<TopicPartition, OffsetAndTimestampInternal>` payload.
    /// `OffsetAndTimestampInternal` permits the broker-returned
    /// `timestamp == -1` sentinel for `EARLIEST` / `LATEST` queries
    /// (see Java's `OffsetAndTimestampInternal.java` class doc, and
    /// COMMENTS.DONE.1.md Issue 6 for the regression where translating
    /// this as the public-class `OffsetAndTimestamp` silently elided
    /// every `endOffsets(tp)` entry). The `Option` wrapper mirrors
    /// Java's nullable-map-value sentinel
    /// (`ListOffsetsEvent.emptyResults()` populates `null` per
    /// partition) that the bg task uses when no offset is found at
    /// all.
    ///
    /// App side: `offsets_for_times` calls
    /// `OffsetAndTimestampInternal::build_offset_and_timestamp` per
    /// entry to convert to the public-class
    /// [`crate::consumer::OffsetAndTimestamp`].
    /// `beginning_or_end_offsets` reads `.offset()` directly off this
    /// payload (the broker may return `timestamp == -1` for
    /// `LATEST` / `EARLIEST`, but the public surface returns only the
    /// offset value).
    ListOffsets {
        handle: CompletableEventHandle<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        require_timestamps: bool,
    },
    /// `CheckAndUpdatePositionsEvent` — verifies fetch positions or
    /// resets them per `auto.offset.reset`. Implements
    /// [`MetadataErrorNotifiable`].
    CheckAndUpdatePositions { handle: CompletableEventHandle<()> },
    /// `ResetOffsetEvent`.
    ResetOffset {
        handle: CompletableEventHandle<()>,
        partitions: HashSet<TopicPartition>,
        offset_reset_strategy: AutoOffsetResetStrategy,
    },
    /// `TopicMetadataEvent` — metadata request for a single topic.
    /// Implements [`MetadataErrorNotifiable`].
    TopicMetadata {
        handle: CompletableEventHandle<HashMap<String, Vec<PartitionInfo>>>,
        topic: String,
    },
    /// `AllTopicsMetadataEvent` — metadata request for all topics.
    /// Implements [`MetadataErrorNotifiable`].
    AllTopicsMetadata {
        handle: CompletableEventHandle<HashMap<String, Vec<PartitionInfo>>>,
    },
    /// `TopicSubscriptionChangeEvent` — concrete-topics subscribe.
    ///
    /// `listener` mirrors Java's `SubscriptionChangeEvent.listener` —
    /// `Optional<ConsumerRebalanceListener>` carried so the bg-task
    /// `subscribe_with_topics(...)` call can register it against
    /// `SubscriptionState`.
    TopicSubscriptionChange {
        handle: CompletableEventHandle<()>,
        topics: HashSet<String>,
        listener: Option<Arc<dyn ConsumerRebalanceListener>>,
    },
    /// `TopicPatternSubscriptionChangeEvent` — client-side regex subscribe.
    ///
    /// `listener` mirrors Java's `SubscriptionChangeEvent.listener`.
    TopicPatternSubscriptionChange {
        handle: CompletableEventHandle<()>,
        pattern: Regex,
        listener: Option<Arc<dyn ConsumerRebalanceListener>>,
    },
    /// `TopicRe2JPatternSubscriptionChangeEvent` — server-side regex
    /// subscribe (KIP-848).
    ///
    /// `listener` mirrors Java's `SubscriptionChangeEvent.listener`.
    TopicRe2JPatternSubscriptionChange {
        handle: CompletableEventHandle<()>,
        pattern: SubscriptionPattern,
        listener: Option<Arc<dyn ConsumerRebalanceListener>>,
    },
    /// `UnsubscribeEvent`.
    Unsubscribe { handle: CompletableEventHandle<()> },
    /// `CreateFetchRequestsEvent` — sometimes called eagerly to populate
    /// the fetch buffer ahead of `poll()`.
    CreateFetchRequests { handle: CompletableEventHandle<()> },
    /// `PausePartitionsEvent`.
    PausePartitions {
        handle: CompletableEventHandle<()>,
        partitions: HashSet<TopicPartition>,
    },
    /// `ResumePartitionsEvent`.
    ResumePartitions {
        handle: CompletableEventHandle<()>,
        partitions: HashSet<TopicPartition>,
    },
    /// `CurrentLagEvent`. Result is `Some(lag)` when the lag is known,
    /// otherwise `None` (Java returns `OptionalLong`). `isolation_level`
    /// determines whether the lag is HW-based (`ReadUncommitted`) or
    /// LSO-based (`ReadCommitted`).
    CurrentLag {
        handle: CompletableEventHandle<Option<i64>>,
        partition: TopicPartition,
        isolation_level: IsolationLevel,
    },
    /// `SeekUnvalidatedEvent`.
    SeekUnvalidated {
        handle: CompletableEventHandle<()>,
        partition: TopicPartition,
        offset: i64,
        /// Java's `Optional<Integer> offsetEpoch`.
        offset_epoch: Option<i32>,
    },
    /// `ApplyAssignmentEvent` (AK 4.3.1, KAFKA-20106) — app → bg half of
    /// the assign handshake. The app thread (inside `poll()`, while
    /// processing a [`crate::consumer::internals::events::BackgroundEvent::PartitionsAssigned`])
    /// sends this and awaits it, so the `SubscriptionState` mutation
    /// (`assign_from_subscribed_awaiting_callback` + `notify_assignment_change`)
    /// runs on the bg side but is triggered/awaited by the app thread —
    /// guaranteeing `consumer.assignment()` changes only within `poll()`.
    ///
    /// Java: `ApplyAssignmentEvent extends CompletableApplicationEvent<Void>`,
    /// with `deadlineMs = Long.MAX_VALUE`.
    ApplyAssignment {
        handle: CompletableEventHandle<()>,
        /// Full assignment to apply in the subscription state, in the
        /// order of Java's `SortedSet` (`TOPIC_PARTITION_COMPARATOR`).
        assigned_partitions: Vec<TopicPartition>,
        /// Newly added partitions — marked as awaiting callback so no
        /// fetching / position init happens for them while the callback runs.
        added_partitions: Vec<TopicPartition>,
    },
}

impl ApplicationEvent {
    /// Java equivalent: `ApplicationEvent.type().name()` — used in log /
    /// `toString()` output. Returns the variant name verbatim.
    pub(crate) fn type_name(&self) -> &'static str {
        match self {
            Self::AssignmentChange { .. } => "AssignmentChange",
            Self::CommitOnClose => "CommitOnClose",
            Self::LeaveGroupOnClose { .. } => "LeaveGroupOnClose",
            Self::StopFindCoordinatorOnClose => "StopFindCoordinatorOnClose",
            Self::NewTopicsMetadataUpdate => "NewTopicsMetadataUpdate",
            Self::ConsumerRebalanceListenerCallbackCompleted { .. } => "ConsumerRebalanceListenerCallbackCompleted",
            Self::UpdatePatternSubscription { .. } => "UpdatePatternSubscription",
            Self::CommitAsync { .. } => "CommitAsync",
            Self::CommitSync { .. } => "CommitSync",
            Self::AsyncPoll { .. } => "AsyncPoll",
            Self::FetchCommittedOffsets { .. } => "FetchCommittedOffsets",
            Self::ListOffsets { .. } => "ListOffsets",
            Self::CheckAndUpdatePositions { .. } => "CheckAndUpdatePositions",
            Self::ResetOffset { .. } => "ResetOffset",
            Self::TopicMetadata { .. } => "TopicMetadata",
            Self::AllTopicsMetadata { .. } => "AllTopicsMetadata",
            Self::TopicSubscriptionChange { .. } => "TopicSubscriptionChange",
            Self::TopicPatternSubscriptionChange { .. } => "TopicPatternSubscriptionChange",
            Self::TopicRe2JPatternSubscriptionChange { .. } => "TopicRe2JPatternSubscriptionChange",
            Self::Unsubscribe { .. } => "Unsubscribe",
            Self::CreateFetchRequests { .. } => "CreateFetchRequests",
            Self::PausePartitions { .. } => "PausePartitions",
            Self::ResumePartitions { .. } => "ResumePartitions",
            Self::CurrentLag { .. } => "CurrentLag",
            Self::SeekUnvalidated { .. } => "SeekUnvalidated",
            Self::ApplyAssignment { .. } => "ApplyAssignment",
        }
    }

    /// Dispatches a metadata-error notification to any variant that
    /// implements Java's `MetadataErrorNotifiableEvent` interface.
    ///
    /// Returns `true` if THIS variant was metadata-error-notifiable and
    /// the error was recorded — the caller can use this to decide
    /// whether to also skip the event's normal processing (see Java's
    /// contract: a notified event is NOT subsequently passed to
    /// `ApplicationEventProcessor#process`).
    ///
    /// Translated from
    /// `org.apache.kafka.clients.consumer.internals.events.MetadataErrorNotifiableEvent.onMetadataError`.
    /// Java has the trait per-class; in Rust we centralise the dispatch
    /// on the enum so the processor doesn't need a runtime down-cast.
    pub(crate) fn on_metadata_error(&self, error: Error) -> bool {
        match self {
            Self::AsyncPoll { state, .. } => {
                state.complete_with_error(error);
                true
            },
            Self::CheckAndUpdatePositions { handle } => {
                handle.complete_with_error(error);
                true
            },
            Self::ListOffsets { handle, .. } => {
                handle.complete_with_error(error);
                true
            },
            Self::TopicMetadata { handle, .. } => {
                handle.complete_with_error(error);
                true
            },
            Self::AllTopicsMetadata { handle } => {
                handle.complete_with_error(error);
                true
            },
            _ => false,
        }
    }

    /// Returns `true` if this variant implements Java's
    /// `MetadataErrorNotifiableEvent` interface — i.e. would be a
    /// candidate for [`Self::on_metadata_error`] dispatch.
    ///
    /// The set is kept in sync with [`Self::on_metadata_error`]: any
    /// variant that returns `true` from this predicate must also have
    /// a non-`_` arm in `on_metadata_error`. The `metadata_error_notifiable_predicate_matches_on_metadata_error`
    /// test below enforces this with `assert_eq!(predicate, dispatched)`.
    ///
    /// Used by [`crate::consumer::internals::ConsumerNetworkThread::process_application_events`]
    /// to decide whether to query `network_client_delegate.get_and_clear_metadata_error()`
    /// in the per-event arm (Java mirrors this with `event instanceof
    /// MetadataErrorNotifiableEvent`).
    pub(crate) fn is_metadata_error_notifiable(&self) -> bool {
        matches!(
            self,
            Self::AsyncPoll { .. }
                | Self::CheckAndUpdatePositions { .. }
                | Self::ListOffsets { .. }
                | Self::TopicMetadata { .. }
                | Self::AllTopicsMetadata { .. }
        )
    }

    /// Returns the type-erased completable handle for variants that
    /// extend Java's `CompletableApplicationEvent<T>` (i.e. carry a
    /// `handle: CompletableEventHandle<T>` field). Non-completable
    /// variants return `None`.
    ///
    /// Used by [`crate::consumer::internals::ConsumerNetworkThread::process_application_events`]
    /// to register the handle with the [`super::CompletableEventReaper`]
    /// — mirrors Java's
    /// `if (event instanceof CompletableEvent) applicationEventReaper.add((CompletableEvent<?>) event)`.
    pub(crate) fn erased_handle(&self) -> Option<std::sync::Arc<dyn super::CompletableEventErasedHandle>> {
        match self {
            // Completable variants — return the erased handle.
            Self::AssignmentChange { handle, .. } => Some(handle.erased()),
            Self::LeaveGroupOnClose { handle, .. } => Some(handle.erased()),
            Self::UpdatePatternSubscription { handle } => Some(handle.erased()),
            Self::CommitAsync { handle, .. } => Some(handle.erased()),
            Self::CommitSync { handle, .. } => Some(handle.erased()),
            Self::FetchCommittedOffsets { handle, .. } => Some(handle.erased()),
            Self::ListOffsets { handle, .. } => Some(handle.erased()),
            Self::CheckAndUpdatePositions { handle } => Some(handle.erased()),
            Self::ResetOffset { handle, .. } => Some(handle.erased()),
            Self::TopicMetadata { handle, .. } => Some(handle.erased()),
            Self::AllTopicsMetadata { handle } => Some(handle.erased()),
            Self::TopicSubscriptionChange { handle, .. } => Some(handle.erased()),
            Self::TopicPatternSubscriptionChange { handle, .. } => Some(handle.erased()),
            Self::TopicRe2JPatternSubscriptionChange { handle, .. } => Some(handle.erased()),
            Self::Unsubscribe { handle } => Some(handle.erased()),
            Self::CreateFetchRequests { handle } => Some(handle.erased()),
            Self::PausePartitions { handle, .. } => Some(handle.erased()),
            Self::ResumePartitions { handle, .. } => Some(handle.erased()),
            Self::CurrentLag { handle, .. } => Some(handle.erased()),
            Self::SeekUnvalidated { handle, .. } => Some(handle.erased()),
            Self::ApplyAssignment { handle, .. } => Some(handle.erased()),
            // Non-completable variants — Java: not `instanceof CompletableEvent`.
            Self::CommitOnClose
            | Self::StopFindCoordinatorOnClose
            | Self::NewTopicsMetadataUpdate
            | Self::ConsumerRebalanceListenerCallbackCompleted { .. }
            | Self::AsyncPoll { .. } => None,
        }
    }

    /// Returns the type-erased completable handle for variants that are
    /// BOTH `is_metadata_error_notifiable()` AND extend
    /// `CompletableApplicationEvent<T>` — i.e. would appear in Java's
    /// `applicationEventReaper.uncompletedEvents()` filtered for
    /// `instanceof MetadataErrorNotifiableEvent`.
    ///
    /// This is exactly the set used by Java's post-poll
    /// `maybeFailOnMetadataError(uncompletedEvents)` arm. Note `AsyncPoll`
    /// is `is_metadata_error_notifiable()` but is NOT a `CompletableEvent`
    /// in Java — so it does NOT appear in `uncompletedEvents()` and is
    /// correctly excluded here. The per-event arm inside
    /// `processApplicationEvents` (which handles "immediately completed
    /// events") still notifies `AsyncPoll` via `on_metadata_error`.
    ///
    /// Used by [`crate::consumer::internals::ConsumerNetworkThread`]
    /// to track in-flight notifiable events for the post-poll
    /// `maybeFailOnMetadataError(uncompletedEvents)` arm.
    pub(crate) fn metadata_error_notifiable_handle(
        &self,
    ) -> Option<std::sync::Arc<dyn super::CompletableEventErasedHandle>> {
        match self {
            Self::CheckAndUpdatePositions { handle } => Some(handle.erased()),
            Self::ListOffsets { handle, .. } => Some(handle.erased()),
            Self::TopicMetadata { handle, .. } => Some(handle.erased()),
            Self::AllTopicsMetadata { handle } => Some(handle.erased()),
            // AsyncPoll is metadata-error-notifiable but is NOT a
            // CompletableApplicationEvent in Java — so it never appears
            // in `uncompletedEvents()`.
            _ => None,
        }
    }
}

impl std::fmt::Debug for ApplicationEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `CompletableEventHandle` doesn't implement `Debug` (its inner
        // `oneshot::Sender` doesn't either), so we print only the variant
        // name — matching the spirit of Java's
        // `event.getClass().getSimpleName()`.
        write!(f, "{}", self.type_name())
    }
}

impl std::fmt::Display for ApplicationEvent {
    /// Java's `ApplicationEvent#toString` of an event not enqueued yet, whose
    /// `enqueuedMs` is still `0` (see [`ApplicationEvent::fmt_java`]).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.fmt_java(f, 0)
    }
}

/// Writes `items` as Java's `AbstractCollection#toString` does: `[a, b]`.
fn fmt_collection<T: std::fmt::Display>(
    f: &mut std::fmt::Formatter<'_>,
    items: impl IntoIterator<Item = T>,
) -> std::fmt::Result {
    f.write_str("[")?;
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }
    f.write_str("]")
}

/// Writes `map` as Java's `AbstractMap#toString` does: `{k=v, k2=v2}`.
fn fmt_map<K: std::fmt::Display, V: std::fmt::Display>(
    f: &mut std::fmt::Formatter<'_>,
    map: &HashMap<K, V>,
) -> std::fmt::Result {
    f.write_str("{")?;
    for (i, (key, value)) in map.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{key}={value}")?;
    }
    f.write_str("}")
}

/// Writes `SubscriptionChangeEvent`'s `, listener=Optional[..]`. Java prints
/// the listener's own `toString`, by default its class name and identity hash,
/// which Rust has no equivalent of: the trait's name stands for it.
fn fmt_listener(
    f: &mut std::fmt::Formatter<'_>,
    listener: &Option<Arc<dyn ConsumerRebalanceListener>>,
) -> std::fmt::Result {
    match listener {
        Some(_) => f.write_str(", listener=Optional[ConsumerRebalanceListener]"),
        None => f.write_str(", listener=Optional.empty"),
    }
}

impl ApplicationEvent {
    /// Java's class name and `Type` constant of the event: `getClass().getSimpleName()`
    /// and `type()`.
    fn java_class_and_type(&self) -> (&'static str, &'static str) {
        match self {
            Self::AssignmentChange { .. } => ("AssignmentChangeEvent", "ASSIGNMENT_CHANGE"),
            Self::CommitOnClose => ("CommitOnCloseEvent", "COMMIT_ON_CLOSE"),
            Self::LeaveGroupOnClose { .. } => ("LeaveGroupOnCloseEvent", "LEAVE_GROUP_ON_CLOSE"),
            Self::StopFindCoordinatorOnClose => ("StopFindCoordinatorOnCloseEvent", "STOP_FIND_COORDINATOR_ON_CLOSE"),
            Self::NewTopicsMetadataUpdate => ("NewTopicsMetadataUpdateRequestEvent", "NEW_TOPICS_METADATA_UPDATE"),
            Self::ConsumerRebalanceListenerCallbackCompleted { .. } => (
                "ConsumerRebalanceListenerCallbackCompletedEvent",
                "CONSUMER_REBALANCE_LISTENER_CALLBACK_COMPLETED",
            ),
            Self::UpdatePatternSubscription { .. } => {
                ("UpdatePatternSubscriptionEvent", "UPDATE_SUBSCRIPTION_METADATA")
            },
            Self::CommitAsync { .. } => ("AsyncCommitEvent", "COMMIT_ASYNC"),
            Self::CommitSync { .. } => ("SyncCommitEvent", "COMMIT_SYNC"),
            Self::AsyncPoll { .. } => ("AsyncPollEvent", "ASYNC_POLL"),
            Self::FetchCommittedOffsets { .. } => ("FetchCommittedOffsetsEvent", "FETCH_COMMITTED_OFFSETS"),
            Self::ListOffsets { .. } => ("ListOffsetsEvent", "LIST_OFFSETS"),
            Self::CheckAndUpdatePositions { .. } => ("CheckAndUpdatePositionsEvent", "CHECK_AND_UPDATE_POSITIONS"),
            Self::ResetOffset { .. } => ("ResetOffsetEvent", "RESET_OFFSET"),
            Self::TopicMetadata { .. } => ("TopicMetadataEvent", "TOPIC_METADATA"),
            Self::AllTopicsMetadata { .. } => ("AllTopicsMetadataEvent", "ALL_TOPICS_METADATA"),
            Self::TopicSubscriptionChange { .. } => ("TopicSubscriptionChangeEvent", "TOPIC_SUBSCRIPTION_CHANGE"),
            Self::TopicPatternSubscriptionChange { .. } => {
                ("TopicPatternSubscriptionChangeEvent", "TOPIC_PATTERN_SUBSCRIPTION_CHANGE")
            },
            Self::TopicRe2JPatternSubscriptionChange { .. } => (
                "TopicRe2JPatternSubscriptionChangeEvent",
                "TOPIC_RE2J_PATTERN_SUBSCRIPTION_CHANGE",
            ),
            Self::Unsubscribe { .. } => ("UnsubscribeEvent", "UNSUBSCRIBE"),
            Self::CreateFetchRequests { .. } => ("CreateFetchRequestsEvent", "CREATE_FETCH_REQUESTS"),
            Self::PausePartitions { .. } => ("PausePartitionsEvent", "PAUSE_PARTITIONS"),
            Self::ResumePartitions { .. } => ("ResumePartitionsEvent", "RESUME_PARTITIONS"),
            Self::CurrentLag { .. } => ("CurrentLagEvent", "CURRENT_LAG"),
            Self::SeekUnvalidated { .. } => ("SeekUnvalidatedEvent", "SEEK_UNVALIDATED"),
            Self::ApplyAssignment { .. } => ("ApplyAssignmentEvent", "APPLY_ASSIGNMENT"),
        }
    }

    /// The `deadlineMs` of a completable event (`CompletableApplicationEvent`).
    fn deadline_ms(&self) -> Option<i64> {
        self.erased_handle().map(|handle| handle.deadline_ms())
    }

    /// Writes Java's `ApplicationEvent#toString` of the event enqueued at
    /// `enqueued_ms`: `<Class>{type=<TYPE>, enqueuedMs=<ms>` then the fields
    /// each subclass's `toStringBase` appends, in Java's order and spelling.
    ///
    /// `CompletableApplicationEvent#toStringBase` prints `future=` before
    /// `deadlineMs`, the `CompletableFuture`'s identity `toString`
    /// (`java.util.concurrent.CompletableFuture@<hash>[Incomplete]`), and
    /// `ConsumerRebalanceListenerCallbackCompletedEvent` prints its own
    /// `future=` the same way; Rust has no identity hash to print, so both are
    /// left out.
    pub(crate) fn fmt_java(&self, f: &mut std::fmt::Formatter<'_>, enqueued_ms: i64) -> std::fmt::Result {
        let (class, type_) = self.java_class_and_type();
        write!(f, "{class}{{type={type_}, enqueuedMs={enqueued_ms}")?;
        if let Some(deadline_ms) = self.deadline_ms() {
            write!(f, ", deadlineMs={deadline_ms}")?;
        }
        match self {
            Self::CommitOnClose
            | Self::StopFindCoordinatorOnClose
            | Self::NewTopicsMetadataUpdate
            | Self::LeaveGroupOnClose { .. }
            | Self::UpdatePatternSubscription { .. }
            | Self::CheckAndUpdatePositions { .. }
            | Self::AllTopicsMetadata { .. }
            | Self::Unsubscribe { .. }
            | Self::CreateFetchRequests { .. } => {},
            Self::ConsumerRebalanceListenerCallbackCompleted { method_name, error, .. } => {
                // Java's enum `toString` is the constant's name.
                let method_name = match method_name {
                    ConsumerRebalanceListenerMethodName::OnPartitionsRevoked => "ON_PARTITIONS_REVOKED",
                    ConsumerRebalanceListenerMethodName::OnPartitionsAssigned => "ON_PARTITIONS_ASSIGNED",
                    ConsumerRebalanceListenerMethodName::OnPartitionsLost => "ON_PARTITIONS_LOST",
                };
                write!(f, ", methodName={method_name}")?;
                match error {
                    Some(error) => write!(f, ", error=Optional[{error}]")?,
                    None => f.write_str(", error=Optional.empty")?,
                }
            },
            Self::AsyncPoll { deadline_ms, poll_time_ms, state } => {
                write!(f, ", deadlineMs={deadline_ms}, pollTimeMs={poll_time_ms}")?;
                match state.error() {
                    Some(error) => write!(f, ", error={error}")?,
                    None => f.write_str(", error=null")?,
                }
                write!(
                    f,
                    ", isComplete={}, isValidatePositionsComplete={}, isReconciliationCheckComplete={}",
                    state.is_complete(),
                    state.is_validate_positions_complete(),
                    state.is_reconciliation_check_complete()
                )?;
            },
            Self::AssignmentChange { current_time_ms, partitions, .. } => {
                write!(f, ", currentTimeMs={current_time_ms}, partitions=")?;
                fmt_collection(f, partitions)?;
            },
            Self::CommitAsync { offsets, .. } | Self::CommitSync { offsets, .. } => match offsets {
                Some(offsets) => {
                    f.write_str(", offsets=Optional[")?;
                    fmt_map(f, offsets)?;
                    f.write_str("]")?;
                },
                None => f.write_str(", offsets=Optional.empty")?,
            },
            Self::FetchCommittedOffsets { partitions, .. }
            | Self::PausePartitions { partitions, .. }
            | Self::ResumePartitions { partitions, .. } => {
                f.write_str(", partitions=")?;
                fmt_collection(f, partitions)?;
            },
            Self::ListOffsets { timestamps_to_search, require_timestamps, .. } => {
                f.write_str(", timestampsToSearch=")?;
                fmt_map(f, timestamps_to_search)?;
                write!(f, ", requireTimestamps={require_timestamps}")?;
            },
            Self::ResetOffset { partitions, offset_reset_strategy, .. } => {
                f.write_str(", topicPartitions=")?;
                fmt_collection(f, partitions)?;
                write!(f, ", offsetStrategy={offset_reset_strategy}")?;
            },
            Self::TopicMetadata { topic, .. } => write!(f, ", topic={topic}")?,
            Self::TopicSubscriptionChange { topics, listener, .. } => {
                fmt_listener(f, listener)?;
                f.write_str(", topics=")?;
                fmt_collection(f, topics)?;
            },
            Self::TopicPatternSubscriptionChange { pattern, listener, .. } => {
                fmt_listener(f, listener)?;
                write!(f, ", pattern={}", pattern.as_str())?;
            },
            Self::TopicRe2JPatternSubscriptionChange { pattern, listener, .. } => {
                fmt_listener(f, listener)?;
                write!(f, ", subscriptionPattern={pattern}")?;
            },
            Self::CurrentLag { partition, isolation_level, .. } => {
                write!(f, ", partition={partition}, isolationLevel={isolation_level}")?;
            },
            Self::SeekUnvalidated { partition, offset, offset_epoch, .. } => {
                write!(f, ", partition={partition}, offset={offset}")?;
                if let Some(epoch) = offset_epoch {
                    write!(f, ", offsetEpoch={epoch}")?;
                }
            },
            Self::ApplyAssignment { assigned_partitions, added_partitions, .. } => {
                f.write_str(", assignedPartitions=")?;
                fmt_collection(f, assigned_partitions)?;
                f.write_str(", addedPartitions=")?;
                fmt_collection(f, added_partitions)?;
            },
        }
        f.write_str("}")
    }

    /// Java's `toString()` of the event enqueued at `enqueued_ms`, as
    /// `ApplicationEventHandler#addAndGet` prints it once `add` set the
    /// event's `enqueuedMs` (see [`Self::fmt_java`]).
    pub(crate) fn to_java_string(&self, enqueued_ms: i64) -> String {
        struct Java<'a>(&'a ApplicationEvent, i64);
        impl std::fmt::Display for Java<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt_java(f, self.1)
            }
        }
        Java(self, enqueued_ms).to_string()
    }
}

/// `AsyncPollEvent`'s mutable state.
///
/// Translated from the `volatile` fields on
/// `org.apache.kafka.clients.consumer.internals.events.AsyncPollEvent`.
/// The struct is shared between the app side and the background task via
/// `Arc<AsyncPollState>`; the app side observes
/// [`is_complete`](Self::is_complete) and [`error`](Self::error) between
/// `poll()` iterations, while the bg task drives the state forward via
/// [`complete_successfully`](Self::complete_successfully),
/// [`complete_with_error`](Self::complete_with_error), and
/// [`mark_validate_positions_complete`](Self::mark_validate_positions_complete).
pub(crate) struct AsyncPollState {
    /// `volatile boolean isComplete` — Java's primary completion flag.
    is_complete: AtomicBool,
    /// `volatile boolean isValidatePositionsComplete` — first-stage
    /// marker, set by the bg task once `CheckAndUpdatePositionsEvent`
    /// logic has finished.
    is_validate_positions_complete: AtomicBool,
    /// `volatile KafkaException error` — set on exceptional completion.
    /// Wrapped in `Mutex<Option<...>>` because `Error` is not
    /// trivially `AtomicPtr`-shareable.
    error: Mutex<Option<Error>>,
    /// AK 4.3.1 (KAFKA-20106): `reconciliationCheckFuture.isDone()`. Set by
    /// the bg task once it has, while processing this poll event, checked
    /// any pending reconciliation (triggered commits and marked revoked
    /// partitions as pending-revocation). Until then the app thread must
    /// not collect buffered records (they may belong to a partition about
    /// to be revoked). See `AsyncPollEvent.reconciliationCheckFuture`.
    is_reconciliation_check_complete: AtomicBool,
    /// Wakes an app-side waiter blocked in `collect_fetch` on the
    /// reconciliation check. Java's `CompletableFuture<Void>` completion is
    /// modeled here as a flag + `Notify` (the async-native analog); the app
    /// side uses the create-`notified()`-then-check ordering to avoid a lost
    /// wakeup, exactly as [`crate::consumer::internals::TransactionalRequestResult`]
    /// does. `Notify` is not `Clone`; the state is shared via `Arc<AsyncPollState>`.
    reconciliation_check_notify: Notify,
}

impl AsyncPollState {
    /// Fresh state — all flags clear, no error.
    pub(crate) fn new() -> Self {
        Self {
            is_complete: AtomicBool::new(false),
            is_validate_positions_complete: AtomicBool::new(false),
            error: Mutex::new(None),
            is_reconciliation_check_complete: AtomicBool::new(false),
            reconciliation_check_notify: Notify::new(),
        }
    }

    /// Java: `isComplete()`.
    pub(crate) fn is_complete(&self) -> bool {
        self.is_complete.load(Ordering::Acquire)
    }

    /// Java: `isValidatePositionsComplete()`.
    pub(crate) fn is_validate_positions_complete(&self) -> bool {
        self.is_validate_positions_complete.load(Ordering::Acquire)
    }

    /// Java: `markValidatePositionsComplete()`.
    pub(crate) fn mark_validate_positions_complete(&self) {
        self.is_validate_positions_complete.store(true, Ordering::Release);
    }

    /// Java: `isReconciliationCheckComplete()` —
    /// `reconciliationCheckFuture.isDone()`.
    pub(crate) fn is_reconciliation_check_complete(&self) -> bool {
        self.is_reconciliation_check_complete.load(Ordering::Acquire)
    }

    /// Java: `markReconciliationCheckComplete()` —
    /// `reconciliationCheckFuture.complete(null)`. Idempotent; wakes any
    /// app-side waiter blocked in `collect_fetch`.
    pub(crate) fn mark_reconciliation_check_complete(&self) {
        self.is_reconciliation_check_complete.store(true, Ordering::Release);
        self.reconciliation_check_notify.notify_waiters();
    }

    /// Borrow the [`Notify`] used to signal reconciliation-check
    /// completion. App-side waiters MUST create the `notified()` future
    /// BEFORE checking [`Self::is_reconciliation_check_complete`] to avoid a
    /// lost wakeup (create-future-then-check ordering).
    pub(crate) fn reconciliation_check_notify(&self) -> &Notify {
        &self.reconciliation_check_notify
    }

    /// Java: `completeSuccessfully()`. Completes the reconciliation-check
    /// future as a safety net (in case it wasn't already marked complete),
    /// then sets `is_complete`.
    pub(crate) fn complete_successfully(&self) {
        self.mark_reconciliation_check_complete();
        self.is_complete.store(true, Ordering::Release);
    }

    /// Java: `completeExceptionally(KafkaException e)` — completes the
    /// reconciliation-check future to unblock any waiters (the error is
    /// surfaced through the normal `check_inflight_poll` mechanism via the
    /// `error` field), stores the error, AND sets `is_complete`.
    ///
    /// The Rust name drops the Java spelling because CLAUDE.md §2 keeps
    /// "exception" out of Rust identifiers.
    pub(crate) fn complete_with_error(&self, err: Error) {
        self.mark_reconciliation_check_complete();
        let mut guard = match self.error.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        // Java overwrites unconditionally; do the same for fidelity.
        *guard = Some(err);
        drop(guard);
        self.is_complete.store(true, Ordering::Release);
    }

    /// Java: `error()` — returns `Optional<KafkaException>`.
    ///
    /// Clones the error if present (Java returns a shared reference; in
    /// Rust the receiver may need to inspect/raise it independently of
    /// the bg task observing it again).
    pub(crate) fn error(&self) -> Option<Error> {
        let guard = match self.error.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.clone()
    }
}

impl Default for AsyncPollState {
    fn default() -> Self {
        Self::new()
    }
}

impl ApplicationEvent {
    /// Java: `AsyncPollEvent.isExpired(time)` — only meaningful for the
    /// `AsyncPoll` variant. Returns `false` for any other variant.
    pub(crate) fn async_poll_is_expired(&self, current_time_ms: i64) -> bool {
        match self {
            Self::AsyncPoll { deadline_ms, .. } => current_time_ms >= *deadline_ms,
            _ => false,
        }
    }
}

/// Wraps an [`ApplicationEvent`] with the timestamp at which it was
/// enqueued. Java stores `enqueuedMs` on the event itself; we keep it on
/// the envelope so the variant payload stays minimal and the reaper /
/// debug-logging concerns are isolated to the channel layer.
pub(crate) struct ApplicationEventEnvelope {
    pub event: ApplicationEvent,
    /// Wall-clock timestamp (milliseconds) at which the event was added to
    /// the channel. Set by [`crate::consumer::internals::events::ApplicationEventHandler::add`].
    pub enqueued_ms: i64,
}

impl std::fmt::Debug for ApplicationEventEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApplicationEventEnvelope")
            .field("event", &self.event)
            .field("enqueued_ms", &self.enqueued_ms)
            .finish()
    }
}

impl std::fmt::Display for ApplicationEventEnvelope {
    /// Java's `ApplicationEvent#toString` of the enqueued event (see
    /// [`ApplicationEvent::fmt_java`]).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.event.fmt_java(f, self.enqueued_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::super::CompletableEvent;
    use super::*;

    fn new_async_poll(deadline_ms: i64, poll_time_ms: i64) -> ApplicationEvent {
        ApplicationEvent::AsyncPoll { deadline_ms, poll_time_ms, state: Arc::new(AsyncPollState::new()) }
    }

    #[test]
    fn type_name_covers_every_variant() {
        let ev = new_async_poll(0, 0);
        assert_eq!(ev.type_name(), "AsyncPoll");

        let ev = ApplicationEvent::CommitOnClose;
        assert_eq!(ev.type_name(), "CommitOnClose");

        let ev = ApplicationEvent::NewTopicsMetadataUpdate;
        assert_eq!(ev.type_name(), "NewTopicsMetadataUpdate");
    }

    #[test]
    fn envelope_records_enqueued_ms() {
        let env = ApplicationEventEnvelope { event: new_async_poll(0, 0), enqueued_ms: 123 };
        assert_eq!(env.enqueued_ms, 123);
        assert_eq!(env.event.type_name(), "AsyncPoll");
    }

    #[test]
    fn display_is_java_to_string_before_the_event_is_enqueued() {
        let ev = ApplicationEvent::CommitOnClose;
        assert_eq!(format!("{}", ev), "CommitOnCloseEvent{type=COMMIT_ON_CLOSE, enqueuedMs=0}");
    }

    /// Java's `toString` of each event `ApplicationEventHandler#addAndGet`
    /// prints in its interrupt message, measured with the Kafka 4.4.0 client,
    /// `future=` left out (see [`ApplicationEvent::fmt_java`]).
    #[test]
    fn to_java_string_matches_java_for_every_add_and_get_event() {
        fn h<T: Send + 'static>(deadline_ms: i64) -> CompletableEventHandle<T> {
            CompletableEvent::make_completable_event::<T>(deadline_ms).0
        }
        let tp = || TopicPartition::new("t".to_string(), 0);
        let listener: Arc<dyn ConsumerRebalanceListener> = Arc::new(NoopListener);
        let cases: Vec<(ApplicationEvent, &str)> = vec![
            (
                ApplicationEvent::TopicSubscriptionChange {
                    handle: h(9),
                    topics: HashSet::from(["t".to_string()]),
                    listener: Some(Arc::clone(&listener)),
                },
                "TopicSubscriptionChangeEvent{type=TOPIC_SUBSCRIPTION_CHANGE, enqueuedMs=5, deadlineMs=9, \
                 listener=Optional[ConsumerRebalanceListener], topics=[t]}",
            ),
            (
                ApplicationEvent::TopicRe2JPatternSubscriptionChange {
                    handle: h(9),
                    pattern: SubscriptionPattern::new("t.*"),
                    listener: None,
                },
                "TopicRe2JPatternSubscriptionChangeEvent{type=TOPIC_RE2J_PATTERN_SUBSCRIPTION_CHANGE, enqueuedMs=5, \
                 deadlineMs=9, listener=Optional.empty, subscriptionPattern=t.*}",
            ),
            (
                ApplicationEvent::AssignmentChange {
                    handle: h(9),
                    current_time_ms: 4,
                    partitions: HashSet::from([tp()]),
                },
                "AssignmentChangeEvent{type=ASSIGNMENT_CHANGE, enqueuedMs=5, deadlineMs=9, currentTimeMs=4, \
                 partitions=[t-0]}",
            ),
            (
                ApplicationEvent::SeekUnvalidated { handle: h(9), partition: tp(), offset: 0, offset_epoch: None },
                "SeekUnvalidatedEvent{type=SEEK_UNVALIDATED, enqueuedMs=5, deadlineMs=9, partition=t-0, offset=0}",
            ),
            (
                ApplicationEvent::SeekUnvalidated { handle: h(9), partition: tp(), offset: 0, offset_epoch: Some(3) },
                "SeekUnvalidatedEvent{type=SEEK_UNVALIDATED, enqueuedMs=5, deadlineMs=9, partition=t-0, offset=0, \
                 offsetEpoch=3}",
            ),
            (
                ApplicationEvent::ResetOffset {
                    handle: h(9),
                    partitions: HashSet::from([tp()]),
                    offset_reset_strategy: AutoOffsetResetStrategy::EARLIEST,
                },
                "ResetOffsetEvent{type=RESET_OFFSET, enqueuedMs=5, deadlineMs=9, topicPartitions=[t-0], \
                 offsetStrategy=AutoOffsetResetStrategy{type=earliest}}",
            ),
            (
                ApplicationEvent::CheckAndUpdatePositions { handle: h(9) },
                "CheckAndUpdatePositionsEvent{type=CHECK_AND_UPDATE_POSITIONS, enqueuedMs=5, deadlineMs=9}",
            ),
            (
                ApplicationEvent::FetchCommittedOffsets { handle: h(9), partitions: HashSet::from([tp()]) },
                "FetchCommittedOffsetsEvent{type=FETCH_COMMITTED_OFFSETS, enqueuedMs=5, deadlineMs=9, \
                 partitions=[t-0]}",
            ),
            (
                ApplicationEvent::CurrentLag {
                    handle: h(9),
                    partition: tp(),
                    isolation_level: IsolationLevel::ReadUncommitted,
                },
                "CurrentLagEvent{type=CURRENT_LAG, enqueuedMs=5, deadlineMs=9, partition=t-0, \
                 isolationLevel=read_uncommitted}",
            ),
            (
                ApplicationEvent::ListOffsets {
                    handle: h(9),
                    timestamps_to_search: HashMap::from([(tp(), 0)]),
                    require_timestamps: true,
                },
                "ListOffsetsEvent{type=LIST_OFFSETS, enqueuedMs=5, deadlineMs=9, timestampsToSearch={t-0=0}, \
                 requireTimestamps=true}",
            ),
            (
                ApplicationEvent::TopicMetadata { handle: h(9), topic: "t".to_string() },
                "TopicMetadataEvent{type=TOPIC_METADATA, enqueuedMs=5, deadlineMs=9, topic=t}",
            ),
            (
                ApplicationEvent::AllTopicsMetadata { handle: h(9) },
                "AllTopicsMetadataEvent{type=ALL_TOPICS_METADATA, enqueuedMs=5, deadlineMs=9}",
            ),
            (
                ApplicationEvent::PausePartitions { handle: h(9), partitions: HashSet::from([tp()]) },
                "PausePartitionsEvent{type=PAUSE_PARTITIONS, enqueuedMs=5, deadlineMs=9, partitions=[t-0]}",
            ),
            (
                ApplicationEvent::ResumePartitions { handle: h(9), partitions: HashSet::from([tp()]) },
                "ResumePartitionsEvent{type=RESUME_PARTITIONS, enqueuedMs=5, deadlineMs=9, partitions=[t-0]}",
            ),
            (
                ApplicationEvent::LeaveGroupOnClose {
                    handle: h(9),
                    membership_operation: GroupMembershipOperation::LeaveGroup,
                },
                "LeaveGroupOnCloseEvent{type=LEAVE_GROUP_ON_CLOSE, enqueuedMs=5, deadlineMs=9}",
            ),
            (
                ApplicationEvent::ApplyAssignment {
                    handle: h(i64::MAX),
                    assigned_partitions: vec![tp()],
                    added_partitions: vec![tp()],
                },
                "ApplyAssignmentEvent{type=APPLY_ASSIGNMENT, enqueuedMs=5, deadlineMs=9223372036854775807, \
                 assignedPartitions=[t-0], addedPartitions=[t-0]}",
            ),
        ];
        for (event, java) in cases {
            assert_eq!(event.to_java_string(5), java);
        }
    }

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

    #[test]
    fn envelope_display_includes_enqueued_ms() {
        let env = ApplicationEventEnvelope { event: ApplicationEvent::CommitOnClose, enqueued_ms: 7 };
        assert_eq!(format!("{}", env), "CommitOnCloseEvent{type=COMMIT_ON_CLOSE, enqueuedMs=7}");
    }

    #[test]
    fn async_poll_state_completes_successfully() {
        let state = AsyncPollState::new();
        assert!(!state.is_complete());
        assert!(!state.is_validate_positions_complete());
        assert!(state.error().is_none());

        state.mark_validate_positions_complete();
        assert!(state.is_validate_positions_complete());
        assert!(!state.is_complete());

        state.complete_successfully();
        assert!(state.is_complete());
        assert!(state.error().is_none());
    }

    #[test]
    fn async_poll_state_completes_with_error() {
        let state = AsyncPollState::new();
        state.complete_with_error(Error::timeout("boom"));
        assert!(state.is_complete());
        let err = state.error().expect("error present");
        assert!(matches!(err, Error::Timeout(_)));
    }

    #[test]
    fn async_poll_is_expired_compares_deadline() {
        let ev = new_async_poll(100, 50);
        assert!(!ev.async_poll_is_expired(50));
        assert!(ev.async_poll_is_expired(100));
        assert!(ev.async_poll_is_expired(200));

        // Non-AsyncPoll variants always return false.
        let other = ApplicationEvent::CommitOnClose;
        assert!(!other.async_poll_is_expired(i64::MAX));
    }

    #[test]
    fn on_metadata_error_dispatches_only_for_notifiable_variants() {
        // `AsyncPoll` is notifiable: state.error is populated.
        let state = Arc::new(AsyncPollState::new());
        let ev = ApplicationEvent::AsyncPoll { deadline_ms: 0, poll_time_ms: 0, state: Arc::clone(&state) };
        assert!(ev.on_metadata_error(Error::timeout("md")));
        assert!(state.is_complete());
        assert!(matches!(state.error().unwrap(), Error::Timeout(_)));

        // `CheckAndUpdatePositions` is notifiable.
        let (handle, mut rx, _erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::CheckAndUpdatePositions { handle };
        assert!(ev.on_metadata_error(Error::timeout("md")));
        assert!(matches!(rx.try_recv().unwrap(), Err(Error::Timeout(_))));

        // `ListOffsets` is notifiable.
        let (handle, mut rx, _erased) =
            CompletableEvent::make_completable_event::<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>>(0);
        let ev =
            ApplicationEvent::ListOffsets { handle, timestamps_to_search: HashMap::new(), require_timestamps: false };
        assert!(ev.on_metadata_error(Error::timeout("md")));
        assert!(matches!(rx.try_recv().unwrap(), Err(Error::Timeout(_))));

        // `TopicMetadata` is notifiable.
        let (handle, mut rx, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<PartitionInfo>>>(0);
        let ev = ApplicationEvent::TopicMetadata { handle, topic: "t".to_string() };
        assert!(ev.on_metadata_error(Error::timeout("md")));
        assert!(matches!(rx.try_recv().unwrap(), Err(Error::Timeout(_))));

        // `AllTopicsMetadata` is notifiable.
        let (handle, mut rx, _erased) =
            CompletableEvent::make_completable_event::<HashMap<String, Vec<PartitionInfo>>>(0);
        let ev = ApplicationEvent::AllTopicsMetadata { handle };
        assert!(ev.on_metadata_error(Error::timeout("md")));
        assert!(matches!(rx.try_recv().unwrap(), Err(Error::Timeout(_))));

        // Non-notifiable variants return false and do not consume the
        // handle's sender.
        let ev = ApplicationEvent::CommitOnClose;
        assert!(!ev.on_metadata_error(Error::timeout("md")));
    }

    /// Verifies `is_metadata_error_notifiable()` agrees with the set of
    /// variants for which `on_metadata_error()` returns `true`. The
    /// predicate is consumed by the bg-task drain in
    /// `consumer_network_thread.rs` to decide whether to query the
    /// delegate's metadata-error slot; drift between the two would
    /// silently change the behaviour at the per-event arm.
    #[test]
    fn metadata_error_notifiable_predicate_matches_on_metadata_error() {
        // For each variant we know is notifiable, the predicate must
        // return true and `on_metadata_error` must return true.
        let state = Arc::new(AsyncPollState::new());
        let ev = ApplicationEvent::AsyncPoll { deadline_ms: 0, poll_time_ms: 0, state };
        assert!(ev.is_metadata_error_notifiable());
        assert!(ev.on_metadata_error(Error::timeout("md")));

        let (handle, _rx, _erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::CheckAndUpdatePositions { handle };
        assert!(ev.is_metadata_error_notifiable());
        assert!(ev.on_metadata_error(Error::timeout("md")));

        // Non-notifiable variants: predicate false, dispatch false.
        let ev = ApplicationEvent::CommitOnClose;
        assert!(!ev.is_metadata_error_notifiable());
        assert!(!ev.on_metadata_error(Error::timeout("md")));

        let ev = ApplicationEvent::NewTopicsMetadataUpdate;
        assert!(!ev.is_metadata_error_notifiable());
        assert!(!ev.on_metadata_error(Error::timeout("md")));

        let ev = ApplicationEvent::StopFindCoordinatorOnClose;
        assert!(!ev.is_metadata_error_notifiable());
        assert!(!ev.on_metadata_error(Error::timeout("md")));
    }

    /// Verifies `erased_handle()` returns `Some` for variants extending
    /// Java's `CompletableApplicationEvent<T>` and `None` for
    /// non-completable variants.
    #[test]
    fn erased_handle_returns_some_for_completable_variants() {
        // Completable variants.
        let (h, _rx, _e) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::AssignmentChange { handle: h, current_time_ms: 0, partitions: HashSet::new() };
        assert!(ev.erased_handle().is_some());

        let (h, _rx, _e) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::Unsubscribe { handle: h };
        assert!(ev.erased_handle().is_some());

        let (h, _rx, _e) = CompletableEvent::make_completable_event::<()>(0);
        let ev =
            ApplicationEvent::LeaveGroupOnClose { handle: h, membership_operation: GroupMembershipOperation::Default };
        assert!(ev.erased_handle().is_some());

        // Non-completable variants.
        assert!(ApplicationEvent::CommitOnClose.erased_handle().is_none());
        assert!(ApplicationEvent::StopFindCoordinatorOnClose.erased_handle().is_none());
        assert!(ApplicationEvent::NewTopicsMetadataUpdate.erased_handle().is_none());

        // `AsyncPoll` is bare (NOT CompletableApplicationEvent) — see
        // §28 of consumer-threading.md. Despite being metadata-error-
        // notifiable, it must NOT register with the reaper.
        let state = Arc::new(AsyncPollState::new());
        let ev = ApplicationEvent::AsyncPoll { deadline_ms: 0, poll_time_ms: 0, state };
        assert!(
            ev.erased_handle().is_none(),
            "AsyncPoll extends ApplicationEvent (not CompletableApplicationEvent) — must not register"
        );
    }

    /// Verifies `metadata_error_notifiable_handle()` returns `Some` for
    /// the intersection of `is_metadata_error_notifiable()` and
    /// `erased_handle().is_some()`, and `None` everywhere else.
    ///
    /// Java analog: post-poll `maybeFailOnMetadataError(uncompletedEvents)`
    /// iterates `applicationEventReaper.uncompletedEvents()` (which is the
    /// `CompletableEvent` set) and filters for
    /// `MetadataErrorNotifiableEvent`. The intersection is exactly the
    /// 4 events: `CheckAndUpdatePositions`, `ListOffsets`,
    /// `TopicMetadata`, `AllTopicsMetadata` — NOT `AsyncPoll` (which is
    /// notifiable but not completable).
    #[test]
    fn metadata_error_notifiable_handle_returns_intersection() {
        // CheckAndUpdatePositions — notifiable AND completable.
        let (h, _rx, _e) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::CheckAndUpdatePositions { handle: h };
        assert!(ev.metadata_error_notifiable_handle().is_some());

        // ListOffsets — notifiable AND completable.
        let (h, _rx, _e) = CompletableEvent::make_completable_event(0);
        let ev = ApplicationEvent::ListOffsets {
            handle: h,
            timestamps_to_search: HashMap::new(),
            require_timestamps: false,
        };
        assert!(ev.metadata_error_notifiable_handle().is_some());

        // TopicMetadata — notifiable AND completable.
        let (h, _rx, _e) = CompletableEvent::make_completable_event(0);
        let ev = ApplicationEvent::TopicMetadata { handle: h, topic: "t".to_string() };
        assert!(ev.metadata_error_notifiable_handle().is_some());

        // AllTopicsMetadata — notifiable AND completable.
        let (h, _rx, _e) = CompletableEvent::make_completable_event(0);
        let ev = ApplicationEvent::AllTopicsMetadata { handle: h };
        assert!(ev.metadata_error_notifiable_handle().is_some());

        // AsyncPoll — notifiable but NOT completable. Must return None.
        let state = Arc::new(AsyncPollState::new());
        let ev = ApplicationEvent::AsyncPoll { deadline_ms: 0, poll_time_ms: 0, state };
        assert!(
            ev.metadata_error_notifiable_handle().is_none(),
            "AsyncPoll is notifiable but not CompletableEvent — must not appear in uncompletedEvents()"
        );

        // Completable but NOT notifiable — must return None.
        let (h, _rx, _e) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::AssignmentChange { handle: h, current_time_ms: 0, partitions: HashSet::new() };
        assert!(ev.metadata_error_notifiable_handle().is_none());

        // Neither notifiable nor completable.
        assert!(ApplicationEvent::CommitOnClose.metadata_error_notifiable_handle().is_none());
        assert!(
            ApplicationEvent::NewTopicsMetadataUpdate
                .metadata_error_notifiable_handle()
                .is_none()
        );
    }

    #[test]
    fn assignment_change_carries_current_time_ms() {
        let (handle, _rx, _erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::AssignmentChange { handle, current_time_ms: 1234, partitions: HashSet::new() };
        if let ApplicationEvent::AssignmentChange { current_time_ms, .. } = ev {
            assert_eq!(current_time_ms, 1234);
        } else {
            panic!("unexpected variant");
        }
    }

    #[test]
    fn leave_group_on_close_carries_membership_operation() {
        let (handle, _rx, _erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev =
            ApplicationEvent::LeaveGroupOnClose { handle, membership_operation: GroupMembershipOperation::LeaveGroup };
        if let ApplicationEvent::LeaveGroupOnClose { membership_operation, .. } = ev {
            assert_eq!(membership_operation, GroupMembershipOperation::LeaveGroup);
        } else {
            panic!("unexpected variant");
        }
    }

    #[test]
    fn current_lag_carries_isolation_level() {
        let (handle, _rx, _erased) = CompletableEvent::make_completable_event::<Option<i64>>(0);
        let ev = ApplicationEvent::CurrentLag {
            handle,
            partition: TopicPartition::new("t".to_string(), 0),
            isolation_level: IsolationLevel::ReadCommitted,
        };
        if let ApplicationEvent::CurrentLag { isolation_level, .. } = ev {
            assert_eq!(isolation_level, IsolationLevel::ReadCommitted);
        } else {
            panic!("unexpected variant");
        }
    }

    #[test]
    fn commit_async_carries_offsets_ready_and_optional_offsets() {
        // Variant accepts `None` for "commit all consumed".
        let (handle, _rx, _erased) =
            CompletableEvent::make_completable_event::<HashMap<TopicPartition, OffsetAndMetadata>>(0);
        let (offsets_ready, mut ready_rx, _ready_erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::CommitAsync { handle, offsets_ready, offsets: None };
        if let ApplicationEvent::CommitAsync { offsets, offsets_ready, .. } = ev {
            assert!(offsets.is_none());
            // Completing offsets_ready propagates to the receiver.
            assert!(offsets_ready.complete(()));
            assert!(matches!(ready_rx.try_recv().unwrap(), Ok(())));
        } else {
            panic!("unexpected variant");
        }
    }

    #[test]
    fn update_pattern_subscription_is_completable() {
        let (handle, _rx, _erased) = CompletableEvent::make_completable_event::<()>(0);
        let ev = ApplicationEvent::UpdatePatternSubscription { handle };
        assert_eq!(ev.type_name(), "UpdatePatternSubscription");
        if let ApplicationEvent::UpdatePatternSubscription { handle } = ev {
            assert!(handle.complete(()));
        } else {
            panic!("unexpected variant");
        }
    }
}
