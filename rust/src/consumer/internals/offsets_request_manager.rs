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

//! `OffsetsRequestManager` — drives `ListOffsets` and `OffsetsForLeaderEpoch`
//! requests required to reset and validate partition positions.
//!
//! Translated from
//! `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager`.
//!
//! ## Scope
//!
//! This translation covers the **reset** (`reset_positions_if_needed`),
//! **validate** (`validate_positions_if_needed`) and
//! **init-with-committed-offsets**
//! ([`Self::init_with_committed_offsets_if_needed`]) code paths that Java's
//! `updateFetchPositions` orchestrates. The remaining Java methods that
//! depend on `CommitRequestManager` (`fetch_offsets` for `list_offsets`,
//! `update_fetch_positions`, `prepare_fetch_offsets_requests`) are
//! deferred to Phase 10 commits 3b/3c.
//!
//! ## Concurrency
//!
//! All mutable state lives on `OffsetsRequestManager` itself, which the
//! consumer's bg task owns exclusively (consumer-threading.md §10). The
//! `Arc<Mutex<SubscriptionState>>` is borrowed for the brief critical
//! sections; no lock is held across an `.await` (CLAUDE.md §11.6).
//!
//! ## Pending-completion handling
//!
//! Java composes `CompletableFuture<...>` chains to attach response
//! handlers. The Rust translation enqueues an `UnsentRequest`, then —
//! when the bg task dispatches it — takes its
//! [`oneshot::Receiver<Result<ClientResponse, Error>>`] and
//! `spawn`s a small task that awaits the response and forwards the
//! result back into the manager via a `mpsc` channel. The manager
//! drains the channel on its next `poll`, applying the success/failure
//! handler from `OffsetFetcherUtils`. After enqueueing, the task wakes the
//! bg task (see `OffsetsManagerShared::completion_notify`) so that next
//! `poll` happens at once rather than after the network poll times out.

#![expect(dead_code)]

use crate::common::requests::ListOffsetsResponse;
use crate::common::utils::Time;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};

use crate::ApiVersions;
use crate::ClientResponse;
use crate::common::ClusterResource;
use crate::common::ClusterResourceListener;
use crate::common::requests::{
    ConcreteResponse, ListOffsetsRequest, OffsetsForLeaderEpochResponse, list_offsets_request,
};
use crate::common::{Error, IsolationLevel, Node, TopicPartition};
use crate::consumer::ConsumerLogTruncationError;
use crate::consumer::OffsetAndMetadata;
use crate::consumer::internals::ConsumerUtils;
use crate::list_offsets_request_data::ListOffsetsPartition;

use super::AutoOffsetResetStrategy;
use super::CommitRequestManager;
use super::ConsumerMetadata;
use super::OffsetAndTimestampInternal;
use super::OffsetsForLeaderEpochClient;
use super::RequestManager;
use super::{FetchPosition, SubscriptionState};
use super::{ListOffsetData, ListOffsetResult, OffsetFetcherUtils, PositionsValidator};
use super::{PollResult, UnsentRequest};

/// Tracks pending request completions that need to be processed on the
/// next `poll()` call.
pub(crate) enum PendingCompletion {
    ListOffsetsForReset {
        reset_timestamps: HashMap<TopicPartition, ListOffsetsPartition>,
        partition_strategies: HashMap<TopicPartition, AutoOffsetResetStrategy>,
        result: Result<ClientResponse, Error>,
    },
    OffsetsForLeaderEpoch {
        fetch_positions: HashMap<TopicPartition, FetchPosition>,
        result: Result<ClientResponse, Error>,
    },
    /// Per-node ListOffsets response for the `fetch_offsets` flow. The
    /// outer `state` accumulates partial results across all nodes (Java:
    /// `MultiNodeRequest.addPartialResult`); when every node has reported,
    /// the global future resolves.
    ListOffsetsForFetchOffsets {
        state: Arc<Mutex<ListOffsetsRequestState>>,
        node_partitions: HashMap<TopicPartition, ListOffsetsPartition>,
        result: Result<ClientResponse, Error>,
    },
}

/// Sender used to deliver the global outcome of a `fetch_offsets` call
/// to one waiter. Aliased to keep the `Vec<...>` declaration tractable
/// for clippy's `type_complexity` lint.
type FetchOffsetsWaiter = oneshot::Sender<Result<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>, Error>>;

/// An action chained onto a `fetch_offsets` result, run once when the result
/// completes, on success and on failure alike.
///
/// Java chains it with `fetchOffsets(...).whenComplete((__, error) -> ...)`,
/// which runs on the thread that completes the future. A `oneshot::Receiver`
/// cannot have a continuation attached, so the action travels with the request
/// state instead and runs at the same point: right after the waiters are
/// completed (`OffsetsRequestManager#currentLag`).
type WhenComplete = Box<dyn FnOnce() + Send>;

/// Per-`fetch_offsets` request state. Mirrors Java's
/// `OffsetsRequestManager.ListOffsetsRequestState`.
///
/// Accumulates per-node partial results until every node responds (or
/// fails), then routes the global outcome to all registered waiters and
/// — on full success — updates the subscription state HW/LSO via
/// [`OffsetFetcherUtils::update_subscription_state`].
///
/// Java tracks one `CompletableFuture<ListOffsetResult>` (the
/// "global result") whose downstream `whenComplete` handlers form a chain.
/// Rust uses a `Vec<oneshot::Sender>` for waiters because `oneshot` is
/// single-consumer. The reuse pattern (multiple `update_fetch_positions`
/// calls piggy-backing on the same fetch) does not apply here — each
/// `fetch_offsets` call is independent — but the second `fetchOffsets`
/// call from the same set of timestamps can fail with `StaleMetadataException`
/// and be parked on `requests_to_retry`, where it's replayed when
/// `OffsetsClusterListener::on_update` fires.
#[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager$ListOffsetsRequestState")]
pub(crate) struct ListOffsetsRequestState {
    /// The input timestamps the caller asked us to resolve. Java:
    /// `ListOffsetsRequestState.timestampsToSearch`.
    timestamps_to_search: HashMap<TopicPartition, i64>,
    /// Whether the broker must support precise timestamps (Java:
    /// `requireTimestamps`).
    require_timestamps: bool,
    /// Partitions whose `groupListOffsetRequests` failed (no leader) and
    /// must be retried after the next metadata update. Java:
    /// `ListOffsetsRequestState.remainingToSearch`.
    remaining_to_search: HashMap<TopicPartition, i64>,
    /// Offsets collected across all per-node responses. Java:
    /// `ListOffsetsRequestState.fetchedOffsets`.
    fetched_offsets: HashMap<TopicPartition, ListOffsetData>,
    /// Number of per-node responses still expected before the global
    /// future resolves. Java tracks this through a `MultiNodeRequest`
    /// inside `buildListOffsetsRequests`; we collapse it onto the request
    /// state to avoid maintaining a parallel struct.
    expected_responses: usize,
    /// Outer-future waiters. The driver completes each by `send`.
    waiters: Vec<FetchOffsetsWaiter>,
    /// `true` once the global result has been routed (either by success
    /// or failure). Once set, further per-node completions are ignored —
    /// mirrors Java's `CompletableFuture::complete` idempotency.
    completed: bool,
    /// If true, this request is never held back to be retried on a metadata
    /// update. It completes on the first attempt with whatever offsets were
    /// retrieved, leaving it to the caller to decide whether to issue another
    /// request. This is used by [`OffsetsRequestManager::current_lag`], which
    /// relies on the request always completing in order to clear its 'end
    /// offset requested' flag. Java: `ListOffsetsRequestState.oneShot`
    /// (KAFKA-20187).
    one_shot: bool,
    /// Actions chained onto the global result (see [`WhenComplete`]), run once
    /// after the waiters on completion, whichever way it completes.
    when_complete: Vec<WhenComplete>,
}

impl ListOffsetsRequestState {
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager$ListOffsetsRequestState#ListOffsetsRequestState"
    )]
    fn new(timestamps_to_search: HashMap<TopicPartition, i64>, require_timestamps: bool, one_shot: bool) -> Self {
        Self {
            timestamps_to_search,
            require_timestamps,
            remaining_to_search: HashMap::new(),
            fetched_offsets: HashMap::new(),
            expected_responses: 0,
            waiters: Vec::new(),
            completed: false,
            one_shot,
            when_complete: Vec::new(),
        }
    }

    /// Java: `addPartitionsToRetry`. Records the input timestamp for each
    /// partition that the broker couldn't serve (retriable error / unknown
    /// leader) so the metadata-update replay can rebuild requests.
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager$ListOffsetsRequestState#addPartitionsToRetry"
    )]
    fn add_partitions_to_retry(&mut self, partitions: &HashSet<TopicPartition>) {
        for tp in partitions {
            if let Some(ts) = self.timestamps_to_search.get(tp) {
                self.remaining_to_search.insert(tp.clone(), *ts);
            }
        }
    }
}

/// A deferred call to `init_with_partition_offsets_if_needed` scheduled by
/// the spawned [`Self::update_fetch_positions`] continuation. Carries the
/// originally-captured `initializing_partitions` set so the
/// `reset_initializing_positions` filter still excludes partitions added
/// to the assignment after the OffsetFetch was issued (Java parity:
/// `OffsetsRequestManager.testUpdatePositionsDoesNotResetPositionBeforeRetrievingOffsetsForNewlyAddedPartition`).
///
/// Decoupling this from `PendingCompletion` keeps the post-fetch reset
/// chain self-contained — the followup is owned by `update_fetch_positions`
/// and never interleaved with response-handling work.
struct PendingFollowupReset {
    initial_partitions: HashSet<TopicPartition>,
}

/// State shared between the [`OffsetsRequestManager`], its spawned response
/// forwarders' completions and the replay of parked requests.
///
/// The [`OffsetsClusterListener`] does NOT hold this struct: it only sets
/// [`Self::metadata_updated`], so it captures that flag alone. Holding the
/// whole struct would close a reference cycle — this struct owns
/// [`Self::metadata`], whose `Metadata` owns the boxed listener — that
/// `Arc` reference counting never frees, so every closed consumer would stay
/// allocated. Java builds the same cycle (`OffsetsRequestManager#OffsetsRequestManager`,
/// `metadata.addClusterUpdateListener(this)`) and its garbage collector frees
/// it. The replay itself ([`Self::replay_retries_after_metadata_update`]) runs
/// from [`OffsetsRequestManager::poll`].
///
/// Java carries every one of these as instance fields on
/// `OffsetsRequestManager` itself; the Rust split is a pure mechanical
/// consequence of the spawned forwarders and the deferred replay needing
/// `Arc` access vs. `&mut self` manager-poll access.
pub(crate) struct OffsetsManagerShared {
    pub(crate) subscription_state: Arc<Mutex<SubscriptionState>>,
    pub(crate) metadata: Arc<ConsumerMetadata>,
    pub(crate) isolation_level: IsolationLevel,
    pub(crate) request_timeout_ms: i64,
    pub(crate) offset_fetcher_utils: Arc<OffsetFetcherUtils>,
    pub(crate) pending_completions_tx: mpsc::UnboundedSender<PendingCompletion>,
    /// Requests built but not yet drained by `poll`. Java:
    /// `requestsToSend`.
    pub(crate) requests_to_send: Mutex<Vec<UnsentRequest>>,
    /// Per-`fetch_offsets` request state queued for replay when the next
    /// metadata update arrives. Java: `requestsToRetry` (a `HashSet`).
    /// Rust uses a `Vec` because deduplication is by-pointer (`Arc::ptr_eq`)
    /// not value equality — Java relies on Java identity hash for the
    /// equivalent semantic.
    pub(crate) requests_to_retry: Mutex<Vec<Arc<Mutex<ListOffsetsRequestState>>>>,
    /// Set to `true` by [`OffsetsClusterListener::on_update`] when the
    /// metadata cache advances; consumed by [`OffsetsRequestManager::poll`]
    /// to replay any requests parked on [`Self::requests_to_retry`].
    ///
    /// **Why defer?** Java fires `ClusterResourceListener.onUpdate` from
    /// inside `Metadata::update`, which holds `Metadata`'s internal lock.
    /// Java's `synchronized` is reentrant, so the listener can call back
    /// into `metadata.currentLeader(tp)` and other accessors without
    /// deadlock. Rust's `std::sync::Mutex` is NOT reentrant — calling
    /// `metadata.current_leader(tp)` from inside `on_update` would
    /// deadlock. We avoid the deadlock by flagging the update here and
    /// draining the retry queue on the next `poll()` (which holds no
    /// metadata locks). The observable behaviour matches Java: the
    /// retried requests appear on `requests_to_send` before the next
    /// network poll.
    ///
    /// An `Arc` so the listener can hold the flag without holding this
    /// struct (see the struct docs).
    pub(crate) metadata_updated: Arc<std::sync::atomic::AtomicBool>,
    /// Nodes for which the manager wants the bg task to invoke
    /// `NetworkClientDelegate::try_connect` on its next iteration. Mirrors
    /// Java's `networkClientDelegate.tryConnect(node)` side effect inside
    /// `sendOffsetsForLeaderEpochRequestsAndValidatePositions`.
    ///
    /// Drained by [`OffsetsRequestManager::poll`] into
    /// [`PollResult::try_connect`].
    pub(crate) try_connect_queue: Mutex<Vec<Node>>,
    /// The bg task's wakeup `Notify` (a clone of the consumer's
    /// `event_notify`, i.e. the selector wakeup — Java's `Selector.wakeup()`;
    /// never the user-facing `WakeupTrigger`, consumer-threading.md §31),
    /// poked whenever work for [`OffsetsRequestManager::poll`] is queued off
    /// the bg loop:
    ///
    /// - a spawned response forwarder has queued a [`PendingCompletion`] on
    ///   [`Self::pending_completions_tx`] (`ListOffsets` for `fetch_offsets`
    ///   / the reset path, `OffsetsForLeaderEpoch` for validation);
    /// - the spawned committed-offsets follow-up of `update_fetch_positions`
    ///   has queued a [`PendingFollowupReset`] on the manager's
    ///   `pending_followup_tx`;
    /// - `update_fetch_positions`, which the `AsyncPoll` event runs on a
    ///   spawned task, has queued requests or connection attempts.
    ///
    /// Java completes the request's future inside `client.poll`
    /// (`NetworkClientDelegate.FutureCompletionHandler#onComplete` → the `whenComplete`
    /// continuations of `OffsetsRequestManager#buildListOffsetRequestToNode`,
    /// `#fetchOffsets` and `#buildOffsetsForLeaderEpochRequestToNode`), so the
    /// application's `addAndGet` returns as soon as the
    /// response is read (and an `AsyncPollEvent`'s requests are queued before
    /// the same `runOnce` polls the request managers). Here the work lands
    /// after the bg loop has polled this manager, and only
    /// [`OffsetsRequestManager::poll`] drains it, so without this poke the
    /// loop parks in its next network poll for up to `MAX_POLL_TIMEOUT_MS`
    /// (5 s) before the work is handled — the same gap
    /// [`FetchRequestManager::set_completion_notify`] closes for fetches.
    /// `notify_one` stores a permit, so a send that lands before the loop
    /// parks still wakes it, and a burst of wakes costs at most one extra loop
    /// iteration. Wired once via
    /// [`OffsetsRequestManager::set_completion_notify`]; unset in tests that
    /// drive no bg task.
    ///
    /// [`FetchRequestManager::set_completion_notify`]: crate::consumer::internals::FetchRequestManager::set_completion_notify
    pub(crate) completion_notify: std::sync::OnceLock<Arc<tokio::sync::Notify>>,
    /// Test seam: runs once between the per-partition leader lookup and the
    /// regroup by node in `group_list_offset_requests`, so a test can update
    /// the metadata in that window. It reproduces the race KAFKA-20312 guards
    /// against with the real metadata, where Java's test stubs
    /// `metadata.fetch()` with Mockito instead.
    #[cfg(test)]
    pub(crate) before_regroup_for_test: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl OffsetsManagerShared {
    /// Pokes the bg task's wakeup `Notify`, if installed, so its network poll
    /// returns and the next `run_once` polls this manager. See
    /// [`Self::completion_notify`]. For callers on `&self`; a spawned task
    /// pokes the handle from [`Self::completion_notify_for_task`] instead.
    fn wake_background_task(&self) {
        if let Some(notify) = self.completion_notify.get() {
            notify.notify_one();
        }
    }

    /// Queues a response forwarder's [`PendingCompletion`] for the next
    /// [`OffsetsRequestManager::poll`] and pokes `notify` (the forwarder's
    /// [`Self::completion_notify_for_task`]) so that poll happens at once.
    /// Nothing is woken when the manager (the receiver) is gone.
    fn forward_completion(
        tx: &mpsc::UnboundedSender<PendingCompletion>,
        notify: Option<&Arc<tokio::sync::Notify>>,
        completion: PendingCompletion,
    ) {
        if tx.send(completion).is_ok()
            && let Some(notify) = notify
        {
            notify.notify_one();
        }
    }

    /// Number of requests and connection attempts queued for the next
    /// [`OffsetsRequestManager::poll`].
    fn queued_poll_work(&self) -> usize {
        let requests = self.requests_to_send.lock().expect("requests_to_send mutex poisoned").len();
        let try_connect = self.try_connect_queue.lock().expect("try_connect_queue mutex poisoned").len();
        requests + try_connect
    }

    /// The [`Self::completion_notify`] a spawned forwarder captures and pokes
    /// after it has queued a completion for [`OffsetsRequestManager::poll`].
    ///
    /// The forwarder captures the `Notify`, never the shared state: it awaits
    /// a oneshot whose sender sits in the `UnsentRequest` on
    /// [`Self::requests_to_send`], so holding the shared state would keep that
    /// sender, and with it the forwarder and the shared state, alive after the
    /// manager is dropped, for as long as the runtime running the forwarder
    /// lives. A production consumer's dedicated runtime is dropped with the
    /// manager and drops the forwarder with it; a runtime that outlives the
    /// manager, as in a unit test, would not.
    /// The consumer wires the notify right after construction, before any
    /// request is built, so reading it at spawn time loses nothing. Mirrors
    /// `FetchRequestManager`'s capture of its `completion_notify`.
    fn completion_notify_for_task(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.completion_notify.get().cloned()
    }

    /// Mirrors Java's `prepareFetchOffsetsRequests(timestampsToSearch,
    /// requireTimestamps, listOffsetsRequestState)`.
    ///
    /// Builds per-leader `ListOffsets` requests for `timestamps_to_search`
    /// and enqueues them on [`Self::requests_to_send`]. Partitions whose
    /// leader is unknown to the metadata snapshot are added to the
    /// request state's `remaining_to_search`, and — if no requests could
    /// be built at all — the entire state is parked on
    /// [`Self::requests_to_retry`] so the next
    /// [`OffsetsClusterListener::on_update`] replays it.
    ///
    /// `&Arc<Self>` rather than `&self` because the spawned per-node
    /// response forwarder needs a strong reference. The listener path
    /// also passes `Arc<Self>` (it owns one).
    fn prepare_fetch_offsets_requests(
        self_arc: &Arc<Self>,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
        require_timestamps: bool,
        state: &Arc<Mutex<ListOffsetsRequestState>>,
    ) {
        match Self::build_list_offsets_requests(self_arc, timestamps_to_search, require_timestamps, state) {
            Ok(unsent_requests) => {
                let mut guard = self_arc.requests_to_send.lock().expect("requests_to_send mutex poisoned");
                guard.extend(unsent_requests);
            },
            Err(StaleMetadata) => {
                // The state's `remaining_to_search` is already populated
                // with every input partition (since none had a leader).
                // Java (`org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#buildListOffsetsRequests`):
                // a one-shot request completes with what it has (nothing) instead of
                // waiting for a metadata update.
                let one_shot = state.lock().expect("ListOffsetsRequestState mutex poisoned").one_shot;
                if one_shot {
                    Self::complete_with_result_so_far(self_arc, state);
                } else {
                    // Java: `requestsToRetry.add(listOffsetsRequestState)`.
                    let mut guard = self_arc.requests_to_retry.lock().expect("requests_to_retry mutex poisoned");
                    guard.push(state.clone());
                }
            },
        }
    }

    /// Mirrors Java's
    /// `buildListOffsetsRequests(timestampsToSearch, requireTimestamps,
    /// listOffsetsRequestState)`.
    ///
    /// Returns the list of `UnsentRequest`s built for partitions with
    /// known leaders, or `Err(StaleMetadata)` when not a single partition
    /// has a known leader — the caller parks the state on
    /// `requests_to_retry`.
    fn build_list_offsets_requests(
        self_arc: &Arc<Self>,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
        require_timestamps: bool,
        state: &Arc<Mutex<ListOffsetsRequestState>>,
    ) -> Result<Vec<UnsentRequest>, StaleMetadata> {
        log::debug!("Building ListOffsets request for partitions {:?}", timestamps_to_search.keys());
        let by_node = Self::group_list_offset_requests(self_arc, timestamps_to_search, Some(state));
        if by_node.is_empty() {
            return Err(StaleMetadata);
        }

        let mut unsent_requests: Vec<UnsentRequest> = Vec::new();
        let node_count = by_node.len();
        {
            let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
            // Java initialises `expectedResponses` to `nodeCount`. We add
            // here so an interleaved second `fetch_offsets` call (parked
            // and replayed) accumulates on top of in-flight expectations.
            guard.expected_responses = guard.expected_responses.saturating_add(node_count);
        }

        for (node, target_times) in by_node {
            let mut builder = list_offsets_request::Builder::for_consumer(require_timestamps, self_arc.isolation_level);
            let topics = crate::common::requests::ListOffsetsRequest::to_list_offsets_topics(&target_times);
            builder.set_target_times(topics);
            builder.set_timeout_ms(self_arc.request_timeout_ms as i32);

            log::debug!("Creating ListOffset request for broker {} to fetch offsets", node);

            let mut unsent = UnsentRequest::new(Box::new(builder), Some(node));
            let response_rx = unsent.take_response_receiver().expect("receiver fresh");
            let tx = self_arc.pending_completions_tx.clone();
            let notify_for_task = self_arc.completion_notify_for_task();
            let state_for_task = Arc::clone(state);
            let target_times_for_task = target_times.clone();
            tokio::spawn(async move {
                let result = match response_rx.await {
                    Ok(r) => r,
                    Err(_) => Err(Error::new(crate::common::protocol::Errors::NetworkError)),
                };
                OffsetsManagerShared::forward_completion(
                    &tx,
                    notify_for_task.as_ref(),
                    PendingCompletion::ListOffsetsForFetchOffsets {
                        state: state_for_task,
                        node_partitions: target_times_for_task,
                        result,
                    },
                );
            });
            unsent_requests.push(unsent);
        }
        Ok(unsent_requests)
    }

    /// Mirrors Java's
    /// `groupListOffsetRequests(timestampsToSearch, listOffsetsRequestState)`.
    ///
    /// Looks up the current leader for each partition in the metadata
    /// cache; partitions without a known leader are recorded on the
    /// state's `remaining_to_search` (when `state` is `Some`) and a
    /// metadata-update is scheduled. Returns the grouped per-node map of
    /// `ListOffsetsPartition` payloads ready to be packed into a single
    /// per-broker request.
    fn group_list_offset_requests(
        self_arc: &Arc<Self>,
        timestamps_to_search: &HashMap<TopicPartition, i64>,
        state: Option<&Arc<Mutex<ListOffsetsRequestState>>>,
    ) -> HashMap<crate::common::Node, HashMap<TopicPartition, ListOffsetsPartition>> {
        let mut partition_data_map: HashMap<TopicPartition, ListOffsetsPartition> = HashMap::new();

        for (tp, &offset) in timestamps_to_search {
            let leader_and_epoch = self_arc.metadata.current_leader(tp);
            if leader_and_epoch.leader.is_none() {
                log::debug!("Leader for partition {} is unknown for fetching offset {}", tp, offset);
                self_arc.metadata.metadata_arc().request_update(true);
                if let Some(state_arc) = state {
                    let mut guard = state_arc.lock().expect("ListOffsetsRequestState mutex poisoned");
                    guard.remaining_to_search.insert(tp.clone(), offset);
                }
            } else {
                let current_leader_epoch = leader_and_epoch.epoch.unwrap_or(ListOffsetsResponse::UNKNOWN_EPOCH);
                let mut part = ListOffsetsPartition::new();
                part.set_partition_index(tp.partition());
                part.set_timestamp(offset);
                part.set_current_leader_epoch(current_leader_epoch);
                partition_data_map.insert(tp.clone(), part);
            }
        }
        #[cfg(test)]
        if let Some(hook) = self_arc
            .before_regroup_for_test
            .lock()
            .expect("before_regroup_for_test mutex poisoned")
            .take()
        {
            hook();
        }
        // Java (KAFKA-20312,
        // `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#groupListOffsetRequests`): a partition
        // whose leader vanished between the lookup above and the regroup is searched again after a metadata update.
        let mut partitions_skipped_in_regroup: HashSet<TopicPartition> = HashSet::new();
        let result = OffsetFetcherUtils::regroup_partition_map_by_node(
            &self_arc.metadata,
            &partition_data_map,
            &mut partitions_skipped_in_regroup,
        );
        if !partitions_skipped_in_regroup.is_empty() {
            self_arc.metadata.metadata_arc().request_update(false);
            if let Some(state_arc) = state {
                let mut guard = state_arc.lock().expect("ListOffsetsRequestState mutex poisoned");
                for tp in partitions_skipped_in_regroup {
                    if let Some(&timestamp) = timestamps_to_search.get(&tp) {
                        guard.remaining_to_search.insert(tp, timestamp);
                    }
                }
            }
        }
        result
    }

    /// Mirrors the success branch of Java's per-`buildListOffsetsRequests`
    /// `whenComplete` plus the `MultiNodeRequest.addPartialResult` /
    /// `onComplete` chain.
    ///
    /// Applies the per-node `ListOffsetResult` to the shared state.
    /// When all expected responses have arrived, the global outcome is
    /// routed to every waiter on the state, the subscription state's
    /// HW/LSO is updated, and — if any partitions still need to be
    /// searched (retriable errors) — the state is re-parked on
    /// `requests_to_retry` and a metadata update is scheduled.
    fn apply_partial_result(
        self_arc: &Arc<Self>,
        state: &Arc<Mutex<ListOffsetsRequestState>>,
        node_partitions: &HashMap<TopicPartition, ListOffsetsPartition>,
        partial: ListOffsetResult,
    ) {
        let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
        if guard.completed {
            return;
        }
        // Java: `fetchedOffsets.putAll(multiNodeResult.fetchedOffsets)` +
        // `addPartitionsToRetry(multiNodeResult.partitionsToRetry)`.
        // `expectedResponses` is decremented once *per node*, not per
        // partition.
        for (tp, data) in partial.fetched_offsets {
            guard.fetched_offsets.insert(tp, data);
        }
        guard.add_partitions_to_retry(&partial.partitions_to_retry);
        // Apply HW/LSO updates from the partial result (Java:
        // `offsetFetcherUtils.updateSubscriptionState(multiNodeResult.fetchedOffsets, isolationLevel)`).
        // Borrow the inner fetched_offsets map (the
        // `OffsetFetcherUtils::update_subscription_state` API takes
        // `&HashMap<TopicPartition, ListOffsetData>`).
        let just_fetched: HashMap<TopicPartition, ListOffsetData> =
            partial_fetched_for_node(&guard.fetched_offsets, node_partitions.keys());
        // Drop the guard before calling into the utils (which locks the
        // subscription state mutex) — CLAUDE.md §16.
        let isolation_level = self_arc.isolation_level;
        drop(guard);
        if let Err(err) = self_arc
            .offset_fetcher_utils
            .update_subscription_state(&just_fetched, isolation_level)
        {
            log::debug!(
                "Skipped HW/LSO subscription-state update for {} partitions: {}",
                just_fetched.len(),
                err
            );
        }

        // Reacquire the guard to update the expected-responses counter
        // and possibly route the global result.
        let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
        if guard.expected_responses == 0 {
            return;
        }
        guard.expected_responses -= 1;
        if guard.expected_responses > 0 {
            return;
        }

        // Last response — finalise. Java
        // (`org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#buildListOffsetsRequests`): a one-shot
        // request completes even with partitions left to search, reporting them as partitions to retry (KAFKA-20187).
        if guard.remaining_to_search.is_empty() || guard.one_shot {
            drop(guard);
            Self::complete_with_result_so_far(self_arc, state);
        } else {
            // Java: `requestsToRetry.add(listOffsetsRequestState);
            // metadata.requestUpdate(false);`. NOTE: the transient-topic
            // hook does NOT fire here — the global result hasn't
            // completed (the state is parked for retry). Java's
            // `whenComplete` will fire on the eventual completion when
            // the retry resolves it.
            self_arc.metadata.metadata_arc().request_update(false);
            drop(guard);
            self_arc
                .requests_to_retry
                .lock()
                .expect("requests_to_retry mutex poisoned")
                .push(state.clone());
        }
    }

    /// Routes a hard failure (network / authentication / topic-auth) to
    /// every waiter on the request state and marks the state completed.
    ///
    /// Mirrors Java's `globalResult.completeExceptionally(error)` /
    /// `listOffsetsRequestState.globalResult.completeExceptionally(error)`.
    /// Also fires the `clearTransientTopics` hook because Java's
    /// `whenComplete` runs on the failure branch too.
    fn fail_request_state(self_arc: &Arc<Self>, state: &Arc<Mutex<ListOffsetsRequestState>>, err: Error) {
        let (waiters, when_complete) = {
            let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
            if guard.completed {
                return;
            }
            guard.completed = true;
            (std::mem::take(&mut guard.waiters), std::mem::take(&mut guard.when_complete))
        };
        for waiter in waiters {
            let _ = waiter.send(Err(err.clone()));
        }
        // Java parity
        // (`org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#fetchOffsets(Map,boolean,boolean)` —
        // `whenComplete` fires on success AND failure).
        self_arc.metadata.clear_transient_topics();
        for action in when_complete {
            action();
        }
    }

    /// Completes the global result with the offsets retrieved so far,
    /// reporting any partitions that are still outstanding as partitions to
    /// retry. Java: `ListOffsetsRequestState.completeWithResultSoFar`
    /// (KAFKA-20187).
    ///
    /// Java completes `globalResult` with a `ListOffsetResult(fetchedOffsets,
    /// remainingToSearch.keySet())`, and the `whenComplete` registered in
    /// `fetchOffsets` turns it into `buildOffsetsForTimeInternalResult(
    /// timestampsToSearch, fetchedOffsets)` and clears the transient topics.
    /// Rust folds those steps: every input partition appears in the result,
    /// `None` for one still outstanding.
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager$ListOffsetsRequestState#completeWithResultSoFar"
    )]
    fn complete_with_result_so_far(self_arc: &Arc<Self>, state: &Arc<Mutex<ListOffsetsRequestState>>) {
        let (result, waiters, when_complete) = {
            let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
            if guard.completed {
                return;
            }
            guard.completed = true;
            let result =
                OffsetFetcherUtils::build_offsets_for_times_result(&guard.timestamps_to_search, &guard.fetched_offsets);
            (
                result,
                std::mem::take(&mut guard.waiters),
                std::mem::take(&mut guard.when_complete),
            )
        };
        for waiter in waiters {
            let _ = waiter.send(Ok(result.clone()));
        }
        // Java: `listOffsetsRequestState.globalResult.whenComplete(...
        // metadata.clearTransientTopics(); ...)`. The hook fires on BOTH
        // success and failure paths
        // (`org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#fetchOffsets(Map,boolean,boolean)`);
        // `fail_request_state` handles the failure branch.
        self_arc.metadata.clear_transient_topics();
        for action in when_complete {
            action();
        }
    }
}

/// Marker error returned by [`OffsetsManagerShared::build_list_offsets_requests`]
/// when not a single partition has a known leader. Java throws
/// `StaleMetadataException` to signal the same condition. We use a Rust
/// unit struct to keep the failure path zero-allocation and to make the
/// signature self-documenting.
struct StaleMetadata;

/// Returns a sub-map of `fetched_offsets` restricted to the keys of
/// `node_partitions`. Used to subset the cumulative `fetched_offsets`
/// down to "only the entries from this per-node response" before passing
/// into `update_subscription_state`.
fn partial_fetched_for_node<'a>(
    fetched_offsets: &HashMap<TopicPartition, ListOffsetData>,
    node_partitions: impl IntoIterator<Item = &'a TopicPartition>,
) -> HashMap<TopicPartition, ListOffsetData> {
    let mut out: HashMap<TopicPartition, ListOffsetData> = HashMap::new();
    for tp in node_partitions {
        if let Some(data) = fetched_offsets.get(tp) {
            out.insert(tp.clone(), data.clone());
        }
    }
    out
}

/// The KIP-848 `OffsetsRequestManager`. Drives `ListOffsets` (for offset
/// reset, position validation and `fetch_offsets`) and
/// `OffsetsForLeaderEpoch` (for position validation) requests.
///
/// Java: `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager`
/// (which extends `RequestManager` and `ClusterResourceListener`). The
/// Rust translation factors the `ClusterResourceListener` callback into a
/// separate handle struct ([`OffsetsClusterListener`]) so we can register
/// the callback with `Metadata::add_cluster_update_listener` without
/// binding the listener's lifetime to the manager's `&mut`. The listener
/// holds only the `metadata_updated` flag; the state shared with spawned
/// tasks lives in [`OffsetsManagerShared`].
#[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager")]
pub(crate) struct OffsetsRequestManager {
    /// State shared with the deferred replay of parked requests. The
    /// [`OffsetsClusterListener`] holds only its `metadata_updated` flag.
    shared: Arc<OffsetsManagerShared>,
    /// Java: `private final Time time`.
    time: Arc<dyn Time>,
    /// Java: `defaultApiTimeoutMs`. Used by
    /// [`Self::init_with_committed_offsets_if_needed`] to compute the
    /// internal `fetchCommittedDeadlineMs` (Java
    /// `OffsetsRequestManager#initWithCommittedOffsetsIfNeeded`).
    default_api_timeout_ms: i64,
    api_versions: Arc<ApiVersions>,
    /// Optional handle to the commit manager — `None` when the consumer
    /// has no group. Java's `OffsetsRequestManager` accepts the commit
    /// manager as a non-null parameter but the
    /// `initWithCommittedOffsetsIfNeeded` path explicitly returns early
    /// when no group is configured; this Rust translation collapses both
    /// cases into `None`.
    commit_request_manager: Option<Arc<CommitRequestManager>>,
    /// The in-flight `OffsetFetch` triggered by the most-recent
    /// [`Self::init_with_committed_offsets_if_needed`] call. Java:
    /// `pendingOffsetFetchEvent`. Reused by subsequent calls when the
    /// initializing-partition set matches, so a poll that times out
    /// while an `OffsetFetch` is still in flight does not waste the
    /// outstanding request. Cleared when ANY committed-offset fetch
    /// resolves, as Java's `whenComplete` sets the field to `null`
    /// unconditionally.
    pending_offset_fetch_event: Arc<Mutex<Option<PendingFetchCommittedRequest>>>,

    /// Completions waiting to be applied on the next `poll` call.
    /// `Mutex` because the receiver-side `tokio::spawn` writes into it
    /// from another task.
    pending_completions_rx: mpsc::UnboundedReceiver<PendingCompletion>,
    /// Pending `init_with_partition_offsets_if_needed` follow-ups
    /// scheduled by the spawned task driving
    /// [`Self::update_fetch_positions`]. Drained on the next `poll` —
    /// Java performs this in-line inside `whenComplete`; the Rust bg
    /// task achieves the same effect by deferring to the request-manager
    /// `poll` call, which owns `&mut self` and can mutate
    /// `requests_to_send`.
    pending_followup_rx: mpsc::UnboundedReceiver<PendingFollowupReset>,
    pending_followup_tx: mpsc::UnboundedSender<PendingFollowupReset>,
    /// Java: `cachedUpdatePositionsException`. Stores an error that
    /// occurred during a previous `updateFetchPositions` call whose
    /// triggering event already expired by the time the inner OffsetFetch
    /// chain resolved. Surfaced on the next call via
    /// [`Self::maybe_complete_with_previous_error`] (Java parity:
    /// `OffsetsRequestManager.maybeCompleteWithPreviousException`).
    cached_update_positions_error: Arc<Mutex<Option<Error>>>,
    closing: bool,
}

/// In-flight `OffsetFetch` carrying the set of initializing partitions
/// that triggered it plus the waiter list of that fetch, which a later
/// caller with the same partition set joins (the "reuse" path).
///
/// Mirrors Java's `OffsetsRequestManager.PendingFetchCommittedRequest`.
/// Java holds a `CompletableFuture` whose downstream `whenComplete`
/// handlers form a chain; Rust uses a list of `oneshot::Sender`s because
/// `oneshot::Receiver` is single-consumer.
#[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager$PendingFetchCommittedRequest")]
struct PendingFetchCommittedRequest {
    requested_partitions: HashSet<TopicPartition>,
    /// Senders waiting for this fetch to resolve. The first entry is for
    /// the caller that issued the fetch; each reuse adds another sender.
    ///
    /// The list belongs to ONE fetch: its completion task holds the other
    /// handle and, when the fetch resolves, drains it and forwards the
    /// result (or its `()` ack on success — offsets are written into the
    /// `SubscriptionState` as side effects) to those senders only. Java's
    /// equivalent is that each caller's future is chained onto the fetch it
    /// created or reused, so a fetch that is replaced in the slot still
    /// completes its own callers, and never completes a newer fetch's.
    ///
    /// Lock order: the `pending_offset_fetch_event` slot lock is taken
    /// before this list's lock, both when a caller joins and when the
    /// completion task clears the slot and drains the list. A caller can
    /// therefore only join while the fetch is still in the slot, i.e.
    /// before its list is drained.
    waiters: CommittedFetchWaiters,
}

/// The waiter list of one committed-offset fetch, shared between the
/// pending-fetch slot (so a same-set caller can join it) and the fetch's
/// completion task (which drains it).
type CommittedFetchWaiters = Arc<Mutex<Vec<oneshot::Sender<Result<(), Error>>>>>;

/// The error used when a committed-offset fetch's result channel closes
/// without a value: the commit manager dropped the fetch's sender, or the
/// completion task holding a caller's sender was dropped before it ran (e.g.
/// the runtime shut down). See `init_with_committed_offsets_if_needed`.
///
/// This state has no Java counterpart. In Java
/// (`OffsetsRequestManager.initWithCommittedOffsetsIfNeeded`) each caller's
/// `result` future is completed by a `whenComplete` handler hung off
/// `commitRequestManager.fetchOffsets(...)`, so a caller resolves with
/// whatever the fetch yields: success, or — once `fetchCommittedDeadlineMs`
/// passes — the `TimeoutException` that
/// `CommitRequestManager.fetchOffsetsWithRetries` wraps its retriable failures
/// in. Java therefore cannot surface a `DisconnectException` here. (Being
/// superseded by a fetch for a different partition set does NOT reach this
/// error: like Java, the superseded fetch still completes its own callers.)
///
/// We must still complete the caller (CLAUDE.md §7 — a silently hung future is
/// worse than an explicit error), so we complete it with the outcome Java
/// produces for a fetch that never resolves: a timeout. That matters beyond
/// cosmetics —
/// `is_ignorable_async_poll_error` swallows only `Error::Timeout`, exactly
/// as Java's `maybeCompleteAsyncPollEventExceptionally` swallows only
/// `TimeoutException`, so `poll()` returns empty records and retries instead of
/// failing the caller. Returning a retriable *wire* error here (as this code
/// previously did, with `Errors::NetworkError`) escaped that predicate and
/// surfaced from `poll()` as a spurious `NetworkException` during rebalances,
/// which Java never does.
fn superseded_committed_fetch_error() -> Error {
    Error::timeout("Committed-offset fetch was superseded before it completed")
}

impl OffsetsRequestManager {
    /// Constructs a new `OffsetsRequestManager`.
    ///
    /// Mirrors Java's constructor minus the `LogContext` parameter
    /// (implicit in Rust through `log`). `commit_request_manager` is
    /// `Option<Arc<CommitRequestManager>>` so test fixtures and the
    /// (out-of-scope) group-less assignor path can pass `None`; Java
    /// requires the commit manager non-null and short-circuits the
    /// `initWithCommittedOffsetsIfNeeded` path internally.
    #[expect(clippy::too_many_arguments)] // Mirrors Java constructor argument list.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#OffsetsRequestManager")]
    pub(crate) fn new(
        subscription_state: Arc<Mutex<SubscriptionState>>,
        metadata: Arc<ConsumerMetadata>,
        isolation_level: IsolationLevel,
        time: Arc<dyn Time>,
        retry_backoff_ms: i64,
        request_timeout_ms: i64,
        default_api_timeout_ms: i64,
        api_versions: Arc<ApiVersions>,
        commit_request_manager: Option<Arc<CommitRequestManager>>,
        positions_validator: Arc<PositionsValidator>,
    ) -> Self {
        let offset_fetcher_utils = Arc::new(OffsetFetcherUtils::with_positions_validator(
            metadata.clone(),
            subscription_state.clone(),
            api_versions.clone(),
            retry_backoff_ms,
            positions_validator,
        ));
        let (pending_completions_tx, pending_completions_rx) = mpsc::unbounded_channel();
        let (pending_followup_tx, pending_followup_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(OffsetsManagerShared {
            subscription_state,
            metadata: metadata.clone(),
            isolation_level,
            request_timeout_ms,
            offset_fetcher_utils,
            pending_completions_tx,
            requests_to_send: Mutex::new(Vec::new()),
            requests_to_retry: Mutex::new(Vec::new()),
            metadata_updated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            try_connect_queue: Mutex::new(Vec::new()),
            completion_notify: std::sync::OnceLock::new(),
            #[cfg(test)]
            before_regroup_for_test: Mutex::new(None),
        });
        let manager = Self {
            shared: shared.clone(),
            time,
            default_api_timeout_ms,
            api_versions,
            commit_request_manager,
            pending_offset_fetch_event: Arc::new(Mutex::new(None)),
            pending_completions_rx,
            pending_followup_rx,
            pending_followup_tx,
            cached_update_positions_error: Arc::new(Mutex::new(None)),
            closing: false,
        };
        // Register the cluster metadata update callback. The listener flags
        // the update and the next `poll` re-issues any deferred
        // `fetch_offsets` requests (Java: `OffsetsRequestManager.onUpdate`).
        // It captures only the flag: capturing `shared` would close a cycle
        // through `shared.metadata`, which owns the listener.
        metadata
            .metadata_arc()
            .add_cluster_update_listener(Box::new(OffsetsClusterListener {
                metadata_updated: Arc::clone(&shared.metadata_updated),
            }));
        manager
    }

    /// Installs the bg task's wakeup `Notify` (a clone of `event_notify`),
    /// poked whenever a response forwarder, the committed-offsets follow-up or
    /// `update_fetch_positions` queues work for [`RequestManager::poll`]. See
    /// [`OffsetsManagerShared::completion_notify`]. Mirrors
    /// `CommitRequestManager::set_completion_notify`; the first call wins (it
    /// is wired exactly once, at construction).
    pub(crate) fn set_completion_notify(&self, notify: Arc<tokio::sync::Notify>) {
        let _ = self.shared.completion_notify.set(notify);
    }

    /// Reset offsets for all assigned partitions that require it. Offsets
    /// are reset with timestamps according to the configured reset
    /// strategy. This generates `ListOffsets` requests, enqueued for the
    /// next `poll` call.
    ///
    /// Mirrors Java's `resetPositionsIfNeeded()`.
    ///
    /// # Errors
    ///
    /// Propagates the cached reset-positions exception from a previous
    /// call (e.g. `TopicAuthorizationException`), or any
    /// `NoOffsetForPartitionException` raised when a partition needs
    /// reset but no strategy is configured.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#resetPositionsIfNeeded")]
    pub(crate) fn reset_positions_if_needed(&mut self, current_time_ms: i64) -> Result<(), Error> {
        let partition_strategies = self
            .shared
            .offset_fetcher_utils
            .get_offset_reset_strategy_for_partitions(current_time_ms)?;
        if partition_strategies.is_empty() {
            return Ok(());
        }
        self.send_list_offsets_requests_and_reset_positions(partition_strategies, current_time_ms);
        Ok(())
    }

    /// Validate positions for all assigned partitions that have a leader
    /// change pending validation. Generates `OffsetsForLeaderEpoch`
    /// requests grouped by leader, enqueued for the next `poll` call.
    ///
    /// Mirrors Java's `validatePositionsIfNeeded()`.
    ///
    /// # Errors
    ///
    /// Propagates the cached validate-positions exception from a previous
    /// call (e.g. a saved `LogTruncationException`).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#validatePositionsIfNeeded")]
    pub(crate) fn validate_positions_if_needed(&mut self, current_time_ms: i64) -> Result<(), Error> {
        let partitions_to_validate = self
            .shared
            .offset_fetcher_utils
            .refresh_and_get_partitions_to_validate(current_time_ms)?;
        if partitions_to_validate.is_empty() {
            return Ok(());
        }
        self.send_offsets_for_leader_epoch_requests_and_validate_positions(partitions_to_validate, current_time_ms);
        Ok(())
    }

    /// Retrieve offsets for the given partitions and timestamps.
    ///
    /// Mirrors Java's
    /// `OffsetsRequestManager.fetchOffsets(Map<TopicPartition, Long>, boolean)`.
    ///
    /// For each partition, returns the offset of the first message whose
    /// timestamp is `≥` the target timestamp. The returned future resolves
    /// when all `ListOffsets` responses have been received and processed —
    /// each input partition appears in the result map, with `None` for
    /// partitions whose offset could not be determined.
    ///
    /// Partitions whose leader is unknown at request-build time are parked
    /// on the manager's [`OffsetsManagerShared::requests_to_retry`] queue
    /// and replayed when the next metadata update arrives (see
    /// [`OffsetsClusterListener::on_update`]).
    ///
    /// Used by `ListOffsetsEvent` and `CurrentLagEvent`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#fetchOffsets")]
    pub(crate) fn fetch_offsets(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        require_timestamps: bool,
    ) -> oneshot::Receiver<Result<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>, Error>> {
        self.fetch_offsets_with_one_shot(timestamps_to_search, require_timestamps, false, None)
    }

    /// Java's private `fetchOffsets(timestampsToSearch, requireTimestamps,
    /// oneShot)` overload (KAFKA-20187). A one-shot request completes on its
    /// first attempt rather than being parked for a metadata update (see
    /// [`ListOffsetsRequestState::one_shot`]).
    ///
    /// `when_complete` is the action Java chains with `.whenComplete(...)` on
    /// the returned future (see [`WhenComplete`]): it runs once when the result
    /// completes, on success or failure, and at once for an empty input, as a
    /// `whenComplete` on an already-completed future does.
    fn fetch_offsets_with_one_shot(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        require_timestamps: bool,
        one_shot: bool,
        when_complete: Option<WhenComplete>,
    ) -> oneshot::Receiver<Result<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>, Error>> {
        let (tx, rx) = oneshot::channel();
        if timestamps_to_search.is_empty() {
            let _ = tx.send(Ok(HashMap::new()));
            if let Some(action) = when_complete {
                action();
            }
            return rx;
        }
        // Java: `metadata.addTransientTopics(topicsForPartitions(...))` so
        // the next metadata refresh covers any topics not already in the
        // cache.
        self.shared
            .metadata
            .add_transient_topics(OffsetFetcherUtils::topics_for_partitions(timestamps_to_search.keys()));

        let state = Arc::new(Mutex::new(ListOffsetsRequestState::new(
            timestamps_to_search.clone(),
            require_timestamps,
            one_shot,
        )));
        {
            let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
            guard.waiters.push(tx);
            guard.when_complete.extend(when_complete);
        }

        OffsetsManagerShared::prepare_fetch_offsets_requests(
            &self.shared,
            &timestamps_to_search,
            require_timestamps,
            &state,
        );

        rx
    }

    /// Retrieve the consumer's lag on the given partition, i.e. the number of
    /// records between the consumer's position and the end of the partition
    /// (the high watermark, or the last stable offset when reading with
    /// [`IsolationLevel::ReadCommitted`]).
    ///
    /// If the end offset is not known, this issues a `LIST_OFFSETS` request in
    /// the background so that the lag may be available on a subsequent call,
    /// and returns `None` for now. Only one such request is allowed in flight
    /// per partition at a time; that is tracked by the 'end offset requested'
    /// flag in [`SubscriptionState`], which is set here and cleared when the
    /// request completes, however it completes.
    ///
    /// Java: `OffsetsRequestManager.currentLag` (KAFKA-20187), which moved this
    /// logic out of `ApplicationEventProcessor.process(CurrentLagEvent)`. Java's
    /// `OptionalLong` is `Option<i64>`.
    ///
    /// # Errors
    ///
    /// Returns the [`SubscriptionState`] error when the partition is not
    /// assigned (Java's `IllegalStateException` from `assignedState`).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#currentLag")]
    pub(crate) fn current_lag(
        &mut self,
        topic_partition: &TopicPartition,
        isolation_level: IsolationLevel,
    ) -> Result<Option<i64>, Error> {
        let (lag, end_offset) = {
            let subscriptions = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
            let lag = subscriptions.partition_lag(topic_partition, isolation_level)?;
            // Java evaluates `partitionEndOffset` only when the lag is null.
            let end_offset = match lag {
                Some(_) => None,
                None => subscriptions.partition_end_offset(topic_partition, isolation_level)?,
            };
            (lag, end_offset)
        };

        if let Some(lag) = lag {
            return Ok(Some(lag));
        }

        // If the log end offset is unknown and there isn't already an in-flight
        // list offset request, issue one with the goal that the lag will be
        // available the next time the user calls currentLag(). The
        // subscriptions guard is released first: the utils lock it themselves.
        if end_offset.is_none()
            && self
                .shared
                .offset_fetcher_utils
                .maybe_set_partition_end_offset_request(topic_partition)?
        {
            let timestamp_to_search = HashMap::from([(topic_partition.clone(), ListOffsetsRequest::LATEST_TIMESTAMP)]);

            // The request is issued as 'one shot' so that it always completes
            // rather than being retried internally on a metadata update. That
            // keeps the 'end offset requested' flag clearing below reachable on
            // every outcome, so a failed LIST_OFFSETS doesn't block all future
            // lag lookups. A successful response clears the flag as a side
            // effect of updating the subscription state, so the call below is a
            // no-op in that case.
            let offset_fetcher_utils = Arc::clone(&self.shared.offset_fetcher_utils);
            let partition = topic_partition.clone();
            let clear_flag: WhenComplete = Box::new(move || {
                offset_fetcher_utils.clear_partition_end_offset_requests(std::iter::once(&partition));
            });
            // The result itself is not needed: Java discards the future too.
            // Explicit `drop` rather than `let _` for
            // `clippy::let_underscore_future`.
            std::mem::drop(self.fetch_offsets_with_one_shot(timestamp_to_search, false, true, Some(clear_flag)));
        }

        Ok(None)
    }

    /// Test/debug accessor — number of `fetch_offsets` requests currently
    /// queued for retry (Java: `requestsToRetry()`).
    ///
    /// Drains any pending metadata-update replay first so a recent
    /// `metadata.update()` call is observable through this accessor —
    /// matches Java's synchronous `onUpdate` semantics (see the
    /// `metadata_updated` flag docs for why the replay itself is
    /// deferred).
    pub(crate) fn requests_to_retry_count(&self) -> usize {
        if self.shared.metadata_updated.swap(false, std::sync::atomic::Ordering::AcqRel) {
            OffsetsManagerShared::replay_retries_after_metadata_update(&self.shared);
        }
        self.shared
            .requests_to_retry
            .lock()
            .expect("requests_to_retry mutex poisoned")
            .len()
    }

    /// Test/debug accessor — number of pending unsent requests waiting on
    /// the next `poll` (Java: `requestsToSend()`).
    ///
    /// Drains any pending metadata-update replay first so a recent
    /// `metadata.update()` call is observable through this accessor.
    pub(crate) fn requests_to_send_count(&self) -> usize {
        if self.shared.metadata_updated.swap(false, std::sync::atomic::Ordering::AcqRel) {
            OffsetsManagerShared::replay_retries_after_metadata_update(&self.shared);
        }
        self.shared
            .requests_to_send
            .lock()
            .expect("requests_to_send mutex poisoned")
            .len()
    }

    /// Mirrors Java's `sendListOffsetsRequestsAndResetPositions`.
    ///
    /// Groups partitions by current leader and builds one `ListOffsets`
    /// request per leader. Each request's response receiver is wired
    /// into a tokio task that forwards the result into the manager's
    /// `pending_completions` channel; `poll` drains the channel and
    /// applies success/failure handlers via `OffsetFetcherUtils`.
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#sendListOffsetsRequestsAndResetPositions"
    )]
    fn send_list_offsets_requests_and_reset_positions(
        &mut self,
        partition_strategies: HashMap<TopicPartition, AutoOffsetResetStrategy>,
        current_time_ms: i64,
    ) {
        let now_ms = current_time_ms;
        // Build per-partition `ListOffsetsPartition` carrying the strategy's
        // wire timestamp and the current leader epoch. Mirrors Java's
        // `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#groupListOffsetRequests`:
        // for each partition look up the current leader — if it is unknown,
        // request a metadata update and skip the partition; otherwise stamp
        // the request with the partition's `currentLeaderEpoch`.
        let metadata_arc = self.shared.metadata.metadata_arc();
        let mut timestamps_to_search: HashMap<TopicPartition, ListOffsetsPartition> = HashMap::new();
        for (tp, strategy) in &partition_strategies {
            if let Some(ts) = strategy.timestamp() {
                let leader_and_epoch = metadata_arc.current_leader(tp);
                if leader_and_epoch.leader.is_none() {
                    log::debug!("Leader for partition {tp} is unknown for fetching offset {ts}");
                    metadata_arc.request_update(true);
                    continue;
                }
                let current_leader_epoch = leader_and_epoch.epoch.unwrap_or(ListOffsetsResponse::UNKNOWN_EPOCH);
                let mut part = ListOffsetsPartition::new();
                part.set_partition_index(tp.partition());
                part.set_timestamp(ts);
                part.set_current_leader_epoch(current_leader_epoch);
                timestamps_to_search.insert(tp.clone(), part);
            }
        }

        // Group by current leader (the `leader.is_none()` entries were
        // already dropped above with a metadata-update request). Java calls
        // `groupListOffsetRequests(timestampsToSearch, Optional.empty())`, so a
        // partition whose leader vanished before the regroup (KAFKA-20312) only
        // requests a metadata update: with no request state there is nothing to
        // record it on, and the reset is retried once the backoff expires.
        let mut partitions_skipped_in_regroup: HashSet<TopicPartition> = HashSet::new();
        let by_node = OffsetFetcherUtils::regroup_partition_map_by_node(
            &self.shared.metadata,
            &timestamps_to_search,
            &mut partitions_skipped_in_regroup,
        );
        if !partitions_skipped_in_regroup.is_empty() {
            metadata_arc.request_update(false);
        }

        for (node, reset_timestamps) in by_node {
            // Java: subscriptionState.setNextAllowedRetry(...) to back off
            // any duplicate sends while this is in flight.
            {
                let partitions: std::collections::HashSet<TopicPartition> = reset_timestamps.keys().cloned().collect();
                let mut subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
                subs.set_next_allowed_retry(&partitions, now_ms + self.shared.request_timeout_ms);
            }

            let mut builder = list_offsets_request::Builder::for_consumer(false, self.shared.isolation_level);
            let topics = crate::common::requests::ListOffsetsRequest::to_list_offsets_topics(&reset_timestamps);
            builder.set_target_times(topics);
            builder.set_timeout_ms(self.shared.request_timeout_ms as i32);
            // Override the wire replica id (Builder::new used
            // CONSUMER_REPLICA_ID above; this is a no-op assert but
            // documents intent).
            debug_assert_eq!(ListOffsetsRequest::CONSUMER_REPLICA_ID, -1);

            let mut unsent = UnsentRequest::new(Box::new(builder), Some(node));
            // Take the receiver and spawn a forwarder.
            let response_rx = unsent.take_response_receiver().expect("receiver fresh");
            let tx = self.shared.pending_completions_tx.clone();
            let notify_for_task = self.shared.completion_notify_for_task();
            let strategies = partition_strategies.clone();
            let timestamps = reset_timestamps.clone();
            tokio::spawn(async move {
                let result = match response_rx.await {
                    Ok(r) => r,
                    Err(_) => Err(Error::new(crate::common::protocol::Errors::NetworkError)),
                };
                OffsetsManagerShared::forward_completion(
                    &tx,
                    notify_for_task.as_ref(),
                    PendingCompletion::ListOffsetsForReset {
                        reset_timestamps: timestamps,
                        partition_strategies: strategies,
                        result,
                    },
                );
            });
            self.shared
                .requests_to_send
                .lock()
                .expect("requests_to_send mutex poisoned")
                .push(unsent);
        }
    }

    /// Mirrors Java's `sendOffsetsForLeaderEpochRequestsAndValidatePositions`.
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#sendOffsetsForLeaderEpochRequestsAndValidatePositions"
    )]
    fn send_offsets_for_leader_epoch_requests_and_validate_positions(
        &mut self,
        partitions_to_validate: HashMap<TopicPartition, FetchPosition>,
        current_time_ms: i64,
    ) {
        let now_ms = current_time_ms;
        let regrouped = OffsetFetcherUtils::regroup_fetch_positions_by_leader(&partitions_to_validate);

        for (node, fetch_positions) in regrouped {
            if node.is_empty() {
                self.shared.metadata.metadata_arc().request_update(true);
                continue;
            }
            let node_versions = self.api_versions.get(node.id_string());
            let Some(versions) = node_versions else {
                // Java: `networkClientDelegate.tryConnect(node)`. The
                // Rust bg task (Phase 10 commit 7) owns the delegate;
                // queue the node so the next bg-task iteration drains
                // `PollResult::try_connect` into
                // `NetworkClientDelegate::try_connect`.
                self.shared
                    .try_connect_queue
                    .lock()
                    .expect("try_connect_queue mutex poisoned")
                    .push(node);
                continue;
            };
            if !OffsetFetcherUtils::has_usable_offset_for_leader_epoch_version(&versions) {
                log::debug!(
                    "Skipping validation of fetch offsets for partitions {:?} since the broker does not support the \
                     required protocol version (introduced in Kafka 2.3)",
                    fetch_positions.keys()
                );
                let mut subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
                for partition in fetch_positions.keys() {
                    let _ = subs.complete_validation(partition);
                }
                continue;
            }
            {
                let partitions: std::collections::HashSet<TopicPartition> = fetch_positions.keys().cloned().collect();
                let mut subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
                subs.set_next_allowed_retry(&partitions, now_ms + self.shared.request_timeout_ms);
            }

            let builder = OffsetsForLeaderEpochClient::prepare_request(&fetch_positions);
            let mut unsent = UnsentRequest::new(Box::new(builder), Some(node));
            let response_rx = unsent.take_response_receiver().expect("receiver fresh");
            let tx = self.shared.pending_completions_tx.clone();
            let notify_for_task = self.shared.completion_notify_for_task();
            let positions = fetch_positions.clone();
            tokio::spawn(async move {
                let result = match response_rx.await {
                    Ok(r) => r,
                    Err(_) => Err(Error::new(crate::common::protocol::Errors::NetworkError)),
                };
                OffsetsManagerShared::forward_completion(
                    &tx,
                    notify_for_task.as_ref(),
                    PendingCompletion::OffsetsForLeaderEpoch { fetch_positions: positions, result },
                );
            });
            self.shared
                .requests_to_send
                .lock()
                .expect("requests_to_send mutex poisoned")
                .push(unsent);
        }
    }

    /// Refresh fetch positions for any partition that still requires
    /// one, using committed offsets retrieved from the group
    /// coordinator. Mirrors Java's
    /// `OffsetsRequestManager.initWithCommittedOffsetsIfNeeded`.
    ///
    /// The Java contract:
    ///
    /// 1. Empty `initializing_partitions` ⇒ completed `Ok(())`.
    /// 2. Otherwise, if there is an in-flight `OffsetFetch` whose
    ///    requested-partition set matches the new request, **reuse it**:
    ///    register the caller's `oneshot::Sender` on that fetch's waiter
    ///    list. Java:
    ///    `OffsetsRequestManager.canReusePendingOffsetFetchEvent`.
    /// 3. Otherwise, build a new `OffsetFetch` via the commit manager,
    ///    using `max(deadline_ms, current_time_ms + default_api_timeout_ms)`
    ///    as the request deadline so the OffsetFetch outlives the
    ///    triggering `updateFetchPositions` deadline if needed.
    /// 4. On fetch completion: clear the pending event, apply offsets via
    ///    [`Self::refresh_offsets`] (mirrors Java's `refreshOffsets` +
    ///    `ConsumerUtils.refreshCommittedOffsets`) and fan the result out to
    ///    the waiters of THIS fetch only — a fetch replaced in the slot by
    ///    one for a different partition set still completes its own callers,
    ///    and never those of the newer fetch.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#initWithCommittedOffsetsIfNeeded")]
    pub(crate) fn init_with_committed_offsets_if_needed(
        &self,
        initializing_partitions: HashSet<TopicPartition>,
        deadline_ms: i64,
        current_time_ms: i64,
    ) -> oneshot::Receiver<Result<(), Error>> {
        let (tx, rx) = oneshot::channel();
        if initializing_partitions.is_empty() {
            let _ = tx.send(Ok(()));
            return rx;
        }
        log::debug!("Refreshing committed offsets for partitions {:?}", initializing_partitions);

        // Reuse path — same partition set still in flight.
        {
            let guard = self
                .pending_offset_fetch_event
                .lock()
                .expect("pending_offset_fetch_event mutex poisoned");
            if let Some(pending) = guard.as_ref()
                && pending.requested_partitions == initializing_partitions
            {
                // Pushed while the slot lock is held: the fetch's completion
                // task clears the slot before draining this list under the
                // same lock, so a fetch still in the slot has not drained it.
                pending.waiters.lock().expect("committed fetch waiters mutex poisoned").push(tx);
                return rx;
            }
        }

        // No commit manager (e.g. consumer has no group): nothing to do,
        // resolve immediately. Java reaches the same outcome by
        // short-circuiting before `commitRequestManager.fetchOffsets` is
        // called.
        let Some(commit_rm) = self.commit_request_manager.as_ref() else {
            let _ = tx.send(Ok(()));
            return rx;
        };

        // New fetch path. The deadline is the later of the caller's
        // `deadlineMs` and the internal default-api-timeout slack so the
        // underlying OffsetFetch is not abandoned solely because the
        // triggering event's deadline is short.
        let fetch_committed_deadline_ms = deadline_ms.max(current_time_ms.saturating_add(self.default_api_timeout_ms));
        let inner_rx =
            commit_rm.fetch_offsets(initializing_partitions.clone(), fetch_committed_deadline_ms, current_time_ms);

        // This fetch's own waiter list. Replacing a previous pending event
        // (different partition set) does not touch that event's list: its
        // completion task still holds it and completes those callers, as
        // Java's per-caller `whenComplete` chain does.
        let waiters: CommittedFetchWaiters = Arc::new(Mutex::new(vec![tx]));
        {
            let mut guard = self
                .pending_offset_fetch_event
                .lock()
                .expect("pending_offset_fetch_event mutex poisoned");
            *guard = Some(PendingFetchCommittedRequest {
                requested_partitions: initializing_partitions,
                waiters: Arc::clone(&waiters),
            });
        }

        // Drive the in-flight fetch: when it resolves, apply the offsets
        // to the subscription state and fan the result out to every
        // waiter that registered on this fetch. Spawned only after the
        // pending event is stored above, so the task's unconditional clear
        // can never run before the store and leave this (drained) fetch
        // joinable in the slot.
        let pending_slot = Arc::clone(&self.pending_offset_fetch_event);
        let subscription_state = Arc::clone(&self.shared.subscription_state);
        let metadata = Arc::clone(&self.shared.metadata);
        tokio::spawn(async move {
            let fetch_result = match inner_rx.await {
                Ok(r) => r,
                Err(_) => Err(superseded_committed_fetch_error()),
            };

            // Clear the pending slot (Java: `pendingOffsetFetchEvent = null`
            // inside the `whenComplete` callback — unconditionally, even if
            // the slot now holds a newer fetch for a different partition
            // set; that fetch still completes its own waiters, and a later
            // caller simply issues a new OffsetFetch). Then drain THIS
            // fetch's waiters, under the slot lock so that no caller can
            // join the list after it has been drained.
            let waiters = {
                let mut guard = pending_slot.lock().expect("pending_offset_fetch_event mutex poisoned");
                *guard = None;
                std::mem::take(&mut *waiters.lock().expect("committed fetch waiters mutex poisoned"))
            };

            // Apply the committed offsets to the subscription state.
            let result_for_waiters = match fetch_result {
                Ok(result) => {
                    // Java: `.thenApply(OffsetFetchResult::toOffsetMapWithNulls)`
                    // — partitions with retriable errors become `None` (Java's
                    // null) and are skipped by `refresh_offsets`.
                    let offsets = result.to_offset_map_with_nulls();
                    refresh_offsets(&offsets, subscription_state.as_ref(), metadata.as_ref());
                    Ok(())
                },
                Err(err) => {
                    log::error!("Error fetching committed offsets to update positions: {}", err);
                    Err(err)
                },
            };

            // Fan the result out to every waiter. Use `clone` because
            // `Error` is cloneable but the `Result` we send is
            // by-value per sender.
            for waiter in waiters {
                let payload = match &result_for_waiters {
                    Ok(()) => Ok(()),
                    Err(err) => Err(err.clone()),
                };
                let _ = waiter.send(payload);
            }
        });

        rx
    }

    /// Drive a position update for the consumer's assigned partitions.
    ///
    /// Mirrors Java's `OffsetsRequestManager.updateFetchPositions(long)`.
    /// Returns a `oneshot::Receiver` that resolves with `Ok(())` once
    /// every initializing partition has either a fetched committed
    /// offset applied to its position, or has been marked for reset via
    /// [`SubscriptionState::reset_initializing_positions`].
    ///
    /// High-level flow (Java parity):
    ///
    /// 1. If a previous call cached an exception via
    ///    [`Self::cache_error_if_event_expired`], surface it now
    ///    (clearing the slot).
    /// 2. Run `validate_positions_if_needed` synchronously — log
    ///    truncation detection is part of "update positions".
    /// 3. If `subscription_state.has_all_fetch_positions()`, resolve
    ///    immediately with `Ok(())`.
    /// 4. Otherwise capture the current `initializing_partitions` set
    ///    and either:
    ///     - call [`Self::init_with_committed_offsets_if_needed`], chained
    ///       with a spawned followup that, on success, marks the
    ///       captured set for reset via `reset_initializing_positions`
    ///       and enqueues the ListOffsets requests on the next `poll`;
    ///     - or, when no group is configured (no commit manager),
    ///       run [`Self::init_with_partition_offsets_if_needed`] inline.
    ///
    /// **Deviation from Java (acceptable):** Java's
    /// `resetPositionsIfNeeded()` returns a `CompletableFuture<Void>`
    /// whose completion is chained into the outer result; the Rust
    /// `reset_positions_if_needed` is fire-and-forget (no completion
    /// future yet — the underlying chain is a Phase-7d carry-over). The
    /// returned receiver therefore resolves once `reset_initializing_positions`
    /// has marked the captured partitions, NOT when the resulting
    /// ListOffsets requests have completed. Callers that need
    /// "positions actually retrieved" must continue calling
    /// `update_fetch_positions` until `has_all_fetch_positions()`
    /// returns true. This matches Java's caller pattern in
    /// `AsyncKafkaConsumer.poll`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#updateFetchPositions")]
    pub(crate) fn update_fetch_positions(
        &mut self,
        deadline_ms: i64,
        current_time_ms: i64,
    ) -> oneshot::Receiver<Result<(), Error>> {
        let (tx, rx) = oneshot::channel();
        let queued_before = self.shared.queued_poll_work();

        // Java's outer try wraps the whole body in `maybeWrapAsKafkaException`,
        // which is CONDITIONAL: an error already in the `KafkaException`
        // hierarchy passes through, anything else is wrapped so the caller
        // always observes a `KafkaException`. That is not a no-op here — per
        // CLAUDE.md §12.3 the flat `Error` enum also holds Java's `java.lang`
        // runtime exceptions, and `SubscriptionState`'s "No current assignment
        // for partition ..." reaches this catch as `Error::LocalIllegalState`, for
        // which `is_kafka_error()` is false.
        match self.update_fetch_positions_inner(deadline_ms, current_time_ms, tx) {
            Ok(consumed_tx) => consumed_tx,
            Err(boxed) => {
                let (tx, err) = *boxed;
                // Java's outer `catch (Exception e)` in
                // `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#updateFetchPositions`
                // calls `result.completeExceptionally(maybeWrapAsKafkaException(e))`
                // ONLY — it does NOT register a `whenComplete` cache hook.
                // The `cacheExceptionIfEventExpired` hook is registered
                // exclusively inside `updatePositionsWithOffsets` (the
                // committed-offset path's spawned continuation in Rust).
                // Synchronously-thrown errors (e.g. a cached
                // `LogTruncationException` flowing back from
                // `validatePositionsIfNeeded`) must NOT be cached here —
                // doing so causes double-delivery when the previous call
                // already surfaced the same error.
                let _ = tx.send(Err(ConsumerUtils::maybe_wrap_as_kafka_error(err)));
            },
        }
        // Java's network thread processes the `AsyncPollEvent` and then polls
        // the request managers in the same `runOnce`, so the validation /
        // reset requests go out at once. Both callers here, the `AsyncPoll`
        // and `CheckAndUpdatePositions` events, also run on the bg loop during
        // its event drain, before it polls this manager, so they get the same
        // pass; the wake covers a call made off the loop. Nothing is woken
        // when nothing was queued.
        if self.shared.queued_poll_work() > queued_before {
            self.shared.wake_background_task();
        }
        rx
    }

    /// Inner driver for [`Self::update_fetch_positions`]. Returns the
    /// `oneshot::Sender` un-fired when work has been scheduled
    /// asynchronously (the spawned chain owns the sender), or returns
    /// it back with an error when a synchronous fault occurred and the
    /// caller should fail the result.
    /// The `Err` payload is boxed because `Error` is a wide enum (each variant
    /// carries its own typed payload plus the universal `source` slot), and an
    /// un-boxed `(Sender, Error)` pair makes every `Ok` return of this function
    /// pay for the error case (`clippy::result_large_err`). The error path here
    /// is the exceptional one — a cached `LogTruncationException` or an
    /// `LocalIllegalState` from `SubscriptionState` — so the allocation is on the
    /// rare branch.
    #[expect(clippy::type_complexity)] // Java has the same fan-out via try/catch.
    fn update_fetch_positions_inner(
        &mut self,
        deadline_ms: i64,
        current_time_ms: i64,
        tx: oneshot::Sender<Result<(), Error>>,
    ) -> Result<(), Box<(oneshot::Sender<Result<(), Error>>, Error)>> {
        // (1) Propagate a previously-cached error from an expired event.
        if let Some(cached) = self.take_cached_update_positions_error() {
            let _ = tx.send(Err(cached));
            return Ok(());
        }

        // (2) Validate positions. Java's `validatePositionsIfNeeded()` is
        // void; the cached LogTruncationException flows back here via the
        // Rust `Result` return.
        if let Err(err) = self.validate_positions_if_needed(current_time_ms) {
            return Err(Box::new((tx, err)));
        }

        // (3) Fast path — every partition already has a fetch position.
        let has_all = {
            let subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
            subs.has_all_fetch_positions()
        };
        if has_all {
            let _ = tx.send(Ok(()));
            return Ok(());
        }

        // (4) Capture the initializing set at this moment, as Java does
        // inside `updatePositionsWithOffsets`. The captured set is used
        // BOTH as the input to the OffsetFetch AND as the filter passed
        // to `resetInitializingPositions` after the response arrives —
        // this is what prevents the reset from including partitions
        // added to the assignment mid-flight.
        let initializing_partitions = {
            let subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
            subs.initializing_partitions()
        };

        if self.commit_request_manager.is_some() {
            // The committed-offset path: issue (or reuse) an OffsetFetch,
            // then on resolution mark the captured initializing set for
            // reset and schedule ListOffsets enqueueing on the next poll.
            let inner_rx = self.init_with_committed_offsets_if_needed(
                initializing_partitions.clone(),
                deadline_ms,
                current_time_ms,
            );
            self.spawn_committed_offsets_followup(inner_rx, initializing_partitions, deadline_ms, tx);
            Ok(())
        } else {
            // No group → no committed offsets → just mark partitions for
            // reset inline. Java reaches the same result via
            // `updatePositions = initWithPartitionOffsetsIfNeeded(...)`
            // when `commitRequestManager == null`.
            if let Err(err) = self.init_with_partition_offsets_if_needed(&initializing_partitions, current_time_ms) {
                return Err(Box::new((tx, err)));
            }
            let _ = tx.send(Ok(()));
            Ok(())
        }
    }

    /// Java parity: `initWithPartitionOffsetsIfNeeded(initializingPartitions)`.
    ///
    /// Marks every captured initializing partition for reset (filtered by
    /// the captured set so partitions added mid-flight are NOT reset) and
    /// then enqueues `ListOffsets` requests via
    /// [`Self::reset_positions_if_needed`].
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#initWithPartitionOffsetsIfNeeded")]
    fn init_with_partition_offsets_if_needed(
        &mut self,
        initializing_partitions: &HashSet<TopicPartition>,
        current_time_ms: i64,
    ) -> Result<(), Error> {
        {
            // Java captures `initializingPartitions::contains` as a predicate;
            // clone the set so we don't hold the subscription-state lock
            // across the predicate's borrow of `initializing_partitions`.
            let captured = initializing_partitions.clone();
            let mut subs = self.shared.subscription_state.lock().expect("SubscriptionState mutex poisoned");
            subs.reset_initializing_positions(|tp| captured.contains(tp))?;
        }
        self.reset_positions_if_needed(current_time_ms)
    }

    /// Spawn the followup task that awaits the committed-offset fetch
    /// `oneshot`, then either:
    ///
    /// - on success, locks the subscription state to mark the captured
    ///   partitions for reset and queues a `PendingFollowupReset` so the
    ///   next `poll()` enqueues ListOffsets requests, then completes
    ///   the outer `tx` with `Ok(())`;
    /// - on failure, maybe-caches the error and completes the outer
    ///   `tx` with `Err`.
    fn spawn_committed_offsets_followup(
        &self,
        inner_rx: oneshot::Receiver<Result<(), Error>>,
        initial_partitions: HashSet<TopicPartition>,
        deadline_ms: i64,
        outer_tx: oneshot::Sender<Result<(), Error>>,
    ) {
        let subscription_state = Arc::clone(&self.shared.subscription_state);
        let pending_followup_tx = self.pending_followup_tx.clone();
        let notify_for_task = self.shared.completion_notify_for_task();
        let cached = Arc::clone(&self.cached_update_positions_error);
        let time = Arc::clone(&self.time);
        tokio::spawn(async move {
            // Await the committed-offset fetch. The fetch's completion task
            // completes this caller even when the pending-fetch slot was
            // replaced by a later request for a different partition set; the
            // sender is dropped only if that task never runs — see
            // `superseded_committed_fetch_error` for why that completes as a
            // timeout rather than a wire error.
            let fetch_result = match inner_rx.await {
                Ok(r) => r,
                Err(_) => Err(superseded_committed_fetch_error()),
            };

            let result_for_outer: Result<(), Error> = match fetch_result {
                Ok(()) => {
                    // Java's `initWithPartitionOffsetsIfNeeded` runs inside
                    // the `whenComplete` chain. The synchronous bit
                    // (`reset_initializing_positions`) is done inline; the
                    // `reset_positions_if_needed` (ListOffsets enqueue) is
                    // deferred to the next `poll` via the followup channel
                    // because it requires `&mut self`.
                    let reset_outcome = {
                        let captured = initial_partitions.clone();
                        let mut subs = subscription_state.lock().expect("SubscriptionState mutex poisoned");
                        subs.reset_initializing_positions(|tp| captured.contains(tp))
                    };
                    match reset_outcome {
                        Ok(()) => {
                            // Schedule the ListOffsets-enqueue follow-up on
                            // the next poll. If the receiver is gone (manager
                            // dropped) the send is a no-op — the partitions
                            // are still marked AWAIT_RESET in the
                            // subscription state, so a subsequent
                            // `reset_positions_if_needed` call will pick them
                            // up.
                            // Java sends the ListOffsets requests from this
                            // `whenComplete` on the network thread; wake the bg
                            // loop so its next poll does. No wake when the
                            // manager (the receiver) is gone.
                            if pending_followup_tx.send(PendingFollowupReset { initial_partitions }).is_ok()
                                && let Some(notify) = &notify_for_task
                            {
                                notify.notify_one();
                            }
                            Ok(())
                        },
                        Err(err) => Err(err),
                    }
                },
                Err(err) => {
                    log::debug!("OffsetFetch chain failed during update_fetch_positions: {}", err);
                    Err(err)
                },
            };

            // Java parity: `cacheExceptionIfEventExpired` runs on every
            // result completion. We invoke the same logic here. The
            // "current time" is captured at this moment — Java reads
            // `time.milliseconds()` inside the `whenComplete` callback.
            let now_ms = time.milliseconds();
            if let Err(ref err) = result_for_outer
                && now_ms >= deadline_ms
            {
                let mut guard = cached.lock().expect("cached_update_positions_error mutex poisoned");
                if guard.is_none() {
                    *guard = Some(err.clone());
                } else {
                    log::debug!(
                        "Discarding expired update_fetch_positions error because another error is already cached: {}",
                        err
                    );
                }
            }

            let _ = outer_tx.send(result_for_outer);
        });
    }

    /// Take and clear the cached `update_fetch_positions` error (Java:
    /// `cachedUpdatePositionsException.getAndSet(null)`).
    fn take_cached_update_positions_error(&self) -> Option<Error> {
        let mut guard = self
            .cached_update_positions_error
            .lock()
            .expect("cached_update_positions_error mutex poisoned");
        guard.take()
    }

    /// Test-only helper: pre-seed `cached_update_positions_error` so
    /// the NEXT [`Self::update_fetch_positions`] call surfaces the given
    /// error. Used by sibling-module tests (e.g.
    /// `ApplicationEventProcessorTest::refresh_committed_offsets_*`) to
    /// drive the AsyncPoll failure path without standing up a full
    /// network client — Java's equivalent stubs
    /// `OffsetsRequestManager.updateFetchPositions` via Mockito.
    #[cfg(test)]
    pub(crate) fn set_cached_update_positions_error_for_test(&self, err: Error) {
        let mut guard = self
            .cached_update_positions_error
            .lock()
            .expect("cached_update_positions_error mutex poisoned");
        *guard = Some(err);
    }

    // Note: there is no shared `maybe_cache_update_positions_error`
    // helper. Java's `cacheExceptionIfEventExpired` hook (registered as a
    // `whenComplete` inside
    // `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#updatePositionsWithOffsets`) is inlined into
    // the committed-offset spawned followup (see
    // [`Self::spawn_committed_offsets_followup`]). Synchronous errors
    // from the outer `updateFetchPositions` body are NOT cached
    // (Java's outer `catch` block does not register the hook), so
    // there is no caller from the sync path.

    /// Drain any pending `update_fetch_positions` followups scheduled by
    /// the spawned task. Each followup triggers a
    /// [`Self::reset_positions_if_needed`] call so the captured
    /// partitions' ListOffsets requests are enqueued on the next
    /// network poll. Java does this inline inside the `whenComplete`
    /// chain; the Rust translation defers to `poll()` because
    /// `reset_positions_if_needed` requires `&mut self`.
    fn drain_pending_followups(&mut self, current_time_ms: i64) {
        while let Ok(_followup) = self.pending_followup_rx.try_recv() {
            // The captured partitions are already marked AWAIT_RESET on
            // the subscription state by the spawned task; we just need to
            // enqueue ListOffsets requests for everything in that state.
            if let Err(err) = self.reset_positions_if_needed(current_time_ms) {
                log::error!("Error enqueueing ListOffsets after committed-offset fetch: {}", err);
            }
        }
    }

    /// Drains pending completions and forwards them to the
    /// `OffsetFetcherUtils` handlers.
    fn drain_pending_completions(&mut self, current_time_ms: i64) -> Result<(), Error> {
        let now_ms = current_time_ms;
        while let Ok(completion) = self.pending_completions_rx.try_recv() {
            match completion {
                PendingCompletion::ListOffsetsForReset { reset_timestamps, partition_strategies, result } => {
                    match result {
                        Ok(client_response) => {
                            if let Some(list_offsets_response) = downcast_list_offsets(&client_response) {
                                match self
                                    .shared
                                    .offset_fetcher_utils
                                    .handle_list_offset_response(list_offsets_response)
                                {
                                    Ok(result) => {
                                        // Reset-path: do NOT call update_subscription_state.
                                        // The fetched offsets are EARLIEST/LATEST per the reset
                                        // strategy, NOT HW/LSO — using them to update HW/LSO
                                        // would corrupt the lag metric. Java's reset path
                                        // (`OffsetsRequestManager#buildListOffsetRequestToNode`) does not call
                                        // updateSubscriptionState either; that's only for the
                                        // multi-node fetchOffsets flow (Java's
                                        // `OffsetsRequestManager#buildListOffsetsRequests`), which
                                        // is currently deferred.
                                        self.shared
                                            .offset_fetcher_utils
                                            .on_successful_response_for_resetting_positions(
                                                &result,
                                                &partition_strategies,
                                                now_ms,
                                            )?;
                                    },
                                    Err(err) => {
                                        self.shared.offset_fetcher_utils.on_failed_response_for_resetting_positions(
                                            &reset_timestamps,
                                            Error::topic_authorization(err.unauthorized_topics().clone()),
                                            now_ms,
                                        );
                                    },
                                }
                            } else {
                                log::debug!("ListOffsets response had unexpected body type, ignoring");
                            }
                        },
                        Err(err) => {
                            self.shared.offset_fetcher_utils.on_failed_response_for_resetting_positions(
                                &reset_timestamps,
                                err,
                                now_ms,
                            );
                        },
                    }
                },
                PendingCompletion::OffsetsForLeaderEpoch { fetch_positions, result } => match result {
                    Ok(client_response) => {
                        if let Some(response) = downcast_offsets_for_leader_epoch(&client_response) {
                            match OffsetsForLeaderEpochClient::handle_response(&fetch_positions, response) {
                                Ok(epoch_result) => {
                                    let truncations = self
                                        .shared
                                        .offset_fetcher_utils
                                        .on_successful_response_for_validating_positions(
                                            &fetch_positions,
                                            &epoch_result,
                                            now_ms,
                                        );
                                    if !truncations.is_empty() {
                                        let fetch_offsets: HashMap<TopicPartition, i64> = truncations
                                            .iter()
                                            .map(|t| (t.topic_partition.clone(), t.fetch_position.offset))
                                            .collect();
                                        let divergent_offsets: HashMap<
                                            TopicPartition,
                                            crate::consumer::OffsetAndMetadata,
                                        > = truncations
                                            .iter()
                                            .filter_map(|t| {
                                                t.divergent_offset_opt
                                                    .as_ref()
                                                    .map(|d| (t.topic_partition.clone(), d.clone()))
                                            })
                                            .collect();
                                        let log_truncation = Error::ConsumerLogTruncation(Box::new(
                                            ConsumerLogTruncationError::new(fetch_offsets, divergent_offsets),
                                        ));
                                        self.shared.offset_fetcher_utils.maybe_set_validate_error(log_truncation);
                                    }
                                },
                                Err(err) => {
                                    self.shared.offset_fetcher_utils.on_failed_response_for_validating_positions(
                                        &fetch_positions,
                                        Error::topic_authorization(err.unauthorized_topics().clone()),
                                        now_ms,
                                    );
                                },
                            }
                        } else {
                            log::debug!("OffsetsForLeaderEpoch response had unexpected body type, ignoring");
                        }
                    },
                    Err(err) => {
                        self.shared.offset_fetcher_utils.on_failed_response_for_validating_positions(
                            &fetch_positions,
                            err,
                            now_ms,
                        );
                    },
                },
                PendingCompletion::ListOffsetsForFetchOffsets { state, node_partitions, result } => {
                    self.handle_fetch_offsets_response(state, node_partitions, result);
                },
            }
        }
        // `metadata.clear_transient_topics()` runs inside the global-result
        // completion paths (`OffsetsManagerShared::apply_partial_result`
        // final-response branch + `fail_request_state`), mirroring Java's
        // `listOffsetsRequestState.globalResult.whenComplete(...)` hook at
        // `org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#fetchOffsets(Map,boolean,boolean)`.
        Ok(())
    }

    /// Apply a `ListOffsets` response received for the `fetch_offsets`
    /// flow. Mirrors the per-node `partialResult.whenComplete` handler
    /// inside Java's `buildListOffsetsRequests` plus
    /// `MultiNodeRequest.addPartialResult`.
    fn handle_fetch_offsets_response(
        &mut self,
        state: Arc<Mutex<ListOffsetsRequestState>>,
        node_partitions: HashMap<TopicPartition, ListOffsetsPartition>,
        result: Result<ClientResponse, Error>,
    ) {
        match result {
            Ok(client_response) => match downcast_list_offsets(&client_response) {
                Some(list_offsets_response) => {
                    match self
                        .shared
                        .offset_fetcher_utils
                        .handle_list_offset_response(list_offsets_response)
                    {
                        Ok(partial) => {
                            OffsetsManagerShared::apply_partial_result(&self.shared, &state, &node_partitions, partial);
                        },
                        Err(err) => {
                            // `TopicAuthorizationException` — the global
                            // result fails immediately (Java mirrors via
                            // `globalResult.completeExceptionally`).
                            OffsetsManagerShared::fail_request_state(
                                &self.shared,
                                &state,
                                Error::topic_authorization(err.unauthorized_topics().clone()),
                            );
                        },
                    }
                },
                None => {
                    log::debug!("ListOffsets response had unexpected body type, ignoring");
                },
            },
            Err(err) => {
                // Java: `result.completeExceptionally(error)` immediately.
                // For `fetch_offsets`, ALL waiters are failed even if
                // other per-node responses are still outstanding —
                // mirrors Java's `multiNodeRequest.resultFuture.completeExceptionally`.
                OffsetsManagerShared::fail_request_state(&self.shared, &state, err);
            },
        }
    }
}

/// Helper to downcast a `ClientResponse` to a `ListOffsetsResponse`.
fn downcast_list_offsets(response: &ClientResponse) -> Option<&crate::common::requests::ListOffsetsResponse> {
    match response.response_body() {
        Some(ConcreteResponse::ListOffsets(r)) => Some(r),
        _ => None,
    }
}

/// Helper to downcast a `ClientResponse` to an `OffsetsForLeaderEpochResponse`.
fn downcast_offsets_for_leader_epoch(response: &ClientResponse) -> Option<&OffsetsForLeaderEpochResponse> {
    match response.response_body() {
        Some(ConcreteResponse::OffsetsForLeaderEpoch(r)) => Some(r),
        _ => None,
    }
}

/// Apply committed offsets to the subscription state for partitions
/// that are still initializing. Mirrors Java's
/// `ConsumerUtils.refreshCommittedOffsets` composed with
/// `OffsetsRequestManager.offsetsForInitializingPartitions` (filter to
/// initializing) and `OffsetsRequestManager.refreshOffsets` (success
/// branch).
///
/// Filtering ensures we do not overwrite a position that the user set
/// manually via `seek` between the time the OffsetFetch was issued and
/// the response arrived; Java does the same in
/// `OffsetsRequestManager.offsetsForInitializingPartitions`.
///
/// # Lock order
///
/// The `SubscriptionState` guard is NEVER held while calling into
/// `Metadata` (`update_last_seen_epoch_if_newer`, `current_leader`), which
/// locks `Metadata`'s inner mutex. The only permitted nesting of the two is
/// `Metadata` -> `SubscriptionState`: `Metadata::update` holds its inner
/// mutex while running `ConsumerMetadata`'s retain callbacks, which lock
/// `SubscriptionState`. This function runs on the committed-offset fetch's
/// completion task, which on a multi-thread runtime runs concurrently with
/// the background loop's `Metadata::update`; taking the two locks in the
/// opposite order deadlocked both tasks for good (audit finding C4-03).
/// Java never nests them this way either: in
/// `ConsumerUtils.refreshCommittedOffsets` every `metadata.*` and
/// `subscriptions.*` call is its own synchronized call. Hence two phases:
/// [`committed_positions_for_initializing_partitions`] (Metadata calls, no
/// subscription guard held), then [`seek_to_committed_positions`] (one
/// subscription guard, no Metadata calls).
#[doc(alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManager#refreshOffsets")]
fn refresh_offsets(
    offsets: &HashMap<TopicPartition, Option<OffsetAndMetadata>>,
    subscription_state: &Mutex<SubscriptionState>,
    metadata: &ConsumerMetadata,
) {
    let positions = committed_positions_for_initializing_partitions(offsets, subscription_state, metadata);
    seek_to_committed_positions(positions, subscription_state);
}

/// First phase of [`refresh_offsets`]: keep the non-null committed offsets of
/// the partitions that are still initializing (Java's
/// `offsetsForInitializingPartitions`), update the last-seen leader epoch for
/// each and compute the position to seek to (the `metadata.*` calls of Java's
/// `refreshCommittedOffsets`).
///
/// Must be called WITHOUT the `SubscriptionState` guard held: it takes that
/// guard only for the initializing-partitions snapshot, and releases it
/// before calling into `Metadata` (see the lock-order note on
/// [`refresh_offsets`]). The leader is computed before the `is_assigned`
/// check rather than after it as in Java; `Metadata::current_leader` is a
/// pure read, so computing it for a partition that turns out to be
/// unassigned has no effect.
fn committed_positions_for_initializing_partitions<'a>(
    offsets: &'a HashMap<TopicPartition, Option<OffsetAndMetadata>>,
    subscription_state: &Mutex<SubscriptionState>,
    metadata: &ConsumerMetadata,
) -> Vec<(&'a TopicPartition, &'a OffsetAndMetadata, FetchPosition)> {
    // Java reads via subscriptionState.initializingPartitions(). The guard is
    // dropped at the end of this block, before any Metadata call.
    let currently_initializing = {
        let guard = subscription_state.lock().expect("SubscriptionState mutex poisoned");
        guard.initializing_partitions()
    };

    let metadata_arc = metadata.metadata_arc();
    let mut positions = Vec::new();
    for (tp, oam) in offsets {
        let Some(oam) = oam.as_ref() else {
            // No committed offset for this partition — Java's
            // `refreshCommittedOffsets` skips `null` values.
            continue;
        };
        if !currently_initializing.contains(tp) {
            continue;
        }
        // Java updates the last-seen epoch first, before the isAssigned check.
        if let Some(epoch) = oam.leader_epoch() {
            let _ = metadata_arc.update_last_seen_epoch_if_newer(tp, epoch);
        }
        let leader_and_epoch = metadata_arc.current_leader(tp);
        positions.push((
            tp,
            oam,
            FetchPosition::with_leader(oam.offset(), oam.leader_epoch(), leader_and_epoch),
        ));
    }
    positions
}

/// Second phase of [`refresh_offsets`]: under one `SubscriptionState`
/// guard, seek each partition that is still assigned and still initializing
/// to its committed position (the `subscriptions.*` calls of Java's
/// `refreshCommittedOffsets`). Makes no `Metadata` call (see the lock-order
/// note on [`refresh_offsets`]); logs after the guard is released.
///
/// The still-initializing check repeats phase 1's
/// `offsetsForInitializingPartitions` filter under the guard that performs
/// the seek. `refresh_offsets` runs on a spawned completion task, so between
/// the two phases the background loop may process a user `seek` /
/// `seek_to_beginning` / `seek_to_end` (or anything else that gives the
/// partition a position or puts it in reset) for that partition; seeking it
/// to the committed offset afterwards would overwrite the user's position.
/// In Java the filter and the seek both run on the network thread, so no
/// such event can come in between. A partition that is no longer
/// initializing is skipped without a log line, as Java's
/// `offsetsForInitializingPartitions` drops it silently.
fn seek_to_committed_positions(
    positions: Vec<(&TopicPartition, &OffsetAndMetadata, FetchPosition)>,
    subscription_state: &Mutex<SubscriptionState>,
) {
    enum Outcome {
        Seeked,
        NotAssigned,
        NoLongerInitializing,
    }
    let outcomes: Vec<Outcome> = {
        let mut subs = subscription_state.lock().expect("SubscriptionState mutex poisoned");
        let currently_initializing = subs.initializing_partitions();
        positions
            .iter()
            .map(|(tp, _, position)| {
                // It's possible that the partition is no longer assigned when
                // the response is received, so ignore seeking if that's the
                // case (Java: same isAssigned guard).
                if !subs.is_assigned(tp) {
                    Outcome::NotAssigned
                } else if !currently_initializing.contains(*tp) {
                    Outcome::NoLongerInitializing
                } else {
                    let _ = subs.seek_unvalidated(tp, position.clone());
                    Outcome::Seeked
                }
            })
            .collect()
    };
    for ((tp, oam, position), outcome) in positions.iter().zip(outcomes) {
        match outcome {
            Outcome::Seeked => {
                log::info!("Setting offset for partition {} to the committed offset {}", tp, position);
            },
            Outcome::NotAssigned => {
                log::info!("Ignoring the returned {} since its partition {} is no longer assigned", oam, tp);
            },
            Outcome::NoLongerInitializing => {},
        }
    }
}

impl RequestManager for OffsetsRequestManager {
    /// Drains completed responses then returns the queued
    /// requests. Java: `poll(long currentTimeMs)`.
    fn poll(&mut self, current_time_ms: i64) -> PollResult {
        // If the cluster listener flagged a metadata update since the
        // last poll, replay any deferred `fetch_offsets` requests now
        // (the listener can't do this synchronously due to the
        // reentrant-lock issue — see
        // `OffsetsManagerShared::metadata_updated`).
        if self.shared.metadata_updated.swap(false, std::sync::atomic::Ordering::AcqRel) {
            OffsetsManagerShared::replay_retries_after_metadata_update(&self.shared);
        }
        // Drain any completions first, applying success/failure handlers.
        // Errors here are stored on the OffsetFetcherUtils for the
        // next call to surface; we don't propagate them through `poll`
        // because Java's poll signature returns only a `PollResult`.
        if let Err(err) = self.drain_pending_completions(current_time_ms) {
            log::error!("Error draining pending offset completions: {}", err);
        }
        // Run any pending update-fetch-positions follow-ups before
        // `requests_to_send` is taken — the follow-up calls
        // `reset_positions_if_needed` which pushes into the queue.
        self.drain_pending_followups(current_time_ms);
        let unsent = {
            let mut guard = self.shared.requests_to_send.lock().expect("requests_to_send mutex poisoned");
            std::mem::take(&mut *guard)
        };
        let try_connect = {
            let mut guard = self.shared.try_connect_queue.lock().expect("try_connect_queue mutex poisoned");
            std::mem::take(&mut *guard)
        };
        let mut result = if unsent.is_empty() {
            PollResult::empty()
        } else {
            PollResult::with_requests(unsent)
        };
        result.try_connect = try_connect;
        result
    }

    fn signal_close(&mut self) {
        self.closing = true;
    }
}

/// `ClusterResourceListener` registered on the consumer's `Metadata`.
///
/// When the metadata snapshot advances we replay every deferred
/// `fetch_offsets` request whose first build attempt failed with stale
/// metadata or whose responses returned retriable errors. Mirrors Java's
/// `OffsetsRequestManager.onUpdate(ClusterResource)`.
///
/// Holds only the [`OffsetsManagerShared::metadata_updated`] flag, never the
/// shared state, so the listener boxed into the consumer's `Metadata` does not
/// keep that state (and the `Metadata` itself) alive in a cycle.
struct OffsetsClusterListener {
    metadata_updated: Arc<std::sync::atomic::AtomicBool>,
}

impl ClusterResourceListener for OffsetsClusterListener {
    fn on_update(&self, _cluster_resource: &ClusterResource) {
        // The replay itself is deferred to the next `poll()` call —
        // calling `metadata.current_leader(...)` from here would attempt
        // to re-acquire `Metadata`'s inner lock, which is held by the
        // `update()` caller invoking this listener (see
        // `OffsetsManagerShared::metadata_updated` docs).
        self.metadata_updated.store(true, std::sync::atomic::Ordering::Release);
    }
}

impl OffsetsManagerShared {
    /// Drain the parked retry queue, rebuilding each request against
    /// the now-current metadata snapshot. Called from
    /// [`OffsetsRequestManager::poll`] when the
    /// [`Self::metadata_updated`] flag is set. Matches Java's
    /// `OffsetsRequestManager.onUpdate(ClusterResource)` body
    /// (whose work the Rust listener defers to avoid the reentrancy
    /// deadlock — see field docs).
    fn replay_retries_after_metadata_update(self_arc: &Arc<Self>) {
        let to_process: Vec<Arc<Mutex<ListOffsetsRequestState>>> = {
            let mut guard = self_arc.requests_to_retry.lock().expect("requests_to_retry mutex poisoned");
            std::mem::take(&mut *guard)
        };
        for state in to_process {
            let (timestamps_to_search, require_timestamps, completed) = {
                let mut guard = state.lock().expect("ListOffsetsRequestState mutex poisoned");
                if guard.completed {
                    (HashMap::new(), false, true)
                } else {
                    let map = std::mem::take(&mut guard.remaining_to_search);
                    (map, guard.require_timestamps, false)
                }
            };
            if completed || timestamps_to_search.is_empty() {
                continue;
            }
            Self::prepare_fetch_offsets_requests(self_arc, &timestamps_to_search, require_timestamps, &state);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ApiVersions;
    use crate::common::internals::ClusterResourceListeners;
    use crate::consumer::ConsumerConfig;
    use crate::consumer::internals::SubscriptionState;

    /// The shared [`PositionsValidator`] the manager's `OffsetFetcherUtils`
    /// is built from. Java's tests get it from `AsyncKafkaConsumer`; here
    /// each fixture builds its own over the same subscriptions / metadata.
    fn test_positions_validator(
        subscription_state: &Arc<Mutex<SubscriptionState>>,
        metadata: &Arc<ConsumerMetadata>,
    ) -> Arc<PositionsValidator> {
        Arc::new(PositionsValidator::new(Arc::clone(subscription_state), Arc::clone(metadata)))
    }

    /// Returns a fresh manager wired against a no-op metadata / subscription state.
    fn new_manager() -> OffsetsRequestManager {
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(
            crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST,
        )));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        OffsetsRequestManager::new(
            subscription_state,
            metadata,
            IsolationLevel::ReadUncommitted,
            Arc::new(crate::common::utils::SystemTime),
            100,
            30_000,
            60_000,
            Arc::new(ApiVersions::new()),
            None,
            positions_validator,
        )
    }

    /// Waits, yielding to spawned tasks, until `weak` is dead or `tries`
    /// yields have passed; returns the final strong count.
    async fn strong_count_after_yields<T>(weak: &std::sync::Weak<T>, tries: usize) -> usize {
        for _ in 0..tries {
            if weak.strong_count() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        weak.strong_count()
    }

    /// A dropped manager frees its shared state. The cluster listener boxed
    /// into `shared.metadata` must not hold `shared`, or the two keep each
    /// other alive (Java's `OffsetsRequestManager#OffsetsRequestManager` builds the same
    /// cycle and relies on its garbage collector).
    #[tokio::test(flavor = "current_thread")]
    async fn dropped_manager_frees_shared_state() {
        let mgr = new_manager();
        let shared = Arc::downgrade(&mgr.shared);
        drop(mgr);
        assert_eq!(0, strong_count_after_yields(&shared, 16).await);
    }

    /// A manager dropped with a request still queued frees its shared state,
    /// for each of the three request kinds whose response forwarder awaits a
    /// oneshot: the ListOffsets of `fetch_offsets`, the ListOffsets of a
    /// position reset, and the OffsetsForLeaderEpoch of a position
    /// validation. Each oneshot's sender sits in `shared.requests_to_send`, so
    /// each forwarder must capture only the completion `Notify`: capturing
    /// `shared` would keep the sender, and so the forwarder and the manager's
    /// state, alive as long as the runtime running the forwarder (here the
    /// test's) outlives the manager.
    #[tokio::test(flavor = "current_thread")]
    async fn dropped_manager_with_queued_request_frees_shared_state() {
        for kind in ["fetch_offsets", "reset", "validation"] {
            let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
            mgr.set_completion_notify(Arc::new(tokio::sync::Notify::new()));
            let tp = TopicPartition::new("t1".to_string(), 1);
            let mut rx = None;
            match kind {
                "fetch_offsets" => {
                    bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
                    rx = Some(mgr.fetch_offsets(HashMap::from([(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP)]), false));
                },
                "reset" => {
                    bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
                    assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);
                    mgr.reset_positions_if_needed(0).expect("ok");
                },
                _ => {
                    bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 3);
                    seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 5, 3);
                    mgr.validate_positions_if_needed(0).expect("ok");
                },
            }
            assert_eq!(mgr.requests_to_send_count(), 1, "{kind}: exactly one request expected");
            // Let the forwarder start awaiting its response.
            tokio::task::yield_now().await;

            let shared = Arc::downgrade(&mgr.shared);
            drop(mgr);
            drop(rx);
            assert_eq!(
                0,
                strong_count_after_yields(&shared, 16).await,
                "{kind}: shared state still alive"
            );
        }
    }

    /// Verifies that a freshly-constructed manager has nothing to poll.
    #[tokio::test]
    async fn empty_manager_poll_returns_empty() {
        let mut mgr = new_manager();
        let result = RequestManager::poll(&mut mgr, 0);
        assert_eq!(result.time_until_next_poll_ms, PollResult::WAIT_FOREVER);
        assert!(result.unsent_requests.is_empty());
    }

    /// Verifies that `reset_positions_if_needed` is a no-op when no
    /// partition is awaiting reset.
    #[tokio::test]
    async fn reset_positions_if_needed_with_no_resets_is_noop() {
        let mut mgr = new_manager();
        let result = mgr.reset_positions_if_needed(0);
        assert!(result.is_ok());
        assert_eq!(RequestManager::poll(&mut mgr, 0).unsent_requests.len(), 0);
    }

    /// Verifies that `validate_positions_if_needed` is a no-op when no
    /// partition needs validation.
    #[tokio::test]
    async fn validate_positions_if_needed_with_nothing_to_validate_is_noop() {
        let mut mgr = new_manager();
        let result = mgr.validate_positions_if_needed(0);
        assert!(result.is_ok());
        assert_eq!(RequestManager::poll(&mut mgr, 0).unsent_requests.len(), 0);
    }

    /// Translated from
    /// `OffsetsRequestManagerTest.testValidatePositionsAbortIfNoApiVersionsToCheckAgainstThenRecovers`.
    ///
    /// When `NodeApiVersions` for the leader are missing, the manager
    /// MUST NOT enqueue an `OffsetsForLeaderEpoch` request — instead it
    /// queues the node onto `PollResult::try_connect` (Java:
    /// `networkClientDelegate.tryConnect(node)`). Once the API versions
    /// land, the next `validate_positions_if_needed` produces the
    /// expected request and the `try_connect` queue is empty.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManagerTest#testValidatePositionsAbortIfNoApiVersionsToCheckAgainstThenRecovers"
    )]
    async fn test_validate_positions_abort_if_no_api_versions_to_check_against_then_recovers() {
        // Build the manager around a controllable `ApiVersions` so the
        // test can withhold/install entries; the rest of the wiring
        // matches `new_manager`.
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(
            crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST,
        )));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        let api_versions = Arc::new(ApiVersions::new());
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mut mgr = OffsetsRequestManager::new(
            subscription_state.clone(),
            metadata,
            IsolationLevel::ReadUncommitted,
            Arc::new(crate::common::utils::SystemTime),
            100,
            30_000,
            60_000,
            api_versions.clone(),
            None,
            positions_validator,
        );

        // Set up a partition assigned to leader-1 with a position that
        // is awaiting validation. Mirrors the Java fixture
        // `subscriptionState.partitionsNeedingValidation(...)`.
        let leader_1 = crate::common::Node::new(1, "localhost".to_string(), 9092);
        let tp = TopicPartition::new("topic".to_string(), 0);
        let leader_and_epoch = crate::metadata::LeaderAndEpoch::new(Some(leader_1.clone()), Some(3));
        let position = crate::consumer::internals::FetchPosition::with_leader(5, Some(10), leader_and_epoch);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(std::collections::HashSet::from([tp.clone()]))
                .expect("assign");
            subs.seek_unvalidated(&tp, position).expect("seek_unvalidated");
        }

        // No api version info initially available — validation aborts.
        // Java: `verify(subscriptionState, never()).setNextAllowedRetry(...)`
        // and `assertEquals(0, requestManager.requestsToSend())`.
        mgr.validate_positions_if_needed(0).expect("ok");
        let result = RequestManager::poll(&mut mgr, 0);
        assert_eq!(
            result.unsent_requests.len(),
            0,
            "no OffsetsForLeaderEpoch request must be enqueued"
        );
        assert_eq!(result.try_connect.len(), 1, "leader node must be queued for try_connect");
        assert_eq!(result.try_connect[0].id(), leader_1.id());

        // Install API versions for the leader. The next call to
        // `validate_positions_if_needed` should now build the request.
        api_versions.update(leader_1.id_string(), crate::NodeApiVersions::create());
        mgr.validate_positions_if_needed(0).expect("ok");
        let result = RequestManager::poll(&mut mgr, 0);
        assert_eq!(
            result.unsent_requests.len(),
            1,
            "OffsetsForLeaderEpoch request must be enqueued"
        );
        assert!(result.try_connect.is_empty(), "try_connect queue must be empty after recovery");
    }

    /// Behavior-equivalent of Java's
    /// `testResetPositionsSendNoRequestIfNoPartitionsNeedingReset` — no
    /// partition needs reset, so no requests are enqueued.
    ///
    /// Java uses a Mockito stub on `subscriptionState.partitionsNeedingReset`
    /// to return an empty set; the Rust translation uses the real
    /// `SubscriptionState` and gets the same outcome by not assigning
    /// any partitions awaiting reset.
    #[tokio::test]
    async fn reset_positions_send_no_request_if_no_partitions_needing_reset() {
        let mut mgr = new_manager();
        // No partitions are assigned, so partitions_needing_reset returns an empty set.
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(RequestManager::poll(&mut mgr, 0).unsent_requests.len(), 0);
    }

    /// Verifies `signal_close` flips the `closing` flag so subsequent
    /// `poll` calls can choose to short-circuit. Java does not have a
    /// direct test for this — it's exercised implicitly through the bg
    /// task shutdown path — but pinning the behaviour here protects the
    /// translation contract.
    #[tokio::test]
    async fn signal_close_sets_closing_flag() {
        let mut mgr = new_manager();
        assert!(!mgr.closing);
        RequestManager::signal_close(&mut mgr);
        assert!(mgr.closing);
    }

    // -----------------------------------------------------------------
    //   init_with_committed_offsets_if_needed (relocated from
    //   CommitRequestManager — Phase 10 commit 3a/N)
    // -----------------------------------------------------------------

    use crate::consumer::OffsetAndMetadata;
    use crate::consumer::internals::CommitRequestManager;
    use crate::metadata::LeaderAndEpoch;

    /// Build an `OffsetsRequestManager` plus a backing
    /// `CommitRequestManager` so the init-with-committed path can be
    /// exercised end-to-end (the spawned driver task expects a real
    /// commit manager to fulfil the fetch oneshot).
    fn new_manager_with_commit() -> (OffsetsRequestManager, Arc<CommitRequestManager>, Arc<Mutex<SubscriptionState>>) {
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(
            crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST,
        )));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        let commit_rm = Arc::new(CommitRequestManager::new(
            &config,
            metadata.clone(),
            subscription_state.clone(),
            "g",
            None,
            Arc::new(crate::common::utils::SystemTime),
            0,
        ));
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mgr = OffsetsRequestManager::new(
            subscription_state.clone(),
            metadata,
            IsolationLevel::ReadUncommitted,
            Arc::new(crate::common::utils::SystemTime),
            100,
            30_000,
            60_000,
            Arc::new(ApiVersions::new()),
            Some(commit_rm.clone()),
            positions_validator,
        );
        (mgr, commit_rm, subscription_state)
    }

    /// Java parity:
    /// `OffsetsRequestManager.initWithCommittedOffsetsIfNeeded` returns
    /// `CompletableFuture.completedFuture(null)` when the
    /// initializing-partition set is empty.
    #[tokio::test(flavor = "current_thread")]
    async fn init_with_committed_offsets_empty_partitions_resolves_immediately() {
        let mgr = new_manager();
        let rx = mgr.init_with_committed_offsets_if_needed(HashSet::new(), i64::MAX, 0);
        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());
    }

    /// Java models the commit manager as a constructor-required
    /// argument, but the
    /// `initWithCommittedOffsetsIfNeeded` chain effectively short-circuits
    /// when there is nothing to fetch from. The Rust translation collapses
    /// "no group" into `commit_request_manager = None`, and the method
    /// resolves immediately with `Ok(())`.
    #[tokio::test(flavor = "current_thread")]
    async fn init_with_committed_offsets_no_commit_manager_resolves_immediately() {
        let mgr = new_manager(); // no commit manager
        let mut partitions = HashSet::new();
        partitions.insert(TopicPartition::new("t".to_string(), 0));
        let rx = mgr.init_with_committed_offsets_if_needed(partitions, i64::MAX, 0);
        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());
    }

    /// First call with non-empty initializing partitions issues an
    /// `OffsetFetch` request on the commit manager (visible as an entry
    /// on the commit manager's `unsent_offset_fetches` queue).
    #[tokio::test(flavor = "current_thread")]
    async fn init_with_committed_offsets_enqueues_fetch_offsets_request() {
        let (mgr, commit_rm, _) = new_manager_with_commit();
        let mut partitions = HashSet::new();
        partitions.insert(TopicPartition::new("t".to_string(), 0));
        let _rx = mgr.init_with_committed_offsets_if_needed(partitions.clone(), i64::MAX, 0);
        // The commit manager's pending queue should have one fetch
        // request enqueued by the spawned chain.
        let guard = commit_rm.inner_state_for_test();
        assert_eq!(guard, 1, "fetch_offsets should have enqueued one OffsetFetch request");
    }

    /// Java parity:
    /// `OffsetsRequestManager.canReusePendingOffsetFetchEvent` returns
    /// true when the partition set matches an in-flight fetch. A second
    /// call with the same partitions must NOT issue another
    /// `OffsetFetch` — both callers wait on the same underlying request.
    #[tokio::test(flavor = "current_thread")]
    async fn init_with_committed_offsets_reuses_pending_fetch() {
        let (mgr, commit_rm, _) = new_manager_with_commit();
        let mut partitions = HashSet::new();
        partitions.insert(TopicPartition::new("t".to_string(), 0));

        let _rx1 = mgr.init_with_committed_offsets_if_needed(partitions.clone(), i64::MAX, 0);
        let _rx2 = mgr.init_with_committed_offsets_if_needed(partitions.clone(), i64::MAX, 0);

        // Only one OffsetFetch should have been enqueued — the second
        // call piggy-backs on the pending event.
        let guard = commit_rm.inner_state_for_test();
        assert_eq!(
            guard, 1,
            "second call should reuse the pending OffsetFetch, not issue a new one"
        );
    }

    /// Java parity: a second call with a DIFFERENT partition set bypasses
    /// the reuse path (`canReusePendingOffsetFetchEvent` returns false)
    /// and issues a new `OffsetFetch`. Note that Java's exact behavior
    /// here is to overwrite the pending event slot; the new request
    /// replaces the old one. We accept the same: the new fetch is
    /// enqueued.
    #[tokio::test(flavor = "current_thread")]
    async fn init_with_committed_offsets_does_not_reuse_for_different_partitions() {
        let (mgr, commit_rm, _) = new_manager_with_commit();
        let mut partitions1 = HashSet::new();
        partitions1.insert(TopicPartition::new("t".to_string(), 0));
        let mut partitions2 = HashSet::new();
        partitions2.insert(TopicPartition::new("t".to_string(), 1));

        let _rx1 = mgr.init_with_committed_offsets_if_needed(partitions1, i64::MAX, 0);
        let _rx2 = mgr.init_with_committed_offsets_if_needed(partitions2, i64::MAX, 0);

        let guard = commit_rm.inner_state_for_test();
        assert_eq!(guard, 2, "different partition sets should each issue their own OffsetFetch");
    }

    /// Java parity:
    /// `ConsumerUtils.refreshCommittedOffsets` — for each entry in the
    /// offsets map that maps to a currently-assigned, currently-initializing
    /// partition, set the position via `seek_unvalidated`. The Rust
    /// helper is a free function so we can drive it independently of the
    /// in-flight fetch.
    #[tokio::test(flavor = "current_thread")]
    async fn refresh_offsets_seeks_unvalidated_for_initializing_assigned_partitions() {
        let (_mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("t".to_string(), 0);

        // Assign tp without a position so it is "initializing".
        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
            assert!(subs.initializing_partitions().contains(&tp));
            assert!(subs.is_assigned(&tp));
        }

        let metadata = Arc::new(ConsumerMetadata::with_config(
            &ConsumerConfig::new(&std::collections::HashMap::from([
                ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
                ("group.id".to_string(), "g".to_string()),
            ]))
            .expect("config"),
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));

        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp.clone(), Some(OffsetAndMetadata::new(10).expect("offset metadata")));

        super::refresh_offsets(&offsets, subscription_state.as_ref(), metadata.as_ref());

        // The position should now be set to offset 10.
        let subs = subscription_state.lock().unwrap();
        let position = subs.position(&tp).expect("position lookup").expect("position present");
        assert_eq!(position.offset, 10);
    }

    /// Java parity:
    /// `OffsetsRequestManager.offsetsForInitializingPartitions` — filter
    /// out offsets for partitions that are no longer initializing (e.g.
    /// the user called `seek` manually between request and response).
    #[tokio::test(flavor = "current_thread")]
    async fn refresh_offsets_skips_partitions_no_longer_initializing() {
        let (_mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("t".to_string(), 0);

        // Assign tp AND give it a manual position — it is no longer
        // initializing.
        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
            let pos = FetchPosition::with_leader(99, None, LeaderAndEpoch::no_leader_or_epoch());
            subs.seek_unvalidated(&tp, pos).expect("seek");
            assert!(!subs.initializing_partitions().contains(&tp));
        }

        let metadata = Arc::new(ConsumerMetadata::with_config(
            &ConsumerConfig::new(&std::collections::HashMap::from([
                ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
                ("group.id".to_string(), "g".to_string()),
            ]))
            .expect("config"),
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));

        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp.clone(), Some(OffsetAndMetadata::new(10).expect("offset metadata")));
        super::refresh_offsets(&offsets, subscription_state.as_ref(), metadata.as_ref());

        // The position should NOT have been overwritten to 10.
        let subs = subscription_state.lock().unwrap();
        let position = subs.position(&tp).expect("position lookup").expect("position present");
        assert_eq!(position.offset, 99);
    }

    /// `refresh_offsets` calls into `Metadata` and seeks in two separate
    /// phases (lock order, audit finding C4-03). A partition unassigned
    /// between them must be skipped — no seek, no panic — while the others
    /// are still seeked, and its last-seen epoch must still be updated:
    /// Java's `ConsumerUtils.refreshCommittedOffsets` calls
    /// `metadata.updateLastSeenEpochIfNewer` BEFORE the
    /// `subscriptions.isAssigned` check.
    #[test]
    fn refresh_offsets_skips_partition_unassigned_between_metadata_and_seek_phases() {
        let config = ConsumerConfig::new(&HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::EARLIEST)));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            Arc::clone(&subs),
            ClusterResourceListeners::new(),
        ));
        // Metadata with leader epoch 1 for every partition of "t", so the
        // last-seen epoch is known and a newer committed epoch replaces it.
        metadata.add_transient_topics(HashSet::from(["t".to_string()]));
        let response = RequestTestUtils::metadata_update_with_cluster_id(
            "kafka-cluster",
            1,
            &HashMap::new(),
            &HashMap::from([("t".to_string(), 2)]),
            &|_tp: &TopicPartition| Some(1),
        );
        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);

        let tp0 = TopicPartition::new("t".to_string(), 0);
        let tp1 = TopicPartition::new("t".to_string(), 1);
        assert_eq!(Some(1), metadata.metadata_arc().last_seen_leader_epoch(&tp0));
        subs.lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp0.clone(), tp1.clone()]))
            .expect("assign");
        let offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = [&tp0, &tp1]
            .into_iter()
            .map(|tp| {
                (
                    tp.clone(),
                    Some(OffsetAndMetadata::with_leader_epoch_metadata(10, Some(5), "").expect("oam")),
                )
            })
            .collect();

        let positions = super::committed_positions_for_initializing_partitions(&offsets, &subs, &metadata);
        assert_eq!(2, positions.len(), "both partitions are initializing");
        // tp0 is unassigned between the Metadata phase and the seek phase.
        subs.lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp1.clone()]))
            .expect("assign");
        super::seek_to_committed_positions(positions, &subs);

        let guard = subs.lock().unwrap();
        assert!(!guard.is_assigned(&tp0), "tp0 must not be re-added by the seek");
        assert_eq!(
            10,
            guard.position(&tp1).expect("tp1").expect("tp1 position").offset,
            "the partition still assigned is seeked to its committed offset"
        );
        drop(guard);
        assert_eq!(
            Some(5),
            metadata.metadata_arc().last_seen_leader_epoch(&tp0),
            "Java updates the last-seen epoch before the isAssigned check"
        );
        assert_eq!(Some(5), metadata.metadata_arc().last_seen_leader_epoch(&tp1));
    }

    /// `refresh_offsets` runs on a spawned completion task, so the background
    /// loop can process a user seek for a partition between the snapshot of
    /// initializing partitions (phase 1) and the seek (phase 2). Java's
    /// `OffsetsRequestManager.offsetsForInitializingPartitions` filter and
    /// `ConsumerUtils.refreshCommittedOffsets` run on the network thread
    /// together with the seek event processing, so a partition the user
    /// seeked is never overwritten with the committed offset. Phase 2 must
    /// re-check that the partition is still initializing.
    #[test]
    fn refresh_offsets_does_not_overwrite_user_seek_between_metadata_and_seek_phases() {
        let config = ConsumerConfig::new(&HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::EARLIEST)));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            Arc::clone(&subs),
            ClusterResourceListeners::new(),
        ));
        bootstrap_metadata_with_topic(&metadata, "t", 3);

        let tp0 = TopicPartition::new("t".to_string(), 0);
        let tp1 = TopicPartition::new("t".to_string(), 1);
        let tp2 = TopicPartition::new("t".to_string(), 2);
        subs.lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp0.clone(), tp1.clone(), tp2.clone()]))
            .expect("assign");
        let offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = [&tp0, &tp1, &tp2]
            .into_iter()
            .map(|tp| {
                (
                    tp.clone(),
                    Some(OffsetAndMetadata::with_leader_epoch_metadata(10, Some(1), "").expect("oam")),
                )
            })
            .collect();

        let positions = super::committed_positions_for_initializing_partitions(&offsets, &subs, &metadata);
        assert_eq!(3, positions.len(), "all three partitions are initializing");
        // Between the two phases the user seeks tp0 to an offset and tp1 to
        // the beginning (seek_to_beginning requests an offset reset).
        {
            let mut guard = subs.lock().unwrap();
            guard.seek(&tp0, 42).expect("seek tp0");
            guard
                .request_offset_reset(&tp1, AutoOffsetResetStrategy::EARLIEST)
                .expect("seek_to_beginning tp1");
        }
        super::seek_to_committed_positions(positions, &subs);

        let guard = subs.lock().unwrap();
        assert_eq!(
            42,
            guard.position(&tp0).expect("tp0").expect("tp0 position").offset,
            "Java never overwrites a user seek with the committed offset: tp0 is no longer initializing"
        );
        assert!(
            guard.is_offset_reset_needed(&tp1).expect("tp1"),
            "Java never overwrites a user seek_to_beginning with the committed offset: tp1 must still await reset"
        );
        assert_eq!(
            10,
            guard.position(&tp2).expect("tp2").expect("tp2 position").offset,
            "the partition still initializing is seeked to its committed offset"
        );
    }

    /// Audit finding C4-03. Java's `ConsumerUtils.refreshCommittedOffsets`
    /// never holds the `SubscriptionState` monitor while calling into
    /// `Metadata`; the only nesting is `Metadata` -> `SubscriptionState`
    /// (`ConsumerMetadata.retainTopic` during `Metadata.update`). So applying
    /// committed offsets concurrently with a metadata update cannot deadlock.
    /// The committed-offset fetch's completion task and the background loop's
    /// `Metadata::update` run on different worker threads of a multi-thread
    /// runtime; plain threads model that here. The wait is bounded so a
    /// deadlock fails the test instead of hanging it.
    #[test]
    fn refresh_offsets_concurrent_with_metadata_update_does_not_deadlock() {
        for run in 1..=3 {
            let config = ConsumerConfig::new(&HashMap::from([
                ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
                ("group.id".to_string(), "g".to_string()),
            ]))
            .expect("config");
            let subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::EARLIEST)));
            let metadata = Arc::new(ConsumerMetadata::with_config(
                &config,
                Arc::clone(&subs),
                ClusterResourceListeners::new(),
            ));
            let n = 64;
            let response = bootstrap_metadata_with_topic(&metadata, "t", n);
            let tps: HashSet<TopicPartition> = (0..n).map(|p| TopicPartition::new("t".to_string(), p)).collect();
            let offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = tps
                .iter()
                .map(|tp| {
                    (
                        tp.clone(),
                        Some(OffsetAndMetadata::with_leader_epoch_metadata(10, Some(1), "").expect("oam")),
                    )
                })
                .collect();

            let iterations = 2_000;
            let (done_tx, done_rx) = std::sync::mpsc::channel::<&'static str>();
            {
                let (subs, metadata, done_tx) = (Arc::clone(&subs), Arc::clone(&metadata), done_tx.clone());
                std::thread::spawn(move || {
                    for _ in 0..iterations {
                        {
                            let mut s = subs.lock().unwrap();
                            s.assign_from_user(HashSet::new()).expect("unassign");
                            s.assign_from_user(tps.clone()).expect("assign");
                        }
                        super::refresh_offsets(&offsets, subs.as_ref(), metadata.as_ref());
                    }
                    let _ = done_tx.send("refresh_offsets");
                });
            }
            {
                let metadata = Arc::clone(&metadata);
                std::thread::spawn(move || {
                    for _ in 0..iterations {
                        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);
                    }
                    let _ = done_tx.send("metadata.update");
                });
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let mut finished = Vec::new();
            while finished.len() < 2 {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                match done_rx.recv_timeout(remaining) {
                    Ok(name) => finished.push(name),
                    Err(_) => break,
                }
            }
            assert_eq!(
                finished.len(),
                2,
                "run {run}: Java finishes both (it never calls into Metadata while holding the \
                 SubscriptionState monitor); DEADLOCK: after 10 s only {finished:?} finished"
            );
        }
    }

    // -----------------------------------------------------------------
    //   update_fetch_positions
    //   (Java: OffsetsRequestManager.updateFetchPositions)
    // -----------------------------------------------------------------

    /// Helper: yield several times to give spawned futures a chance to
    /// run. The followup driver awaits the inner `oneshot::Receiver`,
    /// then performs synchronous state-mutation work and completes the
    /// outer sender; on a current-thread runtime a single yield is not
    /// always enough.
    async fn yield_until<F: Fn() -> bool>(predicate: F) {
        for _ in 0..16 {
            if predicate() {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    /// Java parity: with no initializing partitions, the result resolves
    /// immediately to `Ok(())` because `has_all_fetch_positions()` is
    /// true at entry.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_with_no_initializing_partitions_resolves_immediately() {
        let mut mgr = new_manager();
        let rx = mgr.update_fetch_positions(i64::MAX, 0);
        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());
    }

    /// Java parity: `OffsetsRequestManager.updateFetchPositions` with the
    /// fast-path branch `hasAllFetchPositions == true` does not call
    /// `commitRequestManager.fetchOffsets`.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_with_all_positions_does_not_issue_fetch() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        // Assign and seek manually so the partition has a position.
        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
            let pos = FetchPosition::with_leader(42, None, LeaderAndEpoch::no_leader_or_epoch());
            subs.seek_unvalidated(&tp, pos).expect("seek");
            assert!(subs.has_all_fetch_positions());
        }

        let rx = mgr.update_fetch_positions(i64::MAX, 0);
        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());

        // No OffsetFetch should have been issued.
        assert_eq!(commit_rm.inner_state_for_test(), 0);
    }

    /// Java parity: `testUpdatePositionsWithCommittedOffsets` (request
    /// issuance half).
    ///
    /// `update_fetch_positions` triggered with a single initializing
    /// partition must enqueue exactly one `OffsetFetch` request through
    /// the commit manager.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_with_committed_offsets_enqueues_offset_fetch() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
            assert!(!subs.has_all_fetch_positions());
        }

        let _rx = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(
            commit_rm.inner_state_for_test(),
            1,
            "update_fetch_positions should enqueue exactly one OffsetFetch"
        );
    }

    /// Java parity: `testUpdatePositionsWithCommittedOffsets` (response
    /// half). After the OffsetFetch resolves with committed offsets, the
    /// outer `update_fetch_positions` result is `Ok(())` and the
    /// position has been seeked-unvalidated to the committed offset.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_with_committed_offsets_applies_position_on_response() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
        }

        let rx = mgr.update_fetch_positions(i64::MAX, 0);

        // Drive the inner OffsetFetch to completion with committed offset = 10.
        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp.clone(), Some(OffsetAndMetadata::new(10).expect("offset metadata")));
        assert!(
            commit_rm.complete_first_unsent_fetch_for_test(offsets),
            "expected an unsent OffsetFetch to complete"
        );

        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());

        let subs = subscription_state.lock().unwrap();
        let position = subs.position(&tp).expect("position lookup").expect("position present");
        assert_eq!(position.offset, 10);
    }

    /// Java parity: `testUpdatePositionsWithCommittedOffsetsReusesRequest`.
    ///
    /// Two `update_fetch_positions` calls with the same initializing
    /// partition set must reuse the in-flight `OffsetFetch` — only one
    /// fetch request appears on the commit manager's pending queue, and
    /// both outer receivers resolve when the underlying fetch
    /// completes.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_reuses_pending_request_for_same_partitions() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
        }

        let rx1 = mgr.update_fetch_positions(i64::MAX, 0);
        let rx2 = mgr.update_fetch_positions(i64::MAX, 0);

        // Only one OffsetFetch should have been enqueued — the second
        // call piggy-backs on the pending event (mirrors
        // `canReusePendingOffsetFetchEvent`).
        assert_eq!(
            commit_rm.inner_state_for_test(),
            1,
            "second update_fetch_positions call must reuse the pending OffsetFetch"
        );

        // Complete the single in-flight fetch and verify both outer
        // receivers resolve.
        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp.clone(), Some(OffsetAndMetadata::new(10).expect("offset metadata")));
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));

        assert!(rx1.await.expect("rx1").is_ok());
        assert!(rx2.await.expect("rx2").is_ok());

        let subs = subscription_state.lock().unwrap();
        let position = subs.position(&tp).expect("position lookup").expect("position present");
        assert_eq!(position.offset, 10);
    }

    /// A committed-offset fetch superseded by a later request for a
    /// *different* partition set still completes its own caller, with its own
    /// result (audit finding C4-12).
    ///
    /// Java: in `OffsetsRequestManager.initWithCommittedOffsetsIfNeeded` each
    /// caller's `result` future is completed by the `whenComplete` hung off
    /// the `commitRequestManager.fetchOffsets(...)` that caller created;
    /// replacing `pendingOffsetFetchEvent` only changes which fetch later
    /// callers can reuse, so the earlier caller resolves normally when its
    /// fetch returns. (Rust used to drop that caller's waiter on replacement
    /// and fail it with a synthetic timeout.)
    #[tokio::test(flavor = "current_thread")]
    async fn superseded_committed_offset_fetch_completes_its_own_caller() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp1 = TopicPartition::new("topic1".to_string(), 1);
        let tp2 = TopicPartition::new("topic2".to_string(), 2);

        {
            let mut subs = subscription_state.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp1.clone()])).expect("assign");
        }

        let mut rx1 = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(commit_rm.inner_state_for_test(), 1);

        // Expand the assignment so the initializing set differs. The next call
        // cannot reuse the pending event, so it issues a new fetch and
        // replaces the pending event.
        {
            let mut subs = subscription_state.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp1.clone(), tp2.clone()]))
                .expect("reassign");
        }

        let _rx2 = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(
            commit_rm.inner_state_for_test(),
            2,
            "a differing initializing set must issue a new OffsetFetch, superseding the first"
        );

        // Being superseded neither completes nor fails the first caller.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(rx1.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "Java: the superseded caller keeps waiting for its own fetch"
        );

        // Its own fetch returns: it completes normally and the offset applies.
        let offsets = HashMap::from([(tp1.clone(), Some(OffsetAndMetadata::new(10).expect("offset")))]);
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));
        let result = rx1.await.expect("superseded caller must be completed, not left hanging");
        assert!(
            result.is_ok(),
            "Java: the superseded caller is completed by its own fetch, got {result:?}"
        );
        let subs = subscription_state.lock().unwrap();
        assert_eq!(10, subs.position(&tp1).expect("tp1").expect("tp1 position").offset);
    }

    /// Java parity:
    /// `testUpdatePositionsDoesNotApplyOffsetsIfPartitionNotInitializingAnymore`.
    ///
    /// If a partition was initializing when the OffsetFetch was issued
    /// but gets a manual position via `seek` before the response
    /// arrives, the committed offset MUST NOT overwrite that position.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_does_not_apply_offsets_if_partition_no_longer_initializing() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("topic1".to_string(), 1);

        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
        }

        let _rx = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(commit_rm.inner_state_for_test(), 1);

        // Between request and response, seek manually — the partition is
        // no longer initializing.
        {
            let mut subs = subscription_state.lock().unwrap();
            let pos = FetchPosition::with_leader(99, None, LeaderAndEpoch::no_leader_or_epoch());
            subs.seek_unvalidated(&tp, pos).expect("seek");
            assert!(!subs.initializing_partitions().contains(&tp));
        }

        // Now complete the fetch with a different offset.
        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp.clone(), Some(OffsetAndMetadata::new(5).expect("offset metadata")));
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));

        // Give the spawned followup a chance to run.
        let subs_for_check = subscription_state.clone();
        let tp_for_check = tp.clone();
        yield_until(|| {
            let subs = subs_for_check.lock().unwrap();
            subs.position(&tp_for_check)
                .ok()
                .flatten()
                .map(|p| p.offset == 99)
                .unwrap_or(false)
        })
        .await;

        let subs = subscription_state.lock().unwrap();
        let position = subs.position(&tp).expect("position lookup").expect("position present");
        // The manual seek must NOT have been overwritten by the committed offset.
        assert_eq!(position.offset, 99);
    }

    /// Java parity:
    /// `testUpdatePositionsDoesNotResetPositionBeforeRetrievingOffsetsForNewlyAddedPartition`.
    ///
    /// `update_fetch_positions` captures the initializing-partition set
    /// at call time. If a NEW partition is added to the assignment
    /// between the OffsetFetch dispatch and its response, the
    /// `reset_initializing_positions` step in the followup MUST NOT
    /// include that newly added partition — its filter is restricted to
    /// the captured set.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_does_not_reset_partitions_added_mid_flight() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp1 = TopicPartition::new("topic1".to_string(), 1);
        let tp2 = TopicPartition::new("topic2".to_string(), 2);

        // Assign tp1 initially.
        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp1.clone());
            subs.assign_from_user(set).expect("assign");
        }

        let _rx = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(commit_rm.inner_state_for_test(), 1);

        // Now add tp2 to the assignment while the OffsetFetch is still
        // in flight.
        {
            let mut subs = subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp1.clone());
            set.insert(tp2.clone());
            subs.assign_from_user(set).expect("assign");
        }

        // Complete the fetch returning a committed offset for tp1 (Java
        // mock returns `Map.of(tp1, ...)`).
        let mut offsets: HashMap<TopicPartition, Option<OffsetAndMetadata>> = HashMap::new();
        offsets.insert(tp1.clone(), Some(OffsetAndMetadata::new(10).expect("offset metadata")));
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));

        // Wait for the followup to apply the committed offset to tp1.
        let subs_for_check = subscription_state.clone();
        let tp1_for_check = tp1.clone();
        yield_until(|| {
            let subs = subs_for_check.lock().unwrap();
            subs.position(&tp1_for_check)
                .ok()
                .flatten()
                .map(|p| p.offset == 10)
                .unwrap_or(false)
        })
        .await;

        let subs = subscription_state.lock().unwrap();
        // tp1: position applied via seek_unvalidated to 10.
        let position1 = subs.position(&tp1).expect("position lookup").expect("position present");
        assert_eq!(position1.offset, 10);
        // tp2: still initializing — was NOT marked AWAIT_RESET (filter
        // excluded it). It would not have a position yet AND it would
        // still be in `initializing_partitions`.
        assert!(
            subs.initializing_partitions().contains(&tp2),
            "tp2 added mid-flight must NOT have been marked AWAIT_RESET"
        );
    }

    /// Java parity (no-group branch): when `commit_request_manager` is
    /// `None`, `update_fetch_positions` runs
    /// `initWithPartitionOffsetsIfNeeded` inline. With
    /// `AutoOffsetResetStrategy::EARLIEST`, the initializing partition
    /// is marked for AWAIT_RESET — verifiable on the subscription state.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_without_commit_manager_marks_partitions_for_reset() {
        let mut mgr = new_manager(); // No commit manager
        let tp = TopicPartition::new("topic1".to_string(), 1);

        // Note: `new_manager`'s SubscriptionState is initialized with
        // AutoOffsetResetStrategy::EARLIEST, so reset_initializing_positions
        // marks for AWAIT_RESET (does not raise NoOffsetForPartition).
        {
            let mut subs = mgr.shared.subscription_state.lock().unwrap();
            let mut set = HashSet::new();
            set.insert(tp.clone());
            subs.assign_from_user(set).expect("assign");
            assert!(subs.initializing_partitions().contains(&tp));
        }

        let rx = mgr.update_fetch_positions(i64::MAX, 0);
        let result = rx.await.expect("oneshot");
        assert!(result.is_ok());

        // After the call, the partition is no longer "initializing" —
        // it's now in AWAIT_RESET state (marked by
        // `request_offset_reset_default`).
        let subs = mgr.shared.subscription_state.lock().unwrap();
        assert!(
            !subs.initializing_partitions().contains(&tp),
            "tp must have been moved out of initializing into AWAIT_RESET"
        );
    }

    /// Regression for COMMENTS R2-3: `update_fetch_positions` MUST NOT
    /// cache synchronous errors thrown from `validate_positions_if_needed`.
    /// Java's outer `catch (Exception e)` in `updateFetchPositions`
    /// (`OffsetsRequestManager#updateFetchPositions`) only calls
    /// `result.completeExceptionally(...)`; the
    /// `cacheExceptionIfEventExpired` hook is registered ONLY inside the
    /// committed-offset path's `whenComplete`. Caching here would
    /// produce double-delivery: the caller sees the error THIS call,
    /// then the next `update_fetch_positions` call surfaces the same
    /// cached error.
    ///
    /// Setup: pre-seed a `ConsumerLogTruncationError` in
    /// `cached_validate_positions_error` (Java path:
    /// `OffsetsForLeaderEpoch` response set it). Call
    /// `update_fetch_positions` with `current_time_ms >= deadline_ms`
    /// (the Java "event expired" condition that would trigger caching
    /// IF the bug were present). The Err must propagate to the caller,
    /// and `cached_update_positions_error` MUST be empty afterwards.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_does_not_cache_synchronous_validate_errors() {
        let mut mgr = new_manager();

        // Pre-seed a validate error (Java's path:
        // `OffsetsForLeaderEpoch` response set it via
        // `cachedValidatePositionsException.set(error)`).
        let seeded_err = Error::new(crate::common::protocol::Errors::UnknownServerError);
        mgr.shared.offset_fetcher_utils.maybe_set_validate_error(seeded_err.clone());

        // current_time_ms == deadline_ms triggers the would-be cache
        // condition (`now_ms >= deadline_ms`). Java's outer catch does
        // NOT cache; Rust must match.
        let deadline_ms = 100;
        let current_time_ms = 100;
        let rx = mgr.update_fetch_positions(deadline_ms, current_time_ms);
        let result = rx.await.expect("oneshot");

        match result {
            Err(err) => {
                assert_eq!(
                    err.error().to_string(),
                    seeded_err.error().to_string(),
                    "validate error must propagate to caller this call",
                );
            },
            Ok(()) => panic!("expected validate error to be surfaced"),
        }

        // The cache MUST be empty — Java does not cache from the outer
        // catch. The bug fix removes the
        // `maybe_cache_update_positions_error` call from the sync
        // error path.
        let guard = mgr.cached_update_positions_error.lock().unwrap();
        assert!(
            guard.is_none(),
            "synchronous validate error must NOT be cached (Java's outer catch does not cache)",
        );
    }

    /// Java parity (`maybeCompleteWithPreviousException`): a cached
    /// `update_fetch_positions` error from a previous expired event is
    /// surfaced on the next call (and cleared atomically).
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_surfaces_cached_previous_error() {
        let mut mgr = new_manager();

        // Seed a cached error directly (this is what
        // `cacheExceptionIfEventExpired` does in Java when an expired event
        // surfaces an error).
        let cached_err = Error::new(crate::common::protocol::Errors::TopicAuthorizationFailed);
        {
            let mut guard = mgr.cached_update_positions_error.lock().unwrap();
            *guard = Some(cached_err.clone());
        }

        let rx = mgr.update_fetch_positions(i64::MAX, 0);
        let result = rx.await.expect("oneshot");

        match result {
            Err(err) => {
                // Java propagates the exact cached exception; Rust does
                // the same with the cloned `Error`. Confirm the
                // error type matches.
                assert_eq!(
                    err.error().to_string(),
                    cached_err.error().to_string(),
                    "cached error should be surfaced on the next call"
                );
            },
            Ok(()) => panic!("expected cached error to be surfaced"),
        }

        // The cache must have been cleared.
        let guard = mgr.cached_update_positions_error.lock().unwrap();
        assert!(guard.is_none(), "cache should be cleared after consumption");
    }

    // -----------------------------------------------------------------
    //   fetch_offsets + OffsetsClusterListener::on_update
    //   (Java: OffsetsRequestManager.fetchOffsets + onUpdate)
    // -----------------------------------------------------------------

    use crate::ClientResponse;
    use crate::ListOffsetsResponseData;
    use crate::common::protocol::ApiKeys;
    use crate::common::protocol::Errors;
    use crate::common::requests::ListOffsetsRequest;
    use crate::common::requests::ListOffsetsResponse;
    use crate::common::requests::RequestTestUtils;
    use crate::common::requests::{ConcreteResponse, MetadataResponse, RequestHeader, RequestHeaderOptionsBuilder};
    use crate::list_offsets_response_data::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
    use std::time::Duration;

    /// Bootstrap `metadata` with a single topic / one-partition layout
    /// using the named broker as the leader. Mirrors the per-test setup
    /// done by Java's `mockSuccessfulRequest` via mocks.
    ///
    /// `topic` is added to the transient-topics set first so the retain
    /// filter keeps the topic in the cluster snapshot — without this, the
    /// `ConsumerMetadata::retain_topic_fn` would drop unsubscribed topics
    /// from the cluster snapshot (mirroring Java's filtering of `Cluster`
    /// to the consumer's subscribed set).
    fn bootstrap_metadata_with_topic(
        metadata: &ConsumerMetadata,
        topic: &str,
        num_partitions: i32,
    ) -> MetadataResponse {
        metadata.add_transient_topics(HashSet::from([topic.to_string()]));
        let mut counts = HashMap::new();
        counts.insert(topic.to_string(), num_partitions);
        let response = RequestTestUtils::metadata_update_with(1, &counts);
        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);
        response
    }

    /// Build a synthesised `ClientResponse` carrying the given
    /// `ListOffsetsResponse` so the test can drive `unsent.handler().on_complete(...)`
    /// to resolve the request's response receiver — mirrors the Java test
    /// helper `buildClientResponse`.
    fn build_list_offsets_client_response(response: ListOffsetsResponse) -> ClientResponse {
        let header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::LIST_OFFSETS)
                .set_request_version(ApiKeys::LIST_OFFSETS.latest_version())
                .set_client_id("")
                .set_correlation_id(1)
                .build()
                .unwrap(),
        )
        .expect("header");
        ClientResponse::with_timed_out(
            header,
            None,
            "0",
            0,
            0,
            false,
            false,
            None,
            None,
            Some(ConcreteResponse::ListOffsets(response)),
        )
    }

    /// Build a synthesised disconnect-style `ClientResponse` so the test
    /// can drive a transport-level failure into the request handler.
    fn build_disconnected_client_response() -> ClientResponse {
        let header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::LIST_OFFSETS)
                .set_request_version(ApiKeys::LIST_OFFSETS.latest_version())
                .set_client_id("")
                .set_correlation_id(1)
                .build()
                .unwrap(),
        )
        .expect("header");
        ClientResponse::with_timed_out(
            header,
            None,
            "0",
            0,
            0,
            true,
            false,
            None,
            // Java: `new AuthenticationException("Authentication failed")`
            // (`OffsetsRequestManagerTest#testRequestFails_AuthenticationException`) — the object, so the class the
            // future fails with is the one Java's `assertEquals(
            // AuthenticationException.class, ...)` pins.
            Some(Error::Authentication(crate::common::errors::AuthenticationError::new(
                "Authentication failed",
            ))),
            None,
        )
    }

    /// Build a synthesised pure-disconnect `ClientResponse` (no auth /
    /// version-mismatch annotation), so the handler maps it to a
    /// `NetworkException` (Java's transport-level disconnect) rather than
    /// the SASL-authentication failure path.
    fn build_network_disconnect_client_response() -> ClientResponse {
        let header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::LIST_OFFSETS)
                .set_request_version(ApiKeys::LIST_OFFSETS.latest_version())
                .set_client_id("")
                .set_correlation_id(1)
                .build()
                .unwrap(),
        )
        .expect("header");
        ClientResponse::with_timed_out(header, None, "0", 0, 0, true, false, None, None, None)
    }

    /// Build a single-topic, multi-partition `ListOffsetsResponse` from a
    /// map of `partition -> (error, timestamp, offset, leader_epoch)`.
    fn build_list_offsets_response(topic: &str, partitions: Vec<(i32, Errors, i64, i64, i32)>) -> ListOffsetsResponse {
        let mut topic_response = ListOffsetsTopicResponse::new();
        topic_response.set_name(topic.to_string());
        let mut parts = Vec::new();
        for (idx, error, timestamp, offset, leader_epoch) in partitions {
            let mut p = ListOffsetsPartitionResponse::new();
            p.set_partition_index(idx);
            p.set_error_code(error.code());
            p.set_timestamp(timestamp);
            p.set_offset(offset);
            p.set_leader_epoch(leader_epoch);
            parts.push(p);
        }
        topic_response.set_partitions(parts);
        let mut data = ListOffsetsResponseData::new();
        data.set_topics(vec![topic_response]);
        ListOffsetsResponse::new(data)
    }

    /// Bootstrap `metadata` with a single topic spread across `num_nodes`
    /// brokers. `metadata_update_with` assigns each partition's leader as
    /// `nodes[partition_index % num_nodes]`, so with `num_nodes == 2`
    /// partition 1 → node 1 and partition 2 → node 0 — distinct leaders,
    /// mirroring the Java fixture's `LEADER_1` / `LEADER_2` two-broker
    /// layout used by the multi-partition / partial-failure tests.
    fn bootstrap_metadata_with_nodes(
        metadata: &ConsumerMetadata,
        topic: &str,
        num_partitions: i32,
        num_nodes: i32,
    ) -> MetadataResponse {
        metadata.add_transient_topics(HashSet::from([topic.to_string()]));
        let mut counts = HashMap::new();
        counts.insert(topic.to_string(), num_partitions);
        let response = RequestTestUtils::metadata_update_with(num_nodes, &counts);
        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);
        response
    }

    /// Bootstrap `metadata` with several topics in one update, each with its
    /// own partition count, spread across `num_nodes` brokers. Used by the
    /// build-time-partial-park test (`testGetOffsetsForTimesWhenSomeTopic`
    /// `PartitionLeadersNotKnownInitially`) where the first refresh knows
    /// only a subset of the requested topics and a later refresh adds the
    /// rest. Every named topic is registered as transient so the consumer's
    /// `retain_topic_fn` keeps it in the cluster snapshot.
    fn bootstrap_metadata_multi_topic(
        metadata: &ConsumerMetadata,
        topic_partition_counts: &[(&str, i32)],
        num_nodes: i32,
    ) -> MetadataResponse {
        let topics: HashSet<String> = topic_partition_counts.iter().map(|(t, _)| (*t).to_string()).collect();
        metadata.add_transient_topics(topics);
        let mut counts = HashMap::new();
        for (topic, num_partitions) in topic_partition_counts {
            counts.insert((*topic).to_string(), *num_partitions);
        }
        let response = RequestTestUtils::metadata_update_with(num_nodes, &counts);
        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);
        response
    }

    /// Drain EVERY unsent `ListOffsets` request from one `poll()` and
    /// complete each with a response built from `per_partition`
    /// (`partition_index -> (error, timestamp, offset, leader_epoch)`),
    /// restricted to the partitions that request actually carried.
    ///
    /// The fetch-path response handler
    /// (`PendingCompletion::ListOffsetsForFetchOffsets`) routes on the
    /// request's `node_partitions`, not on response keys, so each per-node
    /// request can be answered with only its own partitions. Returns the
    /// number of requests drained — mirrors the Java multi-broker pattern
    /// of completing `res.unsentRequests.get(0)`, `get(1)`, ... in turn.
    async fn complete_all_unsent_with_per_partition_response(
        mgr: &mut OffsetsRequestManager,
        topic: &str,
        per_partition: &HashMap<i32, (Errors, i64, i64, i32)>,
        now_ms: i64,
    ) -> usize {
        let poll_result = RequestManager::poll(mgr, now_ms);
        let mut count = 0;
        for unsent in poll_result.unsent_requests {
            // Determine which partitions this request carried by building
            // it and reading back its target topics. Match Java's
            // per-broker response assembly.
            let built = {
                let mut unsent = unsent;
                let request = unsent.request_builder_mut().expect("builder present").build().expect("build");
                let crate::common::requests::AbstractRequest::ListOffsets(r) = request else {
                    panic!("expected ListOffsetsRequest");
                };
                // Re-take the handler from the original unsent: rebuild is
                // destructive, so capture the partition indices then drive
                // completion through the handler we still hold.
                let indices: Vec<i32> = r
                    .topics()
                    .iter()
                    .flat_map(|t| t.partitions.iter().map(|p| p.partition_index))
                    .collect();
                (unsent, indices)
            };
            let (unsent, indices) = built;
            let mut parts: Vec<(i32, Errors, i64, i64, i32)> = Vec::new();
            for idx in indices {
                let (error, ts, offset, epoch) = per_partition.get(&idx).copied().unwrap_or((
                    Errors::None,
                    ListOffsetsResponse::UNKNOWN_TIMESTAMP,
                    ListOffsetsResponse::UNKNOWN_OFFSET,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ));
                parts.push((idx, error, ts, offset, epoch));
            }
            let response = build_list_offsets_response(topic, parts);
            unsent.handler().on_complete(build_list_offsets_client_response(response));
            count += 1;
        }
        // Let the spawned forwarder tasks enqueue their `PendingCompletion`s.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        count
    }

    /// Drive the first request on the manager's `requests_to_send` to
    /// completion with the given `ListOffsetsResponse`. Returns whether
    /// a request was actually drained — mirrors the Java pattern of
    /// `poll() → unsentRequest.future().whenComplete(...)`.
    async fn complete_first_unsent_with_response(
        mgr: &mut OffsetsRequestManager,
        response: ListOffsetsResponse,
        now_ms: i64,
    ) -> bool {
        let poll_result = RequestManager::poll(mgr, now_ms);
        let Some(unsent) = poll_result.unsent_requests.into_iter().next() else {
            return false;
        };
        let client_response = build_list_offsets_client_response(response);
        unsent.handler().on_complete(client_response);
        // Allow the spawned forwarder task to enqueue the
        // `PendingCompletion` on the manager's channel.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        true
    }

    /// Helper: wait until the outer `fetch_offsets` receiver resolves.
    /// Polls the manager between yields so the
    /// `PendingCompletion::ListOffsetsForFetchOffsets` queued by the
    /// spawned forwarder is drained and applied to the request state.
    async fn await_fetch_result(
        mgr: &mut OffsetsRequestManager,
        rx: oneshot::Receiver<Result<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>, Error>>,
        now_ms: i64,
    ) -> Result<HashMap<TopicPartition, Option<OffsetAndTimestampInternal>>, Error> {
        // Drive the runtime forward to give the forwarder task room to
        // run, then drain pending completions.
        let mut rx = rx;
        for _ in 0..16 {
            tokio::task::yield_now().await;
            // `poll` invokes `drain_pending_completions` which routes
            // `ListOffsetsForFetchOffsets` to the request state.
            let _ = RequestManager::poll(mgr, now_ms);
            if let Ok(result) = tokio::time::timeout(Duration::from_millis(1), &mut rx).await {
                return result.expect("oneshot dropped");
            }
        }
        // Last-chance: await the receiver directly (will hang if the
        // chain didn't complete — making the test failure observable).
        rx.await.expect("oneshot dropped")
    }

    /// Java parity: `testListOffsetsRequestEmpty`. Empty input → empty
    /// result, no requests enqueued.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_empty_resolves_immediately() {
        let mut mgr = new_manager();
        let rx = mgr.fetch_offsets(HashMap::new(), false);
        let result = rx.await.expect("oneshot").expect("ok result");
        assert!(result.is_empty(), "empty input should give empty result");
        assert_eq!(mgr.requests_to_send_count(), 0);
        assert_eq!(mgr.requests_to_retry_count(), 0);
    }

    /// Java parity: `testListOffsetsRequest_Success`. Single partition
    /// with a known leader → request enqueued → success response →
    /// outer future resolves with the offset.
    ///
    /// The event payload carries
    /// [`OffsetAndTimestampInternal`](super::OffsetAndTimestampInternal),
    /// which (matching Java) allows the broker-returned
    /// `timestamp == -1` sentinel for `EARLIEST` / `LATEST` queries.
    /// COMMENTS.DONE.1.md Issue 6 closed a regression where the
    /// translation used the public-class constructor and silently
    /// surfaced these entries as `None`.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_success_single_partition() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1, "exactly one ListOffsets request expected");
        assert_eq!(mgr.requests_to_retry_count(), 0);

        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        let oat = result.get(&tp).expect("entry present").as_ref().expect("non-null offset");
        assert_eq!(oat.offset(), 5);
    }

    /// Regression for COMMENTS R2-4: `fetch_offsets` clears the
    /// transient-topic registration on the global-result completion
    /// path — Java does the same via
    /// `listOffsetsRequestState.globalResult.whenComplete(...
    ///   metadata.clearTransientTopics(); ...)` at
    /// `OffsetsRequestManager#fetchOffsets(Map,boolean,boolean)`. Success branch.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_clears_transient_topics_on_success() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        // `fetch_offsets` adds "t1" to the transient set before issuing
        // the request — `add_transient_topics` is called inside the
        // method.
        assert!(
            mgr.shared.metadata.transient_topics_snapshot_for_test().contains("t1"),
            "fetch_offsets must add the topic to the transient set before issuing the request",
        );

        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");

        // Java's `whenComplete` fires on success; the transient set
        // must be cleared.
        assert!(
            !mgr.shared.metadata.transient_topics_snapshot_for_test().contains("t1"),
            "transient_topics must be cleared on fetch_offsets success completion",
        );
    }

    /// Regression for COMMENTS R2-4: failure branch — Java's
    /// `whenComplete` fires on both success AND error. Use the
    /// topic-authorization failure path which exercises
    /// `fail_request_state`.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_clears_transient_topics_on_failure() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert!(
            mgr.shared.metadata.transient_topics_snapshot_for_test().contains("t1"),
            "fetch_offsets must add the topic to the transient set",
        );

        let response = build_list_offsets_response(
            "t1",
            vec![(1, Errors::TopicAuthorizationFailed, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let outcome = await_fetch_result(&mut mgr, rx, 0).await;
        outcome.expect_err("expected topic-authorization error");

        // Java's `whenComplete` fires on the error branch too.
        assert!(
            !mgr.shared.metadata.transient_topics_snapshot_for_test().contains("t1"),
            "transient_topics must be cleared on fetch_offsets error completion",
        );
    }

    /// Java parity: `testListOffsetsWaitingForMetadataUpdate_Timeout`.
    /// Building the request fails because the leader is unknown; the
    /// request is parked on `requests_to_retry`, `metadata.requestUpdate(true)`
    /// is requested, `poll()` returns no unsent requests, and the fetch
    /// future never resolves (Java asserts `TimeoutException` on
    /// `future.get(5ms)`; the Rust analogue is "receiver still pending").
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_unknown_leader_parks_on_retry() {
        let mut mgr = new_manager();
        // No metadata bootstrap: leader is unknown.
        // Seed the backoff counter to a non-zero value so the
        // `request_update(true)` reset is observable and distinguishable
        // from a `request_update(false)` (which leaves it untouched).
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let mut rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 0, "no request built when leader unknown");
        assert_eq!(mgr.requests_to_retry_count(), 1, "state parked for retry");
        // Java: `verify(metadata).requestUpdate(true)`. The unknown-leader
        // build path calls `request_update(true)`, which sets the
        // `need_full_update` flag (distinct from the transient-topic
        // partial-update set by `fetch_offsets` itself) AND resets the
        // `equivalent_response_count` backoff counter to 0 — the latter is
        // the side effect that pins the `true` argument specifically (a
        // `request_update(false)` would have left it at 3).
        assert!(
            mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "unknown leader must trigger metadata.requestUpdate(true)"
        );
        assert_eq!(
            mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
            0,
            "requestUpdate(true) must reset the equivalent-response backoff counter (distinguishes true from false)"
        );

        // Subsequent poll yields no unsent requests.
        let res = RequestManager::poll(&mut mgr, 0);
        assert!(res.unsent_requests.is_empty());

        // Java: metadata update never arrives within the future's time
        // boundary, so `future.get(5ms)` throws `TimeoutException`. The
        // Rust receiver must still be pending (un-resolved).
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "fetch future must stay pending while the request is parked for retry"
        );
    }

    /// Java parity: `testListOffsetsWaitingForMetadataUpdate_RetrySucceeds`.
    /// First attempt parks the state (no leader); subsequent metadata
    /// update fires `on_update`, which replays the request — this time
    /// with a known leader.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_metadata_update_retries_successfully() {
        let mut mgr = new_manager();
        // Seed the backoff counter so the `request_update(true)` reset is
        // observable (distinguishes the `true` argument from `false`).
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 0);
        assert_eq!(mgr.requests_to_retry_count(), 1);
        // Java: `verify(metadata).requestUpdate(true)` — same unknown-leader
        // path as the timeout test. The `true` argument is pinned by the
        // backoff-counter reset to 0 (a `false` would leave it at 3).
        assert!(
            mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "unknown leader must trigger metadata.requestUpdate(true)"
        );
        assert_eq!(
            mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
            0,
            "requestUpdate(true) must reset the equivalent-response backoff counter"
        );

        // Trigger metadata update — fires the cluster listener which
        // replays the parked request.
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        assert_eq!(
            mgr.requests_to_send_count(),
            1,
            "cluster listener should have re-issued the request after metadata update"
        );
        assert_eq!(mgr.requests_to_retry_count(), 0);

        // Complete the now-issued request.
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        let oat = result.get(&tp).expect("entry present").as_ref().expect("non-null offset");
        assert_eq!(oat.offset(), 5);
    }

    /// The full retriable-error matrix used by Java's
    /// `OffsetsRequestManagerTest.retriableErrors()` `@MethodSource`. Every
    /// one of these, when received in a `ListOffsets` response, must be
    /// treated as retriable: the partition is re-parked and a
    /// `metadata.requestUpdate(false)` is requested.
    const RETRIABLE_LIST_OFFSETS_ERRORS: &[Errors] = &[
        Errors::NotLeaderOrFollower,
        Errors::ReplicaNotAvailable,
        Errors::KafkaStorageError,
        Errors::OffsetNotAvailable,
        Errors::LeaderNotAvailable,
        Errors::FencedLeaderEpoch,
        Errors::BrokerNotAvailable,
        Errors::InvalidRequest,
        Errors::UnknownLeaderEpoch,
        Errors::UnknownTopicOrPartition,
    ];

    /// Mirrors the response-handler classification in
    /// [`OffsetFetcherUtils::handle_list_offset_response`]: a
    /// `ListOffsets` partition error is retriable (lands in
    /// `partitions_to_retry`) unless it is `NONE`,
    /// `UNSUPPORTED_FOR_MESSAGE_FORMAT` (dropped, null offset), or
    /// `TOPIC_AUTHORIZATION_FAILED` (fatal). Used by the mixed-error
    /// matrix test to decide whether a retry round is expected.
    fn is_retriable_list_offsets_error(error: Errors) -> bool {
        !matches!(
            error,
            Errors::None | Errors::UnsupportedForMessageFormat | Errors::TopicAuthorizationFailed
        )
    }

    /// Java parity: `testRequestFailsWithRetriableError_RetrySucceeds`
    /// (`@ParameterizedTest @MethodSource("retriableErrors")`). Translated
    /// as a loop over EVERY one of the 10 retriable error codes (DoD §3 —
    /// no collapsing a parameterized matrix to a single representative).
    ///
    /// For each error: first attempt's response carries the retriable
    /// error → partition added to `remaining_to_search`, state re-parked,
    /// `metadata.requestUpdate(false)` requested. Metadata update → replay
    /// → success.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_retriable_error_retries_after_metadata_update() {
        for &error in RETRIABLE_LIST_OFFSETS_ERRORS {
            // Fresh manager per error so the metadata `need_full_update`
            // flag (reset to false by `bootstrap_metadata_with_topic`'s
            // `update_with_current_request_version`) is a clean baseline.
            let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
            bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
            // Seed the backoff counter so the `request_update(false)` on the
            // retriable branch (which must NOT reset it) is distinguishable
            // from a `request_update(true)`.
            mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
            let tp = TopicPartition::new("t1".to_string(), 1);
            let mut timestamps = HashMap::new();
            timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

            let rx = mgr.fetch_offsets(timestamps, false);
            assert_eq!(mgr.requests_to_send_count(), 1, "{error:?}: one request built");
            // After the leader is known, `need_full_update` is false (only
            // the transient-topic partial-update was set by fetch_offsets).
            assert!(
                !mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
                "{error:?}: no full-update requested before the error response"
            );

            // Respond with the retriable error.
            let response =
                build_list_offsets_response("t1", vec![(1, error, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)]);
            assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

            // After the response is drained, the partition should be re-parked.
            for _ in 0..16 {
                tokio::task::yield_now().await;
                let _ = RequestManager::poll(&mut mgr, 0);
                if mgr.requests_to_retry_count() == 1 {
                    break;
                }
            }
            assert_eq!(
                mgr.requests_to_retry_count(),
                1,
                "{error:?}: retriable error should re-park the state on requests_to_retry"
            );
            // Java: `verify(metadata).requestUpdate(false)`. The retriable
            // branch in `apply_partial_result` calls `request_update(false)`,
            // setting `need_full_update` and (crucially) NOT resetting the
            // backoff counter — the latter pins the `false` argument.
            assert!(
                mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
                "{error:?}: retriable error must trigger metadata.requestUpdate(false)"
            );
            assert_eq!(
                mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
                3,
                "{error:?}: requestUpdate(false) must NOT reset the backoff counter (distinguishes false from true)"
            );

            // Metadata update fires the listener → replay.
            bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
            assert_eq!(mgr.requests_to_send_count(), 1, "{error:?}: replayed request");
            assert_eq!(mgr.requests_to_retry_count(), 0, "{error:?}");

            let response =
                build_list_offsets_response("t1", vec![(1, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
            assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

            let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
            let oat = result.get(&tp).expect("entry present").as_ref().expect("non-null offset");
            assert_eq!(oat.offset(), 5, "{error:?}: retried offset");
        }
    }

    // =================================================================
    //   Phase 32: ORM fetch-path multi-partition / multi-node tests.
    //   Translated from `OffsetsRequestManagerTest` (fetch group) and
    //   `OffsetFetcherTest` (offsetsForTimes / beginning / end — KIP-848
    //   logic now lives in `OffsetsRequestManager::fetch_offsets`). See
    //   `design/history/Milestone-8/Phase-32-test-parity-offset-queries/PLAN.md`.
    // =================================================================

    /// Java parity: `testListOffsetsRequestMultiplePartitions`. Two
    /// partitions sharing one leader → a single `ListOffsets` request,
    /// both offsets returned.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_multiple_partitions_same_leader() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // One node → both partitions share leader node 0.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1, "two partitions on one leader → one request");
        assert_eq!(mgr.requests_to_retry_count(), 0);

        let response = build_list_offsets_response(
            "t1",
            vec![
                (1, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH),
                (2, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH),
            ],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(), 5);
        assert_eq!(result.get(&tp2).expect("tp2").as_ref().expect("non-null").offset(), 5);
    }

    /// Java parity: `testRequestPartiallyFailsWithRetriableError_RetrySucceeds`.
    /// Two partitions on two distinct leaders → two requests. One node
    /// succeeds, the other returns a retriable `UNKNOWN_LEADER_EPOCH`.
    /// The partial result merges (`apply_partial_result`): the failed
    /// partition is re-parked, `metadata.requestUpdate(false)` is
    /// requested, and the retry (after a metadata update) succeeds. The
    /// global result carries BOTH offsets.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_partial_retriable_error_merges_after_retry() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // Two nodes → partition 1 → node 1, partition 2 → node 0 (distinct
        // leaders, mirroring Java's LEADER_1 / LEADER_2).
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 2);
        // Seed the backoff counter to a known non-zero value so that the
        // subsequent `request_update(false)` (which must NOT reset it) is
        // distinguishable from a `request_update(true)` (which would).
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 2, "two leaders → two requests");
        assert_eq!(mgr.requests_to_retry_count(), 0);
        assert!(
            !mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "no full-update requested before the partial error response"
        );

        // Complete both per-node requests: partition 1 succeeds (offset 5),
        // partition 2 returns a retriable error.
        let mut per_partition: HashMap<i32, (Errors, i64, i64, i32)> = HashMap::new();
        per_partition.insert(1, (Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH));
        per_partition.insert(2, (Errors::UnknownLeaderEpoch, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH));
        let drained = complete_all_unsent_with_per_partition_response(&mut mgr, "t1", &per_partition, 0).await;
        assert_eq!(drained, 2, "both per-node requests completed");

        // After both partial results merge, the failed partition is
        // re-parked and a metadata update is requested.
        for _ in 0..16 {
            tokio::task::yield_now().await;
            let _ = RequestManager::poll(&mut mgr, 0);
            if mgr.requests_to_retry_count() == 1 {
                break;
            }
        }
        assert_eq!(mgr.requests_to_retry_count(), 1, "failed partition re-parked");
        assert_eq!(mgr.requests_to_send_count(), 0);
        assert!(
            mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "partial retriable error must trigger metadata.requestUpdate(false)"
        );
        // Java: `verify(metadata).requestUpdate(false)`. The `false` argument
        // is pinned by the backoff counter NOT being reset (it stays at the
        // seeded 3); a `request_update(true)` would have reset it to 0.
        assert_eq!(
            mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
            3,
            "requestUpdate(false) must NOT reset the equivalent-response backoff counter (distinguishes false from true)"
        );

        // Metadata update → replay the failed partition's request.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 2);
        assert_eq!(mgr.requests_to_send_count(), 1, "replayed request for the failed partition");
        assert_eq!(mgr.requests_to_retry_count(), 0);

        // The replayed request now succeeds for partition 2 (offset 5).
        let response =
            build_list_offsets_response("t1", vec![(2, Errors::None, 100, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        // The global result carries BOTH offsets.
        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(), 5);
        assert_eq!(result.get(&tp2).expect("tp2").as_ref().expect("non-null").offset(), 5);
    }

    /// Java parity: `OffsetFetcherTest.testGetOffsetsForTimesWhenSomeTopicPartitionLeadersNotKnownInitially`.
    ///
    /// Exercises the **build-time partial park** branch of
    /// `build_list_offsets_requests`: some requested partitions have known
    /// leaders at build time (their request is built and `expected_responses`
    /// counts only those nodes), while another requested partition's topic is
    /// NOT yet in the metadata cache, so it goes to `remaining_to_search` via
    /// `group_list_offset_requests` and triggers `request_update(true)`.
    ///
    /// `build_list_offsets_requests` returns `Ok(unsent_requests)` for the
    /// resolvable subset (Java `OffsetsRequestManager#prepareFetchOffsetsRequests`), so the
    /// known partitions' requests fly immediately. When their responses
    /// arrive, `apply_partial_result` sees `remaining_to_search` non-empty,
    /// re-parks the state, and requests a metadata update (`requestUpdate(false)`).
    /// A second metadata refresh brings in the missing topic; the parked
    /// request replays, the now-resolvable partition completes, and the global
    /// result MERGES the build-time-resolved partitions with the
    /// build-time-parked-then-resolved partition into one map.
    ///
    /// This is the only test that drives the `Ok`-with-non-empty-
    /// `remaining_to_search` branch: the all-leaderless park tests hit
    /// `Err(StaleMetadata)` (no request built), and the partial-response-error
    /// tests build every partition successfully on round 1. Distinct path,
    /// distinct coverage.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_build_time_partial_park_merges_after_metadata_update() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // Initial metadata knows ONLY t1 (3 nodes). The second topic t2 is
        // unknown, so t2-p0's leader is unresolvable at build time. Mirrors
        // Java's "metadata initially has one topic".
        bootstrap_metadata_multi_topic(&mgr.shared.metadata, &[("t1", 2)], 3);
        // Seed the backoff counter so the unknown-leader `request_update(true)`
        // reset is observable.
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);

        // tp0 (t1, p0) → node 0, tp1 (t1, p1) → node 1 — both known leaders.
        let tp0 = TopicPartition::new("t1".to_string(), 0);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        // t2p0 (t2, p0) — leader unknown until the second metadata refresh.
        let t2p0 = TopicPartition::new("t2".to_string(), 0);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp0.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(t2p0.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);

        // Build-time partial park: the two known partitions build into
        // requests (two distinct leaders → two requests); t2p0 parks in
        // `remaining_to_search`. The state is NOT on `requests_to_retry`
        // yet (a request WAS built), unlike the all-leaderless case.
        assert_eq!(
            mgr.requests_to_send_count(),
            2,
            "two known-leader partitions build into requests while the unknown-leader partition parks at build time"
        );
        assert_eq!(
            mgr.requests_to_retry_count(),
            0,
            "build-time partial park does NOT park the whole state on requests_to_retry (a request was built)"
        );
        // The unknown leader triggered `request_update(true)` inside
        // `group_list_offset_requests` (reset the backoff counter to 0).
        assert!(
            mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "unknown leader at build time must trigger metadata.requestUpdate(true)"
        );
        assert_eq!(
            mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
            0,
            "build-time requestUpdate(true) must reset the backoff counter"
        );

        // Round 1: complete the two known-leader requests (tp0 → 11, tp1 → 32).
        let mut per_partition: HashMap<i32, (Errors, i64, i64, i32)> = HashMap::new();
        per_partition.insert(0, (Errors::None, 1000, 11, ListOffsetsResponse::UNKNOWN_EPOCH));
        per_partition.insert(1, (Errors::None, 1000, 32, ListOffsetsResponse::UNKNOWN_EPOCH));
        let drained = complete_all_unsent_with_per_partition_response(&mut mgr, "t1", &per_partition, 0).await;
        assert_eq!(drained, 2, "both known-leader requests completed");

        // After both responses merge, `remaining_to_search` (still holding
        // t2p0) is non-empty, so the state is re-parked and
        // `requestUpdate(false)` is issued. Seed the counter again so the
        // (false) non-reset is observable across the re-park.
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(7);
        for _ in 0..16 {
            tokio::task::yield_now().await;
            let _ = RequestManager::poll(&mut mgr, 0);
            if mgr.requests_to_retry_count() == 1 {
                break;
            }
        }
        assert_eq!(
            mgr.requests_to_retry_count(),
            1,
            "state re-parked because t2p0 remains in remaining_to_search"
        );
        assert_eq!(mgr.requests_to_send_count(), 0);

        // Second metadata refresh adds t2 (3 nodes → t2-p0 → node 0). This
        // fires the cluster listener → replays the parked request, now
        // resolving t2p0's leader.
        bootstrap_metadata_multi_topic(&mgr.shared.metadata, &[("t1", 2), ("t2", 1)], 3);
        assert_eq!(
            mgr.requests_to_send_count(),
            1,
            "metadata refresh resolves t2's leader → parked request replays"
        );
        assert_eq!(mgr.requests_to_retry_count(), 0);

        // The replayed request now resolves t2p0 (offset 54).
        let response =
            build_list_offsets_response("t2", vec![(0, Errors::None, 1000, 54, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        // The merged global result carries ALL THREE offsets: the two
        // build-time-resolved partitions PLUS the build-time-parked-then-
        // resolved partition.
        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(
            result.get(&tp0).expect("tp0").as_ref().expect("non-null").offset(),
            11,
            "build-time-resolved tp0"
        );
        assert_eq!(
            result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(),
            32,
            "build-time-resolved tp1"
        );
        assert_eq!(
            result.get(&t2p0).expect("t2p0").as_ref().expect("non-null").offset(),
            54,
            "build-time-parked-then-resolved t2p0 merged into the same result"
        );
    }

    /// Java parity: `testRequestFailedResponse_NonRetriableErrorTimeout`.
    /// The response carries an error keyed on a partition that was NOT in
    /// the request (`TEST_PARTITION_2` while only `TEST_PARTITION_1` was
    /// requested).
    ///
    /// **Documented divergence from Java's observable behavior.** Java's
    /// `MultiNodeRequest.onComplete` callback calls
    /// `listOffsetsRequestState.addPartitionsToRetry(multiNodeResult.partitionsToRetry)`,
    /// which does `partitionsToRetry.stream().collect(toMap(tp -> tp,
    /// timestampsToSearch::get))`. For an *unrequested* partition,
    /// `timestampsToSearch.get(tp2)` is `null`, so `Collectors.toMap`
    /// throws a `NullPointerException` inside the `whenComplete`
    /// callback — *before* `globalResult.complete(...)` is reached. The
    /// NPE is swallowed by the `CompletableFuture` machinery, leaving
    /// `globalResult` un-completed, so Java's `future.get(5ms)` throws
    /// `TimeoutException` (the test's assertion).
    ///
    /// The Rust `add_partitions_to_retry` faithfully mirrors the *intent*
    /// — re-add only originally-requested partitions — by filtering on
    /// `timestamps_to_search.get(tp)` instead of replicating the NPE. So
    /// the unrequested partition is silently skipped, `remaining_to_search`
    /// stays empty, and the global result completes with `{tp1: None}`
    /// (requested partition present, no offset). This is the faithful
    /// translation of the documented intent (DoD §7 / §28 — a deviation
    /// from an accidental Java NPE artifact, with rationale). The
    /// behavioral contract that matters — "nothing pending to send or
    /// retry; the requested partition surfaces no offset" — is asserted.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_non_retriable_error_for_unrequested_partition() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 3);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1);
        assert_eq!(mgr.requests_to_retry_count(), 0);

        // Respond with an error keyed on partition 2 — which was never
        // requested (only partition 1 was). The handler matches responses
        // by the request's `node_partitions`, so partition 2's retry entry
        // is filtered out (not in `timestamps_to_search`).
        let response = build_list_offsets_response(
            "t1",
            vec![(2, Errors::BrokerNotAvailable, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("global result resolves");

        // Java: nothing pending to send or retry (the unrequested-partition
        // retry entry is filtered out).
        assert_eq!(
            mgr.requests_to_retry_count(),
            0,
            "no retry for an unrequested-partition response"
        );
        assert_eq!(mgr.requests_to_send_count(), 0);
        // The requested partition surfaces no offset (Java: would hang on
        // the NPE; Rust resolves it cleanly with a null entry).
        assert!(result.contains_key(&tp1), "requested partition present in result");
        assert!(
            result.get(&tp1).expect("tp1 entry").is_none(),
            "requested partition has no offset"
        );
    }

    /// Java parity: `OffsetFetcherTest.testGetOffsetsUnknownLeaderEpoch`
    /// at the fetch path. A `ListOffsets` response carrying
    /// `UNKNOWN_LEADER_EPOCH` is retriable: the partition is re-parked and
    /// `metadata.requestUpdate(false)` is requested. (The Java test drives
    /// the reset path and asserts SubscriptionState reset flags; that
    /// path is covered by Phase 31's `reset_*` tests. Here we pin the
    /// fetch-path classification.)
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_unknown_leader_epoch_is_retriable() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        // Seed the backoff counter so the `request_update(false)` on the
        // retriable branch (which must NOT reset it) is distinguishable.
        mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1);

        let response = build_list_offsets_response(
            "t1",
            vec![(1, Errors::UnknownLeaderEpoch, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        for _ in 0..16 {
            tokio::task::yield_now().await;
            let _ = RequestManager::poll(&mut mgr, 0);
            if mgr.requests_to_retry_count() == 1 {
                break;
            }
        }
        assert_eq!(mgr.requests_to_retry_count(), 1, "UNKNOWN_LEADER_EPOCH is retriable");
        assert!(
            mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
            "retriable error must trigger metadata.requestUpdate(false)"
        );
        // `false` argument pinned by the backoff counter NOT being reset.
        assert_eq!(
            mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
            3,
            "requestUpdate(false) must NOT reset the backoff counter"
        );
        drop(rx);
    }

    /// Java parity: `OffsetFetcherTest.testBatchedListOffsetsMetadataErrors`.
    /// Two partitions on one leader → one batched request. The response
    /// carries `NOT_LEADER_OR_FOLLOWER` for one and
    /// `UNKNOWN_TOPIC_OR_PARTITION` for the other — both retriable. The
    /// state re-parks and the future never resolves (Java's
    /// `TimeoutException` with `time.timer(1)`).
    #[tokio::test(flavor = "current_thread")]
    async fn batched_list_offsets_metadata_errors_future_pending() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // One node → both partitions batched into one request.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let mut rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1, "batched into one request");

        let response = build_list_offsets_response(
            "t1",
            vec![
                (
                    1,
                    Errors::NotLeaderOrFollower,
                    ListOffsetsResponse::UNKNOWN_TIMESTAMP,
                    ListOffsetsResponse::UNKNOWN_OFFSET,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
                (
                    2,
                    Errors::UnknownTopicOrPartition,
                    ListOffsetsResponse::UNKNOWN_TIMESTAMP,
                    ListOffsetsResponse::UNKNOWN_OFFSET,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
            ],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        for _ in 0..16 {
            tokio::task::yield_now().await;
            let _ = RequestManager::poll(&mut mgr, 0);
            if mgr.requests_to_retry_count() == 1 {
                break;
            }
        }
        // Both partitions retriable → re-parked, future stays pending.
        assert_eq!(
            mgr.requests_to_retry_count(),
            1,
            "both retriable errors re-park the batched state"
        );
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "future must stay pending (Java times out here)"
        );
    }

    /// Java parity: `OffsetFetcherTest.testGetOffsetsForTimes`. Drives the
    /// multi-partition mixed-error matrix from the Java test as a loop:
    /// for each `(error_p0, error_p1, offset_p0, expected_p0)` row, two
    /// partitions are searched, retriable errors are retried after a
    /// metadata update, and the final offsets/timestamps match.
    ///
    /// `offsetsForTimes` uses `require_timestamps = true`; a `None` result
    /// for a partition (UNSUPPORTED_FOR_MESSAGE_FORMAT, or NONE + unknown
    /// offset) maps to a missing/null entry.
    #[tokio::test(flavor = "current_thread")]
    async fn offsets_for_times_multi_partition_mixed_errors() {
        // (error_p0, error_p1, offset_p0, expected_p0_present)
        // Mirrors the Java rows. Both partitions are searched with a real
        // timestamp; on the FIRST attempt one or both may carry a
        // retriable error, after which a metadata update + retry resolves
        // them to NONE.
        struct Row {
            error_p0: Errors,
            error_p1: Errors,
            offset_p0: i64,
            expected_p0: Option<i64>,
        }
        let rows = [
            // Error code NONE with unknown offset → null p0.
            Row { error_p0: Errors::None, error_p1: Errors::None, offset_p0: -1, expected_p0: None },
            // Error code NONE with known offset.
            Row {
                error_p0: Errors::None,
                error_p1: Errors::None,
                offset_p0: 10,
                expected_p0: Some(10),
            },
            // Both partitions have a (retriable) error → retried.
            Row {
                error_p0: Errors::NotLeaderOrFollower,
                error_p1: Errors::InvalidRequest,
                offset_p0: 10,
                expected_p0: Some(10),
            },
            // Second partition has error.
            Row {
                error_p0: Errors::None,
                error_p1: Errors::NotLeaderOrFollower,
                offset_p0: 10,
                expected_p0: Some(10),
            },
            // First partition has error.
            Row {
                error_p0: Errors::NotLeaderOrFollower,
                error_p1: Errors::None,
                offset_p0: 10,
                expected_p0: Some(10),
            },
            Row {
                error_p0: Errors::UnknownTopicOrPartition,
                error_p1: Errors::None,
                offset_p0: 10,
                expected_p0: Some(10),
            },
            // UNSUPPORTED_FOR_MESSAGE_FORMAT → null p0 (non-retriable, dropped).
            Row {
                error_p0: Errors::UnsupportedForMessageFormat,
                error_p1: Errors::None,
                offset_p0: 10,
                expected_p0: None,
            },
            Row {
                error_p0: Errors::BrokerNotAvailable,
                error_p1: Errors::None,
                offset_p0: 10,
                expected_p0: Some(10),
            },
        ];
        const OFFSET_P1: i64 = 100;

        for (i, row) in rows.iter().enumerate() {
            let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
            // Two partitions on one leader so both batch into one request.
            bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
            let tp1 = TopicPartition::new("t1".to_string(), 1);
            let tp2 = TopicPartition::new("t1".to_string(), 2);
            let mut timestamps = HashMap::new();
            timestamps.insert(tp1.clone(), 0);
            timestamps.insert(tp2.clone(), 0);

            // require_timestamps = true matches offsetsForTimes.
            let rx = mgr.fetch_offsets(timestamps, true);
            assert_eq!(mgr.requests_to_send_count(), 1, "row {i}: one batched request");

            // First response: apply the row's errors. A retriable error
            // re-parks the partition; a non-retriable error (UNSUPPORTED)
            // or NONE finalises it.
            let response = build_list_offsets_response(
                "t1",
                vec![
                    (
                        1,
                        row.error_p0,
                        row.offset_p0,
                        row.offset_p0,
                        ListOffsetsResponse::UNKNOWN_EPOCH,
                    ),
                    (2, row.error_p1, OFFSET_P1, OFFSET_P1, ListOffsetsResponse::UNKNOWN_EPOCH),
                ],
            );
            assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

            // Determine whether a retry is needed (any retriable error).
            let p0_retriable = is_retriable_list_offsets_error(row.error_p0);
            let p1_retriable = is_retriable_list_offsets_error(row.error_p1);

            if p0_retriable || p1_retriable {
                for _ in 0..16 {
                    tokio::task::yield_now().await;
                    let _ = RequestManager::poll(&mut mgr, 0);
                    if mgr.requests_to_retry_count() == 1 {
                        break;
                    }
                }
                assert_eq!(mgr.requests_to_retry_count(), 1, "row {i}: retriable error re-parked");
                // Metadata update → replay; the retried partition(s) now
                // resolve to NONE with the correct offset.
                bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
                assert_eq!(mgr.requests_to_send_count(), 1, "row {i}: replay request");

                let mut parts = Vec::new();
                if p0_retriable {
                    parts.push((
                        1,
                        Errors::None,
                        row.offset_p0,
                        row.offset_p0,
                        ListOffsetsResponse::UNKNOWN_EPOCH,
                    ));
                }
                if p1_retriable {
                    parts.push((2, Errors::None, OFFSET_P1, OFFSET_P1, ListOffsetsResponse::UNKNOWN_EPOCH));
                }
                let response = build_list_offsets_response("t1", parts);
                assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
            }

            let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");

            // p0 expected per the row.
            match row.expected_p0 {
                Some(off) => {
                    let oat = result.get(&tp1).expect("tp1 entry").as_ref().expect("non-null p0");
                    assert_eq!(oat.offset(), off, "row {i}: p0 offset");
                    assert_eq!(oat.timestamp(), off, "row {i}: p0 timestamp");
                },
                None => {
                    // UNSUPPORTED / unknown-offset → null entry.
                    assert!(
                        result.get(&tp1).map(|o| o.is_none()).unwrap_or(true),
                        "row {i}: p0 expected null"
                    );
                },
            }
            // p1 always present with offset 100.
            let oat1 = result.get(&tp2).expect("tp2 entry").as_ref().expect("non-null p1");
            assert_eq!(oat1.offset(), OFFSET_P1, "row {i}: p1 offset");
            assert_eq!(oat1.timestamp(), OFFSET_P1, "row {i}: p1 timestamp");
        }
    }

    /// Java parity: `OffsetFetcherTest.testGetOffsetByTimeWithPartitionsRetryCouldTriggerMetadataUpdate`.
    /// Loop over the 7-error retriable list. Two partitions on distinct
    /// leaders; tp0 succeeds first try (offset 4), tp1 carries the
    /// retriable error → metadata update → tp1 succeeds against the new
    /// leader (offset 5). Both offsets present.
    #[tokio::test(flavor = "current_thread")]
    async fn offsets_for_times_retriable_retry_triggers_metadata_update() {
        // Java's 7-error retriableErrors list for this test.
        let retriable = [
            Errors::NotLeaderOrFollower,
            Errors::ReplicaNotAvailable,
            Errors::KafkaStorageError,
            Errors::OffsetNotAvailable,
            Errors::LeaderNotAvailable,
            Errors::FencedLeaderEpoch,
            Errors::UnknownLeaderEpoch,
        ];
        const FETCH_TIMESTAMP: i64 = 10;

        for &error in &retriable {
            let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
            // Two nodes → tp0 (partition 0) → node 0, tp1 (partition 1) → node 1.
            bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 2, 2);
            // Seed the backoff counter so the retriable `request_update(false)`
            // (which must NOT reset it) is distinguishable from `(true)`.
            mgr.shared.metadata.metadata_arc().set_equivalent_response_count_for_test(3);
            let tp0 = TopicPartition::new("t1".to_string(), 0);
            let tp1 = TopicPartition::new("t1".to_string(), 1);
            let mut timestamps = HashMap::new();
            timestamps.insert(tp0.clone(), FETCH_TIMESTAMP);
            timestamps.insert(tp1.clone(), FETCH_TIMESTAMP);

            let rx = mgr.fetch_offsets(timestamps, true);
            assert_eq!(mgr.requests_to_send_count(), 2, "{error:?}: two leaders → two requests");

            // First responses: tp0 succeeds (offset 4), tp1 retriable.
            let mut per_partition: HashMap<i32, (Errors, i64, i64, i32)> = HashMap::new();
            per_partition.insert(0, (Errors::None, FETCH_TIMESTAMP, 4, ListOffsetsResponse::UNKNOWN_EPOCH));
            per_partition.insert(1, (error, FETCH_TIMESTAMP, -1, ListOffsetsResponse::UNKNOWN_EPOCH));
            let drained = complete_all_unsent_with_per_partition_response(&mut mgr, "t1", &per_partition, 0).await;
            assert_eq!(drained, 2, "{error:?}: both per-node requests completed");

            for _ in 0..16 {
                tokio::task::yield_now().await;
                let _ = RequestManager::poll(&mut mgr, 0);
                if mgr.requests_to_retry_count() == 1 {
                    break;
                }
            }
            assert_eq!(mgr.requests_to_retry_count(), 1, "{error:?}: tp1 re-parked");
            assert!(
                mgr.shared.metadata.metadata_arc().need_full_update_for_test(),
                "{error:?}: retriable error must trigger metadata update"
            );
            // Java: `requestUpdate(false)` on the retriable branch — `false`
            // pinned by the backoff counter NOT being reset.
            assert_eq!(
                mgr.shared.metadata.metadata_arc().equivalent_response_count_for_test(),
                3,
                "{error:?}: requestUpdate(false) must NOT reset the backoff counter"
            );

            // Metadata update → replay tp1's request against the (now
            // up-to-date) leader.
            bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 2, 2);
            assert_eq!(mgr.requests_to_send_count(), 1, "{error:?}: replay for tp1");

            let response = build_list_offsets_response(
                "t1",
                vec![(1, Errors::None, FETCH_TIMESTAMP, 5, ListOffsetsResponse::UNKNOWN_EPOCH)],
            );
            assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

            let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
            assert_eq!(
                result.get(&tp0).expect("tp0").as_ref().expect("non-null").offset(),
                4,
                "{error:?}"
            );
            assert_eq!(
                result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(),
                5,
                "{error:?}"
            );
        }
    }

    /// Java parity: `OffsetFetcherTest.testBeginningOffsetsMultipleTopicPartitions`.
    /// Three partitions, `EARLIEST_TIMESTAMP` on the wire, distinct
    /// offsets 2 / 4 / 6.
    #[tokio::test(flavor = "current_thread")]
    async fn beginning_offsets_multiple_partitions() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
        let tp0 = TopicPartition::new("t1".to_string(), 0);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp0.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1, "three partitions one leader → one request");

        // The request must carry EARLIEST_TIMESTAMP for each partition.
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let mut unsent = poll_result.unsent_requests.into_iter().next().expect("one request");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let crate::common::requests::AbstractRequest::ListOffsets(req) = built else {
            panic!("expected ListOffsetsRequest");
        };
        for topic in req.topics() {
            for p in &topic.partitions {
                assert_eq!(
                    p.timestamp,
                    ListOffsetsRequest::EARLIEST_TIMESTAMP,
                    "beginning_offsets sends ListOffsetsRequest::EARLIEST_TIMESTAMP"
                );
            }
        }

        let response = build_list_offsets_response(
            "t1",
            vec![
                (
                    0,
                    Errors::None,
                    ListOffsetsRequest::EARLIEST_TIMESTAMP,
                    2,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
                (
                    1,
                    Errors::None,
                    ListOffsetsRequest::EARLIEST_TIMESTAMP,
                    4,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
                (
                    2,
                    Errors::None,
                    ListOffsetsRequest::EARLIEST_TIMESTAMP,
                    6,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
            ],
        );
        unsent.handler().on_complete(build_list_offsets_client_response(response));

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(result.get(&tp0).expect("tp0").as_ref().expect("non-null").offset(), 2);
        assert_eq!(result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(), 4);
        assert_eq!(result.get(&tp2).expect("tp2").as_ref().expect("non-null").offset(), 6);
    }

    /// Java parity: `OffsetFetcherTest.testEndOffsetsMultipleTopicPartitions`.
    /// Three partitions, `LATEST_TIMESTAMP` on the wire, distinct offsets
    /// 5 / 7 / 9.
    #[tokio::test(flavor = "current_thread")]
    async fn end_offsets_multiple_partitions() {
        use crate::common::requests::ListOffsetsRequest;
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 1);
        let tp0 = TopicPartition::new("t1".to_string(), 0);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp0.clone(), ListOffsetsRequest::LATEST_TIMESTAMP);
        timestamps.insert(tp1.clone(), ListOffsetsRequest::LATEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::LATEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        assert_eq!(mgr.requests_to_send_count(), 1);

        let poll_result = RequestManager::poll(&mut mgr, 0);
        let mut unsent = poll_result.unsent_requests.into_iter().next().expect("one request");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let crate::common::requests::AbstractRequest::ListOffsets(req) = built else {
            panic!("expected ListOffsetsRequest");
        };
        for topic in req.topics() {
            for p in &topic.partitions {
                assert_eq!(
                    p.timestamp,
                    ListOffsetsRequest::LATEST_TIMESTAMP,
                    "end_offsets sends ListOffsetsRequest::LATEST_TIMESTAMP"
                );
            }
        }

        let response = build_list_offsets_response(
            "t1",
            vec![
                (
                    0,
                    Errors::None,
                    ListOffsetsRequest::LATEST_TIMESTAMP,
                    5,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
                (
                    1,
                    Errors::None,
                    ListOffsetsRequest::LATEST_TIMESTAMP,
                    7,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
                (
                    2,
                    Errors::None,
                    ListOffsetsRequest::LATEST_TIMESTAMP,
                    9,
                    ListOffsetsResponse::UNKNOWN_EPOCH,
                ),
            ],
        );
        unsent.handler().on_complete(build_list_offsets_client_response(response));

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(result.get(&tp0).expect("tp0").as_ref().expect("non-null").offset(), 5);
        assert_eq!(result.get(&tp1).expect("tp1").as_ref().expect("non-null").offset(), 7);
        assert_eq!(result.get(&tp2).expect("tp2").as_ref().expect("non-null").offset(), 9);
    }

    /// The built `ListOffsets` request carries the manager's configured
    /// isolation level on the wire. Java parity:
    /// `OffsetFetcherTest.testListOffsetSendsReadUncommitted` /
    /// `testListOffsetSendsReadCommitted` (beginning/end offsets path).
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_request_carries_isolation_level_read_uncommitted() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);
        let _rx = mgr.fetch_offsets(timestamps, false);

        let res = RequestManager::poll(&mut mgr, 0);
        let mut unsent = res.unsent_requests.into_iter().next().expect("one unsent");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let crate::common::requests::AbstractRequest::ListOffsets(req) = built else {
            panic!("expected ListOffsetsRequest");
        };
        assert_eq!(
            req.isolation_level().expect("isolation level"),
            IsolationLevel::ReadUncommitted,
            "default manager sends READ_UNCOMMITTED"
        );
    }

    /// READ_COMMITTED variant of the isolation-level-on-wire test.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_request_carries_isolation_level_read_committed() {
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(
            crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST,
        )));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mut mgr = OffsetsRequestManager::new(
            subscription_state,
            metadata.clone(),
            IsolationLevel::ReadCommitted,
            Arc::new(crate::common::utils::SystemTime),
            100,
            30_000,
            60_000,
            Arc::new(ApiVersions::new()),
            None,
            positions_validator,
        );
        bootstrap_metadata_with_topic(&metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);
        let _rx = mgr.fetch_offsets(timestamps, false);

        let res = RequestManager::poll(&mut mgr, 0);
        let mut unsent = res.unsent_requests.into_iter().next().expect("one unsent");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let crate::common::requests::AbstractRequest::ListOffsets(req) = built else {
            panic!("expected ListOffsetsRequest");
        };
        assert_eq!(
            req.isolation_level().expect("isolation level"),
            IsolationLevel::ReadCommitted,
            "READ_COMMITTED manager sends READ_COMMITTED"
        );
    }

    /// Java parity: `testRequestWithUnknownOffsetInResponseReturnsNullOffset`.
    /// Response with `Errors::None` but `UNKNOWN_OFFSET` → result entry
    /// is `None`.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_unknown_offset_in_response_returns_none() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        let response = build_list_offsets_response(
            "t1",
            vec![(
                1,
                Errors::None,
                ListOffsetsResponse::UNKNOWN_TIMESTAMP,
                ListOffsetsResponse::UNKNOWN_OFFSET,
                ListOffsetsResponse::UNKNOWN_EPOCH,
            )],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        // The input partition is present with `None`.
        assert!(result.contains_key(&tp));
        assert!(
            result.get(&tp).expect("entry present").is_none(),
            "expected None for unknown offset"
        );
    }

    /// Java parity: `testRequestNotSupportedErrorReturnsNullOffset`.
    /// `UNSUPPORTED_FOR_MESSAGE_FORMAT` → result entry is `None`
    /// (the partition is silently dropped from `fetched_offsets`).
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_unsupported_for_message_format_returns_none() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        let response = build_list_offsets_response(
            "t1",
            vec![(
                1,
                Errors::UnsupportedForMessageFormat,
                -1,
                -1,
                ListOffsetsResponse::UNKNOWN_EPOCH,
            )],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert!(result.contains_key(&tp));
        assert!(
            result.get(&tp).expect("entry present").is_none(),
            "unsupported format error should result in None"
        );
    }

    /// Java parity: `testRequestFailedResponse_NonRetriableAuthError`.
    /// Response carries `TopicAuthorizationFailed` → outer future
    /// completes exceptionally with the topic-authorization error.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_topic_authorization_failed_surfaces_error() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        let response = build_list_offsets_response(
            "t1",
            vec![(1, Errors::TopicAuthorizationFailed, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let outcome = await_fetch_result(&mut mgr, rx, 0).await;
        let err = outcome.expect_err("expected topic-authorization error");
        // Assert error type & message content per DoD §3. Rust's
        // `Error::TopicAuthorization` (Display: "Topic authorization
        // failed.") corresponds to Java's `TopicAuthorizationException`.
        // Pin both the typed variant and the human-readable message so a
        // future rename of either is caught.
        assert!(
            matches!(err, Error::TopicAuthorization(_)),
            "expected Error::TopicAuthorization, got {:?}",
            err
        );
        // `message()` is the human description; `Display` on `Errors` renders the
        // enum constant, the way Java's `Enum.toString()` does.
        assert!(
            err.error().message().to_lowercase().contains("topic authorization"),
            "expected topic-authorization error message, got {:?}",
            err.error().message()
        );
        // After the error, nothing should remain queued.
        assert_eq!(mgr.requests_to_retry_count(), 0);
    }

    /// Java parity: `testRequestFails_AuthenticationException`. Transport-
    /// level authentication failure surfaces through the response receiver
    /// as `SaslAuthenticationFailed`. The outer future completes
    /// exceptionally; no retry entry is left behind.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_authentication_error_completes_with_error() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);

        // Drain the unsent request and complete with an authentication
        // error (Java: `buildClientResponse(... new AuthenticationException(...))`).
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");
        unsent.handler().on_complete(build_disconnected_client_response());
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        let outcome = await_fetch_result(&mut mgr, rx, 0).await;
        let err = outcome.expect_err("expected authentication error");
        // Java: `assertEquals(AuthenticationException.class, failure.getCause().getClass())`
        // — the exact class, which is now assertable because the response carries
        // the object rather than a reason string that had to be rebuilt as
        // `SaslAuthenticationFailed`.
        assert!(
            matches!(err, Error::Authentication(_)),
            "expected the base AuthenticationException class, got {err:?}"
        );
        assert_eq!(err.message(), "Authentication failed");
        assert_eq!(mgr.requests_to_retry_count(), 0);
    }

    /// Fetch-path behavior referenced by Java's
    /// `OffsetFetcherTest.testGetOffsetsForTimesWhenSomeTopicPartitionLeadersDisconnectException`.
    ///
    /// **Why this is the faithful ORM translation (not the Java test's
    /// observable retry-and-succeed).** The Java `OffsetFetcher` test asserts
    /// that a disconnect on one node is silently retried and the offset is
    /// eventually returned — but that retry-on-disconnect is a property of the
    /// *classic* `OffsetFetcher`'s `ConsumerNetworkClient` layer, which is
    /// out of scope (consumer-threading.md §20). The KIP-848
    /// `OffsetsRequestManager` fetch path does NOT re-park on a transport
    /// disconnect: `handle_fetch_offsets_response` routes a network error to
    /// `fail_request_state`, completing the global result exceptionally for
    /// ALL waiters (Java `OffsetsRequestManager#buildListOffsetsRequests`'s
    /// `globalResult.completeExceptionally(error)`). So the in-scope ORM
    /// behavior is: a per-node disconnect FAILS the whole `fetch_offsets`
    /// future with `NetworkException`, leaving nothing parked for retry. This
    /// is the branch that, prior to this test, was only covered for the reset
    /// path (Phase 31), never the fetch path.
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_disconnect_fails_global_result_without_reparking() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // Two nodes → two requests (tp1 → node 1, tp2 → node 0), so we can
        // disconnect one node while the other could still be outstanding —
        // Java's `DisconnectException` on one leader of a multi-leader fetch.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 2);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        let tp2 = TopicPartition::new("t1".to_string(), 2);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);
        timestamps.insert(tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP);

        let rx = mgr.fetch_offsets(timestamps, false);
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let mut unsent = poll_result.unsent_requests.into_iter();
        let first = unsent.next().expect("first per-node request");

        // Disconnect the FIRST per-node request. The fetch path fails the
        // entire global result immediately (it does NOT wait for the second
        // node, and does NOT re-park).
        first.handler().on_complete(build_network_disconnect_client_response());
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        let outcome = await_fetch_result(&mut mgr, rx, 0).await;
        let err = outcome.expect_err("disconnect must fail the global fetch_offsets future");
        // Assert error type AND message content (DoD §3). The disconnect
        // maps to `NetworkException` in `FutureCompletionHandler::on_complete`.
        assert_eq!(
            err.error(),
            crate::common::protocol::Errors::NetworkError,
            "per-node disconnect must surface as a network error"
        );
        // The description, not the enum constant `Display` renders.
        let msg = err.error().message();
        assert!(
            msg.contains("disconnect") || msg.contains("network") || msg.contains("Network"),
            "expected a network/disconnect-related message, got {msg}"
        );

        // Java `OffsetsRequestManager` fail path: NOTHING is parked for retry
        // on a disconnect (unlike a retriable ListOffsets error code).
        assert_eq!(
            mgr.requests_to_retry_count(),
            0,
            "fetch path must NOT re-park on a disconnect — it fails the global result"
        );
    }

    /// Java parity: `testRemoteListOffsetsRequestTimeoutMs`. The built
    /// `ListOffsets` request carries the configured `requestTimeoutMs`
    /// on the wire (Java reads it back from
    /// `unsentRequest.requestBuilder().build().timeoutMs()`).
    #[tokio::test(flavor = "current_thread")]
    async fn fetch_offsets_uses_configured_request_timeout_ms() {
        // Build a manager with custom `request_timeout_ms` so the test
        // can assert the value flows through to the wire request.
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(
            crate::consumer::internals::AutoOffsetResetStrategy::EARLIEST,
        )));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        const TEST_REQUEST_TIMEOUT_MS: i64 = 100;
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mut mgr = OffsetsRequestManager::new(
            subscription_state,
            metadata.clone(),
            IsolationLevel::ReadUncommitted,
            Arc::new(crate::common::utils::SystemTime),
            500, // retry_backoff
            TEST_REQUEST_TIMEOUT_MS,
            500, // default_api_timeout
            Arc::new(ApiVersions::new()),
            None,
            positions_validator,
        );
        bootstrap_metadata_with_topic(&metadata, "t1", 2);

        let tp = TopicPartition::new("t1".to_string(), 1);
        let mut timestamps = HashMap::new();
        timestamps.insert(tp, ListOffsetsRequest::EARLIEST_TIMESTAMP);
        let _rx = mgr.fetch_offsets(timestamps, false);

        let res = RequestManager::poll(&mut mgr, 0);
        let mut unsent = res.unsent_requests.into_iter().next().expect("one unsent");
        assert_eq!(
            *unsent.request_builder().expect("builder present").api_key(),
            ApiKeys::LIST_OFFSETS
        );
        // Java's `unsentRequest.requestBuilder().build()` returns an
        // `AbstractRequest` that is downcast to `ListOffsetsRequest`. The
        // Rust equivalent is `builder.build()` → `AbstractRequest::ListOffsets`.
        let built = unsent.request_builder_mut().expect("builder present").build().expect("build");
        let request = match built {
            crate::common::requests::AbstractRequest::ListOffsets(r) => r,
            other => panic!("expected ListOffsetsRequest, got {other:?}"),
        };
        assert_eq!(request.timeout_ms(), TEST_REQUEST_TIMEOUT_MS as i32);
    }

    // =================================================================
    //   Phase 31: reset-positions / validate-positions / LogTruncation
    //   response-path tests.
    //
    //   Translated from `OffsetsRequestManagerTest` (reset/validate group)
    //   and `OffsetFetcherTest` (KIP-848 reset/validate logic, now living
    //   in `OffsetsRequestManager`). See
    //   `design/history/Milestone-8/Phase-31-test-parity-reset-validate/PLAN.md`
    //   for the full Java→Rust mapping and documented skips.
    // =================================================================

    use crate::OffsetForLeaderEpochResponseData;
    use crate::consumer::internals::AutoOffsetResetStrategy;
    use crate::offset_for_leader_epoch_response_data::{EpochEndOffset, OffsetForLeaderTopicResult};

    /// Bootstrap `metadata` with a single topic / one-partition-per-index
    /// layout, assigning the given `leader_epoch` to every partition via the
    /// epoch supplier. Mirrors Java's
    /// `RequestTestUtils.metadataUpdateWithIds(..., tp -> epoch, ...)` used
    /// by the validate/reset tests that care about leader-epoch progression.
    fn bootstrap_metadata_with_epoch(metadata: &ConsumerMetadata, topic: &str, num_partitions: i32, leader_epoch: i32) {
        metadata.add_transient_topics(HashSet::from([topic.to_string()]));
        let mut counts = HashMap::new();
        counts.insert(topic.to_string(), num_partitions);
        let response = RequestTestUtils::metadata_update_with_cluster_id(
            "kafka-cluster",
            1,
            &HashMap::new(),
            &counts,
            &|_tp: &TopicPartition| Some(leader_epoch),
        );
        metadata.metadata_arc().update_with_current_request_version(&response, false, 0);
    }

    /// Build a single-topic `OffsetForLeaderEpochResponse` from a map of
    /// `partition -> (error, leader_epoch, end_offset)`. Mirrors Java's
    /// `buildOffsetsForLeaderEpochResponse` /
    /// `buildOffsetsForLeaderEpochResponseWithErrors` helpers.
    ///
    /// Only added because the Phase-31 validate tests call it (clippy runs
    /// with `-D warnings`).
    fn build_offsets_for_leader_epoch_response(
        topic: &str,
        partitions: Vec<(i32, Errors, i32, i64)>,
    ) -> OffsetsForLeaderEpochResponse {
        let mut topic_result = OffsetForLeaderTopicResult::new();
        topic_result.set_topic(topic.to_string());
        let mut parts = Vec::new();
        for (partition_index, error, leader_epoch, end_offset) in partitions {
            let mut eeo = EpochEndOffset::new();
            eeo.set_partition(partition_index);
            eeo.set_error_code(error.code());
            eeo.set_leader_epoch(leader_epoch);
            eeo.set_end_offset(end_offset);
            parts.push(eeo);
        }
        topic_result.set_partitions(parts);
        let mut data = OffsetForLeaderEpochResponseData::new();
        data.set_topics(vec![topic_result]);
        OffsetsForLeaderEpochResponse::new(data)
    }

    /// Wrap an `OffsetsForLeaderEpochResponse` in a `ClientResponse` so the
    /// test can drive `unsent.handler().on_complete(...)`. Mirrors the
    /// ListOffsets helper `build_list_offsets_client_response`.
    fn build_oitle_client_response(response: OffsetsForLeaderEpochResponse) -> ClientResponse {
        let header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::OFFSET_FOR_LEADER_EPOCH)
                .set_request_version(ApiKeys::OFFSET_FOR_LEADER_EPOCH.latest_version())
                .set_client_id("")
                .set_correlation_id(1)
                .build()
                .unwrap(),
        )
        .expect("header");
        ClientResponse::with_timed_out(
            header,
            None,
            "0",
            0,
            0,
            false,
            false,
            None,
            None,
            Some(ConcreteResponse::OffsetsForLeaderEpoch(response)),
        )
    }

    /// Drive the first pending `OffsetsForLeaderEpoch` request on the
    /// manager to completion with the given response, then yield so the
    /// spawned forwarder enqueues the `PendingCompletion`. Mirrors
    /// `complete_first_unsent_with_response` (the ListOffsets analogue).
    async fn complete_first_oitle_with_response(
        mgr: &mut OffsetsRequestManager,
        response: OffsetsForLeaderEpochResponse,
        now_ms: i64,
    ) -> bool {
        let poll_result = RequestManager::poll(mgr, now_ms);
        let Some(unsent) = poll_result.unsent_requests.into_iter().next() else {
            return false;
        };
        unsent.handler().on_complete(build_oitle_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        true
    }

    /// Assign `tp` to the manager's subscription state and request a reset
    /// with the given strategy (Java: `assignFromUser` +
    /// `subscriptions.requestOffsetReset(tp, strategy)`).
    fn assign_and_request_reset(
        subscription_state: &Arc<Mutex<SubscriptionState>>,
        tp: &TopicPartition,
        strategy: AutoOffsetResetStrategy,
    ) {
        let mut subs = subscription_state.lock().expect("subs");
        subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
        subs.request_offset_reset(tp, strategy).expect("request reset");
    }

    // -----------------------------------------------------------------
    //   reset-positions: missing-leader / success / auth-failure
    //   (OffsetsRequestManagerTest)
    // -----------------------------------------------------------------

    /// Java parity: `testResetPositionsMissingLeader`. A partition needs
    /// reset but its leader is unknown — the manager requests a metadata
    /// update (`metadata.requestUpdate(true)`) and enqueues no request.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_positions_missing_leader() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("t1".to_string(), 1);
        // No metadata bootstrap: leader is unknown.
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        let before = mgr.shared.metadata.metadata_arc().update_requested();
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 0, "no request when leader unknown");
        assert!(
            !before && mgr.shared.metadata.metadata_arc().update_requested(),
            "missing leader must trigger metadata.requestUpdate(true)"
        );
    }

    /// Java parity: `testResetPositionsSuccess_NoLeaderEpochInResponse` and
    /// `testUpdateFetchPositionResetToEarliestOffset` /
    /// `testListOffsetNoUpdateMissingEpoch`. Reset to EARLIEST with a
    /// response that carries no leader epoch (`UNKNOWN_EPOCH`) — the
    /// position is set, reset is no longer needed, the partition becomes
    /// fetchable, and `updateLastSeenEpochIfNewer` is NOT called (the
    /// metadata last-seen epoch stays absent).
    #[tokio::test(flavor = "current_thread")]
    async fn reset_positions_success_no_leader_epoch_in_response() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1, "one ListOffsets request expected");

        // Response with offset 5 and no leader epoch.
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        // Drain the completion.
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"), "reset no longer needed");
        assert!(subs.has_valid_position(&tp), "position must be valid after reset");
        assert!(subs.is_fetchable(&tp), "partition must be fetchable after reset");
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 5);
        drop(subs);

        // No leader epoch in the response ⇒ metadata last-seen epoch absent.
        assert_eq!(
            mgr.shared.metadata.metadata_arc().last_seen_leader_epoch(&tp),
            None,
            "updateLastSeenEpochIfNewer must NOT have been called",
        );
    }

    /// Java parity: `testResetPositionsSuccess_LeaderEpochInResponse` and
    /// `testListOffsetUpdateEpoch`. Reset response carries a higher leader
    /// epoch — `updateLastSeenEpochIfNewer(tp, epoch)` is called, bumping
    /// the metadata last-seen epoch.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_positions_success_leader_epoch_in_response() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        // Bootstrap with leader epoch 1 so the response's epoch 5 is newer.
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 1);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);

        // Response with offset 5 and leader epoch 5.
        let response = build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, 5)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"));
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 5);
        drop(subs);

        assert_eq!(
            mgr.shared.metadata.metadata_arc().last_seen_leader_epoch(&tp),
            Some(5),
            "updateLastSeenEpochIfNewer(tp, 5) must have bumped the metadata epoch",
        );
    }

    /// Java parity: `testResetOffsetsAuthorizationFailure`. A reset response
    /// carrying `TOPIC_AUTHORIZATION_FAILED` is cached (non-retriable) and
    /// re-raised on the next `reset_positions_if_needed` call without
    /// issuing any request.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_offsets_authorization_failure() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);

        let before_update_requested = mgr.shared.metadata.metadata_arc().update_requested();
        let response = build_list_offsets_response(
            "t1",
            vec![(1, Errors::TopicAuthorizationFailed, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        // Java error-path side effects (verify(...) in the ORM test):
        //   verify(subscriptionState).requestFailed(any(), anyLong());
        //   verify(metadata).requestUpdate(false);
        // `requestFailed` advances the partition's retry backoff: at the same
        // instant the response was handled (now_ms = 0) the partition is no
        // longer reset-ready, even though it is still awaiting reset.
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(
                subs.is_offset_reset_needed(&tp).expect("assigned"),
                "partition still awaiting reset after auth failure"
            );
            assert!(
                !subs.partitions_needing_reset(0).contains(&tp),
                "requestFailed must have advanced the retry backoff (partition not reset-ready now)"
            );
        }
        // `metadata.requestUpdate(false)` requests a full metadata update.
        assert!(
            !before_update_requested && mgr.shared.metadata.metadata_arc().update_requested(),
            "auth-failure reset path must request a metadata update (requestUpdate(false))"
        );

        // Following resetPositions should re-raise the cached exception
        // and issue no request.
        let err = mgr.reset_positions_if_needed(0).expect_err("cached auth error re-raised");
        assert_eq!(mgr.requests_to_send_count(), 0, "no request issued on cached-error path");
        // The cached error is the topic-authorization failure (DoD §3:
        // assert message content, not just is_err()).
        assert!(
            matches!(err, Error::TopicAuthorization(_)),
            "expected TopicAuthorization, got {err:?}",
        );
        assert_eq!(err.error(), Errors::TopicAuthorizationFailed);
    }

    // -----------------------------------------------------------------
    //   validate-positions: success / missing-leader / auth-failure
    //   (OffsetsRequestManagerTest)
    // -----------------------------------------------------------------

    /// Seek `tp` (assigned, leader = node 0 from the metadata bootstrap)
    /// into AWAITING_VALIDATION at the given offset/epoch, and install a
    /// modern `NodeApiVersions` for node 0 so the OffsetsForLeaderEpoch
    /// request is buildable. Mirrors the Java validate-test fixture
    /// (`seekUnvalidated` + `apiVersions.update(node, NodeApiVersions.create())`).
    fn seek_unvalidated_and_install_api_versions(
        mgr: &OffsetsRequestManager,
        subscription_state: &Arc<Mutex<SubscriptionState>>,
        tp: &TopicPartition,
        offset: i64,
        epoch: i32,
    ) {
        let leader = crate::common::Node::new(0, "localhost".to_string(), 1969);
        let leader_and_epoch = LeaderAndEpoch::new(Some(leader.clone()), Some(epoch));
        let position = FetchPosition::with_leader(offset, Some(epoch), leader_and_epoch);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.seek_unvalidated(tp, position).expect("seek_unvalidated");
        }
        mgr.api_versions.update(leader.id_string(), crate::NodeApiVersions::create());
    }

    /// Java parity: `testValidatePositionsSuccess`. A partition awaiting
    /// validation produces one OffsetsForLeaderEpoch request; a successful
    /// response (end offset ≥ position, defined epoch) completes the
    /// validation — the partition is no longer awaiting validation and its
    /// position becomes valid/fetchable.
    #[tokio::test(flavor = "current_thread")]
    async fn validate_positions_success() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 3);
        let tp = TopicPartition::new("t1".to_string(), 1);
        seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 5, 3);

        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1, "one OffsetsForLeaderEpoch request expected");
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(
                subs.awaiting_validation(&tp).expect("assigned"),
                "awaiting validation before response"
            );
        }

        // Validate response with a non-divergent end offset (100 > 5) and a
        // defined leader epoch (3).
        let response = build_offsets_for_leader_epoch_response("t1", vec![(1, Errors::None, 3, 100)]);
        assert!(complete_first_oitle_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(
            !subs.awaiting_validation(&tp).expect("assigned"),
            "maybe_complete_validation must clear the AWAITING_VALIDATION state"
        );
        assert!(
            subs.has_valid_position(&tp),
            "position must be valid after successful validation"
        );
        assert!(subs.is_fetchable(&tp), "partition must be fetchable after validation");
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 5);
    }

    /// Java parity: `testValidatePositionsMissingLeader`. The partition
    /// awaiting validation has a no-node leader — the manager requests a
    /// metadata update (`metadata.requestUpdate(true)`) and enqueues no
    /// request.
    #[tokio::test(flavor = "current_thread")]
    async fn validate_positions_missing_leader() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let tp = TopicPartition::new("t1".to_string(), 1);
        // Seek with a NO-NODE leader (Node::no_node) but a defined epoch,
        // mirroring Java's `new LeaderAndEpoch(Optional.of(Node.noNode()),
        // Optional.of(5))`.
        let no_node = crate::common::Node::no_node().clone();
        let leader_and_epoch = LeaderAndEpoch::new(Some(no_node.clone()), Some(5));
        let position = FetchPosition::with_leader(5, Some(10), leader_and_epoch);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.seek_unvalidated(&tp, position).expect("seek_unvalidated");
        }
        // Install api versions for the no-node id so the only reason the
        // request is not built is the missing (no-node) leader.
        mgr.api_versions.update(no_node.id_string(), crate::NodeApiVersions::create());

        let before = mgr.shared.metadata.metadata_arc().update_requested();
        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 0, "no request when leader is no-node");
        assert!(
            !before && mgr.shared.metadata.metadata_arc().update_requested(),
            "no-node leader must trigger metadata.requestUpdate(true)"
        );
    }

    /// Java parity: `testValidatePositionsFailureWithUnrecoverableAuthException`.
    /// A validate response carrying `TOPIC_AUTHORIZATION_FAILED` is cached
    /// (non-retriable) and re-raised on the next `validate_positions_if_needed`
    /// call without issuing any request.
    #[tokio::test(flavor = "current_thread")]
    async fn validate_positions_failure_with_unrecoverable_auth_error() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 5);
        let tp = TopicPartition::new("t1".to_string(), 1);
        seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 5, 5);

        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);

        let response = build_offsets_for_leader_epoch_response("t1", vec![(1, Errors::TopicAuthorizationFailed, 0, 0)]);
        assert!(complete_first_oitle_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        // Following validatePositions should re-raise the cached exception.
        let err = mgr.validate_positions_if_needed(0).expect_err("cached auth error re-raised");
        assert_eq!(mgr.requests_to_send_count(), 0, "no request issued on cached-error path");
        assert!(
            matches!(err, Error::TopicAuthorization(_)),
            "expected TopicAuthorization, got {err:?}",
        );
        assert_eq!(err.error(), Errors::TopicAuthorizationFailed);
    }

    // -----------------------------------------------------------------
    //   OffsetValidation → LogTruncation end-to-end re-raise
    //   (OffsetFetcherTest.testOffsetValidationTriggerLogTruncation...)
    // -----------------------------------------------------------------

    /// Build a manager whose subscription state uses the NONE reset policy,
    /// so a validate truncation surfaces as a LogTruncation instead of a
    /// reset. Mirrors Java's `buildFetcher(AutoOffsetResetStrategy.NONE)`.
    fn new_manager_none_reset() -> (OffsetsRequestManager, Arc<Mutex<SubscriptionState>>) {
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::NONE)));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mgr = OffsetsRequestManager::new(
            subscription_state.clone(),
            metadata,
            IsolationLevel::ReadUncommitted,
            Arc::new(crate::common::utils::SystemTime),
            500,
            30_000,
            60_000,
            Arc::new(ApiVersions::new()),
            None,
            positions_validator,
        );
        (mgr, subscription_state)
    }

    /// Java parity:
    /// `testOffsetValidationTriggerLogTruncationForBadOffsetWithUndefinedResetPolicy`
    /// (end-to-end re-raise half). With the NONE reset policy, a validate
    /// response carrying a bad end offset (1 < position 5) caches a
    /// LogTruncation; the next `validate_positions_if_needed` re-raises it.
    /// The structured payload is asserted at the OFU level
    /// (`validation_bad_offset_with_undefined_reset_policy_log_truncation`);
    /// here we assert the end-to-end re-raise carries the truncation message
    /// (DoD §3).
    #[tokio::test(flavor = "current_thread")]
    async fn validation_bad_offset_triggers_log_truncation_reraise() {
        let (mut mgr, subscription_state) = new_manager_none_reset();
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 1);
        let tp = TopicPartition::new("t1".to_string(), 1);
        seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 5, 1);

        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);

        // Bad end offset (1) with defined leader epoch (1) → truncation.
        let response = build_offsets_for_leader_epoch_response("t1", vec![(1, Errors::None, 1, 1)]);
        assert!(complete_first_oitle_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        // The partition stays awaiting validation; the error is cached.
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(
                subs.awaiting_validation(&tp).expect("assigned"),
                "partition must stay AWAITING_VALIDATION on truncation"
            );
        }

        // Next validate call re-raises the LogTruncation. The conversion
        // flattens to Error::LocalIllegalState carrying the truncation
        // Display string (the structured payload is verified at OFU level).
        let err = mgr.validate_positions_if_needed(0).expect_err("LogTruncation re-raised");
        assert_eq!(mgr.requests_to_send_count(), 0, "no request on cached-error path");
        assert!(
            err.message().contains("Truncated partitions detected with divergent offsets"),
            "re-raised error must carry the LogTruncation message, got: {}",
            err.message(),
        );
    }

    // -----------------------------------------------------------------
    //   reset behavioral family (OffsetFetcherTest — KIP-848 logic now
    //   in OffsetsRequestManager). assign + requestOffsetReset →
    //   resetPositionsIfNeeded → response → SubscriptionState asserts.
    // -----------------------------------------------------------------

    /// Drive a reset for `tp` with `strategy` against a single-partition
    /// metadata bootstrap, complete the ListOffsets request with `response`,
    /// drain, and return the manager + subscription state for assertions.
    async fn drive_reset(
        strategy: AutoOffsetResetStrategy,
        response: ListOffsetsResponse,
    ) -> (OffsetsRequestManager, Arc<Mutex<SubscriptionState>>, TopicPartition) {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, strategy);
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);
        (mgr, subscription_state, tp)
    }

    /// Assert the canonical "reset succeeded to offset 5" post-state.
    fn assert_reset_to_5(subscription_state: &Arc<Mutex<SubscriptionState>>, tp: &TopicPartition) {
        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(tp).expect("assigned"), "reset no longer needed");
        assert!(subs.is_fetchable(tp), "fetchable after reset");
        assert!(subs.has_valid_position(tp), "valid position after reset");
        assert_eq!(subs.position(tp).expect("lookup").expect("present").offset, 5);
    }

    /// Java parity: `testUpdateFetchPositionResetToEarliestOffset`.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_to_earliest_offset() {
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        let (mgr, subscription_state, tp) = drive_reset(AutoOffsetResetStrategy::EARLIEST, response).await;
        assert_reset_to_5(&subscription_state, &tp);
        // EARLIEST timestamp on the wire is exercised by
        // reset_list_offset_sends_read_uncommitted; here assert the request
        // was the only one and consumed.
        assert_eq!(mgr.requests_to_send_count(), 0);
    }

    /// Java parity: `testUpdateFetchPositionResetToLatestOffset`.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_to_latest_offset() {
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        let (_mgr, subscription_state, tp) = drive_reset(AutoOffsetResetStrategy::LATEST, response).await;
        assert_reset_to_5(&subscription_state, &tp);
    }

    /// Java parity: `testUpdateFetchPositionResetToDefaultOffset`
    /// (`requestOffsetReset(tp)` with no explicit strategy → the
    /// subscription's default, EARLIEST here).
    #[tokio::test(flavor = "current_thread")]
    async fn reset_to_default_offset() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            // Default reset (Java: subscriptions.requestOffsetReset(tp0)).
            subs.request_offset_reset_default(&tp).expect("reset default");
        }
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);
        assert_reset_to_5(&subscription_state, &tp);
    }

    /// Java parity: `testUpdateFetchPositionResetToDurationOffset`. A
    /// by-timestamp (duration) reset strategy resolves to a positive wire
    /// timestamp; the response resets the position the same way.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_to_duration_offset() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        // A by-duration strategy (Java's mocked durationStrategy) resolves
        // to a concrete epoch-millis timestamp (Some), so it produces a
        // request — unlike EARLIEST/LATEST which use sentinel timestamps.
        let duration_strategy = AutoOffsetResetStrategy::from_string("by_duration:PT1H").expect("duration strategy");
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.request_offset_reset(&tp, duration_strategy.clone()).expect("reset");
        }
        // Sanity: the strategy yields a concrete (Some) timestamp.
        assert!(duration_strategy.timestamp().is_some());
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);
        assert_reset_to_5(&subscription_state, &tp);
    }

    /// Java parity: `testListOffsetSendsReadUncommitted` /
    /// `testListOffsetSendsReadCommitted`. The isolation level configured on
    /// the manager flows through to the ListOffsets request built for a
    /// reset, and the request timeout matches `request_timeout_ms`.
    async fn reset_list_offset_sends_isolation_level(isolation_level: IsolationLevel) {
        let config = ConsumerConfig::new(&std::collections::HashMap::from([
            ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
            ("group.id".to_string(), "g".to_string()),
        ]))
        .expect("config");
        let subscription_state = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::EARLIEST)));
        let metadata = Arc::new(ConsumerMetadata::with_config(
            &config,
            subscription_state.clone(),
            ClusterResourceListeners::new(),
        ));
        const TEST_REQUEST_TIMEOUT_MS: i64 = 100;
        let positions_validator = test_positions_validator(&subscription_state, &metadata);
        let mut mgr = OffsetsRequestManager::new(
            subscription_state.clone(),
            metadata.clone(),
            isolation_level,
            Arc::new(crate::common::utils::SystemTime),
            500,
            TEST_REQUEST_TIMEOUT_MS,
            60_000,
            Arc::new(ApiVersions::new()),
            None,
            positions_validator,
        );
        bootstrap_metadata_with_topic(&metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let res = RequestManager::poll(&mut mgr, 0);
        let mut unsent = res.unsent_requests.into_iter().next().expect("one unsent");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let request = match built {
            crate::common::requests::AbstractRequest::ListOffsets(r) => r,
            other => panic!("expected ListOffsetsRequest, got {other:?}"),
        };
        // Java: assertEquals(requestTimeoutMs, request.timeoutMs()).
        assert_eq!(request.timeout_ms(), TEST_REQUEST_TIMEOUT_MS as i32);
        // Java: request.isolationLevel() == isolationLevel.
        assert_eq!(request.isolation_level().expect("isolation level"), isolation_level);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reset_list_offset_sends_read_uncommitted() {
        reset_list_offset_sends_isolation_level(IsolationLevel::ReadUncommitted).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reset_list_offset_sends_read_committed() {
        reset_list_offset_sends_isolation_level(IsolationLevel::ReadCommitted).await;
    }

    /// Java parity: `testGetOffsetsIncludesLeaderEpoch`. The ListOffsets
    /// request built for a reset carries `currentLeaderEpoch` taken from the
    /// metadata (99 here), not the `UNKNOWN_EPOCH` sentinel. This is the
    /// behavior the Phase-31 production fix restored.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_request_includes_current_leader_epoch() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        // Metadata with leader epoch 99.
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 99);
        let tp = TopicPartition::new("t1".to_string(), 1);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.request_offset_reset_default(&tp).expect("reset default");
        }
        mgr.reset_positions_if_needed(0).expect("ok");
        let res = RequestManager::poll(&mut mgr, 0);
        let mut unsent = res.unsent_requests.into_iter().next().expect("one unsent");
        let built = unsent.request_builder_mut().expect("builder").build().expect("build");
        let request = match built {
            crate::common::requests::AbstractRequest::ListOffsets(r) => r,
            other => panic!("expected ListOffsetsRequest, got {other:?}"),
        };
        let epoch = request.topics()[0].partitions[0].current_leader_epoch;
        assert_ne!(
            epoch,
            ListOffsetsResponse::UNKNOWN_EPOCH,
            "expected leader epoch set in request"
        );
        assert_eq!(epoch, 99, "expected leader epoch to match metadata epoch");
    }

    /// Java parity: `testGetOffsetsFencedLeaderEpoch`. A reset response with
    /// `FENCED_LEADER_EPOCH` (retriable) leaves the partition still needing
    /// reset, not fetchable, without a valid position, and triggers a
    /// metadata update (Java: `timeToNextUpdate == 0`).
    #[tokio::test(flavor = "current_thread")]
    async fn reset_fenced_leader_epoch_still_needs_reset() {
        let response = build_list_offsets_response(
            "t1",
            vec![(1, Errors::FencedLeaderEpoch, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        let (mgr, subscription_state, tp) = drive_reset(AutoOffsetResetStrategy::LATEST, response).await;
        let subs = subscription_state.lock().expect("subs");
        assert!(
            subs.is_offset_reset_needed(&tp).expect("assigned"),
            "reset still needed after fenced epoch"
        );
        assert!(!subs.is_fetchable(&tp), "not fetchable");
        assert!(!subs.has_valid_position(&tp), "no valid position");
        drop(subs);
        // Java asserts metadata.timeToNextUpdate == 0 (update requested).
        assert!(
            mgr.shared.metadata.metadata_arc().update_requested(),
            "retriable reset error must request a metadata update"
        );
    }

    /// Java parity: `testFetchOffsetErrors`. Retriable errors
    /// (OFFSET_NOT_AVAILABLE, then LEADER_NOT_AVAILABLE) leave the partition
    /// needing reset / not fetchable; the third attempt (NONE) succeeds.
    /// The retry-backoff sleep between attempts is modeled by advancing
    /// `now_ms` past `set_next_allowed_retry`.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_fetch_offset_errors_then_recovers() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        // retry_backoff_ms == 500 (new_manager_with_commit), request_timeout
        // 30_000 → set_next_allowed_retry pushes the partition's allowed
        // retry to now + 30_000 on each send.
        let mut now = 0i64;

        // Attempt 1: OFFSET_NOT_AVAILABLE.
        mgr.reset_positions_if_needed(now).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        let r1 = build_list_offsets_response(
            "t1",
            vec![(1, Errors::OffsetNotAvailable, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, r1, now).await);
        let _ = RequestManager::poll(&mut mgr, now);
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(!subs.has_valid_position(&tp));
            assert!(subs.is_offset_reset_needed(&tp).expect("assigned"));
            assert!(!subs.is_fetchable(&tp));
        }

        // Attempt 2: LEADER_NOT_AVAILABLE (after backoff window passes).
        now += 60_000;
        mgr.reset_positions_if_needed(now).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1, "second attempt issued after backoff");
        let r2 = build_list_offsets_response(
            "t1",
            vec![(1, Errors::LeaderNotAvailable, -1, -1, ListOffsetsResponse::UNKNOWN_EPOCH)],
        );
        assert!(complete_first_unsent_with_response(&mut mgr, r2, now).await);
        let _ = RequestManager::poll(&mut mgr, now);
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(!subs.has_valid_position(&tp));
            assert!(subs.is_offset_reset_needed(&tp).expect("assigned"));
        }

        // Attempt 3: success.
        now += 60_000;
        mgr.reset_positions_if_needed(now).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        let r3 = build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, r3, now).await);
        let _ = RequestManager::poll(&mut mgr, now);
        let subs = subscription_state.lock().expect("subs");
        assert!(subs.has_valid_position(&tp));
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"));
        assert!(subs.is_fetchable(&tp));
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 5);
    }

    /// Java parity: `testUpdateFetchPositionDisconnect`. A disconnected
    /// reset response (`build_disconnected_client_response`) re-parks the
    /// partition (no valid position); a later attempt after backoff
    /// succeeds.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_disconnect_reparks_and_retries() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        let mut now = 0i64;
        mgr.reset_positions_if_needed(now).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, now);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");
        // Plain disconnect (disconnected=true, no authentication exception)
        // ⇒ retriable NetworkException (Java's DisconnectException). The
        // shared `build_disconnected_client_response` helper carries an auth
        // exception, which would map to a non-retriable
        // SaslAuthenticationFailed; build a clean disconnect inline instead.
        let disconnect_header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::LIST_OFFSETS)
                .set_request_version(ApiKeys::LIST_OFFSETS.latest_version())
                .set_client_id("")
                .set_correlation_id(1)
                .build()
                .unwrap(),
        )
        .expect("header");
        let disconnect_response = ClientResponse::with_timed_out(
            disconnect_header,
            None,
            "0",
            0,
            0,
            true, // disconnected
            false,
            None,
            None, // no authentication error
            None,
        );
        unsent.handler().on_complete(disconnect_response);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, now);
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(!subs.has_valid_position(&tp), "disconnect leaves no valid position");
        }

        // After the backoff window, the next attempt succeeds.
        now += 60_000;
        mgr.reset_positions_if_needed(now).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1, "retry issued after backoff");
        let r = build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, r, now).await);
        let _ = RequestManager::poll(&mut mgr, now);
        assert_reset_to_5(&subscription_state, &tp);
    }

    /// Java parity: `testUpdateFetchPositionOfPausedPartitionsRequiringOffsetReset`.
    /// A reset completes for a paused partition: it gets a valid position
    /// and no longer needs reset, but is NOT fetchable because it is paused.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_on_paused_partition_completes_but_not_fetchable() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.pause(&tp).expect("pause");
            subs.request_offset_reset(&tp, AutoOffsetResetStrategy::LATEST).expect("reset");
        }
        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(mgr.requests_to_send_count(), 1);
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 10, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"), "reset satisfied");
        assert!(!subs.is_fetchable(&tp), "paused partition is not fetchable");
        assert!(subs.has_valid_position(&tp), "paused partition still has a valid position");
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 10);
    }

    /// Java parity: `testSeekWithInFlightReset`. A user `seek` arrives while
    /// a reset response is in flight; the response is discarded
    /// (`maybe_seek_unvalidated` skips because the partition is no longer
    /// AWAITING_RESET) and the seeked position (237) wins.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_seek_with_in_flight_reset_discards_stale_response() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");

        // User seek arrives while the reset is in flight.
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.seek(&tp, 237).expect("seek");
        }

        // The reset response returns and is discarded.
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        unsent.handler().on_complete(build_list_offsets_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert_eq!(
            subs.position(&tp).expect("lookup").expect("present").offset,
            237,
            "seeked position must win; stale reset response discarded"
        );
    }

    /// Java parity: `testIdempotentResetWithInFlightReset`. A second reset
    /// request for the SAME strategy arrives while the first is in flight;
    /// the response applies (the requested strategy still matches), and the
    /// position is reset to 5.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_idempotent_with_in_flight_reset_applies() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");

        // Idempotent re-request: SAME strategy.
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.request_offset_reset(&tp, AutoOffsetResetStrategy::LATEST).expect("reset");
        }

        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        unsent.handler().on_complete(build_list_offsets_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"), "idempotent reset applies");
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 5);
    }

    /// Java parity: `OffsetFetcherTest.testChangeResetWithInFlightReset`. A
    /// reset to a DIFFERENT strategy arrives while the first reset response
    /// is in flight. When the original (LATEST) response returns it is
    /// discarded by the third `maybe_seek_unvalidated` guard
    /// (`subscription_state.rs:978-983` — requested strategy mismatches the
    /// current `reset_strategy`). The new EARLIEST strategy survives: the
    /// partition is still awaiting reset, no position is applied, and
    /// `reset_strategy` is EARLIEST.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_change_strategy_with_in_flight_reset_discards_stale_response() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        // Initial reset request is LATEST.
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::LATEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(!subs.has_valid_position(&tp), "no valid position while reset in flight");
        }

        // Before the in-flight (LATEST) response is handled, the user
        // re-requests a reset to a DIFFERENT strategy (EARLIEST).
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.request_offset_reset(&tp, AutoOffsetResetStrategy::EARLIEST)
                .expect("reset");
        }

        // The original (LATEST) response returns and must be discarded
        // because the requested strategy no longer matches.
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        unsent.handler().on_complete(build_list_offsets_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(
            subs.is_offset_reset_needed(&tp).expect("assigned"),
            "reset still needed after discarding the stale LATEST response"
        );
        assert_eq!(
            subs.reset_strategy(&tp).expect("assigned"),
            Some(AutoOffsetResetStrategy::EARLIEST),
            "the newly-requested EARLIEST strategy must survive the discard",
        );
        assert!(
            subs.position(&tp).expect("lookup").is_none(),
            "no position applied from the discarded LATEST response"
        );
    }

    /// Java parity: `OffsetFetcherTest.testEarlierOffsetResetArrivesLate`. A
    /// two-phase sequence: (1) an in-flight EARLIEST reset response is
    /// discarded because a LATEST reset was requested before the response
    /// was handled (the strategy-mismatch guard,
    /// `subscription_state.rs:978-983`); the partition is still awaiting
    /// reset under the LATEST strategy. (2) A second reset issued under the
    /// new LATEST strategy succeeds, applying `position == 10`.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_earlier_offset_reset_arrives_late() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        // Initial reset request is EARLIEST.
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");

        // Before the EARLIEST response is handled, request a reset to LATEST.
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.request_offset_reset(&tp, AutoOffsetResetStrategy::LATEST).expect("reset");
        }

        // The stale EARLIEST response (offset 0) returns and is ignored.
        let earlier =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 0, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        unsent.handler().on_complete(build_list_offsets_client_response(earlier));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        {
            let subs = subscription_state.lock().expect("subs");
            assert!(
                subs.is_offset_reset_needed(&tp).expect("assigned"),
                "stale EARLIEST result ignored; reset still needed"
            );
            assert_eq!(
                subs.reset_strategy(&tp).expect("assigned"),
                Some(AutoOffsetResetStrategy::LATEST),
                "reset strategy is now LATEST",
            );
        }

        // Phase 2: issue a second reset under the LATEST strategy.
        // `request_offset_reset` cleared the retry backoff, so the partition
        // needs reset again immediately.
        mgr.reset_positions_if_needed(0).expect("ok");
        let later =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 10, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, later, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(
            !subs.is_offset_reset_needed(&tp).expect("assigned"),
            "LATEST reset applies on the second pass"
        );
        assert_eq!(subs.position(&tp).expect("lookup").expect("present").offset, 10);
    }

    /// Java parity: `OffsetFetcherTest.testAssignmentChangeWithInFlightReset`.
    /// The consumer is reassigned to a different partition while a reset
    /// response for the original partition is in flight. When the original
    /// response returns it is discarded by the first `maybe_seek_unvalidated`
    /// guard (`subscription_state.rs:965-971` — the partition is no longer
    /// assigned). Observable in Rust: `tp0` is not assigned, `tp1` is, and
    /// no position is applied.
    #[tokio::test(flavor = "current_thread")]
    async fn reset_assignment_change_with_in_flight_reset_discards_stale_response() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp0 = TopicPartition::new("t1".to_string(), 0);
        let tp1 = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp0, AutoOffsetResetStrategy::LATEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(!subs.has_valid_position(&tp0), "no valid position while reset in flight");
        }

        // Assignment change: reassign to tp1, dropping tp0.
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp1.clone()])).expect("assign");
        }

        // The in-flight tp0 response returns and is discarded (tp0 is no
        // longer assigned).
        let response =
            build_list_offsets_response("t1", vec![(0, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        unsent.handler().on_complete(build_list_offsets_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_assigned(&tp0), "tp0 no longer assigned after reassignment");
        assert!(subs.is_assigned(&tp1), "tp1 is now assigned");
        assert!(
            subs.position(&tp1).expect("lookup").is_none(),
            "no position applied to tp1 from the discarded tp0 response"
        );
    }

    // -----------------------------------------------------------------
    //   validate skip / stale-response (OffsetFetcherTest)
    // -----------------------------------------------------------------

    /// Java parity: `testOffsetValidationSkippedForOldBroker`. A broker that
    /// only supports OffsetForLeaderEpoch v0-v2 (pre-2.3) cannot be used for
    /// offset validation; the manager completes validation immediately
    /// (without sending a request), so the partition leaves
    /// AWAITING_VALIDATION and no request is enqueued.
    #[tokio::test(flavor = "current_thread")]
    async fn validation_skipped_for_old_broker() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 1);
        let tp = TopicPartition::new("t1".to_string(), 1);

        // Seek into AWAITING_VALIDATION with leader = node 0.
        let leader = crate::common::Node::new(0, "localhost".to_string(), 1969);
        let leader_and_epoch = LeaderAndEpoch::new(Some(leader.clone()), Some(1));
        let position = FetchPosition::with_leader(0, Some(1), leader_and_epoch);
        {
            let mut subs = subscription_state.lock().expect("subs");
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
            subs.seek_unvalidated(&tp, position).expect("seek");
            assert!(subs.awaiting_validation(&tp).expect("assigned"));
        }

        // Old broker: OFFSET_FOR_LEADER_EPOCH supported only at v0-v2.
        let mut old_oitle = crate::api_versions_response_data::ApiVersion::new();
        old_oitle.set_api_key(ApiKeys::OFFSET_FOR_LEADER_EPOCH.id());
        old_oitle.set_min_version(0);
        old_oitle.set_max_version(2);
        mgr.api_versions
            .update(leader.id_string(), crate::NodeApiVersions::create_with_overrides(&[old_oitle]));

        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(
            mgr.requests_to_send_count(),
            0,
            "no OffsetsForLeaderEpoch request to an old broker"
        );
        let subs = subscription_state.lock().expect("subs");
        assert!(
            !subs.awaiting_validation(&tp).expect("assigned"),
            "validation must be skipped (completed) for an old broker"
        );
    }

    /// Java parity:
    /// `testOffsetValidationHandlesSeekWithInflightOffsetForLeaderRequest`.
    /// A `seek_unvalidated` to a DIFFERENT position arrives while the
    /// OffsetsForLeaderEpoch request is in flight; the response is ignored
    /// (`maybe_complete_validation` sees the current position no longer
    /// matches the request position), and the partition stays
    /// AWAITING_VALIDATION.
    #[tokio::test(flavor = "current_thread")]
    async fn validation_handles_seek_with_inflight_request() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 1);
        let tp = TopicPartition::new("t1".to_string(), 1);
        // Initial position at offset 0, epoch 1.
        seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 0, 1);

        mgr.validate_positions_if_needed(0).expect("ok");
        let poll_result = RequestManager::poll(&mut mgr, 0);
        let unsent = poll_result.unsent_requests.into_iter().next().expect("one unsent");
        {
            let subs = subscription_state.lock().expect("subs");
            assert!(subs.awaiting_validation(&tp).expect("assigned"));
        }

        // Seek to a DIFFERENT position while the request is in flight.
        {
            let leader = crate::common::Node::new(0, "localhost".to_string(), 1969);
            let leader_and_epoch = LeaderAndEpoch::new(Some(leader), Some(1));
            let new_position = FetchPosition::with_leader(5, Some(1), leader_and_epoch);
            let mut subs = subscription_state.lock().expect("subs");
            subs.seek_unvalidated(&tp, new_position).expect("seek");
            assert!(subs.awaiting_validation(&tp).expect("assigned"));
        }

        // The response returns and is ignored (position changed).
        let response = build_offsets_for_leader_epoch_response("t1", vec![(1, Errors::None, 0, 0)]);
        unsent.handler().on_complete(build_oitle_client_response(response));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let _ = RequestManager::poll(&mut mgr, 0);

        let subs = subscription_state.lock().expect("subs");
        assert!(
            subs.awaiting_validation(&tp).expect("assigned"),
            "stale OffsetsForLeaderEpoch response for a changed position must be ignored"
        );
    }

    /// Translated from `OffsetsRequestManagerTest.testFetchOffsetsRegroupSkipsNullLeaderPartitionNoNPE`
    /// (KAFKA-20312). Both partitions have a leader when they are looked up,
    /// but partition 2's is gone by the time they are regrouped by node: it is
    /// skipped (Java used to NPE), searched again after the next metadata
    /// update, and the result covers both.
    ///
    /// Java stubs `metadata.fetch()` to return a cluster without partition 2's
    /// leader; here the real metadata is updated in that window through the
    /// `before_regroup_for_test` seam.
    #[tokio::test(flavor = "current_thread")]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.OffsetsRequestManagerTest#testFetchOffsetsRegroupSkipsNullLeaderPartitionNoNPE"
    )]
    async fn test_fetch_offsets_regroup_skips_null_leader_partition_no_npe() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        // Partition 1 → node 1, partition 2 → node 0.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 2);
        let tp1 = TopicPartition::new("t1", 1);
        let tp2 = TopicPartition::new("t1", 2);
        let timestamps = HashMap::from([
            (tp1.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP),
            (tp2.clone(), ListOffsetsRequest::EARLIEST_TIMESTAMP),
        ]);

        // Leader lost between the lookup and the regroup.
        let metadata = Arc::clone(&mgr.shared.metadata);
        *mgr.shared.before_regroup_for_test.lock().unwrap() = Some(Box::new(move || {
            bootstrap_metadata_with_nodes(&metadata, "t1", 2, 2);
        }));
        let mut rx = mgr.fetch_offsets(timestamps, false);
        // Only partition 1 has a leader in the regroup: one request.
        assert_eq!(1, mgr.requests_to_send_count());
        // Parked only once the in-flight request completes with partitions left.
        assert_eq!(0, mgr.requests_to_retry_count());

        // Complete the request for partition 1.
        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, -1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        let _ = RequestManager::poll(&mut mgr, 0);
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the result waits for partition 2"
        );

        // Metadata update: both partitions have leaders again, and the retry
        // sends a request for partition 2 only.
        bootstrap_metadata_with_nodes(&mgr.shared.metadata, "t1", 3, 2);
        assert_eq!(1, mgr.requests_to_send_count());
        let response =
            build_list_offsets_response("t1", vec![(2, Errors::None, -1, 10, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);

        let result = await_fetch_result(&mut mgr, rx, 0).await.expect("ok");
        assert_eq!(2, result.len());
        assert_eq!(5, result[&tp1].as_ref().expect("partition 1 offset").offset());
        assert_eq!(10, result[&tp2].as_ref().expect("partition 2 offset").offset());
    }

    // ════════════════════════════════════════════════════════════════════
    // KAFKA-20187 — `currentLag` and the one-shot `LIST_OFFSETS`
    // ════════════════════════════════════════════════════════════════════
    //
    // KAFKA-20187 enabled `KafkaConsumerTest.testCurrentLagPreventsMultipleInFlightRequests`,
    // `testCurrentLagClearsFlagOnFatalPartitionError` and
    // `testCurrentLagClearsFlagOnRetriablePartitionError` for the CONSUMER
    // protocol. Those Java tests drive a whole `KafkaConsumer` over a
    // `MockClient`; the code under test is `OffsetsRequestManager.currentLag`,
    // so they are translated against the manager, which is where Rust's
    // `MockClient` stand-in (the unsent request's completion handler) sits.

    /// Assigns `tp` (no position) on a manager whose metadata knows `t1`.
    fn current_lag_fixture(tp: &TopicPartition) -> (OffsetsRequestManager, Arc<Mutex<SubscriptionState>>) {
        let (mgr, _commit_rm, subs) = new_manager_with_commit();
        bootstrap_metadata_with_topic(&mgr.shared.metadata, tp.topic(), 1);
        subs.lock().unwrap().assign_from_user(HashSet::from([tp.clone()])).unwrap();
        (mgr, subs)
    }

    fn end_offset_requested(subs: &Arc<Mutex<SubscriptionState>>, tp: &TopicPartition) -> bool {
        subs.lock().unwrap().partition_end_offset_requested(tp).unwrap()
    }

    /// Lets the spawned response forwarders run, then drains their completions
    /// through `poll` (Java's background-thread poll in the `waitForCondition`).
    async fn drain_completions(mgr: &mut OffsetsRequestManager) {
        for _ in 0..16 {
            tokio::task::yield_now().await;
            let _ = RequestManager::poll(mgr, 0);
        }
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagPreventsMultipleInFlightRequests`
    /// (CONSUMER arm, enabled by KAFKA-20187): two `currentLag` calls with the
    /// end offset unknown issue a single `LIST_OFFSETS`.
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_prevents_multiple_in_flight_requests() {
        let tp = TopicPartition::new("t1", 0);
        let (mut mgr, subs) = current_lag_fixture(&tp);

        assert!(!end_offset_requested(&subs, &tp));
        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());
        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());

        let count = RequestManager::poll(&mut mgr, 0).unsent_requests.len();
        assert_eq!(
            1, count,
            "Expected only one in-flight LIST_OFFSETS request for consumerLag(), but consumer submitted {count} requests"
        );
    }

    /// Drives `currentLag` to a `LIST_OFFSETS` answered with `error` for the
    /// partition, checking the flag on the way, as the two Java
    /// `testCurrentLagClearsFlagOn*PartitionError` tests do.
    async fn assert_current_lag_clears_flag_on_partition_error(error: Errors) {
        let tp = TopicPartition::new("t1", 0);
        let (mut mgr, subs) = current_lag_fixture(&tp);

        // Unset before the call to currentLag(), then set immediately afterward.
        assert!(!end_offset_requested(&subs, &tp));
        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());
        assert!(end_offset_requested(&subs, &tp));
        let unsent = RequestManager::poll(&mut mgr, 0)
            .unsent_requests
            .into_iter()
            .next()
            .expect("No LIST_OFFSETS request sent within allotted timeout");

        // Still set, because the previous LIST_OFFSETS call has not received a
        // response; no second request is issued (Java: `verify(subscription,
        // never()).requestPartitionEndOffset(tp0)`).
        assert!(end_offset_requested(&subs, &tp));
        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());
        assert!(end_offset_requested(&subs, &tp));
        assert!(RequestManager::poll(&mut mgr, 0).unsent_requests.is_empty());

        // Now respond to the LIST_OFFSETS request with an error in the partition.
        let response = build_list_offsets_response(
            "t1",
            vec![(
                0,
                error,
                ListOffsetsResponse::UNKNOWN_TIMESTAMP,
                ListOffsetsResponse::UNKNOWN_OFFSET,
                -1,
            )],
        );
        unsent.handler().on_complete(build_list_offsets_client_response(response));
        drain_completions(&mut mgr).await;

        assert!(
            !end_offset_requested(&subs, &tp),
            "endOffsetRequested flag was not cleared within allotted timeout"
        );
        // A one-shot request is never parked for a metadata update.
        assert_eq!(0, mgr.requests_to_retry_count());
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagClearsFlagOnFatalPartitionError`
    /// (CONSUMER arm, enabled by KAFKA-20187).
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_clears_flag_on_fatal_partition_error() {
        assert_current_lag_clears_flag_on_partition_error(Errors::TopicAuthorizationFailed).await;
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagClearsFlagOnRetriablePartitionError`
    /// (CONSUMER arm, enabled by KAFKA-20187). Before the fix the retriable
    /// error parked the request for a metadata update, so the flag stayed set
    /// and every later lag lookup was blocked.
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_clears_flag_on_retriable_partition_error() {
        assert_current_lag_clears_flag_on_partition_error(Errors::OffsetNotAvailable).await;
    }

    /// The one-shot request's other completion point
    /// (`OffsetsRequestManager#buildListOffsetsRequests`, Java has no dedicated test): with
    /// the leader unknown no request can be built, and instead of being parked
    /// for a metadata update the request completes at once, clearing the flag.
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_with_unknown_leader_completes_without_parking() {
        let (mut mgr, _commit_rm, subs) = new_manager_with_commit();
        let tp = TopicPartition::new("t1", 0);
        subs.lock().unwrap().assign_from_user(HashSet::from([tp.clone()])).unwrap();

        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());

        assert_eq!(0, mgr.requests_to_retry_count(), "a one-shot request must not be parked");
        assert_eq!(0, mgr.requests_to_send_count());
        assert!(!end_offset_requested(&subs, &tp), "the flag is cleared on completion");
        // The transient topic added for the lookup is released too.
        assert!(!mgr.shared.metadata.transient_topics_snapshot_for_test().contains("t1"));
    }

    /// A successful one-shot response updates the high watermark, which clears
    /// the flag (`OffsetFetcherUtils.updateSubscriptionState`), and the next
    /// `currentLag` reports the lag without issuing another request.
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_known_after_successful_list_offsets() {
        let tp = TopicPartition::new("t1", 0);
        let (mut mgr, subs) = current_lag_fixture(&tp);
        subs.lock().unwrap().seek(&tp, 10).unwrap();

        assert_eq!(None, mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());
        let response =
            build_list_offsets_response("t1", vec![(0, Errors::None, ListOffsetsResponse::UNKNOWN_TIMESTAMP, 55, -1)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        drain_completions(&mut mgr).await;

        assert!(!end_offset_requested(&subs, &tp));
        assert_eq!(Some(45), mgr.current_lag(&tp, IsolationLevel::ReadUncommitted).unwrap());
        assert!(RequestManager::poll(&mut mgr, 0).unsent_requests.is_empty());
    }

    /// Java's `partitionLag` throws `IllegalStateException` for a partition that
    /// is not assigned; `currentLag` lets it escape to the event's future.
    #[tokio::test(flavor = "current_thread")]
    async fn test_current_lag_of_unassigned_partition_errors() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        let err = mgr
            .current_lag(&TopicPartition::new("t1", 0), IsolationLevel::ReadUncommitted)
            .expect_err("not assigned");
        assert!(matches!(err, Error::LocalIllegalState(_)), "got {err:?}");
        assert_eq!("No current assignment for partition t1-0", err.message());
    }

    /// Audit finding C4-12. Java's `initWithCommittedOffsetsIfNeeded` gives
    /// every caller its own `result` future, completed only by the
    /// `whenComplete` hung off the OffsetFetch that caller created (or joined
    /// via `canReusePendingOffsetFetchEvent`). When the first fetch (for
    /// `{tp1}`) returns, the second caller (for `{tp1, tp2}`) must keep
    /// waiting for its own fetch, and `tp2` must stay INITIALIZING so its
    /// committed offset can be applied when that fetch returns.
    #[tokio::test(flavor = "current_thread")]
    async fn first_committed_fetch_does_not_complete_callers_of_a_newer_fetch() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp1 = TopicPartition::new("topic1".to_string(), 1);
        let tp2 = TopicPartition::new("topic2".to_string(), 2);
        subscription_state
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp1.clone()]))
            .expect("assign");
        let _rx1 = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(commit_rm.inner_state_for_test(), 1);

        // The assignment grows while the first OffsetFetch is in flight.
        subscription_state
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp1.clone(), tp2.clone()]))
            .expect("assign");
        let mut rx2 = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(
            commit_rm.inner_state_for_test(),
            2,
            "a different initializing set issues a second OffsetFetch"
        );

        // The FIRST fetch ({tp1}) returns.
        let offsets = HashMap::from([(tp1.clone(), Some(OffsetAndMetadata::new(10).expect("offset")))]);
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }

        let second_done = rx2.try_recv().is_ok();
        let tp2_initializing = subscription_state.lock().unwrap().initializing_partitions().contains(&tp2);
        assert!(
            !second_done && tp2_initializing,
            "Java: the 2nd caller waits for its own OffsetFetch and tp2 stays INITIALIZING until it returns; \
             Rust: 2nd caller completed by the 1st fetch = {second_done}, tp2 still initializing = \
             {tp2_initializing} (tp2 was sent to auto.offset.reset)"
        );
    }

    /// Audit finding C4-12, end to end through `update_fetch_positions`: a
    /// partition added while the OffsetFetch for the previous assignment is
    /// slow gets its committed offset from the second fetch, instead of being
    /// reset by `auto.offset.reset` when the first fetch returns. Both callers
    /// complete normally, each by its own fetch (Java:
    /// `OffsetsRequestManager.initWithCommittedOffsetsIfNeeded` /
    /// `refreshOffsets`).
    #[tokio::test(flavor = "current_thread")]
    async fn partition_added_during_slow_committed_fetch_gets_its_committed_offset() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let tp0 = TopicPartition::new("topic".to_string(), 0);
        let tp1 = TopicPartition::new("topic".to_string(), 1);
        subscription_state
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp0.clone()]))
            .expect("assign");
        let rx1 = mgr.update_fetch_positions(i64::MAX, 0);

        subscription_state
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp0.clone(), tp1.clone()]))
            .expect("assign");
        let rx2 = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(commit_rm.inner_state_for_test(), 2);

        // Fetch #1 ({tp0}) returns: its caller completes normally, tp0 gets
        // its committed offset, tp1 is untouched.
        let offsets = HashMap::from([(tp0.clone(), Some(OffsetAndMetadata::new(7).expect("offset")))]);
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));
        assert!(
            rx1.await.expect("rx1").is_ok(),
            "Java: the first caller is completed by its own fetch"
        );
        {
            let subs = subscription_state.lock().unwrap();
            assert_eq!(7, subs.position(&tp0).expect("tp0").expect("tp0 position").offset);
            assert!(
                subs.initializing_partitions().contains(&tp1),
                "tp1 must still be initializing (not reset to auto.offset.reset) after fetch #1"
            );
            assert!(!subs.is_offset_reset_needed(&tp1).expect("tp1 assigned"));
        }

        // Fetch #2 ({tp0, tp1}) returns with tp1's committed offset 4.
        let offsets = HashMap::from([
            (tp0.clone(), Some(OffsetAndMetadata::new(7).expect("offset"))),
            (tp1.clone(), Some(OffsetAndMetadata::new(4).expect("offset"))),
        ]);
        assert!(commit_rm.complete_first_unsent_fetch_for_test(offsets));
        assert!(rx2.await.expect("rx2").is_ok());

        let subs = subscription_state.lock().unwrap();
        assert_eq!(
            4,
            subs.position(&tp1).expect("tp1").expect("tp1 position").offset,
            "Java: tp1 starts from its committed offset, not from auto.offset.reset"
        );
        assert!(!subs.is_offset_reset_needed(&tp1).expect("tp1 assigned"));
        assert!(subs.has_all_fetch_positions());
    }

    /// Audit finding C4-12: a same-set caller arriving after a different-set
    /// fetch replaced the pending event joins THAT newer fetch (Java:
    /// `canReusePendingOffsetFetchEvent`), so no third OffsetFetch is sent, and
    /// it is completed when the newer fetch returns — not by the older one.
    #[tokio::test(flavor = "current_thread")]
    async fn same_set_caller_joins_the_newest_committed_fetch() {
        let (mgr, commit_rm, _subs) = new_manager_with_commit();
        let tp1 = TopicPartition::new("t".to_string(), 1);
        let tp2 = TopicPartition::new("t".to_string(), 2);
        let first = HashSet::from([tp1.clone()]);
        let second = HashSet::from([tp1.clone(), tp2.clone()]);

        let rx1 = mgr.init_with_committed_offsets_if_needed(first, i64::MAX, 0);
        let mut rx2 = mgr.init_with_committed_offsets_if_needed(second.clone(), i64::MAX, 0);
        let mut rx3 = mgr.init_with_committed_offsets_if_needed(second, i64::MAX, 0);
        assert_eq!(
            commit_rm.inner_state_for_test(),
            2,
            "the third call reuses the in-flight fetch for the same partition set"
        );

        assert!(commit_rm.complete_first_unsent_fetch_for_test(HashMap::new()));
        assert!(rx1.await.expect("rx1").is_ok());
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(rx2.try_recv().is_err(), "fetch #1 must not complete fetch #2's caller");
        assert!(
            rx3.try_recv().is_err(),
            "fetch #1 must not complete the caller that joined fetch #2"
        );

        assert!(commit_rm.complete_first_unsent_fetch_for_test(HashMap::new()));
        assert!(rx2.await.expect("rx2").is_ok());
        assert!(rx3.await.expect("rx3").is_ok());
    }

    /// Rust-specific race pin for audit finding C4-12: the fetch's completion
    /// task runs on another worker thread while the bg task registers a
    /// same-set caller. The caller must either join the fetch before it drains
    /// its waiters (and be completed by it) or find the pending event cleared
    /// and start a new fetch — never be left hanging on a drained list.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn same_set_caller_racing_fetch_completion_is_never_lost() {
        let (mgr, commit_rm, _subs) = new_manager_with_commit();
        let partitions = HashSet::from([TopicPartition::new("t".to_string(), 0)]);
        for iteration in 0..500 {
            let rx1 = mgr.init_with_committed_offsets_if_needed(partitions.clone(), i64::MAX, 0);
            let completer = {
                let commit_rm = Arc::clone(&commit_rm);
                std::thread::spawn(move || commit_rm.complete_first_unsent_fetch_for_test(HashMap::new()))
            };
            let rx2 = mgr.init_with_committed_offsets_if_needed(partitions.clone(), i64::MAX, 0);
            assert!(completer.join().expect("completer thread"));
            // If the second caller started a new fetch, complete it too.
            while commit_rm.complete_first_unsent_fetch_for_test(HashMap::new()) {}
            for (name, rx) in [("first", rx1), ("second", rx2)] {
                let result = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                    .await
                    .unwrap_or_else(|_| panic!("iteration {iteration}: {name} caller was never completed"))
                    .expect("sender dropped");
                assert!(result.is_ok(), "iteration {iteration}: {name} caller got {result:?}");
            }
        }
    }

    // -----------------------------------------------------------------
    //   bg-task wake when work is queued off the bg loop (audit C4-14)
    // -----------------------------------------------------------------

    /// Installs a fresh wakeup `Notify` through
    /// [`OffsetsRequestManager::set_completion_notify`], the path the
    /// production constructor uses for the consumer's selector wakeup handle.
    fn install_completion_notify(mgr: &OffsetsRequestManager) -> Arc<tokio::sync::Notify> {
        let notify = Arc::new(tokio::sync::Notify::new());
        mgr.set_completion_notify(Arc::clone(&notify));
        notify
    }

    /// Consumes the wake permit if one is stored. `notify_one` with nobody
    /// parked stores one permit, which a fresh `notified()` takes at once; no
    /// permit means it stays pending.
    fn take_wake(notify: &tokio::sync::Notify) -> bool {
        use futures_util::FutureExt;
        notify.notified().now_or_never().is_some()
    }

    /// Audit finding C4-14: in Java the `ListOffsets` response for
    /// `fetchOffsets` is handled in the request future's `whenComplete` on
    /// the network thread (`OffsetsRequestManager.buildListOffsetsRequests`),
    /// so `endOffsets` / `beginningOffsets` / `offsetsForTimes` return one
    /// round trip after the call. The Rust forwarder queues the response for
    /// the next `poll`, so it must wake the bg loop — exactly once — or the
    /// result waits out the network poll (up to 5 s on an idle consumer).
    #[tokio::test(flavor = "current_thread")]
    async fn list_offsets_response_for_fetch_offsets_wakes_background_task() {
        let (mut mgr, _commit_rm, _subs) = new_manager_with_commit();
        let notify = install_completion_notify(&mgr);
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);

        let mut rx = mgr.fetch_offsets(HashMap::from([(tp.clone(), ListOffsetsRequest::LATEST_TIMESTAMP)]), false);
        assert!(
            !take_wake(&notify),
            "building the request on the bg loop must not wake it (the same iteration sends it)"
        );

        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 100, 7, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        assert!(
            take_wake(&notify),
            "Java handles the ListOffsets response on the network thread at once; \
             the forwarder must wake the bg loop so its next poll applies it"
        );
        assert!(!take_wake(&notify), "one response must wake the bg loop exactly once");
        assert!(
            matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the response is applied by the bg loop's poll, not by the forwarder task"
        );

        let _ = RequestManager::poll(&mut mgr, 0);
        let result = rx.try_recv().expect("the woken poll completes the result").expect("ok");
        let oat = result.get(&tp).expect("entry present").as_ref().expect("non-null offset");
        assert_eq!(7, oat.offset());
        assert!(
            !take_wake(&notify),
            "draining the completion in poll must not wake the bg loop again"
        );
    }

    /// Audit finding C4-14, reset path: the `ListOffsets` response of a
    /// position reset (Java: `sendListOffsetsRequestsAndResetPositions`'s
    /// `whenComplete`) wakes the bg loop once, and the next poll sets the
    /// position.
    #[tokio::test(flavor = "current_thread")]
    async fn list_offsets_response_for_reset_wakes_background_task() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let notify = install_completion_notify(&mgr);
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        assign_and_request_reset(&subscription_state, &tp, AutoOffsetResetStrategy::EARLIEST);

        mgr.reset_positions_if_needed(0).expect("ok");
        assert_eq!(1, mgr.requests_to_send_count(), "one ListOffsets request expected");
        assert!(!take_wake(&notify), "building the reset request must not wake the bg loop");

        let response =
            build_list_offsets_response("t1", vec![(1, Errors::None, 1, 5, ListOffsetsResponse::UNKNOWN_EPOCH)]);
        assert!(complete_first_unsent_with_response(&mut mgr, response, 0).await);
        assert!(take_wake(&notify), "the reset ListOffsets response must wake the bg loop");
        assert!(!take_wake(&notify), "one response must wake the bg loop exactly once");
        assert!(
            subscription_state
                .lock()
                .expect("subs")
                .is_offset_reset_needed(&tp)
                .expect("assigned"),
            "the response is applied by the bg loop's poll, not by the forwarder task"
        );

        let _ = RequestManager::poll(&mut mgr, 0);
        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.is_offset_reset_needed(&tp).expect("assigned"), "reset no longer needed");
        assert_eq!(5, subs.position(&tp).expect("lookup").expect("present").offset);
    }

    /// Audit finding C4-14, validation path: the `OffsetsForLeaderEpoch`
    /// response (Java: `sendOffsetsForLeaderEpochRequestsAndValidatePositions`'s
    /// `whenComplete`) wakes the bg loop once, and the next poll completes
    /// the validation.
    #[tokio::test(flavor = "current_thread")]
    async fn offsets_for_leader_epoch_response_wakes_background_task() {
        let (mut mgr, _commit_rm, subscription_state) = new_manager_with_commit();
        let notify = install_completion_notify(&mgr);
        bootstrap_metadata_with_epoch(&mgr.shared.metadata, "t1", 2, 3);
        let tp = TopicPartition::new("t1".to_string(), 1);
        seek_unvalidated_and_install_api_versions(&mgr, &subscription_state, &tp, 5, 3);

        mgr.validate_positions_if_needed(0).expect("ok");
        assert_eq!(1, mgr.requests_to_send_count(), "one OffsetsForLeaderEpoch request expected");
        assert!(!take_wake(&notify), "building the validation request must not wake the bg loop");

        let response = build_offsets_for_leader_epoch_response("t1", vec![(1, Errors::None, 3, 100)]);
        assert!(complete_first_oitle_with_response(&mut mgr, response, 0).await);
        assert!(take_wake(&notify), "the OffsetsForLeaderEpoch response must wake the bg loop");
        assert!(!take_wake(&notify), "one response must wake the bg loop exactly once");
        assert!(
            subscription_state
                .lock()
                .expect("subs")
                .awaiting_validation(&tp)
                .expect("assigned"),
            "the response is applied by the bg loop's poll, not by the forwarder task"
        );

        let _ = RequestManager::poll(&mut mgr, 0);
        let subs = subscription_state.lock().expect("subs");
        assert!(!subs.awaiting_validation(&tp).expect("assigned"), "validation completed");
        assert!(subs.is_fetchable(&tp), "partition must be fetchable after validation");
    }

    /// `update_fetch_positions` runs on the spawned `AsyncPoll` task, so the
    /// requests it queues may land after the bg loop polled this manager. It
    /// wakes the bg loop when — and only when — it queued something, so an
    /// application `poll()` with nothing to reset or validate costs nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn update_fetch_positions_wakes_background_task_only_when_it_queues_requests() {
        let mut mgr = new_manager(); // No commit manager: resets inline.
        let notify = install_completion_notify(&mgr);
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);

        // No assigned partitions: nothing to do, nothing queued.
        assert!(mgr.update_fetch_positions(i64::MAX, 0).await.expect("oneshot").is_ok());
        assert!(!take_wake(&notify), "nothing was queued, so the bg loop must not be woken");

        // An initializing partition is reset: one ListOffsets request queued.
        {
            let mut subs = mgr.shared.subscription_state.lock().unwrap();
            subs.assign_from_user(HashSet::from([tp.clone()])).expect("assign");
        }
        assert!(mgr.update_fetch_positions(i64::MAX, 0).await.expect("oneshot").is_ok());
        assert_eq!(1, mgr.requests_to_send_count(), "the reset must queue one ListOffsets request");
        assert!(
            take_wake(&notify),
            "Java sends the reset request in the same runOnce that processes the AsyncPollEvent; \
             the bg loop must be woken to send it"
        );
        assert!(!take_wake(&notify), "one call must wake the bg loop at most once");

        // The reset is in flight (retry backoff set): a second call queues
        // nothing and must not wake the bg loop.
        assert!(mgr.update_fetch_positions(i64::MAX, 0).await.expect("oneshot").is_ok());
        assert_eq!(
            1,
            mgr.requests_to_send_count(),
            "no second ListOffsets request while one is in flight"
        );
        assert!(!take_wake(&notify), "nothing new was queued, so the bg loop must not be woken");
    }

    /// When the committed-offset fetch of `update_fetch_positions` returns
    /// without an offset for a partition, its spawned follow-up queues the
    /// position reset for the next `poll`. Java runs
    /// `initWithPartitionOffsetsIfNeeded` (and sends the ListOffsets request)
    /// in that `whenComplete` on the network thread; the follow-up must wake
    /// the bg loop so the reset is not left waiting for the network poll.
    #[tokio::test(flavor = "current_thread")]
    async fn committed_offsets_followup_wakes_background_task() {
        let (mut mgr, commit_rm, subscription_state) = new_manager_with_commit();
        let notify = install_completion_notify(&mgr);
        bootstrap_metadata_with_topic(&mgr.shared.metadata, "t1", 2);
        let tp = TopicPartition::new("t1".to_string(), 1);
        subscription_state
            .lock()
            .unwrap()
            .assign_from_user(HashSet::from([tp.clone()]))
            .expect("assign");

        let rx = mgr.update_fetch_positions(i64::MAX, 0);
        assert_eq!(1, commit_rm.inner_state_for_test(), "one OffsetFetch expected");
        assert!(
            !take_wake(&notify),
            "the OffsetFetch is queued on the commit manager; this manager queued nothing"
        );

        // No committed offset for tp: the follow-up marks it for reset.
        assert!(commit_rm.complete_first_unsent_fetch_for_test(HashMap::new()));
        assert!(rx.await.expect("oneshot").is_ok());
        assert!(
            take_wake(&notify),
            "the follow-up queued the position reset; it must wake the bg loop"
        );
        assert!(!take_wake(&notify), "one follow-up must wake the bg loop exactly once");

        // The woken poll sends the ListOffsets request for the reset.
        let result = RequestManager::poll(&mut mgr, 0);
        assert_eq!(
            1,
            result.unsent_requests.len(),
            "the woken poll must send the reset's ListOffsets request"
        );
    }
}
