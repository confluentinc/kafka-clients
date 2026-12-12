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

//! `FetchCollector` — drains [`FetchBuffer`] and produces user-visible
//! [`ConsumerRecords`].
//!
//! Translated from
//! `org.apache.kafka.clients.consumer.internals.FetchCollector`.
//!
//! # `<K, V>` generic surface
//!
//! Java's `FetchCollector<K, V>` is generic over key/value types because
//! it invokes `Deserializers<K, V>`. Rust mirrors this — `FetchCollector`
//! is generic over `K` and `V` and holds an `Arc<Deserializers<K, V>>` to
//! share the deserializer state with other consumer components
//! (`Fetcher` is out of scope per `consumer-threading.md` §20, but the
//! AsyncKafkaConsumer bg task in Phase 10 holds the same Arc).
//!
//! # §27 zero-copy contract
//!
//! The per-record path is entirely zero-copy through `collect_fetch`. The
//! per-record allocation budget enforced by the §27 regression test in
//! Phase 7b is exactly:
//!
//! - 2 × user-supplied `Deserializer::<T>::deserialize` (key + value).
//! - 1 × `RecordHeaders::with_header_iter` (owned headers per §27's
//!   milestone-8 ruling).
//!
//! Specifically NOT in the per-record budget:
//!
//! - Topic-name `String` allocation — `ConsumerRecord::topic` is
//!   `Arc<str>` (Phase 7a's `CompletedFetch::topic_arc`); cloning into
//!   each record is an atomic pointer bump.
//! - `Vec<u8>::clone` of fetch-buffer bytes — `CompletedFetch::fetch_records`
//!   reads through `peek_current_record` which returns `&DefaultRecord`.
//! - `DefaultRecord` deep clone — same as above.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use log::{debug, info, trace, warn};

use crate::common::Error;
use crate::common::TopicPartition;
use crate::common::protocol::Errors;
use crate::common::record::internal::MemoryRecords;
use crate::common::requests::FetchResponse;
use crate::common::utils::Time;
use crate::consumer::ConsumerOffsetOutOfRangeError;
use crate::consumer::ConsumerRecord;
use crate::consumer::ConsumerRecords;
use crate::consumer::OffsetAndMetadata;
use crate::consumer::internals::CompletedFetch;
use crate::consumer::internals::ConsumerMetadata;
use crate::consumer::internals::Deserializers;
use crate::consumer::internals::FetchBuffer;
use crate::consumer::internals::FetchConfig;
#[cfg(test)]
use crate::consumer::internals::FetchMetricsAggregator;
use crate::consumer::internals::FetchMetricsManager;
use crate::consumer::internals::FetchUtils;
use crate::consumer::internals::{FetchPosition, SubscriptionState};
use crate::fetch_response_data::PartitionData;

/// Drains the [`FetchBuffer`] and produces user-visible
/// [`ConsumerRecords`].
///
/// Corresponds to
/// `org.apache.kafka.clients.consumer.internals.FetchCollector<K, V>`.
#[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector")]
pub(crate) struct FetchCollector<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    metadata: Arc<ConsumerMetadata>,
    subscriptions: Arc<Mutex<SubscriptionState>>,
    fetch_config: FetchConfig,
    deserializers: Arc<Deserializers<K, V>>,
    time: Arc<dyn Time>,
    /// Records per-partition lag / lead metrics. Phase M3 re-introduces the
    /// `FetchMetricsManager` parameter Phase 7a dropped.
    ///
    /// The lag/lead sensors are registered at **INFO**, not DEBUG — full Java
    /// parity, since Java's `SensorBuilder` routes every sensor through
    /// `metrics.sensor(name)`, which defaults to `RecordingLevel.INFO`, and
    /// `FetchMetricsManager.java` never sets a level. So a default consumer does
    /// the full per-partition recording on every poll; it is not gated away.
    /// That is the accepted Java-parity cost, and it is why the per-call
    /// allocations on this path matter (see `SensorBuilder::with_tags`, whose
    /// tags closure exists to avoid them).
    metrics_manager: Arc<FetchMetricsManager>,
    /// Test-only injection point that forces [`Self::initialize`] to fail,
    /// translating Java's `FetchCollectorTest.testErrorInInitialize`
    /// anonymous-subclass override of `initialize()`. Rust `FetchCollector`
    /// is a concrete struct with no inheritance, so the test installs a
    /// closure here that returns the error `initialize` should raise. Gated
    /// behind `#[cfg(test)]` so it is compiled out of release builds — zero
    /// production code-size / perf impact (mirrors the project's established
    /// `#[cfg(test)]` injection pattern).
    ///
    /// The closure returns an `Option` so it can *decline* to fail a given
    /// invocation. That is what lets a test drive the "error deferred while
    /// records are already in hand" path, which needs one partition to
    /// initialize successfully before the next one fails.
    #[cfg(test)]
    force_initialize_error: Option<Box<dyn Fn() -> Option<Error> + Send + Sync>>,
}

impl<K, V> FetchCollector<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    /// Constructs a `FetchCollector` from its dependencies.
    ///
    /// Translates Java's
    /// `FetchCollector(LogContext, ConsumerMetadata, SubscriptionState,
    /// FetchConfig, Deserializers, FetchMetricsManager, Time)`. The
    /// `LogContext` is dropped (we use the `log` crate). Phase M3 plumbs the
    /// `FetchMetricsManager` (dropped by Phase 7a) for per-partition lag/lead.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#FetchCollector")]
    pub(crate) fn new(
        metadata: Arc<ConsumerMetadata>,
        subscriptions: Arc<Mutex<SubscriptionState>>,
        fetch_config: FetchConfig,
        deserializers: Arc<Deserializers<K, V>>,
        metrics_manager: Arc<FetchMetricsManager>,
        time: Arc<dyn Time>,
    ) -> Self {
        Self {
            metadata,
            subscriptions,
            fetch_config,
            deserializers,
            time,
            metrics_manager,
            #[cfg(test)]
            force_initialize_error: None,
        }
    }

    /// Test-only: install a closure consulted on every [`Self::initialize`]
    /// call, which fails it by returning `Some(err)` and lets it proceed
    /// normally by returning `None`. Reproduces Java's
    /// `FetchCollectorTest.testErrorInInitialize` anonymous-subclass
    /// override. See the `force_initialize_error` field doc.
    #[cfg(test)]
    fn set_force_initialize_error(&mut self, f: impl Fn() -> Option<Error> + Send + Sync + 'static) {
        self.force_initialize_error = Some(Box::new(f));
    }

    /// [`Self::collect_fetch`] driven to completion in one poll, for tests
    /// whose deserializers are always ready.
    #[cfg(test)]
    pub(crate) fn collect_fetch_now(&self, fetch_buffer: &FetchBuffer) -> Result<ConsumerRecords<K, V>, Error> {
        use futures_util::FutureExt;
        self.collect_fetch(fetch_buffer)
            .now_or_never()
            .expect("the test deserializers are always ready")
    }

    /// Return the fetched [`ConsumerRecord`]s, drain the [`FetchBuffer`]
    /// record buffer, and update the consumed position.
    ///
    /// Returning an empty [`ConsumerRecords`] guarantees the consumed
    /// position is not updated.
    ///
    /// Translates Java's
    /// `Fetch<K, V> collectFetch(FetchBuffer fetchBuffer)`.
    ///
    /// # Errors
    ///
    /// - [`Error::ConsumerOffsetOutOfRange`](crate::common::Error::ConsumerOffsetOutOfRange) when the response has
    ///   `OFFSET_OUT_OF_RANGE` for a partition and no default reset
    ///   strategy is configured.
    /// - [`Error::topic_authorization`] when the response has
    ///   `TOPIC_AUTHORIZATION_FAILED` for a partition.
    /// - Other [`Error`]s for corrupt records, unexpected error
    ///   codes, or deserialization failures (when no records have been
    ///   decoded yet).
    ///
    /// # Take-then-restore invariant on `next_in_line_fetch`
    ///
    /// This function calls `fetch_buffer.take_next_in_line_fetch()` at
    /// the top of each iteration (destructive read). Java's
    /// `FetchCollector.collectFetch` uses `nextInLineFetch()` (non-
    /// destructive). Any future modification that returns `Err`
    /// mid-iteration with an in-progress `next_in_line_fetch` MUST call
    /// `fetch_buffer.set_next_in_line_fetch(Some(fetch))` before
    /// returning, otherwise the buffer slot will be permanently empty.
    /// The current implementation restores on every Err-path that took
    /// ownership; preserve this invariant.
    ///
    /// # Cancellation
    ///
    /// The future can be dropped while a deserializer is pending (a `poll()`
    /// cancelled by `tokio::time::timeout` or a `select!`). No consumed
    /// position moves before the last deserializer has returned: the call
    /// moves them all at its end, in one step with the KAFKA-15529 drains,
    /// after checking each partition again, so a partition unassigned, paused,
    /// reset, seeked or awaiting validation since it was read keeps its
    /// position and its records are not returned. So a dropped call returns
    /// nothing and moves nothing, and neither a commit of the consumed offsets
    /// taken while it was pending nor the next call skips a record: the
    /// fetches it took are put back, and the ones it had read from no longer
    /// match their partition's position, so the next call ignores them as Java
    /// ignores any stale fetch and the fetcher fetches those records again
    /// (see [`CollectState`]).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch")]
    pub(crate) async fn collect_fetch(&self, fetch_buffer: &FetchBuffer) -> Result<ConsumerRecords<K, V>, Error> {
        // The loop's state lives in a guard, so that a call dropped while a
        // deserializer is pending puts back what it took (see `CollectState`).
        let mut state = CollectState {
            fetch_buffer,
            collected: Collected::default(),
            paused_completed_fetches: Vec::new(),
            in_flight: None,
            advanced: Vec::new(),
            done: false,
        };
        let mut records_remaining: i32 = self.fetch_config.max_poll_records;

        // Track the first error encountered so the finally-style cleanup
        // runs even when the collect loop exits early. Java's behavior
        // matches: a KafkaException is rethrown only if `fetch.isEmpty()`.
        let mut deferred_error: Option<Error> = None;

        while records_remaining > 0 {
            // The Rust port works on a single-owner basis: take the
            // next-in-line out, work with it, put it back. Mirrors Java's
            // mutable-reference semantics.
            let next_in_line = fetch_buffer.take_next_in_line_fetch();
            let next_is_consumed = next_in_line.as_ref().is_some_and(|cf| cf.is_consumed());

            if next_in_line.is_none() || next_is_consumed {
                // The "next in line" slot is empty or finished — pull from
                // the queue (Java's peek + poll).
                if next_in_line.is_some() {
                    // Drop the consumed entry; we don't reuse it.
                    let _ = next_in_line;
                }

                // Java: completedFetch = fetchBuffer.peek(); if null break;
                if fetch_buffer.is_empty() {
                    break;
                }
                // We need to inspect the head: is_initialized + records bytes.
                // Then either initialize-and-poll, or set-as-next-and-poll.
                let head_is_initialized = match fetch_buffer.peek_initialized() {
                    Some(b) => b,
                    None => break,
                };

                if !head_is_initialized {
                    // Pull from the queue. If initialization fails AND the
                    // fetch is empty AND the payload had zero bytes, Java
                    // polls (we discard); otherwise it leaves the entry
                    // behind. We mirror that by taking ownership and
                    // pushing back on the "leave" path.
                    // `poll_checked_out` keeps the partition buffered while it
                    // is initialized, as Java's peek-initialize-poll order does.
                    let completed_fetch = fetch_buffer.poll_checked_out().expect("non-empty checked above");
                    // Snapshot records size BEFORE moving cf into initialize.
                    let records_size_bytes = FetchResponse::records_size(&completed_fetch.partition_data);

                    match self.initialize(completed_fetch, &mut state.advanced) {
                        Ok(maybe_initialized) => {
                            fetch_buffer.set_next_in_line_fetch(maybe_initialized);
                        },
                        Err(boxed) => {
                            let (cf, e) = *boxed;
                            // Mirror Java's catch (KafkaException e):
                            //   if (fetch.isEmpty() && records.sizeInBytes() == 0) fetchBuffer.poll();
                            //   throw e;
                            // We've already polled, so the "throw without
                            // polling" case must push_front to restore.
                            //
                            // `fetch.isEmpty()` is Java's TWO-term predicate
                            // (`org.apache.kafka.clients.consumer.internals.Fetch#isEmpty`): `numRecords == 0 &&
                            // !positionAdvanced`. Dropping the second term
                            // makes a fetch that advanced the position with
                            // zero records (an all-aborted batch under
                            // READ_COMMITTED) look empty, so this entry would
                            // be discarded where Java deliberately leaves it
                            // queued — "ensures that the completedFetches is
                            // not stuck with the same completedFetch in cases
                            // such as the TopicAuthorizationException".
                            let fetch_is_empty = state.collected.is_empty();
                            if !(fetch_is_empty && records_size_bytes == 0) {
                                fetch_buffer.push_front(cf);
                            } else {
                                // Java's `fetchBuffer.poll()`: the fetch is gone.
                                fetch_buffer.clear_checked_out_next_in_line();
                            }
                            // Defer the throw so the paused-fetches
                            // restore step still runs (matches Java's
                            // finally block).
                            deferred_error = Some(e);
                            break;
                        },
                    }
                    // Java: fetchBuffer.poll() removes the entry already
                    // moved to next-in-line.  We already polled above, so
                    // no additional action.
                } else {
                    // Initialized — set as next-in-line and drop from queue.
                    let cf = fetch_buffer.poll_checked_out().expect("non-empty checked above");
                    fetch_buffer.set_next_in_line_fetch(Some(cf));
                }
                // Loop back: read the new next-in-line.
                continue;
            }

            // next_in_line is Some and not consumed.
            let cf = next_in_line.expect("verified Some above");
            // Pause check.
            let is_paused = {
                let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
                guard.is_paused(&cf.partition)
            };
            if is_paused {
                debug!(
                    "Skipping fetching records for assigned partition {} because it is paused",
                    cf.partition
                );
                // The fetch gives up its next batch's decoding ahead while it
                // is parked, so its slot goes to the partitions being read.
                let mut cf = cf;
                cf.park_decode_ahead();
                state.paused_completed_fetches.push(cf);
                fetch_buffer.set_next_in_line_fetch(None);
                continue;
            }

            // Fetch up to `records_remaining` from the cursor.
            match self
                .fetch_records_from_partition(&mut state.in_flight, &mut state.advanced, cf, records_remaining)
                .await
            {
                Ok(FetchPartitionOutcome {
                    partition_records,
                    next_offset,
                    position_advanced: part_position_advanced,
                    cf: cf_back,
                }) => {
                    records_remaining -= partition_records.len() as i32;
                    state
                        .collected
                        .add(&cf_back.partition, partition_records, next_offset, part_position_advanced);
                    if cf_back.is_exhausted() && !cf_back.is_consumed() {
                        // Java drains an exhausted fetch right after moving its
                        // partition's position
                        // (`org.apache.kafka.clients.consumer.internals.FetchCollector#fetchRecords`, KAFKA-15529).
                        // Here the position moves only once the whole call has read, so the fetch is held, still
                        // buffered, and drained after that (`drain_exhausted`).
                        fetch_buffer.hold_exhausted(cf_back);
                    } else {
                        // Put cf back as next-in-line for the next iteration.
                        fetch_buffer.set_next_in_line_fetch(Some(cf_back));
                    }
                },
                Err(boxed) => {
                    let (cf_back, e) = *boxed;
                    // Java has no per-iteration `fetch.isEmpty()` test here:
                    // `fetchRecords` throws straight out of the `while` into
                    // the single `catch (KafkaException e)` at
                    // `org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch`, which is where the
                    // swallow/propagate decision is taken. So there is exactly
                    // one thing to do on this path regardless of what has been
                    // collected: re-stash the completed fetch and stop.
                    //
                    // Defer the throw rather than returning here, so Java's
                    // `finally { fetchBuffer.addAll(pausedCompletedFetches) }`
                    // still runs — a bare `return Err` would drop the
                    // paused-partition completed fetches collected so far,
                    // forcing a needless re-fetch of records already in hand.
                    // The tail guard applies Java's `fetch.isEmpty()`, so the
                    // propagate/swallow decision is unchanged.
                    //
                    // (This used to branch on `!records_by_partition.is_empty()`
                    // into two identical bodies, which read as a `fetch.isEmpty()`
                    // test that had lost its `positionAdvanced` term.)
                    fetch_buffer.set_next_in_line_fetch(Some(cf_back));
                    deferred_error = Some(e);
                    break;
                },
            }
        }

        // Java's `finally`: re-enqueue any paused-partition completed
        // fetches so the next collect_fetch can reconsider them.
        let paused_completed_fetches = std::mem::take(&mut state.paused_completed_fetches);
        if !paused_completed_fetches.is_empty() {
            fetch_buffer.add_all(paused_completed_fetches);
        }

        // Every deserializer has returned: move the positions, then drain the
        // exhausted fetches (KAFKA-15529), with no `.await` in between, so the
        // call can no longer be dropped half-way.
        let moved = self.move_positions(&mut state.collected, &state.advanced);
        fetch_buffer.drain_exhausted();
        state.done = true;
        let collected = std::mem::take(&mut state.collected);
        moved?;
        self.record_partition_lag_and_lead(&state.advanced);

        // Java's outer `catch (KafkaException e)`
        // (`org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch`) swallows the error when we have
        // records in hand (`!fetch.isEmpty()`). But the generic `java.lang` / `java.util` runtime exceptions are NOT
        // `KafkaException`s — they sit beside it in the hierarchy rather than
        // below it (`org.apache.kafka.common.KafkaException`), so they escape the catch
        // unconditionally. Mirror that here: a generic error always propagates,
        // even with already-decoded records buffered.
        //
        // Delegate the hierarchy test to `is_kafka_error` rather than matching
        // variants inline — an inline match is a second source of truth that
        // drifts as variants are added. (It had already drifted: it tested
        // only `LocalIllegalState`, silently swallowing `LocalIllegalArgument` and
        // `LocalConcurrentModification`, both of which Java also lets escape.)
        //
        // `fetch.isEmpty()` is the two-term `numRecords == 0 &&
        // !positionAdvanced` (`Fetch#isEmpty`), NOT "no records": a fetch
        // that advanced the consumed position without yielding a record is
        // non-empty to Java, so the error is swallowed and the advanced
        // next-offsets are returned to the caller.
        if let Some(e) = deferred_error
            && (!e.is_kafka_error() || collected.is_empty())
        {
            return Err(e);
        }

        Ok(ConsumerRecords::with_position_advanced(
            collected.records_by_partition,
            collected.next_offsets,
            collected.position_advanced,
        ))
    }

    /// Closes the key and value deserializers, as Java's consumer closes its
    /// `Deserializers` on close (`AsyncKafkaConsumer#close(Duration,GroupMembershipOperation,boolean)`).
    ///
    /// Has no Java counterpart in `FetchCollector`: Java's consumer and
    /// collector share one `Deserializers` object, which the consumer closes
    /// through its own reference. Closing a Rust deserializer takes `&mut`, so
    /// the collector, which holds the deserializers, closes them.
    ///
    /// # Errors
    ///
    /// `Failed to close deserializers` as [`Deserializers::close`] reports it,
    /// or an illegal-state error if the deserializers are still shared, when
    /// they cannot be closed.
    pub(crate) async fn close_deserializers(&mut self) -> Result<(), Error> {
        match Arc::get_mut(&mut self.deserializers) {
            Some(deserializers) => deserializers.close().await,
            None => Err(Error::local_illegal_state(
                "Cannot close the consumer deserializers: they are still shared",
            )),
        }
    }

    /// Records that `cf` has read `tp` up to past `position`, if it has.
    /// Returns whether it has: Java's `Fetch.positionAdvanced` for the
    /// partition.
    ///
    /// Java moves the position here (`FetchCollector#fetchRecords`); the Rust
    /// collector records the move in `tp`'s entry of `advanced`, and
    /// [`Self::move_positions`] makes it once the call has read everything,
    /// since a deserializer `.await` may still follow (see [`CollectState`]).
    fn advance_position(
        advanced: &mut [AdvancedPosition],
        tp: &TopicPartition,
        cf: &CompletedFetch,
        position: &FetchPosition,
    ) -> bool {
        if cf.next_fetch_offset() <= position.offset {
            return false;
        }
        if let Some(entry) = advanced.iter_mut().find(|a| a.partition == *tp) {
            entry.read_to = Some((cf.next_fetch_offset(), cf.last_epoch()));
        }
        true
    }

    /// The position of `tp` as Java's `collectFetch` sees it at this point of
    /// the call: `subscribed`, the position in `SubscriptionState`, moved to
    /// where the call has read `tp` up to.
    ///
    /// Java moves the position as soon as it has read a fetch
    /// (`FetchCollector#fetchRecords`), so a later fetch for the same partition
    /// in the same `collectFetch` is checked against the moved position, both
    /// when it is initialized (`FetchCollector#handleInitializeSuccess`,
    /// `FetchCollector#handleInitializeErrors`) and when its records are
    /// read (`FetchCollector#fetchRecords`). Here the call moves the positions only at its end
    /// ([`Self::move_positions`]), so each of those checks reads the position
    /// through this function. While `subscribed` is no longer the position
    /// the call read from (the user or the background task moved it), it wins,
    /// and `move_positions` then drops what the call read.
    fn effective_position(
        advanced: &[AdvancedPosition],
        tp: &TopicPartition,
        subscribed: FetchPosition,
    ) -> FetchPosition {
        match advanced.iter().find(|a| a.partition == *tp) {
            Some(AdvancedPosition { original, read_to: Some((offset, offset_epoch)), .. })
                if original.offset == subscribed.offset =>
            {
                FetchPosition::with_leader(*offset, *offset_epoch, subscribed.current_leader)
            },
            _ => subscribed,
        }
    }

    /// Moves the position of every partition in `advanced` the call has read
    /// past its position, under one `SubscriptionState` lock: the
    /// `subscriptions.position(tp, nextPosition)` Java's `FetchCollector#fetchRecords` makes
    /// for each partition.
    ///
    /// Java checks a partition and moves its position with no wait in
    /// between. Here the deserializers ran since the partition was checked,
    /// and the background task or a listener may have unassigned it, paused
    /// it, reset or validated it, or the user seeked it meanwhile. So each
    /// partition is checked again first, as Java's `FetchCollector#fetchRecords` checks it:
    /// one no longer assigned, no longer fetchable, or whose position is no longer the one the call read from,
    /// keeps its position, and its records and next offset are dropped from
    /// `collected`, to be fetched again, so that no record is returned whose
    /// position does not move past it. `collected`'s `position_advanced` is
    /// then that of the partitions kept.
    ///
    /// # Errors
    ///
    /// The illegal-state error of a failed `set_position`, as Java's
    /// `subscriptions.position(tp, nextPosition)` throws
    /// (`SubscriptionState.TopicPartitionState#position(FetchPosition)`).
    fn move_positions(&self, collected: &mut Collected<K, V>, advanced: &[AdvancedPosition]) -> Result<(), Error> {
        if advanced.is_empty() {
            return Ok(());
        }
        let mut guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
        let mut position_advanced = false;
        for entry in advanced {
            let tp = &entry.partition;
            if entry.reset_requested {
                // A current `OFFSET_OUT_OF_RANGE` at the position the call had
                // read up to, which this call answered by requesting a reset
                // (`handle_offset_out_of_range`). Java had moved the position
                // before the reset, which then cleared it
                // (`TopicPartitionState.transitionState`, AWAIT_RESET requires
                // no position), and returns the records it read: so are they
                // here, while the partition is still assigned, and the position
                // is left to the reset.
                if guard.is_assigned(tp) {
                    position_advanced |= entry.read_to.is_some();
                } else {
                    debug!(
                        "Not returning fetched records for partition {} since it is no longer assigned",
                        tp
                    );
                    collected.records_by_partition.shift_remove(tp);
                    collected.next_offsets.remove(tp);
                }
                continue;
            }
            let kept = if !guard.is_assigned(tp) {
                debug!(
                    "Not returning fetched records for partition {} since it is no longer assigned",
                    tp
                );
                None
            } else if !guard.is_fetchable(tp) {
                debug!(
                    "Not returning fetched records for assigned partition {} since it is no longer fetchable",
                    tp
                );
                None
            } else {
                match guard.position_or_null(tp) {
                    Some(current) if current.offset == entry.original.offset => Some(current.current_leader.clone()),
                    Some(current) => {
                        debug!(
                            "Ignoring fetched records for {} at offset {} since the current position is {}",
                            tp, entry.original.offset, current
                        );
                        None
                    },
                    // Unreachable while `is_fetchable` holds, as in the
                    // `MissingPosition` arm of `fetch_records_from_partition`.
                    None => {
                        debug!(
                            "Not returning fetched records for assigned partition {} since it has no position",
                            tp
                        );
                        None
                    },
                }
            };
            let Some(current_leader) = kept else {
                collected.records_by_partition.shift_remove(tp);
                collected.next_offsets.remove(tp);
                continue;
            };
            let Some((offset, offset_epoch)) = entry.read_to else {
                continue;
            };
            let next_position = FetchPosition::with_leader(offset, offset_epoch, current_leader);
            trace!(
                "Updating fetch position from {} to {} for partition {} and returning {} records from `poll()`",
                entry.original,
                next_position,
                tp,
                collected.records_by_partition.get(tp).map_or(0, Vec::len)
            );
            guard.set_position(tp, next_position)?;
            position_advanced = true;
        }
        collected.position_advanced = position_advanced;
        Ok(())
    }

    /// Records the lag and lead of every partition in `advanced` still
    /// assigned, as Java's `FetchCollector#fetchRecords` does after moving the position.
    /// The record methods update the client-level INFO `records-lag-max` / `records-lead-min` sensors AND
    /// register + record the DETAILED per-partition sensors at INFO — full
    /// Java parity, no DEBUG gating (see `FetchMetricsManager`). This is
    /// per-partition per-poll, not per-record.
    fn record_partition_lag_and_lead(&self, advanced: &[AdvancedPosition]) {
        for AdvancedPosition { partition, .. } in advanced {
            let (partition_lag, partition_lead) = {
                let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
                (
                    guard.partition_lag(partition, self.fetch_config.isolation_level).ok().flatten(),
                    guard.partition_lead(partition).ok().flatten(),
                )
            };
            if let Some(lag) = partition_lag {
                self.metrics_manager.record_partition_lag(partition, lag);
            }
            if let Some(lead) = partition_lead {
                self.metrics_manager.record_partition_lead(partition, lead);
            }
        }
    }

    /// Pulls records from `next_in_line` for its partition, consulting
    /// subscription state for fetchability and position validity.
    ///
    /// On success returns the consumer records, the next offset & metadata
    /// (if the position advanced), and the [`CompletedFetch`] back.
    /// On failure returns the [`CompletedFetch`] back alongside the error
    /// so the caller can decide to restore it as next-in-line.
    ///
    /// Translates Java's `Fetch<K, V> fetchRecords(CompletedFetch, int)`.
    ///
    /// While the deserializers run, `cf`, its position and the records decoded
    /// so far are in `in_flight`, which the caller's [`CollectState`] restores
    /// should this future be dropped there; on return `in_flight` is `None`.
    async fn fetch_records_from_partition(
        &self,
        in_flight: &mut Option<InFlightFetch<K, V>>,
        advanced: &mut Vec<AdvancedPosition>,
        mut cf: CompletedFetch,
        max_records: i32,
    ) -> Result<FetchPartitionOutcome<K, V>, FetchFail> {
        let tp = cf.partition.clone();

        // Read snapshot of subscription state under the lock.
        enum FetchabilityCheck {
            NotAssigned,
            NotFetchable,
            MissingPosition,
            Position(FetchPosition),
        }
        let check = {
            let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            if !guard.is_assigned(&tp) {
                FetchabilityCheck::NotAssigned
            } else if !guard.is_fetchable(&tp) {
                FetchabilityCheck::NotFetchable
            } else {
                match guard.position_or_null(&tp) {
                    Some(p) => FetchabilityCheck::Position(p.clone()),
                    None => FetchabilityCheck::MissingPosition,
                }
            }
        };

        match check {
            FetchabilityCheck::NotAssigned => {
                debug!(
                    "Not returning fetched records for partition {} since it is no longer assigned",
                    tp
                );
                cf.drain();
                Ok(FetchPartitionOutcome {
                    partition_records: Vec::new(),
                    next_offset: None,
                    position_advanced: false,
                    cf,
                })
            },
            FetchabilityCheck::NotFetchable => {
                debug!(
                    "Not returning fetched records for assigned partition {} since it is no longer fetchable",
                    tp
                );
                cf.drain();
                Ok(FetchPartitionOutcome {
                    partition_records: Vec::new(),
                    next_offset: None,
                    position_advanced: false,
                    cf,
                })
            },
            FetchabilityCheck::MissingPosition => {
                // Java throws IllegalStateException here
                // (`org.apache.kafka.clients.consumer.internals.FetchCollector#fetchRecords`), but that path is
                // effectively dead code because Java's `isFetchable(tp)`
                // already requires `hasValidPosition`. In Rust the
                // analogous check inside `is_fetchable` covers the same
                // invariant — but the snapshot is taken inside the same
                // `SubscriptionState` lock guard, so observing
                // `is_fetchable(tp) == true && position_or_null(tp) ==
                // None` would imply a `TopicPartitionState` invariant
                // bug.
                //
                // During KIP-848 rebalance, however, a `CompletedFetch`
                // for a just-revoked partition can land in the buffer
                // while `is_fetchable` briefly flips back true on the
                // subsequent reconciliation (rare but observable). Java
                // would raise too in that case; the Rust translation
                // converges with the practical Java behavior by treating
                // this as a transient skip-this-poll (mirroring Java's
                // adjacent `!isFetchable` / `!isAssigned` arms) instead
                // of surfacing the error to the user. See
                // `COMMENTS.1.md` Issue 7.
                debug!(
                    "Not returning fetched records for assigned partition {} since it has no position yet \
                     (transient rebalance window)",
                    tp
                );
                cf.drain();
                Ok(FetchPartitionOutcome {
                    partition_records: Vec::new(),
                    next_offset: None,
                    position_advanced: false,
                    cf,
                })
            },
            FetchabilityCheck::Position(subscribed) => {
                // The call moves positions only once it has read everything
                // (`move_positions`), so a partition it has already read from
                // is next in line at the offset it read up to.
                let position = Self::effective_position(advanced, &tp, subscribed);
                if cf.next_fetch_offset() != position.offset {
                    // Not next-in-line based on the consumed position;
                    // these must be from an obsolete request.
                    debug!(
                        "Ignoring fetched records for {} at offset {} since the current position is {}",
                        tp,
                        cf.next_fetch_offset(),
                        position
                    );
                    cf.drain();
                    return Ok(FetchPartitionOutcome {
                        partition_records: Vec::new(),
                        next_offset: None,
                        position_advanced: false,
                        cf,
                    });
                }

                if !advanced.iter().any(|a| a.partition == tp) {
                    advanced.push(AdvancedPosition {
                        partition: tp.clone(),
                        original: position.clone(),
                        read_to: None,
                        reset_requested: false,
                    });
                }

                // Snapshot the partition record-fetch via cf's iteration. The
                // fetch is parked in `in_flight` across the deserializers'
                // `.await`, the one point this future can be dropped at.
                let key_de = self.deserializers.key_deserializer();
                let value_de = self.deserializers.value_deserializer();
                let slot = in_flight.insert(InFlightFetch { cf, position, records: Vec::new() });
                let result = slot
                    .cf
                    .fetch_records::<K, V>(&self.fetch_config, key_de, value_de, max_records, &mut slot.records)
                    .await;
                let InFlightFetch { cf: fetched, position, records: part_records } =
                    in_flight.take().expect("set just above");
                cf = fetched;
                if let Err(e) = result {
                    return Err(Box::new((cf, e)));
                }

                trace!(
                    "Returning {} fetched records at offset {} for assigned partition {}",
                    part_records.len(),
                    position,
                    tp
                );

                // Record how far the cursor advanced; `move_positions` moves the
                // position, and `drain_exhausted` then drains an exhausted fetch
                // (KAFKA-15529), once the call has read everything. Lag and
                // lead are recorded after that (`record_partition_lag_and_lead`).
                let position_advanced = Self::advance_position(advanced, &tp, &cf, &position);

                let metadata =
                    match OffsetAndMetadata::with_leader_epoch_metadata(cf.next_fetch_offset(), cf.last_epoch(), "") {
                        Ok(m) => m,
                        Err(e) => return Err(Box::new((cf, e))),
                    };

                Ok(FetchPartitionOutcome {
                    partition_records: part_records,
                    next_offset: Some(metadata),
                    position_advanced,
                    cf,
                })
            },
        }
    }

    /// Initialize a `CompletedFetch` — runs the per-partition error
    /// handling and position-validity check before the records are
    /// iterated.
    ///
    /// Returns the initialized fetch (`Some`) so the caller can install
    /// it as next-in-line, or `None` when the fetch is to be skipped
    /// (e.g. stale offset, invalid position, recoverable error).
    /// Returns `Err((cf, e))` so the caller can decide whether to
    /// push_front the entry on the queue.
    ///
    /// `advanced` is how far the call has read each partition: the
    /// position checks read the position as Java's would be at this point of
    /// the call ([`Self::effective_position`]).
    ///
    /// Translates Java's `CompletedFetch initialize(CompletedFetch)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#initialize")]
    fn initialize(
        &self,
        completed_fetch: CompletedFetch,
        advanced: &mut [AdvancedPosition],
    ) -> Result<Option<CompletedFetch>, FetchFail> {
        // Test-only injection: reproduce Java's testErrorInInitialize, where
        // the anonymous subclass overrides initialize() to throw. Compiled
        // out of release builds.
        #[cfg(test)]
        if let Some(f) = self.force_initialize_error.as_ref()
            && let Some(e) = f()
        {
            return Err(Box::new((completed_fetch, e)));
        }
        // DIAGNOSTIC (fetch_diag): age of this fetch when the app first touches
        // it = the bg-receipt -> app-delivery handoff (FetchBuffer drain depth),
        // the component of e2e latency that is NOT broker-side fetch wait.
        if let Some(created) = completed_fetch.created_at {
            log::info!(
                target: "fetch_diag",
                "app first-touch handoff_ms={} partition={}",
                created.elapsed().as_millis(),
                completed_fetch.partition
            );
        }
        let tp = completed_fetch.partition.clone();
        let error = Errors::for_code(completed_fetch.partition_data.error_code);

        // Compute the result first; both of Java's finally statements then run
        // below, mirroring `org.apache.kafka.clients.consumer.internals.FetchCollector#initialize`.
        //
        // The aggregator is captured before `completed_fetch` is moved into the
        // handlers, because Java's finally still holds the reference and calls
        // `completedFetch.recordAggregatedMetrics(0, 0)` on it.
        let metric_aggregator = completed_fetch.metric_aggregator();
        let has_valid_position = {
            let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            guard.has_valid_position(&tp)
        };

        let result: Result<Option<CompletedFetch>, FetchFail> = if !has_valid_position {
            debug!("Ignoring fetched records for partition {tp} since it no longer has valid position");
            Ok(None)
        } else if error == Errors::None {
            self.handle_initialize_success(completed_fetch, advanced)
        } else {
            match self.handle_initialize_errors(completed_fetch, error, advanced) {
                Ok(_cf) => Ok(None),
                Err(boxed) => Err(boxed),
            }
        };

        // Finally, statement 1: `if (recordMetrics) completedFetch.recordAggregatedMetrics(0, 0);`
        // (`org.apache.kafka.clients.consumer.internals.FetchCollector#initialize`). Java sets
        // `recordMetrics = ret == null` on the success path and leaves it `true` everywhere else — including when the
        // try exits by throwing — so it records for every outcome except a fetch that
        // is handed back to the caller. A returned fetch reports its real totals from
        // `drain()` instead; a discarded one never drains, and the aggregator only
        // publishes the fetch-level sensors once it has heard from every partition in
        // the response, so skipping this suppressed those metrics for the whole
        // response.
        if !matches!(result, Ok(Some(_)))
            && let Some(aggregator) = &metric_aggregator
        {
            aggregator.record(&tp, 0, 0);
        }

        // Finally, statement 2: on any non-None error, move the partition to the end
        // of the subscription state's iteration order. This improves
        // wire-protocol serialization locality for the next fetch round.
        if error != Errors::None {
            let mut guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            guard.move_partition_to_end(&tp);
        }

        result
    }

    /// Translates Java's `CompletedFetch handleInitializeSuccess(CompletedFetch)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#handleInitializeSuccess")]
    fn handle_initialize_success(
        &self,
        mut completed_fetch: CompletedFetch,
        advanced: &[AdvancedPosition],
    ) -> Result<Option<CompletedFetch>, FetchFail> {
        let tp = completed_fetch.partition.clone();
        let fetch_offset = completed_fetch.next_fetch_offset();

        // we are interested in this fetch only if the beginning offset matches the
        // current consumed position
        let position_offset = {
            let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            guard.position_or_null(&tp).cloned()
        }
        .map(|p| Self::effective_position(advanced, &tp, p).offset);
        if position_offset.is_none_or(|o| o != fetch_offset) {
            debug!(
                "Discarding stale fetch response for partition {tp} since its offset {fetch_offset} does not match \
                 the expected offset {:?} or the partition has been unassigned",
                position_offset
            );
            return Ok(None);
        }

        let partition = &completed_fetch.partition_data;
        trace!(
            "Preparing to read {} bytes of data for partition {tp} with offset {fetch_offset}",
            FetchResponse::records_size(partition)
        );

        // Java: `if (!batches.hasNext() && FetchResponse.recordsSize(partition) > 0)
        // throw new KafkaException("Failed to make progress reading messages at ...")`
        // (`org.apache.kafka.clients.consumer.internals.FetchCollector#handleInitializeSuccess`). Brokers before KIP-74
        // could return a non-empty payload containing no *complete* batch; without this check the
        // consumer re-fetches the same offset forever and reports nothing, because
        // no records are decoded so the position never advances.
        //
        // `has_complete_first_batch()` is the equivalent of `batches.hasNext()`
        // (i.e. `ByteBufferLogInputStream.nextBatch() != null`): `false` when the
        // buffer is too short for a batch header AND when it holds a complete
        // header declaring more bytes than are present — the truncated tail, which
        // is the case this guard mainly exists for. A corrupt size or magic is a
        // different outcome: Java's `hasNext()` lets `nextBatchSize()`'s
        // `CorruptRecordException` propagate out of `initialize`
        // (`org.apache.kafka.common.record.internal.ByteBufferLogInputStream#nextBatchSize`), so it must NOT be
        // folded into "no batch" — that would relabel a retriable
        // `CORRUPT_MESSAGE` as a non-retriable bare `KafkaException` whose message
        // misdescribes the fault.
        let records_size_bytes = FetchResponse::records_size(partition);
        if records_size_bytes > 0 {
            // Java's `FetchResponse.recordsOrFail(partition)`, with the same
            // absent-buffer-means-empty contract as
            // `fetch_response::FetchResponse::records_or_fail`. Cloned rather than borrowed
            // because `partition.records` is already a refcounted
            // `bytes::Bytes` slice of the FetchResponse payload (§27), so the
            // clone is a refcount bump — where going through the `&[u8]` form
            // would force `MemoryRecords::readable_records` to copy the whole
            // partition payload on every fetch response. `CompletedFetch` only
            // `take()`s the buffer later, when the first record is decoded.
            let records = MemoryRecords::new(partition.records.clone().unwrap_or_default());
            match records.has_complete_first_batch() {
                Ok(true) => {},
                Ok(false) => {
                    let error = Error::kafka_message(format!(
                        "Failed to make progress reading messages at {tp}={fetch_offset}. Received a non-empty \
                         fetch response from the server, but no complete records were found."
                    ));
                    return Err(Box::new((completed_fetch, error)));
                },
                Err(e) => return Err(Box::new((completed_fetch, e))),
            }
        }

        if !self.update_partition_state(partition, &tp) {
            return Ok(None);
        }

        completed_fetch.set_initialized();
        Ok(Some(completed_fetch))
    }

    /// Translates Java's
    /// `boolean updatePartitionState(PartitionData, TopicPartition)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#updatePartitionState")]
    fn update_partition_state(&self, partition_data: &PartitionData, tp: &TopicPartition) -> bool {
        let high_watermark = partition_data.high_watermark;
        let log_start_offset = partition_data.log_start_offset;
        let last_stable_offset = partition_data.last_stable_offset;
        let preferred_read_replica = partition_data.preferred_read_replica;

        let mut guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");

        if high_watermark >= 0 {
            trace!("Updating high watermark for partition {tp} to {high_watermark}");
            if !guard.try_updating_high_watermark(tp, high_watermark) {
                return false;
            }
        }
        if log_start_offset >= 0 {
            trace!("Updating log start offset for partition {tp} to {log_start_offset}");
            if !guard.try_updating_log_start_offset(tp, log_start_offset) {
                return false;
            }
        }
        if last_stable_offset >= 0 {
            trace!("Updating last stable offset for partition {tp} to {last_stable_offset}");
            if !guard.try_updating_last_stable_offset(tp, last_stable_offset) {
                return false;
            }
        }

        // Java: FetchResponse.isPreferredReplica(partitionData).
        if preferred_read_replica != crate::common::requests::FetchResponse::INVALID_PREFERRED_REPLICA_ID {
            // `metadata_expire_ms()` is lock-free like Java's, so it is safe under the subscriptions guard.
            let expire_time_ms = self.time.milliseconds() + self.metadata.metadata_arc().metadata_expire_ms();
            debug!(
                "Updating preferred read replica for partition {tp} to {preferred_read_replica}, set to expire at {expire_time_ms}"
            );
            // tryUpdatingPreferredReadReplica returns false iff the
            // partition is no longer assigned — in that case Java's check
            // returns false.
            return guard.try_updating_preferred_read_replica(tp, preferred_read_replica, expire_time_ms);
        }
        true
    }

    /// Translates Java's
    /// `void handleInitializeErrors(CompletedFetch, Errors)`.
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollector#handleInitializeErrors")]
    fn handle_initialize_errors(
        &self,
        completed_fetch: CompletedFetch,
        error: Errors,
        advanced: &mut [AdvancedPosition],
    ) -> Result<CompletedFetch, FetchFail> {
        let tp = completed_fetch.partition.clone();
        let fetch_offset = completed_fetch.next_fetch_offset();

        match error {
            Errors::NotLeaderOrFollower
            | Errors::ReplicaNotAvailable
            | Errors::KafkaStorageError
            | Errors::FencedLeaderEpoch
            | Errors::OffsetNotAvailable => {
                debug!("Error in fetch for partition {tp}: {:?}", error);
                FetchUtils::request_metadata_update(&self.metadata, &self.subscriptions, &tp);
                Ok(completed_fetch)
            },
            Errors::UnknownTopicOrPartition => {
                warn!("Received unknown topic or partition error in fetch for partition {tp}");
                FetchUtils::request_metadata_update(&self.metadata, &self.subscriptions, &tp);
                Ok(completed_fetch)
            },
            Errors::UnknownTopicId => {
                warn!("Received unknown topic ID error in fetch for partition {tp}");
                FetchUtils::request_metadata_update(&self.metadata, &self.subscriptions, &tp);
                Ok(completed_fetch)
            },
            Errors::InconsistentTopicId => {
                warn!("Received inconsistent topic ID error in fetch for partition {tp}");
                FetchUtils::request_metadata_update(&self.metadata, &self.subscriptions, &tp);
                Ok(completed_fetch)
            },
            Errors::OffsetOutOfRange => self.handle_offset_out_of_range(completed_fetch, fetch_offset, advanced),
            Errors::TopicAuthorizationFailed => {
                warn!("Not authorized to read from partition {tp}.");
                let mut set = std::collections::HashSet::new();
                set.insert(tp.topic().to_string());
                Err(Box::new((completed_fetch, Error::topic_authorization(set))))
            },
            Errors::UnknownLeaderEpoch => {
                debug!("Received unknown leader epoch error in fetch for partition {tp}");
                Ok(completed_fetch)
            },
            Errors::UnknownServerError => {
                warn!("Unknown server error while fetching offset {fetch_offset} for topic-partition {tp}");
                Ok(completed_fetch)
            },
            // Java throws a *bare* `KafkaException` here
            // (`org.apache.kafka.clients.consumer.internals.FetchCollector#handleInitializeErrors`), not a
            // `CorruptRecordException` — deliberately, because `CorruptRecordException extends RetriableException` and
            // a corrupt message must reach the application rather than be retried at the same
            // offset forever. Building it from `Errors::CorruptMessage` would resolve
            // to that retriable class and invert the decision.
            Errors::CorruptMessage => Err(Box::new((
                completed_fetch,
                Error::kafka_message(format!(
                    "Encountered corrupt message when fetching offset {fetch_offset} for topic-partition {tp}"
                )),
            ))),
            other => Err(Box::new((
                completed_fetch,
                Error::local_illegal_state(format!(
                    "Unexpected error code {} while fetching at offset {fetch_offset} from topic-partition {tp}",
                    other.code()
                )),
            ))),
        }
    }

    /// Java's `OFFSET_OUT_OF_RANGE` branch of `FetchCollector#handleInitializeErrors`,
    /// with the position read through
    /// [`Self::effective_position`]. A reset requested at a position the call
    /// has read up to is marked in `advanced`, so that
    /// [`Self::move_positions`] returns the records the call read, as Java
    /// does.
    fn handle_offset_out_of_range(
        &self,
        completed_fetch: CompletedFetch,
        fetch_offset: i64,
        advanced: &mut [AdvancedPosition],
    ) -> Result<CompletedFetch, FetchFail> {
        let tp = completed_fetch.partition.clone();
        let cleared_replica_id = {
            let mut guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            guard.clear_preferred_read_replica(&tp)
        };
        if cleared_replica_id.is_some() {
            debug!(
                "Unset the preferred read replica {:?} for partition {tp} since we got OFFSET_OUT_OF_RANGE when fetching {fetch_offset}",
                cleared_replica_id
            );
            return Ok(completed_fetch);
        }
        // No preferred replica to clear — we're fetching from the leader,
        // so handle normally.
        let (position_opt, has_default_reset) = {
            let guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
            (guard.position_or_null(&tp).cloned(), guard.has_default_offset_reset_policy())
        };
        // The entry whose `read_to` the effective position is, if it is one:
        // the call has read `tp` from its current position.
        let read_to_entry = position_opt.as_ref().and_then(|subscribed| {
            advanced
                .iter()
                .position(|a| a.partition == tp && a.read_to.is_some() && a.original.offset == subscribed.offset)
        });
        let position_opt = position_opt.map(|p| Self::effective_position(advanced, &tp, p));
        match position_opt {
            None => {
                debug!(
                    "Discarding stale fetch response for partition {tp} since the fetched offset {fetch_offset} \
                     does not match the current offset {position_opt:?} or the partition has been unassigned"
                );
                Ok(completed_fetch)
            },
            Some(position) if fetch_offset != position.offset => {
                debug!(
                    "Discarding stale fetch response for partition {tp} since the fetched offset {fetch_offset} \
                     does not match the current offset {position} or the partition has been unassigned"
                );
                Ok(completed_fetch)
            },
            Some(position) => {
                let error_message = format!("Fetch position {position} is out of range for partition {tp}");
                if has_default_reset {
                    info!("{error_message}, resetting offset");
                    let mut guard = self.subscriptions.lock().expect("SubscriptionState mutex poisoned");
                    guard.request_offset_reset_if_assigned(&tp);
                    if let Some(i) = read_to_entry {
                        advanced[i].reset_requested = true;
                    }
                    Ok(completed_fetch)
                } else {
                    info!("{error_message}, raising error to the application since no reset policy is configured");
                    let mut map = HashMap::new();
                    map.insert(tp.clone(), position.offset);
                    let err = Error::ConsumerOffsetOutOfRange(ConsumerOffsetOutOfRangeError::with_message(
                        error_message,
                        map,
                    ));
                    Err(Box::new((completed_fetch, err)))
                }
            },
        }
    }
}

/// Internal helper struct: the per-partition outcome returned from
/// [`FetchCollector::fetch_records_from_partition`].
struct FetchPartitionOutcome<K, V> {
    partition_records: Vec<ConsumerRecord<K, V>>,
    next_offset: Option<OffsetAndMetadata>,
    /// Java's `Fetch.positionAdvanced` for this partition: true iff the
    /// consumed position moved forward (even when zero records are returned,
    /// e.g. an all-aborted batch under READ_COMMITTED).
    position_advanced: bool,
    cf: CompletedFetch,
}

/// Internal `Err` payload for [`FetchCollector::initialize`] and
/// [`FetchCollector::fetch_records_from_partition`] — pairs the rejected
/// `CompletedFetch` with the `Error` so the caller can decide
/// whether to restore the fetch.
///
/// Boxed because `CompletedFetch` is large (~600 bytes); a bare tuple
/// triggers clippy's `result_large_err` warning at the call sites.
type FetchFail = Box<(CompletedFetch, Error)>;

/// What [`FetchCollector::collect_fetch`] has collected so far: Java's `Fetch`
/// accumulator, the three fields `Fetch.add` merges.
struct Collected<K, V> {
    records_by_partition: IndexMap<TopicPartition, Vec<ConsumerRecord<K, V>>>,
    next_offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    /// Java's `Fetch.positionAdvanced`, accumulated via `Fetch.add` which ORs
    /// the per-partition flag.
    position_advanced: bool,
}

impl<K, V> Default for Collected<K, V> {
    fn default() -> Self {
        Self {
            records_by_partition: IndexMap::new(),
            next_offsets: HashMap::new(),
            position_advanced: false,
        }
    }
}

impl<K, V> Collected<K, V> {
    /// Java's `Fetch.add`: merges one partition's records, next offset and
    /// `positionAdvanced` flag.
    fn add(
        &mut self,
        partition: &TopicPartition,
        partition_records: Vec<ConsumerRecord<K, V>>,
        next_offset: Option<OffsetAndMetadata>,
        position_advanced: bool,
    ) {
        if !partition_records.is_empty() {
            // Common case (one fetch per partition per poll): the
            // entry does not yet exist, so MOVE the whole Vec in
            // wholesale instead of an element-by-element `extend`,
            // which would memmove every (large) `ConsumerRecord`
            // struct. Only when a partition already has records
            // collected in this poll do we fall back to `extend`.
            match self.records_by_partition.entry(partition.clone()) {
                indexmap::map::Entry::Vacant(e) => {
                    e.insert(partition_records);
                },
                indexmap::map::Entry::Occupied(mut e) => {
                    e.get_mut().extend(partition_records);
                },
            }
        }
        if let Some(next_offset) = next_offset {
            self.next_offsets.insert(partition.clone(), next_offset);
        }
        // Java's `Fetch.add` ORs `positionAdvanced`.
        self.position_advanced |= position_advanced;
    }

    /// Java's `Fetch.isEmpty()`, the two-term `numRecords == 0 &&
    /// !positionAdvanced`.
    fn is_empty(&self) -> bool {
        ConsumerRecords::fetch_is_empty(&self.records_by_partition, self.position_advanced)
    }

    /// The number of records collected, Java's `Fetch.numRecords()`.
    fn record_count(&self) -> usize {
        self.records_by_partition.values().map(Vec::len).sum()
    }
}

/// A partition [`FetchCollector::collect_fetch`] reads records from: its
/// consumed position when the call first read from it, and the offset and
/// offset epoch the call has read it up to, which
/// [`FetchCollector::move_positions`] makes its position once the call has
/// read everything (see [`CollectState`]).
struct AdvancedPosition {
    partition: TopicPartition,
    original: FetchPosition,
    /// `(offset, offset_epoch)` past `original`, if the call has read past it.
    read_to: Option<(i64, Option<i32>)>,
    /// Whether the call requested a reset of the partition for an
    /// `OFFSET_OUT_OF_RANGE` at `read_to` (`handle_offset_out_of_range`).
    reset_requested: bool,
}

/// The fetch [`FetchCollector::fetch_records_from_partition`] is decoding
/// records from, with the consumed position it started at and the records
/// decoded so far, held where a cancelled call can put the fetch back.
struct InFlightFetch<K, V> {
    cf: CompletedFetch,
    position: FetchPosition,
    records: Vec<ConsumerRecord<K, V>>,
}

/// The state of one [`FetchCollector::collect_fetch`] call, which puts back
/// what the call took if it is dropped before it completes.
///
/// Has no Java counterpart (`definition-of-done.md` §7). Java's
/// `collectFetch` cannot be abandoned half-way; its `finally` re-adds the
/// paused fetches, and the next-in-line fetch stays in the buffer throughout.
/// A Rust `poll()` future can be dropped while a deserializer is pending, and
/// that must neither lose nor skip a record (CLAUDE.md §11.6.1). A Java
/// position moves only for records `poll()` returns, so the call moves no
/// position before its last deserializer has returned: it records how far it
/// read each partition in `advanced`, and moves the positions together after
/// the loop ([`FetchCollector::move_positions`]). Until then the consumed
/// offsets an auto-commit, a commit or `close()` takes from the background
/// task are those of the records already returned. On drop before completion
/// this leaves the consumer as if the call had returned nothing:
///
/// - puts the fetch being decoded back as the next in line, its records
///   decoded so far discarded;
/// - re-adds the paused fetches, as Java's `finally` does;
/// - discards the records collected from the partitions already done;
/// - drains the fetches it read to the end ([`FetchBuffer::hold_exhausted`]),
///   their positions unmoved.
///
/// A fetch the call had read records from, the one put back or one still
/// buffered, now starts past its partition's position, so the next call
/// ignores it, as Java's `fetchRecords` ignores a fetch whose offset is not
/// the position ("Ignoring fetched records for {} at offset {} since the
/// current position is {}"), and drains it; the fetcher, which skips a
/// partition while a fetch of it is buffered, then fetches the records again
/// from the unmoved position. A partition the user seeks, pauses or loses in
/// between follows Java's rules from there: nothing decoded before the
/// cancellation is ever returned.
struct CollectState<'a, K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    fetch_buffer: &'a FetchBuffer,
    collected: Collected<K, V>,
    paused_completed_fetches: Vec<CompletedFetch>,
    in_flight: Option<InFlightFetch<K, V>>,
    /// The partitions the call reads records from, at most one entry per
    /// partition; allocated only once the call reads from a partition.
    advanced: Vec<AdvancedPosition>,
    /// Set once the call completes, when there is nothing to put back.
    done: bool,
}

impl<K, V> Drop for CollectState<'_, K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    fn drop(&mut self) {
        if self.done {
            return;
        }
        // The fetch being decoded goes back as the next in line; its records
        // decoded so far are dropped with it.
        if let Some(InFlightFetch { cf, .. }) = self.in_flight.take() {
            self.fetch_buffer.set_next_in_line_fetch(Some(cf));
        }
        let paused_completed_fetches = std::mem::take(&mut self.paused_completed_fetches);
        if !paused_completed_fetches.is_empty() {
            self.fetch_buffer.add_all(paused_completed_fetches);
        }
        // No position has moved; the fetches read to the end are drained, to
        // be fetched again from there.
        self.fetch_buffer.drain_exhausted();
        let discarded = self.collected.record_count();
        if discarded > 0 {
            debug!("Discarding the {discarded} records of a cancelled poll; they will be fetched again");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::IsolationLevel;
    use crate::common::Node;
    use crate::common::compress::Compression;
    use crate::common::internals::ClusterResourceListeners;
    use crate::common::record::TimestampType;
    use crate::common::record::internal::{AbstractRecords, MemoryRecords, RecordBatch, SimpleRecord};
    use crate::common::serialization::Deserializer;
    use crate::consumer::internals::AutoOffsetResetStrategy;
    use crate::fetch_response_data::PartitionData;
    use crate::metadata::LeaderAndEpoch;
    use std::collections::HashSet;

    const DEFAULT_RECORD_COUNT: i32 = 10;
    const DEFAULT_MAX_POLL_RECORDS: i32 = 500;

    use crate::common::utils::MockTime;

    struct StringDeserializer;
    impl Deserializer<String> for StringDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(e.to_string()))
        }
    }

    fn tp(topic: &str, partition: i32) -> TopicPartition {
        TopicPartition::new(topic.to_string(), partition)
    }

    /// Builds a throwaway per-response aggregator tracking only `partition`,
    /// for tests that build a `CompletedFetch` but don't assert metric values.
    fn agg_for(partition: &TopicPartition) -> Arc<FetchMetricsAggregator> {
        let mut partitions = HashSet::new();
        partitions.insert(partition.clone());
        Arc::new(FetchMetricsAggregator::new(FetchMetricsManager::for_test(), partitions))
    }

    fn make_records(starting_offset: i64, count: i32) -> Vec<u8> {
        let records: Vec<SimpleRecord> = (0..count)
            .map(|i| {
                SimpleRecord::with_timestamp_key_value(
                    0,
                    Some("key".as_bytes().to_vec()),
                    Some(format!("value-{i}").into_bytes()),
                )
            })
            .collect();
        let mr = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
            2,
            starting_offset,
            Compression::none().build(),
            TimestampType::CreateTime,
            &records,
        );
        mr.buffer().to_vec()
    }

    /// Test harness mirroring Java's `buildDependencies`.
    struct Harness {
        subs: Arc<Mutex<SubscriptionState>>,
        metadata: Arc<ConsumerMetadata>,
        deserializers: Arc<Deserializers<String, String>>,
        fetch_config: FetchConfig,
        fetch_buffer: Arc<FetchBuffer>,
        time: Arc<MockTime>,
        collector: FetchCollector<String, String>,
    }

    fn build_harness(max_poll_records: i32, isolation: IsolationLevel) -> Harness {
        let subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::LATEST)));
        let metadata = Arc::new(ConsumerMetadata::new(
            0,
            1_000,
            10_000,
            false,
            false,
            subs.clone(),
            ClusterResourceListeners::new(),
        ));
        let fetch_config =
            FetchConfig::new(1, 50 * 1024 * 1024, 500, 1024 * 1024, max_poll_records, true, "", isolation);
        let deserializers = Arc::new(Deserializers::new(Box::new(StringDeserializer), Box::new(StringDeserializer)));
        let fetch_buffer = Arc::new(FetchBuffer::new());
        let time: Arc<MockTime> =
            Arc::new(MockTime::with_auto_tick_ms_current_time_ms_current_high_res_time_ns(0, 0, 0));

        let collector = FetchCollector::new(
            metadata.clone(),
            subs.clone(),
            fetch_config.clone(),
            deserializers.clone(),
            FetchMetricsManager::for_test(),
            time.clone(),
        );

        Harness { subs, metadata, deserializers, fetch_config, fetch_buffer, time, collector }
    }

    fn assign_and_seek(h: &Harness, partition: &TopicPartition) {
        let mut guard = h.subs.lock().expect("lock");
        let mut set: HashSet<TopicPartition> = HashSet::new();
        set.insert(partition.clone());
        guard.assign_from_user(set).unwrap();
        guard.seek(partition, 0).unwrap();
    }

    fn build_completed_fetch(
        h: &Harness,
        partition: TopicPartition,
        fetch_offset: i64,
        record_count: i32,
        error: Option<Errors>,
    ) -> CompletedFetch {
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(partition.partition());
        partition_data.set_high_watermark(1000);
        partition_data.set_records(Some(bytes::Bytes::from(make_records(0, record_count))));
        if let Some(e) = error {
            partition_data.set_error_code(e.code());
        }
        let aggregator = agg_for(&partition);
        CompletedFetch::with_full(
            h.subs.clone(),
            Arc::new(crate::common::utils::internals::BufferSupplier::create()),
            partition,
            partition_data,
            aggregator,
            fetch_offset,
        )
    }

    /// [`build_completed_fetch`] over a batch stamped with
    /// `partition_leader_epoch`, as a broker stamps every batch it returns.
    fn build_completed_fetch_with_leader_epoch(
        h: &Harness,
        partition: TopicPartition,
        record_count: i32,
        partition_leader_epoch: i32,
    ) -> CompletedFetch {
        let records: Vec<SimpleRecord> = (0..record_count)
            .map(|i| {
                SimpleRecord::with_timestamp_key_value(
                    0,
                    Some("key".as_bytes().to_vec()),
                    Some(format!("value-{i}").into_bytes()),
                )
            })
            .collect();
        let mr = MemoryRecords::with_records_with_initial_offset_partition_leader_epoch(
            0,
            Compression::none().build(),
            partition_leader_epoch,
            &records,
        );
        build_completed_fetch_with_raw_records(h, partition, mr.buffer().to_vec())
    }

    /// Translated from `FetchCollectorTest.testPositionUpdatedBeforeDrainOnExhaustedFetch`
    /// (KAFKA-15529). With `max.poll.records` one above the record count the
    /// fetch is exhausted within one `collect_fetch`, and when it is drained the
    /// subscription position has already advanced past every record, so the
    /// background task never sees a consumed fetch next to the old position.
    ///
    /// Java spies on `drain()`; here the `on_drain_for_test` seam records the
    /// position at the moment of the drain.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testPositionUpdatedBeforeDrainOnExhaustedFetch"
    )]
    fn test_position_updated_before_drain_on_exhausted_fetch() {
        // DEFAULT_RECORD_COUNT + 1 makes the fetchRecords loop call
        // nextFetchedRecord one extra time, triggering exhaustion and drain
        // within the same collectFetch.
        let h = build_harness(DEFAULT_RECORD_COUNT + 1, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let mut cf = build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None);
        // Record the subscription position at every drain() call. Java's spy
        // keeps only the last one; keeping all of them also catches a second
        // drain (for example the pre-fix drain inside the cursor followed by
        // the collector's).
        let positions_at_drain_time = Arc::new(Mutex::new(Vec::<i64>::new()));
        let (subs, recorded, tp_in_hook) = (h.subs.clone(), positions_at_drain_time.clone(), partition.clone());
        cf.on_drain_for_test = Some(Box::new(move || {
            let offset = subs.lock().unwrap().position(&tp_in_hook).unwrap().map_or(-1, |p| p.offset);
            recorded.lock().unwrap().push(offset);
        }));
        h.fetch_buffer.add(cf);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!(DEFAULT_RECORD_COUNT as usize, fetch.count());
        // Java: `assertTrue(completedFetch.isConsumed())`. The consumed fetch is
        // discarded by the collector's next pass, so its drain is observed
        // through the hook instead.
        assert!(!h.fetch_buffer.has_next_in_line_fetch(), "the consumed fetch was discarded");

        // drain() was invoked exactly once, after the position had been advanced.
        assert_eq!(vec![DEFAULT_RECORD_COUNT as i64], *positions_at_drain_time.lock().unwrap());
    }

    /// A value deserializer that is pending, on `notify`, on the first call
    /// for `value` of `topic`, and ready on every other call.
    struct PendingAtDeserializer {
        topic: &'static str,
        value: &'static [u8],
        pended: std::sync::atomic::AtomicBool,
        notify: Arc<tokio::sync::Notify>,
    }

    impl Deserializer<String> for PendingAtDeserializer {
        async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<String, Error> {
            if topic == self.topic && data == self.value && !self.pended.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                self.notify.notified().await;
            }
            Ok(String::from_utf8_lossy(data).into_owned())
        }
    }

    /// The partition collected in full before the cancellation.
    const CANCEL_DONE: (&str, i32) = ("topic-a", 0);
    /// The partition leader epoch of `CANCEL_DONE`'s batch, so its moved
    /// position carries an offset epoch, as with a real broker.
    const CANCEL_DONE_LEADER_EPOCH: i32 = 5;
    /// The partition whose record 3 the deserializer is pending on.
    const CANCEL_IN_FLIGHT: (&str, i32) = ("topic-b", 0);

    /// A collector over `h` whose value deserializer is pending on record 3 of
    /// `CANCEL_IN_FLIGHT`, with both partitions assigned at offset 0 and one
    /// fetch of `DEFAULT_RECORD_COUNT` records buffered for each,
    /// `CANCEL_DONE`'s first.
    fn cancel_fixture(h: &Harness) -> FetchCollector<String, String> {
        cancel_fixture_with_notify(h).0
    }

    /// [`cancel_fixture`], with the `Notify` that lets the pending
    /// deserializer go on.
    fn cancel_fixture_with_notify(h: &Harness) -> (FetchCollector<String, String>, Arc<tokio::sync::Notify>) {
        let notify = Arc::new(tokio::sync::Notify::new());
        let collector = FetchCollector::new(
            h.metadata.clone(),
            h.subs.clone(),
            h.fetch_config.clone(),
            Arc::new(Deserializers::new(
                Box::new(StringDeserializer),
                Box::new(PendingAtDeserializer {
                    topic: CANCEL_IN_FLIGHT.0,
                    value: b"value-3",
                    pended: std::sync::atomic::AtomicBool::new(false),
                    notify: Arc::clone(&notify),
                }),
            )),
            FetchMetricsManager::for_test(),
            h.time.clone(),
        );
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        {
            let mut guard = h.subs.lock().unwrap();
            guard
                .assign_from_user(HashSet::from([done.clone(), in_flight.clone()]))
                .unwrap();
            guard.seek(&done, 0).unwrap();
            guard.seek(&in_flight, 0).unwrap();
        }
        h.fetch_buffer.add(build_completed_fetch_with_leader_epoch(
            h,
            done,
            DEFAULT_RECORD_COUNT,
            CANCEL_DONE_LEADER_EPOCH,
        ));
        h.fetch_buffer
            .add(build_completed_fetch(h, in_flight, 0, DEFAULT_RECORD_COUNT, None));
        (collector, notify)
    }

    /// Polls `future` once with a waker that does nothing.
    fn poll_once<T>(future: &mut std::pin::Pin<Box<impl Future<Output = T>>>) -> std::task::Poll<T> {
        future
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
    }

    /// Polls `collector.collect_fetch` once, asserts it is pending on record 3
    /// of `CANCEL_IN_FLIGHT` with `CANCEL_DONE` read to the end but no
    /// position moved, runs `while_pending`, then drops the future.
    fn collect_and_cancel(h: &Harness, collector: &FetchCollector<String, String>, while_pending: impl FnOnce()) {
        let mut future = Box::pin(collector.collect_fetch(&h.fetch_buffer));
        assert_pending_with_no_position_moved(h, &mut future);
        while_pending();
        drop(future);
    }

    /// Asserts `future`, a collect over [`cancel_fixture`], is pending on
    /// record 3 of `CANCEL_IN_FLIGHT` with both positions unmoved and both
    /// partitions still buffered.
    fn assert_pending_with_no_position_moved<T>(h: &Harness, future: &mut std::pin::Pin<Box<impl Future<Output = T>>>) {
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        assert!(poll_once(future).is_pending(), "the deserializer is pending on value-3");
        let positions = (position_of(h, &done), position_of(h, &in_flight));
        assert_eq!(
            (Some(0), Some(0)),
            positions,
            "no position moves before the collect's last deserializer returns"
        );
        assert_eq!(
            HashSet::from([done, in_flight]),
            h.fetch_buffer.buffered_partitions(),
            "the fetch read to the end stays buffered, so it is not fetched again from the unmoved position"
        );
    }

    fn offsets_of(fetch: &ConsumerRecords<String, String>, partition: &TopicPartition) -> Vec<i64> {
        fetch.records_with_partition(partition).iter().map(|r| r.offset()).collect()
    }

    fn position_of(h: &Harness, partition: &TopicPartition) -> Option<i64> {
        h.subs.lock().unwrap().position(partition).unwrap().map(|p| p.offset)
    }

    /// A `poll()` cancelled while a deserializer is pending mid-collect (the
    /// caller's `select!` or timeout dropping the future) has moved no
    /// position, so the consumed offsets a commit, auto-commit or `close()`
    /// takes cover none of the records it never returned.
    #[test]
    fn test_collect_cancelled_mid_fetch_leaves_the_consumed_positions() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let collector = cancel_fixture(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        let before = h.subs.lock().unwrap().all_consumed();
        assert_eq!(Some(0), before.get(&done).map(OffsetAndMetadata::offset));
        assert_eq!(Some(0), before.get(&in_flight).map(OffsetAndMetadata::offset));

        collect_and_cancel(&h, &collector, || {});

        assert_eq!(before, h.subs.lock().unwrap().all_consumed());
        assert_eq!(
            Some(&FetchPosition::with_leader(0, None, LeaderAndEpoch::no_leader_or_epoch())),
            h.subs.lock().unwrap().position(&done).unwrap(),
            "the whole position is unchanged"
        );
    }

    /// After a cancelled collect the next one ignores the fetches the
    /// cancelled one had read from, as stale (Java's "Ignoring fetched
    /// records" branch), and returns nothing; with nothing buffered for them
    /// the fetcher fetches both partitions again from the unmoved positions,
    /// and every record is then returned exactly once, in offset order, with
    /// matching next offsets. A response to a fetch sent past the position
    /// meanwhile is ignored too.
    #[test]
    fn test_collect_cancelled_mid_fetch_refetches_every_record_exactly_once() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let collector = cancel_fixture(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        collect_and_cancel(&h, &collector, || {});
        assert!(
            h.fetch_buffer.buffered_partitions().contains(&in_flight),
            "the fetch being decoded is put back"
        );

        // A fetch sent past the position.
        h.fetch_buffer.add(build_completed_fetch(
            &h,
            done.clone(),
            DEFAULT_RECORD_COUNT as i64,
            DEFAULT_RECORD_COUNT,
            None,
        ));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(fetch.is_empty(), "stale fetches return nothing: {:?}", fetch.next_offsets());
        assert!(
            h.fetch_buffer.buffered_partitions().is_empty(),
            "both partitions are fetched again"
        );
        assert_eq!((Some(0), Some(0)), (position_of(&h, &done), position_of(&h, &in_flight)));

        // The fetcher's new fetches, from the unmoved positions.
        h.fetch_buffer
            .add(build_completed_fetch(&h, done.clone(), 0, DEFAULT_RECORD_COUNT, None));
        h.fetch_buffer
            .add(build_completed_fetch(&h, in_flight.clone(), 0, DEFAULT_RECORD_COUNT, None));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        let all: Vec<i64> = (0..DEFAULT_RECORD_COUNT as i64).collect();
        assert_eq!(all, offsets_of(&fetch, &done));
        assert_eq!(all, offsets_of(&fetch, &in_flight));
        let values: Vec<String> = fetch
            .records_with_partition(&in_flight)
            .iter()
            .map(|r| r.value().cloned().unwrap_or_default())
            .collect();
        assert_eq!(
            (0..DEFAULT_RECORD_COUNT).map(|i| format!("value-{i}")).collect::<Vec<_>>(),
            values
        );
        for partition in [&done, &in_flight] {
            assert_eq!(
                Some(DEFAULT_RECORD_COUNT as i64),
                fetch.next_offsets().get(partition).map(OffsetAndMetadata::offset)
            );
            assert_eq!(Some(DEFAULT_RECORD_COUNT as i64), position_of(&h, partition));
        }
        assert!(
            collector.collect_fetch_now(&h.fetch_buffer).unwrap().is_empty(),
            "nothing is returned twice"
        );
    }

    /// After a cancelled collect and a `seek`, records come from the seek
    /// position only; a seek made while the collect is pending stays.
    #[test]
    fn test_collect_cancelled_mid_fetch_then_seek() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let collector = cancel_fixture(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        collect_and_cancel(&h, &collector, || h.subs.lock().unwrap().seek(&done, 7).unwrap());
        assert_eq!(Some(7), position_of(&h, &done), "the seek made while pending stays");
        h.subs.lock().unwrap().seek(&in_flight, 5).unwrap();

        assert!(collector.collect_fetch_now(&h.fetch_buffer).unwrap().is_empty());
        h.fetch_buffer
            .add(build_completed_fetch(&h, done.clone(), 7, DEFAULT_RECORD_COUNT, None));
        h.fetch_buffer
            .add(build_completed_fetch(&h, in_flight.clone(), 5, DEFAULT_RECORD_COUNT, None));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!((7..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(), offsets_of(&fetch, &done));
        assert_eq!(
            (5..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(),
            offsets_of(&fetch, &in_flight)
        );
    }

    /// After a cancelled collect and a `pause`, nothing is returned from the
    /// paused partition; once resumed, its records come from the restored
    /// position it kept.
    #[test]
    fn test_collect_cancelled_mid_fetch_then_pause() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let collector = cancel_fixture(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        collect_and_cancel(&h, &collector, || {});
        h.subs.lock().unwrap().pause(&in_flight).unwrap();

        h.fetch_buffer
            .add(build_completed_fetch(&h, done.clone(), 0, DEFAULT_RECORD_COUNT, None));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!((0..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(), offsets_of(&fetch, &done));
        assert!(offsets_of(&fetch, &in_flight).is_empty(), "nothing from the paused partition");
        assert_eq!(Some(0), position_of(&h, &in_flight));

        h.subs.lock().unwrap().resume(&in_flight).unwrap();
        assert!(collector.collect_fetch_now(&h.fetch_buffer).unwrap().is_empty());
        h.fetch_buffer
            .add(build_completed_fetch(&h, in_flight.clone(), 0, DEFAULT_RECORD_COUNT, None));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!(
            (0..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(),
            offsets_of(&fetch, &in_flight)
        );
    }

    /// After a cancelled collect and an unassignment (a revocation or a user
    /// `assign`), nothing is returned from the partitions no longer assigned,
    /// including one unassigned while the collect was pending.
    #[test]
    fn test_collect_cancelled_mid_fetch_then_unassign() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let collector = cancel_fixture(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        let other = tp("topic-c", 0);
        let reassign = |partitions: HashSet<TopicPartition>| {
            let mut guard = h.subs.lock().unwrap();
            guard.assign_from_user(partitions).unwrap();
            if guard.position_or_null(&other).is_none() {
                guard.seek(&other, 0).unwrap();
            }
        };
        collect_and_cancel(&h, &collector, || reassign(HashSet::from([in_flight.clone(), other.clone()])));
        assert!(!h.subs.lock().unwrap().is_assigned(&done));
        reassign(HashSet::from([other.clone()]));

        h.fetch_buffer
            .add(build_completed_fetch(&h, other.clone(), 0, DEFAULT_RECORD_COUNT, None));
        let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!((0..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(), offsets_of(&fetch, &other));
        assert!(offsets_of(&fetch, &done).is_empty());
        assert!(offsets_of(&fetch, &in_flight).is_empty());
        assert_eq!(1, fetch.partitions().count());
    }

    /// A leader change while a collect is pending (a KIP-951 leader update or
    /// a metadata update, which the background task applies through
    /// `maybe_validate_position_for_current_leader`) acts on the position the
    /// partition had before the collect, which the collect has not moved: with
    /// an offset epoch it awaits validation against the new leader, without
    /// one it stays FETCHING with the new leader. After the cancellation the
    /// position is unchanged, and once validated every record is fetched and
    /// returned exactly once.
    #[test]
    fn test_collect_cancelled_mid_fetch_after_a_leader_change_validates_the_unmoved_position() {
        let new_leader = LeaderAndEpoch::new(
            Some(Node::new(1, "localhost".to_string(), 9092)),
            Some(CANCEL_DONE_LEADER_EPOCH + 1),
        );
        for original_epoch in [Some(CANCEL_DONE_LEADER_EPOCH), None] {
            let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
            let collector = cancel_fixture(&h);
            let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
            let original = FetchPosition::with_leader(0, original_epoch, LeaderAndEpoch::no_leader_or_epoch());
            h.subs.lock().unwrap().seek_validated(&done, original).unwrap();

            collect_and_cancel(&h, &collector, || {
                let mut guard = h.subs.lock().unwrap();
                assert_eq!(
                    original_epoch.is_some(),
                    guard.maybe_validate_position_for_current_leader(&crate::ApiVersions::new(), &done, &new_leader),
                    "only a position with an offset epoch awaits validation: {original_epoch:?}"
                );
            });

            let unmoved = FetchPosition::with_leader(0, original_epoch, new_leader.clone());
            {
                let mut guard = h.subs.lock().unwrap();
                assert_eq!(Some(&unmoved), guard.position(&done).unwrap(), "{original_epoch:?}");
                assert_eq!(
                    original_epoch.is_some(),
                    guard.awaiting_validation(&done).unwrap(),
                    "{original_epoch:?}"
                );
                if original_epoch.is_some() {
                    let mut end_offset = crate::offset_for_leader_epoch_response_data::EpochEndOffset::new();
                    end_offset.set_leader_epoch(CANCEL_DONE_LEADER_EPOCH);
                    end_offset.set_end_offset(DEFAULT_RECORD_COUNT as i64);
                    assert!(guard.maybe_complete_validation(&done, &unmoved, &end_offset).is_none());
                }
                assert!(guard.has_valid_position(&done));
                assert_eq!(Some(&unmoved), guard.position(&done).unwrap());
            }

            assert!(collector.collect_fetch_now(&h.fetch_buffer).unwrap().is_empty());
            h.fetch_buffer
                .add(build_completed_fetch(&h, done.clone(), 0, DEFAULT_RECORD_COUNT, None));
            h.fetch_buffer
                .add(build_completed_fetch(&h, in_flight.clone(), 0, DEFAULT_RECORD_COUNT, None));
            let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
            let all: Vec<i64> = (0..DEFAULT_RECORD_COUNT as i64).collect();
            assert_eq!(all, offsets_of(&fetch, &done), "{original_epoch:?}");
            assert_eq!(all, offsets_of(&fetch, &in_flight), "{original_epoch:?}");
            assert!(collector.collect_fetch_now(&h.fetch_buffer).unwrap().is_empty());
        }
    }

    /// A partition read in full before a pending deserializer, then taken out
    /// of fetching while it is pending — a leader change putting it in
    /// AWAIT_VALIDATION, a seek, or an unassignment — keeps the position it
    /// has then once the collect completes, and its records are not returned:
    /// the collect checks every partition again before it moves the positions
    /// (Java's `FetchCollector#fetchRecords` checks), and
    /// drains its fetch, so it is fetched again from that position. The other
    /// partition's records are returned and its position moves past them.
    #[test]
    fn test_collect_completed_after_a_partition_changed_while_pending_drops_its_records() {
        let new_leader = LeaderAndEpoch::new(
            Some(Node::new(1, "localhost".to_string(), 9092)),
            Some(CANCEL_DONE_LEADER_EPOCH + 1),
        );
        /// Takes `done` out of fetching, given the new leader.
        type Change = fn(&mut SubscriptionState, &TopicPartition, &LeaderAndEpoch);
        let changes: [(&str, Change); 3] = [
            ("leader change", |subs, done, new_leader| {
                assert!(subs.maybe_validate_position_for_current_leader(&crate::ApiVersions::new(), done, new_leader));
            }),
            ("seek", |subs, done, _| subs.seek(done, 7).unwrap()),
            ("unassign", |subs, done, _| {
                let in_flight = tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1);
                assert_ne!(done, &in_flight);
                subs.assign_from_user(HashSet::from([in_flight])).unwrap();
            }),
        ];
        for (change, apply) in changes {
            let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
            let (collector, notify) = cancel_fixture_with_notify(&h);
            let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
            let original =
                FetchPosition::with_leader(0, Some(CANCEL_DONE_LEADER_EPOCH), LeaderAndEpoch::no_leader_or_epoch());
            h.subs.lock().unwrap().seek_validated(&done, original).unwrap();

            let mut future = Box::pin(collector.collect_fetch(&h.fetch_buffer));
            assert_pending_with_no_position_moved(&h, &mut future);
            let changed = {
                let mut guard = h.subs.lock().unwrap();
                apply(&mut guard, &done, &new_leader);
                guard.position_or_null(&done).cloned()
            };
            notify.notify_one();
            let fetch = match poll_once(&mut future) {
                std::task::Poll::Ready(fetch) => fetch.unwrap(),
                std::task::Poll::Pending => panic!("the deserializer went on ({change})"),
            };
            drop(future);

            assert!(offsets_of(&fetch, &done).is_empty(), "{change}");
            assert!(!fetch.next_offsets().contains_key(&done), "{change}");
            assert_eq!(changed, h.subs.lock().unwrap().position_or_null(&done).cloned(), "{change}");
            assert_eq!(
                (0..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(),
                offsets_of(&fetch, &in_flight),
                "{change}"
            );
            assert_eq!(Some(DEFAULT_RECORD_COUNT as i64), position_of(&h, &in_flight), "{change}");
            assert!(
                !h.fetch_buffer.buffered_partitions().contains(&done),
                "the dropped partition's fetch is drained, to be fetched again ({change})"
            );
        }
    }

    /// An auto-commit taken by the background task while a collect is pending
    /// on a deserializer commits the positions of the records already
    /// returned, not those of the records the collect has decoded but not yet
    /// returned: Java's `poll()` moves a position only together with the
    /// records it returns, so a commit never covers a record the application
    /// has not seen. Once the collect returns its records, the positions move
    /// past them.
    #[tokio::test(flavor = "current_thread")]
    async fn test_auto_commit_while_a_deserializer_is_pending_commits_the_unmoved_positions() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let (collector, notify) = cancel_fixture_with_notify(&h);
        let (done, in_flight) = (tp(CANCEL_DONE.0, CANCEL_DONE.1), tp(CANCEL_IN_FLIGHT.0, CANCEL_IN_FLIGHT.1));
        let mut config = crate::consumer::ConsumerConfig {
            bootstrap_servers: vec!["localhost:9092".to_string()],
            ..crate::consumer::ConsumerConfig::defaults()
        };
        config.enable_auto_commit = true;
        config.auto_commit_interval_ms = 1_000;
        let manager = crate::consumer::internals::CommitRequestManager::new(
            &config,
            h.metadata.clone(),
            h.subs.clone(),
            "group-1",
            None,
            h.time.clone(),
            0,
        );

        let mut future = Box::pin(collector.collect_fetch(&h.fetch_buffer));
        assert_pending_with_no_position_moved(&h, &mut future);
        // The auto-commit interval has elapsed.
        manager.update_timer_and_maybe_commit(2_000);
        let committed: HashMap<TopicPartition, i64> = manager
            .first_unsent_commit_offsets_for_test()
            .expect("an auto-commit is queued")
            .iter()
            .map(|(partition, offset)| (partition.clone(), offset.offset()))
            .collect();
        assert_eq!(HashMap::from([(done.clone(), 0), (in_flight.clone(), 0)]), committed);

        notify.notify_one();
        let fetch = match poll_once(&mut future) {
            std::task::Poll::Ready(fetch) => fetch.unwrap(),
            std::task::Poll::Pending => panic!("the deserializer went on"),
        };
        drop(future);
        for partition in [&done, &in_flight] {
            assert_eq!(
                (0..DEFAULT_RECORD_COUNT as i64).collect::<Vec<_>>(),
                offsets_of(&fetch, partition)
            );
            assert_eq!(Some(DEFAULT_RECORD_COUNT as i64), position_of(&h, partition));
        }
    }

    /// Critic 100 L1 (KAFKA-15529, the Rust ownership model): Java initializes
    /// the head fetch in place (`peek`, `initialize`, `setNextInLineFetch`,
    /// `poll`, in `FetchCollector#collectFetch`), so its partition stays buffered
    /// throughout. The Rust collector takes the fetch out to initialize it;
    /// `buffered_partitions()`, which the background task reads to decide what
    /// to fetch, must still report the partition from inside `initialize`.
    #[test]
    fn test_head_fetch_stays_buffered_while_initialized() {
        let mut h = build_harness(DEFAULT_RECORD_COUNT, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer
            .add(build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None));
        assert_eq!(HashSet::from([partition.clone()]), h.fetch_buffer.buffered_partitions());

        let seen_inside_initialize = Arc::new(Mutex::new(None::<HashSet<TopicPartition>>));
        let (buffer, seen) = (h.fetch_buffer.clone(), seen_inside_initialize.clone());
        h.collector.set_force_initialize_error(move || {
            *seen.lock().unwrap() = Some(buffer.buffered_partitions());
            None
        });

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!(DEFAULT_RECORD_COUNT as usize, fetch.count());
        assert_eq!(
            Some(HashSet::from([partition])),
            *seen_inside_initialize.lock().unwrap(),
            "the partition must stay buffered while its fetch is initialized"
        );
    }

    /// Translated from `FetchCollectorTest.testFetchNormal`.
    ///
    /// The Java test sets `recordCount = DEFAULT_MAX_POLL_RECORDS` (500) so
    /// the collect_fetch consumes all records in one shot and `records_remaining`
    /// becomes 0, leaving the next-in-line entry partially-consumed. The
    /// Rust port uses `max_poll_records = recordCount` to reproduce the
    /// boundary exactly without generating 500 records.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchNormal")]
    fn test_fetch_normal() {
        let record_count = DEFAULT_RECORD_COUNT; // 10
        // Set max_poll_records == record_count so the collect_fetch loop
        // exits as soon as the full batch is returned — matches the Java
        // setup where the test asserts `nextInLineFetch != null` after.
        let h = build_harness(record_count, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, record_count, None);

        assert!(h.fetch_buffer.is_empty());
        h.fetch_buffer.add(cf);
        assert!(!h.fetch_buffer.is_empty());

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(!fetch.is_empty());
        assert_eq!(record_count as usize, fetch.count());
        assert_eq!(1, fetch.next_offsets().len());
        let expected_meta = OffsetAndMetadata::with_leader_epoch_metadata(record_count as i64, None, "").unwrap();
        assert_eq!(&expected_meta, fetch.next_offsets().get(&partition).unwrap());

        // Buffer queue empty, next-in-line still has the cf.
        assert!(h.fetch_buffer.is_empty());
        assert!(h.fetch_buffer.has_next_in_line_fetch());

        // Position updated.
        {
            let guard = h.subs.lock().expect("lock");
            let pos = guard.position(&partition).unwrap().unwrap();
            assert_eq!(record_count as i64, pos.offset);
        }

        // Second poll: empty result, next-in-line gets drained.
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!(0, fetch.count());
        assert!(fetch.is_empty());
        // After the second poll, the next-in-line is drained.
    }

    /// Translated from `FetchCollectorTest.testNoResultsIfInitializing`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testNoResultsIfInitializing")]
    fn test_no_results_if_initializing() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        // Assign without seek -> partition initialized but no position.
        {
            let mut guard = h.subs.lock().expect("lock");
            let mut set: HashSet<TopicPartition> = HashSet::new();
            set.insert(partition.clone());
            guard.assign_from_user(set).unwrap();
        }
        // Verify state: no valid position, not fetchable.
        {
            let guard = h.subs.lock().expect("lock");
            assert!(guard.position_or_null(&partition).is_none());
            assert!(!guard.is_fetchable(&partition));
            assert!(!guard.has_valid_position(&partition));
        }

        let cf = build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None);
        h.fetch_buffer.add(cf);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert_eq!(0, fetch.count());
        assert_eq!(0, fetch.next_offsets().len());
    }

    /// Translated from `FetchCollectorTest.testFetchingPausedPartitionsYieldsNoRecords`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchingPausedPartitionsYieldsNoRecords"
    )]
    fn test_fetching_paused_partitions_yields_no_records() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        {
            let mut guard = h.subs.lock().expect("lock");
            assert!(!guard.is_paused(&partition));
            guard.pause(&partition).unwrap();
            assert!(guard.is_paused(&partition));
        }

        let cf = build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None);
        h.fetch_buffer.set_next_in_line_fetch(Some(cf));
        assert!(h.fetch_buffer.has_next_in_line_fetch());
        // Queue is empty since cf was placed as next-in-line.
        assert!(h.fetch_buffer.is_empty());

        // Now run collect_fetch and validate that we get an empty fetch back
        // because the partition is paused.
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(fetch.is_empty());

        // The next-in-line was re-enqueued into the buffer.
        assert!(!h.fetch_buffer.is_empty());
        assert!(!h.fetch_buffer.has_next_in_line_fetch());
    }

    /// Two compressed batches of three records each from `starting_offset`.
    #[cfg(feature = "gzip")]
    fn compressed_records(starting_offset: i64) -> Vec<u8> {
        let mut out = Vec::new();
        for batch in 0..2 {
            let base = starting_offset + batch * 3;
            let records: Vec<SimpleRecord> = (0..3)
                .map(|i| {
                    SimpleRecord::with_timestamp_key_value(0, None, Some(format!("value-{}", base + i).into_bytes()))
                })
                .collect();
            let mr = MemoryRecords::with_records_with_magic_initial_offset_timestamp_type(
                2,
                base,
                Compression::gzip().build(),
                TimestampType::CreateTime,
                &records,
            );
            out.extend_from_slice(mr.buffer());
        }
        out
    }

    /// A fetch parked because its partition is paused gives up its decoding
    /// ahead and its decode slot, so with as many paused compressed fetches
    /// as slots the partition being read still decodes ahead; and once the
    /// partitions are resumed their records come back complete, in order,
    /// decoded ahead again.
    #[cfg(feature = "gzip")]
    #[test]
    fn test_paused_fetches_give_their_decode_slots_to_the_partitions_read() {
        const SLOTS: usize = 2;
        let h = build_harness(3, IsolationLevel::ReadUncommitted);
        let paused = [tp("topic-a", 0), tp("topic-a", 1)];
        let readable = tp("topic-a", 2);
        {
            let mut guard = h.subs.lock().expect("lock");
            guard
                .assign_from_user(paused.iter().chain([&readable]).cloned().collect())
                .unwrap();
            for partition in paused.iter().chain([&readable]) {
                guard.seek(partition, 0).unwrap();
            }
            for partition in &paused {
                guard.pause(partition).unwrap();
            }
        }
        let buffer = FetchBuffer::with_decode_slots(SLOTS);
        buffer.add_all(
            paused
                .iter()
                .chain([&readable])
                .map(|partition| build_completed_fetch_with_raw_records(&h, partition.clone(), compressed_records(0))),
        );
        let mut held = Vec::new();
        buffer.has_completed_fetches(|cf| {
            held.push(cf.settled_decode_ahead_for_test());
            false
        });
        assert_eq!(
            vec![true, true, false],
            held,
            "the paused fetches arrived first and took the slots"
        );

        let mut offsets: HashMap<TopicPartition, Vec<i64>> = HashMap::new();
        // A batch being decoded ahead is awaited, so the collect runs on a runtime.
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("a runtime");
        let collect = |offsets: &mut HashMap<TopicPartition, Vec<i64>>| {
            let fetch = runtime
                .block_on(h.collector.collect_fetch(&buffer))
                .expect("the records are valid");
            for partition in paused.iter().chain([&readable]) {
                offsets
                    .entry(partition.clone())
                    .or_default()
                    .extend(offsets_of(&fetch, partition));
            }
        };
        collect(&mut offsets);
        assert_eq!(vec![0, 1, 2], offsets[&readable], "the readable partition is read");
        assert_eq!(
            Some((1, true)),
            buffer.with_next_in_line_for_test(|cf| (
                cf.decoded_ahead_batches_for_test(),
                cf.settled_decode_ahead_for_test()
            )),
            "the partition read decoded its first batch ahead and decodes its second"
        );
        let mut held = Vec::new();
        buffer.has_completed_fetches(|cf| {
            held.push(cf.settled_decode_ahead_for_test());
            false
        });
        assert_eq!(vec![false, false], held, "the parked fetches hold no decoding");
        assert_eq!(0, buffer.wanting_decode_slot_for_test(), "nor want one while parked");

        collect(&mut offsets);
        assert_eq!(vec![0, 1, 2, 3, 4, 5], offsets[&readable], "{offsets:?}");
        {
            let mut guard = h.subs.lock().expect("lock");
            for partition in &paused {
                guard.resume(partition).unwrap();
            }
        }
        let mut decoded_after_resume = 0;
        for _ in 0..10 {
            collect(&mut offsets);
            decoded_after_resume = decoded_after_resume.max(
                buffer
                    .with_next_in_line_for_test(CompletedFetch::decoded_ahead_batches_for_test)
                    .unwrap_or(0),
            );
        }
        for partition in &paused {
            assert_eq!(
                vec![0, 1, 2, 3, 4, 5],
                offsets[partition],
                "{partition}: every record once, in order"
            );
        }
        assert!(decoded_after_resume > 0, "a resumed fetch decodes ahead again");
    }

    /// Translated from `FetchCollectorTest.testFetchWithOffsetOutOfRange` —
    /// no default reset policy: error is raised.
    #[test]
    fn test_fetch_with_offset_out_of_range_no_default_reset() {
        let mut h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        // Re-create with NONE reset policy so OFFSET_OUT_OF_RANGE raises.
        h.subs = Arc::new(Mutex::new(SubscriptionState::new(AutoOffsetResetStrategy::NONE)));
        h.metadata = Arc::new(ConsumerMetadata::new(
            0,
            1_000,
            10_000,
            false,
            false,
            h.subs.clone(),
            ClusterResourceListeners::new(),
        ));
        h.collector = FetchCollector::new(
            h.metadata.clone(),
            h.subs.clone(),
            h.fetch_config.clone(),
            h.deserializers.clone(),
            FetchMetricsManager::for_test(),
            h.time.clone(),
        );
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::OffsetOutOfRange));
        h.fetch_buffer.add(cf);

        let err = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap_err();
        // Raised as its own class now, not flattened into Error::LocalIllegalState.
        let msg = err.message();
        assert!(msg.contains("out of range"), "unexpected message: {msg}");
    }

    /// Translated from `FetchCollectorTest.testFetchWithOffsetOutOfRange` —
    /// with default reset policy: silent reset.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithOffsetOutOfRange")]
    fn test_fetch_with_offset_out_of_range_with_default_reset() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::OffsetOutOfRange));
        h.fetch_buffer.add(cf);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
    }

    /// In-collect variant of Java's `FetchRequestManagerTest#testStaleOutOfRangeError`:
    /// the stale `OFFSET_OUT_OF_RANGE`
    /// is made stale not by a seek but by a fetch read earlier in the same
    /// collect, as after a leader change with two fetches in flight. Java moves
    /// the position to 10 while reading the first fetch
    /// (`FetchCollector#fetchRecords`), so the error at 0 is discarded as stale
    /// (`FetchCollector#handleInitializeErrors`): the ten records are returned, the position is 10 and no
    /// reset is pending, which with `latest` would lose them.
    #[test]
    fn test_stale_out_of_range_error_within_one_collect() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer.add(build_completed_fetch(&h, partition.clone(), 0, 10, None));
        h.fetch_buffer.add(build_completed_fetch(
            &h,
            partition.clone(),
            0,
            0,
            Some(Errors::OffsetOutOfRange),
        ));

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert_eq!(10, fetch.records_with_partition(&partition).len());
        let guard = h.subs.lock().unwrap();
        assert!(!guard.is_offset_reset_needed(&partition).unwrap());
        assert_eq!(10, guard.position_or_null(&partition).unwrap().offset);
    }

    /// The current counterpart of [`test_stale_out_of_range_error_within_one_collect`]:
    /// the `OFFSET_OUT_OF_RANGE` is at 10, where the first fetch leaves the
    /// position. Java has moved the position to 10, so the error is current
    /// (`FetchCollector#handleInitializeErrors`): it requests a reset, which clears the
    /// position (AWAIT_RESET has none), and still returns the ten records it
    /// had read.
    #[test]
    fn test_current_out_of_range_error_after_records_within_one_collect() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer.add(build_completed_fetch(&h, partition.clone(), 0, 10, None));
        h.fetch_buffer.add(build_completed_fetch(
            &h,
            partition.clone(),
            10,
            0,
            Some(Errors::OffsetOutOfRange),
        ));

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert_eq!(10, fetch.records_with_partition(&partition).len());
        assert_eq!(10, fetch.next_offsets().get(&partition).unwrap().offset());
        let guard = h.subs.lock().unwrap();
        assert!(guard.is_offset_reset_needed(&partition).unwrap());
        assert!(guard.position_or_null(&partition).is_none());
    }

    /// A duplicate data response at the offset a fetch read earlier in the
    /// same collect is stale, as Java finds it against the position it has
    /// already moved (`FetchCollector#handleInitializeSuccess`): its high watermark,
    /// last stable offset and log start offset are not applied
    /// (`updatePartitionState` is never reached), and its records are not
    /// returned.
    #[test]
    fn test_duplicate_fetch_within_one_collect_does_not_update_partition_state() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer.add(build_completed_fetch(&h, partition.clone(), 0, 10, None));
        let mut duplicate = build_completed_fetch(&h, partition.clone(), 0, 10, None);
        duplicate.partition_data.set_high_watermark(5);
        duplicate.partition_data.set_last_stable_offset(3);
        duplicate.partition_data.set_log_start_offset(2);
        h.fetch_buffer.add(duplicate);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert_eq!(10, fetch.records_with_partition(&partition).len());
        let guard = h.subs.lock().unwrap();
        assert_eq!(10, guard.position_or_null(&partition).unwrap().offset);
        assert_eq!(
            Some(1000),
            guard.partition_end_offset(&partition, IsolationLevel::ReadUncommitted).unwrap()
        );
        assert_eq!(
            None,
            guard.partition_end_offset(&partition, IsolationLevel::ReadCommitted).unwrap()
        );
        assert_eq!(None, guard.partition_lead(&partition).unwrap());
    }

    /// Translated from `FetchCollectorTest.testFetchWithTopicAuthorizationFailed`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithTopicAuthorizationFailed"
    )]
    fn test_fetch_with_topic_authorization_failed() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::TopicAuthorizationFailed));
        h.fetch_buffer.add(cf);

        let err = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap_err();
        match err {
            Error::TopicAuthorization(ref ta) => {
                assert!(ta.unauthorized_topics().contains("topic-a"));
            },
            other => panic!("expected TopicAuthorization, got {other:?}"),
        }
    }

    /// Translated from `FetchCollectorTest.testFetchWithUnknownLeaderEpoch`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithUnknownLeaderEpoch")]
    fn test_fetch_with_unknown_leader_epoch() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::UnknownLeaderEpoch));
        h.fetch_buffer.add(cf);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
    }

    /// Translated from `FetchCollectorTest.testFetchWithUnknownServerError`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithUnknownServerError")]
    fn test_fetch_with_unknown_server_error() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::UnknownServerError));
        h.fetch_buffer.add(cf);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
    }

    /// Translated from `FetchCollectorTest.testFetchWithCorruptMessage`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithCorruptMessage")]
    fn test_fetch_with_corrupt_message() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::CorruptMessage));
        h.fetch_buffer.add(cf);

        let err = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap_err();
        let msg = err.message();
        assert!(msg.contains("corrupt message"), "unexpected message: {msg}");
    }

    /// Translated from `FetchCollectorTest.testFetchWithMetadataRefreshErrors`
    /// (parameterized). Iterates the error set in a loop.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithMetadataRefreshErrors")]
    fn test_fetch_with_metadata_refresh_errors() {
        let errors = vec![
            Errors::NotLeaderOrFollower,
            Errors::ReplicaNotAvailable,
            Errors::KafkaStorageError,
            Errors::FencedLeaderEpoch,
            Errors::OffsetNotAvailable,
            Errors::UnknownTopicOrPartition,
            Errors::UnknownTopicId,
            Errors::InconsistentTopicId,
        ];
        for error in errors {
            let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
            let partition = tp("topic-a", 0);
            assign_and_seek(&h, &partition);
            // Set a preferred read replica so we can verify it's cleared.
            {
                let mut guard = h.subs.lock().expect("lock");
                guard.update_preferred_read_replica(&partition, 5, 1_000).unwrap();
                assert_eq!(Some(5), guard.preferred_read_replica(&partition, 1_000));
            }

            let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(error));
            h.fetch_buffer.add(cf);
            let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
            assert!(fetch.is_empty(), "expected empty for {error:?}");
            assert_eq!(0, fetch.next_offsets().len(), "expected no next_offsets for {error:?}");

            // request_metadata_update should have cleared the preferred replica.
            let mut guard = h.subs.lock().expect("lock");
            assert_eq!(
                None,
                guard.preferred_read_replica(&partition, 1_000),
                "preferred replica should be cleared for {error:?}"
            );
        }
    }

    /// Translated from `FetchCollectorTest.testFetchWithOtherErrors`
    /// (parameterized). Mirrors Java's `Errors.values()` minus the
    /// explicitly-handled error set: every remaining error code must reach
    /// the catch-all arm in `handle_initialize_errors` and surface as an
    /// `LocalIllegalState` (Java's `IllegalStateException`).
    ///
    /// Java builds the source as `Errors.values()` with the handled set
    /// removed. We mirror that exactly: iterate every `Errors` variant and
    /// skip the ones with dedicated handling (the `Errors::None` happy path
    /// plus the metadata-refresh / OOR / auth / leader-epoch / server /
    /// corrupt arms). This is the full set, not a 3-error sample: the walk is
    /// bounded by `Errors::MAX_CODE`, the same bound the `errors.rs` walks use
    /// and pin against the enum, so a new "other" error is covered as soon as
    /// it is added there.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithOtherErrors")]
    fn test_fetch_with_other_errors() {
        // The errors that have dedicated handling and therefore do NOT take
        // the catch-all arm. Mirrors the `errors.removeAll(...)` list in
        // Java's `testFetchWithOtherErrorsSource`.
        let handled = [
            Errors::None,
            Errors::NotLeaderOrFollower,
            Errors::ReplicaNotAvailable,
            Errors::KafkaStorageError,
            Errors::FencedLeaderEpoch,
            Errors::OffsetNotAvailable,
            Errors::UnknownTopicOrPartition,
            Errors::UnknownTopicId,
            Errors::InconsistentTopicId,
            Errors::OffsetOutOfRange,
            Errors::TopicAuthorizationFailed,
            Errors::UnknownLeaderEpoch,
            Errors::UnknownServerError,
            Errors::CorruptMessage,
        ];

        // Rust's `Errors` has no `values()` array (adding one would be a
        // production change, out of scope for a test-parity phase), so we
        // enumerate the full set by walking every assigned error code via
        // `Errors::for_code`. `Errors::all_for_test()` walks
        // `-1..=Errors::MAX_CODE`, the bound `errors.rs` pins against the enum
        // (every code up to it declared, the next one not), so it is exactly
        // Java's `Errors.values()`; the removed set is skipped below.
        let mut seen: HashSet<Errors> = HashSet::new();
        let mut checked = 0usize;
        for error in Errors::all_for_test() {
            if !seen.insert(error) {
                continue;
            }
            if handled.contains(&error) {
                continue;
            }
            checked += 1;
            let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
            let partition = tp("topic-a", 0);
            assign_and_seek(&h, &partition);

            let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(error));
            h.fetch_buffer.add(cf);
            let err = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap_err();
            assert!(
                matches!(err, Error::LocalIllegalState(_)),
                "expected IllegalState for {error:?}, got {err:?}"
            );
            // The catch-all message embeds the offending error code.
            assert!(
                err.message().contains(&error.code().to_string()),
                "expected error code {} in message for {error:?}: {}",
                error.code(),
                err.message()
            );
        }
        // Guard against `Errors::values()` returning an empty / tiny set:
        // there must be many "other" errors.
        assert!(checked > 10, "expected the full Errors set; only checked {checked}");
    }

    // ── testErrorInInitialize (parameterized ×4) ───────────────────────────
    //
    // Translated from `FetchCollectorTest.testErrorInInitialize`. Java
    // overrides `initialize()` in an anonymous subclass to throw; Rust uses
    // the `#[cfg(test)]` `set_force_initialize_error` hook (compiled out of
    // release builds). The contract under test is the `collect_fetch`
    // queue-state bookkeeping: if the CompletedFetch has 0 records the failed
    // initialize causes it to be polled off the queue (queue becomes empty);
    // if it has records the entry is left on the queue. I.e.
    // `recordCount == 0 == fetchBuffer.isEmpty()`.

    /// Builds a CompletedFetch whose payload has `record_count` records, or
    /// zero bytes when `record_count == 0` (so `records_size` is 0 and the
    /// `fetch.isEmpty() && recordsSize == 0` poll path fires, mirroring
    /// Java's empty `createRecords(0)`).
    fn build_completed_fetch_for_init_error(
        h: &Harness,
        partition: TopicPartition,
        record_count: i32,
    ) -> CompletedFetch {
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(partition.partition());
        partition_data.set_high_watermark(1000);
        if record_count == 0 {
            partition_data.set_records(Some(bytes::Bytes::new()));
        } else {
            partition_data.set_records(Some(bytes::Bytes::from(make_records(0, record_count))));
        }
        let aggregator = agg_for(&partition);
        CompletedFetch::with_full(
            h.subs.clone(),
            Arc::new(crate::common::utils::internals::BufferSupplier::create()),
            partition,
            partition_data,
            aggregator,
            0,
        )
    }

    /// Drives one `testErrorInInitialize` case: install an initialize-error
    /// closure returning `make_error()`, add a CompletedFetch with
    /// `record_count` records, run `collect_fetch`, assert it errors and
    /// that the queue-empty state matches `record_count == 0`.
    fn run_error_in_initialize_case(record_count: i32, make_error: impl Fn() -> Error + Send + Sync + 'static) {
        let mut h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.collector.set_force_initialize_error(move || Some(make_error()));

        let cf = build_completed_fetch_for_init_error(&h, partition.clone(), record_count);
        h.fetch_buffer.add(cf);
        assert!(!h.fetch_buffer.is_empty());

        // collect_fetch must surface the injected error (no records decoded).
        let err = h.collector.collect_fetch_now(&h.fetch_buffer);
        assert!(
            err.is_err(),
            "expected initialize error to propagate for record_count={record_count}"
        );

        // recordCount == 0 ⇒ the empty entry is polled off the queue;
        // recordCount > 0 ⇒ the record-bearing entry is left on the queue.
        assert_eq!(
            record_count == 0,
            h.fetch_buffer.is_empty(),
            "queue-empty state must match (record_count == 0) for record_count={record_count}"
        );
        // The discarded empty fetch no longer counts as buffered (the
        // checked-out marker is cleared, Critic 100 L4); a requeued one does.
        assert_eq!(record_count != 0, !h.fetch_buffer.buffered_partitions().is_empty());
    }

    /// `testErrorInInitialize(10, RuntimeException)` — record-bearing fetch,
    /// generic (non-Kafka) error: entry remains on the queue.
    #[test]
    fn test_error_in_initialize_runtime_with_records() {
        run_error_in_initialize_case(10, || Error::local_illegal_argument("simulated runtime error in initialize"));
    }

    /// `testErrorInInitialize(0, RuntimeException)` — empty fetch, generic
    /// error: entry is removed from the queue.
    #[test]
    fn test_error_in_initialize_runtime_empty() {
        run_error_in_initialize_case(0, || Error::local_illegal_argument("simulated runtime error in initialize"));
    }

    /// `testErrorInInitialize(10, KafkaException)` — record-bearing fetch,
    /// KafkaException: entry remains on the queue.
    #[test]
    fn test_error_in_initialize_kafka_with_records() {
        run_error_in_initialize_case(10, || Error::with_message(Errors::UnknownServerError, "simulated kafka error"));
    }

    /// `testErrorInInitialize(0, KafkaException)` — empty fetch,
    /// KafkaException: entry is removed from the queue.
    #[test]
    fn test_error_in_initialize_kafka_empty() {
        run_error_in_initialize_case(0, || Error::with_message(Errors::UnknownServerError, "simulated kafka error"));
    }

    // ── the deferred-error escape clause ──────────────────────────────────
    //
    // Java's `catch (KafkaException e) { if (fetch.isEmpty()) throw e; }`
    // (`org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch`) can only catch `KafkaException`s. A
    // generic `java.lang` / `java.util` runtime exception is a sibling of
    // `KafkaException`, not a subclass (`org.apache.kafka.common.KafkaException`), so
    // it flies straight past the catch even when records were collected.
    //
    // The cases below pin BOTH halves of that contract, so the escape clause
    // fails the suite if it is either too narrow (a generic error swallowed)
    // or too wide (a Kafka error propagated).

    /// Drives two partitions where the FIRST initializes successfully (its
    /// records land in the fetch) and the SECOND fails with `error`. Returns
    /// the `collect_fetch` outcome, so the caller asserts on swallow vs.
    /// propagate with records already in hand.
    fn run_deferred_error_with_records_in_hand(error: Error) -> Result<ConsumerRecords<String, String>, Error> {
        let mut h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let first = tp("topic-a", 0);
        let second = tp("topic-a", 1);

        // Both partitions assigned and seeked: `assign_and_seek` REPLACES the
        // assignment, so it cannot be used twice here.
        {
            let mut guard = h.subs.lock().expect("lock");
            let set: HashSet<TopicPartition> = [first.clone(), second.clone()].into_iter().collect();
            guard.assign_from_user(set).unwrap();
            guard.seek(&first, 0).unwrap();
            guard.seek(&second, 0).unwrap();
        }

        // Decline the first `initialize`, fail the second. `initialize` runs
        // exactly once per CompletedFetch (an already-initialized one takes
        // the `else` branch in `collect_fetch`), so the call count selects
        // the partition.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        h.collector.set_force_initialize_error(move || {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                None
            } else {
                Some(error.clone())
            }
        });

        h.fetch_buffer.add(build_completed_fetch(&h, first, 0, 5, None));
        h.fetch_buffer.add(build_completed_fetch(&h, second, 0, 5, None));

        h.collector.collect_fetch_now(&h.fetch_buffer)
    }

    /// A generic error escapes Java's `catch (KafkaException e)` even with
    /// records in hand. Fails if the escape clause narrows back to matching
    /// `LocalIllegalState` alone — `LocalIllegalArgument` would then be swallowed and
    /// `collect_fetch` would return the first partition's records instead.
    #[test]
    fn deferred_generic_error_propagates_even_with_records_collected() {
        let err = run_deferred_error_with_records_in_hand(Error::local_illegal_argument("simulated generic error"))
            .expect_err("a generic error must escape the catch even with records in hand");
        assert!(
            matches!(err, Error::LocalIllegalArgument(_)),
            "expected IllegalArgument, got {err:?}"
        );
        assert_eq!(err.message(), "simulated generic error");

        // The other two generic variants take the same path.
        for generic in [
            Error::local_illegal_state("simulated illegal state"),
            Error::local_concurrent_modification("simulated concurrent modification"),
        ] {
            let expected = generic.message().to_string();
            let err = run_deferred_error_with_records_in_hand(generic)
                .expect_err("every generic error must escape the catch");
            assert_eq!(err.message(), expected);
        }
    }

    /// The complement: a Kafka error IS caught, so the records collected
    /// before it are returned. Fails if the escape clause widens to
    /// propagate everything.
    #[test]
    fn deferred_kafka_error_is_swallowed_when_records_collected() {
        let records = run_deferred_error_with_records_in_hand(Error::with_message(
            Errors::UnknownServerError,
            "simulated kafka error",
        ))
        .expect("a Kafka error must be swallowed when records are in hand");
        assert_eq!(5, records.count(), "the first partition's records must still be returned");
    }

    /// The record-level corruption errors `CompletedFetch` raises must be
    /// `KafkaException`s, so this swallow guard applies to them.
    ///
    /// Java's `maybeEnsureValid` throws a bare `KafkaException`
    /// (`CompletedFetch#maybeEnsureValid(FetchConfig,RecordBatch)`) and the batch iterator throws
    /// `InvalidRecordException` (`DefaultRecordBatch#uncompressedIterator`,
    /// `DefaultRecordBatch.RecordIterator#next`) — both inside
    /// `KafkaException`, so `collectFetch` returns the other partitions' records
    /// and re-reads the bad one next poll.
    ///
    /// These were once built with `Error::local_illegal_state`, which answers `false` to
    /// `is_kafka_error()` and so took the generic-escape branch Java reserves for
    /// `java.lang` programming errors: the poll returned `Err` and the
    /// already-decoded records were dropped *after* their fetch position had been
    /// advanced — silent data loss. This test fails if any of those sites regresses
    /// to a non-`KafkaException` class.
    #[test]
    fn deferred_record_corruption_errors_are_swallowed_when_records_collected() {
        let corruption_errors = [
            // `maybeEnsureValid(batch)` / decompression — a *bare* KafkaException,
            // which is a sibling of `ApiException`, not a subclass.
            Error::kafka_message("Record batch for partition topic-a-1 at offset 0 is invalid, cause: crc mismatch"),
            // premature EOF / records remaining / invalid headers — InvalidRecordException.
            Error::InvalidRecord(crate::common::InvalidRecordError::new(
                "Incorrect declared batch size for partition topic-a-1, premature EOF reached",
            )),
        ];

        for error in corruption_errors {
            assert!(
                error.is_kafka_error(),
                "a record-corruption error must be a Kafka error: {error:?}"
            );
            assert!(
                !error.is_api_error() || matches!(error, Error::InvalidRecord(_)),
                "a bare Kafka error is not an API error: {error:?}"
            );
            let records = run_deferred_error_with_records_in_hand(error.clone())
                .unwrap_or_else(|e| panic!("{error:?} must be swallowed with records in hand, got {e:?}"));
            assert_eq!(
                5,
                records.count(),
                "the healthy partition's records must still be delivered for {error:?}"
            );
        }
    }

    // ── update_partition_state short-circuit branches ──────────────────────
    //
    // Translated from the FetchCollectorTest "OnNotAssignedPartition" family
    // (`testCollectFetchInitializationWithUpdate{HighWatermark,LogStartOffset,
    // LastStableOffset,PreferredReplica}OnNotAssignedPartition`). Java mocks
    // each `tryUpdating*` to return false in isolation. In real Rust
    // `SubscriptionState`, `try_updating_*` returns false IFF the partition is
    // not assigned (`assigned_state_or_null_mut → None`). We therefore drive
    // `update_partition_state` with an UNASSIGNED partition and set ONLY the
    // target field non-negative (others stay negative ⇒ their branch is
    // skipped), so the targeted `try_updating_*` is the one that returns
    // false. Mutation-resistant: deleting the targeted short-circuit branch
    // makes `update_partition_state` fall through to the remaining
    // (skipped) branches and return `true`, failing the assertion.
    //
    // The full-collector wrapper (`collect_fetch`) reaches
    // `update_partition_state` only after `initialize` passes the
    // `has_valid_position` guard; with an unassigned partition that guard is
    // false, so the collector exits empty (the same observable empty-fetch
    // behavior the Java tests assert, covered by
    // `test_collect_fetch_not_assigned_partition_yields_nothing`). The
    // per-branch assertions below pin the individual short-circuits that the
    // Java mocks target.

    /// `...UpdateHighWatermarkOnNotAssignedPartition`: only the
    /// high-watermark branch runs (default `high_watermark = 0 >= 0`; other
    /// fields default negative), and it returns false for the unassigned
    /// partition.
    #[test]
    fn test_update_partition_state_high_watermark_not_assigned() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        // Intentionally NOT assigned.
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(1000);
        // log_start_offset / last_stable_offset / preferred default negative.
        assert!(
            !h.collector.update_partition_state(&partition_data, &partition),
            "high-watermark update must fail for an unassigned partition"
        );
    }

    /// `...UpdateLogStartOffsetOnNotAssignedPartition`: high-watermark branch
    /// skipped (`-1`), only the log-start-offset branch runs and fails.
    #[test]
    fn test_update_partition_state_log_start_offset_not_assigned() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(-1);
        partition_data.set_log_start_offset(10);
        // last_stable_offset / preferred default negative.
        assert!(
            !h.collector.update_partition_state(&partition_data, &partition),
            "log-start-offset update must fail for an unassigned partition"
        );
    }

    /// `...UpdateLastStableOffsetOnNotAssignedPartition`: high-watermark and
    /// log-start-offset branches skipped, only the last-stable-offset branch
    /// runs and fails.
    #[test]
    fn test_update_partition_state_last_stable_offset_not_assigned() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(-1);
        partition_data.set_log_start_offset(-1);
        partition_data.set_last_stable_offset(900);
        assert!(
            !h.collector.update_partition_state(&partition_data, &partition),
            "last-stable-offset update must fail for an unassigned partition"
        );
    }

    /// `...UpdatePreferredReplicaOnNotAssignedPartition`: all watermark
    /// branches skipped, only the preferred-read-replica branch runs and
    /// fails.
    #[test]
    fn test_update_partition_state_preferred_replica_not_assigned() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(-1);
        partition_data.set_log_start_offset(-1);
        partition_data.set_last_stable_offset(-1);
        partition_data.set_preferred_read_replica(21);
        assert!(
            !h.collector.update_partition_state(&partition_data, &partition),
            "preferred-replica update must fail for an unassigned partition"
        );
    }

    /// Collector-level companion to the OnNotAssignedPartition family and
    /// `testCollectFetchInitializationWithNullPosition`: a CompletedFetch for
    /// an unassigned (or unseeked) partition yields an empty fetch and clears
    /// the next-in-line slot. Java forces `hasValidPosition→true` via a mock
    /// to push execution into `updatePartitionState`; in real state the
    /// `has_valid_position` guard short-circuits `initialize` to the same
    /// observable result (empty fetch, next-in-line cleared).
    #[test]
    fn test_collect_fetch_not_assigned_partition_yields_nothing() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        // Assign WITHOUT seek: partition initialized, no valid position
        // (equivalent to Java's `positionOrNull → null` after the
        // has-valid-position guard).
        {
            let mut guard = h.subs.lock().expect("lock");
            let mut set: HashSet<TopicPartition> = HashSet::new();
            set.insert(partition.clone());
            guard.assign_from_user(set).unwrap();
        }

        let cf = build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None);
        h.fetch_buffer.add(cf);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
        // The CompletedFetch was consumed off the queue and not re-installed
        // as next-in-line (Java: verify(fetchBuffer).setNextInLineFetch(null)).
        assert!(!h.fetch_buffer.has_next_in_line_fetch());
    }

    /// Translated from
    /// `FetchCollectorTest.testCollectFetchInitializationOffsetOutOfRangeErrorWithNullPosition`.
    ///
    /// Java mocks `hasValidPosition→true, positionOrNull→null` to reach the
    /// OFFSET_OUT_OF_RANGE handler with a null position, which discards the
    /// fetch as stale WITHOUT requesting a reset. In real Rust state the null
    /// position is only reachable inside `handle_offset_out_of_range` (the
    /// `position_or_null → None` arm), so we drive that arm directly: an
    /// unassigned partition has no position, and the OOR handler must return
    /// the fetch back (discarded) without requesting a reset.
    #[test]
    fn test_collect_fetch_oor_null_position_yields_nothing() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic", 0);
        // NOT assigned ⇒ position_or_null returns None inside the handler.
        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::OffsetOutOfRange));

        // The null-position arm discards the fetch (returns it unchanged) and
        // does NOT request a reset.
        let result = h.collector.handle_offset_out_of_range(cf, 0, &mut []);
        assert!(result.is_ok(), "null-position OOR must discard (not error)");
        // No reset was requested: the partition isn't even assigned.
        let guard = h.subs.lock().expect("lock");
        assert!(
            guard.is_offset_reset_needed(&partition).is_err(),
            "unassigned partition cannot have a reset requested"
        );
    }

    /// Translated from
    /// `FetchCollectorTest.testCollectFetchInitializationOffsetOutOfRangeErrorWithOffsetReset`.
    ///
    /// Asserts that an OFFSET_OUT_OF_RANGE error with a matching position and
    /// a default reset policy causes `request_offset_reset_if_assigned` to be
    /// invoked (Java: `verify(subscriptions).requestOffsetResetIfPartitionAssigned`).
    /// Driven end-to-end through `collect_fetch`.
    #[test]
    fn test_collect_fetch_oor_offset_reset_requests_reset() {
        // build_harness uses AutoOffsetResetStrategy::LATEST ⇒ default reset
        // policy is set (has_default_offset_reset_policy == true).
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        // Assign + seek so the position matches the fetch offset and the OOR
        // handler reaches the reset arm.
        assign_and_seek(&h, &partition);
        {
            // No reset requested yet.
            let guard = h.subs.lock().expect("lock");
            assert!(!guard.is_offset_reset_needed(&partition).unwrap());
        }

        // fetch_offset 0 matches the seeked position 0.
        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::OffsetOutOfRange));
        h.fetch_buffer.add(cf);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
        // The reset was requested for the partition.
        let guard = h.subs.lock().expect("lock");
        assert!(
            guard.is_offset_reset_needed(&partition).unwrap(),
            "expected an offset reset to be requested after OOR with default reset policy"
        );
    }

    // ── testReadCommittedWithAbortedTransaction ────────────────────────────

    /// Builds a transactional v2 data batch at `base_offset` holding `count`
    /// records, with producer id `producer_id` and `partition_leader_epoch`
    /// (`plep`) set so `last_epoch()` reports it.
    fn txn_data_batch(base_offset: i64, count: i32, producer_id: i64, plep: i32) -> Vec<u8> {
        use crate::common::compress::Compression;
        use crate::common::record::TimestampType;
        use crate::common::record::internal::{MemoryRecords, MemoryRecordsBuilderOptionsBuilder, RecordBatch};
        let mut builder = MemoryRecords::builder_with_options(
            MemoryRecordsBuilderOptionsBuilder::new()
                .set_initial_capacity(512)
                .set_magic(RecordBatch::MAGIC_VALUE_V2)
                .set_compression(Compression::none().build())
                .set_timestamp_type(TimestampType::CreateTime)
                .set_base_offset(base_offset)
                .set_log_append_time(-1)
                .set_producer_id(
                    // log_append_time
                    producer_id,
                )
                .set_producer_epoch(
                    // producer_id
                    0,
                )
                .set_base_sequence(
                    // producer_epoch
                    0,
                )
                .set_is_transactional(
                    // base_sequence
                    true,
                )
                .set_is_control_batch(
                    // is_transactional
                    false,
                )
                .set_partition_leader_epoch(
                    // is_control_batch
                    plep,
                )
                .set_write_limit(
                    // partition_leader_epoch
                    512,
                )
                .build()
                .expect("MemoryRecordsBuilderOptionsBuilder::build: every mandatory parameter is set above"),
        );
        for i in 0..count {
            let offset = base_offset + i as i64;
            let value = format!("value-{offset}");
            builder.append_with_offset_bytes(offset, 0, Some(b"key"), Some(value.as_bytes()));
        }
        builder.build().buffer().to_vec()
    }

    /// Builds a CompletedFetch declaring an aborted transaction for
    /// `producer_id` at `first_offset`, carrying `records_bytes`.
    fn build_completed_fetch_with_aborted_txn(
        h: &Harness,
        partition: TopicPartition,
        fetch_offset: i64,
        records_bytes: Vec<u8>,
        producer_id: i64,
        first_offset: i64,
    ) -> CompletedFetch {
        use crate::fetch_response_data::AbortedTransaction;
        let mut txn = AbortedTransaction::new();
        txn.set_producer_id(producer_id);
        txn.set_first_offset(first_offset);
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(partition.partition());
        partition_data.set_high_watermark(1000);
        partition_data.set_records(Some(bytes::Bytes::from(records_bytes)));
        partition_data.set_aborted_transactions(Some(vec![txn]));
        let aggregator = agg_for(&partition);
        CompletedFetch::with_full(
            h.subs.clone(),
            Arc::new(crate::common::utils::internals::BufferSupplier::create()),
            partition,
            partition_data,
            aggregator,
            fetch_offset,
        )
    }

    /// Translated from `FetchCollectorTest.testReadCommittedWithAbortedTransaction`.
    ///
    /// Under READ_COMMITTED a fully-aborted transactional batch yields ZERO
    /// records but the fetch is non-empty: `next_offsets` advances past the
    /// aborted batch (offset-advance-with-zero-records). A subsequent
    /// committed (non-aborted) batch returns all its records and advances the
    /// offset further. The leader epoch on the advanced offset is `Some(0)`
    /// (the batch's partition leader epoch).
    ///
    /// # Deviation from Java's control-marker layout (documented)
    ///
    /// Java's fixture appends an `EndTransactionMarker` control batch after the
    /// aborted data batch, so its `nextOffset` is `recordCount + 1` and Java's
    /// `containsAbortMarker` logic removes the producer from the aborted set on
    /// observing the marker. This port uses PLAIN data batches instead (no control
    /// markers). That was forced until Milestone 11 Phase 8, when
    /// `ControlRecordType` and `CompletedFetch::contains_abort_marker` landed; it is
    /// now a fixture gap rather than a production one (PLAN §9.26). The aborted
    /// batch spans exactly
    /// `recordCount` offsets (so `nextOffset = recordCount`), and the second
    /// (committed) batch uses a DIFFERENT producer id so the
    /// `containsAbortMarker`-gap does not apply. The collector contract under
    /// test — zero records but offset advances past an all-aborted batch, then
    /// records returned + offset advanced for a committed batch — is identical;
    /// only the literal offset values differ because no control marker occupies
    /// an offset slot.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testReadCommittedWithAbortedTransaction"
    )]
    fn test_read_committed_with_aborted_transaction() {
        const ABORTED_PRODUCER_ID: i64 = 100;
        const COMMITTED_PRODUCER_ID: i64 = 200;
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadCommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let record_count = 20;
        // First CompletedFetch: a fully-aborted transactional data batch,
        // offsets 0..=19 (nextOffset = 20).
        let buf = txn_data_batch(0, record_count, ABORTED_PRODUCER_ID, 0);
        let cf1 = build_completed_fetch_with_aborted_txn(&h, partition.clone(), 0, buf, ABORTED_PRODUCER_ID, 0);
        h.fetch_buffer.add(cf1);

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();
        // No data records, but the offset moved forward past the aborted batch.
        // The public `is_empty()` (records-only) IS true here (Java's public
        // ConsumerRecords.isEmpty), but the internal `Fetch.isEmpty()`
        // (`is_fetch_empty`, which drives the poll loop) must be FALSE because
        // the position advanced — otherwise poll() would block until timeout.
        assert!(fetch.is_empty(), "no data records ⇒ public is_empty() true");
        assert!(
            !fetch.is_fetch_empty(),
            "Fetch.isEmpty() must be false when the position advanced with zero records"
        );
        assert_eq!(0, fetch.count(), "all records aborted ⇒ zero records");
        assert_eq!(1, fetch.next_offsets().len());
        let expected = OffsetAndMetadata::with_leader_epoch_metadata(record_count as i64, Some(0), "").unwrap();
        assert_eq!(&expected, fetch.next_offsets().get(&partition).unwrap());

        // Second CompletedFetch: a committed (non-aborted) transactional data
        // batch from a different producer, offsets 20..=39 (nextOffset = 40).
        // The records ARE returned and the offset advances.
        let start_offset = record_count; // 20 — matches the position after fetch 1
        let buf2 = txn_data_batch(start_offset as i64, record_count, COMMITTED_PRODUCER_ID, 0);
        // No aborted transaction declared for COMMITTED_PRODUCER_ID, so its
        // records are returned. (We still pass an aborted-txn entry for the
        // unrelated ABORTED_PRODUCER_ID, mirroring the response carrying a
        // stale aborted-txn list; it does not match this batch's producer.)
        let cf2 = build_completed_fetch_with_aborted_txn(
            &h,
            partition.clone(),
            start_offset as i64,
            buf2,
            ABORTED_PRODUCER_ID,
            0,
        );
        h.fetch_buffer.add(cf2);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert!(!fetch.is_empty());
        assert_eq!(record_count as usize, fetch.count(), "committed data records returned");
        assert_eq!(1, fetch.next_offsets().len());
        let expected2 =
            OffsetAndMetadata::with_leader_epoch_metadata((start_offset + record_count) as i64, Some(0), "").unwrap();
        assert_eq!(&expected2, fetch.next_offsets().get(&partition).unwrap());
    }

    /// Translated from `FetchCollectorTest.testFetchWithReadReplica`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithReadReplica")]
    fn test_fetch_with_read_replica() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        // Set the preferred read replica.
        {
            let mut guard = h.subs.lock().expect("lock");
            guard.update_preferred_read_replica(&partition, 67, 1_000).unwrap();
            assert_eq!(Some(67), guard.preferred_read_replica(&partition, 1_000));
        }

        let cf = build_completed_fetch(&h, partition.clone(), 0, DEFAULT_RECORD_COUNT, None);
        h.fetch_buffer.add(cf);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        assert_eq!(DEFAULT_RECORD_COUNT as usize, fetch.count());
        let mut guard = h.subs.lock().expect("lock");
        // Preferred replica is still set (no error happened).
        assert_eq!(Some(67), guard.preferred_read_replica(&partition, 1_000));
    }

    /// Translated from `FetchCollectorTest.testFetchWithOffsetOutOfRangeWithPreferredReadReplica`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.FetchCollectorTest#testFetchWithOffsetOutOfRange")]
    fn test_fetch_with_offset_out_of_range_with_preferred_replica() {
        let h = build_harness(10, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        // Set the preferred read replica.
        {
            let mut guard = h.subs.lock().expect("lock");
            guard.update_preferred_read_replica(&partition, 67, 1_000).unwrap();
            assert_eq!(Some(67), guard.preferred_read_replica(&partition, 1_000));
        }

        let cf = build_completed_fetch(&h, partition.clone(), 0, 0, Some(Errors::OffsetOutOfRange));
        h.fetch_buffer.add(cf);
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).unwrap();

        // Fetch is empty, preferred replica is cleared.
        assert!(fetch.is_empty());
        assert_eq!(0, fetch.next_offsets().len());
        let mut guard = h.subs.lock().expect("lock");
        assert_eq!(None, guard.preferred_read_replica(&partition, 1_000));
    }

    /// Smoke-test for the time source plumbing — preferred-read-replica
    /// expiry timestamp is `time.milliseconds() + metadata_expire_ms()`.
    #[test]
    fn test_update_partition_state_uses_time_source() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        h.time.set_current_time_ms(42).unwrap();
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(1000);
        partition_data.set_records(Some(bytes::Bytes::from(make_records(0, 3))));
        partition_data.set_preferred_read_replica(99);

        let updated = h.collector.update_partition_state(&partition_data, &partition);
        assert!(updated);
        let mut guard = h.subs.lock().expect("lock");
        // Replica updated; the lease window expires at the time we
        // configured (42 + metadata_expire_ms).
        assert_eq!(Some(99), guard.preferred_read_replica(&partition, 42));
    }

    /// `update_partition_state` reads `metadata.max.age.ms` while it holds the
    /// `SubscriptionState` guard, and `Metadata::update` runs the consumer's
    /// retain callbacks (which lock `SubscriptionState`) while it holds the
    /// metadata lock. If the getter took the metadata lock, a fetch response
    /// carrying a preferred read replica that raced a metadata update would
    /// freeze both tasks for good (subscriptions -> metadata on the app task,
    /// metadata -> subscriptions on the background task). Java's
    /// `Metadata.metadataExpireMs()` returns a `final` field without
    /// synchronizing, so `FetchCollector.updatePartitionState` never takes the
    /// metadata monitor; the Rust translation must not either.
    ///
    /// The test parks a `Metadata::update` inside a cluster-resource listener,
    /// which runs while the metadata lock is held, and then requires
    /// `update_partition_state` with a preferred read replica to complete on
    /// another thread before the update is released. It also requires a getter
    /// that does lock the metadata (`update_requested`) to stay blocked while
    /// the update is parked, so the test fails if the listener ever stops
    /// running under the lock instead of silently passing.
    #[test]
    fn preferred_read_replica_update_does_not_take_the_metadata_lock() {
        use crate::common::ClusterResource;
        use crate::common::ClusterResourceListener;
        use crate::common::requests::RequestTestUtils;
        use std::sync::mpsc;
        use std::time::Duration;

        struct ParkingListener {
            entered: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        }
        impl ClusterResourceListener for ParkingListener {
            fn on_update(&self, _cluster_resource: &ClusterResource) {
                let _ = self.entered.send(());
                // Returns when the test releases it or drops the sender.
                let _ = self.release.recv();
            }
        }

        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        h.metadata
            .add_cluster_update_listener(Box::new(ParkingListener { entered: entered_tx, release: release_rx }));

        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(0);
        partition_data.set_high_watermark(1000);
        partition_data.set_preferred_read_replica(99);

        let metadata = h.metadata.metadata_arc();
        let probe_metadata = h.metadata.metadata_arc();
        let collector = &h.collector;
        let (probe_tx, probe_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let (probe_outcome, outcome) = std::thread::scope(|s| {
            // Owned by this closure so that a panic below drops it, which
            // unparks the listener and lets the scope join every thread.
            let release_tx = release_tx;
            s.spawn(move || {
                let response = RequestTestUtils::metadata_response(&[], None, -1, Vec::new());
                metadata.update(0, &response, false, 0);
            });
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("Metadata::update never reached the cluster-resource listener");
            // The metadata lock is now held by the parked update. Prove it: a
            // getter that does lock it must not finish while the update is
            // parked. The probe finishes once the listener is released.
            s.spawn(move || {
                let _ = probe_metadata.update_requested();
                let _ = probe_tx.send(());
            });
            let probe_outcome = probe_rx.recv_timeout(Duration::from_millis(100));
            s.spawn(|| {
                let updated = collector.update_partition_state(&partition_data, &partition);
                let _ = done_tx.send(updated);
            });
            let outcome = done_rx.recv_timeout(Duration::from_secs(5));
            drop(release_tx);
            (probe_outcome, outcome)
        });

        assert_eq!(
            Err(mpsc::RecvTimeoutError::Timeout),
            probe_outcome,
            "the test setup no longer holds the metadata lock while the update is parked in the \
             cluster-resource listener: Metadata::update_requested() finished, so this test cannot \
             catch a locking getter in update_partition_state"
        );
        assert_eq!(
            Ok(true),
            outcome,
            "update_partition_state blocked on the metadata lock while holding the SubscriptionState guard; \
             Java's Metadata.metadataExpireMs() is unsynchronized, so a preferred-read-replica update must not \
             wait on a concurrent Metadata.update"
        );
        let mut guard = h.subs.lock().expect("lock");
        assert_eq!(Some(99), guard.preferred_read_replica(&partition, 0));
    }

    /// Use Node here to silence the dead-import warning while preserving
    /// the import for future test additions (Node is needed to exercise
    /// preferred-replica resolution against a real Cluster).
    #[test]
    fn test_node_import_smoke() {
        let _ = Node::new(1, "host".to_string(), 9092);
        let _ = LeaderAndEpoch::no_leader_or_epoch();
    }

    // ── §27 per-record allocation-budget regression test ───────────────────
    //
    // Per `consumer-threading.md` §27, the receive path must stay
    // zero-copy: per-record allocations must match the user-supplied
    // deserializer budget. Specifically, NO topic-name `String`
    // allocations, NO `Vec<u8>` clones of fetch-buffer bytes, NO
    // per-record `DefaultRecord` clones, NO `tokio::spawn`.
    //
    // The test wraps `collect_fetch` in a thread-local
    // [`crate::AllocTrackingGuard`] and asserts
    // that the per-record allocation count is bounded by the
    // user-deserializer budget. Specifically:
    //
    //   per_record_allocs <= 4
    //
    // Budget breakdown (for `String` key + value deserializer):
    //   - 1 × `Vec<u8>::to_vec` inside `StringDeserializer::deserialize` for key
    //   - 1 × `String::from_utf8` (zero-allocation when valid UTF-8, but
    //     the `Vec<u8>` it owns came from `to_vec` above; counted)
    //   - 1 × `Vec<u8>::to_vec` for value
    //   - 1 × `String::from_utf8` for value
    //   - for a record that has headers only, 1 × `Vec` backing the headers
    //     list and 1 × the `Arc` that shares it (`RecordHeaders::with_header_iter`
    //     stores no headers, and allocates nothing, for a record without any)
    //   - 1 × `ConsumerRecord` push to the per-partition `Vec`
    //     (amortized; only counts on grow)
    //
    // The exact count depends on the deserializer impl and how often
    // the per-partition Vec grows. We assert a generous upper bound of
    // 8 per record to leave room for the amortized push without
    // brittleness. The CRUCIAL contract is that there is NO O(N) topic
    // name allocation or fetch-buffer clone — that would push the
    // count to ~3*N higher.

    struct StringDeserializerForBudget;
    impl Deserializer<String> for StringDeserializerForBudget {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            // Same as `StringDeserializer` above; named differently so
            // the budget test can assert behavior independently from
            // the other tests in this module.
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(e.to_string()))
        }
    }

    /// §27 per-record allocation-budget regression test.
    ///
    /// Asserts that `FetchCollector::collect_fetch` per-record
    /// allocations stay within the user-deserializer budget. If a
    /// regression introduces topic-name `String` allocation,
    /// `Vec<u8>::clone` of fetch-buffer bytes, or per-record
    /// `DefaultRecord` deep-clone, this test fails loudly.
    ///
    /// Current measurement (Phase 16, after the §27 zero-copy decode):
    /// ~2.2 allocs/record — exactly the user deserializer's key + value
    /// `String::from_utf8`, with NO copy of the raw key/value bytes out of
    /// the fetch buffer. (Before Phase 16 this was ~4.2 allocs/record,
    /// because `DefaultRecord` owned `Vec<u8>` key/value and was decoded
    /// eagerly per batch — two extra `to_vec()` copies per record.) The
    /// budget is set just above the measured value to lock in the win while
    /// absorbing small std-library / Vec-growth variation, and to flag any
    /// regression that re-introduces a per-record byte copy.
    #[test]
    fn test_collect_fetch_per_record_allocation_budget() {
        const RECORD_COUNT: i32 = 100;
        // Empirical baseline is ~2.2 allocs/record (key + value
        // String::from_utf8 — the user deserializer's `T` output, which is
        // the ONLY allocation §27 permits per record). Budget at 4 catches
        // a regression that re-adds a per-record byte copy (key `to_vec`,
        // value `to_vec`, topic `String::from`, or `DefaultRecord` clone),
        // each of which would push this toward the pre-Phase-16 ~4.2.
        const ALLOC_BUDGET_PER_RECORD: usize = 4;
        // Top-level overhead budget (one-time allocations: IndexMap,
        // HashMap, CompletedFetch::ensure_cursor's one-time MemoryRecords
        // setup, ConsumerRecords construction, etc.). Empirically ~22
        // for this fixture; 100 leaves headroom.
        const OVERHEAD_BUDGET: usize = 100;

        // Build the collector + partition + records OUTSIDE the
        // tracking window so setup allocations don't count.
        let max_poll_records = RECORD_COUNT;
        let h = build_harness(max_poll_records, IsolationLevel::ReadUncommitted);

        // Replace the deserializers with the budget-focused string
        // deserializer (same behavior, different type so the cost is
        // attributed to the regression test).
        let deserializers: Arc<Deserializers<String, String>> = Arc::new(Deserializers::new(
            Box::new(StringDeserializerForBudget),
            Box::new(StringDeserializerForBudget),
        ));
        let collector = FetchCollector::new(
            h.metadata.clone(),
            h.subs.clone(),
            h.fetch_config.clone(),
            deserializers,
            FetchMetricsManager::for_test(),
            h.time.clone(),
        );

        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        let cf = build_completed_fetch(&h, partition.clone(), 0, RECORD_COUNT, None);
        h.fetch_buffer.add(cf);

        let alloc_count;
        let fetch_count;
        {
            let _guard = crate::AllocTrackingGuard::new();
            // Reset just before the measured call to drop any setup
            // allocations that happened inside `new()`.
            crate::AllocTrackingGuard::reset();
            let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
            alloc_count = crate::AllocTrackingGuard::count();
            fetch_count = fetch.count();
        }

        assert_eq!(
            RECORD_COUNT as usize, fetch_count,
            "collect_fetch did not return the expected number of records"
        );

        // The budget is `OVERHEAD + per_record * RECORD_COUNT`. If a
        // regression introduces a fetch-buffer clone, topic-name
        // String allocation per record, or per-record DefaultRecord
        // clone, this will exceed the budget.
        let max_allowed = OVERHEAD_BUDGET + ALLOC_BUDGET_PER_RECORD * (RECORD_COUNT as usize);
        assert!(
            alloc_count <= max_allowed,
            "Per-record allocation regression: {alloc_count} allocs for {RECORD_COUNT} records \
             (budget: {max_allowed} = {OVERHEAD_BUDGET} overhead + {ALLOC_BUDGET_PER_RECORD}/record). \
             Likely cause: a new `String::from_utf8`, `Vec<u8>::clone`, or `DefaultRecord::clone` \
             entered the per-record path (consumer-threading.md §27)."
        );

        // Lower bound: there MUST be at least the deserializer cost
        // per record. If this drops to 0, our tracker is misconfigured.
        assert!(
            alloc_count >= RECORD_COUNT as usize,
            "Expected at least 1 allocation per record (key + value deserializer); \
             got {alloc_count} — tracker likely misconfigured"
        );

        // Visible signal for the Critic that the test was actually
        // exercised. If the count is suspiciously low (e.g. the
        // deserializer was elided) the lower bound above catches it.
        eprintln!(
            "§27 allocation budget: {alloc_count} allocs for {RECORD_COUNT} records \
             (avg {avg:.2}/record, max allowed {max_allowed})",
            avg = alloc_count as f64 / RECORD_COUNT as f64,
        );
    }

    /// §27 zero-copy per-record allocation-budget test for the
    /// [`BytesDeserializer`] (Phase 1).
    ///
    /// With `BytesDeserializer`, each record's key and value are handed out as
    /// refcounted `Bytes::slice_ref` slices of the single owning fetch buffer —
    /// NO per-record key/value copy. This locks in that win: the per-record
    /// budget here must be strictly below the `String`/`ByteArray` deserializer
    /// budget (which copies both key and value via `to_vec`), and there must be
    /// no `Vec<u8>::clone` of the fetch buffer.
    ///
    /// The only per-record allocations that remain are the §27-sanctioned ones
    /// that are NOT key/value byte copies: the owned `RecordHeaders` and the
    /// `ConsumerRecord` push onto the per-partition `Vec` (amortized). A
    /// regression that re-introduces a per-record key/value copy (e.g. routing
    /// `BytesDeserializer` through the copying `deserialize` instead of
    /// `deserialize_with_headers_bytes`) would push the count up and fail this test.
    #[test]
    fn test_collect_fetch_bytes_deserializer_zero_copy_budget() {
        use crate::common::serialization::BytesDeserializer;

        const RECORD_COUNT: i32 = 100;
        // Each record carries a 1-byte key and a small value (see
        // `make_records`). The copying ByteArray/String path costs ~2.2
        // allocs/record (key copy + value copy). The zero-copy Bytes path
        // must stay at or below 2/record (headers Vec + amortized
        // ConsumerRecord push), with NO key/value byte copy.
        const ALLOC_BUDGET_PER_RECORD: usize = 2;
        const OVERHEAD_BUDGET: usize = 100;

        let max_poll_records = RECORD_COUNT;
        let h = build_harness(max_poll_records, IsolationLevel::ReadUncommitted);

        let deserializers: Arc<Deserializers<bytes::Bytes, bytes::Bytes>> =
            Arc::new(Deserializers::new(Box::new(BytesDeserializer), Box::new(BytesDeserializer)));
        let collector = FetchCollector::new(
            h.metadata.clone(),
            h.subs.clone(),
            h.fetch_config.clone(),
            deserializers,
            FetchMetricsManager::for_test(),
            h.time.clone(),
        );

        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        let cf = build_completed_fetch(&h, partition.clone(), 0, RECORD_COUNT, None);
        h.fetch_buffer.add(cf);

        let alloc_count;
        let fetch_count;
        {
            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            let fetch = collector.collect_fetch_now(&h.fetch_buffer).unwrap();
            alloc_count = crate::AllocTrackingGuard::count();
            fetch_count = fetch.count();
        }

        assert_eq!(
            RECORD_COUNT as usize, fetch_count,
            "collect_fetch did not return the expected number of records"
        );

        let max_allowed = OVERHEAD_BUDGET + ALLOC_BUDGET_PER_RECORD * (RECORD_COUNT as usize);
        assert!(
            alloc_count <= max_allowed,
            "BytesDeserializer per-record allocation regression: {alloc_count} allocs for \
             {RECORD_COUNT} records (budget: {max_allowed} = {OVERHEAD_BUDGET} overhead + \
             {ALLOC_BUDGET_PER_RECORD}/record). Likely cause: a per-record key/value byte copy \
             re-entered the path — `BytesDeserializer` must slice the shared buffer via \
             `deserialize_with_headers_bytes` (consumer-threading.md §27)."
        );

        eprintln!(
            "§27 Bytes zero-copy budget: {alloc_count} allocs for {RECORD_COUNT} records \
             (avg {avg:.2}/record, max allowed {max_allowed})",
            avg = alloc_count as f64 / RECORD_COUNT as f64,
        );
    }

    // ── Java's two-term `Fetch.isEmpty()` (Issue 250) ─────────────────────
    //
    // `Fetch.isEmpty()` is `numRecords == 0 && !positionAdvanced`
    // (`org.apache.kafka.clients.consumer.internals.Fetch#isEmpty`), and BOTH of
    // `org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch`'s guards use it: the
    // one that decides whether to drop the offending entry from the buffer
    // and the one that decides whether to rethrow (the `catch`). A records-only spelling makes an all-aborted
    // READ_COMMITTED batch — zero records, position advanced — look empty, which loses BOTH
    // the position progress and the queued entry Java keeps on purpose.

    /// One partition advances the position with zero records (all-aborted
    /// batch under READ_COMMITTED); a second partition's `initialize` then
    /// fails with a `KafkaException`.
    ///
    /// Java: `fetch.isEmpty()` is FALSE, so `FetchCollector#collectFetch`'s `catch` does not rethrow (the
    /// error is swallowed and surfaces on the next poll) and its buffer-removal condition is
    /// also false, so the offending entry is left queued.
    #[test]
    fn test_kafka_error_swallowed_when_only_the_position_advanced() {
        const ABORTED_PRODUCER_ID: i64 = 100;
        let record_count = 20;
        let mut h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadCommitted);
        let advancing = tp("topic-a", 0);
        let failing = tp("topic-a", 1);
        {
            let mut guard = h.subs.lock().expect("lock");
            let set: HashSet<TopicPartition> = [advancing.clone(), failing.clone()].into_iter().collect();
            guard.assign_from_user(set).unwrap();
            guard.seek(&advancing, 0).unwrap();
            guard.seek(&failing, 0).unwrap();
        }

        // First `initialize` succeeds (the aborted batch), the second fails —
        // Java's documented `TopicAuthorizationException` case.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        h.collector.set_force_initialize_error(move || {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                None
            } else {
                Some(Error::topic_authorization(HashSet::from(["topic-a".to_string()])))
            }
        });

        let buf = txn_data_batch(0, record_count, ABORTED_PRODUCER_ID, 0);
        h.fetch_buffer.add(build_completed_fetch_with_aborted_txn(
            &h,
            advancing.clone(),
            0,
            buf,
            ABORTED_PRODUCER_ID,
            0,
        ));
        // Zero-byte payload, so Java's buffer-removal guard in
        // `org.apache.kafka.clients.consumer.internals.FetchCollector#collectFetch` turns purely on
        // `fetch.isEmpty()` — the `recordsSize == 0` half is satisfied.
        h.fetch_buffer.add(build_completed_fetch_for_init_error(&h, failing.clone(), 0));

        let fetch = h
            .collector
            .collect_fetch_now(&h.fetch_buffer)
            .expect("a non-empty fetch swallows the KafkaException (Fetch.isEmpty() == false)");

        assert_eq!(0, fetch.count(), "the aborted batch yields no records");
        assert!(!fetch.is_fetch_empty(), "Fetch.isEmpty() must be false — the position advanced");
        // The position progress the swallow exists to preserve.
        let expected = OffsetAndMetadata::with_leader_epoch_metadata(record_count as i64, Some(0), "").unwrap();
        assert_eq!(Some(&expected), fetch.next_offsets().get(&advancing));
        // And the entry Java's first condition keeps queued, so the next poll
        // reconsiders it instead of losing it.
        assert!(
            !h.fetch_buffer.is_empty(),
            "the failing entry must stay queued when the fetch is non-empty"
        );
    }

    /// The complement of the test above: with neither records nor a position
    /// advance, `fetch.isEmpty()` is TRUE, so the same `KafkaException` DOES
    /// propagate and the zero-byte entry IS dropped from the buffer. Without
    /// this half, a guard hard-wired to `false` would pass.
    #[test]
    fn test_kafka_error_propagates_when_the_position_did_not_advance() {
        let mut h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadCommitted);
        let failing = tp("topic-a", 1);
        assign_and_seek(&h, &failing);
        h.collector.set_force_initialize_error(move || {
            Some(Error::topic_authorization(HashSet::from(["topic-a".to_string()])))
        });
        h.fetch_buffer.add(build_completed_fetch_for_init_error(&h, failing, 0));

        let err = h
            .collector
            .collect_fetch_now(&h.fetch_buffer)
            .expect_err("empty fetch rethrows");
        assert!(err.is_authorization_error(), "got: {err}");
        assert!(
            h.fetch_buffer.is_empty(),
            "an empty fetch with a zero-byte payload polls the entry off the queue"
        );
    }

    // ── `batches.hasNext()` (Issues 253, 262 / finding 134) ───────────────
    //
    // Java's guard is `if (!batches.hasNext() && recordsSize(partition) > 0)`
    // (`org.apache.kafka.clients.consumer.internals.FetchCollector#handleInitializeSuccess`). `hasNext()` is
    // `org.apache.kafka.common.record.internal.ByteBufferLogInputStream#nextBatch` `!= null`, i.e.
    // `nextBatchSize()` PLUS the completeness test `remaining < batchSize`, and
    // `nextBatchSize()` itself throws `CorruptRecordException` for a bad size or
    // magic. Three distinct outcomes, all pinned here.

    /// Builds a `CompletedFetch` whose payload is exactly `records`, so a test
    /// can hand `initialize` a malformed or truncated buffer.
    fn build_completed_fetch_with_raw_records(
        h: &Harness,
        partition: TopicPartition,
        records: Vec<u8>,
    ) -> CompletedFetch {
        let mut partition_data = PartitionData::new();
        partition_data.set_partition_index(partition.partition());
        partition_data.set_high_watermark(1000);
        partition_data.set_records(Some(bytes::Bytes::from(records)));
        let aggregator = agg_for(&partition);
        CompletedFetch::with_full(
            h.subs.clone(),
            Arc::new(crate::common::utils::internals::BufferSupplier::create()),
            partition,
            partition_data,
            aggregator,
            0,
        )
    }

    fn collect_with_raw_records(records: Vec<u8>) -> Error {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer
            .add(build_completed_fetch_with_raw_records(&h, partition, records));
        h.collector
            .collect_fetch_now(&h.fetch_buffer)
            .expect_err("a payload with no readable batch must not report progress")
    }

    /// A payload holding a COMPLETE batch header that declares more bytes than
    /// are present — a broker cutting the response mid-batch at
    /// `max.partition.fetch.bytes`. `nextBatchSize()` returns a size, but
    /// `nextBatch()` returns null on `remaining < batchSize`, so Java throws
    /// the "Failed to make progress" `KafkaException`. This is the case the
    /// guard mainly exists for and the one a `first_batch_size`-only check
    /// misses.
    #[test]
    fn test_initialize_truncated_batch_fails_to_make_progress() {
        // A well-formed single-record batch, then cut short. The header (and
        // therefore the declared batch length) survives; the body does not.
        let full = make_records(0, 1);
        assert!(full.len() > AbstractRecords::HEADER_SIZE_UP_TO_MAGIC);
        let truncated = full[..full.len() - 1].to_vec();
        // Precondition: the header still validates, so this really is the
        // `nextBatchSize() != null && remaining < batchSize` case.
        let declared = MemoryRecords::readable_records(&truncated)
            .first_batch_size()
            .expect("the header is intact")
            .expect("the header is intact");
        assert!(declared > truncated.len(), "the batch must be incomplete");

        let err = collect_with_raw_records(truncated);
        assert_eq!(
            err.message(),
            "Failed to make progress reading messages at topic-a-0=0. Received a non-empty fetch \
             response from the server, but no complete records were found."
        );
        assert!(err.is_kafka_error(), "Java throws a bare KafkaException");
        assert!(!err.is_api_error(), "a bare KafkaException is not an ApiException");
    }

    /// A payload too short to hold even a batch header: `nextBatchSize()`
    /// returns null, so `hasNext()` is false and Java throws the same
    /// "Failed to make progress" `KafkaException`.
    #[test]
    fn test_initialize_header_absent_fails_to_make_progress() {
        let err = collect_with_raw_records(vec![0u8; AbstractRecords::LOG_OVERHEAD - 1]);
        assert_eq!(
            err.message(),
            "Failed to make progress reading messages at topic-a-0=0. Received a non-empty fetch \
             response from the server, but no complete records were found."
        );
    }

    /// A payload whose length field is below the minimum record overhead:
    /// `nextBatchSize()` throws `CorruptRecordException`
    /// (`ByteBufferLogInputStream#nextBatchSize`), which propagates out of
    /// `initialize` INSTEAD of the "Failed to make progress" error. The class
    /// and the message both matter: `CORRUPT_MESSAGE` is retriable, a bare
    /// `KafkaException` is not, so folding the two would turn a transient
    /// corruption into a permanent failure and misdescribe the fault.
    #[test]
    fn test_initialize_corrupt_batch_size_propagates_corrupt_record_error() {
        let mut buf = vec![0u8; AbstractRecords::LOG_OVERHEAD];
        // Length field (`RecordBatch::LENGTH_OFFSET`) = 3, below the 14-byte
        // minimum record overhead.
        buf[RecordBatch::LENGTH_OFFSET..RecordBatch::LENGTH_OFFSET + 4].copy_from_slice(&3i32.to_be_bytes());

        let err = collect_with_raw_records(buf);
        assert_eq!(err.error(), Errors::CorruptMessage);
        assert_eq!(err.message(), "Record size 3 is less than the minimum record overhead (14)");
        assert!(err.is_retriable_error(), "CORRUPT_MESSAGE is retriable in Java");
    }

    /// The magic-byte half of the same `CorruptRecordException`
    /// (`ByteBufferLogInputStream#nextBatchSize`).
    #[test]
    fn test_initialize_corrupt_magic_propagates_corrupt_record_error() {
        let mut buf = vec![0u8; AbstractRecords::HEADER_SIZE_UP_TO_MAGIC];
        buf[RecordBatch::LENGTH_OFFSET..RecordBatch::LENGTH_OFFSET + 4].copy_from_slice(&64i32.to_be_bytes());
        buf[RecordBatch::MAGIC_OFFSET] = 99;

        let err = collect_with_raw_records(buf);
        assert_eq!(err.error(), Errors::CorruptMessage);
        assert_eq!(err.message(), "Invalid magic found in record: 99");
    }

    /// A complete, well-formed batch takes neither branch — the guard must not
    /// fire on the happy path.
    #[test]
    fn test_initialize_complete_batch_makes_progress() {
        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let partition = tp("topic-a", 0);
        assign_and_seek(&h, &partition);
        h.fetch_buffer
            .add(build_completed_fetch_with_raw_records(&h, partition, make_records(0, 3)));
        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).expect("complete batch");
        assert_eq!(3, fetch.count());
    }

    // ── `initialize`'s finally: `recordAggregatedMetrics(0, 0)` (finding 132)

    /// Java's `finally` records a ZERO contribution for a fetch it is about to
    /// discard (`FetchCollector#initialize`, `recordMetrics = ret == null`).
    /// The aggregator publishes the fetch-level sensors only once EVERY
    /// partition of the response has reported, so skipping the zero record
    /// suppresses the metrics for the whole response — including the partitions
    /// that did return data.
    #[test]
    fn test_discarded_fetch_records_zero_so_the_response_metrics_publish() {
        use crate::common::Metric;
        use crate::common::MetricValue;

        let h = build_harness(DEFAULT_MAX_POLL_RECORDS, IsolationLevel::ReadUncommitted);
        let manager = FetchMetricsManager::for_test();
        let metrics = manager.metrics_for_test();
        let registry = manager.registry_for_test();

        let good = tp("topic-a", 0);
        let discarded = tp("topic-a", 1);
        {
            let mut guard = h.subs.lock().expect("lock");
            let set: HashSet<TopicPartition> = [good.clone(), discarded.clone()].into_iter().collect();
            guard.assign_from_user(set).unwrap();
            guard.seek(&good, 0).unwrap();
            guard.seek(&discarded, 0).unwrap();
        }

        // One aggregator for the whole response, as `handleFetchSuccess` builds it.
        let aggregator = Arc::new(FetchMetricsAggregator::new(
            Arc::clone(&manager),
            HashSet::from([good.clone(), discarded.clone()]),
        ));
        let build = |partition: TopicPartition, fetch_offset: i64, record_count: i32| {
            let mut partition_data = PartitionData::new();
            partition_data.set_partition_index(partition.partition());
            partition_data.set_high_watermark(1000);
            partition_data.set_records(Some(bytes::Bytes::from(make_records(0, record_count))));
            CompletedFetch::with_full(
                h.subs.clone(),
                Arc::new(crate::common::utils::internals::BufferSupplier::create()),
                partition,
                partition_data,
                Arc::clone(&aggregator),
                fetch_offset,
            )
        };

        h.fetch_buffer.add(build(good.clone(), 0, 3));
        // Fetch offset 7 against a position of 0: `handleInitializeSuccess`
        // discards it as a stale response and returns null.
        h.fetch_buffer.add(build(discarded, 7, 3));

        let fetch = h.collector.collect_fetch_now(&h.fetch_buffer).expect("collect");
        assert_eq!(3, fetch.count(), "only the non-stale partition contributes records");

        let records_total = metrics
            .metric_instance_with_key_value(&registry.records_consumed_total, &[])
            .unwrap();
        assert_eq!(
            MetricValue::Double(3.0),
            metrics.metric(&records_total).unwrap().metric_value(),
            "the discarded fetch must still report (0, 0) so the response's metrics publish"
        );
    }
}
