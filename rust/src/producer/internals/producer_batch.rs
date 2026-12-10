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

//! Producer batch — a batch of records being accumulated for a single partition.
//!
//! Translated from `org.apache.kafka.clients.producer.internals.ProducerBatch`.
//!
//! This class is not thread safe and external synchronization must be used when modifying it.

use crate::producer::RecordMetadata;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;

use log::{debug, error, trace};

use crate::common::Error;
use crate::common::TopicPartition;
use crate::common::header::Header;
use crate::common::header::RecordHeader;
use crate::common::record::TimestampType;
use crate::common::record::internal::AbstractRecords;
use crate::common::record::internal::CompressionRatioEstimator;
use crate::common::record::internal::CompressionType;
use crate::common::record::internal::MemoryRecords;
use crate::common::record::internal::MemoryRecordsBuilder;
use crate::common::record::internal::PendingCompression;
use crate::common::record::internal::Record;
use crate::common::record::internal::RecordBatch;
use crate::common::utils::SystemTime;
use crate::producer::Callback;
use crate::producer::callback::{InlineCallbackData, InlineCallbackTarget, RecordCallback};
use crate::producer::internals::BufferPool;
use crate::producer::internals::FutureRecordMetadata;
use crate::producer::internals::ProduceRequestResult;

/// The final state of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch$FinalState")]
pub enum FinalState {
    Aborted,
    Failed,
    Succeeded,
}

/// Not set sentinel for the atomic final state.
const FINAL_STATE_NONE: u8 = 0;
const FINAL_STATE_ABORTED: u8 = 1;
const FINAL_STATE_FAILED: u8 = 2;
const FINAL_STATE_SUCCEEDED: u8 = 3;

fn to_final_state(val: u8) -> Option<FinalState> {
    match val {
        FINAL_STATE_NONE => None,
        FINAL_STATE_ABORTED => Some(FinalState::Aborted),
        FINAL_STATE_FAILED => Some(FinalState::Failed),
        FINAL_STATE_SUCCEEDED => Some(FinalState::Succeeded),
        _ => unreachable!(),
    }
}

fn from_final_state(state: FinalState) -> u8 {
    match state {
        FinalState::Aborted => FINAL_STATE_ABORTED,
        FinalState::Failed => FINAL_STATE_FAILED,
        FinalState::Succeeded => FINAL_STATE_SUCCEEDED,
    }
}

/// A callback and the associated FutureRecordMetadata argument to pass to it.
///
/// Java's `Thunk` holds the record's `FutureRecordMetadata`; here the record's
/// fields live in the batch's `ProduceRequestResult`, so the index locates them.
#[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch$Thunk")]
pub(crate) struct Thunk {
    pub callback: ThunkCallback,
    pub batch_index: i32,
}

/// A record's delivery callback as its thunk keeps it. The inline form keeps
/// only the record's words: their target is the batch's
/// (`ProducerBatch::inline_target`), so such a record adds no allocation and
/// nothing that another thread has to free.
pub(crate) enum ThunkCallback {
    None,
    Boxed(Box<dyn Callback>),
    Inline(InlineCallbackData),
}

/// A batch of records that is or will be sent.
///
/// This class is not thread safe and external synchronization must be used when modifying it.
#[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch")]
pub struct ProducerBatch {
    /// The time this batch was created (milliseconds).
    pub created_ms: i64,
    /// The topic-partition this batch is destined for.
    pub topic_partition: TopicPartition,
    /// The future result of the produce request for this batch.
    pub produce_future: Arc<ProduceRequestResult>,

    /// Record count.
    pub record_count: i32,
    /// Maximum single record size in the batch (estimated upper bound).
    pub max_record_size: i32,

    /// The list of thunks (callback + future) for each record appended to this batch.
    /// Wrapped in a `Mutex` to allow `complete_future_and_fire_callbacks` (which takes
    /// `&self` due to the atomic state machine) to take ownership of the callbacks.
    thunks: Mutex<Vec<Thunk>>,
    /// The target of the batch's [`ThunkCallback::Inline`] thunks, set by the
    /// first record that has one.
    inline_target: Option<Arc<dyn InlineCallbackTarget>>,
    pub(crate) records_builder: MemoryRecordsBuilder,
    attempts: AtomicI32,
    is_split_batch: bool,
    final_state: AtomicU8,
    buffer_deallocated: bool,
    /// Tracks if the batch has been sent to the NetworkClient.
    inflight: bool,

    last_attempt_ms: i64,
    last_append_time: i64,
    drained_ms: i64,
    retry: bool,
    reopened: bool,

    /// Tracks the current-leader's epoch to which this batch would be sent.
    current_leader_epoch: Option<i32>,
    /// Tracks the attempt in which leader was changed to current_leader_epoch for the 1st time.
    attempts_when_leader_last_changed: i32,
    /// Test seam: counts [`close_for_record_appends`](Self::close_for_record_appends) calls,
    /// standing in for the `ChunkedProducerBatch` subclasses Java's `ChunkedRecordAccumulatorTest`
    /// creates to override `closeForRecordAppends`. `None` unless a test sets it.
    #[cfg(test)]
    pub(crate) close_for_record_appends_calls: Option<Arc<AtomicI32>>,
}

impl ProducerBatch {
    /// Create a new `ProducerBatch`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#ProducerBatch")]
    pub fn new(tp: TopicPartition, records_builder: MemoryRecordsBuilder, created_ms: i64) -> Self {
        Self::with_split(tp, records_builder, created_ms, false)
    }

    /// Create a new `ProducerBatch`, optionally marking it as a split batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#ProducerBatch")]
    pub fn with_split(
        tp: TopicPartition,
        mut records_builder: MemoryRecordsBuilder,
        created_ms: i64,
        is_split_batch: bool,
    ) -> Self {
        let compression_ratio_estimation =
            CompressionRatioEstimator::estimation(tp.topic(), records_builder.compression().compression_type());
        records_builder.set_estimated_compression_ratio(compression_ratio_estimation);

        let produce_future = Arc::new(ProduceRequestResult::new(tp.clone()));

        Self {
            created_ms,
            last_attempt_ms: created_ms,
            records_builder,
            topic_partition: tp,
            last_append_time: created_ms,
            produce_future,
            retry: false,
            is_split_batch,
            current_leader_epoch: None,
            attempts_when_leader_last_changed: 0,
            thunks: Mutex::new(Vec::new()),
            inline_target: None,
            attempts: AtomicI32::new(0),
            final_state: AtomicU8::new(FINAL_STATE_NONE),
            buffer_deallocated: false,
            inflight: false,
            record_count: 0,
            max_record_size: 0,
            drained_ms: 0,
            reopened: false,
            #[cfg(test)]
            close_for_record_appends_calls: None,
        }
    }

    /// Update the leader epoch if a newer leader is known.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#maybeUpdateLeaderEpoch")]
    pub fn maybe_update_leader_epoch(&mut self, latest_leader_epoch: Option<i32>) {
        if let Some(latest) = latest_leader_epoch {
            if self.current_leader_epoch.is_none() || self.current_leader_epoch.unwrap() < latest {
                trace!(
                    "For {}, leader will be updated, current_leader_epoch: {:?}, \
                     attempts_when_leader_last_changed:{}, latest_leader_epoch: {:?}, \
                     current attempt: {}",
                    self,
                    self.current_leader_epoch,
                    self.attempts_when_leader_last_changed,
                    latest_leader_epoch,
                    self.attempts()
                );
                self.attempts_when_leader_last_changed = self.attempts();
                self.current_leader_epoch = Some(latest);
            } else {
                trace!(
                    "For {}, leader wasn't updated, current_leader_epoch: {:?}, \
                     attempts_when_leader_last_changed:{}, latest_leader_epoch: {:?}, \
                     current attempt: {}",
                    self,
                    self.current_leader_epoch,
                    self.attempts_when_leader_last_changed,
                    latest_leader_epoch,
                    self.attempts()
                );
            }
        } else {
            trace!(
                "For {}, leader wasn't updated (empty epoch), current_leader_epoch: {:?}, \
                 attempts_when_leader_last_changed:{}",
                self, self.current_leader_epoch, self.attempts_when_leader_last_changed,
            );
        }
    }

    /// Returns true if the batch is being retried to a newer leader.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#hasLeaderChangedForTheOngoingRetry")]
    pub fn has_leader_changed_for_the_ongoing_retry(&self) -> bool {
        let attempts = self.attempts();
        let is_retry = attempts >= 1;
        if !is_retry {
            return false;
        }
        attempts == self.attempts_when_leader_last_changed
    }

    /// Append the record to the current record set and return the relative offset within that
    /// record set.
    ///
    /// Returns `Ok(future)` if the record was appended, or `Err(callback)` if there isn't
    /// sufficient room (the callback is returned so the caller can retry with a new batch).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#tryAppend")]
    pub fn try_append(
        &mut self,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
        callback: Option<RecordCallback>,
        now: i64,
    ) -> Result<FutureRecordMetadata, Option<RecordCallback>> {
        // `ChunkedProducerBatch.tryAppend`'s override, folded in (PLAN §2.3). A chunked batch never
        // acquires memory itself: the capacity is arranged before the append, by the accumulator
        // attaching chunks (see `extension_bytes_needed` and `add_buffers`). The capacity is
        // verified here only for the batch's first record, which is the one append no caller
        // checks: `append_new_batch` creates the batch and appends straight into it, relying on
        // the stream having been pre-sized. Every later append arrives through
        // `ChunkedRecordAccumulator::try_append`, which evaluates `extension_bytes_needed` itself
        // and attaches chunks before retrying, so repeating the check for those would size the
        // record a second time on every append for no added safety.
        //
        // Java throws `IllegalStateException` here; this signature's refusal is the callback, so
        // the refusal comes back as one and `append_new_batch` — the only caller that can reach it
        // — turns it into that error ([`Self::UNSIZED_FIRST_APPEND_MESSAGE`]). Either way the
        // record is refused before a byte is written, so the stream never overflows.
        //
        // The check lives in a cold, out-of-line helper so a plain batch's per-record path pays
        // only the `record_count == 0` test for it, as Java's plain `ProducerBatch.tryAppend` pays
        // nothing (the override exists only on `ChunkedProducerBatch`).
        if self.record_count == 0 && self.chunked_first_append_lacks_capacity(timestamp, key, value, headers) {
            return Err(callback);
        }

        if !self.records_builder.has_room_for(timestamp, key, value, headers) {
            return Err(callback);
        }

        // Rust-only: a compressed batch's staged records are charged against `buffer.memory`
        // (`MemoryRecordsBuilder::set_staging_charge`). Without room for them, a batch holding
        // records is full: the accumulator closes it and the record goes to a new batch, whose
        // allocation waits for memory as any other, the accumulator first starting the
        // compressions of the batches closed at append, which give their charge back. A new batch's first record is taken all the same, as Java always takes
        // one, and the batch is closed for appends right after it.
        let staging_covered = self.records_builder.reserve_staging(key, value, headers);
        if !staging_covered && self.record_count > 0 {
            return Err(callback);
        }

        self.records_builder.append(timestamp, key, value, headers);
        if !staging_covered {
            // The accumulator finds the batch closed and starts its compression with others
            // (`RecordAccumulator::prepare_drain`).
            let _not_started = self.records_builder.close_for_record_appends_deferring_compression();
        }
        // `KafkaProducer` rejected any record larger than `max.request.size`, an `i32`,
        // so the estimate fits.
        self.max_record_size = self.max_record_size.max(
            i32::try_from(AbstractRecords::estimate_size_in_bytes_upper_bound(
                self.magic(),
                self.records_builder.compression().compression_type(),
                key,
                value,
                headers,
            ))
            .unwrap_or(i32::MAX),
        );
        self.last_append_time = now;

        let key_size = key.map_or(-1, |k| k.len() as i32);
        let value_size = value.map_or(-1, |v| v.len() as i32);

        let future = FutureRecordMetadata::new(
            Arc::clone(&self.produce_future),
            self.record_count,
            timestamp,
            key_size,
            value_size,
            &SystemTime,
        );

        let callback = self.thunk_callback(callback);
        self.thunks
            .lock()
            .unwrap()
            .push(Thunk { callback, batch_index: self.record_count });
        self.record_count += 1;
        Ok(future)
    }

    /// The form `callback` takes in its record's thunk: an inline callback
    /// leaves its target in the batch, which keeps one. An inline callback
    /// with another target than the batch's is boxed.
    fn thunk_callback(&mut self, callback: Option<RecordCallback>) -> ThunkCallback {
        match callback {
            None => ThunkCallback::None,
            Some(RecordCallback::Boxed(callback)) => ThunkCallback::Boxed(callback),
            Some(RecordCallback::Inline(callback)) => match &self.inline_target {
                Some(target) if std::ptr::addr_eq(Arc::as_ptr(target), Arc::as_ptr(&callback.target)) => {
                    ThunkCallback::Inline(callback.data)
                },
                Some(_) => ThunkCallback::Boxed(Box::new(callback)),
                None => {
                    self.inline_target = Some(callback.target);
                    ThunkCallback::Inline(callback.data)
                },
            },
        }
    }

    /// This method is only used by [`split`](Self::split) when splitting a large batch to smaller
    /// ones.
    ///
    /// Returns `Ok(())` if the record has been successfully appended, or returns the
    /// `Thunk` back via `Err(thunk)` if there was no room so it can be reused.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#tryAppendForSplit")]
    fn try_append_for_split(
        &mut self,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
        thunk: Thunk,
        original: &Arc<ProduceRequestResult>,
    ) -> Result<(), Thunk> {
        if !self.records_builder.has_room_for(timestamp, key, value, headers) {
            return Err(thunk);
        }

        self.records_builder.append(timestamp, key, value, headers);
        // `KafkaProducer` rejected any record larger than `max.request.size`, an `i32`,
        // so the estimate fits.
        self.max_record_size = self.max_record_size.max(
            i32::try_from(AbstractRecords::estimate_size_in_bytes_upper_bound(
                self.magic(),
                self.records_builder.compression().compression_type(),
                key,
                value,
                headers,
            ))
            .unwrap_or(i32::MAX),
        );

        let key_size = key.map_or(-1, |k| k.len() as i32);
        let value_size = value.map_or(-1, |v| v.len() as i32);

        let future = FutureRecordMetadata::new(
            Arc::clone(&self.produce_future),
            self.record_count,
            timestamp,
            key_size,
            value_size,
            &SystemTime,
        );

        // Chain the future to the original thunk.
        FutureRecordMetadata::of(Arc::clone(original), thunk.batch_index).chain(future);
        self.thunks
            .lock()
            .unwrap()
            .push(Thunk { callback: thunk.callback, batch_index: self.record_count });
        self.record_count += 1;
        Ok(())
    }

    /// Abort the batch and complete the future and callbacks.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#abort")]
    pub fn abort(&self, error: Error) {
        let prev = self.final_state.compare_exchange(
            FINAL_STATE_NONE,
            FINAL_STATE_ABORTED,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        if prev.is_err() {
            let current = to_final_state(self.final_state.load(Ordering::SeqCst));
            panic!("Batch has already been completed in final state {:?}", current);
        }

        trace!("Aborting batch for partition {}", self.topic_partition);

        let err = Arc::new(error);
        let error_fn: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> = {
            let err = Arc::clone(&err);
            Arc::new(move |_idx| Some((*err).clone()))
        };
        self.complete_future_and_fire_callbacks(
            RecordMetadata::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            Some(error_fn),
        );
    }

    /// Check if the batch has been completed (either successfully or exceptionally).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isDone")]
    pub fn is_done(&self) -> bool {
        self.final_state().is_some()
    }

    /// Complete the batch successfully.
    ///
    /// Returns `true` if the batch was completed as a result of this call.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#complete")]
    pub fn complete(&self, base_offset: i64, log_append_time: i64) -> bool {
        self.done(base_offset, log_append_time, None)
    }

    /// Complete the batch exceptionally.
    ///
    /// Returns `true` if the batch was completed as a result of this call.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#complete")]
    pub fn complete_with_error(
        &self,
        _top_level_error: Error,
        record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync>,
    ) -> bool {
        self.done(RecordMetadata::INVALID_OFFSET, RecordBatch::NO_TIMESTAMP, Some(record_errors))
    }

    /// Finalize the state of a batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#done")]
    fn done(
        &self,
        base_offset: i64,
        log_append_time: i64,
        record_errors: Option<Arc<dyn Fn(i32) -> Option<Error> + Send + Sync>>,
    ) -> bool {
        let try_final_state = if record_errors.is_none() {
            FinalState::Succeeded
        } else {
            FinalState::Failed
        };

        if try_final_state == FinalState::Succeeded {
            trace!(
                "Successfully produced messages to {} with base offset {}.",
                self.topic_partition, base_offset
            );
        } else {
            trace!(
                "Failed to produce messages to {} with base offset {}.",
                self.topic_partition, base_offset
            );
        }

        let prev = self.final_state.compare_exchange(
            FINAL_STATE_NONE,
            from_final_state(try_final_state),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );

        if prev.is_ok() {
            self.complete_future_and_fire_callbacks(base_offset, log_append_time, record_errors);
            return true;
        }

        let current_state = to_final_state(self.final_state.load(Ordering::SeqCst));
        if current_state != Some(FinalState::Succeeded) {
            if try_final_state == FinalState::Succeeded {
                debug!(
                    "ProduceResponse returned {:?} for {} after batch with base offset {} \
                     had already been {:?}.",
                    try_final_state, self.topic_partition, base_offset, current_state
                );
            } else {
                debug!(
                    "Ignored state transition {:?} -> {:?} for {} batch with base offset {}",
                    current_state, try_final_state, self.topic_partition, base_offset
                );
            }
        } else {
            panic!(
                "A {:?} batch must not attempt another state change to {:?}",
                current_state, try_final_state
            );
        }
        false
    }

    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#completeFutureAndFireCallbacks")]
    fn complete_future_and_fire_callbacks(
        &self,
        base_offset: i64,
        log_append_time: i64,
        record_errors: Option<Arc<dyn Fn(i32) -> Option<Error> + Send + Sync>>,
    ) {
        // Set the future before invoking the callbacks as we rely on its state for the
        // `on_completion` call.
        self.produce_future.set(base_offset, log_append_time, record_errors.clone());

        // Java's `ProducerBatch` thunk callback is the `AppendCallbacks` wrapper
        // installed by `KafkaProducer.doSend`
        // (`org.apache.kafka.clients.producer.KafkaProducer.AppendCallbacks#onCompletion`),
        // which substitutes a sentinel `RecordMetadata` (real topic-partition
        // kept, offset/batch-index/timestamp/sizes all `-1`) whenever it is
        // invoked with `null` metadata, before ever reaching the user's own
        // `Callback`. Rust's `Thunk.callback` is the raw user `Callback` (no
        // such wrapper — see `RecordAccumulator::append`'s doc comment on why),
        // so this method must perform that substitution itself to keep the
        // documented `Callback` contract ("metadata is `Some` even on error,
        // with a sentinel `-1` offset") true for every failure path, not just
        // `KafkaProducer`'s pre-append `handle_api_error`.
        let sentinel_metadata = record_errors
            .as_ref()
            .map(|_| RecordMetadata::new(self.topic_partition.clone(), -1, -1, RecordBatch::NO_TIMESTAMP, -1, -1));

        // Execute callbacks — matches Java's loop in completeFutureAndFireCallbacks.
        // Take ownership of the thunks so we can consume FnOnce callbacks.
        let mut thunks = self.thunks.lock().unwrap();
        for (i, thunk) in thunks.iter_mut().enumerate() {
            let callback = std::mem::replace(&mut thunk.callback, ThunkCallback::None);
            if !matches!(callback, ThunkCallback::None) {
                // Java's try/catch sits INSIDE the loop
                // (`org.apache.kafka.clients.producer.internals.ProducerBatch#completeFutureAndFireCallbacks`),
                // which is what isolates each user
                // callback: one bad callback must neither skip the remaining records
                // nor stop `produceFuture.done()` from running.
                //
                // `Callback` is infallible in Rust, so the only failure channel is a
                // panic. Left uncaught it escaped this loop, so `produce_future` was
                // never marked done — `ProduceRequestResult::await_completion` waits
                // on a `watch` that would then never be set, hanging every
                // `send().await` in the batch and any `flush()` — and it poisoned
                // `self.thunks` while its guard was held. Same shape as
                // `NetworkClient::complete_responses`, which translates the same Java
                // idiom.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if let Some(ref errors_fn) = record_errors {
                        let error = errors_fn(i as i32);
                        self.fire_thunk(callback, sentinel_metadata.as_ref(), error.as_ref());
                    } else {
                        let metadata = FutureRecordMetadata::value_at(&self.produce_future, thunk.batch_index);
                        self.fire_thunk(callback, Some(&metadata), None);
                    }
                }));
                if let Err(payload) = result {
                    error!(
                        "Error executing user-provided callback on message for topic-partition '{}': {:?}",
                        self.topic_partition, payload
                    );
                }
            }
        }
        drop(thunks);

        self.produce_future.done();
    }

    /// `Callback.onCompletion` of a thunk's callback. An inline one borrows
    /// the batch's target, so nothing is counted or freed per record.
    fn fire_thunk(&self, callback: ThunkCallback, metadata: Option<&RecordMetadata>, error: Option<&Error>) {
        match callback {
            ThunkCallback::None => {},
            ThunkCallback::Boxed(callback) => callback.on_completion(metadata, error),
            ThunkCallback::Inline(data) => {
                if let Some(target) = &self.inline_target {
                    target.on_completion(data, metadata, error);
                }
            },
        }
    }

    /// Split the batch into smaller batches.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#split")]
    pub fn split(&mut self, split_batch_size: i32) -> VecDeque<ProducerBatch> {
        let memory_records = self.validate_and_get_records();
        let mut batches = self.split_records_into_batches(&memory_records, split_batch_size);
        self.finalize_split_batches(&mut batches);
        batches
    }

    fn validate_and_get_records(&mut self) -> MemoryRecords {
        let memory_records = self.records_builder.build();
        let batch_count = memory_records.batches().count();
        if batch_count == 0 {
            panic!("Cannot split an empty producer batch.");
        }
        if batch_count > 1 {
            panic!("A producer batch should only have one record batch.");
        }
        // Check magic and compression
        let first_batch = memory_records.batches().next().unwrap();
        if first_batch.magic() < RecordBatch::MAGIC_VALUE_V2 && first_batch.compression_type() == CompressionType::None
        {
            panic!("Batch splitting cannot be used with non-compressed messages with version v0 and v1");
        }
        memory_records
    }

    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#splitRecordsIntoBatches")]
    fn split_records_into_batches(
        &mut self,
        memory_records: &MemoryRecords,
        split_batch_size: i32,
    ) -> VecDeque<ProducerBatch> {
        let mut batches = VecDeque::new();
        let mut thunk_iter = std::mem::take(&mut *self.thunks.lock().unwrap()).into_iter();
        let mut current_batch: Option<ProducerBatch> = None;

        for record in memory_records.records() {
            let key = record.key();
            let value = record.value();
            let headers: Vec<RecordHeader> = record
                .headers()
                .iter()
                .map(|h| RecordHeader::new(h.key().to_string(), h.value().map(|v: &[u8]| v.to_vec())))
                .collect();
            let timestamp = record.timestamp();

            let thunk = thunk_iter.next().expect("thunk iterator exhausted before records");

            if current_batch.is_none() {
                let mut first = self.create_batch_off_accumulator_for_record(key, value, &headers, split_batch_size);
                first.inline_target = self.inline_target.clone();
                current_batch = Some(first);
            }

            let b = current_batch.as_mut().unwrap();
            if let Err(returned_thunk) =
                b.try_append_for_split(timestamp, key, value, &headers, thunk, &self.produce_future)
            {
                // Current batch is full, close it and start a new one
                let mut completed_batch = current_batch.take().unwrap();
                completed_batch.close_for_record_appends();
                batches.push_back(completed_batch);

                let mut new_batch =
                    self.create_batch_off_accumulator_for_record(key, value, &headers, split_batch_size);
                new_batch.inline_target = self.inline_target.clone();
                // The first record in a new batch always fits because has_room_for
                // returns true when num_records == 0.
                if new_batch
                    .try_append_for_split(timestamp, key, value, &headers, returned_thunk, &self.produce_future)
                    .is_err()
                {
                    panic!("first record in a new batch always fits");
                }
                current_batch = Some(new_batch);
            }
        }

        // Close the last batch
        if let Some(mut b) = current_batch.take() {
            b.close_for_record_appends();
            batches.push_back(b);
        }

        batches
    }

    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#finalizeSplitBatches")]
    fn finalize_split_batches(&self, batches: &mut VecDeque<ProducerBatch>) {
        // Chain all split batch ProduceRequestResults to the original batch's produceFuture
        for split_batch in batches.iter() {
            self.produce_future.add_dependent(Arc::clone(&split_batch.produce_future));
        }

        let error_fn: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> =
            Arc::new(|_idx| Some(Error::record_batch_too_large("Record batch too large".to_string())));
        self.produce_future
            .set(RecordMetadata::INVALID_OFFSET, RecordBatch::NO_TIMESTAMP, Some(error_fn));
        self.produce_future.done();

        self.assign_producer_state_to_batches(batches);
    }

    /// Carries this batch's producer state onto the split batches, giving each one a
    /// base sequence derived from its predecessor's record count.
    ///
    /// Translated from `ProducerBatch#assignProducerStateToBatches`, reached from
    /// `ProducerBatch#finalizeSplitBatches`.
    ///
    /// This was previously omitted, on the strength of
    /// `createBatchOffAccumulatorForRecord`'s comment that producer state "will be set
    /// when the batch is dequeued for sending". That comment is about the *fresh*
    /// batch; `assignProducerStateToBatches` then fills it in before `split` returns,
    /// which is what `splitAndReenqueue`'s own comment ("they already have assigned
    /// sequences", in `RecordAccumulator#splitAndReenqueue`) refers to. Without it,
    /// `RecordAccumulator::split_and_reenqueue` cannot call `addInFlightBatch` on an
    /// idempotent producer — it fails with "Can't track batch for partition … when
    /// sequence is not set" — so a `MESSAGE_TOO_LARGE` response would break the
    /// idempotent send path. Surfaced by Milestone 11 Phase 4, which is the first
    /// phase where the accumulator has a `TransactionManager` at all.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#assignProducerStateToBatches")]
    fn assign_producer_state_to_batches(&self, batches: &mut VecDeque<ProducerBatch>) {
        if !self.has_sequence() {
            return;
        }
        let mut sequence = self.base_sequence();
        let producer_id = self.producer_id();
        let producer_epoch = self.producer_epoch();
        let is_transactional = self.is_transactional();
        for new_batch in batches.iter_mut() {
            new_batch.set_producer_state(producer_id, producer_epoch, sequence, is_transactional);
            sequence += new_batch.record_count;
        }
    }

    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#createBatchOffAccumulatorForRecord")]
    fn create_batch_off_accumulator_for_record(
        &self,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
        batch_size: i32,
    ) -> ProducerBatch {
        let initial_size = (AbstractRecords::estimate_size_in_bytes_upper_bound(
            self.magic(),
            self.records_builder.compression().compression_type(),
            key,
            value,
            headers,
        ))
        .max(batch_size as i64) as usize;

        let builder = MemoryRecords::builder_with_initial_capacity_magic(
            initial_size,
            self.magic(),
            self.records_builder.compression().clone(),
            TimestampType::CreateTime,
            0,
        );
        ProducerBatch::with_split(self.topic_partition.clone(), builder, self.created_ms, true)
    }

    /// Returns whether the batch uses compression.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isCompressed")]
    pub fn is_compressed(&self) -> bool {
        self.records_builder.compression().compression_type() != CompressionType::None
    }

    /// Whether the delivery timeout has been reached.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#hasReachedDeliveryTimeout")]
    pub fn has_reached_delivery_timeout(&self, delivery_timeout_ms: i64, now: i64) -> bool {
        delivery_timeout_ms <= now - self.created_ms
    }

    /// The final state of this batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#finalState")]
    pub fn final_state(&self) -> Option<FinalState> {
        to_final_state(self.final_state.load(Ordering::SeqCst))
    }

    /// The number of delivery attempts.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#attempts")]
    pub fn attempts(&self) -> i32 {
        self.attempts.load(Ordering::SeqCst)
    }

    /// Re-enqueue this batch for retry.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#reenqueued")]
    pub fn reenqueued(&mut self, now: i64) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.last_attempt_ms = self.last_append_time.max(now);
        self.last_append_time = self.last_append_time.max(now);
        self.retry = true;
    }

    /// The time the batch has been in the queue.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#queueTimeMs")]
    pub fn queue_time_ms(&self) -> i64 {
        self.drained_ms - self.created_ms
    }

    /// How long the batch has waited since the last attempt.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#waitedTimeMs")]
    pub fn waited_time_ms(&self, now_ms: i64) -> i64 {
        (now_ms - self.last_attempt_ms).max(0)
    }

    /// Mark the batch as drained at the given time.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#drained")]
    pub fn drained(&mut self, now_ms: i64) {
        self.drained_ms = self.drained_ms.max(now_ms);
    }

    /// Whether this batch was created by splitting a larger batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isSplitBatch")]
    pub fn is_split_batch(&self) -> bool {
        self.is_split_batch
    }

    /// Returns if the batch is being retried for sending to kafka.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#inRetry")]
    pub fn in_retry(&self) -> bool {
        self.retry
    }

    /// The built memory records for this batch.
    ///
    /// Translated from `ProducerBatch#records`, which
    /// is a bare `recordsBuilder.build()` and is therefore **re-callable**: the send
    /// path calls it to serialise the produce request, and `split` calls it again (via
    /// `validateAndGetRecordBatch`) when the broker answers `MESSAGE_TOO_LARGE`.
    ///
    /// The returned [`MemoryRecords`] wraps a refcounted [`bytes::Bytes`], so this
    /// clones a handle, not the record bytes (CLAUDE.md §14).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#records")]
    pub fn records(&mut self) -> MemoryRecords {
        self.records_builder.build()
    }

    /// The estimated size in bytes of the batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#estimatedSizeInBytes")]
    pub fn estimated_size_in_bytes(&self) -> usize {
        self.records_builder.estimated_size_in_bytes()
    }

    /// The compression ratio of the batch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#compressionRatio")]
    pub fn compression_ratio(&self) -> f64 {
        self.records_builder.compression_ratio()
    }

    /// Whether the batch is full.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isFull")]
    pub fn is_full(&self) -> bool {
        self.records_builder.is_full()
    }

    /// Set the producer state for idempotent/transactional producing.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#setProducerState")]
    pub fn set_producer_state(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        is_transactional: bool,
    ) {
        self.records_builder
            .set_producer_state(producer_id, producer_epoch, base_sequence, is_transactional);
    }

    /// Reset the producer state (for sequence number reset).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#resetProducerState")]
    pub fn reset_producer_state(&mut self, producer_id: i64, producer_epoch: i16, base_sequence: i32) {
        debug!(
            "Resetting sequence number of batch with current sequence {} for partition {} to {}",
            self.base_sequence(),
            self.topic_partition,
            base_sequence
        );
        self.reopened = true;
        self.records_builder.reopen_and_rewrite_producer_state(
            producer_id,
            producer_epoch,
            base_sequence,
            self.is_transactional(),
        );
    }

    /// `ChunkedProducerBatch.tryAppend`'s first-record capacity check: whether this is a chunked
    /// batch whose stream lacks capacity for `key` / `value` / `headers`. Kept out of line and
    /// cold so the plain batch's [`try_append`](Self::try_append) stays as small as before the fold.
    #[cold]
    #[inline(never)]
    fn chunked_first_append_lacks_capacity(
        &self,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[RecordHeader],
    ) -> bool {
        self.is_chunked() && self.extension_bytes_needed(timestamp, key, value, headers) != 0
    }

    /// Release resources required for record appends (e.g. compression buffers).
    ///
    /// # Translation notes
    ///
    /// A compressed batch's staged records are not compressed here: the accumulator starts the
    /// compressions of a node's closed batches on the CPU pool when they total at least 64 KiB
    /// staged, and otherwise `close()` compresses them in place on its caller, the Sender's drain
    /// (`RecordAccumulator::prepare_drain`).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#closeForRecordAppends")]
    pub fn close_for_record_appends(&mut self) {
        #[cfg(test)]
        if let Some(calls) = &self.close_for_record_appends_calls {
            calls.fetch_add(1, Ordering::Relaxed);
        }
        let _not_started = self.records_builder.close_for_record_appends_deferring_compression();
    }

    /// The compression of the batch's records, from when the batch is closed for appends until
    /// it is closed; started on the CPU pool or not yet. `None` for a batch that stages no
    /// records: uncompressed, or over a chunked stream, compressed as its records are appended.
    /// Rust-only: see `RecordAccumulator::prepare_drain`.
    pub(crate) fn pending_compression(&self) -> Option<&Arc<PendingCompression>> {
        self.records_builder.pending_compression()
    }

    /// The size [`estimated_size_in_bytes`](Self::estimated_size_in_bytes) will return once the
    /// batch is closed, when its records have already been compressed on the CPU pool; `None`
    /// otherwise. Rust-only: see `RecordAccumulator::prepare_drain`.
    pub(crate) fn compressed_size_in_bytes(&self) -> Option<usize> {
        self.records_builder.compressed_size_in_bytes()
    }

    /// Close this batch, updating compression ratio estimates.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#close")]
    pub fn close(&mut self) {
        self.records_builder.close();
        if !self.records_builder.is_control_batch() {
            CompressionRatioEstimator::update_estimation(
                self.topic_partition.topic(),
                self.records_builder.compression().compression_type(),
                self.records_builder.compression_ratio() as f32,
            );
        }
        self.reopened = false;
    }

    /// Abort the record builder and reset the state of the underlying buffer.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#abortRecordAppends")]
    pub fn abort_record_appends(&mut self) {
        self.records_builder.abort();
    }

    /// The bytes the builder's staging charge holds, `None` without one.
    #[cfg(test)]
    pub(crate) fn staging_reserved_for_test(&self) -> Option<usize> {
        self.records_builder.staging_reserved()
    }

    /// The length and capacity of the builder's staging buffer, `None` when it stages nothing.
    #[cfg(test)]
    pub(crate) fn staged_for_test(&self) -> Option<(usize, usize)> {
        self.records_builder.staged()
    }

    /// Whether the records have been built (closed).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isClosed")]
    pub fn is_closed(&self) -> bool {
        self.records_builder.is_closed()
    }

    /// Returns a reference to the underlying buffer.
    // No Rust caller today (outside tests). Kept because it translates a Java
    // method and DoD #2 requires the translated class to carry all of them; the
    // `dead_code` lint only became visible once `KafkaProducer::with_options`
    // stopped leaking this type through a `pub` signature.
    #[expect(dead_code)]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#buffer")]
    pub fn buffer(&mut self) -> Result<&[u8], Error> {
        self.records_builder.buffer()
    }

    /// Takes ownership of the underlying buffer, leaving an empty one in its place.
    ///
    /// Used by [`deallocate_buffer`](Self::deallocate_buffer) to return the actual batch buffer
    /// to the pool rather than allocating a new one. Single-buffer batches only: a chunked
    /// batch's memory is its chunks, which `deallocate_buffer` returns through the stream.
    fn take_buffer(&mut self) -> BytesMut {
        debug_assert!(!self.is_chunked(), "a chunked batch's memory is returned through its stream");
        self.records_builder.take_buffer()
    }

    /// Return this batch's buffer memory to the pool. The default single-buffer batch returns
    /// the pooled buffer at its initial capacity; a chunked batch (`ChunkedProducerBatch`'s
    /// override, folded in here per PLAN §2.3) returns its remaining chunks (fully-unused chunks
    /// are released earlier, at close).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#deallocateBuffer")]
    pub(crate) fn deallocate_buffer(&mut self, pool: &BufferPool) {
        if let Some(stream) = self.records_builder.buffer_stream_mut().as_chunked_mut() {
            // `ChunkedProducerBatch.deallocateBuffer`: `stream().deallocate(pool)`.
            stream.deallocate_with_pool(Some(pool));
            return;
        }
        let initial_capacity = self.initial_capacity();
        let buffer = self.take_buffer();
        pool.deallocate_with_size(buffer, initial_capacity);
    }

    /// Credit this batch's memory back to the pool when it is unexpectedly still inflight
    /// (KAFKA-19012): the buffer can't be touched (the network may still be reading it), so the
    /// default donates a fresh same-capacity buffer. A chunked batch (`ChunkedProducerBatch`'s
    /// override) instead returns the actual chunks — safe, because its inflight bytes live in the
    /// separate flattened buffer (see `ChunkedByteBufferOutputStream::buffer`).
    ///
    /// The chunked half is to be reviewed when removing the flatten (KAFKA-20580): once the
    /// producer sends directly from the chunks, the chunks themselves hold the inflight bytes, so
    /// returning them here would be unsafe.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#deallocateInflightBuffer")]
    pub(crate) fn deallocate_inflight_buffer(&mut self, pool: &BufferPool) {
        if let Some(stream) = self.records_builder.buffer_stream_mut().as_chunked_mut() {
            // `ChunkedProducerBatch.deallocateInflightBuffer`: `stream().deallocate(pool)`.
            stream.deallocate_with_pool(Some(pool));
            return;
        }
        // Java's `ByteBuffer.allocate` zero-fills only because the JVM zeroes every array; the
        // pool hands buffers out cleared and the builder writes before it reads, so none is needed.
        pool.deallocate(BytesMut::with_capacity(self.initial_capacity()));
    }

    /// Returns the initial capacity of the buffer.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#initialCapacity")]
    pub fn initial_capacity(&self) -> usize {
        self.records_builder.initial_capacity()
    }

    /// The magic version.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#magic")]
    pub fn magic(&self) -> i8 {
        self.records_builder.magic()
    }

    /// The producer ID.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#producerId")]
    pub fn producer_id(&self) -> i64 {
        self.records_builder.producer_id()
    }

    /// The producer epoch.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#producerEpoch")]
    pub fn producer_epoch(&self) -> i16 {
        self.records_builder.producer_epoch()
    }

    /// The base sequence.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#baseSequence")]
    pub fn base_sequence(&self) -> i32 {
        self.records_builder.base_sequence()
    }

    /// The last sequence number.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#lastSequence")]
    pub fn last_sequence(&self) -> i32 {
        self.records_builder.base_sequence() + self.records_builder.num_records() - 1
    }

    /// Whether this batch has a sequence assigned.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#hasSequence")]
    pub fn has_sequence(&self) -> bool {
        self.base_sequence() != RecordBatch::NO_SEQUENCE
    }

    /// Whether this batch is transactional.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isTransactional")]
    pub fn is_transactional(&self) -> bool {
        self.records_builder.is_transactional()
    }

    /// Whether the sequence has been reset.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#sequenceHasBeenReset")]
    pub fn sequence_has_been_reset(&self) -> bool {
        self.reopened
    }

    /// Whether the buffer has been deallocated.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isBufferDeallocated")]
    pub fn is_buffer_deallocated(&self) -> bool {
        self.buffer_deallocated
    }

    /// Mark the buffer as deallocated.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#markBufferDeallocated")]
    pub fn mark_buffer_deallocated(&mut self) {
        self.buffer_deallocated = true;
    }

    /// Whether the batch is in-flight.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#isInflight")]
    pub fn is_inflight(&self) -> bool {
        self.inflight
    }

    /// Set the inflight status.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#setInflight")]
    pub fn set_inflight(&mut self, inflight: bool) {
        self.inflight = inflight;
    }

    /// The current leader epoch (visible for testing).
    #[cfg_attr(not(test), expect(dead_code))]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#currentLeaderEpoch")]
    pub fn current_leader_epoch(&self) -> Option<i32> {
        self.current_leader_epoch
    }

    /// The attempt number when the leader was last changed (visible for testing).
    #[cfg_attr(not(test), expect(dead_code))]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatch#attemptsWhenLeaderLastChanged")]
    pub fn attempts_when_leader_last_changed(&self) -> i32 {
        self.attempts_when_leader_last_changed
    }
}

impl std::fmt::Display for ProducerBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ProducerBatch(topicPartition={}, recordCount={})",
            self.topic_partition, self.record_count
        )
    }
}

impl std::fmt::Debug for ProducerBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProducerBatch")
            .field("topic_partition", &self.topic_partition)
            .field("record_count", &self.record_count)
            .field("created_ms", &self.created_ms)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::compress::Compression;
    use crate::common::protocol::Errors;

    const NOW: i64 = 1488748346917;

    fn make_tp() -> TopicPartition {
        TopicPartition::new("topic".to_string(), 1)
    }

    fn make_builder() -> MemoryRecordsBuilder {
        MemoryRecords::builder_with_initial_capacity(512, Compression::none().build(), TimestampType::CreateTime, 128)
    }

    /// Translated from `ProducerBatchTest.testBatchAbort`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchAbort")]
    fn test_batch_abort() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let future = batch
            .try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW)
            .unwrap_or_else(|_| panic!("Append should succeed"));

        let error = Error::with_message(Errors::UnknownServerError, "test abort");
        batch.abort(error);
        assert!(future.is_done());

        // subsequent completion should be ignored
        assert!(!batch.complete(500, 2342342341));
        assert!(batch.is_done());
    }

    /// Translated from `ProducerBatchTest.testBatchCannotAbortTwice`.
    #[test]
    #[should_panic(expected = "Batch has already been completed")]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchCannotAbortTwice")]
    fn test_batch_cannot_abort_twice() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        batch
            .try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW)
            .unwrap_or_else(|_| panic!("Append should succeed"));

        let error = Error::with_message(Errors::UnknownServerError, "test abort");
        batch.abort(error);

        // This should panic
        let error2 = Error::with_message(Errors::UnknownServerError, "test abort 2");
        batch.abort(error2);
    }

    /// Translated from `ProducerBatchTest.testBatchCannotCompleteTwice`.
    ///
    /// Java: `assertThrows(IllegalStateException.class, () -> batch.complete(1000L, 20L))`
    /// Rust: panics because a Succeeded batch must not attempt another state change to Succeeded.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchCannotCompleteTwice")]
    fn test_batch_cannot_complete_twice() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        batch
            .try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW)
            .unwrap_or_else(|_| panic!("Append should succeed"));

        assert!(batch.complete(500, 10));

        // Second complete should panic (IllegalStateException in Java).
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            batch.complete(1000, 20);
        }));
        assert!(result.is_err(), "Second complete should panic");
    }

    /// `ProducerBatch.completeFutureAndFireCallbacks` puts its `try`/`catch`
    /// **inside** the per-record loop, so one bad user
    /// callback neither skips the remaining records nor stops
    /// `produceFuture.done()`:
    ///
    /// ```java
    /// } catch (Exception e) {
    ///     log.error("Error executing user-provided callback on message for topic-partition '{}'", topicPartition, e);
    /// }
    /// ```
    ///
    /// `Callback` is infallible in Rust, so the only failure channel is a panic.
    /// Uncaught it escaped the loop, which meant (1) the later records' callbacks
    /// were skipped, (2) `produce_future.done()` never ran — so every
    /// `send().await` in the batch and any `flush()` hung forever — and (3)
    /// `self.thunks` was poisoned while its guard was held.
    #[tokio::test]
    async fn a_panicking_user_callback_does_not_abort_the_batch_completion() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);

        let first_ran = Arc::new(AtomicI32::new(0));
        let third_ran = Arc::new(AtomicI32::new(0));

        let first = Arc::clone(&first_ran);
        batch
            .try_append(
                NOW,
                None,
                Some(&[0u8; 10]),
                &[],
                Some(RecordCallback::Boxed(Box::new(
                    move |_: Option<&RecordMetadata>, _: Option<&Error>| {
                        first.fetch_add(1, Ordering::SeqCst);
                    },
                ))),
                NOW,
            )
            .unwrap_or_else(|_| panic!("Append should succeed"));

        batch
            .try_append(
                NOW,
                None,
                Some(&[0u8; 10]),
                &[],
                Some(RecordCallback::Boxed(Box::new(
                    |_: Option<&RecordMetadata>, _: Option<&Error>| panic!("user callback blew up"),
                ))),
                NOW,
            )
            .unwrap_or_else(|_| panic!("Append should succeed"));

        let third = Arc::clone(&third_ran);
        batch
            .try_append(
                NOW,
                None,
                Some(&[0u8; 10]),
                &[],
                Some(RecordCallback::Boxed(Box::new(
                    move |_: Option<&RecordMetadata>, _: Option<&Error>| {
                        third.fetch_add(1, Ordering::SeqCst);
                    },
                ))),
                NOW,
            )
            .unwrap_or_else(|_| panic!("Append should succeed"));

        // The panicking callback must not escape `complete`.
        assert!(batch.complete(500, 10), "the batch must complete");

        assert_eq!(
            first_ran.load(Ordering::SeqCst),
            1,
            "the callback before the panic must have run"
        );
        assert_eq!(
            third_ran.load(Ordering::SeqCst),
            1,
            "the callback after the panic must still run — Java's catch is inside the loop"
        );
        assert!(batch.is_done(), "the batch must be marked done");
        // `produce_future.done()` must have run: this would hang forever otherwise.
        tokio::time::timeout(std::time::Duration::from_secs(5), batch.produce_future.await_completion())
            .await
            .expect("produce_future.done() must run even when a user callback panics");
        // The thunks mutex must not be poisoned.
        assert!(batch.thunks.lock().is_ok(), "the thunks mutex must not be poisoned");
    }

    /// Translated from `ProducerBatchTest.testBatchExpiration`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchExpiration")]
    fn test_batch_expiration() {
        let delivery_timeout_ms: i64 = 10240;
        let batch = ProducerBatch::new(make_tp(), make_builder(), NOW);

        // Set `now` to 2ms before the create time.
        assert!(!batch.has_reached_delivery_timeout(delivery_timeout_ms, NOW - 2));
        // Set `now` to deliveryTimeoutMs.
        assert!(batch.has_reached_delivery_timeout(delivery_timeout_ms, NOW + delivery_timeout_ms));
    }

    /// Translated from `ProducerBatchTest.testBatchExpirationAfterReenqueue`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchExpirationAfterReenqueue")]
    fn test_batch_expiration_after_reenqueue() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        // Set batch.retry = true
        batch.reenqueued(NOW);
        // Set `now` to 2ms before the create time.
        assert!(!batch.has_reached_delivery_timeout(10240, NOW - 2));
    }

    /// Translated from `ProducerBatchTest.testShouldNotAttemptAppendOnceRecordsBuilderIsClosedForAppends`.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testShouldNotAttemptAppendOnceRecordsBuilderIsClosedForAppends"
    )]
    fn test_should_not_attempt_append_once_records_builder_is_closed_for_appends() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let result0 = batch.try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW);
        assert!(result0.is_ok());

        batch.close_for_record_appends();

        // After closing for record appends, try_append should return Err (no room).
        let result1 = batch.try_append(NOW + 1, None, Some(&[0u8; 10]), &[], None, NOW + 1);
        assert!(result1.is_err());
    }

    /// Translated from `ProducerBatchTest.testSplitPreservesHeaders`.
    ///
    /// Only tests with NONE compression since we only support NONE currently
    /// in record-level iteration.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testSplitPreservesHeaders")]
    fn test_split_preserves_headers() {
        let builder = MemoryRecords::builder_with_buffer_magic(
            BytesMut::zeroed(1024),
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        let mut batch = ProducerBatch::new(make_tp(), builder, NOW);

        let header = RecordHeader::new("header-key".to_string(), Some(b"header-value".to_vec()));

        let mut count = 0;
        loop {
            let result = batch.try_append(NOW, Some(b"hi"), Some(b"there"), std::slice::from_ref(&header), None, NOW);
            if result.is_err() {
                break;
            }
            count += 1;
        }
        assert!(count > 1, "Should have appended multiple records");

        let batches = batch.split(200);
        assert!(batches.len() >= 2, "This batch should be split to multiple small batches.");

        for mut split_batch in batches {
            let records = split_batch.records();
            for record_batch in records.batches() {
                use crate::common::record::internal::Record;
                for record in record_batch.iter_records().unwrap() {
                    let hdrs = record.headers();
                    assert_eq!(1, hdrs.len(), "Header size should be 1.");
                    assert_eq!("header-key", hdrs[0].key(), "Header key should be 'header-key'.");
                    assert_eq!(
                        b"header-value",
                        hdrs[0].value().unwrap(),
                        "Header value should be 'header-value'."
                    );
                }
            }
        }
    }

    /// Translated from `ProducerBatchTest.testWithLeaderChangesAcrossRetries`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testWithLeaderChangesAcrossRetries")]
    fn test_with_leader_changes_across_retries() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);

        // Starting state for the batch, no attempt made to send it yet.
        assert_eq!(None, batch.current_leader_epoch());
        assert_eq!(0, batch.attempts_when_leader_last_changed());
        batch.maybe_update_leader_epoch(None);
        assert!(!batch.has_leader_changed_for_the_ongoing_retry());

        // 1st attempt [Not a retry] to send the batch.
        let mut batch_leader_epoch = 100;
        batch.maybe_update_leader_epoch(Some(batch_leader_epoch));
        assert!(
            !batch.has_leader_changed_for_the_ongoing_retry(),
            "batch leader is assigned for 1st time"
        );
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(0, batch.attempts_when_leader_last_changed());

        // 2nd attempt [1st retry] to send the batch to a new leader.
        batch_leader_epoch = 101;
        batch.reenqueued(0);
        batch.maybe_update_leader_epoch(Some(batch_leader_epoch));
        assert!(batch.has_leader_changed_for_the_ongoing_retry(), "batch leader has changed");
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(1, batch.attempts_when_leader_last_changed());

        // 2nd attempt [1st retry] still ongoing, yet to be made.
        batch.maybe_update_leader_epoch(Some(batch_leader_epoch));
        assert!(batch.has_leader_changed_for_the_ongoing_retry(), "batch leader has changed");
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(1, batch.attempts_when_leader_last_changed());

        // 3rd attempt [2nd retry] to the same leader-epoch(101).
        batch.reenqueued(0);
        batch.maybe_update_leader_epoch(Some(batch_leader_epoch));
        assert!(
            !batch.has_leader_changed_for_the_ongoing_retry(),
            "batch leader has not changed"
        );
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(1, batch.attempts_when_leader_last_changed());

        // Attempt made to update batch leader-epoch to an older leader-epoch(100).
        batch.maybe_update_leader_epoch(Some(batch_leader_epoch - 1));
        assert!(
            !batch.has_leader_changed_for_the_ongoing_retry(),
            "batch leader has not changed"
        );
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(1, batch.attempts_when_leader_last_changed());

        // Attempt made to update batch leader-epoch to an unknown leader(None).
        batch.maybe_update_leader_epoch(None);
        assert!(
            !batch.has_leader_changed_for_the_ongoing_retry(),
            "batch leader has not changed"
        );
        assert_eq!(Some(batch_leader_epoch), batch.current_leader_epoch());
        assert_eq!(1, batch.attempts_when_leader_last_changed());
    }

    /// Translated from `ProducerBatchTest.testCompleteExceptionallyWithRecordErrors`.
    #[test]
    fn test_complete_with_error_and_record_errors() {
        let record_count = 5;
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);

        let mut futures = Vec::new();
        for _ in 0..record_count {
            let future = batch
                .try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW)
                .unwrap_or_else(|_| panic!("Append should succeed"));
            futures.push(future);
        }
        assert_eq!(record_count, batch.record_count);

        // Create per-record exceptions for records 0 and 3.
        let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> = Arc::new(|idx: i32| -> Option<Error> {
            match idx {
                0 | 3 => Some(Error::with_message(Errors::UnknownServerError, format!("record error {}", idx))),
                _ => Some(Error::with_message(Errors::UnknownServerError, "top level")),
            }
        });

        let top_level_error = Error::with_message(Errors::UnknownServerError, "top level");
        batch.complete_with_error(top_level_error, record_errors);
        assert!(batch.is_done());

        for future in &futures {
            assert!(future.is_done());
        }
    }

    /// Basic test: try_append succeeds and returns a FutureRecordMetadata.
    #[test]
    fn test_try_append_basic() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let future = batch.try_append(NOW, Some(b"key"), Some(b"value"), &[], None, NOW);
        assert!(future.is_ok(), "First append should succeed");
        assert_eq!(1, batch.record_count);

        let future2 = batch.try_append(NOW, Some(b"key2"), Some(b"value2"), &[], None, NOW);
        assert!(future2.is_ok(), "Second append should succeed");
        assert_eq!(2, batch.record_count);
    }

    /// Test that estimated_size_in_bytes increases as records are appended.
    #[test]
    fn test_estimated_size_increases() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let initial_size = batch.estimated_size_in_bytes();
        let _ = batch.try_append(NOW, Some(b"key"), Some(b"value"), &[], None, NOW);
        let after_first = batch.estimated_size_in_bytes();
        assert!(after_first > initial_size, "Size should increase after appending a record");
    }

    /// Test close and is_closed.
    #[test]
    fn test_close_and_is_closed() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        assert!(!batch.is_closed());
        let _ = batch.try_append(NOW, Some(b"key"), Some(b"value"), &[], None, NOW);
        batch.close();
        assert!(batch.is_closed());
    }

    /// Test reenqueue increments attempts.
    #[test]
    fn test_reenqueue_increments_attempts() {
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        assert_eq!(0, batch.attempts());
        batch.reenqueued(NOW);
        assert_eq!(1, batch.attempts());
        assert!(batch.in_retry());
        batch.reenqueued(NOW + 10);
        assert_eq!(2, batch.attempts());
    }

    /// Test is_split_batch default and explicit.
    #[test]
    fn test_is_split_batch() {
        let batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        assert!(!batch.is_split_batch());

        let builder2 = make_builder();
        let batch2 = ProducerBatch::with_split(make_tp(), builder2, NOW, true);
        assert!(batch2.is_split_batch());
    }

    /// Test magic returns current magic value.
    #[test]
    fn test_magic() {
        let batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        assert_eq!(RecordBatch::CURRENT_MAGIC_VALUE, batch.magic());
    }

    /// Translated from `ProducerBatchTest.testSplitPreservesMagicAndCompressionType`.
    ///
    /// Tests that split batches preserve the magic version and compression type from the
    /// original batch. Only tests magic V2 + NONE compression since our MemoryRecordsBuilder
    /// only supports magic V2 and record-level iteration for NONE compression.
    #[test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testSplitPreservesMagicAndCompressionType"
    )]
    fn test_split_preserves_magic_and_compression_type() {
        // We only support magic V2 and NONE compression for record-level iteration.
        let magic = RecordBatch::CURRENT_MAGIC_VALUE;
        let builder = MemoryRecords::builder_with_buffer_magic(
            BytesMut::zeroed(1024),
            magic,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        let mut batch = ProducerBatch::new(make_tp(), builder, NOW);

        loop {
            let result = batch.try_append(NOW, Some(b"hi"), Some(b"there"), &[], None, NOW);
            if result.is_err() {
                break;
            }
        }

        let batches = batch.split(512);
        assert!(batches.len() >= 2, "Batch should split into multiple sub-batches");

        for mut split_batch in batches {
            assert_eq!(magic, split_batch.magic(), "Split batch magic should match original");
            assert!(split_batch.is_split_batch(), "Split batch should be marked as split");

            let records = split_batch.records();
            for record_batch in records.batches() {
                assert_eq!(magic, record_batch.magic(), "Record batch magic should match original");
                assert_eq!(0, record_batch.base_offset(), "Base offset should be 0");
                assert_eq!(
                    CompressionType::None,
                    record_batch.compression_type(),
                    "Compression type should match"
                );
            }
        }
    }

    /// A batch is splittable **after** the send path has already read its records.
    ///
    /// No Java counterpart, because Java cannot get this wrong:
    /// `ProducerBatch#records` is a bare `recordsBuilder.build()`
    /// and Java's `build()` memoises, so it is
    /// re-callable by construction. Rust's used to hand its only copy away, and
    /// `Sender#completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`'s `MESSAGE_TOO_LARGE` arm is
    /// exactly a `split()` after a `records()` — the batch cannot receive that error
    /// before being sent. PLAN §9.18; this is the unit-level shape of the end-to-end
    /// reproducer `sender.rs::test_too_large_batches_are_safely_removed`.
    #[test]
    fn test_records_readable_after_send_then_split() {
        let magic = RecordBatch::CURRENT_MAGIC_VALUE;
        let builder = MemoryRecords::builder_with_buffer_magic(
            BytesMut::zeroed(1024),
            magic,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        let mut batch = ProducerBatch::new(make_tp(), builder, NOW);

        let mut appended = 0;
        loop {
            if batch.try_append(NOW, Some(b"hi"), Some(b"there"), &[], None, NOW).is_err() {
                break;
            }
            appended += 1;
        }
        assert!(appended > 1, "the batch must hold more than one record to be splittable");

        // What `Sender::send_producer_data` does to build the produce request.
        let sent = batch.records();
        assert!(sent.size_in_bytes() > 0);

        // What `RecordAccumulator::split_and_reenqueue` does when the broker answers
        // MESSAGE_TOO_LARGE. Before the §9.18 fix this panicked with
        // "build() called but no records built".
        let reread = batch.records();
        assert_eq!(sent.buffer(), reread.buffer(), "the second read must see the same bytes");

        let sub_batches = batch.split(512);
        assert!(sub_batches.len() >= 2, "batch should split into multiple sub-batches");
        let split_record_count: i32 = sub_batches.iter().map(|b| b.record_count).sum();
        assert_eq!(split_record_count, appended, "no record may be lost by the split");
    }

    /// `definition-of-done.md` §10 / CLAUDE.md §13-12 for
    /// [`ProducerBatch::records`], which `Sender::send_producer_data` calls once per
    /// drained batch.
    ///
    /// Two properties, both measured with the same
    /// [`crate::AllocTrackingGuard`] the consumer's §27 budget
    /// tests use:
    ///
    ///   1. **Nothing scales with the record count.** A 1-record batch and a
    ///      64-record batch must cost the same, so the per-record component is
    ///      exactly zero — this is the property DoD §10 is about.
    ///   2. **Re-reading is free and copies nothing.** Every call after the first
    ///      allocates zero and hands back the *same* bytes, at the same address. That
    ///      is what keeps the `MESSAGE_TOO_LARGE` split off the copy path
    ///      (CLAUDE.md §14) now that it re-reads the batch instead of panicking.
    ///
    /// Absolute counts on this build: every call, the first included, costs 0. `close()`
    /// freezes the builder's buffer in place and `MemoryRecords` is a slice of it, so a
    /// read is a refcount bump; the one per-batch allocation left (`bytes` boxes a 3-word
    /// `Shared` header when it freezes a buffer whose length is below its capacity)
    /// happens inside `close()`, before the measurement. Before the §9.18 fix the second
    /// call was a **full re-copy of the batch** through `take_batch_data`, and until the
    /// buffer was frozen in place `close()` itself copied the batch once. Nothing here is
    /// per record. A deliberate allocation proves the tracker is measuring.
    #[test]
    fn test_records_allocations_do_not_scale_with_the_record_count() {
        fn records_allocations(record_count: usize) -> usize {
            let builder = MemoryRecords::builder_with_buffer_magic(
                BytesMut::zeroed(4096),
                RecordBatch::CURRENT_MAGIC_VALUE,
                Compression::none().build(),
                TimestampType::CreateTime,
                0,
            );
            let mut batch = ProducerBatch::new(make_tp(), builder, NOW);
            for _ in 0..record_count {
                assert!(
                    batch.try_append(NOW, Some(b"hi"), Some(b"there"), &[], None, NOW).is_ok(),
                    "the buffer is sized to hold every record"
                );
            }
            // `RecordAccumulator::drain` closes the batch before the Sender reads it.
            batch.close();

            let _guard = crate::AllocTrackingGuard::new();
            crate::AllocTrackingGuard::reset();
            let first = batch.records();
            let first_count = crate::AllocTrackingGuard::count();

            crate::AllocTrackingGuard::reset();
            let second = batch.records();
            let second_count = crate::AllocTrackingGuard::count();
            let third = batch.records();
            let third_count = crate::AllocTrackingGuard::count();

            assert_eq!(
                first_count, 0,
                "reading a closed batch must not allocate: it is a view of its buffer"
            );
            assert_eq!(second_count, 0, "re-reading a batch must not allocate");
            assert_eq!(third_count, 0, "re-reading a batch must not allocate");
            assert_eq!(
                first.buffer().as_ptr(),
                second.buffer().as_ptr(),
                "re-reading a batch must not copy it"
            );
            assert_eq!(first.buffer().as_ptr(), third.buffer().as_ptr());

            crate::AllocTrackingGuard::reset();
            let probe = std::hint::black_box(vec![0u8; 1]);
            assert!(crate::AllocTrackingGuard::count() > 0, "the tracker must actually be measuring");
            drop(probe);
            first_count
        }

        let one_record = records_allocations(1);
        let sixty_four_records = records_allocations(64);
        assert_eq!(
            one_record, sixty_four_records,
            "reading a 64-record batch must allocate exactly as much as a 1-record batch; \
             got {one_record} vs {sixty_four_records}"
        );
    }

    /// Translated from `ProducerBatchTest.testCompleteExceptionallyWithNullRecordErrors`.
    ///
    /// In Java, passing `null` for the `recordExceptions` function to `completeExceptionally`
    /// results in a `NullPointerException` when the code tries to call `recordExceptions.apply(i)`.
    /// In Rust, `complete_with_error` takes a non-optional `Arc<dyn Fn(...)>`, so passing
    /// "null" is not possible at the type level. This test verifies that the function is invoked
    /// correctly by providing a function that returns `None` for all indices (the closest Rust
    /// analog of a "null" result from the function).
    #[test]
    fn test_complete_with_error_and_none_returning_error_fn() {
        let record_count = 5;
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);

        let mut futures = Vec::new();
        for _ in 0..record_count {
            let future = batch
                .try_append(NOW, None, Some(&[0u8; 10]), &[], None, NOW)
                .unwrap_or_else(|_| panic!("Append should succeed"));
            futures.push(future);
        }
        assert_eq!(record_count, batch.record_count);

        // A function that returns None for all indices (closest to Java null behavior).
        let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> = Arc::new(|_idx| None);

        let top_level_error = Error::with_message(Errors::UnknownServerError, "top level");
        batch.complete_with_error(top_level_error, record_errors);
        assert!(batch.is_done());

        for future in &futures {
            assert!(future.is_done());
        }
    }

    /// Translated from `ProducerBatchTest.testBatchAbort` - extended version with callback
    /// verification.
    ///
    /// Verifies that callbacks are invoked exactly once when a batch is aborted.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.ProducerBatchTest#testBatchAbort")]
    fn test_batch_abort_with_callback() {
        use std::sync::atomic::{AtomicI32, Ordering};

        let invocations = Arc::new(AtomicI32::new(0));
        let got_error = Arc::new(Mutex::new(false));
        let got_sentinel_metadata = Arc::new(Mutex::new(false));

        let inv = Arc::clone(&invocations);
        let err_flag = Arc::clone(&got_error);
        let meta_flag = Arc::clone(&got_sentinel_metadata);

        let callback: Box<dyn Callback> = Box::new(move |metadata: Option<&RecordMetadata>, error: Option<&Error>| {
            inv.fetch_add(1, Ordering::SeqCst);
            *err_flag.lock().unwrap() = error.is_some();
            *meta_flag.lock().unwrap() = matches!(metadata, Some(m) if m.offset() == -1);
        });

        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let future = batch
            .try_append(NOW, None, Some(&[0u8; 10]), &[], Some(callback.into()), NOW)
            .unwrap_or_else(|_| panic!("Append should succeed"));

        let error = Error::with_message(Errors::UnknownServerError, "test abort");
        batch.abort(error);
        assert!(future.is_done());
        assert_eq!(1, invocations.load(Ordering::SeqCst));
        assert!(*got_error.lock().unwrap(), "Callback should receive error");
        // Per the `Callback` contract mirrored from Java (`Callback.java`'s
        // javadoc): on failure the callback still receives `Some` metadata, with
        // a sentinel `-1` offset — never `None`. The partition itself is kept
        // (the batch's own topic-partition, already resolved by the time a
        // batch exists), matching Java's `AppendCallbacks.topicPartition()`.
        assert!(
            *got_sentinel_metadata.lock().unwrap(),
            "Callback should receive sentinel -1 offset metadata on abort, not None"
        );

        // subsequent completion should be ignored
        assert!(!batch.complete(500, 2342342341));
        assert_eq!(1, invocations.load(Ordering::SeqCst), "Callback should not be invoked again");
    }

    /// Regression test for the sentinel-metadata substitution in
    /// `complete_future_and_fire_callbacks`.
    ///
    /// Java's thunk callback is the `AppendCallbacks` wrapper from
    /// `KafkaProducer.doSend` (`KafkaProducer.AppendCallbacks#onCompletion`), which replaces a
    /// `null` `RecordMetadata` with a sentinel — the real topic-partition, and
    /// `-1` for offset, timestamp and both serialized sizes — before the user's
    /// `Callback` sees it. Rust stores the raw user `Callback` in the thunk, so
    /// the batch must perform that substitution itself on **every** failure
    /// path. This test drives both: `complete_with_error` (the `Sender` failure
    /// path, `Sender.failBatch`) and `abort` (the accumulator / expiry path),
    /// with several records carrying real keys and values, so a leak of either
    /// `None` or the per-record `FutureRecordMetadata` value (which would carry
    /// the real key/value sizes) is caught.
    #[test]
    fn test_failed_batch_callbacks_receive_sentinel_metadata_on_every_failure_path() {
        type Seen = Arc<Mutex<Vec<(Option<RecordMetadata>, Option<String>)>>>;

        fn append_records_with_callbacks(batch: &mut ProducerBatch, count: usize) -> Seen {
            let seen: Seen = Arc::new(Mutex::new(Vec::new()));
            for i in 0..count {
                let seen = Arc::clone(&seen);
                let callback: Box<dyn Callback> =
                    Box::new(move |metadata: Option<&RecordMetadata>, error: Option<&Error>| {
                        seen.lock()
                            .unwrap()
                            .push((metadata.cloned(), error.map(|e| e.message().to_string())));
                    });
                let key = format!("key-{i}");
                let value = vec![0u8; 10 + i];
                batch
                    .try_append(NOW, Some(key.as_bytes()), Some(&value), &[], Some(callback.into()), NOW)
                    .unwrap_or_else(|_| panic!("Append should succeed"));
            }
            seen
        }

        fn assert_sentinel(metadata: &Option<RecordMetadata>, expected_tp: &TopicPartition) {
            let metadata = metadata
                .as_ref()
                .expect("callback must receive Some metadata on failure, never None");
            assert_eq!(
                (expected_tp.topic(), expected_tp.partition()),
                (metadata.topic(), metadata.partition()),
                "sentinel keeps the batch's real topic-partition"
            );
            assert_eq!(RecordMetadata::INVALID_OFFSET, metadata.offset());
            assert!(!metadata.has_offset());
            assert_eq!(RecordBatch::NO_TIMESTAMP, metadata.timestamp());
            assert!(!metadata.has_timestamp());
            // Java's sentinel passes -1 for both sizes even though the record had a
            // real key and value — this distinguishes the sentinel from the
            // per-record `FutureRecordMetadata::value()` used on the success path.
            assert_eq!(-1, metadata.serialized_key_size());
            assert_eq!(-1, metadata.serialized_value_size());
        }

        let record_count = 3;

        // Path 1: `complete_with_error` with distinct per-record errors (Sender's
        // `fail_batch` path). Each callback must get the sentinel plus *its own*
        // record error, in record order.
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let seen = append_records_with_callbacks(&mut batch, record_count);
        let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> =
            Arc::new(|idx| Some(Error::with_message(Errors::UnknownServerError, format!("record error {idx}"))));
        assert!(batch.complete_with_error(Error::with_message(Errors::UnknownServerError, "top level"), record_errors));

        let seen = seen.lock().unwrap();
        assert_eq!(record_count, seen.len(), "every record's callback fires exactly once");
        for (i, (metadata, error)) in seen.iter().enumerate() {
            assert_sentinel(metadata, &make_tp());
            assert_eq!(Some(format!("record error {i}")), *error);
        }
        drop(seen);

        // Path 2: `abort` (accumulator `abort_batches` / expiry path). Every
        // callback gets the sentinel plus the single abort error.
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let seen = append_records_with_callbacks(&mut batch, record_count);
        batch.abort(Error::with_message(Errors::RequestTimedOut, "expired"));

        let seen = seen.lock().unwrap();
        assert_eq!(record_count, seen.len(), "every record's callback fires exactly once");
        for (metadata, error) in seen.iter() {
            assert_sentinel(metadata, &make_tp());
            assert_eq!(Some("expired".to_string()), *error);
        }
    }

    /// Translated from `ProducerBatchTest.testBatchCannotCompleteTwice` - extended version
    /// with callback verification.
    ///
    /// Verifies that callbacks are invoked exactly once when a batch completes successfully.
    #[test]
    fn test_batch_complete_with_callback() {
        use std::sync::atomic::{AtomicI32, Ordering};

        let invocations = Arc::new(AtomicI32::new(0));
        let got_error = Arc::new(Mutex::new(false));
        let got_metadata = Arc::new(Mutex::new(false));

        let inv = Arc::clone(&invocations);
        let err_flag = Arc::clone(&got_error);
        let meta_flag = Arc::clone(&got_metadata);

        let callback: Box<dyn Callback> = Box::new(move |metadata: Option<&RecordMetadata>, error: Option<&Error>| {
            inv.fetch_add(1, Ordering::SeqCst);
            *err_flag.lock().unwrap() = error.is_some();
            *meta_flag.lock().unwrap() = metadata.is_some();
        });

        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        batch
            .try_append(NOW, None, Some(&[0u8; 10]), &[], Some(callback.into()), NOW)
            .unwrap_or_else(|_| panic!("Append should succeed"));

        assert!(batch.complete(500, 10));
        assert_eq!(1, invocations.load(Ordering::SeqCst));
        assert!(!*got_error.lock().unwrap(), "Callback should not receive error on success");
        assert!(*got_metadata.lock().unwrap(), "Callback should receive metadata on success");
    }

    /// A batch of `count` records, each with the inline callback of `target`
    /// whose id is its index.
    fn batch_with_inline_callbacks(
        target: &Arc<crate::producer::callback::RecordingInlineTarget>,
        count: usize,
    ) -> (ProducerBatch, Vec<FutureRecordMetadata>) {
        use crate::producer::callback::RecordingInlineTarget;
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        let futures = (0..count)
            .map(|id| {
                batch
                    .try_append(
                        NOW,
                        None,
                        Some(&[0u8; 10]),
                        &[],
                        Some(RecordingInlineTarget::callback(target, id)),
                        NOW,
                    )
                    .unwrap_or_else(|_| panic!("Append should succeed"))
            })
            .collect();
        (batch, futures)
    }

    /// The sentinel metadata Java's `AppendCallbacks` hands a failed record's
    /// callback: the batch's topic-partition and -1 everywhere else.
    fn assert_inline_sentinel(metadata: &Option<RecordMetadata>) {
        let metadata = metadata
            .as_ref()
            .expect("a failed record's callback gets the sentinel metadata");
        assert_eq!(
            (make_tp().topic(), make_tp().partition()),
            (metadata.topic(), metadata.partition())
        );
        assert_eq!(RecordMetadata::INVALID_OFFSET, metadata.offset());
        assert_eq!(RecordBatch::NO_TIMESTAMP, metadata.timestamp());
        assert_eq!((-1, -1), (metadata.serialized_key_size(), metadata.serialized_value_size()));
    }

    /// An inline callback fires once per record when its batch completes,
    /// with the record's own metadata; the batch keeps the target once.
    #[test]
    fn inline_callbacks_fire_once_with_their_metadata_on_complete() {
        let target = Arc::new(crate::producer::callback::RecordingInlineTarget::default());
        let (batch, _futures) = batch_with_inline_callbacks(&target, 3);
        assert!(batch.inline_target.is_some());
        assert!(batch.complete(500, 10));
        let calls = target.sorted_calls();
        assert_eq!(3, calls.len(), "one call per record");
        for (index, (id, metadata, error)) in calls.into_iter().enumerate() {
            assert_eq!(index, id);
            assert_eq!(None, error);
            let metadata = metadata.expect("a successful record's callback gets its metadata");
            assert_eq!(500 + index as i64, metadata.offset());
            assert_eq!(10, metadata.timestamp());
            assert_eq!((-1, 10), (metadata.serialized_key_size(), metadata.serialized_value_size()));
        }
    }

    /// On an abort (the accumulator's close and expiry paths) every inline
    /// callback fires once with the sentinel metadata and the abort's error;
    /// on per-record errors (the Sender's `fail_batch` path) each gets its own.
    #[test]
    fn inline_callbacks_get_the_sentinel_and_the_error_on_abort_and_on_record_errors() {
        let target = Arc::new(crate::producer::callback::RecordingInlineTarget::default());
        let (batch, _futures) = batch_with_inline_callbacks(&target, 3);
        batch.abort(Error::with_message(Errors::RequestTimedOut, "expired"));
        let calls = target.sorted_calls();
        assert_eq!(vec![0, 1, 2], calls.iter().map(|(id, _, _)| *id).collect::<Vec<_>>());
        for (_, metadata, error) in &calls {
            assert_inline_sentinel(metadata);
            assert_eq!(Some("expired".to_string()), *error);
        }

        let target = Arc::new(crate::producer::callback::RecordingInlineTarget::default());
        let (batch, _futures) = batch_with_inline_callbacks(&target, 3);
        let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> =
            Arc::new(|idx| Some(Error::with_message(Errors::UnknownServerError, format!("record error {idx}"))));
        assert!(batch.complete_with_error(Error::with_message(Errors::UnknownServerError, "top level"), record_errors));
        let calls = target.sorted_calls();
        assert_eq!(3, calls.len(), "one call per record");
        for (index, (id, metadata, error)) in calls.iter().enumerate() {
            assert_eq!(index, *id);
            assert_inline_sentinel(metadata);
            assert_eq!(Some(format!("record error {index}")), *error);
        }
    }

    /// A `MESSAGE_TOO_LARGE` split hands the inline target to every new
    /// batch: each record's callback fires once, when the batch it landed in
    /// completes, with that batch's offset, and its future gets the same.
    #[tokio::test]
    async fn inline_callbacks_fire_once_for_every_record_of_a_split() {
        use crate::producer::callback::RecordingInlineTarget;
        let target = Arc::new(RecordingInlineTarget::default());
        let builder = MemoryRecords::builder_with_buffer_magic(
            BytesMut::zeroed(1024),
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        let mut batch = ProducerBatch::new(make_tp(), builder, NOW);
        let mut futures = Vec::new();
        while let Ok(future) = batch.try_append(
            NOW,
            Some(b"hi"),
            Some(b"there"),
            &[],
            Some(RecordingInlineTarget::callback(&target, futures.len())),
            NOW,
        ) {
            futures.push(future);
        }
        let batches = batch.split(100);
        assert!(batches.len() >= 3, "split into {} batches, not three or more", batches.len());
        assert!(target.calls.lock().unwrap().is_empty(), "nothing fires at the split");

        let mut expected_offsets = Vec::new();
        for (number, split_batch) in batches.iter().enumerate() {
            assert!(split_batch.inline_target.is_some(), "split batch {number} has the target");
            let base_offset = 1000 * number as i64;
            expected_offsets.extend((0..split_batch.record_count).map(|index| base_offset + index as i64));
            assert!(split_batch.complete(base_offset, 10));
        }
        assert_eq!(futures.len(), expected_offsets.len());
        let calls = target.sorted_calls();
        assert_eq!(futures.len(), calls.len(), "one call per record");
        for (id, ((called, metadata, error), expected)) in calls.into_iter().zip(&expected_offsets).enumerate() {
            assert_eq!(id, called);
            assert_eq!(None, error);
            assert_eq!(Some(*expected), metadata.map(|metadata| metadata.offset()), "record {id}");
            let from_future = futures[id].get().await.expect("the record succeeded");
            assert_eq!(*expected, from_future.offset(), "record {id}'s future");
        }
    }

    /// A second target in one batch (the batch keeps only the first) is
    /// boxed, and each callback still fires once, on its own target.
    #[test]
    fn a_second_inline_target_in_a_batch_is_boxed_and_fires_once() {
        use crate::producer::callback::RecordingInlineTarget;
        let first = Arc::new(RecordingInlineTarget::default());
        let second = Arc::new(RecordingInlineTarget::default());
        let mut batch = ProducerBatch::new(make_tp(), make_builder(), NOW);
        for (target, id) in [(&first, 0), (&second, 1), (&first, 2)] {
            batch
                .try_append(
                    NOW,
                    None,
                    Some(&[0u8; 10]),
                    &[],
                    Some(RecordingInlineTarget::callback(target, id)),
                    NOW,
                )
                .unwrap_or_else(|_| panic!("Append should succeed"));
        }
        let kept = batch.inline_target.as_ref().expect("the batch keeps a target");
        assert!(std::ptr::addr_eq(Arc::as_ptr(kept), Arc::as_ptr(&first)));
        assert!(matches!(batch.thunks.lock().unwrap()[1].callback, ThunkCallback::Boxed(_)));
        assert!(batch.complete(500, 10));
        let offsets = |target: &RecordingInlineTarget| {
            target
                .sorted_calls()
                .into_iter()
                .map(|(id, metadata, error)| {
                    assert_eq!(None, error);
                    (id, metadata.map(|metadata| metadata.offset()))
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(vec![(0, Some(500)), (2, Some(502))], offsets(&first));
        assert_eq!(vec![(1, Some(501))], offsets(&second));
    }
}
