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

//! The future result of a record send.
//!
//! Translated from `org.apache.kafka.clients.producer.internals.FutureRecordMetadata`.
//!
//! In Java, `FutureRecordMetadata` implements `Future<RecordMetadata>`. In Rust, we provide
//! async methods that return `Result<RecordMetadata, Error>`.
//!
//! Java allocates one `FutureRecordMetadata` per record, holding the batch's
//! `ProduceRequestResult` and the record's own fields (batch index, timestamp,
//! sizes, chained future). Here the record's fields live in the batch's
//! [`ProduceRequestResult`] ([`RecordSlot`]), and a `FutureRecordMetadata` is
//! that shared result plus the record's index: creating one allocates
//! nothing, and the memory is freed with the batch's result, by whichever
//! thread drops it last, instead of once per record by the sender (DoD #7).

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::common::Error;
use crate::common::KafkaFuture;
use crate::common::TopicPartition;
use crate::common::record::internal::RecordBatch;
use crate::common::utils::SystemTime;
use crate::common::utils::Time;
use crate::common::{CompletionCallback, KafkaFutureOps};
use crate::producer::RecordMetadata;
use crate::producer::internals::ProduceRequestResult;
use crate::producer::internals::produce_request_result::RecordSlot;

/// The boxed future the `get` methods return.
type RecordFuture<'a> = Pin<Box<dyn std::future::Future<Output = Result<RecordMetadata, Error>> + Send + 'a>>;

/// The future result of a record send.
///
/// This is returned to the caller of `KafkaProducer.send()` and allows them to await
/// the result of their produce request.
///
/// When a batch is split into smaller batches, the [`chain`](Self::chain) method redirects
/// this future to wait on the new split batch's result instead.
#[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata")]
#[derive(Clone)]
pub struct FutureRecordMetadata {
    /// The produce request result shared across all records in the batch,
    /// which also holds this record's fields.
    result: Arc<ProduceRequestResult>,
    /// The index of this record within the batch.
    batch_index: i32,
}

impl FutureRecordMetadata {
    /// Create a new `FutureRecordMetadata`.
    ///
    /// # Arguments
    ///
    /// * `result` - The produce request result shared by all records in the batch
    /// * `batch_index` - The index of this record within the batch
    /// * `create_timestamp` - The timestamp assigned to this record
    /// * `serialized_key_size` - Size of the serialized key (-1 if null)
    /// * `serialized_value_size` - Size of the serialized value (-1 if null)
    /// * `time` - The clock used for the [`get_with_timeout`](Self::get_with_timeout) deadline
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#FutureRecordMetadata")]
    pub fn new(
        result: Arc<ProduceRequestResult>,
        batch_index: i32,
        create_timestamp: i64,
        serialized_key_size: i32,
        serialized_value_size: i32,
        time: &'static dyn Time,
    ) -> Self {
        result.add_record(
            batch_index,
            RecordSlot {
                create_timestamp,
                serialized_key_size,
                serialized_value_size,
                time,
                next_record_metadata: None,
            },
        );
        Self { result, batch_index }
    }

    /// The future of the record at `batch_index` of the batch whose result is
    /// `result`, created earlier by [`new`](Self::new).
    pub(crate) fn of(result: Arc<ProduceRequestResult>, batch_index: i32) -> Self {
        Self { result, batch_index }
    }

    /// Create a `FutureRecordMetadata` that is already completed with an error.
    ///
    /// This is the Rust equivalent of Java's `KafkaProducer.FutureFailure`.
    /// When `do_send` catches an `ApiException`, it returns this so the caller
    /// gets back a future whose `get()` immediately returns the error.
    pub fn failed(topic_partition: TopicPartition, error: Error) -> Self {
        let result = Arc::new(ProduceRequestResult::new(topic_partition));
        let error_clone = error.clone();
        let error_fn: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> = Arc::new(move |_| Some(error_clone.clone()));
        result.set(-1, RecordBatch::NO_TIMESTAMP, Some(error_fn));
        result.done();
        Self::new(result, 0, RecordBatch::NO_TIMESTAMP, -1, -1, &SystemTime)
    }

    /// The public [`KafkaFuture`] view of this future: the batch's shared
    /// result with this record's index as its slot, so no allocation.
    pub(crate) fn into_kafka_future(self) -> KafkaFuture<RecordMetadata> {
        KafkaFuture::with_slot(self.result as Arc<dyn KafkaFutureOps<RecordMetadata>>, self.batch_index as u32)
    }

    /// Await the completion of this record's produce request and return the metadata.
    ///
    /// This is the Rust equivalent of Java's `Future.get()`.
    ///
    /// Follows Java's await-then-read pattern: first awaits the current node's result,
    /// THEN checks for a chained future (set during batch splitting). This ordering
    /// is critical because `chain()` may be called between the user calling `get()`
    /// and the result completing. Reading `next_record_metadata` AFTER `await_completion()`
    /// guarantees the chain is visible if it was set before `done()`.
    ///
    /// # Errors
    ///
    /// Returns the error from the produce response if the record failed.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#get")]
    pub fn get(&self) -> RecordFuture<'_> {
        record_get(&self.result, self.batch_index)
    }

    /// Await the completion of this record's produce request with a timeout.
    ///
    /// This is the Rust equivalent of Java's `Future.get(timeout, unit)`.
    ///
    /// Follows the same await-then-read pattern as [`get`](Self::get): first awaits
    /// the current result with a timeout, THEN checks for a chained future and
    /// delegates to it with the remaining time.
    ///
    /// # Arguments
    ///
    /// * `timeout` - The maximum time to wait
    ///
    /// # Errors
    ///
    /// Returns [`Error::LocalTimeout`] if the timeout elapses before the result is available.
    /// Returns the error from the produce response if the record failed.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#get")]
    pub fn get_with_timeout(&self, timeout: Duration) -> RecordFuture<'_> {
        record_get_with_timeout(&self.result, self.batch_index, timeout)
    }

    /// Construct `RecordMetadata` from this node's data.
    ///
    /// This is the synchronous equivalent of Java's `FutureRecordMetadata.value()`.
    /// It returns the metadata based on the current state of the result.
    /// Should only be called after the result has been set (via `set()`).
    // The batch reads its records' metadata through `value_at`, which needs no
    // future; kept because it translates a Java method (DoD #2).
    #[expect(dead_code)]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#value")]
    pub fn value(&self) -> RecordMetadata {
        to_metadata(&self.result, self.batch_index)
    }

    /// [`value`](Self::value) of the record at `batch_index` of the batch
    /// whose result is `result`, without cloning the result.
    pub(crate) fn value_at(result: &ProduceRequestResult, batch_index: i32) -> RecordMetadata {
        to_metadata(result, batch_index)
    }

    /// Chain this future to wait on a different `FutureRecordMetadata`.
    ///
    /// This method is used when we have to split a large batch into smaller ones.
    /// A chained metadata will allow the future that has already been returned to the
    /// users to wait on the newly created split batches even after the old big batch
    /// has been deemed as done.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#chain")]
    pub fn chain(&self, future_record_metadata: FutureRecordMetadata) {
        let pending = self
            .result
            .with_record(self.batch_index, move |slot| match &slot.next_record_metadata {
                Some(next) => Some((next.clone(), future_record_metadata)),
                None => {
                    slot.next_record_metadata = Some(future_record_metadata);
                    None
                },
            });
        // Delegated outside the lock: the chained future's slot is another batch's.
        if let Some((next, future_record_metadata)) = pending {
            next.chain(future_record_metadata);
        }
    }

    /// Whether this future is complete.
    ///
    /// This is the Rust equivalent of Java's `Future.isDone()`.
    /// If chained, checks whether the chained future's result is completed.
    /// Matches Java's pattern of reading `nextRecordMetadata` and delegating.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.FutureRecordMetadata#isDone")]
    pub fn is_done(&self) -> bool {
        record_is_done(&self.result, self.batch_index)
    }
}

/// The chained future of the record at `batch_index`, if its batch was split.
fn next_record_metadata(result: &ProduceRequestResult, batch_index: i32) -> Option<FutureRecordMetadata> {
    result.with_record(batch_index, |slot| slot.next_record_metadata.clone())
}

/// [`FutureRecordMetadata::get`] of the record at `batch_index`.
fn record_get(result: &ProduceRequestResult, batch_index: i32) -> RecordFuture<'_> {
    Box::pin(async move {
        // Step 1: Await THIS node's result (no lock held across await)
        result.await_completion().await;

        // Step 2: AFTER awaiting, check if there's a chained future.
        // This read-after-await ordering matches Java's volatile read of
        // `nextRecordMetadata` after `this.result.await()`.
        if let Some(chained) = next_record_metadata(result, batch_index) {
            // Delegate to the chained future (recursive, matching Java's pattern)
            return chained.get().await;
        }

        value_or_error(result, batch_index)
    })
}

/// [`FutureRecordMetadata::get_with_timeout`] of the record at `batch_index`.
fn record_get_with_timeout(result: &ProduceRequestResult, batch_index: i32, timeout: Duration) -> RecordFuture<'_> {
    Box::pin(async move {
        let time = result.with_record(batch_index, |slot| slot.time);
        // Handle overflow, as Java does. `TimeUnit.toMillis` saturates at
        // `Long.MAX_VALUE`, and the deadline saturates there too.
        let now = time.milliseconds();
        let timeout_millis = timeout.as_millis().min(i64::MAX as u128) as i64;
        let deadline = if i64::MAX - timeout_millis < now {
            i64::MAX
        } else {
            now + timeout_millis
        };

        // Step 1: Await THIS node's result with timeout
        //
        // Java throws `java.util.concurrent.TimeoutException` here
        // (`org.apache.kafka.clients.producer.internals.FutureRecordMetadata#get(long,TimeUnit)`),
        // which is what `Future.get(timeout, unit)` declares — NOT
        // `org.apache.kafka.common.errors.TimeoutException`. The two share a
        // simple name but are unrelated: the Kafka one is a
        // `RetriableException` with wire code 7, so spelling this
        // `Error::timeout` would make a local await deadline look like a
        // broker-reported retriable failure.
        let occurred = result.await_timeout(timeout).await;
        if !occurred {
            return Err(Error::local_timeout(format!(
                "Timeout after waiting for {} ms.",
                timeout_millis
            )));
        }

        // Step 2: AFTER awaiting, check for chained future (read-after-await)
        if let Some(chained) = next_record_metadata(result, batch_index) {
            // Java passes `deadline - time.milliseconds()` even when it is
            // negative, and `await` with a non-positive timeout does not wait.
            // A `Duration` cannot be negative, so the remainder floors at 0.
            let remaining_ms = deadline - time.milliseconds();
            return chained
                .get_with_timeout(Duration::from_millis(remaining_ms.max(0) as u64))
                .await;
        }

        value_or_error(result, batch_index)
    })
}

/// [`FutureRecordMetadata::is_done`] of the record at `batch_index`.
fn record_is_done(result: &ProduceRequestResult, batch_index: i32) -> bool {
    match next_record_metadata(result, batch_index) {
        Some(next) => next.is_done(),
        None => result.completed(),
    }
}

/// Check for errors and return metadata or error.
///
/// Returns the typed [`Error`] directly from the produce result, so the
/// caller keeps the error code and its `extends` chain (`is_retriable_error`
/// and the rest) rather than a stringified copy. This matches Java's
/// `valueOrError()`, which wraps the `RuntimeException` in an
/// `ExecutionException`.
fn value_or_error(result: &ProduceRequestResult, batch_index: i32) -> Result<RecordMetadata, Error> {
    if let Some(error) = result.error(batch_index) {
        Err(error)
    } else {
        Ok(to_metadata(result, batch_index))
    }
}

/// Construct `RecordMetadata` from the record's data after its result has completed.
fn to_metadata(result: &ProduceRequestResult, batch_index: i32) -> RecordMetadata {
    let (create_timestamp, serialized_key_size, serialized_value_size) = result.with_record(batch_index, |slot| {
        (slot.create_timestamp, slot.serialized_key_size, slot.serialized_value_size)
    });
    let timestamp = if result.has_log_append_time() {
        result.log_append_time()
    } else {
        create_timestamp
    };

    RecordMetadata::new(
        result.topic_partition().clone(),
        result.base_offset().unwrap_or(-1),
        batch_index,
        timestamp,
        serialized_key_size,
        serialized_value_size,
    )
}

/// The record futures of a batch: the slot is the record's batch index.
impl KafkaFutureOps<RecordMetadata> for ProduceRequestResult {
    fn get(&self, slot: u32) -> RecordFuture<'_> {
        record_get(self, slot as i32)
    }

    fn get_with_timeout(&self, slot: u32, timeout: Duration) -> RecordFuture<'_> {
        record_get_with_timeout(self, slot as i32, timeout)
    }

    fn is_done(&self, slot: u32) -> bool {
        record_is_done(self, slot as i32)
    }

    /// Follows [`get`](FutureRecordMetadata::get): once this node's result is
    /// done, the chained future set by a batch split, if any, answers instead.
    fn on_complete(self: Arc<Self>, slot: u32, callback: CompletionCallback<RecordMetadata>) {
        let batch_index = slot as i32;
        let result = Arc::clone(&self);
        result.on_done(Box::new(move || match next_record_metadata(&self, batch_index) {
            Some(chained) => chained.result.on_complete(chained.batch_index as u32, callback),
            None => callback(&value_or_error(&self, batch_index)),
        }));
    }
}

impl std::fmt::Debug for FutureRecordMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (create_timestamp, serialized_key_size, serialized_value_size) =
            self.result.with_record(self.batch_index, |slot| {
                (slot.create_timestamp, slot.serialized_key_size, slot.serialized_value_size)
            });
        f.debug_struct("FutureRecordMetadata")
            .field("batch_index", &self.batch_index)
            .field("create_timestamp", &create_timestamp)
            .field("serialized_key_size", &serialized_key_size)
            .field("serialized_value_size", &serialized_value_size)
            .field("is_done", &self.is_done())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::TopicPartition;
    use crate::common::record::internal::RecordBatch;
    use crate::common::utils::MockTime;

    fn make_result(tp: TopicPartition) -> Arc<ProduceRequestResult> {
        Arc::new(ProduceRequestResult::new(tp))
    }

    /// Java's `private final MockTime time = new MockTime()`. Leaked so it can be
    /// passed as the `'static` clock a `FutureRecordMetadata` holds.
    fn mock_time() -> &'static MockTime {
        Box::leak(Box::new(MockTime::new()))
    }

    /// Java's `futureRecordMetadata(ProduceRequestResult)` helper.
    fn future_record_metadata(result: &Arc<ProduceRequestResult>, time: &'static MockTime) -> FutureRecordMetadata {
        FutureRecordMetadata::new(Arc::clone(result), 0, RecordBatch::NO_TIMESTAMP, 0, 0, time)
    }

    /// Shared body of the two `FutureRecordMetadataTest` translations below.
    ///
    /// Java mocks `ProduceRequestResult.await(long, TimeUnit)` to return `true` and
    /// verifies the chained result was awaited with exactly 1000 ms. There is no mock
    /// here, so the chained result is left incomplete: its wait then times out, and
    /// the error reports the timeout it was given. With the clock frozen, Java's
    /// `deadline - time.milliseconds()` is exactly the full timeout.
    async fn assert_chained_future_is_awaited_for_1000_ms(timeout: Duration) {
        let time = mock_time();
        let tp = TopicPartition::new("test".to_string(), 0);
        let produce_request_result = make_result(tp.clone());
        let future = future_record_metadata(&produce_request_result, time);

        let chained_produce_request_result = make_result(tp);
        future.chain(future_record_metadata(&chained_produce_request_result, time));

        produce_request_result.set(0, RecordBatch::NO_TIMESTAMP, None);
        produce_request_result.done();

        let error = future
            .get_with_timeout(timeout)
            .await
            .expect_err("the chained result never completes");
        assert!(matches!(error, Error::LocalTimeout(_)), "got {error:?}");
        assert_eq!("Timeout after waiting for 1000 ms.", error.message());
    }

    /// A `then_apply` over a record future runs when the batch completes, with
    /// nobody waiting; over a chained (split) record, when the chained batch
    /// completes, as Java's `FutureRecordMetadata` follows `nextRecordMetadata`.
    #[test]
    fn then_apply_runs_when_the_batch_completes_following_the_chain() {
        let time = mock_time();
        let tp = TopicPartition::new("test".to_string(), 0);
        let produce_request_result = make_result(tp.clone());
        let future = future_record_metadata(&produce_request_result, time);
        let chained_produce_request_result = make_result(tp);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let offset = future.clone().into_kafka_future().then_apply(move |metadata: RecordMetadata| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(metadata.offset())
        });
        future.chain(future_record_metadata(&chained_produce_request_result, time));

        produce_request_result.set(0, RecordBatch::NO_TIMESTAMP, None);
        produce_request_result.done();
        assert!(!offset.is_done(), "waits for the chained batch");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        chained_produce_request_result.set(7, RecordBatch::NO_TIMESTAMP, None);
        chained_produce_request_result.done();
        assert!(offset.is_done());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(offset.result_if_done().unwrap().unwrap(), 7);
    }

    /// Translated from `FutureRecordMetadataTest.testFutureGetWithSeconds`.
    #[tokio::test]
    async fn test_future_get_with_seconds() {
        assert_chained_future_is_awaited_for_1000_ms(Duration::from_secs(1)).await;
    }

    /// Translated from `FutureRecordMetadataTest.testFutureGetWithMilliSeconds`.
    #[tokio::test]
    async fn test_future_get_with_milli_seconds() {
        assert_chained_future_is_awaited_for_1000_ms(Duration::from_millis(1000)).await;
    }

    /// The chained wait receives only the time left before the deadline: Java's
    /// `nextRecordMetadata.get(deadline - time.milliseconds(), MILLISECONDS)`.
    #[tokio::test]
    async fn test_chained_future_is_awaited_for_the_remaining_time() {
        let time = mock_time();
        let tp = TopicPartition::new("test".to_string(), 0);
        let produce_request_result = make_result(tp.clone());
        let future = future_record_metadata(&produce_request_result, time);
        let chained_produce_request_result = make_result(tp);
        future.chain(future_record_metadata(&chained_produce_request_result, time));

        // `join!` polls the wait first, so it reads the clock before 300 ms pass.
        let (outcome, ()) = tokio::join!(future.get_with_timeout(Duration::from_millis(1000)), async {
            tokio::task::yield_now().await;
            time.sleep(300);
            produce_request_result.set(0, RecordBatch::NO_TIMESTAMP, None);
            produce_request_result.done();
        });

        let error = outcome.expect_err("the chained result never completes");
        assert_eq!("Timeout after waiting for 700 ms.", error.message());
    }

    /// Regression test with no Java counterpart: `Duration::MAX` must not overflow
    /// the deadline. Java saturates the deadline at `Long.MAX_VALUE`
    /// (`FutureRecordMetadata#get(long,TimeUnit)`), so `get(Long.MAX_VALUE, MILLISECONDS)`
    /// waits without limit; adding `Duration::MAX` to an `Instant` panics instead.
    #[tokio::test]
    async fn test_get_with_timeout_duration_max_does_not_overflow() {
        let tp = TopicPartition::new("test".to_string(), 0);

        let result = make_result(tp.clone());
        let future = FutureRecordMetadata::new(Arc::clone(&result), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        result.set(100, RecordBatch::NO_TIMESTAMP, None);
        result.done();
        let metadata = future.get_with_timeout(Duration::MAX).await.expect("the result is complete");
        assert_eq!(100, metadata.offset());

        // The chained path computes the remaining time from the saturated deadline.
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp);
        let future1 = FutureRecordMetadata::new(Arc::clone(&result1), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        future1.chain(FutureRecordMetadata::new(
            Arc::clone(&result2),
            0,
            RecordBatch::NO_TIMESTAMP,
            0,
            0,
            &SystemTime,
        ));
        result1.set(100, RecordBatch::NO_TIMESTAMP, None);
        result1.done();
        result2.set(200, RecordBatch::NO_TIMESTAMP, None);
        result2.done();
        let metadata = future1
            .get_with_timeout(Duration::MAX)
            .await
            .expect("both results are complete");
        assert_eq!(200, metadata.offset());
    }

    /// `get()` follows the chain to the split batch's result.
    #[tokio::test]
    async fn test_future_get_with_chained_result() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp);

        let future1 = FutureRecordMetadata::new(Arc::clone(&result1), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        let chained = FutureRecordMetadata::new(Arc::clone(&result2), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);

        future1.chain(chained);

        // Complete both results
        result1.set(100, RecordBatch::NO_TIMESTAMP, None);
        result1.done();
        result2.set(200, RecordBatch::NO_TIMESTAMP, None);
        result2.done();

        // The chained future should return the result from result2
        let metadata = future1.get().await.unwrap();
        assert_eq!(200, metadata.offset());
    }

    /// `get_with_timeout` follows the chain to the split batch's result.
    #[tokio::test]
    async fn test_future_get_with_timeout_chained() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp);

        let future1 = FutureRecordMetadata::new(Arc::clone(&result1), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        let chained = FutureRecordMetadata::new(Arc::clone(&result2), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);

        future1.chain(chained);

        // Complete both results
        result1.set(100, RecordBatch::NO_TIMESTAMP, None);
        result1.done();
        result2.set(200, RecordBatch::NO_TIMESTAMP, None);
        result2.done();

        let metadata = future1.get_with_timeout(std::time::Duration::from_secs(1)).await.unwrap();
        assert_eq!(200, metadata.offset());
    }

    #[tokio::test]
    async fn test_future_get_basic() {
        let tp = TopicPartition::new("test-topic".to_string(), 0);
        let result = make_result(tp);

        let future = FutureRecordMetadata::new(Arc::clone(&result), 3, 1234567890, 10, 20, &SystemTime);

        assert!(!future.is_done());

        result.set(100, RecordBatch::NO_TIMESTAMP, None);
        result.done();

        assert!(future.is_done());

        let metadata = future.get().await.unwrap();
        assert_eq!(103, metadata.offset()); // base_offset(100) + batch_index(3)
        assert_eq!(1234567890, metadata.timestamp());
        assert_eq!(10, metadata.serialized_key_size());
        assert_eq!(20, metadata.serialized_value_size());
    }

    #[tokio::test]
    async fn test_future_get_with_log_append_time() {
        let tp = TopicPartition::new("test-topic".to_string(), 0);
        let result = make_result(tp);

        let future = FutureRecordMetadata::new(Arc::clone(&result), 0, 1000, 0, 0, &SystemTime);

        result.set(0, 9999, None);
        result.done();

        let metadata = future.get().await.unwrap();
        // Should use log_append_time (9999) instead of create_timestamp (1000)
        assert_eq!(9999, metadata.timestamp());
    }

    #[tokio::test]
    async fn test_future_get_with_error() {
        use crate::common::protocol::Errors;

        let tp = TopicPartition::new("test-topic".to_string(), 0);
        let result = make_result(tp);

        let future = FutureRecordMetadata::new(Arc::clone(&result), 0, 1000, 0, 0, &SystemTime);

        let error_fn: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> = Arc::new(|idx| {
            if idx == 0 {
                Some(Error::new(Errors::RecordListTooLarge))
            } else {
                None
            }
        });
        result.set(-1, RecordBatch::NO_TIMESTAMP, Some(error_fn));
        result.done();

        let err = future.get().await.unwrap_err();
        assert_eq!(Errors::RecordListTooLarge, err.error());
    }

    #[tokio::test]
    async fn test_future_get_timeout_expires() {
        let tp = TopicPartition::new("test-topic".to_string(), 0);
        let result = make_result(tp);

        let future = FutureRecordMetadata::new(Arc::clone(&result), 0, 1000, 0, 0, &SystemTime);

        let err = future.get_with_timeout(std::time::Duration::from_millis(10)).await.unwrap_err();
        // Java throws `java.util.concurrent.TimeoutException` here
        // (`org.apache.kafka.clients.producer.internals.FutureRecordMetadata#get(long,TimeUnit)`), which
        // `Future.get(timeout, unit)` declares — not the retriable Kafka
        // `TimeoutException`. So no predicate holds and there is no wire code.
        assert!(matches!(err, Error::LocalTimeout(_)), "got {err:?}");
        assert_eq!("Timeout after waiting for 10 ms.", err.message());
        assert!(!err.is_retriable_error());
        assert!(!err.is_api_error());
        assert!(!err.is_kafka_error());
    }

    #[tokio::test]
    async fn test_is_done_with_chain() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp);

        let future1 = FutureRecordMetadata::new(Arc::clone(&result1), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        let chained = FutureRecordMetadata::new(Arc::clone(&result2), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);

        future1.chain(chained);

        // Even if result1 is done, isDone checks the chained future
        result1.set(0, RecordBatch::NO_TIMESTAMP, None);
        result1.done();
        assert!(!future1.is_done(), "Chained future is not done yet");

        result2.set(0, RecordBatch::NO_TIMESTAMP, None);
        result2.done();
        assert!(future1.is_done(), "Both futures are now done");
    }

    #[tokio::test]
    async fn test_double_chain() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp.clone());
        let result3 = make_result(tp);

        let future1 = FutureRecordMetadata::new(Arc::clone(&result1), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        let chained1 = FutureRecordMetadata::new(Arc::clone(&result2), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        let chained2 = FutureRecordMetadata::new(Arc::clone(&result3), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);

        future1.chain(chained1);
        future1.chain(chained2);

        result1.set(100, RecordBatch::NO_TIMESTAMP, None);
        result1.done();
        result2.set(200, RecordBatch::NO_TIMESTAMP, None);
        result2.done();
        result3.set(300, RecordBatch::NO_TIMESTAMP, None);
        result3.done();

        // Should follow the chain to the last result
        let metadata = future1.get().await.unwrap();
        assert_eq!(300, metadata.offset());
    }

    #[tokio::test]
    async fn test_async_get_waits_for_completion() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result = make_result(tp);

        let future = Arc::new(FutureRecordMetadata::new(Arc::clone(&result), 0, 1000, 0, 0, &SystemTime));

        let future_clone = Arc::clone(&future);
        let handle = tokio::spawn(async move { future_clone.get().await });

        // Complete after a small delay
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        result.set(42, RecordBatch::NO_TIMESTAMP, None);
        result.done();

        let metadata = handle.await.unwrap().unwrap();
        assert_eq!(42, metadata.offset());
    }

    /// Test that chain() called AFTER get() starts waiting but BEFORE done()
    /// is correctly followed. This validates the await-then-read pattern:
    /// the chain must be visible after awaiting the current result.
    ///
    /// Simulates the batch splitting scenario:
    /// 1. User calls get() which starts awaiting result1
    /// 2. Producer receives MESSAGE_TOO_LARGE, calls chain() to redirect to result2
    /// 3. Producer calls done() on result1 (original batch)
    /// 4. get() should follow the chain and return result2's metadata
    #[tokio::test]
    async fn test_chain_set_during_await_is_followed() {
        let tp = TopicPartition::new("test".to_string(), 0);
        let result1 = make_result(tp.clone());
        let result2 = make_result(tp);

        let future = Arc::new(FutureRecordMetadata::new(
            Arc::clone(&result1),
            0,
            RecordBatch::NO_TIMESTAMP,
            0,
            0,
            &SystemTime,
        ));

        // Start get() in a background task -- it will block on result1
        let future_clone = Arc::clone(&future);
        let result2_clone = Arc::clone(&result2);
        let handle = tokio::spawn(async move { future_clone.get().await });

        // Give the task time to start awaiting result1
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        // Step 2: chain() is called (batch split scenario) WHILE get() is awaiting
        let chained = FutureRecordMetadata::new(Arc::clone(&result2), 0, RecordBatch::NO_TIMESTAMP, 0, 0, &SystemTime);
        future.chain(chained);

        // Step 3: Complete result1 (original batch marked as done)
        result1.set(100, RecordBatch::NO_TIMESTAMP, None);
        result1.done();

        // Step 4: Complete result2 (split batch)
        result2_clone.set(200, RecordBatch::NO_TIMESTAMP, None);
        result2_clone.done();

        // get() should follow the chain to result2 and return offset 200
        let metadata = handle.await.unwrap().unwrap();
        assert_eq!(
            200,
            metadata.offset(),
            "get() must follow chain set during await, not return stale result1 data"
        );
    }
}
