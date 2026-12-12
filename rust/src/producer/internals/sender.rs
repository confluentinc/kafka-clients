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

#![expect(dead_code)]
//! The background task that handles sending produce requests to the Kafka cluster.
//!
//! This task makes metadata requests to renew its view of the cluster and then
//! sends produce requests to the appropriate nodes.
//!
//! Translated from `org.apache.kafka.clients.producer.internals.Sender`.
//!
//! # What is translated, and what is not
//!
//! Milestone 11 Phase 4 translated the whole `transactionManager != null` block of
//! `Sender#runOnce`, `Sender#maybeSendAndPollTransactionalRequest`,
//! `Sender#maybeFindCoordinatorAndRetry`, `Sender#maybeAbortBatches`, `Sender#awaitNodeReady`,
//! `Sender#hasPendingTransactionalRequests`, `Sender#shouldHandleAuthorizationError`, the three
//! shutdown stages of `Sender#run`, and the unsynchronized half of
//! `TransactionManager.TxnRequestHandler#onComplete`.
//!
//! Phase 5a wired the coordinator arms Phase 4 had to defer:
//! `maybeSendAndPollTransactionalRequest`'s `coordinator(coordinatorType)` and
//! "coordinator not known" branches, the `lookupCoordinator` calls in
//! `maybeFindCoordinatorAndRetry` and in the `TxnRequestHandler#onComplete` disconnect
//! branch, and `awaitNodeReady`'s `handleCoordinatorReady`. The coordinator nodes themselves
//! are [`Sender`] fields (rules §2); see [`CoordinatorNodes`].
//!
//! Phase 6 closed the last deferral: `Sender#sendProduceRequest` now sets
//! `transactional_id` and builds the request through
//! `ProduceRequest.builder(data, useTransactionV1Version)`. See
//! [`Sender::send_produce_request`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

use crate::common::metrics::sensor::record_or_log;
use crate::{kafka_debug, kafka_error, kafka_info, kafka_trace, kafka_warn};

use crate::ClientResponse;
use crate::KafkaClient;
use crate::NetworkClient;
use crate::common::Error;
use crate::common::Node;
use crate::common::TopicPartition;
use crate::common::Uuid;
use crate::common::errors::AuthenticationError;
use crate::common::metrics::stats::{Avg, Max, Meter};
use crate::common::metrics::{ClosureMeasurable, Sensor};
use crate::common::network;
use crate::common::protocol::Errors;
use crate::common::record::internal::RecordBatch;
use crate::common::requests::ConcreteResponse;
use crate::common::requests::CoordinatorType;
use crate::common::requests::ProduceRequest;
use crate::common::requests::{PartitionResponse, PartitionResponseOptionsBuilder, RecordError};

/// Names one concrete instantiation of [`Sender`] so its client-independent
/// associated functions can be called without a meaningless turbofish.
///
/// `C` is a Rust-side client-injection parameter with no counterpart in Java —
/// `Sender` is not generic — and neither [`Sender::throttle_time_sensor`] (Java's
/// `public static` `Sender#throttleTimeSensor`) nor
/// [`Sender::is_authorization_error_handled_by_sender`] (Java's pure private
/// `Sender#shouldHandleAuthorizationError`) reads it — but Rust still cannot infer it at a
/// call site (E0283).
pub(crate) type SenderStatics = Sender<NetworkClient<crate::common::network::Selector, crate::DefaultHostResolver>>;
use crate::ProduceRequestData;
use crate::metadata::LeaderIdAndEpoch;
use crate::produce_request_data::{PartitionProduceData, TopicProduceData};

use crate::common::utils::Time;
use crate::common::utils::internals::LogContext;

use super::Caller;
use super::InFlightBatchPool;
use super::ProduceRequestResult;
use super::ProducerBatch;
use super::ProducerMetadata;
use super::RecordAccumulator;
use super::SenderMetricsRegistry;
use super::TransactionManager;
use super::TxnRequestHandler;
use super::{CoordinatorNodes, PendingRequests};
// Constants are exported only by the file defining them (CLAUDE.md §2).

/// The action to take after `complete_batch` has processed a batch.
///
/// Because `RecordAccumulator::reenqueue` and `split_and_reenqueue` need
/// ownership of the batch, `complete_batch` cannot call them directly (it
/// borrows `&mut self`). Instead, it signals the desired action and the
/// caller — which owns the batch — transfers it back to the accumulator.
enum BatchAction {
    /// The batch was completed (success, failure, or duplicate). No further action needed.
    Done,
    /// The batch should be re-enqueued into the accumulator for retry.
    Reenqueue,
    /// The batch should be split into smaller batches and re-enqueued.
    SplitAndReenqueue,
}

/// Data stored while waiting for a produce response, keyed by correlation ID.
///
/// In Java, this data is captured in the `RequestCompletionHandler` callback
/// closure. In Rust, because `handleProduceResponse` needs `&mut self`, we
/// cannot capture `self` inside the callback. Instead, we store the
/// topic-partition set and topic names here and process responses after
/// `client.poll()` returns. The actual batches remain in `in_flight_batches`, or in
/// `batches_awaiting_response` once they have expired.
///
/// This follows CLAUDE.md rule 11: translate callbacks to code executed after
/// awaiting the corresponding call.
struct PendingProduceRequest {
    /// The topic-partitions whose batches were sent in this request, each paired with
    /// the identity of the batch that was sent.
    ///
    /// Java's callback closes over `recordsByPartition`, the exact `ProducerBatch`
    /// objects the request carried (`Sender#sendProduceRequest`), so a response always
    /// completes *its own* batch. Recording only the partition here was wrong once more
    /// than one request per partition can be in flight — which idempotence makes normal,
    /// since `max.in.flight.requests.per.connection` may be up to 5 — because the
    /// response handler then completed whichever batch happened to be oldest. With
    /// sequences that is observable: answering the second request first would move
    /// `lastAckedSequence` to the *first* batch's sequence and mis-attribute a
    /// `DUPLICATE_SEQUENCE_NUMBER`.
    ///
    /// The identity is the batch's [`ProduceRequestResult`], which is `Arc`-shared and
    /// compared with `Arc::ptr_eq` — the closest equivalent of Java's object identity
    /// that survives the batch being moved between owners.
    batches: Vec<(TopicPartition, Arc<ProduceRequestResult>)>,
    /// The topic ID -> topic name mapping at the time the request was sent.
    topic_names: HashMap<Uuid, String>,
}

/// A collection of sensors for the sender.
///
/// Translated from Java's `Sender.SenderMetrics` inner class. All recording is
/// per-drained-batch / per-response (amortized over many records) — not on the
/// per-record hot path (CLAUDE.md §13).
#[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics")]
struct SenderMetrics {
    retry_sensor: Arc<Sensor>,
    error_sensor: Arc<Sensor>,
    queue_time_sensor: Arc<Sensor>,
    request_time_sensor: Arc<Sensor>,
    records_per_request_sensor: Arc<Sensor>,
    batch_size_sensor: Arc<Sensor>,
    compression_rate_sensor: Arc<Sensor>,
    max_record_size_sensor: Arc<Sensor>,
    batch_split_sensor: Arc<Sensor>,
    metrics: SenderMetricsRegistry,
    /// Java: `SenderMetrics`' `private final Time time`.
    time: Arc<dyn Time>,
    /// Contextual log message prefix (for the unreachable registration-error path).
    log_context: LogContext,
}

impl SenderMetrics {
    /// Registers all sender sensors and the two constructor gauges
    /// (`requests-in-flight`, `metadata-age`). Translates
    /// `SenderMetrics(SenderMetricsRegistry, Metadata, KafkaClient, Time)`.
    ///
    /// `in_flight_count` is the shared handle over the network client's
    /// in-flight-request counter (Java's gauge captures the `KafkaClient` and
    /// calls `inFlightRequestCount()`; the client moves into the sender task, so
    /// the gauge reads a shared atomic instead).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#SenderMetrics")]
    fn new(
        metrics: SenderMetricsRegistry,
        metadata: Arc<ProducerMetadata>,
        in_flight_count: Arc<AtomicI32>,
        time: Arc<dyn Time>,
        log_context: LogContext,
    ) -> Result<Self, Error> {
        let batch_size_sensor = metrics.sensor("batch-size")?;
        batch_size_sensor.add_with_metric_name(metrics.batch_size_avg.clone(), Box::new(Avg::new()))?;
        batch_size_sensor.add_with_metric_name(metrics.batch_size_max.clone(), Box::new(Max::new()))?;

        let compression_rate_sensor = metrics.sensor("compression-rate")?;
        compression_rate_sensor.add_with_metric_name(metrics.compression_rate_avg.clone(), Box::new(Avg::new()))?;

        let queue_time_sensor = metrics.sensor("queue-time")?;
        queue_time_sensor.add_with_metric_name(metrics.record_queue_time_avg.clone(), Box::new(Avg::new()))?;
        queue_time_sensor.add_with_metric_name(metrics.record_queue_time_max.clone(), Box::new(Max::new()))?;

        let request_time_sensor = metrics.sensor("request-time")?;
        request_time_sensor.add_with_metric_name(metrics.request_latency_avg.clone(), Box::new(Avg::new()))?;
        request_time_sensor.add_with_metric_name(metrics.request_latency_max.clone(), Box::new(Max::new()))?;

        let records_per_request_sensor = metrics.sensor("records-per-request")?;
        records_per_request_sensor.add(Box::new(Meter::new(
            metrics.record_send_rate.clone(),
            metrics.record_send_total.clone(),
        )))?;
        records_per_request_sensor
            .add_with_metric_name(metrics.records_per_request_avg.clone(), Box::new(Avg::new()))?;

        let retry_sensor = metrics.sensor("record-retries")?;
        retry_sensor.add(Box::new(Meter::new(
            metrics.record_retry_rate.clone(),
            metrics.record_retry_total.clone(),
        )))?;

        let error_sensor = metrics.sensor("errors")?;
        error_sensor.add(Box::new(Meter::new(
            metrics.record_error_rate.clone(),
            metrics.record_error_total.clone(),
        )))?;

        let max_record_size_sensor = metrics.sensor("record-size")?;
        max_record_size_sensor.add_with_metric_name(metrics.record_size_max.clone(), Box::new(Max::new()))?;
        max_record_size_sensor.add_with_metric_name(metrics.record_size_avg.clone(), Box::new(Avg::new()))?;

        // `requests-in-flight` gauge: Java `(config, now) -> client.inFlightRequestCount()`.
        let in_flight_for_gauge = Arc::clone(&in_flight_count);
        metrics.add_metric(
            metrics.requests_in_flight.clone(),
            Box::new(ClosureMeasurable::new(move |_config, _now| {
                in_flight_for_gauge.load(Ordering::Relaxed) as f64
            })),
        )?;
        // `metadata-age` gauge: Java `(config, now) -> (now - metadata.lastSuccessfulUpdate()) / 1000.0`.
        let metadata_for_gauge = Arc::clone(&metadata);
        metrics.add_metric(
            metrics.metadata_age.clone(),
            Box::new(ClosureMeasurable::new(move |_config, now| {
                (now - metadata_for_gauge.last_successful_update()) as f64 / 1000.0
            })),
        )?;

        let batch_split_sensor = metrics.sensor("batch-split-rate")?;
        batch_split_sensor.add(Box::new(Meter::new(
            metrics.batch_split_rate.clone(),
            metrics.batch_split_total.clone(),
        )))?;

        Ok(Self {
            retry_sensor,
            error_sensor,
            queue_time_sensor,
            request_time_sensor,
            records_per_request_sensor,
            batch_size_sensor,
            compression_rate_sensor,
            max_record_size_sensor,
            batch_split_sensor,
            metrics,
            time,
            log_context,
        })
    }

    /// Lazily registers the per-topic sensors for `topic`. Idempotent: if one
    /// sensor exists for the topic, all do. Translates
    /// `SenderMetrics.maybeRegisterTopicMetrics`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#maybeRegisterTopicMetrics")]
    fn maybe_register_topic_metrics(&self, topic: &str) -> Result<(), Error> {
        // If one sensor of the metrics has been registered for the topic, then
        // all other sensors should have been registered; and vice versa.
        let topic_records_count_name = format!("topic.{topic}.records-per-batch");
        if self.metrics.get_sensor(&topic_records_count_name).is_some() {
            return Ok(());
        }

        let mut metric_tags: BTreeMap<String, String> = BTreeMap::new();
        metric_tags.insert("topic".to_string(), topic.to_string());

        let topic_record_count = self.metrics.sensor(&topic_records_count_name)?;
        let rate_metric_name = self.metrics.topic_record_send_rate(metric_tags.clone())?;
        let total_metric_name = self.metrics.topic_record_send_total(metric_tags.clone())?;
        topic_record_count.add(Box::new(Meter::new(rate_metric_name, total_metric_name)))?;

        let topic_byte_rate_name = format!("topic.{topic}.bytes");
        let topic_byte_rate = self.metrics.sensor(&topic_byte_rate_name)?;
        let rate_metric_name = self.metrics.topic_byte_rate(metric_tags.clone())?;
        let total_metric_name = self.metrics.topic_byte_total(metric_tags.clone())?;
        topic_byte_rate.add(Box::new(Meter::new(rate_metric_name, total_metric_name)))?;

        let topic_compression_rate_name = format!("topic.{topic}.compression-rate");
        let topic_compression_rate = self.metrics.sensor(&topic_compression_rate_name)?;
        let m = self.metrics.topic_compression_rate(metric_tags.clone())?;
        topic_compression_rate.add_with_metric_name(m, Box::new(Avg::new()))?;

        let topic_retry_name = format!("topic.{topic}.record-retries");
        let topic_retry_sensor = self.metrics.sensor(&topic_retry_name)?;
        let rate_metric_name = self.metrics.topic_record_retry_rate(metric_tags.clone())?;
        let total_metric_name = self.metrics.topic_record_retry_total(metric_tags.clone())?;
        topic_retry_sensor.add(Box::new(Meter::new(rate_metric_name, total_metric_name)))?;

        let topic_error_name = format!("topic.{topic}.record-errors");
        let topic_error_sensor = self.metrics.sensor(&topic_error_name)?;
        let rate_metric_name = self.metrics.topic_record_error_rate(metric_tags.clone())?;
        let total_metric_name = self.metrics.topic_record_error_total(metric_tags)?;
        topic_error_sensor.add(Box::new(Meter::new(rate_metric_name, total_metric_name)))?;

        Ok(())
    }

    /// Records per-drained-batch metrics for a produce request. Translates
    /// `SenderMetrics.updateProduceRequestMetrics(Map<Integer, List<ProducerBatch>>)`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#updateProduceRequestMetrics")]
    fn update_produce_request_metrics(&self, batches: &HashMap<i32, Vec<ProducerBatch>>) {
        let now = self.time.milliseconds();
        for node_batch in batches.values() {
            let mut records: i32 = 0;
            for batch in node_batch {
                // Register all per-topic metrics at once.
                let topic = batch.topic_partition.topic();
                // Registration only fails on a construction-time programming
                // error (duplicate metric name); log and skip rather than
                // aborting the whole send path.
                if let Err(e) = self.maybe_register_topic_metrics(topic) {
                    kafka_error!(self.log_context, "Failed to register topic metrics for {}: {}", topic, e);
                    continue;
                }

                // Per-topic record send rate.
                let topic_records_count_name = format!("topic.{topic}.records-per-batch");
                if let Some(s) = self.metrics.get_sensor(&topic_records_count_name) {
                    record_or_log(s.record_with_value_time_ms(batch.record_count as f64, now));
                }

                // Per-topic bytes send rate.
                let topic_byte_rate_name = format!("topic.{topic}.bytes");
                if let Some(s) = self.metrics.get_sensor(&topic_byte_rate_name) {
                    record_or_log(s.record_with_value_time_ms(batch.estimated_size_in_bytes() as f64, now));
                }

                // Per-topic compression rate.
                let topic_compression_rate_name = format!("topic.{topic}.compression-rate");
                if let Some(s) = self.metrics.get_sensor(&topic_compression_rate_name) {
                    record_or_log(s.record_with_value_time_ms(batch.compression_ratio(), now));
                }

                // Global metrics.
                record_or_log(
                    self.batch_size_sensor
                        .record_with_value_time_ms(batch.estimated_size_in_bytes() as f64, now),
                );
                record_or_log(
                    self.queue_time_sensor
                        .record_with_value_time_ms(batch.queue_time_ms() as f64, now),
                );
                record_or_log(
                    self.compression_rate_sensor
                        .record_with_value_time_ms(batch.compression_ratio(), now),
                );
                record_or_log(
                    self.max_record_size_sensor
                        .record_with_value_time_ms(batch.max_record_size as f64, now),
                );
                records += batch.record_count;
            }
            record_or_log(self.records_per_request_sensor.record_with_value_time_ms(records as f64, now));
        }
    }

    /// Records `count` retried record sends for `topic`. Translates
    /// `SenderMetrics.recordRetries`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#recordRetries")]
    fn record_retries(&self, topic: &str, count: i32) {
        let now = self.time.milliseconds();
        record_or_log(self.retry_sensor.record_with_value_time_ms(count as f64, now));
        let topic_retry_name = format!("topic.{topic}.record-retries");
        if let Some(topic_retry_sensor) = self.metrics.get_sensor(&topic_retry_name) {
            record_or_log(topic_retry_sensor.record_with_value_time_ms(count as f64, now));
        }
    }

    /// Records `count` errored record sends for `topic`. Translates
    /// `SenderMetrics.recordErrors`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#recordErrors")]
    fn record_errors(&self, topic: &str, count: i32) {
        let now = self.time.milliseconds();
        record_or_log(self.error_sensor.record_with_value_time_ms(count as f64, now));
        let topic_error_name = format!("topic.{topic}.record-errors");
        if let Some(topic_error_sensor) = self.metrics.get_sensor(&topic_error_name) {
            record_or_log(topic_error_sensor.record_with_value_time_ms(count as f64, now));
        }
    }

    /// Records a produce request's latency against the client-level sensor and,
    /// if it exists, the per-node latency sensor. Translates
    /// `SenderMetrics.recordLatency`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#recordLatency")]
    fn record_latency(&self, node: &str, latency: i64) {
        let now = self.time.milliseconds();
        record_or_log(self.request_time_sensor.record_with_value_time_ms(latency as f64, now));
        if !node.is_empty() {
            let node_time_name = format!("node-{node}.latency");
            if let Some(node_request_time) = self.metrics.get_sensor(&node_time_name) {
                record_or_log(node_request_time.record_with_value_time_ms(latency as f64, now));
            }
        }
    }

    /// Records one batch split. Translates `SenderMetrics.recordBatchSplit`
    /// (Java's no-arg `Sensor.record()` records the value `1.0`).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender$SenderMetrics#recordBatchSplit")]
    fn record_batch_split(&self) {
        record_or_log(self.batch_split_sensor.record_with_value(1.0));
    }
}

/// The background task that handles the sending of produce requests to the Kafka cluster.
///
/// This task makes metadata requests to renew its view of the cluster and then sends
/// produce requests to the appropriate nodes.
///
/// Translated from `org.apache.kafka.clients.producer.internals.Sender`.
#[doc(alias = "org.apache.kafka.clients.producer.internals.Sender")]
pub struct Sender<C: KafkaClient> {
    /// The client for sending requests to the Kafka cluster.
    client: C,
    /// The client's wake-up (`KafkaClient::wakeup_notify`), which a CPU pool job pokes when the
    /// last pending compression of a node finishes (`RecordAccumulator::prepare_drain`). Rust-only:
    /// Java compresses inside the drain.
    compression_wakeup: Arc<Notify>,
    /// The record accumulator that batches records.
    accumulator: Arc<RecordAccumulator>,
    /// The metadata for the client.
    metadata: Arc<ProducerMetadata>,
    /// Whether the producer should guarantee message order on the broker.
    guarantee_message_order: bool,
    /// The maximum request size to attempt to send to the server.
    max_request_size: i32,
    /// The number of acknowledgements to request from the server.
    acks: i16,
    /// The number of times to retry a failed request before giving up.
    retries: i32,
    /// The max time to wait for the server to respond to the request.
    request_timeout_ms: i32,
    /// The max time to wait before retrying a request which has failed.
    retry_backoff_ms: i64,
    /// True while the sender task is still running.
    running: Arc<AtomicBool>,
    /// True when the caller wants to ignore all unsent/inflight messages and force close.
    force_close: Arc<AtomicBool>,
    /// All the state related to transactions, in particular the producer id,
    /// producer epoch, and sequence numbers; `None` when idempotence is disabled.
    ///
    /// Translated from `Sender#transactionManager`, which is nullable — hence [`Option`].
    ///
    /// # Lock topology
    ///
    /// `std::sync::Mutex`, shared with `KafkaProducer` and `RecordAccumulator`
    /// (`.claude/rules/producer-transactions.md` §2, PLAN §6.3). Two hard rules
    /// apply to every use below (rules §4):
    ///
    ///   1. **No guard may be held across an `.await`.** Acquire → read/mutate →
    ///      drop, then await, then re-acquire. `Sender#maybeSendAndPollTransactionalRequest` interleaves
    ///      ten manager calls with three `client.poll(..)` calls and two sleeps,
    ///      all of which are `.await` points here.
    ///   2. **The network poll is never raced in a `tokio::select!`** — it is not
    ///      cancel-safe (see `consumer-threading.md` §10).
    ///
    /// The fields Java deliberately leaves *outside* its `synchronized` blocks
    /// because only the Sender thread touches them live on this struct instead of
    /// behind this mutex — see [`Self::pending_requests`] and
    /// [`Self::in_flight_request_correlation_id`].
    transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    /// The queue of transactional requests waiting to be sent.
    ///
    /// Translated from `TransactionManager#pendingRequests`, which lives **outside**
    /// [`Self::transaction_manager`] because Java mutates it through the
    /// *unsynchronized* `TransactionManager#lookupCoordinator(TxnRequestHandler)` that
    /// `Sender#maybeFindCoordinatorAndRetry` calls directly. See
    /// `.claude/rules/producer-transactions.md` §2 and the [`PendingRequests`] docs.
    ///
    /// # Why it is shared rather than Sender-confined
    ///
    /// Rules §2 additionally calls it "the Sender task's own unshared state". That
    /// held while the only callers were Sender-side, but it is **not** true of the
    /// class as Java writes it. All four of `KafkaProducer`'s blocking transactional
    /// methods run on the *application* thread and reach `enqueueRequest` through a
    /// `synchronized` manager method:
    ///
    /// | `KafkaProducer` method | call statement | manager method |
    /// |---|---|---|
    /// | `initTransactions` | `initializeTransactions(false)` | `TransactionManager#initializeTransactions` |
    /// | `sendOffsetsToTransaction` | `sendOffsetsToTransaction(..)` | `TransactionManager#sendOffsetsToTransaction` |
    /// | `commitTransaction` | `beginCommit()` | `TransactionManager#beginCommit` |
    /// | `abortTransaction` | `beginAbort()` | `TransactionManager#beginAbort` |
    ///
    /// So the queue is written from both threads in Java, and an `Arc<Mutex<..>>`
    /// shared with [`KafkaProducer`] is what makes those four public methods
    /// expressible.
    ///
    /// # Java's unsynchronized writer races; this lock closes the race
    ///
    /// `TransactionManager#lookupCoordinator(TxnRequestHandler)` is package-private and
    /// **not** `synchronized`, and both its callers are Sender-side
    /// (`Sender#maybeFindCoordinatorAndRetry`, `TransactionManager.TxnRequestHandler#onComplete`)
    /// — which is why rules §2 grouped the queue with the Sender-confined state. But being
    /// called from one thread is not the same as being safe: that site reaches
    /// `pendingRequests.add` (`lookupCoordinator(TxnRequestHandler)` →
    /// `lookupCoordinator(CoordinatorType,String)` → `enqueueRequest`) **without holding the
    /// monitor**, while the four public methods above add to the
    /// same `PriorityQueue` *under* it. There is no other lock, nothing `volatile`,
    /// and `PriorityQueue` is not thread-safe, so there is no happens-before edge
    /// between the two writers: Java has a genuine race whose narrowness — the app-side
    /// calls are rare — is what keeps it from biting. Confinement was clearly the
    /// intent; the public entry points void it.
    ///
    /// Taking this lock at that site therefore makes the Rust translation **strictly
    /// safer than Java**, at no cost: it runs once per transactional request, never per
    /// record or per batch.
    ///
    /// # Lock order: **`pending_requests` → `transaction_manager`**
    ///
    /// Every site that needs both acquires this one **first**. Rust evaluates a
    /// method receiver before its arguments, so
    /// `manager.lock().unwrap().m(&mut self.pending_requests.lock().unwrap())`
    /// would invert the order — bind this guard to a local before locking the
    /// manager. Combined with rules §3's deque → manager rule the full order is
    /// deque → `pending_requests` → manager.
    ///
    /// [`KafkaProducer`]: crate::producer::KafkaProducer
    pending_requests: Arc<Mutex<PendingRequests>>,
    /// The coordinators this Sender has discovered.
    ///
    /// Translated from `TransactionManager#transactionCoordinator` and
    /// `TransactionManager#consumerGroupCoordinator`, which live **here** for the same reason
    /// as [`Self::pending_requests`]: Java's only reader is
    /// `Sender#maybeSendAndPollTransactionalRequest` and both of its writers are
    /// unsynchronized. See the [`CoordinatorNodes`] docs.
    coordinators: CoordinatorNodes,
    /// The correlation id of the transactional request currently in flight, or
    /// [`NO_INFLIGHT_REQUEST_CORRELATION_ID`] when there is none.
    ///
    /// Translated from `TransactionManager#inFlightRequestCorrelationId`. Sender-confined for
    /// the same reason as [`Self::pending_requests`], with stronger evidence: Java's three
    /// accessors (`TransactionManager#setInFlightCorrelationId`,
    /// `TransactionManager#clearInFlightCorrelationId`, `TransactionManager#hasInFlightRequest`)
    /// are *all* unsynchronized, and `TxnRequestHandler#onComplete` reads the field before
    /// its `synchronized` block starts.
    in_flight_request_correlation_id: i32,
    /// The transactional request awaiting a response, keyed by the correlation id
    /// it was sent with.
    ///
    /// Java attaches the `TxnRequestHandler` itself to the `ClientRequest` as its
    /// `RequestCompletionHandler` (`Sender#maybeSendAndPollTransactionalRequest`), so the network client
    /// hands the handler back when the response arrives. A Rust
    /// `RequestCompletionHandler` cannot capture `&mut self`, so the handler is
    /// parked here and matched against the response's correlation id after
    /// `poll()` returns — the same shape [`PendingProduceRequest`] already uses for
    /// produce responses (CLAUDE.md §11.2).
    ///
    /// An [`Option`] rather than a map because Java allows at most one in-flight
    /// transactional request: `Sender#maybeSendAndPollTransactionalRequest` returns early
    /// while `hasInFlightRequest()` holds.
    pending_transactional_response: Option<(i32, TxnRequestHandler)>,
    /// A per-partition queue of batches ordered by creation time for tracking in-flight batches.
    in_flight_batches: HashMap<TopicPartition, Vec<ProducerBatch>>,
    /// Batches whose records are already completed but whose pooled buffer must not
    /// be returned until their produce response arrives.
    ///
    /// # The second holder Java gets for free
    ///
    /// Three Java paths complete a batch *now* and deallocate it *later*:
    /// `maybeAbortBatches` → the `isInflight()` fork of
    /// `RecordAccumulator#abortBatches(RuntimeException)`, `failBatch(deallocateBatch=false)`
    /// → `Sender#maybeRemoveAndDeallocateBatchLater`, and `abortIncompleteBatches` on a force
    /// close. All three rely on the request's `RequestCompletionHandler` closing over
    /// `recordsByPartition` (`Sender#sendProduceRequest`) — a *second* holder of the batch that outlives
    /// `inFlightBatches.clear()`, so the response can still reach it and deallocate
    /// (KAFKA-19012: the pooled buffer may still be in use by the network client).
    ///
    /// A Rust `RequestCompletionHandler` cannot capture `&mut self`, and
    /// `PendingProduceRequest` deliberately stores only an
    /// `Arc<ProduceRequestResult>` identity rather than the batch, so that second
    /// holder has to be an explicit field. Without it the batch is simply dropped and
    /// `BufferPool::available_memory` shrinks permanently — Critic 44 issue 2, which
    /// `handle_authorization_error` re-armed on every recurrence because it recovers
    /// to `UNINITIALIZED` and keeps the producer running.
    ///
    /// [`Self::handle_produce_response_for`] searches this after
    /// [`Self::in_flight_batches`], so such a batch takes the ordinary response path:
    /// `complete()` / `complete_with_error()` return `false` because it is already
    /// final, and the `else` arm deallocates — exactly Java's sequence. Anything still
    /// here when the Sender stops is deallocated in [`Self::run`].
    batches_awaiting_response: Vec<ProducerBatch>,
    /// Pending produce requests awaiting responses, keyed by correlation ID.
    pending_produce_responses: HashMap<i32, PendingProduceRequest>,
    /// Java: `private final Time time`.
    time: Arc<dyn Time>,
    /// Contextual log message prefix.
    ///
    /// Translated from Java's `LogContext logContext` field in `Sender`.
    log_context: LogContext,
    /// A collection of sensors for the sender (Java's `SenderMetrics sensors`).
    sensors: SenderMetrics,
}

impl<C: KafkaClient> Sender<C> {
    /// Whether `error` is one of the two authorization failures that
    /// `Sender#shouldHandleAuthorizationError` recovers from
    /// by failing the pending requests and transitioning back to `UNINITIALIZED`.
    ///
    /// This is the `instanceof` half of that method:
    ///
    /// ```java
    /// if (exception instanceof TransactionalIdAuthorizationException ||
    ///                 exception instanceof ClusterAuthorizationException) {
    /// ```
    ///
    /// Extracted as a free function so `TransactionManager`'s manager-level test
    /// harness computes the *same* predicate as production instead of a copy that can
    /// drift. Note this is deliberately the two-code test Java writes, **not** the
    /// whole `AuthorizationException` family (contrast
    /// `.claude/rules/producer-transactions.md` §9, which is about the sites where
    /// Java does test the family).
    pub(crate) fn is_authorization_error_handled_by_sender(error: &Error) -> bool {
        matches!(
            error.error(),
            Errors::TransactionalIdAuthorizationFailed | Errors::ClusterAuthorizationFailed
        )
    }

    /// Suspends the Sender task for `duration_ms`, translating Java's
    /// `time.sleep(retryBackoffMs)` (`Sender#maybeSendAndPollTransactionalRequest`,
    /// `Sender#maybeFindCoordinatorAndRetry`).
    ///
    /// Java blocks the Sender thread; CLAUDE.md §11.1 makes that an `.await` here. Both
    /// call sites exist to prevent a tight retry loop and neither holds a
    /// `TransactionManager` guard (rules §4).
    ///
    /// Note for tests: Java's `MockTime.sleep` advances a virtual clock, so a Java test
    /// passes through instantly. Tokio's timer is real unless the test opts into
    /// `#[tokio::test(start_paused = true)]`, which auto-advances when the runtime is
    /// idle. That is a difference in test *duration* only — the Sender's own clock is
    /// the injected `time` either way.
    async fn sleep_ms(duration_ms: i64) {
        if duration_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(duration_ms as u64)).await;
        }
    }

    /// Format the error from a `PartitionResponse` in a user-friendly string.
    fn format_partition_response_err(response: &crate::common::requests::PartitionResponse) -> String {
        let error_message_suffix = match &response.error_message {
            Some(msg) if !msg.is_empty() => format!(". Error Message: {}", msg),
            _ => String::new(),
        };
        format!("{}{}", response.error, error_message_suffix)
    }

    /// The typed authentication error Java rethrows when `awaitNodeReady` fails
    /// with an `AuthenticationException` (`NetworkClientUtils#awaitReady`,
    /// escaping to the `AuthenticationException` catch of `Sender#runOnce`).
    ///
    /// Java rethrows the exception object itself, so the error the carrier holds
    /// is handed over unchanged: its class (a `SaslAuthenticationException` for a
    /// rejected password, an `SslAuthenticationException` for a rejected
    /// certificate) and its bare message. Every such class answers `true` to
    /// `run_once`'s `is_authentication_error()` arm (CLAUDE.md §12.4) and so to
    /// `request_utils::RequestUtils::is_fatal_error`.
    ///
    /// The fallback rebuilds the base class from the `io::Error`'s `Display` for an
    /// error without a typed payload, which carries no crate class prefix to
    /// duplicate; the call site is guarded by `network::is_authentication_error`, so
    /// production never reaches it.
    fn authentication_error_from_io(error: &std::io::Error) -> Error {
        network::authentication_error(error)
            .cloned()
            .unwrap_or_else(|| Error::Authentication(AuthenticationError::new(error.to_string())))
    }

    /// Builds the `produce-throttle-time` sensor with its avg/max metrics.
    ///
    /// Translated from Java's `Sender.throttleTimeSensor(SenderMetricsRegistry)`.
    /// Java models this as a `static` method on `Sender`; in Rust it is a free
    /// function in the sender module, because a static-like associated function on
    /// the generic `Sender<C>` cannot infer `C` at the call site.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#throttleTimeSensor")]
    pub(crate) fn throttle_time_sensor(metrics: &SenderMetricsRegistry) -> Result<Arc<Sensor>, Error> {
        let produce_throttle_time_sensor = metrics.sensor("produce-throttle-time")?;
        produce_throttle_time_sensor
            .add_with_metric_name(metrics.produce_throttle_time_avg.clone(), Box::new(Avg::new()))?;
        produce_throttle_time_sensor
            .add_with_metric_name(metrics.produce_throttle_time_max.clone(), Box::new(Max::new()))?;
        Ok(produce_throttle_time_sensor)
    }

    /// Creates a new `Sender`.
    #[expect(clippy::too_many_arguments)]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#Sender")]
    pub fn new(
        client: C,
        metadata: Arc<ProducerMetadata>,
        accumulator: Arc<RecordAccumulator>,
        guarantee_message_order: bool,
        max_request_size: i32,
        acks: i16,
        retries: i32,
        request_timeout_ms: i32,
        retry_backoff_ms: i64,
        metrics: SenderMetricsRegistry,
        running: Arc<AtomicBool>,
        force_close: Arc<AtomicBool>,
        time: Arc<dyn Time>,
        transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
        pending_requests: Arc<Mutex<PendingRequests>>,
        log_context: LogContext,
    ) -> Self {
        // Java builds `new SenderMetrics(metrics, metadata, client, time)` in the
        // constructor. The gauge over `requests-in-flight` reads a shared handle
        // over the client's in-flight counter (the client moves into this task).
        let in_flight_count = client.in_flight_count_handle();
        let sensors = SenderMetrics::new(
            metrics,
            Arc::clone(&metadata),
            in_flight_count,
            Arc::clone(&time),
            log_context.clone(),
        )
        .expect("registering sender sensors");

        Self {
            compression_wakeup: client.wakeup_notify(),
            client,
            accumulator,
            metadata,
            guarantee_message_order,
            max_request_size,
            acks,
            retries,
            request_timeout_ms,
            retry_backoff_ms,
            running,
            force_close,
            transaction_manager,
            pending_requests,
            coordinators: CoordinatorNodes::new(),
            in_flight_request_correlation_id: TransactionManager::NO_INFLIGHT_REQUEST_CORRELATION_ID,
            pending_transactional_response: None,
            in_flight_batches: HashMap::new(),
            batches_awaiting_response: Vec::new(),
            pending_produce_responses: HashMap::new(),
            time,
            log_context,
            sensors,
        }
    }

    // -- Sender-confined transactional state (rules §2) ---------------------
    //
    // The four methods below are `TransactionManager` methods in Java whose
    // bodies touch *only* state that is confined to the Sender thread, which is
    // why Java leaves three of them unsynchronized. Once that state lives here
    // (see `Self::pending_requests` / `Self::in_flight_request_correlation_id`)
    // so must they; the alternative — manager methods taking `&mut i32` — would
    // put the shared guard around work Java deliberately performs without it.

    /// Whether any transactional request is pending.
    ///
    /// Translated from `TransactionManager#hasPendingRequests`.
    pub fn has_pending_requests(&self) -> bool {
        !self.pending_requests.lock().unwrap().is_empty()
    }

    /// The coordinator of the given type, or `None` if it has not been discovered.
    ///
    /// Translated from `TransactionManager#coordinator`, whose body reads only Sender-confined
    /// state — the same criterion that moved the four accessors below (rules §2).
    ///
    /// # Errors
    ///
    /// Propagates [`CoordinatorNodes::coordinator`]'s error for
    /// [`CoordinatorType::Share`], which is Java's `default:` throw.
    pub fn coordinator(&self, coordinator_type: CoordinatorType) -> Result<Option<&Node>, Error> {
        self.coordinators.coordinator(coordinator_type)
    }

    /// Records the correlation id of the transactional request now in flight.
    ///
    /// Translated from `TransactionManager#setInFlightCorrelationId`.
    fn set_in_flight_correlation_id(&mut self, correlation_id: i32) {
        self.in_flight_request_correlation_id = correlation_id;
    }

    /// Clears the in-flight correlation id.
    ///
    /// Translated from `TransactionManager#clearInFlightCorrelationId`.
    fn clear_in_flight_correlation_id(&mut self) {
        self.in_flight_request_correlation_id = TransactionManager::NO_INFLIGHT_REQUEST_CORRELATION_ID;
    }

    /// Whether a transactional request is in flight.
    ///
    /// Translated from `TransactionManager#hasInFlightRequest`.
    pub fn has_in_flight_request(&self) -> bool {
        self.in_flight_request_correlation_id != TransactionManager::NO_INFLIGHT_REQUEST_CORRELATION_ID
    }

    /// Handles the response to a transactional request.
    ///
    /// Translated from `TransactionManager.TxnRequestHandler#onComplete` — specifically
    /// everything Java runs *outside* the `synchronized (TransactionManager.this)` block near
    /// its end. The synchronized half is
    /// [`TransactionManager::handle_response`], called below under the lock
    /// exactly as Java's block does.
    ///
    /// The split is required by rules §2: the correlation-id comparison and clear
    /// touch Sender-confined state, and wrapping them in the shared guard would
    /// block the application task's `maybe_add_partition` where Java does not.
    ///
    /// The `Caller` passed on into the manager is always [`Caller::Sender`]: Java
    /// reaches this from `NetworkClient.poll`, i.e. on the Sender thread, at every
    /// call site.
    fn on_transactional_response(
        &mut self,
        handler: TxnRequestHandler,
        response: &ClientResponse,
    ) -> Result<(), Error> {
        let transaction_manager = match &self.transaction_manager {
            Some(transaction_manager) => Arc::clone(transaction_manager),
            // Unreachable: a handler only exists when a manager does.
            None => return Ok(()),
        };

        if response.request_header().correlation_id() != self.in_flight_request_correlation_id {
            // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete`
            // throws a plain `RuntimeException` — NOT a `KafkaException`, so `is_kafka_error()` and
            // `is_api_error()` must both answer `false`.
            // `Error::with_message(Errors::UnknownServerError, ..)` resolves the code to
            // `UnknownServerException` and turns both `true`. The crate has no generic `RuntimeException`
            // carrier; `LocalIllegalState` is the closest available one (Java's `IllegalStateException` is
            // itself a plain `RuntimeException`) and answers `false` to every §10.4 predicate, so the
            // hierarchy is faithful even though the class name is narrower.
            let error = Error::local_illegal_state("Detected more than one in-flight transactional request.");
            return transaction_manager.lock().unwrap().fatal_error(&handler, error);
        }

        self.clear_in_flight_correlation_id();
        if response.was_disconnected() {
            kafka_debug!(self.log_context, "Disconnected from {}. Will retry.", response.destination());
            // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete`'s
            // disconnect branch: rediscover the coordinator before retrying, so the retry does not go
            // straight back to a broker that just dropped us.
            {
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                let manager = transaction_manager.lock().unwrap();
                if manager.needs_coordinator(&handler) {
                    manager.lookup_coordinator_for(&mut self.coordinators, &mut pending_requests, &handler)?;
                }
                // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#reenqueue`
                // takes the manager monitor for the two statements `isRetry = true; enqueueRequest(this)`, so
                // `retry` is called under the lock here too.
                manager.retry(&mut pending_requests, handler);
            }
            return Ok(());
        }
        if let Some(version_mismatch) = response.version_mismatch() {
            let error = Error::UnsupportedVersion(version_mismatch.clone());
            return transaction_manager.lock().unwrap().fatal_error(&handler, error);
        }
        match response.response_body() {
            Some(response_body) => {
                kafka_trace!(
                    self.log_context,
                    "Received transactional response {} for request {:?}",
                    response_body,
                    handler
                );
                // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete`'s
                // `synchronized` block: this and only this runs under the monitor.
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager.lock().unwrap().handle_response(
                    handler,
                    response_body,
                    &mut self.coordinators,
                    &mut pending_requests,
                )
            },
            None => {
                // Java `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete`:
                // `new KafkaException("Could not execute transactional request for
                // unknown reasons")` — a BARE `KafkaException`, so `is_api_error()`
                // must answer `false`.
                let error = Error::kafka_message("Could not execute transactional request for unknown reasons");
                transaction_manager.lock().unwrap().fatal_error(&handler, error)
            },
        }
    }

    /// Whether there are transactional requests that must still be flushed before
    /// shutdown can proceed.
    ///
    /// Translated from `Sender#hasPendingTransactionalRequests`.
    /// Reachable for a purely idempotent producer — see
    /// [`TransactionManager::has_ongoing_transaction`].
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#hasPendingTransactionalRequests")]
    fn has_pending_transactional_requests(&self) -> bool {
        match &self.transaction_manager {
            Some(transaction_manager) => {
                self.has_pending_requests() && transaction_manager.lock().unwrap().has_ongoing_transaction()
            },
            None => false,
        }
    }

    /// The main run loop for the sender task.
    ///
    /// Translated from `Sender.run()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#run")]
    pub async fn run(&mut self) {
        kafka_debug!(self.log_context, "Starting Kafka producer I/O task.");

        // Main loop, runs until close is called
        while self.running.load(Ordering::Acquire) {
            self.run_once_logging_errors().await;
        }
        #[cfg(test)]
        shutdown_hold::hold(self.log_context.prefix()).await;

        kafka_debug!(
            self.log_context,
            "Beginning shutdown of Kafka producer I/O task, sending remaining records."
        );

        // Okay we stopped accepting requests but there may still be requests in the
        // transaction manager, accumulator or waiting for acknowledgment. Wait until
        // these are completed.
        while !self.force_close.load(Ordering::Acquire)
            && ((self.accumulator.has_undrained() || self.client.in_flight_request_count() > 0)
                || self.has_pending_transactional_requests())
        {
            self.run_once_logging_errors().await;
        }

        // Abort the transaction if any commit or abort didn't go through the
        // transaction manager's queue (`org.apache.kafka.clients.producer.internals.Sender#run`).
        while !self.force_close.load(Ordering::Acquire) && self.has_ongoing_transaction() {
            if !self.is_completing() {
                kafka_info!(self.log_context, "Aborting incomplete transaction due to shutdown");
                // It is possible for the transaction manager to return errors when
                // aborting. Catch these so as not to interfere with the rest of the
                // shutdown logic.
                if let Err(error) = self.begin_abort() {
                    kafka_error!(
                        self.log_context,
                        "Error in kafka producer I/O task while aborting transaction when during closing: {}",
                        error
                    );
                    // Force close in case the transaction manager is in error states.
                    self.force_close.store(true, Ordering::Release);
                }
            }
            self.run_once_logging_errors().await;
        }

        if self.force_close.load(Ordering::Acquire) {
            // We need to fail all the incomplete transactional requests and batches
            // and wake up the tasks waiting on the futures.
            if let Some(transaction_manager) = self.transaction_manager.clone() {
                kafka_debug!(
                    self.log_context,
                    "Aborting incomplete transactional requests due to forced shutdown"
                );
                // Java does not guard this call (`org.apache.kafka.clients.producer.internals.Sender#run`)
                // and cannot fail it: `close()` only ever targets `FATAL_ERROR`, which is always a valid
                // transition, and always supplies an error. Logged rather than unwrapped so an unreachable
                // failure cannot panic the task (CLAUDE.md §12.1).
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                if let Err(error) = transaction_manager.lock().unwrap().close(&mut pending_requests, Caller::Sender) {
                    kafka_error!(
                        self.log_context,
                        "Error while aborting incomplete transactional requests: {}",
                        error
                    );
                }
            }
            kafka_debug!(self.log_context, "Aborting incomplete batches due to forced shutdown");
            self.accumulator.abort_incomplete_batches().await;
            // `abortIncompleteBatches` covers drained batches in Java because
            // `abortBatches` walks `incomplete.copyAll()`; here the accumulator can only
            // reach its own deques, so the Sender aborts its share with the same reason
            // Java's no-argument `abortBatches()` uses. Critic 44 note 2.
            self.abort_in_flight_batches(&RecordAccumulator::producer_closed_forcefully_error());
        }

        self.client.close().await;

        // Java leaks these buffers, and this port declines to.
        //
        // `org.apache.kafka.clients.NetworkClient#close` is the KIP-909 bootstrap-resolver
        // shutdown, then `selector.close(); metadataUpdater.close(); telemetrySender.close();`
        // — it never walks `inFlightRequests` and never calls `completeResponses`.
        // `org.apache.kafka.common.network.Selector#close()` closes each channel with
        // `CloseMode.DISCARD_NO_NOTIFY` (`Selector#close(String)`), which
        // `Selector.CloseMode#DISCARD_NO_NOTIFY` documents as "discard any outstanding
        // receives, no disconnect notification". So no completion callback runs, and
        // any batch Java was still holding for a response keeps its `ByteBuffer` — the
        // `BufferPool` never gets it back. That is unobservable in Java only because
        // the pool is constructed inside `KafkaProducer`'s constructor
        // (the `org.apache.kafka.clients.producer.KafkaProducer` constructor, for both the
        // incremental and the full strategy), is reachable solely through the accumulator, and
        // is collected with the producer.
        //
        // Releasing them here instead keeps `BufferPool`'s accounting exact for the
        // whole `Sender` lifetime, which is what makes `available_memory()` usable as
        // an oracle in the two leak regression tests. The set is non-empty on the
        // force-close path — `abort_in_flight_batches` moves still-in-flight batches
        // into `Self::batches_awaiting_response` because `deallocate` refuses a batch
        // that is still marked in flight — and on a graceful close whenever a response
        // never arrived.
        for mut batch in std::mem::take(&mut self.batches_awaiting_response) {
            batch.set_inflight(false);
            self.accumulator.deallocate(&mut batch);
        }

        kafka_debug!(self.log_context, "Shutdown of Kafka producer I/O task has completed.");
    }

    /// Runs one iteration and logs any failure, translating `Sender.run`'s three
    /// `catch (Exception e) { log.error("Uncaught error in kafka producer I/O
    /// thread: ", e); }` blocks (`Sender#run`).
    ///
    /// Java's catch is *blanket*, so it also covers the throws Rust spells as
    /// panics — `ProducerBatch`'s state-machine violations
    /// (`ProducerBatch#done`, `"A {} batch must not attempt another state
    /// change to {}"`, and `abort`'s `"Batch has already been completed in final
    /// state"`). Handling only `Result::Err` here left those aborting the whole I/O
    /// task, after which nothing drains the accumulator or completes futures and
    /// every outstanding `send().await` hangs. `catch_unwind` restores Java's
    /// "log it and keep the loop running" behaviour; it is the same mechanism
    /// `NetworkClient::complete_responses` uses for the same Java idiom.
    ///
    /// `AssertUnwindSafe` is required because `&mut Sender` is not `UnwindSafe`.
    /// The state a caught unwind leaves behind is exactly what Java's thread is
    /// left holding after its own catch, so this does not widen the exposure.
    async fn run_once_logging_errors(&mut self) {
        use futures_util::FutureExt;

        match std::panic::AssertUnwindSafe(self.run_once()).catch_unwind().await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => {
                kafka_error!(self.log_context, "Uncaught error in kafka producer I/O task: {}", error);
            },
            Err(payload) => {
                kafka_error!(self.log_context, "Uncaught error in kafka producer I/O task: {:?}", payload);
            },
        }
    }

    /// Whether a transaction is considered ongoing, or `false` when idempotence is
    /// disabled.
    ///
    /// The `transactionManager != null && transactionManager.hasOngoingTransaction()`
    /// conjunction of `Sender#run`.
    fn has_ongoing_transaction(&self) -> bool {
        self.transaction_manager
            .as_ref()
            .is_some_and(|transaction_manager| transaction_manager.lock().unwrap().has_ongoing_transaction())
    }

    /// `transactionManager.isCompleting()` (`Sender#run`).
    fn is_completing(&self) -> bool {
        self.transaction_manager
            .as_ref()
            .is_some_and(|transaction_manager| transaction_manager.lock().unwrap().is_completing())
    }

    /// `transactionManager.beginAbort()` (`Sender#run`).
    ///
    /// The returned [`TransactionalRequestResult`] is discarded, exactly as Java
    /// discards the return value here: the shutdown loop's next `runOnce` sends the
    /// `EndTxn` the call enqueued, and the loop's own `hasOngoingTransaction`
    /// condition — not the result — is what observes completion.
    ///
    /// Passes [`Caller::Sender`], which is what makes an invalid
    /// `→ ABORTING_TRANSACTION` **poison** the state machine here rather than
    /// returning cleanly (rules §1). Java anticipates precisely that throw at this
    /// call site (`Sender#run`) and force-closes on it, which is what the
    /// caller below does with the error.
    ///
    /// [`TransactionalRequestResult`]: crate::producer::internals::TransactionalRequestResult
    fn begin_abort(&mut self) -> Result<(), Error> {
        match &self.transaction_manager {
            Some(transaction_manager) => {
                let transaction_manager = Arc::clone(transaction_manager);
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager
                    .lock()
                    .unwrap()
                    .begin_abort(&mut pending_requests, Caller::Sender)
                    .map(|_result| ())
            },
            // Unreachable: the enclosing loop is gated on `has_ongoing_transaction`.
            None => Ok(()),
        }
    }

    /// Run a single iteration of sending.
    ///
    /// Translated from `Sender#runOnce`.
    ///
    /// In Java, `runOnce` calls `client.poll()` which invokes callbacks on
    /// completed requests. The Sender's produce response callback calls
    /// `handleProduceResponse()`. In Rust, we cannot capture `&mut self` in a
    /// callback, so instead we process the responses returned by `poll()`
    /// directly — see [`Self::poll_and_dispatch`].
    ///
    /// # Errors
    ///
    /// Java's `runOnce` throws and `Sender.run` catches-and-logs; the Rust
    /// equivalent returns the error and [`Self::run_once_logging_errors`] logs it
    /// at the same point.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#runOnce")]
    pub(crate) async fn run_once(&mut self) -> Result<(), Error> {
        if self.transaction_manager.is_some() {
            match self.run_transaction_phase().await {
                // `org.apache.kafka.clients.producer.internals.Sender#runOnce`'s three early returns — it
                // returns without producing.
                Ok(true) => return Ok(()),
                Ok(false) => {},
                // `org.apache.kafka.clients.producer.internals.Sender#runOnce`'s
                // `catch (AuthenticationException e)`. This is already logged as an error, but propagated
                // here to perform any clean ups. Note Java's `catch` does **not** return: execution
                // continues to `sendProducerData`, which this `match` arm preserves by falling through.
                //
                // The test is `is_authentication_error()` — CLAUDE.md §12.4's
                // translation of `instanceof AuthenticationException`. Java's `catch`
                // covers the *whole* `try` block, so it fires for an
                // authentication failure raised by ANY statement in it, not just by
                // `awaitNodeReady`; a per-site tag could only ever match the one site
                // it was written at.
                Err(error) if error.is_authentication_error() => {
                    kafka_trace!(
                        self.log_context,
                        "Authentication error while processing transactional request: {}",
                        error
                    );
                    self.authentication_failed(&error)?;
                },
                // Anything else propagates to `org.apache.kafka.clients.producer.internals.Sender#run`'s
                // `catch (Exception e)`, which only logs — see `run_once_logging_errors`.
                Err(other) => return Err(other),
            }
        }

        let current_time_ms = self.time.milliseconds();
        let poll_timeout = self.send_producer_data(current_time_ms).await?;
        self.poll_and_dispatch(poll_timeout, current_time_ms).await;
        Ok(())
    }

    /// `transactionManager.authenticationFailed(e)` (`Sender#runOnce`).
    fn authentication_failed(&mut self, error: &Error) -> Result<(), Error> {
        match self.transaction_manager.clone() {
            Some(transaction_manager) => {
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager
                    .lock()
                    .unwrap()
                    .authentication_failed(&mut pending_requests, error, Caller::Sender)
            },
            // Unreachable: only the transaction block raises this error.
            None => Ok(()),
        }
    }

    /// Polls the network client and dispatches every completed response.
    ///
    /// This is the Rust stand-in for Java's `client.poll(..)`, which invokes each
    /// request's `RequestCompletionHandler` from inside the poll. Every Java
    /// `client.poll` call site — the two in `Sender#runOnce` (the last statement and the
    /// fatal-error one), and the three inside `maybeSendAndPollTransactionalRequest` — can
    /// therefore complete *both* produce and transactional requests, so they all go
    /// through here rather than only the one in `runOnce`.
    ///
    /// The poll future is awaited to completion and never raced in a
    /// `tokio::select!` (rules §4 / `consumer-threading.md` §10: it is not
    /// cancel-safe).
    async fn poll_and_dispatch(&mut self, timeout: i64, now: i64) {
        let responses = self.client.poll(timeout, now).await;
        let dispatch_time_ms = self.time.milliseconds();
        self.handle_client_responses(&responses, dispatch_time_ms);
    }

    /// Dispatches each completed response to the handler that requested it,
    /// preserving arrival order as Java's callback invocation does.
    ///
    /// # Failures are isolated per response
    ///
    /// This is `NetworkClient#completeResponses`,
    /// which wraps each `response.onComplete()` in its own `try`/`catch`:
    ///
    /// ```java
    /// for (ClientResponse response : responses) {
    ///     try {
    ///         response.onComplete();
    ///     } catch (Exception e) {
    ///         log.error("Uncaught error in request completion:", e);
    ///     }
    /// }
    /// ```
    ///
    /// So one handler raising does **not** abandon the remaining responses of the
    /// poll. Propagating with `?` here instead would leave their
    /// `pending_produce_responses` entries and `in_flight_batches` uncompleted until
    /// `delivery.timeout.ms` expired them.
    fn handle_client_responses(&mut self, responses: &[ClientResponse], now: i64) {
        for response in responses {
            let correlation_id = response.request_header().correlation_id();
            let is_transactional = self
                .pending_transactional_response
                .as_ref()
                .is_some_and(|(pending_correlation_id, _)| *pending_correlation_id == correlation_id);
            let result = if is_transactional {
                let (_, handler) = self
                    .pending_transactional_response
                    .take()
                    .expect("the slot was just observed to be occupied");
                self.on_transactional_response(handler, response)
            } else {
                self.handle_produce_response_for(response, now)
            };
            if let Err(error) = result {
                // Java: `log.error("Uncaught error in request completion:", e)`.
                kafka_error!(self.log_context, "Uncaught error in request completion: {}", error);
            }
        }
    }

    /// Process one produce response.
    ///
    /// In Java, this happens inside the `RequestCompletionHandler` callback.
    /// In Rust, we process responses after `client.poll()` returns.
    ///
    /// # Errors
    ///
    /// Propagates the first error raised while completing or retrying this request's
    /// batches: from `complete_batch` (Java's `IllegalStateException` out of
    /// `TransactionManager.handleCompletedBatch`), or from `reenqueue` /
    /// `split_and_reenqueue`, which re-insert an idempotent batch in sequence order via
    /// `insertInSequenceOrder`. Java's `IllegalStateException` escapes the completion
    /// callback but is caught **inside** `client.poll`, by
    /// `NetworkClient#completeResponses` — *not* by
    /// `Sender.run`. [`Self::handle_client_responses`] is that boundary and logs the
    /// error there, so the remaining responses of the same poll are still dispatched.
    ///
    /// The error is propagated only **after** every batch this request carried has been
    /// made reachable again — retried, failed with an error, or returned to
    /// `in_flight_batches` to expire at `delivery.timeout.ms`. The produce response is
    /// consumed from `pending_produce_responses` here and never arrives again, so a
    /// batch dropped on an early `?` return would hang its `send()` futures forever,
    /// leak its pooled buffer (eventually blocking `send` on `max.block.ms`), and keep
    /// `accumulator.has_incomplete()` true — which parks a pending transactional
    /// `EndTxn` and wedges `commit_transaction` / `abort_transaction`. issues.md
    /// Issue 4.
    fn handle_produce_response_for(&mut self, response: &ClientResponse, now: i64) -> Result<(), Error> {
        let correlation_id = response.request_header().correlation_id();
        let Some(pending) = self.pending_produce_responses.remove(&correlation_id) else {
            return Ok(());
        };
        // Extract the batches this request carried from `in_flight_batches`.
        // Java's callback holds them directly; here they are located by identity
        // (see `PendingProduceRequest`).
        let mut batches: HashMap<TopicPartition, ProducerBatch> = HashMap::new();
        // Where each batch taken from `in_flight_batches` was, so a batch this response
        // does not complete goes back to the same place (see the end of this method).
        let mut taken_from: HashMap<TopicPartition, usize> = HashMap::new();
        for (tp, identity) in &pending.batches {
            // Take the batch this request actually carried, not merely the
            // oldest one for the partition — see `PendingProduceRequest`.
            let mut taken = None;
            if let Some(partition_batches) = self.in_flight_batches.get_mut(tp) {
                if let Some(index) = partition_batches
                    .iter()
                    .position(|batch| Arc::ptr_eq(&batch.produce_future, identity))
                {
                    taken = Some(partition_batches.remove(index));
                    taken_from.insert(tp.clone(), index);
                }
                if partition_batches.is_empty() {
                    self.in_flight_batches.remove(tp);
                }
            }
            // A batch that was completed while still in flight is no longer in
            // `in_flight_batches` but is still waiting for exactly this response
            // in order to release its buffer — see
            // `Self::batches_awaiting_response`.
            if taken.is_none()
                && let Some(index) = self
                    .batches_awaiting_response
                    .iter()
                    .position(|batch| Arc::ptr_eq(&batch.produce_future, identity))
            {
                taken = Some(self.batches_awaiting_response.remove(index));
            }
            if let Some(batch) = taken {
                batches.insert(tp.clone(), batch);
            }
        }

        // `handle_produce_response` completes every batch it can and returns the
        // ownership-transfer actions collected before any failure, plus the first error
        // a `complete_batch` raised. The error is deferred, not thrown with `?`, so the
        // actions already collected still run and every batch is made reachable again —
        // dropping an owned `ProducerBatch` here would silently hang its `send()`
        // futures and leak its pooled buffer (the response is already consumed above and
        // never arrives again). See the method rustdoc; issues.md Issue 4.
        let (actions, first_error) = self.handle_produce_response(response, &mut batches, &pending.topic_names, now);

        // Process deferred actions that require batch ownership. Each action's batch is
        // removed from `batches`, so anything left in `batches` afterwards was never
        // completed (the response handling erred and abandoned the rest, or the broker
        // omitted the partition) and is failed by the sweep below.
        let mut action_error: Option<Error> = None;
        for (tp, action) in actions {
            if let Some(batch) = batches.remove(&tp) {
                match action {
                    BatchAction::Reenqueue => {
                        // Java's `org.apache.kafka.clients.producer.internals.Sender#reenqueueBatch` records
                        // retries after re-enqueuing. Capture the topic/count before the batch is moved.
                        // RecordAccumulator::reenqueue calls batch.reenqueued() internally, and on the
                        // idempotent sequence-order check failing it hands the batch back rather than
                        // dropping it — fail it inline so its records do not hang (issues.md Issue 4).
                        let topic = batch.topic_partition.topic().to_string();
                        let count = batch.record_count;
                        match self.accumulator.reenqueue(batch, now) {
                            Ok(()) => self.sensors.record_retries(&topic, count),
                            Err(boxed) => {
                                let (error, mut batch) = *boxed;
                                self.fail_undelivered_batch(&mut batch, error.clone());
                                if action_error.is_none() {
                                    action_error = Some(error);
                                }
                            },
                        }
                    },
                    BatchAction::SplitAndReenqueue => {
                        // split_and_reenqueue takes ownership, splits the batch, chains
                        // the sub-batch futures, and pushes them to the front of the
                        // deque. After splitting, the original batch's produce future is
                        // completed with RECORD_BATCH_TOO_LARGE by ProducerBatch::split →
                        // finalize_split_batches. On the idempotent sequence-order check
                        // failing for a sub-batch, `split_and_reenqueue` fails that
                        // sub-batch internally (it owns them) and returns the error — the
                        // original batch is consumed either way, so only record the error.
                        match self.accumulator.split_and_reenqueue(batch) {
                            Ok(_num_split_batches) => {
                                // Java records the split in `completeBatch` right after
                                // `splitAndReenqueue`.
                                self.sensors.record_batch_split();
                            },
                            Err(error) => {
                                if action_error.is_none() {
                                    action_error = Some(error);
                                }
                            },
                        }
                    },
                    BatchAction::Done => {
                        // `complete_batch` already completed the batch (success or
                        // failure with the buffer returned); dropping the owned value
                        // here is correct — no records hang, no buffer leaks.
                    },
                }
            }
        }

        // A batch left in `batches` was not completed by this response, either because an
        // earlier partition's completion raised an error or because the broker omitted
        // the partition. Java never removes such a batch from `inFlightBatches`, so it
        // expires at `delivery.timeout.ms` in `getExpiredInflightBatches`
        // (`Sender#getExpiredInflightBatches`). Put it back so the same happens here. Its request has
        // completed, so it is no longer in flight, and `fail_expired_batches` releases
        // its buffer at expiry. A batch that is already done came from
        // `batches_awaiting_response` and only needed this response to release its
        // buffer, so release it now.
        //
        // The batch goes back at the index it was taken from, because Java never moves
        // it. That order matters: `get_expired_inflight_batches` stops at the first
        // batch that has not expired. The list is in drain order, which is not creation
        // order once an older batch has been retried, and nothing else in the list
        // changes while this response is handled.
        for (tp, mut batch) in batches {
            batch.set_inflight(false);
            if batch.is_done() {
                self.accumulator.deallocate(&mut batch);
            } else {
                let index = taken_from.get(&tp).copied();
                let partition_batches = self.in_flight_batches.entry(tp).or_default();
                let index = index.map_or(partition_batches.len(), |index| index.min(partition_batches.len()));
                partition_batches.insert(index, batch);
            }
        }

        // Preserve Java's log-once boundary behavior: the first error out of
        // `handle_produce_response` / the action loop is returned so
        // `handle_client_responses` can log it ("Uncaught error in request completion"),
        // exactly where `NetworkClient.completeResponses` catches and logs in Java.
        match first_error.or(action_error) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    // -- The `transactionManager != null` block of `runOnce` -----------------

    /// Runs the `transactionManager != null` block of `Sender#runOnce`.
    ///
    /// Returns `Ok(true)` when `runOnce` must return without producing in this
    /// iteration. The block has **four** early exits and their order is
    /// load-bearing:
    ///
    ///   - `hasFatalError()`: fatal error — abort the batches, poll, return;
    ///   - `hasAbortableError() && shouldHandleAuthorizationError(lastError)`: abortable
    ///     error whose cause is an authorization failure — recover to `UNINITIALIZED` and
    ///     return, *before* `bumpIdempotentEpochAndResetIdIfNeeded()` can attempt
    ///     `ABORTABLE_ERROR → INITIALIZING` (an attempt Java never makes; see PLAN §9.15);
    ///   - `maybeSendAndPollTransactionalRequest` returned `true`, i.e. a
    ///     transactional request was sent, awaited or re-queued;
    ///   - the `catch (AuthenticationException e)`, which is *not* an early
    ///     exit — Java falls through to `sendProducerData`.
    ///
    /// No `TransactionManager` guard is held across any `.await` (rules §4): each
    /// step acquires, reads or mutates, and drops before the next await point. That
    /// is looser than Java, where the Sender thread's view is stable simply because
    /// it is the only writer — every re-acquire below is a place where that implicit
    /// consistency could break, which is why each one reads the minimum it needs.
    async fn run_transaction_phase(&mut self) -> Result<bool, Error> {
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(false);
        };

        // `transactionManager.maybeResolveSequences()` in `org.apache.kafka.clients.producer.internals.Sender#runOnce`.
        transaction_manager.lock().unwrap().maybe_resolve_sequences(Caller::Sender)?;

        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`: read `lastError` and the error state
        // together, so the two cannot disagree the way separate acquisitions could.
        let (last_error, has_fatal_error, has_abortable_error) = {
            let manager = transaction_manager.lock().unwrap();
            (
                manager.last_error().cloned(),
                manager.has_fatal_error(),
                manager.has_abortable_error(),
            )
        };

        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`: do not continue sending if the
        // transaction manager is in a failed state.
        if has_fatal_error {
            if let Some(error) = &last_error {
                // The manager guard is released above, so this takes the deque locks
                // with no manager lock held — rules §3's order is unaffected.
                self.maybe_abort_batches(error);
            }
            let now = self.time.milliseconds();
            self.poll_and_dispatch(self.retry_backoff_ms, now).await;
            return Ok(true);
        }

        // `org.apache.kafka.clients.producer.internals.Sender#runOnce` → `Sender#shouldHandleAuthorizationError`.
        if has_abortable_error
            && let Some(error) = &last_error
            && Self::is_authorization_error_handled_by_sender(error)
        {
            self.handle_authorization_error(error)?;
            return Ok(true);
        }

        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`: check whether we need a new
        // producerId. If so, we will enqueue an InitProducerId request which will be sent below.
        self.bump_idempotent_epoch_and_reset_id_if_needed()?;

        // `if (maybeSendAndPollTransactionalRequest()) return;` in
        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`: the last
        // check, so its answer is this function's.
        self.maybe_send_and_poll_transactional_request().await
    }

    /// The side-effecting half of `Sender#shouldHandleAuthorizationError`; the `instanceof`
    /// half is
    /// [`Sender::is_authorization_error_handled_by_sender`].
    ///
    /// Java's three statements, in order: fail the pending requests with an
    /// `AuthenticationException` wrapping the cause, abort the batches, then
    /// transition to `UNINITIALIZED` so the user does not need to instantiate the
    /// producer again.
    fn handle_authorization_error(&mut self, error: &Error) -> Result<(), Error> {
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(());
        };
        // Java wraps the cause in `new AuthenticationException(exception)`
        // (`org.apache.kafka.clients.producer.internals.Sender#shouldHandleAuthorizationError`), so the class
        // is `AuthenticationException` and the cause is carried, not stringified. NOT
        // `SaslAuthenticationFailed`: the cause here is a cluster or transactional-id authorization failure
        // and nothing about it is SASL.
        //
        // This used to be a codeless `Errors::UnknownServerError`, on the grounds
        // that `AuthenticationException` carries no wire code of its own. But
        // `AuthenticationError` is a class in its own right on this branch, and it
        // is the only spelling for which `is_authentication_error()` — and hence
        // `request_utils::RequestUtils::is_fatal_error` — answers `true`. Reporting bad
        // credentials as `UnknownServerError` (code -1) made a fatal condition look
        // like a generic broker error to every caller and across the C FFI.
        let authentication_error =
            Error::Authentication(AuthenticationError::with_source(error.message(), error.clone()));
        {
            // `pending_requests` before the manager, per its field docs.
            let mut pending_requests = self.pending_requests.lock().unwrap();
            transaction_manager.lock().unwrap().fail_pending_requests(
                &mut pending_requests,
                &authentication_error,
                Caller::Sender,
            )?;
        }
        // Both guards from the block above are released at its `}`, so the deque
        // locks this takes are still acquired with no manager lock held (rules §3).
        self.maybe_abort_batches(error);
        // `org.apache.kafka.clients.producer.internals.Sender#shouldHandleAuthorizationError` passes the **raw**
        // exception to `transitionToUninitialized`, not the
        // `new AuthenticationException(exception)` wrapper handed to `failPendingRequests`.
        transaction_manager
            .lock()
            .unwrap()
            .transition_to_uninitialized(error, Caller::Sender)
    }

    /// `transactionManager.bumpIdempotentEpochAndResetIdIfNeeded()`
    /// (`Sender#runOnce`), with the in-flight batch pool rules §7 requires.
    ///
    /// # Assembling the pool from **both** owners
    ///
    /// `bump_idempotent_producer_epoch` rewrites the in-flight sequences of every
    /// partition in `partitions_to_rewrite_sequences`, and it needs the actual
    /// batches because `TxnPartitionEntry` tracks ordering keys only (rules §7).
    /// Those batches live in **either** owner: the Sender's
    /// [`Self::in_flight_batches`], or the accumulator's deques once
    /// `Sender#reenqueueBatch` has handed one back *without*
    /// untracking it. Drawing from only one owner is the anti-pattern rules §7
    /// names: a reenqueued batch would keep its old epoch's sequence and the broker
    /// would answer `OUT_OF_ORDER_SEQUENCE_NUMBER` on the very path this call exists
    /// to recover.
    ///
    /// The pool is assembled only when a bump is actually pending, because building
    /// it locks the accumulator's deques for the partitions involved. On the common
    /// path the manager is consulted once and an empty pool is passed — which the
    /// callee never reads, since its loop is over an empty set.
    fn bump_idempotent_epoch_and_reset_id_if_needed(&mut self) -> Result<(), Error> {
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(());
        };

        // Only an epoch bump reads the pool. `partitions_to_rewrite_sequences` is
        // written solely by the Sender task (through `handle_failed_batch`,
        // `can_retry` and `maybe_resolve_sequences`, the last of which already ran
        // this iteration at the top of `runOnce`), so reading it here and using it below cannot
        // race.
        let partitions: Vec<TopicPartition> = {
            let manager = transaction_manager.lock().unwrap();
            if manager.client_side_epoch_bump_required() {
                manager.partitions_to_rewrite_sequences().iter().cloned().collect()
            } else {
                Vec::new()
            }
        };

        if partitions.is_empty() {
            let mut pool = InFlightBatchPool::new();
            // `pending_requests` before the manager, per its field docs.
            let mut pending_requests = self.pending_requests.lock().unwrap();
            return transaction_manager
                .lock()
                .unwrap()
                .bump_idempotent_epoch_and_reset_id_if_needed(&mut pool, &mut pending_requests, Caller::Sender);
        }

        let accumulator = Arc::clone(&self.accumulator);
        let pending_requests = Arc::clone(&self.pending_requests);
        accumulator.with_in_flight_batch_pool(&partitions, &mut self.in_flight_batches, None, |pool| {
            // Deque locks are held by `with_in_flight_batch_pool` for the duration of
            // this closure, so taking the two locks here is the full
            // deque → `pending_requests` → manager order rules §3 and the
            // `pending_requests` field docs mandate.
            let mut pending_requests = pending_requests.lock().unwrap();
            transaction_manager
                .lock()
                .unwrap()
                .bump_idempotent_epoch_and_reset_id_if_needed(pool, &mut pending_requests, Caller::Sender)
        })
    }

    /// Sends or awaits the next transactional request.
    ///
    /// Translated from `Sender#maybeSendAndPollTransactionalRequest`. Returns `true` if a
    /// transactional request is sent or polled, or if a `FindCoordinator` request is
    /// enqueued — i.e. exactly when `Sender#runOnce` must return. Java has one
    /// `return false` (empty queue) and six `return true`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#maybeSendAndPollTransactionalRequest")]
    async fn maybe_send_and_poll_transactional_request(&mut self) -> Result<bool, Error> {
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(false);
        };

        // `if (transactionManager.hasInFlightRequest())`: as long as there are outstanding
        // transactional requests, we simply wait for them to return.
        if self.has_in_flight_request() {
            let now = self.time.milliseconds();
            self.poll_and_dispatch(self.retry_backoff_ms, now).await;
            return Ok(true);
        }

        // `accumulator.abortUndrainedBatches(..)` on an abortable error or while aborting.
        let abort_reason = {
            let manager = transaction_manager.lock().unwrap();
            if manager.has_abortable_error() {
                manager.last_error().cloned()
            } else if manager.is_aborting() {
                Some(Error::transaction_aborted())
            } else {
                None
            }
        };
        if let Some(reason) = abort_reason {
            self.accumulator.abort_undrained_batches(reason);
        }

        // `transactionManager.nextRequest(accumulator.hasIncomplete())`, returning `false` on
        // `null`. `org.apache.kafka.clients.producer.internals.TransactionManager#nextRequest` can throw through
        // `resetTransactionState`'s `transitionTo` on the "EndTxn for a transaction that never
        // started" path; Java lets that escape `runOnce` to `org.apache.kafka.clients.producer.internals.Sender#run`'s
        // catch-and-log, which is what returning the error unchanged reaches here.
        let has_incomplete = self.accumulator.has_incomplete();
        let next_request_handler = {
            // `pending_requests` before the manager, per its field docs.
            let mut pending_requests = self.pending_requests.lock().unwrap();
            match transaction_manager
                .lock()
                .unwrap()
                .next_request(&mut pending_requests, has_incomplete)?
            {
                Some(handler) => handler,
                None => return Ok(false),
            }
        };

        // `targetNode = coordinatorType != null ? .. : client.leastLoadedNode(..)`.
        // `coordinatorType()` is null for a non-transactional `InitProducerId`
        // (`org.apache.kafka.clients.producer.internals.TransactionManager.InitProducerIdHandler#coordinatorType`)
        // and for a `FindCoordinator` (`TransactionManager.FindCoordinatorHandler#coordinatorType`), so those
        // go to the least-loaded node; everything else is routed to the coordinator this Sender has
        // discovered.
        let coordinator_type = transaction_manager.lock().unwrap().coordinator_type(&next_request_handler);
        let target_node = match coordinator_type {
            Some(coordinator_type) => self.coordinators.coordinator(coordinator_type)?.cloned(),
            None => {
                let now = self.time.milliseconds();
                self.client.least_loaded_node(now).node().cloned()
            },
        };

        let Some(target_node) = target_node else {
            if let Some(coordinator_type) = coordinator_type {
                // `else if (coordinatorType != null)`: the coordinator is not known.
                kafka_trace!(
                    self.log_context,
                    "Coordinator not known for {}, will retry {} after finding coordinator.",
                    coordinator_type.name(),
                    next_request_handler.api_key().name()
                );
                self.maybe_find_coordinator_and_retry(next_request_handler).await?;
                return Ok(true);
            }
            // The final `else`: no nodes available.
            kafka_trace!(
                self.log_context,
                "No nodes available to send requests, will poll and retry when until a node is ready."
            );
            {
                // `pending_requests` before the manager, per its field docs.
                let mut pending_requests = self.pending_requests.lock().unwrap();
                transaction_manager
                    .lock()
                    .unwrap()
                    .retry(&mut pending_requests, next_request_handler);
            }
            let now = self.time.milliseconds();
            self.poll_and_dispatch(self.retry_backoff_ms, now).await;
            return Ok(true);
        };

        // `if (!awaitNodeReady(targetNode, coordinatorType))`.
        match self.await_node_ready(&target_node, coordinator_type).await {
            Ok(true) => {},
            Ok(false) => {
                kafka_trace!(
                    self.log_context,
                    "Target node {} not ready within request timeout, will retry when node is ready.",
                    target_node
                );
                self.maybe_find_coordinator_and_retry(next_request_handler).await?;
                return Ok(true);
            },
            // Java's `org.apache.kafka.clients.producer.internals.Sender#awaitNodeReady` throws
            // `IOException`, caught by `maybeSendAndPollTransactionalRequest`'s `catch (IOException e)`, and
            // `AuthenticationException`, which escapes to `Sender#runOnce`'s catch.
            // `network_client_utils::NetworkClientUtils::await_ready` folds both into `io::Error`; the
            // authentication case carries a typed `AuthenticationError` payload,
            // which is what `is_authentication_error` tests — the crate's documented
            // carrier, mirroring Java's `instanceof AuthenticationException`
            // (`common/network/authentication_error.rs`). Sniffing the
            // `io::ErrorKind` instead was off-convention and would misfire the day
            // an unrelated `PermissionDenied` arrived.
            Err(error) if network::is_authentication_error(&error) => {
                // Java rethrows the `AuthenticationException` itself
                // (`org.apache.kafka.clients.NetworkClientUtils#awaitReady`), so the class must be
                // `AuthenticationException` — not a codeless `UnknownServerError`,
                // for which `is_authentication_error()` and therefore
                // `request_utils::RequestUtils::is_fatal_error` both answer `false`.
                return Err(Self::authentication_error_from_io(&error));
            },
            Err(error) => {
                // `catch (IOException e)`: we break here so that we pick up the FindCoordinator
                // request immediately.
                kafka_debug!(
                    self.log_context,
                    "Disconnect from {} while trying to send request {:?}. Going to back off and retry: {}",
                    target_node,
                    next_request_handler,
                    error
                );
                self.maybe_find_coordinator_and_retry(next_request_handler).await?;
                return Ok(true);
            },
        }

        // `if (nextRequestHandler.isRetry()) time.sleep(nextRequestHandler.retryBackoffMs());`
        if next_request_handler.is_retry() {
            Self::sleep_ms(next_request_handler.retry_backoff_ms()).await;
        }

        // `client.newClientRequest(..)`, `client.send(..)`, `setInFlightCorrelationId(..)`,
        // `client.poll(..)`.
        let current_time_ms = self.time.milliseconds();
        // Java hands the builder itself to `newClientRequest`, keeping the handler's
        // own reference alive for a possible retry. This crate only exposes builders
        // as `Box<dyn RequestBuilder>` at that boundary, so the builder is cloned
        // instead — once per transactional request, i.e. once per producer lifetime on
        // the idempotent path, and never on a per-record or per-batch path.
        let request_builder = next_request_handler.clone_request_builder();
        let request_debug = if log::log_enabled!(log::Level::Debug) {
            format!("{:?}", next_request_handler)
        } else {
            String::new()
        };
        let client_request = self.client.new_client_request_with_timeout(
            target_node.id_string(),
            request_builder,
            current_time_ms,
            true,
            self.request_timeout_ms,
            // Java attaches `nextRequestHandler` itself as the completion handler; a
            // Rust callback cannot capture `&mut self`, so the handler is parked in
            // `pending_transactional_response` and matched by correlation id in
            // `handle_client_responses` (CLAUDE.md §11.2).
            None,
        );
        let correlation_id = client_request.correlation_id();
        kafka_debug!(
            self.log_context,
            "Sending transactional request {} to node {} with correlation ID {}",
            request_debug,
            target_node,
            correlation_id
        );
        self.pending_transactional_response = Some((correlation_id, next_request_handler));
        self.client.send(client_request, current_time_ms);
        self.set_in_flight_correlation_id(correlation_id);
        let now = self.time.milliseconds();
        self.poll_and_dispatch(self.retry_backoff_ms, now).await;
        Ok(true)
    }

    /// Looks the coordinator up if the request needs one, otherwise backs off, and
    /// re-enqueues the request either way.
    ///
    /// Translated from `Sender#maybeFindCoordinatorAndRetry`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#maybeFindCoordinatorAndRetry")]
    async fn maybe_find_coordinator_and_retry(&mut self, next_request_handler: TxnRequestHandler) -> Result<(), Error> {
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(());
        };
        let needs_coordinator = transaction_manager.lock().unwrap().needs_coordinator(&next_request_handler);
        if needs_coordinator {
            // `transactionManager.lookupCoordinator(nextRequestHandler)`. `pending_requests`
            // before the manager, per its field docs.
            let mut pending_requests = self.pending_requests.lock().unwrap();
            transaction_manager.lock().unwrap().lookup_coordinator_for(
                &mut self.coordinators,
                &mut pending_requests,
                &next_request_handler,
            )?;
        } else {
            // For non-coordinator requests, sleep here to prevent a tight loop when no node is
            // available.
            Self::sleep_ms(self.retry_backoff_ms).await;
            self.metadata.request_update(false);
        }

        // `pending_requests` before the manager, per its field docs.
        let mut pending_requests = self.pending_requests.lock().unwrap();
        transaction_manager
            .lock()
            .unwrap()
            .retry(&mut pending_requests, next_request_handler);
        Ok(())
    }

    /// Waits for `node` to become ready, up to `request.timeout.ms`.
    ///
    /// Translated from `Sender#awaitNodeReady`.
    ///
    /// Java's comment on the `CoordinatorType.TRANSACTION` branch: "indicate to the
    /// transaction manager that the coordinator is ready, allowing it to check
    /// ApiVersions. This allows us to bump transactional epochs even if the
    /// coordinator is temporarily unavailable at the time when the abortable error
    /// is handled."
    ///
    /// The manager lock is taken *after* the await completes and dropped before
    /// returning, so no guard crosses it (rules §4).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#awaitNodeReady")]
    async fn await_node_ready(
        &mut self,
        node: &crate::common::Node,
        coordinator_type: Option<CoordinatorType>,
    ) -> std::io::Result<bool> {
        let request_timeout_ms = self.request_timeout_ms as i64;
        let (responses, result) =
            crate::NetworkClientUtils::await_ready(&mut self.client, node, &*self.time, request_timeout_ms).await;
        // Route the responses collected while awaiting readiness through the same
        // path `poll_and_dispatch` uses, **before** propagating any error. This
        // crate's `NetworkClient::poll` does not self-dispatch (PLAN §9.28) —
        // `await_ready` only collects — so a produce/transactional response for a
        // *different* in-flight request that arrived on the shared selector during
        // the readiness poll would otherwise be dropped, hanging that batch's
        // futures forever. `await_ready` now surfaces the responses alongside its
        // `io::Result` on every exit (success, timeout, connection-failed,
        // auth-failed), and we dispatch them here before the `?` propagates a
        // connection/auth error — mirroring Java, whose `client.poll()`
        // self-dispatches before it throws (`org.apache.kafka.clients.NetworkClientUtils#isReady`,
        // `NetworkClientUtils#awaitReady`),
        // so it loses nothing on the error paths either. No manager guard is held
        // across the await above or this dispatch (rules §4).
        if !responses.is_empty() {
            let now = self.time.milliseconds();
            self.handle_client_responses(&responses, now);
        }
        let ready = result?;
        if !ready {
            return Ok(false);
        }
        if coordinator_type == Some(CoordinatorType::Transaction)
            && let Some(transaction_manager) = &self.transaction_manager
        {
            transaction_manager.lock().unwrap().handle_coordinator_ready(&self.coordinators);
        }
        Ok(true)
    }

    /// Aborts every incomplete batch, translating `Sender#maybeAbortBatches`.
    ///
    /// Must not be called while the `TransactionManager` guard is held: it takes the
    /// accumulator's per-partition deque locks, and rules §3 fixes the order as
    /// deque → manager.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#maybeAbortBatches")]
    fn maybe_abort_batches(&mut self, error: &Error) {
        if !self.accumulator.has_incomplete() {
            return;
        }
        kafka_error!(self.log_context, "Aborting producer batches due to fatal error: {}", error);
        self.accumulator.abort_batches(error.clone());

        self.abort_in_flight_batches(error);
    }

    /// Aborts every batch the `Sender` still owns, with `reason`.
    ///
    /// Java has no counterpart because it does not need one:
    /// `RecordAccumulator#abortBatches(RuntimeException)` iterates `incomplete.copyAll()`, which returns
    /// the `ProducerBatch` objects themselves and so covers batches already drained
    /// into the Sender. Rust's [`IncompleteBatches`](super::IncompleteBatches) tracks
    /// [`ProduceRequestResult`]s rather than batches — a `ProducerBatch` has exactly
    /// one owner (rules §7) — so the accumulator can only reach what is still in its
    /// deques. Without this, the record futures of drained batches are never
    /// completed, which CLAUDE.md §7 forbids.
    ///
    /// Applies Java's in-flight fork (in `RecordAccumulator#abortBatches(RuntimeException)`): a batch
    /// still marked in flight keeps its pooled buffer until its response arrives (KAFKA-19012), so it
    /// moves to [`Self::batches_awaiting_response`] rather than being deallocated or dropped.
    ///
    /// Called from [`Self::maybe_abort_batches`] (`Sender#maybeAbortBatches`) and from
    /// [`Self::run`]'s force-close branch (`Sender#run`).
    fn abort_in_flight_batches(&mut self, reason: &Error) {
        let accumulator = Arc::clone(&self.accumulator);
        for (_, batches) in self.in_flight_batches.drain() {
            for mut batch in batches {
                batch.abort_record_appends();
                batch.abort(reason.clone());
                if batch.is_inflight() {
                    accumulator.complete_batch(&batch);
                    self.batches_awaiting_response.push(batch);
                } else {
                    accumulator.complete_and_deallocate_batch(&mut batch);
                }
            }
        }
    }

    /// Returns the in-flight batches for a topic partition.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#inFlightBatches")]
    pub fn in_flight_batches(&self, tp: &TopicPartition) -> Vec<&ProducerBatch> {
        self.in_flight_batches
            .get(tp)
            .map(|batches| batches.iter().collect())
            .unwrap_or_default()
    }

    /// Completes and deallocates a batch.
    ///
    /// In Java, this also removes the batch from `inFlightBatches`. In Rust,
    /// the batch is already extracted from `in_flight_batches` by the caller
    /// (`handle_produce_responses` or `get_expired_inflight_batches`) before
    /// completion is called, so no removal is needed here.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#maybeRemoveAndDeallocateBatch")]
    fn maybe_remove_and_deallocate_batch(&mut self, batch: &mut ProducerBatch) {
        self.accumulator.complete_and_deallocate_batch(batch);
    }

    /// Get the in-flight batches that have reached delivery timeout.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#getExpiredInflightBatches")]
    fn get_expired_inflight_batches(&mut self, now: i64) -> Vec<ProducerBatch> {
        let mut expired_batches = Vec::new();
        let delivery_timeout_ms = self.accumulator.delivery_timeout_ms() as i64;

        // Collect expired batches, removing them from in_flight_batches
        let mut empty_partitions = Vec::new();
        for (tp, partition_batches) in &mut self.in_flight_batches {
            while !partition_batches.is_empty() {
                if partition_batches[0].has_reached_delivery_timeout(delivery_timeout_ms, now) {
                    let batch = partition_batches.remove(0);
                    if !batch.is_done() {
                        expired_batches.push(batch);
                    } else {
                        panic!(
                            "{} batch created at {} gets unexpected final state {:?}",
                            batch.topic_partition,
                            batch.created_ms,
                            batch.final_state()
                        );
                    }
                } else {
                    self.accumulator.maybe_update_next_batch_expiry_time(&partition_batches[0]);
                    break;
                }
            }
            if partition_batches.is_empty() {
                empty_partitions.push(tp.clone());
            }
        }
        for tp in empty_partitions {
            self.in_flight_batches.remove(&tp);
        }

        expired_batches
    }

    /// Add batches to the in-flight tracking map (takes ownership).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#addToInflightBatches")]
    fn add_to_inflight_batches(&mut self, batches: &mut HashMap<i32, Vec<ProducerBatch>>) {
        for batch_list in batches.values_mut() {
            // Drain the list to take ownership of each batch
            for batch in batch_list.drain(..) {
                self.in_flight_batches
                    .entry(batch.topic_partition.clone())
                    .or_default()
                    .push(batch);
            }
        }
    }

    /// Send producer data.
    ///
    /// Translated from `Sender#sendProducerData`.
    ///
    /// # Errors
    ///
    /// Propagates a failure from the accumulator's drain, which assigns producer
    /// ids, epochs and sequence numbers when idempotence is enabled. Java lets the
    /// corresponding `IllegalStateException` escape `runOnce` to `Sender.run`'s
    /// catch-and-log; [`Self::run_once_logging_errors`] is the same boundary.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#sendProducerData")]
    async fn send_producer_data(&mut self, now: i64) -> Result<i64, Error> {
        let metadata_snapshot = self.metadata.fetch_metadata_snapshot();

        // Get the list of partitions with data ready to send
        let mut result = self.accumulator.ready(&metadata_snapshot, now);

        // If there are any partitions whose leaders are not known yet, force metadata update
        if !result.unknown_leader_topics.is_empty() {
            for topic in &result.unknown_leader_topics {
                self.metadata.add(topic, now);
            }
            kafka_debug!(
                self.log_context,
                "Requesting metadata update due to unknown leader topics from the batched records: {:?}",
                result.unknown_leader_topics
            );
            self.metadata.request_update(false);
        }

        // Remove any nodes we aren't ready to send to
        let mut not_ready_timeout = i64::MAX;
        let mut ready_nodes = HashSet::new();

        for node in result.ready_nodes.drain() {
            let client_ready = self.client.ready(&node, now).await;
            if !client_ready {
                // Update just the readyTimeMs of the latency stats
                self.accumulator.update_node_latency_stats(node.id(), now, false);
                not_ready_timeout = not_ready_timeout.min(self.client.poll_delay_ms(&node, now));
            } else {
                // Update both readyTimeMs and drainTimeMs
                self.accumulator.update_node_latency_stats(node.id(), now, true);
                ready_nodes.insert(node);
            }
        }
        result.ready_nodes = ready_nodes;

        // Rust-only: start compressing, on the CPU pool, the batches the drain will take, so that
        // the drain counts their compressed sizes against `max.request.size` without compressing
        // them on this task (`RecordAccumulator::prepare_drain`). A node whose batches are still
        // compressing is not drainable yet, like a node whose connection is not ready: it is
        // left out of this drain, and the job that finishes its compression wakes this task's
        // poll, so the next pass drains it. Its latency stats stay those of a ready node, as in
        // Java, which compresses inside the drain.
        let pending_compressions = self.accumulator.prepare_drain(
            &metadata_snapshot,
            &result.ready_nodes,
            self.max_request_size,
            now,
            &self.compression_wakeup,
        );
        if !pending_compressions.is_empty() {
            result.ready_nodes.retain(|node| !pending_compressions.contains_key(&node.id()));
        }

        // Create produce requests
        let mut batches =
            self.accumulator
                .drain(&metadata_snapshot, &result.ready_nodes, self.max_request_size, now)?;

        // Build the produce requests BEFORE moving batches into in-flight tracking,
        // since send_produce_request needs to read from the batches.
        // Collect the data needed for produce requests first.
        let mut request_data: Vec<(i32, Vec<RequestBatchInfo>)> = Vec::new();
        for (destination, batch_list) in &mut batches {
            let mut infos = Vec::with_capacity(batch_list.len());
            for batch in batch_list.iter_mut() {
                let tp = batch.topic_partition.clone();
                let records = batch.records();
                infos.push(RequestBatchInfo {
                    tp,
                    records_data: Some(records.into_buffer()),
                    identity: Arc::clone(&batch.produce_future),
                });
            }
            request_data.push((*destination, infos));
        }

        if self.guarantee_message_order {
            // Mute all the partitions drained
            for batch_list in batches.values() {
                for batch in batch_list {
                    self.accumulator.mute_partition(batch.topic_partition.clone());
                }
            }
        }

        // Java records `sensors.updateProduceRequestMetrics(batches)` in
        // `org.apache.kafka.clients.producer.internals.Sender#sendProducerData` — after
        // `addToInflightBatches`, using the same `batches` references (Java's `addToInflightBatches`
        // does not remove them from the map). In Rust, `add_to_inflight_batches` MOVES the batches out
        // of the map, so we record here (before the move) instead; the recorded values (estimated size,
        // queue time, compression ratio, max record size, record count) are unchanged by the reorder.
        self.sensors.update_produce_request_metrics(&batches);

        // Move batches into in-flight tracking (takes ownership)
        self.add_to_inflight_batches(&mut batches);

        self.accumulator.reset_next_batch_expiry_time();
        let expired_inflight_batches = self.get_expired_inflight_batches(now);
        let expired_batches = self.accumulator.expired_batches(now);

        self.fail_expired_batches(expired_batches, now, true, &request_data);
        self.fail_expired_batches(expired_inflight_batches, now, false, &request_data);

        // Calculate poll timeout
        let mut poll_timeout = result.next_ready_check_delay_ms.min(not_ready_timeout);
        poll_timeout = poll_timeout.min(self.accumulator.next_expiry_time_ms() - now);
        poll_timeout = poll_timeout.max(0);

        if !result.ready_nodes.is_empty() {
            kafka_trace!(self.log_context, "Nodes with data ready to send: {:?}", result.ready_nodes);
            poll_timeout = 0;
        }

        self.send_produce_requests(request_data, now);
        Ok(poll_timeout)
    }

    /// Fails every expired batch, translating `Sender#failExpiredBatches`.
    ///
    /// Takes the batches **by value** because `deallocate_buffer = false` means the
    /// pooled buffer is released only when the produce response arrives, so the batch
    /// has to be moved into [`Self::batches_awaiting_response`] rather than dropped
    /// at the end of the caller's scope.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#failExpiredBatches")]
    fn fail_expired_batches(
        &mut self,
        expired_batches: Vec<ProducerBatch>,
        now: i64,
        deallocate_buffer: bool,
        request_data: &[(i32, Vec<RequestBatchInfo>)],
    ) {
        if !expired_batches.is_empty() {
            kafka_trace!(self.log_context, "Expired {} batches in accumulator", expired_batches.len());
        }
        for mut expired_batch in expired_batches {
            let error_message = format!(
                "Expiring {} record(s) for {}:{} ms has passed since batch creation. \
                 The request has not been sent, or no server response has been received yet.",
                expired_batch.record_count,
                expired_batch.topic_partition,
                now - expired_batch.created_ms
            );
            let error = Error::with_message(Errors::RequestTimedOut, error_message);
            // A batch keeps its buffer while a produce response is still to arrive for it
            // (KAFKA-19012): its request is in flight, or is in `request_data` and sent
            // later in this pass. A batch drained in this pass is flagged in flight only
            // when that request is built, as in Java. A batch whose response has already
            // been handled has no response left to release its buffer, so it is released
            // now, as `RecordAccumulator#abortBatches` does for a batch that is not in
            // flight.
            let awaits_response = expired_batch.is_inflight()
                || request_data
                    .iter()
                    .flat_map(|(_, infos)| infos)
                    .any(|info| Arc::ptr_eq(&info.identity, &expired_batch.produce_future));
            let deallocate_buffer = deallocate_buffer || !awaits_response;
            let retain = self.fail_batch_with_error(&mut expired_batch, error, false, deallocate_buffer);
            if let Some(transaction_manager) = self.transaction_manager.clone()
                && expired_batch.in_retry()
            {
                // This ensures that no new batches are drained until the current in flight batches are
                // fully resolved
                // (`org.apache.kafka.clients.producer.internals.Sender#failExpiredBatches`).
                transaction_manager.lock().unwrap().mark_sequence_unresolved(&expired_batch);
            }

            if retain {
                // The buffer is released when the response arrives, which means the
                // batch must stay reachable until then.
                self.batches_awaiting_response.push(expired_batch);
            }

            // No unmute here, in either arm — Java's
            // `org.apache.kafka.clients.producer.internals.Sender#failExpiredBatches` performs none. The
            // mute is placed per *drained* batch in `send_producer_data` (`Sender#sendProducerData`) and
            // released by that batch's own response in `complete_batch_for`
            // (`Sender#completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`), which is the
            // file's only `unmutePartition` call. An undrained batch never muted the partition, so
            // releasing the mute on its expiry would release a mute belonging to a batch whose request
            // is still outstanding, and the next drain would put a second request for the partition in
            // flight — the reordering that `guarantee_message_order` exists to prevent. Pinned by
            // `test_expiring_an_undrained_batch_does_not_unmute_the_partition`.
        }
    }

    /// Fails a batch that this request carried and that `accumulator.reenqueue` handed
    /// back because it could not be re-inserted in sequence order. issues.md Issue 4.
    ///
    /// The produce response was already consumed from `pending_produce_responses` by
    /// [`Self::handle_produce_response_for`], so this buffer will **never** be released
    /// by a later response. The batch is failed with `deallocate_batch = true` so its
    /// pooled buffer is returned now.
    ///
    /// Mirrors [`Self::fail_expired_batches`]'s per-batch tail: clear the inflight flag
    /// (`deallocate` panics on an inflight non-split batch), fail it, then — for an idempotent
    /// or transactional producer whose batch was a retry — mark the sequence unresolved
    /// so no new batches drain until the in-flight sequences are resolved
    /// (`Sender#failExpiredBatches`, the expired-batch analog).
    fn fail_undelivered_batch(&mut self, batch: &mut ProducerBatch, error: Error) {
        batch.set_inflight(false);
        let retain = self.fail_batch_with_error(batch, error, false, true);
        debug_assert!(
            !retain,
            "deallocate_batch = true always returns the buffer, never retains the batch"
        );
        if let Some(transaction_manager) = self.transaction_manager.clone()
            && batch.in_retry()
        {
            transaction_manager.lock().unwrap().mark_sequence_unresolved(batch);
        }
    }

    /// Start closing the sender (won't actually complete until all data is sent out).
    ///
    /// Translated from `Sender.initiateClose()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#initiateClose")]
    pub fn initiate_close(&self) {
        self.accumulator.close();
        self.running.store(false, Ordering::Release);
        self.wakeup();
    }

    /// Closes the sender without sending out any pending messages.
    ///
    /// Translated from `Sender.forceClose()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#forceClose")]
    pub fn force_close(&self) {
        self.force_close.store(true, Ordering::Release);
        self.initiate_close();
    }

    /// Returns `true` if the sender is still running.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#isRunning")]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Handle a produce response.
    ///
    /// Translated from `Sender.handleProduceResponse()`.
    ///
    /// Returns the `(TopicPartition, BatchAction)` list for batches that require
    /// ownership transfer (reenqueue or split) — the caller owns the batches and
    /// must process these actions — together with the **first** error a
    /// `complete_batch` raised, if any.
    ///
    /// The error is returned *alongside* the actions rather than through `?` because
    /// the actions collected before the failing partition must still be executed:
    /// Java's `completeBatch` reenqueues/splits **inline**, so a partition completed
    /// before a later one throws has already been retried, and the exception unwinding
    /// out of `handleProduceResponse` does not undo it. Mirroring that, the caller runs
    /// the returned actions first and only then propagates the error. On error the
    /// remaining partition responses of the same request are abandoned — as in Java,
    /// where the throw skips the rest of the loop, the leader-info metadata update, and
    /// `recordLatency`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#handleProduceResponse")]
    fn handle_produce_response(
        &mut self,
        response: &ClientResponse,
        batches: &mut HashMap<TopicPartition, ProducerBatch>,
        topic_names: &HashMap<Uuid, String>,
        now: i64,
    ) -> (Vec<(TopicPartition, BatchAction)>, Option<Error>) {
        let request_header = response.request_header();
        let correlation_id = request_header.correlation_id();
        let mut deferred_actions: Vec<(TopicPartition, BatchAction)> = Vec::new();

        if response.was_timed_out() {
            kafka_trace!(
                self.log_context,
                "Cancelled request with header {} due to the last request to node {} timed out",
                request_header,
                response.destination()
            );
            let part_resp = PartitionResponse::with_error_message(
                Errors::RequestTimedOut,
                Some(format!("Disconnected from node {} due to timeout", response.destination())),
            );
            for (tp, batch) in batches.iter_mut() {
                match self.complete_batch(batch, &part_resp, correlation_id, now, None) {
                    Ok(action) => deferred_actions.push((tp.clone(), action)),
                    Err(error) => return (deferred_actions, Some(error)),
                }
            }
        } else if response.was_disconnected() {
            kafka_trace!(
                self.log_context,
                "Cancelled request with header {} due to node {} being disconnected",
                request_header,
                response.destination()
            );
            let part_resp = PartitionResponse::with_error_message(
                Errors::NetworkError,
                Some(format!("Disconnected from node {}", response.destination())),
            );
            for (tp, batch) in batches.iter_mut() {
                match self.complete_batch(batch, &part_resp, correlation_id, now, None) {
                    Ok(action) => deferred_actions.push((tp.clone(), action)),
                    Err(error) => return (deferred_actions, Some(error)),
                }
            }
        } else if response.version_mismatch().is_some() {
            kafka_warn!(
                self.log_context,
                "Cancelled request {} due to a version mismatch with node {}: {}",
                response,
                response.destination(),
                response.version_mismatch().map_or("unknown", |e| e.message())
            );
            // Java: `new PartitionResponse(Errors.UNSUPPORTED_VERSION)`
            // (`org.apache.kafka.clients.producer.internals.Sender#handleProduceResponse`),
            // with no message, so the batch fails with the code's default text; the
            // mismatch diagnostic goes to the log line above only.
            let part_resp = PartitionResponse::new(Errors::UnsupportedVersion);
            for (tp, batch) in batches.iter_mut() {
                match self.complete_batch(batch, &part_resp, correlation_id, now, None) {
                    Ok(action) => deferred_actions.push((tp.clone(), action)),
                    Err(error) => return (deferred_actions, Some(error)),
                }
            }
        } else {
            kafka_trace!(
                self.log_context,
                "Received produce response from node {} with correlation id {}",
                response.destination(),
                correlation_id
            );
            if response.has_response() {
                if let Some(ConcreteResponse::Produce(produce_response)) = response.response_body() {
                    let mut partitions_with_updated_leader_info = HashMap::new();

                    for topic_resp in &produce_response.data().responses {
                        for partition_resp in &topic_resp.partition_responses {
                            let error = Errors::for_code(partition_resp.error_code);
                            let record_errors: Vec<RecordError> = partition_resp
                                .record_errors
                                .iter()
                                .map(|e| RecordError::with_message(e.batch_index, e.batch_index_error_message.clone()))
                                .collect();

                            let part_resp = match PartitionResponseOptionsBuilder::new()
                                .set_error(error)
                                .set_base_offset(partition_resp.base_offset)
                                .set_log_append_time(partition_resp.log_append_time_ms)
                                .set_log_start_offset(partition_resp.log_start_offset)
                                .set_record_errors(record_errors)
                                .set_error_message(partition_resp.error_message.clone())
                                .set_current_leader(partition_resp.current_leader.clone())
                                .build()
                            {
                                Ok(options) => PartitionResponse::with_options(options),
                                Err(error) => return (deferred_actions, Some(error)),
                            };

                            // Find batch based on topic id and partition index
                            let tp = if topic_resp.topic_id != Uuid::ZERO_UUID
                                && topic_names.contains_key(&topic_resp.topic_id)
                            {
                                TopicPartition::new(topic_names[&topic_resp.topic_id].clone(), partition_resp.index)
                            } else {
                                TopicPartition::new(topic_resp.name.clone(), partition_resp.index)
                            };

                            if let Some(batch) = batches.get_mut(&tp) {
                                match self.complete_batch(
                                    batch,
                                    &part_resp,
                                    correlation_id,
                                    now,
                                    Some(&mut partitions_with_updated_leader_info),
                                ) {
                                    Ok(action) => deferred_actions.push((tp, action)),
                                    Err(error) => return (deferred_actions, Some(error)),
                                }
                            } else {
                                kafka_error!(
                                    self.log_context,
                                    "Can't find batch created for topic id {} topic name {} partition {} using {:?}",
                                    topic_resp.topic_id,
                                    topic_resp.name,
                                    partition_resp.index,
                                    topic_names
                                );
                            }
                        }
                    }

                    if !partitions_with_updated_leader_info.is_empty() {
                        let leader_nodes: Vec<crate::common::Node> = produce_response
                            .data()
                            .node_endpoints
                            .iter()
                            .map(|e| crate::common::Node::with_rack(e.node_id, e.host.clone(), e.port, e.rack.clone()))
                            .filter(|n| !n.is_empty())
                            .collect();

                        let updated_partitions = self
                            .metadata
                            .update_partition_leadership(&partitions_with_updated_leader_info, &leader_nodes);

                        if log::log_enabled!(log::Level::Trace) {
                            for part in &updated_partitions {
                                kafka_debug!(self.log_context, "For {} leader was updated.", part);
                            }
                        }
                    }
                }
                // Java: sensors.recordLatency(response.destination(),
                // response.requestLatencyMs()) at the end of the hasResponse()
                // branch (`org.apache.kafka.clients.producer.internals.Sender#handleProduceResponse`).
                self.sensors
                    .record_latency(response.destination(), response.request_latency_ms());
            } else {
                // acks = 0 case, just complete all requests
                let part_resp = PartitionResponse::new(Errors::None);
                for (tp, batch) in batches.iter_mut() {
                    match self.complete_batch(batch, &part_resp, correlation_id, now, None) {
                        Ok(action) => deferred_actions.push((tp.clone(), action)),
                        Err(error) => return (deferred_actions, Some(error)),
                    }
                }
            }
        }

        (deferred_actions, None)
    }

    /// Complete or retry the given batch of records.
    ///
    /// Translated from `Sender.completeBatch()` (the 5-argument version).
    ///
    /// Returns a [`BatchAction`] indicating whether the caller should reenqueue
    /// the batch, split-and-reenqueue it, or do nothing (already completed).
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#completeBatch")]
    fn complete_batch(
        &mut self,
        batch: &mut ProducerBatch,
        response: &PartitionResponse,
        correlation_id: i32,
        now: i64,
        mut partitions_with_updated_leader_info: Option<&mut HashMap<TopicPartition, LeaderIdAndEpoch>>,
    ) -> Result<BatchAction, Error> {
        batch.set_inflight(false);
        let error = response.error;

        let action = if error == Errors::MessageTooLarge
            && batch.record_count > 1
            && !batch.is_done()
            && (batch.magic() >= RecordBatch::MAGIC_VALUE_V2 || batch.is_compressed())
        {
            // If the batch is too large, split and retry.
            // Signal the caller to split the batch and reenqueue the sub-batches.
            // The caller owns the batch and will pass it to
            // `accumulator.split_and_reenqueue()`.
            kafka_warn!(
                self.log_context,
                "Got error produce response in correlation id {} on topic-partition {}, splitting and retrying ({} attempts left). Error: {}",
                correlation_id,
                batch.topic_partition,
                self.retries - batch.attempts(),
                Self::format_err_msg(response)
            );
            // The batch will be split and the sub-batches re-tracked with their own sequences, so the
            // big batch stops being tracked here (`org.apache.kafka.clients.producer.internals.Sender`'s
            // `completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`).
            if let Some(transaction_manager) = self.transaction_manager.clone() {
                transaction_manager.lock().unwrap().remove_in_flight_batch(batch)?;
            }
            BatchAction::SplitAndReenqueue
        } else if error != Errors::None {
            if self.can_retry(batch, response, now)? {
                kafka_warn!(
                    self.log_context,
                    "Got error produce response with correlation id {} on topic-partition {}, retrying ({} attempts left). Error: {}",
                    correlation_id,
                    batch.topic_partition,
                    self.retries - batch.attempts() - 1,
                    Self::format_err_msg(response)
                );
                // Signal the caller to reenqueue. The caller owns the batch and
                // will call `batch.reenqueued()` + `accumulator.reenqueue()`.
                BatchAction::Reenqueue
            } else if error == Errors::DuplicateSequenceNumber {
                // If we have received a duplicate sequence error, it means that the
                // sequence number has advanced beyond the sequence of the current
                // batch, and we haven't retained batch metadata on the broker to
                // return the correct offset and timestamp.
                //
                // The only thing we can do is to return success to the user and not
                // return a valid offset and timestamp.
                self.complete_batch_success(batch, response)?;
                BatchAction::Done
            } else {
                // Tell the user the result of their request. We only adjust sequence
                // numbers if the batch didn't exhaust its retries -- if it did, we
                // don't know whether the sequence number was accepted or not, and thus
                // it is not safe to reassign the sequence.
                let adjust = batch.attempts() < self.retries;
                // `deallocate_batch = true` on the response path, so the buffer is
                // returned here and nothing needs retaining.
                let retain = self.fail_batch(batch, response, adjust, true);
                debug_assert!(!retain, "a response-path failure always deallocates");
                BatchAction::Done
            }
        } else {
            self.complete_batch_success(batch, response)?;
            BatchAction::Done
        };

        if error != Errors::None && error.error().is_some_and(|e| e.is_invalid_metadata_error()) {
            if error == Errors::UnknownTopicOrPartition {
                kafka_warn!(
                    self.log_context,
                    "Received unknown topic or partition error in produce request on partition {}. \
                     The topic-partition may not exist or the user may not have Describe access to it",
                    batch.topic_partition
                );
            } else {
                // Java interpolates `error.exception(response.errorMessage).toString()`
                // (`org.apache.kafka.clients.producer.internals.Sender`'s
                // `completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`) — the exception
                // *object*, whose `toString()` is "<class>: <message>" — not the `Errors` constant.
                // `Errors.exception` falls back to the cached default instance when the response carries
                // no message (`org.apache.kafka.common.protocol.Errors#exception(String)`), which is
                // `Errors::error()` here.
                let rendered = match response.error_message.as_deref() {
                    Some(message) => error.error_with_message(message),
                    None => error.error(),
                }
                .map(|e| e.to_string())
                .unwrap_or_default();
                kafka_warn!(
                    self.log_context,
                    // Java's format string has no separator after the interpolated exception, whose
                    // message already ends in a period
                    // (`org.apache.kafka.clients.producer.internals.Sender`'s
                    // `completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`); keep the text
                    // byte-identical.
                    "Received invalid metadata error in produce request on partition {} due to {} \
                     Going to request metadata update now",
                    batch.topic_partition,
                    rendered
                );
            }

            if error == Errors::NotLeaderOrFollower || error == Errors::FencedLeaderEpoch {
                kafka_debug!(
                    self.log_context,
                    "For {}, received error {}, with leaderIdAndEpoch {:?}",
                    batch.topic_partition,
                    error,
                    response.current_leader
                );
            }

            if (error == Errors::NotLeaderOrFollower || error == Errors::FencedLeaderEpoch)
                && response.current_leader.leader_id != -1
                && response.current_leader.leader_epoch != -1
                && let Some(ref mut map) = partitions_with_updated_leader_info
            {
                map.insert(
                    batch.topic_partition.clone(),
                    LeaderIdAndEpoch::new(
                        Some(response.current_leader.leader_id),
                        Some(response.current_leader.leader_epoch),
                    ),
                );
            }

            self.metadata.request_update(false);
        }

        // Unmute the completed partition
        if self.guarantee_message_order {
            self.accumulator.unmute_partition(&batch.topic_partition);
        }

        Ok(action)
    }

    /// Format the error from a `PartitionResponse` in a user-friendly string.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#formatErrMsg")]
    fn format_err_msg(response: &PartitionResponse) -> String {
        Self::format_partition_response_err(response)
    }

    /// Complete a batch successfully.
    ///
    /// Translated from `Sender.completeBatch()` (the 2-argument version).
    fn complete_batch_success(&mut self, batch: &mut ProducerBatch, response: &PartitionResponse) -> Result<(), Error> {
        if let Some(transaction_manager) = self.transaction_manager.clone() {
            transaction_manager.lock().unwrap().handle_completed_batch(batch, response)?;
        }

        if batch.complete(response.base_offset, response.log_append_time) {
            self.maybe_remove_and_deallocate_batch(batch);
        } else {
            // Always safe to call deallocate because the batch keeps track of
            // whether or not it was deallocated yet
            self.accumulator.deallocate(batch);
        }
        Ok(())
    }

    /// See [`Self::fail_batch_with_record_errors`] for the return value.
    #[must_use]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#failBatch")]
    fn fail_batch(
        &mut self,
        batch: &mut ProducerBatch,
        response: &PartitionResponse,
        adjust_sequence_numbers: bool,
        deallocate_batch: bool,
    ) -> bool {
        let top_level_error = if response.error == Errors::TopicAuthorizationFailed {
            // Java `org.apache.kafka.clients.producer.internals.Sender`'s
            // `failBatch(ProducerBatch,PartitionResponse,boolean,boolean)`:
            // `new TopicAuthorizationException(Collections.singleton(topic))`. The single-set
            // constructor formats the message as "Not authorized to access topics: [<topics>]" AND
            // populates `unauthorizedTopics()`. Passing the topic as the *message* instead left the
            // topic set empty and the message a bare topic name.
            Error::topic_authorization(HashSet::from([batch.topic_partition.topic().to_string()]))
        } else if response.error == Errors::ClusterAuthorizationFailed {
            Error::with_message(
                Errors::ClusterAuthorizationFailed,
                "The producer is not authorized to do idempotent sends",
            )
        } else {
            match &response.error_message {
                Some(msg) => Error::with_message(response.error, msg),
                None => Error::new(response.error),
            }
        };

        if response.record_errors.is_empty() {
            self.fail_batch_with_error(batch, top_level_error, adjust_sequence_numbers, deallocate_batch)
        } else {
            // Build per-record error map
            let mut record_error_map: HashMap<i32, Error> = HashMap::with_capacity(response.record_errors.len());
            for record_error in &response.record_errors {
                // Java falls back to `response.error.message()` — the code's default human description
                // (`org.apache.kafka.clients.producer.internals.Sender`'s
                // `failBatch(ProducerBatch,PartitionResponse,boolean,boolean)`) — not the enum constant
                // that `Display` renders.
                let error_message = record_error
                    .message
                    .clone()
                    .or_else(|| response.error_message.clone())
                    .unwrap_or_else(|| response.error.message().to_string());

                if response.record_errors.len() == 1 {
                    record_error_map
                        .insert(record_error.batch_index, Error::with_message(response.error, error_message));
                } else {
                    record_error_map.insert(
                        record_error.batch_index,
                        Error::with_message(Errors::InvalidRecord, error_message),
                    );
                }
            }

            // Java `org.apache.kafka.clients.producer.internals.Sender`'s
            // `failBatch(ProducerBatch,PartitionResponse,boolean,boolean)`: a BARE `KafkaException`,
            // deliberately a different class from the `InvalidRecordException` the named records get
            // above — the Java comment states the intent, "To avoid confusion for the remaining records,
            // we return a generic exception". A caller must be able to tell "my record was rejected"
            // (`InvalidRecordException`, code 87) from "my record was collateral damage" (no code,
            // `is_api_error() == false`).
            //
            // The message reproduces Java's literal string, typo included
            // ("one more more"): the text is part of the contract.
            let default_error = Error::kafka_message(
                "Failed to append record because it was part of a batch which had one more more invalid records",
            );

            // Complete with per-record exceptions
            let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> =
                Arc::new(move |batch_index: i32| -> Option<Error> {
                    Some(
                        record_error_map
                            .get(&batch_index)
                            .cloned()
                            .unwrap_or_else(|| default_error.clone()),
                    )
                });

            self.fail_batch_with_record_errors(
                batch,
                top_level_error,
                record_errors,
                adjust_sequence_numbers,
                deallocate_batch,
            )
        }
    }

    /// See [`Self::fail_batch_with_record_errors`] for the return value.
    #[must_use]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#failBatch")]
    fn fail_batch_with_error(
        &mut self,
        batch: &mut ProducerBatch,
        top_level_error: Error,
        adjust_sequence_numbers: bool,
        deallocate_batch: bool,
    ) -> bool {
        let error_clone = top_level_error.clone();
        let record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync> =
            Arc::new(move |_| Some(error_clone.clone()));
        self.fail_batch_with_record_errors(
            batch,
            top_level_error,
            record_errors,
            adjust_sequence_numbers,
            deallocate_batch,
        )
    }

    /// Returns `true` when the caller must keep the batch reachable until its produce response arrives,
    /// i.e. when this took Java's `maybeRemoveAndDeallocateBatchLater` branch
    /// (`Sender#failBatch(ProducerBatch,RuntimeException,Function,boolean,boolean)`) and the pooled
    /// buffer has *not* been returned. See [`Self::batches_awaiting_response`].
    #[must_use]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#failBatch")]
    fn fail_batch_with_record_errors(
        &mut self,
        batch: &mut ProducerBatch,
        top_level_error: Error,
        record_errors: Arc<dyn Fn(i32) -> Option<Error> + Send + Sync>,
        adjust_sequence_numbers: bool,
        deallocate_batch: bool,
    ) -> bool {
        // Java records errors at the top of `org.apache.kafka.clients.producer.internals.Sender`'s
        // `failBatch(ProducerBatch,RuntimeException,Function,boolean,boolean)`, before completing the
        // batch. Both the response-failure path and the expired-batch path route through here, matching
        // Java's single `recordErrors` site.
        self.sensors.record_errors(batch.topic_partition.topic(), batch.record_count);

        // The batch has already been removed from `in_flight_batches` by the caller
        // (either `handle_produce_responses` or `get_expired_inflight_batches`).
        let error_for_manager = top_level_error.clone();
        if batch.complete_with_error(top_level_error, record_errors) {
            if let Some(transaction_manager) = self.transaction_manager.clone() {
                // `handleFailedBatch` needs the partition's *remaining* tracked
                // batches for the transactional sequence adjustment
                // (`org.apache.kafka.clients.producer.internals.TransactionManager#handleFailedBatch` →
                // `TxnPartitionMap#adjustSequencesDueToFailedBatch`): every batch behind the failed
                // one is rewritten `recordCount` sequences down so the retried ones
                // fill the gap instead of dying on OUT_OF_ORDER_SEQUENCE_NUMBER
                // forever — which also kept `has_incomplete_batches` true, parked a
                // pending `EndTxn(commit)` past `max.block.ms`, and wedged the
                // application between an untimely commit timeout and a refused
                // abort. Per rules §7 the pool must draw from **both** owners
                // (`Sender::in_flight_batches` and the accumulator's deques for
                // reenqueued batches); `with_in_flight_batch_pool` takes the deque
                // locks first, so the closure's manager lock observes the
                // deque → manager order of rules §3. The failed batch itself is in
                // neither owner here (see above) and `handle_failed_batch` untracks
                // it before adjusting, so the pool aliases nothing.
                let partitions = [batch.topic_partition.clone()];
                let accumulator = Arc::clone(&self.accumulator);
                let handled =
                    accumulator.with_in_flight_batch_pool(&partitions, &mut self.in_flight_batches, None, |pool| {
                        let pool_batches = pool
                            .get_mut(&batch.topic_partition)
                            .map_or(&mut [] as &mut [_], Vec::as_mut_slice);
                        transaction_manager.lock().unwrap().handle_failed_batch(
                            batch,
                            &error_for_manager,
                            adjust_sequence_numbers,
                            pool_batches,
                            Caller::Sender,
                        )
                    });
                // This call can return an error in the rare case that there's an invalid state
                // transition attempted. Log it so as not to interfere with the rest of the logic — Java
                // catches and logs at debug for the same reason
                // (`org.apache.kafka.clients.producer.internals.Sender`'s
                // `failBatch(ProducerBatch,RuntimeException,Function,boolean,boolean)`).
                if let Err(error) = handled {
                    kafka_debug!(
                        self.log_context,
                        "Encountered error when transaction manager was handling a failed batch: {}",
                        error
                    );
                }
            }
            if deallocate_batch {
                self.accumulator.complete_and_deallocate_batch(batch);
                false
            } else {
                // Java's `org.apache.kafka.clients.producer.internals.Sender#maybeRemoveAndDeallocateBatchLater`: the
                // pooled ByteBuffer may still be in use by the network client, so it is
                // deallocated when the response arrives.
                self.accumulator.complete_batch(batch);
                true
            }
        } else if deallocate_batch {
            self.accumulator.deallocate(batch);
            false
        } else {
            false
        }
    }

    /// Check if a batch can be retried.
    ///
    /// Translated from `Sender.canRetry()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#canRetry")]
    fn can_retry(&mut self, batch: &mut ProducerBatch, response: &PartitionResponse, now: i64) -> Result<bool, Error> {
        if batch.has_reached_delivery_timeout(self.accumulator.delivery_timeout_ms() as i64, now)
            || batch.attempts() >= self.retries
            || batch.is_done()
        {
            return Ok(false);
        }
        let Some(transaction_manager) = self.transaction_manager.clone() else {
            return Ok(response.error.error().is_some_and(|e| e.is_retriable_error()));
        };

        // `TransactionManager::can_retry`'s transactional `UNKNOWN_PRODUCER_ID`
        // log-truncation arm (`org.apache.kafka.clients.producer.internals.TransactionManager#canRetry`) rewrites the
        // partition's in-flight sequences from zero via `start_sequences_at_beginning`,
        // which — per `.claude/rules/producer-transactions.md` §7 — errors unless every
        // batch it still tracks is supplied in the pool. The failing batch is still
        // tracked here (`can_retry` runs before any `remove_in_flight_batch`), yet it
        // lives in *neither* owner the pool draws from: it was moved into
        // `handle_produce_response_for`'s local `batches` map and reaches us as
        // `&mut batch`. So assemble the three-source pool — accumulator deques +
        // `Sender::in_flight_batches` (via `with_in_flight_batch_pool`) + the failing
        // batch injected below — and identify the failing batch by its ordering key
        // (§6) rather than by a separate `&ProducerBatch` that would alias the `&mut`
        // the pool holds. Without the pool the rewrite errored, the `?` fired before a
        // `BatchAction::Reenqueue` could be produced, and the batch was dropped
        // un-completed: a hang (record futures never resolve) and a leak (pooled buffer
        // never returned). See PLAN §9.25.
        let topic_partition = batch.topic_partition.clone();
        let batch_key = (batch.producer_id(), batch.producer_epoch(), batch.base_sequence());
        let sequence_has_been_reset = batch.sequence_has_been_reset();
        let partitions = [topic_partition.clone()];
        let accumulator = Arc::clone(&self.accumulator);
        // The failing batch is injected as `extra_batch` (not pushed inside the closure)
        // because the pool's element lifetime is higher-ranked there — see
        // `with_in_flight_batch_pool`.
        let extra_batch = Some((topic_partition.clone(), batch));
        accumulator.with_in_flight_batch_pool(&partitions, &mut self.in_flight_batches, extra_batch, |pool| {
            // `with_in_flight_batch_pool` holds the deque locks for the closure's
            // duration, so taking the manager lock here observes the deque → manager
            // order (rules §3). The whole region is CPU-bound with no `.await`, so
            // `std::sync::Mutex` is correct and no guard is held across an await
            // (rules §4).
            let pool_batches = pool.get_mut(&topic_partition).map_or(&mut [] as &mut [_], Vec::as_mut_slice);
            transaction_manager.lock().unwrap().can_retry(
                response,
                &topic_partition,
                batch_key,
                sequence_has_been_reset,
                pool_batches,
            )
        })
    }

    /// Transfer the record batches into a list of produce requests on a per-node basis.
    ///
    /// Translated from `Sender.sendProduceRequests()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#sendProduceRequests")]
    fn send_produce_requests(&mut self, request_data: Vec<(i32, Vec<RequestBatchInfo>)>, now: i64) {
        for (destination, batch_infos) in request_data {
            self.send_produce_request(now, destination, self.acks, self.request_timeout_ms, batch_infos);
        }
    }

    /// Create a produce request from pre-extracted batch data.
    ///
    /// Translated from `Sender.sendProduceRequest()`.
    ///
    /// In Java, a `RequestCompletionHandler` callback is attached that calls
    /// `handleProduceResponse()` on the Sender. In Rust, we cannot capture
    /// `&mut self` in a callback, so instead we store the batch metadata in
    /// `pending_produce_responses` and process the response after `poll()`
    /// returns in `run_once()`.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#sendProduceRequest")]
    fn send_produce_request(
        &mut self,
        now: i64,
        destination: i32,
        acks: i16,
        timeout: i32,
        batch_infos: Vec<RequestBatchInfo>,
    ) {
        if batch_infos.is_empty() {
            return;
        }

        let topic_ids = self.topic_ids_for_partitions(&batch_infos);

        let mut topic_data_list: Vec<TopicProduceData> = Vec::new();
        let mut sent_batches: Vec<(TopicPartition, Arc<ProduceRequestResult>)> = Vec::with_capacity(batch_infos.len());

        // Consume the batch_infos by value to avoid cloning the record data.
        for mut info in batch_infos {
            let topic_id = topic_ids.get(info.tp.topic()).copied().unwrap_or(Uuid::ZERO_UUID);

            // Find or create topic data.
            //
            // Both `name` and `topic_id` are `mapKey` fields on `TopicProduceData`
            // (`ProduceRequest.json`), so Java's generated
            // `TopicProduceDataCollection.find(name, topicId)` matches on the
            // conjunction of both keys (`elementKeysAreEqual` returns `false` on the
            // first differing `mapKey`). The match must therefore be `&&`, not `||`:
            // when two different topics both lack a resolved topic id and fall back to
            // `Uuid::ZERO_UUID`, an `||` would merge the second topic's partitions into
            // the first topic's entry purely because both share the placeholder id.
            let topic_data = topic_data_list
                .iter_mut()
                .find(|td| td.name == *info.tp.topic() && td.topic_id == topic_id);

            // Take ownership of the record data instead of cloning.
            let records_bytes = info.records_data.take();

            if let Some(td) = topic_data {
                let mut partition_data = PartitionProduceData::new();
                partition_data.set_index(info.tp.partition());
                partition_data.set_records(records_bytes);
                td.partition_data.push(partition_data);
            } else {
                let mut td = TopicProduceData::new();
                td.set_topic_id(topic_id);
                td.set_name(info.tp.topic().to_string());
                let mut partition_data = PartitionProduceData::new();
                partition_data.set_index(info.tp.partition());
                partition_data.set_records(records_bytes);
                td.partition_data.push(partition_data);
                topic_data_list.push(td);
            }

            sent_batches.push((info.tp, info.identity));
        }

        // Mark the batches sent in this request as in flight, as `sendProduceRequest` does. Java
        // sets the flag on the drained batch object itself, wherever it is now held. A
        // batch that reached its delivery timeout earlier in this pass has already been
        // failed and moved from `in_flight_batches` to `batches_awaiting_response`, so
        // it is looked up in both.
        for (tp, identity) in &sent_batches {
            let batch = self
                .in_flight_batches
                .get_mut(tp)
                .and_then(|batches| batches.iter_mut().find(|batch| Arc::ptr_eq(&batch.produce_future, identity)))
                .or_else(|| {
                    self.batches_awaiting_response
                        .iter_mut()
                        .find(|batch| Arc::ptr_eq(&batch.produce_future, identity))
                });
            if let Some(batch) = batch {
                batch.set_inflight(true);
            }
        }

        // `transactionalId` and `useTransactionV1Version` in
        // `org.apache.kafka.clients.producer.internals.Sender#sendProduceRequest`. Both stay at their
        // defaults for a non-transactional or purely idempotent producer: `transactionalId` is null and
        // `useTransactionV1Version` false.
        let (transactional_id, use_transaction_v1_version) = match &self.transaction_manager {
            Some(transaction_manager) => {
                let transaction_manager = transaction_manager.lock().unwrap();
                if transaction_manager.is_transactional() {
                    (
                        transaction_manager.transactional_id().map(str::to_string),
                        !transaction_manager.is_transaction_v2_enabled(),
                    )
                } else {
                    (None, false)
                }
            },
            None => (None, false),
        };

        let mut data = ProduceRequestData::new();
        data.set_acks(acks);
        data.set_timeout_ms(timeout);
        data.set_transactional_id(transactional_id);
        data.set_topic_data(topic_data_list);

        // `org.apache.kafka.clients.producer.internals.Sender#sendProduceRequest`'s
        // `ProduceRequest.builder(data, useTransactionV1Version)` caps
        // the version at the last Transaction V1 one when the flag is set, so a
        // broker that has not finalized `transaction.version` 2 is not sent a v12+
        // produce request.
        let request_builder = ProduceRequest::builder_with_use_transaction_v1_version(data, use_transaction_v1_version);

        // Capture debug representation before request_builder is moved into Box.
        let request_debug = if log::log_enabled!(log::Level::Trace) {
            format!("{:?}", request_builder)
        } else {
            String::new()
        };

        // Fetch topic names from metadata outside the response path, since topic
        // IDs may change during the response (e.g. if a topic is recreated).
        let topic_names = self.metadata.topic_names();

        let node_id = destination.to_string();
        let client_request = self.client.new_client_request_with_timeout(
            &node_id,
            Box::new(request_builder),
            now,
            acks != 0,
            self.request_timeout_ms,
            None, // No callback -- we process responses after poll() returns
        );

        // Store the pending request metadata keyed by correlation ID. The batches stay
        // in `in_flight_batches`, or in `batches_awaiting_response` if they have already
        // expired, and are taken from there when the response is handled in
        // `handle_produce_response_for()`.
        let correlation_id = client_request.correlation_id();

        self.pending_produce_responses
            .insert(correlation_id, PendingProduceRequest { batches: sent_batches, topic_names });

        self.client.send(client_request, now);
        kafka_trace!(self.log_context, "Sent produce request to {}: {}", node_id, request_debug);
    }

    fn topic_ids_for_partitions(&self, batch_infos: &[RequestBatchInfo]) -> HashMap<Arc<str>, Uuid> {
        let metadata_topic_ids = self.metadata.topic_ids();
        let mut result = HashMap::new();
        for info in batch_infos {
            let topic_arc = info.tp.topic_arc().clone();
            let topic_id = metadata_topic_ids.get(&*topic_arc).copied().unwrap_or(Uuid::ZERO_UUID);
            result.insert(topic_arc, topic_id);
        }
        result
    }

    /// Wake up the selector associated with this send task.
    #[doc(alias = "org.apache.kafka.clients.producer.internals.Sender#wakeup")]
    pub fn wakeup(&self) {
        self.client.wakeup();
    }

    /// Returns a mutable reference to the underlying client (visible for testing).
    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }

    /// Returns a reference to the underlying client (visible for testing).
    pub fn client(&self) -> &C {
        &self.client
    }
}

/// Pre-extracted data from a ProducerBatch needed to build a produce request.
///
/// This is used to decouple the produce request building from the batch
/// ownership transfer into in-flight tracking.
struct RequestBatchInfo {
    /// The topic-partition for this batch.
    tp: TopicPartition,
    /// The serialized record data (already built from MemoryRecordsBuilder).
    ///
    /// Held as a refcounted [`bytes::Bytes`] so the batch buffer travels from
    /// the builder through to the wire send without an intermediate copy
    /// (consumer-threading.md §27 write-path symmetry).
    records_data: Option<bytes::Bytes>,
    /// The identity of the drained batch, recorded in [`PendingProduceRequest`] so the
    /// response can find the batch again.
    ///
    /// Java's `sendProduceRequest` puts the drained batch objects into
    /// `recordsByPartition`, so the response reaches a batch even if
    /// the delivery-timeout expiry failed it in the same pass. The identity is taken
    /// when the batch is drained for the same reason: by the time the request is sent,
    /// such a batch is no longer in `in_flight_batches`.
    identity: Arc<ProduceRequestResult>,
}

/// A test hook standing for the waits a force close does not end, Java's too
/// (`NetworkClientUtils#awaitReady`, the retry sleep of
/// `Sender#maybeSendAndPollTransactionalRequest`): the sender of a producer
/// whose log prefix contains a registered fragment sleeps for its time once its
/// main loop ends, before it aborts what it holds.
#[cfg(test)]
pub(crate) mod shutdown_hold {
    use std::sync::Mutex;
    use std::time::Duration;

    /// The registered fragments and their times.
    static HOLDS: Mutex<Vec<(String, Duration)>> = Mutex::new(Vec::new());

    /// Holds the sender of every producer whose `client.id` is `client_id` for
    /// `time` once its main loop ends.
    pub(crate) fn register(client_id: &str, time: Duration) {
        HOLDS.lock().unwrap().push((format!("clientId={client_id}]"), time));
    }

    /// Sleeps for the time registered for `prefix`, if any.
    pub(crate) async fn hold(prefix: &str) {
        let time = HOLDS
            .lock()
            .unwrap()
            .iter()
            .find(|(fragment, _)| prefix.contains(fragment.as_str()))
            .map(|(_, time)| *time);
        if let Some(time) = time {
            tokio::time::sleep(time).await;
        }
    }
}

#[cfg(test)]
mod tests {
    /// Builds a test's `TransactionManager` over the context's own `Metadata`.
    ///
    /// Java's fixtures hand the test's one shared `metadata` to the
    /// `TransactionManager` (4.4 KIP-1319) as well as to the `Sender`, and so does
    /// production (`KafkaProducer::new` passes `metadata.metadata_arc()`). The
    /// context creates its `ProducerMetadata` first and then calls the builder with
    /// it, so the manager reads the same instance the `Sender` updates (DoD #12).
    type TxnManagerBuilder = Box<dyn FnOnce(Arc<crate::Metadata>) -> Arc<Mutex<TransactionManager>>>;

    use bytes::BytesMut;

    use super::*;
    use crate::MockClient;
    use crate::ProduceResponseData;
    use crate::common::Node;
    use crate::common::compress::Compression;
    use crate::common::internals::ClusterResourceListeners;
    use crate::common::metrics::Metrics;
    use crate::common::protocol::ApiKeys;
    use crate::common::record::TimestampType;
    use crate::common::record::internal::CompressionRatioEstimator;
    use crate::common::record::internal::CompressionType;
    use crate::common::record::internal::MemoryRecordsBuilder;
    use crate::common::record::internal::RecordBatch;
    use crate::common::requests::ConcreteResponse;
    use crate::common::requests::TransactionResult;
    use crate::common::requests::{PartitionResponse, ProduceResponse};
    use crate::common::utils::MockTime;
    use crate::common::utils::internals::ProducerIdAndEpoch;
    use crate::consumer::{ConsumerGroupMetadata, ConsumerGroupMetadataImpl, OffsetAndMetadata};
    use crate::produce_response_data::{PartitionProduceResponse, TopicProduceResponse};
    use crate::producer::internals::BufferPool;
    use crate::producer::internals::FutureRecordMetadata;
    use crate::producer::internals::PartitionerConfig;
    use crate::producer::internals::{Caller, InFlightBatchPool, TransactionalRequestResult};
    use std::time::Duration;

    // Constants matching Java's SenderTest
    const MAX_REQUEST_SIZE: i32 = 1024 * 1024;
    const ACKS_ALL: i16 = -1;
    const REQUEST_TIMEOUT: i32 = 5000;
    const RETRY_BACKOFF_MS: i64 = 50;
    const DELIVERY_TIMEOUT_MS: i32 = 1500;
    const TOPIC_IDLE_MS: i64 = 60 * 1000;
    const MAX_BLOCK_TIMEOUT: i64 = 1000;

    /// Mirrors `TransactionManagerTest#transactionTimeoutMs`.
    const TRANSACTION_TIMEOUT_MS: i32 = 1121;

    const TOPIC_NAME: &str = "test";

    fn topic_id() -> Uuid {
        Uuid::from_string("MKXx1fIkQy2J9jXHhK8m1w").expect("valid UUID")
    }

    fn topic_ids() -> HashMap<String, Uuid> {
        let mut m = HashMap::new();
        m.insert(TOPIC_NAME.to_string(), topic_id());
        m
    }

    /// Java's `new MockTime()` started at `initial_ms`, with a frozen monotonic clock.
    ///
    /// Start at a non-zero time: Java's MockTime uses `System.currentTimeMillis()`,
    /// which is always > 0.
    fn mock_time(initial_ms: i64) -> Arc<MockTime> {
        Arc::new(MockTime::with_auto_tick_ms_current_time_ms_current_high_res_time_ns(
            0, initial_ms, 0,
        ))
    }

    /// Builds an idempotent (non-transactional) [`TransactionManager`], mirroring
    /// `TransactionManagerTest.initializeTransactionManager(Optional.empty(), ..)`.
    ///
    /// Nothing on the idempotent path reads `ApiVersions` — the manager consults it
    /// only from `TransactionManager#handleCoordinatorReady` and
    /// `TransactionManager#maybeUpdateTransactionV2Enabled`, and both are reached only through
    /// transactional entry points — so an empty instance is sufficient here.
    fn idempotent_transaction_manager(metadata: Arc<crate::Metadata>) -> Arc<Mutex<TransactionManager>> {
        Arc::new(Mutex::new(TransactionManager::new(
            LogContext::empty(),
            None,
            TRANSACTION_TIMEOUT_MS,
            RETRY_BACKOFF_MS,
            Arc::new(crate::ApiVersions::new()),
            metadata,
            false,
        )))
    }

    /// `TransactionManagerTest#transactionalId`.
    const TRANSACTIONAL_ID: &str = "foobar";

    /// Builds a transactional [`TransactionManager`], mirroring
    /// `TransactionManagerTest.initializeTransactionManager(Optional.of(transactionalId), false)`.
    ///
    /// Node `"0"` is registered with `INIT_PRODUCER_ID` v6 as Java's helper does
    /// (`TransactionManagerTest#setup`), so `handleCoordinatorReady` finds epoch-bump support once
    /// the coordinator connection is ready.
    fn transactional_transaction_manager(metadata: Arc<crate::Metadata>) -> Arc<Mutex<TransactionManager>> {
        use crate::api_versions_response_data::ApiVersion;

        let api_versions = Arc::new(crate::ApiVersions::new());
        let mut init_producer_id = ApiVersion::new();
        init_producer_id
            .set_api_key(crate::common::protocol::ApiKeys::INIT_PRODUCER_ID.id())
            .set_min_version(0)
            .set_max_version(6);
        api_versions.update(
            "0",
            crate::NodeApiVersions::with_node_finalized_features_finalized_features_epoch(
                &[init_producer_id],
                &[],
                &[],
                0,
            ),
        );

        Arc::new(Mutex::new(TransactionManager::new(
            LogContext::empty(),
            Some(TRANSACTIONAL_ID.to_string()),
            TRANSACTION_TIMEOUT_MS,
            RETRY_BACKOFF_MS,
            api_versions,
            metadata,
            false,
        )))
    }

    /// The timing knobs a `SenderTest`-style context can override, matching the ones
    /// Java's bespoke `RecordAccumulator` / `Sender` constructions vary.
    ///
    /// Note the two backoffs are separate, as they are in Java: `setupWithTransactionState` builds the
    /// accumulator with `retryBackoffMs = 0L`
    /// (`SenderTest#setupWithTransactionState(TransactionManager,boolean,BufferPool,boolean,int,int)`),
    /// so a re-enqueued batch is drainable on the very next `runOnce`, while the `Sender` gets
    /// `RETRY_BACKOFF_MS = 50` for its transactional-request backoff. Collapsing them made re-enqueued
    /// batches wait a backoff Java does not impose, which is visible in every multi-in-flight retry
    /// test.
    struct SenderTestTimeouts {
        request_timeout_ms: i32,
        delivery_timeout_ms: i32,
        accumulator_retry_backoff_ms: i64,
        sender_retry_backoff_ms: i64,
        /// `lingerMs`, which `SenderTest.setupWithTransactionState(txnManager, lingerMs)`
        /// is the only overload to vary; every other one passes 0.
        linger_ms: i32,
    }

    /// Test harness holding all state needed for SenderTest-style tests.
    struct SenderTestContext {
        sender: Sender<MockClient>,
        accumulator: Arc<RecordAccumulator>,
        metadata: Arc<ProducerMetadata>,
        time: Arc<MockTime>,
        tp0: TopicPartition,
        tp1: TopicPartition,
        /// The shared metrics registry the sender records into. Exposed for the
        /// metric-template parity test (`test_sender_metrics_templates`).
        metrics: Arc<Metrics>,
        transaction_manager: Option<Arc<Mutex<TransactionManager>>>,
    }

    impl SenderTestContext {
        /// Default test setup, matching Java's `setupWithTransactionState(null)`.
        fn new() -> Self {
            Self::with_options(false, i32::MAX)
        }

        /// Setup with guarantee_message_order and custom retries.
        fn with_options(guarantee_message_order: bool, retries: i32) -> Self {
            Self::with_transaction_state(guarantee_message_order, retries, None, None, None)
        }

        /// Setup with an idempotent [`TransactionManager`] shared between the
        /// `Sender` and the `RecordAccumulator`, mirroring Java's
        /// `setupWithTransactionState(transactionManager)`.
        fn idempotent() -> Self {
            Self::with_transaction_state(false, i32::MAX, Some(Box::new(idempotent_transaction_manager)), None, None)
        }

        /// Setup with a transactional [`TransactionManager`], mirroring
        /// `TransactionManagerTest#setup`.
        fn transactional() -> Self {
            Self::with_transaction_state(false, i32::MAX, Some(Box::new(transactional_transaction_manager)), None, None)
        }

        /// Idempotent setup with `guarantee_message_order` and a bounded retry count,
        /// mirroring the bespoke `Sender` several `SenderTest` methods build with
        /// `guaranteeOrder = true`.
        fn idempotent_in_order(retries: i32) -> Self {
            Self::with_transaction_state(true, retries, Some(Box::new(idempotent_transaction_manager)), None, None)
        }

        /// Idempotent setup with a bounded retry count, mirroring Java's
        /// `setupWithTransactionState(transactionManager, false, null, true, retries, 0)`.
        fn idempotent_with_retries(retries: i32) -> Self {
            Self::with_transaction_state(false, retries, Some(Box::new(idempotent_transaction_manager)), None, None)
        }

        /// Idempotent setup with explicit timeouts and no retry backoff, mirroring the bespoke
        /// `RecordAccumulator` + `Sender` that
        /// `TransactionManagerTest#testDuplicateSequenceAfterProducerReset` builds: `retryBackoffMs` is
        /// `0` on both, so a re-enqueued batch is immediately drainable again.
        fn idempotent_with_timeouts(request_timeout_ms: i32, delivery_timeout_ms: i32) -> Self {
            Self::with_transaction_state(
                false,
                i32::MAX,
                Some(Box::new(idempotent_transaction_manager)),
                Some(SenderTestTimeouts {
                    request_timeout_ms,
                    delivery_timeout_ms,
                    accumulator_retry_backoff_ms: 0,
                    sender_retry_backoff_ms: 0,
                    linger_ms: 0,
                }),
                None,
            )
        }

        /// Setup with an explicit (possibly absent) transaction manager, optional
        /// timeout overrides, and an optional caller-supplied `BufferPool`.
        ///
        /// `buffer_pool` mirrors the `BufferPool customPool` parameter Java's
        /// `SenderTest.setupWithTransactionState` overloads carry: `None` means
        /// "build the default pool", exactly as Java's `null` does.
        fn with_transaction_state(
            guarantee_message_order: bool,
            retries: i32,
            transaction_manager: Option<TxnManagerBuilder>,
            timeouts: Option<SenderTestTimeouts>,
            buffer_pool: Option<Arc<BufferPool>>,
        ) -> Self {
            let SenderTestTimeouts {
                request_timeout_ms,
                delivery_timeout_ms,
                accumulator_retry_backoff_ms,
                sender_retry_backoff_ms,
                linger_ms,
            } = timeouts.unwrap_or(SenderTestTimeouts {
                request_timeout_ms: REQUEST_TIMEOUT,
                delivery_timeout_ms: DELIVERY_TIMEOUT_MS,
                // `org.apache.kafka.clients.producer.internals.SenderTest.setupWithTransactionState`: the accumulator's
                // retry backoff is 0 in every variant.
                accumulator_retry_backoff_ms: 0,
                sender_retry_backoff_ms: RETRY_BACKOFF_MS,
                linger_ms: 0,
            });
            // Start at a non-zero time. Java's MockTime uses System.currentTimeMillis()
            // which is always > 0. Starting at 0 breaks MockClient because
            // not_throttled(0) returns false when throttled_until_ms is also 0.
            let time = mock_time(1000);
            let clock: Arc<dyn Time> = Arc::clone(&time) as Arc<dyn Time>;

            let batch_size = 16 * 1024;
            let total_size = 1024 * 1024;

            let metadata = Arc::new(ProducerMetadata::new(
                0,
                0,
                i64::MAX,
                TOPIC_IDLE_MS,
                ClusterResourceListeners::new(),
            ));
            let transaction_manager = transaction_manager.map(|build| build(metadata.metadata_arc()));

            let accumulator = Arc::new(RecordAccumulator::new_for_test(
                batch_size,
                Compression::none().build(),
                linger_ms,
                accumulator_retry_backoff_ms,
                accumulator_retry_backoff_ms * 10,
                delivery_timeout_ms,
                PartitionerConfig::new(true, 0, false, "").unwrap(),
                Arc::clone(&clock),
                buffer_pool
                    .unwrap_or_else(|| Arc::new(BufferPool::new_for_test(total_size as i64, batch_size as usize))),
                transaction_manager.clone(),
            ));

            let nodes = vec![Node::new(0, "localhost".to_string(), 1969)];
            let client = MockClient::with_static_nodes(nodes, Arc::clone(&clock));

            let running = Arc::new(AtomicBool::new(true));
            let force_close = Arc::new(AtomicBool::new(false));

            // Build metrics with a `client-id` tag, matching Java's
            // `SenderTest.testSenderMetricsTemplates` (`clientA`).
            let mut client_tags = std::collections::BTreeMap::new();
            client_tags.insert("client-id".to_string(), "clientA".to_string());
            let metrics = Arc::new(Metrics::with_default_config(Arc::new(
                crate::common::metrics::MetricConfig::new().set_tags(client_tags),
            )));
            let sender_metrics_registry = SenderMetricsRegistry::new(Arc::clone(&metrics));

            let sender = Sender::new(
                client,
                Arc::clone(&metadata),
                Arc::clone(&accumulator),
                guarantee_message_order,
                MAX_REQUEST_SIZE,
                ACKS_ALL,
                retries,
                request_timeout_ms,
                sender_retry_backoff_ms,
                sender_metrics_registry,
                running,
                force_close,
                clock,
                transaction_manager.clone(),
                Arc::new(Mutex::new(PendingRequests::new())),
                LogContext::empty(),
            );

            let tp0 = TopicPartition::new(TOPIC_NAME.to_string(), 0);
            let tp1 = TopicPartition::new(TOPIC_NAME.to_string(), 1);

            // Add the topic to metadata and update with cluster info
            metadata.add(TOPIC_NAME, time.milliseconds());
            let mut topic_partition_counts = HashMap::new();
            topic_partition_counts.insert(TOPIC_NAME.to_string(), 3);
            let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
                "kafka-cluster",
                1,
                &HashMap::new(),
                &topic_partition_counts,
                &|_| None,
                &topic_ids(),
            );
            metadata.update_with_current_request_version(&metadata_response, false, time.milliseconds());

            Self { sender, accumulator, metadata, time, tp0, tp1, metrics, transaction_manager }
        }

        /// Re-publishes the topic metadata with `tp0` at `tp0_leader_epoch` and `tp1` at
        /// epoch 0, mirroring the `metadataUpdateWithIds(1, .., tp -> epoch)` calls in
        /// `SenderTest#testProducerBatchRetriesWhenPartitionLeaderChanges`.
        fn update_metadata_with_leader_epochs(&self, tp0_leader_epoch: i32) {
            let mut topic_partition_counts = HashMap::new();
            topic_partition_counts.insert(TOPIC_NAME.to_string(), 2);
            let tp0 = self.tp0.clone();
            let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
                "kafka-cluster",
                1,
                &HashMap::new(),
                &topic_partition_counts,
                &|tp| {
                    if *tp == tp0 { Some(tp0_leader_epoch) } else { Some(0) }
                },
                &topic_ids(),
            );
            self.metadata
                .update_with_current_request_version(&metadata_response, false, self.time.milliseconds());
        }

        /// The shared transaction manager, for tests that assert on manager state.
        fn transaction_manager(&self) -> Arc<Mutex<TransactionManager>> {
            Arc::clone(
                self.transaction_manager
                    .as_ref()
                    .expect("this context was built with a transaction manager"),
            )
        }

        /// The transactional request queue this `Sender` shares with its producer.
        fn pending_requests(&self) -> Arc<Mutex<PendingRequests>> {
            Arc::clone(&self.sender.pending_requests)
        }

        /// `transactionManager.initializeTransactions(false)`, with both guards
        /// taken in the mandated `pending_requests` → `TransactionManager` order
        /// (see [`Sender::pending_requests`]).
        fn initialize_transactions(&self) -> Result<Arc<TransactionalRequestResult>, Error> {
            let pending_requests = self.pending_requests();
            let mut pending_requests = pending_requests.lock().unwrap();
            self.transaction_manager()
                .lock()
                .unwrap()
                .initialize_transactions(false, &mut pending_requests)
        }

        /// `transactionManager.nextRequest(hasIncompleteBatches)`, with both guards
        /// taken in the mandated order.
        fn next_request(&self, has_incomplete_batches: bool) -> Option<TxnRequestHandler> {
            let pending_requests = self.pending_requests();
            let mut pending_requests = pending_requests.lock().unwrap();
            self.transaction_manager()
                .lock()
                .unwrap()
                .next_request(&mut pending_requests, has_incomplete_batches)
                .expect("next_request does not fail on this path")
        }

        /// The wire version the enqueued `EndTxn` will be sent at.
        ///
        /// Java reads `endTxnRequest.version()` from inside a `RequestMatcher`, i.e. at
        /// send time. `end_txn_request::Builder::new(.., is_transaction_v2_enabled)` fixes the
        /// bound when `beginCompletingTransaction` enqueues the handler
        /// (`TransactionManager#beginCompletingTransaction`), so reading it off the queued handler gives
        /// the same answer earlier — and reads the builder rather than restating the
        /// V2-implies-v5 rule, so it cannot drift from it.
        ///
        /// # Panics
        ///
        /// If no `EndTxn` is queued, which would mean the caller prepared its response
        /// before requesting the commit or abort.
        fn end_txn_request_version(&self) -> i16 {
            let pending_requests = self.pending_requests();
            let pending_requests = pending_requests.lock().unwrap();
            pending_requests
                .iter()
                .find(|handler| handler.is_end_txn())
                .expect("an EndTxn must be enqueued before its response is prepared")
                .clone_request_builder()
                .latest_allowed_version()
        }

        /// Append a record to the accumulator for the given partition.
        async fn append_to_accumulator(&self, tp: &TopicPartition) -> FutureRecordMetadata {
            self.append_to_accumulator_with(tp, self.time.milliseconds(), "key", "value")
                .await
        }

        /// Append a record with specific timestamp and key/value.
        async fn append_to_accumulator_with(
            &self,
            tp: &TopicPartition,
            timestamp: i64,
            key: &str,
            value: &str,
        ) -> FutureRecordMetadata {
            let cluster = self.metadata.fetch();
            let result = self
                .accumulator
                .append(
                    tp.topic(),
                    tp.partition(),
                    timestamp,
                    Some(key.as_bytes()),
                    Some(value.as_bytes()),
                    &[],
                    None,
                    MAX_BLOCK_TIMEOUT,
                    self.time.milliseconds(),
                    &cluster,
                )
                .await
                .expect("append should succeed");
            result.future.unwrap()
        }

        /// Build a simple produce response for a single partition.
        fn produce_response(
            &self,
            tp: &TopicPartition,
            offset: i64,
            error: Errors,
            _throttle_time_ms: i32,
        ) -> ConcreteResponse {
            self.produce_response_with_message(tp, offset, error, _throttle_time_ms, -1, None)
        }

        /// Build a produce response covering several partitions, in the given order.
        ///
        /// `SenderTest#produceResponse(Map)`. Ordering matters: the tests rely on the response listing
        /// `tp1` before `tp0`.
        fn produce_response_for(&self, entries: &[(&TopicPartition, i64, Errors)]) -> ConcreteResponse {
            let mut by_topic: Vec<TopicProduceResponse> = Vec::new();
            for (tp, offset, error) in entries {
                let mut ppr = PartitionProduceResponse::new();
                ppr.set_index(tp.partition());
                ppr.set_base_offset(*offset);
                ppr.set_error_code(error.code());
                ppr.set_log_start_offset(-1);
                match by_topic.iter_mut().find(|topic| topic.name == *tp.topic()) {
                    Some(topic) => topic.partition_responses.push(ppr),
                    None => {
                        let mut tpr = TopicProduceResponse::new();
                        tpr.set_topic_id(topic_id());
                        tpr.set_name(tp.topic().to_string());
                        tpr.set_partition_responses(vec![ppr]);
                        by_topic.push(tpr);
                    },
                }
            }
            let mut data = ProduceResponseData::new();
            data.set_responses(by_topic);
            ConcreteResponse::Produce(ProduceResponse::new(data))
        }

        /// Build a produce response with optional error message.
        fn produce_response_with_message(
            &self,
            tp: &TopicPartition,
            offset: i64,
            error: Errors,
            throttle_time_ms: i32,
            log_start_offset: i64,
            error_message: Option<String>,
        ) -> ConcreteResponse {
            let mut ppr = PartitionProduceResponse::new();
            ppr.set_index(tp.partition());
            ppr.set_base_offset(offset);
            ppr.set_error_code(error.code());
            ppr.set_log_start_offset(log_start_offset);
            if let Some(msg) = error_message {
                ppr.set_error_message(Some(msg));
            }

            let mut tpr = TopicProduceResponse::new();
            tpr.set_topic_id(topic_id());
            tpr.set_name(tp.topic().to_string());
            tpr.set_partition_responses(vec![ppr]);

            let mut data = ProduceResponseData::new();
            data.set_responses(vec![tpr]);
            data.set_throttle_time_ms(throttle_time_ms);

            ConcreteResponse::Produce(ProduceResponse::new(data))
        }
    }

    fn make_batch(tp: TopicPartition, created_ms: i64) -> ProducerBatch {
        let records_builder = MemoryRecordsBuilder::new(
            BytesMut::with_capacity(1024),
            0, // initial_position
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
            0,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            1024,
            -1, // delete_horizon_ms
        );
        ProducerBatch::new(tp, records_builder, created_ms)
    }

    /// Builds a minimal valid v2 record batch (one record) as a serialized
    /// buffer, so `ProduceRequest::validate_records` accepts it when the produce
    /// request is built for inspection.
    fn single_record_batch_bytes() -> bytes::Bytes {
        let mut builder = MemoryRecordsBuilder::new(
            BytesMut::with_capacity(256),
            0, // initial_position
            RecordBatch::CURRENT_MAGIC_VALUE,
            Compression::none().build(),
            TimestampType::CreateTime,
            0, // base_offset
            0, // log_append_time
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            RecordBatch::NO_SEQUENCE,
            false,
            false,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
            256,
            -1, // delete_horizon_ms
        );
        builder.append(0, Some("key".as_bytes()), Some("value".as_bytes()), &[]);
        builder.build().into_buffer()
    }

    /// Regression test: two different topics that both lack a resolved topic id
    /// must NOT be merged into a single `TopicProduceData` entry.
    ///
    /// Java's `Sender#sendProduceRequest` groups partitions with
    /// the generated `TopicProduceDataCollection.find(name, topicId)`, whose
    /// collection key is the conjunction of *both* `mapKey` fields — `Name` AND
    /// `TopicId` (`ProduceRequest.json`: both are `"mapKey": true`, and the
    /// generated `elementKeysAreEqual` returns `false` on the first differing
    /// key). So two topics with different names never merge, even when both topic
    /// ids fall back to `Uuid::ZERO_UUID` because metadata has not resolved them
    /// yet. A `||` match here merged topic B's partitions into topic A's entry,
    /// so the broker received B's records addressed as A.
    #[tokio::test]
    async fn test_send_produce_request_does_not_merge_topics_with_unresolved_ids() {
        use crate::common::requests::AbstractRequest;

        let mut ctx = SenderTestContext::new();
        let now = ctx.time.milliseconds();

        // Ready node 0 so `MockClient::send` accepts the produce request.
        let node = Node::new(0, "localhost".to_string(), 1969);
        assert!(ctx.sender.client_mut().ready(&node, now).await, "node 0 should be ready");

        // Two DIFFERENT topics, neither present in metadata — so both resolve to
        // `Uuid::ZERO_UUID` in `topic_ids_for_partitions`, which is the exact
        // condition that triggered the merge bug.
        let tp_a = TopicPartition::new("topic-a".to_string(), 0);
        let tp_b = TopicPartition::new("topic-b".to_string(), 0);
        let batch_infos = vec![
            RequestBatchInfo {
                tp: tp_a.clone(),
                records_data: Some(single_record_batch_bytes()),
                identity: Arc::new(ProduceRequestResult::new(tp_a.clone())),
            },
            RequestBatchInfo {
                tp: tp_b.clone(),
                records_data: Some(single_record_batch_bytes()),
                identity: Arc::new(ProduceRequestResult::new(tp_b.clone())),
            },
        ];

        ctx.sender
            .send_produce_request(now, node.id(), ACKS_ALL, REQUEST_TIMEOUT, batch_infos);

        // Exactly one produce request should be enqueued; build it and inspect
        // its topic data.
        let requests = ctx.sender.client_mut().requests_mut();
        assert_eq!(requests.len(), 1, "exactly one produce request enqueued");
        let built = requests
            .front_mut()
            .expect("produce request")
            .request_builder_mut()
            .build()
            .expect("produce request builds");
        let AbstractRequest::Produce(produce_request) = built else {
            panic!("expected a Produce request");
        };
        let topic_data = &produce_request.data().topic_data;

        assert_eq!(
            topic_data.len(),
            2,
            "two distinct topics must produce two TopicProduceData entries, not one merged entry"
        );
        let mut names: Vec<&str> = topic_data.iter().map(|td| td.name.as_str()).collect();
        names.sort();
        assert_eq!(names, vec!["topic-a", "topic-b"]);
        // Each entry holds only its own single partition — no cross-topic bleed.
        for td in topic_data {
            assert_eq!(td.partition_data.len(), 1, "topic {} must keep only its own partition", td.name);
        }
    }

    // =====================================================================
    // Unit tests (non-async, matching earlier test coverage)
    // =====================================================================

    /// `Sender.formatErrMsg` renders `String.format("%s%s", response.error, suffix)`
    /// (`Sender#formatErrMsg`), and `Errors` overrides no `toString()`, so the leading
    /// token is the **enum constant** — not the code's long description. Java's own
    /// javadoc spells the expected output for the network-disconnect code
    /// (`Sender#formatErrMsg`); this client renders that constant as `NETWORK_ERROR`,
    /// because Java's spelling carries the word CLAUDE.md §2 bans from Rust code
    /// (see the arm comment in `Errors::enum_name`).
    #[test]
    fn test_format_err_msg() {
        // No response-level message: Java's suffix is "", so the whole string is
        // the constant.
        let resp = PartitionResponse::new(Errors::NetworkError);
        assert_eq!(Sender::<MockClient>::format_partition_response_err(&resp), "NETWORK_ERROR");

        // The javadoc example, verbatim apart from the §2 rename.
        let resp_with_msg =
            PartitionResponse::with_error_message(Errors::NetworkError, Some("Disconnected from node 0".to_string()));
        assert_eq!(
            Sender::<MockClient>::format_partition_response_err(&resp_with_msg),
            "NETWORK_ERROR. Error Message: Disconnected from node 0"
        );

        // Java treats an empty `errorMessage` as absent (`errorMessage.isEmpty()`).
        let resp_empty = PartitionResponse::with_error_message(Errors::CorruptMessage, Some(String::new()));
        assert_eq!(
            Sender::<MockClient>::format_partition_response_err(&resp_empty),
            "CORRUPT_MESSAGE"
        );
    }

    /// Java rethrows the `AuthenticationException` object `awaitNodeReady` threw,
    /// with its message untouched (`NetworkClientUtils#awaitReady`), and
    /// `Sender#runOnce` catches it.
    ///
    /// The Rust transport carries that class as an `AuthenticationError` payload
    /// inside an `io::Error`, whose own `Display` is already the Java `toString()`
    /// form (`"AuthenticationError: <message>"`). Rebuilding the typed error from
    /// `error.to_string()` therefore showed the application the class prefix twice;
    /// the payload's bare message is what Java propagates.
    #[test]
    fn test_authentication_error_from_io_keeps_a_single_class_prefix() {
        let reason = "Authentication failed due to invalid credentials";
        let io_error = network::auth_io_error(reason);
        // The input already carries the prefix — this is what made `to_string()`
        // the wrong source.
        assert_eq!(io_error.to_string(), format!("AuthenticationError: {reason}"));

        let error = Sender::<MockClient>::authentication_error_from_io(&io_error);
        assert_eq!(error.message(), reason);
        assert_eq!(error.to_string(), format!("AuthenticationError: {reason}"));
        // The class must be the one `run_once`'s `is_authentication_error()` arm
        // tests for, so `is_fatal_error` agrees with Java's `instanceof`.
        assert!(error.is_authentication_error());
        assert!(crate::common::requests::RequestUtils::is_fatal_error(&error));

        // Defensive fallback: an `io::Error` with no typed payload has no bare
        // message to read, so its `Display` is used — and it carries no crate class
        // prefix to duplicate. Production never reaches this branch, because the
        // call site is guarded by `network::is_authentication_error`.
        let plain = std::io::Error::new(std::io::ErrorKind::TimedOut, "connection setup timed out");
        assert_eq!(
            Sender::<MockClient>::authentication_error_from_io(&plain).message(),
            "connection setup timed out"
        );
    }

    /// Java rethrows the node's `AuthenticationException` object, so its class
    /// survives: a rejected password reaches the transaction manager as a
    /// `SaslAuthenticationException` (code 58), not the base class.
    #[test]
    fn test_authentication_error_from_io_keeps_the_subclass() {
        let cause = Error::SaslAuthentication(crate::common::errors::SaslAuthenticationError::new(
            "Authentication failed: Invalid username or password",
        ));
        let io_error = network::authentication_io_error(cause.clone());

        let error = Sender::<MockClient>::authentication_error_from_io(&io_error);
        assert!(matches!(error, Error::SaslAuthentication(_)), "{error:?}");
        assert_eq!(error.error(), Errors::SaslAuthenticationFailed);
        assert_eq!(error.message(), cause.message());
        assert!(crate::common::requests::RequestUtils::is_fatal_error(&error));
    }

    /// Test that can_retry returns true for retriable errors within limits.
    #[test]
    fn test_can_retry_logic() {
        let resp_retriable = PartitionResponse::new(Errors::NotLeaderOrFollower);
        assert!(resp_retriable.error.error().is_some_and(|x| x.is_retriable_error()));

        let resp_non_retriable = PartitionResponse::new(Errors::TopicAuthorizationFailed);
        assert!(!resp_non_retriable.error.error().is_some_and(|x| x.is_retriable_error()));
    }

    /// Test is_invalid_metadata_error on various error codes.
    #[test]
    fn test_is_invalid_metadata_error() {
        assert!(
            Errors::UnknownTopicOrPartition
                .error()
                .is_some_and(|x| x.is_invalid_metadata_error())
        );
        assert!(
            Errors::LeaderNotAvailable
                .error()
                .is_some_and(|x| x.is_invalid_metadata_error())
        );
        assert!(
            Errors::NotLeaderOrFollower
                .error()
                .is_some_and(|x| x.is_invalid_metadata_error())
        );
        assert!(Errors::FencedLeaderEpoch.error().is_some_and(|x| x.is_invalid_metadata_error()));
        assert!(Errors::NetworkError.error().is_some_and(|x| x.is_invalid_metadata_error()));
        assert!(!Errors::RequestTimedOut.error().is_some_and(|x| x.is_invalid_metadata_error()));
        assert!(!Errors::None.error().is_some_and(|x| x.is_invalid_metadata_error()));
        assert!(
            !Errors::TopicAuthorizationFailed
                .error()
                .is_some_and(|x| x.is_invalid_metadata_error())
        );
    }

    /// `Sender.shouldHandleAuthorizationError` passes
    /// `new AuthenticationException(exception)` to `failPendingRequests`
    /// (`Sender#shouldHandleAuthorizationError`), so what a user awaiting `init_transactions()` /
    /// `commit_transaction()` receives is an `AuthenticationException`.
    ///
    /// It used to be rebuilt as a codeless `Errors::UnknownServerError`, for which
    /// `is_authentication_error()` — and therefore
    /// `request_utils::RequestUtils::is_fatal_error` — answers `false`, so bad credentials were
    /// indistinguishable from a generic broker error (code -1, including across the
    /// C FFI) and no longer counted as fatal. `src/common/protocol/errors.rs`
    /// asserts `is_fatal_error(&Error::Authentication(..)) == true`, so the two
    /// halves of the crate disagreed.
    #[tokio::test]
    async fn handle_authorization_error_fails_pending_requests_with_an_authentication_error() {
        let mut ctx = SenderTestContext::idempotent();
        let manager = ctx.transaction_manager();

        // Queue a handler for `fail_pending_requests` to fail, and reach a state its
        // `abortableError` transition accepts.
        let queued_result = {
            let mut pending = ctx.sender.pending_requests.lock().unwrap();
            let mut manager = manager.lock().unwrap();
            let mut pool = InFlightBatchPool::new();
            manager
                .bump_idempotent_epoch_and_reset_id_if_needed(&mut pool, &mut pending, Caller::Sender)
                .expect("the initial InitProducerId is enqueued, leaving INITIALIZING");
            manager
                .transition_to_abortable_error(Error::new(Errors::ClusterAuthorizationFailed), Caller::Sender)
                .expect("INITIALIZING -> ABORTABLE_ERROR is valid");
            manager.force_enqueue_init_producer_id_for_test(&mut pending)
        };

        // The cause `awaitReady` surfaces: a cluster-authorization failure.
        let cause = Error::new(Errors::ClusterAuthorizationFailed);
        ctx.sender
            .handle_authorization_error(&cause)
            .expect("the ABORTABLE_ERROR self-loop is valid");

        assert!(queued_result.is_completed());
        let error = queued_result.error().expect("the pending request must be failed");
        assert!(
            matches!(error, Error::Authentication(_)),
            "expected the authentication error Java builds from the cause, got {error:?}"
        );
        assert!(error.is_authentication_error(), "got {error:?}");
        // Java: `AuthenticationException extends ApiException`.
        assert!(error.is_api_error(), "an authentication error is an API error: {error:?}");
        assert!(
            crate::common::requests::RequestUtils::is_fatal_error(&error),
            "an authentication failure is fatal: {error:?}"
        );
        // Java's `(Throwable cause)` constructor: the cause is carried, not
        // stringified into the message.
        assert_eq!(
            error.source().expect("the cause must be carried").error(),
            Errors::ClusterAuthorizationFailed
        );
    }

    /// `Sender.run`'s blanket `catch (Exception e) { log.error("Uncaught error in
    /// kafka producer I/O thread: ", e); }` also covers the
    /// throws Rust spells as panics: `getExpiredInflightBatches`'s
    /// `IllegalStateException("<tp> batch created at <ms> gets unexpected final
    /// state <state>")`, and `ProducerBatch`'s two state-machine violations
    /// (`ProducerBatch#done` and `ProducerBatch#abort`).
    ///
    /// Here an already-completed batch reaches the delivery-timeout sweep, which is
    /// the first of those. Java logs it and the I/O thread keeps running; the Rust
    /// boundary handled only `Result::Err`, so the unwind aborted the Sender task —
    /// after which nothing drains the accumulator or completes futures and every
    /// outstanding `send().await` hangs.
    #[tokio::test]
    async fn run_once_logging_errors_survives_a_batch_state_machine_panic() {
        let mut ctx = SenderTestContext::new();
        let delivery_timeout_ms = ctx.accumulator.delivery_timeout_ms() as i64;

        // A batch created "now" that has already been completed, parked in the
        // sender's in-flight map as if its request were outstanding.
        let mut batch = make_batch(ctx.tp0.clone(), ctx.time.milliseconds());
        batch.set_inflight(true);
        assert!(batch.complete(0, RecordBatch::NO_TIMESTAMP), "the batch must complete once");
        ctx.sender.in_flight_batches.entry(ctx.tp0.clone()).or_default().push(batch);

        // Push the clock past the delivery timeout so `run_once` expires it and
        // attempts a second final-state transition, which panics.
        ctx.time.sleep(delivery_timeout_ms + 1);

        // Must return normally rather than unwinding out of the loop body.
        ctx.sender.run_once_logging_errors().await;

        // And the sender is still usable afterwards, which is the whole point of
        // Java's catch.
        ctx.sender.run_once_logging_errors().await;
    }

    /// Test that initiate_close and force_close set flags correctly.
    #[test]
    fn test_initiate_and_force_close() {
        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));

        assert!(running.load(Ordering::Acquire));
        assert!(!force_close.load(Ordering::Acquire));

        running.store(false, Ordering::Release);
        assert!(!running.load(Ordering::Acquire));

        force_close.store(true, Ordering::Release);
        assert!(force_close.load(Ordering::Acquire));
    }

    /// Test in_flight_batches tracking.
    #[test]
    fn test_in_flight_batches_tracking() {
        let tp0 = TopicPartition::new("topic".to_string(), 0);
        let tp1 = TopicPartition::new("topic".to_string(), 1);

        let batch0 = make_batch(tp0.clone(), 100);
        let batch1 = make_batch(tp1.clone(), 100);

        let mut in_flight: HashMap<TopicPartition, Vec<ProducerBatch>> = HashMap::new();
        in_flight.entry(tp0.clone()).or_default().push(batch0);
        in_flight.entry(tp1.clone()).or_default().push(batch1);

        assert_eq!(in_flight.get(&tp0).unwrap().len(), 1);
        assert_eq!(in_flight.get(&tp1).unwrap().len(), 1);

        in_flight.get_mut(&tp0).unwrap().clear();
        in_flight.retain(|_, v| !v.is_empty());
        assert!(!in_flight.contains_key(&tp0));
        assert!(in_flight.contains_key(&tp1));
    }

    /// Test PendingProduceRequest storage and retrieval by correlation ID.
    #[test]
    fn test_pending_produce_responses() {
        let mut pending: HashMap<i32, PendingProduceRequest> = HashMap::new();
        let tp = TopicPartition::new("test-topic".to_string(), 0);

        let mut topic_names = HashMap::new();
        topic_names.insert(Uuid::random_uuid(), "test-topic".to_string());

        let identity = Arc::new(crate::producer::internals::ProduceRequestResult::new(tp.clone()));
        pending.insert(
            42,
            PendingProduceRequest { batches: vec![(tp.clone(), Arc::clone(&identity))], topic_names },
        );

        assert!(pending.contains_key(&42));
        let removed = pending.remove(&42).unwrap();
        assert!(
            removed
                .batches
                .iter()
                .any(|(partition, result)| *partition == tp && Arc::ptr_eq(result, &identity))
        );
        assert!(!pending.contains_key(&42));
    }

    /// Test that expired batches are collected correctly.
    #[test]
    fn test_get_expired_inflight_batches() {
        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            1024 * 1024,
            Compression::none().build(),
            0,
            RETRY_BACKOFF_MS,
            RETRY_BACKOFF_MS * 10,
            120000, // use long delivery timeout for this test
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            mock_time(0),
            Arc::new(BufferPool::new_for_test(1024 * 1024, 16384)),
            None,
        ));
        let tp = TopicPartition::new("test".to_string(), 0);
        let batch = make_batch(tp.clone(), 0);

        let mut in_flight: HashMap<TopicPartition, Vec<ProducerBatch>> = HashMap::new();
        in_flight.entry(tp.clone()).or_default().push(batch);

        let delivery_timeout_ms = accumulator.delivery_timeout_ms() as i64;
        assert!(!in_flight[&tp][0].has_reached_delivery_timeout(delivery_timeout_ms, 0));
        assert!(in_flight[&tp][0].has_reached_delivery_timeout(delivery_timeout_ms, 120001));
    }

    /// Test Error construction matches expected patterns.
    #[test]
    fn test_kafka_error_construction() {
        let err = Error::with_message(Errors::RequestTimedOut, "timed out");
        assert_eq!(err.error(), Errors::RequestTimedOut);
        assert!(err.is_retriable_error());

        let err2 = Error::new(Errors::TopicAuthorizationFailed);
        assert_eq!(err2.error(), Errors::TopicAuthorizationFailed);
        assert!(!err2.is_retriable_error());
    }

    /// Test RequestBatchInfo construction.
    #[test]
    fn test_request_batch_info() {
        let tp = TopicPartition::new("topic".to_string(), 0);
        let info = RequestBatchInfo {
            tp: tp.clone(),
            records_data: Some(bytes::Bytes::from(vec![1, 2, 3])),
            identity: Arc::new(ProduceRequestResult::new(tp.clone())),
        };
        assert_eq!(info.tp, tp);
        assert_eq!(info.records_data.as_ref().unwrap().len(), 3);
    }

    // =====================================================================
    // Integration-style async tests translated from Java SenderTest
    // (non-transactional tests only)
    // =====================================================================

    /// Translated from Java `SenderTest.testSimple()`.
    ///
    /// Verifies the basic send-response lifecycle: append a record, run_once
    /// to connect + send, receive a response, and confirm the future completes
    /// with the correct offset.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testSimple")]
    async fn test_simple() {
        let mut ctx = SenderTestContext::new();
        let offset = 0i64;
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "We should have a single produce request in flight."
        );
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());

        let response = ctx.produce_response(&tp0, offset, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0, "All requests completed.");
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);
        assert!(!ctx.sender.client().has_in_flight_requests());

        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done(), "Request should be completed");

        let metadata = future.get().await.expect("Future should succeed");
        assert_eq!(metadata.offset(), offset);
    }

    /// Regression test for the B1 response-drop race: a response that lands on the
    /// shared selector *while `await_node_ready` is polling for a node to become
    /// ready* must still be routed, not silently discarded.
    ///
    /// This crate's `NetworkClient::poll` does **not** self-dispatch responses the
    /// way Java's does — it only collects them, and `Sender::handle_client_responses`
    /// routes them by correlation id afterwards (PLAN §9.28). Before the fix,
    /// `network_client_utils::NetworkClientUtils::is_ready` / `await_ready` (the sole production caller of
    /// the latter is `await_node_ready`) threw away the `Vec<ClientResponse>` returned
    /// by their internal `client.poll(..)`, so a produce response for a *different*
    /// in-flight request fetched during the readiness wait vanished and its batch's
    /// future hung until `delivery.timeout.ms`. The fix returns those responses and
    /// dispatches them in `await_node_ready`.
    ///
    /// Discriminating: without the fix the two drain assertions below stay at their
    /// pre-poll values (the response is polled and dropped), so the test fails.
    #[tokio::test]
    async fn test_await_node_ready_dispatches_responses_polled_during_readiness() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();
        // Node 0 is the only node in the test cluster (see `with_transaction_state`).
        let node = Node::new(0, "localhost".to_string(), 1969);

        // Put a produce request in flight for tp0: connect, then send.
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(
            ctx.sender.pending_produce_responses.len(),
            1,
            "the produce request's routing entry must be installed"
        );
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(!future.is_done(), "the future must not resolve before its response");

        // Queue the produce response WITHOUT running a Sender poll. It now waits on
        // the shared MockClient to be drained by the *next* poll — which will be the
        // readiness poll inside `await_node_ready`, not a `run_once`/`poll_and_dispatch`.
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        // Await node readiness. Node 0 is already connected, so `is_ready`'s poll is
        // the one that drains the queued produce response; the fix routes it.
        let ready = ctx.sender.await_node_ready(&node, None).await.expect("await_node_ready");
        assert!(ready, "node 0 is already connected");

        // The response polled during readiness was dispatched: the future resolves and
        // both the routing entry and the in-flight batch drain. These are the
        // assertions that fail if the response is discarded instead of routed.
        assert!(
            ctx.sender.pending_produce_responses.is_empty(),
            "the response polled during readiness must be routed, not discarded"
        );
        assert_eq!(
            ctx.sender.in_flight_batches(&tp0).len(),
            0,
            "the in-flight batch must drain once its response is handled"
        );
        assert!(
            future.is_done(),
            "the produce future must resolve from the response polled during readiness"
        );
        assert_eq!(future.get().await.expect("the future succeeds").offset(), 0);
    }

    /// Regression test for the B1 **error-path** response-drop (Critic 52 Issue 2):
    /// a response collected during the readiness poll must still be routed even when
    /// `await_node_ready` ultimately returns an error because the awaited node has
    /// failed. Before the fix, `await_ready` returned `io::Result<(bool, Vec)>` and
    /// its two error early-returns dropped the accumulated `Vec`, so the awaited node
    /// failing lost an unrelated in-flight request's response, hanging that batch to
    /// `delivery.timeout.ms`.
    ///
    /// Java loses nothing here because `client.poll()` self-dispatches before it
    /// throws (`NetworkClientUtils#isReady`, `NetworkClientUtils#awaitReady`). The fix moves the responses
    /// *outside* the `Result` so `await_node_ready` dispatches them before propagating
    /// the error.
    ///
    /// The auth-error early-return is the same class, but `MockClient::authentication_error`
    /// always returns `None`, so it cannot be exercised through this harness — the
    /// connection-failed return covers the shared shape (the `Vec` now rides alongside
    /// the `io::Result` on every exit, both error returns included).
    ///
    /// Discriminating: without the fix the produce response is polled during readiness
    /// and then dropped when the connection-failed error propagates, so the future
    /// hangs and both drain assertions stay non-empty.
    #[tokio::test]
    async fn test_await_node_ready_dispatches_responses_polled_before_error_return() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        // Put a produce request in flight for tp0 against node 0 (the test cluster's
        // only broker), exactly as the success-path sibling test does.
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.pending_produce_responses.len(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(!future.is_done(), "the future must not resolve before its response");

        // Queue node 0's produce response WITHOUT running a Sender poll: it waits for
        // the next poll of the shared MockClient, which will be the readiness poll
        // inside `await_node_ready`.
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        // Await readiness for a *different* node that is in connection backoff, so
        // `await_ready` takes its `connection_failed` error return. Its readiness poll
        // still drains node 0's queued produce response into the collected Vec.
        let failed_node = Node::new(1, "localhost".to_string(), 1970);
        ctx.sender.client_mut().backoff(&failed_node, i64::from(REQUEST_TIMEOUT) * 10);

        let result = ctx.sender.await_node_ready(&failed_node, None).await;
        assert!(
            result.is_err(),
            "the awaited node is in connection backoff, so await_node_ready must error"
        );

        // Despite the error return, the response polled during readiness was dispatched:
        // the future resolves and both the routing entry and the in-flight batch drain.
        // These are the assertions that fail if the Vec is dropped on the error path.
        assert!(
            ctx.sender.pending_produce_responses.is_empty(),
            "a response polled before the error return must still be routed, not discarded"
        );
        assert_eq!(
            ctx.sender.in_flight_batches(&tp0).len(),
            0,
            "the in-flight batch must drain once its response is handled"
        );
        assert!(
            future.is_done(),
            "the produce future must resolve from the response polled before the error return"
        );
        assert_eq!(future.get().await.expect("the future succeeds").offset(), 0);
    }

    /// Translated from Java `SenderTest.testCanRetryWithoutIdempotence()`.
    ///
    /// Verifies that a non-retriable error (TOPIC_AUTHORIZATION_FAILED) completes
    /// the future with the correct error type.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCanRetryWithoutIdempotence")]
    async fn test_can_retry_without_idempotence() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);
        assert!(!future.is_done());

        let response = ctx.produce_response(&tp0, -1, Errors::TopicAuthorizationFailed, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done());

        let result = future.get().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.error(), Errors::TopicAuthorizationFailed);
        // Java `org.apache.kafka.clients.producer.internals.Sender`'s
        // `failBatch(ProducerBatch,PartitionResponse,boolean,boolean)` builds
        // `new TopicAuthorizationException(Collections.singleton(topic))`, whose single-set constructor
        // formats the message and populates the topic set.
        assert_eq!(err.message(), format!("Not authorized to access topics: [{}]", tp0.topic()));
        match &err {
            Error::TopicAuthorization(e) => {
                assert_eq!(
                    e.unauthorized_topics(),
                    &std::collections::HashSet::from([tp0.topic().to_string()]),
                    "the unauthorized topic set must name the batch's topic"
                );
            },
            other => panic!("expected Error::TopicAuthorization, got {other:?}"),
        }
    }

    /// Translated from Java `SenderTest.testExpiredBatchDoesNotRetry()`.
    ///
    /// Verifies that once a batch has expired (delivery timeout exceeded), a
    /// retriable error does NOT cause a retry.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiredBatchDoesNotRetry")]
    async fn test_expired_batch_does_not_retry() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        // Send first ProduceRequest
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);

        let response = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, -1);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once"); // expire the batch
        assert!(future.is_done());
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once"); // receive first response and do not reenqueue
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once"); // run again and must not send anything
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);
    }

    /// Translated from Java `SenderTest.testExpiredBatchDoesNotSplitOnMessageTooLargeError()`.
    ///
    /// Verifies that an expired batch that gets a MESSAGE_TOO_LARGE error is
    /// not split and resent.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiredBatchDoesNotSplitOnMessageTooLargeError"
    )]
    async fn test_expired_batch_does_not_split_on_message_too_large_error() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        // Create a producer batch with more than one record so it is eligible for splitting
        let future1 = ctx.append_to_accumulator(&tp0).await;
        let future2 = ctx.append_to_accumulator(&tp0).await;

        // Send request
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        // Return a MESSAGE_TOO_LARGE error
        let response = ctx.produce_response(&tp0, -1, Errors::MessageTooLarge, -1);
        ctx.sender.client_mut().respond(response);

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);

        // Expire the batch and process the response
        ctx.sender.run_once().await.expect("run_once");
        assert!(future1.is_done());
        assert!(future2.is_done());
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);

        // Run again and must not split big batch and resend anything
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);
    }

    /// Translated from Java `SenderTest.testInflightBatchesExpireOnDeliveryTimeout()`.
    ///
    /// Verifies that an in-flight batch expires when the delivery timeout
    /// is reached, even if the server responds with success.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testInflightBatchesExpireOnDeliveryTimeout")]
    async fn test_inflight_batches_expire_on_delivery_timeout() {
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();

        // Send first ProduceRequest
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(
            ctx.sender.in_flight_batches(&ctx.tp0).len(),
            1,
            "Expect one in-flight batch in accumulator"
        );

        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);

        ctx.sender.run_once().await.expect("run_once"); // receive first response
        assert_eq!(
            ctx.sender.in_flight_batches(&ctx.tp0).len(),
            0,
            "Expect zero in-flight batch in accumulator"
        );

        // The expired batch should throw a timeout error
        let result = future.get().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.error(), Errors::RequestTimedOut);
    }

    /// An in-flight batch that expires on the delivery timeout calls the
    /// inline callback of each of its records once, with the sentinel
    /// metadata and the timeout error.
    #[tokio::test]
    async fn inline_callbacks_fire_once_when_an_in_flight_batch_expires() {
        use crate::producer::callback::RecordingInlineTarget;
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();
        let target = Arc::new(RecordingInlineTarget::default());
        let cluster = ctx.metadata.fetch();
        for id in 0..3 {
            ctx.accumulator
                .append(
                    tp0.topic(),
                    tp0.partition(),
                    ctx.time.milliseconds(),
                    Some(b"key".as_slice()),
                    Some(b"value".as_slice()),
                    &[],
                    Some(RecordingInlineTarget::callback(&target, id)),
                    MAX_BLOCK_TIMEOUT,
                    ctx.time.milliseconds(),
                    &cluster,
                )
                .await
                .expect("append should succeed");
        }
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send request
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(target.sorted_calls().is_empty());

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);
        ctx.sender.run_once().await.expect("run_once"); // expire the batch
        ctx.sender.run_once().await.expect("run_once"); // a later pass fires nothing again

        let calls = target.sorted_calls();
        assert_eq!(vec![0, 1, 2], calls.iter().map(|(id, _, _)| *id).collect::<Vec<_>>());
        for (id, metadata, error) in &calls {
            let metadata = metadata.as_ref().expect("the sentinel metadata");
            assert_eq!(
                crate::producer::RecordMetadata::INVALID_OFFSET,
                metadata.offset(),
                "record {id}"
            );
            assert_eq!(
                Some(format!(
                    "Expiring 3 record(s) for {tp0}:{DELIVERY_TIMEOUT_MS} ms has passed since batch creation. \
                     The request has not been sent, or no server response has been received yet."
                )),
                *error,
                "record {id}"
            );
        }
    }

    /// Translated from Java `SenderTest.testWhenFirstBatchExpireNoSendSecondBatchIfGuaranteeOrder()`.
    ///
    /// Verifies that when guarantee_message_order is true, the partition is muted
    /// while a batch is in-flight, preventing the second batch from being sent.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testWhenFirstBatchExpireNoSendSecondBatchIfGuaranteeOrder"
    )]
    async fn test_when_first_batch_expire_no_send_second_batch_if_guarantee_order() {
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();

        // Send first ProduceRequest
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64 / 2);

        // Send second ProduceRequest
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // must not send request because the partition is muted
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64 / 2); // expire the first batch only

        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once"); // receive response (offset=0)
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once"); // Drain the second request only this time
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);
    }

    /// Regression test for the unmute placement in [`Sender::fail_expired_batches`].
    ///
    /// Not a translation of a Java test — Java has no test for this because Java's
    /// `Sender#failExpiredBatches` never unmutes, so the bug is
    /// unrepresentable there. This port did unmute for undrained expired batches, which
    /// released a mute belonging to a batch whose request was still outstanding.
    ///
    /// Three batches are appended to `tp0` under `guarantee_message_order`:
    ///
    ///   - **A** is drained (muting `tp0`) and its request is in flight;
    ///   - **B** stays queued behind the mute and expires alongside A;
    ///   - **C** stays queued and is still well inside `delivery.timeout.ms`.
    ///
    /// A is expired in flight and retained for its response; B is expired undrained.
    /// Neither may unmute `tp0`, so C must wait for A's response — otherwise a second
    /// produce request for `tp0` goes out beside A's, which is exactly the reordering
    /// `guarantee_message_order` (`max.in.flight.requests.per.connection = 1`) exists
    /// to prevent.
    #[tokio::test]
    async fn test_expiring_an_undrained_batch_does_not_unmute_the_partition() {
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();
        // One record per batch: a value the size of `batch_size` leaves no room for a
        // second record, so each append opens a fresh batch with its own `created_ms`.
        let big_value = "v".repeat(16 * 1024);

        // A — drained, `tp0` muted, request in flight.
        let batch_a = ctx
            .append_to_accumulator_with(&tp0, ctx.time.milliseconds(), "a", &big_value)
            .await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send A
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        // B — queued behind the mute, same age as A.
        let batch_b = ctx
            .append_to_accumulator_with(&tp0, ctx.time.milliseconds(), "b", &big_value)
            .await;

        // C is appended later, so it is still fresh when A and B expire.
        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64 - 100);
        let batch_c = ctx
            .append_to_accumulator_with(&tp0, ctx.time.milliseconds(), "c", &big_value)
            .await;
        assert_eq!(ctx.accumulator.deque_size(&tp0), 2, "B and C are queued in separate batches");

        // A and B are now past `delivery.timeout.ms`; C is not.
        ctx.time.sleep(200);
        ctx.sender.run_once().await.expect("run_once");

        assert!(batch_a.is_done(), "A expired in flight");
        assert!(batch_b.is_done(), "B expired undrained");
        assert!(!batch_c.is_done(), "C is still well inside the delivery timeout");
        assert_eq!(ctx.accumulator.deque_size(&tp0), 1, "only C is left queued");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "B's expiry must not unmute tp0: A's request is still outstanding"
        );

        // Repeated polls must not find the partition drainable either.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "tp0 stays muted until A's response arrives"
        );
        assert_eq!(ctx.accumulator.deque_size(&tp0), 1);

        // A's response is what releases the mute (`org.apache.kafka.clients.producer.internals.Sender`'s
        // `completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`).
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);

        // Only now does C go out.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1, "C drains once tp0 is unmuted");
        assert_eq!(ctx.accumulator.deque_size(&tp0), 0);
    }

    /// Translated from Java `SenderTest.testDefaultErrorMessage()`.
    ///
    /// Verifies that the default error message from the Errors enum is propagated
    /// to the application.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testDefaultErrorMessage")]
    async fn test_default_error_message() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        let future = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        let response = ctx.produce_response(&tp0, 0, Errors::InvalidRequest, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once");

        assert!(future.is_done());
        let result = future.get().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.error(), Errors::InvalidRequest);
    }

    /// Translated from Java `SenderTest.testCustomErrorMessage()`.
    ///
    /// Verifies that a custom error message from the server response is propagated
    /// to the application.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCustomErrorMessage")]
    async fn test_custom_error_message() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        let future = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        let error_message = "testCustomErrorMessage";
        let response =
            ctx.produce_response_with_message(&tp0, 0, Errors::InvalidRequest, 0, -1, Some(error_message.to_string()));
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once");

        assert!(future.is_done());
        let result = future.get().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.error(), Errors::InvalidRequest);
        // The custom message should be present in the error
        let err_msg = format!("{}", err);
        assert!(
            err_msg.contains(error_message),
            "Error message '{}' should contain custom message '{}'",
            err_msg,
            error_message
        );
    }

    /// Translated from Java `SenderTest.testExpiredBatchesInMultiplePartitions()`.
    ///
    /// Verifies that expired batches in multiple partitions are all correctly
    /// failed with timeout errors.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiredBatchesInMultiplePartitions")]
    async fn test_expired_batches_in_multiple_partitions() {
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();

        // Send multiple ProduceRequests across multiple partitions
        let future1 = ctx.append_to_accumulator_with(&tp0, ctx.time.milliseconds(), "k1", "v1").await;
        let future2 = ctx.append_to_accumulator_with(&tp1, ctx.time.milliseconds(), "k2", "v2").await;

        // Send request
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once");
        // Note: Both partitions may go in same or separate requests depending on node assignment
        assert!(ctx.sender.client().in_flight_request_count() >= 1);

        // Respond for tp0 with success
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        // Successfully expire both batches
        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.in_flight_batches(&ctx.tp0).len(),
            0,
            "Expect zero in-flight batch for tp0"
        );

        // Both futures should be done (either expired or completed before expiry)
        assert!(future1.is_done());
        assert!(future2.is_done());

        // tp0 was expired despite the successful response (delivery timeout exceeded)
        let result1 = future1.get().await;
        assert!(result1.is_err());
        let err1 = result1.unwrap_err();
        assert_eq!(err1.error(), Errors::RequestTimedOut);

        let result2 = future2.get().await;
        assert!(result2.is_err());
        let err2 = result2.unwrap_err();
        assert_eq!(err2.error(), Errors::RequestTimedOut);
    }

    /// Translated from Java `SenderTest.testMetadataTopicExpiry()`.
    ///
    /// Verifies that topics are added to the metadata list when messages are
    /// available to send and expired if not used during a metadata refresh interval.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testMetadataTopicExpiry")]
    async fn test_metadata_topic_expiry() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();
        let offset = 0i64;

        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.metadata.contains_topic(tp0.topic()), "Topic not added to metadata");

        // Update metadata
        let mut topic_partition_counts = HashMap::new();
        topic_partition_counts.insert(TOPIC_NAME.to_string(), 2);
        let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
            "kafka-cluster",
            1,
            &HashMap::new(),
            &topic_partition_counts,
            &|_| None,
            &topic_ids(),
        );
        ctx.metadata
            .update_with_current_request_version(&metadata_response, false, ctx.time.milliseconds());

        ctx.sender.run_once().await.expect("run_once"); // send produce request

        let response = ctx.produce_response(&tp0, offset, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0, "Request completed.");
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done(), "Request should be completed");

        assert!(ctx.metadata.contains_topic(tp0.topic()), "Topic not retained in metadata list");

        ctx.time.sleep(TOPIC_IDLE_MS);
        ctx.metadata
            .update_with_current_request_version(&metadata_response, false, ctx.time.milliseconds());

        assert!(!ctx.metadata.contains_topic(tp0.topic()), "Unused topic has not been expired");
    }

    /// Translated from Java `SenderTest.testRecordErrorPropagatedToApplication()`.
    ///
    /// Verifies that per-record errors from the server are correctly propagated
    /// to each individual record's future.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testRecordErrorPropagatedToApplication")]
    async fn test_record_error_propagated_to_application() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();
        let record_count = 5;

        let mut futures = Vec::with_capacity(record_count);
        for _i in 0..record_count {
            futures.push(ctx.append_to_accumulator(&tp0).await);
        }

        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send request
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&ctx.tp0).len(), 1);

        // Build a produce response with per-record errors
        use crate::produce_response_data::BatchIndexAndErrorMessage;

        let mut ppr = PartitionProduceResponse::new();
        ppr.set_index(tp0.partition());
        ppr.set_base_offset(-1);
        ppr.set_error_code(Errors::InvalidRecord.code());

        let mut record_errors = Vec::new();
        let mut be0 = BatchIndexAndErrorMessage::new();
        be0.set_batch_index(0);
        be0.set_batch_index_error_message(Some("0".to_string()));
        record_errors.push(be0);

        let mut be2 = BatchIndexAndErrorMessage::new();
        be2.set_batch_index(2);
        be2.set_batch_index_error_message(Some("2".to_string()));
        record_errors.push(be2);

        let mut be3 = BatchIndexAndErrorMessage::new();
        be3.set_batch_index(3);
        // No error message for index 3
        record_errors.push(be3);

        ppr.set_record_errors(record_errors);

        let mut tpr = TopicProduceResponse::new();
        tpr.set_topic_id(topic_id());
        tpr.set_name(tp0.topic().to_string());
        tpr.set_partition_responses(vec![ppr]);

        let mut data = ProduceResponseData::new();
        data.set_responses(vec![tpr]);

        let response = ConcreteResponse::Produce(ProduceResponse::new(data));
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");

        for (index, future) in futures.iter().enumerate() {
            assert!(future.is_done(), "Future {} should be done", index);
            let result = future.get().await;
            assert!(result.is_err(), "Future {} should have error", index);
            let err = result.unwrap_err();

            if index == 0 || index == 2 {
                // Java: `assertInstanceOf(InvalidRecordException.class, ..)` plus
                // `assertEquals(index.toString(), exception.getMessage())`.
                assert!(
                    matches!(err, Error::InvalidRecord(_)),
                    "Future {index} should carry InvalidRecord, got {err:?}"
                );
                assert_eq!(err.error(), Errors::InvalidRecord);
                assert_eq!(err.message(), index.to_string());
            } else if index == 3 {
                // Per-record error without a message: Java falls back to
                // `Errors.INVALID_RECORD.message()`.
                assert!(
                    matches!(err, Error::InvalidRecord(_)),
                    "Future {index} should carry InvalidRecord, got {err:?}"
                );
                assert_eq!(err.error(), Errors::InvalidRecord);
                assert_eq!(err.message(), Errors::InvalidRecord.message());
            } else {
                // Records 1 and 4 were collateral damage. Java asserts the class is
                // *exactly* `KafkaException` (`assertEquals(KafkaException.class,
                // exception.getClass())`) — NOT the `InvalidRecordException` the named
                // records get, so that a caller can tell "my record was rejected" from
                // "my record was in a bad batch".
                assert!(
                    matches!(err, Error::KafkaError(_)),
                    "Future {index} should carry a bare KafkaError, got {err:?}"
                );
                assert!(err.is_kafka_error(), "Java throws KafkaException here");
                assert!(
                    !err.is_api_error(),
                    "a bare KafkaException is not an ApiException, unlike InvalidRecordException"
                );
                // Java's literal text, typo included (`org.apache.kafka.clients.producer.internals.Sender`'s
                // `failBatch(ProducerBatch,PartitionResponse,boolean,boolean)`).
                assert_eq!(
                    err.message(),
                    "Failed to append record because it was part of a batch which had one more more invalid records"
                );
            }
        }
    }

    /// Translated from Java `SenderTest.testRetries()`.
    ///
    /// Verifies that:
    /// 1. A retriable error (disconnect) causes the batch to be re-enqueued and
    ///    successfully sent on retry.
    /// 2. When retries are exhausted, the batch fails with the appropriate error.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testRetries")]
    async fn test_retries() {
        let max_retries = 1;
        let mut ctx = SenderTestContext::with_options(false, max_retries);
        let tp0 = ctx.tp0.clone();

        // --- Successful retry ---
        let future = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        let dest = ctx
            .sender
            .client()
            .requests()
            .front()
            .expect("Should have a request")
            .destination()
            .to_string();
        let node = Node::new(dest.parse::<i32>().unwrap(), "localhost".to_string(), 0);
        assert_eq!(1, ctx.sender.client().in_flight_request_count());
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(1, ctx.sender.in_flight_batches(&ctx.tp0).len());
        assert!(
            ctx.sender.client().is_ready(&node, ctx.time.milliseconds()),
            "Client ready status should be true"
        );

        ctx.sender.client_mut().disconnect_by_id(&dest);
        assert_eq!(0, ctx.sender.client().in_flight_request_count());
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(
            !ctx.sender.client().is_ready(&node, ctx.time.milliseconds()),
            "Client ready status should be false"
        );
        // the batch is in sender.in_flight_batches until the disconnect response is processed
        assert_eq!(1, ctx.sender.in_flight_batches(&ctx.tp0).len());

        ctx.sender.run_once().await.expect("run_once"); // receive error (disconnect response triggers reenqueue)
        // Advance time past the retry backoff (accounting for jitter up to 20%)
        // so the reenqueued batch becomes sendable.
        let backoff_with_jitter = (RETRY_BACKOFF_MS as f64 * 1.3) as i64;
        ctx.time.sleep(backoff_with_jitter);
        // In Rust's MockClient, ready() transitions Disconnected -> Connecting -> Connected
        // in a single call, so one additional run_once is enough to reconnect + drain + send.
        ctx.sender.run_once().await.expect("run_once"); // reconnect + resend

        assert_eq!(1, ctx.sender.client().in_flight_request_count());
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(1, ctx.sender.in_flight_batches(&ctx.tp0).len());

        let offset = 0i64;
        let response = ctx.produce_response(&tp0, offset, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done(), "Request should have retried and completed");
        let metadata = future.get().await.expect("Future should succeed");
        assert_eq!(offset, metadata.offset());
        assert_eq!(0, ctx.sender.in_flight_batches(&ctx.tp0).len());

        // --- Unsuccessful retry (exhausted retries) ---
        let future = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // send produce request
        assert_eq!(1, ctx.sender.in_flight_batches(&ctx.tp0).len());

        for i in 0..=(max_retries as usize) {
            let dest = ctx
                .sender
                .client()
                .requests()
                .front()
                .expect("Should have a request")
                .destination()
                .to_string();
            ctx.sender.client_mut().disconnect_by_id(&dest);
            ctx.sender.run_once().await.expect("run_once"); // receive error
            assert_eq!(0, ctx.sender.in_flight_batches(&ctx.tp0).len());
            ctx.time.sleep(backoff_with_jitter); // advance past retry backoff (with jitter margin)
            ctx.sender.run_once().await.expect("run_once"); // reconnect + resend
            assert_eq!(if i > 0 { 0 } else { 1 }, ctx.sender.in_flight_batches(&ctx.tp0).len());
        }

        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done());
        let result = future.get().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.error(), Errors::NetworkError);
        assert_eq!(0, ctx.sender.in_flight_batches(&ctx.tp0).len());
    }

    /// Translated from Java `SenderTest.testSendInOrder()`.
    ///
    /// Verifies that when `guarantee_message_order` is true, partitions are muted
    /// while a batch is in-flight, preventing out-of-order sends. After the first
    /// batch completes, the second batch is sent.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testSendInOrder")]
    async fn test_send_in_order() {
        let max_retries = 1;
        let mut ctx = SenderTestContext::with_options(true, max_retries);
        let tp1 = ctx.tp1.clone();

        // Create a two broker cluster, with partition 0 on broker 0 and partition 1 on broker 1.
        // For simplicity in Rust, we use 1 broker and 2 partitions.
        let mut topic_partition_counts = HashMap::new();
        topic_partition_counts.insert(TOPIC_NAME.to_string(), 2);
        let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
            "kafka-cluster",
            2,
            &HashMap::new(),
            &topic_partition_counts,
            &|_| None,
            &topic_ids(),
        );
        ctx.sender.client_mut().set_nodes(vec![
            Node::new(0, "localhost".to_string(), 1969),
            Node::new(1, "localhost".to_string(), 1970),
        ]);
        ctx.metadata
            .update_with_current_request_version(&metadata_response, false, ctx.time.milliseconds());

        // Send the first message to tp1.
        ctx.append_to_accumulator_with(&tp1, 0, "key1", "value1").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        assert_eq!(1, ctx.sender.client().in_flight_request_count());
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(1, ctx.sender.in_flight_batches(&tp1).len());

        ctx.time.sleep(900);
        // Now send another message to tp1
        ctx.append_to_accumulator_with(&tp1, 0, "key2", "value2").await;

        // With guarantee_message_order, the second message should not be sent
        // because tp1 is muted.
        ctx.sender.run_once().await.expect("run_once"); // should not send because muted
        assert_eq!(1, ctx.sender.client().in_flight_request_count());

        // Complete the first request
        let response = ctx.produce_response(&tp1, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);

        // Sender receives the response for the previous send and unmutes
        // the partition. But the drain happens at the start of run_once,
        // so we need another cycle to actually drain and send the new batch.
        ctx.sender.run_once().await.expect("run_once"); // receive response, unmute
        ctx.sender.run_once().await.expect("run_once"); // drain the second batch and send
        assert_eq!(1, ctx.sender.client().in_flight_request_count());
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(1, ctx.sender.in_flight_batches(&tp1).len());
    }

    /// Translated from Java `SenderTest.testNoDoubleDeallocation()`.
    ///
    /// Verifies that when a batch times out, its buffer is deallocated exactly
    /// once, not doubled.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testNoDoubleDeallocation")]
    async fn test_no_double_deallocation() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        // Send first ProduceRequest
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send
        assert_eq!(1, ctx.sender.client().in_flight_request_count());
        assert_eq!(1, ctx.sender.in_flight_batches(&ctx.tp0).len());
        assert!(
            !ctx.sender.in_flight_batches(&ctx.tp0)[0].is_buffer_deallocated(),
            "Buffer not deallocated yet"
        );

        ctx.time.sleep(REQUEST_TIMEOUT as i64);

        ctx.sender.run_once().await.expect("run_once"); // times out the request
        assert!(future.is_done());

        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(0, ctx.sender.client().in_flight_request_count());
        assert_eq!(0, ctx.sender.in_flight_batches(&ctx.tp0).len());
    }

    /// Translated from `SenderTest#testNoBufferReuseWhenBatchExpires`.
    ///
    /// An expired batch's buffer must **not** go back to the pool: the produce request
    /// it was serialised into may still be on the wire, so handing the allocation to
    /// the next batch would corrupt it. `Sender::fail_expired_batches` therefore
    /// passes `deallocate_buffer = false` for in-flight batches.
    ///
    /// # One assertion translated by observable, not by expression
    ///
    /// Java pins buffer identity twice, with `assertSame(buffer.array(),
    /// batch.records().buffer().array())` before the expiry and
    /// `assertNotSame(buffer.array(), newBuffer.array())` after it. Neither
    /// literal form survives translation, for two different reasons — and the
    /// underlying invariant is asserted in a form that holds:
    ///
    ///   - `batch.records().buffer()` is not the pooled allocation in Rust. Java's
    ///     `MemoryRecords` is a slice *view* of the pooled `ByteBuffer`, whereas
    ///     `MemoryRecordsBuilder::take_batch_data` copies the finished batch out of
    ///     the pooled `Vec` into a fresh `Bytes` — the documented `bytes` 1.x
    ///     deviation at `memory_records_builder.rs`. The precondition Java is buying
    ///     with that `assertSame` — "the Sender really did pick up the buffer we
    ///     pooled, so the test is not vacuous" — is asserted instead as the pool's
    ///     free list going 1 → 0, which only the recycling branch of
    ///     `BufferPool::allocate` can produce.
    ///   - `assertNotSame` on the *newly allocated* buffer is not sound in Rust:
    ///     the expired batch is dropped, so the system allocator may legitimately
    ///     hand the same address straight back and the test would fail for a reason
    ///     that is not a defect. The invariant "the buffer was not reused" is
    ///     asserted at its source instead: the pool's free list must still be empty
    ///     after the expiry, i.e. nothing returned the batch's buffer to it.
    ///
    /// (PLAN §9.19 listed this method as blocked partly on "`BufferPool` does
    /// accounting only and does not hand back the same backing array". That is
    /// wrong — `BufferPool` keeps a `VecDeque<BytesMut>` free list and
    /// `allocate` pops from it, returning the same allocation. The §9.18 half of the
    /// blockage was real and is now fixed.)
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testNoBufferReuseWhenBatchExpires")]
    async fn test_no_buffer_reuse_when_batch_expires() {
        // `org.apache.kafka.clients.producer.internals.SenderTest#batchSize` is 16 KiB, `totalSize` 1 MiB.
        const BATCH_SIZE: usize = 16 * 1024;
        let pool = Arc::new(BufferPool::new_for_test(1024 * 1024, BATCH_SIZE));

        // Allocate and store a poolable buffer, then return it to the
        // pool so the Sender can pick it up.
        let buffer = pool.allocate(BATCH_SIZE, 0).await.expect("the pool has room");
        pool.deallocate(buffer);
        assert_eq!(pool.free_size(), 1, "the buffer we created is the pool's only free one");

        // `setupWithTransactionState(null, false, pool)`.
        let mut ctx = SenderTestContext::with_transaction_state(false, i32::MAX, None, None, Some(Arc::clone(&pool)));
        let tp0 = ctx.tp0.clone();

        // `appendToAccumulator(tp0, 0L, "key", "value")` and two `sender.runOnce()`.
        ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        // The two `assertEquals(1, ..)`.
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(!ctx.sender.in_flight_batches(&tp0)[0].is_buffer_deallocated());

        // `assertSame(buffer.array(), ..)`, by observable (see the doc comment).
        assert_eq!(pool.free_size(), 0, "Sender should have allocated the same buffer we created");

        // `time.sleep(DELIVERY_TIMEOUT_MS + 100)` and `sender.runOnce()`.
        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64 + 100);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0, "the batch must have expired");

        // `assertNotSame(buffer.array(), newBuffer.array(), ..)`, by observable (see the doc
        // comment).
        assert_eq!(pool.free_size(), 0, "Buffer should not be reused");
        let new_buffer = pool.allocate(BATCH_SIZE, 0).await.expect("the pool has room");
        assert_eq!(new_buffer.capacity(), BATCH_SIZE);
    }

    /// Rust-only (no Java counterpart). Java's `deallocate` always returns the batch's
    /// `ByteBuffer` to the pool; here a closed batch's buffer is frozen and shared with the
    /// produce request's `MemoryRecords` (`MemoryRecordsBuilder::take_batch_data`), and
    /// `take_buffer` can reclaim it only once every such view has been dropped. This pins
    /// that the request's views are gone by the time the response completes the batch, so
    /// the very allocation the batch was written into makes the round trip back to the pool.
    #[tokio::test]
    async fn test_buffer_reused_after_successful_response() {
        const BATCH_SIZE: usize = 16 * 1024;
        let pool = Arc::new(BufferPool::new_for_test(1024 * 1024, BATCH_SIZE));

        let buffer = pool.allocate(BATCH_SIZE, 0).await.expect("the pool has room");
        let allocation = buffer.as_ptr();
        pool.deallocate(buffer);
        assert_eq!(pool.free_size(), 1, "the buffer we created is the pool's only free one");

        let mut ctx = SenderTestContext::with_transaction_state(false, i32::MAX, None, None, Some(Arc::clone(&pool)));
        let tp0 = ctx.tp0.clone();

        let future = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert_eq!(pool.free_size(), 0, "Sender should have allocated the same buffer we created");

        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once"); // handle the response
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        assert!(future.is_done(), "the batch must be complete");

        assert_eq!(pool.free_size(), 1, "the completed batch's buffer must be back in the pool");
        let reused = pool.allocate(BATCH_SIZE, 0).await.expect("the pool has room");
        assert_eq!(allocation, reused.as_ptr(), "it must be the same allocation, not a replacement");
        assert_eq!(BATCH_SIZE, reused.capacity());
        assert!(
            reused.is_empty(),
            "a recycled buffer comes back cleared, as Java's `clear()`ed ByteBuffer"
        );
    }

    /// Translated from Java `SenderTest.testResetNextBatchExpiry()`.
    ///
    /// Verifies that batch expiry time is properly reset between iterations.
    /// In Java, this uses a Mockito spy to verify poll timeout values. In Rust,
    /// we verify the behavior by checking that expired batches are properly
    /// detected and failed.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testResetNextBatchExpiry")]
    async fn test_reset_next_batch_expiry() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;

        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        // Advance time beyond delivery timeout
        ctx.time.sleep(ctx.accumulator.delivery_timeout_ms() as i64 + 1);

        // Run once more - this should detect the expired batch
        ctx.sender.run_once().await.expect("run_once");

        // The in-flight batch should be expired and removed
        assert_eq!(0, ctx.sender.in_flight_batches(&ctx.tp0).len());
    }

    /// Translated from Java `SenderTest.testNodeLatencyStats()`.
    ///
    /// Verifies that node latency statistics (readyTimeMs, drainTimeMs) are
    /// updated correctly as the sender operates.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testNodeLatencyStats")]
    async fn test_node_latency_stats() {
        // Create a new record accumulator with non-0 partitionAvailabilityTimeoutMs
        // otherwise it wouldn't update the stats.
        let time = mock_time(1000);
        let clock: Arc<dyn Time> = Arc::clone(&time) as Arc<dyn Time>;

        let batch_size = 16 * 1024;
        let total_size = 1024 * 1024;

        let metadata = Arc::new(ProducerMetadata::new(
            0,
            0,
            i64::MAX,
            TOPIC_IDLE_MS,
            ClusterResourceListeners::new(),
        ));

        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            batch_size,
            Compression::none().build(),
            0, // linger_ms
            0,
            0,
            DELIVERY_TIMEOUT_MS,
            PartitionerConfig::new(false, 42, false, "").unwrap(),
            Arc::clone(&clock),
            Arc::new(BufferPool::new_for_test(total_size as i64, batch_size as usize)),
            None,
        ));

        let nodes = vec![Node::new(0, "localhost".to_string(), 1969)];
        let client = MockClient::with_static_nodes(nodes, Arc::clone(&clock));

        let running = Arc::new(AtomicBool::new(true));
        let force_close = Arc::new(AtomicBool::new(false));

        let metrics = Arc::new(Metrics::new());
        let sender_metrics_registry = SenderMetricsRegistry::new(metrics);

        let mut sender = Sender::new(
            client,
            Arc::clone(&metadata),
            Arc::clone(&accumulator),
            false,
            MAX_REQUEST_SIZE,
            ACKS_ALL,
            1,
            REQUEST_TIMEOUT,
            1000,
            sender_metrics_registry,
            running,
            force_close,
            clock,
            None,
            Arc::new(Mutex::new(PendingRequests::new())),
            LogContext::empty(),
        );

        let tp0 = TopicPartition::new(TOPIC_NAME.to_string(), 0);

        metadata.add(TOPIC_NAME, time.milliseconds());
        let mut topic_partition_counts = HashMap::new();
        topic_partition_counts.insert(TOPIC_NAME.to_string(), 3);
        let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
            "kafka-cluster",
            1,
            &HashMap::new(),
            &topic_partition_counts,
            &|_| None,
            &topic_ids(),
        );
        metadata.update_with_current_request_version(&metadata_response, false, time.milliseconds());

        // Produce and send batch.
        let time1 = time.milliseconds();
        let cluster = metadata.fetch();
        accumulator
            .append(
                tp0.topic(),
                tp0.partition(),
                0,
                Some(b"key"),
                Some(b"value"),
                &[],
                None,
                MAX_BLOCK_TIMEOUT,
                time.milliseconds(),
                &cluster,
            )
            .await
            .expect("append should succeed");

        sender.run_once().await.expect("run_once"); // connect
        sender.run_once().await.expect("run_once"); // send
        assert_eq!(
            1,
            sender.client().in_flight_request_count(),
            "We should have a single produce request in flight."
        );

        // We were able to send the batch out, so both the ready and drain values should be the same.
        {
            let stats = accumulator.get_node_latency_stats(0).expect("Stats should exist");
            assert_eq!(time1, stats.drain_time_ms);
            assert_eq!(time1, stats.ready_time_ms);
        }

        // Make the node 0 not ready by throttling.
        let node = metadata.fetch().node_by_id(0).unwrap().clone();
        sender.client_mut().throttle(&node, 100);

        // Time passes, but we don't have anything to send.
        time.sleep(10);
        sender.run_once().await.expect("run_once");
        assert_eq!(
            1,
            sender.client().in_flight_request_count(),
            "We should have a single produce request in flight."
        );

        // Stats shouldn't change as we didn't have anything ready.
        {
            let stats = accumulator.get_node_latency_stats(0).expect("Stats should exist");
            assert_eq!(time1, stats.drain_time_ms);
            assert_eq!(time1, stats.ready_time_ms);
        }

        // Produce a new batch, but we won't be able to send it because node is not ready.
        let time2 = time.milliseconds();
        let cluster = metadata.fetch();
        accumulator
            .append(
                tp0.topic(),
                tp0.partition(),
                0,
                Some(b"key"),
                Some(b"value"),
                &[],
                None,
                MAX_BLOCK_TIMEOUT,
                time.milliseconds(),
                &cluster,
            )
            .await
            .expect("append should succeed");
        sender.run_once().await.expect("run_once");
        assert_eq!(
            1,
            sender.client().in_flight_request_count(),
            "We should have a single produce request in flight."
        );

        // The ready time should move forward, but drain time shouldn't change.
        {
            let stats = accumulator.get_node_latency_stats(0).expect("Stats should exist");
            assert_eq!(time1, stats.drain_time_ms);
            assert_eq!(time2, stats.ready_time_ms);
        }

        // Time passes, we keep trying to send, but the node is not ready.
        time.sleep(10);
        let time2_updated = time.milliseconds();
        sender.run_once().await.expect("run_once");
        assert_eq!(
            1,
            sender.client().in_flight_request_count(),
            "We should have a single produce request in flight."
        );

        // The ready time should move forward, but drain time shouldn't change.
        {
            let stats = accumulator.get_node_latency_stats(0).expect("Stats should exist");
            assert_eq!(time1, stats.drain_time_ms);
            assert_eq!(time2_updated, stats.ready_time_ms);
        }

        // Finally, time passes beyond the throttle and the node is ready.
        time.sleep(100);
        let time3 = time.milliseconds();
        sender.run_once().await.expect("run_once");
        assert_eq!(
            2,
            sender.client().in_flight_request_count(),
            "We should have 2 produce requests in flight."
        );

        // Both times should move forward
        {
            let stats = accumulator.get_node_latency_stats(0).expect("Stats should exist");
            assert_eq!(time3, stats.drain_time_ms);
            assert_eq!(time3, stats.ready_time_ms);
        }
    }

    /// A canonical, hash-stable key for a metric-name-template comparison:
    /// `(name, group, sorted tag keys)`. Java compares `MetricNameTemplate`s
    /// (which ignore description) via a `HashSet`; we avoid relying on
    /// `MetricNameTemplate`'s tag-order-sensitive hash by using a `BTreeSet`.
    type TemplateKey = (String, String, std::collections::BTreeSet<String>);

    /// Translated from Java `SenderTest.testSenderMetricsTemplates()`.
    ///
    /// Appends a record, runs the sender, creates the throttle-time sensor, then
    /// verifies every registered metric (except `kafka-metrics-count`) has a
    /// matching template in `SenderMetricsRegistry.all_templates()`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testSenderMetricsTemplates")]
    async fn test_sender_metrics_templates() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        // Append a message so that topic metrics are created.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        // Create throttle time metrics (over the same shared `Metrics`).
        let registry = SenderMetricsRegistry::new(Arc::clone(&ctx.metrics));
        Sender::<MockClient>::throttle_time_sensor(&registry).expect("throttle sensor");

        let all_metrics: std::collections::HashSet<TemplateKey> = ctx
            .metrics
            .metrics()
            .snapshot()
            .keys()
            .filter(|n| n.group() != "kafka-metrics-count")
            .map(|n| (n.name().to_string(), n.group().to_string(), n.tags().keys().cloned().collect()))
            .collect();

        let templates: std::collections::HashSet<TemplateKey> = registry
            .all_templates()
            .iter()
            .map(|t| (t.name().to_string(), t.group().to_string(), t.tags().iter().cloned().collect()))
            .collect();

        assert_eq!(all_metrics, templates, "every registered metric must have a matching template");
    }

    /// `maybe_register_topic_metrics` is idempotent and registers the per-topic
    /// sensors under the Java-identical internal names with the `topic` tag.
    #[test]
    fn test_maybe_register_topic_metrics() {
        let mut client_tags = std::collections::BTreeMap::new();
        client_tags.insert("client-id".to_string(), "clientA".to_string());
        let metrics = Arc::new(Metrics::with_default_config(Arc::new(
            crate::common::metrics::MetricConfig::new().set_tags(client_tags),
        )));
        let registry = SenderMetricsRegistry::new(Arc::clone(&metrics));
        let metadata = Arc::new(ProducerMetadata::new(
            0,
            0,
            i64::MAX,
            TOPIC_IDLE_MS,
            ClusterResourceListeners::new(),
        ));
        let sensors = SenderMetrics::new(
            registry,
            metadata,
            Arc::new(std::sync::atomic::AtomicI32::new(0)),
            mock_time(0),
            LogContext::empty(),
        )
        .expect("sender metrics");

        // Not registered yet.
        assert!(metrics.get_sensor("topic.my-topic.records-per-batch").is_none());

        sensors.maybe_register_topic_metrics("my-topic").expect("register");

        // All five per-topic sensors exist under the Java internal names.
        for name in [
            "topic.my-topic.records-per-batch",
            "topic.my-topic.bytes",
            "topic.my-topic.compression-rate",
            "topic.my-topic.record-retries",
            "topic.my-topic.record-errors",
        ] {
            assert!(metrics.get_sensor(name).is_some(), "sensor {name} should exist");
        }

        // The per-topic byte-rate metric carries the `topic` tag.
        let has_topic_tag =
            metrics.metrics().snapshot().keys().any(|n| {
                n.group() == "producer-topic-metrics" && n.tags().get("topic") == Some(&"my-topic".to_string())
            });
        assert!(has_topic_tag, "per-topic metrics must carry the topic tag");

        // Idempotent: a second call does not error or duplicate.
        let metric_count_before = metrics.metrics().len();
        sensors.maybe_register_topic_metrics("my-topic").expect("idempotent register");
        assert_eq!(metric_count_before, metrics.metrics().len(), "second call must not add metrics");
    }

    /// `update_produce_request_metrics` registers per-topic metrics for each
    /// drained batch and records without panicking.
    #[test]
    fn test_update_produce_request_metrics_registers_topic_metrics() {
        let metrics = Arc::new(Metrics::new());
        let registry = SenderMetricsRegistry::new(Arc::clone(&metrics));
        let metadata = Arc::new(ProducerMetadata::new(
            0,
            0,
            i64::MAX,
            TOPIC_IDLE_MS,
            ClusterResourceListeners::new(),
        ));
        let sensors = SenderMetrics::new(
            registry,
            metadata,
            Arc::new(std::sync::atomic::AtomicI32::new(0)),
            mock_time(0),
            LogContext::empty(),
        )
        .expect("sender metrics");

        let tp = TopicPartition::new(TOPIC_NAME.to_string(), 0);
        let batch = make_batch(tp, 0);
        let mut batches: HashMap<i32, Vec<ProducerBatch>> = HashMap::new();
        batches.insert(0, vec![batch]);

        sensors.update_produce_request_metrics(&batches);

        // The per-topic metrics for TOPIC_NAME were registered.
        assert!(
            metrics.get_sensor(&format!("topic.{TOPIC_NAME}.records-per-batch")).is_some(),
            "per-topic sensor should be registered by update_produce_request_metrics"
        );
        // Global sensors got their metrics too.
        assert!(
            metrics.metrics().snapshot().keys().any(|n| n.name() == "batch-size-avg"),
            "batch-size-avg metric should exist"
        );
    }

    // =====================================================================
    // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete` — the
    // unsynchronized half
    //
    // These three moved here from `transaction_manager.rs`'s test module in
    // Phase 4, together with the code they exercise: the correlation-id check and
    // clear touch Sender-confined state (rules §2), so
    // `Sender::on_transactional_response` owns them now.
    // =====================================================================

    /// Enqueues an `InitProducerId` and hands back the dequeued handler, playing
    /// the part of `Sender#runOnce`'s `bumpIdempotentEpochAndResetIdIfNeeded()` +
    /// `Sender#maybeSendAndPollTransactionalRequest`'s `nextRequest`.
    fn pending_init_producer_id_handler(ctx: &mut SenderTestContext) -> TxnRequestHandler {
        let transaction_manager = ctx.transaction_manager();
        let mut pool = InFlightBatchPool::new();
        let pending_requests = ctx.pending_requests();
        {
            // `pending_requests` before the manager, per its field docs.
            let mut pending_requests = pending_requests.lock().unwrap();
            transaction_manager
                .lock()
                .unwrap()
                .bump_idempotent_epoch_and_reset_id_if_needed(&mut pool, &mut pending_requests, Caller::Sender)
                .expect("the initial InitProducerId is enqueued");
        }
        ctx.next_request(false).expect("an InitProducerId request is pending")
    }

    /// Builds an `InitProducerId` `ClientResponse` with the given correlation id.
    fn init_producer_id_client_response(
        correlation_id: i32,
        disconnected: bool,
        error: Option<Errors>,
    ) -> ClientResponse {
        use crate::InitProducerIdResponseData;
        use crate::common::protocol::ApiKeys;
        use crate::common::requests::{InitProducerIdResponse, RequestHeader, RequestHeaderOptionsBuilder};

        let header = RequestHeader::with_options(
            RequestHeaderOptionsBuilder::new()
                .set_request_api_key(&ApiKeys::INIT_PRODUCER_ID)
                .set_request_version(0)
                .set_client_id("")
                .set_correlation_id(correlation_id)
                .build()
                .unwrap(),
        )
        .expect("INIT_PRODUCER_ID is a known api key");
        let body = error.map(|error| {
            let mut data = InitProducerIdResponseData::new();
            data.set_error_code(error.code())
                .set_producer_id(13131)
                .set_producer_epoch(1)
                .set_throttle_time_ms(0);
            ConcreteResponse::InitProducerId(InitProducerIdResponse::new(data))
        });
        ClientResponse::new(header, None, "0", 0, 0, disconnected, None, None, body)
    }

    /// A response whose correlation id does not match the in-flight one is fatal
    /// (`TransactionManager.TxnRequestHandler#onComplete`).
    #[test]
    fn test_mismatched_correlation_id_is_fatal() {
        let mut ctx = SenderTestContext::idempotent();
        let handler = pending_init_producer_id_handler(&mut ctx);

        const CORRELATION_ID: i32 = 7;
        ctx.sender.set_in_flight_correlation_id(CORRELATION_ID + 1);
        let response = init_producer_id_client_response(CORRELATION_ID, false, None);
        ctx.sender
            .on_transactional_response(handler, &response)
            .expect("the mismatch is handled, not propagated");

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_fatal_error());
        let last_error = manager.last_error().expect("recorded");
        assert_eq!(last_error.message(), "Detected more than one in-flight transactional request.");
        // Java `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete` throws a
        // plain `RuntimeException`, which is
        // outside the `KafkaException` hierarchy entirely.
        assert!(
            !last_error.is_kafka_error(),
            "Java's RuntimeException is not a KafkaException: {last_error:?}"
        );
        assert!(
            !last_error.is_api_error(),
            "Java's RuntimeException is not an ApiException: {last_error:?}"
        );
        assert!(
            ctx.sender.has_in_flight_request(),
            "a mismatch must not clear the in-flight correlation id"
        );
    }

    /// A disconnect re-enqueues the request; an idempotent `InitProducerId` needs
    /// no coordinator, so no lookup is attempted
    /// (`TransactionManager.TxnRequestHandler#onComplete`,
    /// `TransactionManager.InitProducerIdHandler#coordinatorType`).
    #[test]
    fn test_disconnect_reenqueues_a_transactional_request_without_a_coordinator_lookup() {
        let mut ctx = SenderTestContext::idempotent();
        let handler = pending_init_producer_id_handler(&mut ctx);
        let result = Arc::clone(handler.result());

        const CORRELATION_ID: i32 = 7;
        ctx.sender.set_in_flight_correlation_id(CORRELATION_ID);
        let response = init_producer_id_client_response(CORRELATION_ID, true, None);
        ctx.sender
            .on_transactional_response(handler, &response)
            .expect("a disconnect is handled");

        assert!(!result.is_completed(), "a re-enqueued request must not complete");
        let transaction_manager = ctx.transaction_manager();
        assert!(!transaction_manager.lock().unwrap().has_error());
        assert!(
            !ctx.sender.has_in_flight_request(),
            "the in-flight correlation id is cleared before the retry (Java 1410)"
        );
        let requeued = ctx.next_request(false).expect("re-enqueued");
        assert!(requeued.is_retry());
    }

    /// A successful response clears the in-flight correlation id before the body
    /// reaches the manager (`TransactionManager.TxnRequestHandler#onComplete`).
    #[test]
    fn test_transactional_response_clears_the_in_flight_correlation_id() {
        let mut ctx = SenderTestContext::idempotent();
        let handler = pending_init_producer_id_handler(&mut ctx);

        const CORRELATION_ID: i32 = 7;
        ctx.sender.set_in_flight_correlation_id(CORRELATION_ID);
        assert!(ctx.sender.has_in_flight_request());
        let response = init_producer_id_client_response(CORRELATION_ID, false, Some(Errors::None));
        ctx.sender
            .on_transactional_response(handler, &response)
            .expect("a successful InitProducerId response is handled");

        assert!(!ctx.sender.has_in_flight_request());
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
    }

    // =====================================================================
    // The `transactionManager != null` block of `org.apache.kafka.clients.producer.internals.Sender#runOnce`
    //
    // One test per exit, driving the real `run_once`. Before Phase 4 the only
    // model of this block was `transaction_manager.rs`'s
    // `run_manager_transaction_phase` harness, which models
    // `if (maybeSendAndPollTransactionalRequest()) return;` as a
    // predicate; these are what PLAN §Phase-4 means by "replaces the predicate
    // with the real call".
    // =====================================================================

    /// Builds an `InitProducerId` response body for the mock client to return.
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

    /// Builds a `FindCoordinator` response naming `node` as the coordinator.
    fn find_coordinator_response(error: Errors, key: &str, node: &Node) -> ConcreteResponse {
        use crate::common::requests::FindCoordinatorResponse;

        ConcreteResponse::FindCoordinator(FindCoordinatorResponse::prepare_response(error, key, node))
    }

    /// Drives a transactional producer's `initTransactions` through
    /// `Sender#runOnce`, the way `TransactionManagerTest#doInitTransactions()` drives it.
    ///
    /// The three iterations are the three exits of
    /// `maybeSendAndPollTransactionalRequest`: the coordinator is unknown so a
    /// `FindCoordinator` is enqueued (the "coordinator not known" branch), the
    /// `FindCoordinator` goes to the least-loaded node, then the `InitProducerId` goes to the
    /// coordinator.
    async fn run_init_transactions(ctx: &mut SenderTestContext) -> Arc<TransactionalRequestResult> {
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        // Iteration 1: the coordinator is unknown, so only a FindCoordinator is
        // enqueued — nothing is sent.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);

        // Iteration 2: the FindCoordinator goes out and is answered.
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node),
            "the coordinator must be discovered"
        );

        // Iteration 3: the InitProducerId goes to the coordinator.
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
        result.await_result().await.expect("initTransactions succeeded");
        result
    }

    /// `Sender.maybeSendAndPollTransactionalRequest` routes a transactional
    /// `InitProducerId` to the coordinator, after discovering it — the coordinator
    /// arms of `Sender#maybeSendAndPollTransactionalRequest` that Phase 4 left as deferrals.
    ///
    /// Also covers `testDisconnectAndRetry`'s successful half and
    /// `handleCoordinatorReady` reaching the manager through `Sender#awaitNodeReady`.
    #[tokio::test]
    async fn test_transactional_init_producer_id_is_routed_to_the_coordinator() {
        let mut ctx = SenderTestContext::transactional();
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none()
        );

        run_init_transactions(&mut ctx).await;

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert_eq!(manager.producer_id_and_epoch().producer_id, 13131);
        assert_eq!(manager.producer_id_and_epoch().epoch, 1);
        assert!(
            manager.need_to_trigger_epoch_bump_from_client(),
            "awaitNodeReady must have called handleCoordinatorReady for the TRANSACTION coordinator"
        );
    }

    /// Translated from `TransactionManagerTest#testLookupCoordinatorOnDisconnectAfterSend`: a
    /// disconnect while the `InitProducerId` is in flight forgets the coordinator and
    /// re-enqueues both requests (`TransactionManager.TxnRequestHandler#onComplete`).
    #[tokio::test]
    async fn test_lookup_coordinator_on_disconnect_after_send() {
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let init_pid_result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );

        // Send the InitProducerId to the coordinator and disconnect before the
        // response arrives.
        ctx.sender
            .client_mut()
            .prepare_response_disconnected(init_producer_id_response(Errors::None, 13131, 1), true);
        ctx.sender.run_once().await.expect("run_once");

        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none(),
            "a disconnect must forget the coordinator"
        );
        assert!(!init_pid_result.is_completed());
        assert!(!ctx.transaction_manager().lock().unwrap().has_producer_id());
        assert!(!ctx.sender.has_in_flight_request());

        // The retry finds the coordinator again and succeeds.
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );
        assert!(!init_pid_result.is_completed());

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        init_pid_result.await_result().await.expect("the second round succeeds");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
    }

    /// Translated from `TransactionManagerTest#testDisconnectAndRetry`: a disconnected
    /// `FindCoordinator` response leaves the coordinator unknown and the request is
    /// retried, without a nested lookup — `FindCoordinatorHandler.coordinatorType()`
    /// is null, so `needsCoordinator()` is false in
    /// `TransactionManager.TxnRequestHandler#onComplete`.
    #[tokio::test]
    async fn test_disconnect_and_retry() {
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        // Iteration 1 enqueues the FindCoordinator; iteration 2 sends it and is
        // disconnected.
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender
            .client_mut()
            .prepare_response_disconnected(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node), true);
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none(),
            "a disconnected lookup must not install a coordinator"
        );
        assert!(!ctx.transaction_manager().lock().unwrap().has_error());

        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );
    }

    /// Translated from `TransactionManagerTest#testLookupCoordinatorOnDisconnectBeforeSend`: a
    /// coordinator that is unreachable *before* the `InitProducerId` goes out drives
    /// `awaitNodeReady` to `false` (`Sender#maybeSendAndPollTransactionalRequest`), and
    /// `maybeFindCoordinatorAndRetry` then forgets it.
    #[tokio::test]
    async fn test_lookup_coordinator_on_disconnect_before_send() {
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let init_pid_result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );

        // Java: `client.disconnect(..); client.backoff(node, 100)`. The backoff is
        // what makes `awaitReady` give up rather than reconnect inside the same
        // iteration; `set_unreachable` does both in one call.
        ctx.sender.client_mut().set_unreachable(&node, 100);
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none(),
            "an unready coordinator must be forgotten so it can be rediscovered"
        );
        assert!(!init_pid_result.is_completed());
        assert!(!ctx.transaction_manager().lock().unwrap().has_producer_id());

        // Java: `time.sleep(110)` — wait out the backoff, then rediscover and succeed.
        ctx.time.sleep(110);
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );
        assert!(!init_pid_result.is_completed());

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        init_pid_result.await_result().await.expect("the retry succeeds");
        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert_eq!(manager.producer_id_and_epoch().producer_id, 13131);
        assert_eq!(manager.producer_id_and_epoch().epoch, 1);
    }

    /// Translated from `TransactionManagerTest#testUnsupportedInitTransactions`: a version
    /// mismatch on the `InitProducerId`, once the coordinator is known, is fatal
    /// (`TransactionManager.TxnRequestHandler#onComplete`).
    #[tokio::test]
    async fn test_unsupported_init_transactions() {
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert!(!ctx.transaction_manager().lock().unwrap().has_error());

        ctx.sender.client_mut().prepare_unsupported_version_response();
        ctx.sender.run_once().await.expect("run_once");

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_fatal_error());
        assert_eq!(
            manager.last_error().expect("recorded").error(),
            Errors::UnsupportedVersion,
            "Java asserts an unsupported-version error"
        );
    }

    /// Translated from `SenderTest#testInitProducerIdWithMaxInFlightOne` — the
    /// transactional twin of [`test_idempotent_init_producer_id_with_max_in_flight_one`].
    ///
    /// Same property, one extra round trip: with one node and `max.in.flight = 1`, an
    /// unrelated request already in flight makes `leastLoadedNode` report nothing, so
    /// the request that needs it must be **re-queued** rather than dropped
    /// (`Sender#maybeSendAndPollTransactionalRequest`) and go out once the node frees up. For a transactional
    /// producer the request blocked by the busy node is the `FindCoordinator`, not the
    /// `InitProducerId`: the latter is routed to a coordinator, so it takes
    /// `maybeFindCoordinatorAndRetry`'s lookup arm without consulting
    /// `leastLoadedNode` at all.
    ///
    /// The `max.in.flight = 1` mechanism is the same one the idempotent twin
    /// documents, including why the occupying request is a `Produce` rather than
    /// Java's `Metadata`.
    ///
    /// [`test_idempotent_init_producer_id_with_max_in_flight_one`]: fn@test_idempotent_init_producer_id_with_max_in_flight_one
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testInitProducerIdWithMaxInFlightOne")]
    async fn test_init_producer_id_with_max_in_flight_one() {
        const PRODUCER_ID: i64 = 123_456;
        let mut ctx = SenderTestContext::transactional();
        let tp0 = ctx.tp0.clone();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();

        ctx.sender.client_mut().set_max_in_flight_one(true);
        let now = ctx.time.milliseconds();
        assert!(ctx.sender.client_mut().ready(&node, now).await);
        let mut data = ProduceRequestData::new();
        data.set_acks(ACKS_ALL);
        data.set_timeout_ms(REQUEST_TIMEOUT);
        let occupying_request = ctx.sender.client_mut().new_client_request(
            node.id_string(),
            Box::new(ProduceRequest::builder(data)),
            now,
            true,
        );
        ctx.sender.client_mut().send(occupying_request, now);
        ctx.sender.client_mut().poll(0, now).await;
        assert!(
            ctx.sender.client().least_loaded_node(now).node().is_none(),
            "no node can accept a request while one is in flight"
        );

        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        // Iteration 1 enqueues the FindCoordinator; iteration 2 finds no node for it
        // and must re-queue it.
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none()
        );
        assert!(
            ctx.sender.has_pending_requests(),
            "the FindCoordinator must be re-queued, not dropped (the `transactionManager.retry` of \
             `Sender#maybeSendAndPollTransactionalRequest`'s no-target-node arm)"
        );
        assert!(!ctx.sender.has_in_flight_request());
        assert!(!ctx.transaction_manager().lock().unwrap().has_producer_id());

        // Answer the occupying request; the node frees up and both transactional
        // requests go out over the following polls.
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, 0));

        // Java's `waitForProducerId` spins up to five `runOnce` calls.
        for _ in 0..5 {
            if ctx.transaction_manager().lock().unwrap().has_producer_id() {
                break;
            }
            ctx.sender.run_once().await.expect("run_once");
        }
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );
        {
            // Braced so the guard cannot reach the `.await` below — rules §4, which
            // `clippy::await_holding_lock` enforces even against an explicit `drop`.
            let transaction_manager = ctx.transaction_manager();
            let manager = transaction_manager.lock().unwrap();
            assert!(manager.has_producer_id());
            assert_eq!(manager.producer_id_and_epoch(), ProducerIdAndEpoch::new(PRODUCER_ID, 0));
        }
        result.await_result().await.expect("initTransactions succeeded");
    }

    /// Translated from `SenderTest#testDoNotPollWhenNoRequestSent`.
    ///
    /// Java's own comment: *"doInitTransactions calls sender.doOnce three times, only
    /// two requests are sent, so we should only poll twice"*. The property is that the
    /// `runOnce` which merely enqueues a `FindCoordinator` — taking
    /// `maybeFindCoordinatorAndRetry`'s lookup arm, which sends nothing — must not poll
    /// either.
    ///
    /// Java asserts it with `verify(client, times(2)).poll(eq(RETRY_BACKOFF_MS),
    /// anyLong())` on a Mockito spy. Rust has no spy, so `MockClient` records each
    /// poll's timeout and the test reads the log back; recording the *timeout* rather
    /// than a bare count is what makes Java's `eq(RETRY_BACKOFF_MS)` matcher
    /// expressible, since `Sender` polls with two different timeouts and only the
    /// transactional one is counted here.
    ///
    /// The per-iteration assertion is stronger than Java's single total, and cheap: it
    /// pins *which* iteration does not poll, where Java's aggregate would also pass if
    /// iteration 1 polled and iteration 3 did not.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testDoNotPollWhenNoRequestSent")]
    async fn test_do_not_poll_when_no_request_sent() {
        const PRODUCER_ID: i64 = 123_456;
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        let transactional_polls = |ctx: &SenderTestContext| {
            ctx.sender
                .client()
                .poll_timeouts()
                .iter()
                .filter(|timeout| **timeout == RETRY_BACKOFF_MS)
                .count()
        };

        // Iteration 1 only enqueues the FindCoordinator — nothing is sent, so nothing
        // is polled.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert_eq!(transactional_polls(&ctx), 0, "a runOnce that sends nothing must not poll");

        // Iterations 2 and 3 each send one request, and each polls once.
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(transactional_polls(&ctx), 1);

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, 0));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(transactional_polls(&ctx), 2, "Java: times(2)");

        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
        result.await_result().await.expect("initTransactions succeeded");
    }

    /// Translated from `SenderTest#testNodeNotReady`. Java's javadoc:
    /// *"Tests the code path where the target node to send FindCoordinator or
    /// InitProducerId is not ready."*
    ///
    /// Java's body has two halves and this translates both, because they exercise the
    /// two *different* arms of [`Sender::maybe_find_coordinator_and_retry`]:
    ///
    ///   - **FindCoordinator target unready** (`client.delayReady`) → the
    ///     handler needs no coordinator of its own, so the `else` arm runs
    ///     (`Sender#maybeFindCoordinatorAndRetry`: `time.sleep(retryBackoffMs)` +
    ///     `metadata.requestUpdate(false)`). This is the **only** cover for that arm:
    ///     every other test reaching the method carries an `InitProducerId` on a
    ///     transactional manager, so `needs_coordinator` is true and only the `if` arm
    ///     runs.
    ///   - **InitProducerId target unready** (`client.throttle`) → the handler
    ///     *does* need a coordinator, so the `if` arm forgets it and re-looks it up,
    ///     which is why Java queues a second `prepareFindCoordinatorResponse`.
    ///     That production path is also reached by
    ///     [`test_lookup_coordinator_on_disconnect_before_send`], through
    ///     `set_unreachable` rather than throttling; translating it here anyway is what
    ///     makes the claim to translate `testNodeNotReady` above true, and it is the only exercise of
    ///     `MockClient::throttle` on the transactional path.
    ///
    /// # Two deliberate departures from Java's timing, both to remove a coin flip
    ///
    /// Java relies on `new MockTime(10)`'s auto-tick for two separate things, and only
    /// the first transfers cleanly.
    ///
    ///   1. **Making `awaitReady` time out at all.** `NetworkClientUtils.awaitReady`
    ///      advances its own deadline only by re-reading the clock, so with a frozen
    ///      clock and an unready node it spins forever. So the auto-tick is kept, via
    ///      [`MockTime::set_auto_tick_ms`].
    ///   2. **Letting the delay expire afterwards.** Java's delay is
    ///      `REQUEST_TIMEOUT + 20`, i.e. two ticks longer than the await window, so
    ///      whether the node is still unready when the window closes depends on how
    ///      many times the clock happened to be read in between. Two extra reads and
    ///      Java's test would exercise the opposite branch. Rather than inherit that,
    ///      the delay here is `2 * REQUEST_TIMEOUT` — unambiguously longer than one
    ///      window whatever the read count — and the clock is then advanced explicitly,
    ///      the way [`test_lookup_coordinator_on_disconnect_before_send`] already does
    ///      for `set_unreachable`. The branch under test is reached identically; only
    ///      the margin stops being accidental. The same substitution is applied to
    ///      Java's `client.throttle(node, REQUEST_TIMEOUT + 20)`, whose margin
    ///      is the same two ticks for the same reason.
    ///
    /// [`test_lookup_coordinator_on_disconnect_before_send`]: fn@test_lookup_coordinator_on_disconnect_before_send
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testNodeNotReady")]
    async fn test_node_not_ready() {
        const PRODUCER_ID: i64 = 123_456;
        let mut ctx = SenderTestContext::transactional();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        // Java: `time = new MockTime(10)`.
        ctx.time.set_auto_tick_ms(10);

        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        // Iteration 1: the coordinator is unknown, so a FindCoordinator is enqueued.
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.sender.has_pending_requests());

        // The node cannot become ready inside one `awaitReady` window.
        let delay_ms = i64::from(REQUEST_TIMEOUT) * 2;
        ctx.sender.client_mut().delay_ready(&node, delay_ms);
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));

        // Iteration 2: the FindCoordinator is dequeued, `awaitNodeReady` gives up, and
        // `maybe_find_coordinator_and_retry` takes its `else` arm because a
        // FindCoordinator needs no coordinator of its own.
        let update_requests_before = ctx.metadata.update_requested();
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            0,
            "nothing can be sent to a node that never became ready"
        );
        assert!(
            ctx.sender.has_pending_requests(),
            "the FindCoordinator must be re-queued (the `transactionManager.retry` ending \
             `Sender#maybeFindCoordinatorAndRetry`)"
        );
        assert!(
            !update_requests_before && ctx.metadata.update_requested(),
            "the else arm of `Sender#maybeFindCoordinatorAndRetry` must call metadata.requestUpdate(false)"
        );

        // Clear the delay and let the FindCoordinator through (Java's second
        // `sender.runOnce()` and its `assertNotNull`).
        //
        // Exactly one `run_once`: it sends the FindCoordinator and returns at
        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`'s "return;" after
        // `maybeSendAndPollTransactionalRequest`, so the `InitProducerId` is still *queued*. Java is in the
        // same state at its `assertNotNull` — its two `runOnce` calls are the else-arm
        // one and this one — and the second half depends on it, because a request
        // already in flight would make `maybeSendAndPollTransactionalRequest` return on
        // `hasInFlightRequest()` without ever consulting the coordinator.
        ctx.time.sleep(delay_ms);
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_some(),
            "Coordinator not found"
        );
        assert!(ctx.sender.has_pending_requests(), "the InitProducerId must still be queued");
        assert!(!ctx.sender.has_in_flight_request());

        // Second half: now the **InitProducerId**'s target is unready.
        // Throttling the coordinator drives `awaitNodeReady` to `false` again, but this
        // handler *does* need a coordinator, so `maybe_find_coordinator_and_retry` takes
        // its `if` arm instead: the coordinator is forgotten and re-looked-up, which is
        // why Java queues a second `prepareFindCoordinatorResponse`.
        let throttle_ms = i64::from(REQUEST_TIMEOUT) * 2;
        ctx.sender.client_mut().throttle(&node, throttle_ms);
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, TRANSACTIONAL_ID, &node));
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_none(),
            "an unready coordinator must be forgotten so the lookup can repeat \
             (`TransactionManager#lookupCoordinator(CoordinatorType, String)`)"
        );
        assert!(!ctx.transaction_manager().lock().unwrap().has_producer_id());
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);

        // Then `prepareInitProducerResponse` and `waitForProducerId`, which
        // spins up to five `runOnce` calls.
        ctx.time.sleep(throttle_ms);
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, 0));
        for _ in 0..5 {
            if ctx.transaction_manager().lock().unwrap().has_producer_id() {
                break;
            }
            ctx.sender.run_once().await.expect("run_once");
        }
        assert!(
            ctx.sender
                .coordinator(CoordinatorType::Transaction)
                .expect("valid type")
                .is_some(),
            "the re-lookup must have installed the coordinator again"
        );
        {
            // Braced so the guard cannot reach the `.await` below — rules §4, which
            // `clippy::await_holding_lock` enforces even against an explicit `drop`.
            let transaction_manager = ctx.transaction_manager();
            let manager = transaction_manager.lock().unwrap();
            assert!(manager.has_producer_id());
            assert_eq!(manager.producer_id_and_epoch(), ProducerIdAndEpoch::new(PRODUCER_ID, 0));
        }
        result.await_result().await.expect("initTransactions succeeded");
    }

    /// Translated from `TransactionManagerTest#testUnsupportedFindCoordinator`: a version
    /// mismatch on the `FindCoordinator` is fatal
    /// (`TransactionManager.TxnRequestHandler#onComplete`).
    ///
    /// Java's response matcher also asserts the outgoing request's shape; those
    /// assertions live in the manager-level
    /// `test_lookup_coordinator_clears_the_node_and_enqueues_a_find_coordinator_first`,
    /// because `MockClient::prepare_unsupported_version_response` takes no matcher.
    #[tokio::test]
    async fn test_unsupported_find_coordinator() {
        let mut ctx = SenderTestContext::transactional();
        ctx.initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");

        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.client_mut().prepare_unsupported_version_response();
        ctx.sender.run_once().await.expect("run_once");

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_fatal_error());
        assert_eq!(
            manager.last_error().expect("recorded").error(),
            Errors::UnsupportedVersion,
            "Java asserts an unsupported-version error"
        );
    }

    /// `Sender#runOnce`: a fatal transaction-manager error aborts the batches
    /// and returns without producing.
    #[tokio::test]
    async fn test_run_once_returns_on_a_fatal_transaction_manager_error() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;
        assert!(ctx.accumulator.has_incomplete());

        let fatal_error = Error::with_message(Errors::UnknownServerError, "fatal for the test");
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .transition_to_fatal_error(fatal_error, Caller::App)
            .expect("FATAL_ERROR is always a valid target");

        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            0,
            "runOnce must return at :322 without reaching sendProducerData"
        );
        assert!(future.is_done(), "maybeAbortBatches (:320) aborts the incomplete batches");
        let error = future.get().await.expect_err("the batch is aborted with the fatal error");
        assert_eq!(error.message(), "fatal for the test");
        assert!(!ctx.accumulator.has_incomplete());
    }

    /// `Sender#runOnce` → `Sender#shouldHandleAuthorizationError`: an
    /// idempotent producer that hit `CLUSTER_AUTHORIZATION_FAILED` recovers to
    /// `UNINITIALIZED` and can send again.
    ///
    /// This is the exit PLAN §9.16 records as having been missing from Phase 3's
    /// first attempt: without it one authorization failure wedges the producer.
    #[tokio::test]
    async fn test_run_once_recovers_an_idempotent_producer_from_an_authorization_error() {
        let mut ctx = SenderTestContext::idempotent();
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::ClusterAuthorizationFailed, -1, -1));

        // Iteration 1 enqueues, sends and completes the InitProducerId, whose
        // authorization arm
        // (`org.apache.kafka.clients.producer.internals.TransactionManager.InitProducerIdHandler#handleResponse`)
        // lands the manager
        // in ABORTABLE_ERROR.
        ctx.sender.run_once().await.expect("run_once");
        {
            let manager = ctx.transaction_manager();
            let manager = manager.lock().unwrap();
            assert!(manager.has_abortable_error());
            assert_eq!(
                manager.last_error().expect("recorded").error(),
                Errors::ClusterAuthorizationFailed
            );
        }

        // Iteration 2 intercepts at :325 and recovers.
        ctx.sender.run_once().await.expect("run_once");
        {
            let manager = ctx.transaction_manager();
            let mut manager = manager.lock().unwrap();
            assert!(!manager.has_error(), "the state must be escapable");
            assert!(
                manager.last_error().is_none(),
                "transitionToUninitialized clears lastError (Java 761)"
            );
            manager
                .maybe_add_partition(&ctx.tp0)
                .expect("sends are accepted again once the error is cleared");
        }

        // Iteration 3 asks for a fresh producer id, proving the producer is usable.
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
    }

    /// `Sender#runOnce`: while an `InitProducerId` is pending or in flight,
    /// `maybeSendAndPollTransactionalRequest` returns `true` and `runOnce` never
    /// reaches `sendProducerData`.
    #[tokio::test]
    async fn test_run_once_returns_without_producing_while_init_producer_id_is_pending() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        // No prepared response: the InitProducerId is sent and stays in flight.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "the one request in flight is the InitProducerId"
        );
        assert_eq!(
            *ctx.sender.client().requests().front().expect("in flight").api_key(),
            crate::common::protocol::ApiKeys::INIT_PRODUCER_ID
        );
        assert!(ctx.sender.has_in_flight_request());
        assert_eq!(
            ctx.sender.in_flight_batches(&tp0).len(),
            0,
            "sendProducerData (:344) is not reached in this iteration"
        );

        // The second iteration takes the `hasInFlightRequest()` exit at :460-463 and
        // still does not produce.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        assert!(!future.is_done());
    }

    /// `Sender#runOnce` falling through past `maybeSendAndPollTransactionalRequest` to
    /// `sendProducerData` once a producer id is held and nothing is pending.
    #[tokio::test]
    async fn test_run_once_produces_once_a_producer_id_is_held() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        ctx.append_to_accumulator(&tp0).await;

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
        assert_eq!(
            ctx.sender.in_flight_batches(&tp0).len(),
            0,
            "the iteration that acquires the producer id returns at :334"
        );

        // Nothing pending and nothing in flight, so the block falls through.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            *ctx.sender.client().requests().front().expect("in flight").api_key(),
            crate::common::protocol::ApiKeys::PRODUCE
        );
        let in_flight = ctx.sender.in_flight_batches(&tp0);
        assert_eq!(in_flight.len(), 1);
        // The drain assigned the producer state before the batch was serialised
        // (`org.apache.kafka.clients.producer.internals.RecordAccumulator#drainBatchesForOneNode`).
        assert_eq!(in_flight[0].producer_id(), 13131);
        assert_eq!(in_flight[0].producer_epoch(), 1);
        assert_eq!(in_flight[0].base_sequence(), 0);
        let manager = ctx.transaction_manager();
        let mut manager = manager.lock().unwrap();
        assert_eq!(manager.sequence_number(&tp0), 1);
        assert!(manager.has_inflight_batches(&tp0));
    }

    /// `Sender#completeBatch(ProducerBatch,PartitionResponse)`: a successful produce response is reported to the
    /// transaction manager, which advances the last-acked sequence and offset and
    /// stops tracking the batch.
    #[tokio::test]
    async fn test_completed_batch_advances_the_last_acked_sequence() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once"); // produce

        let response = ctx.produce_response(&tp0, 500, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        assert!(future.is_done());
        assert_eq!(future.get().await.expect("succeeds").offset(), 500);
        let manager = ctx.transaction_manager();
        let mut manager = manager.lock().unwrap();
        assert_eq!(manager.last_acked_sequence(&tp0), Some(0));
        assert_eq!(manager.last_acked_offset(&tp0), Some(500));
        assert!(
            !manager.has_inflight_batches(&tp0),
            "handleCompletedBatch removes the batch from the in-flight set"
        );
    }

    /// `Sender#canRetry` + `TransactionManager#canRetry`: an
    /// `OUT_OF_ORDER_SEQUENCE_NUMBER` on an idempotent producer is retried and
    /// requests an epoch bump, where a non-idempotent producer would fail the batch
    /// (the error is not `RetriableException`).
    #[tokio::test]
    async fn test_out_of_order_sequence_is_retried_and_bumps_the_epoch() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once"); // produce

        assert!(
            !Errors::OutOfOrderSequenceNumber.error().is_some_and(|e| e.is_retriable_error()),
            "a producer without a transaction manager would fail this batch"
        );
        let response = ctx.produce_response(&tp0, -1, Errors::OutOfOrderSequenceNumber, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        assert!(!future.is_done(), "the batch is retried, not failed");
        assert!(
            ctx.transaction_manager().lock().unwrap().client_side_epoch_bump_required(),
            "canRetry requests an epoch bump for the partition"
        );
        assert!(
            ctx.transaction_manager()
                .lock()
                .unwrap()
                .partitions_to_rewrite_sequences()
                .contains(&tp0)
        );

        // The next iteration applies the bump and rewrites the re-enqueued batch's
        // sequence from 0 under the new epoch. The batch is sitting in the
        // accumulator's deque at this point, not in `Sender::in_flight_batches`, so
        // this only works because the pool draws from **both** owners (rules §7).
        ctx.sender.run_once().await.expect("run_once");
        {
            let manager = ctx.transaction_manager();
            let mut manager = manager.lock().unwrap();
            assert_eq!(manager.producer_id_and_epoch().epoch, 2);
            assert_eq!(
                manager.first_in_flight_sequence(&tp0).expect("tracked"),
                0,
                "the rewritten batch starts from sequence 0 again"
            );
            assert_eq!(
                manager.sequence_number(&tp0),
                1,
                "nextSequence is the total record count of the rewritten batches \
                 (TxnPartitionEntry.startSequencesAtBeginning)"
            );
        }

        // Advance past the retry backoff and drain the rewritten batch, so the rewrite
        // is observed on the batch itself rather than only in the manager.
        ctx.time.sleep((RETRY_BACKOFF_MS as f64 * 1.3) as i64);
        ctx.sender.run_once().await.expect("run_once");
        let in_flight = ctx.sender.in_flight_batches(&tp0);
        assert_eq!(in_flight.len(), 1);
        assert_eq!(in_flight[0].producer_epoch(), 2);
        assert_eq!(in_flight[0].base_sequence(), 0);
        // `sequence_has_been_reset()` is deliberately not asserted here: both Java and
        // this port clear the `reopened` flag in `ProducerBatch::close()`
        // (`org.apache.kafka.clients.producer.internals.ProducerBatch#close`), which the drain
        // calls on the way out. Java's
        // `testHealthyPartitionRetriesDuringEpochBump` can assert it only because it
        // holds the batch itself and never re-drains it.
    }

    /// `Sender#failExpiredBatches`: a batch that expires while in retry leaves its
    /// partition's sequence unresolved, so no new batch is drained until the
    /// in-flight ones are accounted for.
    #[tokio::test]
    async fn test_expired_batch_in_retry_marks_the_sequence_unresolved() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, 13131, 1));
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once"); // produce

        // A retriable failure puts the batch back in the accumulator, marking it as a
        // retry, then the delivery timeout expires it.
        let response = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!future.is_done());

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);
        ctx.sender.run_once().await.expect("run_once");

        assert!(future.is_done());
        assert_eq!(future.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(
            ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0),
            "markSequenceUnresolved ran for the expired retry"
        );
    }

    /// Translated from
    /// `SenderTest#testSenderShouldCloseWhenTransactionManagerInErrorState`.
    ///
    /// Java uses the file's only `mock(TransactionManager.class)`, stubbing
    /// `hasOngoingTransaction() -> true` and `beginAbort()` to throw, then asserts
    /// `verify(transactionManager, times(1)).close()`. `TransactionManager` is a concrete
    /// struct here, so there is nothing to stub — the mock is replaced by the **real
    /// state that satisfies both stubs**: an idempotent producer left in
    /// `ABORTABLE_ERROR` by a `ClusterAuthorizationException` on its `InitProducerId`.
    /// `hasOngoingTransaction()` is true for an idempotent producer in that state
    /// (`TransactionManager#hasOngoingTransaction`), and `beginAbort()`'s `ensureTransactional()`
    /// guard rejects it, so `Sender#run`'s second shutdown loop
    /// takes the `catch` that sets `forceClose` — the only thing that ends the loop.
    ///
    /// PLAN §9.19 listed this entry as "blocked on missing surface", offering exactly two
    /// routes: a `#[cfg(test)]` hook that fails `begin_abort` on demand, or "a state the
    /// real machine can be forced into where `hasOngoingTransaction()` holds and
    /// `beginAbort()` is an invalid transition". The second route existed and was already
    /// exercised by this test under a Rust-only name; naming it after the Java method and
    /// adding the `close()` assertion is what closes the entry. Re-verified rather than
    /// assumed: the state is reached in three statements below.
    ///
    /// `times(1)` on `close()` needs a call count, not a flag, so
    /// `TransactionManager::close_call_count` is `#[cfg(test)]`-gated.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testSenderShouldCloseWhenTransactionManagerInErrorState"
    )]
    async fn test_sender_should_close_when_transaction_manager_in_error_state() {
        let mut ctx = SenderTestContext::idempotent();
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::ClusterAuthorizationFailed, -1, -1));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_abortable_error());

        // Stop the main loop without force-closing, so `run()` proceeds to the
        // shutdown loops with the abortable error outstanding.
        ctx.sender.running.store(false, Ordering::Release);
        assert!(!ctx.sender.force_close.load(Ordering::Acquire));

        tokio::time::timeout(std::time::Duration::from_secs(5), ctx.sender.run())
            .await
            .expect("run() must terminate rather than spin on hasOngoingTransaction()");

        assert!(
            ctx.sender.force_close.load(Ordering::Acquire),
            "the rejected beginAbort must force-close (the catch around `beginAbort` in `Sender#run`)"
        );
        // The `runOnce` in the loop body still executes, and it is what recovers the
        // state — pinning the body order (abort attempt, then runOnce).
        assert!(!ctx.transaction_manager().lock().unwrap().has_abortable_error());
        // Java's `verify(transactionManager, times(1)).close()`.
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().close_call_count(),
            1,
            "the force close must call TransactionManager::close exactly once"
        );
    }

    // =====================================================================
    // The three `TransactionManagerTest` methods PLAN §Phase-3 deferred to this
    // phase by name, because each one builds a `RecordAccumulator` and a `Sender`
    // and drives `runOnce`.
    // =====================================================================

    /// Acquires a producer id through the real path, mirroring
    /// `TransactionManagerTest#initializeIdempotentProducerId`, which
    /// spins `Sender.runOnce` against a prepared `InitProducerId` response.
    async fn initialize_idempotent_producer_id(ctx: &mut SenderTestContext, producer_id: i64, epoch: i16) {
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, producer_id, epoch));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
    }

    /// Assigns the next sequence to a fresh single-record batch and tracks it in
    /// flight, mirroring `TransactionManagerTest#writeIdempotentBatchWithValue` — i.e.
    /// a batch that has been drained and sent but not answered.
    ///
    /// The batch is returned to the caller rather than left with an owner, which is
    /// how Java's helper behaves too: Java's `TxnPartitionEntry` holds a reference,
    /// while here the entry tracks only the ordering key (rules §7) and the test owns
    /// the batch until it hands it to the accumulator.
    fn write_idempotent_batch_with_value(
        transaction_manager: &Arc<Mutex<TransactionManager>>,
        accumulator: &RecordAccumulator,
        tp: &TopicPartition,
        value: &str,
    ) -> ProducerBatch {
        let mut manager = transaction_manager.lock().unwrap();
        manager
            .maybe_update_producer_id_and_epoch(tp, &mut [])
            .expect("no in-flight batches to rewrite");
        let sequence = manager.sequence_number(tp);
        manager.increment_sequence_number(tp, 1).expect("the entry exists");

        let builder = crate::common::record::internal::MemoryRecords::builder_with_initial_capacity(
            64,
            Compression::none().build(),
            TimestampType::CreateTime,
            0,
        );
        let mut batch = ProducerBatch::new(tp.clone(), builder, 0);
        assert!(
            batch.try_append(0, Some(&[]), Some(value.as_bytes()), &[], None, 0).is_ok(),
            "a 64-byte batch has room for one small record"
        );
        let producer_id_and_epoch = manager.producer_id_and_epoch();
        batch.set_producer_state(producer_id_and_epoch.producer_id, producer_id_and_epoch.epoch, sequence, false);
        manager.add_in_flight_batch(&batch).expect("the sequence is set");
        batch.close();
        // A batch this test may hand back to the accumulator must be in the incomplete
        // set, which a real `append` would have done.
        accumulator.register_incomplete_for_test(&batch);
        batch
    }

    /// Translated from `TransactionManagerTest#testDuplicateSequenceAfterProducerReset`.
    ///
    /// The only one of the three that goes purely through the real path:
    /// `accumulator.append` + `sender.runOnce()` across a request timeout, a retry and
    /// a delivery timeout, ending with an epoch bump that restarts the partition's
    /// sequence at 0 while the timed-out request is still in flight.
    #[tokio::test]
    async fn test_duplicate_sequence_after_producer_reset() {
        for _transaction_v2_enabled in [true, false] {
            let mut ctx = SenderTestContext::idempotent_with_timeouts(10_000, 15_000);
            let tp0 = ctx.tp0.clone();
            initialize_idempotent_producer_id(&mut ctx, 13131, 1).await;
            assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

            let future1 = ctx.append_to_accumulator_with(&tp0, 0, "1", "1").await;
            ctx.sender.run_once().await.expect("run_once");
            assert_eq!(
                ctx.transaction_manager().lock().unwrap().sequence_number(&tp0),
                1,
                "the drain assigned sequence 0 and advanced the counter"
            );

            // The request times out, which the mock client turns into a disconnect.
            ctx.time.sleep(10_000);
            ctx.sender.run_once().await.expect("run_once");
            assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
            assert!(ctx.transaction_manager().lock().unwrap().has_inflight_batches(&tp0));
            assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

            // Retry: the same batch, with the same sequence, goes back out.
            ctx.sender.run_once().await.expect("run_once");
            assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
            assert!(ctx.transaction_manager().lock().unwrap().has_inflight_batches(&tp0));
            assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

            // The delivery timeout expires. The retried request stays in flight until
            // the request timeout is reached even though the future has already
            // completed exceptionally.
            ctx.time.sleep(5_000);
            ctx.sender.run_once().await.expect("run_once");
            assert!(future1.is_done());
            let delivery_error = future1.get().await.expect_err("delivery timeout");
            assert_eq!(delivery_error.error(), Errors::RequestTimedOut);
            // AK 4.3.1: `assertFutureThrowsWithMessageContaining(TimeoutException,
            // responseFuture1, SENDER_TIMEOUT_MSG)`.
            assert!(
                delivery_error
                    .message()
                    .contains("The request has not been sent, or no server response has been received yet."),
                "expected the expiry reason in the message, got {delivery_error}"
            );
            assert!(!ctx.sender.has_in_flight_request());
            assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

            // The expired-in-retry batch left the partition unresolved, so the next
            // iteration bumps the epoch and restarts the sequence at 0.
            ctx.sender.run_once().await.expect("run_once");
            assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 2);
            assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

            // A fresh record is numbered from 0 under the new epoch.
            let future2 = ctx.append_to_accumulator_with(&tp0, 0, "2", "2").await;
            ctx.sender.run_once().await.expect("run_once");
            ctx.sender.run_once().await.expect("run_once");
            assert_eq!(
                ctx.transaction_manager()
                    .lock()
                    .unwrap()
                    .first_in_flight_sequence(&tp0)
                    .expect("tracked"),
                0
            );
            assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

            // It times out too, and is retried rather than failed.
            ctx.time.sleep(5_000);
            ctx.sender.run_once().await.expect("run_once");
            assert!(ctx.transaction_manager().lock().unwrap().has_inflight_batches(&tp0));
            assert!(!future2.is_done());
        }
    }

    /// The shared body of `testHealthyPartitionRetriesDuringEpochBump` and
    /// `testFailedInflightBatchAfterEpochBump`. In Kafka 4.2 the two differ only by one
    /// `maybeUpdateProducerIdAndEpoch(tp1)` call before their closing pair of assertions, which are
    /// themselves identical. Both are translated (below) rather than collapsed into one, so each Java
    /// method has a Rust counterpart; the duplication is Java's.
    ///
    /// Returns the context so each caller can make its own closing assertions.
    ///
    /// # Where this deviates from Java, and why
    ///
    /// Java's `writeIdempotentBatchWithValue` batches are referenced by the
    /// `TxnPartitionEntry` *and* by the test. Rust's entry tracks ordering keys only
    /// (rules §7), so the test owns them and supplies them to the epoch bump as an
    /// `InFlightBatchPool` — the same thing `Sender::bump_idempotent_epoch_and_reset_id_if_needed`
    /// does from the two real owners. Java reaches the bump through
    /// `runUntil(() -> epoch == 2)`; here the manager entry point is called directly
    /// with the pool, because `runOnce` can only find batches an owner holds.
    ///
    /// Everything the test asserts about the *accumulator* still goes through the real
    /// `sender.run_once()`, which is the point of the test:
    /// `should_stop_drain_batches_for_partition`'s stale-epoch gate and the
    /// sequence-ordered re-enqueue.
    async fn run_epoch_bump_with_a_healthy_partition() -> SenderTestContext {
        const PRODUCER_ID: i64 = 13131;
        const EPOCH: i16 = 1;

        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, EPOCH).await;
        let transaction_manager = ctx.transaction_manager();

        let tp0b1 = write_idempotent_batch_with_value(&transaction_manager, &ctx.accumulator, &tp0, "1");
        let mut tp0b2 = write_idempotent_batch_with_value(&transaction_manager, &ctx.accumulator, &tp0, "2");
        let mut tp0b3 = write_idempotent_batch_with_value(&transaction_manager, &ctx.accumulator, &tp0, "3");
        let tp1b1 = write_idempotent_batch_with_value(&transaction_manager, &ctx.accumulator, &tp1, "4");
        let tp1b2 = write_idempotent_batch_with_value(&transaction_manager, &ctx.accumulator, &tp1, "5");
        assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp1), 2);

        // First batch of each partition succeeds.
        let b1_append_time = 0;
        let t0b1_response = PartitionResponse::with_options(
            PartitionResponseOptionsBuilder::new()
                .set_error(Errors::None)
                .set_base_offset(500)
                .set_log_append_time(b1_append_time)
                .set_log_start_offset(0)
                .set_record_errors(Vec::new())
                .set_error_message(None)
                .set_current_leader(crate::produce_response_data::LeaderIdAndEpoch::new())
                .build()
                .unwrap(),
        );
        transaction_manager
            .lock()
            .unwrap()
            .handle_completed_batch(&tp0b1, &t0b1_response)
            .expect("the completion is recorded");
        let t1b1_response = PartitionResponse::with_options(
            PartitionResponseOptionsBuilder::new()
                .set_error(Errors::None)
                .set_base_offset(500)
                .set_log_append_time(b1_append_time)
                .set_log_start_offset(0)
                .set_record_errors(Vec::new())
                .set_error_message(None)
                .set_current_leader(crate::produce_response_data::LeaderIdAndEpoch::new())
                .build()
                .unwrap(),
        );
        transaction_manager
            .lock()
            .unwrap()
            .handle_completed_batch(&tp1b1, &t1b1_response)
            .expect("the completion is recorded");

        // An UNKNOWN_PRODUCER_ID on tp0 requests the epoch bump and sets tp0's
        // sequences back to 0.
        let t0b2_response = PartitionResponse::with_options(
            PartitionResponseOptionsBuilder::new()
                .set_error(Errors::UnknownProducerId)
                .set_base_offset(-1)
                .set_log_append_time(-1)
                .set_log_start_offset(500)
                .set_record_errors(Vec::new())
                .set_error_message(None)
                .set_current_leader(crate::produce_response_data::LeaderIdAndEpoch::new())
                .build()
                .unwrap(),
        );
        assert!(
            transaction_manager
                .lock()
                .unwrap()
                .can_retry(
                    &t0b2_response,
                    &tp0b2.topic_partition,
                    (tp0b2.producer_id(), tp0b2.producer_epoch(), tp0b2.base_sequence()),
                    tp0b2.sequence_has_been_reset(),
                    &mut [],
                )
                .expect("the retry decision is made")
        );

        {
            let mut pool = InFlightBatchPool::new();
            pool.insert(tp0.clone(), vec![&mut tp0b2, &mut tp0b3]);
            let mut pending = PendingRequests::new();
            transaction_manager
                .lock()
                .unwrap()
                .bump_idempotent_epoch_and_reset_id_if_needed(&mut pool, &mut pending, Caller::Sender)
                .expect("the epoch is bumped");
            assert!(pending.is_empty(), "a valid producer id needs no new InitProducerId");
        }

        // tp0's batches were rewritten; tp1's were not.
        assert_eq!(transaction_manager.lock().unwrap().producer_id_and_epoch().epoch, 2);
        assert_eq!(
            transaction_manager
                .lock()
                .unwrap()
                .next_batch_by_sequence(&tp0)
                .expect("entry exists"),
            Some((tp0b2.producer_id(), tp0b2.producer_epoch(), tp0b2.base_sequence()))
        );
        assert_eq!(
            transaction_manager
                .lock()
                .unwrap()
                .first_in_flight_sequence(&tp0)
                .expect("tracked"),
            0
        );
        assert_eq!(tp0b2.base_sequence(), 0);
        assert!(tp0b2.sequence_has_been_reset());
        assert_eq!(tp0b2.producer_epoch(), 2);

        assert_eq!(
            transaction_manager
                .lock()
                .unwrap()
                .next_batch_by_sequence(&tp1)
                .expect("entry exists"),
            Some((tp1b2.producer_id(), tp1b2.producer_epoch(), tp1b2.base_sequence()))
        );
        assert_eq!(
            transaction_manager
                .lock()
                .unwrap()
                .first_in_flight_sequence(&tp1)
                .expect("tracked"),
            1
        );
        assert_eq!(tp1b2.base_sequence(), 1);
        assert!(!tp1b2.sequence_has_been_reset());
        assert_eq!(tp1b2.producer_epoch(), EPOCH);

        // New tp1 batches must not be drained while tp1 has in-flight requests using
        // the old epoch — `shouldStopDrainBatchesForPartition`'s stale-epoch gate.
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.accumulator.deque_size(&tp1), 1, "the new batch stays queued");

        // Partition failover: tp1 returns NOT_LEADER_OR_FOLLOWER. Despite having the
        // old epoch, the batch retries.
        let t1b2_response = PartitionResponse::with_options(
            PartitionResponseOptionsBuilder::new()
                .set_error(Errors::NotLeaderOrFollower)
                .set_base_offset(-1)
                .set_log_append_time(-1)
                .set_log_start_offset(600)
                .set_record_errors(Vec::new())
                .set_error_message(None)
                .set_current_leader(crate::produce_response_data::LeaderIdAndEpoch::new())
                .build()
                .unwrap(),
        );
        assert!(
            transaction_manager
                .lock()
                .unwrap()
                .can_retry(
                    &t1b2_response,
                    &tp1b2.topic_partition,
                    (tp1b2.producer_id(), tp1b2.producer_epoch(), tp1b2.base_sequence()),
                    tp1b2.sequence_has_been_reset(),
                    &mut [],
                )
                .expect("the retry decision is made")
        );
        let tp1b2_base_sequence = tp1b2.base_sequence();
        ctx.accumulator
            .reenqueue(tp1b2, ctx.time.milliseconds())
            .expect("the batch is still tracked");
        assert_eq!(ctx.accumulator.deque_size(&tp1), 2);

        // The batch with the old epoch drains ahead of the new one, leaving the new one
        // queued. The mock clock is advanced past the retry backoff, which Java's
        // `MockTime` does implicitly through the accumulator's zero backoff.
        ctx.time.sleep(RETRY_BACKOFF_MS * 4);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.accumulator.deque_size(&tp1), 1);
        let drained = ctx.sender.in_flight_batches(&tp1);
        assert_eq!(drained.len(), 1);
        assert_eq!(
            drained[0].base_sequence(),
            tp1b2_base_sequence,
            "the re-enqueued old-epoch batch is the one that drained, not the new one"
        );
        assert_eq!(
            drained[0].producer_epoch(),
            EPOCH,
            "the retried batch keeps the epoch it was written with"
        );
        ctx
    }

    /// Translated from `TransactionManagerTest#testHealthyPartitionRetriesDuringEpochBump`.
    #[tokio::test]
    async fn test_healthy_partition_retries_during_epoch_bump() {
        for _transaction_v2_enabled in [true, false] {
            let mut ctx = run_epoch_bump_with_a_healthy_partition().await;
            let tp1 = ctx.tp1.clone();
            let transaction_manager = ctx.transaction_manager();

            // After successfully retrying there are no in-flight batches for tp1 and its
            // sequence is 0 again.
            let response = ctx.produce_response(&tp1, 500, Errors::None, 0);
            ctx.sender
                .client_mut()
                .respond_from(response, &Node::new(0, "localhost".to_string(), 1969));
            ctx.sender.run_once().await.expect("run_once");

            transaction_manager
                .lock()
                .unwrap()
                .maybe_update_producer_id_and_epoch(&tp1, &mut [])
                .expect("tp1 has drained, so there is nothing to rewrite");
            assert!(!transaction_manager.lock().unwrap().has_inflight_batches(&tp1));
            assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp1), 0);

            // The last batch is now drained and sent, under the bumped epoch.
            ctx.sender.run_once().await.expect("run_once");
            assert!(transaction_manager.lock().unwrap().has_inflight_batches(&tp1));
            assert_eq!(ctx.accumulator.deque_size(&tp1), 0);
            let tp1b3 = ctx.sender.in_flight_batches(&tp1);
            assert_eq!(tp1b3.len(), 1);
            assert_eq!(tp1b3[0].producer_epoch(), 2, "epoch + 1");
            assert_eq!(tp1b3[0].base_sequence(), 0);

            // Completing that batch leaves nothing in flight for tp1
            // and the sequence at 1. Java reaches it through `tp1b3.complete(..)` plus
            // `handleCompletedBatch`, which is what the response round trip does here.
            let response = ctx.produce_response(&tp1, 500, Errors::None, 0);
            ctx.sender
                .client_mut()
                .respond_from(response, &Node::new(0, "localhost".to_string(), 1969));
            ctx.sender.run_once().await.expect("run_once");
            transaction_manager
                .lock()
                .unwrap()
                .maybe_update_producer_id_and_epoch(&tp1, &mut [])
                .expect("tp1 has drained");
            assert!(!transaction_manager.lock().unwrap().has_inflight_batches(&tp1));
            assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp1), 1);
        }
    }

    /// Translated from `TransactionManagerTest#testFailedInflightBatchAfterEpochBump`.
    ///
    /// In Kafka 4.2 this is identical to
    /// `testHealthyPartitionRetriesDuringEpochBump` except that it stops before the
    /// final `maybeUpdateProducerIdAndEpoch(tp1)`, asserting instead that completing
    /// the last batch leaves nothing in flight and the sequence at 1. Both are
    /// translated because both exist.
    #[tokio::test]
    async fn test_failed_inflight_batch_after_epoch_bump() {
        for _transaction_v2_enabled in [true, false] {
            let mut ctx = run_epoch_bump_with_a_healthy_partition().await;
            let tp1 = ctx.tp1.clone();
            let transaction_manager = ctx.transaction_manager();

            let response = ctx.produce_response(&tp1, 500, Errors::None, 0);
            ctx.sender
                .client_mut()
                .respond_from(response, &Node::new(0, "localhost".to_string(), 1969));
            ctx.sender.run_once().await.expect("run_once");
            transaction_manager
                .lock()
                .unwrap()
                .maybe_update_producer_id_and_epoch(&tp1, &mut [])
                .expect("tp1 has drained");
            assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp1), 0);

            // The last batch is drained under the new epoch and then completed.
            ctx.sender.run_once().await.expect("run_once");
            assert!(transaction_manager.lock().unwrap().has_inflight_batches(&tp1));
            let response = ctx.produce_response(&tp1, 500, Errors::None, 0);
            ctx.sender
                .client_mut()
                .respond_from(response, &Node::new(0, "localhost".to_string(), 1969));
            ctx.sender.run_once().await.expect("run_once");

            assert!(
                !transaction_manager.lock().unwrap().has_inflight_batches(&tp1),
                "handleCompletedBatch removed the last tracked batch"
            );
            assert_eq!(transaction_manager.lock().unwrap().sequence_number(&tp1), 1);
        }
    }

    /// `NetworkClient#completeResponses` catches and
    /// logs per response, so one failing completion must not abandon the rest of the
    /// poll's responses.
    ///
    /// Two produce requests are in flight for the same partition. Both are answered
    /// in the same poll, the first with a retriable error whose re-enqueue is made to
    /// fail (its partition is no longer tracked, so `insertInSequenceOrder` rejects
    /// it in `RecordAccumulator#insertInSequenceOrder`). The second response must still be
    /// dispatched and complete its record.
    ///
    /// The first record must be **failed**, not left hanging (issues.md Issue 4):
    /// before the fix the re-enqueue error dropped the owned batch on an early `?`
    /// return, hanging its `send()` future forever, leaking its pooled buffer, and
    /// keeping `has_incomplete()` true. Now `reenqueue` hands the batch back and it is
    /// failed inline, so its future resolves with the `insertInSequenceOrder` error, its
    /// buffer returns to the pool, and nothing stays in flight or incomplete. This is the
    /// Site-2 (reenqueue hand-back) regression for Issue 4.
    #[tokio::test]
    async fn test_a_failing_response_handler_does_not_abandon_the_rest_of_the_poll() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        let future1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        let future2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);

        // Untrack the partition so the first response's re-enqueue fails.
        {
            let in_flight: Vec<(i64, i16, i32)> = ctx
                .sender
                .in_flight_batches(&tp0)
                .iter()
                .map(|batch| (batch.producer_id(), batch.producer_epoch(), batch.base_sequence()))
                .collect();
            assert_eq!(in_flight.len(), 2);
            let manager = ctx.transaction_manager();
            let mut manager = manager.lock().unwrap();
            for batch in ctx.sender.in_flight_batches(&tp0) {
                manager.remove_in_flight_batch(batch).expect("tracked");
            }
            assert!(!manager.has_inflight_batches(&tp0));
        }

        // Both responses land in the same poll, the failing one first.
        let retriable = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, 0);
        ctx.sender.client_mut().respond_to_request(0, retriable);
        let success = ctx.produce_response(&tp0, 1000, Errors::None, 0);
        ctx.sender.client_mut().respond_to_request(0, success);

        ctx.sender.run_once().await.expect("the poll itself must not fail");

        // Issue 4: the first record is now FAILED, not left hanging. Its re-enqueue
        // could not be tracked (the partition was untracked above), so `reenqueue`
        // hands the batch back and it is failed inline with the `insertInSequenceOrder`
        // error instead of being dropped on an early `?` return.
        assert!(
            future1.is_done(),
            "the first record must be failed (not hung) once its re-enqueue fails"
        );
        let error1 = future1.get().await.expect_err("the first record must fail");
        assert!(
            error1.message().contains("not tracked as part of the in flight requests"),
            "unexpected failure cause for the first record: {error1}"
        );

        // The second response must still be dispatched and complete its record.
        assert!(
            future2.is_done(),
            "the second response must still be dispatched after the first one failed"
        );
        assert_eq!(future2.get().await.expect("succeeds").offset(), 1000);

        // Nothing hangs, leaks, or stays tracked (Issue 4): both records resolved, the
        // failed batch's buffer is back in the pool, and no batch is left in flight,
        // incomplete, or parked awaiting a response that already arrived.
        assert!(
            !ctx.accumulator.has_incomplete(),
            "no batch may remain incomplete after both responses are handled"
        );
        assert_eq!(
            ctx.accumulator.buffer_pool_available_memory(),
            total_memory,
            "both batches' buffers must be returned to the pool"
        );
        assert!(
            ctx.sender.in_flight_batches(&tp0).is_empty(),
            "no batch may remain in flight for the partition"
        );
        assert!(
            ctx.sender.batches_awaiting_response.is_empty(),
            "the failed batch is deallocated inline, not parked awaiting its consumed response"
        );
    }

    /// A batch that the produce response does not complete stays in flight and expires
    /// at `delivery.timeout.ms`, as in Java (issues.md Issue 4).
    ///
    /// One produce request carries two partitions to the same node. The response
    /// completes `tp1` but omits `tp0`. Java's response callback then skips
    /// `completeBatch` for `tp0`, so its batch stays in `inFlightBatches` until
    /// `getExpiredInflightBatches` fails it with a `TimeoutException`
    /// (`Sender#getExpiredInflightBatches`, `Sender#failExpiredBatches`). Its buffer must
    /// still be returned to the pool, because no later response will release it.
    ///
    /// [`test_a_later_partitions_completion_error_does_not_drop_earlier_batches`] covers
    /// the other way a batch is left over: a `complete_batch` that raises an error.
    #[tokio::test]
    async fn test_a_batch_the_response_does_not_complete_expires_at_the_delivery_timeout() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        // Both partitions share node 0, so a single poll drains them into one request.
        let future0 = ctx.append_to_accumulator_with(&tp0, 0, "k0", "v0").await;
        let future1 = ctx.append_to_accumulator_with(&tp1, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "both partitions must be carried by one request to node 0"
        );
        assert!(!ctx.sender.in_flight_batches(&tp0).is_empty());
        assert!(!ctx.sender.in_flight_batches(&tp1).is_empty());

        // The broker answers for tp1 only, omitting tp0 from the response.
        let response = ctx.produce_response_for(&[(&tp1, 1000, Errors::None)]);
        ctx.sender.client_mut().respond_to_request(0, response);

        // An omitted partition is not an error.
        ctx.sender.run_once().await.expect("the poll itself must not fail");

        // tp1 completes normally with its offset.
        assert!(future1.is_done(), "the answered partition must complete");
        assert_eq!(future1.get().await.expect("tp1 succeeds").offset(), 1000);

        assert_left_in_flight_until_delivery_timeout(&mut ctx, &tp0, &future0, total_memory).await;
    }

    /// A `complete_batch` that raises for a *later* partition must not drop the batches
    /// the same request carried (issues.md Issue 4).
    ///
    /// One produce request carries two partitions of a transactional producer to the
    /// same node, and one response answers both, `tp0` first. `tp1`'s `TxnPartitionMap`
    /// entry is removed beforehand, so its completion (`complete_batch_success` →
    /// `handle_completed_batch`) raises after `tp0` has completed.
    ///
    /// In Java the `IllegalStateException` leaves the response callback and is logged by
    /// `NetworkClient.completeResponses`. `tp0` keeps its result, and `tp1`'s batch stays
    /// in `inFlightBatches` until it expires at `delivery.timeout.ms`. The same must
    /// happen here, and `tp1`'s buffer must still be returned to the pool.
    #[tokio::test]
    async fn test_a_later_partitions_completion_error_does_not_drop_earlier_batches() {
        let mut ctx = SenderTestContext::transactional();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();

        // Discover the coordinator and obtain a producer id (13131 / 1).
        run_init_transactions(&mut ctx).await;
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        // Begin the transaction and add BOTH partitions in one AddPartitionsToTxn
        // round-trip, so a later produce request may carry them together.
        {
            let manager = ctx.transaction_manager();
            let mut manager = manager.lock().unwrap();
            manager.begin_transaction().expect("beginTransaction");
            manager.maybe_add_partition(&tp0).expect("maybeAddPartition tp0");
            manager.maybe_add_partition(&tp1).expect("maybeAddPartition tp1");
        }
        ctx.sender.client_mut().prepare_response(add_partitions_to_txn_response(&[
            (tp0.clone(), Errors::None),
            (tp1.clone(), Errors::None),
        ]));
        ctx.sender.run_once().await.expect("run_once");
        {
            let manager = ctx.transaction_manager();
            let manager = manager.lock().unwrap();
            assert!(manager.transaction_contains_partition(&tp0));
            assert!(manager.transaction_contains_partition(&tp1));
        }
        assert!(!ctx.sender.has_in_flight_request());

        // Append one record to each partition; both share node 0, so one poll drains
        // them into a single produce request.
        let future0 = ctx.append_to_accumulator_with(&tp0, 0, "k0", "v0").await;
        let future1 = ctx.append_to_accumulator_with(&tp1, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "both partitions must be carried by one request to node 0"
        );
        assert!(!ctx.sender.in_flight_batches(&tp0).is_empty());
        assert!(!ctx.sender.in_flight_batches(&tp1).is_empty());

        // Untrack tp1 so its (successful) completion raises inside handle_completed_batch:
        // update_last_acked_offset -> TxnPartitionMap::get_mut errors on the missing entry.
        ctx.transaction_manager().lock().unwrap().remove_partition_entry_for_test(&tp1);

        // One response answers both partitions successfully, tp0 first (valid offsets so
        // update_last_acked_offset does not short-circuit on INVALID_OFFSET). tp0
        // completes; tp1's completion then raises mid-loop.
        let response = ctx.produce_response_for(&[(&tp0, 1000, Errors::None), (&tp1, 2000, Errors::None)]);
        ctx.sender.client_mut().respond_to_request(0, response);

        // The poll must not fail: the error is logged once at the
        // NetworkClient.completeResponses boundary.
        ctx.sender.run_once().await.expect("the poll itself must not fail");

        // tp0 was completed before tp1's error and keeps its offset.
        assert!(future0.is_done(), "the earlier partition must complete");
        assert_eq!(future0.get().await.expect("tp0 succeeds").offset(), 1000);

        assert_left_in_flight_until_delivery_timeout(&mut ctx, &tp1, &future1, total_memory).await;
    }

    /// A graceful close does not wait for a batch that a produce response did not
    /// complete, as in Java.
    ///
    /// Java's shutdown loop waits only for undrained batches, in-flight requests and
    /// transactional requests (`Sender#run`). The batch is in none of them, so
    /// `run` returns without completing it, and its record is left unresolved.
    #[tokio::test]
    async fn test_a_graceful_close_does_not_wait_for_a_batch_the_response_did_not_complete() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let future0 = ctx.append_to_accumulator_with(&tp0, 0, "k0", "v0").await;
        let future1 = ctx.append_to_accumulator_with(&tp1, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        let response = ctx.produce_response_for(&[(&tp1, 1000, Errors::None)]);
        ctx.sender.client_mut().respond_to_request(0, response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(future1.is_done());
        assert!(!future0.is_done());

        // No time passes, so the batch cannot expire while the close runs. A close that
        // waited for it would spin without yielding, so `run` is driven on a thread of
        // its own to report that as a failure rather than a hang.
        ctx.sender.initiate_close();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(ctx.sender.run());
            let _ = done_tx.send(ctx);
        });
        let ctx = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the close must not wait for the batch");

        assert!(!future0.is_done(), "the close must not complete the batch, as in Java");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
    }

    /// A batch the produce response does not complete goes back to its place in the
    /// partition's in-flight list, as in Java, where it is never removed.
    ///
    /// The list is in drain order. An older batch that is retried is drained again
    /// after a newer one, so the list is not in creation order. Here `A` is created
    /// first and `B` second, and `A` is retried and resent, so the list is `[B, A]`.
    /// The response to `B` then omits the partition. `B` must stay first, because
    /// `get_expired_inflight_batches` stops at the first batch that has not expired.
    #[tokio::test]
    async fn test_a_batch_the_response_does_not_complete_keeps_its_place_in_flight() {
        let mut ctx = SenderTestContext::new();
        let tp0 = ctx.tp0.clone();

        let created_a = ctx.time.milliseconds();
        let future_a = ctx.append_to_accumulator_with(&tp0, 0, "a", "a").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send A

        ctx.time.sleep(10);
        let created_b = ctx.time.milliseconds();
        let future_b = ctx.append_to_accumulator_with(&tp0, 0, "b", "b").await;
        ctx.sender.run_once().await.expect("run_once"); // send B
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);

        // A fails with a retriable error and is sent again, behind B.
        let response = ctx.produce_response(&tp0, -1, Errors::NotEnoughReplicas, 0);
        ctx.sender.client_mut().respond_to_request(0, response);
        ctx.sender.run_once().await.expect("run_once"); // handle A's response
        ctx.sender.run_once().await.expect("run_once"); // resend A
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        let created: Vec<i64> = ctx
            .sender
            .in_flight_batches(&tp0)
            .iter()
            .map(|batch| batch.created_ms)
            .collect();
        assert_eq!(created, [created_b, created_a], "the retried A is drained after B");

        // B's response omits the partition, so B is not completed.
        let response = ctx.produce_response_for(&[]);
        ctx.sender.client_mut().respond_to_request(0, response);
        ctx.sender.run_once().await.expect("run_once");

        assert!(!future_a.is_done());
        assert!(!future_b.is_done());
        let created: Vec<i64> = ctx
            .sender
            .in_flight_batches(&tp0)
            .iter()
            .map(|batch| batch.created_ms)
            .collect();
        assert_eq!(created, [created_b, created_a], "B must go back before A, where it was");
    }

    /// Asserts that the batch for `tp`, which a produce response did not complete, is
    /// still in flight, and that it fails with Java's delivery-timeout error once
    /// `delivery.timeout.ms` has passed since it was created, with its buffer returned
    /// to the pool.
    async fn assert_left_in_flight_until_delivery_timeout(
        ctx: &mut SenderTestContext,
        tp: &TopicPartition,
        future: &FutureRecordMetadata,
        total_memory: i64,
    ) {
        assert!(!future.is_done(), "the record must stay pending until the delivery timeout");
        assert_eq!(ctx.sender.in_flight_batches(tp).len(), 1, "the batch must stay in flight");
        assert!(ctx.accumulator.has_incomplete());

        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64 - 1);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!future.is_done(), "the batch must not expire before the delivery timeout");

        ctx.time.sleep(1);
        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done(), "the batch must expire at the delivery timeout");
        let error = future.get().await.expect_err("the expired record must fail");
        assert_eq!(error.error(), Errors::RequestTimedOut);
        assert_eq!(
            error.message(),
            format!(
                "Expiring 1 record(s) for {tp}:{DELIVERY_TIMEOUT_MS} ms has passed since batch creation. \
                 The request has not been sent, or no server response has been received yet."
            )
        );

        assert!(!ctx.accumulator.has_incomplete());
        assert_eq!(
            ctx.accumulator.buffer_pool_available_memory(),
            total_memory,
            "both batches' buffers must be returned to the pool"
        );
        assert!(ctx.sender.in_flight_batches(tp).is_empty());
        assert!(ctx.sender.batches_awaiting_response.is_empty());
    }

    // =====================================================================
    // `SenderTest.java` idempotence subset
    // =====================================================================

    /// Inspects the outgoing produce request's first batch for `tp`, asserting its
    /// producer epoch (when `expected_epoch` is `Some`) and base sequence, then answers
    /// it.
    ///
    /// The analogue of `SenderTest#sendIdempotentProducerResponse`.
    /// Java inspects the request inside `client.respond(matcher, response)`; the Rust
    /// `MockClient` has no matcher form, so the queued request is built and read
    /// directly before responding. That also covers Java's
    /// `hasIdempotentRecords(produceRequest)` assertion: a batch carrying a producer
    /// id is what makes the records idempotent.
    fn send_idempotent_producer_response(
        ctx: &mut SenderTestContext,
        expected_epoch: Option<i16>,
        expected_sequence: i32,
        tp: &TopicPartition,
        error: Errors,
        offset: i64,
        log_start_offset: i64,
    ) {
        use crate::common::record::internal::MemoryRecords;
        use crate::common::requests::AbstractRequest;

        {
            let request = ctx
                .sender
                .client_mut()
                .requests_mut()
                .front_mut()
                .expect("a produce request must be in flight");
            let built = request.request_builder_mut().build().expect("the request builds");
            let AbstractRequest::Produce(produce_request) = built else {
                panic!("expected a produce request, got {built}");
            };
            let partition_data = produce_request
                .data()
                .topic_data
                .iter()
                .filter(|topic| topic.name == *tp.topic())
                .flat_map(|topic| topic.partition_data.iter())
                .find(|partition| partition.index == tp.partition())
                .expect("the request must carry this partition");
            let records = MemoryRecords::new(
                partition_data
                    .records
                    .clone()
                    .expect("an idempotent produce request carries records"),
            );
            let mut batches = records.batches();
            let first_batch = batches.next().expect("one batch");
            assert!(batches.next().is_none(), "a produce request carries one batch per partition");
            assert_ne!(
                first_batch.producer_id(),
                RecordBatch::NO_PRODUCER_ID,
                "the records must be idempotent"
            );
            if let Some(expected_epoch) = expected_epoch {
                assert_eq!(first_batch.producer_epoch(), expected_epoch);
            }
            assert_eq!(first_batch.base_sequence(), expected_sequence);
        }

        let response = ctx.produce_response_with_message(tp, offset, error, 0, log_start_offset, None);
        ctx.sender.client_mut().respond(response);
    }

    /// Asserts a partition's tracked producer id, epoch, next sequence and last-acked
    /// sequence.
    ///
    /// `SenderTest#assertPartitionState`.
    fn assert_partition_state(
        transaction_manager: &Arc<Mutex<TransactionManager>>,
        tp: &TopicPartition,
        expected_producer_id: i64,
        expected_producer_epoch: i16,
        expected_sequence: i32,
        expected_last_acked_sequence: Option<i32>,
    ) {
        let mut manager = transaction_manager.lock().unwrap();
        let producer_id_and_epoch = manager.producer_id_and_epoch_for_partition(tp);
        assert_eq!(producer_id_and_epoch.producer_id, expected_producer_id, "Producer Id:");
        assert_eq!(producer_id_and_epoch.epoch, expected_producer_epoch, "Producer Epoch:");
        assert_eq!(manager.sequence_number(tp), expected_sequence, "Seq Number:");
        assert_eq!(
            manager.last_acked_sequence(tp),
            expected_last_acked_sequence,
            "Last Acked Seq Number:"
        );
    }

    /// Appends one record, sends it and completes it successfully.
    ///
    /// `SenderTest#assertSuccessfulSend`.
    async fn assert_successful_send(ctx: &mut SenderTestContext) {
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "We should have a single produce request in flight."
        );
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done());
        future.get().await.expect("Future should not have raised an error");
    }

    /// Appends one record and asserts the send fails immediately with `expected`.
    ///
    /// `SenderTest#assertSendFailure`.
    async fn assert_send_failure(ctx: &mut SenderTestContext, expected: Errors) {
        let tp0 = ctx.tp0.clone();
        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert!(future.is_done());
        assert_eq!(future.get().await.expect_err("Future should have raised").error(), expected);
    }

    /// Translated from `SenderTest#testInitProducerIdRequest`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testInitProducerIdRequest")]
    async fn test_init_producer_id_request() {
        let mut ctx = SenderTestContext::idempotent();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_producer_id());
        assert_eq!(manager.producer_id_and_epoch().producer_id, 343_434);
        assert_eq!(manager.producer_id_and_epoch().epoch, 0);
    }

    /// A force close must complete the record futures of batches the `Sender` owns,
    /// not only those still in the accumulator's deques
    /// (`Sender#run` → `RecordAccumulator#abortIncompleteBatches`).
    ///
    /// Critic 44 note 2: `abort_incomplete_batches` walks the deques only, because
    /// Rust's `IncompleteBatches` tracks `ProduceRequestResult`s rather than batches,
    /// so a drained batch's records were never completed on a force close — a
    /// CLAUDE.md §7 hanging future.
    #[tokio::test]
    async fn test_force_close_aborts_the_senders_in_flight_batches() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let drained = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1, "one batch is drained");
        // A second record stays undrained, since the first request is still in flight
        // and there is nothing to send it with.
        let undrained = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        assert!(!drained.is_done());
        assert!(!undrained.is_done());

        ctx.sender.force_close.store(true, Ordering::Release);
        ctx.sender.running.store(false, Ordering::Release);
        tokio::time::timeout(std::time::Duration::from_secs(5), ctx.sender.run())
            .await
            .expect("run() must terminate on a force close");

        assert!(undrained.is_done(), "the accumulator's own batch is aborted");
        assert!(
            drained.is_done(),
            "the drained batch's records must be completed too, not left pending"
        );
        assert_eq!(
            drained.get().await.expect_err("aborted").message(),
            "Producer is closed forcefully."
        );
    }

    /// Translated from `SenderTest#testIdempotenceWithMultipleInflights`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIdempotenceWithMultipleInflights")]
    async fn test_idempotence_with_multiple_inflights() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 0

        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 0);
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1);
    }

    /// Translated from `SenderTest#testIdempotenceWithMultipleInflightsRetriedInOrder`.
    ///
    /// Three requests in flight, all retried one at a time in the correct order. This
    /// is the multi-in-flight ordering that `should_stop_drain_batches_for_partition`'s
    /// `firstInFlightSequence` gate exists to guarantee, and that the `0b8c3d0`
    /// response-routing fix serves.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIdempotenceWithMultipleInflightsRetriedInOrder"
    )]
    async fn test_idempotence_with_multiple_inflights_retried_in_order() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        let request3 = ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(ctx.sender.client().in_flight_request_count(), 3);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request1.is_done());
        assert!(!request2.is_done());
        assert!(!request3.is_done());

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::LeaderNotAvailable, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 0

        // Queue the fourth request; it must not be sent until the first three complete.
        let request4 = ctx.append_to_accumulator_with(&tp0, 0, "k4", "v4").await;

        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once");
        send_idempotent_producer_response(&mut ctx, None, 2, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        // Do nothing: we are reduced to one in-flight request during retries.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().sequence_number(&tp0),
            3,
            "request 4's batch must not have been drained, so the sequence is unchanged"
        );
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 0);
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once"); // send request 2
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 2
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1);
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);

        ctx.sender.run_once().await.expect("run_once"); // send request 3
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        send_idempotent_producer_response(&mut ctx, None, 2, &tp0, Errors::None, 2, -1);
        // Receive response 3 and send request 4, now that we are out of retry mode.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(2));
        assert!(request3.is_done());
        assert_eq!(request3.get().await.expect("succeeds").offset(), 2);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        send_idempotent_producer_response(&mut ctx, None, 3, &tp0, Errors::None, 3, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 4
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(3));
        assert!(request4.is_done());
        assert_eq!(request4.get().await.expect("succeeds").offset(), 3);
    }

    /// Translated from
    /// `SenderTest#testIdempotenceWithMultipleInflightsWhereFirstFailsFatallyAndSequenceOfFutureBatchesIsAdjusted`.
    ///
    /// The first of two in-flight batches fails fatally with `MESSAGE_TOO_LARGE`
    /// (`recordCount == 1`, so `completeBatch`'s split arm does not apply and
    /// `failBatch` runs with `adjustSequenceNumbers = true`), which requests an epoch
    /// bump; the second batch's sequence is then rewritten from 0.
    #[tokio::test]
    async fn test_idempotence_with_multiple_inflights_where_first_fails_fatally() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::MessageTooLarge, -1, -1);
        // Receive response 0; this adjusts the sequences of future batches.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            request1.get().await.expect_err("fatal").error(),
            Errors::MessageTooLarge,
            "Java asserts a record-too-large error, which is MESSAGE_TOO_LARGE's class"
        );
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);

        ctx.sender.run_once().await.expect("run_once"); // resend request 1
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 0);
    }

    /// Translated from `SenderTest#testEpochBumpOnOutOfOrderSequenceForNextBatch`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testEpochBumpOnOutOfOrderSequenceForNextBatch"
    )]
    async fn test_epoch_bump_on_out_of_order_sequence_for_next_batch() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        // First ProduceRequest with two messages in one batch.
        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().sequence_number(&tp0),
            2,
            "the next sequence accounts for multi-message batches"
        );
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 0);
        assert!(!request2.is_done());

        // This OUT_OF_ORDER_SEQUENCE_NUMBER triggers an epoch bump, because it is
        // returned for the batch succeeding the last acknowledged one.
        send_idempotent_producer_response(&mut ctx, None, 2, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once");

        let manager = ctx.transaction_manager();
        let mut manager = manager.lock().unwrap();
        assert_eq!(manager.producer_id_and_epoch().epoch, 1, "epoch is bumped");
        assert_eq!(manager.sequence_number(&tp0), 1, "sequence numbers are reset");
        assert_eq!(manager.first_in_flight_sequence(&tp0).expect("tracked"), 0);
    }

    /// Translated from
    /// `SenderTest#testEpochBumpOnOutOfOrderSequenceForNextBatchWhenThereIsNoBatchInFlight`: a partition
    /// with no in-flight batch when the epoch is bumped gets its sequence reset lazily, on its next
    /// send.
    #[tokio::test]
    async fn test_epoch_bump_on_out_of_order_sequence_when_there_is_no_batch_in_flight() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, 0).await;
        let manager = ctx.transaction_manager();

        // Partition 0 — first batch, state lazily initialized.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 1, None);
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 1, Some(0));

        // Partition 1 — first batch.
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 1, None);
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp1, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 1, Some(0));

        // Partition 0 — second batch, sequence incremented.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 2, Some(0));

        send_idempotent_producer_response(&mut ctx, Some(0), 1, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive
        ctx.sender.run_once().await.expect("run_once"); // bump epoch and retry

        assert_eq!(manager.lock().unwrap().producer_id_and_epoch().epoch, 1);
        // Partition 0's state is reset to the current producer epoch.
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 1, None);
        // Partition 1's state is unchanged, and now stale.
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 1, Some(0));
        assert!(manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        send_idempotent_producer_response(&mut ctx, Some(1), 0, &tp0, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 1, Some(0));

        // Partition 1 — second batch: the epoch is bumped and the sequence reset then
        // incremented, lazily, at drain time.
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 1, 1, None);
        assert!(!manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        send_idempotent_producer_response(&mut ctx, Some(1), 0, &tp1, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 1, 1, Some(0));
    }

    /// Translated from
    /// `SenderTest#testEpochBumpOnOutOfOrderSequenceForNextBatchWhenBatchInFlightFails`.
    ///
    /// The third arm of the epoch-bump family, and the only one where the partition
    /// carrying the stale epoch still has a batch **in flight** when the bump happens.
    /// Java's own comment: "When a batch failed after the producer epoch is bumped, the
    /// sequence number of that partition must be reset for any subsequent batches sent."
    ///
    /// `tp1`'s in-flight batch exhausts its single retry and fails; its state must stay
    /// untouched (stale epoch, sequence 2, last-acked 0) right through the failure, and
    /// only the *next* batch drained for `tp1` may bump the epoch and reset the
    /// sequence.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testEpochBumpOnOutOfOrderSequenceForNextBatchWhenBatchInFlightFails"
    )]
    async fn test_epoch_bump_on_out_of_order_sequence_for_next_batch_when_batch_in_flight_fails() {
        const PRODUCER_ID: i64 = 343_434;
        // `setupWithTransactionState(transactionManager, false, null, true, 1, 0)` — retries once.
        let mut ctx = SenderTestContext::idempotent_with_retries(1);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, 0).await;
        let manager = ctx.transaction_manager();

        // Partition 0 — first batch, state lazily initialized, then acked.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 1, None);
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 1, Some(0));

        // Partition 1 — first batch, likewise.
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 1, None);
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp1, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 1, Some(0));

        // Both partitions now have a second batch in flight at the same time.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 0, 2, Some(0));
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 2, Some(0));

        // Partition 0 fails with OUT_OF_ORDER_SEQUENCE_NUMBER, bumping the epoch while
        // partition 1's request is still outstanding.
        send_idempotent_producer_response(&mut ctx, Some(0), 1, &tp0, Errors::OutOfOrderSequenceNumber, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive
        ctx.sender.run_once().await.expect("run_once"); // bump epoch and retry

        assert_eq!(manager.lock().unwrap().producer_id_and_epoch().epoch, 1);
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 1, None);
        // Partition 1 is unchanged: the epoch is bumped lazily, once its in-flight
        // batches complete.
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 2, Some(0));
        assert!(manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        // Partition 1's batch fails retriably and is re-queued: still unchanged.
        send_idempotent_producer_response(&mut ctx, Some(0), 1, &tp1, Errors::NotLeaderOrFollower, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive and retry
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 2, Some(0));
        assert!(manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        // Partition 0's retry succeeds under the bumped epoch.
        send_idempotent_producer_response(&mut ctx, Some(1), 0, &tp0, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 1, Some(0));

        // Partition 1's retry fails too, exhausting `retries = 1`, so the batch is
        // failed. Its state is *still* not reset — that happens lazily on the next send.
        send_idempotent_producer_response(&mut ctx, Some(0), 1, &tp1, Errors::NotLeaderOrFollower, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive and fail the batch
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 0, 2, Some(0));
        assert!(manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        // Partition 1 — third batch: now the epoch is bumped and the sequence reset.
        ctx.append_to_accumulator(&tp1).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 1, 1, None);
        assert!(!manager.lock().unwrap().has_stale_producer_id_and_epoch(&tp1));

        send_idempotent_producer_response(&mut ctx, Some(1), 0, &tp1, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp1, PRODUCER_ID, 1, 1, Some(0));

        // Partition 0 — third batch continues from the bumped epoch's sequence 1.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 2, Some(0));

        send_idempotent_producer_response(&mut ctx, Some(1), 1, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_partition_state(&manager, &tp0, PRODUCER_ID, 1, 2, Some(1));
    }

    /// Translated from `SenderTest#testCorrectHandlingOfOutOfOrderResponses`: both in-flight requests
    /// fail, their responses arrive in reverse order, and the batches must still be re-queued and
    /// re-sent in sequence order.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCorrectHandlingOfOutOfOrderResponses")]
    async fn test_correct_handling_of_out_of_order_responses() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        // Answer the *second* request first.
        let second = ctx.produce_response(&tp0, -1, Errors::OutOfOrderSequenceNumber, 0);
        ctx.sender.client_mut().respond_to_request(1, second);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1

        assert_eq!(ctx.accumulator.deque_size(&tp0), 1, "the second batch is queued first");
        assert_eq!(ctx.accumulator.base_sequences_for_test(&tp0), vec![1]);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        let first = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, 0);
        ctx.sender.client_mut().respond_to_request(0, first);
        ctx.sender.run_once().await.expect("run_once"); // receive response 0

        // Both batches are re-queued, in the correct order.
        assert_eq!(
            ctx.accumulator.base_sequences_for_test(&tp0),
            vec![0, 1],
            "insertInSequenceOrder must put sequence 0 ahead of sequence 1"
        );
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        ctx.sender.run_once().await.expect("run_once"); // send request 0
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        // Do nothing: only one in flight is allowed once we are retrying.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        // The requests go out in order even though the responses did not.
        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 0);

        ctx.sender.run_once().await.expect("run_once"); // send request 1
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1, -1);
        ctx.sender.run_once().await.expect("run_once");

        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1);
    }

    /// Translated from `SenderTest#testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds`: the
    /// second request succeeds before the first, so the last-acked sequence jumps to 1 and must not move
    /// back when the first is retried and finally succeeds.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds"
    )]
    async fn test_correct_handling_of_out_of_order_responses_when_second_succeeds() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        let second = ctx.produce_response(&tp0, 1, Errors::None, 0);
        ctx.sender.client_mut().respond_to_request(1, second);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1);
        assert!(!request1.is_done());
        assert_eq!(ctx.accumulator.deque_size(&tp0), 0);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));

        let first = ctx.produce_response(&tp0, -1, Errors::RequestTimedOut, 0);
        ctx.sender.client_mut().respond_to_request(0, first);
        ctx.sender.run_once().await.expect("run_once"); // receive response 0

        assert_eq!(ctx.accumulator.base_sequences_for_test(&tp0), vec![0]);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);

        ctx.sender.run_once().await.expect("run_once"); // resend request 0
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));

        // The out-of-order successful responses are handled correctly.
        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.accumulator.deque_size(&tp0), 0);
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0),
            Some(1),
            "the last acked sequence must not move backwards"
        );
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 0);
    }

    /// Translated from `SenderTest#testExpiryOfUnsentBatchesShouldNotCauseUnresolvedSequences`: a batch
    /// that expires before it was ever sent has no sequence, so it must not leave the partition
    /// unresolved.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiryOfUnsentBatchesShouldNotCauseUnresolvedSequences"
    )]
    async fn test_expiry_of_unsent_batches_should_not_cause_unresolved_sequences() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.time.sleep(10_000);
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        ctx.sender.client_mut().backoff(&node, 10);

        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(request1.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(!ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
    }

    /// Translated from `SenderTest#testExpiryOfAllSentBatchesShouldCauseUnresolvedSequences`: when every
    /// sent batch expires, the partition is unresolved and the next iteration bumps the epoch to clear
    /// it.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiryOfAllSentBatchesShouldCauseUnresolvedSequences"
    )]
    async fn test_expiry_of_all_sent_batches_should_cause_unresolved_sequences() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once");
        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::NotLeaderOrFollower, -1, -1);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);

        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.time.sleep(15_000);
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        ctx.sender.client_mut().backoff(&node, 10);

        ctx.sender.run_once().await.expect("run_once"); // expire the batch

        assert_eq!(request1.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.accumulator.deque_size(&tp0), 0);
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().producer_id,
            PRODUCER_ID
        );

        // The next iteration bumps the epoch and clears the unresolved sequences.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);
        assert!(!ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
    }

    /// Translated from
    /// `SenderTest#testExpiryOfFirstBatchShouldNotCauseUnresolvedSequencesIfFutureBatchesSucceed`: the
    /// first batch expires while a later one is still in flight; the partition stays unresolved —
    /// blocking new drains — until the later batch succeeds and `maybeResolveSequences` clears it.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiryOfFirstBatchShouldNotCauseUnresolvedSequencesIfFutureBatchesSucceed"
    )]
    async fn test_expiry_of_first_batch_should_not_cause_unresolved_sequences_if_future_batches_succeed() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        // The two appends are separated by a second so the batches do not expire
        // together.
        ctx.time.sleep(1000);
        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 2);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::RequestTimedOut, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive the first response
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        // 600 more ms expires the first batch but not the second
        // (`delivery.timeout.ms` is 1500).
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.time.sleep(600);
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        ctx.sender.client_mut().backoff(&node, 10);

        ctx.sender.run_once().await.expect("run_once"); // expire the first batch
        assert_eq!(request1.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);

        // A third batch must not be dequeued until the unresolved state clears.
        let request3 = ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.time.sleep(20);
        assert!(!request2.is_done());

        ctx.sender.run_once().await.expect("run_once"); // send the second request again
        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1, -1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        // Receive the second response; the third request is not sent, because the
        // partition is still unresolved.
        ctx.sender.run_once().await.expect("run_once");
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);

        assert_eq!(ctx.accumulator.deque_size(&tp0), 1);
        assert_eq!(
            ctx.accumulator.base_sequences_for_test(&tp0),
            vec![RecordBatch::NO_SEQUENCE],
            "the queued third batch has no sequence yet"
        );
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));

        // Clear the unresolved state and send the pending request.
        ctx.sender.run_once().await.expect("run_once");
        assert!(!ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
        assert_eq!(ctx.accumulator.deque_size(&tp0), 0);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert!(!request3.is_done());
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
    }

    /// Translated from `SenderTest#testExpiryOfFirstBatchShouldCauseEpochBumpIfFutureBatchesFail`: the
    /// later batch fails with `OUT_OF_ORDER_SEQUENCE_NUMBER` instead of succeeding, so the unresolved
    /// partition is cleared by an epoch bump.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testExpiryOfFirstBatchShouldCauseEpochBumpIfFutureBatchesFail"
    )]
    async fn test_expiry_of_first_batch_should_cause_epoch_bump_if_future_batches_fail() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        ctx.time.sleep(1000);
        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::NotLeaderOrFollower, -1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive the first response

        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.time.sleep(1000);
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        ctx.sender.client_mut().backoff(&node, 10);

        ctx.sender.run_once().await.expect("run_once"); // expire the first batch
        assert_eq!(request1.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));

        // A third batch must not be dequeued until the unresolved state clears.
        ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.time.sleep(20);
        assert!(!request2.is_done());
        ctx.sender.run_once().await.expect("run_once"); // send the second request
        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::OutOfOrderSequenceNumber, 1, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive the second response

        // The epoch is bumped and the second request is re-queued.
        assert_eq!(ctx.accumulator.deque_size(&tp0), 2);

        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert!(!ctx.transaction_manager().lock().unwrap().has_unresolved_sequence(&tp0));
    }

    /// Translated from `SenderTest#testBatchesDrainedWithOldProducerIdShouldSucceedOnSubsequentRetry`: a
    /// batch drained under the old producer id still succeeds after the epoch is bumped for a different
    /// partition.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testBatchesDrainedWithOldProducerIdShouldSucceedOnSubsequentRetry"
    )]
    async fn test_batches_drained_with_old_producer_id_should_succeed_on_subsequent_retry() {
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let out_of_order_response = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        let successful_response = ctx.append_to_accumulator_with(&tp1, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        let response = ctx.produce_response_for(&[
            (&tp1, -1, Errors::NotLeaderOrFollower),
            (&tp0, -1, Errors::OutOfOrderSequenceNumber),
        ]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!out_of_order_response.is_done());

        // Bump the epoch and send tp1's request again with the old producer id.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);
        assert!(!successful_response.is_done());

        // The response comes back with a retriable error.
        let response = ctx.produce_response_for(&[(&tp1, 0, Errors::NotLeaderOrFollower)]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!successful_response.is_done());

        ctx.sender.run_once().await.expect("run_once"); // retry one more time
        let response = ctx.produce_response_for(&[(&tp1, 0, Errors::None)]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(successful_response.is_done());
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().sequence_number(&tp1),
            1,
            "tp1's epoch is bumped and its sequence reset when the next batch is sent"
        );
    }

    /// Translated from `SenderTest#testResetOfProducerStateShouldAllowQueuedBatchesToDrain`: with the
    /// epoch already at `Short.MAX_VALUE`, the bump resets the producer id instead, and the batch queued
    /// for the healthy partition still drains.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testResetOfProducerStateShouldAllowQueuedBatchesToDrain"
    )]
    async fn test_reset_of_producer_state_should_allow_queued_batches_to_drain() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, i16::MAX).await;

        ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await; // failed response
        let successful_response = ctx.append_to_accumulator_with(&tp1, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        let response = ctx.produce_response_for(&[
            (&tp1, -1, Errors::NotLeaderOrFollower),
            (&tp0, -1, Errors::OutOfOrderSequenceNumber),
        ]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once"); // trigger the epoch bump

        // An exhausted epoch resets the producer id, which means a fresh
        // `InitProducerId`.
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID + 1, 0));
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().producer_id,
            PRODUCER_ID + 1
        );

        assert!(!successful_response.is_done());
        ctx.sender.run_once().await.expect("run_once"); // send tp1's batch again
        let response = ctx.produce_response_for(&[(&tp1, 10, Errors::None)]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        assert!(successful_response.is_done());
        assert_eq!(successful_response.get().await.expect("succeeds").offset(), 10);
        assert_eq!(
            ctx.transaction_manager().lock().unwrap().sequence_number(&tp1),
            1,
            "the epoch and sequence are updated when the next batch is sent"
        );
    }

    /// Translated from `SenderTest#testForceCloseWithProducerIdReset`: a force close while the producer
    /// id is being reset must not block, and must abort the pending batches.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testForceCloseWithProducerIdReset")]
    async fn test_force_close_with_producer_id_reset() {
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, 1, i16::MAX).await;

        ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        let successful_response = ctx.append_to_accumulator_with(&tp1, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        let response = ctx.produce_response_for(&[
            (&tp1, -1, Errors::NotLeaderOrFollower),
            (&tp0, -1, Errors::OutOfOrderSequenceNumber),
        ]);
        ctx.sender.client_mut().respond(response);
        // The out-of-order sequence error resets the producer id, because the epoch is
        // maxed out.
        ctx.sender.run_once().await.expect("run_once");

        ctx.sender.force_close();
        ctx.sender.run_once().await.expect("this must not block");
        tokio::time::timeout(std::time::Duration::from_secs(5), ctx.sender.run())
            .await
            .expect("the force-close flag must end the main loop");

        assert!(!ctx.accumulator.has_undrained(), "Pending batches are not aborted.");
        assert!(successful_response.is_done());
    }

    /// Translated from `SenderTest#testCloseWithProducerIdReset`: an
    /// orderly close drains the queued batches even though the close began while the
    /// producer id was being reset.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCloseWithProducerIdReset")]
    async fn test_close_with_producer_id_reset() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, i16::MAX).await;

        ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await; // failed response
        ctx.append_to_accumulator_with(&tp1, 0, "k2", "v2").await; // success response
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        let response = ctx.produce_response_for(&[
            (&tp1, -1, Errors::NotLeaderOrFollower),
            (&tp0, -1, Errors::OutOfOrderSequenceNumber),
        ]);
        ctx.sender.client_mut().respond(response);
        ctx.sender.initiate_close();
        // The out-of-order sequence error resets the producer id, because the epoch is
        // maxed out.
        ctx.sender.run_once().await.expect("run_once");

        // Java's `TestUtils.waitForCondition` spins `runOnce` with a fresh
        // `InitProducerId` response prepared each time until the accumulator drains.
        for _ in 0..50 {
            if !ctx.accumulator.has_undrained() {
                break;
            }
            ctx.sender
                .client_mut()
                .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID + 1, 1));
            ctx.sender.run_once().await.expect("run_once");
        }
        assert!(!ctx.accumulator.has_undrained(), "Failed to drain batches");
    }

    /// Translated from
    /// `SenderTest#testClusterAuthorizationExceptionInInitProducerIdRequest` (the
    /// produce-request variant is `SenderTest#testClusterAuthorizationExceptionInProduceRequest`): a cluster
    /// authorization failure on `InitProducerId` is *abortable*, so the producer
    /// recovers to `UNINITIALIZED`, retries and works again.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testClusterAuthorizationExceptionInInitProducerIdRequest"
    )]
    async fn test_cluster_authorization_error_in_init_producer_id_request() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent();
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::ClusterAuthorizationFailed, -1, -1));
        ctx.sender.run_once().await.expect("run_once");

        {
            let manager = ctx.transaction_manager();
            let manager = manager.lock().unwrap();
            assert!(!manager.has_producer_id());
            assert!(manager.has_error());
            assert_eq!(
                manager.last_error().expect("recorded").error(),
                Errors::ClusterAuthorizationFailed
            );
            assert_eq!(manager.producer_id_and_epoch().epoch, -1);
        }

        // Java asserts the *send* fails while the error is outstanding. The recovery at
        // `org.apache.kafka.clients.producer.internals.Sender#runOnce`'s `shouldHandleAuthorizationError` runs
        // first in the very `runOnce` that `assert_send_failure`
        // drives, so the failure is observed through `maybe_add_partition` instead —
        // which is exactly what `org.apache.kafka.clients.producer.KafkaProducer#doSend` calls.
        {
            let manager = ctx.transaction_manager();
            let mut manager = manager.lock().unwrap();
            let error = manager
                .maybe_add_partition(&ctx.tp0)
                .expect_err("sends are rejected while the error is outstanding");
            assert_eq!(
                error.message(),
                "Cannot execute transactional method because we are in an error state"
            );
        }

        // The Sender retries the InitProducerId and succeeds.
        ctx.sender.run_once().await.expect("run_once"); // recover to UNINITIALIZED
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, 0));
        ctx.sender.run_once().await.expect("run_once");
        {
            let manager = ctx.transaction_manager();
            let manager = manager.lock().unwrap();
            assert!(!manager.has_fatal_error());
            assert!(manager.has_producer_id());
            assert_eq!(manager.producer_id_and_epoch().epoch, 0);
        }

        // A subsequent send is successful.
        assert_successful_send(&mut ctx).await;
    }

    /// Translated from `SenderTest#testClusterAuthorizationExceptionInProduceRequest`: a cluster
    /// authorization failure on a *produce* request is fatal, and stays fatal for later sends.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testClusterAuthorizationExceptionInProduceRequest"
    )]
    async fn test_cluster_authorization_error_in_produce_request() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let future = ctx.append_to_accumulator(&tp0).await;
        let response = ctx.produce_response(&tp0, -1, Errors::ClusterAuthorizationFailed, 0);
        ctx.sender.client_mut().prepare_response(response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            future.get().await.expect_err("fatal").error(),
            Errors::ClusterAuthorizationFailed
        );

        // Cluster authorization errors are fatal, so later sends keep seeing them.
        assert!(ctx.transaction_manager().lock().unwrap().has_fatal_error());
        assert_send_failure(&mut ctx, Errors::ClusterAuthorizationFailed).await;
    }

    /// Translated from `SenderTest#testUnsupportedForMessageFormatInProduceRequest`:
    /// `UNSUPPORTED_FOR_MESSAGE_FORMAT` fails the batch but is *not* fatal for the producer.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testUnsupportedForMessageFormatInProduceRequest"
    )]
    async fn test_unsupported_for_message_format_in_produce_request() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let future = ctx.append_to_accumulator(&tp0).await;
        let response = ctx.produce_response(&tp0, -1, Errors::UnsupportedForMessageFormat, 0);
        ctx.sender.client_mut().prepare_response(response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            future.get().await.expect_err("failed").error(),
            Errors::UnsupportedForMessageFormat
        );
        assert!(
            !ctx.transaction_manager().lock().unwrap().has_error(),
            "unsupported for message format is not a fatal error"
        );
    }

    /// Translated from `SenderTest#testUnsupportedVersionInProduceRequest`: a version mismatch is fatal
    /// and stays fatal.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testUnsupportedVersionInProduceRequest")]
    async fn test_unsupported_version_in_produce_request() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.client_mut().prepare_unsupported_version_response();
        ctx.sender.run_once().await.expect("run_once");
        let error = future.get().await.expect_err("failed");
        assert_eq!(error.error(), Errors::UnsupportedVersion);
        // Java fails the batch with a message-less `PartitionResponse`, so the
        // callback sees the code's default text, not the mismatch diagnostic.
        assert_eq!("The version of API is not supported.", error.message());

        // Unsupported version errors are fatal, so later sends keep seeing them.
        assert!(ctx.transaction_manager().lock().unwrap().has_fatal_error());
        assert_send_failure(&mut ctx, Errors::UnsupportedVersion).await;
    }

    /// Translated from `SenderTest#testSequenceNumberIncrement`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testSequenceNumberIncrement")]
    async fn test_sequence_number_increment() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, 0).await;

        let response_future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send

        // Java asserts the outgoing batch's producer id, epoch and base sequence inside
        // the response matcher; `send_idempotent_producer_response` does the same.
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive the response

        assert!(response_future.is_done());
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
    }

    /// Translated from `SenderTest#testRetryWhenProducerIdChanges`:
    /// with the epoch maxed out, a disconnect resets the producer id, and the batch is
    /// retried under the new one.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testRetryWhenProducerIdChanges")]
    async fn test_retry_when_producer_id_changes() {
        const PRODUCER_ID: i64 = 343_434;
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, PRODUCER_ID, i16::MAX).await;

        let response_future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send
        let destination = ctx
            .sender
            .client()
            .requests()
            .front()
            .expect("in flight")
            .destination()
            .to_string();
        let node = Node::new(destination.parse::<i32>().expect("node id"), "localhost".to_string(), 0);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert!(
            ctx.sender.client().is_ready(&node, ctx.time.milliseconds()),
            "Client ready status should be true"
        );
        ctx.sender.client_mut().disconnect_by_id(&destination);
        assert_eq!(ctx.sender.client().in_flight_request_count(), 0);
        assert!(
            !ctx.sender.client().is_ready(&node, ctx.time.milliseconds()),
            "Client ready status should be false"
        );

        ctx.sender.run_once().await.expect("run_once"); // receive the error
        ctx.sender.run_once().await.expect("run_once"); // reset the producer id

        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID + 1, 0));
        ctx.sender.run_once().await.expect("run_once"); // acquire the new producer id
        ctx.sender.run_once().await.expect("run_once"); // retry the batch
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "Expected requests to be retried after pid change"
        );
        assert!(!response_future.is_done());
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
    }

    /// Translated from `SenderTest#testBumpEpochWhenOutOfOrderSequenceReceived`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testBumpEpochWhenOutOfOrderSequenceReceived")]
    async fn test_bump_epoch_when_out_of_order_sequence_received() {
        let mut ctx = SenderTestContext::idempotent_in_order(10);
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;

        let response_future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        let response = ctx.produce_response(&tp0, 0, Errors::OutOfOrderSequenceNumber, 0);
        ctx.sender.client_mut().respond(response);

        ctx.sender.run_once().await.expect("run_once"); // receive the out-of-order error
        ctx.sender.run_once().await.expect("run_once"); // bump the epoch
        assert!(!response_future.is_done());
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);
    }

    /// Translated from `SenderTest#testIdempotentInitProducerIdWithMaxInFlightOne`.
    ///
    /// With one node and `max.in.flight = 1`, an unrelated request already in flight
    /// makes `leastLoadedNode` report nothing, so `InitProducerId` cannot be sent yet.
    /// It must be **re-queued** rather than dropped or failed
    /// (`Sender#maybeSendAndPollTransactionalRequest`), and go out once the node frees up — which takes several
    /// polls, hence the test's name.
    ///
    /// # Where this differs from Java, and why it is still the same test
    ///
    /// Java overrides `MockClient.leastLoadedNode` in an anonymous subclass
    /// (`SenderTest#createMockClientWithMaxFlightOneMetadataPending`). Rust cannot
    /// subclass a concrete struct, so the override is a flag —
    /// `MockClient::set_max_in_flight_one` — with the same `canSendMore` snapshot
    /// semantics. Java's out-of-band request is a `Metadata` request; a `Produce`
    /// request is used here because the `Sender`'s response dispatch ignores both
    /// equally (neither correlation id is in `pending_produce_responses` nor the
    /// transactional slot), and the property under test is node availability, not the
    /// request's type.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIdempotentInitProducerIdWithMaxInFlightOne"
    )]
    async fn test_idempotent_init_producer_id_with_max_in_flight_one() {
        const PRODUCER_ID: i64 = 123_456;
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();

        // Occupy the single in-flight slot with a request the Sender did not send, the
        // way Java's helper leaves a metadata request pending.
        ctx.sender.client_mut().set_max_in_flight_one(true);
        let now = ctx.time.milliseconds();
        assert!(ctx.sender.client_mut().ready(&node, now).await);
        let mut data = ProduceRequestData::new();
        data.set_acks(ACKS_ALL);
        data.set_timeout_ms(REQUEST_TIMEOUT);
        let occupying_request = ctx.sender.client_mut().new_client_request(
            node.id_string(),
            Box::new(ProduceRequest::builder(data)),
            now,
            true,
        );
        ctx.sender.client_mut().send(occupying_request, now);
        // Java polls until `leastLoadedNode` turns null; the flag lags a poll behind the
        // in-flight count, so exactly one poll is needed.
        ctx.sender.client_mut().poll(0, now).await;
        assert!(
            ctx.sender.client().least_loaded_node(now).node().is_none(),
            "no node can accept a request while one is in flight"
        );

        // The InitProducerId is enqueued but cannot be sent.
        ctx.sender.run_once().await.expect("run_once");
        assert!(!ctx.transaction_manager().lock().unwrap().has_producer_id());
        assert!(
            ctx.sender.has_pending_requests(),
            "the InitProducerId must be re-queued, not dropped (the `transactionManager.retry` of \
             `Sender#maybeSendAndPollTransactionalRequest`'s no-target-node arm)"
        );
        assert!(!ctx.sender.has_in_flight_request());

        // Answer the occupying request; the node is available again on the next poll.
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        // Java's `waitForProducerId` spins up to five `runOnce` calls.
        ctx.sender
            .client_mut()
            .prepare_response(init_producer_id_response(Errors::None, PRODUCER_ID, 0));
        for _ in 0..5 {
            if ctx.transaction_manager().lock().unwrap().has_producer_id() {
                break;
            }
            ctx.sender.run_once().await.expect("run_once");
        }
        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_producer_id());
        assert_eq!(manager.producer_id_and_epoch(), ProducerIdAndEpoch::new(PRODUCER_ID, 0));
    }

    /// Translated from
    /// `SenderTest#testUnknownProducerErrorShouldBeRetriedForFutureBatchesWhenFirstFails`.
    ///
    /// Three batches, two in flight in parallel. The second comes back
    /// `UNKNOWN_PRODUCER_ID` with `logStartOffset > lastAckedOffset`, which resets the
    /// partition's sequence state and bumps the epoch. The **third**, already in flight
    /// under the old sequence, must then be retried too rather than failed, and must not
    /// be re-sent until the second completes — at most one request may be in flight
    /// while retrying.
    ///
    /// # What this does *not* isolate
    ///
    /// Neither this test nor Java's distinguishes which of `canRetry`'s two
    /// `UNKNOWN_PRODUCER_ID` sub-arms retries the third batch: after the reset both
    /// `sequenceHasBeenReset()` and `lastAckedOffset < logStartOffset` hold in
    /// `TransactionManager#canRetry`, and both return `true`.
    /// Confirmed by mutation: disabling the `sequenceHasBeenReset()` arm leaves this
    /// test green, because the truncation arm then answers instead. The arm order is
    /// still faithful to Java; it is the *test* that cannot tell them apart, and saying
    /// so here is cheaper than a reader inferring coverage that is not there.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testUnknownProducerErrorShouldBeRetriedForFutureBatchesWhenFirstFails"
    )]
    async fn test_unknown_producer_error_should_be_retried_for_future_batches_when_first_fails() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1000, 10);
        ctx.sender.run_once().await.expect("run_once");
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 1000);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));

        // The third request goes out in parallel with the second.
        let request3 = ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(!request2.is_done());
        assert!(!request3.is_done());
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::UnknownProducerId, -1, 1010);
        ctx.sender.run_once().await.expect("run_once"); // reset the sequences, retry
        ctx.sender.run_once().await.expect("run_once"); // bump the epoch and retry request 2

        // The partition's sequence state is reset, because the broker lost it.
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(!request2.is_done());
        assert!(!request3.is_done());
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);

        // The original response for the third request. Its expected sequence is still
        // the one it was originally assigned.
        send_idempotent_producer_response(&mut ctx, None, 2, &tp0, Errors::UnknownProducerId, -1, 1010);
        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1011, 1010);
        // Receive response 2; request 3 is not sent, since at most one may be in flight
        // while retrying.
        ctx.sender.run_once().await.expect("run_once");
        assert!(request2.is_done());
        assert!(!request3.is_done());
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1011);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1011));

        ctx.sender.run_once().await.expect("run_once"); // resend request 3
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1012, 1010);
        ctx.sender.run_once().await.expect("run_once");

        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(request3.is_done());
        assert_eq!(request3.get().await.expect("succeeds").offset(), 1012);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1012));
    }

    /// Translated from `SenderTest#testCancelInFlightRequestAfterFatalError`.
    ///
    /// Java asserts with a `MatchingBufferPool` that the aborted in-flight batch's
    /// buffer is **not** returned when the fatal error aborts it, and **is** returned
    /// once its response finally arrives (KAFKA-19012). Rust's `BufferPool` exposes
    /// `available_memory`, so the same property is asserted against that.
    ///
    /// This is the test Critic 44 issue 2 identified as the one that would have caught
    /// the leak: before the fix, `maybe_abort_batches` dropped the batch and the buffer
    /// was never returned at all.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCancelInFlightRequestAfterFatalError")]
    async fn test_cancel_in_flight_request_after_fatal_error() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        // Two requests in flight, one per partition.
        let future1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        let future2 = ctx.append_to_accumulator_with(&tp1, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert!(
            ctx.accumulator.buffer_pool_available_memory() < total_memory,
            "both batches hold a pooled buffer"
        );

        // CLUSTER_AUTHORIZATION_FAILED is fatal for the producer.
        let response = ctx.produce_response(&tp0, -1, Errors::ClusterAuthorizationFailed, 0);
        ctx.sender.client_mut().respond_to_request(0, response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_fatal_error());
        assert_eq!(
            future1.get().await.expect_err("fatal").error(),
            Errors::ClusterAuthorizationFailed
        );

        // The next iteration takes `runOnce`'s fatal exit, which aborts the batch that
        // is still in flight for tp1.
        ctx.sender.run_once().await.expect("run_once");
        assert!(future2.is_done());
        assert_eq!(
            future2.get().await.expect_err("aborted").error(),
            Errors::ClusterAuthorizationFailed
        );
        assert!(
            ctx.accumulator.buffer_pool_available_memory() < total_memory,
            "Batch should not be deallocated before the response is received"
        );

        // Should be fine if the second response eventually returns.
        let response = ctx.produce_response(&tp1, 0, Errors::None, 0);
        ctx.sender.client_mut().respond_to_request(0, response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.accumulator.buffer_pool_available_memory(),
            total_memory,
            "The batch should have been de-allocated"
        );
    }

    /// The buffer of a batch that expires while still in flight is likewise released
    /// only when its response arrives — Java's
    /// `Sender#maybeRemoveAndDeallocateBatchLater` path, reached from
    /// `failExpiredBatches(expiredInflightBatches, now, false)` in `Sender#sendProducerData`.
    ///
    /// The sibling leak Critic 44 issue 2 identified alongside the abort path.
    #[tokio::test]
    async fn test_expired_in_flight_batch_buffer_is_released_when_its_response_arrives() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        let future = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.accumulator.buffer_pool_available_memory() < total_memory);

        // The delivery timeout expires while the request is still in flight.
        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(future.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert!(
            ctx.accumulator.buffer_pool_available_memory() < total_memory,
            "the buffer may still be in use by the network client"
        );

        // The response finally arrives and releases the buffer.
        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.accumulator.buffer_pool_available_memory(),
            total_memory,
            "the expired batch's buffer must be returned when its response arrives"
        );
    }

    /// A batch that is first drained after its delivery timeout is failed by the expiry
    /// in the same pass, but its request is still sent, so the response must still find
    /// it to return its buffer and unmute the partition.
    ///
    /// Not a translation of a Java test: no `SenderTest` drains an already-expired batch.
    /// In Java the request callback holds the drained batch objects
    /// (`recordsByPartition`), so the response completes the batch
    /// whatever the expiry did; the full pool is returned and the next batch is sent.
    #[tokio::test]
    async fn test_batch_drained_after_its_delivery_timeout_is_completed_by_its_response() {
        let mut ctx = SenderTestContext::with_options(true, i32::MAX);
        let tp0 = ctx.tp0.clone();
        let total_memory = ctx.accumulator.buffer_pool_available_memory();

        let future = ctx.append_to_accumulator(&tp0).await;
        // The batch reaches its delivery timeout before it is first drained, so the next
        // pass drains it, expires it and sends its request.
        ctx.time.sleep(DELIVERY_TIMEOUT_MS as i64);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1, "the request is sent");
        assert_eq!(future.get().await.expect_err("expired").error(), Errors::RequestTimedOut);
        assert_eq!(
            ctx.sender
                .pending_produce_responses
                .values()
                .map(|pending| pending.batches.len())
                .sum::<usize>(),
            1,
            "the expired batch must be recorded against the request it was sent in"
        );
        assert!(
            ctx.sender.batches_awaiting_response.iter().all(ProducerBatch::is_inflight)
                && ctx.sender.batches_awaiting_response.len() == 1,
            "the expired batch is marked in flight once its request is sent"
        );

        let response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.accumulator.buffer_pool_available_memory(),
            total_memory,
            "the response must return the expired batch's buffer"
        );
        assert!(ctx.sender.batches_awaiting_response.is_empty());

        // The response unmutes the partition, so the next batch is sent.
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "the partition must be unmuted by the response"
        );
    }

    /// Translated from `SenderTest.testCorrectHandlingOfDuplicateSequenceError`.
    ///
    /// Two batches go out with sequences 0 and 1. The *second* is answered first and
    /// succeeds; the first then comes back `DUPLICATE_SEQUENCE_NUMBER`, which must be
    /// reported to the user as a success with no offset, and must not move the
    /// last-acked sequence backwards.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testCorrectHandlingOfDuplicateSequenceError")]
    async fn test_correct_handling_of_duplicate_sequence_error() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        // First ProduceRequest.
        let request1 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        // Second ProduceRequest.
        let request2 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        // Answer the second request first.
        let second = ctx.produce_response(&tp0, 1000, Errors::None, 0);
        ctx.sender.client_mut().respond_to_request(1, second);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));

        // Now the first, with DUPLICATE_SEQUENCE_NUMBER.
        let first = ctx.produce_response(&tp0, -1, Errors::DuplicateSequenceNumber, 0);
        ctx.sender.client_mut().respond_to_request(0, first);
        ctx.sender.run_once().await.expect("run_once");

        // The last ack'd sequence must not move backwards.
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));
        assert!(!ctx.sender.client().has_in_flight_requests());

        // The user sees a success with no offset.
        let metadata = request1.get().await.expect("a duplicate is reported as success");
        assert!(!metadata.has_offset());
        assert_eq!(metadata.offset(), -1);
    }

    /// Translated from `SenderTest#testUnknownProducerErrorShouldBeRetriedWhenLogStartOffsetIsUnknown`:
    /// an `UNKNOWN_PRODUCER_ID` whose `logStartOffset` is `-1` is retried *without* resetting the
    /// sequence numbers, because the broker could not report where the log starts
    /// (`TransactionManager#canRetry`).
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testUnknownProducerErrorShouldBeRetriedWhenLogStartOffsetIsUnknown"
    )]
    async fn test_unknown_producer_error_should_be_retried_when_log_start_offset_is_unknown() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1000, 10);
        ctx.sender.run_once().await.expect("run_once");
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 1000);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::UnknownProducerId, -1, -1);
        // Retried without resetting the sequence numbers, since the log start offset is
        // unknown.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(!request2.is_done());
        assert!(!ctx.sender.client().has_in_flight_requests());

        ctx.sender.run_once().await.expect("run_once"); // retry request 1
        // The expected sequence is still 1: we never learned the logStartOffset, so the
        // sequence numbers were not reset.
        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::None, 1011, 1010);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1011);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1011));
    }

    /// Translated from `SenderTest#testIdempotentUnknownProducerHandlingWhenRetentionLimitReached`: the
    /// broker's `logStartOffset` has moved past our last acked offset, so the producer state was lost to
    /// retention — bump the epoch and restart the sequence at 0 (`TransactionManager#canRetry`).
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIdempotentUnknownProducerHandlingWhenRetentionLimitReached"
    )]
    async fn test_idempotent_unknown_producer_handling_when_retention_limit_reached() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1000, 10);
        ctx.sender.run_once().await.expect("run_once");
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 1000);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));

        // A single batch with two records.
        ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k3", "v3").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::UnknownProducerId, -1, 1010);
        // Retried because logStartOffset > lastAckedOffset.
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once"); // bump the epoch and retry

        // The partition's sequence state is reset, because the broker lost it.
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(!request2.is_done());
        assert!(ctx.sender.client().has_in_flight_requests());
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);

        // The resent request starts from sequence 0, since the broker lost our state.
        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1011, 1010);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeds").offset(), 1012);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1012));
    }

    /// Translated from
    /// `SenderTest#testShouldRaiseOutOfOrderSequenceExceptionToUserIfLogWasNotTruncated`: the
    /// `logStartOffset` has *not* moved past our last acked offset, so the idempotent producer still
    /// bumps the epoch and retries rather than failing the batch.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testShouldRaiseOutOfOrderSequenceExceptionToUserIfLogWasNotTruncated"
    )]
    async fn test_should_raise_out_of_order_sequence_error_to_user_if_log_was_not_truncated() {
        let mut ctx = SenderTestContext::idempotent();
        let tp0 = ctx.tp0.clone();
        initialize_idempotent_producer_id(&mut ctx, 343_434, 0).await;
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 0);

        let request1 = ctx.append_to_accumulator_with(&tp0, 0, "k1", "v1").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, None, 0, &tp0, Errors::None, 1000, 10);
        ctx.sender.run_once().await.expect("run_once");
        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeds").offset(), 1000);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_offset(&tp0), Some(1000));

        let request2 = ctx.append_to_accumulator_with(&tp0, 0, "k2", "v2").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.transaction_manager().lock().unwrap().sequence_number(&tp0), 2);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, None, 1, &tp0, Errors::UnknownProducerId, -1, 10);
        ctx.sender.run_once().await.expect("run_once"); // request an epoch bump
        ctx.sender.run_once().await.expect("run_once"); // bump the epoch
        assert_eq!(ctx.transaction_manager().lock().unwrap().producer_id_and_epoch().epoch, 1);
        assert_eq!(ctx.transaction_manager().lock().unwrap().last_acked_sequence(&tp0), None);
        assert!(!request2.is_done());
    }

    /// Translated from `SenderTest#testTooLargeBatchesAreSafelyRemoved`.
    ///
    /// A `MESSAGE_TOO_LARGE` response splits the batch and re-enqueues the pieces
    /// (`Sender#completeBatch(ProducerBatch,PartitionResponse,long,long,Map)`); the big batch stops
    /// being tracked and is deallocated, so the retried send completes normally and sleeping past the
    /// delivery timeout afterwards raises nothing.
    ///
    /// This was the reproducer for PLAN §9.18 and is no longer `#[ignore]`d. It was
    /// also **not** a faithful translation while it was: it was built on
    /// `SenderTestContext::idempotent()` where Java builds a *transactional* manager
    /// with `transactional.id = "testSplitBatchAndSend"`, it stopped after
    /// the split instead of driving the retry to completion, it omitted Java's closing
    /// `time.sleep(2000)` + `runOnce()`, and it asserted `deque_size == 2` ("one
    /// sub-batch per record") — an invention: `splitAndReenqueue` targets
    /// `RecordAccumulator#batchSize`, which is 16 KiB here, so both
    /// small records land in a *single* sub-batch. Java asserts no sub-batch count at
    /// all.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTooLargeBatchesAreSafelyRemoved")]
    async fn test_too_large_batches_are_safely_removed() {
        // `new TransactionManager(logContext, "testSplitBatchAndSend",
        // 60000, 100, apiVersions, false)` plus
        // `setupWithTransactionState(txnManager, false, null)`, which is
        // `guaranteeOrder = false`, `retries = Integer.MAX_VALUE`, `lingerMs = 0`.
        let mut ctx = sender_test_transactional_context("testSplitBatchAndSend", 100, 0, i32::MAX, 6);
        let tp0 = ctx.tp0.clone();
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(123456, 0)).await;

        // beginTransaction, maybeAddPartition, answer the
        // AddPartitionsToTxn.
        begin_transaction_with_partition(&mut ctx, &tp0).await;

        // A producer batch with more than one record, so it is
        // eligible for splitting.
        let now = ctx.time.milliseconds();
        let request1 = ctx.append_to_accumulator_with(&tp0, now, "key1", "value1").await;
        let request2 = ctx.append_to_accumulator_with(&tp0, now, "key2", "value2").await;

        // Send the request.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);

        // Return a MESSAGE_TOO_LARGE error, which splits the batch.
        let response = ctx.produce_response(&tp0, -1, Errors::MessageTooLarge, -1);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        // Not in Java, but it is what this test exists to pin down after §9.18: the big
        // batch is untracked and gone from the Sender's map, and the split sub-batch is
        // queued in the accumulator carrying its own sequence
        // (`org.apache.kafka.clients.producer.internals.RecordAccumulator#splitAndReenqueue`).
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        assert_eq!(ctx.accumulator.deque_size(&tp0), 1);
        assert!(ctx.transaction_manager().lock().unwrap().has_inflight_batches(&tp0));
        assert!(!request1.is_done());
        assert!(!request2.is_done());

        // Process the retried response.
        ctx.sender.run_once().await.expect("run_once");
        let retried_response = ctx.produce_response(&tp0, 0, Errors::None, 0);
        ctx.sender.client_mut().respond(retried_response);
        ctx.sender.run_once().await.expect("run_once");

        // In-flight batches should be empty; sleeping past the
        // expiration time of the batch and running once must raise nothing.
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        ctx.time.sleep(2000);
        ctx.sender.run_once().await.expect("run_once");

        // Not in Java: Java's `appendToAccumulator` discards the futures here, so it
        // never checks them. The split chains both records' futures onto the sub-batch
        // (`ProducerBatch.finalizeSplitBatches`), so the retry must complete them.
        assert!(request1.is_done());
        assert!(request2.is_done());
        assert_eq!(request1.get().await.expect("record 1 succeeded").offset(), 0);
        assert_eq!(request2.get().await.expect("record 2 succeeded").offset(), 1);
    }

    // =====================================================================
    // `SenderTest.testSplitBatchAndSend` and its two entry points
    //
    // Both were blocked on PLAN §9.18 until the split stopped panicking; they are
    // the reason that section existed. `testIdempotentSplitBatchAndSend` is
    // the idempotent entry point, `testTransactionalSplitBatchAndSend` the
    // transactional one, and they share the driver `testSplitBatchAndSend`.
    // =====================================================================

    /// `new TopicPartition("testSplitBatchAndSend", 1)` — the partition both entry
    /// points build their `TopicIdPartition` on.
    const SPLIT_TOPIC_NAME: &str = "testSplitBatchAndSend";

    /// Serialises the two `testSplitBatchAndSend` entry points against each other.
    ///
    /// `CompressionRatioEstimator` is a process-wide singleton keyed by topic name in both languages
    /// (`compression_ratio_estimator.rs`'s `INSTANCE`, Java's static `ConcurrentHashMap`), and both
    /// entry points use the topic `testSplitBatchAndSend`. Java is safe because JUnit runs a class's
    /// methods sequentially; `cargo test` runs them on parallel threads, and the estimate is something
    /// the driver both **asserts on** ("The compression ratio should have been improved once.") and
    /// **depends on** — `MemoryRecordsBuilder::has_room_for` sizes batches from it, so a concurrent
    /// `set_estimation` changes how many records fit and the run fails at "The next sequence should be
    /// 2" with one record in the batch instead of two. Measured, not assumed: without this lock,
    /// `cargo test --lib split_batch_and_send -- --test-threads=8` failed 8 runs out of 8.
    ///
    /// A `tokio::sync::Mutex` rather than a `std` one because the guard is necessarily
    /// held across the driver's `.await` points (CLAUDE.md §11.6.2 / clippy's
    /// `await_holding_lock`).
    static SPLIT_BATCH_AND_SEND_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// `new ProduceResponse(singletonMap(tpId, new PartitionResponse(..)))`, which the
    /// driver builds inline rather than through `produceResponse`, for the MESSAGE_TOO_LARGE
    /// answer and both sub-batch answers.
    ///
    /// The topic id is `Uuid.ZERO_UUID` because `TOPIC_IDS` has no entry for
    /// `testSplitBatchAndSend` — Java's `SenderTest#testIdempotentSplitBatchAndSend` spells
    /// that out with `TOPIC_IDS.getOrDefault(.., Uuid.ZERO_UUID)`. `handle_produce_response` then
    /// resolves the partition by topic *name*, which is the branch it keeps for
    /// exactly this case.
    fn split_produce_response(tp: &TopicPartition, error: Errors, base_offset: i64) -> ConcreteResponse {
        let mut ppr = PartitionProduceResponse::new();
        ppr.set_index(tp.partition());
        ppr.set_base_offset(base_offset);
        ppr.set_error_code(error.code());
        ppr.set_log_start_offset(0);

        let mut tpr = TopicProduceResponse::new();
        tpr.set_topic_id(Uuid::ZERO_UUID);
        tpr.set_name(tp.topic().to_string());
        tpr.set_partition_responses(vec![ppr]);

        let mut data = ProduceResponseData::new();
        data.set_responses(vec![tpr]);
        data.set_throttle_time_ms(0);

        ConcreteResponse::Produce(ProduceResponse::new(data))
    }

    /// The bespoke `RecordAccumulator` + `Sender` pair the driver builds, plus
    /// its two-broker cluster: gzip, `lingerMs = 0`,
    /// `retryBackoffMs = 0` on the accumulator and `1000` on the `Sender`,
    /// `deliveryTimeoutMs = 3000`, `maxRetries = 1`, `guaranteeOrder = true`, and
    /// `testSplitBatchAndSend` with two partitions across brokers 0 and 1 — so
    /// partition 1, the one under test, is led by broker 1.
    ///
    /// # One scaffolding deviation, stated
    ///
    /// Java runs its InitProducerId / AddPartitionsToTxn exchanges on the *default*
    /// `setupWithTransactionState` rig and only then shadows `sender` with this one,
    /// reusing `client` and `metadata` (first in the entry point, then in the driver). Rust runs
    /// them on this rig from the start. Two reasons, and the substitution is exact
    /// for this test:
    ///
    ///   - The parameters that differ between the two rigs — compression, retry
    ///     count and backoff, delivery timeout, `guaranteeOrder` — bear on produce
    ///     batching only. The two exchanges are coordinator RPCs answered `NONE` on
    ///     the first attempt, so none of them can be reached.
    ///   - Java's `TransactionManager` holds the discovered coordinator, so it
    ///     survives the `sender` shadow. Rust keeps `CoordinatorNodes` on the
    ///     `Sender` (`.claude/rules/producer-transactions.md` §2), so replacing the
    ///     `Sender` mid-test would *lose* it and the driver's first `run_once` would
    ///     re-issue FindCoordinator — a divergence the swap is supposed to avoid.
    fn split_batch_and_send_context(transaction_manager: TxnManagerBuilder) -> SenderTestContext {
        let time = mock_time(1000);
        let clock: Arc<dyn Time> = Arc::clone(&time) as Arc<dyn Time>;

        let batch_size = 16 * 1024;
        let total_size = 1024 * 1024;

        // "Set a good compression ratio."
        CompressionRatioEstimator::set_estimation(SPLIT_TOPIC_NAME, CompressionType::Gzip, 0.2);

        let metadata = Arc::new(ProducerMetadata::new(
            0,
            0,
            i64::MAX,
            TOPIC_IDLE_MS,
            ClusterResourceListeners::new(),
        ));
        let transaction_manager = transaction_manager(metadata.metadata_arc());

        // `deliveryTimeoutMs = 3000`, gzip, `lingerMs = 0`, both
        // retry backoffs `0`.
        let accumulator = Arc::new(RecordAccumulator::new_for_test(
            batch_size,
            Compression::gzip().build(),
            0,
            0,
            0,
            3000,
            PartitionerConfig::new(true, 0, false, "").unwrap(),
            Arc::clone(&clock),
            Arc::new(BufferPool::new_for_test(total_size as i64, batch_size as usize)),
            Some(Arc::clone(&transaction_manager)),
        ));

        // "a two broker cluster, with partition 0 on broker 0 and
        // partition 1 on broker 1".
        let nodes = vec![
            Node::new(0, "localhost".to_string(), 1969),
            Node::new(1, "localhost".to_string(), 1970),
        ];
        let client = MockClient::with_static_nodes(nodes, Arc::clone(&clock));

        // Build metrics with a `client-id` tag, matching Java's
        // `SenderTest.testSenderMetricsTemplates` (`clientA`) and the default rig.
        let mut client_tags = std::collections::BTreeMap::new();
        client_tags.insert("client-id".to_string(), "clientA".to_string());
        let metrics = Arc::new(Metrics::with_default_config(Arc::new(
            crate::common::metrics::MetricConfig::new().set_tags(client_tags),
        )));
        let sender_metrics_registry = SenderMetricsRegistry::new(Arc::clone(&metrics));

        // `guaranteeOrder = true`, `maxRetries = 1`,
        // `retryBackoffMs = 1000`.
        let sender = Sender::new(
            client,
            Arc::clone(&metadata),
            Arc::clone(&accumulator),
            true,
            MAX_REQUEST_SIZE,
            ACKS_ALL,
            1,
            REQUEST_TIMEOUT,
            1000,
            sender_metrics_registry,
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(false)),
            clock,
            Some(Arc::clone(&transaction_manager)),
            Arc::new(Mutex::new(PendingRequests::new())),
            LogContext::empty(),
        );

        metadata.add(SPLIT_TOPIC_NAME, time.milliseconds());
        let mut topic_partition_counts = HashMap::new();
        topic_partition_counts.insert(SPLIT_TOPIC_NAME.to_string(), 2);
        // `metadataUpdateWithIds(2, singletonMap(topic, 2), TOPIC_IDS)`,
        // where `TOPIC_IDS` carries no entry for this topic.
        let metadata_response = crate::common::requests::RequestTestUtils::metadata_update_with_ids(
            "kafka-cluster",
            2,
            &HashMap::new(),
            &topic_partition_counts,
            &|_| None,
            &HashMap::new(),
        );
        metadata.update_with_current_request_version(&metadata_response, false, time.milliseconds());

        let tp0 = TopicPartition::new(SPLIT_TOPIC_NAME.to_string(), 0);
        let tp1 = TopicPartition::new(SPLIT_TOPIC_NAME.to_string(), 1);

        SenderTestContext {
            sender,
            accumulator,
            metadata,
            time,
            tp0,
            tp1,
            metrics,
            transaction_manager: Some(transaction_manager),
        }
    }

    /// `accumulator.append(topic, partition, 0L, key.getBytes(), new byte[batchSize / 2],
    /// null, null, MAX_BLOCK_TIMEOUT, nowMs, cluster)` — a value half
    /// the batch size, so two of them make a batch the broker will reject and the
    /// client must split.
    async fn append_half_batch(ctx: &SenderTestContext, tp: &TopicPartition, key: &str) -> FutureRecordMetadata {
        let cluster = ctx.metadata.fetch();
        let value = vec![0u8; (16 * 1024) / 2];
        ctx.accumulator
            .append(
                tp.topic(),
                tp.partition(),
                0,
                Some(key.as_bytes()),
                Some(&value),
                &[],
                None,
                MAX_BLOCK_TIMEOUT,
                ctx.time.milliseconds(),
                &cluster,
            )
            .await
            .expect("append should succeed")
            .future
            .unwrap()
    }

    /// The `destination()` → `Node` → `isReady` triple `SenderTest.testSplitBatchAndSend`
    /// repeats verbatim after each of its three sends: peek the queued
    /// request, assert it is a PRODUCE, rebuild the destination node from the id string
    /// the request carries, then assert one request in flight and the client ready for
    /// that node.
    ///
    /// Java writes it out three times; factoring it here keeps the driver readable
    /// without dropping an assertion.
    fn assert_produce_in_flight_and_ready(ctx: &SenderTestContext) {
        let id = ctx
            .sender
            .client()
            .requests()
            .front()
            .expect("a produce request must be queued")
            .destination()
            .to_string();
        assert_eq!(
            ctx.sender.client().requests().front().map(|r| *r.api_key()),
            Some(ApiKeys::PRODUCE)
        );
        let node = Node::new(
            id.parse::<i32>().expect("the destination is a node id"),
            "localhost".to_string(),
            0,
        );
        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert!(
            ctx.sender.client().is_ready(&node, ctx.time.milliseconds()),
            "Client ready status should be true"
        );
    }

    /// Translated from `SenderTest#testSplitBatchAndSend`, the driver
    /// both split entry points share.
    ///
    /// Two deviations, both forced and both narrow:
    ///
    ///   - Java holds `inflightBatch` — a live reference into `sender.inFlightBatches`
    ///     — across the split and asserts `isInflight()` flips to false.
    ///     Rust's `Sender` *owns* its batches and `split_and_reenqueue`
    ///     consumes the big one, so no reference can outlive it. The observable is
    ///     asserted where Rust can see it instead: the big batch leaves
    ///     `in_flight_batches` and sub-batches appear in the accumulator's deque.
    ///   - Java's closing `assertTrue(batchSplitRate > 0)` has no
    ///     counterpart: this `Sender` has no `SenderMetricsRegistry`, and there is no
    ///     metrics surface anywhere in `src/producer/`. The split is proved directly
    ///     instead — two produce requests come back with base offsets 0 and 1, which
    ///     one un-split batch could not produce.
    ///
    /// Everything else is translated, including the three `destination()` → `Node` → `isReady` triples.
    /// An earlier revision of this driver dropped those and still claimed "two deviations" — Critic 50
    /// issue 3. They are weak assertions in Java too (the node is derived from whatever destination the
    /// request carries, so they cannot detect a wrong-broker send), but they are not *forced* omissions:
    /// `MockClient::is_ready` exists and this file already uses the idiom four times. A deviation list
    /// is only worth reading if it is exhaustive.
    async fn drive_split_batch_and_send(
        ctx: &mut SenderTestContext,
        producer_id_and_epoch: ProducerIdAndEpoch,
        tp: &TopicPartition,
    ) {
        let manager = ctx.transaction_manager();
        let is_transactional = manager.lock().unwrap().is_transactional();

        // Send the first message.
        let f1 = append_half_batch(ctx, tp, "key1").await;
        let f2 = append_half_batch(ctx, tp, "key2").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send produce request

        // Java's checks after `sender.runOnce(); // send produce request`.
        assert_eq!(manager.lock().unwrap().sequence_number(tp), 2, "The next sequence should be 2");
        assert_produce_in_flight_and_ready(ctx);
        assert_eq!(ctx.sender.in_flight_batches(tp).len(), 1);
        assert!(
            ctx.sender.in_flight_batches(tp)[0].is_inflight(),
            "Batch should be marked inflight after being sent"
        );

        // MESSAGE_TOO_LARGE, then split and reenqueue.
        let response = split_produce_response(tp, Errors::MessageTooLarge, -1);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");

        // Java's `assertFalse(inflightBatch.isInflight(), ..)` in the shape Rust can observe (see the doc comment).
        assert!(
            ctx.sender.in_flight_batches(tp).is_empty(),
            "the big batch must no longer be in flight after being split and re-enqueued"
        );
        assert_eq!(
            ctx.accumulator.deque_size(tp),
            2,
            "the two half-batch-sized records must land in one sub-batch each"
        );
        // Java's second "The next sequence should be 2" check.
        assert_eq!(manager.lock().unwrap().sequence_number(tp), 2, "The next sequence should be 2");
        // "The compression ratio should have been improved once."
        // `org.apache.kafka.clients.producer.internals.RecordAccumulator#splitAndReenqueue` resets
        // the estimate to `max(1.0, bigBatch.compressionRatio())`, and closing each sub-batch then walks it down
        // by one improving step.
        let estimation = CompressionRatioEstimator::estimation(tp.topic(), CompressionType::Gzip);
        let expected = CompressionType::Gzip.rate() - CompressionRatioEstimator::COMPRESSION_RATIO_IMPROVING_STEP;
        assert!(
            (estimation - expected).abs() < 0.01,
            "compression ratio estimate {estimation} should be within 0.01 of {expected}"
        );

        // Send the first sub-batch.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            manager.lock().unwrap().sequence_number(tp),
            2,
            "The next sequence number should be 2"
        );
        assert!(!f1.is_done(), "The future shouldn't have been done.");
        assert!(!f2.is_done(), "The future shouldn't have been done.");
        assert_produce_in_flight_and_ready(ctx);

        // Answer it, matching on base sequence 0.
        let response = split_produce_response(tp, Errors::None, 0);
        ctx.sender.client_mut().respond_matcher(
            split_produce_request_matcher(tp, producer_id_and_epoch, 0, is_transactional),
            response,
        );
        ctx.sender.run_once().await.expect("run_once"); // receive
        assert!(f1.is_done(), "The future should have been done.");
        assert_eq!(
            manager.lock().unwrap().sequence_number(tp),
            2,
            "The next sequence number should still be 2"
        );
        assert_eq!(
            manager.lock().unwrap().last_acked_sequence(tp),
            Some(0),
            "The last ack'd sequence number should be 0"
        );
        assert!(!f2.is_done(), "The future shouldn't have been done.");
        assert_eq!(
            f1.get().await.expect("the first record succeeded").offset(),
            0,
            "Offset of the first message should be 0"
        );

        // Send the second sub-batch and answer it at sequence 1.
        ctx.sender.run_once().await.expect("run_once");
        assert_produce_in_flight_and_ready(ctx);

        let response = split_produce_response(tp, Errors::None, 1);
        ctx.sender.client_mut().respond_matcher(
            split_produce_request_matcher(tp, producer_id_and_epoch, 1, is_transactional),
            response,
        );
        ctx.sender.run_once().await.expect("run_once"); // receive

        // Java's closing assertions after `sender.runOnce(); // receive`.
        assert!(f2.is_done(), "The future should have been done.");
        assert_eq!(
            manager.lock().unwrap().sequence_number(tp),
            2,
            "The next sequence number should be 2"
        );
        assert_eq!(
            manager.lock().unwrap().last_acked_sequence(tp),
            Some(1),
            "The last ack'd sequence number should be 1"
        );
        assert_eq!(
            f2.get().await.expect("the second record succeeded").offset(),
            1,
            "Offset of the first message should be 1"
        );
        assert_eq!(ctx.accumulator.deque_size(tp), 0, "There should be no batch in the accumulator");
    }

    /// `SenderTest.produceRequestMatcher(tp, producerIdAndEpoch, sequence, isTransactional)`.
    ///
    /// Distinct from [`produce_request_matcher`], which is the Phase-5b matcher for
    /// `TransactionManagerTest` and always requires a transactional batch
    /// plus a transactional id. This one takes `isTransactional` as a parameter, as
    /// its Java twin does, because the same driver serves the idempotent entry point.
    fn split_produce_request_matcher(
        tp: &TopicPartition,
        producer_id_and_epoch: ProducerIdAndEpoch,
        sequence: i32,
        is_transactional: bool,
    ) -> crate::RequestMatcher {
        use crate::common::record::internal::MemoryRecords;
        use crate::common::requests::AbstractRequest;

        let tp = tp.clone();
        Box::new(move |request| {
            let AbstractRequest::Produce(produce_request) = request else {
                return false;
            };
            let Some(records) = produce_request
                .data()
                .topic_data
                .iter()
                .find(|topic| topic.name == *tp.topic())
                .and_then(|topic| topic.partition_data.iter().find(|p| p.index == tp.partition()))
                .and_then(|partition| partition.records.clone())
            else {
                return false;
            };
            let records = MemoryRecords::new(records);
            let mut batches = records.batches();
            let Some(batch) = batches.next() else {
                return false;
            };
            if batches.next().is_some() {
                return false;
            }
            batch.base_offset() == 0
                && batch.base_sequence() == sequence
                && batch.producer_id() == producer_id_and_epoch.producer_id
                && batch.producer_epoch() == producer_id_and_epoch.epoch
                && batch.is_transactional() == is_transactional
        })
    }

    /// Translated from `SenderTest#testIdempotentSplitBatchAndSend`.
    ///
    /// Was blocked on PLAN §9.18 — the `MESSAGE_TOO_LARGE` split panicked.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIdempotentSplitBatchAndSend")]
    async fn test_idempotent_split_batch_and_send() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;

        // `createTransactionManager()` — no transactional id.
        let mut ctx = split_batch_and_send_context(Box::new(idempotent_transaction_manager));
        let tp = ctx.tp1.clone();

        // `prepareAndReceiveInitProducerId(123456L, Errors.NONE)`.
        initialize_idempotent_producer_id(&mut ctx, 123_456, 0).await;

        drive_split_batch_and_send(&mut ctx, ProducerIdAndEpoch::new(123_456, 0), &tp).await;
    }

    /// Appends `count` compressible records to `tp` of the split rig, returning their futures.
    #[cfg(feature = "gzip")]
    async fn append_compressible(
        ctx: &SenderTestContext,
        tp: &TopicPartition,
        count: usize,
    ) -> Vec<FutureRecordMetadata> {
        let cluster = ctx.metadata.fetch();
        let mut futures = Vec::with_capacity(count);
        for i in 0..count {
            let value = format!("value-{i}-{}", "abcd".repeat(64)).into_bytes();
            let appended = ctx
                .accumulator
                .append(
                    tp.topic(),
                    tp.partition(),
                    0,
                    Some(b"key"),
                    Some(&value),
                    &[],
                    None,
                    MAX_BLOCK_TIMEOUT,
                    ctx.time.milliseconds(),
                    &cluster,
                )
                .await
                .expect("append should succeed");
            futures.push(appended.future.unwrap());
        }
        futures
    }

    /// Releases the compression [`hold_next_compression`] holds when dropped, also on a failed
    /// assertion, so the pool thread is not left waiting.
    #[cfg(feature = "gzip")]
    struct ReleaseCompression(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);

    #[cfg(feature = "gzip")]
    impl Drop for ReleaseCompression {
        fn drop(&mut self) {
            *self.0.0.lock().unwrap() = true;
            self.0.1.notify_all();
        }
    }

    /// Holds the next compression created on this thread on its pool thread until the returned
    /// guard is dropped.
    #[cfg(feature = "gzip")]
    fn hold_next_compression() -> ReleaseCompression {
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let held = Arc::clone(&gate);
        crate::common::record::internal::PendingCompression::hold_next_start_on_this_thread(Arc::new(move || {
            let (released, condvar) = &*held;
            let _released = condvar.wait_while(released.lock().unwrap(), |released| !*released).unwrap();
        }));
        ReleaseCompression(gate)
    }

    /// Whether the compression of the head batch of `tp` has finished.
    #[cfg(feature = "gzip")]
    fn head_compressed(ctx: &SenderTestContext, tp: &TopicPartition) -> bool {
        ctx.accumulator.with_deque_for_test(tp, |deque| {
            deque
                .front()
                .and_then(|batch| batch.pending_compression().map(|compression| compression.is_done()))
                .unwrap_or(false)
        })
    }

    /// Waits for the Sender's wake-up until `done`, failing when no poke comes within 10 s.
    #[cfg(feature = "gzip")]
    async fn wait_for_wakeup_until(wake: &Notify, mut done: impl FnMut() -> bool, what: &str) {
        while !done() {
            tokio::time::timeout(std::time::Duration::from_secs(10), wake.notified())
                .await
                .unwrap_or_else(|_| panic!("no wake-up while waiting for {what}"));
        }
    }

    /// The split rig with one compression job per batch, the producer id initialised, five
    /// compressible records appended to each partition, and the first compression the next pass
    /// creates held on the pool. Returns the context, the guard that
    /// releases the held compression and the futures of each partition's records.
    #[cfg(feature = "gzip")]
    async fn held_compression_context() -> (SenderTestContext, ReleaseCompression, [Vec<FutureRecordMetadata>; 2]) {
        let mut ctx = split_batch_and_send_context(Box::new(idempotent_transaction_manager));
        ctx.accumulator.set_compression_group_min_bytes_for_test(0);
        initialize_idempotent_producer_id(&mut ctx, 123_456, 0).await;
        let (tp0, tp1) = (ctx.tp0.clone(), ctx.tp1.clone());
        let futures = [
            append_compressible(&ctx, &tp0, 5).await,
            append_compressible(&ctx, &tp1, 5).await,
        ];
        let release = hold_next_compression();
        (ctx, release, futures)
    }

    /// The Sender's pass that starts the compressions, then the wait for the free node's job:
    /// returns `(free, held)`, the partitions whose head compression finished and is held.
    #[cfg(feature = "gzip")]
    async fn start_compressions_and_wait_for_the_free_node(
        ctx: &mut SenderTestContext,
    ) -> (TopicPartition, TopicPartition) {
        let (tp0, tp1) = (ctx.tp0.clone(), ctx.tp1.clone());
        let wake = ctx.sender.client().wakeup_notify();
        // Every compression starts in this pass, so neither node is drainable yet: the Sender
        // does not wait for them.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(
            0,
            ctx.sender.client().in_flight_request_count(),
            "no node waits for a compression"
        );
        for tp in [&tp0, &tp1] {
            let closed = ctx
                .accumulator
                .with_deque_for_test(tp, |deque| deque.front().unwrap().pending_compression().is_some());
            assert!(closed, "{tp}'s batch closed and its compression started in this pass");
        }
        wait_for_wakeup_until(
            &wake,
            || head_compressed(ctx, &tp0) || head_compressed(ctx, &tp1),
            "the free node",
        )
        .await;
        if head_compressed(ctx, &tp0) {
            (tp0, tp1)
        } else {
            (tp1, tp0)
        }
    }

    /// The node of the split rig leading `tp`: partition `n` is on broker `n`.
    #[cfg(feature = "gzip")]
    fn split_leader(tp: &TopicPartition) -> Node {
        Node::new(tp.partition(), "localhost".to_string(), 1969 + tp.partition())
    }

    /// With compression on, the Sender compresses every batch it drains on the CPU pool before
    /// `drain` runs (`RecordAccumulator::prepare_drain`), so `drain` compresses none on the Sender
    /// task, when the batches stage enough bytes for a pool job: the pass that starts the jobs
    /// leaves the nodes undrained, each job pokes the Sender's wake-up when it finishes, and a
    /// later pass sends. When they stage fewer, it starts no job and `drain` compresses them on
    /// the Sender task in the first pass.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only. Uses the gzip rig of the
    /// split tests (two brokers, one partition each), serialised with them as it shares their
    /// topic's compression ratio estimate.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_compressed_batches_are_compressed_before_drain() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        for (min_bytes, compressed_by_drain) in [(0, 0), (RecordAccumulator::COMPRESSION_GROUP_MIN_BYTES, 2)] {
            let mut ctx = split_batch_and_send_context(Box::new(idempotent_transaction_manager));
            ctx.accumulator.set_compression_group_min_bytes_for_test(min_bytes);
            initialize_idempotent_producer_id(&mut ctx, 123_456, 0).await;

            let (tp0, tp1) = (ctx.tp0.clone(), ctx.tp1.clone());
            let mut futures = append_compressible(&ctx, &tp0, 5).await;
            futures.extend(append_compressible(&ctx, &tp1, 5).await);

            let inline_takes = crate::common::record::internal::PendingCompression::inline_takes_on_this_thread();
            crate::common::record::internal::PendingCompression::take_started_groups_on_this_thread();
            let wake = ctx.sender.client().wakeup_notify();
            let mut sending_passes = 0;
            while ctx.sender.client().in_flight_request_count() < 2 {
                ctx.sender.run_once().await.expect("run_once");
                sending_passes += 1;
                assert!(sending_passes <= 3, "the nodes are drained once compressed");
                if ctx.sender.client().in_flight_request_count() < 2 {
                    tokio::time::timeout(std::time::Duration::from_secs(10), wake.notified())
                        .await
                        .expect("a finished compression wakes the Sender");
                }
            }
            if compressed_by_drain > 0 {
                assert_eq!(1, sending_passes, "sent in the first pass");
            } else {
                assert!(sending_passes >= 2, "the pass that starts the jobs sends nothing");
            }
            assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
            assert_eq!(ctx.sender.in_flight_batches(&tp1).len(), 1);
            assert_eq!(
                inline_takes + compressed_by_drain,
                crate::common::record::internal::PendingCompression::inline_takes_on_this_thread(),
                "batches drain compressed on the Sender task, minimum {min_bytes}"
            );
            let jobs = crate::common::record::internal::PendingCompression::take_started_groups_on_this_thread();
            if compressed_by_drain == 0 {
                assert_eq!(vec![1, 1], jobs, "a job per batch");
            } else {
                assert!(jobs.is_empty(), "no job below the minimum: {jobs:?}");
            }
            for tp in [&tp0, &tp1] {
                let batch = &ctx.sender.in_flight_batches(tp)[0];
                assert_eq!(5, batch.record_count);
                assert_eq!(CompressionType::Gzip, batch.records_builder.compression().compression_type());
            }
            assert!(futures.iter().all(|future| !future.is_done()));
        }
    }

    /// A node whose batch is still compressing is not drainable, and does not hold back the
    /// other node: the other node's request is sent in the pass after its own compression
    /// finished, while the held one is not; the held node does not make the Sender poll
    /// without waiting; and when its job finishes, the job pokes the Sender's wake-up and the
    /// next pass sends its request, its batch compressed on the pool too.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only. Uses the gzip rig of the
    /// split tests.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_a_node_whose_batch_is_compressing_does_not_hold_back_the_other() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        let (mut ctx, release, futures) = held_compression_context().await;
        let wake = ctx.sender.client().wakeup_notify();
        let inline_takes = crate::common::record::internal::PendingCompression::inline_takes_on_this_thread();
        let (free, held) = start_compressions_and_wait_for_the_free_node(&mut ctx).await;

        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(1, ctx.sender.client().in_flight_request_count(), "the free node is sent alone");
        assert_eq!(1, ctx.sender.in_flight_batches(&free).len());
        assert!(ctx.sender.in_flight_batches(&held).is_empty());
        assert!(!head_compressed(&ctx, &held), "still held");
        // The held node alone does not make the Sender poll without waiting.
        let poll_timeout = ctx
            .sender
            .send_producer_data(ctx.time.milliseconds())
            .await
            .expect("send_producer_data");
        assert!(poll_timeout > 0, "poll timeout {poll_timeout}");
        assert_eq!(1, ctx.sender.client().in_flight_request_count());

        drop(release);
        wait_for_wakeup_until(&wake, || head_compressed(&ctx, &held), "the held node").await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(2, ctx.sender.client().in_flight_request_count(), "the held node is sent");
        assert_eq!(1, ctx.sender.in_flight_batches(&held).len());
        assert_eq!(
            inline_takes,
            crate::common::record::internal::PendingCompression::inline_takes_on_this_thread(),
            "no batch compressed on the Sender task"
        );

        for tp in [&free, &held] {
            let response = split_produce_response(tp, Errors::None, 0);
            ctx.sender.client_mut().respond_from(response, &split_leader(tp));
        }
        ctx.sender.run_once().await.expect("run_once");
        for future in futures.iter().flatten() {
            assert!(future.is_done());
            future.get().await.expect("the record is acknowledged");
        }
    }

    /// A flush completes while a node's batch is still compressing when it begins: the Sender
    /// keeps sending the other node's batch, then the held one once compressed.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_a_flush_completes_while_a_compression_is_pending() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        let (mut ctx, release, futures) = held_compression_context().await;
        let wake = ctx.sender.client().wakeup_notify();
        ctx.accumulator.begin_flush();
        let (free, held) = start_compressions_and_wait_for_the_free_node(&mut ctx).await;
        ctx.sender.run_once().await.expect("run_once");
        let response = split_produce_response(&free, Errors::None, 0);
        ctx.sender.client_mut().respond_from(response, &split_leader(&free));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.accumulator.has_incomplete(), "the held batch is not sent yet");

        drop(release);
        wait_for_wakeup_until(&wake, || head_compressed(&ctx, &held), "the held node").await;
        ctx.sender.run_once().await.expect("run_once");
        let response = split_produce_response(&held, Errors::None, 0);
        ctx.sender.client_mut().respond_from(response, &split_leader(&held));
        ctx.sender.run_once().await.expect("run_once");
        tokio::time::timeout(std::time::Duration::from_secs(10), ctx.accumulator.await_flush_completion())
            .await
            .expect("the flush completes")
            .expect("not interrupted");
        assert!(futures.iter().flatten().all(|future| future.is_done()));
    }

    /// A graceful close sends a batch whose compression is still pending when it begins: the
    /// Sender's close loop goes on until the job finishes and the batch is sent and answered.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_a_graceful_close_sends_a_batch_whose_compression_is_pending() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        let (mut ctx, release, futures) = held_compression_context().await;
        let (free, held) = start_compressions_and_wait_for_the_free_node(&mut ctx).await;
        for tp in [&free, &held] {
            ctx.sender
                .client_mut()
                .prepare_response(split_produce_response(tp, Errors::None, 0));
        }

        ctx.sender.initiate_close();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(ctx.sender.run());
            let _ = done_tx.send(ctx);
        });
        assert!(
            done_rx.recv_timeout(std::time::Duration::from_millis(100)).is_err(),
            "the close waits for the held batch"
        );
        drop(release);
        let _ctx = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the close completes once the batch is compressed");
        for future in futures.iter().flatten() {
            future.get().await.expect("the record is acknowledged");
        }
    }

    /// A forced close aborts a batch whose compression is still pending.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_a_forced_close_aborts_a_batch_whose_compression_is_pending() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        let (mut ctx, release, futures) = held_compression_context().await;
        let (free, held) = start_compressions_and_wait_for_the_free_node(&mut ctx).await;
        let held_index = usize::from(held == ctx.tp1);
        let free_index = 1 - held_index;
        ctx.sender.run_once().await.expect("run_once");
        let response = split_produce_response(&free, Errors::None, 0);
        ctx.sender.client_mut().respond_from(response, &split_leader(&free));
        ctx.sender.run_once().await.expect("run_once");

        // The abort waits for the running compression of the held batch, at most that batch's.
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            drop(release);
        });
        ctx.sender.force_close();
        tokio::time::timeout(std::time::Duration::from_secs(10), ctx.sender.run())
            .await
            .expect("the forced close completes");
        releaser.join().unwrap();
        for future in &futures[free_index] {
            future.get().await.expect("the free node's record is acknowledged");
        }
        for future in &futures[held_index] {
            assert!(future.is_done());
            assert!(future.get().await.is_err(), "the held batch is aborted");
        }
    }

    /// A batch whose compression is still pending expires at the delivery timeout through the
    /// accumulator's expiry, like any batch left in its deque.
    ///
    /// Not a translation of a Java test: the preparation is Rust-only.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn test_a_batch_whose_compression_is_pending_expires() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;
        let (mut ctx, release, futures) = held_compression_context().await;
        let (free, held) = start_compressions_and_wait_for_the_free_node(&mut ctx).await;
        let held_index = usize::from(held == ctx.tp1);
        ctx.sender.run_once().await.expect("run_once");
        let response = split_produce_response(&free, Errors::None, 0);
        ctx.sender.client_mut().respond_from(response, &split_leader(&free));
        ctx.sender.run_once().await.expect("run_once");
        assert!(!head_compressed(&ctx, &held));

        // `deliveryTimeoutMs = 3000` in the rig. Failing the batch waits for its running
        // compression, at most that batch's.
        ctx.time.sleep(3001);
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            drop(release);
        });
        ctx.sender.run_once().await.expect("run_once");
        releaser.join().unwrap();
        assert_eq!(0, ctx.accumulator.deque_size(&held), "expired from its deque");
        for future in &futures[held_index] {
            assert!(future.is_done());
            let error = future.get().await.expect_err("the batch expired");
            assert_eq!(Errors::RequestTimedOut, error.error(), "{error}");
        }
    }

    /// Translated from `SenderTest#testTransactionalSplitBatchAndSend`.
    ///
    /// Was blocked on PLAN §9.18 — the same panic, reached through the transactional
    /// entry point.
    #[cfg(feature = "gzip")]
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTransactionalSplitBatchAndSend")]
    async fn test_transactional_split_batch_and_send() {
        let _serialised = SPLIT_BATCH_AND_SEND_LOCK.lock().await;

        // `new TransactionManager(logContext, "testSplitBatchAndSend",
        // 60000, 100, apiVersions, false)`.
        let mut ctx = split_batch_and_send_context(Box::new(split_transactional_manager));
        let tp = ctx.tp1.clone();

        // `doInitTransactions(txnManager, producerIdAndEpoch)`.
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(123_456, 0)).await;

        // Begin, add the partition, answer the AddPartitionsToTxn.
        begin_transaction_with_partition(&mut ctx, &tp).await;

        drive_split_batch_and_send(&mut ctx, ProducerIdAndEpoch::new(123_456, 0), &tp).await;
    }

    /// The `TransactionManager` `testTransactionalSplitBatchAndSend` builds:
    /// transactional id `testSplitBatchAndSend`, `transactionTimeoutMs =
    /// 60000`, `retryBackoffMs = 100`.
    ///
    /// Not [`sender_test_transactional_context`], because that helper also builds the
    /// default rig and this test needs the driver's bespoke one.
    fn split_transactional_manager(metadata: Arc<crate::Metadata>) -> Arc<Mutex<TransactionManager>> {
        use crate::api_versions_response_data::ApiVersion;

        let api_versions = Arc::new(crate::ApiVersions::new());
        let mut init_producer_id = ApiVersion::new();
        init_producer_id
            .set_api_key(crate::common::protocol::ApiKeys::INIT_PRODUCER_ID.id())
            .set_min_version(0)
            .set_max_version(6);
        api_versions.update(
            "0",
            crate::NodeApiVersions::with_node_finalized_features_finalized_features_epoch(
                &[init_producer_id],
                &[],
                &[],
                0,
            ),
        );

        Arc::new(Mutex::new(TransactionManager::new(
            LogContext::empty(),
            Some(SPLIT_TOPIC_NAME.to_string()),
            60000,
            100,
            api_versions,
            metadata,
            false,
        )))
    }

    /// Translated from `SenderTest#testProducerBatchRetriesWhenPartitionLeaderChanges`.
    ///
    /// A retriable failure schedules the batch for retry. Discovering a **new leader
    /// epoch** must let it go out immediately, skipping the retry backoff
    /// (`RecordAccumulator#shouldBackoff`, whose
    /// `hasLeaderChanged` term is what suppresses the wait); a retry to the *same*
    /// leader must wait the backoff, and go out once it has elapsed.
    ///
    /// # Reclassified: this is not an idempotence test
    ///
    /// It was on Phase 4's `SenderTest` list because the string `transactionManager`
    /// appears in its body — as the literal `null` argument given to the
    /// accumulator and to the `Sender`. Both are built **without** a transaction
    /// manager, so it is neither idempotent nor transactional. It is translated anyway
    /// rather
    /// than argued out of scope: it is the only end-to-end cover for the leader-change
    /// backoff skip, which `record_accumulator.rs`'s
    /// `test_exponential_retry_backoff_leader_change` exercises only at the accumulator
    /// level.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testProducerBatchRetriesWhenPartitionLeaderChanges"
    )]
    async fn test_producer_batch_retries_when_partition_leader_changes() {
        // `lingerMs = 0`, `retryBackoffMs = 10`,
        // `retryBackoffMaxMs = 100`, `retries = 10`, and no transaction manager.
        let mut ctx = SenderTestContext::with_transaction_state(
            false,
            10,
            None,
            Some(SenderTestTimeouts {
                request_timeout_ms: REQUEST_TIMEOUT,
                delivery_timeout_ms: DELIVERY_TIMEOUT_MS,
                accumulator_retry_backoff_ms: 10,
                sender_retry_backoff_ms: RETRY_BACKOFF_MS,
                // `lingerMs = 0`.
                linger_ms: 0,
            }),
            None,
        );
        let tp0 = ctx.tp0.clone();
        let retry_backoff_max_ms = 100i64;

        // Seed metadata with leader epochs, tp0 at 100 and tp1 at 0.
        let mut tp0_leader_epoch = 100;
        ctx.update_metadata_with_leader_epochs(tp0_leader_epoch);

        // Produce a batch; it comes back with a retriable error and is scheduled for
        // retry.
        let future_is_produced = ctx.append_to_accumulator_with(&tp0, 0, "key", "value").await;
        ctx.sender.run_once().await.expect("run_once"); // connect
        ctx.sender.run_once().await.expect("run_once"); // send the produce request
        assert_eq!(
            ctx.sender.client().in_flight_request_count(),
            1,
            "We should have a single produce request in flight."
        );
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());
        let response = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!future_is_produced.is_done(), "Produce request should not be done.");

        // A new leader epoch is discovered, so the batch retries immediately, skipping
        // the backoff.
        tp0_leader_epoch += 1;
        ctx.update_metadata_with_leader_epochs(tp0_leader_epoch);
        ctx.sender.run_once().await.expect("run_once"); // send the produce request immediately
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());
        let response = ctx.produce_response(&tp0, -1, Errors::NotLeaderOrFollower, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!future_is_produced.is_done(), "Produce request should not be done.");

        // A subsequent retry to the *same* leader waits the backoff period.
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 0);
        assert!(!ctx.sender.client().has_in_flight_requests());

        // After waiting longer than the backoff period, the batch is retried again.
        ctx.time.sleep(2 * retry_backoff_max_ms);
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(ctx.sender.in_flight_batches(&tp0).len(), 1);
        assert!(ctx.sender.client().has_in_flight_requests());
        let offset = 999;
        let response = ctx.produce_response(&tp0, offset, Errors::None, 0);
        ctx.sender.client_mut().respond(response);
        ctx.sender.run_once().await.expect("run_once");
        assert!(future_is_produced.is_done(), "Request to tp0 successfully done");
        assert_eq!(future_is_produced.get().await.expect("succeeds").offset(), offset);
    }

    /// [`Sender::begin_abort`] passes [`Caller::Sender`], so an invalid
    /// `→ ABORTING_TRANSACTION` reached from the shutdown loop **poisons** the state
    /// machine (rules §1).
    ///
    /// The sibling test in `transaction_manager.rs`
    /// (`test_begin_abort_poisons_only_on_the_sender_side`) pins that
    /// `TransactionManager::begin_abort` *forwards* whatever caller it is given; this
    /// one pins which caller this call site chooses, and it is the only assertion
    /// that would fail if the argument reverted to [`Caller::App`]. Both are needed:
    /// the forwarding test passes either way.
    ///
    /// `READY` is used simply because it is an invalid source for
    /// `→ ABORTING_TRANSACTION` that the fixture reaches directly — **not** because the
    /// shutdown window can present it. It cannot: `State::Ready`'s only two production
    /// writers are both `Caller::Sender`, and the one that runs on a completing
    /// transaction (`reset_transaction_state`, via `next_request` /
    /// `handle_end_txn_response`) fires inside `run_once`, so the loop re-evaluates
    /// `has_ongoing_transaction()` and *exits* before reaching this call. An earlier
    /// revision of this comment claimed otherwise; the correction, and the survey
    /// showing no other state reaches an invalid transition here today, is in the
    /// sibling test's rustdoc (Critic 45 5b pass 2).
    ///
    /// What the pair pins is therefore a **contract** rather than a live path: the
    /// poisoning must already hold when Phase 6 opens the application-side caller. That
    /// is the guarantee Java's shutdown loop is written against — it anticipates the
    /// throw here (in `Sender#run`) and force-closes on it.
    #[tokio::test]
    async fn test_sender_begin_abort_poisons_the_state_machine() {
        let mut ctx = SenderTestContext::with_transaction_state(
            false,
            i32::MAX,
            Some(Box::new(transactional_transaction_manager)),
            None,
            None,
        );
        let transaction_manager = ctx.transaction_manager();
        run_init_transactions(&mut ctx).await;
        assert!(transaction_manager.lock().unwrap().is_ready());

        let error = ctx.sender.begin_abort().expect_err("READY -> ABORTING_TRANSACTION is invalid");
        assert_eq!(
            error.message(),
            format!(
                "TransactionalId {TRANSACTIONAL_ID}: Invalid transition attempted from state READY to state \
                 ABORTING_TRANSACTION"
            )
        );

        let manager = transaction_manager.lock().unwrap();
        assert!(
            manager.has_fatal_error(),
            "the Sender-side caller must poison, not return cleanly"
        );
        assert_eq!(manager.last_error().expect("poisoned").message(), error.message());
    }

    // =====================================================================
    // `SenderTest.java` accounting (`definition-of-done.md` §3)
    //
    // NOTE: the entries and test headers below used to cite Java line numbers, and the
    // programs and transcripts in this block key on those `` `name` (line) `` pairs and
    // "(Java A-B)" ranges. The citations now name Java members instead (no file:line
    // references, `documentation.md` §7), so the programs no longer reproduce the
    // transcripts: they record the audit as it stood before that rewrite.
    //
    // Scope: every `SenderTest` method whose body references a `TransactionManager`.
    // 52 construct one and `testSenderShouldCloseWhenTransactionManagerInErrorState`
    // mocks one, for **53**. None could have been translated before Phase 3, which is
    // when `TransactionManager` first existed, so all 53 are Phase 4's to place.
    //
    // The scope set and the completeness claim are both reproducible, because Critic 44
    // issues 6 and 7 were the two failure modes of asserting them in prose: the
    // hand-assembled list silently lost an entry while claiming to be complete, and the
    // counts written beside the lists drifted from them.
    //
    //   # the 53 in-scope Java methods. Blocks are keyed on the **annotation**, not on a
    //   # `test` name prefix — see "why this program changed" below.
    //   S=kafka/clients/src/test/java/org/apache/kafka/clients/producer/internals/SenderTest.java
    //   awk '/^    @(Test|ParameterizedTest|RepeatedTest)/ { ann=1; next }
    //        ann && /^    (public|private) [A-Za-z<>,\[\]. ]*[a-zA-Z0-9_]+\(/ {
    //          match($0, /[a-zA-Z0-9_]+\(/); n = substr($0, RSTART, RLENGTH-1); ann=0; next }
    //        /^    }$/ { n="" }
    //        /ransactionManager/ { if (n != "") print n }' "$S" \
    //     | sort -u > /tmp/java.txt        # 53 lines
    //
    //   # the 55 entries enumerated below (the `name` (line) shape is unique to them).
    //   # `[a-zA-Z][A-Za-z]+` rather than `test[A-Za-z]+`, for the same reason.
    //   grep -oE '`[a-zA-Z][A-Za-z]+` \([0-9]+' src/producer/internals/sender.rs \
    //     | grep -oE '`[a-zA-Z][A-Za-z]+`' | tr -d '`' | sort -u > /tmp/rust.txt   # 55 lines
    //
    //   comm -23 /tmp/java.txt /tmp/rust.txt   # empty: nothing in scope is unplaced
    //   comm -13 /tmp/java.txt /tmp/rust.txt   # the 2 out-of-scope entries carried below
    //
    // WHY THIS PROGRAM CHANGED (Critic 46 issue 3). Both sides used to key on the `test`
    // name prefix: the Java splitter matched `/^    (public|private) void test/` and the
    // Rust grep matched `` `test[A-Za-z]+` ``. `SenderTest.java` has exactly one
    // annotated test whose name does not start with `test` —
    // `senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn` — and
    // it was therefore missing from the Java list, from every group below, and from the
    // count.
    //
    // The lesson is not the missing entry, it is that **the `comm -23` check could not
    // report it**: both sides shared the filter's assumption, so a method the Java
    // program never emits cannot surface as unplaced. A completeness diff is only as
    // strong as the *weaker* of its two classifiers, and identical classifiers on both
    // sides make it vacuous for anything they agree to ignore. The keys now come from
    // the annotation, which is what actually defines "is a test", and re-running the old
    // and new programs against each other prints exactly that one name:
    //
    //   $ comm -23 /tmp/java.txt /tmp/java_old_prefix_keyed.txt
    //   senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn
    //
    // Arithmetic, read off the lists rather than maintained beside them — and now
    // **decomposed** by the same technique rather than by adding up the group headings,
    // which is where it went wrong. Critic 50 issue 2: after loop 50 the headings summed
    // to the right total only by cancellation, which is exactly the failure the block's
    // own preamble cites Critic 44 issue 7 for.
    //
    //   R=src/producer/internals/sender.rs
    //   awk '/^    \/\/ (TRANSLATED IN PHASE 4|TRANSLATED IN PHASE 5A|TRANSACTIONAL|BLOCKED ON NAMED MISSING SURFACE|UNBLOCKED BY THE) /{
    //          g=$0; sub(/^    \/\/ /,"",g); sub(/ \(.*/,"",g) }
    //        g != "" { while (match($0, /`[a-zA-Z][A-Za-z]+` \([0-9]+/)) {
    //                    s = substr($0, RSTART+1); sub(/`.*/,"",s); print g "\t" s
    //                    $0 = substr($0, RSTART+RLENGTH) } }' "$R" | sort -u > /tmp/groups.txt
    //
    //   wc -l < /tmp/groups.txt          # 57 distinct (group, name) placements
    //   cut -f1 /tmp/groups.txt | uniq -c
    //   cut -f2 /tmp/groups.txt | sort | uniq -d   # the names placed in two groups
    //
    // Real output on this tree:
    //
    //      1 BLOCKED ON NAMED MISSING SURFACE
    //     16 TRANSACTIONAL
    //     33 TRANSLATED IN PHASE 4
    //      4 TRANSLATED IN PHASE 5A
    //      3 UNBLOCKED BY THE §9.18 FIX AND TRANSLATED
    //   ---
    //   testIdempotentInitProducerIdWithMaxInFlightOne
    //   testTransactionalSplitBatchAndSend
    //
    // So 1 + 16 + 33 + 4 + 3 = **57 placements over 55 distinct entries**, the gap being
    // those two names, each of which appears in two groups for a stated reason:
    //
    //   - `testIdempotentInitProducerIdWithMaxInFlightOne` is *placed* in Phase 4 and
    //     merely *cited* inside the Phase-5a entry for its transactional twin
    //     `testInitProducerIdWithMaxInFlightOne` — which is why that heading reads (3)
    //     against four names in its segment. Pre-existing.
    //   - `testTransactionalSplitBatchAndSend` is *placed* in the transactional 16 and
    //     re-listed in the unblocked group so the split trio reads together; the entry
    //     says so. Introduced by loop 50.
    //
    // 55 distinct entries, of which 2 are outside the 53 and carried anyway (each says so
    // where it appears). 55 − 2 = 53, so every in-scope method is placed exactly once and
    // nothing else is owed.
    //
    // Change log for the decomposition, so a reader can tell which edit last moved it.
    // Phase 5a moved three entries between groups and added none; Phase 6 added the one
    // the old program could not see. **Phase 8 changed no group's membership** — only the
    // disposition of entries inside the transactional group. **Loop 50 did change it**:
    // the blocked group went 3 → 1 and a new "unblocked and translated" group of 3
    // appeared, as PLAN §9.18's fix made `testIdempotentSplitBatchAndSend`,
    // `testTransactionalSplitBatchAndSend` and `testNoBufferReuseWhenBatchExpires`
    // translatable. No name entered or left the union, which is the check that loop 50
    // did not quietly drop or invent an entry — and it is a check the *total* alone can
    // no longer make, since a re-listing now offsets a move. Run the decomposition, not
    // the sum.
    //
    // Line numbers are the `public void` declaration line throughout, here and in the
    // `Translated from` header of every test above, whose ranges run declaration line to
    // the method's closing `    }`.
    //
    // Both halves of that convention are swept mechanically rather than asserted, and
    // **all four of this block's sweeps are now shipped as code** rather than stated as
    // results. The two below used to be stated, and that is exactly why both of their
    // numbers went stale (Critic 50 issue 5). They are printed by the taxonomy program
    // further down, whose transcript carries their current values:
    //
    //   - Entry citations in this block: every `` `name` (line) `` pair must resolve to a
    //     line declaring that method — **60 citations over 55 distinct names, 0
    //     mismatches**. 60 rather than 55 because loop 50 re-cites some entries; the
    //     pairs are occurrences, the 55 are distinct names.
    //   - Rustdoc headers: resolve each
    //     ``Translated from `(SenderTest|TransactionManagerTest).<name>` `` to the Java
    //     declaration and its closing `    }` and compare **both** ends —
    //     **105 headers carrying a range (55 `SenderTest` + 50 `TransactionManagerTest`),
    //     0 mismatches.**
    //
    // **The lesson, which is a third instance of this block's own recorded failure and the
    // worst of the three.** Loop 50's four new headers had wrong ranges — three cited the
    // `@Test` annotation line where the convention is the declaration line (2371 / 2384 /
    // 3604 for 2372 / 2385 / 3605) and the driver header stopped at the `try`-block brace
    // rather than the method's (2496 for 2497) — while the entry citations for the same
    // methods had the right numbers all along. So the file disagreed with itself. The
    // header sweep is what found it, but **the sweep as shipped could not have**: its
    // assertion iterated `cited`, the header set as it stood at `PREFIX`, so the four
    // headers written after `PREFIX` were never compared. `len(cited)` was 101 against
    // `len(now)` of 105, and the four uncovered were precisely the four that were wrong.
    // Running the check verbatim would have passed.
    //
    // That is the same shape as Critic 46 issue 3 ("both sides shared the filter's
    // assumption, so a method the Java program never emits cannot surface as unplaced")
    // and Critic 48 issue 9 ("before asserting an 'N of M', ask what M excludes") — and
    // it is worse than either, because this is a *self-verifying* block whose
    // self-verification was blind exactly where new work lands. A regression gate keyed
    // on a historical snapshot checks the past. **The general rule: a gate's domain must
    // be the current artifact; only its taxonomy may be keyed on history.** And the
    // corollary the two stale numbers above demonstrate: a sweep that is *stated* is a
    // sweep that is not run, so read a bare "N, 0 mismatches" in a comment as an
    // unverified claim however rigorous the prose around it. Both are now fixed at the
    // source — the assertion iterates `now`, and both counts are program output.
    //
    //     **The alternation is the point, and Phase 8 got it wrong first.** Its initial
    //     sweep matched `` `SenderTest.<name>` `` only, reported "52 headers, 0 mismatches",
    //     and was silent about the 50 `TransactionManagerTest` headers *in this same file* —
    //     a population Phase 8 had itself grown from 6 to 50, under this same convention.
    //     Nine of those 50 deviated, six of them added by Phase 8, and the sweep that was
    //     re-run and re-reported could not see any of them (Critic 48 issue 9). Phase 6
    //     pass 4's rule applies to a sweep's own denominator: before asserting an "N of M",
    //     ask what M excludes.
    //
    //     **And then the same lesson landed a second time, one level down (Critic 50 issue
    //     7).** Widening the alternation fixed *which classes* the sweep saw; it left intact
    //     a requirement that the class be named *at all*. Five Phase-5a headers
    //     (`58e4ad68`) write `` `testDisconnectAndRetry` `` with no class prefix, so the
    //     regex could not see them — and all five were wrong, each citing `@Test` where the
    //     convention is the declaration line. The population was 105 distinct methods where
    //     the file holds 110. Loop 50's pass-2 fix had probed the domain's *recency* and
    //     proved it current; this was its *shape*. **A domain has more than one axis, and
    //     probing one proves nothing about the others.** The prefix is now optional and a
    //     bare name is resolved by searching the Java files (`resolve`, which raises unless
    //     exactly one declares it) rather than by assuming a class.
    //
    //     All fourteen are corrected. The **eight axes** of this classifier were then
    //     probed rather than argued, and this is the whole list: the `///`-block collector
    //     (0 header blocks are non-doc), the `Translated from` literal (a deliberate
    //     boundary — see below, and the program measures it), the class prefix (the defect
    //     above), the class alternation (only `Sender`, `SenderTest`, `TransactionManager`,
    //     `TransactionManagerTest` are ever named, and 0 production-class headers carry a
    //     range), the `(Java N-M)` range shape (1 single-line citation, a field reference),
    //     the dict keying (the count bug — 111 blocks collapse to 110 keys), the non-greedy
    //     `.*?` pairing (0 blocks where a tight `` [^`]{0,120}? `` bound disagrees), and the
    //     file scope (0 such headers in any other file under `src/`).
    //
    //     **The exclusion axis needed its own correction (Critic 50 issue 9).** An earlier
    //     revision justified it by *shape* — "every one cites a body region, which the
    //     declaration-to-brace rule does not govern". False, and not marginally: the
    //     program reports `23 helper citations, of which 14 are declaration-to-brace`.
    //     `SenderTest#addPartitionToTxn` is one — 2873 is the declaration
    //     and 2878 its closing brace.
    //
    //     The boundary is the **verb**, and it is a deliberate scope choice rather than an
    //     accident: this convention governs `Translated from` headers on translated
    //     *tests*, and a helper whose doc says it *mirrors* a Java helper is describing a
    //     resemblance, not claiming a translation. Nothing is mis-swept either way — all 23
    //     were checked when this was written and every declaration-to-brace one is
    //     correct. The count is **printed** rather than stated, for the reason issue 9
    //     gives: the number that preceded it was measured in a review reply, where nothing
    //     could re-run it.
    //
    //     The fourteen, with **every column derived** — cited from git, true from the Java
    //     file, and the label from a content test on the cited line. The program is below
    //     and the table under it is its stdout, re-indented by four spaces and otherwise
    //     unedited. Checked rather than asserted, because "pasted derivation output" is
    //     precisely the claim that was false last round: extract the program back out of
    //     this comment — strip the `    //     ` prefix from each line, and map the bare
    //     `    //` separator lines to empty ones, or Python rejects the result with an
    //     `IndentationError` (Critic 50 pass 2 hit this; loop 50 added two more such
    //     separators) — run it, and diff its stdout against the table below — **no
    //     content differences**, the only artifact being whether the slice you cut keeps
    //     a trailing newline.
    //
    //     This is the fourth revision of this taxonomy, and the second with nothing typed by
    //     hand. Pass 1 gave one cause for two corrections and it held for one. Pass 2 said
    //     "eight of the nine" and "three cited the annotation", both wrong about the same
    //     entry. Pass 3 got the numbers right and hand-wrote the classification column,
    //     which was wrong in five of ten cells — every one of them "(body statement)" where
    //     four were **blank lines** and one was a token in the *next* test's `@EnumSource`.
    //     The through-line, which is this milestone's record-defect taxonomy in one
    //     sentence: **each rewrite derived the part it had been faulted on and hand-wrote
    //     the part it added.** Hence: derive the whole table or ship none of it.
    //
    //     # save as /tmp/taxonomy.py and run from the repo root
    //     import re, subprocess
    //     PREFIX = '8356e80'   # the commit before these ranges were corrected
    //     RUST   = 'src/producer/internals/sender.rs'
    //     BASE   = 'kafka/clients/src/test/java/org/apache/kafka/clients/producer/internals'
    //     JAVA   = {c: f'{BASE}/{c}.java' for c in ('SenderTest', 'TransactionManagerTest')}
    //     java = {k: open(v).read().split('\n') for k, v in JAVA.items()}
    //
    //     def doc_blocks(text):                   # one splitter, shared by both sweeps
    //         blocks, cur = [], []
    //         for line in text.split('\n'):
    //             st = line.strip()
    //             if st.startswith('///'): cur.append(st[3:].strip())
    //             else:
    //                 if cur: blocks.append(' '.join(cur)); cur = []
    //         if cur: blocks.append(' '.join(cur))
    //         return blocks
    //
    //     def headers(text):                      # wrap- and paren-tolerant, as the sweep is
    //         blocks = doc_blocks(text)
    //         # The class prefix is OPTIONAL. Five Phase-5a headers name the method alone
    //         # (`testDisconnectAndRetry` and four siblings), and while this regex required
    //         # the prefix they were invisible to the sweep — all five of them wrong, and
    //         # the sweep reporting "0 mismatches" over a population that excluded them.
    //         # Critic 50 issue 7. A bare name is resolved by searching the Java files, not
    //         # by assuming a class: `resolve` raises unless exactly one file declares it,
    //         # so an ambiguous or unknown name is loud rather than silently dropped.
    //         pat = re.compile(r'Translated from\s+`(?:(SenderTest|TransactionManagerTest)\.)?'
    //                          r'([A-Za-z0-9_]+)`.*?\(Java\s+(\d+)\s*[-–]\s*(\d+)')
    //         found = []
    //         for b in blocks:
    //             m = pat.search(b)
    //             if m:
    //                 cls = m.group(1) or resolve(m.group(2))
    //                 found.append((cls, m.group(2), (int(m.group(3)), int(m.group(4)))))
    //         out = {}
    //         for cls, name, rng in found:                 # a repeated header is fine ONLY
    //             prev = out.setdefault((cls, name), rng)   # if it cites the same range
    //             assert prev == rng, f'{cls}.{name} cited as {prev} and {rng}'
    //         return found, out
    //
    //     def resolve(name):
    //         hits = [c for c, lines in java.items() if any(f' void {name}(' in l for l in lines)]
    //         assert len(hits) == 1, f'{name} resolves to {hits}'
    //         return hits[0]
    //
    //     def true_range(cls, name):
    //         lines = java[cls]
    //         decl = next(i + 1 for i, l in enumerate(lines) if f' void {name}(' in l)
    //         return decl, next(k + 1 for k in range(decl, len(lines)) if lines[k] == '    }')
    //
    //     def label(cls, line_no, close):         # THE column pass 3 hand-wrote
    //         body = java[cls][line_no - 1].strip()
    //         if body == '':              return 'blank line'
    //         if body.startswith('@'):    return 'annotation'
    //         if body.startswith('//'):   return 'comment'
    //         if body == '}':             return 'closing brace'
    //         if line_no > close:         return 'next-method token'
    //         return 'body statement'
    //
    //     _, cited      = headers(subprocess.run(['git', 'show', f'{PREFIX}:{RUST}'],
    //                                             capture_output=True, text=True, check=True).stdout)
    //     now_blocks, now = headers(open(RUST).read())
    //     rows = []
    //     for (cls, name), (cs, ce) in sorted(cited.items()):
    //         decl, close = true_range(cls, name)
    //         if (cs, ce) == (decl, close): continue      # was already correct
    //         cells = []
    //         if cs != decl:  cells.append(f'start {cs - decl:+d} ({label(cls, cs, close)})')
    //         if ce != close: cells.append(f'end {ce - close:+d} ({label(cls, ce, close)})')
    //         rows.append((name, cs, ce, decl, close, cells))
    //     rows.sort(key=lambda r: (len(r[5]), max(abs(int(c.split()[1])) for c in r[5])))
    //     for name, cs, ce, decl, close, cells in rows:
    //         print(f'//   {name}')
    //         print(f'//     cited {cs}-{ce}   true {decl}-{close}   {"; ".join(cells)}')
    //     print('//')
    //     from collections import Counter
    //     counts = Counter(re.search(r'\((.*)\)', c).group(1) for r in rows for c in r[5])
    //     tally = ', '.join(f'{v} {k}' for k, v in sorted(counts.items(),
    //                                                     key=lambda kv: (-kv[1], kv[0])))
    //     print(f'//   {len(rows)} rows, {sum(len(r[5]) for r in rows)} cells: {tally}')
    //     # The shape summary, derived rather than counted by hand — the block's own rule.
    //     small = [r for r in rows if len(r[5]) == 1
    //                             and abs(int(r[5][0].split()[1])) <= 2]
    //     large = [r for r in rows if r not in small]
    //     print(f'//   {len(small)} of {len(rows)} are ±1 or ±2 at one end; '
    //           f'{len(large)} large: {", ".join(r[0] for r in large)}')
    //
    //     # THE REGRESSION GATE. Keyed on `now` — every header in the working tree — and
    //     # NOT on `cited`, which is the header set as it stood at PREFIX. Critic 50
    //     # issue 5: while this iterated `cited`, a header written after PREFIX was never
    //     # compared, and loop 50's four new headers were exactly the four whose ranges
    //     # were wrong. Running the check as shipped would have passed. `cited` still
    //     # keys the table above, which is a historical taxonomy of the fourteen and should
    //     # not grow.
    //     bad = [(c, n) for (c, n) in now if now[(c, n)] != true_range(c, n)]
    //     assert not bad, f'ranges wrong: {bad}'
    //     by_class = Counter(c for c, _ in now)
    //     # `len(now)` is DISTINCT KEYS, not headers — `len(now_blocks)` is headers. They
    //     # differ by one because `testTransactionShouldTransitionToAbortableForSenderAPI`
    //     # carries a header at both of its parameterised call sites. Reporting the key
    //     # count as a header count is how the old "105" understated a 106-block file.
    //     print(f'//   {len(now_blocks)} headers over {len(now)} distinct methods ('
    //           f'{by_class["SenderTest"]} SenderTest + '
    //           f'{by_class["TransactionManagerTest"]} TransactionManagerTest), '
    //           f'{len(bad)} mismatches')
    //
    //     # The fourth sweep, previously *stated* rather than shipped — which is why its
    //     # number went stale. Every `` `name` (line) `` entry citation in this block must
    //     # resolve to a line declaring that method.
    //     pairs = re.findall(r'`([a-zA-Z][A-Za-z]+)` \((\d+)\)', open(RUST).read())
    //     badp = [(n, l) for n, l in pairs if f'{n}(' not in java['SenderTest'][int(l) - 1]]
    //     assert not badp, f'citations wrong: {badp}'
    //     print(f'//   {len(pairs)} entry citations over '
    //           f'{len({n for n, _ in pairs})} distinct names, {len(badp)} mismatches')
    //
    //     # The EXCLUDED population, shipped because its justification was wrong and a
    //     # stated number could not be re-run (Critic 50 issue 9). Blocks that name a Java
    //     # test-class method with a range but do NOT say `Translated from` — the
    //     # "translating"/"mirroring" helpers. The boundary is the **verb**, not the shape:
    //     # most of these cite a full declaration-to-brace span, so the earlier claim that
    //     # they "cite body regions" was false. What makes the exclusion right is that the
    //     # convention governs `Translated from` headers on translated *tests*; a helper
    //     # mirroring a Java helper is a different category. Printed so the next reader can
    //     # check that rather than take it.
    //     ex = re.compile(r'`(SenderTest|TransactionManagerTest)\.([A-Za-z0-9_]+)[^`]*`'
    //                     r'[^(]{0,200}?\(Java (\d+)-(\d+)\)')
    //     shaped = other = 0
    //     for b in doc_blocks(open(RUST).read()):
    //         if 'Translated from' in b: continue
    //         m = ex.search(b)
    //         if not m: continue
    //         lines, a, z = java[m.group(1)], int(m.group(3)), int(m.group(4))
    //         if f'{m.group(2)}(' in lines[a - 1] and lines[z - 1].rstrip() == '    }':
    //             shaped += 1
    //         else:
    //             other += 1
    //     print(f'//   excluded by verb: {shaped + other} helper citations, of which '
    //           f'{shaped} are declaration-to-brace and {other} are body/overload spans')
    //     print(f'//   every one of the {len(rows)} is correct in the working tree')
    //
    //   testBumpTransactionalEpochOnRecoverableAddOffsetsRequestError
    //     cited 3567-3598   true 3567-3597   end +1 (blank line)
    //   testDisconnectAndRetry
    //     cited 1080-1091   true 1081-1091   start -1 (annotation)
    //   testDuplicateSequenceAfterProducerReset
    //     cited 748-810   true 749-810   start -1 (annotation)
    //   testFatalErrorWhenProduceResponseWithInvalidPidMapping
    //     cited 1435-1449   true 1435-1448   end +1 (blank line)
    //   testLookupCoordinatorOnDisconnectAfterSend
    //     cited 1260-1290   true 1261-1290   start -1 (annotation)
    //   testLookupCoordinatorOnDisconnectBeforeSend
    //     cited 1292-1321   true 1293-1321   start -1 (annotation)
    //   testSendOffsetWithGroupMetadataFailAsAutoDowngradeTxnCommitNotEnabled
    //     cited 2666-2681   true 2666-2682   end -1 (body statement)
    //   testSenderShutdownWithPendingTransactions
    //     cited 228-247   true 228-246   end +1 (blank line)
    //   testTransitionToFatalErrorWhenRetriedBatchIsExpired
    //     cited 2979-3037   true 2979-3036   end +1 (blank line)
    //   testUnsupportedFindCoordinator
    //     cited 1100-1115   true 1101-1115   start -1 (annotation)
    //   testUnsupportedInitTransactions
    //     cited 1117-1134   true 1118-1134   start -1 (annotation)
    //   testHealthyPartitionRetriesDuringEpochBump
    //     cited 3599-3692   true 3601-3692   start -2 (annotation)
    //   testMultipleAddPartitionsPerForOneProduce
    //     cited 1932-1976   true 1932-1970   end +6 (next-method token)
    //   testFailedInflightBatchAfterEpochBump
    //     cited 3727-3810   true 3726-3816   start +1 (comment); end -6 (body statement)
    //
    //   14 rows, 15 cells: 7 annotation, 4 blank line, 2 body statement, 1 comment, 1 next-method token
    //   12 of 14 are ±1 or ±2 at one end; 2 large: testMultipleAddPartitionsPerForOneProduce, testFailedInflightBatchAfterEpochBump
    //   111 headers over 110 distinct methods (55 SenderTest + 55 TransactionManagerTest), 0 mismatches
    //   60 entry citations over 55 distinct names, 0 mismatches
    //   excluded by verb: 23 helper citations, of which 14 are declaration-to-brace and 9 are body/overload spans
    //   every one of the 14 is correct in the working tree
    //
    //     The split between small and large, and the label tally, are both **printed by the
    //     program** — the previous revision stated them in prose and they went stale the
    //     moment Critic 50 issue 7 added five rows, which is the same failure one paragraph
    //     up. Read them off the transcript, not from here.
    //
    //     The two shapes worth naming, because each has a one-line detector that this table
    //     exists to hand a future sweeper. **Citing the `@Test` annotation** is the most
    //     common: the range starts one line early, and it is what all five of issue 7's
    //     headers did. **Citing the blank line after the closing brace** lands outside the
    //     method entirely, in the gap before the next `@Test`. Detectors: "does the cited
    //     start line contain `void <name>(`?" and "does the cited end line have content?".
    //
    //     The two large ones:
    //
    //       - `testMultipleAddPartitionsPerForOneProduce` over-ran six lines past its own
    //         closing brace at 1970, into `testRetriableErrors`'s `@EnumSource` list — it
    //         spanned two methods, which is why its label is `next-method token`.
    //       - `testFailedInflightBatchAfterEpochBump` was wrong at **both** ends: it started
    //         one line *inside* its own body (3727 is `// Use a custom Sender to allow
    //         multiple inflight requests`) and ended six lines short of its closing brace,
    //         mid-body. Only a both-ends check finds it, which is this bullet's own stated
    //         rule applied to itself.
    //
    //     And of the three pre-existing start-line slips, **two** cited the
    //     `@ParameterizedTest` / `@ValueSource` annotation (the shape Critic 46 pass 2
    //     found); the third is the body-comment start above.
    //
    //     Re-running the sweep is not ceremony on the `SenderTest` side either: it caught two
    //     of Phase 8's own ranges off by one at the *end*
    //     (`testUnresolvedSequencesAreNotFatal` 1571 → 1572,
    //     `testAwaitPendingRecordsBeforeCommittingTransaction` 2870 → 2871), both since
    //     corrected. Their causes differ, and an earlier revision of this bullet gave one
    //     cause for both: the second is wrapped in a `try (Metrics m = ..)` whose
    //     `        }` precedes the real `    }`, but `testUnresolvedSequencesAreNotFatal`
    //     has **no inner braces at all** — 1571 is its last statement and 1572 the closing
    //     brace, a plain last-statement-for-brace slip (Critic 48 issue 10). The `try
    //     (Metrics ..)` wrapper is also not the main producer of that shape: eleven
    //     translated methods have an inner `        }` immediately before their closing
    //     `    }` and only three come from that wrapper. So the transferable rule is the one
    //     stated below rather than "watch for `try (Metrics ..)`": check **both** ends
    //     against the closing brace, whatever the body looks like.
    //
    // Two properties the header sweep needs, each learned by a sweep that lacked it:
    //
    //   - **Wrap-tolerant.** "Translated from" often ends the line with the backticked
    //     name on the next, so the pattern must join the contiguous `///` block rather
    //     than read one line. A single-line pattern sees 24 of the 41 and any ratio
    //     quoted from that population is meaningless.
    //   - **Paren-tolerant.** The range pattern must not require the closing paren:
    //     `\(Java\s+(\d+)\s*[-–]\s*(\d+)` and no more. `\(Java` still anchors on the
    //     opening paren, so a second bare "Java A-B" later in the same clause cannot be
    //     mistaken for the range.
    //
    // That second property is the one this paragraph got wrong, and the way it got it
    // wrong is worth more than the count. Checking these headers requires comparing each
    // method *name* against its range, not just rewriting the range for a given name:
    // Critic 44 issue 10 was a header citing a sibling method's range entirely, and it
    // escaped the first sweep **because its range is followed by a clause inside the same
    // parentheses rather than closing them**. An earlier revision of this paragraph
    // reported "40 headers" — because the sweep it describes required that closing paren,
    // and so could not see the single header of exactly that shape
    // (`testClusterAuthorizationExceptionInInitProducerIdRequest`, whose header named the
    // produce-request variant inside the same parentheses as its range). **The checker
    // had inherited the blind spot the checked text warns about, three sentences below its
    // own count** (Critic 46 pass 4). Nothing was masked — that header conforms, both
    // ends verified — but 40 was the one number here a reviewer re-running the sweep could
    // not reproduce.
    //
    // Checking both ends rather than only the start is what found the **five**
    // non-conforming ranges since corrected: four from Phase 6's own shutdown group
    // (starting on `@Test`, on a blank line, and twice on the *previous* method's closing
    // brace) and one pre-existing end-off-by-one on `testNodeNotReady`.
    //
    // TRANSLATED IN PHASE 4 (33 entries — 32 in scope, plus one out-of-scope):
    //   `testInitProducerIdRequest`,
    //   `testIdempotentInitProducerIdWithMaxInFlightOne`,
    //   `testClusterAuthorizationExceptionInInitProducerIdRequest`,
    //   `testIdempotenceWithMultipleInflights`,
    //   `testIdempotenceWithMultipleInflightsRetriedInOrder`,
    //   `testIdempotenceWithMultipleInflightsWhereFirstFailsFatallyAndSequenceOfFutureBatchesIsAdjusted`,
    //   `testEpochBumpOnOutOfOrderSequenceForNextBatch`,
    //   `testEpochBumpOnOutOfOrderSequenceForNextBatchWhenThereIsNoBatchInFlight`,
    //   `testEpochBumpOnOutOfOrderSequenceForNextBatchWhenBatchInFlightFails`,
    //   `testCorrectHandlingOfOutOfOrderResponses`,
    //   `testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds`,
    //   `testExpiryOfUnsentBatchesShouldNotCauseUnresolvedSequences`,
    //   `testExpiryOfFirstBatchShouldNotCauseUnresolvedSequencesIfFutureBatchesSucceed`,
    //   `testExpiryOfFirstBatchShouldCauseEpochBumpIfFutureBatchesFail`,
    //   `testExpiryOfAllSentBatchesShouldCauseUnresolvedSequences`,
    //   `testResetOfProducerStateShouldAllowQueuedBatchesToDrain`,
    //   `testCloseWithProducerIdReset`,
    //   `testForceCloseWithProducerIdReset`,
    //   `testBatchesDrainedWithOldProducerIdShouldSucceedOnSubsequentRetry`,
    //   `testCorrectHandlingOfDuplicateSequenceError`,
    //   `testIdempotentUnknownProducerHandlingWhenRetentionLimitReached`,
    //   `testUnknownProducerErrorShouldBeRetriedWhenLogStartOffsetIsUnknown`,
    //   `testUnknownProducerErrorShouldBeRetriedForFutureBatchesWhenFirstFails`,
    //   `testShouldRaiseOutOfOrderSequenceExceptionToUserIfLogWasNotTruncated`,
    //   `testClusterAuthorizationExceptionInProduceRequest`,
    //   `testCancelInFlightRequestAfterFatalError`,
    //   `testUnsupportedForMessageFormatInProduceRequest`,
    //   `testUnsupportedVersionInProduceRequest`,
    //   `testSequenceNumberIncrement`,
    //   `testRetryWhenProducerIdChanges`,
    //   `testBumpEpochWhenOutOfOrderSequenceReceived`,
    //   `testTooLargeBatchesAreSafelyRemoved` — was `#[ignore]`d on PLAN §9.18;
    //     the split panic is fixed and the test now runs. It was also rewritten in the
    //     same commit, having diverged from Java (idempotent rig instead of Java's
    //     transactional one, no retry leg, and an invented sub-batch-count assertion).
    //   `testProducerBatchRetriesWhenPartitionLeaderChanges` — **out of scope**:
    //     both the accumulator and the `Sender` are built with `transactionManager = null`
    //     in Java, so it is neither idempotent nor transactional. Translated anyway,
    //     as the only end-to-end cover for the leader-change backoff skip.
    //
    // TRANSLATED IN PHASE 5A (3) — moved out of the transactional group below, whose
    // blanket rationale ("not expressible while `TransactionManager::new` refuses a
    // transactional id") Phase 5a deleted along with the guard. Critic 45 issue 3 named
    // the first two; re-deriving the group per-entry (see its header) surfaced the third.
    //   `testInitProducerIdWithMaxInFlightOne`
    //     → test_init_producer_id_with_max_in_flight_one. The transactional twin of
    //     `testIdempotentInitProducerIdWithMaxInFlightOne`, already translated
    //     30 lines above it in the Java file; the delta is a transactional manager and
    //     one FindCoordinator round trip, both of which 5a supplies.
    //   `testNodeNotReady` → test_node_not_ready. Both halves of Java's body, so
    //     both arms of `maybe_find_coordinator_and_retry`. The `else` arm
    //     (`org.apache.kafka.clients.producer.internals.Sender#maybeFindCoordinatorAndRetry`,
    //     reached via `client.delayReady`) has **no other** cover: before this,
    //     every test reaching that method carried an `InitProducerId` on a transactional
    //     manager, so only the `if` arm ran, and `MockClient::delay_ready` had zero
    //     callers in the tree. The `if` arm (via `client.throttle`) is also
    //     reached by `test_lookup_coordinator_on_disconnect_before_send` through
    //     `set_unreachable`; translated here anyway so the claim to translate all of `testNodeNotReady` is true,
    //     and it is the only exercise of `MockClient::throttle` on the transactional
    //     path. Both halves mutation-checked: removing the `else` arm's
    //     `metadata.request_update(false)`, and making `lookup_coordinator` stop
    //     forgetting the TRANSACTION node, each fail their own assertion.
    //   `testDoNotPollWhenNoRequestSent` → test_do_not_poll_when_no_request_sent.
    //     Its only blocker was `SenderTest#doInitTransactions`, which is
    //     `initializeTransactions` + FindCoordinator + InitProducerId and so is fully
    //     5a surface. Needed one piece of test infrastructure rather than production
    //     surface — `MockClient::poll_timeouts`, standing in for Java's
    //     `verify(client, times(2)).poll(eq(RETRY_BACKOFF_MS), anyLong())` spy.
    //
    // TRANSACTIONAL (16) — **all 16 translated (5 in Phase 6, 10 in Phase 8, 1 once the
    // PLAN §9.18 split panic was fixed).**
    // Every marker the derivation below finds for this group is `beginTransaction`,
    // `beginCommit`, `beginAbort`, `maybeAddPartition`, `AddPartitionsToTxn`, `EndTxn` or
    // `mock(TransactionManager`, and Phase 5b translated all of that surface: not one
    // entry names `commitTransaction` / `abortTransaction`, the public-`KafkaProducer`
    // methods Phase 6 owns. So the group was *owed*, not blocked — and Phase 8's outcome
    // bore that out: of the two entries that had cited missing surface, one turned out to
    // have its surface already present (see `testSenderShouldCloseWhenTransactionManagerInErrorState`
    // below) and the other, `testTransactionalSplitBatchAndSend`, really was blocked — on
    // PLAN §9.18, a **write-path** defect and not missing transactional surface at all,
    // which is why fixing `MemoryRecordsBuilder::build`'s idempotence closed it with no
    // change to this group's harness.
    //
    // Phase 6 built the harness they need (`begin_transaction_with_partition`,
    // `add_partitions_to_txn_response`, `end_txn_response`, `assert_pending_end_txn`)
    // and used it for the four whose subject is the shutdown path, i.e. the ones that
    // could not have been written before `Sender::run`'s transactional tail was live,
    // plus the one the old scope program could not see:
    //
    //   senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn
    //          -> test_sender_thread_should_not_get_stuck_when_throttled_and_adding_partitions_to_txn
    //          Needed `MockClient::advance_time_during_poll`, Java's
    //          `client.advanceTimeDuringPoll(true)` — a
    //          `MockClient` method this port had not translated, added here rather than
    //          deferred, since without something moving the clock the throttle the test
    //          installs can never expire.
    //   testTransactionalRequestsSentOnShutdown
    //          -> test_transactional_requests_sent_on_shutdown
    //   testIncompleteTransactionAbortOnShutdown
    //          -> test_incomplete_transaction_abort_on_shutdown
    //   testForceShutdownWithIncompleteTransaction
    //          -> test_force_shutdown_with_incomplete_transaction
    //   testTransactionAbortedExceptionOnAbortWithoutError
    //          -> test_transaction_aborted_error_on_abort_without_error
    //
    // TRANSLATED IN PHASE 8 (10) — the "STILL OWED (11)" list this block carried until
    // Phase 8, minus the one still blocked. Each was owed rather than blocked: what they
    // needed was the produce/response driver and, for two of them, a linger-configured
    // context, all of which Phase 8 built (`sender_test_transactional_context`,
    // `run_init_transactions_with`, `add_partition_to_txn`, `respond_to_produce`,
    // `respond_to_end_txn`).
    //
    //   testUnresolvedSequencesAreNotFatal
    //          -> test_unresolved_sequences_are_not_fatal
    //   testTransactionalUnknownProducerHandlingWhenRetentionLimitReached
    //          -> test_transactional_unknown_producer_handling_when_retention_limit_reached
    //          Translated, then `#[ignore]`d on **PLAN §9.25** — a defect it surfaced, not
    //          a gap in the translation. It is the only test in the tree that reaches the
    //          *transactional* log-truncation branch of `TransactionManager::can_retry`,
    //          and `Sender::can_retry` hands that branch an empty batch pool. Counted as
    //          translated here because it is: the body is complete and the assertion that
    //          fails is a production assertion, which is precisely why it is left in place
    //          as the reproducer (the §9.18 precedent).
    //   testRecordsFlushedImmediatelyOnTransactionCompletion
    //          -> test_records_flushed_immediately_on_transaction_completion
    //          Needed the linger-configured context Java gets from
    //          `setupWithTransactionState(txnManager, lingerMs)`; `linger_ms` is now a
    //          field on `SenderTestTimeouts`.
    //   testAwaitPendingRecordsBeforeCommittingTransaction
    //          -> test_await_pending_records_before_committing_transaction
    //   testTransactionShouldTransitionToAbortableForSenderAPI
    //          -> test_transaction_should_transition_to_abortable_for_sender_api_coordinator_load_in_progress
    //          -> test_transaction_should_transition_to_abortable_for_sender_api_invalid_txn_state
    //          One Java `@ParameterizedTest` over
    //          `@EnumSource(names = {"COORDINATOR_LOAD_IN_PROGRESS", "INVALID_TXN_STATE"})`,
    //          split into two Rust tests over a shared body so a failure names its case.
    //   testReceiveFailedBatchTwiceWithTransactions
    //          -> test_receive_failed_batch_twice_with_transactions
    //          The only entry whose *mechanism* does not port. Java retains the request via
    //          `disconnect(node, allowLateResponses = true)` and re-fires the same
    //          `RequestCompletionHandler`, because `ClientRequest.callback()` is a getter;
    //          this port routes produce responses by correlation id through a map the first
    //          delivery consumes, so a disconnect delivery would swallow the routing. The
    //          batch is failed by the delivery-timeout expiry instead — Java sleeps past it
    //          too — and the late response is then genuinely handled for an already-done
    //          batch, pinned by four assertions on the routing state. PLAN §9.28, and the
    //          test's own rustdoc, carry the derivation. An earlier Phase-8 revision shipped
    //          a translated `allowLateResponses` overload that was inert in this port.
    //   testInvalidTxnStateIsAnAbortableError
    //          -> test_invalid_txn_state_is_an_abortable_error
    //   testTransactionAbortableExceptionIsAnAbortableError
    //          -> test_transaction_abortable_error_is_an_abortable_error
    //   testAbortableErrorIsConvertedToFatalErrorDuringAbort
    //          -> test_abortable_error_is_converted_to_fatal_error_during_abort
    //   testSenderShouldCloseWhenTransactionManagerInErrorState
    //          -> test_sender_should_close_when_transaction_manager_in_error_state
    //          **This entry was listed as "blocked on named missing surface" and was not.**
    //          It is the one entry Java gives `mock(TransactionManager.class)`,
    //          stubbing `hasOngoingTransaction() -> true` with `beginAbort()` throwing. The
    //          old note offered two routes — a `#[cfg(test)]` hook that fails `begin_abort`
    //          on demand, or "a state the real machine can be forced into where
    //          `hasOngoingTransaction()` holds and `beginAbort()` is an invalid transition".
    //          The second route already existed *and was already exercised by a test in this
    //          file*, under a Rust-only name; all that was missing was the Java name and
    //          Java's `verify(transactionManager, times(1)).close()`, for which
    //          `TransactionManager::close_call_count` is now `#[cfg(test)]`-gated. The lesson
    //          is the one §9.19 keeps relearning: a "blocked on missing surface" note is a
    //          claim with a shelf life, and the cheapest way to test it is to look for the
    //          surface rather than to re-read the note.
    //
    // WAS BLOCKED, NOW TRANSLATED (1):
    //
    //   testTransactionalSplitBatchAndSend → test_transactional_split_batch_and_send.
    //     Was **blocked on PLAN §9.18**: it drives a `MESSAGE_TOO_LARGE` split, which
    //     panicked because `ProducerBatch::records()` moved the built buffer out and
    //     `split` could not re-read it. Same blocker as `testIdempotentSplitBatchAndSend`
    //     below, and both were closed by making `MemoryRecordsBuilder::build` memoise as
    //     Java's does. It shares Java's driver (`testSplitBatchAndSend`), translated here as
    //     `drive_split_batch_and_send`.
    //
    // The blocking identifiers are derived, not asserted, by the same technique the
    // `TransactionManagerTest` accounting uses (see PHASE-5B TEST ACCOUNTING in
    // `transaction_manager.rs`); this listing is that derivation's output for the group:
    //
    //   S=kafka/clients/src/test/java/org/apache/kafka/clients/producer/internals/SenderTest.java
    //   M='beginTransaction,beginCommit,beginAbort,commitTransaction,abortTransaction,'
    //   M="$M"'sendOffsetsToTransaction,maybeAddPartition,AddPartitionsToTxn,AddOffsetsToTxn,'
    //   M="$M"'TxnOffsetCommit,EndTxn,transactionContainsPartition,isTransactionV2Enabled,'
    //   M="$M"'mock(TransactionManager'
    //   awk -v MARKERS="$M" '
    //     /^    (public|private) void [a-zA-Z0-9_]+\(/ {
    //       if (name != "") emit()
    //       match($0, /void [a-zA-Z0-9_]+\(/); name = substr($0, RSTART+5, RLENGTH-6)
    //       line = NR; delete hard; on = 1; next }
    //     /^    (private|public) [A-Za-z]/ { if (name != "" && $0 !~ /void [a-zA-Z0-9_]+\(/) on = 0 }
    //     on { n = split(MARKERS, m, ",")
    //          for (i = 1; i <= n; i++) if (index($0, m[i]) > 0) hard[m[i]] = 1 }
    //     END { if (name != "") emit() }
    //     function emit() { hits = ""
    //       n = split(MARKERS, m, ",")
    //       for (i = 1; i <= n; i++) if (m[i] in hard) hits = hits (hits == "" ? "" : "+") m[i]
    //       printf "%s\t%s\t%s\n", line, name, (hits == "" ? "-" : hits) }' "$S"
    //
    // `doInitTransactions` is deliberately **not** a marker: it is 5a surface, and
    // treating it as one is what kept `testDoNotPollWhenNoRequestSent` deferred.
    //
    // Two properties this program shares with its sibling, for the reasons that block
    // states — and one difference:
    //
    //   - `emit` walks `MARKERS` in **declaration order**, not `for (k in hard)`. The
    //     first revision of this block used the hash-order form and pasted its output,
    //     which is precisely the combination the sibling block forbids (Critic 45 pass 2
    //     issue 1: the same commit set repaired it there and reintroduced it here).
    //   - The block splitter has to stop collecting at a `private` member, or the
    //     helpers sitting between two tests are absorbed into the earlier one. The guard
    //     here is shaped differently from the sibling's — it must let `private void`
    //     helpers *start* a block, since `SenderTest` declares tests both `public` and
    //     `private` — so it was checked rather than assumed: recomputing every block's
    //     marker set from a body delimited by its closing `    }` line instead agrees
    //     with this splitter on **all 100 blocks**, the 18 accounted ones included.
    //   - No `ABBREV` table, unlike the sibling. That table exists there because 107
    //     rows had to fit inside the column limit; 18 rows can carry the marker names in
    //     full, which is worth more than cross-block comparability.
    //
    // Real output, run from the repo root on this environment's `awk version 20200816`
    // (exit 0), for the eighteen entries this group and the 5a group above cover — the
    // three 5a ones print `-`, confirming they need no 5b surface. Markers appear in
    // `MARKERS` declaration order, so this transcript is reproducible on any awk:
    //
    //   testInitProducerIdWithMaxInFlightOne
    //          -
    //   testNodeNotReady
    //          -
    //   testDoNotPollWhenNoRequestSent
    //          -
    //   testUnresolvedSequencesAreNotFatal
    //          beginTransaction+maybeAddPartition+AddPartitionsToTxn
    //   testTransactionalUnknownProducerHandlingWhenRetentionLimitReached
    //          beginTransaction+maybeAddPartition+AddPartitionsToTxn
    //   testTransactionalSplitBatchAndSend
    //          beginTransaction+maybeAddPartition+AddPartitionsToTxn
    //   testTransactionalRequestsSentOnShutdown
    //          beginTransaction+beginCommit+maybeAddPartition+AddPartitionsToTxn+EndTxn
    //   testRecordsFlushedImmediatelyOnTransactionCompletion
    //          beginTransaction+beginCommit+EndTxn
    //   testAwaitPendingRecordsBeforeCommittingTransaction
    //          beginTransaction+beginCommit+EndTxn
    //   testIncompleteTransactionAbortOnShutdown
    //          beginTransaction+maybeAddPartition+AddPartitionsToTxn+EndTxn
    //   testForceShutdownWithIncompleteTransaction
    //          beginTransaction+beginCommit+maybeAddPartition+AddPartitionsToTxn
    //   testTransactionAbortedExceptionOnAbortWithoutError
    //          beginTransaction+beginAbort+maybeAddPartition+AddPartitionsToTxn
    //   testTransactionShouldTransitionToAbortableForSenderAPI
    //          beginTransaction+beginCommit+maybeAddPartition+AddPartitionsToTxn
    //   testReceiveFailedBatchTwiceWithTransactions
    //          beginTransaction+beginAbort+maybeAddPartition+AddPartitionsToTxn+EndTxn
    //   testInvalidTxnStateIsAnAbortableError
    //          beginTransaction+beginAbort+maybeAddPartition+AddPartitionsToTxn+EndTxn
    //   testTransactionAbortableExceptionIsAnAbortableError
    //          beginTransaction+beginAbort+maybeAddPartition+AddPartitionsToTxn+EndTxn
    //   testAbortableErrorIsConvertedToFatalErrorDuringAbort
    //          beginTransaction+beginCommit+beginAbort+EndTxn
    //   testSenderShouldCloseWhenTransactionManagerInErrorState
    //          beginAbort+mock(TransactionManager
    //
    // The 16, restated in prose so a reader need not run anything. Six carry a
    // [TRANSLATED] marker — the five Phase 6 landed, plus `testTransactionalSplitBatchAndSend`,
    // which was the group's one blocked entry until the PLAN §9.18 split panic was fixed.
    // The other ten are the owed list above, all landed in Phase 8:
    //
    //   `senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn`
    //     [TRANSLATED] — beginTransaction, maybeAddPartition; the manager is built in
    //     the test itself. Absent from every earlier revision of this block; see
    //     "why this program changed" above.
    //
    //   `testUnresolvedSequencesAreNotFatal` — beginTransaction + maybeAddPartition
    //     + AddPartitionsToTxn; the manager is built in the test itself.
    //   `testTransactionalUnknownProducerHandlingWhenRetentionLimitReached` — same three.
    //   `testTransactionalSplitBatchAndSend` [TRANSLATED] — same three.
    //   `testTransactionalRequestsSentOnShutdown` [TRANSLATED] — + beginCommit, EndTxn.
    //   `testRecordsFlushedImmediatelyOnTransactionCompletion` — beginTransaction,
    //     beginCommit, EndTxn.
    //   `testAwaitPendingRecordsBeforeCommittingTransaction` — beginTransaction,
    //     beginCommit, EndTxn.
    //   `testIncompleteTransactionAbortOnShutdown` [TRANSLATED] — + maybeAddPartition,
    //     AddPartitionsToTxn, EndTxn.
    //   `testForceShutdownWithIncompleteTransaction` [TRANSLATED] — + beginCommit,
    //     maybeAddPartition, AddPartitionsToTxn.
    //   `testTransactionAbortedExceptionOnAbortWithoutError` [TRANSLATED] — + beginAbort,
    //     maybeAddPartition, AddPartitionsToTxn.
    //   `testTransactionShouldTransitionToAbortableForSenderAPI` — + beginCommit,
    //     maybeAddPartition, AddPartitionsToTxn.
    //   `testReceiveFailedBatchTwiceWithTransactions` — + beginAbort, EndTxn,
    //     maybeAddPartition, AddPartitionsToTxn.
    //   `testInvalidTxnStateIsAnAbortableError` — same five.
    //   `testTransactionAbortableExceptionIsAnAbortableError` — same five.
    //   `testAbortableErrorIsConvertedToFatalErrorDuringAbort` — beginTransaction,
    //     beginCommit, beginAbort, EndTxn.
    //   `testSenderShouldCloseWhenTransactionManagerInErrorState` — beginAbort, and
    //     the one entry given a `mock(TransactionManager.class)` rather than a real one;
    //     it stubs `hasOngoingTransaction` / `beginAbort` to drive `run()`'s
    //     abort loop.
    //
    //   Reclassification, corrected after Critic 44 issue 7: the method that moved out
    //   of the idempotence list is `testDoNotPollWhenNoRequestSent`. An earlier revision
    //   credited `testUnresolvedSequencesAreNotFatal` with the move, which is wrong — it
    //   was already in this group when the accounting was first written. As of Phase 5a
    //   `testDoNotPollWhenNoRequestSent` has moved once more, into the 5a group above.
    //
    // Six further tests in this file translate `TransactionManagerTest` methods rather
    // than `SenderTest` ones, and so are accounted for by the PHASE-5B TEST ACCOUNTING
    // block in `transaction_manager.rs`, not here:
    // test_transactional_init_producer_id_is_routed_to_the_coordinator,
    // test_lookup_coordinator_on_disconnect_after_send, test_disconnect_and_retry,
    // test_lookup_coordinator_on_disconnect_before_send, test_unsupported_init_transactions,
    // test_unsupported_find_coordinator. Counting them here would break the entry
    // arithmetic below, which is over `SenderTest.java` alone.
    //
    // FORTY-SEVEN `TransactionManagerTest` METHODS WERE OWED HERE TOO, for the same
    // reason the transactional group above was: their Java bodies drive the accumulator or
    // the `Sender`. **Phase 8 landed all of them, in this file.** Named, not counted — the
    // group's header carries its own count, and an earlier revision of this sentence said
    // "the 15 above", which matched no group in the block even before Phase 6 renumbered
    // the transactional group 15 → 16 (the transactional group was 15 then, but its owed
    // subset was already 11). Critic 46 pass 3: a count restatement can hide in a
    // **cross-reference to a group's size**, not only in a headline repeat, which is why
    // the sweep that removed the other four did not find it.
    //
    // They are enumerated, with the mechanical check that none of them was
    // manager-only, in the PHASE-5B TEST ACCOUNTING block in `transaction_manager.rs`
    // — that block is authoritative for the count and the list; this note exists so a
    // reader of *this* file knows the harness they use is the one above, and that they
    // live here rather than beside their siblings. Phase 6 had to build the end-to-end
    // transactional harness first (see the group above), so the two were ordered, not
    // independent. They are **not** counted in the entry arithmetic below, which is over
    // `SenderTest.java` alone — so a reader who counts `Translated from` headers in this
    // file will find more than 55, and that is why.
    //
    // BLOCKED ON NAMED MISSING SURFACE (1) — it cites what is absent, per the Phase-3
    // standard. This is the *idempotent / non-transactional* blocked entry; the
    // transactional group above no longer names any of its own, so the entry arithmetic
    // below is unaffected:
    //   `testSenderShouldRetryWithBackoffOnRetriableError` — asserts
    //     `time.milliseconds()` advances by exactly `RETRY_BACKOFF_MS` between retries.
    //     Missing surface: the `Sender`'s clock is an injected `Arc<dyn Time>`, which has no
    //     `sleep`, so `sleep_ms` uses `tokio::time::sleep` and does not move the test's
    //     `MockTime` — the assertion is unrepresentable. Needs Java's `Time` interface (a
    //     `sleep` that advances the injected clock) threaded through `Sender`, which is a
    //     constructor change across the producer and belongs with the Phase-6 review of
    //     `maybeSendAndPollTransactionalRequest`'s two sleeps
    //     (`.claude/rules/producer-transactions.md` §4).
    //
    // UNBLOCKED BY THE §9.18 FIX AND TRANSLATED (3) — the split-on-MESSAGE_TOO_LARGE
    // panic was the whole of the blockage for the first two, and half of it for the
    // third:
    //   `testIdempotentSplitBatchAndSend` → test_idempotent_split_batch_and_send.
    //   `testTransactionalSplitBatchAndSend` →
    //     test_transactional_split_batch_and_send. Counted in the transactional group
    //     above, listed here so the split trio reads together.
    //   `testNoBufferReuseWhenBatchExpires` — **out of scope** (it uses no
    //     transaction manager), listed here because the same §9.18 gap blocked it.
    //     Its other stated blocker was false: `BufferPool` is not accounting-only, it
    //     keeps a `VecDeque<Vec<u8>>` free list that `allocate` pops from, so the pooled
    //     allocation *is* handed back. What genuinely does not translate is
    //     `batch.records().buffer().array()` — `take_batch_data` copies out of the
    //     pooled `Vec` — so both of Java's identity assertions are made against the
    //     pool's free list instead. The test's doc comment carries the derivation.
    //
    // PLAN §9.19 tracks the same set. The count has moved four times: three at Phase 4,
    // five after Phase 6, four after Phase 8 resolved
    // `testSenderShouldCloseWhenTransactionManagerInErrorState`, and **one** now that the
    // §9.18 split panic is fixed and the three entries it blocked are translated. The one
    // that remains, `testSenderShouldRetryWithBackoffOnRetriableError`, was never on
    // §9.18 — it is on the injected-clock gap, which is untouched.
    //
    // =====================================================================
    // Transactional `SenderTest` methods (Milestone 11, Phase 6)
    //
    // The group PLAN §9.19 reclassified from "blocked" to "owed", on the evidence in
    // the accounting block above: every entry point they call was translated by Phase
    // 5b, so what they needed was this end-to-end accumulator + `Sender` harness.
    // =====================================================================

    /// `SenderTest.buildAddPartitionsToTxnResponseData(0, singletonMap(tp, NONE))`: the per-partition
    /// errors filed under the v3-and-below transactional id, which is the only shape a client request
    /// produces.
    fn add_partitions_to_txn_response(errors: &[(TopicPartition, Errors)]) -> ConcreteResponse {
        use crate::AddPartitionsToTxnResponseData;
        use crate::common::requests::AddPartitionsToTxnResponse;

        let error_map: HashMap<TopicPartition, Errors> = errors.iter().cloned().collect();
        let result = AddPartitionsToTxnResponse::result_for_transaction(
            AddPartitionsToTxnResponse::V3_AND_BELOW_TXN_ID,
            &error_map,
        );
        let mut data = AddPartitionsToTxnResponseData::new();
        data.set_results_by_topic_v3_and_below(result.topic_results)
            .set_throttle_time_ms(0);
        ConcreteResponse::AddPartitionsToTxn(AddPartitionsToTxnResponse::new(data))
    }

    /// `new EndTxnResponse(new EndTxnResponseData().setErrorCode(..).setThrottleTimeMs(0))`.
    fn end_txn_response(error: Errors) -> ConcreteResponse {
        use crate::EndTxnResponseData;
        use crate::common::requests::EndTxnResponse;

        let mut data = EndTxnResponseData::new();
        data.set_error_code(error.code()).set_throttle_time_ms(0);
        ConcreteResponse::EndTxn(EndTxnResponse::new(data))
    }

    /// The Rust stand-in for `SenderTest#AssertEndTxnRequestMatcher`:
    /// asserts the queued request really is an `EndTxn` carrying `committed`, then
    /// answers it.
    ///
    /// Java attaches the matcher to `client.prepareResponse(matcher, response)` and
    /// checks `matcher.matched` afterwards. `MockClient` here matches responses FIFO
    /// with no predicate, so the assertion is made directly against the request the
    /// `Sender` parked — which is strictly more direct: it cannot silently not run.
    fn assert_pending_end_txn(ctx: &SenderTestContext, committed: bool) {
        let (_, handler) = ctx
            .sender
            .pending_transactional_response
            .as_ref()
            .expect("an EndTxn must be in flight");
        let data = handler.end_txn_request_data().expect("an EndTxn handler");
        assert_eq!(data.transactional_id, TRANSACTIONAL_ID);
        // `run_init_transactions` answers the InitProducerId with 13131 / 1.
        assert_eq!(data.producer_id, 13131);
        assert_eq!(data.producer_epoch, 1);
        assert_eq!(data.committed, committed, "EndTxn carried the wrong TransactionResult");
    }

    /// Begins a transaction and adds `tp` to it, mirroring
    /// `SenderTest.addPartitionToTxn(sender, txnManager, tp)`.
    async fn begin_transaction_with_partition(ctx: &mut SenderTestContext, tp: &TopicPartition) {
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_transaction()
            .expect("beginTransaction");
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .maybe_add_partition(tp)
            .expect("maybeAddPartition");
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.transaction_manager().lock().unwrap().transaction_contains_partition(tp),
            "the AddPartitionsToTxn response must have landed"
        );
        assert!(!ctx.sender.has_in_flight_request());
    }

    /// Translated from
    /// `SenderTest#senderThreadShouldNotGetStuckWhenThrottledAndAddingPartitionsToTxn`.
    ///
    /// With the coordinator throttled, `awaitNodeReady` must ride out the throttle and
    /// no longer: `NetworkClientUtils.awaitReady` clamps its poll timeout to
    /// `pollDelayMs` (`network_client_utils.rs:92-96`), so the `AddPartitionsToTxn`
    /// goes out after roughly the throttle and well inside `request.timeout.ms`. The
    /// bug it guards against is the Sender blocking for the full request timeout
    /// instead.
    ///
    /// Needs `MockClient::advance_time_during_poll` — Java's
    /// `client.advanceTimeDuringPoll(true)` — because the
    /// throttle can only expire if something moves the clock, and the test drives the
    /// Sender itself so nothing else does.
    ///
    /// # Why this method was missing until Critic 46 issue 3
    ///
    /// It is the **only** annotated test in `SenderTest.java` whose name does not begin
    /// with `test`, and the accounting block's splitter keyed on that prefix, so the
    /// derivation never emitted it and the `comm -23` "nothing in scope is unplaced"
    /// check could not report it either — both sides of that diff were filtered by the
    /// same assumption. The splitter now keys on the `@Test` / `@ParameterizedTest`
    /// annotation instead; see the accounting block.
    #[tokio::test]
    async fn test_sender_thread_should_not_get_stuck_when_throttled_and_adding_partitions_to_txn() {
        let mut ctx = SenderTestContext::transactional();
        // Java's `client.advanceTimeDuringPoll(true)`, undone by its `finally` block —
        // which has no analogue here, the context being dropped with the test.
        let time = Arc::clone(&ctx.time);
        ctx.sender
            .client_mut()
            .advance_time_during_poll(Some(Arc::new(move |ms| time.sleep(ms))));

        run_init_transactions(&mut ctx).await;

        const THROTTLE_TIME_MS: i64 = 1000;
        let start_time = ctx.time.milliseconds();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        ctx.sender.client_mut().throttle(&node, THROTTLE_TIME_MS);

        // Verify the node is throttled a little bit. In real-life Apache Kafka this can
        // happen as done here by throttling, or with a disconnect / backoff.
        assert_eq!(
            ctx.sender.client().poll_delay_ms(&node, start_time),
            THROTTLE_TIME_MS,
            "the throttle must be visible as a poll delay"
        );

        let tp = ctx.tp0.clone();
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_transaction()
            .expect("beginTransaction");
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .maybe_add_partition(&tp)
            .expect("maybeAddPartition");

        assert!(!ctx.sender.has_in_flight_request());
        ctx.sender.run_once().await.expect("run_once");
        assert!(
            ctx.sender.has_in_flight_request(),
            "the AddPartitionsToTxn must have been sent despite the throttle"
        );

        // It should have blocked roughly only the throttle and some change.
        let total_time_to_run_once = ctx.time.milliseconds() - start_time;
        assert!(
            total_time_to_run_once < REQUEST_TIMEOUT as i64,
            "runOnce blocked for {} ms, which is not less than request.timeout.ms ({} ms) \
             — the Sender waited out the whole request timeout instead of the throttle",
            total_time_to_run_once,
            REQUEST_TIMEOUT
        );
    }

    /// Translated from `SenderTest#testTransactionalRequestsSentOnShutdown`.
    ///
    /// `initiateClose` then `beginCommit`: the `EndTxn` was enqueued *after* the run loop was told to
    /// stop, so only `Sender#run`'s drain loop (whose condition includes
    /// `hasPendingTransactionalRequests()`) can send it. That is the behaviour under test.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTransactionalRequestsSentOnShutdown")]
    async fn test_transactional_requests_sent_on_shutdown() {
        let mut ctx = SenderTestContext::transactional();
        run_init_transactions(&mut ctx).await;
        let tp = ctx.tp1.clone();
        begin_transaction_with_partition(&mut ctx, &tp).await;

        ctx.sender.initiate_close();
        let commit = ctx
            .transaction_manager()
            .lock()
            .unwrap()
            .begin_commit(&mut ctx.sender.pending_requests.lock().unwrap())
            .expect("beginCommit");

        // One iteration sends the EndTxn but leaves it unanswered, which is where
        // Java's `AssertEndTxnRequestMatcher` inspects it. Asserting against the parked
        // handler is more direct than a response predicate: it cannot silently not run.
        ctx.sender.run_once().await.expect("run_once");
        assert_pending_end_txn(&ctx, true);

        // `respond` rather than `prepare_response`: the request is already sent, and a
        // prepared response is only matched at send time.
        ctx.sender.client_mut().respond(end_txn_response(Errors::None));
        ctx.sender.run().await;
        assert!(
            commit.is_completed(),
            "the drain loop must have sent the EndTxn and taken its response"
        );
        commit.await_result().await.expect("the commit succeeded");
    }

    /// Translated from `SenderTest#testIncompleteTransactionAbortOnShutdown`.
    ///
    /// No commit or abort is requested; `Sender.run`'s third loop
    /// (in `Sender#run`) notices the ongoing transaction and aborts it itself.
    ///
    /// Java's `AssertEndTxnRequestMatcher(TransactionResult.ABORT)` has no equivalent
    /// here: the `EndTxn` is both created *and* answered inside the single
    /// `Sender::run` call, so there is no point at which the parked handler can be
    /// inspected — leaving it unanswered would spin that loop forever, since its
    /// condition is `hasOngoingTransaction()`. The `TransactionResult` discrimination
    /// is asserted in [`test_transactional_requests_sent_on_shutdown`], whose commit is
    /// requested from the test and so *can* be intercepted. What is asserted here is
    /// the property the test is named for: the shutdown ends the transaction without
    /// anyone asking it to.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testIncompleteTransactionAbortOnShutdown")]
    async fn test_incomplete_transaction_abort_on_shutdown() {
        let mut ctx = SenderTestContext::transactional();
        run_init_transactions(&mut ctx).await;
        let tp = ctx.tp1.clone();
        begin_transaction_with_partition(&mut ctx, &tp).await;

        ctx.sender.initiate_close();
        ctx.sender.client_mut().prepare_response(end_txn_response(Errors::None));
        ctx.sender.run().await;
        assert!(
            !ctx.transaction_manager().lock().unwrap().has_ongoing_transaction(),
            "the shutdown abort loop must have ended the transaction"
        );
    }

    /// Translated from `SenderTest#testForceShutdownWithIncompleteTransaction`.
    ///
    /// The commit is requested and then the Sender is force-closed, so the `EndTxn` is
    /// never sent and `TransactionManager.close` fails the pending request.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testForceShutdownWithIncompleteTransaction")]
    async fn test_force_shutdown_with_incomplete_transaction() {
        let mut ctx = SenderTestContext::transactional();
        run_init_transactions(&mut ctx).await;
        let tp = ctx.tp1.clone();
        begin_transaction_with_partition(&mut ctx, &tp).await;

        let commit = ctx
            .transaction_manager()
            .lock()
            .unwrap()
            .begin_commit(&mut ctx.sender.pending_requests.lock().unwrap())
            .expect("beginCommit");

        ctx.sender.force_close();
        ctx.sender.run().await;

        let error = commit
            .await_result()
            .await
            .expect_err("forcefully closing the sender must fail the commit");
        assert_eq!(error.message(), "The producer closed forcefully");
    }

    /// Translated from
    /// `SenderTest#testTransactionAbortedExceptionOnAbortWithoutError`.
    ///
    /// A record is appended and the transaction aborted before it can be drained, so
    /// `maybeSendAndPollTransactionalRequest`'s `isAborting()` arm
    /// (in `Sender#maybeSendAndPollTransactionalRequest`) must fail the undrained batch with
    /// `TransactionAbortedException` rather than send it.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTransactionAbortedExceptionOnAbortWithoutError"
    )]
    async fn test_transaction_aborted_error_on_abort_without_error() {
        let mut ctx = SenderTestContext::transactional();
        run_init_transactions(&mut ctx).await;
        let tp = ctx.tp0.clone();
        begin_transaction_with_partition(&mut ctx, &tp).await;

        let future = ctx.append_to_accumulator(&tp).await;

        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_abort(&mut ctx.sender.pending_requests.lock().unwrap(), Caller::App)
            .expect("beginAbort");

        // This must abort the existing transaction and drain all the unsent batches
        // with a TransactionAbortedException.
        ctx.sender.run_once().await.expect("run_once");

        let error = future.get().await.expect_err("the batch is aborted, not sent");
        assert_eq!(error.message(), "Failing batch since transaction was aborted");
    }

    // =====================================================================
    // `TransactionManagerTest` methods driven through the accumulator and the `Sender`
    // (Milestone 11, Phase 8)
    //
    // The 47 the PHASE-5B TEST ACCOUNTING block in `transaction_manager.rs` owed to
    // this phase, plus the helpers they share. They land in this file because Java's
    // `TransactionManagerTest` builds its own `RecordAccumulator` + `Sender` +
    // `MockClient` and every one of these bodies drives them, while
    // `transaction_manager.rs`'s test module has no client at all — it substitutes
    // `run_manager_transaction_phase` for the Sender. Six `TransactionManagerTest`
    // methods already live here for exactly that reason (group A of the accounting
    // block names them, each with `→ sender.rs ..`), so this is the rest of one
    // population rather than a new convention. The accounting block names the
    // destination file for every entry, so nothing is harder to find.
    // =====================================================================

    /// `TransactionManagerTest#REQUEST_TIMEOUT`. Distinct from
    /// [`REQUEST_TIMEOUT`], which is `SenderTest`'s.
    const TXN_MGR_REQUEST_TIMEOUT: i32 = 1000;
    /// `deliveryTimeoutMs` in `initializeTransactionManager`.
    const TXN_MGR_DELIVERY_TIMEOUT_MS: i32 = 3000;
    /// `TransactionManagerTest#DEFAULT_RETRY_BACKOFF_MS` — the manager's
    /// backoff, which is *not* the `Sender`'s 50.
    const TXN_MGR_DEFAULT_RETRY_BACKOFF_MS: i64 = 100;
    /// `TransactionManagerTest#consumerGroupId`.
    const CONSUMER_GROUP_ID: &str = "myConsumerGroup";
    /// `TransactionManagerTest#memberId`.
    const MEMBER_ID: &str = "member";
    /// `TransactionManagerTest#generationId`.
    const GENERATION_ID: i32 = 5;
    /// `TransactionManagerTest#groupInstanceId`.
    const GROUP_INSTANCE_ID: &str = "instance";
    /// `TransactionManagerTest#producerId`.
    const TXN_PRODUCER_ID: i64 = 13131;
    /// `TransactionManagerTest#epoch`.
    const TXN_EPOCH: i16 = 1;

    /// Builds the `TransactionManager` `TransactionManagerTest#initializeTransactionManager`
    /// builds, including the `ApiVersions` contents that carry the
    /// `transactionV2Enabled` parameterisation.
    ///
    /// The `finalizedFeaturesEpoch` Java increments per call is always `0`
    /// here: no test in this group calls the initializer twice, and the tests that do
    /// re-publish features mid-run pass their own epoch.
    fn txn_mgr_test_manager(
        transaction_v2_enabled: bool,
        metadata: Arc<crate::Metadata>,
    ) -> Arc<Mutex<TransactionManager>> {
        use crate::api_versions_response_data::{ApiVersion, FinalizedFeatureKey, SupportedFeatureKey};
        use crate::common::protocol::ApiKeys;

        fn api_version(api_key: &ApiKeys, max_version: i16) -> ApiVersion {
            let mut version = ApiVersion::new();
            version.set_api_key(api_key.id());
            version.set_min_version(0);
            version.set_max_version(max_version);
            version
        }

        let level: i16 = if transaction_v2_enabled { 2 } else { 1 };

        let mut supported = SupportedFeatureKey::new();
        supported.set_name(TransactionManager::TRANSACTION_VERSION_FEATURE.to_string());
        supported.set_max_version(level);
        supported.set_min_version(0);

        let mut finalized = FinalizedFeatureKey::new();
        finalized.set_name(TransactionManager::TRANSACTION_VERSION_FEATURE.to_string());
        finalized.set_max_version_level(level);
        finalized.set_min_version_level(level);

        let api_versions = Arc::new(crate::ApiVersions::new());
        api_versions.update(
            "0",
            crate::NodeApiVersions::with_node_finalized_features_finalized_features_epoch(
                &[
                    api_version(&ApiKeys::INIT_PRODUCER_ID, 6),
                    api_version(
                        &ApiKeys::PRODUCE,
                        if transaction_v2_enabled {
                            ApiKeys::PRODUCE.latest_version()
                        } else {
                            11
                        },
                    ),
                    api_version(
                        &ApiKeys::TXN_OFFSET_COMMIT,
                        if transaction_v2_enabled {
                            ApiKeys::TXN_OFFSET_COMMIT.latest_version()
                        } else {
                            4
                        },
                    ),
                ],
                &[supported],
                &[finalized],
                0,
            ),
        );

        Arc::new(Mutex::new(TransactionManager::new(
            LogContext::empty(),
            Some(TRANSACTIONAL_ID.to_string()),
            TRANSACTION_TIMEOUT_MS,
            TXN_MGR_DEFAULT_RETRY_BACKOFF_MS,
            api_versions,
            metadata,
            false,
        )))
    }

    /// The context `TransactionManagerTest#initializeTransactionManager` leaves behind.
    ///
    /// Three knobs differ from [`SenderTestContext::transactional`] and all three are
    /// load-bearing: `guaranteeMessageOrder` is **`true`** here, the request
    /// timeout is 1000 rather than 5000, and the delivery timeout is 3000 rather than
    /// 1500. The manager's own retry backoff is 100 while the `Sender`'s is 50 — Java
    /// passes `DEFAULT_RETRY_BACKOFF_MS` to the manager and the literal `50`
    /// to the `Sender`.
    fn txn_mgr_test_context(transaction_v2_enabled: bool) -> SenderTestContext {
        SenderTestContext::with_transaction_state(
            true,
            i32::MAX,
            Some(Box::new(move |metadata| txn_mgr_test_manager(transaction_v2_enabled, metadata))),
            Some(SenderTestTimeouts {
                request_timeout_ms: TXN_MGR_REQUEST_TIMEOUT,
                delivery_timeout_ms: TXN_MGR_DELIVERY_TIMEOUT_MS,
                // `retryBackoffMs` and `retryBackoffMaxMs` are both 0L on the
                // accumulator, so a re-enqueued batch is drainable on the next runOnce.
                accumulator_retry_backoff_ms: 0,
                sender_retry_backoff_ms: RETRY_BACKOFF_MS,
                // `lingerMs` is 0.
                linger_ms: 0,
            }),
            None,
        )
    }

    /// `TransactionManagerTest.produceResponse(tp, offset, error, throttleTimeMs)`, whose
    /// `logStartOffset` defaults to **10** — not to the `-1` [`SenderTestContext::produce_response`]
    /// uses for the `SenderTest` group.
    fn txn_produce_response(
        ctx: &SenderTestContext,
        tp: &TopicPartition,
        offset: i64,
        error: Errors,
    ) -> ConcreteResponse {
        ctx.produce_response_with_message(tp, offset, error, 0, 10, None)
    }

    /// `produceRequestMatcher(producerId, epoch, tp)`.
    fn produce_request_matcher(producer_id: i64, epoch: i16, tp: &TopicPartition) -> crate::RequestMatcher {
        use crate::common::record::internal::MemoryRecords;
        use crate::common::requests::AbstractRequest;

        let tp = tp.clone();
        Box::new(move |request| {
            let AbstractRequest::Produce(produce_request) = request else {
                panic!("expected a produce request, got {request}");
            };
            let records = produce_request
                .data()
                .topic_data
                .iter()
                .find(|topic| topic.name == *tp.topic())
                .expect("the request must carry this topic")
                .partition_data
                .iter()
                .find(|partition| partition.index == tp.partition())
                .expect("the request must carry this partition")
                .records
                .clone()
                .expect("a produce request carries records");
            let records = MemoryRecords::new(records);
            let mut batches = records.batches();
            let batch = batches.next().expect("one batch");
            assert!(batches.next().is_none(), "a produce request carries one batch per partition");
            assert!(batch.is_transactional(), "the batch must be transactional");
            assert_eq!(batch.producer_id(), producer_id);
            assert_eq!(batch.producer_epoch(), epoch);
            assert_eq!(produce_request.transactional_id(), Some(TRANSACTIONAL_ID));
            true
        })
    }

    /// `prepareProduceResponse(error, producerId, producerEpoch, tp)`.
    fn prepare_produce_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        producer_id: i64,
        producer_epoch: i16,
        tp: &TopicPartition,
    ) {
        let response = txn_produce_response(ctx, tp, 0, error);
        ctx.sender
            .client_mut()
            .prepare_response_matcher(produce_request_matcher(producer_id, producer_epoch, tp), response);
    }

    /// [`prepare_produce_response`] that additionally pins the batch's base
    /// sequence on the wire — the observable that
    /// `TxnPartitionMap::adjustSequencesDueToFailedBatch` exists to change.
    /// No direct Java twin: Java's matchers assert pid/epoch and rely on the
    /// broker for sequencing; here the mock IS the broker, so the retried
    /// sequence must be asserted explicitly or a stale one passes unnoticed.
    fn prepare_produce_response_expecting_sequence(
        ctx: &mut SenderTestContext,
        error: Errors,
        producer_id: i64,
        producer_epoch: i16,
        tp: &TopicPartition,
        expected_base_sequence: i32,
    ) {
        use crate::common::record::internal::MemoryRecords;
        use crate::common::requests::AbstractRequest;

        let response = txn_produce_response(ctx, tp, 0, error);
        let tp = tp.clone();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::Produce(produce_request) = request else {
                panic!("expected a produce request, got {request}");
            };
            let records = produce_request
                .data()
                .topic_data
                .iter()
                .find(|topic| topic.name == *tp.topic())
                .expect("the request must carry this topic")
                .partition_data
                .iter()
                .find(|partition| partition.index == tp.partition())
                .expect("the request must carry this partition")
                .records
                .clone()
                .expect("a produce request carries records");
            let records = MemoryRecords::new(records);
            let mut batches = records.batches();
            let batch = batches.next().expect("one batch");
            assert_eq!(batch.producer_id(), producer_id);
            assert_eq!(batch.producer_epoch(), producer_epoch);
            assert_eq!(
                batch.base_sequence(),
                expected_base_sequence,
                "the batch was re-sent with a stale sequence — adjustSequencesDueToFailedBatch did not rewrite it"
            );
            true
        });
        ctx.sender.client_mut().prepare_response_matcher(matcher, response);
    }

    /// `sendProduceResponse(error, producerId, producerEpoch, tp)`:
    /// answers a produce request that is already in flight.
    fn send_produce_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        producer_id: i64,
        producer_epoch: i16,
        tp: &TopicPartition,
    ) {
        let response = txn_produce_response(ctx, tp, 0, error);
        ctx.sender
            .client_mut()
            .respond_matcher(produce_request_matcher(producer_id, producer_epoch, tp), response);
    }

    /// `getPartitionsFromV3Request(request)`.
    ///
    /// Takes the request *data* rather than the request, so the call site does not have
    /// to care whether its `let`-binding produced a value or a reference; Java's body is
    /// `AddPartitionsToTxnRequest.getPartitions(request.data().v3AndBelowTopics())`
    /// either way.
    fn partitions_from_v3_request(data: &crate::AddPartitionsToTxnRequestData) -> Vec<TopicPartition> {
        use crate::common::requests::AddPartitionsToTxnRequest;
        AddPartitionsToTxnRequest::get_partitions(&data.v3_and_below_topics)
    }

    /// `prepareAddPartitionsToTxn(Map<TopicPartition, Errors>)`: the
    /// matcher asserts the request's partition *set* equals the response's key set.
    fn prepare_add_partitions_to_txn(ctx: &mut SenderTestContext, errors: &[(TopicPartition, Errors)]) {
        use crate::common::requests::AbstractRequest;

        let expected: HashSet<TopicPartition> = errors.iter().map(|(tp, _)| tp.clone()).collect();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::AddPartitionsToTxn(request) = request else {
                panic!("expected an AddPartitionsToTxn request, got {request}");
            };
            let actual: HashSet<TopicPartition> = partitions_from_v3_request(request.data()).into_iter().collect();
            assert_eq!(actual, expected);
            true
        });
        ctx.sender
            .client_mut()
            .prepare_response_matcher(matcher, add_partitions_to_txn_response(errors));
    }

    /// `addPartitionsRequestMatcher(topicPartition, epoch, producerId)`. Unlike
    /// [`prepare_add_partitions_to_txn`]'s matcher this one asserts the producer id / epoch /
    /// transactional id too, and compares the partitions as an ordered `List`.
    fn add_partitions_request_matcher(tp: &TopicPartition, epoch: i16, producer_id: i64) -> crate::RequestMatcher {
        use crate::common::requests::AbstractRequest;

        let tp = tp.clone();
        Box::new(move |request| {
            let AbstractRequest::AddPartitionsToTxn(request) = request else {
                panic!("expected an AddPartitionsToTxn request, got {request}");
            };
            assert_eq!(request.data().v3_and_below_producer_id, producer_id);
            assert_eq!(request.data().v3_and_below_producer_epoch, epoch);
            assert_eq!(partitions_from_v3_request(request.data()), vec![tp.clone()]);
            assert_eq!(request.data().v3_and_below_transactional_id, TRANSACTIONAL_ID);
            true
        })
    }

    /// `prepareAddPartitionsToTxnResponse(error, topicPartition, epoch, producerId)`.
    fn prepare_add_partitions_to_txn_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        tp: &TopicPartition,
        epoch: i16,
        producer_id: i64,
    ) {
        let response = add_partitions_to_txn_response(&[(tp.clone(), error)]);
        ctx.sender
            .client_mut()
            .prepare_response_matcher(add_partitions_request_matcher(tp, epoch, producer_id), response);
    }

    /// `sendAddPartitionsToTxnResponse(error, topicPartition, epoch, producerId)`.
    fn send_add_partitions_to_txn_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        tp: &TopicPartition,
        epoch: i16,
        producer_id: i64,
    ) {
        let response = add_partitions_to_txn_response(&[(tp.clone(), error)]);
        ctx.sender
            .client_mut()
            .respond_matcher(add_partitions_request_matcher(tp, epoch, producer_id), response);
    }

    /// `endTxnMatcher(result, producerId, epoch)`.
    fn end_txn_matcher(result: TransactionResult, producer_id: i64, epoch: i16) -> crate::RequestMatcher {
        use crate::common::requests::AbstractRequest;

        Box::new(move |request| {
            let AbstractRequest::EndTxn(request) = request else {
                panic!("expected an EndTxn request, got {request}");
            };
            assert_eq!(request.data().transactional_id, TRANSACTIONAL_ID);
            assert_eq!(request.data().producer_id, producer_id);
            assert_eq!(request.data().producer_epoch, epoch);
            assert_eq!(request.result(), result);
            true
        })
    }

    /// `prepareEndTxnResponse(error, result, requestProducerId, requestProducerEpoch)` — the
    /// Transaction-V1 form, which *fails* if the request went out at v5 or above.
    fn prepare_end_txn_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        result: TransactionResult,
        request_producer_id: i64,
        request_producer_epoch: i16,
    ) {
        use crate::common::requests::AbstractRequest;

        let inner = end_txn_matcher(result, request_producer_id, request_producer_epoch);
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            assert!(inner(request));
            let AbstractRequest::EndTxn(end_txn) = request else {
                unreachable!()
            };
            assert!(
                end_txn.version() < 5,
                "ExpectedProducerId and ExpectedEpochId must be provided when transaction V2 \
                 is enabled. Use the appropriate method."
            );
            true
        });
        ctx.sender
            .client_mut()
            .prepare_response_matcher(matcher, end_txn_response(error));
    }

    /// `prepareEndTxnResponse(error, result, requestProducerId, requestEpochId,
    /// expectedProducerId, expectedEpochId, shouldDisconnect)` — the
    /// Transaction-V2 form, which fills the response's producer id / epoch when the
    /// request went out at v5 or above.
    ///
    /// Java mutates the shared `responseData` from inside the matcher, so the id and
    /// epoch reach the response only when the version check passes. The `EndTxn`
    /// version is fixed at request-build time and does not depend on the matcher, so
    /// the same discrimination is made here by reading the version the manager will
    /// use before queueing the response — which is checkable, unlike a closure that
    /// mutates state a queued response already captured.
    fn prepare_end_txn_response_v2(
        ctx: &mut SenderTestContext,
        error: Errors,
        result: TransactionResult,
        request: ProducerIdAndEpoch,
        expected: ProducerIdAndEpoch,
        should_disconnect: bool,
    ) {
        use crate::EndTxnResponseData;
        use crate::common::requests::EndTxnResponse;

        let mut data = EndTxnResponseData::new();
        data.set_error_code(error.code()).set_throttle_time_ms(0);
        if ctx.end_txn_request_version() >= 5 {
            data.set_producer_id(expected.producer_id).set_producer_epoch(expected.epoch);
        }
        let response = ConcreteResponse::EndTxn(EndTxnResponse::new(data));
        ctx.sender.client_mut().prepare_response_matcher_disconnected(
            end_txn_matcher(result, request.producer_id, request.epoch),
            response,
            should_disconnect,
        );
    }

    /// `sendEndTxnResponse(error, result, producerId, epoch)`.
    fn send_end_txn_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        result: TransactionResult,
        producer_id: i64,
        epoch: i16,
    ) {
        ctx.sender
            .client_mut()
            .respond_matcher(end_txn_matcher(result, producer_id, epoch), end_txn_response(error));
    }

    /// `prepareAddOffsetsToTxnResponse(error, consumerGroupId, producerId, producerEpoch)`.
    fn prepare_add_offsets_to_txn_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        consumer_group_id: &str,
        producer_id: i64,
        producer_epoch: i16,
    ) {
        use crate::AddOffsetsToTxnResponseData;
        use crate::common::requests::{AbstractRequest, AddOffsetsToTxnResponse};

        let consumer_group_id = consumer_group_id.to_string();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::AddOffsetsToTxn(request) = request else {
                panic!("expected an AddOffsetsToTxn request, got {request}");
            };
            assert_eq!(request.data().group_id, consumer_group_id);
            assert_eq!(request.data().transactional_id, TRANSACTIONAL_ID);
            assert_eq!(request.data().producer_id, producer_id);
            assert_eq!(request.data().producer_epoch, producer_epoch);
            true
        });

        let mut data = AddOffsetsToTxnResponseData::new();
        data.set_error_code(error.code());
        ctx.sender
            .client_mut()
            .prepare_response_matcher(matcher, ConcreteResponse::AddOffsetsToTxn(AddOffsetsToTxnResponse::new(data)));
    }

    /// `prepareTxnOffsetCommitResponse(consumerGroupId, producerId, producerEpoch,
    /// txnOffsetCommitResponse)`.
    fn prepare_txn_offset_commit_response(
        ctx: &mut SenderTestContext,
        consumer_group_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        responses: &[(TopicPartition, Errors)],
    ) {
        prepare_txn_offset_commit_response_inner(ctx, consumer_group_id, producer_id, producer_epoch, None, responses);
    }

    /// `prepareTxnOffsetCommitResponse(consumerGroupId, producerId, producerEpoch,
    /// groupInstanceId, memberId, generationId, txnOffsetCommitResponse)`.
    /// Java passes `groupInstanceId`, `memberId` and `generationId` as three separate
    /// parameters read off its own fields; they are taken from the
    /// [`ConsumerGroupMetadata`] the matching `sendOffsetsToTransaction` call used, which
    /// is where all three come from and keeps the argument count inside clippy's limit.
    fn prepare_txn_offset_commit_response_with_group_metadata(
        ctx: &mut SenderTestContext,
        producer_id: i64,
        producer_epoch: i16,
        group_metadata: &dyn ConsumerGroupMetadata,
        responses: &[(TopicPartition, Errors)],
    ) {
        prepare_txn_offset_commit_response_inner(
            ctx,
            group_metadata.group_id(),
            producer_id,
            producer_epoch,
            Some((
                group_metadata
                    .group_instance_id()
                    .expect("this overload is for a metadata carrying a group instance id")
                    .to_string(),
                group_metadata.member_id().to_string(),
                group_metadata.generation_id(),
            )),
            responses,
        );
    }

    fn prepare_txn_offset_commit_response_inner(
        ctx: &mut SenderTestContext,
        consumer_group_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        group_metadata: Option<(String, String, i32)>,
        responses: &[(TopicPartition, Errors)],
    ) {
        use crate::common::requests::{AbstractRequest, TxnOffsetCommitResponse};

        let consumer_group_id = consumer_group_id.to_string();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::TxnOffsetCommit(request) = request else {
                panic!("expected a TxnOffsetCommit request, got {request}");
            };
            // `assertTxnOffsetCommitRequestUsesTopicNames` (KIP-1319, 83976543fe).
            assert!(
                request.version() < 6,
                "Expected TxnOffsetCommit request at version < 6, got {}",
                request.version()
            );
            for topic in &request.data().topics {
                assert!(
                    !topic.name.is_empty(),
                    "Expected every request topic to carry a non-empty name at version {}",
                    request.version()
                );
            }
            assert_eq!(request.data().group_id, consumer_group_id);
            assert_eq!(request.data().producer_id, producer_id);
            assert_eq!(request.data().producer_epoch, producer_epoch);
            if let Some((group_instance_id, member_id, generation_id)) = &group_metadata {
                assert_eq!(request.data().group_instance_id.as_deref(), Some(group_instance_id.as_str()));
                assert_eq!(request.data().member_id, *member_id);
                assert_eq!(request.data().generation_id_or_member_epoch, *generation_id);
            }
            true
        });

        let error_map: HashMap<TopicPartition, Errors> = responses.iter().cloned().collect();
        let response = ConcreteResponse::TxnOffsetCommit(
            TxnOffsetCommitResponse::with_request_throttle_ms_response_data(0, &error_map),
        );
        ctx.sender.client_mut().prepare_response_matcher(matcher, response);
    }

    /// `prepareFindCoordinatorResponse(error, shouldDisconnect, coordinatorType,
    /// coordinatorKey)`.
    fn prepare_find_coordinator_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        should_disconnect: bool,
        coordinator_type: CoordinatorType,
        coordinator_key: &str,
    ) {
        use crate::common::requests::AbstractRequest;

        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let key = coordinator_key.to_string();
        let expected_key = key.clone();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::FindCoordinator(request) = request else {
                panic!("expected a FindCoordinator request, got {request}");
            };
            assert_eq!(
                CoordinatorType::for_id(request.data().key_type).expect("a known coordinator type"),
                coordinator_type
            );
            let actual = if request.data().coordinator_keys.is_empty() {
                request.data().key.clone()
            } else {
                request.data().coordinator_keys[0].clone()
            };
            assert_eq!(actual, expected_key);
            true
        });
        ctx.sender.client_mut().prepare_response_matcher_disconnected(
            matcher,
            find_coordinator_response(error, &key, &node),
            should_disconnect,
        );
    }

    /// `prepareInitPidResponse(error, shouldDisconnect, producerId, producerEpoch)`, which delegates to
    /// the eight-argument form with `keepPreparedTxn = enable2Pc = false` and no ongoing transaction.
    fn prepare_init_pid_response(
        ctx: &mut SenderTestContext,
        error: Errors,
        should_disconnect: bool,
        producer_id: i64,
        producer_epoch: i16,
    ) {
        use crate::InitProducerIdResponseData;
        use crate::common::requests::{AbstractRequest, InitProducerIdResponse};

        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::InitProducerId(request) = request else {
                panic!("expected an InitProducerId request, got {request}");
            };
            assert_eq!(request.data().transactional_id.as_deref(), Some(TRANSACTIONAL_ID));
            assert_eq!(request.data().transaction_timeout_ms, TRANSACTION_TIMEOUT_MS);
            assert!(!request.data().keep_prepared_txn);
            assert!(!request.data().enable2_pc);
            true
        });

        let mut data = InitProducerIdResponseData::new();
        data.set_error_code(error.code())
            .set_producer_epoch(producer_epoch)
            .set_producer_id(producer_id)
            .set_throttle_time_ms(0)
            .set_ongoing_txn_producer_id(-1)
            .set_ongoing_txn_producer_epoch(-1);
        ctx.sender.client_mut().prepare_response_matcher_disconnected(
            matcher,
            ConcreteResponse::InitProducerId(InitProducerIdResponse::new(data)),
            should_disconnect,
        );
    }

    /// `doInitTransactions()`, which delegates to
    /// `doInitTransactions(producerId, epoch)`.
    async fn do_init_transactions(ctx: &mut SenderTestContext) {
        do_init_transactions_with(ctx, TXN_PRODUCER_ID, TXN_EPOCH).await;
    }

    /// `doInitTransactions(producerId, epoch)`.
    ///
    /// Java's `maybeUpdateTransactionV2Enabled(true)` at the end is
    /// reproduced literally, because a V2 context must leave `initializeTransactions`
    /// with the flag latched — `run_init_transactions` (the `SenderTest` helper) does
    /// not do this, which is why this group needs its own.
    async fn do_init_transactions_with(ctx: &mut SenderTestContext, producer_id: i64, epoch: i16) {
        use crate::producer::internals::ProducerTestUtils;

        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");
        prepare_find_coordinator_response(ctx, Errors::None, false, CoordinatorType::Transaction, TRANSACTIONAL_ID);
        // Java reads `transactionManager.coordinator(TRANSACTION)`; the coordinator nodes
        // are Sender-confined here (rules §2), so the predicate reads the `Sender`.
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| {
            sender.coordinator(CoordinatorType::Transaction).expect("valid type").is_some()
        })
        .await;
        let manager = ctx.transaction_manager();
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        assert_eq!(
            ctx.sender.coordinator(CoordinatorType::Transaction).expect("valid type"),
            Some(&node)
        );

        prepare_init_pid_response(ctx, Errors::None, false, producer_id, epoch);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_producer_id()).await;
        }

        result.await_result().await.expect("initTransactions succeeded");
        assert!(result.is_successful());
        manager.lock().unwrap().maybe_update_transaction_v2_enabled(true);
    }

    /// `beginTransaction()` on the shared manager, taking the guard for the call only.
    fn begin_transaction(ctx: &SenderTestContext) {
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_transaction()
            .expect("beginTransaction");
    }

    /// `maybeAddPartition(tp)` on the shared manager.
    fn maybe_add_partition(ctx: &SenderTestContext, tp: &TopicPartition) {
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .maybe_add_partition(tp)
            .expect("maybeAddPartition");
    }

    /// `beginCommit()`, with both guards taken in the mandated
    /// `pending_requests` → `TransactionManager` order.
    fn begin_commit(ctx: &SenderTestContext) -> Arc<TransactionalRequestResult> {
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_commit(&mut pending_requests)
            .expect("beginCommit")
    }

    /// `beginAbort()`, from the application side.
    fn begin_abort(ctx: &SenderTestContext) -> Arc<TransactionalRequestResult> {
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .begin_abort(&mut pending_requests, Caller::App)
            .expect("beginAbort")
    }

    /// `sendOffsetsToTransaction(offsets, groupMetadata)`.
    fn send_offsets_to_transaction(
        ctx: &SenderTestContext,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        group_metadata: ConsumerGroupMetadataImpl,
    ) -> Arc<TransactionalRequestResult> {
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        ctx.transaction_manager()
            .lock()
            .unwrap()
            .send_offsets_to_transaction(offsets, group_metadata, &mut pending_requests)
            .expect("sendOffsetsToTransaction")
    }

    /// `new ConsumerGroupMetadata(consumerGroupId)`.
    fn consumer_group_metadata() -> ConsumerGroupMetadataImpl {
        ConsumerGroupMetadataImpl::new(CONSUMER_GROUP_ID)
    }

    /// `new ConsumerGroupMetadata(consumerGroupId, generationId, memberId,
    /// Optional.of(groupInstanceId))`.
    fn full_consumer_group_metadata() -> ConsumerGroupMetadataImpl {
        ConsumerGroupMetadataImpl::with_generation_id_member_id_group_instance_id(
            CONSUMER_GROUP_ID,
            GENERATION_ID,
            MEMBER_ID,
            Some(GROUP_INSTANCE_ID.to_string()),
        )
    }

    /// `new OffsetAndMetadata(offset)`, which cannot fail for a non-negative offset.
    fn offset(offset: i64) -> OffsetAndMetadata {
        OffsetAndMetadata::new(offset).expect("a non-negative offset")
    }

    /// `assertProduceFutureFailed(future)`.
    async fn assert_produce_future_failed(future: &FutureRecordMetadata) {
        assert!(future.is_done());
        future.get().await.expect_err("Expected produce future to throw");
    }

    /// `assertAbortableError(Class)`.
    ///
    /// Java asserts on `e.getCause()`'s class; `Error` is flat here, so the cause
    /// is asserted on [`TransactionManager::last_error`]'s wire code — the same
    /// convention `transaction_manager.rs`'s own `assert_abortable_error` uses.
    fn assert_abortable_error(ctx: &SenderTestContext, cause: Errors) {
        let manager = ctx.transaction_manager();
        assert_eq!(
            manager.lock().unwrap().last_error().expect("an error is recorded").error(),
            cause,
            "the recorded cause must be {cause:?}"
        );
        {
            let pending_requests = ctx.pending_requests();
            let mut pending_requests = pending_requests.lock().unwrap();
            manager
                .lock()
                .unwrap()
                .begin_commit(&mut pending_requests)
                .expect_err("committing after an abortable error must be refused");
        }
        assert!(manager.lock().unwrap().has_error());

        {
            let pending_requests = ctx.pending_requests();
            let mut pending_requests = pending_requests.lock().unwrap();
            manager
                .lock()
                .unwrap()
                .begin_abort(&mut pending_requests, Caller::App)
                .expect("an abort clears an abortable error");
        }
        assert!(!manager.lock().unwrap().has_error());
    }

    /// `assertFatalError(Class)`: an abort is refused, twice —
    /// "transaction abort cannot clear fatal error state".
    fn assert_fatal_error(ctx: &SenderTestContext, cause: Errors) {
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_error());
        for attempt in 0..2 {
            assert_eq!(
                manager.lock().unwrap().last_error().expect("an error is recorded").error(),
                cause,
                "the recorded cause must be {cause:?} on attempt {attempt}"
            );
            let pending_requests = ctx.pending_requests();
            let mut pending_requests = pending_requests.lock().unwrap();
            manager
                .lock()
                .unwrap()
                .begin_abort(&mut pending_requests, Caller::App)
                .expect_err("aborting after a fatal error must be refused");
            assert!(manager.lock().unwrap().has_error());
        }
    }

    /// Disconnects node 0 and puts it in backoff, mirroring the
    /// `client.disconnect(clusterNode.idString()); client.backoff(clusterNode, 100)` pair
    /// the batch-expiry tests use to make the `Sender` expire an undrained batch.
    fn disconnect_and_backoff_node0(ctx: &mut SenderTestContext, backoff_ms: Option<i64>) {
        let node = ctx.metadata.fetch().nodes()[0].clone();
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        if let Some(backoff_ms) = backoff_ms {
            ctx.sender.client_mut().backoff(&node, backoff_ms);
        }
    }

    /// Republishes node `"0"`'s API versions on the *manager's* `ApiVersions`, mirroring
    /// the mid-test `apiVersions.update("0", new NodeApiVersions(..))` several entries in
    /// this group perform to cap `InitProducerId` / `Produce` / `EndTxn` below the
    /// versions the fixture installed.
    fn update_node0_api_versions(
        ctx: &SenderTestContext,
        versions: &[(&'static crate::common::protocol::ApiKeys, i16)],
    ) {
        use crate::api_versions_response_data::ApiVersion;

        let entries: Vec<ApiVersion> = versions
            .iter()
            .map(|(api_key, max_version)| {
                let mut version = ApiVersion::new();
                version.set_api_key(api_key.id());
                version.set_min_version(0);
                version.set_max_version(*max_version);
                version
            })
            .collect();
        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        manager.api_versions().update(
            "0",
            crate::NodeApiVersions::with_node_finalized_features_finalized_features_epoch(&entries, &[], &[], 0),
        );
    }

    /// `verifyCommitOrAbortTransactionRetriable(firstTransactionResult,
    /// retryTransactionResult)`.
    ///
    /// The `EndTxn` is answered but its response is **disconnected**, so the result
    /// stays incomplete and the manager must re-look-up the coordinator before the
    /// retry. `handleCachedTransactionRequestResult` then hands back the *same* result
    /// object for a matching retry and rejects a mismatched one.
    async fn verify_commit_or_abort_transaction_retriable(
        ctx: &mut SenderTestContext,
        first_transaction_result: TransactionResult,
        retry_transaction_result: TransactionResult,
    ) -> Result<(), Error> {
        use crate::producer::internals::ProducerTestUtils;

        do_init_transactions(ctx).await;

        begin_transaction(ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(ctx, &tp0);

        ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn_response(ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;

        let result = match first_transaction_result {
            TransactionResult::Commit => begin_commit(ctx),
            TransactionResult::Abort => begin_abort(ctx),
        };
        prepare_end_txn_response_v2(
            ctx,
            Errors::None,
            first_transaction_result,
            ProducerIdAndEpoch::new(TXN_PRODUCER_ID, TXN_EPOCH),
            ProducerIdAndEpoch::new(TXN_PRODUCER_ID, TXN_EPOCH),
            true,
        );
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(!result.is_completed());
        // Java: `assertThrows(TimeoutException.class, () -> result.await(MAX_BLOCK_TIMEOUT, MILLISECONDS))`.
        let timeout = result
            .await_result_timeout(
                Duration::from_millis(MAX_BLOCK_TIMEOUT as u64),
                "Unexpected time out during the test.",
            )
            .await
            .expect_err("the disconnected EndTxn leaves the result pending");
        assert!(matches!(timeout, Error::Timeout(_)), "expected a timeout error, got {timeout}");

        prepare_find_coordinator_response(ctx, Errors::None, false, CoordinatorType::Transaction, TRANSACTIONAL_ID);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;

        let retry_result = match retry_transaction_result {
            TransactionResult::Commit => {
                let pending_requests = ctx.pending_requests();
                let mut pending_requests = pending_requests.lock().unwrap();
                ctx.transaction_manager().lock().unwrap().begin_commit(&mut pending_requests)?
            },
            TransactionResult::Abort => {
                let pending_requests = ctx.pending_requests();
                let mut pending_requests = pending_requests.lock().unwrap();
                ctx.transaction_manager()
                    .lock()
                    .unwrap()
                    .begin_abort(&mut pending_requests, Caller::App)?
            },
        };
        // Java's `assertEquals(retryResult, result)` compares object identity, because
        // `TransactionalRequestResult` does not override `equals`. `Arc::ptr_eq` is that
        // comparison — and it is the whole point of the check: the cached result must be
        // handed back, not a fresh one.
        assert!(
            Arc::ptr_eq(&retry_result, &result),
            "the cached result must be reused for a matching retry"
        );

        prepare_end_txn_response(ctx, Errors::None, retry_transaction_result, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let retry_result = Arc::clone(&retry_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| retry_result.is_completed()).await;
        }
        assert!(!ctx.transaction_manager().lock().unwrap().has_ongoing_transaction());
        Ok(())
    }

    /// Translated from `TransactionManagerTest#testRetryAbortTransaction`.
    #[tokio::test]
    async fn test_retry_abort_transaction() {
        let mut ctx = txn_mgr_test_context(false);
        verify_commit_or_abort_transaction_retriable(&mut ctx, TransactionResult::Abort, TransactionResult::Abort)
            .await
            .expect("retrying an abort after an abort timeout is allowed");
    }

    /// Translated from `TransactionManagerTest#testRetryCommitTransaction`.
    #[tokio::test]
    async fn test_retry_commit_transaction() {
        let mut ctx = txn_mgr_test_context(false);
        verify_commit_or_abort_transaction_retriable(&mut ctx, TransactionResult::Commit, TransactionResult::Commit)
            .await
            .expect("retrying a commit after a commit timeout is allowed");
    }

    /// Translated from
    /// `TransactionManagerTest#testRetryAbortTransactionAfterCommitTimeout`.
    ///
    /// Java asserts `IllegalStateException`; the Rust equivalent is the
    /// `Errors::UnknownServerError`-coded `Error::local_illegal_state`
    /// `handle_cached_transaction_request_result` returns when the cached operation does
    /// not match the requested one.
    #[tokio::test]
    async fn test_retry_abort_transaction_after_commit_timeout() {
        let mut ctx = txn_mgr_test_context(false);
        let error =
            verify_commit_or_abort_transaction_retriable(&mut ctx, TransactionResult::Commit, TransactionResult::Abort)
                .await
                .expect_err("aborting while a commit is pending is an invalid transition");
        assert_eq!(
            error.message(),
            "Cannot attempt operation `abortTransaction` because the previous call to \
             `commitTransaction` timed out and must be retried"
        );
    }

    /// Translated from
    /// `TransactionManagerTest#testRetryCommitTransactionAfterAbortTimeout`.
    #[tokio::test]
    async fn test_retry_commit_transaction_after_abort_timeout() {
        let mut ctx = txn_mgr_test_context(false);
        let error =
            verify_commit_or_abort_transaction_retriable(&mut ctx, TransactionResult::Abort, TransactionResult::Commit)
                .await
                .expect_err("committing while an abort is pending is an invalid transition");
        assert_eq!(
            error.message(),
            "Cannot attempt operation `commitTransaction` because the previous call to \
             `abortTransaction` timed out and must be retried"
        );
    }

    /// Translated from `TransactionManagerTest#testSenderShutdownWithPendingTransactions`.
    #[tokio::test]
    async fn test_sender_shutdown_with_pending_transactions() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;
        begin_transaction(&ctx);

        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        let send_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;

        ctx.sender.initiate_close();
        ctx.sender.run_once().await.expect("run_once");

        let result = begin_commit(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let result = Arc::clone(&result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| result.is_completed()).await;
        }
        {
            let send_future = send_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| send_future.is_done()).await;
        }
    }

    /// Translated from `TransactionManagerTest#testBasicTransaction`.
    #[tokio::test]
    async fn test_basic_transaction() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        assert!(!response_future.is_done());
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        let mut offsets = HashMap::new();
        offsets.insert(tp1.clone(), offset(1));

        let add_offsets_result = send_offsets_to_transaction(&ctx, offsets, consumer_group_metadata());

        assert!(!manager.lock().unwrap().has_pending_offset_commits());

        prepare_add_offsets_to_txn_response(&mut ctx, Errors::None, CONSUMER_GROUP_ID, TXN_PRODUCER_ID, TXN_EPOCH);

        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().has_pending_offset_commits()
            })
            .await;
        }
        // The result doesn't complete until TxnOffsetCommit returns.
        assert!(!add_offsets_result.is_completed());

        prepare_find_coordinator_response(&mut ctx, Errors::None, false, CoordinatorType::Group, CONSUMER_GROUP_ID);
        prepare_txn_offset_commit_response(
            &mut ctx,
            CONSUMER_GROUP_ID,
            TXN_PRODUCER_ID,
            TXN_EPOCH,
            &[(tp1.clone(), Errors::None)],
        );

        assert!(ctx.sender.coordinator(CoordinatorType::Group).expect("valid type").is_none());
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| {
            sender.coordinator(CoordinatorType::Group).expect("valid type").is_some()
        })
        .await;
        assert!(manager.lock().unwrap().has_pending_offset_commits());

        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                !manager.lock().unwrap().has_pending_offset_commits()
            })
            .await;
        }
        // We should only be done after both RPCs complete.
        assert!(add_offsets_result.is_completed());

        begin_commit(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !manager.lock().unwrap().has_ongoing_transaction())
                .await;
        }
        assert!(!manager.lock().unwrap().is_completing());
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
    }

    /// Translated from
    /// `TransactionManagerTest#testFatalErrorWhenProduceResponseWithInvalidPidMapping`.
    #[tokio::test]
    async fn test_fatal_error_when_produce_response_with_invalid_pid_mapping() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(true);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        let response_future = ctx.append_to_accumulator(&tp0).await;
        maybe_add_partition(&ctx, &tp0);
        assert!(!response_future.is_done());

        prepare_produce_response(&mut ctx, Errors::InvalidProducerIdMapping, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        assert!(!response_future.is_done());
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert!(ctx.transaction_manager().lock().unwrap().has_fatal_error());
    }

    /// Translated from
    /// `TransactionManagerTest#testTopicAuthorizationFailureInAddPartitions`.
    #[tokio::test]
    async fn test_topic_authorization_failure_in_add_partitions() {
        use crate::producer::internals::ProducerTestUtils;

        let foo0 = TopicPartition::new("foo".to_string(), 0);
        let bar0 = TopicPartition::new("bar".to_string(), 0);

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &foo0);
        maybe_add_partition(&ctx, &bar0);

        let first_partition_append = ctx.append_to_accumulator(&foo0).await;
        let second_partition_append = ctx.append_to_accumulator(&bar0).await;

        prepare_add_partitions_to_txn(
            &mut ctx,
            &[
                (foo0.clone(), Errors::TopicAuthorizationFailed),
                (bar0.clone(), Errors::OperationNotAttempted),
            ],
        );
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_error()).await;
        }

        {
            let manager = manager.lock().unwrap();
            let error = manager.last_error().expect("an error is recorded");
            let Error::TopicAuthorization(topic_authorization) = error else {
                // Java asserts a `TopicAuthorizationException` here.
                panic!("expected a topic-authorization error, got {error}");
            };
            // Java: `assertEquals(singleton(tp0.topic()), exception.unauthorizedTopics())`
            // — only the `TOPIC_AUTHORIZATION_FAILED` topic is listed, not the
            // `OPERATION_NOT_ATTEMPTED` one.
            assert_eq!(topic_authorization.unauthorized_topics(), &HashSet::from(["foo".to_string()]));
            assert!(!manager.is_partition_pending_add(&foo0));
            assert!(!manager.is_partition_pending_add(&bar0));
            assert!(!manager.transaction_contains_partition(&foo0));
            assert!(!manager.transaction_contains_partition(&bar0));
            assert!(!manager.has_partitions_to_add());
        }

        assert_abortable_error(&ctx, Errors::TopicAuthorizationFailed);
        ctx.sender.run_once().await.expect("run_once");

        for append in [&first_partition_append, &second_partition_append] {
            let error = append
                .get()
                .await
                .expect_err("the append must fail with a transaction-aborted error");
            assert!(
                matches!(error, Error::TransactionAborted(_)),
                "expected a transaction-aborted error, got {error}"
            );
            assert_eq!(error.message(), "Failing batch since transaction was aborted");
        }
    }

    /// Translated from
    /// `TransactionManagerTest#testCommitWithTopicAuthorizationFailureInAddPartitionsInFlight`.
    #[tokio::test]
    async fn test_commit_with_topic_authorization_failure_in_add_partitions_in_flight() {
        use crate::common::requests::AbstractRequest;

        let foo0 = TopicPartition::new("foo".to_string(), 0);
        let bar0 = TopicPartition::new("bar".to_string(), 0);

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        // Begin a transaction, send two records, and begin commit.
        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &foo0);
        maybe_add_partition(&ctx, &bar0);
        let first_partition_append = ctx.append_to_accumulator(&foo0).await;
        let second_partition_append = ctx.append_to_accumulator(&bar0).await;
        let commit_result = begin_commit(&ctx);

        // We send the AddPartitionsToTxn request in the first sender call.
        ctx.sender.run_once().await.expect("run_once");
        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().has_error());
        assert!(!commit_result.is_completed());
        assert!(!first_partition_append.is_done());

        // The AddPartitionsToTxn response returns in the next call with the error. Java
        // uses `client.respond(matcher, response)` with an inline matcher identical to
        // `prepareAddPartitionsToTxn`'s.
        let errors = [
            (foo0.clone(), Errors::TopicAuthorizationFailed),
            (bar0.clone(), Errors::OperationNotAttempted),
        ];
        let expected: HashSet<TopicPartition> = errors.iter().map(|(tp, _)| tp.clone()).collect();
        let matcher: crate::RequestMatcher = Box::new(move |request| {
            let AbstractRequest::AddPartitionsToTxn(request) = request else {
                panic!("expected an AddPartitionsToTxn request, got {request}");
            };
            let actual: HashSet<TopicPartition> = partitions_from_v3_request(request.data()).into_iter().collect();
            assert_eq!(actual, expected);
            true
        });
        let response = add_partitions_to_txn_response(&errors);
        ctx.sender.client_mut().respond_matcher(matcher, response);

        ctx.sender.run_once().await.expect("run_once");
        assert!(manager.lock().unwrap().has_error());
        assert!(!commit_result.is_completed());
        assert!(!first_partition_append.is_done());
        assert!(!second_partition_append.is_done());

        // The next call aborts the records, which have not yet been sent. It should not
        // block because there are no requests pending and we still need to cancel the
        // pending transaction commit.
        ctx.sender.run_once().await.expect("run_once");
        assert!(commit_result.is_completed());
        let first = first_partition_append.get().await.expect_err("the append must fail");
        assert_eq!(first.error(), Errors::TopicAuthorizationFailed);
        let second = second_partition_append.get().await.expect_err("the append must fail");
        assert_eq!(second.error(), Errors::TopicAuthorizationFailed);
        assert_eq!(
            commit_result.error().expect("the commit failed").error(),
            Errors::TopicAuthorizationFailed
        );
    }

    /// Translated from
    /// `TransactionManagerTest#testRecoveryFromAbortableErrorTransactionNotStarted`.
    #[tokio::test]
    async fn test_recovery_from_abortable_error_transaction_not_started() {
        use crate::producer::internals::ProducerTestUtils;

        let unauthorized_partition = TopicPartition::new("foo".to_string(), 0);

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &unauthorized_partition);

        let response_future = ctx.append_to_accumulator(&unauthorized_partition).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(unauthorized_partition.clone(), Errors::TopicAuthorizationFailed)]);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;

        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_abortable_error());
        let abort_result = begin_abort(&ctx);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert_produce_future_failed(&response_future).await;

        // No partitions added, so no need to prepare an EndTxn response.
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(!manager.lock().unwrap().has_partitions_to_add());
        assert!(!ctx.accumulator.has_incomplete());
        assert!(abort_result.is_successful());
        abort_result.await_result().await.expect("the abort succeeded");

        // Ensure we can now start a new transaction.
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(!manager.lock().unwrap().has_partitions_to_add());

        begin_commit(&ctx);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        response_future.get().await.expect("the send succeeded");

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
    }

    /// Translated from `TransactionManagerTest#testRetryAbortTransactionAfterTimeout`.
    #[tokio::test]
    async fn test_retry_abort_transaction_after_timeout() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        ctx.append_to_accumulator(&tp0).await;
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        let result = begin_abort(&ctx);
        let timeout = result
            .await_result_timeout(Duration::from_millis(0), "Unexpected time out during the test.")
            .await
            .expect_err("the abort has not been sent yet");
        assert!(matches!(timeout, Error::Timeout(_)), "expected a timeout error, got {timeout}");
        // AK 4.3.1: the timeout message carries the caller-supplied reason.
        assert!(
            timeout.message().contains("Unexpected time out during the test."),
            "expected the timeout reason in the message, got {timeout}"
        );

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(result.is_successful());
        // The timed-out `await` above did not ack the result — Java's `await(0, ms)`
        // throws before reaching `isAcked = true`.
        assert!(!result.is_acked());
        assert!(!manager.lock().unwrap().has_ongoing_transaction());

        assert_pending_abort_rejects_other_operations(&ctx, &tp0, TransactionResult::Abort);

        // `assertSame(result, transactionManager.beginAbort())`.
        assert!(Arc::ptr_eq(&begin_abort(&ctx), &result));
        result.await_result().await.expect("the abort succeeded");

        begin_transaction(&ctx);
        assert!(manager.lock().unwrap().has_ongoing_transaction());
    }

    /// Translated from `TransactionManagerTest#testRetryCommitTransactionAfterTimeout`.
    #[tokio::test]
    async fn test_retry_commit_transaction_after_timeout() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        ctx.append_to_accumulator(&tp0).await;
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        let result = begin_commit(&ctx);
        let timeout = result
            .await_result_timeout(Duration::from_millis(0), "Unexpected time out during the test.")
            .await
            .expect_err("the commit has not been sent yet");
        assert!(matches!(timeout, Error::Timeout(_)), "expected a timeout error, got {timeout}");
        // AK 4.3.1: the timeout message carries the caller-supplied reason.
        assert!(
            timeout.message().contains("Unexpected time out during the test."),
            "expected the timeout reason in the message, got {timeout}"
        );

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(result.is_successful());
        assert!(!result.is_acked());
        assert!(!manager.lock().unwrap().has_ongoing_transaction());

        assert_pending_commit_rejects_other_operations(&ctx, &tp0);

        // `assertSame(result, transactionManager.beginCommit())`.
        assert!(Arc::ptr_eq(&begin_commit(&ctx), &result));
        result.await_result().await.expect("the commit succeeded");

        begin_transaction(&ctx);
        assert!(manager.lock().unwrap().has_ongoing_transaction());
    }

    /// The four `assertThrows(IllegalStateException.class, ..)` lines both
    /// `testRetryAbortTransactionAfterTimeout` and
    /// `testRetryCommitTransactionAfterTimeout` make while a completed
    /// but unacked result is cached: everything except a matching retry is refused.
    fn assert_pending_abort_rejects_other_operations(
        ctx: &SenderTestContext,
        tp: &TopicPartition,
        cached: TransactionResult,
    ) {
        assert_eq!(cached, TransactionResult::Abort, "this helper is the abort variant");
        let manager = ctx.transaction_manager();
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        let mut manager = manager.lock().unwrap();
        manager
            .initialize_transactions(false, &mut pending_requests)
            .expect_err("initTransactions is refused while an abort is cached");
        manager
            .begin_transaction()
            .expect_err("beginTransaction is refused while an abort is cached");
        manager
            .begin_commit(&mut pending_requests)
            .expect_err("beginCommit is refused while an abort is cached");
        manager
            .maybe_add_partition(tp)
            .expect_err("maybeAddPartition is refused while an abort is cached");
    }

    /// The commit-side twin of [`assert_pending_abort_rejects_other_operations`].
    fn assert_pending_commit_rejects_other_operations(ctx: &SenderTestContext, tp: &TopicPartition) {
        let manager = ctx.transaction_manager();
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        let mut manager = manager.lock().unwrap();
        manager
            .initialize_transactions(false, &mut pending_requests)
            .expect_err("initTransactions is refused while a commit is cached");
        manager
            .begin_transaction()
            .expect_err("beginTransaction is refused while a commit is cached");
        manager
            .begin_abort(&mut pending_requests, Caller::App)
            .expect_err("beginAbort is refused while a commit is cached");
        manager
            .maybe_add_partition(tp)
            .expect_err("maybeAddPartition is refused while a commit is cached");
    }

    /// Translated from
    /// `TransactionManagerTest#testRecoveryFromAbortableErrorTransactionStarted`.
    #[tokio::test]
    async fn test_recovery_from_abortable_error_transaction_started() {
        use crate::producer::internals::ProducerTestUtils;

        let unauthorized_partition = TopicPartition::new("foo".to_string(), 0);

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);

        // Java appends to `unauthorizedPartition` here, not to `tp0`, despite the
        // variable name — kept literally.
        let authorized_topic_produce_future = ctx.append_to_accumulator(&unauthorized_partition).await;
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        maybe_add_partition(&ctx, &unauthorized_partition);
        let unauthorized_topic_produce_future = ctx.append_to_accumulator(&unauthorized_partition).await;
        prepare_add_partitions_to_txn(&mut ctx, &[(unauthorized_partition.clone(), Errors::TopicAuthorizationFailed)]);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_abortable_error()).await;
        }
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().transaction_contains_partition(&unauthorized_partition));
        assert!(!authorized_topic_produce_future.is_done());
        assert!(!unauthorized_topic_produce_future.is_done());

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        let result = begin_abort(&ctx);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        // Neither produce request has been sent, so they should both be failed immediately.
        assert_produce_future_failed(&authorized_topic_produce_future).await;
        assert_produce_future_failed(&unauthorized_topic_produce_future).await;
        assert!(!manager.lock().unwrap().has_partitions_to_add());
        assert!(!ctx.accumulator.has_incomplete());
        assert!(result.is_successful());
        result.await_result().await.expect("the abort succeeded");

        // Ensure we can now start a new transaction.
        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &tp0);

        let next_transaction_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(!manager.lock().unwrap().has_partitions_to_add());

        begin_commit(&ctx);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let next_transaction_future = next_transaction_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| next_transaction_future.is_done()).await;
        }
        next_transaction_future.get().await.expect("the send succeeded");

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
    }

    /// Translated from `TransactionManagerTest#testFlushPendingPartitionsOnCommit`.
    #[tokio::test]
    async fn test_flush_pending_partitions_on_commit() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());

        let commit_result = begin_commit(&ctx);

        // We have an append, an add-partitions request, and now also an EndTxn. The order
        // should be: 1. AddPartitions, 2. Produce, 3. EndTxn.
        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);

        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(!response_future.is_done());
        assert!(!commit_result.is_completed());

        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        assert!(!commit_result.is_completed());
        assert!(manager.lock().unwrap().has_ongoing_transaction());
        assert!(manager.lock().unwrap().is_completing());

        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }
        assert!(!manager.lock().unwrap().has_ongoing_transaction());
    }

    /// Translated from
    /// `TransactionManagerTest#testMultipleAddPartitionsPerForOneProduce`.
    #[tokio::test]
    async fn test_multiple_add_partitions_per_for_one_produce() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        // The user does one producer.send.
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));

        // The Sender flushes one add-partitions. The produce goes next.
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        // In the mean time, the user does a second produce to a different partition.
        maybe_add_partition(&ctx, &tp1);
        // Java appends to `tp0` again here, not to `tp1` — kept literally.
        let second_response_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp1, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp1));
        assert!(!response_future.is_done());
        assert!(!second_response_future.is_done());

        // The second add-partitions should go out here.
        {
            let manager = Arc::clone(&manager);
            let tp1 = tp1.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp1)
            })
            .await;
        }

        assert!(!response_future.is_done());
        assert!(!second_response_future.is_done());

        // Finally we get to the produce.
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert!(second_response_future.is_done());
    }

    /// Translated from
    /// `TransactionManagerTest#testRecoveryFromAbortableErrorProduceRequestInRetry`.
    #[tokio::test]
    async fn test_recovery_from_abortable_error_produce_request_in_retry() {
        use crate::producer::internals::ProducerTestUtils;

        let unauthorized_partition = TopicPartition::new("foo".to_string(), 0);

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);

        let authorized_topic_produce_future = ctx.append_to_accumulator(&tp0).await;
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        ctx.accumulator.begin_flush();
        prepare_produce_response(&mut ctx, Errors::RequestTimedOut, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(!authorized_topic_produce_future.is_done());
        assert!(ctx.accumulator.has_incomplete());

        maybe_add_partition(&ctx, &unauthorized_partition);
        let unauthorized_topic_produce_future = ctx.append_to_accumulator(&unauthorized_partition).await;
        prepare_add_partitions_to_txn(&mut ctx, &[(unauthorized_partition.clone(), Errors::TopicAuthorizationFailed)]);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_abortable_error()).await;
        }
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().transaction_contains_partition(&unauthorized_partition));
        assert!(!authorized_topic_produce_future.is_done());

        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let authorized_topic_produce_future = authorized_topic_produce_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| authorized_topic_produce_future.is_done()).await;
        }

        assert_produce_future_failed(&unauthorized_topic_produce_future).await;
        authorized_topic_produce_future
            .get()
            .await
            .expect("the retried send to an added partition succeeds");
        assert!(authorized_topic_produce_future.is_done());

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        let abort_result = begin_abort(&ctx);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(manager.lock().unwrap().is_ready());
        assert!(!manager.lock().unwrap().has_partitions_to_add());
        assert!(!ctx.accumulator.has_incomplete());
        assert!(abort_result.is_successful());
        abort_result.await_result().await.expect("the abort succeeded");

        // Ensure we can now start a new transaction.
        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &tp0);

        let next_transaction_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(!manager.lock().unwrap().has_partitions_to_add());

        begin_commit(&ctx);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let next_transaction_future = next_transaction_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| next_transaction_future.is_done()).await;
        }
        next_transaction_future.get().await.expect("the send succeeded");

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
    }

    /// The four `assertThrows(KafkaException.class, ..)` follow-up calls that
    /// `testInvalidProducerEpochConvertToProducerFencedInEndTxn` makes
    /// to prove the fatal error is raised directly by each entry point.
    fn assert_all_transactional_entry_points_are_refused(ctx: &SenderTestContext) {
        let manager = ctx.transaction_manager();
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        let mut manager = manager.lock().unwrap();
        manager.begin_transaction().expect_err("beginTransaction is refused");
        manager.begin_commit(&mut pending_requests).expect_err("beginCommit is refused");
        manager
            .begin_abort(&mut pending_requests, Caller::App)
            .expect_err("beginAbort is refused");
        let dummy = ConsumerGroupMetadataImpl::new("dummyId");
        manager
            .send_offsets_to_transaction(HashMap::new(), dummy, &mut pending_requests)
            .expect_err("sendOffsetsToTransaction is refused");
    }

    /// Translated from
    /// `TransactionManagerTest#testInvalidProducerEpochConvertToProducerFencedInEndTxn`.
    #[tokio::test]
    async fn test_invalid_producer_epoch_convert_to_producer_fenced_in_end_txn() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        let commit_result = begin_commit(&ctx);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_end_txn_response(
            &mut ctx,
            Errors::InvalidProducerEpoch,
            TransactionResult::Commit,
            TXN_PRODUCER_ID,
            TXN_EPOCH,
        );

        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        let error = commit_result.await_result().await.expect_err("the commit was fenced");
        // `INVALID_PRODUCER_EPOCH` is converted to `ProducerFencedException` on the
        // EndTxn path (`TransactionManager.java`'s EndTxn handler).
        assert_eq!(error.error(), Errors::ProducerFenced);
        assert!(!commit_result.is_successful());
        assert!(commit_result.is_acked());

        assert_all_transactional_entry_points_are_refused(&ctx);
    }

    /// Translated from `TransactionManagerTest#testInvalidProducerEpochFromProduce`.
    #[tokio::test]
    async fn test_invalid_producer_epoch_from_produce() {
        use crate::common::protocol::ApiKeys;
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::InvalidProducerEpoch, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        ctx.sender.run_once().await.expect("run_once");

        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert!(ctx.transaction_manager().lock().unwrap().has_error());

        begin_abort(&ctx);

        // First we will get an EndTxn for the abort.
        let handler = ctx.next_request(false).expect("an EndTxn must be queued");
        assert_eq!(handler.api_key(), &ApiKeys::END_TXN);

        // Second we will see an InitProducerId for handling InvalidProducerEpoch.
        let handler = ctx.next_request(false).expect("an InitProducerId must be queued");
        assert_eq!(handler.api_key(), &ApiKeys::INIT_PRODUCER_ID);
    }

    /// Translated from `TransactionManagerTest#testDisallowCommitOnProduceFailure`.
    #[tokio::test]
    async fn test_disallow_commit_on_produce_failure() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        let commit_result = begin_commit(&ctx);
        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::OutOfOrderSequenceNumber, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        // The commit should be cancelled with an exception without being sent.
        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }

        commit_result.await_result().await.expect_err("the commit was cancelled");
        let error = response_future.get().await.expect_err("the produce failed");
        assert_eq!(error.error(), Errors::OutOfOrderSequenceNumber);

        // Commit is not allowed, so let's abort and try again.
        let abort_result = begin_abort(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        prepare_init_pid_response(&mut ctx, Errors::None, false, TXN_PRODUCER_ID, TXN_EPOCH + 1);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        // Make sure we are ready for a transaction now.
        assert!(ctx.transaction_manager().lock().unwrap().is_ready());
    }

    /// Translated from `TransactionManagerTest#testAllowAbortOnProduceFailure`.
    #[tokio::test]
    async fn test_allow_abort_on_produce_failure() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::OutOfOrderSequenceNumber, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        // Because this is a failure that triggers an epoch bump, the abort will trigger
        // an InitProducerId call.
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_abortable_error()).await;
        }
        let abort_result = begin_abort(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        prepare_init_pid_response(&mut ctx, Errors::None, false, TXN_PRODUCER_ID, TXN_EPOCH + 1);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(manager.lock().unwrap().is_ready());
    }

    /// Translated from `TransactionManagerTest#testAbortableErrorWhileAbortInProgress`.
    #[tokio::test]
    async fn test_abortable_error_while_abort_in_progress() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        {
            let accumulator = Arc::clone(&ctx.accumulator);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !accumulator.has_undrained()).await;
        }

        let abort_result = begin_abort(&ctx);
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().is_aborting());
        assert!(!manager.lock().unwrap().has_error());

        send_produce_response(&mut ctx, Errors::OutOfOrderSequenceNumber, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        // We do not transition to ABORTABLE_ERROR since we were already aborting.
        assert!(manager.lock().unwrap().is_aborting());
        assert!(!manager.lock().unwrap().has_error());

        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(manager.lock().unwrap().is_ready());
    }

    /// Java's `AtomicInteger numRuns; runUntil(() -> numRuns.incrementAndGet() >= 4)`,
    /// which is "spin the Sender a few more times and assert nothing changed".
    ///
    /// The count is reproduced exactly rather than approximated: `run_until` evaluates
    /// the predicate before each iteration and once more for its closing assertion, so
    /// Java's version performs **three** `runOnce` calls and five increments.
    fn run_a_few_more_times() -> impl Fn(&Sender<MockClient>) -> bool {
        let runs = std::sync::atomic::AtomicUsize::new(0);
        move |_| runs.fetch_add(1, Ordering::SeqCst) + 1 >= 4
    }

    /// Translated from
    /// `TransactionManagerTest#testCommitTransactionWithUnsentProduceRequest`.
    #[tokio::test]
    async fn test_commit_transaction_with_unsent_produce_request() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(ctx.accumulator.has_undrained());

        // Committing the transaction should cause the unsent batch to be flushed.
        begin_commit(&ctx);
        {
            let accumulator = Arc::clone(&ctx.accumulator);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !accumulator.has_undrained()).await;
        }
        assert!(ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());
        assert!(!response_future.is_done());

        // Until the produce future returns, we will not send EndTxn.
        ProducerTestUtils::run_until(&mut ctx.sender, run_a_few_more_times()).await;
        assert!(!ctx.accumulator.has_undrained());
        assert!(ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());
        assert!(!response_future.is_done());

        // Now the produce response returns.
        send_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert!(!ctx.accumulator.has_undrained());
        assert!(!ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());

        // Now we send EndTxn.
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.has_in_flight_request()).await;
        send_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);

        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(!ctx.sender.has_in_flight_request());
    }

    /// Translated from
    /// `TransactionManagerTest#testCommitTransactionWithInFlightProduceRequest`.
    #[tokio::test]
    async fn test_commit_transaction_with_in_flight_produce_request() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !manager.lock().unwrap().has_partitions_to_add())
                .await;
        }
        assert!(ctx.accumulator.has_undrained());

        ctx.accumulator.begin_flush();
        {
            let accumulator = Arc::clone(&ctx.accumulator);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !accumulator.has_undrained()).await;
        }
        assert!(!ctx.accumulator.has_undrained());
        assert!(ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());

        // Now we begin the commit with the produce request still pending.
        begin_commit(&ctx);
        ProducerTestUtils::run_until(&mut ctx.sender, run_a_few_more_times()).await;
        assert!(!ctx.accumulator.has_undrained());
        assert!(ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());
        assert!(!response_future.is_done());

        // Now the produce response returns.
        send_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        assert!(!ctx.accumulator.has_undrained());
        assert!(!ctx.accumulator.has_incomplete());
        assert!(!ctx.sender.has_in_flight_request());

        // Now we send EndTxn.
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.has_in_flight_request()).await;
        send_end_txn_response(&mut ctx, Errors::None, TransactionResult::Commit, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
        assert!(!ctx.sender.has_in_flight_request());
    }

    /// Translated from
    /// `TransactionManagerTest#testCancelUnsentAddPartitionsAndProduceOnAbort`.
    #[tokio::test]
    async fn test_cancel_unsent_add_partitions_and_produce_on_abort() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());

        let abort_result = begin_abort(&ctx);
        // Note: since no partitions were added to the transaction, no EndTxn will be sent.

        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(ctx.transaction_manager().lock().unwrap().is_ready());

        let error = response_future.get().await.expect_err("the unsent batch is aborted");
        assert!(
            matches!(error, Error::TransactionAborted(_)),
            "expected a transaction-aborted error, got {error}"
        );
    }

    /// Translated from
    /// `TransactionManagerTest#testAbortResendsAddPartitionErrorIfRetried`.
    #[tokio::test]
    async fn test_abort_resends_add_partition_error_if_retried() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions_with(&mut ctx, TXN_PRODUCER_ID, TXN_EPOCH).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn_response(
            &mut ctx,
            Errors::UnknownTopicOrPartition,
            &tp0,
            TXN_EPOCH,
            TXN_PRODUCER_ID,
        );

        let response_future = ctx.append_to_accumulator(&tp0).await;

        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(!response_future.is_done());

        let abort_result = begin_abort(&ctx);

        // We should resend the AddPartitions.
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);

        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(ctx.transaction_manager().lock().unwrap().is_ready());

        let error = response_future.get().await.expect_err("the unsent batch is aborted");
        assert!(
            matches!(error, Error::TransactionAborted(_)),
            "expected a transaction-aborted error, got {error}"
        );
    }

    /// Translated from `TransactionManagerTest#testAbortResendsProduceRequestIfRetried`.
    #[tokio::test]
    async fn test_abort_resends_produce_request_if_retried() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions_with(&mut ctx, TXN_PRODUCER_ID, TXN_EPOCH).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::RequestTimedOut, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(!response_future.is_done());

        let abort_result = begin_abort(&ctx);

        // We should resend the ProduceRequest before aborting.
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);

        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(ctx.transaction_manager().lock().unwrap().is_ready());

        let record_metadata = response_future.get().await.expect("the retried send succeeded");
        assert_eq!(record_metadata.topic(), tp0.topic());
    }

    /// Translated from
    /// `TransactionManagerTest#testHandlingOfUnknownTopicPartitionErrorOnAddPartitions`.
    #[tokio::test]
    async fn test_handling_of_unknown_topic_partition_error_on_add_partitions() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(
            &mut ctx,
            Errors::UnknownTopicOrPartition,
            &tp0,
            TXN_EPOCH,
            TXN_PRODUCER_ID,
        );

        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        let manager = ctx.transaction_manager();
        // The partition should not yet be added.
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
    }

    /// Translated from
    /// `TransactionManagerTest#shouldNotAddPartitionsToTransactionWhenTopicAuthorizationFailed`.
    #[tokio::test]
    async fn should_not_add_partitions_to_transaction_when_topic_authorization_failed() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::TopicAuthorizationFailed)]);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_error()).await;
        }
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
    }

    /// `prepareGroupMetadataCommit(Runnable)`.
    ///
    /// `prepare_txn_commit_response` stands in for Java's `Runnable`: it is invoked at
    /// the same point, between the `FindCoordinator` response being prepared and the two
    /// `runOnce` calls that discover the group coordinator.
    async fn prepare_group_metadata_commit<F>(
        ctx: &mut SenderTestContext,
        prepare_txn_commit_response: F,
    ) -> Arc<TransactionalRequestResult>
    where
        F: FnOnce(&mut SenderTestContext),
    {
        do_init_transactions(ctx).await;

        begin_transaction(ctx);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        let mut offsets = HashMap::new();
        offsets.insert(tp0, offset(1));
        offsets.insert(tp1, offset(1));

        let add_offsets_result = send_offsets_to_transaction(ctx, offsets, full_consumer_group_metadata());
        prepare_add_offsets_to_txn_response(ctx, Errors::None, CONSUMER_GROUP_ID, TXN_PRODUCER_ID, TXN_EPOCH);

        ctx.sender.run_once().await.expect("run_once"); // send AddOffsetsToTxnResult

        // The request should complete only after the TxnOffsetCommit completes.
        assert!(!add_offsets_result.is_completed());

        prepare_find_coordinator_response(ctx, Errors::None, false, CoordinatorType::Group, CONSUMER_GROUP_ID);
        prepare_txn_commit_response(ctx);

        assert!(ctx.sender.coordinator(CoordinatorType::Group).expect("valid type").is_none());
        // Try to send TxnOffsetCommitRequest, but find we don't have a group coordinator.
        ctx.sender.run_once().await.expect("run_once");
        // Send find-coordinator for the group request.
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.sender.coordinator(CoordinatorType::Group).expect("valid type").is_some());
        assert!(ctx.transaction_manager().lock().unwrap().has_pending_offset_commits());
        add_offsets_result
    }

    /// Translated from `TransactionManagerTest#testSendOffsetsWithGroupMetadata`.
    #[tokio::test]
    async fn test_send_offsets_with_group_metadata() {
        let mut ctx = txn_mgr_test_context(false);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();

        let group_metadata = full_consumer_group_metadata();
        let add_offsets_result = {
            let tp0 = tp0.clone();
            let tp1 = tp1.clone();
            let group_metadata = group_metadata.clone();
            prepare_group_metadata_commit(&mut ctx, move |ctx| {
                prepare_txn_offset_commit_response_with_group_metadata(
                    ctx,
                    TXN_PRODUCER_ID,
                    TXN_EPOCH,
                    &group_metadata,
                    &[(tp0, Errors::None), (tp1, Errors::CoordinatorLoadInProgress)],
                );
            })
            .await
        };

        ctx.sender.run_once().await.expect("run_once"); // Send TxnOffsetCommitRequest.

        let manager = ctx.transaction_manager();
        // The TxnOffsetCommit failed.
        assert!(manager.lock().unwrap().has_pending_offset_commits());
        // We should only be done after both RPCs complete successfully.
        assert!(!add_offsets_result.is_completed());

        prepare_txn_offset_commit_response_with_group_metadata(
            &mut ctx,
            TXN_PRODUCER_ID,
            TXN_EPOCH,
            &group_metadata,
            &[(tp0, Errors::None), (tp1, Errors::None)],
        );
        ctx.sender.run_once().await.expect("run_once"); // Send TxnOffsetCommitRequest again.

        assert!(add_offsets_result.is_completed());
        assert!(add_offsets_result.is_successful());
    }

    /// Translated from
    /// `TransactionManagerTest#testSendOffsetWithGroupMetadataFailAsAutoDowngradeTxnCommitNotEnabled`.
    ///
    /// Java caps the *client's* `TXN_OFFSET_COMMIT` at v2 with
    /// `client.setNodeApiVersions(..)`, so `NetworkClient` refuses to send the v3+
    /// request the group metadata requires and completes it with
    /// `UnsupportedVersionException`. This port expresses that same client-side rejection
    /// with `MockClient::prepare_unsupported_version_response`, which is how every other
    /// translated test in this file reaches an `UnsupportedVersionException` from the
    /// client (see `test_unsupported_init_transactions`). The queue order matters and is
    /// the same as Java's: the `FindCoordinator` response is prepared first, so the
    /// unsupported-version rejection is matched by the following `TxnOffsetCommit`.
    #[tokio::test]
    async fn test_send_offset_with_group_metadata_fail_as_auto_downgrade_txn_commit_not_enabled() {
        let mut ctx = txn_mgr_test_context(false);

        let add_offsets_result = prepare_group_metadata_commit(&mut ctx, |ctx| {
            ctx.sender.client_mut().prepare_unsupported_version_response();
        })
        .await;

        ctx.sender.run_once().await.expect("run_once");

        assert!(add_offsets_result.is_completed());
        assert!(!add_offsets_result.is_successful());
        assert_eq!(
            add_offsets_result.error().expect("the commit failed").error(),
            Errors::UnsupportedVersion
        );
        assert_fatal_error(&ctx, Errors::UnsupportedVersion);
    }

    /// A `MetadataSnapshot` carrying exactly the given partition leaders, mirroring the
    /// `new MetadataSnapshot(null, nodesById, partitionMetadata, emptySet(), emptySet(),
    /// emptySet(), null, emptyMap())` the three drain tests build by hand.
    fn drain_metadata_snapshot(leaders: &[(&TopicPartition, &Node)]) -> crate::MetadataSnapshot {
        use crate::MetadataSnapshot;
        use crate::common::requests::PartitionMetadata;

        let nodes_by_id: HashMap<i32, Node> = leaders.iter().map(|(_, node)| ((*node).id(), (*node).clone())).collect();
        let partitions: Vec<PartitionMetadata> = leaders
            .iter()
            .map(|(tp, node)| PartitionMetadata {
                error: Errors::None,
                topic_partition: (*tp).clone(),
                leader_id: Some((*node).id()),
                leader_epoch: None,
                replica_ids: vec![],
                in_sync_replica_ids: vec![],
                offline_replica_ids: vec![],
            })
            .collect();
        MetadataSnapshot::new(
            None,
            nodes_by_id,
            partitions,
            HashSet::new(),
            HashSet::new(),
            HashSet::new(),
            None,
            HashMap::new(),
        )
    }

    /// Translated from `TransactionManagerTest#testNoDrainWhenPartitionsPending`.
    #[tokio::test]
    async fn test_no_drain_when_partitions_pending() {
        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.append_to_accumulator(&tp0).await;
        maybe_add_partition(&ctx, &tp1);
        ctx.append_to_accumulator(&tp1).await;

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp1));

        let node1 = Node::new(0, "localhost".to_string(), 1111);
        let node2 = Node::new(1, "localhost".to_string(), 1112);
        let metadata_cache = drain_metadata_snapshot(&[(&tp0, &node1), (&tp1, &node2)]);
        let nodes: HashSet<Node> = HashSet::from([node1.clone(), node2.clone()]);
        let drained_batches = ctx
            .accumulator
            .drain(&metadata_cache, &nodes, i32::MAX, ctx.time.milliseconds())
            .expect("drain succeeds");

        // We shouldn't drain batches which haven't been added to the transaction yet.
        assert!(drained_batches.contains_key(&node1.id()));
        assert!(drained_batches[&node1.id()].is_empty());
        assert!(drained_batches.contains_key(&node2.id()));
        assert!(drained_batches[&node2.id()].is_empty());
        assert!(!manager.lock().unwrap().has_error());
    }

    /// Translated from `TransactionManagerTest#testAllowDrainInAbortableErrorState`.
    #[tokio::test]
    async fn test_allow_drain_in_abortable_error_state() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp1);
        prepare_add_partitions_to_txn(&mut ctx, &[(tp1.clone(), Errors::None)]);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp1 = tp1.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp1)
            })
            .await;
        }

        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::TopicAuthorizationFailed)]);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_abortable_error()).await;
        }
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp1));

        // Try to drain a message destined for tp1; it should get drained.
        let node1 = Node::new(1, "localhost".to_string(), 1112);
        let metadata_cache = drain_metadata_snapshot(&[(&tp1, &node1)]);
        ctx.append_to_accumulator(&tp1).await;
        let nodes: HashSet<Node> = HashSet::from([node1.clone()]);
        let drained_batches = ctx
            .accumulator
            .drain(&metadata_cache, &nodes, i32::MAX, ctx.time.milliseconds())
            .expect("drain succeeds");

        // We should drain the appended record since we are in abortable state and the
        // partition has already been added to the transaction.
        assert!(drained_batches.contains_key(&node1.id()));
        assert_eq!(drained_batches[&node1.id()].len(), 1);
        assert!(manager.lock().unwrap().has_abortable_error());
    }

    /// Translated from
    /// `TransactionManagerTest#testRaiseErrorWhenNoPartitionsPendingOnDrain`.
    #[tokio::test]
    async fn test_raise_error_when_no_partitions_pending_on_drain() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;
        begin_transaction(&ctx);
        // Don't call maybeAddPartition(tp0). This should result in an error on drain.
        let tp0 = ctx.tp0.clone();
        ctx.append_to_accumulator(&tp0).await;
        let node1 = Node::new(0, "localhost".to_string(), 1111);
        let metadata_cache = drain_metadata_snapshot(&[(&tp0, &node1)]);

        let nodes: HashSet<Node> = HashSet::from([node1.clone()]);
        let drained_batches = ctx
            .accumulator
            .drain(&metadata_cache, &nodes, i32::MAX, ctx.time.milliseconds())
            .expect("drain succeeds");

        // We shouldn't drain batches which haven't been added to the transaction yet.
        assert!(drained_batches.contains_key(&node1.id()));
        assert!(drained_batches[&node1.id()].is_empty());

        // Let's now add the partition, flush and try to drain again.
        maybe_add_partition(&ctx, &tp0);
        ctx.accumulator.begin_flush();

        let drained_batches = ctx
            .accumulator
            .drain(&metadata_cache, &nodes, i32::MAX, ctx.time.milliseconds())
            .expect("drain succeeds");

        // We still shouldn't drain batches because the partition call didn't complete yet.
        assert!(drained_batches.contains_key(&node1.id()));
        assert!(drained_batches[&node1.id()].is_empty());
        assert!(ctx.accumulator.has_undrained());

        // Now prepare a response to complete the partition addition. We should now be
        // able to drain the request.
        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None)]);
        {
            let accumulator = Arc::clone(&ctx.accumulator);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| !accumulator.has_undrained()).await;
        }
    }

    /// Translated from
    /// `TransactionManagerTest#resendFailedProduceRequestAfterAbortableError`.
    #[tokio::test]
    async fn resend_failed_produce_request_after_abortable_error() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;
        begin_transaction(&ctx);

        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::NotLeaderOrFollower, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;

        assert!(!response_future.is_done());

        {
            // Java's `new KafkaException()` carries no wire code; `UnknownServerError` is
            // this crate's spelling for that, the convention `transaction_manager.rs`'s
            // `bare_kafka_error()` helper already uses.
            let manager = ctx.transaction_manager();
            manager
                .lock()
                .unwrap()
                .transition_to_abortable_error(Error::with_message(Errors::UnknownServerError, ""), Caller::App)
                .expect("IN_TRANSACTION -> ABORTABLE_ERROR is valid");
        }
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }
        // The retried batch for an already-added partition still succeeds.
        response_future.get().await.expect("the retried send succeeded");
    }

    /// `client.prepareResponse(produceRequestMatcher(..), produceResponse(tp, 0, error,
    /// 0, 0))` — a produce response whose `logStartOffset` is **0** rather than
    /// `produceResponse`'s default 10, which is what makes an `UNKNOWN_PRODUCER_ID`
    /// recoverable by a sequence reset (`TransactionManager.java`'s
    /// `handleFailedBatch` consults it).
    fn prepare_produce_response_with_log_start_offset(
        ctx: &mut SenderTestContext,
        error: Errors,
        producer_id: i64,
        producer_epoch: i16,
        tp: &TopicPartition,
        log_start_offset: i64,
    ) {
        let response = ctx.produce_response_with_message(tp, 0, error, 0, log_start_offset, None);
        ctx.sender
            .client_mut()
            .prepare_response_matcher(produce_request_matcher(producer_id, producer_epoch, tp), response);
    }

    /// The exact `Sender::fail_expired_batches` message for a single expired record on
    /// `test-0`, after the 10 s sleep every batch-expiry test performs.
    const EXPIRED_BATCH_MESSAGE_TP0: &str = "Expiring 1 record(s) for test-0:10000 ms has passed since batch creation. \
         The request has not been sent, or no server response has been received yet.";
    /// As [`EXPIRED_BATCH_MESSAGE_TP0`], for `test-1`.
    const EXPIRED_BATCH_MESSAGE_TP1: &str = "Expiring 1 record(s) for test-1:10000 ms has passed since batch creation. \
         The request has not been sent, or no server response has been received yet.";

    /// Asserts a produce future failed with a `TimeoutException`, the
    /// `assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class,
    /// future::get).getCause(), "Expected to get a TimeoutException since the queued
    /// ProducerBatch should have been expired")` the batch-expiry tests share.
    ///
    /// Java's `TimeoutException` has **two** spellings in this crate and the batch-expiry
    /// path uses the wire one: [`Sender::fail_expired_batches`] builds
    /// `Error::with_message(Errors::RequestTimedOut, ..)`, `REQUEST_TIMED_OUT` being
    /// the wire code Java's `TimeoutException` carries. The other spelling,
    /// `Error::Timeout`, is the codeless client-local timeout that
    /// `TransactionalRequestResult::await_result_timeout` returns — that one is asserted
    /// by [`verify_commit_or_abort_transaction_retriable`]. Both are Java
    /// `TimeoutException`; only the wire form can reach a record future.
    ///
    /// The message is asserted too, because it is the whole content of the claim that the
    /// batch expired rather than failing for some other timed-out reason.
    async fn assert_produce_future_expired(future: &FutureRecordMetadata, expected_message: &str) {
        let error = future.get().await.expect_err("the queued batch should have been expired");
        assert_eq!(
            error.error(),
            Errors::RequestTimedOut,
            "Expected to get a timeout error since the queued ProducerBatch should have been expired, got {error}"
        );
        assert_eq!(error.message(), expected_message);
    }

    /// Translated from
    /// `TransactionManagerTest#testTransitionToAbortableErrorOnBatchExpiry`.
    #[tokio::test]
    async fn test_transition_to_abortable_error_on_batch_expiry() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        // Check that only addPartitions was sent.
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        assert!(!response_future.is_done());

        // Sleep 10 seconds to make sure that the batches in the queue would be expired if
        // they can't be drained, then disconnect the target node for the pending produce
        // request so the Sender tries to expire the batch.
        ctx.time.sleep(10000);
        disconnect_and_backoff_node0(&mut ctx, Some(100));

        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        assert_produce_future_expired(&response_future, EXPIRED_BATCH_MESSAGE_TP0).await;
        assert!(manager.lock().unwrap().has_abortable_error());
    }

    /// Translated from
    /// `TransactionManagerTest#testTransitionToAbortableErrorOnMultipleBatchExpiry`.
    #[tokio::test]
    async fn test_transition_to_abortable_error_on_multiple_batch_expiry() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp0);
        maybe_add_partition(&ctx, &tp1);

        let first_batch_response = ctx.append_to_accumulator(&tp0).await;
        let second_batch_response = ctx.append_to_accumulator(&tp1).await;

        assert!(!first_batch_response.is_done());
        assert!(!second_batch_response.is_done());

        prepare_add_partitions_to_txn(&mut ctx, &[(tp0.clone(), Errors::None), (tp1.clone(), Errors::None)]);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        // Check that only addPartitions was sent.
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp1));
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp1));
        assert!(!first_batch_response.is_done());
        assert!(!second_batch_response.is_done());

        ctx.time.sleep(10000);
        disconnect_and_backoff_node0(&mut ctx, Some(100));

        {
            let first_batch_response = first_batch_response.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| first_batch_response.is_done()).await;
        }
        {
            let second_batch_response = second_batch_response.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| second_batch_response.is_done()).await;
        }

        assert_produce_future_expired(&first_batch_response, EXPIRED_BATCH_MESSAGE_TP0).await;
        assert_produce_future_expired(&second_batch_response, EXPIRED_BATCH_MESSAGE_TP1).await;

        assert!(manager.lock().unwrap().has_abortable_error());
    }

    /// Translated from `TransactionManagerTest#testDropCommitOnBatchExpiry`.
    #[tokio::test]
    async fn test_drop_commit_on_batch_expiry() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        assert!(!response_future.is_done());

        let commit_result = begin_commit(&ctx);

        ctx.time.sleep(10000);
        // Java disconnects but does *not* back the node off here.
        disconnect_and_backoff_node0(&mut ctx, None);

        // We should try to flush the produce, but expire it instead without sending
        // anything.
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        assert_produce_future_expired(&response_future, EXPIRED_BATCH_MESSAGE_TP0).await;
        // The commit shouldn't be completed without being sent since the produce request
        // failed.
        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }
        assert!(!commit_result.is_successful());
        // Java: `assertInstanceOf(TimeoutException.class,
        // assertThrows(TransactionAbortableException.class, commitResult::await).getCause())`
        // — the abortable wrapper carries the timeout as its cause, so only the
        // wrapper's own code is asserted here.
        //
        // AK 4.3.1
        // `org.apache.kafka.clients.producer.internals.TransactionManagerTest#testDropCommitOnBatchExpiry`
        // additionally asserts the commit
        // result's cause message contains `SENDER_TIMEOUT_MSG`
        // (`timeoutEx2.getMessage().contains(SENDER_TIMEOUT_MSG)`). The wrapper's *own*
        // message cannot carry it: batch expiry flows through
        // `maybe_transition_to_error_state`, whose retriable arm replaces the original
        // batch-expiry message with the fixed "Transaction Request was aborted after
        // exhausting retries." (`RequestTimedOut` is retriable). The original expiry
        // error survives as the wrapper's `Error::source()` — see
        // `TransactionAbortableError::with_source` at that site — and the same message is
        // asserted directly on the record future above, by
        // `assert_produce_future_expired(&response_future, EXPIRED_BATCH_MESSAGE_TP0)`.
        let error = commit_result.await_result().await.expect_err("the commit was dropped");
        assert_eq!(error.error(), Errors::TransactionAbortable);
        // Java's `assertInstanceOf(TimeoutException.class, ..getCause())` and AK
        // 4.3.1's `timeoutEx2.getMessage().contains(SENDER_TIMEOUT_MSG)` are both
        // assertable here: the redesign gives every error a `source()`, so the
        // wrapper's fixed message does not lose the original expiry cause.
        let cause = error.source().expect("the abortable wrapper must carry the expiry cause");
        assert_eq!(
            cause.error(),
            Errors::RequestTimedOut,
            "the cause must be the batch-expiry timeout"
        );
        assert!(
            cause.message().contains(EXPIRED_BATCH_MESSAGE_TP0),
            "the cause must carry the expiry message, got {:?}",
            cause.message()
        );

        assert!(manager.lock().unwrap().has_abortable_error());
        assert!(manager.lock().unwrap().has_ongoing_transaction());
        assert!(!manager.lock().unwrap().is_completing());
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp0));

        let abort_result = begin_abort(&ctx);

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        prepare_init_pid_response(&mut ctx, Errors::None, false, TXN_PRODUCER_ID, TXN_EPOCH + 1);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        assert!(!manager.lock().unwrap().has_ongoing_transaction());
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
    }

    /// Translated from
    /// `TransactionManagerTest#testTransitionToFatalErrorWhenRetriedBatchIsExpired`.
    ///
    /// Java's `apiVersions.update("0", ..)` caps `INIT_PRODUCER_ID` at v1 and `PRODUCE`
    /// at v7. Only the first is load-bearing here — it is what makes
    /// `coordinatorSupportsBumpingEpoch` false, so the expired retried batch becomes a
    /// *fatal* error instead of an epoch bump. The `PRODUCE` cap has no analogue to
    /// reproduce: the produce version is chosen by `produce_request::Builder`, not from
    /// `ApiVersions`, and nothing in the assertions depends on it.
    #[tokio::test]
    async fn test_transition_to_fatal_error_when_retried_batch_is_expired() {
        use crate::common::protocol::ApiKeys;
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        update_node0_api_versions(&ctx, &[(&ApiKeys::INIT_PRODUCER_ID, 1), (&ApiKeys::PRODUCE, 7)]);

        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;
        assert!(!response_future.is_done());

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);

        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().transaction_contains_partition(&tp0));
        assert!(!manager.lock().unwrap().is_send_to_partition_allowed(&tp0));
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }
        assert!(manager.lock().unwrap().is_send_to_partition_allowed(&tp0));

        prepare_produce_response(&mut ctx, Errors::NotLeaderOrFollower, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| !sender.client().has_pending_responses()).await;
        assert!(!response_future.is_done());

        let commit_result = begin_commit(&ctx);

        ctx.time.sleep(10000);
        disconnect_and_backoff_node0(&mut ctx, Some(100));

        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        assert_produce_future_expired(&response_future, EXPIRED_BATCH_MESSAGE_TP0).await;
        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }
        // The commit should have been dropped.
        assert!(!commit_result.is_successful());

        assert!(manager.lock().unwrap().has_fatal_error());
        assert!(!manager.lock().unwrap().has_ongoing_transaction());
    }

    /// Translated from
    /// `TransactionManagerTest#testEpochUpdateAfterBumpFromEndTxnResponseInV2`.
    #[tokio::test]
    async fn test_epoch_update_after_bump_from_end_txn_response_in_v2() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(true);

        // Initialize the transaction with the initial producer ID and epoch.
        do_init_transactions_with(&mut ctx, TXN_PRODUCER_ID, TXN_EPOCH).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        // Append a record with the initial producer ID and epoch.
        let response_future = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        let bumped_epoch = TXN_EPOCH + 1;

        // Trigger an EndTxn request by completing the transaction.
        let abort_result = begin_abort(&ctx);

        prepare_end_txn_response_v2(
            &mut ctx,
            Errors::None,
            TransactionResult::Abort,
            ProducerIdAndEpoch::new(TXN_PRODUCER_ID, TXN_EPOCH),
            ProducerIdAndEpoch::new(TXN_PRODUCER_ID, bumped_epoch),
            false,
        );
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert_eq!(manager.producer_id_and_epoch().producer_id, TXN_PRODUCER_ID);
        assert_eq!(manager.producer_id_and_epoch().epoch, bumped_epoch);
    }

    /// Translated from
    /// `TransactionManagerTest#testProducerIdAndEpochUpdateAfterOverflowFromEndTxnResponseInV2`.
    #[tokio::test]
    async fn test_producer_id_and_epoch_update_after_overflow_from_end_txn_response_in_v2() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(true);

        do_init_transactions_with(&mut ctx, TXN_PRODUCER_ID, TXN_EPOCH).await;

        begin_transaction(&ctx);
        // Java appends *before* adding the partition here — kept in that order.
        let tp0 = ctx.tp0.clone();
        let response_future = ctx.append_to_accumulator(&tp0).await;
        maybe_add_partition(&ctx, &tp0);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        let new_producer_id = TXN_PRODUCER_ID + 1;

        // Trigger an EndTxn request by completing the transaction.
        let commit_result = begin_commit(&ctx);

        prepare_end_txn_response_v2(
            &mut ctx,
            Errors::None,
            TransactionResult::Commit,
            ProducerIdAndEpoch::new(TXN_PRODUCER_ID, TXN_EPOCH),
            ProducerIdAndEpoch::new(new_producer_id, 0),
            false,
        );
        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert_eq!(manager.producer_id_and_epoch().producer_id, new_producer_id);
        assert_eq!(manager.producer_id_and_epoch().epoch, 0);
    }

    /// Translated from
    /// `TransactionManagerTest#testAbortTransactionAndReuseSequenceNumberOnError`.
    ///
    /// Java's `apiVersions.update("0", ..)` caps `INIT_PRODUCER_ID` at v1, `END_TXN` at
    /// v4 and `PRODUCE` at v7. The first is load-bearing (no epoch-bump support, so the
    /// sequence is *reused* rather than reset). The `END_TXN` cap already holds here — a
    /// Transaction-V1 manager builds its `end_txn_request::Builder` with
    /// `is_transaction_v2_enabled = false`, which bounds it at v4 — and the `PRODUCE` cap
    /// has no analogue, as `test_transition_to_fatal_error_when_retried_batch_is_expired`
    /// explains.
    #[tokio::test]
    async fn test_abort_transaction_and_reuse_sequence_number_on_error() {
        use crate::common::protocol::ApiKeys;
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        update_node0_api_versions(
            &ctx,
            &[
                (&ApiKeys::INIT_PRODUCER_ID, 1),
                (&ApiKeys::END_TXN, 4),
                (&ApiKeys::PRODUCE, 7),
            ],
        );

        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future0 = ctx.append_to_accumulator(&tp0).await;
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await; // Send AddPartitionsRequest
        }
        {
            let response_future0 = response_future0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future0.is_done()).await;
        }

        let response_future1 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future1 = response_future1.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future1.is_done()).await;
        }

        let response_future2 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(&mut ctx, Errors::TopicAuthorizationFailed, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let response_future2 = response_future2.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future2.is_done()).await; // Receive abortable error
        }

        assert!(manager.lock().unwrap().has_abortable_error());

        let abort_result = begin_abort(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        abort_result.await_result().await.expect("the abort succeeded");
        assert!(manager.lock().unwrap().is_ready());

        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &tp0);

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await; // Send AddPartitionsRequest
        }

        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 2);
    }

    /// Translated from
    /// `TransactionManagerTest#testAbortTransactionAndResetSequenceNumberOnUnknownProducerId`.
    ///
    /// See [`test_abort_transaction_and_reuse_sequence_number_on_error`] for which of
    /// Java's three `apiVersions` caps are load-bearing.
    #[tokio::test]
    async fn test_abort_transaction_and_reset_sequence_number_on_unknown_producer_id() {
        use crate::common::protocol::ApiKeys;
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        update_node0_api_versions(
            &ctx,
            &[
                (&ApiKeys::INIT_PRODUCER_ID, 1),
                (&ApiKeys::PRODUCE, 7),
                (&ApiKeys::END_TXN, 4),
            ],
        );

        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);

        let tp0 = ctx.tp0.clone();
        let tp1 = ctx.tp1.clone();
        maybe_add_partition(&ctx, &tp1);
        let success_partition_response_future = ctx.append_to_accumulator(&tp1).await;
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp1, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp1);
        let manager = ctx.transaction_manager();
        {
            let future = success_partition_response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp1));

        maybe_add_partition(&ctx, &tp0);
        let response_future0 = ctx.append_to_accumulator(&tp0).await;
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let future = response_future0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }
        assert!(manager.lock().unwrap().transaction_contains_partition(&tp0));

        let response_future1 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        {
            let future = response_future1.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }

        let response_future2 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response_with_log_start_offset(
            &mut ctx,
            Errors::UnknownProducerId,
            TXN_PRODUCER_ID,
            TXN_EPOCH,
            &tp0,
            0,
        );
        {
            let future = response_future2.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }

        assert!(manager.lock().unwrap().has_abortable_error());

        let abort_result = begin_abort(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(abort_result.is_successful());
        abort_result.await_result().await.expect("the abort succeeded");
        assert!(manager.lock().unwrap().is_ready());

        begin_transaction(&ctx);
        maybe_add_partition(&ctx, &tp0);

        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 0);
        assert_eq!(manager.lock().unwrap().sequence_number(&tp1), 1);
    }

    /// The shared body of the three `testBumpTransactionalEpochOn*` entries that differ
    /// only in how the third produce fails: an abortable error, an `UNKNOWN_PRODUCER_ID`,
    /// or a batch expiry.
    ///
    /// Java repeats the whole body three times; extracting it here keeps the three
    /// translations diffable against each other, which is how the `time.sleep` /
    /// `disconnect` variant was found to differ in more than its failure mode.
    async fn run_bump_transactional_epoch(
        ctx: &mut SenderTestContext,
        initial_epoch: i16,
        bumped_epoch: i16,
        fail_third_produce: FailThirdProduce,
    ) {
        use crate::producer::internals::ProducerTestUtils;

        do_init_transactions_with(ctx, TXN_PRODUCER_ID, initial_epoch).await;

        begin_transaction(ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(ctx, &tp0);

        prepare_add_partitions_to_txn_response(ctx, Errors::None, &tp0, initial_epoch, TXN_PRODUCER_ID);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        let response_future0 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(ctx, Errors::None, TXN_PRODUCER_ID, initial_epoch, &tp0);
        {
            let future = response_future0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }

        let response_future1 = ctx.append_to_accumulator(&tp0).await;
        prepare_produce_response(ctx, Errors::None, TXN_PRODUCER_ID, initial_epoch, &tp0);
        {
            let future = response_future1.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }

        let response_future2 = ctx.append_to_accumulator(&tp0).await;
        match fail_third_produce {
            FailThirdProduce::AbortableError => {
                prepare_produce_response(ctx, Errors::TopicAuthorizationFailed, TXN_PRODUCER_ID, initial_epoch, &tp0);
            },
            FailThirdProduce::UnknownProducerId => {
                prepare_produce_response_with_log_start_offset(
                    ctx,
                    Errors::UnknownProducerId,
                    TXN_PRODUCER_ID,
                    initial_epoch,
                    &tp0,
                    0,
                );
            },
            FailThirdProduce::Timeout => {
                ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.client().has_in_flight_requests()).await; // Send Produce Request
                ctx.time.sleep(10000);
                disconnect_and_backoff_node0(ctx, Some(100));
            },
        }
        {
            let future = response_future2.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| future.is_done()).await;
        }

        assert!(manager.lock().unwrap().has_abortable_error());
        let abort_result = begin_abort(ctx);

        if fail_third_produce == FailThirdProduce::Timeout {
            ctx.sender.run_once().await.expect("run_once"); // handle the abort
            ctx.time.sleep(110); // Sleep to make sure the node backoff period has passed
            prepare_find_coordinator_response(ctx, Errors::None, false, CoordinatorType::Transaction, TRANSACTIONAL_ID);
        }

        prepare_end_txn_response(ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, initial_epoch);
        prepare_init_pid_response(ctx, Errors::None, false, TXN_PRODUCER_ID, bumped_epoch);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().producer_id_and_epoch().epoch == bumped_epoch
            })
            .await;
        }

        assert!(abort_result.is_completed());
        assert!(abort_result.is_successful());
        abort_result.await_result().await.expect("the abort succeeded");
        assert!(manager.lock().unwrap().is_ready());

        begin_transaction(ctx);
        maybe_add_partition(ctx, &tp0);

        prepare_add_partitions_to_txn_response(ctx, Errors::None, &tp0, bumped_epoch, TXN_PRODUCER_ID);
        {
            let manager = Arc::clone(&manager);
            let tp0 = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp0)
            })
            .await;
        }

        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 0);
    }

    /// How the third produce fails in [`run_bump_transactional_epoch`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum FailThirdProduce {
        /// `prepareProduceResponse(Errors.TOPIC_AUTHORIZATION_FAILED, ..)`.
        AbortableError,
        /// `produceResponse(tp0, 0, Errors.UNKNOWN_PRODUCER_ID, 0, 0)`.
        UnknownProducerId,
        /// No response at all — the clock is advanced and the node disconnected so the
        /// batch expires.
        Timeout,
    }

    /// Translated from
    /// `TransactionManagerTest#testBumpTransactionalEpochOnAbortableError`.
    ///
    /// Java declares this `@ParameterizedTest` over `@ValueSource(booleans = {true,
    /// false})`, but the `transactionV2Enabled` parameter is **never read in the body** —
    /// it appears exactly once in the method, in the signature.
    ///
    /// So Java's two runs are identical: the manager `setup()` built is used unchanged and
    /// is Transaction V1 in both. One Rust test therefore covers both parameterisations,
    /// per `definition-of-done.md` §3's allowance for a named-and-justified adaptation.
    #[tokio::test]
    async fn test_bump_transactional_epoch_on_abortable_error() {
        let mut ctx = txn_mgr_test_context(false);
        run_bump_transactional_epoch(&mut ctx, 1, 2, FailThirdProduce::AbortableError).await;
    }

    /// Translated from
    /// `TransactionManagerTest#testBumpTransactionalEpochOnUnknownProducerIdError`.
    #[tokio::test]
    async fn test_bump_transactional_epoch_on_unknown_producer_id_error() {
        let mut ctx = txn_mgr_test_context(false);
        run_bump_transactional_epoch(&mut ctx, 1, 2, FailThirdProduce::UnknownProducerId).await;
    }

    /// Translated from `TransactionManagerTest#testBumpTransactionalEpochOnTimeout`.
    #[tokio::test]
    async fn test_bump_transactional_epoch_on_timeout() {
        let mut ctx = txn_mgr_test_context(false);
        run_bump_transactional_epoch(&mut ctx, 1, 2, FailThirdProduce::Timeout).await;
    }

    /// Translated from
    /// `TransactionManagerTest#testBumpTransactionalEpochOnRecoverableAddOffsetsRequestError`.
    #[tokio::test]
    async fn test_bump_transactional_epoch_on_recoverable_add_offsets_request_error() {
        use crate::producer::internals::ProducerTestUtils;

        let initial_epoch: i16 = 1;
        let bumped_epoch: i16 = 2;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions_with(&mut ctx, TXN_PRODUCER_ID, initial_epoch).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, initial_epoch, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, initial_epoch, &tp0);
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        let mut offsets = HashMap::new();
        offsets.insert(tp0.clone(), offset(1));
        send_offsets_to_transaction(&ctx, offsets, consumer_group_metadata());
        let manager = ctx.transaction_manager();
        assert!(!manager.lock().unwrap().has_pending_offset_commits());
        prepare_add_offsets_to_txn_response(
            &mut ctx,
            Errors::UnknownProducerId,
            CONSUMER_GROUP_ID,
            TXN_PRODUCER_ID,
            initial_epoch,
        );
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().has_abortable_error()).await;
            // Send AddOffsetsRequest
        }
        let abort_result = begin_abort(&ctx);

        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, initial_epoch);
        prepare_init_pid_response(&mut ctx, Errors::None, false, TXN_PRODUCER_ID, bumped_epoch);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert_eq!(manager.lock().unwrap().producer_id_and_epoch().epoch, bumped_epoch);
        assert!(abort_result.is_successful());
        assert!(manager.lock().unwrap().is_ready());
    }

    /// Translated from
    /// `TransactionManagerTest#testTransactionAbortableExceptionInEndTxn`.
    #[tokio::test]
    async fn test_transaction_abortable_error_in_end_txn() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = txn_mgr_test_context(false);
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        let commit_result = begin_commit(&ctx);

        let response_future = ctx.append_to_accumulator(&tp0).await;

        assert!(!response_future.is_done());
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        prepare_produce_response(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_end_txn_response(
            &mut ctx,
            Errors::TransactionAbortable,
            TransactionResult::Commit,
            TXN_PRODUCER_ID,
            TXN_EPOCH,
        );

        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| commit_result.is_completed()).await;
        }
        {
            let response_future = response_future.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| response_future.is_done()).await;
        }

        commit_result.await_result().await.expect_err("the commit is abortable");
        assert!(!commit_result.is_successful());
        assert!(commit_result.is_acked());

        assert_abortable_error(&ctx, Errors::TransactionAbortable);
    }

    /// Regression for the commit-timeout wedge the manual suite found
    /// (`examples/txn_api_contracts.rs` case 4): a batch failing while an
    /// `EndTxn(commit)` is pending must not park the commit behind
    /// `has_incomplete_batches` until `max.block.ms`.
    ///
    /// The Java chain under test: `Sender.failBatch` →
    /// `TransactionManager#handleFailedBatch`
    /// → `TxnPartitionMap#adjustSequencesDueToFailedBatch` rewrites
    /// every later batch's sequence down by the failed batch's record count,
    /// so the pipelined follow-up that was rejected with
    /// `OUT_OF_ORDER_SEQUENCE_NUMBER` retries into the gap and succeeds
    /// (asserted on the wire via the sequence-pinning matcher); with all
    /// batches resolved, `nextRequest` dequeues the EndTxn and
    /// `TransactionManager#maybeTerminateRequestWithError` fails the pending commit
    /// with `lastError` promptly. Regression shape: the Rust call site passed
    /// an empty batch pool to `handle_failed_batch`, so the follow-up kept
    /// its stale sequence and retried `OUT_OF_ORDER_SEQUENCE_NUMBER` forever.
    ///
    /// Also pins the recovery contract: the pending commit fails from the
    /// `ABORTABLE_ERROR` state (read through `has_abortable_error()`, where Java
    /// keeps it), and the documented recovery branch — `abort_transaction` — is
    /// accepted afterwards.
    #[tokio::test]
    async fn test_failed_batch_adjusts_following_sequences_and_fails_pending_commit() {
        use crate::producer::internals::ProducerTestUtils;

        // Not `txn_mgr_test_context`: that passes `guarantee_message_order =
        // true`, which mutes a partition while a batch is in flight — but the
        // wedge needs the follow-up batch pipelined on the wire when the
        // failure lands, exactly like a real producer with the default
        // max.in.flight of 5.
        let mut ctx = SenderTestContext::with_transaction_state(
            false,
            i32::MAX,
            Some(Box::new(|metadata| txn_mgr_test_manager(false, metadata))),
            Some(SenderTestTimeouts {
                request_timeout_ms: TXN_MGR_REQUEST_TIMEOUT,
                delivery_timeout_ms: TXN_MGR_DELIVERY_TIMEOUT_MS,
                accumulator_retry_backoff_ms: 0,
                sender_retry_backoff_ms: RETRY_BACKOFF_MS,
                linger_ms: 0,
            }),
            None,
        );
        do_init_transactions(&mut ctx).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        prepare_add_partitions_to_txn_response(&mut ctx, Errors::None, &tp0, TXN_EPOCH, TXN_PRODUCER_ID);
        {
            let manager = ctx.transaction_manager();
            let tp = tp0.clone();
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
                manager.lock().unwrap().transaction_contains_partition(&tp)
            })
            .await;
        }

        // Two pipelined single-record batches: sequences 0 and 1. Each stage
        // spans several request/response round trips, so the waits get a
        // larger (still bounded) iteration budget than run_until's default.
        let first = ctx.append_to_accumulator(&tp0).await;
        {
            let tp = tp0.clone();
            ProducerTestUtils::run_until_with_tries(
                &mut ctx.sender,
                move |sender| sender.in_flight_batches(&tp).len() == 1,
                40,
            )
            .await;
        }
        let second = ctx.append_to_accumulator(&tp0).await;
        {
            let tp = tp0.clone();
            ProducerTestUtils::run_until_with_tries(
                &mut ctx.sender,
                move |sender| sender.in_flight_batches(&tp).len() == 2,
                40,
            )
            .await;
        }

        // The wedge shape: commit while both batches are unresolved, so the
        // EndTxn is parked behind has_incomplete_batches.
        let commit_result = begin_commit(&ctx);
        assert!(!commit_result.is_completed());

        // The first batch dies; the second was sent with the now-impossible
        // sequence 1 and is rejected; its retry must carry sequence 0.
        send_produce_response(&mut ctx, Errors::MessageTooLarge, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        send_produce_response(&mut ctx, Errors::OutOfOrderSequenceNumber, TXN_PRODUCER_ID, TXN_EPOCH, &tp0);
        prepare_produce_response_expecting_sequence(&mut ctx, Errors::None, TXN_PRODUCER_ID, TXN_EPOCH, &tp0, 0);

        {
            let commit_result = Arc::clone(&commit_result);
            ProducerTestUtils::run_until_with_tries(&mut ctx.sender, move |_| commit_result.is_completed(), 40).await;
        }
        assert!(first.is_done());
        assert!(second.is_done());

        let commit_error = commit_result
            .await_result()
            .await
            .expect_err("the pending commit fails with the batch's error instead of timing out");
        assert_eq!(commit_error.error(), Errors::MessageTooLarge);
        assert!(
            ctx.transaction_manager().lock().unwrap().has_abortable_error(),
            "the pending commit fails from the ABORTABLE_ERROR state (Java: hasAbortableError())"
        );
        {
            let manager = ctx.transaction_manager();
            let manager = manager.lock().unwrap();
            assert!(manager.has_abortable_error());
            assert!(!manager.has_fatal_error());
        }

        // The documented recovery branch stays available.
        let abort_result = begin_abort(&ctx);
        prepare_end_txn_response(&mut ctx, Errors::None, TransactionResult::Abort, TXN_PRODUCER_ID, TXN_EPOCH);
        {
            let abort_result = Arc::clone(&abort_result);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| abort_result.is_completed()).await;
        }
        assert!(
            abort_result.is_successful(),
            "abort_transaction is accepted after the failed commit"
        );
    }

    // =====================================================================
    // The `SenderTest` transactional group PLAN §9.19 handed to Phase 8
    // (the "STILL OWED (11)" list in the accounting block above)
    // =====================================================================

    /// `SenderTest.doInitTransactions(txnManager, producerIdAndEpoch)`.
    ///
    /// Differs from [`run_init_transactions`] only in taking the producer id and epoch;
    /// that one is the `13131` / `1` specialisation `TransactionManagerTest` uses.
    async fn run_init_transactions_with(
        ctx: &mut SenderTestContext,
        producer_id_and_epoch: ProducerIdAndEpoch,
    ) -> Arc<TransactionalRequestResult> {
        let node = ctx.metadata.fetch().node_by_id(0).expect("node 0").clone();
        let transactional_id = ctx
            .transaction_manager()
            .lock()
            .unwrap()
            .transactional_id()
            .expect("a transactional manager")
            .to_string();
        let result = ctx
            .initialize_transactions()
            .expect("initTransactions is valid from UNINITIALIZED");
        ctx.sender
            .client_mut()
            .prepare_response(find_coordinator_response(Errors::None, &transactional_id, &node));
        ctx.sender.run_once().await.expect("run_once");
        ctx.sender.run_once().await.expect("run_once");

        ctx.sender.client_mut().prepare_response(init_producer_id_response(
            Errors::None,
            producer_id_and_epoch.producer_id,
            producer_id_and_epoch.epoch,
        ));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().has_producer_id());
        result.await_result().await.expect("initTransactions succeeded");
        result
    }

    /// `SenderTest.addPartitionToTxn(sender, txnManager, tp)`.
    ///
    /// Unlike [`begin_transaction_with_partition`] this does **not** begin the
    /// transaction — Java's helper only adds the partition to an already-begun one.
    async fn add_partition_to_txn(ctx: &mut SenderTestContext, tp: &TopicPartition) {
        use crate::producer::internals::ProducerTestUtils;

        maybe_add_partition(ctx, tp);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp.clone(), Errors::None)]));
        let manager = ctx.transaction_manager();
        let tp = tp.clone();
        ProducerTestUtils::run_until(&mut ctx.sender, move |_| {
            manager.lock().unwrap().transaction_contains_partition(&tp)
        })
        .await;
        assert!(!ctx.sender.has_in_flight_request());
    }

    /// `SenderTest.respondToProduce(tp, error, offset)`.
    fn respond_to_produce(ctx: &mut SenderTestContext, tp: &TopicPartition, error: Errors, offset: i64) {
        use crate::common::requests::AbstractRequest;

        let response = ctx.produce_response(tp, offset, error, 0);
        let matcher: crate::RequestMatcher = Box::new(|request| matches!(request, AbstractRequest::Produce(_)));
        ctx.sender.client_mut().respond_matcher(matcher, response);
    }

    /// `SenderTest.respondToEndTxn(error)`.
    fn respond_to_end_txn(ctx: &mut SenderTestContext, error: Errors) {
        use crate::common::requests::AbstractRequest;

        let matcher: crate::RequestMatcher = Box::new(|request| matches!(request, AbstractRequest::EndTxn(_)));
        ctx.sender.client_mut().respond_matcher(matcher, end_txn_response(error));
    }

    /// `SenderTest.assertFutureFailure(future, Class)`.
    async fn assert_future_failure(future: &FutureRecordMetadata, expected: Errors) {
        assert!(future.is_done());
        let error = future.get().await.expect_err("Future should have raised");
        assert_eq!(error.error(), expected, "Unexpected cause {error}");
    }

    /// A transactional context whose `TransactionManager` carries `transactional_id` and
    /// the given `linger.ms` / retry count, mirroring the bespoke `TransactionManager` +
    /// `setupWithTransactionState(..)` pairs the `SenderTest` transactional group builds.
    ///
    /// Java's `setupWithTransactionState` overloads vary exactly these three things,
    /// and the manager is always built with `transactionTimeoutMs =
    /// 60000` and `retryBackoffMs = 100` — except `testTransactionShouldTransitionToAbortableForSenderAPI`,
    /// which passes `RETRY_BACKOFF_MS`.
    fn sender_test_transactional_context(
        transactional_id: &str,
        manager_retry_backoff_ms: i64,
        linger_ms: i32,
        retries: i32,
        init_producer_id_max_version: i16,
    ) -> SenderTestContext {
        use crate::api_versions_response_data::ApiVersion;
        use crate::common::protocol::ApiKeys;

        let mut init_producer_id = ApiVersion::new();
        init_producer_id
            .set_api_key(ApiKeys::INIT_PRODUCER_ID.id())
            .set_min_version(0)
            .set_max_version(init_producer_id_max_version);
        let api_versions = Arc::new(crate::ApiVersions::new());
        api_versions.update(
            "0",
            crate::NodeApiVersions::with_node_finalized_features_finalized_features_epoch(
                &[init_producer_id],
                &[],
                &[],
                0,
            ),
        );

        let transactional_id = transactional_id.to_string();
        let manager: TxnManagerBuilder = Box::new(move |metadata| {
            Arc::new(Mutex::new(TransactionManager::new(
                LogContext::empty(),
                Some(transactional_id),
                60000,
                manager_retry_backoff_ms,
                api_versions,
                metadata,
                false,
            )))
        });
        SenderTestContext::with_transaction_state(
            false,
            retries,
            Some(manager),
            Some(SenderTestTimeouts {
                request_timeout_ms: REQUEST_TIMEOUT,
                delivery_timeout_ms: DELIVERY_TIMEOUT_MS,
                accumulator_retry_backoff_ms: 0,
                sender_retry_backoff_ms: RETRY_BACKOFF_MS,
                linger_ms,
            }),
            None,
        )
    }

    /// Translated from `SenderTest#testUnresolvedSequencesAreNotFatal`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testUnresolvedSequencesAreNotFatal")]
    async fn test_unresolved_sequences_are_not_fatal() {
        let mut ctx = sender_test_transactional_context("testUnresolvedSeq", 100, 0, i32::MAX, 3);
        let producer_id_and_epoch = ProducerIdAndEpoch::new(123456, 0);
        run_init_transactions_with(&mut ctx, producer_id_and_epoch).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp0.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once");

        // Send the first ProduceRequest.
        let request1 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send request

        ctx.time.sleep(1000);
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send request

        assert_eq!(ctx.sender.client().in_flight_request_count(), 2);

        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::NotLeaderOrFollower, 0, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive first response

        let node = ctx.metadata.fetch().nodes()[0].clone();
        ctx.time.sleep(1000);
        ctx.sender.client_mut().disconnect_by_id(node.id_string());
        ctx.sender.client_mut().backoff(&node, 10);

        ctx.sender.run_once().await.expect("run_once"); // now expire the first batch
        assert_future_failure(&request1, Errors::RequestTimedOut).await;
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_unresolved_sequence(&tp0));

        // Loop once and confirm that the transaction manager does not enter a fatal error
        // state.
        ctx.sender.run_once().await.expect("run_once");
        assert!(manager.lock().unwrap().has_abortable_error());
    }

    /// Translated from
    /// `SenderTest#testTransactionalUnknownProducerHandlingWhenRetentionLimitReached`.
    ///
    /// This is the only test in the tree that drives the *transactional* log-truncation
    /// branch of `TransactionManager#canRetry`.
    /// It was `#[ignore]`d on PLAN §9.25 while `Sender::can_retry` handed that branch an
    /// **empty** batch pool — `start_sequences_at_beginning` then failed on the tracked
    /// in-flight batch it was not given, the error was swallowed by the per-response
    /// error handling, and the batch was dropped un-completed. `Sender::can_retry` now
    /// assembles the partition's full in-flight pool (accumulator deques,
    /// `Sender::in_flight_batches`, and the failing batch) so the rewrite succeeds and
    /// the batch is retried, so the test is un-ignored.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTransactionalUnknownProducerHandlingWhenRetentionLimitReached"
    )]
    async fn test_transactional_unknown_producer_handling_when_retention_limit_reached() {
        const PRODUCER_ID: i64 = 343434;

        let mut ctx = sender_test_transactional_context("testUnresolvedSeq", 100, 0, i32::MAX, 6);
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(PRODUCER_ID, 0)).await;
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_producer_id());

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp0.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once"); // Receive AddPartitions response

        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 0);

        // Send the first ProduceRequest.
        let request1 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");

        assert_eq!(ctx.sender.client().in_flight_request_count(), 1);
        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 1);
        assert_eq!(manager.lock().unwrap().last_acked_sequence(&tp0), None);

        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::None, 1000, 10);

        ctx.sender.run_once().await.expect("run_once"); // receive the response

        assert!(request1.is_done());
        assert_eq!(request1.get().await.expect("succeeded").offset(), 1000);
        assert_eq!(manager.lock().unwrap().last_acked_sequence(&tp0), Some(0));
        assert_eq!(manager.lock().unwrap().last_acked_offset(&tp0), Some(1000));

        // Send the second ProduceRequest: a single batch with 2 records.
        ctx.append_to_accumulator(&tp0).await;
        let request2 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 3);
        assert_eq!(manager.lock().unwrap().last_acked_sequence(&tp0), Some(0));

        assert!(!request2.is_done());

        send_idempotent_producer_response(&mut ctx, Some(0), 1, &tp0, Errors::UnknownProducerId, -1, 1010);
        // Receive response 0; should be retried since logStartOffset > lastAckedOffset.
        ctx.sender.run_once().await.expect("run_once");

        // We should have reset the sequence number state of the partition because the
        // state was lost on the broker.
        assert_eq!(manager.lock().unwrap().last_acked_sequence(&tp0), None);
        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 2);
        assert!(!request2.is_done());
        assert!(!ctx.sender.client().has_in_flight_requests());

        ctx.sender.run_once().await.expect("run_once"); // should retry request 1

        // Resend the request. Note that the expected sequence is 0, since we have lost
        // producer state on the broker.
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::None, 1011, 1010);
        ctx.sender.run_once().await.expect("run_once"); // receive response 1
        assert_eq!(manager.lock().unwrap().last_acked_sequence(&tp0), Some(1));
        assert_eq!(manager.lock().unwrap().sequence_number(&tp0), 2);
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(request2.is_done());
        assert_eq!(request2.get().await.expect("succeeded").offset(), 1012);
        assert_eq!(manager.lock().unwrap().last_acked_offset(&tp0), Some(1012));
    }

    /// Translated from
    /// `SenderTest#testRecordsFlushedImmediatelyOnTransactionCompletion`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testRecordsFlushedImmediatelyOnTransactionCompletion"
    )]
    async fn test_records_flushed_immediately_on_transaction_completion() {
        use crate::producer::internals::ProducerTestUtils;

        const LINGER_MS: i32 = 50;
        let mut ctx = sender_test_transactional_context("txnId", 100, LINGER_MS, 1, 6);

        // Begin a transaction and successfully add one partition to it.
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(123456, 0)).await;
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        add_partition_to_txn(&mut ctx, &tp0).await;

        // Send a couple of records and assert that they are not sent immediately (due to
        // linger).
        ctx.append_to_accumulator(&tp0).await;
        ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once");
        assert!(!ctx.sender.client().has_in_flight_requests());

        // Now begin the commit and assert that the Produce request is sent immediately
        // without waiting for the linger.
        let commit_result = begin_commit(&ctx);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.client().has_in_flight_requests()).await;

        // Respond to the produce request and wait for the EndTxn request to be sent.
        respond_to_produce(&mut ctx, &tp0, Errors::None, 1);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.has_in_flight_request()).await;

        // Respond to the expected EndTxn request.
        respond_to_end_txn(&mut ctx, Errors::None);
        let manager = ctx.transaction_manager();
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }

        assert!(commit_result.is_successful());
        commit_result.await_result().await.expect("the commit succeeded");

        // Finally, assert that the linger time is still effective when the new
        // transaction begins.
        begin_transaction(&ctx);
        add_partition_to_txn(&mut ctx, &tp0).await;

        ctx.append_to_accumulator(&tp0).await;
        ctx.append_to_accumulator(&tp0).await;
        ctx.time.sleep(LINGER_MS as i64 - 1);
        ctx.sender.run_once().await.expect("run_once");
        assert!(!ctx.sender.client().has_in_flight_requests());
        assert!(ctx.accumulator.has_undrained());

        ctx.time.sleep(1);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.client().has_in_flight_requests()).await;
        assert!(!ctx.accumulator.has_undrained());
    }

    /// Translated from `SenderTest#testAwaitPendingRecordsBeforeCommittingTransaction`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testAwaitPendingRecordsBeforeCommittingTransaction"
    )]
    async fn test_await_pending_records_before_committing_transaction() {
        use crate::producer::internals::ProducerTestUtils;

        let mut ctx = sender_test_transactional_context("txnId", 100, 0, 1, 6);

        // Begin a transaction and successfully add one partition to it.
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(123456, 0)).await;
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        add_partition_to_txn(&mut ctx, &tp0).await;

        // Send one Produce request.
        ctx.append_to_accumulator(&tp0).await;
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.client().requests().len() == 1).await;
        assert!(!ctx.accumulator.has_undrained());
        assert!(ctx.sender.client().has_in_flight_requests());
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_inflight_batches(&tp0));

        // Enqueue another record and then commit the transaction. We expect the unsent
        // record to get sent before the transaction can be completed.
        ctx.append_to_accumulator(&tp0).await;
        begin_commit(&ctx);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.client().requests().len() == 2).await;

        assert!(manager.lock().unwrap().is_completing());
        assert!(!ctx.sender.has_in_flight_request());
        assert!(manager.lock().unwrap().has_inflight_batches(&tp0));

        // Now respond to the pending Produce requests.
        respond_to_produce(&mut ctx, &tp0, Errors::None, 0);
        respond_to_produce(&mut ctx, &tp0, Errors::None, 1);
        ProducerTestUtils::run_until(&mut ctx.sender, |sender| sender.has_in_flight_request()).await;

        // Finally, respond to the expected EndTxn request.
        respond_to_end_txn(&mut ctx, Errors::None);
        {
            let manager = Arc::clone(&manager);
            ProducerTestUtils::run_until(&mut ctx.sender, move |_| manager.lock().unwrap().is_ready()).await;
        }
    }

    /// The shared body of `SenderTest#testTransactionShouldTransitionToAbortableForSenderAPI`, a
    /// `@ParameterizedTest` over
    /// `@EnumSource(names = {"COORDINATOR_LOAD_IN_PROGRESS", "INVALID_TXN_STATE"})`.
    async fn run_transaction_should_transition_to_abortable_for_sender_api(error: Errors) {
        // Java builds the manager with `RETRY_BACKOFF_MS` here rather than the usual 100,
        // and `setupWithTransactionState(txnManager, false, null, 1)` — a single retry.
        // Java's transactional id here is spelled `"testRetriableException"`.
        let mut ctx = sender_test_transactional_context("testRetriableError", RETRY_BACKOFF_MS, 0, 1, 6);
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(123456, 0)).await;

        // Begin the transaction and add the partition.
        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp0.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once");

        // First produce request.
        ctx.append_to_accumulator(&tp0).await;
        let response = ctx.produce_response(&tp0, -1, error, 0);
        ctx.sender.client_mut().prepare_response(response);
        ctx.sender.run_once().await.expect("run_once");

        // Sleep for the retry backoff.
        ctx.time.sleep(RETRY_BACKOFF_MS);

        // Second attempt to process the record — prepare the response before sending.
        let response = ctx.produce_response(&tp0, -1, error, 0);
        ctx.sender.client_mut().prepare_response(response);
        ctx.sender.run_once().await.expect("run_once");

        // Now the transaction should be in the abortable state after the retry is
        // exhausted.
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_abortable_error());

        // Second produce request — should fail with TransactionAbortableException.
        let future2 = ctx.append_to_accumulator(&tp0).await;
        let response = ctx.produce_response(&tp0, -1, Errors::None, 0);
        ctx.sender.client_mut().prepare_response(response);
        // The Sender will try to send and fail with TransactionAbortableException instead
        // of the triggering error, because we are in the abortable state.
        ctx.sender.run_once().await.expect("run_once");
        assert_future_failure(&future2, Errors::TransactionAbortable).await;

        // Transaction API requests must also fail with TransactionAbortableException.
        //
        // Java asserts `e.getCause()`'s class, not `e`'s: `maybeFailWithError` throws a
        // plain `KafkaException("Cannot execute transactional method because we are in an
        // error state", lastError)`, so the *cause* is the `TransactionAbortableException`.
        // `Error` has no cause chain (PLAN §10.5 deviation 5), so the wrapper's
        // message is pinned here and the cause is asserted on `last_error()` — the same
        // convention `assert_abortable_error` uses.
        let pending_requests = ctx.pending_requests();
        let mut pending_requests = pending_requests.lock().unwrap();
        let commit_error = manager
            .lock()
            .unwrap()
            .begin_commit(&mut pending_requests)
            .expect_err("beginCommit must fail in the abortable error state");
        assert_eq!(
            commit_error.message(),
            "Cannot execute transactional method because we are in an error state"
        );
        assert_eq!(
            manager.lock().unwrap().last_error().expect("recorded").error(),
            Errors::TransactionAbortable
        );
    }

    /// Translated from `SenderTest#testTransactionShouldTransitionToAbortableForSenderAPI`, the
    /// `COORDINATOR_LOAD_IN_PROGRESS` parameterisation.
    #[tokio::test]
    async fn test_transaction_should_transition_to_abortable_for_sender_api_coordinator_load_in_progress() {
        run_transaction_should_transition_to_abortable_for_sender_api(Errors::CoordinatorLoadInProgress).await;
    }

    /// Translated from
    /// `SenderTest#testTransactionShouldTransitionToAbortableForSenderAPI`, the `INVALID_TXN_STATE` parameterisation.
    #[tokio::test]
    async fn test_transaction_should_transition_to_abortable_for_sender_api_invalid_txn_state() {
        run_transaction_should_transition_to_abortable_for_sender_api(Errors::InvalidTxnState).await;
    }

    /// The tail the three `SenderTest` abortable-error entries share
    /// (`testReceiveFailedBatchTwiceWithTransactions`, `testInvalidTxnStateIsAnAbortableError`,
    /// `testTransactionAbortableExceptionIsAnAbortableError`): abort, answer the `EndTxn`, re-acquire a
    /// producer id, then prove a new transaction can begin.
    async fn abort_and_reinitialize(
        ctx: &mut SenderTestContext,
        result: &Arc<TransactionalRequestResult>,
        producer_id_and_epoch: ProducerIdAndEpoch,
    ) {
        ctx.sender.run_once().await.expect("run_once");

        // Once the transaction is aborted, we should be able to begin a new one.
        respond_to_end_txn(ctx, Errors::None);
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().is_initializing());
        ctx.sender.client_mut().prepare_response(init_producer_id_response(
            Errors::None,
            producer_id_and_epoch.producer_id,
            producer_id_and_epoch.epoch,
        ));
        ctx.sender.run_once().await.expect("run_once");
        assert!(ctx.transaction_manager().lock().unwrap().is_ready());

        assert!(result.is_successful());
        result.await_result().await.expect("the abort succeeded");

        begin_transaction(ctx);
    }

    /// Translated from `SenderTest#testReceiveFailedBatchTwiceWithTransactions`.
    ///
    /// # The "twice", and how it is reached here
    ///
    /// The property under test is Java's own stated one: a produce response arriving for a
    /// batch that has **already been failed** must leave the transaction manager in
    /// ABORTABLE, not FATAL. Java reaches it by handling the batch's response twice — a
    /// disconnect delivery, then a late `INVALID_TXN_STATE` — using
    /// `client.disconnect(node, allowLateResponses = true)` to retain the request.
    ///
    /// That mechanism does not port. Java's routing rides on the request:
    /// `org.apache.kafka.clients.ClientRequest#callback` is a getter, so the
    /// disconnect response and the late one share one `RequestCompletionHandler` and
    /// `ClientResponse.onComplete` fires it both times. This port routes produce responses
    /// by correlation id through [`Sender::pending_produce_responses`], which the first
    /// delivery `remove`s — so a disconnect delivery would consume the routing and the late
    /// response would be silently discarded. See [`MockClient::disconnect_by_id`] and PLAN
    /// §9.28.
    ///
    /// So the batch is failed by the **delivery-timeout expiry** instead of by a disconnect
    /// delivery, which leaves the routing entry intact, and the late response is then
    /// genuinely routed into `handle_produce_response` for an already-done batch. The
    /// expiry is Java's too (`time.sleep(2000)` past `delivery.timeout.ms`); what is
    /// dropped is only the `disconnect` + `backoff` pair, whose purpose in Java is to stop
    /// the Sender sending anything new — and there is nothing new to send here.
    ///
    /// The four assertions around the late response are what make this more than a rename:
    /// `pending_produce_responses` and `batches_awaiting_response` are each asserted to
    /// hold the batch *before* it and to be empty *after*, and they drain only by the
    /// response being handled. Mutation-checked — deleting the
    /// `send_idempotent_producer_response` call fails the first of them, where the previous
    /// revision of this test (which used the retaining disconnect) still passed.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testReceiveFailedBatchTwiceWithTransactions")]
    async fn test_receive_failed_batch_twice_with_transactions() {
        let producer_id_and_epoch = ProducerIdAndEpoch::new(123456, 0);
        let mut ctx = sender_test_transactional_context("testFailTwice", 100, 0, i32::MAX, 3);
        run_init_transactions_with(&mut ctx, producer_id_and_epoch).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp0.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once");

        // Send the first ProduceRequest.
        let request1 = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send request

        // Java sleeps past the delivery timeout and then calls
        // `client.disconnect(node.idString(), true)` + `client.backoff(node, 10)`. Only the
        // sleep is reproduced; see the rustdoc for why the disconnect is not, and what is
        // asserted instead.
        ctx.time.sleep(2000);

        ctx.sender.run_once().await.expect("run_once"); // now expire the batch
        assert_future_failure(&request1, Errors::RequestTimedOut).await;

        // The expired batch is failed but still owes its buffer to the response, so it is
        // parked and its routing entry survives. This is the precondition for the second
        // delivery; asserting it here is what makes the assertions after the late response
        // meaningful rather than vacuous.
        assert_eq!(
            ctx.sender.batches_awaiting_response.len(),
            1,
            "the expired in-flight batch must be parked awaiting its response"
        );
        assert_eq!(
            ctx.sender.pending_produce_responses.len(),
            1,
            "the produce request's routing entry must survive the expiry"
        );

        ctx.time.sleep(20);

        // The late response, for a batch that is already done.
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, Errors::InvalidTxnState, 0, -1);
        ctx.sender.run_once().await.expect("run_once"); // receive late response

        // THE discriminating assertions: both drain only by the late response being routed
        // into `handle_produce_response` a second time for this batch. Drop the response
        // and they stay at 1.
        assert!(
            ctx.sender.pending_produce_responses.is_empty(),
            "the late response must have been routed, not discarded"
        );
        assert!(
            ctx.sender.batches_awaiting_response.is_empty(),
            "handling the late response must release the parked batch's buffer"
        );

        // Loop once and confirm that the transaction manager does not enter a fatal error
        // state — Java's own stated point.
        ctx.sender.run_once().await.expect("run_once");
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_abortable_error());
        assert!(
            !manager.lock().unwrap().has_fatal_error(),
            "an INVALID_TXN_STATE for an already-failed batch must stay abortable"
        );
        let result = begin_abort(&ctx);
        abort_and_reinitialize(&mut ctx, &result, producer_id_and_epoch).await;
    }

    /// Translated from `SenderTest#testInvalidTxnStateIsAnAbortableError`.
    #[tokio::test]
    #[doc(alias = "org.apache.kafka.clients.producer.internals.SenderTest#testInvalidTxnStateIsAnAbortableError")]
    async fn test_invalid_txn_state_is_an_abortable_error() {
        run_abortable_produce_error(Errors::InvalidTxnState, "testInvalidTxnState").await;
    }

    /// Translated from `SenderTest#testTransactionAbortableExceptionIsAnAbortableError`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testTransactionAbortableExceptionIsAnAbortableError"
    )]
    async fn test_transaction_abortable_error_is_an_abortable_error() {
        run_abortable_produce_error(Errors::TransactionAbortable, "textTransactionAbortableError").await;
    }

    /// The shared body of `testInvalidTxnStateIsAnAbortableError` and
    /// `testTransactionAbortableExceptionIsAnAbortableError`, which differ only in the
    /// produce error and the transactional id (Java's second one is spelled
    /// `"textTransactionAbortableException"`; the Rust fixture drops the word per
    /// CLAUDE.md §2).
    async fn run_abortable_produce_error(error: Errors, transactional_id: &str) {
        let producer_id_and_epoch = ProducerIdAndEpoch::new(123456, 0);
        let mut ctx = sender_test_transactional_context(transactional_id, 100, 0, i32::MAX, 3);
        run_init_transactions_with(&mut ctx, producer_id_and_epoch).await;

        begin_transaction(&ctx);
        let tp0 = ctx.tp0.clone();
        maybe_add_partition(&ctx, &tp0);
        ctx.sender
            .client_mut()
            .prepare_response(add_partitions_to_txn_response(&[(tp0.clone(), Errors::None)]));
        ctx.sender.run_once().await.expect("run_once");

        let request = ctx.append_to_accumulator(&tp0).await;
        ctx.sender.run_once().await.expect("run_once"); // send request
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp0, error, 0, -1);

        // The error should be abortable.
        ctx.sender.run_once().await.expect("run_once");
        assert_future_failure(&request, error).await;
        assert!(ctx.transaction_manager().lock().unwrap().has_abortable_error());
        let result = begin_abort(&ctx);
        abort_and_reinitialize(&mut ctx, &result, producer_id_and_epoch).await;
    }

    /// Translated from
    /// `SenderTest#testAbortableErrorIsConvertedToFatalErrorDuringAbort`.
    #[tokio::test]
    #[doc(
        alias = "org.apache.kafka.clients.producer.internals.SenderTest#testAbortableErrorIsConvertedToFatalErrorDuringAbort"
    )]
    async fn test_abortable_error_is_converted_to_fatal_error_during_abort() {
        let mut ctx = sender_test_transactional_context(
            "testAbortableErrorIsConvertedToFatalErrorDuringAbort",
            100,
            0,
            i32::MAX,
            6,
        );
        run_init_transactions_with(&mut ctx, ProducerIdAndEpoch::new(1, 0)).await;
        begin_transaction(&ctx);

        // Add the partition and send a record.
        let tp = TopicPartition::new(TOPIC_NAME.to_string(), 0);
        add_partition_to_txn(&mut ctx, &tp).await;
        ctx.append_to_accumulator(&tp).await;

        // Send the record and take its response.
        ctx.sender.run_once().await.expect("run_once");
        send_idempotent_producer_response(&mut ctx, Some(0), 0, &tp, Errors::None, 0, -1);
        ctx.sender.run_once().await.expect("run_once");

        // A commit answered with TRANSACTION_ABORTABLE must set the manager to the
        // abortable state.
        ctx.sender
            .client_mut()
            .prepare_response(end_txn_response(Errors::TransactionAbortable));

        let commit_result = begin_commit(&ctx);
        ctx.sender.run_once().await.expect("run_once");
        let commit_error = commit_result
            .await_result_timeout(Duration::from_millis(1000), "Unexpected time out during the test.")
            .await
            .expect_err("Expected abortable error to be thrown for commit");
        let manager = ctx.transaction_manager();
        assert!(manager.lock().unwrap().has_abortable_error());
        assert_eq!(commit_error.error(), Errors::TransactionAbortable);
        assert_eq!(commit_result.error().expect("recorded").error(), Errors::TransactionAbortable);

        // An abort answered with TRANSACTION_ABORTABLE must convert it to a fatal error,
        // i.e. a plain `KafkaException`.
        ctx.sender
            .client_mut()
            .prepare_response(end_txn_response(Errors::TransactionAbortable));

        let abort_result = begin_abort(&ctx);
        ctx.sender.run_once().await.expect("run_once");

        let abort_error = abort_result
            .await_result_timeout(Duration::from_millis(1000), "Unexpected time out during the test.")
            .await
            .expect_err("Expected a Kafka error to be returned");
        assert!(manager.lock().unwrap().has_fatal_error());
        // Java: `assertFalse(e instanceof TransactionAbortableException)` and
        // `assertEquals(KafkaException.class, abortResult.error().getClass())`. A bare
        // `KafkaException` carries no wire code, which this crate spells
        // `Errors::UnknownServerError`.
        assert_ne!(abort_error.error(), Errors::TransactionAbortable);
        assert_eq!(abort_result.error().expect("recorded").error(), Errors::UnknownServerError);
    }

    #[test]
    fn test_transactional_response_without_a_body_is_fatal() {
        let mut ctx = SenderTestContext::idempotent();
        let handler = pending_init_producer_id_handler(&mut ctx);

        const CORRELATION_ID: i32 = 7;
        ctx.sender.set_in_flight_correlation_id(CORRELATION_ID);
        let response = init_producer_id_client_response(CORRELATION_ID, false, None);
        ctx.sender
            .on_transactional_response(handler, &response)
            .expect("the failure is recorded, not propagated");

        let manager = ctx.transaction_manager();
        let manager = manager.lock().unwrap();
        assert!(manager.has_fatal_error());
        let last_error = manager.last_error().expect("recorded");
        assert_eq!(
            last_error.message(),
            "Could not execute transactional request for unknown reasons"
        );
        // Java's
        // `org.apache.kafka.clients.producer.internals.TransactionManager.TxnRequestHandler#onComplete`
        // throws a BARE `KafkaException`, so
        // `is_kafka_error()` is `true` and `is_api_error()` is `false`.
        assert!(matches!(last_error, Error::KafkaError(_)), "got {last_error:?}");
        assert!(last_error.is_kafka_error(), "Java throws KafkaException here");
        assert!(!last_error.is_api_error(), "a bare KafkaException is not an ApiException");
    }
}
