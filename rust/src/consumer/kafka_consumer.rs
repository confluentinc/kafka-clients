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

//! The public consumer type.
//!
//! Translated from `org.apache.kafka.clients.consumer.KafkaConsumer`.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use crate::common::metrics::MetricsView;
use crate::common::serialization::{Deserializer, DynDeserializer};
use crate::common::{Error, PartitionInfo, TopicPartition};
use crate::consumer::internals::AsyncKafkaConsumer;
use crate::consumer::{
    CloseOptions, Consumer, ConsumerConfig, ConsumerGroupMetadata, ConsumerHandle, ConsumerRebalanceListener,
    ConsumerRecords, GroupProtocol, OffsetAndMetadata, OffsetAndTimestamp, OffsetCommitCallback, SubscriptionPattern,
};

/// A client that consumes records from a Kafka cluster.
///
/// # Translation notes
///
/// The concrete type lets callers dispatch statically: calling a [`Consumer`]
/// method on a `KafkaConsumer`, or through generic code taking
/// `C: Consumer<K, V>`, involves no boxed future. To hold it next to other
/// consumer implementations behind one type, box it as
/// [`DynConsumer`](crate::consumer::DynConsumer).
///
/// The consumer is `Send` but not `Sync`: it can move to another task or
/// thread, but it cannot be shared between them. This is the type-level form
/// of Java's `KafkaConsumer.acquire()` guard, which throws
/// `ConcurrentModificationException` when a second thread calls into a
/// consumer another thread is using: every [`Consumer`] method Java guards
/// takes `&mut self`, and without `Sync` not even the methods taking `&self`
/// can be reached from two threads at once. To reach the consumer from
/// another task or thread — to call `wakeup()` while it waits, or to call back
/// into it from a rebalance listener — take a
/// [`ConsumerHandle`](crate::consumer::ConsumerHandle) with
/// [`Consumer::handle`], which is `Send + Sync`.
///
/// The consumer cannot be shared between threads:
///
/// ```compile_fail,E0277
/// use confluent_kafka::consumer::KafkaConsumer;
///
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<KafkaConsumer<String, String>>();
/// ```
///
/// and its getters cannot be called through a shared reference:
///
/// ```compile_fail,E0596
/// use std::collections::HashSet;
///
/// use confluent_kafka::common::TopicPartition;
/// use confluent_kafka::consumer::{Consumer, KafkaConsumer};
///
/// fn read_assignment(consumer: &KafkaConsumer<String, String>) -> HashSet<TopicPartition> {
///     consumer.assignment()
/// }
/// ```
// Java's class is a thin delegating wrapper: its constructor calls
// `ConsumerDelegateCreator.create(config, keyDeserializer, valueDeserializer)`,
// which switches on `group.protocol` and returns either an `AsyncKafkaConsumer`
// or a `ClassicKafkaConsumer`; its other methods forward verbatim to that
// delegate. The Rust struct has the same shape. `ConsumerDelegate` and
// `ConsumerDelegateCreator` are out of scope per `consumer-threading.md` §20:
// only the KIP-848 delegate exists, so it is held as `AsyncKafkaConsumer`
// directly and `new` is where the collapsed creator lives. When the classic
// protocol is added, the field becomes a private enum over the two delegates.
#[doc(alias = "org.apache.kafka.clients.consumer.KafkaConsumer")]
pub struct KafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    delegate: AsyncKafkaConsumer<K, V>,
    /// Zero-sized: keeps the consumer `Send` and makes it `!Sync`, the
    /// type-level form of Java's `acquire()` guard (see the type's docs).
    /// Cross-thread access goes through [`ConsumerHandle`].
    not_sync: PhantomData<Cell<()>>,
}

impl<K, V> std::fmt::Debug for KafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    // The delegate's client id and group id, never the configuration.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConsumer")
            .field("delegate", &self.delegate)
            .finish_non_exhaustive()
    }
}

impl<K, V> KafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    /// See [`AsyncKafkaConsumer::network_thread_stopped`].
    #[cfg(feature = "ffi")]
    pub(crate) fn network_thread_stopped(&self) -> tokio_util::sync::CancellationToken {
        self.delegate.network_thread_stopped()
    }

    /// A consumer is instantiated by providing a set of key-value pairs as
    /// configuration, and a key and a value [`Deserializer`].
    ///
    /// Valid configuration strings are documented at [`ConsumerConfig`].
    ///
    /// Note: after creating a `KafkaConsumer` you must always
    /// [`close`](Consumer::close) it to avoid resource leaks.
    ///
    /// # Arguments
    ///
    /// - `config` - The consumer configs
    /// - `key_deserializer` - The deserializer for key that implements `Deserializer`. The
    ///   configure() method won't be called in the consumer when the deserializer is passed in
    ///   directly.
    /// - `value_deserializer` - The deserializer for value that implements `Deserializer`. The
    ///   configure() method won't be called in the consumer when the deserializer is passed in
    ///   directly.
    ///
    /// # Returns
    ///
    /// The new consumer.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_argument_error` if `group.protocol` is invalid.
    /// - `Error::is_local_unsupported_operation_error` if `group.protocol` is
    ///   `classic`.
    /// - Any error building the consumer from `config`.
    ///
    /// # Translation notes
    ///
    /// The configuration is a built [`ConsumerConfig`], and the deserializers
    /// are not configuration keys. Only `group.protocol=consumer` (KIP-848) is
    /// supported.
    // `classic` fails with `LocalUnsupportedOperationError`, the class Java's
    // `ClassicKafkaConsumer` throws for a protocol feature it does not support
    // (consumer-threading.md §20). The deserializers are boxed once behind the
    // crate-private `DynDeserializer`, so the consumer's type carries only `K`
    // and `V`; the `FetchCollector` calls them per record and the consumer
    // closes them on close. `MockConsumer` has its own constructor.
    #[doc(alias = "org.apache.kafka.clients.consumer.KafkaConsumer#KafkaConsumer(Map,Deserializer,Deserializer)")]
    pub fn new(
        config: ConsumerConfig,
        key_deserializer: impl Deserializer<K>,
        value_deserializer: impl Deserializer<V>,
    ) -> Result<Self, Error> {
        Self::with_boxed_deserializers(config, Box::new(key_deserializer), Box::new(value_deserializer))
    }

    /// [`new`](Self::new) over deserializers already boxed as `dyn`.
    ///
    /// For the C binding, whose deserializers are trait objects before they
    /// reach the consumer: boxing them as `dyn` a second time would nest one
    /// `InlineFuture` in another, which no longer fits its buffer, so every
    /// fetched record would allocate (`consumer-threading.md` §27).
    pub(crate) fn with_boxed_deserializers(
        config: ConsumerConfig,
        key_deserializer: Box<dyn DynDeserializer<K>>,
        value_deserializer: Box<dyn DynDeserializer<V>>,
    ) -> Result<Self, Error> {
        // The `GroupProtocol::Consumer` arm builds the production delegate with
        // [`AsyncKafkaConsumer::new`], which translates the Java primary
        // constructor `AsyncKafkaConsumer#AsyncKafkaConsumer` end-to-end. The ctor
        // builds the full dependency closure (`SubscriptionState`,
        // `ConsumerMetadata`, `NetworkClient` + PLAINTEXT `ChannelBuilder`,
        // every `RequestManager`, `ApplicationEventHandler`,
        // `ConsumerNetworkThread` bg task) and hands off to
        // `AsyncKafkaConsumer::with_components` so the Phase-11 test seam is
        // preserved.
        //
        // `GroupProtocol::Classic` remains a `local_unsupported_operation` error
        // per `consumer-threading.md` §20 (classic protocol deferred to a
        // later milestone).
        let protocol = GroupProtocol::of(config.group_protocol())?;
        match protocol {
            GroupProtocol::Consumer => Ok(Self {
                delegate: AsyncKafkaConsumer::<K, V>::new(config, key_deserializer, value_deserializer)?,
                not_sync: PhantomData,
            }),
            GroupProtocol::Classic => Err(Error::local_unsupported_operation(
                "Classic group protocol is not yet supported in this client; \
                 set group.protocol=consumer (KIP-848).",
            )),
        }
    }
}

// Every method forwards to the delegate's own `Consumer` impl, as Java's
// `KafkaConsumer` forwards to `delegate`. The delegate's futures are returned
// as they are, so no call is boxed.
impl<K, V> Consumer<K, V> for KafkaConsumer<K, V>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    fn assignment(&mut self) -> HashSet<TopicPartition> {
        Consumer::assignment(&mut self.delegate)
    }

    fn subscription(&mut self) -> HashSet<String> {
        Consumer::subscription(&mut self.delegate)
    }

    fn paused(&mut self) -> HashSet<TopicPartition> {
        Consumer::paused(&mut self.delegate)
    }

    fn group_metadata(&mut self) -> Arc<dyn ConsumerGroupMetadata> {
        Consumer::group_metadata(&mut self.delegate)
    }

    fn current_lag(
        &mut self,
        topic_partition: &TopicPartition,
    ) -> impl Future<Output = Result<Option<i64>, Error>> + Send {
        Consumer::current_lag(&mut self.delegate, topic_partition)
    }

    fn metrics(&self) -> MetricsView {
        Consumer::metrics(&self.delegate)
    }

    fn subscribe_with_topics(&mut self, topics: Vec<String>) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::subscribe_with_topics(&mut self.delegate, topics)
    }

    fn subscribe_with_topics_listener(
        &mut self,
        topics: Vec<String>,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::subscribe_with_topics_listener(&mut self.delegate, topics, listener)
    }

    fn subscribe_with_pattern(
        &mut self,
        pattern: SubscriptionPattern,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::subscribe_with_pattern(&mut self.delegate, pattern)
    }

    fn subscribe_with_pattern_listener(
        &mut self,
        pattern: SubscriptionPattern,
        listener: Arc<dyn ConsumerRebalanceListener>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::subscribe_with_pattern_listener(&mut self.delegate, pattern, listener)
    }

    fn assign(&mut self, partitions: Vec<TopicPartition>) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::assign(&mut self.delegate, partitions)
    }

    fn unsubscribe(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::unsubscribe(&mut self.delegate)
    }

    fn poll(&mut self, timeout: Duration) -> impl Future<Output = Result<ConsumerRecords<K, V>, Error>> + Send {
        Consumer::poll(&mut self.delegate, timeout)
    }

    fn commit_sync(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_sync(&mut self.delegate)
    }

    fn commit_sync_with_timeout(&mut self, timeout: Duration) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_sync_with_timeout(&mut self.delegate, timeout)
    }

    fn commit_sync_with_offsets(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_sync_with_offsets(&mut self.delegate, offsets)
    }

    fn commit_sync_with_offsets_timeout(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_sync_with_offsets_timeout(&mut self.delegate, offsets, timeout)
    }

    fn commit_async(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_async(&mut self.delegate)
    }

    fn commit_async_with_callback(
        &mut self,
        callback: Arc<dyn OffsetCommitCallback>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_async_with_callback(&mut self.delegate, callback)
    }

    fn commit_async_with_offsets_callback(
        &mut self,
        offsets: HashMap<TopicPartition, OffsetAndMetadata>,
        callback: Arc<dyn OffsetCommitCallback>,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::commit_async_with_offsets_callback(&mut self.delegate, offsets, callback)
    }

    fn seek_with_offset(
        &mut self,
        partition: TopicPartition,
        offset: i64,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::seek_with_offset(&mut self.delegate, partition, offset)
    }

    fn seek_with_offset_and_metadata(
        &mut self,
        partition: TopicPartition,
        offset_and_metadata: OffsetAndMetadata,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::seek_with_offset_and_metadata(&mut self.delegate, partition, offset_and_metadata)
    }

    fn seek_to_beginning(&mut self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::seek_to_beginning(&mut self.delegate, partitions)
    }

    fn seek_to_end(&mut self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::seek_to_end(&mut self.delegate, partitions)
    }

    fn position(&mut self, partition: &TopicPartition) -> impl Future<Output = Result<i64, Error>> + Send {
        Consumer::position(&mut self.delegate, partition)
    }

    fn position_with_timeout(
        &mut self,
        partition: &TopicPartition,
        timeout: Duration,
    ) -> impl Future<Output = Result<i64, Error>> + Send {
        Consumer::position_with_timeout(&mut self.delegate, partition, timeout)
    }

    fn committed(
        &mut self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error>> + Send {
        Consumer::committed(&mut self.delegate, partitions)
    }

    fn committed_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndMetadata>>, Error>> + Send {
        Consumer::committed_with_timeout(&mut self.delegate, partitions, timeout)
    }

    fn partitions_for(&mut self, topic: &str) -> impl Future<Output = Result<Vec<PartitionInfo>, Error>> + Send {
        Consumer::partitions_for(&mut self.delegate, topic)
    }

    fn partitions_for_with_timeout(
        &mut self,
        topic: &str,
        timeout: Duration,
    ) -> impl Future<Output = Result<Vec<PartitionInfo>, Error>> + Send {
        Consumer::partitions_for_with_timeout(&mut self.delegate, topic, timeout)
    }

    fn list_topics(&mut self) -> impl Future<Output = Result<HashMap<String, Vec<PartitionInfo>>, Error>> + Send {
        Consumer::list_topics(&mut self.delegate)
    }

    fn list_topics_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<String, Vec<PartitionInfo>>, Error>> + Send {
        Consumer::list_topics_with_timeout(&mut self.delegate, timeout)
    }

    fn offsets_for_times(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error>> + Send {
        Consumer::offsets_for_times(&mut self.delegate, timestamps_to_search)
    }

    fn offsets_for_times_with_timeout(
        &mut self,
        timestamps_to_search: HashMap<TopicPartition, i64>,
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, Option<OffsetAndTimestamp>>, Error>> + Send {
        Consumer::offsets_for_times_with_timeout(&mut self.delegate, timestamps_to_search, timeout)
    }

    fn beginning_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        Consumer::beginning_offsets(&mut self.delegate, partitions)
    }

    fn beginning_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        Consumer::beginning_offsets_with_timeout(&mut self.delegate, partitions, timeout)
    }

    fn end_offsets(
        &mut self,
        partitions: &[TopicPartition],
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        Consumer::end_offsets(&mut self.delegate, partitions)
    }

    fn end_offsets_with_timeout(
        &mut self,
        partitions: &[TopicPartition],
        timeout: Duration,
    ) -> impl Future<Output = Result<HashMap<TopicPartition, i64>, Error>> + Send {
        Consumer::end_offsets_with_timeout(&mut self.delegate, partitions, timeout)
    }

    fn pause(&mut self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::pause(&mut self.delegate, partitions)
    }

    fn resume(&mut self, partitions: &[TopicPartition]) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::resume(&mut self.delegate, partitions)
    }

    fn enforce_rebalance(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::enforce_rebalance(&mut self.delegate)
    }

    fn enforce_rebalance_with_reason(&mut self, reason: &str) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::enforce_rebalance_with_reason(&mut self.delegate, reason)
    }

    fn close(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::close(&mut self.delegate)
    }

    fn close_with_options(&mut self, options: CloseOptions) -> impl Future<Output = Result<(), Error>> + Send {
        Consumer::close_with_options(&mut self.delegate, options)
    }

    fn wakeup(&self) {
        Consumer::wakeup(&self.delegate)
    }

    fn handle(&self) -> ConsumerHandle {
        Consumer::handle(&self.delegate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::internals::thread_interrupt;
    use crate::common::protocol::Errors;
    use crate::common::serialization::Deserializer;
    use crate::consumer::CloseOptions;
    use crate::test_fake_broker::{FakeBroker, FetchAnswer, ListOffsetsAnswer};
    use crate::test_thread_safety::{is_send, is_sync};

    const TOPIC: &str = "current-lag-topic";

    /// `ListOffsetsRequest.LATEST_TIMESTAMP`: the request `currentLag` sends
    /// for the log-end offset.
    const LATEST_TIMESTAMP: i64 = -1;

    /// How long a test waits for the background task, as Java's
    /// `TestUtils.waitForCondition` default.
    const WAIT: Duration = Duration::from_secs(15);

    struct StringDeserializer;

    impl Deserializer<String> for StringDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            String::from_utf8(data.to_vec()).map_err(|e| Error::serialization(format!("invalid utf-8: {e}")))
        }
    }

    fn tp0() -> TopicPartition {
        TopicPartition::new(TOPIC, 0)
    }

    fn latest_list_offsets(broker: &FakeBroker) -> usize {
        broker
            .list_offsets_timestamps()
            .into_iter()
            .filter(|timestamp| *timestamp == LATEST_TIMESTAMP)
            .count()
    }

    /// A real `KafkaConsumer` against the fake broker. `earliest` makes a
    /// position reset ask for `EARLIEST_TIMESTAMP`, so the `LATEST_TIMESTAMP`
    /// requests counted by the tests are `currentLag`'s only.
    fn new_consumer(broker: &FakeBroker) -> KafkaConsumer<String, String> {
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("auto.offset.reset".to_string(), "earliest".to_string()),
            // Java's `newConsumer` sets it too (`KafkaConsumerTest#newConsumer`).
            ("isolation.level".to_string(), "read_uncommitted".to_string()),
        ]);
        KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker")
    }

    /// Java's `KafkaConsumerTest.setUpConsumerForCurrentLag`: the lag of an
    /// unassigned partition is an error, then the partition is assigned and
    /// the consumer learns its leader.
    ///
    /// Java seeds the metadata (`initMetadata`) and polls once. Here the
    /// background task fetches it from the fake broker: until it knows the
    /// leader, the one-shot LIST_OFFSETS of `currentLag` completes without
    /// being sent, so the lag is asked for until the request reaches the
    /// broker, where it is held. Every Java test then makes its first
    /// `currentLag` call against that held request. No poll: one before a
    /// `seek` would reset the position with a LIST_OFFSETS of its own.
    ///
    /// Without the group: Java's helper answers the FIND_COORDINATOR its
    /// `groupId` causes, which plays no part in the lag, and the fake broker
    /// has no coordinator.
    async fn set_up_consumer_for_current_lag(broker: &FakeBroker) -> KafkaConsumer<String, String> {
        let mut consumer = new_consumer(broker);
        // throws for unassigned partition
        let error = consumer.current_lag(&tp0()).await.expect_err("unassigned partition");
        assert!(error.is_local_illegal_state_error(), "{error:?}");
        assert_eq!(format!("No current assignment for partition {}", tp0()), error.message());
        consumer.assign(vec![tp0()]).await.expect("assign");

        let deadline = tokio::time::Instant::now() + WAIT;
        while latest_list_offsets(broker) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "No LIST_OFFSETS request sent within allotted timeout"
            );
            // no error for no current position
            assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        consumer
    }

    /// Waits until the fake broker has received `count` `LATEST_TIMESTAMP`
    /// requests, polling the consumer in between when `poll` is set.
    async fn wait_for_latest_list_offsets(
        consumer: &mut KafkaConsumer<String, String>,
        broker: &FakeBroker,
        count: usize,
        poll: bool,
    ) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while latest_list_offsets(broker) < count {
            assert!(
                tokio::time::Instant::now() < deadline,
                "No LIST_OFFSETS request sent within allotted timeout"
            );
            if poll {
                consumer.poll(Duration::ZERO).await.expect("poll");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Closes the consumer, then checks `currentLag` fails as Java's
    /// `acquireAndEnsureOpen()` does.
    async fn close_and_assert_current_lag_fails(mut consumer: KafkaConsumer<String, String>) {
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        let error = consumer.current_lag(&tp0()).await.expect_err("closed consumer");
        assert!(error.is_local_illegal_state_error(), "{error:?}");
        assert_eq!("This consumer has already been closed.", error.message());
    }

    /// Translated from `KafkaConsumerTest.testCurrentLag` (CONSUMER arm),
    /// through the public API and the background task, against a fake broker
    /// in place of Java's `MockClient`. The fake answers the FETCHes sent
    /// before the test's own one empty, with unknown offsets the consumer does
    /// not apply, so they leave the lag as Java's unanswered FETCH does.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_current_lag() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = set_up_consumer_for_current_lag(&broker).await;

        // no error for no current position
        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
        // poll once again, which should send the list-offset request
        consumer.seek_with_offset(tp0(), 50).await.expect("seek");
        // requests: list-offset, fetch
        let deadline = tokio::time::Instant::now() + WAIT;
        while latest_list_offsets(&broker) < 1 || broker.fetch_requests() < 1 {
            assert!(tokio::time::Instant::now() < deadline, "No list-offset & fetch request sent");
            consumer.poll(Duration::ZERO).await.expect("poll");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // no error for no end offset (so unknown lag)
        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));

        // answer the list-offset request, so a next call returns the lag
        broker.answer_list_offsets(Some(ListOffsetsAnswer { error: Errors::None, offset: 90 }));
        consumer.poll(Duration::ZERO).await.expect("poll");

        // The subscription state is updated in the background, so the result
        // will eventually be updated.
        let deadline = tokio::time::Instant::now() + WAIT;
        while consumer.current_lag(&tp0()).await.expect("lag") != Some(40) {
            assert!(tokio::time::Instant::now() < deadline, "Subscription state is not updated");
            consumer.poll(Duration::ZERO).await.expect("poll");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(1, latest_list_offsets(&broker), "one LIST_OFFSETS for the end offset");

        // one successful fetch should update the log end offset and the position
        broker.answer_fetch(FetchAnswer { log_first_offset: 1, log_last_offset: 99, offset: 50, count: 5 });
        // requests: fetch
        let deadline = tokio::time::Instant::now() + WAIT;
        let records = loop {
            assert!(tokio::time::Instant::now() < deadline, "No fetch request sent");
            let records = consumer.poll(Duration::from_millis(1)).await.expect("poll");
            if !records.is_empty() {
                break records;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(5, records.count());
        assert_eq!(55, consumer.position(&tp0()).await.expect("position"));
        assert_eq!(1, records.next_offsets().len());
        assert_eq!(
            Some(&OffsetAndMetadata::new(55).expect("valid offset")),
            records.next_offsets().get(&tp0())
        );

        // correct lag result
        assert_eq!(Some(45), consumer.current_lag(&tp0()).await.expect("lag"));

        close_and_assert_current_lag_fails(consumer).await;
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagPreventsMultipleInFlightRequests`
    /// (CONSUMER arm, KAFKA-20187).
    #[tokio::test(flavor = "multi_thread")]
    async fn test_current_lag_prevents_multiple_in_flight_requests() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = set_up_consumer_for_current_lag(&broker).await;

        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
        wait_for_latest_list_offsets(&mut consumer, &broker, 1, false).await;
        // Give the background task time to send a second request, if it did.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let count = latest_list_offsets(&broker);
        assert_eq!(
            1, count,
            "Expected only one in-flight LIST_OFFSETS request for consumerLag(), but consumer submitted {count} requests"
        );
        close_and_assert_current_lag_fails(consumer).await;
    }

    /// The two `testCurrentLagClearsFlagOn*PartitionError` tests. Java reads
    /// the 'end offset requested' flag on its spied `SubscriptionState`; here
    /// it shows through the public API: while it is set, `currentLag` sends no
    /// new LIST_OFFSETS, and once the error response clears it, the next call
    /// sends one.
    async fn assert_current_lag_clears_flag_on_partition_error(error: Errors) {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = set_up_consumer_for_current_lag(&broker).await;

        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
        wait_for_latest_list_offsets(&mut consumer, &broker, 1, false).await;

        // Still set, because the previous LIST_OFFSETS call has not received a
        // response: no second request.
        assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(1, latest_list_offsets(&broker));

        // Now respond to the LIST_OFFSETS request with an error in the partition.
        broker.answer_list_offsets(Some(ListOffsetsAnswer { error, offset: -1 }));

        // The flag is cleared, so a later call sends a new request.
        let deadline = tokio::time::Instant::now() + WAIT;
        while latest_list_offsets(&broker) < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "endOffsetRequested flag was not cleared within allotted timeout"
            );
            assert_eq!(None, consumer.current_lag(&tp0()).await.expect("lag"));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        close_and_assert_current_lag_fails(consumer).await;
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagClearsFlagOnFatalPartitionError`
    /// (CONSUMER arm, KAFKA-20187).
    #[tokio::test(flavor = "multi_thread")]
    async fn test_current_lag_clears_flag_on_fatal_partition_error() {
        assert_current_lag_clears_flag_on_partition_error(Errors::TopicAuthorizationFailed).await;
    }

    /// Translated from `KafkaConsumerTest.testCurrentLagClearsFlagOnRetriablePartitionError`
    /// (CONSUMER arm, KAFKA-20187).
    #[tokio::test(flavor = "multi_thread")]
    async fn test_current_lag_clears_flag_on_retriable_partition_error() {
        assert_current_lag_clears_flag_on_partition_error(Errors::OffsetNotAvailable).await;
    }

    /// Translated from `KafkaConsumerTest.testListOffsetShouldUpdateSubscriptions`
    /// (CONSUMER arm): `endOffsets` updates the subscription state, so
    /// `currentLag` returns the lag at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_list_offset_should_update_subscriptions() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = new_consumer(&broker);
        consumer.assign(vec![tp0()]).await.expect("assign");
        consumer.seek_with_offset(tp0(), 50).await.expect("seek");

        broker.answer_list_offsets(Some(ListOffsetsAnswer { error: Errors::None, offset: 90 }));
        assert_eq!(
            HashMap::from([(tp0(), 90)]),
            consumer.end_offsets(&[tp0()]).await.expect("end offsets")
        );
        // correct lag result should be returned as well
        assert_eq!(Some(40), consumer.current_lag(&tp0()).await.expect("lag"));
        close_and_assert_current_lag_fails(consumer).await;
    }

    /// An offsets query completes as soon as its response is read, as Java's
    /// does inside `client.poll` (`NetworkClientDelegate#poll` →
    /// `OffsetsRequestManager`'s response handlers). The LIST_OFFSETS forwarder
    /// must wake the background task; without that wake the completion waits
    /// for the network poll's own timeout (`MAX_POLL_TIMEOUT_MS`, 5 s) and a
    /// shorter timeout fails every time.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_offsets_query_completes_without_waiting_for_poll_timeout() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = new_consumer(&broker);
        consumer.assign(vec![tp0()]).await.expect("assign");

        broker.answer_list_offsets(Some(ListOffsetsAnswer { error: Errors::None, offset: 90 }));
        assert_eq!(
            HashMap::from([(tp0(), 90)]),
            consumer
                .end_offsets_with_timeout(&[tp0()], Duration::from_secs(1))
                .await
                .expect("end offsets")
        );
        assert_eq!(
            HashMap::from([(tp0(), 90)]),
            consumer
                .beginning_offsets_with_timeout(&[tp0()], Duration::from_secs(1))
                .await
                .expect("beginning offsets")
        );
        consumer.close().await.expect("close");
    }

    /// A manually assigned consumer with a group: the first `poll()` fetches
    /// the committed offset and then the records.
    async fn time_to_first_records_after_assign(retry_backoff_ms: Option<&str>) -> Duration {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        broker.set_committed_offset(50);
        broker.answer_fetch(FetchAnswer { log_first_offset: 1, log_last_offset: 99, offset: 50, count: 5 });
        let mut props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("group.id".to_string(), "first-poll-group".to_string()),
            ("auto.offset.reset".to_string(), "earliest".to_string()),
            // The fake does not answer OffsetCommit; keep auto-commit out of
            // the timing and out of close().
            ("enable.auto.commit".to_string(), "false".to_string()),
        ]);
        if let Some(backoff) = retry_backoff_ms {
            props.insert("retry.backoff.ms".to_string(), backoff.to_string());
            props.insert("retry.backoff.max.ms".to_string(), backoff.to_string());
        }
        let mut consumer = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker");
        consumer.assign(vec![tp0()]).await.expect("assign");
        // Let the metadata and the coordinator lookup complete, so what is
        // timed below is the committed-offset fetch and the FETCH.
        tokio::time::sleep(Duration::from_millis(500)).await;

        let start = std::time::Instant::now();
        let records = consumer.poll(Duration::from_secs(15)).await.expect("poll");
        let took = start.elapsed();
        assert_eq!(1, broker.offset_fetch_requests(), "one OffsetFetch for the committed offset");
        assert_eq!(
            5,
            records.count(),
            "the first poll() returns the records at the committed offset ({took:?})"
        );
        assert_eq!(55, consumer.position(&tp0()).await.expect("position"));
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        took
    }

    /// After a manual `assign`, the first `poll()` returns records within a few round
    /// trips, as Java's does: Java's network thread sends the OffsetFetch that
    /// `updateFetchPositions` queues while processing the `AsyncPollEvent` in
    /// the same `runOnce`, and the FETCH as soon as the offset is applied
    /// (`ApplicationEventProcessor.process(AsyncPollEvent)`,
    /// `OffsetsRequestManager.initWithCommittedOffsetsIfNeeded`,
    /// `FetchRequestManager.createFetchRequests`). Rust queues the OffsetFetch
    /// from the spawned AsyncPoll task, so `CommitRequestManager::fetch_offsets`
    /// must wake the background loop: without that wake the request waited for
    /// the next unrelated wake, here the application's own wake at the start
    /// of each `retry.backoff.ms`-bounded wait for the fetch buffer
    /// (`AsyncKafkaConsumer::poll_for_fetches` → `send_prefetches`), so the
    /// first `poll()` took one `retry.backoff.ms`.
    #[tokio::test(flavor = "multi_thread")]
    async fn first_poll_after_assign_does_not_wait_for_unrelated_wakes() {
        let with_default = time_to_first_records_after_assign(None).await;
        let with_slow_backoff = time_to_first_records_after_assign(Some("2000")).await;
        eprintln!(
            "time to first records: default retry.backoff.ms {with_default:?}, retry.backoff.ms=2000 {with_slow_backoff:?}"
        );
        assert!(
            with_slow_backoff < Duration::from_secs(1),
            "with retry.backoff.ms=2000 the first poll() after assign took {with_slow_backoff:?} to return records \
             (default retry.backoff.ms: {with_default:?}): the OffsetFetch and the FETCH queued by the AsyncPoll \
             task waited for unrelated wakes of the background loop. Java sends each in the ConsumerNetworkThread \
             runOnce that queues it, so the time is a few round trips whatever retry.backoff.ms is"
        );
    }

    /// A closed and dropped consumer frees its state. The offsets manager's
    /// cluster listener, boxed into the consumer's `Metadata`, once held the
    /// manager's shared state, which owns that `Metadata`: an `Arc` cycle that
    /// kept the metadata, the subscription state and the manager allocated for
    /// the life of the process. Java builds the same cycle
    /// (`OffsetsRequestManager#OffsetsRequestManager`) and its garbage collector frees it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_closed_consumer_is_freed() {
        for query_offsets in [false, true] {
            let broker = FakeBroker::start("fake-cluster", TOPIC).await;
            let mut consumer = new_consumer(&broker);
            let (metadata, subscriptions) = consumer.delegate.metadata_and_subscriptions_for_test();
            if query_offsets {
                consumer.assign(vec![tp0()]).await.expect("assign");
                broker.answer_list_offsets(Some(ListOffsetsAnswer { error: Errors::None, offset: 90 }));
                consumer.end_offsets(&[tp0()]).await.expect("end offsets");
            }
            consumer.close().await.expect("close");
            drop(consumer);

            // Spawned tasks holding a clone end shortly after the close.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while (metadata.strong_count() > 0 || subscriptions.strong_count() > 0)
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                (0, 0),
                (metadata.strong_count(), subscriptions.strong_count()),
                "ConsumerMetadata / SubscriptionState still referenced (query_offsets = {query_offsets})"
            );
        }
    }

    /// A closed and dropped group consumer frees its subscription state. The
    /// rebalance metrics' `assigned-partitions` gauge captures it; before the
    /// registry's "count" gauge held the registry weakly, the registry kept
    /// that gauge, and so the state, allocated for the life of the process.
    /// Java's garbage collector frees the same graph.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_closed_group_consumer_is_freed() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("group.id".to_string(), "freed-group".to_string()),
        ]);
        let mut consumer: KafkaConsumer<String, String> = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker");
        let (metadata, subscriptions) = consumer.delegate.metadata_and_subscriptions_for_test();
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_millis(500)))
            .await
            .expect("close");
        drop(consumer);

        // Spawned tasks holding a clone end shortly after the close.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while (metadata.strong_count() > 0 || subscriptions.strong_count() > 0) && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            (0, 0),
            (metadata.strong_count(), subscriptions.strong_count()),
            "ConsumerMetadata / SubscriptionState still referenced"
        );
    }

    /// A listener that captured `consumer.handle()` holds the handle state, and
    /// through it the `SubscriptionState` that stores the listener. `close()`
    /// releases the listener once its last callback has run, so a closed and
    /// dropped consumer frees the listener and the subscription state. A
    /// consumer dropped without `close()` keeps the cycle.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_closed_consumer_frees_a_listener_capturing_the_handle() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;

        use crate::consumer::{ConsumerHandle, ConsumerRebalanceListener};

        struct Sentinel(Arc<AtomicBool>);
        impl Drop for Sentinel {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        struct HandleListener {
            _handle: ConsumerHandle,
            _sentinel: Sentinel,
        }
        #[async_trait]
        impl ConsumerRebalanceListener for HandleListener {
            async fn on_partitions_revoked(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
            async fn on_partitions_assigned(&self, _partitions: &[TopicPartition]) -> Result<(), Error> {
                Ok(())
            }
        }

        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("group.id".to_string(), "listener-group".to_string()),
        ]);
        let mut consumer: KafkaConsumer<String, String> = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker");
        let dropped = Arc::new(AtomicBool::new(false));
        let listener = HandleListener { _handle: consumer.handle(), _sentinel: Sentinel(Arc::clone(&dropped)) };
        consumer
            .subscribe_with_topics_listener(vec![TOPIC.to_string()], Arc::new(listener))
            .await
            .expect("subscribe");
        let (_, subscriptions) = consumer.delegate.metadata_and_subscriptions_for_test();
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::from_millis(500)))
            .await
            .expect("close");
        drop(consumer);

        // Spawned tasks holding a clone end shortly after the close.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while (!dropped.load(Ordering::SeqCst) || subscriptions.strong_count() > 0)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.load(Ordering::SeqCst), "listener still referenced");
        assert_eq!(0, subscriptions.strong_count(), "SubscriptionState still referenced");
    }

    /// A real `KafkaConsumer` against `broker` with the given extra
    /// properties, assigned to `tp0` at offset 0.
    async fn new_assigned_consumer(broker: &FakeBroker, extra: &[(&str, &str)]) -> KafkaConsumer<String, String> {
        let mut props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
        ]);
        props.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let mut consumer: KafkaConsumer<String, String> = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker");
        consumer.assign(vec![tp0()]).await.expect("assign");
        consumer.seek_with_offset(tp0(), 0).await.expect("seek");
        consumer
    }

    /// Polls `consumer` with `poll(100 ms)` for `window`, returning every
    /// error `poll` returned.
    async fn poll_for(consumer: &mut KafkaConsumer<String, String>, window: Duration) -> Vec<Error> {
        let mut errors = Vec::new();
        let until = tokio::time::Instant::now() + window;
        while tokio::time::Instant::now() < until {
            if let Err(e) = consumer.poll(Duration::from_millis(100)).await {
                errors.push(e);
            }
        }
        errors
    }

    /// Kills the leader once a FETCH has reached it, and waits until the
    /// consumer has seen the disconnect (no more fetches are being built).
    async fn kill_leader_after_first_fetch(consumer: &mut KafkaConsumer<String, String>, broker: &FakeBroker) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while broker.fetch_requests() < 1 {
            assert!(tokio::time::Instant::now() < deadline, "No FETCH request sent");
            let _ = consumer.poll(Duration::from_millis(10)).await;
        }
        broker.kill();
        poll_for(consumer, Duration::from_millis(300)).await;
    }

    /// Once the partition leader has gone away and its node is inside its
    /// reconnect backoff, the consumer must not build fetches for it.
    ///
    /// Java's `AbstractFetch.prepareFetchRequests` skips a node for which
    /// `NetworkClientDelegate.isUnavailable(node)` (`connectionFailed(node) &&
    /// connectionDelay(node, now) > 0`) holds, so with a 10 s backoff it builds
    /// none in the second measured here. The Rust consumer used to wire
    /// `is_unavailable = |_| false`: it built a fetch to the dead node on every
    /// background-loop iteration (~400 in this second), each failed at once by
    /// the delegate's disconnect check, which woke the loop again.
    #[tokio::test(flavor = "multi_thread")]
    async fn fetch_skips_dead_leader_in_reconnect_backoff() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer = new_assigned_consumer(
            &broker,
            &[("reconnect.backoff.ms", "10000"), ("reconnect.backoff.max.ms", "10000")],
        )
        .await;
        kill_leader_after_first_fetch(&mut consumer, &broker).await;

        let before = consumer
            .delegate
            .fetch_requests_built_for_test(crate::test_fake_broker::FAKE_BROKER_NODE_ID);
        poll_for(&mut consumer, Duration::from_millis(1000)).await;
        let built = consumer
            .delegate
            .fetch_requests_built_for_test(crate::test_fake_broker::FAKE_BROKER_NODE_ID)
            - before;
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        assert!(
            built <= 1,
            "{built} FETCH requests were built in 1 s for node 0, which is disconnected and inside its 10 s \
             reconnect backoff; Java's AbstractFetch.prepareFetchRequests skips it because \
             NetworkClientDelegate.isUnavailable(node) = connectionFailed(node) && connectionDelay(node, now) > 0"
        );
    }

    /// The other side of [`fetch_skips_dead_leader_in_reconnect_backoff`]:
    /// with a short reconnect backoff the consumer keeps trying the dead
    /// leader, about once per backoff (each fetch it builds starts a
    /// reconnect, which is refused and starts the next backoff), rather than
    /// giving up on the node or building one per loop iteration.
    #[tokio::test(flavor = "multi_thread")]
    async fn fetch_retries_dead_leader_once_reconnect_backoff_elapses() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let mut consumer =
            new_assigned_consumer(&broker, &[("reconnect.backoff.ms", "200"), ("reconnect.backoff.max.ms", "200")])
                .await;
        kill_leader_after_first_fetch(&mut consumer, &broker).await;

        let before = consumer
            .delegate
            .fetch_requests_built_for_test(crate::test_fake_broker::FAKE_BROKER_NODE_ID);
        poll_for(&mut consumer, Duration::from_millis(2000)).await;
        let built = consumer
            .delegate
            .fetch_requests_built_for_test(crate::test_fake_broker::FAKE_BROKER_NODE_ID)
            - before;
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        assert!(
            (2..=40).contains(&built),
            "{built} FETCH requests were built in 2 s for node 0 with a 200 ms reconnect backoff; Java builds about \
             one per elapsed backoff (isUnavailable(node) is false once connectionDelay(node, now) is 0)"
        );
    }

    /// The connection to the partition leader fails SASL authentication
    /// (metadata came from a bootstrap connection that authenticated), so
    /// `poll()` must keep reporting the authentication failure.
    ///
    /// Java's `AbstractFetch.prepareFetchRequests` calls
    /// `maybeThrowAuthFailure(node)` for an unavailable node, which rethrows
    /// `NetworkClient.authenticationException(node)`; `createFetchRequests`
    /// fails, `ApplicationEventProcessor.process(AsyncPollEvent)` completes the
    /// poll event with it and `AsyncKafkaConsumer.poll` throws it. Against this
    /// fake broker the 4.3.1 jar threw `UnsupportedSaslMechanismException` from
    /// 26 of 55 `poll(100 ms)` calls in 3 s. The Rust consumer used to wire
    /// `maybe_auth = |_| Ok(())` and reported it once.
    #[tokio::test(flavor = "multi_thread")]
    async fn poll_reports_cached_auth_failure_of_leader() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        broker.accept_sasl_handshakes(1);
        let mut consumer = new_assigned_consumer(
            &broker,
            &[
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "PLAIN"),
                (
                    "sasl.jaas.config",
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";",
                ),
                ("reconnect.backoff.ms", "10000"),
                ("reconnect.backoff.max.ms", "10000"),
            ],
        )
        .await;

        let errors = poll_for(&mut consumer, Duration::from_millis(3000)).await;
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
        println!("poll errors: {} (first: {:?})", errors.len(), errors.first());
        assert_eq!(
            0,
            broker.fetch_requests(),
            "the leader never authenticated, so no FETCH reached it"
        );
        assert!(
            errors.iter().all(|e| e.is_authentication_error()),
            "every poll error is the leader's authentication failure: {errors:?}"
        );
        assert!(
            errors.len() >= 10,
            "poll() reported the leader's cached authentication failure {} times in 3 s of poll(100 ms); Java's \
             AbstractFetch.prepareFetchRequests rethrows NetworkClient.authenticationException(node) on every \
             fetch round, so 4.3.1 threw it from about every other poll (26 of 55)",
            errors.len()
        );
    }

    /// `KafkaConsumer` can move to another task but not be shared between
    /// tasks, as Java's `KafkaConsumer` is single-threaded and enforces it at
    /// run time with `acquire()` (`consumer-threading.md` §2). The compiler
    /// enforces it here, through the `!Sync` marker.
    #[test]
    fn kafka_consumer_is_send_and_not_sync() {
        assert!(is_send!(KafkaConsumer<String, String>));
        assert!(!is_sync!(KafkaConsumer<String, String>));
    }

    /// The handle is the one consumer value that may be shared between tasks:
    /// it is what a listener or another task uses to call `wakeup()`.
    #[test]
    fn consumer_handle_is_send_and_sync() {
        assert!(is_send!(ConsumerHandle));
        assert!(is_sync!(ConsumerHandle));
    }

    /// What [`InterruptingDeserializer`] does on each call.
    #[derive(Clone)]
    enum OnDeserialize {
        /// Cancels the token on the first call and waits a little, as a C
        /// deserializer that is running when its call is cancelled.
        Cancel(tokio_util::sync::CancellationToken),
        /// Reports an interrupt, as a C deserializer that saw the cancel.
        ReportInterrupt,
    }

    /// A value deserializer standing for a C one, for the interrupt tests.
    struct InterruptingDeserializer {
        on_call: OnDeserialize,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Deserializer<String> for InterruptingDeserializer {
        async fn deserialize(&self, _topic: &str, data: &[u8]) -> Result<String, Error> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match &self.on_call {
                OnDeserialize::Cancel(token) => {
                    if call == 0 {
                        token.cancel();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok(String::from_utf8_lossy(data).into_owned())
                },
                OnDeserialize::ReportInterrupt => Err(Error::Interrupt(crate::common::errors::InterruptError::new(
                    "stopped for the cancel",
                ))),
            }
        }
    }

    /// A consumer of [`tp0`] at offset 50 whose value deserializer does
    /// `on_call`, against `broker`, which answers the next fetch with 5
    /// records when `records` is set.
    async fn interrupting_consumer(
        broker: &FakeBroker,
        on_call: OnDeserialize,
        calls: &Arc<std::sync::atomic::AtomicUsize>,
    ) -> KafkaConsumer<String, String> {
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("auto.offset.reset".to_string(), "earliest".to_string()),
        ]);
        let mut consumer = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            InterruptingDeserializer { on_call, calls: Arc::clone(calls) },
        )
        .expect("constructs against the fake broker");
        consumer.assign(vec![tp0()]).await.expect("assign");
        consumer.seek_with_offset(tp0(), 50).await.expect("seek");
        consumer
    }

    /// Nothing after Java's `FetchBuffer#awaitWakeup` checks the interrupt:
    /// a `poll` cancelled while it deserializes returns its records, and the
    /// next one stops at its wait for fetched data.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_poll_interrupted_while_deserializing_returns_its_records() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        broker.answer_fetch(FetchAnswer { log_first_offset: 1, log_last_offset: 99, offset: 50, count: 5 });
        let token = tokio_util::sync::CancellationToken::new();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut consumer = interrupting_consumer(&broker, OnDeserialize::Cancel(token.clone()), &calls).await;
        let records = thread_interrupt::scope(token.clone(), "interrupted", consumer.poll(Duration::from_secs(15)))
            .await
            .expect("the poll returns its records");
        assert_eq!(5, records.count());
        assert_eq!(5, calls.load(std::sync::atomic::Ordering::SeqCst), "every record deserialized");
        assert!(token.is_cancelled());
        assert_eq!(55, consumer.position(&tp0()).await.expect("position"));

        let started = std::time::Instant::now();
        let error = thread_interrupt::scope(token, "interrupted", consumer.poll(Duration::from_secs(15)))
            .await
            .expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "Interrupted waiting for results from fetching records");
        assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
    }

    /// A deserializer that reports an interrupt fails the `poll` with a
    /// `RecordDeserializationError` whose cause is the interrupt, the
    /// position left on that record, as `CompletedFetch#parseRecord` wraps
    /// any `RuntimeException`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_deserializer_reporting_an_interrupt_fails_the_poll_on_its_record() {
        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        broker.answer_fetch(FetchAnswer { log_first_offset: 1, log_last_offset: 99, offset: 50, count: 5 });
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut consumer = interrupting_consumer(&broker, OnDeserialize::ReportInterrupt, &calls).await;
        let deadline = tokio::time::Instant::now() + WAIT;
        let error = loop {
            assert!(tokio::time::Instant::now() < deadline, "no record was fetched");
            match consumer.poll(Duration::from_millis(100)).await {
                Ok(records) => assert!(records.is_empty()),
                Err(error) => break error,
            }
        };
        let Error::RecordDeserialization(error) = &error else {
            panic!("a RecordDeserializationError: {error:?}");
        };
        let source = error.source().expect("the deserializer's error");
        assert!(source.is_interrupt_error(), "{source:?}");
        assert_eq!(source.message(), "stopped for the cancel");
        assert_eq!(50, error.offset());
        assert_eq!(50, consumer.position(&tp0()).await.expect("position"), "left on that record");
        consumer
            .close_with_options(CloseOptions::new_with_timeout(Duration::ZERO))
            .await
            .expect("close");
    }

    /// Java's `ConsumerUtils#getResult` is an interrupt point: a `commitSync` waiting for an
    /// unanswered OffsetCommit stops with an `InterruptError`; a `close` records it at its first
    /// such wait (the pending asynchronous commit's), goes on, its later waits stopping at once
    /// (the interrupt status stays set) until `ConsumerNetworkThread#closeInternal`'s join, which
    /// stops waiting and clears it, and throws it unwrapped (`AsyncKafkaConsumer#close`). So it
    /// returns at the interrupt, not at its timeout.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupt_stops_a_wait_on_the_background_task_and_a_close_records_it() {
        /// Runs `op` with an interrupt cancelled 100 ms in, and how long it took.
        async fn interrupted<F: std::future::Future>(op: F) -> (F::Output, Duration) {
            let token = tokio_util::sync::CancellationToken::new();
            let cancel = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                cancel.cancel();
            });
            let started = std::time::Instant::now();
            let output = thread_interrupt::scope(token, "interrupted", op).await;
            (output, started.elapsed())
        }

        let broker = FakeBroker::start("fake-cluster", TOPIC).await;
        let props = HashMap::from([
            ("bootstrap.servers".to_string(), broker.bootstrap()),
            ("group.protocol".to_string(), "consumer".to_string()),
            ("group.id".to_string(), "interrupted-group".to_string()),
            ("enable.auto.commit".to_string(), "false".to_string()),
        ]);
        let mut consumer = KafkaConsumer::new(
            ConsumerConfig::new(&props).expect("config validates"),
            StringDeserializer,
            StringDeserializer,
        )
        .expect("constructs against the fake broker");
        consumer.assign(vec![tp0()]).await.expect("assign");
        let offsets = HashMap::from([(tp0(), OffsetAndMetadata::new(50).expect("valid offset"))]);

        // The fake broker never answers an OffsetCommit.
        let (committed, took) = interrupted(consumer.commit_sync_with_offsets(offsets.clone())).await;
        let error = committed.expect_err("interrupted");
        assert!(error.is_interrupt_error(), "{error:?}");
        assert_eq!(error.message(), "interrupted");
        assert!(took < Duration::from_secs(10), "{took:?}");

        let callback = crate::consumer::offset_commit_callback::new(|_, _| Ok(()));
        consumer
            .commit_async_with_offsets_callback(offsets, Arc::new(callback))
            .await
            .expect("submitted");
        let (closed, took) =
            interrupted(consumer.close_with_options(CloseOptions::new_with_timeout(Duration::from_secs(10)))).await;
        let error = closed.expect_err("the recorded interrupt");
        assert!(error.is_interrupt_error(), "unwrapped, as Java's close throws it: {error:?}");
        assert_eq!(error.message(), "interrupted");
        assert!(
            took < Duration::from_secs(3),
            "returned at the interrupt, not the timeout: {took:?}"
        );
        let error = consumer.current_lag(&tp0()).await.expect_err("closed");
        assert_eq!("This consumer has already been closed.", error.message());
    }
}
