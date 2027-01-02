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

//! A key/value pair received from Kafka.
//!
//! Translated from `org.apache.kafka.clients.consumer.ConsumerRecord`.

use crate::common::Error;
use std::fmt;
use std::sync::Arc;

use crate::common::header::RecordHeaders;
use crate::common::record::TimestampType;

/// A key/value pair to be received from Kafka. This also consists of a topic
/// name and a partition number from which the record is being received, an
/// offset that points to the record in a Kafka partition, and a timestamp as
/// marked by the corresponding `ProducerRecord`.
///
/// # Translation notes
///
/// Java's record is not thread-safe because `headers()` hands out a mutable
/// collection; here it hands out a shared reference, so the borrow rules make
/// concurrent reads safe.
///
/// The keys and values of a fetched record's headers are views of the fetched
/// data, where Java copies them on first read. A record with headers that is
/// kept holds that data alive: the fetch response it came in, or, for a
/// compressed batch, the buffer the record was decompressed into. To keep
/// headers for long, copy the ones you need.
// The `topic` is an `Arc<str>` shared cheaply across all records from the same
// topic-partition (consumer-threading.md §27). The headers of a fetched record
// are one slice of its encoded header section, read on first access (§27).
#[derive(Clone)]
#[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord")]
pub struct ConsumerRecord<K, V> {
    topic: Arc<str>,
    partition: i32,
    offset: i64,
    timestamp: i64,
    timestamp_type: TimestampType,
    serialized_key_size: i32,
    serialized_value_size: i32,
    headers: RecordHeaders,
    key: Option<K>,
    value: Option<V>,
    leader_epoch: Option<i32>,
    delivery_count: Option<i16>,
}

/// The parameters of [`ConsumerRecord::with_options`], built with
/// [`ConsumerRecordOptionsBuilder`]: `topic`, `partition`, `offset`, `key` and
/// `value` are mandatory.
// Every parameter of Java's widest `ConsumerRecord` constructor. It differs from
// the overload group's intersection `{topic, partition, offset, key, value}` by
// seven parameters, so the naming rule makes this struct the method's only
// parameter, carrying the intersection's own too (DoD #7). It deliberately has
// no `Default`: the mandatory five are what even Java's narrowest constructor
// `ConsumerRecord(String, int, long, K, V)` takes from its caller.
#[non_exhaustive]
#[derive(Clone, Debug)]
// the options of ConsumerRecord's constructor overloads (CLAUDE.md §2)
#[doc(alias = "rust-only")]
pub struct ConsumerRecordOptions<K, V> {
    // The topic this record is received from. Java's `topic`.
    pub(crate) topic: Arc<str>,
    // The partition of the topic this record is received from. Java's
    // `partition`.
    pub(crate) partition: i32,
    // The offset of this record in the corresponding Kafka partition.
    // Java's `offset`.
    pub(crate) offset: i64,
    // The timestamp of the record. Java's `timestamp`; starts as
    // [`ConsumerRecord::NO_TIMESTAMP`], as in `ConsumerRecord(String, int, long, K, V)`.
    pub(crate) timestamp: i64,
    // The timestamp type of the record. Java's `timestampType`; starts as
    // [`TimestampType::NoTimestampType`], as in `ConsumerRecord(String, int, long, K, V)`.
    pub(crate) timestamp_type: TimestampType,
    // The length of the serialized key. Java's `serializedKeySize`; starts
    // as [`ConsumerRecord::NULL_SIZE`], as in `ConsumerRecord(String, int, long, K, V)`.
    pub(crate) serialized_key_size: i32,
    // The length of the serialized value. Java's `serializedValueSize`;
    // starts as [`ConsumerRecord::NULL_SIZE`], as in `ConsumerRecord(String, int, long, K, V)`.
    pub(crate) serialized_value_size: i32,
    // The key of the record, if one exists. Java's `key`.
    pub(crate) key: Option<K>,
    // The record contents. Java's `value`.
    pub(crate) value: Option<V>,
    // The headers of the record. Java's `headers`; starts empty, as in the narrowest
    // constructor (`new RecordHeaders()`).
    pub(crate) headers: RecordHeaders,
    // The leader epoch, if available. Java's `leaderEpoch`; starts as
    // `None`, as in `ConsumerRecord(String, int, long, K, V)` (`Optional.empty()`).
    pub(crate) leader_epoch: Option<i32>,
    // The delivery count, if available. Java's `deliveryCount`; starts as
    // `None`, as in the narrower constructors (`Optional.empty()`).
    pub(crate) delivery_count: Option<i16>,
}

/// Fluent builder for [`ConsumerRecordOptions`]: every parameter has a setter,
/// and [`Self::build`] checks that the mandatory ones were set.
#[derive(Debug)]
// builds ConsumerRecordOptions (CLAUDE.md §2)
#[doc(alias = "rust-only")]
pub struct ConsumerRecordOptionsBuilder<K, V> {
    topic: Option<Arc<str>>,
    partition: Option<i32>,
    offset: Option<i64>,
    timestamp: i64,
    timestamp_type: TimestampType,
    serialized_key_size: i32,
    serialized_value_size: i32,
    key: Option<Option<K>>,
    value: Option<Option<V>>,
    headers: RecordHeaders,
    leader_epoch: Option<i32>,
    delivery_count: Option<i16>,
}

impl<K, V> Default for ConsumerRecordOptionsBuilder<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> ConsumerRecordOptionsBuilder<K, V> {
    /// Creates a builder with every mandatory parameter unset and every other
    /// parameter at the value Java passes on the caller's behalf.
    ///
    /// # Returns
    ///
    /// The new builder.
    pub fn new() -> Self {
        Self {
            topic: None,
            partition: None,
            offset: None,
            timestamp: ConsumerRecord::<K, V>::NO_TIMESTAMP,
            timestamp_type: TimestampType::NoTimestampType,
            serialized_key_size: ConsumerRecord::<K, V>::NULL_SIZE,
            serialized_value_size: ConsumerRecord::<K, V>::NULL_SIZE,
            key: None,
            value: None,
            headers: RecordHeaders::new(),
            leader_epoch: None,
            delivery_count: None,
        }
    }

    /// Sets `ConsumerRecordOptions::topic`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic this record is received from
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_topic(mut self, topic: impl Into<Arc<str>>) -> Self {
        self.topic = Some(topic.into());
        self
    }
    /// Sets `ConsumerRecordOptions::partition`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `partition` - The partition of the topic this record is received from
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }
    /// Sets `ConsumerRecordOptions::offset`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `offset` - The offset of this record in the corresponding Kafka partition
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_offset(mut self, offset: i64) -> Self {
        self.offset = Some(offset);
        self
    }
    /// Sets `ConsumerRecordOptions::timestamp`.
    ///
    /// # Arguments
    ///
    /// - `timestamp` - The timestamp of the record.
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_timestamp(mut self, timestamp: i64) -> Self {
        self.timestamp = timestamp;
        self
    }
    /// Sets `ConsumerRecordOptions::timestamp_type`.
    ///
    /// # Arguments
    ///
    /// - `timestamp_type` - The timestamp type
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_timestamp_type(mut self, timestamp_type: TimestampType) -> Self {
        self.timestamp_type = timestamp_type;
        self
    }
    /// Sets `ConsumerRecordOptions::serialized_key_size`.
    ///
    /// # Arguments
    ///
    /// - `serialized_key_size` - The length of the serialized key
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_serialized_key_size(mut self, serialized_key_size: i32) -> Self {
        self.serialized_key_size = serialized_key_size;
        self
    }
    /// Sets `ConsumerRecordOptions::serialized_value_size`.
    ///
    /// # Arguments
    ///
    /// - `serialized_value_size` - The length of the serialized value
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_serialized_value_size(mut self, serialized_value_size: i32) -> Self {
        self.serialized_value_size = serialized_value_size;
        self
    }
    /// Sets `ConsumerRecordOptions::key`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `key` - The key of the record, if one exists (`None` is allowed)
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_key(mut self, key: Option<K>) -> Self {
        self.key = Some(key);
        self
    }
    /// Sets `ConsumerRecordOptions::value`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `value` - The record contents
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_value(mut self, value: Option<V>) -> Self {
        self.value = Some(value);
        self
    }
    /// Sets `ConsumerRecordOptions::headers`.
    ///
    /// # Arguments
    ///
    /// - `headers` - The headers of the record
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_headers(mut self, headers: RecordHeaders) -> Self {
        self.headers = headers;
        self
    }
    /// Sets `ConsumerRecordOptions::leader_epoch`.
    ///
    /// # Arguments
    ///
    /// - `leader_epoch` - Optional leader epoch of the record (may be empty for legacy record formats)
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_leader_epoch(mut self, leader_epoch: Option<i32>) -> Self {
        self.leader_epoch = leader_epoch;
        self
    }
    /// Sets `ConsumerRecordOptions::delivery_count`.
    ///
    /// # Arguments
    ///
    /// - `delivery_count` - Optional delivery count of the record (may be empty when deliveries not counted)
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_delivery_count(mut self, delivery_count: Option<i16>) -> Self {
        self.delivery_count = delivery_count;
        self
    }

    /// Returns the built options.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_argument_error` naming the first of `topic`,
    ///   `partition`, `offset`, `key` and `value` that was not set.
    // The mandatory parameters are validated here rather than being named in
    // the constructor, so a later Java version that makes one of them optional
    // changes the set this accepts instead of adding a second constructor.
    pub fn build(self) -> Result<ConsumerRecordOptions<K, V>, Error> {
        Ok(ConsumerRecordOptions {
            topic: self.topic.ok_or_else(|| Self::missing("topic"))?,
            partition: self.partition.ok_or_else(|| Self::missing("partition"))?,
            offset: self.offset.ok_or_else(|| Self::missing("offset"))?,
            timestamp: self.timestamp,
            timestamp_type: self.timestamp_type,
            serialized_key_size: self.serialized_key_size,
            serialized_value_size: self.serialized_value_size,
            key: self.key.ok_or_else(|| Self::missing("key"))?,
            value: self.value.ok_or_else(|| Self::missing("value"))?,
            headers: self.headers,
            leader_epoch: self.leader_epoch,
            delivery_count: self.delivery_count,
        })
    }

    /// Builds the error naming a mandatory parameter
    /// [`Self::build`] found unset.
    fn missing(parameter: &str) -> Error {
        Error::local_illegal_argument(format!(
            "ConsumerRecordOptionsBuilder::build: mandatory parameter `{parameter}` was not set"
        ))
    }
}

impl<K, V> ConsumerRecord<K, V> {
    /// Sentinel value indicating no timestamp is associated with a record.
    // Java's `RecordBatch.NO_TIMESTAMP`, referenced via `ConsumerRecord.NO_TIMESTAMP`.
    pub const NO_TIMESTAMP: i64 = -1;

    /// Sentinel value used for `serialized_key_size` / `serialized_value_size`
    /// when the key/value is `None`.
    pub const NULL_SIZE: i32 = -1;

    /// Creates a record to be received from a specified topic and partition
    /// (provided for compatibility with Kafka 0.9 before the message format
    /// supported timestamps and before serialized metadata were exposed).
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic this record is received from
    /// - `partition` - The partition of the topic this record is received from
    /// - `offset` - The offset of this record in the corresponding Kafka partition
    /// - `key` - The key of the record, if one exists (`None` is allowed)
    /// - `value` - The record contents
    ///
    /// # Returns
    ///
    /// The new `ConsumerRecord`.
    // `{topic, partition, offset, key, value}` is the intersection across the
    // three constructors, so this one owns the plain name (CLAUDE.md §2).
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#ConsumerRecord")]
    pub fn new(topic: impl Into<Arc<str>>, partition: i32, offset: i64, key: Option<K>, value: Option<V>) -> Self {
        Self::with_options(
            ConsumerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_partition(partition)
                .set_offset(offset)
                .set_key(key)
                .set_value(value)
                .build()
                .expect("ConsumerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Creates a record to be received from a specified topic and partition.
    ///
    /// # Arguments
    ///
    /// - `options` - The topic, partition, offset, timestamp, timestamp type,
    ///   serialized key and value sizes, key, value, headers, leader epoch and
    ///   delivery count of the record
    ///
    /// # Returns
    ///
    /// The new `ConsumerRecord`.
    // Java's 11-arg constructor (without `deliveryCount`) is not a separate Rust
    // method: its body is this one with `deliveryCount = Optional.empty()`, and
    // both derive the same name `with_options`. Callers get it by leaving
    // `delivery_count` unset.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#ConsumerRecord")]
    pub fn with_options(options: ConsumerRecordOptions<K, V>) -> Self {
        // Java validates `topic != null` and `headers != null`; both are
        // type-system invariants in Rust (Arc<str> and RecordHeaders).
        let ConsumerRecordOptions {
            topic,
            partition,
            offset,
            timestamp,
            timestamp_type,
            serialized_key_size,
            serialized_value_size,
            key,
            value,
            headers,
            leader_epoch,
            delivery_count,
        } = options;
        Self {
            topic,
            partition,
            offset,
            timestamp,
            timestamp_type,
            serialized_key_size,
            serialized_value_size,
            headers,
            key,
            value,
            leader_epoch,
            delivery_count,
        }
    }

    /// Returns the topic this record is received from.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#topic")]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Returns the partition from which this record is received.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#partition")]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Returns the position of this record in the corresponding Kafka partition.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#offset")]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Returns the timestamp of this record, in milliseconds elapsed since unix
    /// epoch.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#timestamp")]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Returns the timestamp type of this record.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#timestampType")]
    pub fn timestamp_type(&self) -> TimestampType {
        self.timestamp_type
    }

    /// Returns the size of the serialized, uncompressed key in bytes. If key is
    /// `None`, the returned size is -1.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#serializedKeySize")]
    pub fn serialized_key_size(&self) -> i32 {
        self.serialized_key_size
    }

    /// Returns the size of the serialized, uncompressed value in bytes. If value
    /// is `None`, the returned size is -1.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#serializedValueSize")]
    pub fn serialized_value_size(&self) -> i32 {
        self.serialized_value_size
    }

    /// Returns the key (or `None` if no key is specified).
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#key")]
    pub fn key(&self) -> Option<&K> {
        self.key.as_ref()
    }

    /// Returns the value.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#value")]
    pub fn value(&self) -> Option<&V> {
        self.value.as_ref()
    }

    /// Returns the headers.
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#headers")]
    pub fn headers(&self) -> &RecordHeaders {
        &self.headers
    }

    /// Get the leader epoch for the record if available.
    ///
    /// # Returns
    ///
    /// the leader epoch or empty for legacy record formats
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#leaderEpoch")]
    pub fn leader_epoch(&self) -> Option<i32> {
        self.leader_epoch
    }

    /// Get the delivery count for the record if available.
    ///
    /// Deliveries are counted for records delivered by share groups.
    ///
    /// # Returns
    ///
    /// the delivery count or empty when deliveries not counted
    #[doc(alias = "org.apache.kafka.clients.consumer.ConsumerRecord#deliveryCount")]
    pub fn delivery_count(&self) -> Option<i16> {
        self.delivery_count
    }
}

impl<K, V> fmt::Debug for ConsumerRecord<K, V>
where
    K: fmt::Debug,
    V: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerRecord")
            .field("topic", &&*self.topic)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("timestamp", &self.timestamp)
            .field("timestamp_type", &self.timestamp_type)
            .field("serialized_key_size", &self.serialized_key_size)
            .field("serialized_value_size", &self.serialized_value_size)
            .field("headers", &self.headers)
            .field("key", &self.key)
            .field("value", &self.value)
            .field("leader_epoch", &self.leader_epoch)
            .field("delivery_count", &self.delivery_count)
            .finish()
    }
}

impl<K, V> fmt::Display for ConsumerRecord<K, V>
where
    K: fmt::Debug,
    V: fmt::Debug,
{
    // Matches Java's `toString()`:
    //
    // ```text
    // ConsumerRecord(topic = T, partition = P, leaderEpoch = E, offset = O, TS_TYPE = TS,
    //   deliveryCount = D, serialized key size = SKS, serialized value size = SVS,
    //   headers = H, key = K, value = V)
    // ```
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let leader_epoch_str = match self.leader_epoch {
            Some(e) => e.to_string(),
            None => "null".to_string(),
        };
        let delivery_count_str = match self.delivery_count {
            Some(d) => d.to_string(),
            None => "null".to_string(),
        };
        let key_str = match &self.key {
            Some(k) => format!("{:?}", k),
            None => "null".to_string(),
        };
        let value_str = match &self.value {
            Some(v) => format!("{:?}", v),
            None => "null".to_string(),
        };
        write!(
            f,
            "ConsumerRecord(topic = {}, partition = {}, leaderEpoch = {}, offset = {}, {} = {}, deliveryCount = {}, serialized key size = {}, serialized value size = {}, headers = {}, key = {}, value = {})",
            self.topic,
            self.partition,
            leader_epoch_str,
            self.offset,
            self.timestamp_type,
            self.timestamp,
            delivery_count_str,
            self.serialized_key_size,
            self.serialized_value_size,
            self.headers,
            key_str,
            value_str
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CLAUDE.md §2: the mandatory parameters are validated in
    /// [`ConsumerRecordOptionsBuilder::build`], not named in the constructor, so a
    /// builder left untouched panics naming the first one it finds unset.
    #[test]
    fn consumer_record_options_builder_build_errors_when_no_mandatory_parameter_is_set() {
        let Err(error) = ConsumerRecordOptionsBuilder::<i32, i32>::new().build() else {
            panic!("build must reject the unset mandatory parameter");
        };
        assert!(matches!(error, Error::LocalIllegalArgument(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "ConsumerRecordOptionsBuilder::build: mandatory parameter `topic` was not set"
        );
    }
}
