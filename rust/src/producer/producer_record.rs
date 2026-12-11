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

//! A key/value pair to be sent to Kafka.
//!
//! Translated from `org.apache.kafka.clients.producer.ProducerRecord`.

use crate::common::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;

use crate::common::LocalIllegalArgumentError;
use crate::common::header::RecordHeaders;

/// A key/value pair to be sent to Kafka. This consists of a topic name to which the record
/// is being sent, an optional partition number, and an optional key and value.
///
/// If a valid partition number is specified that partition will be used when sending the
/// record. If no partition is specified but a key is present a partition will be chosen
/// using a hash of the key. If neither key nor partition is present a partition will be
/// assigned in a round-robin fashion. Note that partition numbers are 0-indexed.
///
/// The record also has an associated timestamp. If the user did not provide a timestamp,
/// the producer will stamp the record with its current time. The timestamp eventually
/// used by Kafka depends on the timestamp type configured for the topic.
///
/// - If the topic is configured to use `CreateTime`, the timestamp in the producer record
///   will be used by the broker.
/// - If the topic is configured to use `LogAppendTime`, the timestamp in the producer
///   record will be overwritten by the broker with the broker local time when it appends
///   the message to its log.
///
/// In either case, the timestamp that has actually been used will be returned to the user
/// in [`RecordMetadata`](super::RecordMetadata).
#[derive(Clone, Debug)]
#[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord")]
pub struct ProducerRecord<K, V> {
    topic: RecordTopic,
    partition: Option<i32>,
    headers: RecordHeaders,
    key: Option<K>,
    value: Option<V>,
    timestamp: Option<i64>,
}

/// The parameters of Java's widest `ProducerRecord` constructor
/// (`ProducerRecord(String, Integer, Long, K, V, Iterable<Header>)`,
/// `ProducerRecord#ProducerRecord`).
///
/// This struct has **no Java counterpart**. It exists because a method taking
/// more than three parameters beyond the overload group's intersection takes a
/// single options struct instead: that constructor
/// differs from the group's intersection `{topic, value}` by four parameters
/// — `partition`, `timestamp`, `key`, `headers` — so this
/// struct becomes the method's *only* parameter, carrying every Java
/// parameter including the intersection's own.
///
/// It deliberately has **no** `Default`. `topic` and `value` are what even
/// Java's narrowest constructor (`ProducerRecord#ProducerRecord(String,Object)`) takes from its caller, so neither has
/// a Java-derived default — and a synthesised empty topic would silently send
/// the record nowhere. Construct it with [`ProducerRecordOptionsBuilder::new`]
/// and set them: [`ProducerRecordOptionsBuilder::build`] returns an error if any of `topic`, `value` was not set.
#[non_exhaustive]
#[derive(Debug, Clone)]
// the options of ProducerRecord's constructor overloads (CLAUDE.md §2)
#[doc(alias = "rust-only")]
pub struct ProducerRecordOptions<K, V> {
    /// The topic the record will be appended to. Java's `topic`.
    pub(crate) topic: String,
    /// The partition to which the record should be sent. Java's `partition`.
    /// Starts as `None`, as in `ProducerRecord(topic, value)`.
    pub(crate) partition: Option<i32>,
    /// The timestamp of the record, in milliseconds since epoch. If `None`,
    /// the producer will assign the timestamp using the system clock. Java's
    /// `timestamp`; starts as `None`, as in `ProducerRecord(topic, value)`.
    pub(crate) timestamp: Option<i64>,
    /// The key that will be included in the record. Java's `key`. Starts as
    /// `None`, as in `ProducerRecord(topic, value)`.
    pub(crate) key: Option<K>,
    /// The record contents. Java's `value`.
    pub(crate) value: Option<V>,
    /// The headers that will be included in the record. Java's `headers`.
    /// Starts as `None`, as in `ProducerRecord(topic, value)`.
    pub(crate) headers: Option<RecordHeaders>,
}

/// Fluent builder for [`ProducerRecordOptions`].
///
/// [`Self::new`] takes no parameters, every parameter has a fluent setter, and
/// [`Self::build`] validates the mandatory ones — returning
/// [`Error::LocalIllegalArgument`] if they were not set. Like
/// [`ProducerRecordOptions`] it has no Java counterpart.
#[derive(Debug)]
// builds ProducerRecordOptions (CLAUDE.md §2)
#[doc(alias = "rust-only")]
pub struct ProducerRecordOptionsBuilder<K, V> {
    topic: Option<String>,
    partition: Option<i32>,
    timestamp: Option<i64>,
    key: Option<K>,
    value: Option<Option<V>>,
    headers: Option<RecordHeaders>,
}

impl<K, V> Default for ProducerRecordOptionsBuilder<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> ProducerRecordOptionsBuilder<K, V> {
    /// Creates a builder with every mandatory parameter unset and every other
    /// parameter at the value Java passes on the caller's behalf.
    pub fn new() -> Self {
        Self {
            topic: None,
            partition: None,
            timestamp: None,
            key: None,
            value: None,
            headers: None,
        }
    }

    /// Sets `ProducerRecordOptions::topic`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `topic` - the topic the record will be appended to
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_topic(mut self, topic: String) -> Self {
        self.topic = Some(topic);
        self
    }
    /// Sets `ProducerRecordOptions::partition`.
    ///
    /// # Arguments
    ///
    /// - `partition` - the partition to which the record should be sent
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_partition(mut self, partition: Option<i32>) -> Self {
        self.partition = partition;
        self
    }
    /// Sets `ProducerRecordOptions::timestamp`.
    ///
    /// # Arguments
    ///
    /// - `timestamp` - the timestamp of the record, in milliseconds since epoch
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_timestamp(mut self, timestamp: Option<i64>) -> Self {
        self.timestamp = timestamp;
        self
    }
    /// Sets `ProducerRecordOptions::key`.
    ///
    /// # Arguments
    ///
    /// - `key` - the key that will be included in the record
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_key(mut self, key: Option<K>) -> Self {
        self.key = key;
        self
    }
    /// Sets `ProducerRecordOptions::value`, a mandatory parameter: [`Self::build`]
    /// returns an error if it was not set.
    ///
    /// # Arguments
    ///
    /// - `value` - the record contents
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_value(mut self, value: Option<V>) -> Self {
        self.value = Some(value);
        self
    }
    /// Sets `ProducerRecordOptions::headers`.
    ///
    /// # Arguments
    ///
    /// - `headers` - the headers that will be included in the record
    ///
    /// # Returns
    ///
    /// This builder.
    pub fn set_headers(mut self, headers: Option<RecordHeaders>) -> Self {
        self.headers = headers;
        self
    }

    /// Returns the built options.
    ///
    /// The mandatory parameters are validated here rather than
    /// being named in the constructor, so a later Java version that makes one of
    /// them optional changes the set this accepts instead of adding a second
    /// constructor. Today there is one mandatory set: `topic`, `value`.
    ///
    /// # Errors
    ///
    /// - `Error::is_local_illegal_argument_error`, naming the first parameter
    ///   of that set which was not given a setter call. Only presence is
    ///   checked here; semantic validation belongs to the method the options
    ///   are passed to.
    pub fn build(self) -> Result<ProducerRecordOptions<K, V>, Error> {
        Ok(ProducerRecordOptions {
            topic: self.topic.ok_or_else(|| Self::missing("topic"))?,
            partition: self.partition,
            timestamp: self.timestamp,
            key: self.key,
            value: self.value.ok_or_else(|| Self::missing("value"))?,
            headers: self.headers,
        })
    }

    /// Builds the [`Error::LocalIllegalArgument`] naming a mandatory parameter
    /// [`Self::build`] found unset.
    fn missing(parameter: &str) -> Error {
        Error::local_illegal_argument(format!(
            "ProducerRecordOptionsBuilder::build: mandatory parameter `{parameter}` was not set"
        ))
    }
}

impl<K, V> ProducerRecord<K, V> {
    /// Creates a record with a specified timestamp to be sent to a specified topic and
    /// partition
    ///
    /// # Arguments
    ///
    /// - `options` - The topic the record will be appended to, the partition
    ///   to which the record should be sent, the timestamp of the record in
    ///   milliseconds since epoch (if `None`, the producer will assign the
    ///   timestamp using the system clock), the key and the headers that will
    ///   be included in the record, and the record contents
    ///
    /// # Errors
    ///
    /// - `LocalIllegalArgumentError` if the timestamp or the partition is
    ///   negative.
    ///
    /// # Translation notes
    ///
    /// Java's `ProducerRecord(String, Integer, Long, K, V, Iterable<Header>)`:
    /// its six parameters are the fields of [`ProducerRecordOptions`].
    // Six parameters exceed CLAUDE.md §2's three-parameter cap on derived
    // overload names, so `ProducerRecordOptions` is this method's only
    // parameter.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn with_options(options: ProducerRecordOptions<K, V>) -> Result<Self, LocalIllegalArgumentError> {
        let ProducerRecordOptions { topic, partition, timestamp, key, value, headers } = options;
        if let Some(ts) = timestamp
            && ts < 0
        {
            return Err(LocalIllegalArgumentError::new(format!(
                "Invalid timestamp: {ts}. Timestamp should always be non-negative or null."
            )));
        }
        if let Some(p) = partition
            && p < 0
        {
            return Err(LocalIllegalArgumentError::new(format!(
                "Invalid partition: {p}. Partition number should always be non-negative or null."
            )));
        }
        Ok(Self {
            topic: RecordTopic::Owned(topic),
            partition,
            key,
            value,
            timestamp,
            headers: headers.unwrap_or_default(),
        })
    }

    /// Creates a record with a specified timestamp to be sent to a specified topic and
    /// partition
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic the record will be appended to
    /// - `partition` - The partition to which the record should be sent
    /// - `timestamp` - The timestamp of the record, in milliseconds since epoch. If None, the
    ///   producer will assign the timestamp using System.currentTimeMillis().
    /// - `key` - The key that will be included in the record
    /// - `value` - The record contents
    ///
    /// # Errors
    ///
    /// - `LocalIllegalArgumentError` if the timestamp or the partition is
    ///   negative.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn with_partition_timestamp_key(
        topic: String,
        partition: Option<i32>,
        timestamp: Option<i64>,
        key: Option<K>,
        value: Option<V>,
    ) -> Result<Self, LocalIllegalArgumentError> {
        Self::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_value(value)
                .set_partition(partition)
                .set_timestamp(timestamp)
                .set_key(key)
                .build()
                .expect("ProducerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Creates a record to be sent to a specified topic and partition
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic the record will be appended to
    /// - `partition` - The partition to which the record should be sent
    /// - `key` - The key that will be included in the record
    /// - `value` - The record contents
    /// - `headers` - The headers that will be included in the record
    ///
    /// # Errors
    ///
    /// - `LocalIllegalArgumentError` if the partition is negative.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn with_partition_key_headers(
        topic: String,
        partition: Option<i32>,
        key: Option<K>,
        value: Option<V>,
        headers: RecordHeaders,
    ) -> Result<Self, LocalIllegalArgumentError> {
        Self::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_value(value)
                .set_partition(partition)
                .set_key(key)
                .set_headers(Some(headers))
                .build()
                .expect("ProducerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Creates a record to be sent to a specified topic and partition
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic the record will be appended to
    /// - `partition` - The partition to which the record should be sent
    /// - `key` - The key that will be included in the record
    /// - `value` - The record contents
    ///
    /// # Errors
    ///
    /// - `LocalIllegalArgumentError` if the partition is negative.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn with_partition_key(
        topic: String,
        partition: Option<i32>,
        key: Option<K>,
        value: Option<V>,
    ) -> Result<Self, LocalIllegalArgumentError> {
        Self::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_value(value)
                .set_partition(partition)
                .set_key(key)
                .build()
                .expect("ProducerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
    }

    /// Create a record to be sent to Kafka
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic the record will be appended to
    /// - `key` - The key that will be included in the record
    /// - `value` - The record contents
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn with_key(topic: String, key: Option<K>, value: Option<V>) -> Self {
        // Cannot fail: no partition, no timestamp to validate
        Self::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_value(value)
                .set_key(key)
                .build()
                .expect("ProducerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
        .unwrap()
    }

    /// Create a record with no key
    ///
    /// # Arguments
    ///
    /// - `topic` - The topic this record should be sent to
    /// - `value` - The record contents
    // Java's `ProducerRecord(String, V)`, whose parameters `{topic, value}` are
    // the intersection across the six constructors, so it owns the plain name
    // (CLAUDE.md §2).
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#ProducerRecord")]
    pub fn new(topic: String, value: Option<V>) -> Self {
        // Cannot fail: no partition, no timestamp to validate
        Self::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic(topic)
                .set_value(value)
                .build()
                .expect("ProducerRecordOptionsBuilder::build: every mandatory parameter is set above"),
        )
        .unwrap()
    }

    /// Returns the topic this record is being sent to.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#topic")]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Returns the headers.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#headers")]
    pub fn headers(&self) -> &RecordHeaders {
        &self.headers
    }

    /// Returns a mutable reference to the headers: Java's `headers()` is
    /// mutable, and a serializer may add to it.
    pub(crate) fn headers_mut(&mut self) -> &mut RecordHeaders {
        &mut self.headers
    }

    /// Returns the key (or `None` if no key is specified).
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#key")]
    pub fn key(&self) -> Option<&K> {
        self.key.as_ref()
    }

    /// Returns the value.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#value")]
    pub fn value(&self) -> Option<&V> {
        self.value.as_ref()
    }

    /// Returns the timestamp, which is in milliseconds since epoch.
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#timestamp")]
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// Returns the partition to which the record will be sent (or `None` if no partition
    /// was specified).
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecord#partition")]
    pub fn partition(&self) -> Option<i32> {
        self.partition
    }

    /// Consume this record and return its parts, moving the fields out
    /// without copying them (CLAUDE.md §14). Crate-private: a fixed tuple would
    /// have to change shape whenever Java adds a field to `ProducerRecord`.
    pub(crate) fn into_parts(self) -> (RecordTopic, Option<i32>, Option<i64>, RecordHeaders, Option<K>, Option<V>) {
        (self.topic, self.partition, self.timestamp, self.headers, self.key, self.value)
    }

    /// Replaces the topic with a name shared with other records, so that cloning
    /// this record copies no string. The C binding builds its records this way,
    /// since its send clones the record the caller keeps.
    #[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
    pub(crate) fn set_shared_topic(&mut self, topic: Arc<str>) {
        self.topic = RecordTopic::Shared(topic);
    }
}

/// The topic of a [`ProducerRecord`]: the `String` the caller gave, or a name
/// shared with other records through an `Arc<str>` (CLAUDE.md §13), which the C
/// binding interns so that cloning a record allocates nothing for its topic.
///
/// Rust-only, with no Java counterpart: Java shares the `String` object by
/// reference. Crate-private; the public surface takes `String` and returns `&str`.
#[derive(Clone)]
pub(crate) enum RecordTopic {
    /// The caller's own `String`, moved in by a public constructor.
    Owned(String),
    /// A name shared with other records.
    #[cfg_attr(not(any(feature = "ffi", test)), expect(dead_code))]
    Shared(Arc<str>),
}

impl Deref for RecordTopic {
    type Target = str;

    fn deref(&self) -> &str {
        match self {
            RecordTopic::Owned(topic) => topic,
            RecordTopic::Shared(topic) => topic,
        }
    }
}

impl fmt::Debug for RecordTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl fmt::Display for RecordTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self)
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for ProducerRecord<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.partition == other.partition
            && *self.topic == *other.topic
            && self.headers == other.headers
            && self.value == other.value
            && self.timestamp == other.timestamp
    }
}

impl<K: Eq, V: Eq> Eq for ProducerRecord<K, V> {}

impl<K: Hash, V: Hash> Hash for ProducerRecord<K, V> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (*self.topic).hash(state);
        self.partition.hash(state);
        self.headers.hash(state);
        self.key.hash(state);
        self.value.hash(state);
        self.timestamp.hash(state);
    }
}

impl<K: fmt::Debug, V: fmt::Debug> fmt::Display for ProducerRecord<K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let headers = format!("{}", self.headers);
        let key = match &self.key {
            Some(k) => format!("{:?}", k),
            None => "null".to_string(),
        };
        let value = match &self.value {
            Some(v) => format!("{:?}", v),
            None => "null".to_string(),
        };
        let timestamp = match self.timestamp {
            Some(ts) => ts.to_string(),
            None => "null".to_string(),
        };
        write!(
            f,
            "ProducerRecord(topic={}, partition={:?}, headers={}, key={}, value={}, timestamp={})",
            self.topic, self.partition, headers, key, value, timestamp
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Translated from `ProducerRecordTest.testEqualsAndHashCode`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecordTest#testEqualsAndHashCode")]
    fn test_equals_and_hash_code() {
        let producer_record =
            ProducerRecord::with_partition_key("test".to_string(), Some(1), Some("key".to_string()), Some(1)).unwrap();
        assert_eq!(producer_record, producer_record.clone());

        let equal_record =
            ProducerRecord::with_partition_key("test".to_string(), Some(1), Some("key".to_string()), Some(1)).unwrap();
        assert_eq!(producer_record, equal_record);
        assert_eq!(hash_of(&producer_record), hash_of(&equal_record));

        let topic_mismatch =
            ProducerRecord::with_partition_key("test-1".to_string(), Some(1), Some("key".to_string()), Some(1))
                .unwrap();
        assert_ne!(producer_record, topic_mismatch);

        let partition_mismatch =
            ProducerRecord::with_partition_key("test".to_string(), Some(2), Some("key".to_string()), Some(1)).unwrap();
        assert_ne!(producer_record, partition_mismatch);

        let key_mismatch =
            ProducerRecord::with_partition_key("test".to_string(), Some(1), Some("key-1".to_string()), Some(1))
                .unwrap();
        assert_ne!(producer_record, key_mismatch);

        let value_mismatch =
            ProducerRecord::with_partition_key("test".to_string(), Some(1), Some("key".to_string()), Some(2)).unwrap();
        assert_ne!(producer_record, value_mismatch);

        let null_fields_record: ProducerRecord<String, String> = ProducerRecord::with_options(
            ProducerRecordOptionsBuilder::new()
                .set_topic("topic".to_string())
                .set_value(None)
                .build()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(null_fields_record, null_fields_record.clone());
        assert_eq!(hash_of(&null_fields_record), hash_of(&null_fields_record));
    }

    /// Translated from `ProducerRecordTest.testInvalidRecords`.
    #[test]
    #[doc(alias = "org.apache.kafka.clients.producer.ProducerRecordTest#testInvalidRecords")]
    fn test_invalid_records() {
        // Negative timestamp
        let result = ProducerRecord::with_partition_timestamp_key(
            "test".to_string(),
            Some(0),
            Some(-1),
            Some("key".to_string()),
            Some(1),
        );
        assert!(result.is_err(), "Expected error because of negative timestamp");

        // Negative partition
        let result = ProducerRecord::with_partition_key("test".to_string(), Some(-1), Some("key".to_string()), Some(1));
        assert!(result.is_err(), "Expected error because of negative partition");
    }

    fn hash_of<T: Hash>(value: &T) -> u64 {
        use std::hash::DefaultHasher;
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    /// CLAUDE.md §2: the mandatory parameters are validated in
    /// [`ProducerRecordOptionsBuilder::build`], not named in the constructor, so a
    /// builder left untouched panics naming the first one it finds unset.
    #[test]
    fn producer_record_options_builder_build_errors_when_no_mandatory_parameter_is_set() {
        let Err(error) = ProducerRecordOptionsBuilder::<String, String>::new().build() else {
            panic!("build must reject the unset mandatory parameter");
        };
        assert!(matches!(error, Error::LocalIllegalArgument(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "ProducerRecordOptionsBuilder::build: mandatory parameter `topic` was not set"
        );
    }

    /// Validation covers every mandatory parameter, not just the first: setting
    /// all but one still panics, naming the one left unset.
    #[test]
    fn producer_record_options_builder_build_errors_when_only_value_is_unset() {
        let Err(error) = ProducerRecordOptionsBuilder::<String, String>::new()
            .set_topic("topic".to_string())
            .build()
        else {
            panic!("build must reject the unset mandatory parameter");
        };
        assert!(matches!(error, Error::LocalIllegalArgument(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "ProducerRecordOptionsBuilder::build: mandatory parameter `value` was not set"
        );
    }

    #[test]
    fn test_shared_topic_is_the_same_record() {
        let owned = ProducerRecord::with_key("topic".to_string(), Some(1), Some(2));
        let mut shared = ProducerRecord::with_key(String::new(), Some(1), Some(2));
        shared.set_shared_topic(Arc::from("topic"));
        assert_eq!(shared.topic(), "topic");
        assert_eq!(owned, shared);
        let hash = |record: &ProducerRecord<i32, i32>| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            record.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash(&owned), hash(&shared));
        assert_eq!(owned.to_string(), shared.to_string());
        assert_eq!(format!("{owned:?}"), format!("{shared:?}"));
        assert!(format!("{shared:?}").contains("topic: \"topic\""));
    }
}
