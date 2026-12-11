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

//! `org.apache.kafka.clients.consumer.internals.Utils`, a holder of nested
//! comparators with no member of its own.
//!
//! Only `TopicPartitionComparator` is translated: `PartitionComparator`
//! orders the classic sticky assignor's partitions, out of scope
//! (`consumer-threading.md` §20), and `TopicIdPartitionComparator` orders a
//! `TopicIdPartitionSet`, which the Rust membership manager does not use (it
//! resolves the target assignment into `(topic id, name, partitions)` triples).

use std::cmp::Ordering;

use crate::common::TopicPartition;

/// Orders topic partitions by topic name, then by partition number.
#[derive(Clone, Copy, Debug, Default)]
#[doc(alias = "org.apache.kafka.clients.consumer.internals.Utils$TopicPartitionComparator")]
pub(crate) struct TopicPartitionComparator;

impl TopicPartitionComparator {
    /// Compares two topic partitions: by partition within one topic,
    /// otherwise by topic name, as Java's `String#compareTo` orders them (by
    /// UTF-16 code unit).
    #[doc(alias = "org.apache.kafka.clients.consumer.internals.Utils$TopicPartitionComparator#compare")]
    pub(crate) fn compare(&self, topic_partition1: &TopicPartition, topic_partition2: &TopicPartition) -> Ordering {
        let topic1 = topic_partition1.topic();
        let topic2 = topic_partition2.topic();
        if topic1 == topic2 {
            topic_partition1.partition().cmp(&topic_partition2.partition())
        } else {
            topic1.encode_utf16().cmp(topic2.encode_utf16())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_by_topic_then_partition() {
        let mut partitions = [
            TopicPartition::new("b".to_string(), 0),
            TopicPartition::new("a".to_string(), 10),
            TopicPartition::new("a".to_string(), 2),
            TopicPartition::new("ab".to_string(), 1),
        ];
        partitions.sort_by(|a, b| TopicPartitionComparator.compare(a, b));
        let names: Vec<String> = partitions.iter().map(ToString::to_string).collect();
        assert_eq!(names, ["a-2", "a-10", "ab-1", "b-0"]);
    }

    #[test]
    fn compares_topics_by_utf16_code_unit_as_java() {
        // U+1F600 is the code units 0xD83D 0xDE00, so it sorts before U+FF21 in UTF-16, after it
        // by code point.
        let fullwidth = TopicPartition::new("\u{FF21}".to_string(), 0);
        let emoji = TopicPartition::new("\u{1F600}".to_string(), 0);
        assert_eq!(TopicPartitionComparator.compare(&emoji, &fullwidth), Ordering::Less);
    }
}
