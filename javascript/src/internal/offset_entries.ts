// Copyright 2026 Confluent Inc.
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

// The offsets of a commit as the addon takes them, shared by the consumer's
// commitSync({ offsets }) and commitAsync({ offsets, callback }) and the
// producer's sendOffsetsToTransaction({ offsets, groupMetadata }), so that
// each answers a null key or value alike; and the offsets as the addon reads
// them, shared by the consumer's commit callbacks and committed() and the
// mock producer's offsets.

import { topicPartitionOffsetMap } from './payload';
import { TopicPartition } from '../common/topic_partition';
import { TopicPartitionMap } from '../common/topic_partition_map';
import { OffsetAndMetadata } from '../consumer/offset_and_metadata';

/** A committed offset as the addon reads it: topic, partition, then offset, leader epoch and metadata, or null for none. */
export type NativeOffsetEntry = [string, number, bigint | null, number?, string?];

/** The offsets of a commit as the addon takes them: `[[topic, partition], [offset, leaderEpoch, metadata]]` entries. */
export type OffsetEntries = Array<[[string | null, number] | null, [bigint, number, string] | null]>;

/**
 * An `OffsetAndMetadata` as the addon takes it: `[offset, leaderEpoch (-1 for
 * none), metadata]`.
 *
 * @param om - the offset and its metadata
 * @returns the fields
 */
export function offsetFields(om: OffsetAndMetadata): [bigint, number, string] {
  return [om.offset, om.leaderEpoch ?? -1, om.metadata];
}

/**
 * The offsets of a commit as the addon takes them, or null for a null map. A
 * null map, key or value goes to the FFI as NULL, which refuses it.
 *
 * @param value - the offsets given
 * @returns the entries
 */
export function offsetEntries(value: unknown): OffsetEntries | null {
  const offsets = topicPartitionOffsetMap.take(value, 'offsets') as TopicPartitionMap<OffsetAndMetadata | null> | null;
  if (offsets === null) return null;
  return [...offsets.entries()].map(([tp, om]) => [tp === null ? null : [tp.topic, tp.partition], om === null ? null : offsetFields(om)]);
}

/**
 * An `OffsetAndMetadata` of the addon's fields.
 *
 * @param offset - the offset
 * @param leaderEpoch - the leader epoch, -1 for none
 * @param metadata - the metadata
 * @returns the offset and its metadata
 */
export function offsetAndMetadataOf(offset: bigint, leaderEpoch: number, metadata: string): OffsetAndMetadata {
  return new OffsetAndMetadata({ offset, leaderEpoch: leaderEpoch < 0 ? null : leaderEpoch, metadata });
}

/**
 * The offsets the addon read, as a `TopicPartitionMap`, an entry with no
 * offset left out.
 *
 * @param entries - the addon's entries
 * @returns the map
 */
export function offsetMapOf(entries: NativeOffsetEntry[]): TopicPartitionMap<OffsetAndMetadata> {
  const map = new TopicPartitionMap<OffsetAndMetadata>();
  for (const [topic, partition, offset, leaderEpoch = -1, metadata = ''] of entries) {
    if (offset !== null) map.set(new TopicPartition({ topic, partition }), offsetAndMetadataOf(offset, leaderEpoch, metadata));
  }
  return map;
}

/**
 * The offsets of consumer groups the addon read, `[groupId, entries]` pairs,
 * as a new `Map` of group id to a `TopicPartitionMap`.
 *
 * @param groups - the addon's pairs
 * @returns the map
 */
export function groupOffsetsOf(groups: Array<[string, NativeOffsetEntry[]]>): Map<string, TopicPartitionMap<OffsetAndMetadata>> {
  return new Map(groups.map(([groupId, entries]) => [groupId, offsetMapOf(entries)]));
}
