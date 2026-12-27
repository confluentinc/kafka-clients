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

'use strict';

// Use case: an operator moves a consumer group's position, as after a bad
// release that handled the afternoon's records wrongly. With the application
// stopped, the Admin API finds each partition's first offset at or after a
// time (listOffsets) and sets the group's offsets there
// (alterConsumerGroupOffsets); the restarted application reads from there.
// The Admin API also shows the group's state and lag on the way. While the
// application runs, the change is refused: a group of the consumer group
// protocol takes offsets from outside only when it is empty. The broker
// answers UNKNOWN_MEMBER_ID, and the result fails with UnknownMemberIdError
// and the message of Java's AlterConsumerGroupOffsetsResult, which lists the
// partitions.

const assert = require('node:assert/strict');

const { Admin, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { GroupState, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { UnknownMemberIdError } = require('@confluentinc/kafka-javascript/common/errors');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */
/** @typedef {import('./_use_cases').Outgoing} Outgoing */

const it = useCaseTests('operator moves the group');

const HOUR = 3_600_000;
/** A fixed morning: the records' timestamps are this plus a few ms, or an hour later. */
const MORNING = BigInt(Date.UTC(2026, 11, 1, 9));
const AFTERNOON = MORNING + BigInt(5 * HOUR);

/**
 * `count` records of `prefix` to each of partitions 0 and 1, at `time` plus
 * their number in ms.
 *
 * @param {string} prefix
 * @param {number} count
 * @param {bigint} time
 * @returns {Outgoing[]}
 */
function at(prefix, count, time) {
  return [0, 1].flatMap((partition) =>
    Array.from({ length: count }, (_, i) => ({ partition, value: `${prefix}-p${partition}-${i}`, timestamp: time + BigInt(i) })),
  );
}

/**
 * Reads `count` records with a fresh instance of `group`'s application,
 * commits and closes.
 *
 * @param {string} group
 * @param {string} topic
 * @param {number} count
 */
async function runApp(group, topic, count) {
  /** @type {string[]} */
  const read = [];
  const consumer = stringConsumer(appConfigs(group));
  await consumer.subscribe([topic]);
  await pollUntil(
    consumer,
    () => read.length >= count,
    (record) => void read.push(String(record.value)),
    `${count} records`,
  );
  await consumer.commitSync();
  await consumer.close();
  return read.sort();
}

/**
 * The group's lag on each partition, as a tool outside the application sees
 * it: the end offset less the group's commit.
 *
 * @param {Admin} admin
 * @param {string} group
 * @param {TopicPartition[]} partitions
 */
async function lagOf(admin, group, partitions) {
  const committed = await admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
  const ends = await admin
    .listOffsets(new TopicPartitionMap(partitions.map((partition) => /** @type {const} */ ([partition, OffsetSpec.latest()]))))
    .all()
    .get();
  return partitions.map((partition) => (ends.get(partition)?.offset() ?? 0n) - (committed.get(partition)?.offset ?? 0n));
}

/**
 * The operator's reset: each partition's first offset at or after `time`.
 *
 * @param {Admin} admin
 * @param {TopicPartition[]} partitions
 * @param {bigint} time
 */
async function offsetsAt(admin, partitions, time) {
  const found = await admin
    .listOffsets(new TopicPartitionMap(partitions.map((partition) => /** @type {const} */ ([partition, OffsetSpec.forTimestamp(time)]))))
    .all()
    .get();
  return new TopicPartitionMap(
    partitions.map((partition) => /** @type {const} */ ([partition, new OffsetAndMetadata(found.get(partition)?.offset() ?? -1n)])),
  );
}

it(
  "with the application stopped, the operator moves the group back to the afternoon's first records; the restarted application reads them again, and nothing before",
  async () => {
    const topic = await newTopic('orders', 2);
    const partitions = [tp(topic, 0), tp(topic, 1)];
    await produce(topic, [...at('morning', 5, MORNING), ...at('afternoon', 3, AFTERNOON)]);
    const group = freshName('group');
    assert.equal((await runApp(group, topic, 16)).length, 16);

    const admin = Admin.create(clientConfigs());
    try {
      const described = (await admin.describeConsumerGroups([group]).all().get()).get(group);
      assert.equal(described?.groupState, GroupState.EMPTY, 'the application is stopped');
      assert.deepEqual(await lagOf(admin, group, partitions), [0n, 0n]);

      const reset = await offsetsAt(admin, partitions, AFTERNOON);
      assert.deepEqual(
        [...reset.values()].map((offset) => offset.offset),
        [5n, 5n],
      );
      assert.equal(await admin.alterConsumerGroupOffsets({ groupId: group, offsets: reset }).all().get(), null);
      assert.deepEqual(await lagOf(admin, group, partitions), [3n, 3n], 'the afternoon is to read again');
    } finally {
      await admin.close();
    }

    assert.deepEqual(
      await runApp(group, topic, 6),
      at('afternoon', 3, AFTERNOON)
        .map((record) => String(record.value))
        .sort(),
    );
  },
  TIMEOUT,
);

it(
  'while the application runs the group is stable and refuses the change with UnknownMemberIdError; nothing moves, and once the application stops the same change succeeds',
  async () => {
    const topic = await newTopic('orders', 2);
    const partitions = [tp(topic, 0), tp(topic, 1)];
    await produce(topic, at('morning', 5, MORNING));
    const group = freshName('group');

    /** @type {string[]} */
    const read = [];
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    await pollUntil(
      consumer,
      () => read.length >= 10,
      (record) => void read.push(String(record.value)),
      'the records',
    );
    await consumer.commitSync();

    const admin = Admin.create(clientConfigs());
    try {
      const described = (await admin.describeConsumerGroups([group]).all().get()).get(group);
      assert.equal(described?.groupState, GroupState.STABLE);
      assert.equal(described?.members.length, 1);

      const toStart = new TopicPartitionMap(partitions.map((partition) => /** @type {const} */ ([partition, new OffsetAndMetadata(0n)])));
      await assert.rejects(admin.alterConsumerGroupOffsets({ groupId: group, offsets: toStart }).all().get(), (error) => {
        const cause = /** @type {Error} */ (error).cause;
        assert.ok(cause instanceof UnknownMemberIdError, `UnknownMemberIdError, not ${String(cause)}`);
        // Java's AlterConsumerGroupOffsetsResult.all() message, with the failed partitions.
        assert.match(cause.message, /^Failed altering group offsets for the following partitions: \[.+\]$/);
        for (const partition of partitions) assert.ok(cause.message.includes(String(partition)), `${partition} in "${cause.message}"`);
        return true;
      });
      assert.deepEqual(await lagOf(admin, group, partitions), [0n, 0n], 'the commits did not move');
      // One call at a time: the consumer refuses overlapping calls.
      for (const partition of partitions) assert.equal(await consumer.position(partition), 5n);

      await consumer.close();
      assert.equal(await admin.alterConsumerGroupOffsets({ groupId: group, offsets: toStart }).all().get(), null);
      assert.deepEqual(await lagOf(admin, group, partitions), [5n, 5n]);
    } finally {
      await admin.close();
    }
  },
  TIMEOUT,
);
