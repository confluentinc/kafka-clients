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

// Failure: one partition of the topic has no leader: it has one replica,
// and that replica's broker is down. Its records wait, but the
// application's other partitions flow on, with no error from a poll or a
// commit and no rebalance: the partition stays assigned. A health check
// that asks for the end offsets of every partition times out, as Java's
// does; asked for the others, it answers. When the broker is back, the
// partition goes on from where it stopped: each record once, in order.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { topicMetadata } = require('./_fetch_records');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

useCaseTests('partition with no leader');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the partition with no leader use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * `count` records `p<partition>-<stage>-<n>` to `partition`.
 *
 * @param {number} partition
 * @param {string} stage
 * @param {number} count
 */
function recordsOf(partition, stage, count) {
  return values(`p${partition}-${stage}`, count, partition);
}

it(
  'the broker of a partition with one replica goes down: the other partitions flow on with no error and no rebalance, end offsets of all partitions time out while those of the others answer, and once the broker is back the partition goes on; each record once, in order',
  () =>
    withCluster({ brokers: 3 }, async (cluster) => {
      const topic = await newTopic('orders', 3, { bootstrap: cluster.bootstrap });
      const { partitions } = await topicMetadata(cluster.bootstrap, topic);
      const leaders = partitions.map((each) => each.leader);
      assert.equal(new Set(leaders).size, 3, `one partition a broker: ${leaders}`);
      const down = partitions.find((each) => each.partition === 0)?.leader;
      assert.ok(down !== undefined);
      const all = [0, 1, 2].map((partition) => tp(topic, partition));

      const before = [0, 1, 2].flatMap((partition) => recordsOf(partition, 'before', 5));
      await produce(topic, before, cluster.configs);
      const group = freshName('group');
      /** @type {string[]} */
      const events = [];
      /** @type {Map<number, string[]>} */
      const read = new Map([0, 1, 2].map((partition) => [partition, []]));
      let count = 0;
      /** @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} record */
      const handle = (record) => {
        read.get(record.partition)?.push(String(record.value));
        count++;
      };
      const consumer = stringConsumer(cluster.appConfigs(group));
      await consumer.subscribe({
        topics: [topic],
        callback: {
          onPartitionsAssigned: ({ partitions: added }) => void events.push(`assigned ${[...added].map((each) => each.partition).sort()}`),
          onPartitionsRevoked: ({ partitions: removed }) =>
            void events.push(`revoked ${[...removed].map((each) => each.partition).sort()}`),
          onPartitionsLost: ({ partitions: lost }) => void events.push(`lost ${[...lost].map((each) => each.partition).sort()}`),
        },
      });
      await pollUntil(consumer, () => count === before.length, handle, 'the first records');
      await consumer.commitSync();

      await cluster.stopBroker(down);
      const during = [1, 2].flatMap((partition) => recordsOf(partition, 'during', 5));
      const writtenAt = Date.now();
      await produce(topic, during, cluster.configs);
      await pollUntil(
        consumer,
        () => count === before.length + during.length,
        handle,
        'the other partitions while partition 0 has no leader',
      );
      const flowedInMs = Date.now() - writtenAt;
      await consumer.commitSync();
      const allEnds = await consumer.endOffsets({ partitions: all, timeout: 2000 }).then(
        () => null,
        (/** @type {unknown} */ e) => e,
      );
      const otherEnds = await consumer.endOffsets([tp(topic, 1), tp(topic, 2)]);
      const assignedDuring = [...consumer.assignment()].map((each) => each.partition).sort();

      await cluster.startBroker(down);
      const after = [0, 1, 2].flatMap((partition) => recordsOf(partition, 'after', 5));
      await produce(topic, after, cluster.configs);
      await pollUntil(
        consumer,
        () => count === before.length + during.length + after.length,
        handle,
        'the records after the broker came back',
      );
      await consumer.commitSync();
      await consumer.close();

      assert.ok(flowedInMs < 10_000, `the other partitions' records read ${flowedInMs} ms after they were written`);
      assert.ok(allEnds instanceof TimeoutError, `end offsets of every partition: ${allEnds}`);
      assert.equal(allEnds.message, 'Failed to get offsets by times in 2000ms');
      assert.deepEqual(
        [...otherEnds].map(([partition, offset]) => [partition.partition, offset]),
        [
          [1, 10n],
          [2, 10n],
        ],
      );
      assert.deepEqual(assignedDuring, [0, 1, 2], 'partition 0 stayed assigned');
      assert.deepEqual(events, ['assigned 0,1,2', 'revoked 0,1,2'], 'no rebalance until close()');
      for (const partition of [0, 1, 2]) {
        const expected = [...before, ...during, ...after].filter((record) => record.partition === partition).map((record) => record.value);
        assert.deepEqual(read.get(partition), expected, `partition ${partition}: each record once, in order`);
      }
      assert.equal(await committedOffset(group, tp(topic, 0), cluster.configs), 10n);
      assert.equal(await committedOffset(group, tp(topic, 1), cluster.configs), 15n);
      assert.equal(await committedOffset(group, tp(topic, 2), cluster.configs), 15n);
    }),
  TIMEOUT,
);
