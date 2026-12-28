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

// Failure: one partition of the topic goes offline: it has one replica, and
// that replica's broker goes down. The producer learns it from the metadata
// and keeps writing. Records without a key go to the partitions that have a
// leader, as Java's built-in partitioner sends them (BuiltInPartitioner leaves
// out the partitions with no leader), and are all delivered. A record whose
// key belongs to the offline partition cannot go elsewhere: send() resolves,
// the record waits in the buffer, and after delivery.timeout.ms it fails with
// Java's TimeoutError "Expiring N record(s) ... ms has passed since batch
// creation", in its callback and its future, and is never stored. The other
// keys' records land. Once the broker is back, the partition takes records
// again.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

useCaseTests('partition offline');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the partition-offline use-case test that stops a broker: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const DELIVERY_TIMEOUT_MS = 10000;

/** @typedef {{ key: string | null, partition: number, error: Error | null }} Outcome */

it(
  "the broker of a partition with one replica goes down: records without a key go to the other partitions and are delivered; records whose key belongs to it wait and fail after delivery.timeout.ms with Java's TimeoutError, the other keys' land; once the broker is back, the partition takes records again",
  () =>
    withCluster({ brokers: 3 }, async (cluster) => {
      const topic = await newTopic('orders', 3, { bootstrap: cluster.bootstrap });
      const { partitions } = await topicMetadata(cluster.bootstrap, topic);
      const leaders = partitions.map((each) => each.leader);
      assert.equal(new Set(leaders).size, 3, `one partition a broker: ${leaders}`);
      const down = /** @type {number} */ (partitions.find((each) => each.partition === 0)?.leader);
      const producer = stringProducer({ ...cluster.configs, 'request.timeout.ms': 5000, 'delivery.timeout.ms': DELIVERY_TIMEOUT_MS });

      /**
       * Sends `records`, not awaiting each, and flushes; the outcome of each.
       *
       * @param {{ key: string | null, value: string }[]} records
       * @returns {Promise<Outcome[]>}
       */
      const sendAll = async (records) => {
        /** @type {Outcome[]} */
        const outcomes = [];
        await Promise.all(
          records.map(({ key, value }, i) =>
            producer.send({
              record: new ProducerRecord({ topic, key, value }),
              callback: ({ metadata, exception }) => void (outcomes[i] = { key, partition: metadata.partition, error: exception }),
            }),
          ),
        );
        await producer.flush();
        return outcomes;
      };

      // Each customer's orders go to the partition of the customer's key.
      const customers = Array.from({ length: 30 }, (_, i) => `customer-${i}`);
      const placed = await sendAll(customers.map((key) => ({ key, value: `${key}-welcome` })));
      assert.ok(placed.every(({ error }) => error === null));
      /** @param {number} partition */
      const keysOf = (partition) =>
        placed
          .filter((each) => each.partition === partition)
          .map(({ key }) => /** @type {string} */ (key))
          .slice(0, 2);
      const [offlineKeys, onlineKeys] = [keysOf(0), [...keysOf(1), ...keysOf(2)]];
      assert.equal(offlineKeys.length + onlineKeys.length, 6, 'two customers a partition');

      await cluster.stopBroker(down);
      const deadline = Date.now() + DEADLINE_MS;
      for (;;) {
        const info = (await producer.partitionsFor(topic)).find((each) => each.partition() === 0);
        if (info?.leader() === null) break;
        assert.ok(Date.now() < deadline, 'the producer did not learn that partition 0 has no leader');
        await sleep(200);
      }

      // Enough data for the built-in partitioner to move on several times, as
      // it does after each batch.size of records without a key.
      const keyless = await sendAll(Array.from({ length: 2000 }, (_, i) => ({ key: null, value: `page-view-${i}-${'v'.repeat(100)}` })));
      const sentAt = Date.now();
      const keyed = await sendAll(
        [...offlineKeys, ...onlineKeys].flatMap((key) => Array.from({ length: 5 }, (_, i) => ({ key, value: `${key}-order-${i}` }))),
      );
      const flushedAfter = Date.now() - sentAt;

      await cluster.startBroker(down);
      const after = await sendAll(offlineKeys.map((key) => ({ key, value: `${key}-after` })));

      assert.deepEqual(
        keyless.filter(({ error }) => error !== null),
        [],
        'every record without a key was delivered',
      );
      const used = [...new Set(keyless.map(({ partition }) => partition))].sort();
      assert.ok(used.length > 0 && !used.includes(0), `none went to the offline partition: they went to ${used}`);
      for (const { key, partition, error } of keyed) {
        if (onlineKeys.includes(/** @type {string} */ (key))) {
          assert.equal(error, null, `${key}: ${String(error)}`);
          continue;
        }
        assert.equal(partition, 0);
        assert.ok(error instanceof TimeoutError, `${key}: ${String(error)}`);
        assert.match(
          error.message,
          new RegExp(
            `^Expiring 10 record\\(s\\) for ${topic}-0:\\d+ ms has passed since batch creation\\. The request has not been sent, or no server response has been received yet\\.$`,
          ),
        );
      }
      assert.ok(flushedAfter >= DELIVERY_TIMEOUT_MS - 500, `flush() waited for them to expire: ${flushedAfter} ms`);
      assert.ok(
        after.every(({ partition, error }) => partition === 0 && error === null),
        'once the broker is back, partition 0 takes records again',
      );
      // Sorted: the welcome records were sent before the producer had the
      // topic's metadata, and sends that are not awaited one by one have no
      // order between them (README, "Ordering is the caller's").
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value).sort(),
        [
          ...placed.filter(({ partition }) => partition === 0).map(({ key }) => `${key}-welcome`),
          ...offlineKeys.map((key) => `${key}-after`),
        ].sort(),
        'partition 0 holds what it had and what came after, none of the expired records',
      );
      await producer.close();
    }),
  TIMEOUT,
);
