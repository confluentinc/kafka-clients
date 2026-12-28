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

// Failure: an admin deletes the topic while the application writes to it,
// say to clean up, and the application keeps sending. The producer still has
// the topic's partitions in its metadata, so send() resolves and each record
// waits for a partition that is gone. Where the brokers do not create topics
// on demand (auto.create.topics.enable=false, as production clusters are
// set), the records fail after delivery.timeout.ms with Java's TimeoutError,
// "Expiring N record(s) ...", and once the admin creates the topic again the
// producer writes to it at once. Where the brokers do create topics on
// demand, the producer's next metadata request creates it again, quietly,
// with the brokers' default partition count: the records of a partition the
// new topic has land in it, the others fail, and from then on the keys spread
// over the new partitions, without a word. The topic's old records are gone
// either way. An outcome probe ran both cases on Java's producer, 4.4, with
// the same results.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { createTopic, deleteTopic, topicMetadata } = require('./_fetch_records');
const { SKIP, SKIP_CLUSTER, TIMEOUT, newTopic, readPartition, stringProducer, useCaseTests, withCluster } = require('./_use_cases');

useCaseTests('topic deleted');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the topic-deleted use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const DELIVERY_TIMEOUT_MS = 8000;
const CUSTOMERS = 30;

/** @typedef {{ key: string, partition: number, error: Error | null }} Outcome */

/**
 * A producer of the order service on `cluster`, and a function that sends
 * one order of each customer, `<stage>-<n>`, not awaiting each, flushes, and
 * returns each order's outcome and how long it took.
 *
 * @param {import('./_use_cases').OwnCluster} cluster
 * @param {string} topic
 */
function orderService(cluster, topic) {
  const producer = stringProducer({
    ...cluster.configs,
    'max.block.ms': 3000,
    'request.timeout.ms': 3000,
    'delivery.timeout.ms': DELIVERY_TIMEOUT_MS,
  });
  /** @param {string} stage */
  const sendOrders = async (stage) => {
    const start = Date.now();
    /** @type {Outcome[]} */
    const outcomes = [];
    await Promise.all(
      Array.from({ length: CUSTOMERS }, (_, i) =>
        producer.send({
          record: new ProducerRecord({ topic, key: `customer-${i}`, value: `${stage}-${i}` }),
          callback: ({ metadata, exception }) =>
            void (outcomes[i] = { key: `customer-${i}`, partition: metadata.partition, error: exception }),
        }),
      ),
    );
    await producer.flush();
    return { outcomes, ms: Date.now() - start };
  };
  return { producer, sendOrders };
}

/**
 * Asserts that `error` is Java's TimeoutError for a batch of `topic` that
 * expired before it could be sent.
 *
 * @param {string} topic
 * @param {Outcome} outcome
 */
function assertExpired(topic, { key, error }) {
  assert.ok(error instanceof TimeoutError, `${key}: ${String(error)}`);
  assert.match(
    error.message,
    new RegExp(
      `^Expiring \\d+ record\\(s\\) for ${topic}-\\d:\\d+ ms has passed since batch creation\\. The request has not been sent, or no server response has been received yet\\.$`,
    ),
  );
}

/**
 * Every value `topic` holds, over its `partitions` partitions, sorted.
 *
 * @param {string} bootstrap
 * @param {string} topic
 * @param {number} partitions
 */
async function storedValues(bootstrap, topic, partitions) {
  const values = [];
  for (let partition = 0; partition < partitions; partition++)
    values.push(...(await readPartition(topic, partition, bootstrap)).map(({ value }) => value));
  return values.sort();
}

/**
 * The orders `<stage>-<n>` for the customers `which`, sorted.
 *
 * @param {string} stage
 * @param {(i: number) => boolean} [which]
 */
function orders(stage, which = () => true) {
  return Array.from({ length: CUSTOMERS }, (_, i) => i)
    .filter(which)
    .map((i) => `${stage}-${i}`)
    .sort();
}

it(
  "auto-create off: the orders sent after the topic was deleted wait and fail after delivery.timeout.ms with Java's TimeoutError; once an admin creates the topic again, the producer writes to it at once; the old orders are gone",
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'false' } }, async (cluster) => {
      const topic = await newTopic('orders', 3, { bootstrap: cluster.bootstrap });
      const { producer, sendOrders } = orderService(cluster, topic);
      const before = await sendOrders('before');
      assert.ok(before.outcomes.every(({ error }) => error === null));

      await deleteTopic(cluster.bootstrap, topic);
      const deleted = await sendOrders('deleted');
      await createTopic(cluster.bootstrap, topic, { partitions: 3 });
      const recreated = await sendOrders('recreated');
      await producer.close();

      for (const outcome of deleted.outcomes) assertExpired(topic, outcome);
      assert.ok(deleted.ms >= DELIVERY_TIMEOUT_MS - 500, `they failed after delivery.timeout.ms: ${deleted.ms} ms`);
      assert.deepEqual(
        recreated.outcomes.filter(({ error }) => error !== null),
        [],
      );
      assert.ok(recreated.ms < 3000, `the producer wrote to the new topic at once: ${recreated.ms} ms`);
      assert.deepEqual(
        await storedValues(cluster.bootstrap, topic, 3),
        orders('recreated'),
        'the topic holds the orders sent since it was created again',
      );
    }),
  TIMEOUT,
);

it(
  "auto-create on: the producer creates the topic again, quietly, with the brokers' default partition count, 1 where it had 3: the orders of partition 0 land in it, the others fail after delivery.timeout.ms, and from then on every customer goes to partition 0, as Java's does",
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'true', 'num.partitions': '1' } }, async (cluster) => {
      const topic = await newTopic('orders', 3, { bootstrap: cluster.bootstrap });
      const { producer, sendOrders } = orderService(cluster, topic);
      const before = await sendOrders('before');
      assert.ok(before.outcomes.every(({ error }) => error === null));
      const onPartition0 = (/** @type {number} */ i) => before.outcomes[i].partition === 0;

      // Deleted while the producer is idle: a metadata request of the
      // producer's would create it again before the deletion is seen.
      await deleteTopic(cluster.bootstrap, topic);
      const deleted = await sendOrders('deleted');
      const { partitions } = await topicMetadata(cluster.bootstrap, topic);
      const later = await sendOrders('later');
      await producer.close();

      deleted.outcomes.forEach((outcome, i) => {
        if (onPartition0(i)) assert.deepEqual([outcome.partition, outcome.error], [0, null], outcome.key);
        else assertExpired(topic, outcome);
      });
      assert.equal(partitions.length, 1, 'the topic is back, with one partition');
      assert.deepEqual(
        later.outcomes.filter(({ partition, error }) => partition !== 0 || error !== null),
        [],
        'every customer now goes to partition 0, and no error says so',
      );
      assert.deepEqual(await storedValues(cluster.bootstrap, topic, 1), [...orders('deleted', onPartition0), ...orders('later')].sort());
    }),
  TIMEOUT,
);
