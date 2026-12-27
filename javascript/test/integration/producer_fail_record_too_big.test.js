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

// Failure: a record, or a batch, too big. Two limits apply: the producer's
// max.request.size (1 MB by default), checked before a record is sent, and
// the topic's max.message.bytes (here 10 KB), checked by the broker for each
// stored batch. A record over either fails on its own with
// RecordTooLargeError and Java's message, through its callback and its
// future, and the records around it land. A batch over the topic's limit
// (batch.size above max.message.bytes) is refused (MESSAGE_TOO_LARGE) and
// split, halving until the pieces fit, as Java 4.4's is (batch-split-total
// counts it), so its records land all the same, in order.
//
// The split test warms the producer up first, as a running app is. A new
// producer can lose records instead, in Java 4.4 as here: Kafka takes any
// sequence number in a producer's first batch on a partition, so when its
// first batches are refused and a later, smaller one lands first, the broker
// refuses the split pieces as out of order until delivery.timeout.ms fails
// them with TimeoutError. Both clients did this in a probe; it is not asserted
// here, as it depends on timing. Keep batch.size at or below the topic's
// max.message.bytes.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { RecordTooLargeError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, metricValue, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Delivery */

const it = useCaseTests('record too big');

const MAX_MESSAGE_BYTES = 10 * 1024;
const TOO_BIG_FOR_TOPIC = 'The request included a message larger than the max message size the server will accept.';
const TOO_BIG_FOR_PRODUCER =
  /^The message is \d+ bytes when serialized which is larger than 1048576, which is the value of the max\.request\.size configuration\.$/;

/**
 * `count` documents of about 1 KB each, as [key, value] pairs.
 *
 * @param {number} count
 * @returns {[string, string][]}
 */
function documents(count) {
  return Array.from({ length: count }, (_, i) => [`doc-${i}`, `doc-${String(i).padStart(3, '0')}:${'s'.repeat(1000)}`]);
}

/**
 * Sends `records` one at a time, awaiting each send(), then flushes. Returns
 * the failed records' errors from their callbacks, and each record's delivery
 * future.
 *
 * @param {ReturnType<typeof stringProducer>} producer
 * @param {string} topic
 * @param {[string, string][]} records
 */
async function sendAll(producer, topic, records) {
  /** @type {Map<string, Error | null>} */
  const outcomes = new Map();
  /** @type {Map<string, Delivery>} */
  const deliveries = new Map();
  for (const [key, value] of records) {
    const delivery = await producer.send({
      record: new ProducerRecord({ topic, key, value }),
      callback: ({ exception }) => void outcomes.set(key, exception),
    });
    deliveries.set(key, delivery);
  }
  await producer.flush();
  const failed = [...outcomes].filter(([, exception]) => exception !== null);
  return { failed: new Map(failed), deliveries };
}

/**
 * Checks that the record `key` failed with RecordTooLargeError, whose message
 * `message` matches, through its callback and its future.
 *
 * @param {Awaited<ReturnType<typeof sendAll>>} sent
 * @param {string} key
 * @param {string | RegExp} message
 */
async function assertTooLarge({ failed, deliveries }, key, message) {
  const error = failed.get(key);
  assert.ok(error instanceof RecordTooLargeError, `${key}: ${error}`);
  if (typeof message === 'string') assert.equal(error.message, message);
  else assert.match(error.message, message);
  const delivery = /** @type {Delivery} */ (deliveries.get(key));
  await assert.rejects(delivery.get(), (e) => e instanceof ExecutionError && e.cause === error);
}

it(
  "a record over the topic's max.message.bytes, or over the producer's max.request.size, fails on its own with RecordTooLargeError; the records around it land",
  async () => {
    const topic = await newTopic('documents', 1, { configs: { 'max.message.bytes': String(MAX_MESSAGE_BYTES) } });
    // batch.size below the topic's limit: batches fit, and a big record gets a batch of its own.
    const producer = stringProducer({ ...clientConfigs(), 'batch.size': 4 * 1024, 'linger.ms': 50 });
    const small = documents(60);
    const sent = await sendAll(producer, topic, [
      ...small.slice(0, 20),
      ['too-big-for-topic', 'b'.repeat(2 * MAX_MESSAGE_BYTES)],
      ...small.slice(20, 40),
      ['too-big-for-producer', 'b'.repeat(2 * 1024 * 1024)],
      ...small.slice(40),
    ]);

    assert.deepEqual([...sent.failed.keys()].sort(), ['too-big-for-producer', 'too-big-for-topic']);
    await assertTooLarge(sent, 'too-big-for-topic', TOO_BIG_FOR_TOPIC);
    await assertTooLarge(sent, 'too-big-for-producer', TOO_BIG_FOR_PRODUCER);
    assert.equal(metricValue(producer, 'batch-split-total', 'producer-metrics'), 0, 'a batch of one record is not split');
    await producer.close();

    assert.deepEqual(
      (await readPartition(topic)).map(({ value }) => value),
      small.map(([, value]) => value),
    );
  },
  TIMEOUT,
);

it(
  "batches over the topic's max.message.bytes are split until they fit and land in order; the record too big on its own fails with RecordTooLargeError",
  async () => {
    const topic = await newTopic('documents', 1, { configs: { 'max.message.bytes': String(MAX_MESSAGE_BYTES) } });
    const producer = stringProducer({ ...clientConfigs(), 'batch.size': 64 * 1024, 'linger.ms': 50 });
    await (await producer.send(new ProducerRecord({ topic, key: 'warm-up', value: 'warm-up' }))).get();
    const small = documents(100);
    const sent = await sendAll(producer, topic, [
      ...small.slice(0, 51),
      ['too-big', 'b'.repeat(2 * MAX_MESSAGE_BYTES)],
      ...small.slice(51),
    ]);

    assert.deepEqual([...sent.failed.keys()], ['too-big']);
    await assertTooLarge(sent, 'too-big', TOO_BIG_FOR_TOPIC);
    const splits = metricValue(producer, 'batch-split-total', 'producer-metrics');
    assert.ok(splits !== null && splits > 0, `batch-split-total ${splits}`);
    await producer.close();

    assert.deepEqual(
      (await readPartition(topic)).map(({ value }) => value),
      ['warm-up', ...small.map(([, value]) => value)],
    );
    const { batches } = await fetchBatches(BOOTSTRAP, topic, 0);
    assert.ok(
      batches.every(({ count }) => count * 1000 < MAX_MESSAGE_BYTES),
      `stored batches of ${batches.map(({ count }) => count).join(', ')} records`,
    );
  },
  TIMEOUT,
);
