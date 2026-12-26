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

// Use case: read a record, enrich it, and write the result to another topic,
// at least once and without transactions: the application commits its input
// only after the producer has acknowledged the writes. A crash between the
// writes and the commit makes the restarted application write that batch
// again: the output holds every input at least once, repeats come only from
// the batch that was not committed, and each partition keeps its order.

const assert = require('node:assert/strict');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('enrich and forward');

/** @type {Set<KafkaProducer<string, string>>} the producers a test left open */
const producers = new Set();
afterEach(async () => {
  for (const producer of producers) await producer.close().catch(() => {});
  producers.clear();
});

/**
 * The enriching application: a consumer of `input` in `group` and a producer
 * of `output`. `step` handles the next batch: it writes each record enriched,
 * to the partition of its input, waits until the broker has acknowledged
 * every write, and then commits, unless told not to.
 *
 * @param {string} group
 * @param {string} input
 * @param {string} output
 */
async function application(group, input, output) {
  const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 4 }));
  const producer = new KafkaProducer({
    configs: { ...clientConfigs(), acks: 'all' },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  producers.add(producer);
  await consumer.subscribe([input]);
  return {
    /**
     * @param {{ commit?: boolean }} [options]
     * @returns {Promise<string[]>} the input values of the batch
     */
    async step({ commit = true } = {}) {
      const batch = await nextBatch(consumer);
      const futures = [];
      for (const record of batch) {
        futures.push(
          await producer.send(
            new ProducerRecord({ topic: output, partition: record.partition, key: record.key, value: `${record.value}+enriched` }),
          ),
        );
      }
      await producer.flush();
      for (const future of futures) await future.get();
      if (commit) await consumer.commitSync();
      return [...batch].map((record) => String(record.value));
    },
    async stop() {
      await consumer.close();
      await producer.close();
      producers.delete(producer);
    },
  };
}

/**
 * Every value of `topic`'s `partitions`, in order within each, as
 * `partition:value`, read by a group of its own once the topic holds `count`
 * records; fails if it holds more.
 *
 * @param {string} topic
 * @param {number} partitions
 * @param {number} count
 */
async function readAll(topic, partitions, count) {
  const reader = stringConsumer(appConfigs(freshName('reader')));
  await reader.subscribe([topic]);
  /** @type {string[]} */
  const read = [];
  await pollUntil(
    reader,
    () => read.length >= count,
    (record) => void read.push(`${record.partition}:${record.value}`),
    'the output',
  );
  const ends = await reader.endOffsets(Array.from({ length: partitions }, (_, partition) => tp(topic, partition)));
  assert.equal(
    [...ends.values()].reduce((sum, end) => sum + end, 0n),
    BigInt(count),
    'the output holds no other record',
  );
  await reader.close();
  return read;
}

/**
 * The records of `partition`, as `partition:value`.
 *
 * @param {string[]} records
 * @param {number} partition
 */
function ofPartition(records, partition) {
  return records.filter((record) => record.startsWith(`${partition}:`));
}

it(
  'every input is written enriched to the output, in order within each partition, and the input is committed after the writes are acknowledged',
  async () => {
    const input = await newTopic('orders', 2);
    const output = await newTopic('enriched-orders', 2);
    /** @type {{ key: string, value: string, partition: number }[]} */
    const orders = [];
    for (let i = 0; i < 6; i++)
      for (const partition of [0, 1]) orders.push({ key: `customer-${partition}-${i}`, value: `order-${partition}-${i}`, partition });
    await produce(input, orders);
    const group = freshName('group');

    const app = await application(group, input, output);
    /** @type {string[]} */
    const handled = [];
    while (handled.length < orders.length) handled.push(...(await app.step()));
    await app.stop();

    const written = await readAll(output, 2, orders.length);
    for (const partition of [0, 1]) {
      assert.deepEqual(
        ofPartition(written, partition),
        orders.filter((order) => order.partition === partition).map((order) => `${partition}:${order.value}+enriched`),
      );
      assert.equal(await committedOffset(group, tp(input, partition)), 6n);
    }
  },
  TIMEOUT,
);

it(
  'a crash after the writes and before the commit: the restarted application writes that batch again, so the output holds every input at least once, and the repeats are that batch only',
  async () => {
    const input = await newTopic('orders');
    const output = await newTopic('enriched-orders');
    const orders = Array.from({ length: 10 }, (_, i) => ({ key: `customer-${i}`, value: `order-${i}`, partition: 0 }));
    await produce(input, orders);
    const group = freshName('group');

    const app = await application(group, input, output);
    const committed = await app.step();
    const uncommitted = await app.step({ commit: false });
    // The process dies here: its writes are acknowledged, its commit never made.
    await app.stop();
    assert.equal(await committedOffset(group, tp(input)), BigInt(committed.length));

    const restarted = await application(group, input, output);
    /** @type {string[]} */
    const handled = [];
    while (committed.length + handled.length < orders.length) handled.push(...(await restarted.step()));
    await restarted.stop();
    assert.deepEqual(handled.slice(0, uncommitted.length), uncommitted, 'the restart begins with the uncommitted batch');

    const expected = [...committed, ...uncommitted, ...handled].map((value) => `0:${value}+enriched`);
    assert.deepEqual(await readAll(output, 1, expected.length), expected);
    assert.equal(await committedOffset(group, tp(input)), 10n);
  },
  TIMEOUT,
);
