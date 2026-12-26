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

// Use case: one application reads several topics with one consumer, say
// orders and payments, and hands each record to the handler for its topic.
// Every record of each topic comes once, in order within its partition, and
// each topic keeps its own progress: a restart goes on in each topic from its
// own commit. The application can change its topic list while it runs, for
// instance from a feature flag: the topic it drops is revoked, the one it adds
// is assigned, and the topic it keeps reads on without being revoked.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('several topics');

/**
 * The values of `records` for each partition, in order; each record is
 * `partition:value`.
 *
 * @param {string[]} records
 */
function byPartition(records) {
  /** @type {Record<string, string[]>} */
  const partitions = {};
  for (const entry of records) {
    const [partition, value] = entry.split(':');
    (partitions[partition] ??= []).push(value);
  }
  return partitions;
}

/** @param {{ value: string | Uint8Array | null }[]} records */
function texts(records) {
  return records.map((record) => String(record.value));
}

it(
  'one consumer reads two topics and routes each record by its topic: every record once, in order within each partition; a restart goes on in each topic from its own commit',
  async () => {
    const orders = await newTopic('orders', 2);
    const payments = await newTopic('payments', 2);
    await produce(orders, [...values('order-p0', 4, 0), ...values('order-p1', 3, 1)]);
    await produce(payments, [...values('payment-p0', 2, 0), ...values('payment-p1', 5, 1)]);
    const group = freshName('group');
    /** @type {Map<string, string[]>} what each topic's handler got, as `partition:value` */
    const handled = new Map([
      [orders, []],
      [payments, []],
    ]);
    const total = () => [...handled.values()].reduce((sum, records) => sum + records.length, 0);
    /** @param {StringRecord} record */
    const route = (record) => {
      const handler = handled.get(record.topic);
      assert.ok(handler, `a record of ${record.topic}, a topic the application did not subscribe to`);
      handler.push(`${record.partition}:${record.value}`);
    };

    const first = stringConsumer(appConfigs(group));
    await first.subscribe([orders, payments]);
    await pollUntil(first, () => total() >= 14, route, 'both topics read');
    await first.commitSync();
    await first.close();
    assert.deepEqual(byPartition(handled.get(orders) ?? []), { 0: texts(values('order-p0', 4)), 1: texts(values('order-p1', 3)) });
    assert.deepEqual(byPartition(handled.get(payments) ?? []), { 0: texts(values('payment-p0', 2)), 1: texts(values('payment-p1', 5)) });

    // New records in each topic: the restart reads those, and nothing it had
    // committed.
    await produce(orders, values('late-order', 2, 1));
    await produce(payments, values('late-payment', 1, 0));
    handled.set(orders, []);
    handled.set(payments, []);
    const second = stringConsumer(appConfigs(group));
    await second.subscribe([orders, payments]);
    await pollUntil(second, () => total() >= 3, route, 'the new records');
    await second.commitSync();
    assert.deepEqual(handled.get(orders), ['1:late-order-0', '1:late-order-1']);
    assert.deepEqual(handled.get(payments), ['0:late-payment-0']);
    assert.deepEqual(
      [
        await committedOffset(group, tp(orders, 0)),
        await committedOffset(group, tp(orders, 1)),
        await committedOffset(group, tp(payments, 0)),
        await committedOffset(group, tp(payments, 1)),
      ],
      [4n, 5n, 3n, 5n],
    );
  },
  TIMEOUT,
);

it(
  'changing the topic list while running: the dropped topic is revoked after its progress is saved, the added one is assigned, and the kept topic is never revoked and reads on',
  async () => {
    const orders = await newTopic('orders');
    const payments = await newTopic('payments');
    const refunds = await newTopic('refunds');
    await produce(orders, values('order', 3));
    await produce(payments, values('payment', 3));
    await produce(refunds, values('refund', 3));
    const group = freshName('group');
    /** @type {string[]} */
    const events = [];
    /** @type {string[]} */
    const handled = [];

    const consumer = stringConsumer(appConfigs(group));
    /** @param {string[]} topics */
    const subscribe = (topics) =>
      consumer.subscribe({
        topics,
        callback: {
          onPartitionsAssigned: ({ partitions }) => {
            for (const partition of partitions) events.push(`assigned ${partition.topic}`);
          },
          onPartitionsRevoked: async ({ partitions }) => {
            if (partitions.size > 0) await consumer.commitSync();
            for (const partition of partitions) events.push(`revoked ${partition.topic}`);
          },
        },
      });
    /** @param {StringRecord} record */
    const handle = (record) => void handled.push(String(record.value));

    await subscribe([orders, payments]);
    await pollUntil(consumer, () => handled.length >= 6, handle, 'orders and payments read');
    await consumer.commitSync();

    // The flag changes: payments out, refunds in.
    await subscribe([orders, refunds]);
    await pollUntil(consumer, () => handled.length >= 9, handle, 'refunds read');
    await produce(orders, values('late-order', 2));
    await produce(payments, values('late-payment', 2));
    await pollUntil(consumer, () => handled.length >= 11, handle, 'the new orders read');
    await consumer.commitSync();

    assert.deepEqual(
      handled.slice(0, 6).sort(),
      [...texts(values('order', 3)), ...texts(values('payment', 3))].sort(),
      'orders and payments, before the change',
    );
    assert.deepEqual(
      handled.slice(6),
      [...texts(values('refund', 3)), ...texts(values('late-order', 2))],
      'refunds, then new orders; no payment',
    );
    assert.deepEqual(events.slice(0, 2).sort(), [`assigned ${orders}`, `assigned ${payments}`]);
    assert.deepEqual(events.slice(2), [`revoked ${payments}`, `assigned ${refunds}`], 'only payments revoked; orders kept');
    assert.equal(await committedOffset(group, tp(payments)), 3n, 'payments saved before it was revoked');
    assert.equal(await committedOffset(group, tp(orders)), 5n);
    assert.equal(await committedOffset(group, tp(refunds)), 3n);
  },
  TIMEOUT,
);
