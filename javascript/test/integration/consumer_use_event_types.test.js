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

// Use case: one topic carries several kinds of event, named by a `type`
// header, such as an order's created, paid and shipped events kept in one
// partition so that they stay in order. The application hands each record to
// the handler of its type, and skips the types it does not know, such as one
// a newer producer added, and records without the header. It commits after
// every batch, the records it skipped too: an application that only cares
// about a few of the records still commits to the end, so the group shows no
// lag to the tools that watch it, and a restart does not read the skipped
// records again.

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
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */
/** @typedef {import('./_use_cases').Outgoing} Outgoing */

const it = useCaseTests('event types');

/**
 * An event of `type`, or one without the header when `type` is null.
 *
 * @param {string | null} type
 * @param {string} value
 * @returns {Outgoing}
 */
function event(type, value) {
  return { key: value.split(':')[0] ?? null, value, partition: 0, headers: type === null ? [] : [['type', Buffer.from(type)]] };
}

/** @param {StringRecord} record */
function typeOf(record) {
  return record.headers.lastHeader('type')?.value()?.toString() ?? null;
}

it(
  "each record goes to its type's handler, in order; a type the application does not know and a record without the header are skipped, and the commit covers them",
  async () => {
    const topic = await newTopic('orders');
    const events = [
      event('order-created', 'order-1:created'),
      event('order-created', 'order-2:created'),
      event('order-paid', 'order-1:paid'),
      event('order-refunded', 'order-1:refunded'),
      event('order-shipped', 'order-1:shipped'),
      event(null, 'order-2:no-type'),
      event('order-paid', 'order-2:paid'),
      event('order-shipped', 'order-2:shipped'),
    ];
    await produce(topic, events);
    const group = freshName('group');

    /** @type {Record<string, string[]>} */
    const handled = { 'order-created': [], 'order-paid': [], 'order-shipped': [] };
    /** @type {string[]} */
    const skipped = [];
    let read = 0;
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 3 }));
    await consumer.subscribe([topic]);
    await pollUntil(
      consumer,
      () => read >= events.length,
      async (record) => {
        read++;
        const handler = handled[typeOf(record) ?? ''];
        if (handler === undefined) skipped.push(String(record.value));
        else handler.push(String(record.value));
        if (read % 3 === 0 || read === events.length) await consumer.commitSync();
      },
      'every event',
    );
    await consumer.close();

    assert.deepEqual(handled, {
      'order-created': ['order-1:created', 'order-2:created'],
      'order-paid': ['order-1:paid', 'order-2:paid'],
      'order-shipped': ['order-1:shipped', 'order-2:shipped'],
    });
    assert.deepEqual(skipped, ['order-1:refunded', 'order-2:no-type']);
    assert.equal(await committedOffset(group, tp(topic)), BigInt(events.length));
  },
  TIMEOUT,
);

it(
  'an application that wants 1 record in 20 commits through the 19 others: the group ends with no lag, even after a long stretch with nothing for it, and a restart reads only what is new',
  async () => {
    const topic = await newTopic('orders');
    // 400 events, every 20th one paid, then 200 more with nothing paid.
    const busy = Array.from({ length: 400 }, (_, i) =>
      event(i % 20 === 0 ? 'order-paid' : 'order-viewed', `order-${i}:${i % 20 === 0 ? 'paid' : 'viewed'}`),
    );
    const quiet = Array.from({ length: 200 }, (_, i) => event('order-viewed', `order-${400 + i}:viewed`));
    await produce(topic, [...busy, ...quiet]);
    const group = freshName('group');

    /** @type {string[]} */
    const paid = [];
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    let read = 0;
    await pollUntil(
      consumer,
      () => read >= busy.length + quiet.length,
      (record) => {
        read++;
        if (typeOf(record) === 'order-paid') paid.push(String(record.value));
      },
      'every event',
    );
    await consumer.commitSync();
    assert.equal(await consumer.currentLag(tp(topic)), 0n);
    await consumer.close();
    assert.equal(paid.length, 20);
    assert.equal(await committedOffset(group, tp(topic)), 600n, 'the commit covers the skipped records, the last 200 too');

    // A restart reads only the new event.
    await produce(topic, [event('order-paid', 'order-600:paid')]);
    /** @type {string[]} */
    const again = [];
    const restarted = stringConsumer(appConfigs(group));
    await restarted.subscribe([topic]);
    await pollUntil(
      restarted,
      () => again.length >= 1,
      (record) => void again.push(String(record.value)),
      'the new event',
    );
    assert.deepEqual(again, ['order-600:paid']);
  },
  TIMEOUT,
);
