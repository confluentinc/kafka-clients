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

// Use case: a checkout writes an order, a payment and an audit record to
// three topics, and readers must see all three or none. The application
// writes them in one transaction: it writes the order and the payment, then
// checks the card, and commits, or aborts when the card is declined. Some
// records of an aborted checkout already reached the brokers; a reader with
// isolation.level read_committed never sees them, and sees each committed
// checkout's three records once. read_committed is this client's default;
// Java's consumer defaults to read_uncommitted, and a reader set that way
// does see the aborted records: readers of transactional topics set
// read_committed.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  readPartition,
  stringConsumer,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */
/** @typedef {{ orders: string, payments: string, audit: string }} Topics */

const it = useCaseTests('checkout transaction');

/**
 * Checkout `id`: the order and the payment, the card check, the audit
 * record, in one transaction, committed, or aborted when the card is
 * declined.
 *
 * @param {Producer} producer
 * @param {Topics} topics
 * @param {string} id
 * @param {boolean} cardValid
 * @returns {Promise<'committed' | 'aborted'>}
 */
async function checkout(producer, topics, id, cardValid) {
  await producer.beginTransaction();
  try {
    await producer.send(new ProducerRecord({ topic: topics.orders, key: id, value: `${id}:order` }));
    await producer.send(new ProducerRecord({ topic: topics.payments, key: id, value: `${id}:payment` }));
    // The card check takes a while, long enough for the records written so
    // far to reach the brokers.
    await producer.flush();
    if (!cardValid) throw new Error(`${id}: card declined`);
    await producer.send(new ProducerRecord({ topic: topics.audit, key: id, value: `${id}:audit` }));
    await producer.commitTransaction();
    return 'committed';
  } catch (e) {
    await producer.abortTransaction();
    return 'aborted';
  }
}

it(
  'checkouts in transactions over three topics: a read_committed reader sees each committed checkout whole, once, and nothing of the declined ones, whose records did reach the brokers',
  async () => {
    /** @type {Topics} */
    const topics = { orders: await newTopic('orders'), payments: await newTopic('payments'), audit: await newTopic('audit') };
    const producer = stringProducer({ ...clientConfigs(), 'transactional.id': freshName('checkout') });
    await producer.initTransactions();
    const ids = Array.from({ length: 10 }, (_, i) => `checkout-${i}`);
    /** @type {string[]} */
    const outcomes = [];
    for (const [i, id] of ids.entries()) outcomes.push(await checkout(producer, topics, id, i % 3 !== 1));
    await producer.close();
    const committed = ids.filter((_, i) => outcomes[i] === 'committed');
    const aborted = ids.filter((_, i) => outcomes[i] === 'aborted');
    assert.deepEqual(aborted, ['checkout-1', 'checkout-4', 'checkout-7']);

    const committedRecords = [...committed.flatMap((id) => [`${id}:order`, `${id}:payment`, `${id}:audit`])].sort();
    assert.deepEqual((await readAll(topics, { 'isolation.level': 'read_committed' }, committedRecords.length)).sort(), committedRecords);
    // This client's default.
    assert.deepEqual((await readAll(topics, {}, committedRecords.length)).sort(), committedRecords);

    // The declined checkouts' orders and payments are in the logs, marked
    // aborted, and a consumer set to read uncommitted records, Java's
    // default, reads them.
    const everyRecord = [...ids.flatMap((id) => [`${id}:order`, `${id}:payment`]), ...committed.map((id) => `${id}:audit`)].sort();
    assert.deepEqual(
      (await readPartition(topics.orders)).map(({ value }) => value),
      ids.map((id) => `${id}:order`),
    );
    assert.deepEqual((await readAll(topics, { 'isolation.level': 'read_uncommitted' }, everyRecord.length)).sort(), everyRecord);
  },
  TIMEOUT,
);

/**
 * The values a new consumer group with `extra` reads from the three topics:
 * `count` records, and then, for two seconds more, whatever else comes.
 *
 * @param {Topics} topics
 * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} extra
 * @param {number} count
 */
async function readAll(topics, extra, count) {
  /** @type {string[]} */
  const read = [];
  const consumer = stringConsumer(appConfigs(freshName('group'), extra));
  await consumer.subscribe([topics.orders, topics.payments, topics.audit]);
  await pollUntil(
    consumer,
    () => read.length >= count,
    (record) => void read.push(String(record.value)),
    `${count} records`,
  );
  const until = Date.now() + 2000;
  while (Date.now() < until) for (const record of await consumer.poll(200)) read.push(String(record.value));
  await consumer.close();
  return read;
}
