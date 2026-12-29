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

// Failure: a checkout writes an order and its payment to two topics in one
// transaction, and a fulfilment service takes that to mean it will have
// both at once. A transaction makes its records visible all or none, to
// readers at read_committed, but not to every reader at the same moment:
// each partition is fetched on its own. A fulfilment service that reads the
// orders and looks each order's payment up in a cache that another consumer
// fills from the payments topic, every half second here, finds no payment
// for orders that came between two refreshes, and puts them on hold. Even
// one consumer of both topics gets the two in different polls, as a poll
// returns up to max.poll.records records, partition by partition, with no
// regard for transactions. A service that needs both halves must wait for
// the second (transaction_use_join_topics), or have them in one record.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  clientConfigs,
  newTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('not at the same moment');

const CHECKOUTS = 20;

/**
 * A reader of `topics`' partition 0 at read_committed, from the start.
 *
 * @param {string[]} topics
 * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} [extra]
 */
async function reader(topics, extra = {}) {
  const consumer = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
    ...extra,
  });
  await consumer.assign(topics.map((topic) => tp(topic)));
  return consumer;
}

/**
 * Writes `CHECKOUTS` checkouts, each an order and its payment in one
 * transaction, `pauseMs` apart.
 *
 * @param {string} orders
 * @param {string} payments
 * @param {number} pauseMs
 */
async function checkouts(orders, payments, pauseMs) {
  const producer = transactionalProducer();
  await producer.initTransactions();
  for (let i = 0; i < CHECKOUTS; i++) {
    await producer.beginTransaction();
    await producer.send(new ProducerRecord({ topic: orders, key: `order-${i}`, value: `book for customer-${i}` }));
    await producer.send(new ProducerRecord({ topic: payments, key: `order-${i}`, value: `card of customer-${i}` }));
    await producer.commitTransaction();
    await sleep(pauseMs);
  }
  await producer.close();
}

it(
  'a fulfilment service reading orders and looking payments up in a cache another consumer refreshes: orders whose payment was committed with them find none, and are put on hold',
  async () => {
    const orders = await newTopic('orders');
    const payments = await newTopic('payments');
    const fulfilment = await reader([orders]);
    const cache = await reader([payments]);
    /** @type {Set<string>} */
    const paid = new Set();
    /** @type {string[]} */
    const shipped = [];
    /** @type {string[]} */
    const held = [];
    const writing = checkouts(orders, payments, 50);
    let refreshed = 0;
    const deadline = Date.now() + DEADLINE_MS;
    while (shipped.length + held.length < CHECKOUTS) {
      assert.ok(Date.now() < deadline, `every order handled within ${DEADLINE_MS / 1000} s`);
      if (Date.now() - refreshed >= 500) {
        for (const record of await cache.poll(10)) paid.add(String(record.key));
        refreshed = Date.now();
      }
      for (const order of await fulfilment.poll(50)) (paid.has(String(order.key)) ? shipped : held).push(String(order.key));
    }
    await writing;
    while (paid.size < CHECKOUTS) {
      assert.ok(Date.now() < deadline, `every payment cached within ${DEADLINE_MS / 1000} s`);
      for (const record of await cache.poll(100)) paid.add(String(record.key));
    }
    console.log(`${shipped.length} orders found their payment, ${held.length} were put on hold: ${held.join(', ')}`);
    assert.ok(held.length > 0, 'some orders came before their payment');
    assert.equal(paid.size, CHECKOUTS, 'every payment was committed with its order');
  },
  TIMEOUT,
);

it('one consumer of both topics, 3 records a poll: the polls split orders from their payments, though each pair was committed together', async () => {
  const orders = await newTopic('orders');
  const payments = await newTopic('payments');
  await checkouts(orders, payments, 0);
  const both = await reader([orders, payments], { 'max.poll.records': 3 });
  /** @type {string[][]} */
  const polls = [];
  let read = 0;
  const deadline = Date.now() + DEADLINE_MS;
  while (read < 2 * CHECKOUTS) {
    assert.ok(Date.now() < deadline, `every record within ${DEADLINE_MS / 1000} s`);
    const batch = await both.poll(200);
    if (batch.isEmpty()) continue;
    polls.push([...batch].map((record) => `${record.topic === orders ? 'order' : 'payment'} ${record.key}`));
    read += batch.count();
  }
  const split = Array.from({ length: CHECKOUTS }, (_, i) => `order-${i}`).filter(
    (order) => polls.findIndex((poll) => poll.includes(`order ${order}`)) !== polls.findIndex((poll) => poll.includes(`payment ${order}`)),
  );
  console.log(
    `first polls: ${JSON.stringify(polls.slice(0, 3))}; ${split.length} of ${CHECKOUTS} orders came in another poll than their payment`,
  );
  assert.ok(split.length > 0);
});
