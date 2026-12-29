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

// Failure: a chain of services, orders to a pricing service to a totals
// service. The totals service is exactly-once, but the pricing service in
// the middle is a plain one: a plain producer, and its offsets committed
// after its writes, at-least-once. When the pricing service stops after
// writing a batch but before committing its offsets, its restart reads the
// batch again and writes it twice. The totals service handles each record
// once, as it promises, but each copy is a record to it: the batch is
// counted twice, and the totals are too high, with no error. Exactly-once
// covers one service's reads and writes; every service of the chain must
// take part, or the one after a plain one must drop repeats by a key of its
// own, such as the order id. The fix: the pricing service is exactly-once
// too, its writes and offsets in one transaction, so that the writes of the
// batch it stopped in are aborted.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  stringProducer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('plain service in an exactly-once chain');

const ORDERS = 30;
const CUSTOMERS = 3;

/** @param {number} order */
const price = (order) => order + 1;

/**
 * Each customer's total price of `orders`.
 *
 * @param {number[]} orders
 */
function sums(orders) {
  /** @type {Map<string, number>} */
  const sum = new Map();
  for (const order of orders) sum.set(`customer-${order % CUSTOMERS}`, (sum.get(`customer-${order % CUSTOMERS}`) ?? 0) + price(order));
  return sum;
}

/** The pricing service, in the middle: plain, or exactly-once. */
class Pricing {
  /**
   * @param {{ orders: string, priced: string, group: string, transactionalId: string }} names
   * @param {boolean} exactlyOnce
   */
  constructor(names, exactlyOnce) {
    this.names = names;
    this.exactlyOnce = exactlyOnce;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = exactlyOnce
      ? transactionalProducer({ 'transactional.id': names.transactionalId })
      : stringProducer({ ...clientConfigs(), acks: 'all' });
    this.handled = 0;
    /** @type {number[]} */
    this.stoppedIn = [];
  }

  async start() {
    if (this.exactlyOnce) await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.orders]);
  }

  /**
   * Handles batches until `count` orders are handled; with `stop`, the
   * service stops in the batch that reaches `count`, after its writes and
   * before its commit.
   *
   * @param {number} count
   * @param {{ stop?: boolean }} [options]
   */
  async runUntil(count, { stop = false } = {}) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.handled < count) {
      assert.ok(Date.now() < deadline, `${count} orders within ${DEADLINE_MS / 1000} s`);
      const batch = await this.consumer.poll(200);
      if (batch.isEmpty()) continue;
      if (this.exactlyOnce) await this.producer.beginTransaction();
      for (const record of batch) {
        const order = Number(String(record.value).split('-')[1]);
        await this.producer.send(
          new ProducerRecord({ topic: this.names.priced, key: record.key, value: JSON.stringify({ order, price: price(order) }) }),
        );
      }
      if (stop && this.handled + batch.count() >= count) {
        await this.producer.flush();
        this.stoppedIn = [...batch].map((record) => Number(String(record.value).split('-')[1]));
        return;
      }
      if (this.exactlyOnce) {
        await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
        await this.producer.commitTransaction();
      } else {
        await this.producer.flush();
        await this.consumer.commitSync();
      }
      this.handled += batch.count();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * The totals service, at the end: exactly-once, each customer's total
 * written with each priced order.
 *
 * @param {{ priced: string, totals: string }} names
 * @param {number} count the priced records to handle
 */
async function totalsService({ priced, totals }, count) {
  const consumer = stringConsumer(appConfigs(freshName('totals'), { 'max.poll.records': 10 }));
  const producer = transactionalProducer();
  await producer.initTransactions();
  await consumer.subscribe([priced]);
  /** @type {Map<string, number>} */
  const sum = new Map();
  let handled = 0;
  const deadline = Date.now() + DEADLINE_MS;
  try {
    while (handled < count) {
      assert.ok(Date.now() < deadline, `${count} priced orders within ${DEADLINE_MS / 1000} s`);
      const batch = await consumer.poll(200);
      if (batch.isEmpty()) continue;
      await producer.beginTransaction();
      for (const record of batch) {
        const total = (sum.get(String(record.key)) ?? 0) + /** @type {{ price: number }} */ (JSON.parse(String(record.value))).price;
        sum.set(String(record.key), total);
        await producer.send(new ProducerRecord({ topic: totals, key: record.key, value: String(total) }));
      }
      await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      handled += batch.count();
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  /** @type {Map<string, number>} */
  const last = new Map();
  for (const record of await readTopic(totals, 'read_committed', count)) last.set(String(record.key), Number(record.value));
  return last;
}

/**
 * The pricing service stops in its second batch, and starts again; then the
 * totals service reads every priced order.
 *
 * @param {boolean} exactlyOnce whether the pricing service is
 */
async function run(exactlyOnce) {
  const orders = await newTopic('orders');
  const priced = await newTopic('orders-priced');
  const totals = await newTopic('totals');
  await produce(
    orders,
    Array.from({ length: ORDERS }, (_, order) => ({ key: `customer-${order % CUSTOMERS}`, value: `order-${order}` })),
  );
  const names = { orders, priced, group: freshName('pricing'), transactionalId: freshName('pricing') };
  const first = new Pricing(names, exactlyOnce);
  try {
    await first.start();
    await first.runUntil(20, { stop: true });
  } finally {
    await first.close();
  }
  const second = new Pricing(names, exactlyOnce);
  try {
    await second.start();
    await second.runUntil(ORDERS - first.handled);
  } finally {
    await second.close();
  }
  const pricedOrders = (await readTopic(priced, 'read_committed', ORDERS)).map(
    (record) => /** @type {{ order: number }} */ (JSON.parse(String(record.value))).order,
  );
  return { stoppedIn: first.stoppedIn, pricedOrders, totals: await totalsService({ priced, totals }, pricedOrders.length) };
}

it(
  'a plain, at-least-once service in the middle of an exactly-once chain: its restart writes a batch twice, and the exactly-once service after it counts the batch twice',
  async () => {
    const { stoppedIn, pricedOrders, totals } = await run(false);
    const right = sums(Array.from({ length: ORDERS }, (_, order) => order));
    const extra = sums(stoppedIn);
    console.log(
      `the pricing service stopped in orders ${stoppedIn[0]}-${stoppedIn.at(-1)}; ${pricedOrders.length} priced records for ${ORDERS} orders; totals ${[...totals].map(([customer, total]) => `${customer} ${total} (right: ${right.get(customer)})`).join(', ')}`,
    );
    assert.ok(stoppedIn.length > 0);
    assert.deepEqual(
      pricedOrders.filter((order, i) => pricedOrders.indexOf(order) !== i),
      stoppedIn,
      'the batch the pricing service stopped in is written twice',
    );
    for (const [customer, total] of right) {
      assert.equal(totals.get(customer), total + (extra.get(customer) ?? 0), `${customer}: too high by that batch`);
    }
  },
  TIMEOUT,
);

it('the fix: the pricing service exactly-once too: the writes of the batch it stopped in are aborted, and the totals are right', async () => {
  const { stoppedIn, pricedOrders, totals } = await run(true);
  assert.ok(stoppedIn.length > 0);
  assert.deepEqual(
    pricedOrders,
    Array.from({ length: ORDERS }, (_, order) => order),
    'each order priced once',
  );
  assert.deepEqual(totals, sums(Array.from({ length: ORDERS }, (_, order) => order)));
});
