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

// Failure: an exactly-once application keeps each customer's running total
// in a compacted changelog topic, written in the same transaction as its
// results, and loads the totals from there when it starts: it reads the
// changelog until a poll comes back empty, taken as the end. A poll comes
// back empty as well when a fetch is slow, as with a busy broker, a new
// connection, or a changelog too big for one fetch; here the broker holds
// the reader's first fetch for 1.5 s. The application then starts with no
// totals, and every customer's total starts again from zero, with no error.
// The fix: read the changelog up to its end offset, taken before reading
// (transaction_use_gapless_numbers does so).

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
  tp,
  transactionalProducer,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

const it = useCaseTests('state loaded until the first empty poll');

const ORDERS = 60;
const CUSTOMERS = 3;
const SLOW_MS = 1500;

/** @param {number} order */
const amount = (order) => order + 1;

/**
 * Each customer's total over `orders`.
 *
 * @param {number[]} orders
 */
function sums(orders) {
  /** @type {Map<string, number>} */
  const sum = new Map();
  for (const order of orders) sum.set(`customer-${order % CUSTOMERS}`, (sum.get(`customer-${order % CUSTOMERS}`) ?? 0) + amount(order));
  return sum;
}

/** @param {number} count */
const upTo = (count) => Array.from({ length: count }, (_, order) => order);

/**
 * The totals in `changelog`, read with a consumer of client id `clientId`:
 * with `toEnd`, up to the end offset taken before reading; else, until a
 * poll comes back empty.
 *
 * @param {string} changelog
 * @param {string} clientId
 * @param {boolean} toEnd
 */
async function loadTotals(changelog, clientId, toEnd) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'client.id': clientId,
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(changelog);
    await reader.assign([partition]);
    /** @type {Map<string, number>} */
    const totals = new Map();
    if (toEnd) {
      const end = (await reader.endOffsets([partition])).get(partition);
      assert.ok(end !== null);
      const deadline = Date.now() + DEADLINE_MS;
      while ((await reader.position(partition)) < end) {
        assert.ok(Date.now() < deadline, `${changelog} read to ${end} within ${DEADLINE_MS / 1000} s`);
        for (const record of await reader.poll(200)) totals.set(String(record.key), Number(record.value));
      }
    } else {
      for (;;) {
        const batch = await reader.poll(200);
        if (batch.isEmpty()) break;
        for (const record of batch) totals.set(String(record.key), Number(record.value));
      }
    }
    return totals;
  } finally {
    await reader.close();
  }
}

/** The application: a transaction a batch, each new total written to the results and the changelog. */
class App {
  /**
   * @param {{ group: string, input: string, output: string, changelog: string }} names
   * @param {{ toEnd: boolean }} options
   */
  constructor(names, { toEnd }) {
    this.names = names;
    this.toEnd = toEnd;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer();
    this.readerId = freshName('totals-reader');
    /** @type {Map<string, number>} */
    this.totals = new Map();
    this.loaded = 0;
    this.handled = 0;
  }

  async start() {
    await this.producer.initTransactions();
    this.totals = await loadTotals(this.names.changelog, this.readerId, this.toEnd);
    this.loaded = this.totals.size;
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {number} count */
  async runUntil(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.handled < count) {
      assert.ok(Date.now() < deadline, `${count} orders within ${DEADLINE_MS / 1000} s`);
      const batch = await this.consumer.poll(200);
      if (batch.isEmpty()) continue;
      await this.producer.beginTransaction();
      for (const record of batch) {
        const order = Number(String(record.value).split('-')[1]);
        const total = (this.totals.get(String(record.key)) ?? 0) + amount(order);
        this.totals.set(String(record.key), total);
        await this.producer.send(
          new ProducerRecord({ topic: this.names.output, key: record.key, value: JSON.stringify({ order, total }) }),
        );
        await this.producer.send(new ProducerRecord({ topic: this.names.changelog, key: record.key, value: String(total) }));
      }
      await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
      this.handled += batch.count();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * The application handles the first half of the orders and stops; on its
 * restart, the broker holds the totals reader's first fetch, and it handles
 * the rest.
 *
 * @param {{ toEnd: boolean }} options
 */
async function run({ toEnd }) {
  const input = await newTopic('orders');
  const output = await newTopic('orders-totals');
  const changelog = await newTopic('totals-changelog', 1, { configs: { 'cleanup.policy': 'compact' } });
  const names = { group: freshName('group'), input, output, changelog };
  await produce(
    input,
    upTo(ORDERS).map((order) => ({ key: `customer-${order % CUSTOMERS}`, value: `order-${order}` })),
  );
  const first = new App(names, { toEnd });
  try {
    await first.start();
    await first.runUntil(ORDERS / 2);
  } finally {
    await first.close();
  }
  const second = new App(names, { toEnd });
  try {
    await withSlowRequests({ handler: 'handleFetchRequest', clientId: second.readerId, count: 1, delayMs: SLOW_MS }, () => second.start());
    await second.runUntil(ORDERS - first.handled);
  } finally {
    await second.close();
  }
  /** @type {Map<string, number>} */
  const totals = new Map();
  for (const record of await readTopic(output, 'read_committed', ORDERS)) {
    totals.set(String(record.key), /** @type {{ total: number }} */ (JSON.parse(String(record.value))).total);
  }
  return { totals, handledFirst: first.handled, loaded: second.loaded };
}

it(
  'totals loaded from the changelog until the first empty poll, with the first fetch slow: the application starts with no totals, and they start again from zero',
  async () => {
    const { totals, handledFirst, loaded } = await run({ toEnd: false });
    const right = sums(upTo(ORDERS));
    console.log(
      `the restart loaded ${loaded} totals; then ${[...totals].map(([customer, total]) => `${customer} ${total} (right: ${right.get(customer)})`).join(', ')}`,
    );
    assert.equal(loaded, 0, 'the first poll came back empty, taken as the end of the changelog');
    assert.deepEqual(totals, sums(upTo(ORDERS).slice(handledFirst)), 'every total counts only the orders since the restart');
  },
  TIMEOUT,
);

it('the fix: the changelog read up to its end offset: with the same slow fetch, every total is loaded, and right', async () => {
  const { totals, loaded } = await run({ toEnd: true });
  assert.equal(loaded, CUSTOMERS);
  assert.deepEqual(totals, sums(upTo(ORDERS)));
});
