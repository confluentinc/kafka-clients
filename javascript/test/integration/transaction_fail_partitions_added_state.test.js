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

// Failure: an exactly-once application keeps each customer's running total,
// with its state per input partition, as Kafka Streams keeps a store per
// task: the instance that owns a partition holds the state of its keys, and
// a key's records all go to one partition. To take more load, the input
// topic gets more partitions, here 2 to 4. The producers now spread the keys
// over 4 partitions, and about half of the customers' new orders go to a
// partition that holds no state for them: their totals start again from
// zero, with no error. The old totals stay in the old partition's state,
// never added to again. The fix: do not add partitions under a keyed,
// stateful application; move to a new topic with more partitions, the old
// records copied over in order (transaction_use_more_partitions), so that
// the state is built again from each key's whole history.

const assert = require('node:assert/strict');

const { Admin, NewPartitions } = require('@confluentinc/kafka-javascript/admin');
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
  sleep,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('partitions added under a stateful application');

const CUSTOMERS = 8;
const BEFORE = 40;
const ORDERS = 80;

/** @param {number} order */
const amount = (order) => order + 1;

/**
 * @param {number} from
 * @param {number} to
 */
function orders(from, to) {
  return Array.from({ length: to - from }, (_, i) => ({ key: `customer-${(from + i) % CUSTOMERS}`, value: `order-${from + i}` }));
}

/** The application: a transaction a batch, each input partition's totals on their own. */
class App {
  /** @param {{ group: string, input: string, output: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer();
    /**
     * Each input partition's totals.
     *
     * @type {Map<number, Map<string, number>>}
     */
    this.state = new Map();
    this.handled = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  async step() {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      const order = Number(String(record.value).split('-')[1]);
      const totals = this.state.get(record.partition) ?? new Map();
      this.state.set(record.partition, totals);
      const total = (totals.get(String(record.key)) ?? 0) + amount(order);
      totals.set(String(record.key), total);
      await this.producer.send(
        new ProducerRecord({
          topic: this.names.output,
          key: record.key,
          value: JSON.stringify({ order, partition: record.partition, total }),
        }),
      );
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.handled += batch.count();
  }

  /** @param {number} count */
  async runUntil(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.handled < count) {
      assert.ok(Date.now() < deadline, `${count} orders within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Adds partitions to `topic`, and waits until the broker has them.
 *
 * @param {string} topic
 * @param {number} count
 */
async function addPartitions(topic, count) {
  const admin = Admin.create(clientConfigs());
  try {
    await admin
      .createPartitions({ newPartitions: { [topic]: NewPartitions.increaseTo(count) } })
      .all()
      .get();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await admin.describeTopics([topic]).allTopicNames()?.get())?.get(topic)?.partitions.length !== count) {
      assert.ok(Date.now() < deadline, `${count} partitions within ${DEADLINE_MS / 1000} s`);
      await sleep(200);
    }
  } finally {
    await admin.close();
  }
}

/** @param {string} output each result, in the order written */
async function results(output) {
  return (await readTopic(output, 'read_committed', ORDERS)).map((record) => ({
    customer: String(record.key),
    .../** @type {{ order: number, partition: number, total: number }} */ (JSON.parse(String(record.value))),
  }));
}

/** @param {number} customer each customer's right total */
function rightTotal(customer) {
  return Array.from({ length: ORDERS }, (_, order) => order)
    .filter((order) => order % CUSTOMERS === customer)
    .reduce((sum, order) => sum + amount(order), 0);
}

it(
  'partitions added to the input of an application with its state per partition: the customers whose new orders go to another partition start again from zero, and their totals are wrong, with no error',
  async () => {
    const input = await newTopic('orders', 2);
    const output = await newTopic('orders-totals');
    const app = new App({ group: freshName('group'), input, output });
    try {
      await app.start();
      await produce(input, orders(0, BEFORE));
      await app.runUntil(BEFORE);
      await addPartitions(input, 4);
      await produce(input, orders(BEFORE, ORDERS));
      await app.runUntil(ORDERS);
    } finally {
      await app.close();
    }

    const read = await results(output);
    assert.equal(read.length, ORDERS, 'each order once');
    /** @type {string[]} */
    const moved = [];
    for (let customer = 0; customer < CUSTOMERS; customer++) {
      const own = read.filter((result) => result.customer === `customer-${customer}`);
      const before = new Set(own.filter(({ order }) => order < BEFORE).map(({ partition }) => partition));
      const after = new Set(own.filter(({ order }) => order >= BEFORE).map(({ partition }) => partition));
      assert.equal(before.size, 1);
      assert.equal(after.size, 1, "a customer's new orders all go to one partition");
      const last = own.at(-1)?.total;
      if ([...before][0] === [...after][0]) {
        assert.equal(last, rightTotal(customer), `customer-${customer}, still in its partition: right`);
        continue;
      }
      moved.push(`customer-${customer} ${[...before][0]} -> ${[...after][0]}: ${last}, right ${rightTotal(customer)}`);
      const firstAfter = own.find(({ order }) => order >= BEFORE);
      assert.equal(firstAfter?.total, amount(firstAfter?.order ?? -1), `customer-${customer}: its total starts again from zero`);
      const sinceTheChange = own.filter(({ order }) => order >= BEFORE).reduce((sum, { order }) => sum + amount(order), 0);
      assert.equal(last, sinceTheChange, `customer-${customer}: only the orders since the change count`);
    }
    console.log(`${moved.length} of ${CUSTOMERS} customers moved partition: ${moved.join('; ')}`);
    assert.ok(moved.length > 0, 'some customers moved partition');
  },
  TIMEOUT,
);

it("the fix: a new topic with 4 partitions, the old orders copied over in order: each customer's orders are in one partition, and every total is right", async () => {
  const old = await newTopic('orders', 2);
  await produce(old, orders(0, BEFORE));
  const input = await newTopic('orders-v2', 4);
  await produce(
    input,
    (await readTopic(old, 'read_committed', BEFORE)).map((record) => ({ key: String(record.key), value: String(record.value) })),
  );
  await produce(input, orders(BEFORE, ORDERS));
  const output = await newTopic('orders-totals');
  const app = new App({ group: freshName('group'), input, output });
  try {
    await app.start();
    await app.runUntil(ORDERS);
  } finally {
    await app.close();
  }

  const read = await results(output);
  for (let customer = 0; customer < CUSTOMERS; customer++) {
    const own = read.filter((result) => result.customer === `customer-${customer}`);
    assert.equal(new Set(own.map(({ partition }) => partition)).size, 1, `customer-${customer}: one partition`);
    assert.equal(own.at(-1)?.total, rightTotal(customer), `customer-${customer}: right`);
  }
});
