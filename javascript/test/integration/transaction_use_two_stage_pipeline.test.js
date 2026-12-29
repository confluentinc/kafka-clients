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

// Use case: two exactly-once services in a row, as in a pipeline of
// microservices, or a Kafka Streams topology that repartitions. The first
// reads orders keyed by order id and writes each to a topic keyed by
// customer; the second reads that topic at read_committed and keeps each
// customer's total, writing the new total for each order. Each service puts
// its results and its consumed offsets in one transaction, and the second,
// when it starts, rebuilds its totals from the totals it committed. Both
// crash mid-batch and start again with the same transactional.id: the
// second never reads the first one's aborted records, and each redoes its
// batch from its last commit. Every order counts once, end to end, though
// both topics hold the crashed batches' records too.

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
  readPartition,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('two-stage pipeline');

const ORDERS = 60;
const CUSTOMERS = 4;

/**
 * Each customer's last committed total in the totals topic `topic`, read at
 * read_committed to the last stable offset.
 *
 * @param {string} topic
 * @returns {Promise<Map<string, number>>}
 */
async function committedTotals(topic) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(topic);
    await reader.assign([partition]);
    const end = (await reader.endOffsets([partition])).get(partition);
    assert.ok(end !== null, `no end offset for ${topic}`);
    /** @type {Map<string, number>} */
    const totals = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) totals.set(String(record.key), Number(String(record.value).split(':')[2]));
    }
    return totals;
  } finally {
    await reader.close();
  }
}

/** A stage of the pipeline: an exactly-once service. */
class Stage {
  /**
   * @param {{ group: string, transactionalId: string, input: string }} names
   * @param {(record: import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>) => ProducerRecord<string, string>} transform
   */
  constructor(names, transform) {
    this.names = names;
    this.transform = transform;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.done = 0;
    this.crashed = false;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /**
   * Handles the next batch, if a poll returns one; with `crash`, the service
   * dies once the batch's results are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) await this.producer.send(this.transform(record));
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashed = true;
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * The first stage: each order, `customer:amount` keyed by its order id, to
 * the topic keyed by customer, as `order:amount`.
 *
 * @param {{ group: string, transactionalId: string, input: string }} names
 * @param {string} byCustomer
 */
function rekey(names, byCustomer) {
  return new Stage(names, (record) => {
    const [customer, amount] = String(record.value).split(':');
    return new ProducerRecord({ topic: byCustomer, key: customer, value: `${record.key}:${amount}` });
  });
}

/**
 * The second stage: each customer's total, rebuilt when it starts, and for
 * each order its new total, `order:amount:total` keyed by customer.
 *
 * @param {{ group: string, transactionalId: string, input: string }} names
 * @param {string} totalsTopic
 */
async function totals(names, totalsTopic) {
  /** @type {Map<string, number>} */
  let state = new Map();
  const stage = new Stage(names, (record) => {
    const customer = String(record.key);
    const [order, amount] = String(record.value).split(':');
    const total = (state.get(customer) ?? 0) + Number(amount);
    state.set(customer, total);
    return new ProducerRecord({ topic: totalsTopic, key: customer, value: `${order}:${amount}:${total}` });
  });
  await stage.start();
  state = await committedTotals(totalsTopic);
  return stage;
}

/**
 * Steps `stages` in turn until `done()` holds.
 *
 * @param {Stage[]} stages
 * @param {() => boolean} done
 * @param {string} what
 */
async function runUntil(stages, done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    for (const stage of stages) await stage.step();
  }
}

/**
 * Steps `stage` until a batch dies in it.
 *
 * @param {Stage} stage
 */
async function crashInBatch(stage) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!stage.crashed) {
    assert.ok(Date.now() < deadline, `no batch to crash in within ${DEADLINE_MS / 1000} s`);
    await stage.step({ crash: true });
  }
}

it(
  'two exactly-once services in a row, both crashing mid-batch and restarted: every order once in the topic between them and counted once in its customer total',
  async () => {
    const orders = await newTopic('orders', 3);
    const byCustomer = await newTopic('orders-by-customer', 3);
    const totalsTopic = await newTopic('customer-totals');
    const amounts = Array.from({ length: ORDERS }, (_, i) => ({
      order: `order-${i}`,
      customer: `customer-${i % CUSTOMERS}`,
      amount: i + 1,
    }));
    await produce(
      orders,
      amounts.map(({ order, customer, amount }, i) => ({ partition: i % 3, key: order, value: `${customer}:${amount}` })),
    );
    const first = { group: freshName('rekey'), transactionalId: freshName('rekey-0'), input: orders };
    const second = { group: freshName('totals'), transactionalId: freshName('totals-0'), input: byCustomer };

    const rekeyCrashed = rekey(first, byCustomer);
    const totalsCrashed = await totals(second, totalsTopic);
    await rekeyCrashed.start();
    await runUntil([rekeyCrashed, totalsCrashed], () => rekeyCrashed.done >= 20 && totalsCrashed.done >= 10, 'both stages under way');
    await crashInBatch(rekeyCrashed);
    await crashInBatch(totalsCrashed);

    const rekeyRestarted = rekey(first, byCustomer);
    const totalsRestarted = await totals(second, totalsTopic);
    try {
      await rekeyRestarted.start();
      await runUntil(
        [rekeyRestarted, totalsRestarted],
        () => totalsCrashed.done + totalsRestarted.done === ORDERS,
        'every order through both stages',
      );
      assert.equal(rekeyCrashed.done + rekeyRestarted.done, ORDERS);
    } finally {
      await rekeyRestarted.close();
      await totalsRestarted.close();
    }

    const between = await readTopic(byCustomer, 'read_committed', ORDERS);
    assert.deepEqual(
      between.map((record) => String(record.value).split(':')[0]).sort(),
      amounts.map(({ order }) => order).sort(),
      'each order once between the stages',
    );
    const results = await readTopic(totalsTopic, 'read_committed', ORDERS);
    for (let c = 0; c < CUSTOMERS; c++) {
      const customer = `customer-${c}`;
      const mine = amounts.filter((each) => each.customer === customer);
      let total = 0;
      /** @type {string[]} */
      const counted = [];
      for (const record of results.filter((each) => each.key === customer)) {
        const [order = '', amount, after] = String(record.value).split(':');
        total += Number(amount);
        assert.equal(Number(after), total, `${customer}: each total adds the order's amount to the one before`);
        counted.push(order);
      }
      assert.deepEqual(counted.sort(), mine.map(({ order }) => order).sort(), `${customer}: each order counted once`);
      assert.equal(
        total,
        mine.reduce((sum, { amount }) => sum + amount, 0),
      );
    }
    // The crashed batches are in the logs, aborted.
    let stored = 0;
    for (let partition = 0; partition < 3; partition++) stored += (await readPartition(byCustomer, partition)).length;
    assert.ok(stored > ORDERS, `${stored} records between the stages, ${ORDERS} of them committed`);
    assert.ok((await readPartition(totalsTopic)).length > ORDERS);
  },
  TIMEOUT,
);
