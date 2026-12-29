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

// Use case: an exactly-once application joins two topics, orders and their
// payments, keyed by order id, and writes a paid order once both halves are
// in, whichever came first: a payment can arrive before its order. The half
// that waits for its match is saved in a compacted topic, and deleted with
// a tombstone once matched, in the same transaction as the batch's results
// and the offsets of both topics, which one consumer reads. When the
// application starts, its initTransactions() aborts whatever the instance
// before it left open, and it rebuilds the waiting halves from the compacted
// topic at read_committed. An instance crashes mid-batch; the next one, with
// the same transactional.id, redoes the batch from the last commit of each
// topic: each order is paid once, and nothing is left waiting.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('join topics');

const ORDERS = 30;

/**
 * The halves waiting in the compacted topic `topic`: each key's last value
 * at read_committed, read to the last stable offset, without the deleted.
 *
 * @param {string} topic
 * @returns {Promise<Map<string, string>>}
 */
async function waitingHalves(topic) {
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
    /** @type {Map<string, string>} */
    const waiting = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) {
        if (record.value === null) waiting.delete(String(record.key));
        else waiting.set(String(record.key), record.value);
      }
    }
    return waiting;
  } finally {
    await reader.close();
  }
}

/** An instance of the application. */
class Join {
  /**
   * @param {{ group: string, transactionalId: string, orders: string, payments: string, waiting: string, paid: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 8 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /** @type {Map<string, string>} */
    this.waiting = new Map();
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    this.waiting = await waitingHalves(this.names.waiting);
    await this.consumer.subscribe([this.names.orders, this.names.payments]);
  }

  /**
   * Handles the next batch; with `crash`, the instance dies once the batch's
   * results are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const record of batch) {
      const order = String(record.key);
      const half = `${record.topic === this.names.orders ? 'order' : 'payment'}=${record.value}`;
      const other = this.waiting.get(order);
      if (other === undefined) {
        this.waiting.set(order, half);
        await this.producer.send(new ProducerRecord({ topic: this.names.waiting, key: order, value: half }));
      } else {
        this.waiting.delete(order);
        const [first, second] = [half, other].sort();
        await this.producer.send(new ProducerRecord({ topic: this.names.paid, key: order, value: `${first} ${second}` }));
        await this.producer.send(new ProducerRecord({ topic: this.names.waiting, key: order, value: null }));
      }
    }
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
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

it(
  'orders joined with payments that can come first, the waiting halves in a compacted topic written in the same transaction: after a crash mid-batch the next instance rebuilds them and redoes the batch, and each order is paid once',
  async () => {
    const orders = await newTopic('orders');
    const payments = await newTopic('payments');
    const waiting = await newTopic('join-waiting', 1, { configs: { 'cleanup.policy': 'compact' } });
    const paid = await newTopic('paid-orders');
    // Orders in order; their payments in another order, a third of them
    // before any order.
    await produce(
      payments,
      Array.from({ length: ORDERS / 3 }, (_, i) => ({ key: `order-${ORDERS - 1 - i}`, value: `card-${ORDERS - 1 - i}` })),
    );
    await produce(
      orders,
      Array.from({ length: ORDERS }, (_, i) => ({ key: `order-${i}`, value: `book-${i}` })),
    );
    await produce(
      payments,
      Array.from({ length: (2 * ORDERS) / 3 }, (_, i) => ({ key: `order-${i}`, value: `card-${i}` })),
    );
    const names = { group: freshName('group'), transactionalId: freshName('join-0'), orders, payments, waiting, paid };

    const crashed = new Join(names);
    await crashed.start();
    await crashed.step();
    await crashed.step();
    const atCommit = new Map(crashed.waiting);
    await crashed.step({ crash: true });

    const restarted = new Join(names);
    try {
      await restarted.start();
      assert.ok(atCommit.size > 0);
      assert.deepEqual(restarted.waiting, atCommit, 'the halves waiting at the last commit, none of the crashed batch');
      const deadline = Date.now() + DEADLINE_MS;
      while (crashed.done + restarted.done < 2 * ORDERS) {
        assert.ok(Date.now() < deadline, `every order and payment handled within ${DEADLINE_MS / 1000} s`);
        await restarted.step();
      }
      assert.equal(restarted.waiting.size, 0);
    } finally {
      await restarted.close();
    }

    const joined = await readTopic(paid, 'read_committed', ORDERS);
    assert.deepEqual(
      joined.map((record) => `${record.key}: ${record.value}`).sort(),
      Array.from({ length: ORDERS }, (_, i) => `order-${i}: order=book-${i} payment=card-${i}`).sort(),
      'each order paid once',
    );
    assert.equal((await waitingHalves(waiting)).size, 0, 'nothing left waiting');
    assert.equal(await committedOffset(names.group, tp(orders)), BigInt(ORDERS));
    assert.equal(await committedOffset(names.group, tp(payments)), BigInt(ORDERS));
  },
  TIMEOUT,
);
