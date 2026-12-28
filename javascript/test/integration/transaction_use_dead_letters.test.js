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

// Use case: an exactly-once application sends the records it cannot handle,
// here orders whose amount does not parse, to a dead-letter topic, with the
// error and the record's origin in headers, and goes on. The dead letters
// go in the same transaction as the batch's results and offsets: when the
// application crashes mid-batch and the next instance, with the same
// transactional.id, does the batch again, each bad order is in the
// dead-letter topic once, at read_committed. A dead letter sent by a
// producer of its own, outside the transaction, is there twice: once from
// the crashed attempt and once from the retry.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  stringProducer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('dead letters in a transaction');

const ORDERS = 20;

/** Orders with an amount, every fifth one's unreadable. */
function orders() {
  return Array.from({ length: ORDERS }, (_, i) => ({ key: `order-${i}`, value: i % 5 === 3 ? `amount=${i}€` : `amount=${i}` }));
}

/** An instance of the application. */
class Checker {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string, dead: string }} names
   * @param {boolean} deadInTransaction whether the dead letters go in the transaction or through a producer of their own
   */
  constructor(names, deadInTransaction) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.deadProducer = deadInTransaction ? this.producer : stringProducer(clientConfigs());
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /**
   * Handles the next batch; with `crash`, the instance dies once the batch's
   * results and dead letters reached the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async handleBatch({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const record of batch) {
      const amount = /^amount=(\d+)$/.exec(String(record.value))?.[1];
      if (amount !== undefined) {
        await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `charged ${amount}` }));
        continue;
      }
      await this.deadProducer.send(
        new ProducerRecord({
          topic: this.names.dead,
          partition: null,
          key: record.key,
          value: record.value,
          headers: [
            ['error', Buffer.from(`unreadable amount: ${record.value}`)],
            ['origin', Buffer.from(`${record.topic}-${record.partition}@${record.offset}`)],
          ],
        }),
      );
    }
    if (crash) {
      await this.producer.flush();
      await this.deadProducer.flush();
      await this.close({ timeout: 0 });
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  /** @param {{ timeout: number }} [options] */
  async close(options) {
    await this.consumer.close();
    await (options ? this.producer.close(options) : this.producer.close());
    if (this.deadProducer !== this.producer) await this.deadProducer.close();
  }
}

/**
 * Runs the application over the orders, the first instance crashing in its
 * second batch; the keys of the dead letters at read_committed, and of the
 * results.
 *
 * @param {boolean} deadInTransaction
 */
async function runWithCrash(deadInTransaction) {
  const input = await newTopic('orders');
  await produce(input, orders());
  const names = {
    group: freshName('group'),
    transactionalId: freshName('checker-0'),
    input,
    output: await newTopic('charged'),
    dead: await newTopic('orders-dead'),
  };
  const crashed = new Checker(names, deadInTransaction);
  await crashed.start();
  await crashed.handleBatch();
  await crashed.handleBatch({ crash: true });
  const restarted = new Checker(names, deadInTransaction);
  try {
    await restarted.start();
    while (crashed.done + restarted.done < ORDERS) await restarted.handleBatch();
  } finally {
    await restarted.close();
  }
  const badOrders = orders().filter((order) => !/^amount=\d+$/.test(order.value)).length;
  return {
    dead: await readTopic(names.dead, 'read_committed', badOrders),
    results: await readTopic(names.output, 'read_committed', ORDERS - badOrders),
  };
}

it(
  'dead letters in the transaction: after a crash mid-batch and the retry, each bad order is in the dead-letter topic once, with its error and origin, and each good one charged once',
  async () => {
    const { dead, results } = await runWithCrash(true);
    assert.deepEqual(
      dead.map((record) => record.key),
      ['order-3', 'order-8', 'order-13', 'order-18'],
    );
    for (const record of dead) {
      assert.equal(record.headers.lastHeader('error')?.value()?.toString(), `unreadable amount: ${record.value}`);
      assert.match(String(record.headers.lastHeader('origin')?.value()), /^js-it-use-orders-.*-0@\d+$/);
    }
    assert.deepEqual(
      results.map((record) => record.key),
      orders()
        .filter((order) => /^amount=\d+$/.test(order.value))
        .map((order) => order.key),
    );
  },
  TIMEOUT,
);

it(
  'dead letters through a producer of their own, outside the transaction: the bad order of the crashed batch is in the dead-letter topic twice, while the good ones are charged once',
  async () => {
    const { dead, results } = await runWithCrash(false);
    assert.deepEqual(
      dead.map((record) => record.key),
      ['order-3', 'order-8', 'order-8', 'order-13', 'order-18'],
    );
    assert.equal(results.length, 16);
    assert.equal(new Set(results.map((record) => record.key)).size, 16);
  },
  TIMEOUT,
);
