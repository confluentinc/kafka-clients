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

// Use case: a topic needs more partitions, to spread its load over more
// consumers, but adding partitions in place would send many keys to another
// partition than their older records (producer_fail_partitions_added). The
// team creates a new topic with more partitions instead, and copies the old
// one into it with an exactly-once copier: each batch's copies, with their
// keys, timestamps and headers, and the batch's consumed offsets go in one
// transaction. The producer hashes each key to one partition of the new
// topic, and the copier reads each old partition in order, so each key's
// records stay in one partition, in their order. The copier crashes
// mid-copy and restarts with the same transactional.id: the open
// transaction is aborted, the batch copied again, and readers of the new
// topic at read_committed see each record once.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  produce,
  readPartition,
  readTopic,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('more partitions');

const CUSTOMERS = 12;
const ORDERS_EACH = 5;
const TOTAL = CUSTOMERS * ORDERS_EACH;
const OLD_PARTITIONS = 2;
const NEW_PARTITIONS = 6;
const START = Date.UTC(2026, 0, 1);

/** The copier: an exactly-once copy of one topic into another. */
class Copier {
  /** @param {{ group: string, transactionalId: string, from: string, to: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.copied = 0;
    /** @type {number | null} the size of the batch it crashed in */
    this.crashedIn = null;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.from]);
  }

  /**
   * Copies the next batch, if a poll returns one; with `crash`, the copier
   * dies once the batch's copies are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      await this.producer.send(
        new ProducerRecord({
          topic: this.names.to,
          partition: null,
          timestamp: record.timestamp,
          key: record.key,
          value: record.value,
          headers: record.headers,
        }),
      );
    }
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashedIn = batch.count();
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.copied += batch.count();
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'copying a topic into a new one with more partitions, exactly once, with a crash mid-copy: each record once, each key in one partition and in order, timestamps and headers kept',
  async () => {
    const from = await newTopic('orders', OLD_PARTITIONS);
    const to = await newTopic('orders-wider', NEW_PARTITIONS);
    /** @type {{ key: string, value: string, timestamp: bigint, headers: [string, Uint8Array][] }[]} */
    const orders = [];
    for (let i = 0; i < ORDERS_EACH; i++) {
      for (let c = 0; c < CUSTOMERS; c++) {
        orders.push({
          key: `customer-${c}`,
          value: `customer-${c}:order-${i}`,
          timestamp: BigInt(START + orders.length * 1000),
          headers: [['source', Buffer.from(c % 2 ? 'web' : 'mobile')]],
        });
      }
    }
    await produce(from, orders);
    const names = { group: freshName('copier'), transactionalId: freshName('copier'), from, to };

    const first = new Copier(names);
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (first.copied < 20) {
      assert.ok(Date.now() < deadline, `20 records copied within ${DEADLINE_MS / 1000} s`);
      await first.step();
    }
    while (first.crashedIn === null) {
      assert.ok(Date.now() < deadline, `a batch to crash in within ${DEADLINE_MS / 1000} s`);
      await first.step({ crash: true });
    }
    const second = new Copier(names);
    await second.start();
    try {
      while (first.copied + second.copied < TOTAL) {
        assert.ok(Date.now() < deadline, `the copy finished within ${DEADLINE_MS / 1000} s`);
        await second.step();
      }
    } finally {
      await second.close();
    }

    const copies = await readTopic(to, 'read_committed', TOTAL);
    assert.deepEqual(copies.map((record) => record.value).sort(), orders.map((order) => order.value).sort(), 'each record once');
    const byValue = new Map(orders.map((order) => [order.value, order]));
    for (const copy of copies) {
      const order = byValue.get(String(copy.value));
      assert.ok(order);
      assert.equal(copy.timestamp, order.timestamp, `${copy.value}: its timestamp`);
      assert.equal(copy.headers.lastHeader('source')?.value()?.toString(), order.headers[0][1].toString(), `${copy.value}: its header`);
    }
    for (let c = 0; c < CUSTOMERS; c++) {
      const own = copies.filter((record) => record.key === `customer-${c}`);
      assert.equal(new Set(own.map((record) => record.partition)).size, 1, `customer-${c} in one partition`);
      assert.deepEqual(
        own.map((record) => record.value),
        Array.from({ length: ORDERS_EACH }, (_, i) => `customer-${c}:order-${i}`),
        `customer-${c} in order`,
      );
    }
    const used = new Set(copies.map((record) => record.partition));
    let stored = 0;
    for (let partition = 0; partition < NEW_PARTITIONS; partition++) stored += (await readPartition(to, partition)).length;
    console.log(
      `${TOTAL} records from ${OLD_PARTITIONS} partitions to ${used.size} of ${NEW_PARTITIONS}; the crash left ${first.crashedIn} aborted copies in the log, ${stored} records stored in all`,
    );
    assert.ok(used.size > OLD_PARTITIONS, 'the keys spread over more partitions');
    assert.equal(stored, TOTAL + Number(first.crashedIn), 'the aborted copies are in the log, but no reader at read_committed sees them');
  },
  TIMEOUT,
);
