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

// Use case: an exactly-once invoicing service numbers each customer's
// invoices 1, 2, 3, ..., with no gap and no number twice, as tax rules
// often ask. Each customer's last number is kept in a compacted changelog
// topic, written in the same transaction as the batch's invoices and
// offsets, so a number is spent only when its invoice commits. A rejected
// order gets no invoice and no number. When a batch fails half-way, here
// as a PDF service fails once, the service aborts, reloads the numbers from
// the changelog at read_committed and reads the batch again, so the numbers
// the aborted batch handed out are handed out again. It also crashes
// mid-batch, and restarts with its transactional.id: initTransactions()
// comes before it reads the numbers, for the crashed transaction must be
// aborted first, or the read would wait at its records until it timed out.
// Readers at read_committed see each customer's invoices numbered without a
// gap or a repeat, one per accepted order, in order.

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

const it = useCaseTests('gapless numbers');

const ORDERS = 40;
const CUSTOMERS = 4;

/**
 * The `i`th order: `order-<i>:<amount>`, `invalid` for a rejected one,
 * `flaky` for the one whose PDF fails at the first try.
 *
 * @param {number} i
 */
function order(i) {
  const amount = i % 13 === 5 ? 'invalid' : i === 17 ? 'flaky' : String(10 + i);
  return { key: `customer-${i % CUSTOMERS}`, value: `order-${i}:${amount}` };
}

/**
 * Each customer's last committed invoice number, read from the changelog
 * `topic` at read_committed to its last stable offset.
 *
 * @param {string} topic
 * @returns {Promise<Map<string, number>>}
 */
async function lastNumbers(topic) {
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
    assert.ok(end !== null);
    /** @type {Map<string, number>} */
    const numbers = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) numbers.set(String(record.key), Number(record.value));
    }
    return numbers;
  } finally {
    await reader.close();
  }
}

/** The invoicing service. */
class Invoicer {
  /** @param {{ group: string, transactionalId: string, orders: string, invoices: string, numbers: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 8 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /** @type {Map<string, number>} */
    this.numbers = new Map();
    /** @type {Set<string>} orders whose PDF has failed once */
    this.failedOnce = new Set();
    this.aborts = 0;
    this.crashed = false;
    this.position = 0n;
  }

  async start() {
    // Before the read: it aborts a crashed predecessor's open transaction.
    await this.producer.initTransactions();
    this.numbers = await lastNumbers(this.names.numbers);
    await this.consumer.subscribe([this.names.orders]);
  }

  /** @param {{ crash?: boolean }} [options] */
  async step({ crash = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    try {
      /** @type {Set<string>} */
      const touched = new Set();
      for (const record of batch) {
        const customer = String(record.key);
        const [id, amount] = String(record.value).split(':');
        if (amount === 'invalid') continue;
        const number = (this.numbers.get(customer) ?? 0) + 1;
        this.numbers.set(customer, number);
        touched.add(customer);
        if (amount === 'flaky' && !this.failedOnce.has(String(id))) {
          this.failedOnce.add(String(id));
          throw new Error(`the PDF service failed for ${id}`);
        }
        await this.producer.send(new ProducerRecord({ topic: this.names.invoices, key: customer, value: `${customer}:${number}:${id}` }));
      }
      for (const customer of touched) {
        await this.producer.send(
          new ProducerRecord({ topic: this.names.numbers, key: customer, value: String(this.numbers.get(customer)) }),
        );
      }
      if (crash) {
        await this.producer.flush();
        await this.producer.close({ timeout: 0 });
        await this.consumer.close();
        this.crashed = true;
        return;
      }
      await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
      this.position = batch.nextOffsets().get(tp(this.names.orders))?.offset ?? this.position;
    } catch (e) {
      if (this.crashed) throw e;
      // The numbers handed out in the batch are not spent: back to the last
      // committed ones, and the batch again.
      await this.producer.abortTransaction();
      this.aborts++;
      this.numbers = await lastNumbers(this.names.numbers);
      const [first] = batch;
      assert.ok(first);
      await this.consumer.seek({ partition: tp(first.topic, first.partition), offset: first.offset });
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'invoice numbers per customer kept in a changelog written in the same transaction as the invoices: after an aborted batch and a crash, each customer has invoices numbered 1 to n, no gap, no repeat, one per accepted order',
  async () => {
    const orders = await newTopic('orders');
    const invoices = await newTopic('invoices');
    const numbers = await newTopic('invoice-numbers', 1, { configs: { 'cleanup.policy': 'compact' } });
    await produce(
      orders,
      Array.from({ length: ORDERS }, (_, i) => order(i)),
    );
    const names = { group: freshName('invoicer'), transactionalId: freshName('invoicer'), orders, invoices, numbers };

    const first = new Invoicer(names);
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (first.aborts === 0 || first.position < 24n) {
      assert.ok(Date.now() < deadline, `an aborted batch and 24 orders within ${DEADLINE_MS / 1000} s`);
      await first.step();
    }
    while (!first.crashed) {
      assert.ok(Date.now() < deadline, `a batch to crash in within ${DEADLINE_MS / 1000} s`);
      await first.step({ crash: true });
    }
    const second = new Invoicer(names);
    await second.start();
    try {
      while (second.position < BigInt(ORDERS)) {
        assert.ok(Date.now() < deadline, `every order within ${DEADLINE_MS / 1000} s`);
        await second.step();
      }
    } finally {
      await second.close();
    }

    const accepted = Array.from({ length: ORDERS }, (_, i) => order(i)).filter(({ value }) => !value.endsWith(':invalid'));
    const read = await readTopic(invoices, 'read_committed', accepted.length);
    const stored = (await readPartition(invoices)).length;
    console.log(
      `${read.length} invoices for ${accepted.length} accepted orders of ${ORDERS}; ${first.aborts} aborted batch, then a crash; the log holds ${stored} invoices, ${stored - read.length} of them with numbers handed out again`,
    );
    for (let c = 0; c < CUSTOMERS; c++) {
      const customer = `customer-${c}`;
      const own = accepted.filter(({ key }) => key === customer);
      assert.deepEqual(
        read.filter((record) => record.key === customer).map((record) => record.value),
        own.map(({ value }, n) => `${customer}:${n + 1}:${value.split(':')[0]}`),
        `${customer}: invoices 1 to ${own.length}, no gap, no repeat, in order`,
      );
    }
    assert.ok(stored > read.length, 'the aborted batches handed numbers out that were handed out again');
  },
  TIMEOUT,
);
