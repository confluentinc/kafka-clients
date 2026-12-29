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
// in memory and writes the new total with each order. When a batch fails
// before its commit, here a fraud check that times out once, it aborts the
// transaction and tries the same batch again. The abort takes back the
// results and the offsets, but not the totals in memory, already raised by
// the failed try: the second try adds the batch's amounts once more. Each
// order's result is still in the output once, as the transaction promises,
// but the totals are too high from that batch on, and nothing fails. The fix:
// keep a copy of the totals before the batch and put it back on an abort; or,
// with the state in a changelog topic written in the same transaction,
// reload it from there (as transaction_use_gapless_numbers does).

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('memory not rolled back');

const ORDERS = 30;
const CUSTOMERS = 3;

/** @param {number} order */
const amount = (order) => order + 1;

/** @param {Iterable<number>} orders each customer's sum of the orders' amounts */
function sums(orders) {
  /** @type {Map<string, number>} */
  const sum = new Map();
  for (const order of orders) sum.set(`customer-${order % CUSTOMERS}`, (sum.get(`customer-${order % CUSTOMERS}`) ?? 0) + amount(order));
  return sum;
}

/**
 * Runs the application over every order: a transaction a batch; the second
 * batch's fraud check times out once, and the batch is tried again. With
 * `fixed`, the totals are put back to their copy from before the batch on an
 * abort.
 *
 * @param {{ group: string, input: string, output: string }} names
 * @param {{ fixed: boolean }} options
 */
async function run(names, { fixed }) {
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
  const producer = transactionalProducer();
  await producer.initTransactions();
  await consumer.subscribe([names.input]);
  /** @type {Map<string, number>} */
  let totals = new Map();
  let checks = 0;
  /** @type {number[]} */
  let retried = [];
  let read = 0;
  const deadline = Date.now() + DEADLINE_MS;
  try {
    while (read < ORDERS) {
      assert.ok(Date.now() < deadline, `every order within ${DEADLINE_MS / 1000} s`);
      const batch = await consumer.poll(200);
      if (batch.isEmpty()) continue;
      for (;;) {
        const copy = new Map(totals);
        await producer.beginTransaction();
        try {
          for (const record of batch) {
            const order = Number(String(record.value).split('-')[1]);
            const total = (totals.get(String(record.key)) ?? 0) + amount(order);
            totals.set(String(record.key), total);
            await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: JSON.stringify({ order, total }) }));
          }
          if (++checks === 2) throw new Error('fraud check timed out');
          await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
          await producer.commitTransaction();
          break;
        } catch (e) {
          if (!(e instanceof Error) || e.message !== 'fraud check timed out') throw e;
          await producer.abortTransaction();
          retried = [...batch].map((record) => Number(String(record.value).split('-')[1]));
          if (fixed) totals = copy;
        }
      }
      read += batch.count();
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  const results = (await readTopic(names.output, 'read_committed', ORDERS)).map((record) => ({
    customer: String(record.key),
    .../** @type {{ order: number, total: number }} */ (JSON.parse(String(record.value))),
  }));
  /** @type {Map<string, number>} */
  const finalTotals = new Map();
  for (const { customer, total } of results) finalTotals.set(customer, total);
  return { results, finalTotals, retried };
}

/** @param {string} what */
async function setUp(what) {
  const input = await newTopic(what);
  const output = await newTopic(`${what}-totals`);
  await produce(
    input,
    Array.from({ length: ORDERS }, (_, order) => ({ key: `customer-${order % CUSTOMERS}`, value: `order-${order}` })),
  );
  return { group: freshName('group'), input, output };
}

it(
  "totals kept in memory, not rolled back when a batch's transaction is aborted and tried again: each result is written once, but the totals count that batch twice",
  async () => {
    const { results, finalTotals, retried } = await run(await setUp('orders'), { fixed: false });
    const right = sums(Array.from({ length: ORDERS }, (_, order) => order));
    const extra = sums(retried);
    console.log(
      `orders ${retried[0]}-${retried.at(-1)} tried twice; totals ${[...finalTotals].map(([customer, total]) => `${customer} ${total} (right: ${right.get(customer)})`).join(', ')}`,
    );
    assert.ok(retried.length > 0, 'a batch was tried again');
    assert.deepEqual(
      results.map(({ order }) => order),
      Array.from({ length: ORDERS }, (_, order) => order),
      'each order once in the output: the aborted results are gone',
    );
    for (const [customer, total] of right) {
      assert.equal(finalTotals.get(customer), total + (extra.get(customer) ?? 0), `${customer}: too high by the batch tried again`);
    }
  },
  TIMEOUT,
);

it('the fix: a copy of the totals from before the batch, put back on an abort: the totals are right', async () => {
  const { results, finalTotals, retried } = await run(await setUp('orders'), { fixed: true });
  assert.ok(retried.length > 0, 'a batch was tried again');
  assert.equal(results.length, ORDERS);
  assert.deepEqual(finalTotals, sums(Array.from({ length: ORDERS }, (_, order) => order)));
});
