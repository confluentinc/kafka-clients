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

// Failure: an exactly-once application keeps state, each account's balance,
// in memory only, and writes each new balance in its transactions with the
// consumed offsets. Its offsets and its results are exact, but the state they
// stand on is not saved: when the instance is restarted, its balances start
// from zero, while the group's committed offsets say every payment before
// the restart is done. The new balances leave those payments out, and
// nothing can bring them back: every later balance is wrong, without an
// error. The state must come back from Kafka when the application starts:
// from a changelog written in the same transactions
// (transaction_use_running_totals), or, as here, from the balances the
// application has committed, read at read_committed after its
// initTransactions().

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

const it = useCaseTests('state in memory');

const TOTAL = 30;
const ACCOUNTS = 3;

/** 30 payments of 1 to 30 over three accounts. */
const PAYMENTS = Array.from({ length: TOTAL }, (_, i) => ({ key: `account-${i % ACCOUNTS}`, value: String(i + 1) }));

/**
 * Each account's balance after `payments`.
 *
 * @param {{ key: string, value: string }[]} payments
 */
function balancesAfter(payments) {
  /** @type {Map<string, number>} */
  const balances = new Map();
  for (const { key, value } of payments) balances.set(key, (balances.get(key) ?? 0) + Number(value));
  return balances;
}

/**
 * Each account's last balance in `topic` at read_committed, read to the last
 * stable offset.
 *
 * @param {string} topic
 */
async function committedBalances(topic) {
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
    const balances = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) balances.set(String(record.key), Number(record.value));
    }
    return balances;
  } finally {
    await reader.close();
  }
}

/**
 * Runs an instance of the application for `batches` batches, or to the end
 * of the input; with `rebuild`, it first rebuilds its balances from those
 * it has committed.
 *
 * @param {{ group: string, transactionalId: string, input: string, output: string }} names
 * @param {{ batches?: number, rebuild: boolean }} options
 */
async function run(names, { batches = Infinity, rebuild }) {
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
  const producer = transactionalProducer({ 'transactional.id': names.transactionalId });
  try {
    await producer.initTransactions();
    /** @type {Map<string, number>} */
    const balances = rebuild ? await committedBalances(names.output) : new Map();
    const startedWith = new Map(balances);
    await consumer.subscribe([names.input]);
    for (let done = 0, next = 0n; done < batches && next < BigInt(TOTAL); done++) {
      const batch = await nextBatch(consumer);
      await producer.beginTransaction();
      for (const record of batch) {
        const account = String(record.key);
        const balance = (balances.get(account) ?? 0) + Number(record.value);
        balances.set(account, balance);
        await producer.send(new ProducerRecord({ topic: names.output, key: account, value: String(balance) }));
      }
      await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      next = batch.nextOffsets().get(tp(names.input))?.offset ?? next;
    }
    return startedWith;
  } finally {
    await consumer.close();
    await producer.close();
  }
}

/**
 * The application handles two batches, is restarted, and handles the rest.
 *
 * @param {boolean} rebuild
 */
async function restartMidway(rebuild) {
  const names = {
    group: freshName('group'),
    transactionalId: freshName('balances-0'),
    input: await newTopic('payments'),
    output: await newTopic('balances'),
  };
  await produce(names.input, PAYMENTS);
  await run(names, { batches: 2, rebuild });
  const startedWith = await run(names, { rebuild });
  assert.equal(await committedOffset(names.group, tp(names.input)), BigInt(TOTAL), 'the group has every payment done');
  const updates = await readTopic(names.output, 'read_committed', TOTAL);
  assert.equal(updates.length, TOTAL, 'one balance update per payment, once');
  return { startedWith, balances: await committedBalances(names.output) };
}

it(
  'balances kept in memory only: the restarted instance starts them from zero while the group has the earlier payments done, so every balance after the restart leaves them out',
  async () => {
    const { startedWith, balances } = await restartMidway(false);
    assert.equal(startedWith.size, 0, 'the restarted instance starts with no balances');
    console.log(`final balances ${JSON.stringify([...balances])}, where the payments make ${JSON.stringify([...balancesAfter(PAYMENTS)])}`);
    assert.deepEqual(balances, balancesAfter(PAYMENTS.slice(20)), 'the balances count only the payments after the restart');
  },
  TIMEOUT,
);

it('balances rebuilt from those committed when the instance starts: the restarted instance goes on from them, and every balance is exact', async () => {
  const { startedWith, balances } = await restartMidway(true);
  assert.deepEqual(startedWith, balancesAfter(PAYMENTS.slice(0, 20)));
  assert.deepEqual(balances, balancesAfter(PAYMENTS));
});
