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

// Use case: an application keeps state, each account's running balance, and
// keeps it exactly once: each batch's balance updates go to a compacted
// changelog topic in the same transaction as the batch's results and its
// offsets. The application keeps the balances in memory and, when it starts,
// rebuilds them from the changelog read at read_committed, after its
// initTransactions(), which aborts whatever the instance before it left
// open. An instance crashes mid-batch, its updates for the batch already in
// the log; the next one, with the same transactional.id, rebuilds the
// balances without them and does the batch again: every balance is exact.
// A rebuild at read_uncommitted would count the crashed batch twice.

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

const it = useCaseTests('running totals');

/**
 * Each account's balance in the changelog `topic`, its last update in the
 * log, as a reader at `isolation` reads it from the start to the end.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @returns {Promise<Map<string, number>>}
 */
async function rebuild(topic, isolation) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': isolation,
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(topic);
    await reader.assign([partition]);
    // At read_committed the end is the last stable offset: no transaction
    // left open is after it.
    const end = (await reader.endOffsets([partition])).get(partition);
    assert.notEqual(end, undefined);
    /** @type {Map<string, number>} */
    const balances = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < /** @type {bigint} */ (end)) {
      assert.ok(Date.now() < deadline, `the changelog read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) balances.set(String(record.key), Number(record.value));
    }
    return balances;
  } finally {
    await reader.close();
  }
}

/** An instance of the application. */
class Accounts {
  /**
   * @param {{ group: string, transactionalId: string, payments: string, changelog: string, balances: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /** @type {Map<string, number>} */
    this.balances = new Map();
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    this.balances = await rebuild(this.names.changelog, 'read_committed');
    await this.consumer.subscribe([this.names.payments]);
  }

  /**
   * Applies the next batch of payments; with `crash`, the instance dies
   * after its updates reached the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async applyBatch({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const record of batch) {
      const account = String(record.key);
      const balance = (this.balances.get(account) ?? 0) + Number(record.value);
      this.balances.set(account, balance);
      await this.producer.send(new ProducerRecord({ topic: this.names.changelog, key: account, value: String(balance) }));
      await this.producer.send(new ProducerRecord({ topic: this.names.balances, key: account, value: `${account}=${balance}` }));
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
  'balances in a changelog written in the same transaction: after a crash mid-batch the next instance rebuilds them at read_committed and redoes the batch, and every balance and update is exact, once',
  async () => {
    const payments = await newTopic('payments');
    const changelog = await newTopic('balances-changelog', 1, { configs: { 'cleanup.policy': 'compact' } });
    const balances = await newTopic('balances');
    // 30 payments of 1 to 30 over three accounts.
    const amounts = Array.from({ length: 30 }, (_, i) => ({ key: `acct-${i % 3}`, value: String(i + 1) }));
    await produce(payments, amounts);
    /** @type {Map<string, number>} */
    const expected = new Map();
    /** @type {string[]} */
    const updates = [];
    for (const { key, value } of amounts) {
      expected.set(key, (expected.get(key) ?? 0) + Number(value));
      updates.push(`${key}=${expected.get(key)}`);
    }
    const names = { group: freshName('group'), transactionalId: freshName('accounts-0'), payments, changelog, balances };

    const crashed = new Accounts(names);
    await crashed.start();
    await crashed.applyBatch();
    await crashed.applyBatch();
    const committedBefore = crashed.done;
    await crashed.applyBatch({ crash: true });

    const restarted = new Accounts(names);
    /** @type {Map<string, number>} */
    let uncommitted;
    try {
      await restarted.start();
      uncommitted = await rebuild(changelog, 'read_uncommitted');
      while (restarted.done < amounts.length - committedBefore) await restarted.applyBatch();
    } finally {
      await restarted.close();
    }

    assert.deepEqual(restarted.balances, expected);
    assert.deepEqual(await rebuild(changelog, 'read_committed'), expected, 'the changelog holds every exact balance');
    const results = await readTopic(balances, 'read_committed', updates.length);
    assert.deepEqual(
      results.map((record) => record.value),
      updates,
      'each update once, in order',
    );
    assert.equal(await committedOffset(names.group, tp(payments)), BigInt(amounts.length));
    // The crashed batch's updates are in the log, aborted: a rebuild that
    // read them would have started from balances counting it already.
    const atRestart = new Map([...expected].map(([account]) => [account, 0]));
    for (const { key, value } of amounts.slice(0, committedBefore + 5)) atRestart.set(key, (atRestart.get(key) ?? 0) + Number(value));
    assert.deepEqual(uncommitted, atRestart, 'read_uncommitted, at the restart, counted the crashed batch');
  },
  TIMEOUT,
);
