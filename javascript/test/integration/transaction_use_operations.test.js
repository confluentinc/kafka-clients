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

// Use case: operating the transactions of running applications with the
// admin client, as an operator's runbook or a monitoring job does.
// listTransactions finds an application's transactional ids, filtered by
// name pattern, state or age; describeTransactions shows an open
// transaction's partitions, producer, timeout and start, and the state of
// one that has ended. When an application hangs with a transaction open,
// which holds every read_committed reader of its partitions,
// fenceProducers aborts that transaction at once: the readers go on, the
// stuck producer's next call fails with ProducerFencedError, and a new
// instance with the same transactional.id starts as usual.
// (consumer_fail_stuck_transaction ends such a transaction the other way,
// with describeProducers and abortTransaction.)

const assert = require('node:assert/strict');

const { Admin, ListTransactionsOptions, TransactionState } = require('@confluentinc/kafka-javascript/admin');
const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  clientConfigs,
  endOffset,
  freshName,
  newTopic,
  readTopic,
  sleep,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('transaction operations');

/**
 * The transactional ids `options` lists, with their states' names, sorted.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {InstanceType<typeof ListTransactionsOptions>} options
 */
async function listed(admin, options) {
  const listings = await admin.listTransactions(options).all().get();
  return listings.map((listing) => `${listing.transactionalId()} ${listing.state()}`).sort();
}

/**
 * Waits until the coordinator describes `transactionalId`'s transaction in
 * `state`: a commit or abort returns once the coordinator has decided it,
 * and the state stays PrepareCommit or PrepareAbort while the markers are
 * written. Returns the description.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {string} transactionalId
 * @param {import('@confluentinc/kafka-javascript/admin').TransactionState} state
 */
async function described(admin, transactionalId, state) {
  const deadline = Date.now() + 10000;
  for (;;) {
    const description = await admin.describeTransactions([transactionalId]).description(transactionalId).get();
    if (description.state === state) return description;
    assert.ok(Date.now() < deadline, `${transactionalId} is still ${description.state} after 10 s, not ${state}`);
    await sleep(100);
  }
}

it(
  "an operator lists an application's transactions by name pattern, state and age, and describes the open one: its partitions, producer, timeout and start; once committed it is CompleteCommit",
  async () => {
    const topic = await newTopic('orders', 2);
    const prefix = freshName('shop');
    const openId = `${prefix}-open`;
    const doneId = `${prefix}-done`;
    const open = transactionalProducer({ 'transactional.id': openId, 'transaction.timeout.ms': 45000 });
    const done = transactionalProducer({ 'transactional.id': doneId });
    const admin = Admin.create(clientConfigs());
    try {
      await done.initTransactions();
      await done.beginTransaction();
      await done.send(new ProducerRecord({ topic, partition: 0, key: null, value: 'done' }));
      await done.commitTransaction();

      await open.initTransactions();
      const before = BigInt(Date.now());
      await open.beginTransaction();
      for (const partition of [0, 1]) await open.send(new ProducerRecord({ topic, partition, key: null, value: 'open' }));
      await open.flush();
      await sleep(2500);

      const pattern = new ListTransactionsOptions().filterOnTransactionalIdPattern(`${prefix}-.*`);
      assert.deepEqual(await listed(admin, pattern), [`${doneId} CompleteCommit`, `${openId} Ongoing`]);
      const ongoing = new ListTransactionsOptions().filterOnTransactionalIdPattern(`${prefix}-.*`).filterStates([TransactionState.ONGOING]);
      assert.deepEqual(await listed(admin, ongoing), [`${openId} Ongoing`]);
      const old = new ListTransactionsOptions().filterOnTransactionalIdPattern(`${prefix}-.*`).filterOnDuration(2000);
      assert.ok((await listed(admin, old)).includes(`${openId} Ongoing`), 'open for longer than 2 s');

      const description = await described(admin, openId, TransactionState.ONGOING);
      assert.deepEqual([...(description.topicPartitions ?? [])].map((partition) => `${partition.topic}-${partition.partition}`).sort(), [
        `${topic}-0`,
        `${topic}-1`,
      ]);
      assert.ok(description.producerId >= 0n);
      assert.equal(description.transactionTimeoutMs, 45000n);
      const start = description.transactionStartTimeMs;
      assert.ok(start !== null && start >= before && start <= BigInt(Date.now()), `started at ${start}, after ${before}`);

      await open.commitTransaction();
      const ended = await described(admin, openId, TransactionState.COMPLETE_COMMIT);
      assert.deepEqual([...(ended.topicPartitions ?? [])], []);
    } finally {
      await admin.close();
      await open.close();
      await done.close();
    }
  },
  TIMEOUT,
);

it(
  'a hung application holds its open transaction, and with it every read_committed reader: fenceProducers aborts it at once, the readers go on, the hung producer fails with ProducerFencedError, and a new instance with its transactional.id starts',
  async () => {
    const topic = await newTopic('orders');
    const hungId = freshName('hung');
    const hung = transactionalProducer({ 'transactional.id': hungId });
    const other = transactionalProducer();
    const admin = Admin.create(clientConfigs());
    try {
      await hung.initTransactions();
      await hung.beginTransaction();
      for (const { value } of values('hung', 3))
        await hung.send(new ProducerRecord({ topic, partition: 0, key: null, value: String(value) }));
      await hung.flush();
      // Another application commits after it: its records wait behind the
      // open transaction.
      await other.initTransactions();
      await other.beginTransaction();
      for (const { value } of values('later', 3))
        await other.send(new ProducerRecord({ topic, partition: 0, key: null, value: String(value) }));
      await other.commitTransaction();

      assert.ok((await endOffset(topic, 'read_committed')) < (await endOffset(topic, 'read_uncommitted')), 'readers are held');
      const fenced = Date.now();
      await admin.fenceProducers([hungId]).all().get();
      // The coordinator aborts the transaction and then leaves the id Empty,
      // as a new producer's initTransactions() does.
      await described(admin, hungId, TransactionState.EMPTY);
      assert.equal(await endOffset(topic, 'read_committed'), await endOffset(topic, 'read_uncommitted'), 'readers are not held');
      console.log(`the hung transaction was aborted ${Date.now() - fenced} ms after fenceProducers()`);
      assert.deepEqual(
        (await readTopic(topic, 'read_committed', 3)).map((record) => record.value),
        values('later', 3).map((record) => record.value),
      );

      await assert.rejects(hung.commitTransaction(), ProducerFencedError);
      await hung.close();

      const restarted = transactionalProducer({ 'transactional.id': hungId });
      await restarted.initTransactions();
      await restarted.beginTransaction();
      await restarted.send(new ProducerRecord({ topic, partition: 0, key: null, value: 'after-restart' }));
      await restarted.commitTransaction();
      await restarted.close();
      assert.deepEqual(
        (await readTopic(topic, 'read_committed', 4)).map((record) => record.value),
        [...values('later', 3).map((record) => record.value), 'after-restart'],
      );
    } finally {
      await admin.close();
      await hung.close();
      await other.close();
    }
  },
  TIMEOUT,
);
