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

// Failure: an application writes its results in transactions but saves its
// progress, the consumed offsets, with the consumer's own commitSync(),
// outside the transaction, so the two are not atomic. Committing the offsets
// before the transaction, a crash in between loses the batch: its results
// are aborted, its offsets committed, and the restarted application goes on
// after it. Committing them after, the same crash writes the batch twice: its
// results are committed, its offsets not, and the restarted application does
// it again. sendOffsetsToTransaction() puts the offsets in the transaction,
// and with it the same crash neither loses nor doubles a record.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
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
  values,
} = require('./_use_cases');

const it = useCaseTests('offsets outside the transaction');

const COUNT = 15;

/**
 * @typedef {'commitSync before the transaction' | 'commitSync after the transaction' | 'sendOffsetsToTransaction'} Progress
 */

/**
 * Runs the application over the 15 records of a new topic, 5 a batch, its
 * first instance crashing in the second batch between saving the progress
 * and committing the results, or the other way round, as `progress` orders
 * them, and a second instance, with the same group and transactional.id,
 * doing the rest; the results at read_committed.
 *
 * @param {Progress} progress
 */
async function runWithCrash(progress) {
  const input = await newTopic('in');
  const output = await newTopic('out');
  await produce(input, values('order', COUNT));
  const group = freshName('group');
  const transactionalId = freshName('app-0');

  /**
   * One instance: handles batches until it has handled the input's last
   * record, or until it crashes in its batch `crashIn`.
   *
   * @param {number} [crashIn]
   */
  const instance = async (crashIn) => {
    const consumer = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
    const producer = transactionalProducer({ 'transactional.id': transactionalId });
    try {
      await producer.initTransactions();
      await consumer.subscribe([input]);
      for (let batchNumber = 1, last = -1n; last < BigInt(COUNT - 1); batchNumber++) {
        const batch = await nextBatch(consumer);
        await producer.beginTransaction();
        for (const record of batch)
          await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: String(record.value).toUpperCase() }));
        const crash = batchNumber === crashIn;
        if (progress === 'sendOffsetsToTransaction') {
          await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
          if (crash) return;
          await producer.commitTransaction();
        } else if (progress === 'commitSync before the transaction') {
          await consumer.commitSync({ offsets: batch.nextOffsets() });
          if (crash) return;
          await producer.commitTransaction();
        } else {
          await producer.commitTransaction();
          if (crash) return;
          await consumer.commitSync({ offsets: batch.nextOffsets() });
        }
        for (const record of batch) if (record.offset > last) last = record.offset;
      }
    } finally {
      // A crash leaves the transaction open: the next instance's
      // initTransactions() aborts it.
      await consumer.close();
      await producer.close({ timeout: 0 });
    }
  };
  await instance(2);
  await instance();
  const committed = Number(await committedOffset(group, tp(input)));
  return { results: (await readTopic(output, 'read_committed', COUNT - 5)).map((record) => record.value), committed };
}

const ORDERS = values('ORDER', COUNT).map((record) => String(record.value));

it(
  'offsets saved with commitSync() before the transaction commits: a crash in between loses the batch, whose results are aborted while the restarted app goes on after it',
  async () => {
    const { results, committed } = await runWithCrash('commitSync before the transaction');
    assert.deepEqual(results, [...ORDERS.slice(0, 5), ...ORDERS.slice(10)], 'ORDER-5 to ORDER-9 are lost');
    assert.equal(committed, COUNT);
  },
  TIMEOUT,
);

it(
  'offsets saved with commitSync() after the transaction commits: a crash in between writes the batch twice, as the restarted app does it again',
  async () => {
    const { results, committed } = await runWithCrash('commitSync after the transaction');
    assert.deepEqual(results, [...ORDERS.slice(0, 10), ...ORDERS.slice(5)], 'ORDER-5 to ORDER-9 twice');
    assert.equal(committed, COUNT);
  },
  TIMEOUT,
);

it(
  'offsets sent with sendOffsetsToTransaction(), in the transaction: the same crash neither loses nor doubles a record',
  async () => {
    const { results, committed } = await runWithCrash('sendOffsetsToTransaction');
    assert.deepEqual(results, ORDERS);
    assert.equal(committed, COUNT);
  },
  TIMEOUT,
);
