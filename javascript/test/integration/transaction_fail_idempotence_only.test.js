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

// Failure: an application counts on the idempotent producer, on by default,
// for exactly once, and commits its offsets with commitSync() once a
// batch's results are written. Idempotence stops the repeats a producer
// makes itself: a retried send the broker already has is known by its
// producer id and sequence number and stored once
// (producer_use_retry_no_duplicates). It does not reach across a restart:
// an application that crashes after writing a batch's results, before its
// commitSync(), starts again with a new producer, so a new producer id,
// and writes the batch's results again from the last committed offset; the
// broker stores both copies, and readers get them twice. A transaction puts
// the results and the offsets together: the same crash with
// sendOffsetsToTransaction() leaves each result once.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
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
  values,
} = require('./_use_cases');

const it = useCaseTests('idempotence only');

const TOTAL = 30;

/**
 * Runs the application to the end of the input, or, with `crashInBatch`,
 * until that batch's results are on the brokers, where it crashes before it
 * commits the batch's offsets.
 *
 * @param {{ group: string, transactionalId: string, input: string, output: string }} names
 * @param {{ transactions: boolean, crashInBatch?: number }} options
 */
async function run(names, { transactions, crashInBatch = 0 }) {
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
  const producer = transactions
    ? transactionalProducer({ 'transactional.id': names.transactionalId })
    : stringProducer({ ...clientConfigs(), acks: 'all' });
  try {
    if (transactions) await producer.initTransactions();
    await consumer.subscribe([names.input]);
    const deadline = Date.now() + DEADLINE_MS;
    for (let batches = 1; ; batches++) {
      assert.ok(Date.now() < deadline, `the input handled within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(consumer);
      if (transactions) await producer.beginTransaction();
      const futures = [];
      for (const record of batch)
        futures.push(await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: `${record.value}-done` })));
      await producer.flush();
      for (const future of futures) await future.get();
      if (batches === crashInBatch) {
        await producer.close({ timeout: 0 });
        return;
      }
      if (transactions) {
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
      } else {
        await consumer.commitSync();
      }
      const last = [...batch].at(-1);
      if (last && last.offset === BigInt(TOTAL - 1)) return;
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
}

/**
 * The application crashes in its second batch and is started again.
 *
 * @param {boolean} transactions
 */
async function crashAndRestart(transactions) {
  const names = {
    group: freshName('group'),
    transactionalId: freshName('invoicer-0'),
    input: await newTopic('invoices'),
    output: await newTopic('invoices-done'),
  };
  await produce(names.input, values('invoice', TOTAL));
  await run(names, { transactions, crashInBatch: 2 });
  await run(names, { transactions });
  return names;
}

it(
  'an idempotent producer and commitSync() after the results: a crash between the two writes the batch again from a new producer id, and readers get its results twice',
  async () => {
    const names = await crashAndRestart(false);
    const expected = values('invoice', TOTAL).map(({ value }) => `${value}-done`);
    const twice = expected.slice(10, 20);
    const read = await readTopic(names.output, 'read_committed', TOTAL + twice.length);
    assert.deepEqual(
      read.map((record) => record.value),
      [...expected.slice(0, 20), ...twice, ...expected.slice(20)],
      'the second batch twice',
    );
    const { batches } = await fetchBatches(BOOTSTRAP, names.output, 0);
    const producerIds = [...new Set(batches.map((batch) => batch.producerId))];
    console.log(`the results were written by producer ids ${producerIds.join(', ')}`);
    assert.equal(producerIds.length, 2, 'the restarted application has a producer id of its own');
    assert.ok(
      producerIds.every((id) => id >= 0n),
      'both producers are idempotent',
    );
  },
  TIMEOUT,
);

it('the same crash with the offsets sent in the transaction: each result once', async () => {
  const names = await crashAndRestart(true);
  const read = await readTopic(names.output, 'read_committed', TOTAL);
  assert.deepEqual(
    read.map((record) => record.value),
    values('invoice', TOTAL).map(({ value }) => `${value}-done`),
  );
});
