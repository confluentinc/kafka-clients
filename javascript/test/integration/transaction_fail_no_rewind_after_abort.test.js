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

// Failure: an exactly-once application aborts a batch whose work failed,
// here a call to another service that timed out, logs the error and polls
// on. abortTransaction() throws the batch's results away, but it does not
// move the consumer: its position is already after the batch, so the next
// poll returns the batch after it, whose commit sends offsets past the
// failed one. The failed batch is never done, with no error after the one
// logged, and a restart cannot bring it back. After an abort the application
// must seek each partition back to the batch's first offset (or to the
// group's committed offset), and the batch is done again: each result once.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  tp,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('no rewind after abort');

const TOTAL = 30;

/**
 * Runs the application to the end of the input; the work of its second
 * batch fails once, and the batch is aborted, then, with `rewind`, read
 * again from its first offset.
 *
 * @param {boolean} rewind
 */
async function run(rewind) {
  const names = { group: freshName('group'), input: await newTopic('shipments'), output: await newTopic('shipments-done') };
  await produce(names.input, values('shipment', TOTAL));
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
  const producer = transactionalProducer();
  /** @type {string[]} */
  const errors = [];
  let batches = 0;
  try {
    await producer.initTransactions();
    await consumer.subscribe([names.input]);
    const deadline = Date.now() + DEADLINE_MS;
    let next = 0n;
    while (next < BigInt(TOTAL)) {
      assert.ok(Date.now() < deadline, `the input handled within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(consumer);
      batches++;
      await producer.beginTransaction();
      try {
        for (const record of batch)
          await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: `${record.value}-done` }));
        if (batches === 2) throw new Error('the label service timed out');
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
        next = batch.nextOffsets().get(tp(names.input))?.offset ?? next;
      } catch (e) {
        errors.push(String(e));
        await producer.abortTransaction();
        const [first] = batch;
        if (rewind && first) await consumer.seek({ partition: tp(names.input), offset: first.offset });
      }
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  return { names, errors, batches };
}

it(
  'a batch aborted after its work failed, the application polling on without a seek: the next batch commits offsets past it, and its results are never written',
  async () => {
    const { names, errors, batches } = await run(false);
    assert.deepEqual(errors, ['Error: the label service timed out'], 'one error, logged');
    assert.equal(batches, 3);
    assert.equal(await committedOffset(names.group, tp(names.input)), BigInt(TOTAL), 'the group is at the end');
    const read = await readTopic(names.output, 'read_committed', TOTAL - 10);
    assert.deepEqual(
      read.map((record) => record.value),
      values('shipment', TOTAL)
        .filter((_, i) => i < 10 || i >= 20)
        .map(({ value }) => `${value}-done`),
      'shipments 10 to 19 are never done',
    );
  },
  TIMEOUT,
);

it('the same application seeking back to the batch after the abort: the batch is done again, each result once', async () => {
  const { names, errors, batches } = await run(true);
  assert.equal(errors.length, 1);
  assert.equal(batches, 4, 'the failed batch read again');
  const read = await readTopic(names.output, 'read_committed', TOTAL);
  assert.deepEqual(
    read.map((record) => record.value),
    values('shipment', TOTAL).map(({ value }) => `${value}-done`),
  );
});
