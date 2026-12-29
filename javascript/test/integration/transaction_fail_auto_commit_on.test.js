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

// Failure: an exactly-once application sends its offsets in its
// transactions but leaves the consumer's enable.auto.commit at its default,
// true, as Java's. The consumer then saves its position on its own: at
// polls, every auto.commit.interval.ms, and when it closes. The application
// handles a failed batch as many do, by aborting and exiting, so that the
// restart redoes the batch from the last commit; but its consumer's close()
// commits the position after the failed batch, and the restarted
// application starts there: the batch is never done, its results lost
// without an error. With enable.auto.commit=false, the offsets are only
// those the transactions commit, and the restart redoes the batch: each
// result once.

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
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('auto commit on');

const TOTAL = 30;

/**
 * Runs the application to the end of the input, or until a batch fails; a
 * failed batch is aborted and the application exits, closing its clients.
 * Returns the offsets of the records it committed, and of the failed batch.
 *
 * @param {{ group: string, input: string, output: string }} names
 * @param {{ autoCommit: boolean, failBatch?: number }} options `failBatch`, the batch that fails, counted from 1
 * @returns {Promise<{ committed: bigint[], failed: bigint[] }>}
 */
async function run(names, { autoCommit, failBatch = 0 }) {
  const configs = appConfigs(names.group, { 'max.poll.records': 10 });
  // The default, as an application that never sets it has it.
  if (autoCommit) delete configs['enable.auto.commit'];
  const consumer = stringConsumer(configs);
  const producer = transactionalProducer();
  /** @type {bigint[]} */
  const committed = [];
  /** @type {bigint[]} */
  const failed = [];
  try {
    await producer.initTransactions();
    await consumer.subscribe([names.input]);
    const deadline = Date.now() + DEADLINE_MS;
    let next = -1n;
    for (let batches = 1; next < BigInt(TOTAL); batches++) {
      assert.ok(Date.now() < deadline, `the input handled within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(consumer);
      await producer.beginTransaction();
      for (const record of batch)
        await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: `${record.value}-done` }));
      if (batches === failBatch) {
        // A check before the commit fails: abort and exit, for the restart
        // to redo the batch.
        await producer.abortTransaction();
        for (const record of batch) failed.push(record.offset);
        break;
      }
      await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      for (const record of batch) committed.push(record.offset);
      next = (committed.at(-1) ?? -1n) + 1n;
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  return { committed, failed };
}

/**
 * The application fails its second batch and exits, then starts again and
 * runs to the end of the input.
 *
 * @param {boolean} autoCommit
 */
async function failAndRestart(autoCommit) {
  const names = { group: freshName('group'), input: await newTopic('payments'), output: await newTopic('payments-done') };
  await produce(names.input, values('payment', TOTAL));
  const first = await run(names, { autoCommit, failBatch: 2 });
  const offsetAfterExit = await committedOffset(names.group, tp(names.input));
  const restarted = await run(names, { autoCommit });
  return { names, first, offsetAfterExit, restarted };
}

it(
  "enable.auto.commit left at its default, true: the consumer's close() at the exit after an aborted batch commits the position after it, so the restarted application skips the batch, and its results are lost",
  async () => {
    const { names, first, offsetAfterExit, restarted } = await failAndRestart(true);
    console.log(
      `auto-commit on: the batch of offsets ${first.failed[0]}-${first.failed.at(-1)} aborted; the group's offset after the exit ${offsetAfterExit}; the restart began at ${restarted.committed[0]}`,
    );
    const failedEnd = (first.failed.at(-1) ?? -1n) + 1n;
    assert.equal(offsetAfterExit, failedEnd, 'the close() committed the position after the failed batch');
    assert.equal(restarted.committed[0], failedEnd, 'the restarted application starts after the failed batch');
    const read = await readTopic(names.output, 'read_committed', TOTAL - first.failed.length);
    const lost = values('payment', TOTAL)
      .filter((_, i) => first.failed.includes(BigInt(i)))
      .map(({ value }) => `${value}-done`);
    assert.equal(read.length, TOTAL - lost.length);
    for (const value of lost) assert.ok(!read.some((record) => record.value === value), `${value} is lost`);
  },
  TIMEOUT,
);

it('enable.auto.commit=false: the group keeps only the offsets the transactions commit, and the restarted application redoes the aborted batch, each result once', async () => {
  const { names, first, offsetAfterExit, restarted } = await failAndRestart(false);
  assert.equal(offsetAfterExit, first.failed[0], 'the offset of the last commit, before the failed batch');
  assert.equal(restarted.committed[0], first.failed[0], 'the restarted application redoes the failed batch');
  const read = await readTopic(names.output, 'read_committed', TOTAL);
  assert.deepEqual(
    read.map((record) => record.value),
    values('payment', TOTAL).map(({ value }) => `${value}-done`),
  );
});
