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

// Use case: an application that writes its results at least once, with a
// plain producer and the consumer's commitSync() after each batch, is
// switched to exactly once, with a transactional producer and
// sendOffsetsToTransaction(), and later back, as a team does when it adopts
// transactions and then rolls a release back. Every version keeps the same
// group, so each starts where the one before it stopped: offsets sent in a
// transaction become the group's committed offsets, as commitSync()'s do,
// and every version reads them the same way. Each version stops cleanly
// after its share of the input: no record is done twice or skipped, and
// readers see each result once, in order, whichever version wrote it.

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
  stringProducer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} Batch */

const it = useCaseTests('switch to exactly once');

const TOTAL = 60;

/**
 * Runs a version of the application until it has handled at least `share`
 * records, in whole batches, and stops it cleanly; returns the offsets of
 * the records it handled.
 *
 * @param {{ group: string, input: string, output: string }} names
 * @param {'at least once' | 'exactly once'} version
 * @param {number} share
 * @returns {Promise<bigint[]>}
 */
async function runVersion(names, version, share) {
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 5 }));
  const producer =
    version === 'exactly once' ? transactionalProducer() : stringProducer({ ...clientConfigs(), acks: 'all', 'enable.idempotence': true });
  /** @type {bigint[]} */
  const handled = [];
  try {
    if (version === 'exactly once') await producer.initTransactions();
    await consumer.subscribe([names.input]);
    const deadline = Date.now() + DEADLINE_MS;
    while (handled.length < share) {
      assert.ok(Date.now() < deadline, `${share} records within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(consumer);
      if (version === 'exactly once') await producer.beginTransaction();
      const futures = [];
      for (const record of batch) {
        futures.push(await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: `${record.value}-done` })));
        handled.push(record.offset);
      }
      if (version === 'exactly once') {
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
      } else {
        // At least once: the results are on the brokers before the offsets
        // are committed.
        await producer.flush();
        for (const future of futures) await future.get();
        await consumer.commitSync();
      }
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  return handled;
}

it(
  'an application switched from at-least-once commits to transactions and back, in one group: each version starts at the offset the one before committed, and each result is there once, in order',
  async () => {
    const input = await newTopic('tasks');
    const output = await newTopic('tasks-done');
    await produce(input, values('task', TOTAL));
    const names = { group: freshName('group'), input, output };

    /** @type {[string, bigint[]][]} */
    const versions = [];
    // Each version's share; the last one handles the rest.
    for (const [version, share] of /** @type {const} */ ([
      ['at least once', 20],
      ['exactly once', 20],
      ['at least once', null],
    ])) {
      const committed = (await committedOffset(names.group, tp(input))) ?? 0n;
      const handled = await runVersion(names, version, share ?? TOTAL - Number(committed));
      assert.equal(handled[0], committed, `the ${version} version after ${versions.length} versions starts at the committed offset`);
      versions.push([version, handled]);
    }
    console.log(versions.map(([version, handled]) => `${version}: offsets ${handled[0]}-${handled.at(-1)}`).join('; '));

    const offsets = versions.flatMap(([, handled]) => handled);
    assert.deepEqual(
      offsets,
      Array.from({ length: TOTAL }, (_, i) => BigInt(i)),
      'every offset once, none skipped',
    );
    assert.equal(await committedOffset(names.group, tp(input)), BigInt(TOTAL));
    const read = await readTopic(output, 'read_committed', TOTAL);
    assert.deepEqual(
      read.map((record) => record.value),
      values('task', TOTAL).map(({ value }) => `${value}-done`),
      'each result once, in order',
    );
  },
  TIMEOUT,
);
