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

// Use case: several instances of an application share a topic through one
// group, and each saves its progress on a partition, in its rebalance
// listener, before the partition moves to another instance. The instance
// that takes the partition over starts where the progress was saved.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('shared group');

/**
 * An instance of the application: it handles records, and commits what it
 * handled of a partition only when the partition is taken from it.
 *
 * @param {string} group
 * @param {string} topic
 */
async function instance(group, topic) {
  const consumer = stringConsumer(appConfigs(group));
  /** @type {Map<number, bigint>} the offset after the last record handled, per partition */
  const progress = new Map();
  /** @type {string[]} */
  const handled = [];
  /** @type {Set<number>} */
  const assigned = new Set();
  /** @type {Set<number>} */
  const revoked = new Set();
  await consumer.subscribe({
    topics: [topic],
    callback: {
      onPartitionsAssigned: ({ partitions }) => {
        for (const partition of partitions) assigned.add(partition.partition);
      },
      onPartitionsRevoked: async ({ partitions }) => {
        const offsets = new TopicPartitionMap();
        for (const partition of partitions) {
          revoked.add(partition.partition);
          const next = progress.get(partition.partition);
          if (next !== undefined) offsets.set(partition, new OffsetAndMetadata(next));
          progress.delete(partition.partition);
        }
        if (offsets.size > 0) await consumer.commitSync(offsets);
      },
    },
  });
  return {
    consumer,
    handled,
    assigned,
    revoked,
    async pollOnce() {
      for (const record of await consumer.poll(200)) {
        handled.push(String(record.value));
        progress.set(record.partition, record.offset + 1n);
      }
    },
  };
}

/**
 * Polls every instance, all at once, until `done()` holds.
 *
 * @param {Awaited<ReturnType<typeof instance>>[]} instances
 * @param {() => boolean} done
 * @param {string} what
 */
async function pollAll(instances, done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    await Promise.all(instances.map((i) => i.pollOnce()));
  }
}

/**
 * @param {string[]} handled
 * @param {string} phase
 */
function inPhase(handled, phase) {
  return handled.filter((value) => value.startsWith(`${phase}-`));
}

it(
  'a second instance takes partitions over where the first saved its progress in onPartitionsRevoked, and when the first shuts down, the second takes the rest over the same way: no record handled twice',
  async () => {
    const partitions = 4;
    const topic = await newTopic('shared', partitions);
    /** @param {string} phase */
    const phase = (phase) => [0, 1, 2, 3].flatMap((p) => values(`${phase}-p${p}`, 5, p));
    await produce(topic, phase('one'));
    const group = freshName('group');

    const a = await instance(group, topic);
    await pollAll([a], () => a.handled.length === 20, 'the first instance handling the first 20 records');

    const b = await instance(group, topic);
    await pollAll(
      [a, b],
      () => b.assigned.size > 0 && a.consumer.assignment().size + b.consumer.assignment().size === partitions,
      'the group sharing the partitions between the two instances',
    );
    assert.deepEqual([...b.assigned].sort(), [...a.revoked].sort(), 'the second instance got what the first gave up');
    for (const p of b.assigned)
      assert.equal(await committedOffset(group, tp(topic, p)), 5n, `partition ${p}: the first instance's progress`);

    await produce(topic, phase('two'));
    await pollAll(
      [a, b],
      () => inPhase(a.handled, 'two').length + inPhase(b.handled, 'two').length === 20,
      'the 20 records of the second phase',
    );
    assert.deepEqual(inPhase(b.handled, 'one'), [], 'the second instance repeated none of the records the first handled');
    assert.equal(new Set([...inPhase(a.handled, 'two'), ...inPhase(b.handled, 'two')]).size, 20);
    assert.ok(inPhase(a.handled, 'two').length > 0 && inPhase(b.handled, 'two').length > 0, 'both instances shared the second phase');

    // The first instance shuts down: close() runs its listener, which saves
    // its progress, before the group hands its partitions over.
    await a.consumer.close();
    await produce(topic, phase('three'));
    await pollAll([b], () => inPhase(b.handled, 'three').length === 20, 'the 20 records of the third phase');
    assert.equal(b.consumer.assignment().size, partitions);
    assert.deepEqual(inPhase(b.handled, 'one'), []);
    assert.equal(new Set([...inPhase(a.handled, 'two'), ...inPhase(b.handled, 'two')]).size, 20);
    assert.equal(inPhase(a.handled, 'two').length + inPhase(b.handled, 'two').length, 20, 'no record of the second phase handled twice');
  },
  TIMEOUT,
);
