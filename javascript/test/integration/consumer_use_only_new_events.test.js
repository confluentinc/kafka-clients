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

// Use case: an application that only cares about what happens from now on,
// such as an alerting service or a live dashboard. A new group starts at the
// end of the topic with auto.offset.reset=latest, and skips what was written
// before it was assigned. A group that already has a backlog can skip it on
// demand, an operator's "skip to now": it seeks to the end and commits there,
// so neither it nor a restart replays the backlog.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('only new events');

/** @param {{ value: string | Uint8Array | null }[]} records */
function texts(records) {
  return records.map((record) => String(record.value));
}

it(
  'a new group with auto.offset.reset=latest gets only the records written after it is assigned',
  async () => {
    const topic = await newTopic('alerts');
    await produce(topic, values('old', 5));
    const group = freshName('group');
    let assigned = false;
    /** @type {string[]} */
    const handled = [];
    /** @param {StringRecord} record */
    const handle = (record) => void handled.push(String(record.value));

    const consumer = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'latest' }));
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => {
          if (partitions.size > 0) assigned = true;
        },
        onPartitionsRevoked: () => {},
      },
    });
    await pollUntil(consumer, () => assigned, handle, 'the assignment');
    assert.equal(await consumer.position(tp(topic)), 5n, 'the position is the end of the topic');

    await produce(topic, values('new', 3));
    await pollUntil(consumer, () => handled.length >= 3, handle, 'the new records');
    await consumer.commitSync();
    assert.deepEqual(handled, texts(values('new', 3)));
    assert.equal(await committedOffset(group, tp(topic)), 8n);
  },
  TIMEOUT,
);

it(
  'a group with a backlog skips it on demand: it seeks to the end when assigned and commits there, reads only what comes next, and a restart does not replay the backlog',
  async () => {
    const topic = await newTopic('alerts');
    await produce(topic, values('backlog', 20));
    const group = freshName('group');

    // The group read a little of the topic once, and fell behind.
    const before = stringConsumer(appConfigs(group, { 'max.poll.records': 2 }));
    await before.subscribe([topic]);
    assert.equal((await nextBatch(before)).count(), 2);
    await before.commitSync();
    await before.close();
    assert.equal(await committedOffset(group, tp(topic)), 2n);

    // The operator's "skip to now": seek to the end on assignment, and commit.
    /** @type {string[]} */
    const handled = [];
    /** @param {StringRecord} record */
    const handle = (record) => void handled.push(String(record.value));
    let skipped = false;
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: async ({ partitions }) => {
          if (partitions.size === 0) return;
          await consumer.seekToEnd(partitions);
          skipped = true;
        },
        onPartitionsRevoked: () => {},
      },
    });
    await pollUntil(consumer, () => skipped, handle, 'the assignment');
    assert.equal(await consumer.position(tp(topic)), 20n);
    await consumer.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 20n, 'the skip is saved');

    await produce(topic, values('live', 3));
    await pollUntil(consumer, () => handled.length >= 3, handle, 'the new records');
    await consumer.commitSync();
    await consumer.close();
    assert.deepEqual(handled, texts(values('live', 3)), 'nothing of the backlog');

    // A restart, without the skip: only what is new since.
    await produce(topic, values('after-restart', 1));
    /** @type {string[]} */
    const restarted = [];
    const again = stringConsumer(appConfigs(group));
    await again.subscribe([topic]);
    await pollUntil(
      again,
      () => restarted.length >= 1,
      (record) => void restarted.push(String(record.value)),
      'the restart',
    );
    assert.deepEqual(restarted, ['after-restart-0']);
  },
  TIMEOUT,
);
