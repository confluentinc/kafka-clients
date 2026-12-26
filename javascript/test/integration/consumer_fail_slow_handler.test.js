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

// Failure: the application's handler takes longer than max.poll.interval.ms
// between polls. The consumer leaves the group, which gives its partitions to
// another instance; the late commit fails with CommitFailedError, the other
// instance does the records again, and the slow instance's next poll runs
// onPartitionsLost. Alone in its group, the late commit is accepted, as
// Java's is: the broker takes a commit for an empty group.

const assert = require('node:assert/strict');

const { CommitFailedError } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  UNKNOWN_MEMBER_COMMIT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('slow handler');

/**
 * A consumer of `group` that drops out after 3 s without a poll, and the
 * listener events it saw.
 *
 * @param {string} group
 * @param {string} topic
 */
async function slowInstance(group, topic) {
  const consumer = stringConsumer(appConfigs(group, { 'max.poll.interval.ms': 3000 }));
  /** @type {string[]} */
  const events = [];
  await consumer.subscribe({
    topics: [topic],
    callback: {
      onPartitionsAssigned: ({ partitions }) => void (partitions.size > 0 && events.push(`assigned ${[...partitions]}`)),
      onPartitionsRevoked: ({ partitions }) => void (partitions.size > 0 && events.push(`revoked ${[...partitions]}`)),
      onPartitionsLost: ({ partitions }) => void events.push(`lost ${[...partitions]}`),
    },
  });
  return { consumer, events };
}

it(
  'past max.poll.interval.ms with another instance in the group: the late commit fails with CommitFailedError, the other instance does the batch again, and the next poll runs onPartitionsLost',
  async () => {
    const topic = await newTopic('jobs');
    await produce(topic, values('job', 5));
    const group = freshName('group');
    const slow = await slowInstance(group, topic);
    const batch = await nextBatch(slow.consumer);
    assert.equal(batch.count(), 5);

    const other = stringConsumer(appConfigs(group));
    await other.subscribe([topic]);
    /** @type {string[]} */
    const redone = [];
    // The slow handler: six seconds on the batch, while the other instance polls.
    const handled = Date.now() + 6000;
    while (Date.now() < handled) for (const record of await other.poll(200)) redone.push(String(record.value));

    await assert.rejects(slow.consumer.commitSync(), (/** @type {unknown} */ e) => {
      assert.ok(e instanceof CommitFailedError, String(e));
      assert.equal(e.message, UNKNOWN_MEMBER_COMMIT);
      return true;
    });
    await pollUntil(
      other,
      () => redone.length >= 5,
      (record) => void redone.push(String(record.value)),
      'the other instance doing the batch again',
    );
    assert.deepEqual(
      redone,
      values('job', 5).map((r) => r.value),
    );

    await slow.consumer.poll(200);
    assert.deepEqual(slow.events, [`assigned ${topic}-0`, `lost ${topic}-0`]);
    await other.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 5n);
  },
  TIMEOUT,
);

it(
  'past max.poll.interval.ms alone in the group: the late commit is accepted, and the next poll runs onPartitionsLost and assigns the partition again without repeating the batch',
  async () => {
    const topic = await newTopic('jobs');
    await produce(topic, values('job', 5));
    const group = freshName('group');
    const slow = await slowInstance(group, topic);
    const batch = await nextBatch(slow.consumer);
    assert.equal(batch.count(), 5);
    await sleep(6000);
    await slow.consumer.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 5n);

    let repeated = 0;
    await pollUntil(
      slow.consumer,
      () => slow.events.length === 3,
      () => void repeated++,
      'the partition lost and assigned again',
    );
    assert.deepEqual(slow.events, [`assigned ${topic}-0`, `lost ${topic}-0`, `assigned ${topic}-0`]);
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) repeated += (await slow.consumer.poll(200)).count();
    assert.equal(repeated, 0);
  },
  TIMEOUT,
);
