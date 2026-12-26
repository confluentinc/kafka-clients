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

// Use case: after a bug fix, an application replays what its group has
// already consumed, from the start or from a point in time, by seeking its
// partitions when they are assigned: seekToBeginning, or offsetsForTimes and
// seek.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('replay');

/**
 * A topic of ten records a second apart, `event-0` at `base`, and a group
 * that has consumed and committed all of them.
 */
async function consumedTopic() {
  const topic = await newTopic('events');
  const base = BigInt(Date.now() - 60000);
  await produce(
    topic,
    Array.from({ length: 10 }, (_, i) => ({ value: `event-${i}`, timestamp: base + BigInt(i * 1000) })),
  );
  const group = freshName('group');
  const consumer = stringConsumer(appConfigs(group));
  await consumer.subscribe([topic]);
  let read = 0;
  await pollUntil(
    consumer,
    () => read === 10,
    () => void read++,
    'the first pass',
  );
  await consumer.commitSync();
  await consumer.close();
  assert.equal(await committedOffset(group, tp(topic)), 10n);
  return { topic, base, group };
}

it(
  'seekToBeginning in onPartitionsAssigned replays every record the group had committed, and the commit afterwards is the end again',
  async () => {
    const { topic, group } = await consumedTopic();
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => consumer.seekToBeginning(partitions),
        onPartitionsRevoked: () => {},
      },
    });
    /** @type {string[]} */
    const replayed = [];
    await pollUntil(
      consumer,
      () => replayed.length === 10,
      (record) => void replayed.push(String(record.value)),
      'the replay',
    );
    assert.deepEqual(
      replayed,
      Array.from({ length: 10 }, (_, i) => `event-${i}`),
    );
    await consumer.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 10n);
  },
  TIMEOUT,
);

it(
  'offsetsForTimes and seek replay from a point in time: from the first record at or after it; a time after the last record finds no offset',
  async () => {
    const { topic, base, group } = await consumedTopic();
    const consumer = stringConsumer(appConfigs(group));
    /** @type {(import('@confluentinc/kafka-javascript/consumer').OffsetAndTimestamp | null)[]} */
    const found = [];
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: async ({ partitions }) => {
          for (const partition of partitions) {
            // Half a second after event-4: the replay starts at event-5.
            const times = new TopicPartitionMap();
            times.set(partition, base + 4500n);
            const at = (await consumer.offsetsForTimes(times)).get(partition);
            found.push(at);
            assert.ok(at);
            await consumer.seek({ partition, offset: at.offset() });
          }
        },
        onPartitionsRevoked: () => {},
      },
    });
    /** @type {string[]} */
    const replayed = [];
    await pollUntil(
      consumer,
      () => replayed.length === 5,
      (record) => void replayed.push(String(record.value)),
      'the replay from event-5',
    );
    assert.deepEqual(replayed, ['event-5', 'event-6', 'event-7', 'event-8', 'event-9']);
    assert.deepEqual(
      found.map((at) => at?.toJSON()),
      [{ offset: '5', timestamp: String(base + 5000n), leaderEpoch: 0 }],
    );

    const later = new TopicPartitionMap();
    later.set(tp(topic), base + 60000n);
    assert.equal((await consumer.offsetsForTimes(later)).get(tp(topic)), null);
  },
  TIMEOUT,
);
