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

// Failure: the group takes partitions away while the application is in the
// middle of a batch. A partition moves only at the application's next poll,
// which runs onPartitionsRevoked before it returns, so the batch's commit
// still succeeds; the instance that takes the partition over starts at that
// commit. Partitions lost because the instance was dropped from the group
// are reported by onPartitionsLost, and a commit for them fails clearly.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { CommitFailedError, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  UNKNOWN_MEMBER_COMMIT,
  appConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('partitions taken');

it(
  'a second instance joining mid-batch: no partition moves until the next poll, the batch commit succeeds, onPartitionsRevoked runs before that poll returns, and the new owner starts at the commit',
  async () => {
    const topic = await newTopic('tasks', 2);
    await produce(topic, [...values('p0', 5, 0), ...values('p1', 5, 1)]);
    const group = freshName('group');
    /** @type {string[]} */
    const log = [];
    const first = stringConsumer(appConfigs(group));
    await first.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: () => {},
        onPartitionsRevoked: ({ partitions }) => void (partitions.size > 0 && log.push(`revoked ${[...partitions]}`)),
      },
    });
    let read = 0;
    await pollUntil(
      first,
      () => read === 10,
      () => void read++,
      'the first instance reading both partitions',
    );

    // The first instance works on its batch for eight seconds without
    // polling, while a second instance joins and polls.
    const second = stringConsumer(appConfigs(group));
    await second.subscribe([topic]);
    /** @type {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>[]} */
    const taken = [];
    const working = Date.now() + 8000;
    while (Date.now() < working) taken.push(...(await second.poll(200)));
    assert.equal(second.assignment().size, 0, 'a partition moved while the first instance was in its batch');
    assert.equal(first.assignment().size, 2);

    await first.commitSync();
    log.push('committed');
    const polled = await first.poll(200);
    log.push(`polled ${polled.count()}`);
    assert.equal(log.length, 3, log.join('; '));
    assert.equal(log[0], 'committed');
    assert.match(log[1] ?? '', new RegExp(`^revoked ${topic}-[01]$`));
    assert.equal(log[2], 'polled 0');

    const moved = Number((log[1] ?? '').slice(-1));
    await produce(topic, [...values('p0-more', 3, 0), ...values('p1-more', 3, 1)]);
    await pollUntil(
      second,
      () => taken.length === 3,
      (record) => void taken.push(record),
      'the second instance reading the partition it took over',
    );
    assert.deepEqual(
      taken.map((r) => [r.partition, r.offset]),
      [
        [moved, 5n],
        [moved, 6n],
        [moved, 7n],
      ],
    );
  },
  TIMEOUT,
);

it(
  'an instance dropped from the group: its next poll runs onPartitionsLost, not onPartitionsRevoked, and a commit there fails with CommitFailedError',
  async () => {
    const topic = await newTopic('tasks');
    await produce(topic, values('task', 5));
    const group = freshName('group');
    /** @type {string[]} */
    const log = [];
    /** @type {unknown[]} */
    const commitFailures = [];
    /** @type {Map<number, bigint>} */
    const progress = new Map();
    const dropped = stringConsumer(appConfigs(group, { 'max.poll.interval.ms': 3000 }));
    await dropped.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: () => {},
        onPartitionsRevoked: ({ partitions }) => void (partitions.size > 0 && log.push(`revoked ${[...partitions]}`)),
        onPartitionsLost: async ({ partitions }) => {
          log.push(`lost ${[...partitions]}`);
          const offsets = new TopicPartitionMap();
          for (const partition of partitions) offsets.set(partition, new OffsetAndMetadata(progress.get(partition.partition) ?? 0n));
          await dropped.commitSync(offsets).catch((e) => void commitFailures.push(e));
        },
      },
    });
    await pollUntil(
      dropped,
      () => progress.get(0) === 5n,
      (record) => void progress.set(record.partition, record.offset + 1n),
      'the five records',
    );
    const other = stringConsumer(appConfigs(group));
    await other.subscribe([topic]);
    // Six seconds without a poll: past max.poll.interval.ms.
    const stalled = Date.now() + 6000;
    while (Date.now() < stalled) await other.poll(200);
    await dropped.poll(200);

    assert.deepEqual(log, [`lost ${topic}-0`]);
    assert.equal(commitFailures.length, 1);
    const [failure] = commitFailures;
    assert.ok(failure instanceof CommitFailedError, String(failure));
    assert.equal(failure.message, UNKNOWN_MEMBER_COMMIT);
  },
  TIMEOUT,
);
