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

// Use case: a job that runs on a schedule, such as a nightly export. It reads
// what the topic held when it started, commits, closes and exits, while
// producers go on writing. When it gets its partitions it takes their end
// offsets as "now", handles only the records below them, and commits exactly
// those ends, so what was written meanwhile is left whole to the next run:
// the runs neither overlap nor leave a gap. A run with nothing to do ends as
// soon as it has its partitions.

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

const it = useCaseTests('nightly job');

/**
 * One run of the job: the values it exported, and how long it took.
 *
 * @param {string} group
 * @param {string} topic
 * @param {() => Promise<void>} [afterSnapshot] what happens once the run has taken its end offsets
 */
async function exportRun(group, topic, afterSnapshot) {
  const started = Date.now();
  const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 7 }));
  /** @type {TopicPartitionMap<bigint> | null} */
  let ends = null;
  await consumer.subscribe({
    topics: [topic],
    callback: {
      onPartitionsAssigned: async ({ partitions }) => {
        if (partitions.size === 0) return;
        ends = await consumer.endOffsets(partitions);
        await afterSnapshot?.();
      },
      onPartitionsRevoked: () => {},
    },
  });

  /** @type {string[]} */
  const exported = [];
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    assert.ok(Date.now() < deadline, `the run did not finish within ${DEADLINE_MS / 1000} s`);
    const records = await consumer.poll(100);
    if (ends === null) continue;
    const snapshot = /** @type {TopicPartitionMap<bigint>} */ (ends);
    for (const record of records) {
      if (record.offset < (snapshot.get(tp(record.topic, record.partition)) ?? 0n)) exported.push(String(record.value));
    }
    let finished = true;
    for (const [partition, end] of snapshot) if ((await consumer.position(partition)) < end) finished = false;
    if (finished) {
      await consumer.commitSync(
        new TopicPartitionMap([...snapshot].map(([partition, end]) => /** @type {const} */ ([partition, new OffsetAndMetadata(end)]))),
      );
      break;
    }
  }
  await consumer.close();
  return { exported, ms: Date.now() - started };
}

/** @param {{ value: string | Uint8Array | null }[]} records */
function texts(records) {
  return records.map((record) => String(record.value));
}

it(
  'each run exports what the topic held when it started, while writes go on: the records written during a run go to the next one, with no overlap and no gap',
  async () => {
    const topic = await newTopic('sales', 3);
    const group = freshName('export-job');
    const day1 = [0, 1, 2].flatMap((partition) => values(`day1-p${partition}`, 10, partition));
    const day2 = [0, 1, 2].flatMap((partition) => values(`day2-p${partition}`, 5, partition));
    const duringRun2 = [0, 1, 2].flatMap((partition) => values(`during-run2-p${partition}`, 5, partition));
    await produce(topic, day1);

    const run1 = await exportRun(group, topic);
    assert.deepEqual(run1.exported.sort(), texts(day1).sort());
    for (const partition of [0, 1, 2]) assert.equal(await committedOffset(group, tp(topic, partition)), 10n);

    await produce(topic, day2);
    const run2 = await exportRun(group, topic, () => produce(topic, duringRun2));
    assert.deepEqual(run2.exported.sort(), texts(day2).sort(), 'only what the topic held when the run started');
    for (const partition of [0, 1, 2])
      assert.equal(await committedOffset(group, tp(topic, partition)), 15n, 'the commit is the start-of-run end');

    const run3 = await exportRun(group, topic);
    assert.deepEqual(run3.exported.sort(), texts(duringRun2).sort(), 'what was written during run 2');
  },
  TIMEOUT,
);

it(
  'a run with nothing to export ends as soon as it has its partitions, on an empty topic and on one fully exported',
  async () => {
    const topic = await newTopic('sales', 3);
    const group = freshName('export-job');
    const empty = await exportRun(group, topic);
    assert.deepEqual(empty.exported, []);
    assert.ok(empty.ms < 15_000, `the run on an empty topic took ${empty.ms} ms`);

    await produce(topic, values('day1', 4, 1));
    assert.deepEqual((await exportRun(group, topic)).exported, texts(values('day1', 4, 1)));
    const nothingNew = await exportRun(group, topic);
    assert.deepEqual(nothingNew.exported, []);
    assert.ok(nothingNew.ms < 15_000, `the run with nothing new took ${nothingNew.ms} ms`);
  },
  TIMEOUT,
);
