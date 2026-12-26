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

// Failure: the position a group saved no longer exists: the records aged out
// (deleted here with deleteRecords, as retention deletes them) or the topic
// was deleted and created again. auto.offset.reset decides where the
// consumer goes on; with none, poll() rejects with an error naming the
// partition.

const assert = require('node:assert/strict');

const { Admin, RecordsToDelete } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { NoOffsetForPartitionError, OffsetAndMetadata, OffsetOutOfRangeError } = require('@confluentinc/kafka-javascript/consumer');
const { createTopic, deleteTopic } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('offset gone');

/**
 * Commits `offset` for `group` on partition 0 of `topic`, as the group's
 * last run left it.
 *
 * @param {string} group
 * @param {string} topic
 * @param {bigint} offset
 */
async function commitOffset(group, topic, offset) {
  const consumer = stringConsumer(appConfigs(group));
  await consumer.assign([tp(topic)]);
  await consumer.commitSync(new TopicPartitionMap([[tp(topic), new OffsetAndMetadata(offset)]]));
  await consumer.close();
}

/**
 * Polls until a poll rejects, and returns the error.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 * @returns {Promise<unknown>}
 */
async function pollUntilRejected(consumer) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    assert.ok(Date.now() < deadline, `no poll rejected within ${DEADLINE_MS / 1000} s`);
    /** @type {number} */
    let count;
    try {
      count = (await consumer.poll(200)).count();
    } catch (e) {
      return e;
    }
    assert.equal(count, 0, 'a record came back before the error');
  }
}

it(
  'the saved offset aged out: with none, poll() rejects with OffsetOutOfRangeError for the partition; earliest goes on from the oldest record left, latest from the next record written',
  async () => {
    const topic = await newTopic('events');
    await produce(topic, values('event', 10));
    const group = freshName('group');
    await commitOffset(group, topic, 2n);
    const admin = Admin.create(clientConfigs());
    try {
      await admin
        .deleteRecords(new TopicPartitionMap([[tp(topic), RecordsToDelete.beforeOffset(8n)]]))
        .all()
        .get();
    } finally {
      await admin.close();
    }

    const strict = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'none' }));
    await strict.subscribe([topic]);
    const failure = await pollUntilRejected(strict);
    assert.ok(failure instanceof OffsetOutOfRangeError, String(failure));
    const [host, port] = BOOTSTRAP.split(',')[0]?.split(':') ?? [];
    assert.equal(
      failure.message,
      `Fetch position FetchPosition{offset=2, offsetEpoch=Optional.empty, currentLeader=LeaderAndEpoch{leader=Optional[${host}:${port} (id: 0 rack: null isFenced: false)], epoch=0}} is out of range for partition ${topic}-0`,
    );
    assert.deepEqual(
      [...failure.offsetOutOfRangePartitions()].map(([partition, offset]) => [String(partition), offset]),
      [[`${topic}-0`, 2n]],
    );
    await strict.close();

    const earliest = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'earliest' }));
    await earliest.subscribe([topic]);
    /** @type {bigint[]} */
    const fromEarliest = [];
    await pollUntil(
      earliest,
      () => fromEarliest.length === 2,
      (record) => void fromEarliest.push(record.offset),
      'the two records left',
    );
    assert.deepEqual(fromEarliest, [8n, 9n]);
    await earliest.close();

    const latest = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'latest' }));
    await latest.subscribe([topic]);
    /** @type {bigint[]} */
    const fromLatest = [];
    await pollUntil(
      latest,
      () => latest.assignment().size === 1,
      (record) => void fromLatest.push(record.offset),
      'the assignment',
    );
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) for (const record of await latest.poll(200)) fromLatest.push(record.offset);
    await produce(topic, values('new', 1));
    await pollUntil(
      latest,
      () => fromLatest.length > 0,
      (record) => void fromLatest.push(record.offset),
      'the new record',
    );
    assert.deepEqual(fromLatest, [10n]);
  },
  TIMEOUT,
);

it(
  'the topic deleted and created again: its saved offsets went with it, so with none, poll() rejects with NoOffsetForPartitionError; earliest reads the new topic from its start',
  async () => {
    const topic = await newTopic('events');
    await produce(topic, values('old', 10));
    const group = freshName('group');
    await commitOffset(group, topic, 5n);
    await deleteTopic(BOOTSTRAP, topic);
    await createTopic(BOOTSTRAP, topic, { partitions: 1 });
    await produce(topic, values('new', 3));
    const deadline = Date.now() + DEADLINE_MS;
    while ((await committedOffset(group, tp(topic))) !== null) {
      assert.ok(Date.now() < deadline, 'the offsets of the deleted topic are still committed');
      await sleep(250);
    }

    const strict = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'none' }));
    await strict.subscribe([topic]);
    const failure = await pollUntilRejected(strict);
    assert.ok(failure instanceof NoOffsetForPartitionError, String(failure));
    assert.equal(failure.message, `Undefined offset with no reset policy for partitions: [${topic}-0]`);
    await strict.close();

    const earliest = stringConsumer(appConfigs(group));
    await earliest.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      earliest,
      () => read.length === 3,
      (record) => void read.push(String(record.value)),
      'the three records of the new topic',
    );
    assert.deepEqual(
      read,
      values('new', 3).map((r) => r.value),
    );
  },
  TIMEOUT,
);
