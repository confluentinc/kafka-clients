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

// Failure: someone empties a topic by deleting it and creating it again, as
// clean-up scripts and test set-ups like to do. The new topic counts from 0,
// but a consumer that is running goes on at its old position, here 5: it
// skips the first five new records, and when its group notices the new topic
// it starts over, which handles some records twice (earliest), or never sees
// the ones it skipped (latest). A consumer that was stopped has lost its
// saved position, so it reads everything or, with latest, nothing. The
// topic's settings are gone too. The right way is to delete the records and
// keep the topic: the offsets go on, every position stays good, and each
// consumer reads each new record once. Java's consumers do the same in both.

const assert = require('node:assert/strict');

const { ConfigEntry, NewTopic, OffsetSpec, RecordsToDelete } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConfigResource } = require('@confluentinc/kafka-javascript/common/config');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  adminClient,
  appConfigs,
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

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */

const it = useCaseTests('emptying a topic by recreating it');

const RETENTION = String(30 * 86_400_000);

/**
 * The two ways to empty `topic`, which has one partition.
 *
 * @type {Record<'delete and create' | 'delete the records', (admin: Admin, topic: string) => Promise<void>>}
 */
const EMPTY = {
  'delete and create': async (admin, topic) => {
    const idOf = async () => (await admin.describeTopics([topic]).allTopicNames()?.get())?.get(topic)?.topicId;
    const old = String(await idOf());
    await admin.deleteTopics([topic]).all().get();
    await admin
      .createTopics([new NewTopic({ name: topic, numPartitions: 1, replicationFactor: 1 })])
      .all()
      .get();
    // Until the brokers know the new topic, a record may still go to the old.
    for (;;) {
      const id = await idOf().catch(() => undefined);
      if (id && String(id) !== old) return;
      await sleep(20);
    }
  },
  'delete the records': async (admin, topic) => {
    // Before -1 means every record that is there now.
    await admin
      .deleteRecords(new TopicPartitionMap([[tp(topic), RecordsToDelete.beforeOffset(-1)]]))
      .all()
      .get();
  },
};
const WAYS = /** @type {(keyof typeof EMPTY)[]} */ (Object.keys(EMPTY));

/**
 * An application handles the five old records of a topic, someone empties
 * the topic, and eight new records come. A `running` application is busy
 * with its last batch meanwhile; one that is not running starts again
 * afterwards. Returns the new records it handles, in its order.
 *
 * @param {keyof typeof EMPTY} way
 * @param {boolean} running
 * @param {string} reset its auto.offset.reset
 */
async function newRecordsOf(way, running, reset) {
  const admin = adminClient();
  const topic = await newTopic('emptied', 1);
  await produce(topic, values('old', 5));
  const group = freshName('emptied-group');
  const configs = appConfigs(group, { 'auto.offset.reset': reset });
  const start = new TopicPartitionMap([[tp(topic), new OffsetAndMetadata(0n)]]);
  await admin.alterConsumerGroupOffsets({ groupId: group, offsets: start }).all().get();

  const first = stringConsumer(configs);
  await first.subscribe([topic]);
  let old = 0;
  await pollUntil(
    first,
    () => old === 5,
    () => void old++,
    'the old records',
  );
  await first.commitSync();
  if (!running) await first.close();

  await EMPTY[way](admin, topic);
  await produce(topic, values('new', 8));

  const consumer = running ? first : stringConsumer(configs);
  if (!running) await consumer.subscribe([topic]);
  /** @type {(string | null)[]} */
  const got = [];
  // Long enough for the group to notice the new topic, at a heartbeat.
  const end = Date.now() + 9000;
  while (Date.now() < end) for (const record of await consumer.poll(200)) got.push(record.value);
  await consumer.close();
  return got;
}

it(
  'a consumer running, or stopped, with earliest or latest: after delete and create only one of the four reads each new record once; after deleting the records all four do',
  async () => {
    const rows = await Promise.all(
      WAYS.flatMap((way) =>
        [true, false].flatMap((running) =>
          ['earliest', 'latest'].map(async (reset) => {
            const got = await newRecordsOf(way, running, reset);
            const numbers = got.map((value) => value?.split('-').at(-1));
            return `${way}, ${running ? 'running' : 'stopped'}, ${reset}: ${numbers.join(' ') || 'nothing'}`;
          }),
        ),
      ),
    );
    console.log(rows.join('\n'));
    assert.deepEqual(rows, [
      'delete and create, running, earliest: 5 6 7 0 1 2 3 4 5 6 7',
      'delete and create, running, latest: 5 6 7',
      'delete and create, stopped, earliest: 0 1 2 3 4 5 6 7',
      'delete and create, stopped, latest: nothing',
      'delete the records, running, earliest: 0 1 2 3 4 5 6 7',
      'delete the records, running, latest: 0 1 2 3 4 5 6 7',
      'delete the records, stopped, earliest: 0 1 2 3 4 5 6 7',
      'delete the records, stopped, latest: 0 1 2 3 4 5 6 7',
    ]);
  },
  TIMEOUT,
);

it(
  'a topic made again has lost its settings, and counts from 0; one whose records were deleted keeps them, and goes on from where it was',
  async () => {
    const admin = adminClient();
    const found = await Promise.all(
      WAYS.map(async (way) => {
        const topic = await newTopic('settings', 1, { configs: { 'retention.ms': RETENTION } });
        await produce(topic, values('old', 5));
        await EMPTY[way](admin, topic);
        await produce(topic, values('new', 1));
        const resource = new ConfigResource({ type: ConfigResource.Type.TOPIC, name: topic });
        const retention = (await admin.describeConfigs([resource]).all().get())?.get(resource)?.get('retention.ms');
        const [start, end] = await Promise.all(
          [OffsetSpec.earliest(), OffsetSpec.latest()].map(async (spec) =>
            (
              await admin
                .listOffsets(new TopicPartitionMap([[tp(topic), spec]]))
                .partitionResult(tp(topic))
                .get()
            )?.offset(),
          ),
        );
        return {
          way,
          ownRetention: retention?.source() === ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG && retention.value(),
          start,
          end,
        };
      }),
    );
    assert.deepEqual(found, [
      { way: 'delete and create', ownRetention: false, start: 0n, end: 1n },
      { way: 'delete the records', ownRetention: RETENTION, start: 5n, end: 6n },
    ]);
  },
  TIMEOUT,
);
