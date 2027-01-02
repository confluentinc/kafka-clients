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

// Use case: a topic keeps its records for good, and a daily job deletes
// those from before a date, because the disk fills up or a law says so. For
// each partition the job asks for the first record at or after the date and
// deletes what is before it. The application writes and reads all the time,
// and no record from after the date is lost. The answer for a partition
// whose records are all older is -1, and deleting before -1 means deleting
// everything, a record that has arrived since the question included. The job
// therefore asks for the partition's end first, and deletes up to there. A
// running reader that is further behind than the date loses its place:
// auto.offset.reset decides whether it goes on with the first record left,
// jumps to the end, which misses all that is left, or fails.

const assert = require('node:assert/strict');

const { OffsetSpec, RecordsToDelete } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata, OffsetOutOfRangeError } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
  waitUntil,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */

const it = useCaseTests('deleting old data');
const itWithSlowBroker = SKIP_CLUSTER ? test.skip : test;

const DAY = 86_400_000;
/** The topics keep records of any age: only the job deletes. */
const KEEP = { configs: { 'retention.ms': '-1' } };

/**
 * The offset that `spec` asks for, of each partition of `topic`.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {OffsetSpec} spec
 */
async function offsetsOf(admin, topic, spec) {
  const description = (await admin.describeTopics([topic]).allTopicNames()?.get())?.get(topic);
  assert.ok(description, `no topic ${topic}`);
  const partitions = description.partitions.map((info) => tp(topic, info.partition()));
  const asked = partitions.map((partition) => /** @type {const} */ ([partition, spec]));
  const found = await admin.listOffsets(new TopicPartitionMap(asked)).all().get();
  return partitions.map((partition) => {
    const offset = found?.get(partition)?.offset();
    assert.ok(offset !== undefined, `no offset for ${String(partition)}`);
    return offset;
  });
}

/**
 * Deletes the records before `offsets`, one for each partition, and returns
 * each partition's new start.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {bigint[]} offsets
 */
async function deleteBefore(admin, topic, offsets) {
  const wanted = offsets.map((offset, partition) => /** @type {const} */ ([tp(topic, partition), RecordsToDelete.beforeOffset(offset)]));
  const starts = [];
  for (const [, deleted] of admin.deleteRecords(new TopicPartitionMap(wanted)).lowWatermarks()) {
    starts.push((await deleted.get())?.lowWatermark());
  }
  return starts;
}

/**
 * The job: deletes the records of `topic` from before `date`.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {number} date
 */
async function deleteOlderThan(admin, topic, date) {
  const ends = await offsetsOf(admin, topic, OffsetSpec.latest());
  const found = await offsetsOf(admin, topic, OffsetSpec.forTimestamp(date));
  const offsets = found.map((offset, partition) => (offset === -1n ? (ends[partition] ?? 0n) : offset));
  return deleteBefore(admin, topic, offsets);
}

itWithSlowBroker(
  'the job runs on each of 20 days while the application writes, and a group of two reads: the last three days are left each time, the group gets each record once, and a partition with nothing new for days is emptied and then used again',
  async () => {
    const topic = await newTopic('history', 3, KEEP);
    const clientId = freshName('job');
    const admin = adminClient({ ...clientConfigs(), 'client.id': clientId });
    const producer = stringProducer(clientConfigs());
    const firstDay = Date.now() - 25 * DAY;
    /** @type {{ day: number, partition: number, value: string }[]} */
    const written = [];
    /**
     * Writes 10 records to each partition, but to partition 2 only on every
     * fifth day, when all it has is older than three days.
     *
     * @param {number} day
     */
    const write = async (day) => {
      const futures = [];
      for (let i = 0; i < 30; i++) {
        const partition = i % 3;
        if (partition === 2 && day % 5 !== 0) continue;
        const value = `day ${day}, record ${i}`;
        const timestamp = BigInt(firstDay + day * DAY + i);
        futures.push(await producer.send(new ProducerRecord({ topic, partition, timestamp, key: null, value })));
        written.push({ day, partition, value });
        if (i % 6 === 5) await sleep(2);
      }
      for (const future of futures) await future.get();
    };
    // The day starts a moment after the job, and the broker takes 50 ms for
    // each delete: the day's records arrive between question and delete.
    const jobAndDay = (/** @type {number} */ day) =>
      Promise.all([deleteOlderThan(admin, topic, firstDay + (day - 2) * DAY), sleep(15).then(() => write(day))]);

    /** @type {(string | null)[]} */
    const read = [];
    const group = freshName('readers');
    let stop = false;
    const readers = [0, 1].map(async () => {
      const consumer = stringConsumer(appConfigs(group));
      await consumer.subscribe([topic]);
      while (!stop) for (const record of await consumer.poll(100)) read.push(record.value);
      await consumer.close();
    });
    try {
      await withSlowRequests({ handler: 'handleDeleteRecordsRequest', clientId, count: 20, delayMs: 50 }, async () => {
        for (let day = 0; day < 20; day++) {
          const [starts] = await jobAndDay(day);
          const older = [0, 1, 2].map((p) => BigInt(written.filter((each) => each.partition === p && each.day < day - 2).length));
          assert.deepEqual(starts, older, `day ${day}: each partition starts with the first record of the last three days`);
          await waitUntil(() => read.length >= written.length, `the records of day ${day}`);
        }
      });
    } finally {
      stop = true;
      await Promise.allSettled(readers);
    }
    await Promise.all(readers);
    assert.deepEqual(read.sort(), written.map(({ value }) => value).sort(), 'the group got each record once');

    const lastDays = written.filter(({ day }) => day >= 17).map(({ value }) => value);
    const left = await readTopic(topic, 'read_uncommitted', lastDays.length);
    assert.deepEqual(left.map(({ value }) => value).sort(), lastDays.sort());
  },
  TIMEOUT,
);

it(
  'a record arrives between the question and the delete: deleting up to the end that was asked for first keeps it, and deleting before -1 deletes it too',
  async () => {
    const topic = await newTopic('quiet', 2, KEEP);
    const admin = adminClient();
    const old = BigInt(Date.now() - 10 * DAY);
    const records = [0, 1].flatMap((partition) => ['a', 'b', 'c'].map((value) => ({ partition, value, timestamp: old })));
    await produce(topic, records);
    const ends = await offsetsOf(admin, topic, OffsetSpec.latest());
    const found = await offsetsOf(admin, topic, OffsetSpec.forTimestamp(Date.now() - 5 * DAY));
    assert.deepEqual({ ends, found }, { ends: [3n, 3n], found: [-1n, -1n] });

    await produce(topic, [
      { partition: 0, value: 'just in' },
      { partition: 1, value: 'just in' },
    ]);
    assert.deepEqual(await deleteBefore(admin, topic, [3n, -1n]), [3n, 4n]);
    const left = await readTopic(topic, 'read_uncommitted', 1);
    assert.deepEqual(
      left.map(({ partition, value }) => `${partition}: ${value}`),
      ['0: just in'],
    );
  },
  TIMEOUT,
);

it(
  'three running readers are behind when their records are deleted: with earliest one goes on with the first record left, with latest it misses all that is left, and with none its poll fails and the application chooses',
  async () => {
    const topic = await newTopic('backlog', 1, KEEP);
    const admin = adminClient();
    const now = Date.now();
    const old = Array.from({ length: 40 }, (_, i) => ({ value: `old-${i}`, timestamp: BigInt(now - 10 * DAY + i) }));
    const today = Array.from({ length: 10 }, (_, i) => ({ value: `today-${i}`, timestamp: BigInt(now + i) }));
    // Each record is a batch of its own, and the readers fetch one batch at a time.
    await produce(topic, [...old, ...today], { 'batch.size': 0 });
    const oneByOne = { 'max.poll.records': 1, 'max.partition.fetch.bytes': 1 };
    const readers = await Promise.all(
      /** @type {const} */ (['earliest', 'latest', 'none']).map(async (reset) => {
        const group = freshName(`from-${reset}`);
        await admin
          .alterConsumerGroupOffsets({ groupId: group, offsets: new TopicPartitionMap([[tp(topic), new OffsetAndMetadata(0n)]]) })
          .all()
          .get();
        const consumer = stringConsumer(appConfigs(group, { ...oneByOne, 'auto.offset.reset': reset }));
        await consumer.subscribe([topic]);
        /** @type {string[]} */
        const read = [];
        /** @param {() => boolean} done */
        const readUntil = (done) => pollUntil(consumer, done, (record) => void read.push(String(record.value)), `the reader with ${reset}`);
        await readUntil(() => read.length > 0);
        return { consumer, read, readUntil };
      }),
    );
    const [earliest, latest, none] = readers;
    assert.ok(earliest && latest && none);
    assert.deepEqual(
      readers.map(({ read }) => read),
      [['old-0'], ['old-0'], ['old-0']],
    );
    assert.deepEqual(await deleteOlderThan(admin, topic, now), [40n]);

    const allOfToday = today.map(({ value }) => value);
    await earliest.readUntil(() => earliest.read.includes('today-9'));
    const before = earliest.read.filter((value) => value.startsWith('old-'));
    console.log(`with earliest: ${before.length} old records that it had fetched, then the ${earliest.read.length - before.length} left`);
    assert.deepEqual(earliest.read, [...before, ...allOfToday]);
    assert.ok(before.length < 5);

    const deadline = Date.now() + 30_000;
    while ((await latest.consumer.position(tp(topic))) !== 50n) {
      assert.ok(Date.now() < deadline, 'the reader with latest did not move to the end');
      for (const record of await latest.consumer.poll(100)) latest.read.push(String(record.value));
    }
    await produce(topic, [{ value: 'tomorrow' }]);
    await latest.readUntil(() => latest.read.includes('tomorrow'));
    assert.deepEqual(
      latest.read.filter((value) => !value.startsWith('old-')),
      ['tomorrow'],
      'the ten records of today are missed',
    );

    await assert.rejects(
      none.readUntil(() => false),
      (e) => {
        assert.ok(e instanceof OffsetOutOfRangeError, String(e));
        assert.deepEqual([...e.offsetOutOfRangePartitions().keys()].map(String), [`${topic}-0`]);
        return true;
      },
    );
    await none.consumer.seekToBeginning([tp(topic)]);
    await none.readUntil(() => none.read.includes('tomorrow'));
    assert.deepEqual(
      none.read.filter((value) => !value.startsWith('old-')),
      [...allOfToday, 'tomorrow'],
    );
  },
  TIMEOUT,
);
