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

// Failure: a lag page or an alert adds up the lag over a group's saved
// positions, and a partition where the group never saved one is not among
// them. So an application that is stuck on its very first record shows a lag
// of 0 for as long as it is stuck, and a misspelt group id does too, without
// an error. Asked for by name such a position is null, and taking that for 0
// also counts old records that are gone. The right way is to begin with the
// topics that the group should read, and to count from a partition's start
// where the group has no position. That is what it will read if its
// auto.offset.reset is earliest. With latest it skips those records at its
// next start, and the brokers don't know which of the two a group has. A
// group that saves its position as soon as it gets a partition, before the
// first record, shows the right lag either way and skips nothing. Java's
// client gives the same answers. Kafka's own tool shows "-" for the partition
// while the group runs, and leaves it out once the group is stopped.

const assert = require('node:assert/strict');

const { ListConsumerGroupOffsetsSpec, OffsetSpec, RecordsToDelete } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { GroupIdNotFoundError } = require('@confluentinc/kafka-javascript/common/errors');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { withTestServer } = require('../_test_server');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  appConfigs,
  failureOf,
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

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */

const it = useCaseTests('lag never saved');
const itWithServer = SKIP_CLUSTER ? test.skip : test;

/**
 * A topic whose partitions held 100 records each, of which the first 90 are
 * gone, as after the topic's retention time.
 *
 * @param {Admin} admin
 * @param {number} partitions
 */
async function agedTopic(admin, partitions) {
  const topic = await newTopic('orders', partitions);
  const numbers = Array.from({ length: partitions }, (_, partition) => partition);
  await produce(
    topic,
    numbers.flatMap((partition) => values('order', 100, partition)),
  );
  const old = numbers.map((partition) => /** @type {const} */ ([tp(topic, partition), RecordsToDelete.beforeOffset(90n)]));
  await admin.deleteRecords(new TopicPartitionMap(old)).all().get();
  return topic;
}

/**
 * The positions that `group` has saved.
 *
 * @param {Admin} admin
 * @param {string} group
 */
async function savedBy(admin, group) {
  const saved = await admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
  assert.ok(saved);
  return saved;
}

/**
 * The offset that `spec` stands for in each of `partitions`.
 *
 * @param {Admin} admin
 * @param {TopicPartition[]} partitions
 * @param {OffsetSpec} spec
 */
async function offsetsOf(admin, partitions, spec) {
  const wanted = new TopicPartitionMap(partitions.map((partition) => /** @type {const} */ ([partition, spec])));
  const found = await admin.listOffsets(wanted).all().get();
  return (/** @type {TopicPartition} */ partition) => found?.get(partition)?.offset() ?? -1n;
}

/**
 * Every partition of `topic`.
 *
 * @param {Admin} admin
 * @param {string} topic
 */
async function partitionsOf(admin, topic) {
  const topics = await admin.describeTopics([topic]).allTopicNames()?.get();
  return (topics?.get(topic)?.partitions ?? []).map((info) => tp(topic, info.partition()));
}

/** @param {bigint[]} lags */
const total = (lags) => lags.reduce((sum, lag) => sum + lag, 0n);

/**
 * The wrong way: the lag over the positions that the group has saved.
 *
 * @param {Admin} admin
 * @param {string} group
 */
async function lagOfSaved(admin, group) {
  const saved = await savedBy(admin, group);
  const end = await offsetsOf(admin, [...saved.keys()], OffsetSpec.latest());
  return total([...saved].map(([partition, position]) => end(partition) - (position?.offset ?? 0n)));
}

/**
 * As wrong: asks for the partitions by name, and takes a missing position for
 * 0.
 *
 * @param {Admin} admin
 * @param {string} group
 * @param {string} topic
 */
async function lagFromZero(admin, group, topic) {
  const partitions = await partitionsOf(admin, topic);
  const groupSpecs = new Map([[group, new ListConsumerGroupOffsetsSpec().topicPartitions(partitions)]]);
  const saved = await admin.listConsumerGroupOffsets({ groupSpecs }).partitionsToOffsetAndMetadata(group).get();
  assert.equal(saved?.size, partitions.length, 'an entry for each partition, null without a position');
  const end = await offsetsOf(admin, partitions, OffsetSpec.latest());
  return total([...saved].map(([partition, position]) => end(partition) - (position?.offset ?? 0n)));
}

/**
 * The right way: the lag over every partition of the topic, from the saved
 * position or, without one, from the partition's start.
 *
 * @param {Admin} admin
 * @param {string} group
 * @param {string} topic
 */
async function lagOfTopic(admin, group, topic) {
  const partitions = await partitionsOf(admin, topic);
  const saved = await savedBy(admin, group);
  const start = await offsetsOf(admin, partitions, OffsetSpec.earliest());
  const end = await offsetsOf(admin, partitions, OffsetSpec.latest());
  return total(partitions.map((partition) => end(partition) - (saved.get(partition)?.offset ?? start(partition))));
}

/**
 * An application with a worker for each partition: a worker handles its batch
 * and saves the position after it, and the others don't wait for it. Returns
 * the function that stops the application.
 *
 * @param {string} group
 * @param {string} topic
 * @param {(partition: number, orders: string[]) => Promise<void>} handle
 */
function startWorkers(group, topic, handle) {
  let stopped = false;
  const running = (async () => {
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    /** @type {(readonly [TopicPartition, OffsetAndMetadata])[]} */
    const finished = [];
    while (!stopped) {
      const batch = await consumer.poll(50);
      for (const partition of batch.partitions()) {
        await consumer.pause([partition]);
        const records = batch.records(partition);
        const next = /** @type {const} */ ([partition, new OffsetAndMetadata((records.at(-1)?.offset ?? 0n) + 1n)]);
        void handle(
          partition.partition,
          records.map((record) => String(record.value)),
        ).then(() => finished.push(next));
      }
      for (const next of finished.splice(0)) {
        await consumer.commitSync(new TopicPartitionMap([next]));
        await consumer.resume([next[0]]);
      }
    }
    await consumer.close();
  })();
  running.catch(() => {}); // The caller hears of it when it stops the application.
  return () => {
    stopped = true;
    return running;
  };
}

it(
  'an application is stuck on the first record of one partition of three: at each refresh the saved positions add up to a lag of 0 while the records pile up, and after a crash too; the count from the topic is right all along',
  async () => {
    const admin = adminClient();
    const topic = await agedTopic(admin, 3);
    const group = freshName('billing');
    // The first run: what the orders of partition 2 need never answers.
    let stop = startWorkers(group, topic, (partition) => (partition === 2 ? new Promise(() => {}) : Promise.resolve()));
    /** @type {string[]} */
    const read = [];
    try {
      /** @type {bigint[]} */
      const right = [];
      for (let refresh = 1; refresh <= 10; refresh++) {
        await produce(
          topic,
          [0, 1, 2].map((partition) => ({ partition, value: `new-${refresh}` })),
        );
        // Until the two other workers are done with it.
        const deadline = Date.now() + DEADLINE_MS;
        for (;;) {
          const saved = await savedBy(admin, group);
          if ([0, 1].every((partition) => saved.get(tp(topic, partition))?.offset === BigInt(100 + refresh))) break;
          assert.ok(Date.now() < deadline, `partitions 0 and 1 are read within ${DEADLINE_MS / 1000} s`);
          await sleep(20);
        }
        assert.equal(await lagOfSaved(admin, group), 0n);
        assert.equal(await lagFromZero(admin, group, topic), BigInt(100 + refresh), 'with the 90 that are gone');
        right.push(await lagOfTopic(admin, group, topic));
        // The same from three pages at once.
        assert.deepEqual(await Promise.all([lagOfSaved(admin, group), lagFromZero(admin, group, topic), lagOfTopic(admin, group, topic)]), [
          0n,
          BigInt(100 + refresh),
          BigInt(10 + refresh),
        ]);
      }
      console.log(`from the saved positions: 0 at all ${right.length} refreshes; from the topic: ${right.join(' ')}`);
      assert.deepEqual(
        right,
        Array.from({ length: 10 }, (_, i) => BigInt(11 + i)),
      );

      await stop();
      assert.equal(await lagOfSaved(admin, group), 0n);
      assert.equal(await lagOfTopic(admin, group, topic), 20n);

      // The next run, in which every order gets its answer.
      stop = startWorkers(group, topic, async (partition, orders) => void (partition === 2 && read.push(...orders)));
      const deadline = Date.now() + DEADLINE_MS;
      while ((await lagOfTopic(admin, group, topic)) > 0n) {
        assert.ok(Date.now() < deadline, `the rest is read within ${DEADLINE_MS / 1000} s`);
        await sleep(50);
      }
      assert.equal(await lagOfSaved(admin, group), 0n, 'the same as when it was stuck');
    } finally {
      await stop();
    }
    assert.deepEqual(read, [
      ...Array.from({ length: 10 }, (_, i) => `order-${90 + i}`),
      ...Array.from({ length: 10 }, (_, i) => `new-${1 + i}`),
    ]);
  },
  TIMEOUT,
);

it(
  'an alert whose group id is misspelt sees a lag of 0 and no error, alone and among other groups; counted from the topic, nothing is read, and describing the group fails',
  async () => {
    const admin = adminClient();
    const topic = await agedTopic(admin, 2);
    const groups = [freshName('billing'), freshName('mailer'), freshName('audit')];
    for (const [i, group] of groups.entries()) {
      const offsets = [0, 1].map((partition) => /** @type {const} */ ([tp(topic, partition), new OffsetAndMetadata(BigInt(95 + i))]));
      await admin
        .alterConsumerGroupOffsets({ groupId: group, offsets: new TopicPartitionMap(offsets) })
        .all()
        .get();
    }
    const misspelt = String(groups[0]).replace('billing', 'biling');
    const all = [...groups, misspelt];

    // One group after another, then all at once, then in one call.
    const lags = [];
    for (const group of all) lags.push(await lagOfSaved(admin, group));
    assert.deepEqual(lags, [10n, 8n, 6n, 0n]);
    assert.deepEqual(await Promise.all(all.map((group) => lagOfSaved(admin, group))), lags);
    const together = admin.listConsumerGroupOffsets({
      groupSpecs: new Map(all.map((group) => [group, new ListConsumerGroupOffsetsSpec()])),
    });
    const sizes = (await together.all().get()) ?? new Map();
    assert.deepEqual(
      all.map((group) => sizes.get(group)?.size),
      [2, 2, 2, 0],
    );

    assert.deepEqual(await Promise.all(all.map((group) => lagOfTopic(admin, group, topic))), [10n, 8n, 6n, 20n]);
    const described = admin.describeConsumerGroups(all).describedGroups();
    for (const group of groups) assert.equal((await described.get(group)?.get())?.groupId, group);
    const error = await failureOf(/** @type {NonNullable<ReturnType<typeof described.get>>} */ (described.get(misspelt)));
    assert.ok(error instanceof GroupIdNotFoundError, String(error));
    console.log(`describing the misspelt group: ${error.message}`);
  },
  TIMEOUT,
);

it(
  'two groups with auto.offset.reset latest crash on their first record: the one that saved nothing is said to lag by records that it then skips; the one that saved its position when it got the partition has the right lag and reads them all',
  async () => {
    const admin = adminClient();
    const topic = await agedTopic(admin, 1);
    /**
     * An instance of `group` that has its partition, and what it has read so
     * far.
     *
     * @param {string} group
     * @param {boolean} saveFirst whether it saves its position on getting the partition
     */
    const start = async (group, saveFirst) => {
      const consumer = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'latest' }));
      await consumer.subscribe({
        topics: [topic],
        callback: {
          onPartitionsAssigned: async ({ partitions }) => {
            if (!saveFirst) return;
            /** @type {TopicPartitionMap<OffsetAndMetadata>} */
            const from = new TopicPartitionMap();
            for (const partition of partitions) from.set(partition, new OffsetAndMetadata(await consumer.position(partition)));
            await consumer.commitSync(from);
          },
          onPartitionsRevoked: () => {},
        },
      });
      /** @type {string[]} */
      const read = [];
      while (consumer.assignment().size === 0) for (const record of await consumer.poll(100)) read.push(String(record.value));
      return { consumer, read, position: await consumer.position(tp(topic)) };
    };

    const [careless, careful] = [freshName('careless'), freshName('careful')];
    const first = await Promise.all([start(careless, false), start(careful, true)]);
    assert.deepEqual(
      first.map(({ read, position }) => ({ read, position })),
      [
        { read: [], position: 100n },
        { read: [], position: 100n },
      ],
    );
    await produce(topic, values('new', 5));
    for (const { consumer } of first) {
      assert.equal([...(await nextBatch(consumer))][0]?.value, 'new-0');
      await consumer.close(); // It crashed on that record: nothing more is saved.
    }

    const saved = await Promise.all([careless, careful].map((group) => lagOfSaved(admin, group)));
    const right = await Promise.all([careless, careful].map((group) => lagOfTopic(admin, group, topic)));
    console.log(`5 new records unread; lag from the saved positions ${saved.join(' and ')}, from the topic ${right.join(' and ')}`);
    assert.deepEqual(saved, [0n, 5n]);
    assert.deepEqual(right, [15n, 5n], 'the first one counts 10 records from before the group began');

    const second = await Promise.all([start(careless, false), start(careful, true)]);
    assert.equal(second[0].position, 105n, 'the end: it skips the 5');
    await produce(topic, values('last', 1));
    for (const { consumer, read } of second) {
      await pollUntil(
        consumer,
        () => read.includes('last-0'),
        (record) => void read.push(String(record.value)),
        'the last record',
      );
      await consumer.close();
    }
    assert.deepEqual(
      second.map(({ read }) => read),
      [['last-0'], ['new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'last-0']],
    );
  },
  TIMEOUT,
);

itWithServer(
  'Kafka\'s own tool shows "-" as the lag of a partition without a saved position while the group runs, and leaves the partition out once the group is stopped',
  () =>
    withTestServer(async (server) => {
      const topic = await agedTopic(adminClient(), 3);
      const group = freshName('billing');
      /** The tool's LAG column, by partition. */
      const shown = async () => {
        const run = await server.runTool('org.apache.kafka.tools.consumer.group.ConsumerGroupCommand', [
          ...['--bootstrap-server', BOOTSTRAP, '--describe', '--group', group],
        ]);
        assert.equal(run.exit_code, 0, run.stderr.toString());
        const lines = run.stdout.toString().split('\n');
        const rows = lines.filter((line) => line.startsWith(group)).map((line) => line.split(/\s+/));
        return Object.fromEntries(rows.map((row) => [row[2], row[5]]));
      };
      const consumer = stringConsumer(appConfigs(group));
      await consumer.subscribe([topic]);
      while (consumer.assignment().size < 3) await consumer.poll(100);
      const ends = [0, 1].map((partition) => /** @type {const} */ ([tp(topic, partition), new OffsetAndMetadata(100n)]));
      await consumer.commitSync(new TopicPartitionMap(ends));
      assert.deepEqual(await shown(), { 0: '0', 1: '0', 2: '-' });
      await consumer.close();
      assert.deepEqual(await shown(), { 0: '0', 1: '0' });
    }),
  TIMEOUT,
);
