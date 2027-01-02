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

// Use case: a page that shows, for every group, how far it is behind and which
// instance reads which partition, as Kafka UIs and monitoring jobs do. It
// lists the groups, then asks for all of them at once: the members with their
// partitions, the saved positions, and the ends of the partitions. The order
// matters: positions first and ends after, or a busy group can show a lag
// below zero. The page runs while the applications read. A group that is not
// running still has its lag, with no instance; so has, for a moment, a
// partition that moves to another instance. Groups of the older protocol,
// which most applications still use, are on the same page. A group deleted
// since the list was made fails on its own, so the page asks for each group's
// result and keeps the other lines.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { ListConsumerGroupOffsetsSpec, ListGroupsOptions, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { GroupState, GroupType, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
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
  freshName,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */
/**
 * A line of the page: one partition of one group.
 *
 * @typedef {{ partition: string, instance: string | null, saved: bigint, end: bigint, lag: bigint }} Line
 */
/** @typedef {{ state: GroupState | null, type: GroupType | null, lines: Line[] }} GroupLines */

const it = useCaseTests('lag page');
const itWithServer = SKIP_CLUSTER ? test.skip : test;

/**
 * The groups whose id starts with `prefix`, of either protocol.
 *
 * @param {Admin} admin
 * @param {string} prefix
 */
async function groupIds(admin, prefix) {
  const listings = await admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get();
  return (listings ?? []).map((listing) => String(listing.groupId())).filter((id) => id.startsWith(prefix));
}

/**
 * The page for `ids`: each group's lines, or the error that its description
 * failed with.
 *
 * @param {Admin} admin
 * @param {string[]} ids
 */
async function lagPage(admin, ids) {
  const descriptions = admin.describeConsumerGroups(ids).describedGroups();
  const positions = admin.listConsumerGroupOffsets({ groupSpecs: new Map(ids.map((id) => [id, new ListConsumerGroupOffsetsSpec()])) });
  /** @type {Map<string, GroupLines | Error>} */
  const page = new Map();
  /** @type {{ lines: Line[], partition: TopicPartition, instance: string | null, saved: bigint }[]} */
  const pending = [];
  for (const [id, future] of descriptions) {
    try {
      const group = await future.get();
      const saved = await positions.partitionsToOffsetAndMetadata(id).get();
      assert.ok(group && saved);
      /** @type {TopicPartitionMap<string>} */
      const readers = new TopicPartitionMap();
      for (const member of group.members)
        for (const partition of member.assignment.topicPartitions()) readers.set(partition, member.clientId);
      /** @type {GroupLines} */
      const entry = { state: group.groupState, type: group.type, lines: [] };
      page.set(id, entry);
      for (const [partition, position] of saved)
        if (position) pending.push({ lines: entry.lines, partition, instance: readers.get(partition), saved: position.offset });
    } catch (e) {
      page.set(id, e instanceof ExecutionError && e.cause instanceof Error ? e.cause : /** @type {Error} */ (e));
    }
  }
  // The ends come after every position: a group that reads on in between
  // cannot be ahead of them.
  const ends = await admin
    .listOffsets(new TopicPartitionMap(pending.map(({ partition }) => /** @type {const} */ ([partition, OffsetSpec.latest()]))))
    .all()
    .get();
  for (const { lines, partition, instance, saved } of pending) {
    const end = ends?.get(partition)?.offset() ?? 0n;
    lines.push({ partition: `${partition}`, instance, saved, end, lag: end - saved });
  }
  return page;
}

/**
 * The lines of `id`, sorted by partition.
 *
 * @param {Map<string, GroupLines | Error>} page
 * @param {string} id
 */
function linesOf(page, id) {
  const group = page.get(id);
  assert.ok(group && !(group instanceof Error), `${id}: ${String(group)}`);
  return [...group.lines].sort((a, b) => (a.partition < b.partition ? -1 : 1));
}

/**
 * Saves `offsets`, by partition number, as `group`'s positions in `topic`, as
 * the group's last run left them.
 *
 * @param {Admin} admin
 * @param {string} group
 * @param {string} topic
 * @param {bigint[]} offsets
 */
async function savePositions(admin, group, topic, offsets) {
  const entries = offsets.map((offset, partition) => /** @type {const} */ ([tp(topic, partition), new OffsetAndMetadata(offset)]));
  await admin
    .alterConsumerGroupOffsets({ groupId: group, offsets: new TopicPartitionMap(entries) })
    .all()
    .get();
}

it(
  'the page is refreshed while two instances read a busy topic, a slow application lags and a third is stopped: no lag is ever below zero and no position goes back, and at the end each line has its instance and its lag',
  async () => {
    const admin = adminClient();
    const prefix = freshName('page');
    const [billing, mailer, nightly] = [`${prefix}-billing`, `${prefix}-mailer`, `${prefix}-nightly`];
    const orders = await newTopic('orders', 4);
    const mails = await newTopic('mails');
    await produce(mails, values('mail', 20));
    await savePositions(admin, nightly, orders, [0n, 0n, 0n, 0n]);

    let stop = false;
    /**
     * An instance: reads, and saves its positions after each batch.
     *
     * @param {string} group
     * @param {string} name
     * @param {string} topic
     * @param {number} most how many records it reads before it only polls
     */
    const run = async (group, name, topic, most) => {
      const consumer = stringConsumer(appConfigs(group, { 'client.id': name, 'max.poll.records': 5 }));
      await consumer.subscribe([topic]);
      let read = 0;
      while (!stop) {
        if (read >= most) await consumer.pause(consumer.assignment());
        const records = await consumer.poll(100);
        read += records.count();
        if (!records.isEmpty()) await consumer.commitSync();
      }
      await consumer.close();
    };
    const apps = [
      run(billing, 'billing-1', orders, Infinity),
      run(billing, 'billing-2', orders, Infinity),
      run(mailer, 'mailer-1', mails, 5),
    ];

    try {
      const PER_PARTITION = 150;
      const writing = (async () => {
        for (let i = 0; i < PER_PARTITION; i += 10) {
          await produce(
            orders,
            [0, 1, 2, 3].flatMap((partition) => values(`order-${i}`, 10, partition)),
          );
          await sleep(100);
        }
      })();

      let refreshes = 0;
      let highest = 0n;
      /** @type {Map<string, bigint>} */
      const last = new Map();
      /** @type {Map<string, GroupLines | Error>} */
      let page;
      let written = false;
      void writing.then(() => (written = true));
      const deadline = Date.now() + DEADLINE_MS;
      for (;;) {
        page = await lagPage(admin, await groupIds(admin, prefix));
        refreshes++;
        for (const id of page.keys())
          for (const { partition, saved, lag } of linesOf(page, id)) {
            assert.ok(lag >= 0n, `${id} ${partition}: lag ${lag}`);
            const key = `${id} ${partition}`;
            assert.ok(saved >= (last.get(key) ?? 0n), `${key}: the position went from ${last.get(key)} back to ${saved}`);
            last.set(key, saved);
            if (id === billing && lag > highest) highest = lag;
          }
        const lines = page.has(billing) ? linesOf(page, billing) : [];
        const shared = ['billing-1', 'billing-2'].every((name) => lines.filter(({ instance }) => instance === name).length === 2);
        const mailerRead = page.has(mailer) && linesOf(page, mailer)[0]?.saved === 5n;
        if (written && mailerRead && shared && lines.every(({ end, lag }) => end > 0n && lag === 0n)) break;
        assert.ok(
          Date.now() < deadline,
          `not settled after ${DEADLINE_MS / 1000} s: ${lines.map((line) => `${line.partition} ${line.instance} ${line.lag}`).join(', ')}`,
        );
        await sleep(100);
      }
      console.log(`the page was refreshed ${refreshes} times; the highest lag it showed for a busy partition was ${highest}`);
      assert.ok(refreshes >= 10);

      const end = BigInt(PER_PARTITION);
      assert.deepEqual([...page.keys()].sort(), [billing, mailer, nightly].sort());
      assert.deepEqual(
        linesOf(page, billing).map(({ partition, saved, lag }) => ({ partition, saved, lag })),
        [0, 1, 2, 3].map((partition) => ({ partition: `${orders}-${partition}`, saved: end, lag: 0n })),
      );
      assert.deepEqual(linesOf(page, mailer), [{ partition: `${mails}-0`, instance: 'mailer-1', saved: 5n, end: 20n, lag: 15n }]);
      assert.deepEqual(
        linesOf(page, nightly),
        [0, 1, 2, 3].map((partition) => ({ partition: `${orders}-${partition}`, instance: null, saved: 0n, end, lag: end })),
      );
      /** @param {string} id */
      const stateOf = (id) => /** @type {GroupLines} */ (page.get(id)).state;
      assert.deepEqual([billing, mailer, nightly].map(stateOf), [GroupState.STABLE, GroupState.STABLE, GroupState.EMPTY]);
    } finally {
      stop = true;
      await Promise.all(apps);
    }
  },
  TIMEOUT,
);

it(
  'forty groups on one page: one call for all of them gives the same lines as a call for each at once; a group deleted since the list was made fails alone with GroupIdNotFoundError, and the others keep their lines',
  async () => {
    const admin = adminClient();
    const prefix = freshName('many');
    const topic = await newTopic('orders', 2);
    await produce(topic, [...values('order', 50, 0), ...values('order', 50, 1)]);
    const ids = Array.from({ length: 40 }, (_, i) => `${prefix}-${String(i).padStart(2, '0')}`);
    await Promise.all(ids.map((id, i) => savePositions(admin, id, topic, [BigInt(i), 50n])));

    assert.deepEqual((await groupIds(admin, prefix)).sort(), ids);
    let started = performance.now();
    const together = await lagPage(admin, ids);
    const oneCall = performance.now() - started;
    started = performance.now();
    const separately = await Promise.all(ids.map((id) => lagPage(admin, [id])));
    console.log(
      `forty groups: ${oneCall.toFixed(0)} ms in one page, ${(performance.now() - started).toFixed(0)} ms as forty pages at once`,
    );
    ids.forEach((id, i) => {
      assert.deepEqual(
        linesOf(together, id).map(({ lag, instance }) => ({ lag, instance })),
        [
          { lag: BigInt(50 - i), instance: null },
          { lag: 0n, instance: null },
        ],
      );
      assert.deepEqual(linesOf(/** @type {Map<string, GroupLines | Error>} */ (separately[i]), id), linesOf(together, id));
    });

    const gone = String(ids[7]);
    await admin.deleteConsumerGroups([gone]).all().get();
    const after = await lagPage(admin, ids);
    const error = after.get(gone);
    assert.ok(error instanceof GroupIdNotFoundError, String(error));
    assert.equal(error.message, `Group ${gone} not found.`);
    for (const id of ids.filter((each) => each !== gone)) assert.equal(linesOf(after, id).length, 2);
  },
  TIMEOUT,
);

itWithServer(
  "a Java application of the older protocol is on the same page as one of the newer, from the same calls, with its state, its instance's name and its lag",
  () =>
    withTestServer(async (server) => {
      const admin = adminClient();
      const prefix = freshName('both');
      const [older, newer] = [`${prefix}-older`, `${prefix}-newer`];
      const topic = await newTopic('orders');
      await produce(topic, values('order', 8));
      const consumer = stringConsumer(appConfigs(newer, { 'client.id': 'newer-1', 'max.poll.records': 3 }));
      await consumer.subscribe([topic]);
      while ((await consumer.poll(200)).isEmpty());
      await consumer.commitSync();
      const tool = await server.startTool('org.apache.kafka.tools.consumer.ConsoleConsumer', [
        ...['--bootstrap-server', BOOTSTRAP, '--topic', topic, '--group', older, '--from-beginning'],
        ...['--command-property', 'group.protocol=classic', '--command-property', 'client.id=older-1'],
        ...['--command-property', 'auto.commit.interval.ms=200'],
      ]);
      try {
        const deadline = Date.now() + DEADLINE_MS;
        /** @type {Map<string, GroupLines | Error>} */
        let page;
        for (;;) {
          page = await lagPage(admin, await groupIds(admin, prefix));
          if (page.has(older) && linesOf(page, older)[0]?.lag === 0n) break;
          assert.ok(Date.now() < deadline, `the older group did not catch up: ${String(page.get(older))}`);
          await consumer.poll(100);
        }
        const partition = `${topic}-0`;
        assert.deepEqual(page.get(older), {
          state: GroupState.STABLE,
          type: GroupType.CLASSIC,
          lines: [{ partition, instance: 'older-1', saved: 8n, end: 8n, lag: 0n }],
        });
        assert.deepEqual(page.get(newer), {
          state: GroupState.STABLE,
          type: GroupType.CONSUMER,
          lines: [{ partition, instance: 'newer-1', saved: 3n, end: 8n, lag: 5n }],
        });
      } finally {
        await server.stopTool(tool);
      }
    }),
  TIMEOUT,
);
