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

// Use case: a service is switched off for good, and a script removes its
// consumer group and its topic, once nobody needs them. The script looks
// through all groups of the cluster: a group with a running member that
// reads the topic needs it, and so does a stopped one that has not read it
// to the end. It also looks when the last record was written. While anybody
// needs the topic it deletes nothing and says who: the group, the names of
// the instances and how much is left to read. It deletes the group first,
// because the brokers refuse that while the group has a member, and so the
// topic stays when an instance has come back after the check. Other groups
// keep their members and their places in other topics. A reader without a
// group cannot be seen from outside.

const assert = require('node:assert/strict');

const { ListConsumerGroupOffsetsSpec, ListGroupsOptions, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { GroupIdNotFoundError, GroupNotEmptyError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  DEADLINE_MS,
  TIMEOUT,
  adminClient,
  appConfigs,
  committedOffset,
  failureOf,
  freshName,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  waitUntil,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {{ group: string, readers: string[], unread: number }} Need */

const it = useCaseTests('retiring a service');

/**
 * What `spec` finds in each partition of `topic`.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {OffsetSpec} spec
 */
async function lookUp(admin, topic, spec) {
  const description = (await admin.describeTopics([topic]).allTopicNames()?.get())?.get(topic);
  assert.ok(description, `no topic ${topic}`);
  const asked = description.partitions.map((info) => /** @type {const} */ ([tp(topic, info.partition()), spec]));
  const found = await admin.listOffsets(new TopicPartitionMap(asked)).all().get();
  assert.ok(found);
  return found;
}

/**
 * The groups of the cluster that need `topic`, with the client.id of each
 * member that reads it and the number of records left to read.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @returns {Promise<Need[]>}
 */
async function whoNeeds(admin, topic) {
  const listed = await admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get();
  const ids = (listed ?? []).map((group) => group.groupId() ?? '');
  const described = admin.describeConsumerGroups(ids).describedGroups();
  const groupSpecs = new Map(ids.map((id) => [id, new ListConsumerGroupOffsetsSpec()]));
  const positions = await admin.listConsumerGroupOffsets({ groupSpecs }).all().get();
  const ends = await lookUp(admin, topic, OffsetSpec.latest());
  /** @type {Need[]} */
  const needs = [];
  for (const [group, description] of described) {
    /** @type {string[]} */
    let readers;
    try {
      const members = (await description.get())?.members ?? [];
      readers = members
        .filter((member) => [...member.assignment.topicPartitions()].some((partition) => partition.topic === topic))
        .map((member) => member.clientId);
    } catch (e) {
      // Gone since the list was made.
      if (e instanceof Error && e.cause instanceof GroupIdNotFoundError) continue;
      throw e;
    }
    let unread = 0;
    for (const [partition, position] of positions?.get(group) ?? []) {
      const end = ends.get(partition)?.offset();
      if (position && end !== undefined) unread += Number(end - position.offset);
    }
    if (readers.length > 0 || unread > 0) needs.push({ group, readers: readers.sort(), unread });
  }
  return needs.sort((a, b) => (a.group < b.group ? -1 : 1));
}

/**
 * Whether the last record of `topic` is at least `quietMs` old, or it has
 * none.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {number} quietMs
 */
async function isQuiet(admin, topic, quietMs) {
  const newest = await lookUp(admin, topic, OffsetSpec.maxTimestamp());
  return [...newest.values()].every((record) => Date.now() - Number(record.timestamp()) >= quietMs);
}

/**
 * Deletes the service's group and then its topic.
 *
 * @param {Admin} admin
 * @param {{ group: string, topic: string }} service
 */
async function deleteService(admin, { group, topic }) {
  await admin.deleteConsumerGroups([group]).all().get();
  await admin.deleteTopics([topic]).all().get();
}

/**
 * A running instance of an application, which reads `topics` and saves its
 * place after each batch.
 *
 * @param {string} group
 * @param {string} name its client.id
 * @param {string[]} topics
 */
function startInstance(group, name, topics) {
  /** @type {string[]} */
  const read = [];
  let subscribeTo = /** @type {string[] | null} */ (topics);
  let stopped = false;
  const loop = (async () => {
    const consumer = stringConsumer(appConfigs(group, { 'client.id': name }));
    while (!stopped) {
      if (subscribeTo) await consumer.subscribe(subscribeTo);
      subscribeTo = null;
      const records = await consumer.poll(100);
      for (const record of records) read.push(String(record.value));
      if (!records.isEmpty()) await consumer.commitSync();
    }
    await consumer.close();
  })();
  return {
    read,
    /** @param {string[]} others */
    readInstead: (others) => {
      subscribeTo = others;
    },
    stop: () => {
      stopped = true;
      return loop;
    },
  };
}

/**
 * Asks who needs `topic` until the answer is `wanted`: members come and go
 * within seconds.
 *
 * @param {Admin} admin
 * @param {string} topic
 * @param {Need[]} wanted
 */
async function untilNeeds(admin, topic, wanted) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    const needs = await whoNeeds(admin, topic);
    if (JSON.stringify(needs) === JSON.stringify(wanted)) return;
    if (Date.now() > deadline) assert.deepEqual(needs, wanted);
    await sleep(100);
  }
}

it(
  'the script says who still writes, reads or has records to read, and deletes nothing; once the instances have stopped, another team reads another topic instead and a stopped group has caught up, it deletes group and topic, and the other teams read on',
  async () => {
    const admin = adminClient();
    const orders = await newTopic('orders', 2);
    const users = await newTopic('users');
    const [fraud, news, reports, shop] = ['fraud', 'news', 'reports', 'shop'].map(freshName);
    assert.ok(fraud && news && reports && shop);
    const service = { group: shop, topic: orders };
    await produce(orders, [...values('order', 5), ...values('order', 5, 1)]);
    await produce(users, values('user', 5));

    const late = startInstance(fraud, 'fraud-1', [orders]);
    await waitUntil(() => late.read.length === 10, 'the group that will be behind');
    await late.stop();
    const shops = [startInstance(shop, 'shop-1', [orders]), startInstance(shop, 'shop-2', [orders])];
    const reporter = startInstance(reports, 'reports-1', [orders, users]);
    const newsletter = startInstance(news, 'news-1', [users]);
    try {
      let written = 10;
      const deadline = Date.now() + 1500;
      while (Date.now() < deadline) {
        await produce(orders, values(`order-${written}`, 2, written % 4 === 0 ? 0 : 1));
        written += 2;
        assert.equal(await isQuiet(admin, orders, 1000), false, 'the application still writes');
        await sleep(100);
      }
      await sleep(1100);
      assert.equal(await isQuiet(admin, orders, 1000), true);

      await untilNeeds(admin, orders, [
        { group: fraud, readers: [], unread: written - 10 },
        { group: reports, readers: ['reports-1'], unread: 0 },
        { group: shop, readers: ['shop-1', 'shop-2'], unread: 0 },
      ]);
      assert.ok((await failureOf(admin.deleteConsumerGroups([shop]).all())) instanceof GroupNotEmptyError);

      await Promise.all(shops.map((instance) => instance.stop()));
      reporter.readInstead([users]);
      const again = startInstance(fraud, 'fraud-1', [orders]);
      await waitUntil(() => again.read.length === written - 10, 'the group that was behind');
      await again.stop();
      await untilNeeds(admin, orders, []);
      await deleteService(admin, service);

      const deleted = Date.now();
      for (;;) {
        const names = await admin.listTopics().names().get();
        const groups = (await admin.listGroups().all().get())?.map((group) => group.groupId());
        if (!names?.has(orders) && !groups?.includes(shop)) break;
        assert.ok(Date.now() - deleted < 10_000, 'the topic or the group is still there after 10 s');
        await sleep(50);
      }
      await produce(users, values('new user', 5));
      await waitUntil(() => newsletter.read.length === 10, "the newsletter's users");
      await waitUntil(() => reporter.read.filter((value) => value.includes('user')).length === 10, "the reports' users");
      assert.equal(await committedOffset(reports, tp(users)), 10n);
    } finally {
      await Promise.allSettled([...shops, reporter, newsletter].map((instance) => instance.stop()));
    }
  },
  TIMEOUT,
);

it(
  'an instance is started by mistake after the check: the brokers refuse to delete its group, the topic stays, and the instance reads on; without it both go',
  async () => {
    const admin = adminClient();
    const service = { group: freshName('shop'), topic: await newTopic('orders', 2) };
    await produce(service.topic, values('order', 5));
    const before = startInstance(service.group, 'shop-1', [service.topic]);
    await waitUntil(() => before.read.length === 5, 'the orders');
    await before.stop();
    await untilNeeds(admin, service.topic, []);

    const mistake = startInstance(service.group, 'shop-1', [service.topic]);
    try {
      await untilNeeds(admin, service.topic, [{ group: service.group, readers: ['shop-1'], unread: 0 }]);
      await assert.rejects(deleteService(admin, service), (/** @type {Error} */ e) => e.cause instanceof GroupNotEmptyError);
      await produce(service.topic, values('late order', 3, 1));
      await waitUntil(() => mistake.read.length === 3, 'the late orders');
    } finally {
      await mistake.stop();
    }
    await untilNeeds(admin, service.topic, []);
    await deleteService(admin, service);
  },
  TIMEOUT,
);
