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

// Failure: an application takes "not in the list" for "not there", while the
// account that it signs in with may not see the topic. A list leaves out
// what the account may not see, without an error. So for an account without
// permissions the cluster looks empty, and a start-up check goes on to
// create a topic that exists. And a lag page whose account may see one of a
// group's two topics shows a lag of 0 while 500 records wait in the other:
// the group's saved position there is left out too, even when asked for by
// name. Only describing the group fails, and only while the group runs. The
// right way is to describe the topics that should be there by name: each one
// that the account may not see fails with TopicAuthorizationError. So does a
// misspelt name, since the brokers don't tell the two apart. Java's client
// gets the same answers.

const assert = require('node:assert/strict');

const { ListConsumerGroupOffsetsSpec, NewTopic, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { AccessControlEntry, AclBinding, AclOperation, AclPermissionType } = require('@confluentinc/kafka-javascript/common/acl');
const { TopicAuthorizationError } = require('@confluentinc/kafka-javascript/common/errors');
const { PatternType, ResourcePattern, ResourceType } = require('@confluentinc/kafka-javascript/common/resource');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  failureOf,
  sleep,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */
/** @typedef {[ResourceType, string, AclOperation]} Permission */

useCaseTests('no permission');
const it = SKIP_CLUSTER ? test.skip : test;

const PLAIN = 'org.apache.kafka.common.security.plain.PlainLoginModule required';
const PASSWORD = 'secret';
/** The group that reads both topics. */
const GROUP = 'billing';
/**
 * What each account may do, besides signing in.
 *
 * @type {Record<'newcomer' | 'deployer' | 'monitor', Permission[]>}
 */
const ACCOUNTS = {
  newcomer: [],
  deployer: [[ResourceType.CLUSTER, 'kafka-cluster', AclOperation.CREATE]],
  monitor: [
    [ResourceType.TOPIC, 'orders', AclOperation.DESCRIBE],
    [ResourceType.GROUP, GROUP, AclOperation.DESCRIBE],
  ],
};

/**
 * Lets `user` do one thing.
 *
 * @param {Admin} platform
 * @param {string} user
 * @param {Permission} permission
 */
async function allow(platform, user, [resourceType, name, operation]) {
  const pattern = new ResourcePattern({ resourceType, name, patternType: PatternType.LITERAL });
  const entry = new AccessControlEntry({ principal: `User:${user}`, host: '*', operation, permissionType: AclPermissionType.ALLOW });
  await platform
    .createAcls([new AclBinding({ pattern, entry })])
    .all()
    .get();
}

/**
 * Runs `body` against a cluster with the topics orders, of 20 records, and
 * payments, of 500, and the group billing, whose running consumer has read
 * all the orders and none of the payments. `platform` may do everything,
 * `as` makes an admin client that signs in with an account, and `pay` writes
 * more payments.
 *
 * @param {(world: { platform: Admin, as: (user: keyof typeof ACCOUNTS) => Admin, billing: Consumer, pay: (count: number) => Promise<void> }) => Promise<void>} body
 */
function withAccounts(body) {
  const users = Object.keys(ACCOUNTS).map((user) => `user_${user}="${PASSWORD}"`);
  const serverProperties = {
    'listener.name.sasl_plaintext.sasl.enabled.mechanisms': 'PLAIN',
    'listener.name.sasl_plaintext.plain.sasl.jaas.config': `${PLAIN} username="broker" password="${PASSWORD}" ${users.join(' ')};`,
    'authorizer.class.name': 'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
    // Whoever does not sign in, over PLAINTEXT: the brokers, the platform
    // team and the billing application.
    'super.users': 'User:ANONYMOUS',
  };
  return withCluster({ serverProperties }, async (cluster) => {
    const platform = adminClient(cluster.configs);
    for (const [user, permissions] of Object.entries(ACCOUNTS))
      for (const permission of permissions) await allow(platform, user, permission);
    await platform
      .createTopics(['orders', 'payments'].map((name) => new NewTopic({ name, numPartitions: 1, replicationFactor: 1 })))
      .all()
      .get();
    const producer = stringProducer(cluster.configs);
    /**
     * @param {string} topic
     * @param {number} count
     */
    const write = async (topic, count) => {
      const futures = [];
      for (let i = 0; i < count; i++) futures.push(await producer.send(new ProducerRecord({ topic, key: null, value: `${i}` })));
      for (const future of futures) await future.get();
    };
    await write('orders', 20);
    await write('payments', 500);
    const billing = stringConsumer(cluster.appConfigs(GROUP));
    await billing.subscribe(['orders', 'payments']);
    while ((await billing.assignment()).size < 2) await billing.poll(100);
    await billing.commitSync(
      new TopicPartitionMap([
        [tp('orders'), new OffsetAndMetadata(20n)],
        [tp('payments'), new OffsetAndMetadata(0n)],
      ]),
    );
    await body({
      platform,
      as: (user) =>
        adminClient({
          'bootstrap.servers': cluster.listeners('SASL_PLAINTEXT'),
          'security.protocol': 'SASL_PLAINTEXT',
          'sasl.mechanism': 'PLAIN',
          'sasl.jaas.config': `${PLAIN} username="${user}" password="${PASSWORD}";`,
        }),
      billing,
      pay: (count) => write('payments', count),
    });
  });
}

/**
 * The topics and groups that `admin` lists.
 *
 * @param {Admin} admin
 */
async function listed(admin) {
  const topics = await admin.listTopics().names().get();
  const groups = await admin.listGroups().all().get();
  return { topics: [...(topics ?? [])].sort(), groups: (groups ?? []).map((group) => group.groupId()) };
}

/**
 * What `admin` is told about `topics` when it asks for them by name: the
 * number of partitions of each, or the name of the error.
 *
 * @param {Admin} admin
 * @param {string[]} topics
 */
async function byName(admin, topics) {
  /** @type {Record<string, number | string>} */
  const answers = {};
  for (const [topic, future] of admin.describeTopics(topics).topicNameValues() ?? [])
    answers[String(topic)] = await future.get().then(
      (description) => description?.partitions.length ?? 'nothing',
      (/** @type {Error} */ e) => /** @type {Error} */ (e.cause).name,
    );
  return answers;
}

/**
 * The start-up check that goes wrong: creates `topic` unless it is in the
 * list. Returns what came of it.
 *
 * @param {Admin} admin
 * @param {string} topic
 */
async function createUnlessListed(admin, topic) {
  if ((await listed(admin)).topics.includes(topic)) return 'in the list';
  return admin
    .createTopics([new NewTopic({ name: topic, numPartitions: 1, replicationFactor: 1 })])
    .all()
    .get()
    .then(
      () => 'created',
      (/** @type {Error} */ e) => /** @type {Error} */ (e.cause).name,
    );
}

/**
 * The lag page's line for the group: by topic, how many records are after its
 * saved position. It asks for every saved position, or for those of `topics`.
 *
 * @param {Admin} admin
 * @param {string[]} [topics]
 */
async function lagByTopic(admin, topics) {
  const spec = new ListConsumerGroupOffsetsSpec();
  if (topics) spec.topicPartitions(topics.map((topic) => tp(topic)));
  const groupSpecs = new Map([[GROUP, spec]]);
  const saved = await admin.listConsumerGroupOffsets({ groupSpecs }).partitionsToOffsetAndMetadata(GROUP).get();
  /** @type {TopicPartitionMap<OffsetSpec>} */
  const wanted = new TopicPartitionMap();
  for (const [partition, position] of saved ?? []) if (position) wanted.set(partition, OffsetSpec.latest());
  const ends = await admin.listOffsets(wanted).all().get();
  /** @type {Record<string, bigint>} */
  const lag = {};
  for (const [partition, end] of ends ?? []) lag[String(partition.topic)] = end.offset() - (saved?.get(partition)?.offset ?? 0n);
  return lag;
}

it(
  'for an account without permissions the cluster looks empty, without an error, so a start-up check tries to create a topic that exists; asked for by name, each topic is refused',
  () =>
    withAccounts(async ({ platform, as }) => {
      assert.deepEqual(await listed(platform), { topics: ['orders', 'payments'], groups: [GROUP] });
      const newcomer = as('newcomer');
      const deployer = as('deployer');
      for (const admin of [newcomer, deployer]) assert.deepEqual(await listed(admin), { topics: [], groups: [] });

      // The check: one at a time, then ten at once.
      assert.equal(await createUnlessListed(platform, 'orders'), 'in the list');
      assert.equal(await createUnlessListed(newcomer, 'orders'), 'TopicAuthorizationError');
      assert.equal(await createUnlessListed(deployer, 'orders'), 'TopicExistsError');
      const atOnce = await Promise.all(Array.from({ length: 10 }, (_, i) => createUnlessListed(i % 2 ? deployer : newcomer, 'orders')));
      assert.deepEqual(
        atOnce,
        Array.from({ length: 10 }, (_, i) => (i % 2 ? 'TopicExistsError' : 'TopicAuthorizationError')),
      );

      // By name, where the misspelt topic does not exist.
      const names = ['orders', 'payments', 'paymnets'];
      assert.deepEqual(await byName(platform, names), { orders: 1, payments: 1, paymnets: 'UnknownTopicOrPartitionError' });
      const refused = Object.fromEntries(names.map((name) => [name, 'TopicAuthorizationError']));
      for (const answers of [await byName(newcomer, names), await byName(deployer, names)]) assert.deepEqual(answers, refused);
      const each = await Promise.all(names.map((name) => byName(newcomer, [name])));
      assert.deepEqual(Object.assign({}, ...each), refused);
    }),
  TIMEOUT,
);

it(
  "a monitoring account that may see one of a group's two topics shows a lag of 0 at every refresh while the other topic fills up; describing both topics by name tells, and with the permission the page is right",
  () =>
    withAccounts(async ({ platform, as, billing, pay }) => {
      const monitor = as('monitor');
      assert.deepEqual(await listed(monitor), { topics: ['orders'], groups: [GROUP] });
      const expected = ['orders', 'payments'];
      /** @type {bigint[]} */
      const real = [];
      for (let refresh = 0; refresh < 10; refresh++) {
        await pay(10);
        // Every position, the positions by name, and three pages at once.
        const pages = [await lagByTopic(monitor), await lagByTopic(monitor, expected)];
        pages.push(...(await Promise.all([lagByTopic(monitor), lagByTopic(monitor, expected), lagByTopic(monitor)])));
        for (const page of pages) assert.deepEqual(page, { orders: 0n });
        const { orders, payments } = await lagByTopic(platform);
        assert.equal(orders, 0n);
        real.push(payments);
      }
      console.log(`lag on the page: 0 at all ${real.length} refreshes; really: ${real.join(' ')}`);
      assert.deepEqual(
        real,
        Array.from({ length: 10 }, (_, i) => 510n + 10n * BigInt(i)),
      );

      // Describing the group fails while it runs, and no longer after.
      const running = await failureOf(monitor.describeConsumerGroups([GROUP]).all());
      console.log(`describing the running group: ${running.name}: ${running.message}`);
      assert.ok(running instanceof TopicAuthorizationError);
      await billing.close();
      const stopped = await monitor.describeConsumerGroups([GROUP]).all().get();
      assert.equal(stopped?.get(GROUP)?.members.length, 0);
      assert.deepEqual(await lagByTopic(monitor), { orders: 0n });

      // The right way: the topics by name, before counting.
      assert.deepEqual(await byName(monitor, expected), { orders: 1, payments: 'TopicAuthorizationError' });
      await allow(platform, 'monitor', [ResourceType.TOPIC, 'payments', AclOperation.DESCRIBE]);
      const deadline = Date.now() + 10_000;
      while ((await byName(monitor, expected)).payments !== 1) {
        assert.ok(Date.now() < deadline, 'the permission works within 10 s');
        await sleep(20);
      }
      assert.deepEqual(await listed(monitor), { topics: expected, groups: [GROUP] });
      assert.deepEqual(await lagByTopic(monitor), { orders: 0n, payments: 600n });
    }),
  TIMEOUT,
);
