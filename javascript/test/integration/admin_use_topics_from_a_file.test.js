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

// Use case: a team keeps its topics in a file, with their partitions and
// settings, and a deploy makes the cluster match it. The tool compares the
// file with the cluster, tries the changes with validateOnly (a dry run,
// which changes nothing), and then creates the missing topics, adds
// partitions and changes settings; a setting taken out of the file goes back
// to the broker's default. A second run finds nothing to do, and topics that
// are not in the file are left alone. A mistake in the file, such as fewer
// partitions or a misspelt setting, shows in the dry run, on the topic it is
// about, before anything has changed. Two deploys at once each make their
// calls: a change is made once, and the later one is told so.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const {
  AlterConfigOp,
  AlterConfigsOptions,
  ConfigEntry,
  CreatePartitionsOptions,
  CreateTopicsOptions,
  NewPartitions,
  NewTopic,
} = require('@confluentinc/kafka-javascript/admin');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');
const {
  InvalidConfigurationError,
  InvalidPartitionsError,
  InvalidReplicationFactorError,
  InvalidTopicError,
  TopicExistsError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { TIMEOUT, adminClient, freshName, newTopic, produce, readPartition, sleep, useCaseTests, values } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {{ name: string, partitions: number, replicas?: number, settings?: Record<string, string> }} Wanted */
/** @typedef {{ create: NewTopic[], grow: Map<string, NewPartitions>, alter: ConfigResourceMap<AlterConfigOp[]> }} Plan */

const it = useCaseTests('topics from a file');

const DAY = 86_400_000;

/** @param {string} name */
function topicResource(name) {
  return new ConfigResource({ type: ConfigResource.Type.TOPIC, name });
}

/**
 * The settings that `topic` has of its own, not from the broker.
 *
 * @param {Admin} admin
 * @param {string} topic
 */
async function ownSettings(admin, topic) {
  const resource = topicResource(topic);
  const config = (await admin.describeConfigs([resource]).all().get())?.get(resource);
  assert.ok(config, `no settings for ${topic}`);
  return new Map(
    config
      .entries()
      .filter((entry) => entry.source() === ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG)
      .map((entry) => [entry.name(), entry.value()]),
  );
}

/**
 * What to change so that the cluster has the topics of the file, `wanted`.
 *
 * @param {Admin} admin
 * @param {Wanted[]} wanted
 * @returns {Promise<Plan>}
 */
async function compare(admin, wanted) {
  const names = await admin.listTopics().names().get();
  const known = wanted.map(({ name }) => name).filter((name) => names?.has(name));
  const topics = await admin.describeTopics(known).allTopicNames()?.get();
  /** @type {Plan} */
  const plan = { create: [], grow: new Map(), alter: new ConfigResourceMap() };
  for (const { name, partitions, replicas = 1, settings = {} } of wanted) {
    const topic = topics?.get(name);
    if (!topic) {
      plan.create.push(new NewTopic({ name, numPartitions: partitions, replicationFactor: replicas }).configs(settings));
      continue;
    }
    if (topic.partitions.length !== partitions) plan.grow.set(name, NewPartitions.increaseTo(partitions));
    const own = await ownSettings(admin, name);
    const operations = [
      ...Object.entries(settings)
        .filter(([key, value]) => own.get(key) !== value)
        .map(([key, value]) => ({ key, value, operationType: AlterConfigOp.OpType.SET })),
      ...[...own.keys()].filter((key) => !(key in settings)).map((key) => ({ key, value: '', operationType: AlterConfigOp.OpType.DELETE })),
    ].map(({ key, value, operationType }) => new AlterConfigOp({ configEntry: new ConfigEntry({ name: key, value }), operationType }));
    if (operations.length > 0) plan.alter.set(topicResource(name), operations);
  }
  return plan;
}

/**
 * Makes the changes of `plan`, or with `dryRun` only asks the brokers whether
 * they would: 'ok' or the error, for each change.
 *
 * @param {Admin} admin
 * @param {Plan} plan
 * @param {{ dryRun?: boolean }} [options]
 */
async function apply(admin, { create, grow, alter }, { dryRun: validateOnly = false } = {}) {
  /** @type {[string, import('@confluentinc/kafka-javascript/common').KafkaFuture<any>][]} */
  const changes = [];
  if (create.length > 0) {
    const result = admin.createTopics({ newTopics: create, options: new CreateTopicsOptions({ validateOnly }) });
    for (const [name, future] of result.values()) changes.push([`create ${name}`, future]);
  }
  if (grow.size > 0) {
    const result = admin.createPartitions({ newPartitions: grow, options: new CreatePartitionsOptions({ validateOnly }) });
    for (const [name, future] of result.values()) changes.push([`grow ${name}`, future]);
  }
  if (alter.size > 0) {
    const result = admin.incrementalAlterConfigs({ configs: alter, options: new AlterConfigsOptions({ validateOnly }) });
    for (const [resource, future] of result.values()) changes.push([`alter ${resource.name()}`, future]);
  }
  /** @type {Record<string, unknown>} */
  const outcomes = {};
  for (const [change, future] of changes) {
    try {
      await future.get();
      outcomes[change] = 'ok';
    } catch (e) {
      outcomes[change] = e instanceof ExecutionError ? e.cause : e;
    }
  }
  return outcomes;
}

/** @param {Plan} plan */
function sizeOf({ create, grow, alter }) {
  return { create: create.length, grow: grow.size, alter: alter.size };
}

const NOTHING = { create: 0, grow: 0, alter: 0 };

/**
 * Compares until there is nothing to do: a broker shows a change a moment
 * after the controller made it.
 *
 * @param {Admin} admin
 * @param {Wanted[]} wanted
 */
async function untilNothingToDo(admin, wanted) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const left = sizeOf(await compare(admin, wanted));
    if (Object.values(left).every((n) => n === 0)) return;
    assert.ok(Date.now() < deadline, `still to do after 10 s: ${JSON.stringify(left)}`);
    await sleep(20);
  }
}

it(
  'the first run creates the topics, and a second one finds nothing to do; an edited file adds partitions, a topic and settings, and takes one setting back to its default; dry runs and the topics of others change nothing',
  async () => {
    const admin = adminClient();
    const [orders, users, refunds] = ['orders', 'users', 'refunds'].map(freshName);
    assert.ok(orders && users && refunds);
    const byHand = await newTopic('made-by-hand', 2, { configs: { 'retention.ms': '1234567' } });

    /** @type {Wanted[]} */
    const first = [
      { name: orders, partitions: 3, settings: { 'retention.ms': String(DAY), 'segment.ms': '3600000' } },
      { name: users, partitions: 1, settings: { 'cleanup.policy': 'compact' } },
    ];
    let plan = await compare(admin, first);
    assert.deepEqual(sizeOf(plan), { create: 2, grow: 0, alter: 0 });
    assert.deepEqual(await apply(admin, plan, { dryRun: true }), { [`create ${orders}`]: 'ok', [`create ${users}`]: 'ok' });
    await sleep(500);
    assert.deepEqual(sizeOf(await compare(admin, first)), { create: 2, grow: 0, alter: 0 }, 'the dry run made no topic');
    assert.deepEqual(await apply(admin, plan), { [`create ${orders}`]: 'ok', [`create ${users}`]: 'ok' });
    await untilNothingToDo(admin, first);
    await produce(orders, values('order', 5));

    /** @type {Wanted[]} */
    const edited = [
      { name: orders, partitions: 6, settings: { 'retention.ms': String(2 * DAY) } },
      { name: users, partitions: 1, settings: { 'cleanup.policy': 'compact', 'max.message.bytes': '2000000' } },
      { name: refunds, partitions: 2 },
    ];
    plan = await compare(admin, edited);
    assert.deepEqual(sizeOf(plan), { create: 1, grow: 1, alter: 2 });
    const allOk = { [`create ${refunds}`]: 'ok', [`grow ${orders}`]: 'ok', [`alter ${orders}`]: 'ok', [`alter ${users}`]: 'ok' };
    assert.deepEqual(await apply(admin, plan, { dryRun: true }), allOk);
    await sleep(500);
    assert.deepEqual(sizeOf(await compare(admin, edited)), { create: 1, grow: 1, alter: 2 }, 'the dry run changed nothing');
    assert.deepEqual(await apply(admin, plan), allOk);
    await untilNothingToDo(admin, edited);

    const topics = await admin.describeTopics([orders, users, refunds, byHand]).allTopicNames()?.get();
    assert.deepEqual(
      [orders, users, refunds, byHand].map((name) => topics?.get(name)?.partitions.length),
      [6, 1, 2, 2],
    );
    assert.deepEqual([...(await ownSettings(admin, orders))], [['retention.ms', String(2 * DAY)]], 'segment.ms is the default again');
    assert.deepEqual([...(await ownSettings(admin, users))].sort(), [
      ['cleanup.policy', 'compact'],
      ['max.message.bytes', '2000000'],
    ]);
    assert.deepEqual([...(await ownSettings(admin, byHand))], [['retention.ms', '1234567']]);
    assert.equal((await readPartition(orders)).length, 5, 'the records written before are there');
  },
  TIMEOUT,
);

it(
  'mistakes in the file show in the dry run, each on its own topic, with the reason; the other topics of the same calls are fine, and nothing changes',
  async () => {
    const admin = adminClient();
    const orders = await newTopic('orders', 3);
    const users = await newTopic('users');
    const [refunds, copies, typo] = ['refunds', 'copies', 'typo'].map(freshName);
    assert.ok(refunds && copies && typo);
    const spaces = `${freshName('my')} orders`;
    /** @type {Wanted[]} */
    const wanted = [
      { name: refunds, partitions: 1 },
      { name: copies, partitions: 1, replicas: 3 },
      { name: typo, partitions: 1, settings: { 'retention.mss': '1000' } },
      { name: spaces, partitions: 1 },
      { name: orders, partitions: 2, settings: { 'retention.ms': '1000' } },
      { name: users, partitions: 1, settings: { 'retention.ms': 'one day' } },
    ];
    const outcomes = await apply(admin, await compare(admin, wanted), { dryRun: true });
    /** @type {[string, new (...args: any[]) => Error, RegExp][]} */
    const mistakes = [
      [`create ${copies}`, InvalidReplicationFactorError, /^Unable to replicate the partition 3 time\(s\)/],
      [`create ${typo}`, InvalidConfigurationError, /^Unknown topic config name: retention\.mss$/],
      [`create ${spaces}`, InvalidTopicError, /contains one or more characters other than ASCII alphanumerics/],
      [`grow ${orders}`, InvalidPartitionsError, /^The topic .* currently has 3 partition\(s\); 2 would not be an increase\.$/],
      [`alter ${users}`, InvalidConfigurationError, /^Invalid value one day for configuration retention\.ms/],
    ];
    for (const [change, type, message] of mistakes) {
      const error = outcomes[change];
      assert.ok(error instanceof type, `${change}: ${String(error)}`);
      assert.match(error.message, message);
    }
    assert.equal(outcomes[`create ${refunds}`], 'ok');
    assert.equal(outcomes[`alter ${orders}`], 'ok');
    assert.equal(Object.keys(outcomes).length, 7);

    await sleep(500);
    const names = await admin.listTopics().names().get();
    assert.deepEqual(
      [refunds, copies, typo, spaces].filter((name) => names?.has(name)),
      [],
    );
    assert.deepEqual([...(await ownSettings(admin, orders))], []);
  },
  TIMEOUT,
);

it(
  'two deploys of the same file at once: each topic is created and each gets its partitions once, the later deploy gets TopicExistsError and InvalidPartitionsError, and then nothing is left to do',
  async () => {
    const [one, two] = [adminClient(), adminClient()];
    const orders = await newTopic('orders', 1);
    const refunds = freshName('refunds');
    /** @type {Wanted[]} */
    const wanted = [
      { name: orders, partitions: 4, settings: { 'retention.ms': String(DAY) } },
      { name: refunds, partitions: 2 },
    ];
    // Both compare before either changes anything.
    const plans = [await compare(one, wanted), await compare(two, wanted)];
    const outcomes = await Promise.all([one, two].map((admin, i) => apply(admin, /** @type {Plan} */ (plans[i]))));
    /** @param {string} change */
    const both = (change) => outcomes.map((outcome) => outcome[change]);
    for (const [change, type] of /** @type {const} */ ([
      [`create ${refunds}`, TopicExistsError],
      [`grow ${orders}`, InvalidPartitionsError],
    ])) {
      assert.equal(both(change).filter((outcome) => outcome === 'ok').length, 1, `${change}: ${both(change).join(' | ')}`);
      assert.equal(both(change).filter((outcome) => outcome instanceof type).length, 1, `${change}: ${both(change).join(' | ')}`);
    }
    assert.deepEqual(both(`alter ${orders}`), ['ok', 'ok'], 'setting the same value twice is fine');
    await untilNothingToDo(one, wanted);
  },
  TIMEOUT,
);
