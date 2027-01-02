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

// Failure: the application looks a topic up right after creating it. The
// controller has made the topic, but each broker hears of it on its own, a
// moment later, and until then its lookups fail with "unknown topic" and the
// list leaves it out (in Java too). Sends, and calls that change the topic,
// wait for it or go to the controller, so they work. Here a sign-up makes a
// topic for each new customer and then reads its settings: it fails now and
// then, more often when the brokers are busy, and trying again doesn't help,
// because now the topic "already exists". To wait once until the topic shows
// is not enough with several brokers, since the next lookup may reach another
// one that has not heard of it. The right way is to try each lookup again for
// a moment while the topic is unknown, and to take "already exists" for done;
// or to do without: the result of createTopics() has the topic's settings.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const {
  AlterConfigOp,
  ConfigEntry,
  NewPartitions,
  NewTopic,
  OffsetSpec,
  RecordsToDelete,
} = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');
const { TopicExistsError, UnknownTopicOrPartitionError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  freshName,
  sleep,
  stringProducer,
  tp,
  useCaseTests,
  withCluster,
  withLateTopics,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */

useCaseTests('using a topic right after creating it');
const it = SKIP_CLUSTER ? test.skip : test;

const DAY = 86_400_000;
const RETENTION = String(7 * DAY);

/** @param {string} name */
function topicResource(name) {
  return new ConfigResource({ type: ConfigResource.Type.TOPIC, name });
}

/** @param {string} name */
function newTopicOf(name) {
  return new NewTopic({ name, numPartitions: 2, replicationFactor: 1 }).configs({ 'retention.ms': RETENTION });
}

/**
 * What the application keeps about a customer's topic: how long the topic
 * holds a record, and where its partitions end.
 *
 * @param {Admin} admin
 * @param {string} name
 */
async function lookUp(admin, name) {
  const resource = topicResource(name);
  const settings = (await admin.describeConfigs([resource]).all().get())?.get(resource);
  const partitions = (await admin.describeTopics([name]).allTopicNames()?.get())?.get(name)?.partitions ?? [];
  const specs = new TopicPartitionMap(partitions.map((each) => /** @type {const} */ ([tp(name, each.partition()), OffsetSpec.latest()])));
  const ends = await admin.listOffsets(specs).all().get();
  return { retention: settings?.get('retention.ms')?.value(), ends: [...(ends?.values() ?? [])].map((end) => end.offset()) };
}

/**
 * What `look` finds, tried again while the brokers don't know the topic, for
 * `limitMs` at most.
 *
 * @template T
 * @param {() => Promise<T>} look
 * @param {number} [limitMs]
 * @returns {Promise<T>}
 */
async function retrying(look, limitMs = 30_000) {
  const deadline = Date.now() + limitMs;
  for (;;) {
    try {
      return await look();
    } catch (e) {
      const unknown = e instanceof ExecutionError && e.cause instanceof UnknownTopicOrPartitionError;
      if (!unknown || Date.now() > deadline) throw e;
    }
    await sleep(100);
  }
}

/**
 * How `attempt` ended: 'ok', or the name of the error it stopped with.
 *
 * @param {Promise<unknown>} attempt
 */
function outcomeOf(attempt) {
  return attempt.then(
    () => 'ok',
    (/** @type {Error} */ e) => (e.cause instanceof Error ? e.cause.name : e.name),
  );
}

it(
  'brokers that hear of a new topic half a second late: right after its create, three lookups fail and the list leaves it out, while a send and three changes work',
  () => {
    const prefix = freshName('late');
    return withCluster({}, (cluster) =>
      withLateTopics({ prefix, delayMs: 500 }, async () => {
        const admin = adminClient(cluster.configs);
        const producer = stringProducer(cluster.configs);
        /** @type {Record<string, (name: string) => Promise<unknown>>} */
        const calls = {
          describeTopics: async (name) => admin.describeTopics([name]).allTopicNames()?.get(),
          describeConfigs: (name) =>
            admin
              .describeConfigs([topicResource(name)])
              .all()
              .get(),
          listOffsets: (name) =>
            admin
              .listOffsets(new TopicPartitionMap([[tp(name), OffsetSpec.latest()]]))
              .all()
              .get(),
          listTopics: async (name) => assert.equal((await admin.listTopics().names().get())?.has(name), false, name),
          send: async (name) => (await producer.send(new ProducerRecord({ topic: name, key: null, value: 'the first' }))).get(),
          createPartitions: (name) =>
            admin
              .createPartitions(new Map([[name, NewPartitions.increaseTo(3)]]))
              .all()
              .get(),
          incrementalAlterConfigs: (name) => {
            const configEntry = new ConfigEntry({ name: 'retention.ms', value: String(DAY) });
            const change = new AlterConfigOp({ configEntry, operationType: AlterConfigOp.OpType.SET });
            return admin
              .incrementalAlterConfigs(new ConfigResourceMap([[topicResource(name), [change]]]))
              .all()
              .get();
          },
          deleteRecords: (name) =>
            admin
              .deleteRecords(new TopicPartitionMap([[tp(name), RecordsToDelete.beforeOffset(0)]]))
              .all()
              .get(),
        };
        const outcomes = await Promise.all(
          Object.entries(calls).map(async ([call, make]) => {
            const name = `${prefix}-${call}`;
            await admin
              .createTopics([newTopicOf(name)])
              .all()
              .get();
            return [call, await outcomeOf(make(name))];
          }),
        );
        const unknown = UnknownTopicOrPartitionError.name;
        assert.deepEqual(Object.fromEntries(outcomes), {
          describeTopics: unknown,
          describeConfigs: unknown,
          listOffsets: unknown,
          listTopics: 'ok',
          send: 'ok',
          createPartitions: 'ok',
          incrementalAlterConfigs: 'ok',
          deleteRecords: 'ok',
        });
      }),
    );
  },
  TIMEOUT,
);

for (const how of /** @type {const} */ (['one after the other', 'all at once'])) {
  it(
    `five sign-ups, ${how}: each fails at its lookup, and at the second try because the topic exists; one that tries the lookup again and takes "already exists" for done finishes all five, and a new customer at once`,
    () => {
      const prefix = freshName('sign-up');
      return withCluster({}, (cluster) =>
        withLateTopics({ prefix, delayMs: 300 }, async () => {
          const admin = adminClient(cluster.configs);
          /** @param {string} customer */
          const careless = async (customer) => {
            const name = `${prefix}-${customer}`;
            await admin
              .createTopics([newTopicOf(name)])
              .all()
              .get();
            return lookUp(admin, name);
          };
          /** @param {string} customer */
          const careful = async (customer) => {
            const name = `${prefix}-${customer}`;
            try {
              await admin
                .createTopics([newTopicOf(name)])
                .all()
                .get();
            } catch (e) {
              if (!(e instanceof ExecutionError && e.cause instanceof TopicExistsError)) throw e;
            }
            return retrying(() => lookUp(admin, name));
          };
          /**
           * @template T
           * @param {string[]} customers
           * @param {(customer: string) => Promise<T>} signUp
           */
          const each = async (customers, signUp) => {
            if (how === 'all at once') return Promise.all(customers.map(signUp));
            /** @type {T[]} */
            const done = [];
            for (const customer of customers) done.push(await signUp(customer));
            return done;
          };

          const customers = ['ada', 'bo', 'cy', 'dee', 'eve'];
          const first = await each(customers, (customer) => outcomeOf(careless(customer)));
          assert.deepEqual(new Set(first), new Set([UnknownTopicOrPartitionError.name]));
          const second = await each(customers, (customer) => outcomeOf(careless(customer)));
          assert.deepEqual(new Set(second), new Set([TopicExistsError.name]));

          const kept = { retention: RETENTION, ends: [0n, 0n] };
          for (const found of await each([...customers, 'fay'], careful)) assert.deepEqual(found, kept);
        }),
      );
    },
    TIMEOUT,
  );
}

it(
  'the result of the create itself has the partitions and the settings, before any broker knows the topic',
  () => {
    const prefix = freshName('result');
    return withCluster({}, (cluster) =>
      withLateTopics({ prefix, delayMs: 500 }, async () => {
        const admin = adminClient(cluster.configs);
        const result = admin.createTopics([newTopicOf(prefix)]);
        assert.equal(await result.numPartitions(prefix).get(), 2);
        assert.equal((await result.config(prefix).get())?.get('retention.ms')?.value(), RETENTION);
        assert.equal(await outcomeOf(lookUp(admin, prefix)), UnknownTopicOrPartitionError.name, 'no broker knows it yet');
      }),
    );
  },
  TIMEOUT,
);

it(
  'three brokers, of which one hears of the topic a second late: after the first lookup that works others still fail, but each works when tried again; a name that is wrong still ends in the error',
  () => {
    const prefix = freshName('one-late');
    return withCluster({ brokers: 3 }, (cluster) =>
      withLateTopics({ prefix, delayMs: 1000, brokerId: 2 }, async () => {
        const admin = adminClient(cluster.configs);
        // An application that has been running for a while is connected to
        // every broker, and its lookups go to any of them.
        const nodes = (await admin.describeCluster().nodes().get()) ?? [];
        assert.equal(nodes.length, 3);
        await admin
          .describeLogDirs(nodes.map((node) => node.id))
          .allDescriptions()
          .get();

        await admin
          .createTopics([newTopicOf(prefix)])
          .all()
          .get();
        const describe = async () => admin.describeTopics([prefix]).allTopicNames()?.get();
        const end = Date.now() + 900;
        /** @type {string[]} */
        const once = [];
        const tryingOnce = (async () => {
          for (; Date.now() < end; await sleep(5)) once.push(await outcomeOf(describe()));
        })();
        const retried = [];
        for (; Date.now() < end; await sleep(5)) retried.push((await retrying(describe))?.get(prefix)?.partitions.length);
        await tryingOnce;
        const afterFirst = once.slice(once.indexOf('ok'));
        const failed = afterFirst.filter((outcome) => outcome === UnknownTopicOrPartitionError.name).length;
        console.log(
          `after the first lookup that worked, ${failed} of ${afterFirst.length} failed; tried again, all ${retried.length} worked`,
        );
        assert.ok(once.includes('ok') && failed > 0, once.join());
        assert.deepEqual(new Set(retried), new Set([2]));

        await assert.rejects(
          retrying(() => lookUp(admin, `${prefix}-misspelt`), 1000),
          (e) => e instanceof ExecutionError && e.cause instanceof UnknownTopicOrPartitionError,
        );
      }),
    );
  },
  TIMEOUT,
);
