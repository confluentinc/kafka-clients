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

// Failure: one topic in a list is bad, say with more copies than there are
// brokers. The call fails, but the other topics are made: a list is not all
// or nothing, and all() gives one error, which may not even name the topic.
// An application that takes it for "nothing was made" can't start again, not
// even with the list corrected: now the brokers refuse the topics that it
// made itself. One that ignores "already exists", as many do, starts the
// second time without the bad topic, because all() gives the error of the
// first topic that failed, by name, and that one says "already exists".
// (Java's all() gives any one of them, and mostly hides the bad topic too.)
// Its sends fail, and its consumer waits for records that nobody can send.
// The right way is to look at the result of each topic, which values() has:
// every start then names each refused topic and why, until it is corrected.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { NewTopic } = require('@confluentinc/kafka-javascript/admin');
const {
  InvalidConfigurationError,
  InvalidReplicationFactorError,
  InvalidTopicError,
  TimeoutError,
  TopicExistsError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  appConfigs,
  clientConfigs,
  failureOf,
  freshName,
  sleep,
  stringConsumer,
  stringProducer,
  useCaseTests,
  withCluster,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */

const it = useCaseTests('one bad topic');
const itWithServer = SKIP_CLUSTER ? test.skip : it;

const NAMES = ['orders', 'payments', 'refunds', 'invoices', 'audit'];

/**
 * The five topics of `service`, of which `bad` asks for three copies on a
 * cluster of one broker.
 *
 * @param {string} service
 * @param {string} [bad]
 */
function topicsOf(service, bad) {
  return NAMES.map((name) => new NewTopic({ name: `${service}-${name}`, numPartitions: 1, replicationFactor: name === bad ? 3 : 1 }));
}

/**
 * Which of its five topics `service` has. A new topic is not listed at once,
 * so it looks until there are `count`, for ten seconds at most.
 *
 * @param {Admin} admin
 * @param {string} service
 * @param {number} count
 */
async function madeFor(admin, service, count) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const names = await admin.listTopics().names().get();
    const made = NAMES.filter((name) => names?.has(`${service}-${name}`));
    if (made.length >= count || Date.now() > deadline) return made;
    await sleep(50);
  }
}

it(
  'a deploy with one bad topic of five fails, and four are made; with the list corrected it fails again, each time, for the topics that the first deploy made, although now all five are there',
  async () => {
    const admin = adminClient();
    const service = freshName('deploy');

    const first = await failureOf(admin.createTopics(topicsOf(service, 'refunds')).all());
    assert.ok(first instanceof InvalidReplicationFactorError, String(first));
    assert.equal(first.message.includes('refunds'), false, `the error does not say which topic: ${first.message}`);
    assert.deepEqual(await madeFor(admin, service, 4), ['orders', 'payments', 'invoices', 'audit']);

    for (const deploy of ['second', 'third']) {
      const error = await failureOf(admin.createTopics(topicsOf(service)).all());
      assert.ok(error instanceof TopicExistsError, `${deploy}: ${String(error)}`);
      assert.deepEqual(await madeFor(admin, service, 5), NAMES, deploy);
    }
  },
  TIMEOUT,
);

itWithServer(
  'a service that ignores "already exists" stops at its first start; at the second it goes on without the refused topic, unless that is the first of the five by name; its sends fail, and its consumer hears nothing',
  () =>
    // Brokers that don't make a missing topic by themselves.
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'false' } }, async (cluster) => {
      const admin = adminClient(cluster.configs);
      /**
       * Makes sure of the topics as many applications do.
       *
       * @param {NewTopic[]} topics
       */
      const start = async (topics) => {
        try {
          await admin.createTopics(topics).all().get();
        } catch (e) {
          assert.ok(e instanceof ExecutionError && e.cause instanceof Error, String(e));
          if (!(e.cause instanceof TopicExistsError)) return `stopped: ${e.cause.name}`;
        }
        return 'started';
      };

      const services = await Promise.all(
        NAMES.map(async (bad) => {
          const service = freshName(`ignores-${bad}`);
          const starts = [await start(topicsOf(service, bad)), await start(topicsOf(service, bad))];
          assert.deepEqual(
            await madeFor(admin, service, 4),
            NAMES.filter((name) => name !== bad),
          );
          return { bad, service, starts };
        }),
      );
      const refused = 'stopped: InvalidReplicationFactorError';
      assert.deepEqual(
        services.map(({ bad, starts }) => [bad, ...starts]),
        [
          ['orders', refused, 'started'],
          ['payments', refused, 'started'],
          ['refunds', refused, 'started'],
          ['invoices', refused, 'started'],
          ['audit', refused, refused],
        ],
      );

      const payments = `${services.find(({ bad }) => bad === 'payments')?.service}-payments`;
      const consumer = stringConsumer(appConfigs(freshName('ignores-group'), cluster.configs));
      await consumer.subscribe([payments]);
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': 1000 });
      const [error, records] = await Promise.all([
        producer.send(new ProducerRecord({ topic: payments, key: null, value: 'a payment' })).then(failureOf),
        consumer.poll(2000),
      ]);
      assert.ok(error instanceof TimeoutError && error.message.includes(payments), `the send: ${String(error)}`);
      assert.equal(records.count(), 0);
      console.log(`the send: ${error.message}\nthe consumer: no record and no error in 2 s`);
    }),
  TIMEOUT,
);

/**
 * Creates the `topics` that are not there yet, and says what became of each:
 * the names it made, those that were there, and why each other was refused.
 *
 * @param {Admin} admin
 * @param {NewTopic[]} topics
 * @param {'one call' | 'a call each'} [how]
 */
async function createTopics(admin, topics, how = 'one call') {
  /** @type {{ made: string[], there: string[], refused: Record<string, string> }} */
  const outcome = { made: [], there: [], refused: {} };
  const results = how === 'one call' ? [admin.createTopics(topics)] : topics.map((topic) => admin.createTopics([topic]));
  for (const [name, future] of results.flatMap((result) => [...result.values()])) {
    try {
      await future.get();
      outcome.made.push(name);
    } catch (e) {
      if (!(e instanceof ExecutionError && e.cause instanceof Error)) throw e;
      if (e.cause instanceof TopicExistsError) outcome.there.push(name);
      else outcome.refused[name] = e.cause.name;
    }
  }
  return outcome;
}

for (const how of /** @type {const} */ (['one call', 'a call each'])) {
  itWithServer(
    `with the result of each topic, by ${how}, every start names the three refused topics and why, also when the brokers are slow; with the list corrected the next start makes those three, and the one after finds all five`,
    async () => {
      const service = freshName('each');
      const name = (/** @type {string} */ topic) => `${service}-${topic}`;
      const admin = adminClient({ ...clientConfigs(), 'client.id': service });
      const wrong = [
        new NewTopic({ name: name('orders'), numPartitions: 1, replicationFactor: 1 }),
        new NewTopic({ name: name('payments'), numPartitions: 1, replicationFactor: 3 }),
        new NewTopic({ name: name('refunds and returns'), numPartitions: 1, replicationFactor: 1 }),
        new NewTopic({ name: name('invoices'), numPartitions: 1, replicationFactor: 1 }).configs({ 'retention.ms': '7 days' }),
        new NewTopic({ name: name('audit'), numPartitions: 1, replicationFactor: 1 }),
      ];
      const refused = {
        [name('payments')]: InvalidReplicationFactorError.name,
        [name('refunds and returns')]: InvalidTopicError.name,
        [name('invoices')]: InvalidConfigurationError.name,
      };
      const sorted = (/** @type {Awaited<ReturnType<typeof createTopics>>} */ { made, there, ...rest }) => ({
        made: made.sort(),
        there: there.sort(),
        ...rest,
      });

      const first = await withSlowRequests({ handler: 'forwardToController', clientId: service, count: 5, delayMs: 300 }, () =>
        createTopics(admin, wrong, how),
      );
      assert.deepEqual(sorted(first), { made: [name('audit'), name('orders')], there: [], refused });
      for (let start = 2; start <= 3; start++) {
        assert.deepEqual(sorted(await createTopics(admin, wrong, how)), { made: [], there: [name('audit'), name('orders')], refused });
      }

      const all = NAMES.map(name).sort();
      const corrected = await createTopics(admin, topicsOf(service), how);
      assert.deepEqual(sorted(corrected), {
        made: [name('invoices'), name('payments'), name('refunds')],
        there: [name('audit'), name('orders')],
        refused: {},
      });
      assert.deepEqual(sorted(await createTopics(admin, topicsOf(service), how)), { made: [], there: all, refused: {} });
      assert.deepEqual(await madeFor(admin, service, 5), NAMES);
    },
    TIMEOUT,
  );
}
