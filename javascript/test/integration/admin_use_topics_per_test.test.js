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

// Use case: the integration tests of an application, many of them at once,
// share one broker. Each test gets a topic of its own, named after its
// title, and a group of the same name, so that no test sees another's
// records, and a helper deletes both however the test ends. That works with
// one admin client for all tests, with a client for each, and test by test:
// nothing is left on the broker, not even by the tests that fail, and a
// failed test reports its own error. Titles are long and hold characters
// that a topic's name cannot have, so the helper cleans them. A run that is
// killed deletes nothing. The names therefore also carry the time their run
// started, and each run first deletes what is older than an hour, which
// leaves alone the runs in progress. Two runs may do that at once. Some
// tests take 5 seconds longer: a new group can get its partitions with its
// second heartbeat only, in Java's client too.

const assert = require('node:assert/strict');

const { NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { GroupIdNotFoundError, UnknownTopicOrPartitionError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  adminClient,
  appConfigs,
  clientConfigs,
  freshName,
  pollUntil,
  sleep,
  startProcess,
  stringConsumer,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {{ app: string, startedMs: number }} Run a run of the application's tests */

const it = useCaseTests('topics per test');

const HOUR = 3_600_000;

let next = 0;
/**
 * A name for the topic of the test `title`: a topic's name has at most 249
 * letters, digits, dots, underscores and hyphens.
 *
 * @param {Run} run
 * @param {string} title
 */
function nameFor({ app, startedMs }, title) {
  return `${app}.${startedMs}.${title.replace(/[^a-zA-Z0-9]+/g, '-').slice(0, 100)}.${next++}`;
}

/**
 * The topics and groups of the application's runs that started before `time`.
 *
 * @param {Admin} admin
 * @param {string} app
 * @param {number} time
 */
async function startedBefore(admin, app, time) {
  const topics = (await admin.listTopics().names().get()) ?? new Set();
  const groups = ((await admin.listGroups().all().get()) ?? []).map((group) => group.groupId() ?? '');
  /** @param {string} name */
  const isOld = (name) => name.startsWith(`${app}.`) && Number(name.slice(app.length + 1).split('.')[0]) < time;
  return { topics: [...topics].filter(isOld), groups: groups.filter(isOld) };
}

/**
 * Deletes topics and groups; one that is gone already is no problem.
 *
 * @param {Admin} admin
 * @param {{ topics: string[], groups: string[] }} names
 */
async function deleteAll(admin, { topics, groups }) {
  const deletions = [
    ...(admin.deleteTopics(topics).topicNameValues()?.values() ?? []),
    ...admin.deleteConsumerGroups(groups).deletedGroups().values(),
  ];
  for (const deletion of deletions) {
    await deletion.get().catch((/** @type {Error} */ e) => {
      if (!(e.cause instanceof UnknownTopicOrPartitionError || e.cause instanceof GroupIdNotFoundError)) throw e;
    });
  }
}

/**
 * Runs the test `title` with a topic of its own, and deletes the topic, and
 * the group of the same name, however the test ends.
 *
 * @param {Admin} admin
 * @param {Run} run
 * @param {string} title
 * @param {(topic: string) => Promise<void>} body
 */
async function withOwnTopic(admin, run, title, body) {
  const topic = nameFor(run, title);
  await admin
    .createTopics([new NewTopic({ name: topic, numPartitions: 2, replicationFactor: 1 })])
    .all()
    .get();
  try {
    await body(topic);
  } finally {
    await deleteAll(admin, { topics: [topic], groups: [topic] });
  }
}

/**
 * What each of the application's tests does: five records go through the
 * topic, and the group of the same name reads those five and no others.
 *
 * @param {string} topic
 */
async function roundTrip(topic) {
  const producer = stringProducer(clientConfigs());
  const consumer = stringConsumer(appConfigs(topic));
  try {
    const sent = Array.from({ length: 5 }, (_, i) => `${topic}/${i}`);
    const futures = [];
    for (const value of sent) futures.push(await producer.send(new ProducerRecord({ topic, value })));
    for (const future of futures) await future.get();
    await consumer.subscribe([topic]);
    /** @type {(string | null)[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length >= sent.length,
      (record) => void read.push(record.value),
      `the records of ${topic}`,
    );
    assert.deepEqual(read.sort(), sent);
    await consumer.commitSync();
  } finally {
    await consumer.close();
    await producer.close();
  }
}

/**
 * Waits until the application has no topic and no group that started before
 * `time`: a broker shows a deletion a moment after the controller made it.
 *
 * @param {Admin} admin
 * @param {string} app
 * @param {number} time
 */
async function untilNothingLeft(admin, app, time) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const left = await startedBefore(admin, app, time);
    if (left.topics.length === 0 && left.groups.length === 0) return;
    assert.ok(Date.now() < deadline, `left after 10 s: ${JSON.stringify(left)}`);
    await sleep(50);
  }
}

it(
  '20 tests at once over one admin client, 20 with a client each and 5 one by one: each reads its own records alone, a failed test reports its own error, and no topic or group is left',
  async () => {
    const run = { app: freshName('suite'), startedMs: Date.now() };
    const shared = adminClient();
    /**
     * Test `i`: every fourth deletes its topic itself, and every fourth fails.
     *
     * @param {Admin} admin
     * @param {number} i
     */
    const appTest = (admin, i) =>
      withOwnTopic(admin, run, `${i}: an order paid twice — "refund" it once ✓ ${'in a very long title '.repeat(i)}`, async (topic) => {
        await roundTrip(topic);
        if (i % 4 === 2) await admin.deleteTopics([topic]).all().get();
        if (i % 4 === 3) assert.fail(`test ${i} found a bug`);
      });
    /** @type {[string, number, (tests: number[]) => Promise<PromiseSettledResult<void>[]>][]} */
    const ways = [
      ['at once, one admin client', 20, (tests) => Promise.allSettled(tests.map((i) => appTest(shared, i)))],
      [
        'at once, a client each',
        20,
        (tests) =>
          Promise.allSettled(
            tests.map(async (i) => {
              const own = adminClient();
              try {
                await appTest(own, i);
              } finally {
                await own.close();
              }
            }),
          ),
      ],
      [
        'one by one',
        5,
        async (tests) => {
          const results = [];
          for (const i of tests) results.push(...(await Promise.allSettled([appTest(shared, i)])));
          return results;
        },
      ],
    ];
    for (const [way, count, runAll] of ways) {
      const started = Date.now();
      const results = await runAll(Array.from({ length: count }, (_, i) => i));
      console.log(`${way}: ${count} tests in ${Date.now() - started} ms`);
      results.forEach((result, i) => {
        const error = result.status === 'rejected' ? String(result.reason?.message) : null;
        assert.equal(error, i % 4 === 3 ? `test ${i} found a bug` : null, way);
      });
      await untilNothingLeft(shared, run.app, Infinity);
    }
  },
  TIMEOUT,
);

it(
  'a run that was killed leaves its topics and a group behind; the next two runs, started at once, delete them, and leave the topic and group of a run in progress alone',
  async () => {
    const app = freshName('suite');
    const killed = { app, startedMs: Date.now() - 2 * HOUR };
    const topics = Array.from({ length: 6 }, (_, i) => nameFor(killed, `test ${i}`));
    const made = topics.map((name) => ({ name, numPartitions: 1, replicationFactor: 1 }));
    const tests = startProcess('_use_case_admin_app.js', [JSON.stringify(clientConfigs()), JSON.stringify(made), 'leave-open']);
    await tests.waitFor((event) => event.event === 'created', 'its topics');
    await roundTrip(String(topics[0]));
    tests.child.kill('SIGKILL');
    await tests.exited;

    const admin = adminClient();
    const running = { app, startedMs: Date.now() };
    await withOwnTopic(admin, running, 'a test in progress', async (topic) => {
      await roundTrip(topic);
      const anHourAgo = Date.now() - HOUR;
      const found = await Promise.all(
        [adminClient(), adminClient()].map(async (own) => {
          const left = await startedBefore(own, app, anHourAgo);
          await deleteAll(own, left);
          return { topics: left.topics.sort(), groups: left.groups };
        }),
      );
      console.log(
        `the two runs found ${found.map((each) => `${each.topics.length} topics and ${each.groups.length} group(s)`).join(', ')}`,
      );
      assert.deepEqual(found[0], { topics: [...topics].sort(), groups: [topics[0]] });
      await untilNothingLeft(admin, app, anHourAgo);
      assert.deepEqual(await startedBefore(admin, app, Infinity), { topics: [topic], groups: [topic] }, 'what the run in progress uses');
      await roundTrip(topic);
    });
    await untilNothingLeft(admin, app, Infinity);
  },
  TIMEOUT,
);
