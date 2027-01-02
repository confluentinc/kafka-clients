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

// Failure: the application takes a create that timed out for one that
// failed. The time limit only ends the client's wait: a slow broker still
// makes the topic, a moment later. So one that tries again and reports the
// next error, "already exists", reports a failure for a topic that is there;
// one that tries again under a new name gets two topics; and one that looks
// at the list first finds nothing, because the topic is still on its way. A
// late delete is worse: when the topic has been made again in the meantime,
// it takes the new one away. The right way is to make the same call again
// until it works or the brokers say that it is done already ("already
// exists", "already has 6 partitions", "unknown topic" for a delete), and to
// delete by the topic's id, which a new topic of that name does not have.

const assert = require('node:assert/strict');
const { isDeepStrictEqual } = require('node:util');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const {
  CreatePartitionsOptions,
  CreateTopicsOptions,
  DeleteTopicsOptions,
  NewPartitions,
  NewTopic,
} = require('@confluentinc/kafka-javascript/admin');
const { TopicCollection } = require('@confluentinc/kafka-javascript/common');
const {
  InvalidPartitionsError,
  TimeoutError,
  TopicExistsError,
  UnknownTopicOrPartitionError,
} = require('@confluentinc/kafka-javascript/common/errors');
const {
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  clientConfigs,
  failureOf,
  freshName,
  newTopic,
  sleep,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/admin').Admin} Admin */
/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<any>} AnyFuture */

useCaseTests('timed out but done');
const it = SKIP_CLUSTER ? test.skip : test;

/** How long the application waits for a change, and how long a slow broker holds it. */
const LIMIT_MS = 1000;
const SLOW_MS = 2500;

/**
 * Runs `body` with an admin client of whose changes the brokers hold the
 * next `count` for SLOW_MS before they make them.
 *
 * @template T
 * @param {number} count
 * @param {(admin: Admin) => Promise<T>} body
 * @returns {Promise<T>}
 */
function withSlowChanges(count, body) {
  const clientId = freshName('slow');
  const admin = adminClient({ ...clientConfigs(), 'client.id': clientId });
  return withSlowRequests({ handler: 'forwardToController', clientId, count, delayMs: SLOW_MS }, () => body(admin));
}

/**
 * @param {Admin} admin
 * @param {string} name
 */
function create(admin, name) {
  const options = new CreateTopicsOptions({ timeoutMs: LIMIT_MS });
  return admin.createTopics({ newTopics: [new NewTopic({ name, numPartitions: 2, replicationFactor: 1 })], options }).all();
}

/**
 * How many partitions each of `names` has, 0 when it is not there.
 *
 * @param {string[]} names
 */
async function partitionsOf(...names) {
  const listed = await adminClient().listTopics().names().get();
  const there = names.filter((name) => listed?.has(name));
  const topics = await adminClient().describeTopics(there).allTopicNames()?.get();
  return names.map((name) => topics?.get(name)?.partitions.length ?? 0);
}

/**
 * Checks that each of `names` has its number of partitions in `expected`, 0
 * when it is gone, looking again for ten seconds: a change shows a moment
 * after it was made.
 *
 * @param {string[]} names
 * @param {number[]} expected
 */
async function haveAtLast(names, expected) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const found = await partitionsOf(...names);
    if (isDeepStrictEqual(found, expected)) return;
    assert.ok(Date.now() < deadline, `${names.join()}: ${found.join()} partitions, not ${expected.join()}`);
    await sleep(50);
  }
}

/**
 * Makes `change` again until it works, or the brokers say with the error
 * `done` that there is nothing left to do, waiting `pauseMs` between tries.
 *
 * @param {() => AnyFuture} change
 * @param {new (...args: any[]) => Error} done
 * @param {number} pauseMs
 */
async function untilDone(change, done, pauseMs) {
  const deadline = Date.now() + 30_000;
  for (let tries = 1; ; tries++) {
    try {
      await change().get();
      return { tries, how: 'made now' };
    } catch (e) {
      const cause = e instanceof ExecutionError ? e.cause : e;
      if (cause instanceof done) return { tries, how: 'done already' };
      if (!(cause instanceof TimeoutError) || Date.now() > deadline) throw e;
    }
    await sleep(pauseMs);
  }
}

it(
  'a create that times out makes the topic all the same: the next try says that it exists, a try under another name makes a second topic, and the list does not have the first one yet',
  async () => {
    const [again, renamed, looked] = [freshName('again'), freshName('renamed'), freshName('looked')];
    await Promise.all(
      [again, renamed, looked].map((name) =>
        withSlowChanges(1, async (admin) => {
          const started = performance.now();
          const error = await failureOf(create(admin, name));
          const ms = Math.round(performance.now() - started);
          assert.ok(error instanceof TimeoutError && ms < SLOW_MS, `${name}: ${String(error)} after ${ms} ms`);
          assert.deepEqual(await partitionsOf(name), [0], 'the list does not have it: not made, it seems');
          if (name === renamed) await create(admin, `${renamed}-2`).get();
          await sleep(SLOW_MS);
          if (name === again) assert.ok((await failureOf(create(admin, again))) instanceof TopicExistsError);
        }),
      ),
    );
    // Every one was made.
    await haveAtLast([again, looked, renamed, `${renamed}-2`], [2, 2, 2, 2]);
  },
  TIMEOUT,
);

for (const pauseMs of [0, 2000]) {
  it(
    `the same call again until it is done, ${pauseMs === 0 ? 'at once' : 'after two seconds'}: a create, six partitions and a delete that all time out first are each done once`,
    async () => {
      const tenant = freshName('tenant');
      const created = await withSlowChanges(1, (admin) => untilDone(() => create(admin, tenant), TopicExistsError, pauseMs));
      await haveAtLast([tenant], [2]);

      const grow = new Map([[tenant, NewPartitions.increaseTo(6)]]);
      const grown = await withSlowChanges(1, (admin) => {
        const options = new CreatePartitionsOptions({ timeoutMs: LIMIT_MS });
        return untilDone(() => admin.createPartitions({ newPartitions: grow, options }).all(), InvalidPartitionsError, pauseMs);
      });
      // The brokers also refuse fewer partitions with this error, so look.
      await haveAtLast([tenant], [6]);

      const deleted = await withSlowChanges(1, (admin) => {
        const options = new DeleteTopicsOptions({ timeoutMs: LIMIT_MS });
        return untilDone(() => admin.deleteTopics({ topics: [tenant], options }).all(), UnknownTopicOrPartitionError, pauseMs);
      });
      await haveAtLast([tenant], [0]);

      const expected = { tries: 2, how: pauseMs === 0 ? 'made now' : 'done already' };
      assert.deepEqual({ created, grown, deleted }, { created: expected, grown: expected, deleted: expected });
      // The first tries, still held by the broker, change nothing any more.
      await sleep(SLOW_MS);
      assert.deepEqual(await partitionsOf(tenant), [0]);
    },
    TIMEOUT,
  );
}

it(
  'five creates at once on one client all time out, though not all of them were sent: the same calls again finish all five',
  () =>
    withSlowChanges(1, async (admin) => {
      const names = Array.from({ length: 5 }, (_, i) => freshName(`tenant-${i}`));
      const errors = await Promise.all(names.map((name) => failureOf(create(admin, name))));
      for (const error of errors) assert.ok(error instanceof TimeoutError, String(error));
      await sleep(SLOW_MS);
      const made = (await partitionsOf(...names)).filter((partitions) => partitions > 0).length;
      console.log(`five creates timed out, of which ${made} made a topic`);
      assert.ok(made >= 1 && made < 5, `${made} of 5: the errors don't say which`);
      const again = await Promise.all(names.map((name) => untilDone(() => create(admin, name), TopicExistsError, 0)));
      assert.equal(again.filter(({ how }) => how === 'done already').length, made);
      await haveAtLast(names, [2, 2, 2, 2, 2]);
    }),
  TIMEOUT,
);

it(
  'a delete by name that timed out arrives when the topic has been made again, and takes the new one away; a delete by id does not',
  async () => {
    const left = await Promise.all(
      ['name', 'id'].map(async (by) => {
        const topic = await newTopic(`deleted-by-${by}`, 2);
        const id = (await adminClient().describeTopics([topic]).allTopicNames()?.get())?.get(topic)?.topicId;
        assert.ok(id);
        const topics = by === 'name' ? [topic] : TopicCollection.ofTopicIds([id]);
        return withSlowChanges(1, async (admin) => {
          const remove = () => admin.deleteTopics({ topics, options: new DeleteTopicsOptions({ timeoutMs: LIMIT_MS }) }).all();
          const error = await failureOf(remove());
          assert.ok(error instanceof TimeoutError, String(error));
          // The second try deletes the topic, and the application makes it anew.
          await remove().get();
          await create(admin, topic).get();
          await haveAtLast([topic], [2]);
          await sleep(SLOW_MS);
          return [by, ...(await partitionsOf(topic))];
        });
      }),
    );
    assert.deepEqual(left, [
      ['name', 0],
      ['id', 2],
    ]);
  },
  TIMEOUT,
);
