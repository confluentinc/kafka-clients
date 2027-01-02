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

// Failure: a health check asks Kafka with no time limit. While Kafka is down,
// each call waits for the client's default limit, one minute, so whoever asks
// gets no answer and gives up, and the calls pile up in the application. The
// usual way to limit a wait in JavaScript, Promise.race() with a timer, gives
// the answer in time but ends nothing: the calls wait on behind it, and when
// Kafka is back they all go out, for nobody. The application can't stop
// either, because close() waits for them. The right way is the limit of the
// call itself, timeoutMs, or one for every call of the client in its configs:
// default.api.timeout.ms together with request.timeout.ms, because a limit
// below request.timeout.ms (30 s by default) is refused. Java does the same.

const assert = require('node:assert/strict');

const { DescribeClusterOptions } = require('@confluentinc/kafka-javascript/admin');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { SKIP_CLUSTER, TIMEOUT, adminClient, failureOf, sleep, useCaseTests, withCluster } = require('./_use_cases');

const it = useCaseTests('no time limit');
const itWithCluster = SKIP_CLUSTER ? test.skip : test;

const LIMIT_MS = 1000;
/** How often the platform asks, how many times, and when it gives up. */
const EVERY_MS = 100;
const TIMES = 50;
const PLATFORM_LIMIT_MS = 2000;

/**
 * The application's health check, over an admin client of its own: 'up', or
 * 'down' once it knows. `how` says what limits its wait.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').AdminClientConfigs} configs
 * @param {'nothing' | 'Promise.race' | 'timeoutMs'} how
 */
function healthCheck(configs, how) {
  const admin = adminClient(configs);
  /** @type {import('@confluentinc/kafka-javascript/common').KafkaFuture<any>[]} */
  const calls = [];
  const ask = async () => {
    const call = admin.describeCluster(new DescribeClusterOptions(how === 'timeoutMs' ? { timeoutMs: LIMIT_MS } : {})).nodes();
    calls.push(call);
    await call.get();
    return 'up';
  };
  return {
    how,
    admin,
    calls,
    /** How many of its calls still wait in the client. */
    waiting: () => calls.filter((call) => !call.isDone()).length,
    async check() {
      const answer = ask().catch(() => 'down');
      return how === 'Promise.race' ? Promise.race([answer, sleep(LIMIT_MS).then(() => 'down')]) : answer;
    },
  };
}

itWithCluster(
  'an outage with 50 checks: without a limit nobody gets an answer and all 50 calls still wait, with Promise.race() the answers come and all 50 still wait, with timeoutMs the answers come and none waits; the application can stop only with the last, and the calls behind Promise.race() all go out when Kafka is back',
  () =>
    withCluster({}, async (cluster) => {
      const [unlimited, raced, limited] = [
        healthCheck(cluster.configs, 'nothing'),
        healthCheck(cluster.configs, 'Promise.race'),
        healthCheck(cluster.configs, 'timeoutMs'),
      ];
      for (const { check } of [unlimited, raced, limited]) assert.equal(await check(), 'up');

      await cluster.stopBroker(0);
      const outage = await Promise.all(
        [unlimited, raced, limited].map(async ({ how, check, waiting }) => {
          let most = 0;
          const answers = await Promise.all(
            Array.from({ length: TIMES }, async (_, i) => {
              await sleep(EVERY_MS * i);
              const answer = await Promise.race([check(), sleep(PLATFORM_LIMIT_MS).then(() => 'none')]);
              most = Math.max(most, waiting());
              return answer;
            }),
          );
          console.log(`limited by ${how}: at most ${most} calls waiting at once, ${waiting()} at the end`);
          return { how, answers: [...new Set(answers)], most, waiting: waiting() };
        }),
      );
      assert.deepEqual(
        outage.map(({ most, ...rest }) => rest),
        [
          { how: 'nothing', answers: ['none'], waiting: TIMES },
          { how: 'Promise.race', answers: ['down'], waiting: TIMES },
          { how: 'timeoutMs', answers: ['down'], waiting: 0 },
        ],
      );
      const most = outage[2]?.most ?? TIMES;
      assert.ok(most < TIMES / 2, `with timeoutMs the calls of one second wait, not ${most}`);

      // The application is told to stop while Kafka is still down.
      const patience = 2000;
      const stop = (/** @type {Promise<unknown>} */ closing) =>
        Promise.race([closing.then(() => 'stopped'), sleep(patience).then(() => 'still waiting')]);
      const closing = unlimited.admin.close();
      assert.deepEqual(await Promise.all([stop(closing), stop(limited.admin.close())]), ['still waiting', 'stopped']);
      // A second close() with a limit ends the first one's wait.
      assert.equal(await stop(unlimited.admin.close({ timeout: 0 })), 'stopped');
      await closing;

      await cluster.startBroker(0);
      const late = await Promise.all(raced.calls.map((call) => call.get()));
      assert.equal(late.length, 1 + TIMES, 'every call went out and was answered, long after its caller had gone');
    }),
  TIMEOUT,
);

it(
  "a limit for every call in the client's configs: default.api.timeout.ms alone is refused, with request.timeout.ms each call has it",
  async () => {
    const down = /** @type {const} */ ({ 'bootstrap.servers': '127.0.0.1:1' });
    assert.throws(
      () => adminClient({ ...down, 'default.api.timeout.ms': LIMIT_MS }),
      (e) => {
        assert.ok(e instanceof KafkaError && e.cause instanceof ConfigError, String(e));
        assert.match(e.cause.message, /default\.api\.timeout\.ms must be no smaller than the value of request\.timeout\.ms/);
        return true;
      },
    );
    const admin = adminClient({ ...down, 'default.api.timeout.ms': LIMIT_MS, 'request.timeout.ms': LIMIT_MS });
    const started = performance.now();
    const errors = await Promise.all([
      failureOf(admin.describeCluster().nodes()),
      failureOf(admin.listTopics().names()),
      // listGroups() wraps the reason once more, as Java's does.
      failureOf(admin.listGroups().all()).then((e) => e.cause),
    ]);
    const ms = Math.round(performance.now() - started);
    for (const error of errors) assert.ok(error instanceof TimeoutError, String(error));
    assert.ok(ms >= LIMIT_MS - 50 && ms < LIMIT_MS + 1000, `the three calls gave up after ${ms} ms`);
  },
  TIMEOUT,
);
