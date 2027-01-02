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

// Use case: an HTTP health check that says whether Kafka answers, for a load
// balancer or for Kubernetes. The application keeps one admin client open
// and gives each check a short time limit. The check is green while Kafka
// answers, red within the limit when the broker is stopped or does not
// answer, and green again when Kafka is back, with the same client and
// without a restart, outage after outage. Checks overlap, because several
// callers ask at once. When a check on a broker that stalls reaches its
// limit, the client closes that connection, as Java's does; the
// application's other calls on it are sent again and succeed.

const assert = require('node:assert/strict');
const http = require('node:http');

const { DescribeClusterOptions } = require('@confluentinc/kafka-javascript/admin');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  clientConfigs,
  freshName,
  newTopic,
  sleep,
  useCaseTests,
  withCluster,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {{ status: number, brokers: number | null, reason: string | null, ms: number }} Health */

useCaseTests('health check');
const it = SKIP_CLUSTER ? test.skip : test;

const LIMIT_MS = 1000;
/** A check's limit and room for a busy machine. */
const RED_WITHIN_MS = LIMIT_MS + 700;

/**
 * The application's health endpoint over `admin`: 200 with the number of
 * brokers, or 503 with the reason.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 */
async function startHealthEndpoint(admin) {
  const server = http.createServer((_, response) => {
    /** @param {number} status @param {object} body */
    const answer = (status, body) => void response.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    admin
      .describeCluster(new DescribeClusterOptions({ timeoutMs: LIMIT_MS }))
      .nodes()
      .get()
      .then(
        (nodes) => answer(200, { brokers: nodes?.length }),
        (/** @type {Error} */ e) => answer(503, { reason: e.cause instanceof TimeoutError ? 'Kafka does not answer' : String(e.cause) }),
      );
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());
  return {
    /** @returns {Promise<Health>} */
    async check() {
      const started = performance.now();
      const response = await fetch(`http://127.0.0.1:${port}/health`);
      const { brokers = null, reason = null } = /** @type {{ brokers?: number, reason?: string }} */ (await response.json());
      return { status: response.status, brokers, reason, ms: Math.round(performance.now() - started) };
    },
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

it(
  'the check is green, red within its limit while the broker is stopped, and green again when it is back, twice over, with one client and with checks that overlap',
  () =>
    withCluster({}, async (cluster) => {
      const admin = adminClient(cluster.configs);
      const endpoint = await startHealthEndpoint(admin);
      try {
        for (let outage = 1; outage <= 2; outage++) {
          const green = await Promise.all([endpoint.check(), endpoint.check(), endpoint.check()]);
          for (const { status, brokers } of green) assert.deepEqual({ status, brokers }, { status: 200, brokers: 1 });

          await cluster.stopBroker(0);
          // A new check every 200 ms: about five are waiting at any time.
          const red = await Promise.all(
            Array.from({ length: 20 }, async (_, i) => {
              await sleep(200 * i);
              return endpoint.check();
            }),
          );
          for (const { status, reason } of red) assert.deepEqual({ status, reason }, { status: 503, reason: 'Kafka does not answer' });
          const slowest = Math.max(...red.map(({ ms }) => ms));
          assert.ok(slowest < RED_WITHIN_MS, `the slowest red check took ${slowest} ms`);

          await cluster.startBroker(0);
          const back = performance.now();
          const deadline = Date.now() + DEADLINE_MS;
          while ((await endpoint.check()).status !== 200) assert.ok(Date.now() < deadline, 'still red though the broker is back');
          const greenAfter = Math.round(performance.now() - back);
          console.log(
            `outage ${outage}: the slowest red check took ${slowest} ms, and the check was green ${greenAfter} ms after the broker was back`,
          );
          assert.ok(greenAfter < 5000, `green only ${greenAfter} ms after the broker was back`);
        }
      } finally {
        await endpoint.close();
        await admin.close();
      }
    }),
  TIMEOUT,
);

it(
  "a broker that stalls: the check is red at its limit, and the next one green at once, though the broker still holds the first; the application's other calls on the same client are sent again and succeed",
  async () => {
    const topic = await newTopic('orders');
    const clientId = freshName('health');
    const admin = adminClient({ ...clientConfigs(), 'client.id': clientId });
    const endpoint = await startHealthEndpoint(admin);
    try {
      assert.equal((await endpoint.check()).status, 200);
      await withSlowRequests({ handler: 'handleDescribeCluster', clientId, count: 1, delayMs: 5000 }, async () => {
        const stalled = endpoint.check();
        await sleep(200);
        // Behind the stalled check, on the same connection.
        const started = performance.now();
        const others = Promise.all([
          admin.listTopics().names().get(),
          admin.describeTopics([topic]).allTopicNames()?.get(),
          admin.listGroups().all().get(),
        ]);
        const red = await stalled;
        assert.equal(red.status, 503);
        assert.ok(red.ms >= LIMIT_MS - 50 && red.ms < RED_WITHIN_MS, `red after ${red.ms} ms`);
        const green = await endpoint.check();
        assert.equal(green.status, 200);
        assert.ok(green.ms < 1000, `green after ${green.ms} ms`);
        const [names, topics] = await others;
        const waited = Math.round(performance.now() - started);
        console.log(`red after ${red.ms} ms, the next check green after ${green.ms} ms; the other calls took ${waited} ms`);
        assert.ok(names?.has(topic));
        assert.equal(topics?.get(topic)?.partitions.length, 1);
        assert.ok(waited < 4000, `the other calls took ${waited} ms: they waited for the stalled check`);
      });
    } finally {
      await endpoint.close();
      await admin.close();
    }
  },
  TIMEOUT,
);
