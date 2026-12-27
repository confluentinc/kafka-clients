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

// Use case: a producing application is stopped by its platform (a deploy, a
// scale-down): SIGTERM, then a kill if it has not exited in time. The
// application (test/integration/_use_case_producer_app.js) stops writing and
// closes its producer, which sends every record it still holds, and Node
// exits by itself, code 0. Every record send() accepted lands, once, in
// order. If Kafka is down at that moment, the application still exits in
// time, given two settings: a close timeout, and a max.block.ms shorter than
// the platform's grace period. Once no broker is reachable, the producer no
// longer has the topic's metadata, and each send() waits up to max.block.ms
// (60 s by default) for it before its record fails, as Java's does; the
// application can only stop between sends. The records Kafka did not
// confirm fail, each in its callback, so the application can tell how many
// it lost, and Kafka holds the records in order with no gap.

const assert = require('node:assert/strict');

const { waitForPartitions } = require('./_fetch_records');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  newTopic,
  readPartition,
  sleep,
  startProcess,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

const it = useCaseTests('clean shutdown');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the clean shutdown use-case test that stops the broker: ${SKIP_CLUSTER}`);
const withOwnCluster = SKIP_CLUSTER ? test.skip : test;

/**
 * The counts the app reported when it closed.
 *
 * @param {ReturnType<typeof startProcess>} app
 */
function closedCounts(app) {
  const closed = app.events.find(({ event }) => event === 'closed');
  assert.ok(closed, `the app did not report closing; events ${JSON.stringify(app.events)}; stderr: ${app.stderr()}`);
  return /** @type {{ accepted: number, delivered: number, failed: number }} */ (/** @type {unknown} */ (closed));
}

/** @param {number} count */
function events(count) {
  return Array.from({ length: count }, (_, i) => `event-${i}`);
}

it(
  'SIGTERM while writing: the app closes its producer and exits by itself, code 0; every record it accepted lands once, in order',
  async () => {
    const topic = await newTopic('events');
    const app = startProcess('_use_case_producer_app.js', [JSON.stringify({ ...clientConfigs(), 'linger.ms': 100 }), topic]);
    await app.waitFor(({ event }) => event === 'producing', 'its first delivery');
    await sleep(1000);
    const stopped = Date.now();
    app.child.kill('SIGTERM');
    assert.equal(await app.exited, 0, `stderr: ${app.stderr()}`);
    const ms = Date.now() - stopped;
    assert.ok(ms < 10000, `the app took ${ms} ms to exit`);

    const { accepted, delivered, failed } = closedCounts(app);
    assert.ok(accepted > 100, `accepted ${accepted}`);
    assert.deepEqual({ delivered, failed }, { delivered: accepted, failed: 0 });
    assert.deepEqual(
      (await readPartition(topic)).map(({ value }) => value),
      events(accepted),
    );
  },
  TIMEOUT,
);

withOwnCluster(
  'SIGTERM while Kafka is down: with max.block.ms 3 s and a close timeout of 5 s the app exits in time, each record Kafka did not confirm fails in its callback, and Kafka holds the records in order with no gap',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('events', 1, { bootstrap: cluster.bootstrap });
      const app = startProcess('_use_case_producer_app.js', [JSON.stringify({ ...cluster.configs, 'max.block.ms': 3000 }), topic, '5000']);
      await app.waitFor(({ event }) => event === 'producing', 'its first delivery');
      await cluster.stopBroker(0);
      await sleep(1000);
      const stopped = Date.now();
      app.child.kill('SIGTERM');
      assert.equal(await app.exited, 0, `stderr: ${app.stderr()}`);
      const ms = Date.now() - stopped;
      // At most the send() it is in, then the close.
      assert.ok(ms >= 4000 && ms < 3000 + 5000 + 5000, `the app took ${ms} ms to exit`);

      const { accepted, delivered, failed } = closedCounts(app);
      assert.ok(failed > 0, `no record failed: accepted ${accepted}, delivered ${delivered}`);
      assert.equal(delivered + failed, accepted, 'each record has an outcome');

      await cluster.startBroker(0);
      // A restarted broker answers fetches for the partition only once it
      // leads it again.
      await waitForPartitions(cluster.bootstrap, topic, 1);
      // A record whose request reached the broker as it stopped may be in
      // Kafka though its callback failed: Kafka holds at least the delivered
      // records, at most the accepted ones, as a run from the first.
      const stored = (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value);
      assert.ok(stored.length >= delivered && stored.length <= accepted, `${stored.length} stored, ${delivered} delivered`);
      assert.deepEqual(stored, events(stored.length));
    }),
  TIMEOUT,
);
