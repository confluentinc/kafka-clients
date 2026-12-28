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

// Use case: a serverless function writes to Kafka. It makes its producer
// once, outside its handler, so that warm requests reuse the producer and its
// connections, and between requests its platform freezes the process, as
// AWS Lambda freezes an idle function, for seconds or minutes. While it is
// frozen, the brokers close the connection it left idle
// (connections.max.idle.ms, 2 s here, 10 minutes by default), and the
// function cannot notice. Woken for a request, its record lands within a
// moment, once: the producer finds the connection closed and opens another.
// A record on its way when the function was frozen lands once too, even when
// the freeze outlasts request.timeout.ms. One catch: a record still waiting
// in the producer (linger.ms) when the function froze, for longer than
// delivery.timeout.ms, fails with TimeoutError on waking, "The request has
// not been sent, or no server response has been received yet.", and lands
// all the same: the producer expires the batch and sends it in the same
// step. Java's producer does the same (its Sender, and a probe of 4.4). So a
// TimeoutError means "unknown", not "lost", and a function that sends such a
// record again may write it twice; a delivery.timeout.ms longer than the
// freezes avoids it. The function runs as a process of its own
// (test/integration/_use_case_frozen_app.js), which the test freezes with
// SIGSTOP and wakes with SIGCONT.

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');

const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  newTopic,
  readPartition,
  sleep,
  startProcess,
  useCaseTests,
  withCluster,
  withSlowRequests,
} = require('./_use_cases');

useCaseTests('frozen between requests');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the frozen-between-requests use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER || process.platform === 'win32' ? test.skip : test;

/** How long the brokers keep an idle connection open here. */
const IDLE_MS = 2000;

/**
 * The states of the TCP connections process `pid` has to `port`, as lsof
 * lists them, or null where there is no lsof.
 *
 * @param {number} pid
 * @param {number} port
 * @returns {string[] | null}
 */
function connectionStates(pid, port) {
  try {
    const listing = execFileSync('lsof', ['-nP', '-a', '-p', String(pid), `-iTCP:${port}`], { encoding: 'utf8' });
    return listing
      .split('\n')
      .slice(1)
      .filter(Boolean)
      .map((line) => /\((\w+)\)\s*$/.exec(line)?.[1] ?? line);
  } catch (e) {
    // lsof exits with 1 when it lists nothing.
    return /** @type {{ status?: number }} */ (e).status === 1 ? [] : null;
  }
}

/**
 * The function, started with `configs`, once it has written its first record.
 *
 * @param {Record<string, unknown>} configs
 * @param {string} topic
 */
async function startFunction(configs, topic) {
  const app = startProcess('_use_case_frozen_app.js', [JSON.stringify(configs), topic]);
  await app.waitFor((event) => event.event === 'ready', 'its first record');
  return app;
}

/**
 * The outcome the function reported for request `n`, once it has.
 *
 * @param {ReturnType<typeof startProcess>} app
 * @param {number} n
 */
async function outcome(app, n) {
  /** @param {Record<string, unknown>} event */
  const done = (event) => event.n === n && (event.event === 'delivered' || event.event === 'failed');
  await app.waitFor(done, `request ${n}'s outcome`);
  return /** @type {Record<string, unknown>} */ (app.events.find(done));
}

it(
  "frozen longer than the brokers' idle timeout, which closed its connection meanwhile: woken for a request, its record lands within a moment, once",
  () =>
    withCluster({ serverProperties: { 'connections.max.idle.ms': String(IDLE_MS) } }, async (cluster) => {
      const topic = await newTopic('frozen-function', 1, { bootstrap: cluster.bootstrap });
      const port = Number(cluster.bootstrap.split(':').pop());
      const app = await startFunction({ ...cluster.configs, 'client.id': 'frozen-function' }, topic);
      const pid = /** @type {number} */ (app.child.pid);
      assert.ok(connectionStates(pid, port)?.includes('ESTABLISHED') ?? true, 'connected before the freeze');

      app.child.kill('SIGSTOP');
      await sleep(IDLE_MS * 4);
      const states = connectionStates(pid, port);
      if (states !== null) {
        assert.ok(states.length > 0, 'the frozen function still holds its connection');
        assert.ok(
          states.every((state) => state === 'CLOSE_WAIT'),
          `the brokers closed the frozen function's connections: ${states.join(', ')}`,
        );
      }
      app.child.kill('SIGCONT');
      const woken = Date.now();
      app.child.kill('SIGUSR2');
      const result = await outcome(app, 0);
      assert.equal(result.event, 'delivered', JSON.stringify(result));
      assert.ok(Date.now() - woken < 3000, `the record landed ${Date.now() - woken} ms after the function woke`);

      app.child.kill('SIGUSR2');
      assert.equal((await outcome(app, 1)).event, 'delivered', 'the next request goes as usual');
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map((record) => record.value),
        ['start', 'request-0', 'request-1'],
        'each record once, in order',
      );
    }),
  TIMEOUT,
);

it(
  'frozen while a record is on its way, for longer than request.timeout.ms: woken, the record lands once',
  () =>
    withCluster({ serverProperties: { 'connections.max.idle.ms': String(IDLE_MS) } }, async (cluster) => {
      const topic = await newTopic('frozen-function', 1, { bootstrap: cluster.bootstrap });
      const clientId = 'frozen-mid-request';
      const app = await startFunction({ ...cluster.configs, 'client.id': clientId, 'linger.ms': 0, 'request.timeout.ms': 3000 }, topic);
      // The broker holds the request's produce for 2 s, so the record is on
      // its way when the function freezes, and its answer comes while the
      // function is frozen.
      await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1, delayMs: 2000 }, async () => {
        app.child.kill('SIGUSR2');
        await app.waitFor((event) => event.event === 'sent', 'the send');
        app.child.kill('SIGSTOP');
        await sleep(6000);
        app.child.kill('SIGCONT');
        const result = await outcome(app, 0);
        assert.equal(result.event, 'delivered', JSON.stringify(result));
      });
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map((record) => record.value),
        ['start', 'request-0'],
        'the record once',
      );
    }),
  TIMEOUT,
);

it(
  'frozen for longer than delivery.timeout.ms while a record waited in the producer: the record fails with TimeoutError on waking, and lands all the same, as with Java',
  () =>
    withCluster({}, async (cluster) => {
      const topic = await newTopic('frozen-function', 1, { bootstrap: cluster.bootstrap });
      const app = await startFunction(
        { ...cluster.configs, 'client.id': 'frozen-lingering', 'linger.ms': 1000, 'request.timeout.ms': 2000, 'delivery.timeout.ms': 3000 },
        topic,
      );
      app.child.kill('SIGUSR2');
      await app.waitFor((event) => event.event === 'sent', 'the send');
      app.child.kill('SIGSTOP'); // within the record's linger.ms
      await sleep(6000);
      app.child.kill('SIGCONT');
      const result = await outcome(app, 0);
      assert.equal(result.event, 'failed', JSON.stringify(result));
      assert.equal(result.error, 'TimeoutError');
      assert.match(
        String(result.message),
        /^Expiring 1 record\(s\) for js-it-use-frozen-function-[\w-]+-0:\d+ ms has passed since batch creation\. The request has not been sent, or no server response has been received yet\.$/,
      );
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map((record) => record.value),
        ['start', 'request-0'],
        'the record reported failed is in Kafka',
      );
    }),
  TIMEOUT,
);
