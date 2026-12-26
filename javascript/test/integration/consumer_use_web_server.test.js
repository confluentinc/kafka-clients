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

// Use case: the consumer runs inside a web server, say an API that serves a
// view it builds from a topic, with the health endpoints an orchestrator
// probes. poll() waits off the main thread, so the server keeps answering
// while the consumer reads a backlog. A handler does not call the consumer
// while the loop polls: the consumer takes one call at a time, as Java's does
// from two threads, so such a call fails with ConcurrentModificationError.
// metrics() is the exception, and the loop publishes what the handlers need.
// On shutdown the server closes, wakeup() ends the poll, and the loop commits
// and closes the consumer.

const assert = require('node:assert/strict');
const http = require('node:http');
const { monitorEventLoopDelay } = require('node:perf_hooks');

const { ConcurrentModificationError } = require('@confluentinc/kafka-javascript');
const { WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  metricValue,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('web server');

/**
 * The application: a consumer that keeps `view` up to date from `topic`, its
 * loop, and the server's handlers. `routes` adds handlers; each gets the
 * consumer and what the loop publishes, and answers `[status, body]`.
 *
 * @param {StringConsumer} consumer
 * @param {string} topic
 * @param {Record<string, (app: { consumer: StringConsumer, status: { handled: number, lastPoll: number } }) => Promise<[number, unknown]>>} [routes]
 */
async function startApplication(consumer, topic, routes = {}) {
  /** @type {Map<string, string>} */
  const view = new Map();
  /** What the loop publishes for the handlers. */
  const status = { handled: 0, lastPoll: 0 };
  let stopping = false;

  const loop = (async () => {
    await consumer.subscribe([topic]);
    try {
      while (!stopping) {
        const records = await consumer.poll(1000);
        status.lastPoll = Date.now();
        for (const record of records) {
          view.set(String(record.key), String(record.value));
          status.handled++;
        }
        if (!records.isEmpty()) await consumer.commitSync();
      }
    } catch (error) {
      if (!(error instanceof WakeupError)) throw error;
    }
    // Every record a poll returned was handled before the next call wakeup()
    // can interrupt, so the position is what was handled.
    await consumer.commitSync();
    await consumer.close();
  })();

  const server = http.createServer((request, response) => {
    const url = String(request.url);
    /** @type {Promise<[number, unknown]>} */
    let answer;
    const route = routes[url];
    if (route) answer = route({ consumer, status });
    else if (url.startsWith('/orders/')) {
      const value = view.get(decodeURIComponent(url.slice('/orders/'.length)));
      answer = Promise.resolve(value === undefined ? [404, null] : [200, value]);
    } else if (url === '/ready') answer = Promise.resolve([Date.now() - status.lastPoll < 5000 ? 200 : 503, status.handled]);
    else answer = Promise.resolve([404, null]);
    answer
      .catch((/** @type {unknown} */ error) => /** @type {[number, unknown]} */ ([500, String(error)]))
      .then(([code, body]) => {
        response.writeHead(code, { 'content-type': 'application/json' });
        response.end(JSON.stringify(body));
      });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const address = /** @type {import('node:net').AddressInfo} */ (server.address());

  return {
    view,
    status,
    /** @param {string} path */
    get: async (path) => {
      const response = await fetch(`http://127.0.0.1:${address.port}${path}`);
      return /** @type {[number, unknown]} */ ([response.status, await response.json()]);
    },
    /** Stops as a deployed server does: no new requests, then the consumer. */
    stop: async () => {
      await new Promise((resolve) => {
        server.close(() => resolve(undefined));
        server.closeAllConnections();
      });
      stopping = true;
      consumer.wakeup();
      await loop;
    },
    loop,
  };
}

it(
  'the server answers within milliseconds while the consumer reads a backlog of 20,000 records, and serves the view the records build',
  async () => {
    const topic = await newTopic('orders', 3);
    const COUNT = 20_000;
    const KEYS = 1000;
    await produce(
      topic,
      Array.from({ length: COUNT }, (_, i) => ({ partition: (i % KEYS) % 3, key: `order-${i % KEYS}`, value: `v${i}` })),
    );
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    const delay = monitorEventLoopDelay({ resolution: 10 });
    const application = await startApplication(consumer, topic);
    try {
      /** @type {number[]} each request's time, in milliseconds */
      const latencies = [];
      delay.enable();
      const deadline = Date.now() + DEADLINE_MS;
      while (application.status.handled < COUNT) {
        assert.ok(Date.now() < deadline, `${application.status.handled} records handled in ${DEADLINE_MS / 1000} s`);
        const sent = performance.now();
        const [code] = await application.get('/ready');
        latencies.push(performance.now() - sent);
        assert.ok(code === 200 || code === 503, `/ready answered ${code}`);
        await sleep(5);
      }
      delay.disable();

      latencies.sort((x, y) => x - y);
      const p99 = /** @type {number} */ (latencies[Math.floor(latencies.length * 0.99)]);
      const slowest = /** @type {number} */ (latencies.at(-1));
      const blocked = delay.max / 1e6;
      assert.ok(latencies.length >= 10, `${latencies.length} requests while the backlog was read`);
      assert.ok(p99 < 100, `99% of the requests answered within ${p99.toFixed(1)} ms`);
      assert.ok(slowest < 500, `the slowest request took ${slowest.toFixed(1)} ms`);
      assert.ok(blocked < 250, `the event loop was held up to ${blocked.toFixed(1)} ms`);

      assert.equal(application.view.size, KEYS);
      assert.deepEqual(await application.get('/orders/order-7'), [200, `v${COUNT - KEYS + 7}`], "an order's latest value");
      assert.deepEqual(await application.get('/orders/order-1000'), [404, null], 'no such order');
      assert.deepEqual(await application.get('/ready'), [200, COUNT]);
    } finally {
      delay.disable();
      await application.stop();
    }
    const committed = await Promise.all([0, 1, 2].map((partition) => committedOffset(group, tp(topic, partition))));
    assert.equal(
      committed.reduce((sum, offset) => sum + Number(offset), 0),
      COUNT,
      'every record committed on the way out',
    );
  },
  TIMEOUT,
);

it(
  "a handler that calls the consumer while the loop polls gets ConcurrentModificationError, as Java's second thread does; metrics() and what the loop publishes answer; on shutdown wakeup() ends the poll and the loop commits and closes",
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 10));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    const application = await startApplication(consumer, topic, {
      '/committed': async ({ consumer: busy }) => {
        const committed = await busy.committed([tp(topic)]);
        return [200, String(committed.get(tp(topic))?.offset)];
      },
      '/lag': async ({ consumer: busy }) => [200, metricValue(busy, 'records-lag-max')],
      '/status': async ({ status }) => [200, status.handled],
    });
    let stopped = false;
    try {
      const deadline = Date.now() + DEADLINE_MS;
      while (application.status.handled < 10) {
        assert.ok(Date.now() < deadline, `the ten records: ${application.status.handled} within ${DEADLINE_MS / 1000} s`);
        await sleep(50);
      }

      const [code, body] = await application.get('/committed');
      assert.equal(code, 500);
      assert.equal(body, `${ConcurrentModificationError.name}: KafkaConsumer is not safe for multi-threaded access.`);
      assert.deepEqual(await application.get('/lag'), [200, 0], 'metrics() answers while the loop polls');
      assert.deepEqual(await application.get('/status'), [200, 10]);

      const stopping = Date.now();
      await application.stop();
      stopped = true;
      assert.ok(Date.now() - stopping < 5000, `shutdown took ${Date.now() - stopping} ms`);
    } finally {
      if (!stopped) await application.stop().catch(() => {});
    }
    assert.equal(await committedOffset(group, tp(topic)), 10n);
  },
  TIMEOUT,
);
