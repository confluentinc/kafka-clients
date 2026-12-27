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

// Failure: bootstrap.servers lists an address that no longer works beside
// ones that do, as after a broker is retired or its host renamed. An
// address that refuses connections, or a host name that no longer
// resolves, costs nothing: the consumer starts through the addresses that
// work about as quickly as with those alone, wherever the dead one is in
// the list. (A name that does not resolve is dropped at construction, with
// a warning, as Java drops it; only when no name resolves does the
// constructor fail.) A host that accepts connections and never answers
// costs up to request.timeout.ms (30 s by default): like Java, the consumer
// picks its first address at random and waits for a connection being set
// up before it opens another.

const assert = require('node:assert/strict');
const net = require('node:net');

const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('dead bootstrap address');

/** The run's broker, as the application's configuration names it. */
const LIVE = String(clientConfigs()['bootstrap.servers']);

/**
 * How long a new consumer, `bootstrap` its address list and `extra` more
 * keys, takes to read the five records of `topic` and commit them; asserts
 * it did.
 *
 * @param {string} topic
 * @param {string} bootstrap
 * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} [extra]
 */
async function startUpMs(topic, bootstrap, extra = {}) {
  const group = freshName('group');
  const startedAt = Date.now();
  const consumer = stringConsumer(appConfigs(group, { ...extra, 'bootstrap.servers': bootstrap }));
  await consumer.subscribe([topic]);
  /** @type {string[]} */
  const read = [];
  await pollUntil(
    consumer,
    () => read.length === 5,
    (record) => void read.push(String(record.value)),
    `reading through ${bootstrap}`,
  );
  await consumer.commitSync();
  const ms = Date.now() - startedAt;
  await consumer.close();
  assert.deepEqual(
    read,
    values('order', 5).map((record) => record.value),
  );
  assert.equal(await committedOffset(group, tp(topic)), 5n);
  return ms;
}

/**
 * An address nothing listens on: a port the system gave and took back.
 *
 * @returns {Promise<string>}
 */
async function refusingAddress() {
  const server = net.createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  await new Promise((resolve) => server.close(() => resolve(undefined)));
  return `127.0.0.1:${address.port}`;
}

it(
  'an address that refuses connections, first or last in the list, or a name that does not resolve: the consumer starts through the live broker about as quickly as with it alone',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const refused = await refusingAddress();

    const alone = await startUpMs(topic, LIVE);
    const lists = [`${refused},${LIVE}`, `${LIVE},${refused}`, `kafka.invalid:9092,${LIVE}`];
    /** @type {Record<string, number>} */
    const times = {};
    for (const list of lists) times[list] = await startUpMs(topic, list);

    for (const [list, ms] of Object.entries(times)) {
      assert.ok(ms < alone + 5000, `started through ${list} in ${ms} ms, ${alone} ms with the live address alone`);
    }
  },
  TIMEOUT,
);

it(
  'a host that accepts connections and never answers: a consumer that tries it first waits request.timeout.ms for its answer, then starts through the live broker; Java picks the first address at random and waits for a connection being set up, and so does this consumer',
  async () => {
    const REQUEST_TIMEOUT_MS = 3000;
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    /** @type {net.Socket[]} */
    const held = [];
    const silent = net.createServer((socket) => void held.push(socket));
    await new Promise((resolve) => silent.listen(0, '127.0.0.1', () => resolve(undefined)));
    try {
      const address = silent.address();
      assert.ok(address !== null && typeof address === 'object');
      const extra = { 'request.timeout.ms': REQUEST_TIMEOUT_MS };
      const alone = await startUpMs(topic, LIVE, extra);
      /** @type {number[]} */
      const times = [];
      for (let i = 0; i < 6; i++) times.push(await startUpMs(topic, `127.0.0.1:${address.port},${LIVE}`, extra));

      const slowest = Math.max(...times);
      assert.ok(slowest < alone + REQUEST_TIMEOUT_MS + 3000, `started in ${times.join(', ')} ms; ${alone} ms with the live address alone`);
    } finally {
      for (const socket of held) socket.destroy();
      await new Promise((resolve) => silent.close(() => resolve(undefined)));
    }
  },
  TIMEOUT,
);
