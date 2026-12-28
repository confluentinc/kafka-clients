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

// Failure: a web service keeps each request's id in an AsyncLocalStorage
// store, as a logger or OpenTelemetry does, and logs the delivery of the
// record a request sends from the record's send callback. The callback runs
// later, from the code that completes the record (README, "A send callback
// ... not the caller's"): mostly from the event loop, where the line has no
// request id, and now and then inside another request's send(), which first
// runs the callbacks waiting, where the line has that other request's id. A
// whenComplete action on the record's future is the same. On Node 22 a
// producer built inside a request, on first use, runs every callback from
// the event loop with that first request's id. Java's callback runs on the
// producer's I/O thread, where a thread-local such as a logging MDC is empty,
// so its line has no request id either. The fixes keep the request's own id:
// code after `await future.get()`, as `await` keeps the store, and work bound
// with AsyncResource.bind at send() and called from the callback (not the
// callback as a whole, README).

const assert = require('node:assert/strict');
const { AsyncLocalStorage, AsyncResource } = require('node:async_hooks');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { RUNTIME, RUNTIME_NAME } = require('../_runtime');
const { TIMEOUT, clientConfigs, newTopic, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('lost request context');

// A producer built inside a request: on Node 22 the threadsafe function its
// construction makes keeps the async context it was built in, and its drain
// runs the callbacks in it (src/internal/callback_mark.ts); Node 24 and 26,
// which carry AsyncLocalStorage in async context frames, don't keep it. Bun's
// and Deno's are not checked.
const NODE_MAJOR = Number(process.versions.node.split('.')[0]);
const BUILT_INSIDE_SKIP = RUNTIME === 'node' ? false : `${RUNTIME_NAME}'s threadsafe functions are not Node's`;
if (BUILT_INSIDE_SKIP) console.log(`skipping the producer built inside a request: ${BUILT_INSIDE_SKIP}`);

/** @type {AsyncLocalStorage<{ id: string }>} */
const requests = new AsyncLocalStorage();

/** The request id the service's logger prints: its request's, or '-' outside one. */
const requestId = () => requests.getStore()?.id ?? '-';

const REQUESTS = 10;

/**
 * Blocks the event loop for `ms`, as CPU-bound work does.
 *
 * @param {number} ms
 */
function busyFor(ms) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    // the CPU-bound work
  }
}

/**
 * Sends a record from each of `count` requests that come in while a record's
 * callback waits for the event loop, until a send() has run it, as requests
 * that a server takes before the callback's turn do.
 *
 * @param {ReturnType<typeof stringProducer>} producer
 * @param {string} topic
 * @param {() => boolean} ran - whether the callback has run
 * @returns {Promise<string | undefined>} the id of the request whose send() ran it
 */
async function laterRequests(producer, topic, ran) {
  for (let i = 0; i < 500; i++) {
    const id = `req-B${i}`;
    await requests.run({ id }, () => producer.send({ record: new ProducerRecord({ topic, key: `user-B${i}`, value: 'signed up' }) }));
    if (ran()) return id;
  }
  return undefined;
}

it(
  "a callback and a whenComplete action that run from the event loop log no request id; code after await future.get() logs the request's own",
  async () => {
    const topic = await newTopic('signups');
    const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 20 });
    await producer.partitionsFor(topic);
    /** @type {string[]} */
    const log = [];
    await Promise.all(
      Array.from({ length: REQUESTS }, (_, i) =>
        requests.run({ id: `req-${i}` }, async () => {
          const future = await producer.send({
            record: new ProducerRecord({ topic, key: `user-${i}`, value: 'signed up' }),
            callback: () => log.push(`user-${i} delivered: ${requestId()}`),
          });
          future.whenComplete(() => log.push(`user-${i} completed: ${requestId()}`));
          await future.get();
          log.push(`user-${i} stored: ${requestId()}`);
        }),
      ),
    );
    const expected = Array.from({ length: REQUESTS }, (_, i) => [
      `user-${i} delivered: -`,
      `user-${i} completed: -`,
      `user-${i} stored: req-${i}`,
    ]).flat();
    assert.deepEqual([...log].sort(), expected.sort());
  },
  TIMEOUT,
);

it(
  "a callback still waiting when another request's send() runs is run by that send(), and logs that request's id",
  async () => {
    const topic = await newTopic('signups');
    const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 0 });
    await producer.partitionsFor(topic);
    /** @type {string[]} */
    const log = [];
    await requests.run({ id: 'req-A' }, () =>
      producer.send({
        record: new ProducerRecord({ topic, key: 'user-A', value: 'signed up' }),
        callback: () => log.push(`user-A delivered: ${requestId()}`),
      }),
    );
    // The record lands while the event loop is busy, and its callback waits.
    busyFor(1000);
    assert.deepEqual(log, []);
    const ranIn = await laterRequests(producer, topic, () => log.length > 0);
    assert.match(ranIn ?? 'none', /^req-B\d+$/);
    assert.deepEqual(log, [`user-A delivered: ${ranIn}`]);
  },
  TIMEOUT,
);

(BUILT_INSIDE_SKIP ? test.skip : it)(
  "a producer built inside the first request, on first use: on Node 22 every request's callback logs the first request's id, on Node 24 and later none",
  async () => {
    const topic = await newTopic('signups');
    /** @type {ReturnType<typeof stringProducer> | null} */
    let shared = null;
    /** @type {string[]} */
    const log = [];
    await Promise.all(
      Array.from({ length: REQUESTS }, (_, i) =>
        requests.run({ id: `req-${i}` }, async () => {
          const producer = (shared ??= stringProducer({ ...clientConfigs(), 'linger.ms': 20 }));
          const future = await producer.send({
            record: new ProducerRecord({ topic, key: `user-${i}`, value: 'signed up' }),
            callback: () => log.push(`user-${i} delivered: ${requestId()}`),
          });
          await future.get();
        }),
      ),
    );
    const logged = NODE_MAJOR < 24 ? 'req-0' : '-';
    const expected = Array.from({ length: REQUESTS }, (_, i) => `user-${i} delivered: ${logged}`);
    assert.deepEqual([...log].sort(), expected.sort());
  },
  TIMEOUT,
);

it(
  "the fix: the logging bound with AsyncResource.bind at send(), and called from the callback, logs the request's own id, from the event loop and from another request's send()",
  async () => {
    const topic = await newTopic('signups');
    const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 0 });
    await producer.partitionsFor(topic);
    /** @type {string[]} */
    const log = [];
    /** @param {string} user */
    const signUp = (user) => {
      // Bound here, in the request's context; called from the callback.
      const logDelivery = AsyncResource.bind((/** @type {Error | null} */ exception) =>
        log.push(`${user} ${exception === null ? 'delivered' : 'failed'}: ${requestId()}`),
      );
      return producer.send({
        record: new ProducerRecord({ topic, key: user, value: 'signed up' }),
        callback: ({ exception }) => logDelivery(exception),
      });
    };

    await Promise.all(
      Array.from({ length: REQUESTS }, (_, i) =>
        requests.run({ id: `req-${i}` }, async () => {
          await (await signUp(`user-${i}`)).get();
        }),
      ),
    );
    await requests.run({ id: 'req-A' }, () => signUp('user-A'));
    busyFor(1000);
    const ranIn = await laterRequests(producer, topic, () => log.some((line) => line.startsWith('user-A ')));
    assert.match(ranIn ?? 'none', /^req-B\d+$/, "user-A's callback ran inside a later request's send()");

    const expected = [...Array.from({ length: REQUESTS }, (_, i) => `user-${i} delivered: req-${i}`), 'user-A delivered: req-A'];
    assert.deepEqual([...log].sort(), expected.sort());
  },
  TIMEOUT,
);
