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

// Failure: a web handler creates a producer for each request, sends the
// request's event, awaits its delivery, and closes the producer. Every event
// lands, but each request pays for a new connection, the topic's metadata and
// a producer id before its send, where one shared producer pays once. Worse,
// in this client: each producer holds about one thread per CPU core, from the
// Rust core's own runtime, and close() keeps them until the garbage collector
// frees the producer (issue 5 of the fix list, which the many-consumers test
// shows for consumers). A request leaves little garbage, so the collector may
// not run for many requests, and the closed producers' threads pile up: a few
// hundred requests reach a process's thread limit (macOS allows 9,216). Java's
// producer has one thread, and close() ends it, which the second test checks
// as a known issue, through knownIssue(), until the fix. The remedy is one
// producer for the whole application, as Java's KafkaProducer documentation
// advises ("sharing a single producer instance across threads will generally
// be faster than having multiple instances").

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { settledAfterGc } = require('../_internal');
const { TIMEOUT, clientConfigs, knownIssue, newTopic, readPartition, sleep, stringProducer, useCaseTests } = require('./_use_cases');

const tests = useCaseTests('producer per request');

/**
 * How many threads this process has, or null where the test cannot tell:
 * /proc on Linux, `ps -M` on macOS.
 *
 * @returns {number | null}
 */
function threadCount() {
  if (fs.existsSync('/proc/self/status')) {
    const match = /^Threads:\s+(\d+)$/m.exec(fs.readFileSync('/proc/self/status', 'utf8'));
    return match ? Number(match[1]) : null;
  }
  if (process.platform === 'darwin') {
    return (
      execFileSync('ps', ['-M', '-p', String(process.pid)], { encoding: 'utf8' })
        .trim()
        .split('\n').length - 1
    );
  }
  return null;
}

const COUNTABLE = threadCount() !== null;
if (!COUNTABLE) console.log(`skipping the producer-per-request thread test: no thread count on ${process.platform}`);

/** @returns {number} */
function threads() {
  return /** @type {number} */ (threadCount());
}

/**
 * The thread count once the garbage collector has freed what it can and the
 * threads of the producers it freed have ended: the same in two reads half a
 * second apart, or the last after 20 s.
 */
async function settledThreads() {
  let previous = await settledAfterGc(threads);
  for (let i = 0; i < 40; i++) {
    await sleep(500);
    const current = await settledAfterGc(threads);
    if (current === previous) return current;
    previous = current;
  }
  return previous;
}

// The application wants each event out at once, since it answers the request
// only once the event is stored.
const CONFIGS = { 'linger.ms': 0 };

/**
 * The handler of the application that creates a producer for each request:
 * it sends `event` to `topic`, awaits its delivery, and closes the producer.
 *
 * @param {string} topic
 * @param {string} event
 */
async function handleWithOwnProducer(topic, event) {
  const producer = new KafkaProducer({
    configs: { ...clientConfigs(), ...CONFIGS },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  try {
    await (await producer.send(new ProducerRecord({ topic, key: event, value: `{"event":"${event}"}` }))).get();
  } finally {
    await producer.close();
  }
}

/** @param {number[]} times */
function median(times) {
  return [...times].sort((a, b) => a - b)[Math.floor(times.length / 2)];
}

tests(
  'a producer per request: every event lands, but each request pays for a new connection, metadata and a producer id, several times what a send on one shared producer takes',
  async () => {
    const topic = await newTopic('page-views');
    await handleWithOwnProducer(topic, 'warm-up');
    const REQUESTS = 30;
    /** @type {number[]} */
    const ownMs = [];
    for (let i = 0; i < REQUESTS; i++) {
      const start = performance.now();
      await handleWithOwnProducer(topic, `own-${i}`);
      ownMs.push(performance.now() - start);
    }
    const shared = stringProducer({ ...clientConfigs(), ...CONFIGS });
    await (await shared.send(new ProducerRecord({ topic, key: 'warm-up', value: '{}' }))).get();
    /** @type {number[]} */
    const sharedMs = [];
    for (let i = 0; i < REQUESTS; i++) {
      const start = performance.now();
      await (await shared.send(new ProducerRecord({ topic, key: `shared-${i}`, value: `{"event":"shared-${i}"}` }))).get();
      sharedMs.push(performance.now() - start);
    }

    const keys = (await readPartition(topic)).map(({ key }) => key);
    const expected = (/** @type {string} */ prefix) => Array.from({ length: REQUESTS }, (_, i) => `${prefix}-${i}`);
    assert.deepEqual(
      keys.filter((key) => key?.startsWith('own-')),
      expected('own'),
    );
    assert.deepEqual(
      keys.filter((key) => key?.startsWith('shared-')),
      expected('shared'),
    );
    const own = median(ownMs);
    const once = median(sharedMs);
    assert.ok(
      own >= 3 * once,
      `a request with its own producer takes ${own.toFixed(1)} ms, a send on the shared one ${once.toFixed(1)} ms (medians)`,
    );
  },
  TIMEOUT,
);

(COUNTABLE ? tests : test.skip)(
  "the closed producers keep their threads until the garbage collector frees them, where Java's producer ends its one thread at close() (issue 5): requests leave hundreds of threads behind",
  async () => {
    const topic = await newTopic('page-views');
    // The first client starts threads the whole process shares, once.
    await handleWithOwnProducer(topic, 'warm-up');
    const before = await settledThreads();
    const REQUESTS = 40;
    for (let i = 0; i < REQUESTS; i++) await handleWithOwnProducer(topic, `request-${i}`);
    await sleep(1000);
    const held = threads();
    const collected = await settledThreads();

    assert.equal((await readPartition(topic)).length, REQUESTS + 1);
    assert.ok(
      collected <= before + 2,
      `once collected, the closed producers leave no threads: ${collected} threads after, ${before} before`,
    );
    await knownIssue('issue 5 of the fix list', () =>
      assert.ok(
        held <= before + 4,
        `${held - before} threads held by ${REQUESTS} closed producers until the garbage collector runs (${os.availableParallelism()} CPUs); Java's would hold none`,
      ),
    );
  },
  TIMEOUT,
);
