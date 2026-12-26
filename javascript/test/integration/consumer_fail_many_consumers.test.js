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

// Failure: an application runs many consumers in one process, say one for
// each tenant. Each of Java's consumers has one thread of its own (its
// network thread). Each of this client's holds about one per CPU core, from
// the Rust core's own runtime, so a process reaches its thread limit with a
// few hundred consumers (macOS allows 9,216 threads a process: about 450
// consumers on an 18-core Mac); that is issue 5 of the fix list, and the
// first test fails until it is fixed. Consumers that come and go leave no
// threads behind: close() keeps them until the garbage collector frees the
// consumer, and then they are gone. The first client also starts threads the
// whole process shares, once; the tests count from after them.

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');

const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { settledAfterGc } = require('../_internal');
const { TIMEOUT, appConfigs, freshName, newTopic, sleep, useCaseTests } = require('./_use_cases');

const tests = useCaseTests('many consumers');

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
if (!COUNTABLE) console.log(`skipping the many consumers use-case tests: no thread count on ${process.platform}`);
const it = COUNTABLE ? tests : test.skip;

/** @returns {number} */
function threads() {
  return /** @type {number} */ (threadCount());
}

/**
 * The thread count once the garbage collector has freed what it can and the
 * threads of the clients it freed have ended: the same in two reads half a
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

/**
 * Opens `count` consumers, each of a group of its own, subscribed to `topic`
 * and polled once, hands them to `body`, and closes them.
 *
 * @param {string} topic
 * @param {number} count
 * @param {(consumers: KafkaConsumer<Buffer, Buffer>[]) => void} [body]
 */
async function withConsumers(topic, count, body = () => {}) {
  /** @type {KafkaConsumer<Buffer, Buffer>[]} */
  const consumers = [];
  try {
    for (let i = 0; i < count; i++) {
      const consumer = new KafkaConsumer({ configs: appConfigs(freshName('tenant')) });
      consumers.push(consumer);
      await consumer.subscribe([topic]);
      await consumer.poll(100);
    }
    body(consumers);
  } finally {
    for (const consumer of consumers) await consumer.close().catch(() => {});
  }
}

it(
  "each open consumer holds a few threads at most, as Java's holds one; this client's hold one per CPU core (issue 5)",
  async () => {
    const topic = await newTopic('orders');
    await withConsumers(topic, 1);
    const before = await settledThreads();
    /** @type {number} */
    let open = before;
    await withConsumers(topic, 10, () => {
      open = threads();
    });
    const each = (open - before) / 10;
    assert.ok(each <= 4, `${each} threads for each open consumer, with ${os.availableParallelism()} CPUs`);
  },
  TIMEOUT,
);

it(
  'consumers that come and go leave no threads behind: once closed and freed by the garbage collector, the count is back where it was',
  async () => {
    const topic = await newTopic('orders');
    await withConsumers(topic, 1);
    const before = await settledThreads();
    for (let round = 0; round < 2; round++) {
      await withConsumers(topic, 10);
      const after = await settledThreads();
      assert.ok(after <= before + 2, `round ${round}: ${after} threads after, ${before} before`);
    }
  },
  TIMEOUT,
);
