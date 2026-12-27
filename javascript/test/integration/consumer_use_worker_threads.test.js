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

// Use case: each record needs heavy CPU work, such as image resizing or
// encryption. The consumer stays in the main thread, as the README asks (the
// preview has no clients in worker threads), and sends plain data to a pool
// of worker threads: the workers run at the same time, and the main thread's
// event loop stays free for the consumer and anything else the process
// serves. The application commits a batch once its workers have finished it.
// To stop, it lets the batch in hand finish, commits it, ends the workers and
// closes the consumer, so a restart neither loses nor repeats a record.

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const { monitorEventLoopDelay } = require('node:perf_hooks');
const { Worker } = require('node:worker_threads');

const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('worker threads');

/** The CPU time each record takes in a worker, in ms. */
const WORK_MS = 150;
const WORKERS = 3;

// A worker: busy for WORK_MS on each value, then a digest of it.
const WORKER_SOURCE = `
const { parentPort, threadId } = require('node:worker_threads');
const { createHash } = require('node:crypto');
parentPort.on('message', ({ id, value }) => {
  const end = Date.now() + ${WORK_MS};
  while (Date.now() < end);
  parentPort.postMessage({ id, threadId, digest: createHash('sha256').update(value).digest('hex') });
});
`;

/** @param {string} value */
function digestOf(value) {
  return createHash('sha256').update(value).digest('hex');
}

/** Worker threads that take plain values and give back digests. */
class Pool {
  /** @type {Map<number, (result: { threadId: number, digest: string }) => void>} */
  pending = new Map();
  ids = 0;
  /** @type {Set<number>} the threads that did work */
  threads = new Set();

  constructor() {
    this.workers = Array.from({ length: WORKERS }, () => new Worker(WORKER_SOURCE, { eval: true }));
    for (const worker of this.workers) {
      worker.on('message', (/** @type {{ id: number, threadId: number, digest: string }} */ { id, threadId, digest }) => {
        this.threads.add(threadId);
        this.pending.get(id)?.({ threadId, digest });
        this.pending.delete(id);
      });
    }
  }

  /**
   * @param {string} value
   * @returns {Promise<string>} its digest
   */
  run(value) {
    const id = this.ids++;
    const worker = this.workers[id % this.workers.length];
    return new Promise((resolve) => {
      this.pending.set(id, ({ digest }) => resolve(digest));
      worker?.postMessage({ id, value });
    });
  }

  async close() {
    await Promise.all(this.workers.map((worker) => worker.terminate()));
  }
}

/**
 * The application's loop: each batch goes to the workers, and is committed
 * once they are done with it. It returns when `stop()` holds after a batch.
 *
 * @param {StringConsumer} consumer
 * @param {Pool} pool
 * @param {Map<string, string>} results
 * @param {() => boolean} stop
 */
async function run(consumer, pool, results, stop) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!stop()) {
    assert.ok(Date.now() < deadline, `${results.size} results within ${DEADLINE_MS / 1000} s`);
    const records = await consumer.poll(100);
    if (records.isEmpty()) continue;
    const batch = [...records];
    const digests = await Promise.all(batch.map((record) => pool.run(String(record.value))));
    batch.forEach((record, i) => {
      const value = String(record.value);
      assert.ok(!results.has(value), `${value} handled twice`);
      results.set(value, digests[i] ?? '');
    });
    await consumer.commitSync();
  }
}

it(
  'the workers run at the same time and the main event loop stays free; every record is handled once and the commit reaches the end',
  async () => {
    const topic = await newTopic('images', 2);
    const all = [...values('image-p0', 12, 0), ...values('image-p1', 12, 1)];
    await produce(topic, all);
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 6 }));
    await consumer.subscribe([topic]);
    const pool = new Pool();
    /** @type {Map<string, string>} */
    const results = new Map();
    const delay = monitorEventLoopDelay({ resolution: 10 });
    try {
      // The first records, so that the timing below leaves the group join out.
      await run(consumer, pool, results, () => results.size > 0);
      const done = all.length - results.size;
      delay.enable();
      const started = Date.now();
      await run(consumer, pool, results, () => results.size >= all.length);
      const elapsed = Date.now() - started;
      delay.disable();
      await consumer.close();

      for (const record of all) assert.equal(results.get(String(record.value)), digestOf(String(record.value)));
      assert.equal(pool.threads.size, WORKERS, `the work ran on ${pool.threads.size} threads`);
      assert.ok(elapsed < done * WORK_MS * 0.8, `${done} records took ${elapsed} ms, ${done * WORK_MS} ms of work in all`);
      const maxDelayMs = delay.max / 1e6;
      assert.ok(maxDelayMs < WORK_MS * 0.66, `the main event loop was held up for ${maxDelayMs} ms`);
      for (const partition of [0, 1]) assert.equal(await committedOffset(group, tp(topic, partition)), 12n);
    } finally {
      await pool.close();
    }
  },
  TIMEOUT,
);

it(
  'stopping: the batch in hand finishes and is committed, then the workers end and the consumer closes; the restart goes on with nothing lost or repeated',
  async () => {
    const topic = await newTopic('images');
    const all = values('image', 30);
    await produce(topic, all);
    const group = freshName('group');
    /** @type {Map<string, string>} */
    const results = new Map();

    const first = stringConsumer(appConfigs(group, { 'max.poll.records': 4 }));
    await first.subscribe([topic]);
    const firstPool = new Pool();
    // The stop request comes while the first batch is with the workers.
    let stopRequested = false;
    setTimeout(() => (stopRequested = true), 50).unref();
    await run(first, firstPool, results, () => stopRequested && results.size > 0);
    await firstPool.close();
    await first.close();
    const firstRun = results.size;
    assert.ok(firstRun > 0 && firstRun < all.length, `the first run handled ${firstRun} records`);
    assert.equal(await committedOffset(group, tp(topic)), BigInt(firstRun), 'every finished batch is committed');

    const second = stringConsumer(appConfigs(group, { 'max.poll.records': 4 }));
    await second.subscribe([topic]);
    const secondPool = new Pool();
    try {
      await run(second, secondPool, results, () => results.size >= all.length);
      await second.close();
    } finally {
      await secondPool.close();
    }
    assert.deepEqual(
      [...results.keys()],
      all.map((record) => String(record.value)),
      'each record once, in order',
    );
    assert.equal(await committedOffset(group, tp(topic)), BigInt(all.length));
  },
  TIMEOUT,
);
