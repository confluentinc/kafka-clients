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

// Failure: an exactly-once application keeps a transaction open over
// several polls and commits it only once it holds a set number of records,
// 50 here (1,000 in many applications), with no timer. When the input slows
// down, the last records' results wait in a transaction that does not
// fill: readers at read_committed do not see them, their last stable offset
// stuck at its first record. After transaction.timeout.ms, 3 s here, the
// transaction coordinator aborts it at its next check (every 10 s by
// default), and the application learns of it only when input comes again:
// its next send fails with InvalidProducerEpochError.
// It aborts and redoes the results from its last commit, in a transaction
// that again does not fill: readers still see nothing of the tail, however
// long it waits. Committing also on a timer, every second here, as Kafka
// Streams does (transaction_use_commit_interval), shows readers each result
// within the interval.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { InvalidProducerEpochError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  endOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').OffsetAndMetadata} OffsetAndMetadata */

const it = useCaseTests('commit every n records');

const COMMIT_EVERY = 50;
const TRANSACTION_TIMEOUT_MS = 3000;

/** An instance of the application. */
class App {
  /**
   * @param {{ group: string, input: string, output: string }} names
   * @param {{ intervalMs?: number }} [options] `intervalMs`, a commit timer too
   */
  constructor(names, { intervalMs = Infinity } = {}) {
    this.names = names;
    this.intervalMs = intervalMs;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': COMMIT_EVERY }));
    this.producer = transactionalProducer({ 'transaction.timeout.ms': TRANSACTION_TIMEOUT_MS });
    /** @type {TopicPartitionMap<OffsetAndMetadata>} */
    this.offsets = new TopicPartitionMap();
    this.openSince = /** @type {number | null} */ (null);
    this.pending = 0;
    this.done = 0;
    /** @type {unknown[]} */
    this.failures = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** Polls once, sends the results in the open transaction, and commits it once it is full, or its time is up. */
  async step() {
    const batch = await this.consumer.poll(100);
    if (!batch.isEmpty()) {
      if (this.openSince === null) {
        await this.producer.beginTransaction();
        this.openSince = Date.now();
        this.pending = 0;
      }
      const futures = [];
      for (const record of batch) {
        futures.push(
          await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `${record.value}-done` })),
        );
      }
      for (const [partition, offset] of batch.nextOffsets()) this.offsets.set(partition, offset);
      this.pending += batch.count();
      try {
        for (const future of futures) await future.get();
      } catch (e) {
        this.failures.push(e instanceof Error && e.cause !== undefined ? e.cause : e);
        await this.redoFromLastCommit();
        return;
      }
    }
    if (this.openSince !== null && (this.pending >= COMMIT_EVERY || Date.now() - this.openSince >= this.intervalMs)) {
      await this.producer.sendOffsetsToTransaction({ offsets: this.offsets, groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
      this.done += this.pending;
      this.openSince = null;
      this.offsets = new TopicPartitionMap();
    }
  }

  /** Aborts the open transaction and goes back to the group's last commit. */
  async redoFromLastCommit() {
    await this.producer.abortTransaction();
    this.openSince = null;
    this.offsets = new TopicPartitionMap();
    const partition = tp(this.names.input);
    const committed = (await this.consumer.committed([partition])).get(partition)?.offset ?? 0n;
    await this.consumer.seek({ partition, offset: committed });
  }

  /**
   * Steps until `done()` holds.
   *
   * @param {() => boolean} done
   * @param {string} what
   */
  async runUntil(done, what) {
    const deadline = Date.now() + DEADLINE_MS;
    while (!done()) {
      assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/** @param {string} what */
async function setUp(what) {
  return { group: freshName('group'), input: await newTopic(what), output: await newTopic(`${what}-done`) };
}

it(
  'commits only every 50 records: the last 20 results of a burst wait unseen in a transaction that does not fill, the coordinator aborts it after transaction.timeout.ms, the next send fails with InvalidProducerEpochError, and the redone tail waits unseen again',
  async () => {
    const names = await setUp('readings');
    const app = new App(names);
    try {
      await app.start();
      await produce(names.input, values('reading', 120));
      await app.runUntil(() => app.done === 100 && app.pending === 20, 'two full transactions and 20 results waiting');
      const openSince = app.openSince ?? 0;

      // The input pauses. The application polls on; readers see 100 results.
      assert.equal((await readTopic(names.output, 'read_committed', 100)).length, 100);
      assert.ok(
        (await endOffset(names.output, 'read_committed')) < (await endOffset(names.output, 'read_uncommitted')),
        'a transaction is open',
      );
      const deadline = Date.now() + DEADLINE_MS;
      let checked = 0;
      for (;;) {
        await app.step();
        if (Date.now() - checked < 500) continue;
        checked = Date.now();
        if ((await endOffset(names.output, 'read_committed')) === (await endOffset(names.output, 'read_uncommitted'))) break;
        assert.ok(Date.now() < deadline, `the coordinator aborting the transaction within ${DEADLINE_MS / 1000} s`);
      }
      const abortedAfterMs = Date.now() - openSince;
      assert.ok(abortedAfterMs >= TRANSACTION_TIMEOUT_MS, `aborted after ${abortedAfterMs} ms`);
      assert.equal(app.failures.length, 0, 'the application has not noticed');

      // Input comes again: the next send fails, and the tail is redone.
      await produce(names.input, values('late', 10));
      await app.runUntil(() => app.failures.length === 1 && app.pending === 30, 'the failure, and the tail redone');
      console.log(`aborted by the coordinator after ${abortedAfterMs} ms, noticed at the next send: ${app.failures[0]}`);
      assert.ok(app.failures[0] instanceof InvalidProducerEpochError, `failed with ${app.failures[0]}`);
      await sleep(1000);
      await app.step();
      assert.equal(app.done, 100);
      assert.equal((await readTopic(names.output, 'read_committed', 100)).length, 100, 'readers still see 100 results');
    } finally {
      await app.close();
    }
  },
  TIMEOUT,
);

it('commits every 50 records or every second, whichever comes first: readers see a burst and its tail within the second, and nothing is aborted', async () => {
  const names = await setUp('readings');
  const app = new App(names, { intervalMs: 1000 });
  try {
    await app.start();
    await produce(names.input, values('reading', 120));
    const burst = Date.now();
    await app.runUntil(() => app.done === 120, 'the burst committed');
    const burstMs = Date.now() - burst;
    await produce(names.input, values('late', 10));
    const tail = Date.now();
    await app.runUntil(() => app.done === 130, 'the tail committed');
    const tailMs = Date.now() - tail;
    console.log(`with a 1 s timer: the burst committed in ${burstMs} ms, the tail in ${tailMs} ms`);
    assert.ok(burstMs < 5000 && tailMs < 5000, `${burstMs} ms, ${tailMs} ms`);
    assert.deepEqual(app.failures, []);
  } finally {
    await app.close();
  }

  const read = await readTopic(names.output, 'read_committed', 130);
  assert.deepEqual(
    read.map((record) => record.value),
    [...values('reading', 120), ...values('late', 10)].map(({ value }) => `${value}-done`),
  );
});
