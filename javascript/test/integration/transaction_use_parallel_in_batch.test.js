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

// Use case: an exactly-once application whose work for each record waits on
// another service handles a batch's records at once, as Node applications
// do with Promise.all, and commits the batch in one transaction. One
// transaction takes sends from many tasks at once; to keep each key's
// results in order, the records of a key run one after the other and the
// keys at once. The batch takes about as long as its longest key, not the
// sum of its records, and a crash before the commit is redone as with one
// task: readers at read_committed see each result once, in order for each
// key. When a record's work fails, the application must wait for every task
// (Promise.allSettled) before it aborts. Promise.all rejects at the first
// failure while the other tasks run on: their sends come after the abort and
// are committed with the transaction that redoes the batch, so those results
// are there twice, and the application sees no error.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Record */

const it = useCaseTests('parallel in batch');

const KEYS = 5;
/** How long a record's call to the other service takes. */
const WORK_MS = 25;

/**
 * `count` records over `KEYS` keys, each key's in order: `key-k-n`.
 *
 * @param {number} count
 */
function records(count) {
  return Array.from({ length: count }, (_, i) => ({ key: `key-${i % KEYS}`, value: `key-${i % KEYS}-${Math.floor(i / KEYS)}` }));
}

/**
 * Starts the work of `batch`: the records of each key one after the other,
 * the keys at once. Returns each key's chain of tasks.
 *
 * @param {Iterable<Record>} batch
 * @param {(record: Record) => Promise<void>} handle
 * @returns {Promise<void>[]}
 */
function byKey(batch, handle) {
  /** @type {Map<string, Promise<void>>} */
  const chains = new Map();
  for (const record of batch) {
    const key = String(record.key);
    chains.set(
      key,
      (chains.get(key) ?? Promise.resolve()).then(() => handle(record)),
    );
  }
  return [...chains.values()];
}

/** An instance of the application. */
class App {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string }} names
   * @param {{ failOnce?: string, wait?: 'allSettled' | 'all' }} [options] `failOnce`, a record whose first try fails at once
   */
  constructor(names, { failOnce, wait = 'allSettled' } = {}) {
    this.names = names;
    this.failOnce = failOnce;
    this.wait = wait;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.done = 0;
    this.aborts = 0;
    /** How long each batch's work took, in ms. */
    this.workMs = /** @type {number[]} */ ([]);
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {Record} record */
  async handle(record) {
    if (record.value === this.failOnce) {
      this.failOnce = undefined;
      throw new Error(`the service refused ${record.value}`);
    }
    await sleep(WORK_MS);
    await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `${record.value}-done` }));
  }

  /**
   * Handles the next batch in a transaction; on a failure, aborts and goes
   * back to the batch's start. With `crash`, the application dies once the
   * batch's results are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    const started = Date.now();
    const chains = byKey(batch, (record) => this.handle(record));
    try {
      if (this.wait === 'all') {
        await Promise.all(chains);
      } else {
        const failed = (await Promise.allSettled(chains)).find((outcome) => outcome.status === 'rejected');
        if (failed) throw failed.reason;
      }
    } catch {
      await this.producer.abortTransaction();
      this.aborts++;
      /** @type {Map<number, bigint>} */
      const first = new Map();
      for (const record of batch) if (!first.has(record.partition)) first.set(record.partition, record.offset);
      for (const [partition, offset] of first) await this.consumer.seek({ partition: tp(this.names.input, partition), offset });
      return;
    }
    this.workMs.push(Date.now() - started);
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  /** @param {number} count */
  async runUntilDone(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.done < count) {
      assert.ok(Date.now() < deadline, `${count} results within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Each key's results, in the order a reader at read_committed gets them.
 *
 * @param {string} output
 * @param {number} expected
 * @returns {Promise<Map<string, string[]>>}
 */
async function resultsByKey(output, expected) {
  /** @type {Map<string, string[]>} */
  const byKeys = new Map();
  for (const record of await readTopic(output, 'read_committed', expected)) {
    byKeys.set(String(record.key), [...(byKeys.get(String(record.key)) ?? []), String(record.value)]);
  }
  return byKeys;
}

/**
 * Each key's results as one task handling each record once would write them.
 *
 * @param {number} count
 */
function expectedByKey(count) {
  /** @type {Map<string, string[]>} */
  const byKeys = new Map();
  for (const { key, value } of records(count)) byKeys.set(key, [...(byKeys.get(key) ?? []), `${value}-done`]);
  return byKeys;
}

/**
 * @param {string} what
 * @returns {Promise<{ group: string, transactionalId: string, input: string, output: string }>}
 */
async function setUp(what) {
  const input = await newTopic(what);
  const output = await newTopic(`${what}-done`, 3);
  return { group: freshName('group'), transactionalId: freshName(`${what}-app`), input, output };
}

it(
  "a batch's records handled at once, a key's one after the other, in one transaction: the work takes about as long as the longest key, and after a crash before the commit each result is there once, in order for each key",
  async () => {
    const names = await setUp('lookups');
    await produce(names.input, records(40));

    const crashed = new App(names);
    await crashed.start();
    await crashed.step();
    await crashed.step({ crash: true });

    const restarted = new App(names);
    try {
      await restarted.start();
      await restarted.runUntilDone(40 - crashed.done);
    } finally {
      await restarted.close();
    }

    const sequentialMs = 20 * WORK_MS;
    console.log(
      `batch work took ${[...crashed.workMs, ...restarted.workMs].join(', ')} ms; one record after the other would take ${sequentialMs} ms`,
    );
    for (const ms of [...crashed.workMs, ...restarted.workMs]) assert.ok(ms < sequentialMs / 2, `a batch's work took ${ms} ms`);
    assert.deepEqual(await resultsByKey(names.output, 40), expectedByKey(40));
    assert.equal(await committedOffset(names.group, tp(names.input)), 40n);
  },
  TIMEOUT,
);

it(
  "a record's work fails: waiting for every task with Promise.allSettled before the abort gives each result once; Promise.all aborts while the other tasks still send, and the batch redone commits their results a second time",
  async () => {
    const settled = await setUp('settled');
    const all = await setUp('all');
    for (const names of [settled, all]) {
      await produce(names.input, records(20));
      const app = new App(names, { failOnce: 'key-0-0', wait: names === all ? 'all' : 'allSettled' });
      try {
        await app.start();
        await app.runUntilDone(20);
        assert.equal(app.aborts, 1);
        // The tasks Promise.all left behind are done by now.
        await sleep(10 * WORK_MS);
      } finally {
        await app.close();
      }
    }

    assert.deepEqual(await resultsByKey(settled.output, 20), expectedByKey(20), 'allSettled: each result once, in order');

    const twice = await resultsByKey(all.output, 20);
    const extra = [...twice.values()].reduce((sum, each) => sum + each.length, 0) - 20;
    console.log(`Promise.all: ${extra} results committed twice`);
    assert.ok(extra > 0, 'Promise.all: some results are committed twice');
    for (const [key, expected] of expectedByKey(20)) {
      assert.deepEqual([...new Set(twice.get(key))].sort(), [...expected].sort(), `${key}: every result there, none lost`);
    }
  },
  TIMEOUT,
);
