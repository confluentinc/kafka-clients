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

// Use case: an exactly-once application whose batches take longer than
// max.poll.interval.ms, each record waiting on a slow service, and which
// should not be dropped from its group for it. It opens a batch's
// transaction, pauses its partitions and keeps polling while the batch's
// work runs, each result sent in the open transaction as it comes; the
// paused polls return nothing and tell the group the instance is alive.
// When the batch is done it sends the offsets, commits and resumes. Its
// transaction.timeout.ms is above the longest batch, for the transaction is
// open throughout. Two instances work so, each batch about twice
// max.poll.interval.ms: no partition moves between them, and readers at
// read_committed see each result once. An instance that waits on the work
// without polling is dropped, and its commit refused
// (consumer_fail_zombie_exactly_once).

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} Batch */

const it = useCaseTests('pause during slow work');

const PARTITIONS = 2;
const PER_PARTITION = 20;
const BATCH = 10;
const MAX_POLL_INTERVAL_MS = 3000;
const SERVICE_MS = 600;

/** An instance of the application. */
class Instance {
  /**
   * @param {{ group: string, input: string, output: string }} names
   * @param {string} name
   */
  constructor(names, name) {
    this.names = names;
    this.name = name;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': BATCH, 'max.poll.interval.ms': MAX_POLL_INTERVAL_MS }));
    this.producer = transactionalProducer({ 'transactional.id': freshName(name), 'transaction.timeout.ms': 30000 });
    /** @type {string[]} the group's calls of the rebalance listener */
    this.events = [];
    /** @type {{ batch: Batch, started: number, finished: boolean, failure: unknown } | null} */
    this.work = null;
    this.done = 0;
    /** @type {number[]} how long each batch took */
    this.batchMs = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe({
      topics: [this.names.input],
      callback: {
        onPartitionsAssigned: async ({ partitions }) => void this.events.push(`assigned ${[...partitions].map((p) => p.partition)}`),
        onPartitionsRevoked: async ({ partitions }) => void this.events.push(`revoked ${[...partitions].map((p) => p.partition)}`),
        onPartitionsLost: async ({ partitions }) => void this.events.push(`lost ${[...partitions].map((p) => p.partition)}`),
      },
    });
  }

  /**
   * The batch's work: a call of the slow service per record, each result
   * sent in the open transaction.
   *
   * @param {NonNullable<Instance['work']>} work
   */
  async slowWork(work) {
    try {
      for (const record of work.batch) {
        await sleep(SERVICE_MS);
        await this.producer.send(
          new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
        );
      }
    } catch (e) {
      work.failure = e;
    }
    work.finished = true;
  }

  async step() {
    if (this.work === null) {
      const batch = await this.consumer.poll(50);
      if (batch.isEmpty()) return;
      await this.producer.beginTransaction();
      await this.consumer.pause(this.consumer.assignment());
      this.work = { batch, started: Date.now(), finished: false, failure: null };
      void this.slowWork(this.work);
      return;
    }
    // Paused: the poll returns nothing and keeps the instance in the group.
    assert.ok((await this.consumer.poll(50)).isEmpty(), 'nothing while paused');
    if (!this.work.finished) return;
    assert.equal(this.work.failure, null);
    await this.producer.sendOffsetsToTransaction({ offsets: this.work.batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    await this.consumer.resume(this.consumer.paused());
    this.done += this.work.batch.count();
    this.batchMs.push(Date.now() - this.work.started);
    this.work = null;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'batches twice as long as max.poll.interval.ms, the partitions paused and polled while each runs with its transaction open: no partition moves, and each result is committed once',
  async () => {
    const input = await newTopic('jobs', PARTITIONS);
    const output = await newTopic('jobs-done', PARTITIONS);
    const names = { group: freshName('group'), input, output };
    const first = new Instance(names, 'first');
    const second = new Instance(names, 'second');
    try {
      await first.start();
      await second.start();
      const deadline = Date.now() + DEADLINE_MS;
      while (first.consumer.assignment().size !== 1 || second.consumer.assignment().size !== 1) {
        assert.ok(Date.now() < deadline, `a partition each within ${DEADLINE_MS / 1000} s`);
        await first.step();
        await second.step();
      }
      const settled = [first.events.length, second.events.length];
      for (let partition = 0; partition < PARTITIONS; partition++)
        await produce(input, values(`job-${partition}`, PER_PARTITION, partition));

      while (first.done + second.done < PARTITIONS * PER_PARTITION) {
        assert.ok(Date.now() < deadline, `every job done within ${DEADLINE_MS / 1000} s`);
        await first.step();
        await second.step();
      }
      console.log(
        `batches took ${[...first.batchMs, ...second.batchMs].join(', ')} ms, max.poll.interval.ms ${MAX_POLL_INTERVAL_MS}; listener calls after the start: ${JSON.stringify([first.events.slice(settled[0]), second.events.slice(settled[1])])}`,
      );
      for (const ms of [...first.batchMs, ...second.batchMs]) assert.ok(ms > MAX_POLL_INTERVAL_MS, `a batch of ${ms} ms`);
      assert.deepEqual([first.events.slice(settled[0]), second.events.slice(settled[1])], [[], []], 'no partition moved');
    } finally {
      await first.close();
      await second.close();
    }
    const read = await readTopic(output, 'read_committed', PARTITIONS * PER_PARTITION);
    for (let partition = 0; partition < PARTITIONS; partition++) {
      assert.deepEqual(
        read.filter((record) => record.partition === partition).map((record) => record.value),
        values(`job-${partition}`, PER_PARTITION, partition).map(({ value }) => `${value}-done`),
        `partition ${partition}: each result once, in order`,
      );
    }
  },
  TIMEOUT,
);
