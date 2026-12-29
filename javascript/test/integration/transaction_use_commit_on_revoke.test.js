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

// Use case: an exactly-once application that keeps a transaction open over
// several polls (transaction_use_commit_interval) commits it when the group
// takes a partition away, in onPartitionsRevoked, as Kafka Streams does. The
// group moves a partition only at the instance's next poll, which runs the
// callback first and awaits the Promise it returns: the open transaction,
// with the revoked partition's results and offsets, commits there, and the
// instance that takes the partition over starts right after the last record
// the first one handled. Here the input pauses, and a second instance joins
// while the first is busy for ten seconds with a transaction open, so the
// rebalance lands in it: the callback runs in a poll that waits, for one that
// returns records at once can return before it, and a timer commit can come
// first. No work is thrown away or done twice, and readers at read_committed
// see each result once, in order in each partition.
// transaction_fail_no_commit_on_revoke runs the application without the
// callback.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  readTopic,
  sleep,
  stringConsumer,
  stringProducer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').OffsetAndMetadata} OffsetAndMetadata */

const it = useCaseTests('commit on revoke');

const PARTITIONS = 2;
const COMMIT_INTERVAL_MS = 2000;

/**
 * Input arriving steadily, a record every 10 ms, a partition after the other,
 * until stopped; it can pause.
 */
class SteadyWriter {
  /** @param {string} topic */
  constructor(topic) {
    this.topic = topic;
    this.producer = stringProducer({ ...clientConfigs(), acks: 'all' });
    this.written = 0;
    this.paused = false;
    this.stopped = false;
    this.running = this.run();
  }

  async run() {
    try {
      while (!this.stopped) {
        if (!this.paused) {
          const partition = this.written % PARTITIONS;
          const value = `in-${partition}-${Math.floor(this.written / PARTITIONS)}`;
          await this.producer.send(new ProducerRecord({ topic: this.topic, partition, key: `key-${partition}`, value }));
          this.written++;
        }
        await sleep(10);
      }
      await this.producer.flush();
    } finally {
      await this.producer.close();
    }
  }

  /** Stops writing until `resume()`, every record written so far on the brokers. */
  async pause() {
    this.paused = true;
    await this.producer.flush();
  }

  resume() {
    this.paused = false;
  }

  async stop() {
    this.stopped = true;
    await this.running;
  }

  /** @param {number} partition */
  writtenTo(partition) {
    return Array.from({ length: this.written }, (_, i) => i)
      .filter((i) => i % PARTITIONS === partition)
      .map((i) => `in-${partition}-${Math.floor(i / PARTITIONS)}-done`);
  }
}

/** An instance of the application. */
class Instance {
  /**
   * @param {{ group: string, input: string, output: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer();
    /** @type {TopicPartitionMap<OffsetAndMetadata>} */
    this.offsets = new TopicPartitionMap();
    this.openSince = /** @type {number | null} */ (null);
    this.pending = 0;
    this.transactions = 0;
    this.done = 0;
    this.closing = false;
    /**
     * Each partition's offsets handled, in order.
     *
     * @type {Map<number, bigint[]>}
     */
    this.handled = new Map();
    this.handledCount = 0;
    /**
     * The partitions taken away while running, with the results of the open
     * transaction the callback committed.
     *
     * @type {{ partition: number, committed: number }[]}
     */
    this.handedOver = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe({
      topics: [this.names.input],
      callback: {
        onPartitionsAssigned: () => {},
        onPartitionsRevoked: async ({ partitions }) => {
          const committed = this.openSince === null ? 0 : this.pending;
          if (this.openSince !== null) await this.commit();
          if (!this.closing) for (const partition of partitions) this.handedOver.push({ partition: partition.partition, committed });
        },
      },
    });
  }

  /** @param {number} [timeoutMs] how long the poll waits for records */
  async step(timeoutMs = 50) {
    const batch = await this.consumer.poll(timeoutMs);
    if (!batch.isEmpty()) {
      if (this.openSince === null) {
        await this.producer.beginTransaction();
        this.openSince = Date.now();
        this.pending = 0;
      }
      for (const record of batch) {
        await this.producer.send(
          new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
        );
        this.handled.set(record.partition, [...(this.handled.get(record.partition) ?? []), record.offset]);
        this.handledCount++;
      }
      for (const [partition, offset] of batch.nextOffsets()) this.offsets.set(partition, offset);
      this.pending += batch.count();
    }
    if (this.openSince !== null && Date.now() - this.openSince >= COMMIT_INTERVAL_MS) await this.commit();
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

  async commit() {
    await this.producer.sendOffsetsToTransaction({ offsets: this.offsets, groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.transactions++;
    this.done += this.pending;
    this.openSince = null;
    this.offsets = new TopicPartitionMap();
  }

  async close() {
    if (this.openSince !== null) await this.commit();
    this.closing = true;
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'a partition taken away while a transaction is open: onPartitionsRevoked commits it, the new owner starts right after the last record handled, and each result is committed once, in order',
  async () => {
    const input = await newTopic('readings', PARTITIONS);
    const output = await newTopic('readings-done', PARTITIONS);
    const names = { group: freshName('group'), input, output };
    const writer = new SteadyWriter(input);
    const first = new Instance(names);
    const second = new Instance(names);
    try {
      await first.start();
      await first.runUntil(() => first.transactions >= 2, 'two transactions');
      // A transaction begins over both partitions; the input pauses, and the
      // instance handles what is left of it, its transaction still open.
      const committed = first.transactions;
      await first.runUntil(() => first.transactions > committed, 'the next commit');
      await first.runUntil(() => first.openSince !== null && first.offsets.size === PARTITIONS, 'a transaction open over both partitions');
      await writer.pause();
      await first.runUntil(() => first.handledCount === writer.written, 'every record written so far handled');
      assert.ok(first.openSince !== null && Date.now() - first.openSince < COMMIT_INTERVAL_MS, 'the transaction is still open');
      const open = first.pending;

      // The first instance is busy for ten seconds while the second joins and
      // polls.
      await second.start();
      const busy = Date.now() + 10000;
      while (Date.now() < busy) await second.step();
      assert.equal(second.consumer.assignment().size, 0, 'a partition moved while the first instance was busy');

      // Its next poll runs onPartitionsRevoked, which commits the open
      // transaction.
      await first.step(3000);
      assert.equal(first.handedOver.length, 1, 'the poll after the busy spell gives a partition up');
      const moved = first.handedOver[0]?.partition ?? -1;
      assert.equal(first.handedOver[0]?.committed, open, 'onPartitionsRevoked committed the open transaction');
      const lastHandled = first.handled.get(moved)?.at(-1);
      assert.ok(lastHandled !== undefined);
      writer.resume();

      await Promise.all([
        first.runUntil(() => (second.handled.get(moved)?.length ?? 0) >= 20, 'the second instance handling the moved partition'),
        second.runUntil(() => (second.handled.get(moved)?.length ?? 0) >= 20, 'the second instance handling the moved partition'),
      ]);
      assert.equal(second.handled.get(moved)?.[0], lastHandled + 1n, 'the new owner starts right after the last record handled');
      assert.equal(first.handled.get(moved)?.at(-1), lastHandled, 'the first instance handles no more of the moved partition');

      await writer.stop();
      const all = () => first.done + second.done === writer.written;
      await Promise.all([first.runUntil(all, 'every result committed'), second.runUntil(all, 'every result committed')]);
    } finally {
      await writer.stop();
      await first.close();
      await second.close();
    }

    const read = await readTopic(output, 'read_committed', writer.written);
    for (let partition = 0; partition < PARTITIONS; partition++) {
      assert.deepEqual(
        read.filter((record) => record.partition === partition).map((record) => record.value),
        writer.writtenTo(partition),
        `partition ${partition}: each result once, in order`,
      );
      assert.equal(await committedOffset(names.group, tp(input, partition)), BigInt(writer.writtenTo(partition).length));
    }
  },
  TIMEOUT,
);
