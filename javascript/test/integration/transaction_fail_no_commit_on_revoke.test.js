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
// several polls (transaction_use_commit_interval) and does nothing when the
// group takes a partition away, with no onPartitionsRevoked commit
// (transaction_use_commit_on_revoke). The partition moves while the
// instance's open transaction holds results and offsets for it. The new
// owner starts from the group's committed offset, before those records, and
// handles them again; when the old owner's timer then commits its
// transaction, the group coordinator takes it: the consumer's
// groupMetadata() carries the member's current epoch, and a commit at the
// current epoch is not checked against the partitions the member owns. The
// results of those records are committed twice, and the group's committed
// offset for the moved partition goes back to the old owner's, behind the
// new owner's progress, until the new owner commits again: a restart in
// between would redo that stretch as well. A probe of Java's clients, 4.4,
// with the same steps gave the same: the late commit succeeded, the offset
// went back, and the moved records were committed twice. Here the old owner
// is slow to commit after the rebalance, so the new owner commits first.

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

const it = useCaseTests('no commit on revoke');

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

/** An instance of the application: a transaction over the polls of two seconds, no rebalance listener. */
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
    /** @type {Map<number, bigint[]>} */
    this.handled = new Map();
    this.handledCount = 0;
    /** @type {unknown[]} */
    this.failures = [];
    /**
     * Each partition's offset in the last commit.
     *
     * @type {Map<number, bigint>}
     */
    this.lastCommitted = new Map();
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {number} [timeoutMs] */
  async pollOnce(timeoutMs = 50) {
    const batch = await this.consumer.poll(timeoutMs);
    if (batch.isEmpty()) return;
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

  async maybeCommit() {
    if (this.openSince === null || Date.now() - this.openSince < COMMIT_INTERVAL_MS) return;
    try {
      await this.producer.sendOffsetsToTransaction({ offsets: this.offsets, groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
      this.transactions++;
      this.done += this.pending;
      for (const [partition, offset] of this.offsets) this.lastCommitted.set(partition.partition, offset.offset);
    } catch (e) {
      this.failures.push(e);
      await this.producer.abortTransaction();
      for (const partition of this.consumer.assignment()) {
        const committed = (await this.consumer.committed([partition])).get(partition)?.offset ?? 0n;
        await this.consumer.seek({ partition, offset: committed });
      }
    }
    this.openSince = null;
    this.offsets = new TopicPartitionMap();
  }

  async step() {
    await this.pollOnce();
    await this.maybeCommit();
  }

  /**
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

it(
  "a partition moved while a transaction is open, with no commit in onPartitionsRevoked: the new owner redoes the records in it, the old owner's late commit succeeds, its results are committed twice, and the group's offset for the partition goes back",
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
      const committed = first.transactions;
      await first.runUntil(() => first.transactions > committed, 'the next commit');
      await first.runUntil(
        () => first.openSince !== null && first.offsets.size === PARTITIONS && first.pending >= 20,
        'a transaction open over both partitions',
      );
      await writer.pause();
      await first.runUntil(() => first.handledCount === writer.written, 'every record written so far handled');

      // A second instance joins while the first is busy; the first one's next
      // poll gives a partition up, its transaction still open.
      await second.start();
      const busy = Date.now() + 10000;
      while (Date.now() < busy) await second.step();
      assert.equal(second.consumer.assignment().size, 0, 'a partition moved while the first instance was busy');
      await first.pollOnce(3000);
      assert.equal(first.consumer.assignment().size, 1, 'the poll after the busy spell gives a partition up');
      const kept = [...first.consumer.assignment()][0]?.partition ?? -1;
      const moved = 1 - kept;
      const committedAtMove = await committedOffset(names.group, tp(input, moved));
      const inOpen = first.offsets.get(tp(input, moved))?.offset;
      assert.ok(committedAtMove !== null && inOpen !== undefined && inOpen > committedAtMove, `${committedAtMove}, ${inOpen}`);

      // The new owner starts at the committed offset and commits past the
      // first one's open records before the first one commits.
      writer.resume();
      await second.runUntil(() => (second.lastCommitted.get(moved) ?? 0n) > inOpen, 'the second instance committing past the open records');
      assert.equal(
        second.handled.get(moved)?.[0],
        committedAtMove,
        'the new owner starts at the committed offset, before the open records',
      );
      const newOwners = second.lastCommitted.get(moved);
      await first.maybeCommit();
      assert.deepEqual(first.failures, [], "the old owner's late commit succeeds");
      const afterLate = await committedOffset(names.group, tp(input, moved));
      console.log(
        `moved partition: committed ${committedAtMove} at the move; the open transaction held up to ${inOpen}; the new owner committed ${newOwners}; after the old owner's late commit ${afterLate}`,
      );
      assert.equal(afterLate, inOpen, "the group's offset goes back to the old owner's");

      await writer.stop();
      const deadline = Date.now() + DEADLINE_MS;
      while (first.done + second.done < writer.written + Number(inOpen - committedAtMove)) {
        assert.ok(Date.now() < deadline, `every result committed within ${DEADLINE_MS / 1000} s`);
        await first.step();
        await second.step();
      }

      const read = await readTopic(output, 'read_committed', writer.written + Number(inOpen - committedAtMove));
      for (let partition = 0; partition < PARTITIONS; partition++) {
        const values = read.filter((record) => record.partition === partition).map((record) => record.value);
        const expected = writer.writtenTo(partition);
        /** @type {string[]} */
        const twice = partition === moved ? expected.slice(Number(committedAtMove), Number(inOpen)) : [];
        assert.deepEqual([...new Set(values)], expected, `partition ${partition}: every result`);
        assert.deepEqual(
          values.filter((value, i) => values.indexOf(value) !== i),
          twice,
          `partition ${partition}: the results committed twice`,
        );
        assert.equal(await committedOffset(names.group, tp(input, partition)), BigInt(expected.length));
      }
    } finally {
      await writer.stop();
      await first.close();
      await second.close();
    }
  },
  TIMEOUT,
);
