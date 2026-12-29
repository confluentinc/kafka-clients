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

// Use case: an exactly-once application in the older style, before KIP-447
// let one producer serve every partition of an instance: a transactional
// producer per input partition, whose transactional.id names the
// application and the partition, as Kafka Streams did before 2.6 and as
// Spring Kafka's "producer per partition" mode does. An instance makes a
// partition's producer, and calls initTransactions(), when the group gives
// it the partition, before it reads the partition from the committed offset.
// So when a partition moves, the new owner's initTransactions() aborts the
// old owner's open transaction for it and fences that producer, whatever the
// old owner does: here the old owner keeps a transaction open over several
// polls and does nothing when the partition is taken away, as in
// transaction_fail_no_commit_on_revoke, where its late commit was taken and
// the moved records' results were committed twice. Here the late commit
// fails with ProducerFencedError, the old owner drops that producer, and
// readers at read_committed see each result once. The cost is a producer,
// and its connections, per partition.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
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
/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */

const it = useCaseTests('producer per partition');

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

/**
 * An instance of the application: a producer per partition it owns, a
 * transaction per partition over the polls of two seconds, and nothing done
 * when a partition is taken away.
 */
class Instance {
  /** @param {{ app: string, group: string, input: string, output: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    /** @type {Map<number, Producer>} */
    this.producers = new Map();
    /**
     * Each partition's open transaction: its next offset and its records.
     *
     * @type {Map<number, { offset: OffsetAndMetadata, pending: number }>}
     */
    this.open = new Map();
    this.openSince = /** @type {number | null} */ (null);
    this.done = 0;
    this.handledCount = 0;
    /** @type {Map<number, bigint[]>} */
    this.handled = new Map();
    /** @type {Map<number, bigint>} */
    this.lastCommitted = new Map();
    /** @type {{ partition: number, error: unknown }[]} */
    this.failures = [];
  }

  async start() {
    await this.consumer.subscribe({
      topics: [this.names.input],
      callback: {
        // Before the consumer reads the partition from its committed offset.
        onPartitionsAssigned: async ({ partitions }) => {
          for (const partition of partitions) {
            const producer = transactionalProducer({ 'transactional.id': `${this.names.app}-${partition.topic}-${partition.partition}` });
            await producer.initTransactions();
            this.producers.set(partition.partition, producer);
          }
        },
        onPartitionsRevoked: async () => {},
      },
    });
  }

  /** @param {number} [timeoutMs] */
  async pollOnce(timeoutMs = 50) {
    const batch = await this.consumer.poll(timeoutMs);
    if (batch.isEmpty()) return;
    this.openSince ??= Date.now();
    const next = batch.nextOffsets();
    for (const partition of batch.partitions()) {
      const producer = this.producers.get(partition.partition);
      assert.ok(producer, `a producer for ${partition.partition}`);
      const open = this.open.get(partition.partition);
      if (open === undefined) await producer.beginTransaction();
      const records = batch.records(partition);
      for (const record of records) {
        await producer.send(
          new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
        );
        this.handled.set(record.partition, [...(this.handled.get(record.partition) ?? []), record.offset]);
        this.handledCount++;
      }
      const offset = next.get(partition);
      assert.ok(offset !== null);
      this.open.set(partition.partition, { offset, pending: (open?.pending ?? 0) + records.length });
    }
  }

  async maybeCommit() {
    if (this.openSince === null || Date.now() - this.openSince < COMMIT_INTERVAL_MS) return;
    for (const [partition, { offset, pending }] of this.open) {
      const producer = this.producers.get(partition);
      assert.ok(producer);
      try {
        await producer.sendOffsetsToTransaction({
          offsets: new TopicPartitionMap([[tp(this.names.input, partition), offset]]),
          groupMetadata: this.consumer.groupMetadata(),
        });
        await producer.commitTransaction();
        this.done += pending;
        this.lastCommitted.set(partition, offset.offset);
      } catch (e) {
        this.failures.push({ partition, error: e });
        if (e instanceof ProducerFencedError) {
          // Another instance owns the partition now.
          await producer.close();
          this.producers.delete(partition);
        } else {
          await producer.abortTransaction();
          const committed = (await this.consumer.committed([tp(this.names.input, partition)])).get(tp(this.names.input, partition));
          await this.consumer.seek({ partition: tp(this.names.input, partition), offset: committed?.offset ?? 0n });
        }
      }
    }
    this.open.clear();
    this.openSince = null;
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
    for (const producer of this.producers.values()) await producer.close();
  }
}

it(
  "a partition moved while its transaction is open, with a producer per input partition: the new owner's initTransactions() fences the old owner's producer, whose late commit fails with ProducerFencedError, and each result is committed once",
  async () => {
    const input = await newTopic('readings', PARTITIONS);
    const output = await newTopic('readings-done', PARTITIONS);
    const names = { app: freshName('app'), group: freshName('group'), input, output };
    const writer = new SteadyWriter(input);
    const first = new Instance(names);
    const second = new Instance(names);
    try {
      await first.start();
      await first.runUntil(() => first.lastCommitted.size === PARTITIONS, 'a commit of each partition');
      await first.runUntil(() => first.open.size === PARTITIONS && first.handledCount >= 40, 'transactions open over both partitions');
      await writer.pause();
      await first.runUntil(() => first.handledCount === writer.written, 'every record written so far handled');

      // A second instance joins while the first is busy; the first one's next
      // poll gives a partition up, its transaction still open.
      await second.start();
      const busy = Date.now() + 10000;
      while (Date.now() < busy) await second.step();
      await first.pollOnce(3000);
      assert.equal(first.consumer.assignment().size, 1, 'the poll after the busy spell gives a partition up');
      const kept = [...first.consumer.assignment()][0]?.partition ?? -1;
      const moved = 1 - kept;
      const committedAtMove = await committedOffset(names.group, tp(input, moved));
      const inOpen = first.open.get(moved)?.offset.offset;
      assert.ok(committedAtMove !== null && inOpen !== undefined && inOpen > committedAtMove, `${committedAtMove}, ${inOpen}`);

      // The new owner makes the moved partition's producer, which fences the
      // first one's, then reads from the committed offset and commits past
      // the first one's open records before the first one commits.
      writer.resume();
      await second.runUntil(() => (second.lastCommitted.get(moved) ?? 0n) > inOpen, 'the second instance committing past the open records');
      assert.equal(second.handled.get(moved)?.[0], committedAtMove, 'the new owner starts at the committed offset');
      const newOwners = second.lastCommitted.get(moved);
      await first.maybeCommit();
      assert.deepEqual(
        first.failures.map(({ partition }) => partition),
        [moved],
        "the old owner's late commit fails for the moved partition alone",
      );
      const [{ error }] = first.failures;
      assert.ok(error instanceof ProducerFencedError, `failed with ${error}`);
      const afterLate = await committedOffset(names.group, tp(input, moved));
      console.log(
        `moved partition: committed ${committedAtMove} at the move; the old owner's open transaction held up to ${inOpen}; the new owner committed ${newOwners}; the old owner's late commit: ${error}; the offset after it ${afterLate}`,
      );
      assert.equal(afterLate, newOwners, "the group's offset stays the new owner's");

      await writer.stop();
      const deadline = Date.now() + DEADLINE_MS;
      while (first.done + second.done < writer.written) {
        assert.ok(Date.now() < deadline, `every result committed within ${DEADLINE_MS / 1000} s`);
        await first.step();
        await second.step();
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
    } finally {
      await writer.stop();
      await first.close();
      await second.close();
    }
  },
  TIMEOUT,
);
