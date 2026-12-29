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

// Failure: an exactly-once application keeps its progress in a map, the
// next offset of each partition it has read, and sends the whole map in each
// transaction. It never takes a partition out of the map when the group
// takes the partition away, so after a rebalance every transaction of the
// old owner still carries the moved partition's old offset. The group
// coordinator takes it from a commit at the member's current epoch, which is
// not checked against the partitions the member owns (as in
// transaction_fail_no_commit_on_revoke): each such transaction pulls the
// group's offset for the moved partition back, behind the new owner's
// progress. When the new owner leaves, the partition comes back to the old
// owner, which starts at its own old offset and handles again every record
// the new owner had handled: their results are committed twice. A commit at
// an older epoch is checked partition by partition, and the moved partition
// fails it: the old owner's first transaction after the rebalance, sent
// before its new epoch arrived, failed with CommitFailedError, "The member
// epoch is stale", in every run here, and the application aborted and redid
// the batch. That depends on timing, so the test only logs it. A probe of
// Java's clients, 4.4, with the same steps gave the same, both the failed
// commit and the offset pulled back. The fix: take the partitions out of the
// map in onPartitionsRevoked and onPartitionsLost.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { CommitFailedError } = require('@confluentinc/kafka-javascript/consumer');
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

/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */
/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartitionSet} TopicPartitionSet */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').OffsetAndMetadata} OffsetAndMetadata */

const it = useCaseTests('progress map not cleared');

const PARTITIONS = 2;
const ROUNDS = 3;

/** Input arriving steadily, a record every 10 ms, a partition after the other, until stopped. */
class SteadyWriter {
  /** @param {string} topic */
  constructor(topic) {
    this.topic = topic;
    this.producer = stringProducer({ ...clientConfigs(), acks: 'all' });
    this.written = 0;
    this.stopped = false;
    this.running = this.run();
  }

  async run() {
    try {
      while (!this.stopped) {
        const partition = this.written % PARTITIONS;
        const value = `in-${partition}-${Math.floor(this.written / PARTITIONS)}`;
        await this.producer.send(new ProducerRecord({ topic: this.topic, partition, key: `key-${partition}`, value }));
        this.written++;
        await sleep(10);
      }
      await this.producer.flush();
    } finally {
      await this.producer.close();
    }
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

/** An instance of the application: a transaction a batch, carrying its whole progress map. */
class Instance {
  /**
   * @param {{ group: string, input: string, output: string }} names
   * @param {{ fixed: boolean }} options with `fixed`, the partitions taken
   *   away leave the map
   */
  constructor(names, { fixed }) {
    this.names = names;
    this.fixed = fixed;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer();
    /** @type {TopicPartitionMap<OffsetAndMetadata>} */
    this.progress = new TopicPartitionMap();
    this.transactions = 0;
    this.handled = 0;
    /**
     * Each partition's offset in the last commit.
     *
     * @type {Map<number, bigint>}
     */
    this.lastCommitted = new Map();
    this.phase = 'alone';
    /** @type {{ phase: string, message: string }[]} */
    this.failures = [];
  }

  async start() {
    await this.producer.initTransactions();
    /** @param {{ partitions: TopicPartitionSet }} options */
    const forget = ({ partitions }) => {
      if (this.fixed) for (const partition of partitions) this.progress.delete(partition);
    };
    await this.consumer.subscribe({
      topics: [this.names.input],
      callback: { onPartitionsAssigned: () => {}, onPartitionsRevoked: forget, onPartitionsLost: forget },
    });
  }

  async step() {
    const batch = await this.consumer.poll(50);
    if (batch.isEmpty()) return;
    const offsets = new TopicPartitionMap(this.progress);
    for (const [partition, offset] of batch.nextOffsets()) offsets.set(partition, offset);
    await this.producer.beginTransaction();
    try {
      for (const record of batch) {
        await this.producer.send(
          new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
        );
      }
      await this.producer.sendOffsetsToTransaction({ offsets, groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
    } catch (e) {
      if (!(e instanceof CommitFailedError)) throw e;
      // As an exactly-once loop does: abort, and read the batch again.
      this.failures.push({ phase: this.phase, message: e.message });
      await this.producer.abortTransaction();
      for (const partition of batch.partitions()) {
        const [first] = batch.records(partition);
        if (first) await this.consumer.seek({ partition, offset: first.offset });
      }
      return;
    }
    this.progress = offsets;
    this.transactions++;
    this.handled += batch.count();
    for (const [partition, offset] of offsets) this.lastCommitted.set(partition.partition, offset.offset);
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

  /** @param {TopicPartition} partition the group's committed offset, as this instance's consumer reads it */
  async committed(partition) {
    return (await this.consumer.committed([partition])).get(partition)?.offset ?? null;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Two instances: the first alone, then the second joins and takes a
 * partition; rounds of a commit by the new owner then one by the old owner,
 * each followed by a look at the group's offset for the moved partition; then
 * the new owner leaves and the old owner finishes.
 *
 * @param {{ fixed: boolean }} options
 */
async function run({ fixed }) {
  const input = await newTopic('readings', PARTITIONS);
  const output = await newTopic('readings-done', PARTITIONS);
  const names = { group: freshName('group'), input, output };
  const writer = new SteadyWriter(input);
  const first = new Instance(names, { fixed });
  const second = new Instance(names, { fixed });
  try {
    await first.start();
    await first.runUntil(() => first.progress.size === PARTITIONS && first.transactions >= 3, 'both partitions read');

    await second.start();
    first.phase = second.phase = 'rebalance';
    const deadline = Date.now() + DEADLINE_MS;
    while (second.consumer.assignment().size === 0 || first.consumer.assignment().size === PARTITIONS) {
      assert.ok(Date.now() < deadline, `a partition moved within ${DEADLINE_MS / 1000} s`);
      await first.step();
      await second.step();
    }
    const moved = [...second.consumer.assignment()][0]?.partition ?? -1;
    const partition = tp(input, moved);
    const old = first.lastCommitted.get(moved) ?? -1n;
    assert.equal(
      first.progress.has(partition),
      !fixed,
      fixed ? 'the moved partition left the map' : 'the moved partition is still in the map',
    );

    first.phase = second.phase = 'rounds';
    /** @type {{ newOwner: bigint | null, oldOwner: bigint | null }[]} */
    const rounds = [];
    for (let round = 0; round < ROUNDS; round++) {
      const target = (second.lastCommitted.get(moved) ?? old) + 10n;
      await second.runUntil(() => (second.lastCommitted.get(moved) ?? 0n) >= target, 'the new owner committing further');
      const newOwner = await second.committed(partition);
      const transactions = first.transactions;
      await first.runUntil(() => first.transactions > transactions, "the old owner's next transaction");
      rounds.push({ newOwner, oldOwner: await second.committed(partition) });
    }
    const newOwnersLast = second.lastCommitted.get(moved) ?? -1n;

    // The new owner leaves, as in a scale-in; the old owner gets the
    // partition back.
    await writer.stop();
    await second.close();
    first.phase = 'after the new owner left';
    const redone = fixed ? 0 : Number(newOwnersLast - old);
    await first.runUntil(() => first.handled + second.handled >= writer.written + redone, 'every record handled');

    const read = await readTopic(output, 'read_committed', writer.written + redone);
    const failures = [
      ...first.failures.map((f) => ({ ...f, by: 'old owner' })),
      ...second.failures.map((f) => ({ ...f, by: 'new owner' })),
    ];
    return { input, names, writer, read, moved, old, rounds, newOwnersLast, failures };
  } finally {
    await writer.stop();
    await first.close();
    await second.close();
  }
}

it(
  "progress map not cleared on a rebalance: each transaction of the old owner pulls the group's offset for the moved partition back, and when the partition comes back, the new owner's records are handled again and committed twice",
  async () => {
    const { input, names, writer, read, moved, old, rounds, newOwnersLast, failures } = await run({ fixed: false });
    console.log(
      `${failures.length} failed commits${failures.map(({ by, phase, message }) => `; by the ${by}, ${phase}: ${message}`).join('')}`,
    );
    for (const { by, message } of failures) {
      assert.equal(by, 'old owner', 'only the old owner, with the moved partition in its map, fails');
      assert.match(message, /The member epoch is stale/);
    }
    console.log(
      `moved partition ${moved}: the old owner's offset ${old}; rounds (new owner's commit, then the old owner's): ${rounds.map(({ newOwner, oldOwner }) => `${newOwner} -> ${oldOwner}`).join(', ')}; the new owner's last commit ${newOwnersLast}`,
    );
    for (const { newOwner, oldOwner } of rounds) {
      assert.ok(newOwner !== null && newOwner > old, `the new owner moved the offset on: ${newOwner}`);
      assert.equal(oldOwner, old, "the old owner's transaction pulled it back to its old offset");
    }
    for (let partition = 0; partition < PARTITIONS; partition++) {
      const values = read.filter((record) => record.partition === partition).map((record) => record.value);
      const expected = writer.writtenTo(partition);
      /** @type {string[]} */
      const twice = partition === moved ? expected.slice(Number(old), Number(newOwnersLast)) : [];
      assert.deepEqual([...new Set(values)], expected, `partition ${partition}: every result`);
      assert.deepEqual(
        values.filter((value, i) => values.indexOf(value) !== i),
        twice,
        `partition ${partition}: the new owner's results, committed twice`,
      );
      assert.equal(await committedOffset(names.group, tp(input, partition)), BigInt(expected.length));
    }
  },
  TIMEOUT,
);

it(
  'the fix: the partitions taken away leave the map in onPartitionsRevoked: the group offset only moves on, and each result is committed once',
  async () => {
    const { input, names, writer, read, rounds, failures } = await run({ fixed: true });
    assert.equal(failures.length, 0, `no commit fails: ${failures.map(({ message }) => message).join('; ')}`);
    for (const { newOwner, oldOwner } of rounds)
      assert.equal(oldOwner, newOwner, "the old owner's transactions leave the new owner's offset alone");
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
