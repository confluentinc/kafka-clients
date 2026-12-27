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

// Use case: an application that keeps its progress in its own database, next
// to its results, as Java's KafkaConsumer documentation describes ("Storing
// Offsets Outside Kafka"). Each record's row and the partition's next offset
// are written in one database transaction, so a crash at any point leaves the
// two in step; the application never commits to Kafka, and seeks each
// partition to the database's offset when it gets it: after assign(), or in
// onPartitionsAssigned when a group shares out the partitions. The database
// here is a small in-memory stand-in whose transaction writes both or neither.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */
/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */

const it = useCaseTests('offsets in a database');

/**
 * The application's database: a row for each record, and each partition's
 * next offset, written together.
 */
class Database {
  /** @type {Map<string, number>} how many times each record's row was written */
  rows = new Map();
  /** @type {Map<number, bigint>} each partition's next offset */
  offsets = new Map();

  /**
   * One transaction: the record's row and its partition's next offset. It
   * checks that the record is the next one of its partition, so a record read
   * twice, or one skipped, fails the test where it happens.
   *
   * @param {StringRecord} record
   */
  apply(record) {
    const expected = this.offsets.get(record.partition) ?? 0n;
    assert.equal(record.offset, expected, `partition ${record.partition}: offset ${record.offset} where the database expects ${expected}`);
    const value = String(record.value);
    this.rows.set(value, (this.rows.get(value) ?? 0) + 1);
    this.offsets.set(record.partition, record.offset + 1n);
  }

  /**
   * Seeks `consumer` to the database's offset of each partition it has one
   * for; a partition it has none for starts where auto.offset.reset says.
   *
   * @param {StringConsumer} consumer
   * @param {Iterable<TopicPartition>} partitions
   */
  async seek(consumer, partitions) {
    for (const partition of partitions) {
      const offset = this.offsets.get(partition.partition);
      if (offset !== undefined) await consumer.seek({ partition, offset });
    }
  }
}

it(
  'assigned partitions: a crash mid-batch loses and repeats nothing, because the restarted application seeks to the offsets its database holds',
  async () => {
    const topic = await newTopic('payments', 2);
    const all = [...values('payment-p0', 10, 0), ...values('payment-p1', 10, 1)];
    await produce(topic, all);
    const db = new Database();
    const partitions = [tp(topic, 0), tp(topic, 1)];
    // No group: the application gets its partitions with assign().
    const configs = { ...clientConfigs(), 'group.protocol': 'consumer', 'auto.offset.reset': 'earliest', 'max.poll.records': 3 };

    // The first run handles 7 records and dies in the middle of a batch.
    const first = stringConsumer(configs);
    await first.assign(partitions);
    await db.seek(first, partitions);
    let handled = 0;
    await pollUntil(
      first,
      () => handled >= 7,
      (record) => {
        if (handled >= 7) return;
        db.apply(record);
        handled++;
      },
      'the first run',
    );
    await first.close();

    // The restart seeks to the database's offsets, and reads the rest.
    const second = stringConsumer(configs);
    await second.assign(partitions);
    await db.seek(second, partitions);
    for (const partition of partitions) {
      assert.equal(
        await second.position(partition),
        db.offsets.get(partition.partition) ?? 0n,
        `${partition} starts at the database's offset`,
      );
    }
    await pollUntil(
      second,
      () => db.rows.size >= all.length,
      (record) => db.apply(record),
      'the rest',
    );
    await second.close();

    assert.deepEqual([...db.rows.values()], Array(all.length).fill(1), 'each row written once');
    assert.deepEqual([...db.offsets.entries()].sort(), [
      [0, 10n],
      [1, 10n],
    ]);
  },
  TIMEOUT,
);

it(
  'a group shares out the partitions: the instance that gets a partition starts at the offset in the database, so nothing is repeated as partitions move, and nothing is committed to Kafka',
  async () => {
    const topic = await newTopic('payments', 2);
    const early = [...values('early-p0', 10, 0), ...values('early-p1', 10, 1)];
    const late = [...values('late-p0', 20, 0), ...values('late-p1', 20, 1)];
    await produce(topic, early);
    const db = new Database();
    const group = freshName('group');

    /** @param {string} name */
    const instance = async (name) => {
      const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 5, 'client.id': name }));
      /** @type {number[]} */
      const owned = [];
      await consumer.subscribe({
        topics: [topic],
        callback: {
          onPartitionsAssigned: async ({ partitions }) => {
            owned.push(...[...partitions].map((partition) => partition.partition));
            await db.seek(consumer, partitions);
          },
          // Each row and offset is already in the database: nothing to save.
          onPartitionsRevoked: () => {},
        },
      });
      return { consumer, owned };
    };

    const a = await instance('a');
    await pollUntil(
      a.consumer,
      () => db.rows.size >= early.length,
      (record) => db.apply(record),
      'the first instance',
    );
    // A second instance joins and takes one partition over; the first keeps
    // polling, which is where it gives the partition up.
    const b = await instance('b');
    /**
     * @param {() => boolean} done
     * @param {string} what
     */
    const pollBoth = async (done, what) => {
      const deadline = Date.now() + 60_000;
      while (!done()) {
        assert.ok(Date.now() < deadline, `${what}: not within 60 s`);
        for (const consumer of [a.consumer, b.consumer]) for (const record of await consumer.poll(100)) db.apply(record);
      }
    };
    await pollBoth(() => b.owned.length > 0 && a.consumer.assignment().size === 1, 'the partition move');

    // What comes next: the second instance starts its partition at the
    // database's offset, 10, where the group has no commit to start from.
    await produce(topic, late);
    await pollBoth(() => db.rows.size >= early.length + late.length, 'the rest');
    await a.consumer.close();
    await b.consumer.close();

    assert.equal(b.owned.length, 1, `the second instance got one partition: ${b.owned}`);
    assert.deepEqual([...db.rows.values()], Array(early.length + late.length).fill(1), 'each row written once');
    assert.equal(await committedOffset(group, tp(topic, 0)), null, 'nothing committed to Kafka');
    assert.equal(await committedOffset(group, tp(topic, 1)), null, 'nothing committed to Kafka');
  },
  TIMEOUT,
);
