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

// Use case: an exactly-once application keeps one transaction open over
// several polls and commits it on a timer, every 200 ms here, as Kafka
// Streams does (commit.interval.ms, 100 ms under exactly-once), rather than
// once a poll. With input arriving a record at a time, a poll returns a
// record or two, and a transaction a poll would cost its round trips and a
// commit marker in every partition it wrote for each record or two; on a
// timer one transaction gathers every poll of the interval, and the offsets
// it sends are the newest of each partition. Readers at read_committed see
// the results at the commit, so the interval is the delay they get. A crash
// loses the open transaction, several polls' worth: the next instance, with
// the same transactional.id, starts from the last commit and does those
// polls again, and readers see each result once, in order in each partition.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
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

const it = useCaseTests('commit interval');

const PARTITIONS = 3;
/** Input records, a record every 10 ms. */
const TOTAL = 300;
const COMMIT_INTERVAL_MS = 200;

/**
 * Writes `TOTAL` records to `topic` a record at a time, a partition after the
 * other, as input arriving steadily.
 *
 * @param {string} topic
 */
async function writeSteadily(topic) {
  const producer = stringProducer({ ...clientConfigs(), acks: 'all' });
  try {
    for (let i = 0; i < TOTAL; i++) {
      const partition = i % PARTITIONS;
      await producer.send(
        new ProducerRecord({ topic, partition, key: `key-${partition}`, value: `in-${partition}-${Math.floor(i / PARTITIONS)}` }),
      );
      await sleep(10);
    }
    await producer.flush();
  } finally {
    await producer.close();
  }
}

/** An instance of the application. */
class Transformer {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string }} names
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /**
     * Each partition's next offset in the open transaction.
     *
     * @type {TopicPartitionMap<OffsetAndMetadata>}
     */
    this.offsets = new TopicPartitionMap();
    /** When the open transaction began, or null with none open. */
    this.openSince = /** @type {number | null} */ (null);
    this.pollsInTransaction = 0;
    this.pending = 0;
    /** Polls that returned records. */
    this.polls = 0;
    this.transactions = 0;
    /** Results committed. */
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** Polls once, sends the batch's results in the open transaction, and commits it once the interval is up. */
  async step() {
    const batch = await this.consumer.poll(50);
    if (!batch.isEmpty()) {
      if (this.openSince === null) {
        await this.producer.beginTransaction();
        this.openSince = Date.now();
        this.pollsInTransaction = 0;
        this.pending = 0;
      }
      for (const record of batch) {
        await this.producer.send(
          new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
        );
      }
      for (const [partition, offset] of batch.nextOffsets()) this.offsets.set(partition, offset);
      this.polls++;
      this.pollsInTransaction++;
      this.pending += batch.count();
    }
    if (this.openSince !== null && Date.now() - this.openSince >= COMMIT_INTERVAL_MS) await this.commit();
  }

  async commit() {
    await this.producer.sendOffsetsToTransaction({ offsets: this.offsets, groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.transactions++;
    this.done += this.pending;
    this.openSince = null;
    this.offsets = new TopicPartitionMap();
  }

  /** Dies with a transaction open, its results already on the brokers. */
  async crash() {
    await this.producer.flush();
    await this.producer.close({ timeout: 0 });
    await this.consumer.close();
  }

  async close() {
    if (this.openSince !== null) await this.commit();
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'a transaction committed every 200 ms over the polls of the interval: far fewer transactions than polls, and after a crash mid-transaction each result once, in order in each partition',
  async () => {
    const input = await newTopic('readings', PARTITIONS);
    const output = await newTopic('readings-done', PARTITIONS);
    const names = { group: freshName('group'), transactionalId: freshName('transformer-0'), input, output };
    const writing = writeSteadily(input);

    const crashed = new Transformer(names);
    await crashed.start();
    // It runs until three transactions are committed and the open one has
    // results from more than one poll.
    while (!(crashed.transactions >= 3 && crashed.openSince !== null && crashed.pollsInTransaction >= 2)) await crashed.step();
    const lost = { polls: crashed.pollsInTransaction, results: crashed.pending };
    await crashed.crash();

    const restarted = new Transformer(names);
    try {
      await restarted.start();
      while (crashed.done + restarted.done < TOTAL) await restarted.step();
    } finally {
      await writing;
      await restarted.close();
    }

    const polls = crashed.polls + restarted.polls;
    const transactions = crashed.transactions + restarted.transactions;
    console.log(
      `${polls} polls with records, ${transactions} transactions committed; the crash lost a transaction of ${lost.polls} polls, ${lost.results} results`,
    );
    assert.ok(polls >= 3 * transactions, `${polls} polls, ${transactions} transactions`);

    const read = await readTopic(output, 'read_committed', TOTAL);
    for (let partition = 0; partition < PARTITIONS; partition++) {
      assert.deepEqual(
        read.filter((record) => record.partition === partition).map((record) => record.value),
        Array.from({ length: TOTAL / PARTITIONS }, (_, i) => `in-${partition}-${i}-done`),
        `partition ${partition}: each result once, in order`,
      );
      assert.equal(await committedOffset(names.group, tp(input, partition)), BigInt(TOTAL / PARTITIONS));
    }
  },
  TIMEOUT,
);
