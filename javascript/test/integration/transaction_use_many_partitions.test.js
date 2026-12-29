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

// Use case: an exactly-once application whose output is keyed over many
// partitions, so each transaction touches every one: here each event goes
// to three topics of twenty partitions, sixty partitions a transaction. A
// transaction is all or nothing over all of them: one batch fails after
// its records reached every partition, is aborted and done again, and
// readers at read_committed see each record once, in each partition in
// order. Each transaction leaves a commit or abort marker in every
// partition it touched, so the offsets each partition spends on markers
// grow with the transactions, not with the records. The test also times the
// commits against those of the same records written to one partition: on
// this one broker, a few milliseconds either way.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  produce,
  readPartition,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('many partitions in one transaction');

const TOPICS = 3;
const PARTITIONS = 20;
const BATCH = 60;
const EVENTS = 5 * BATCH;

/** The application: each event to every output topic. */
class FanOut {
  /**
   * @param {{ group: string, input: string, outputs: string[] }} names
   * @param {(i: number) => number} partitionOf the output partition of event `i`
   */
  constructor(names, partitionOf) {
    this.names = names;
    this.partitionOf = partitionOf;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': BATCH }));
    this.producer = transactionalProducer();
    this.done = 0;
    /** @type {number[]} each commitTransaction()'s time */
    this.commitMs = [];
    this.transactions = 0;
    this.aborted = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {{ fail?: boolean }} [options] fail once the batch's records are on the brokers */
  async step({ fail = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      const i = Number(String(record.value).split('-')[1]);
      for (const topic of this.names.outputs) {
        await this.producer.send(
          new ProducerRecord({ topic, partition: this.partitionOf(i), key: record.key, value: String(record.value) }),
        );
      }
    }
    if (fail) {
      await this.producer.flush();
      await this.producer.abortTransaction();
      this.aborted++;
      const [first] = batch;
      assert.ok(first);
      await this.consumer.seek({ partition: tp(first.topic, first.partition), offset: first.offset });
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    const start = Date.now();
    await this.producer.commitTransaction();
    this.commitMs.push(Date.now() - start);
    this.transactions++;
    this.done += batch.count();
  }

  /** @param {number} [failAt] the transaction to fail once */
  async run(failAt = -1) {
    await this.start();
    const deadline = Date.now() + DEADLINE_MS;
    try {
      while (this.done < EVENTS) {
        assert.ok(Date.now() < deadline, `every event within ${DEADLINE_MS / 1000} s`);
        await this.step({ fail: this.transactions === failAt && this.aborted === 0 });
      }
    } finally {
      await this.consumer.close();
      await this.producer.close();
    }
  }
}

/** @param {number[]} ms */
function median(ms) {
  const sorted = [...ms].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
}

it(
  'transactions over 60 partitions in 3 topics, one of them aborted after its records reached every partition and done again: each record once in order, a marker per transaction in each partition, and commits timed against one partition',
  async () => {
    const input = await newTopic('events');
    await produce(input, values('event', EVENTS));
    const outputs = await Promise.all(Array.from({ length: TOPICS }, (_, t) => newTopic(`fan-out-${t}`, PARTITIONS)));
    const wide = new FanOut({ group: freshName('wide'), input, outputs }, (i) => i % PARTITIONS);
    await wide.run(2);

    const narrowOutput = await newTopic('fan-in');
    const narrow = new FanOut({ group: freshName('narrow'), input, outputs: Array(TOPICS).fill(narrowOutput) }, () => 0);
    await narrow.run();

    for (const topic of outputs) {
      const read = await readTopic(topic, 'read_committed', EVENTS);
      for (let p = 0; p < PARTITIONS; p++) {
        assert.deepEqual(
          read.filter((record) => record.partition === p).map((record) => record.value),
          values('event', EVENTS)
            .map(({ value }) => value)
            .filter((_, i) => i % PARTITIONS === p),
          `${topic}-${p}: each record once, in order`,
        );
      }
    }
    // Each partition: its records, those of the aborted attempt, and a
    // marker for each transaction, the aborted one included.
    const perPartition = EVENTS / PARTITIONS;
    const abortedPerPartition = BATCH / PARTITIONS;
    const transactions = wide.transactions + wide.aborted;
    const ends = stringConsumer({ ...clientConfigs(), 'group.protocol': 'consumer', 'isolation.level': 'read_uncommitted' });
    for (const topic of outputs) {
      const partitions = Array.from({ length: PARTITIONS }, (_, p) => tp(topic, p));
      const end = await ends.endOffsets(partitions);
      for (const partition of partitions) {
        const p = partition.partition;
        assert.equal((await readPartition(topic, p)).length, perPartition + abortedPerPartition, `${topic}-${p}: its records`);
        assert.equal(
          end.get(partition),
          BigInt(perPartition + abortedPerPartition + transactions),
          `${topic}-${p}: a marker per transaction`,
        );
      }
    }
    await ends.close();
    console.log(
      `${wide.transactions} transactions over ${TOPICS * PARTITIONS} partitions (and ${wide.aborted} aborted), ${TOPICS * BATCH} records each: commits took ${wide.commitMs.join(', ')} ms (median ${median(wide.commitMs)}); the same records to 1 partition: ${narrow.commitMs.join(', ')} ms (median ${median(narrow.commitMs)}); each partition spends ${transactions} offsets on markers for ${perPartition} records`,
    );
  },
  TIMEOUT,
);
