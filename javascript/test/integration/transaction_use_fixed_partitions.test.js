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

// Use case: each worker of an exactly-once application owns fixed
// partitions, as the pods of a Kubernetes StatefulSet are given theirs by
// ordinal: worker 0 reads partitions 0 and 1, worker 1 partitions 2 and 3,
// with assign(), so no rebalance ever moves them. The consumers still name a
// group, which keeps the offsets each worker sends in its transactions and
// where a worker starts. An assign-only consumer's groupMetadata() has no
// generation or member (-1 and ''), so the group cannot tell a stale worker
// from a live one; the transactional.id, one per worker from its ordinal,
// does. When worker 0 hangs mid-transaction and a replacement starts with
// its id, the replacement's initTransactions() aborts the open transaction
// and fences the hung worker, whose commit fails with ProducerFencedError
// when it wakes up. Readers at read_committed see each result once, in order
// in each partition.

const assert = require('node:assert/strict');

const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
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
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} Batch */

const it = useCaseTests('fixed partitions');

const PER_PARTITION = 10;

/** A worker, which owns the two partitions of its ordinal. */
class Worker {
  /**
   * @param {{ app: string, group: string, input: string, output: string }} names
   * @param {number} ordinal
   */
  constructor(names, ordinal) {
    this.names = names;
    this.partitions = [2 * ordinal, 2 * ordinal + 1].map((partition) => tp(names.input, partition));
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 5 }));
    this.producer = transactionalProducer({ 'transactional.id': `${names.app}-worker-${ordinal}` });
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.assign(this.partitions);
  }

  /**
   * Reads the next batch and sends its results in a new transaction, which
   * it leaves open.
   *
   * @returns {Promise<Batch>}
   */
  async beginBatch() {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const record of batch) {
      await this.producer.send(
        new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
      );
    }
    await this.producer.flush();
    return batch;
  }

  /** @param {Batch} batch */
  async commitBatch(batch) {
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  /** @param {number} count */
  async runUntilDone(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.done < count) {
      assert.ok(Date.now() < deadline, `${count} results within ${DEADLINE_MS / 1000} s`);
      await this.commitBatch(await this.beginBatch());
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'workers that assign() their partitions by ordinal: the replacement of a hung worker fences it through the transactional.id of its ordinal, the hung commit fails with ProducerFencedError, and each result is committed once, in order',
  async () => {
    const input = await newTopic('jobs', 4);
    const output = await newTopic('jobs-done', 4);
    await produce(
      input,
      [0, 1, 2, 3].flatMap((partition) => values(`job-${partition}`, PER_PARTITION, partition)),
    );
    const names = { app: freshName('app'), group: freshName('group'), input, output };

    const hung = new Worker(names, 0);
    const other = new Worker(names, 1);
    const replacement = new Worker(names, 0);
    try {
      await hung.start();
      await other.start();
      const metadata = hung.consumer.groupMetadata();
      assert.deepEqual([metadata.groupId(), metadata.generationId(), metadata.memberId()], [names.group, -1, '']);

      await hung.runUntilDone(5);
      await other.runUntilDone(5);
      // Worker 0 hangs with a transaction open, its results on the brokers.
      const stuck = await hung.beginBatch();

      await replacement.start();
      await replacement.runUntilDone(2 * PER_PARTITION - hung.done);
      await other.runUntilDone(2 * PER_PARTITION);

      // The hung worker wakes up and commits.
      /** @type {unknown} */
      let failure = null;
      await hung.commitBatch(stuck).catch((e) => void (failure = e));
      assert.ok(failure instanceof ProducerFencedError, `the hung worker's commit failed with ${failure}`);
    } finally {
      await hung.close();
      await other.close();
      await replacement.close();
    }

    const read = await readTopic(output, 'read_committed', 4 * PER_PARTITION);
    for (let partition = 0; partition < 4; partition++) {
      assert.deepEqual(
        read.filter((record) => record.partition === partition).map((record) => record.value),
        values(`job-${partition}`, PER_PARTITION, partition).map(({ value }) => `${value}-done`),
        `partition ${partition}: each result once, in order`,
      );
      assert.equal(await committedOffset(names.group, tp(input, partition)), BigInt(PER_PARTITION));
    }
  },
  TIMEOUT,
);
