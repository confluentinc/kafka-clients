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

// Failure: an instance of an exactly-once application (read, transform,
// write the results and the consumed offsets in one transaction) gets stuck
// in a batch, here for longer than max.poll.interval.ms, so the group gives
// its partition to another instance, which handles the same records and
// commits. When the stuck one, the zombie, carries on, it must not commit
// too. Where each instance has a transactional.id of its own, the group
// fences it: sendOffsetsToTransaction, given the consumer's group
// metadata, fails with CommitFailedError, and the zombie aborts. Where an
// instance keeps its transactional.id across restarts, the new instance's
// initTransactions() fences the old producer and aborts its open
// transaction, and the zombie's next call fails with ProducerFencedError.
// Either way, read_committed readers of the output see each result once.

const assert = require('node:assert/strict');

const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CommitFailedError } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} Batch */

const it = useCaseTests('zombie exactly once');

/** The stuck instance's max.poll.interval.ms. */
const MAX_POLL_INTERVAL_MS = 3000;

/** An instance of the application: a read_committed consumer and a transactional producer. */
class Instance {
  /**
   * @param {string} group
   * @param {string} transactionalId
   * @param {string} output
   * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} [extra]
   */
  constructor(group, transactionalId, output, extra = {}) {
    this.output = output;
    this.consumer = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed', ...extra }));
    this.producer = new KafkaProducer({
      configs: { ...clientConfigs(), 'transactional.id': transactionalId },
      keySerializer: new StringSerializer(),
      valueSerializer: new StringSerializer(),
    });
  }

  /** @param {string} input */
  async start(input) {
    await this.producer.initTransactions();
    await this.consumer.subscribe([input]);
  }

  /**
   * Begins a transaction and writes the batch's results into it.
   *
   * @param {Batch} batch
   */
  async transform(batch) {
    await this.producer.beginTransaction();
    for (const record of batch) {
      await this.producer.send(
        new ProducerRecord({ topic: this.output, partition: 0, key: null, value: String(record.value).toUpperCase() }),
      );
    }
    await this.producer.flush();
  }

  /**
   * Adds the batch's offsets to the transaction and commits it.
   *
   * @param {Batch} batch
   */
  async commit(batch) {
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
  }

  /**
   * Transforms and commits batches until `count` records are done.
   *
   * @param {number} count
   */
  async run(count) {
    let done = 0;
    const deadline = Date.now() + DEADLINE_MS;
    while (done < count) {
      assert.ok(Date.now() < deadline, `${done} of ${count} within ${DEADLINE_MS / 1000} s`);
      const batch = await nextBatch(this.consumer);
      await this.transform(batch);
      await this.commit(batch);
      done += batch.count();
    }
  }
}

/**
 * Every value of `topic` a reader at `isolation` reads, once it has read
 * `expected` of them and nothing more comes for two seconds.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @param {number} expected
 */
async function readAll(topic, isolation, expected) {
  const reader = stringConsumer(appConfigs(freshName('reader'), { 'isolation.level': isolation }));
  try {
    await reader.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      reader,
      () => read.length >= expected,
      (record) => void read.push(String(record.value)),
      `${expected} records at ${isolation}`,
    );
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) for (const record of await reader.poll(200)) read.push(String(record.value));
    return read;
  } finally {
    await reader.close();
  }
}

it(
  'each instance with a transactional.id of its own: the zombie, back after another instance handled its batch, fails in sendOffsetsToTransaction with CommitFailedError and aborts; each result committed once',
  async () => {
    const input = await newTopic('in');
    const output = await newTopic('out');
    await produce(input, values('order', 10));
    const group = freshName('group');
    const zombie = new Instance(group, freshName('txn-a'), output, { 'max.poll.interval.ms': MAX_POLL_INTERVAL_MS });
    await zombie.start(input);
    const stuck = await nextBatch(zombie.consumer);
    await zombie.transform(stuck);

    // The batch takes longer than max.poll.interval.ms: the consumer leaves
    // the group, and another instance takes the partition.
    const other = new Instance(group, freshName('txn-b'), output);
    await other.start(input);
    await other.run(10);

    const failure = await zombie.commit(stuck).then(
      () => null,
      (/** @type {unknown} */ e) => e,
    );
    await zombie.producer.abortTransaction();
    await zombie.producer.close();
    await zombie.consumer.close();
    await other.producer.close();
    await other.consumer.close();

    assert.equal(stuck.count(), 10);
    assert.ok(failure instanceof CommitFailedError, `the zombie's commit failed with ${failure}`);
    assert.equal(
      failure.message,
      'Transaction offset Commit failed due to consumer group metadata mismatch: The coordinator is not aware of this member.',
    );
    const expected = values('order', 10).map((r) => String(r.value).toUpperCase());
    assert.deepEqual(await readAll(output, 'read_committed', 10), expected, 'each result once');
    assert.equal((await readAll(output, 'read_uncommitted', 20)).length, 20, "the zombie's aborted results are in the log");
    assert.equal(await committedOffset(group, tp(input)), 10n);
  },
  TIMEOUT,
);

it(
  "an instance restarted with the same transactional.id: its initTransactions() fences the zombie and aborts the zombie's open transaction, the zombie's next call fails with ProducerFencedError; each result committed once",
  async () => {
    const input = await newTopic('in');
    const output = await newTopic('out');
    await produce(input, values('order', 10));
    const group = freshName('group');
    const transactionalId = freshName('txn');
    const zombie = new Instance(group, transactionalId, output, { 'max.poll.interval.ms': MAX_POLL_INTERVAL_MS });
    await zombie.start(input);
    const stuck = await nextBatch(zombie.consumer);
    await zombie.transform(stuck);

    // Restarted elsewhere while this one is stuck.
    const restarted = new Instance(group, transactionalId, output);
    await restarted.start(input);
    await restarted.run(10);

    const failure = await zombie.commit(stuck).then(
      () => null,
      (/** @type {unknown} */ e) => e,
    );
    await zombie.producer.close();
    await zombie.consumer.close();
    await restarted.producer.close();
    await restarted.consumer.close();

    assert.equal(stuck.count(), 10);
    assert.ok(failure instanceof ProducerFencedError, `the zombie's commit failed with ${failure}`);
    assert.equal(failure.message, 'There is a newer producer with the same transactionalId which fences the current one.');
    const expected = values('order', 10).map((r) => String(r.value).toUpperCase());
    assert.deepEqual(await readAll(output, 'read_committed', 10), expected, 'each result once');
    assert.equal((await readAll(output, 'read_uncommitted', 20)).length, 20, "the zombie's aborted results are in the log");
    assert.equal(await committedOffset(group, tp(input)), 10n);
  },
  TIMEOUT,
);
