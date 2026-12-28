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

// Use case: an exactly-once application (read a batch, write its results and
// its offsets in one transaction) scales out from one instance to three when
// load grows, and back to one when it falls, as an autoscaler does. Each
// instance has a consumer in the group and a transactional producer with a
// transactional.id of its own; the group moves partitions between them as
// they come and go. An instance stops cleanly: it finishes the transaction
// it is in and closes. A transaction that fails, as one may while its
// partitions move, is aborted and its batch read again from the committed
// offsets. Readers at read_committed see each input's result exactly once,
// in each partition's order.

const assert = require('node:assert/strict');

const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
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
  values,
  waitUntil,
} = require('./_use_cases');

const it = useCaseTests('scaling exactly once');

const PARTITIONS = 3;
const PER_PARTITION = 150;
/** The time each batch's work takes, so that the instances come and go mid-stream. */
const WORK_MS = 250;

/** An instance of the application. */
class Instance {
  /**
   * @param {string} group
   * @param {string} input
   * @param {string} output
   */
  constructor(group, input, output) {
    this.input = input;
    this.output = output;
    this.consumer = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
    this.producer = transactionalProducer();
    this.committed = 0;
    this.aborted = 0;
    this.stopping = false;
    /** @type {unknown} what stopped the loop, if anything did */
    this.failure = null;
    /** @type {Promise<void>} */
    this.running = Promise.resolve();
    /** @type {Promise<void> | null} */
    this.stopped = null;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.input]);
    this.running = this.loop().catch((e) => {
      this.failure = e;
    });
  }

  async loop() {
    while (!this.stopping) {
      const batch = await this.consumer.poll(200);
      if (batch.isEmpty()) continue;
      await this.producer.beginTransaction();
      try {
        for (const record of batch) {
          await this.producer.send(
            new ProducerRecord({
              topic: this.output,
              partition: record.partition,
              key: record.key,
              value: String(record.value).toUpperCase(),
            }),
          );
        }
        await sleep(WORK_MS);
        await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
        await this.producer.commitTransaction();
        this.committed += batch.count();
      } catch (e) {
        // Fatal: another producer has this transactional.id.
        if (e instanceof ProducerFencedError) throw e;
        console.log(`aborting a batch of ${batch.count()}: ${e}`);
        await this.producer.abortTransaction();
        this.aborted += batch.count();
        for (const partition of batch.partitions()) {
          const first = batch.records(partition)[0];
          assert.ok(first);
          await this.consumer.seek({ partition, offset: first.offset });
        }
      }
    }
  }

  /** Finishes the transaction in progress, if any, and closes, once. */
  stop() {
    this.stopped ??= (async () => {
      this.stopping = true;
      await this.running;
      await this.consumer.close();
      await this.producer.close();
    })();
    return this.stopped;
  }
}

/**
 * Whether `holds()` holds, once no instance of `instances` has failed: the
 * first failure is thrown.
 *
 * @param {Instance[]} instances
 * @param {() => boolean} holds
 */
function healthy(instances, holds) {
  for (const instance of instances) if (instance.failure) throw instance.failure;
  return holds();
}

it(
  'input arriving steadily while one instance becomes three, then one again: each input has one result at read_committed, in its partition order, and the instances that came and went did part of the work',
  async () => {
    const input = await newTopic('in', PARTITIONS);
    const output = await newTopic('out', PARTITIONS);
    const total = PARTITIONS * PER_PARTITION;
    const group = freshName('group');
    const first = new Instance(group, input, output);
    const others = [new Instance(group, input, output), new Instance(group, input, output)];
    const all = [first, ...others];
    const done = () => all.reduce((sum, instance) => sum + instance.committed, 0);

    // The input arrives at 50 records a second over the three partitions,
    // more than one instance handles.
    const source = stringProducer(clientConfigs());
    const writing = (async () => {
      for (let i = 0; i < PER_PARTITION; i++) {
        for (let partition = 0; partition < PARTITIONS; partition++) {
          await source.send(new ProducerRecord({ topic: input, partition, key: null, value: `p${partition}-${i}` }));
        }
        await sleep(60);
      }
      await source.flush();
    })();
    try {
      await first.start();
      await waitUntil(() => healthy(all, () => first.committed >= 20), 'the first instance committing 20 records');

      // Load grows: two more instances join, and the group shares the
      // partitions among the three.
      for (const instance of others) await instance.start();
      await waitUntil(
        () => healthy(all, () => others.every((instance) => instance.committed >= 20)),
        'the new instances doing part of the work',
      );

      // Load falls: the two stop, and the first takes their partitions back.
      for (const instance of others) await instance.stop();
      await writing;
      await waitUntil(() => healthy(all, () => done() >= total), `${total} records done`);
    } finally {
      await writing;
      await source.close();
      for (const instance of all) await instance.stop();
    }
    console.log(
      `committed ${all.map((instance) => instance.committed).join(' + ')} records, aborted ${all.map((instance) => instance.aborted).join(' + ')}`,
    );

    for (const instance of all) assert.equal(instance.failure, null);
    assert.equal(done(), total, 'the instances committed each record once between them');
    const results = await readTopic(output, 'read_committed', total);
    for (let partition = 0; partition < PARTITIONS; partition++) {
      assert.deepEqual(
        results.filter((record) => record.partition === partition).map((record) => record.value),
        values(`P${partition}`, PER_PARTITION).map((record) => record.value),
        `partition ${partition}: each result once, in order`,
      );
      assert.equal(await committedOffset(group, tp(input, partition)), BigInt(PER_PARTITION));
    }
  },
  TIMEOUT,
);
