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

// Use case: a fix to an exactly-once application's logic must apply to
// every record it ever handled, as when a tax rate was wrong, and the team
// deploys it side by side (blue/green): version 2 reads the input from the
// start into an output topic of its own, while version 1 keeps serving its
// readers. Version 2 has a group of its own, so it starts from the earliest
// offset and leaves version 1's offsets alone, and a transactional.id of its
// own, for version 1's would fence version 1. New input keeps arriving for
// both. Version 2 crashes once mid-replay and restarts with its
// transactional.id. Once it has caught up, readers move to its topic, at
// read_committed, and see each record once, with the fix; version 1's
// topic and offsets are as they were.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('replay into a new version');

const PARTITIONS = 2;
const OLD_ORDERS = 40;
const NEW_ORDERS = 20;

/**
 * `count` orders, `order-<n>:<amount>`, from order `from` on, over the
 * partitions in turn.
 *
 * @param {number} from
 * @param {number} count
 */
function orders(from, count) {
  return Array.from({ length: count }, (_, i) => ({ partition: (from + i) % PARTITIONS, value: `order-${from + i}:${100 + from + i}` }));
}

/** A version of the application: each order with its tax, exactly once. */
class Version {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string }} names
   * @param {number} taxRate
   */
  constructor(names, taxRate) {
    this.names = names;
    this.taxRate = taxRate;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.done = 0;
    this.crashed = false;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {{ crash?: boolean }} [options] */
  async step({ crash = false } = {}) {
    const batch = await this.consumer.poll(100);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      const [order, amount] = String(record.value).split(':');
      const tax = (Number(amount) * this.taxRate) / 100;
      await this.producer.send(
        new ProducerRecord({ topic: this.names.output, partition: record.partition, key: order, value: `${order}:${amount}:tax ${tax}` }),
      );
    }
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashed = true;
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Each partition's results in `topic`, at read_committed.
 *
 * @param {string} topic
 * @param {number} expected
 */
async function resultsByPartition(topic, expected) {
  const read = await readTopic(topic, 'read_committed', expected);
  return Array.from({ length: PARTITIONS }, (_, partition) =>
    read.filter((record) => record.partition === partition).map((record) => String(record.value)),
  );
}

/**
 * What a version with `taxRate` makes of the orders, by partition.
 *
 * @param {number} taxRate
 */
function expectedResults(taxRate) {
  const all = orders(0, OLD_ORDERS + NEW_ORDERS);
  return Array.from({ length: PARTITIONS }, (_, partition) =>
    all
      .filter((order) => order.partition === partition)
      .map(({ value }) => {
        const [order, amount] = value.split(':');
        return `${order}:${amount}:tax ${(Number(amount) * taxRate) / 100}`;
      }),
  );
}

it(
  'version 2 replays the input from the start into a topic of its own, with a group and a transactional.id of its own, while version 1 runs on; a crash mid-replay: version 2 ends with each order once, fixed, and version 1 is untouched',
  async () => {
    const input = await newTopic('orders', PARTITIONS);
    const v1Output = await newTopic('orders-taxed-v1', PARTITIONS);
    const v2Output = await newTopic('orders-taxed-v2', PARTITIONS);
    const v1Names = { group: freshName('v1'), transactionalId: freshName('v1'), input, output: v1Output };
    const v2Names = { group: freshName('v2'), transactionalId: freshName('v2'), input, output: v2Output };
    await produce(input, orders(0, OLD_ORDERS));

    const v1 = new Version(v1Names, 10);
    await v1.start();
    const deadline = Date.now() + DEADLINE_MS;
    try {
      while (v1.done < OLD_ORDERS) {
        assert.ok(Date.now() < deadline, `version 1 through the old orders within ${DEADLINE_MS / 1000} s`);
        await v1.step();
      }

      // Version 2 starts beside it, new orders arrive, and version 2 dies
      // once mid-replay.
      let v2 = new Version(v2Names, 20);
      await v2.start();
      await produce(input, orders(OLD_ORDERS, NEW_ORDERS));
      while (v2.done < 20) {
        assert.ok(Date.now() < deadline, `version 2 replaying within ${DEADLINE_MS / 1000} s`);
        await v1.step();
        await v2.step();
      }
      while (!v2.crashed) {
        assert.ok(Date.now() < deadline, `a batch for version 2 to crash in within ${DEADLINE_MS / 1000} s`);
        await v2.step({ crash: true });
      }
      const crashedDone = v2.done;
      v2 = new Version(v2Names, 20);
      await v2.start();
      try {
        while (crashedDone + v2.done < OLD_ORDERS + NEW_ORDERS || v1.done < OLD_ORDERS + NEW_ORDERS) {
          assert.ok(Date.now() < deadline, `both versions through every order within ${DEADLINE_MS / 1000} s`);
          await v1.step();
          await v2.step();
        }
      } finally {
        await v2.close();
      }
    } finally {
      await v1.close();
    }

    // Version 2 has caught up: readers move to its topic.
    for (let p = 0; p < PARTITIONS; p++) {
      const written = BigInt(orders(0, OLD_ORDERS + NEW_ORDERS).filter((order) => order.partition === p).length);
      assert.equal(await committedOffset(v2Names.group, tp(input, p)), written, `version 2 caught up on partition ${p}`);
      assert.equal(await committedOffset(v1Names.group, tp(input, p)), written, `version 1 through partition ${p} on its own`);
    }
    const v2Results = await resultsByPartition(v2Output, OLD_ORDERS + NEW_ORDERS);
    const v1Results = await resultsByPartition(v1Output, OLD_ORDERS + NEW_ORDERS);
    console.log(
      `version 2: ${v2Results.flat().length} results, first ${v2Results[0]?.[0]}; version 1: ${v1Results.flat().length}, first ${v1Results[0]?.[0]}`,
    );
    assert.deepEqual(v2Results, expectedResults(20), 'version 2: each order once, in order, with the fix');
    assert.deepEqual(v1Results, expectedResults(10), 'version 1: each order once, as before');
  },
  TIMEOUT,
);
