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

// Failure: the application's own code throws: its record handler, its
// rebalance listener (or the Promise an async listener returns rejects), or
// its commit callback. The error reaches the application from the call that
// ran the code, and the consumer stays usable.

const assert = require('node:assert/strict');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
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

const it = useCaseTests('app throws');

/**
 * Polls until a poll rejects, and returns the error.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 * @returns {Promise<unknown>}
 */
async function pollUntilRejected(consumer) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    assert.ok(Date.now() < deadline, `no poll rejected within ${DEADLINE_MS / 1000} s`);
    /** @type {number} */
    let count;
    try {
      count = (await consumer.poll(200)).count();
    } catch (e) {
      return e;
    }
    assert.equal(count, 0, 'a record came back before the error');
  }
}

it(
  'a handler that throws on a record: the application seeks back to it and the next poll returns it again; every record handled once, in order',
  async () => {
    const topic = await newTopic('payments');
    await produce(topic, values('payment', 6));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const done = [];
    /** @type {string[]} */
    const errors = [];
    let outage = true;
    /** @param {string} value */
    function handle(value) {
      if (value === 'payment-3' && outage) {
        outage = false;
        throw new Error('payment service unavailable');
      }
      done.push(value);
    }
    const deadline = Date.now() + DEADLINE_MS;
    while (done.length < 6) {
      assert.ok(Date.now() < deadline, `handled ${done} within ${DEADLINE_MS / 1000} s`);
      for (const record of await consumer.poll(200)) {
        try {
          handle(String(record.value));
        } catch (e) {
          errors.push(e instanceof Error ? e.message : String(e));
          // The rest of the batch comes again after the failed record.
          await consumer.seek({ partition: tp(topic, record.partition), offset: record.offset });
          break;
        }
      }
      await consumer.commitSync();
    }
    assert.deepEqual(
      done,
      values('payment', 6).map((r) => r.value),
    );
    assert.deepEqual(errors, ['payment service unavailable']);
    assert.equal(await committedOffset(group, tp(topic)), 6n);
  },
  TIMEOUT,
);

it(
  'onPartitionsAssigned throws: the poll rejects with KafkaError("User rebalance callback throws an error") whose cause is the very error, and later polls read the partition',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const consumer = stringConsumer(appConfigs(freshName('group')));
    const boom = new Error('cache warm-up failed');
    let calls = 0;
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => {
          if (partitions.size > 0 && calls++ === 0) throw boom;
        },
        onPartitionsRevoked: () => {},
      },
    });
    const failure = await pollUntilRejected(consumer);
    assert.ok(failure instanceof KafkaError, String(failure));
    assert.equal(failure.message, 'User rebalance callback throws an error');
    assert.equal(failure.cause, boom);

    /** @type {string[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length === 5,
      (record) => void read.push(String(record.value)),
      'the records after the failed listener',
    );
    assert.deepEqual(
      read,
      values('order', 5).map((r) => r.value),
    );
    assert.deepEqual([...consumer.assignment()].map(String), [`${topic}-0`]);
  },
  TIMEOUT,
);

it(
  'an async onPartitionsRevoked rejects at unsubscribe(): unsubscribe() rejects with KafkaError whose cause is the rejection, and the consumer subscribes and reads again',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    const flushFailed = new Error('flush to the warehouse failed');
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: () => {},
        onPartitionsRevoked: async ({ partitions }) => {
          if (partitions.size > 0) throw flushFailed;
        },
      },
    });
    let read = 0;
    await pollUntil(
      consumer,
      () => read === 5,
      () => void read++,
      'the five records',
    );
    await assert.rejects(consumer.unsubscribe(), (/** @type {unknown} */ e) => {
      assert.ok(e instanceof KafkaError, String(e));
      assert.equal(e.message, 'User rebalance callback throws an error');
      assert.equal(e.cause, flushFailed);
      return true;
    });
    assert.equal(consumer.assignment().size, 0);

    await consumer.subscribe([topic]);
    let again = 0;
    await pollUntil(
      consumer,
      () => again === 5,
      () => void again++,
      'the records again, nothing having been committed',
    );
  },
  TIMEOUT,
);

it(
  'a commit callback that throws: the next commitSync() rejects with the very error, and the one after commits',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 3));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    let read = 0;
    await pollUntil(
      consumer,
      () => read === 3,
      () => void read++,
      'the three records',
    );
    const auditDown = new Error('audit log unavailable');
    await consumer.commitAsync(() => {
      throw auditDown;
    });
    await assert.rejects(consumer.commitSync(), (/** @type {unknown} */ e) => {
      assert.equal(e, auditDown);
      return true;
    });
    await consumer.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 3n);
    assert.equal((await consumer.poll(200)).count(), 0);
  },
  TIMEOUT,
);
