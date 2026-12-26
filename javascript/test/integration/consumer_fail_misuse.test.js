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

// Failure: the application misuses the consumer: two polls at once, calls
// after close(), close() inside a rebalance listener. Each misuse gets a
// clear error, and the consumer is left as it was.

const assert = require('node:assert/strict');

const { ConcurrentModificationError, IllegalStateError } = require('@confluentinc/kafka-javascript');
const {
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

const it = useCaseTests('misuse');

const CONCURRENT = 'KafkaConsumer is not safe for multi-threaded access.';
const CLOSED = 'This consumer has already been closed.';

/**
 * Checks that `e` is IllegalStateError for a closed consumer.
 *
 * @param {unknown} e
 */
function isClosedError(e) {
  assert.ok(e instanceof IllegalStateError, String(e));
  assert.equal(e.message, CLOSED);
  return true;
}

it(
  'two polls at once: the second rejects with ConcurrentModificationError, the first returns, and the consumer reads and commits as before',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    const [first, second] = await Promise.allSettled([consumer.poll(1000), consumer.poll(1000)]);
    assert.equal(first.status, 'fulfilled');
    assert.equal(second.status, 'rejected');
    assert.ok(second.reason instanceof ConcurrentModificationError, String(second.reason));
    assert.equal(second.reason.message, CONCURRENT);

    let read = first.value.count();
    await pollUntil(
      consumer,
      () => read === 5,
      () => void read++,
      'the five records',
    );
    await consumer.commitSync();
    assert.equal(await committedOffset(group, tp(topic)), 5n);
  },
  TIMEOUT,
);

it(
  'calls after close(): each rejects or throws IllegalStateError("This consumer has already been closed."), and close() again returns',
  async () => {
    const topic = await newTopic('orders');
    const consumer = stringConsumer(appConfigs(freshName('group')));
    await consumer.subscribe([topic]);
    await consumer.poll(200);
    await consumer.close();

    await assert.rejects(consumer.poll(100), isClosedError);
    await assert.rejects(consumer.commitSync(), isClosedError);
    await assert.rejects(consumer.subscribe([topic]), isClosedError);
    await assert.rejects(consumer.seek({ partition: tp(topic), offset: 0n }), isClosedError);
    await assert.rejects(consumer.committed([tp(topic)]), isClosedError);
    /** @type {[string, () => unknown][]} */
    const sync = [
      ['assignment', () => consumer.assignment()],
      ['subscription', () => consumer.subscription()],
      ['paused', () => consumer.paused()],
      ['groupMetadata', () => consumer.groupMetadata()],
    ];
    /** @type {string[]} */
    const wrong = [];
    for (const [name, call] of sync) {
      try {
        call();
        wrong.push(`${name}() returned`);
      } catch (e) {
        if (!(e instanceof IllegalStateError) || e.message !== CLOSED) wrong.push(`${name}(): ${e}`);
      }
    }
    assert.deepEqual(wrong, []);
    await consumer.close();
  },
  TIMEOUT,
);

it(
  'close() inside onPartitionsAssigned rejects with ConcurrentModificationError: the poll goes on and returns the records, and close() afterwards closes',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const consumer = stringConsumer(appConfigs(freshName('group')));
    /** @type {unknown[]} */
    const failures = [];
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: async ({ partitions }) => {
          if (partitions.size > 0) await consumer.close().catch((e) => void failures.push(e));
        },
        onPartitionsRevoked: () => {},
      },
    });
    let read = 0;
    await pollUntil(
      consumer,
      () => read === 5,
      () => void read++,
      'the five records',
    );
    assert.equal(failures.length, 1);
    const [failure] = failures;
    assert.ok(failure instanceof ConcurrentModificationError, String(failure));
    assert.equal(failure.message, CONCURRENT);
    await consumer.close();
    await assert.rejects(consumer.poll(100), isClosedError);
  },
  TIMEOUT,
);
