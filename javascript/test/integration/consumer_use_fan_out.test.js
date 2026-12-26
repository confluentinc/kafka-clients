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

// Use case: several services read the same topic, each for its own purpose,
// here billing and analytics, each with a group of its own. Each gets every
// record and keeps its own progress: while one is stopped the other reads on,
// and when the stopped one comes back it goes on from its own commit.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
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

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('fan-out');

/**
 * The values `handled` holds for each partition, in the order handled; each
 * entry is `partition:value`.
 *
 * @param {string[]} handled
 */
function byPartition(handled) {
  /** @type {Record<string, string[]>} */
  const partitions = {};
  for (const entry of handled) {
    const [partition, value] = entry.split(':');
    (partitions[partition] ??= []).push(value);
  }
  return partitions;
}

it(
  'two groups read the same topic: each gets every record once, in order within each partition; the one stopped mid-way does not hold the other up, and goes on from its own commit',
  async () => {
    const topic = await newTopic('orders', 2);
    await produce(topic, [...values('a', 5, 0), ...values('b', 5, 1)]);
    const billingGroup = freshName('billing');
    const analyticsGroup = freshName('analytics');
    /** @type {string[]} */
    const billed = [];
    /** @type {string[]} */
    const analysed = [];
    /** @param {string[]} into */
    const handler = (into) => (/** @type {StringRecord} */ record) => void into.push(`${record.partition}:${record.value}`);

    const billing = stringConsumer(appConfigs(billingGroup));
    await billing.subscribe([topic]);
    await pollUntil(billing, () => billed.length >= 10, handler(billed), 'billing reading the first ten');
    await billing.commitSync();

    // Analytics handles one small batch, commits it and stops.
    const analytics = stringConsumer(appConfigs(analyticsGroup, { 'max.poll.records': 3 }));
    await analytics.subscribe([topic]);
    for (const record of await nextBatch(analytics)) handler(analysed)(record);
    await analytics.commitSync();
    await analytics.close();
    const handledBeforeStop = analysed.length;
    assert.ok(handledBeforeStop > 0 && handledBeforeStop <= 3, `analytics handled ${handledBeforeStop} records before it stopped`);

    // While analytics is stopped, more records come, and billing reads them.
    await produce(topic, [...values('c', 5, 0), ...values('d', 5, 1)]);
    await pollUntil(billing, () => billed.length >= 20, handler(billed), 'billing reading the next ten');
    await billing.commitSync();
    await billing.close();

    // Analytics comes back and goes on from its own commit.
    const back = stringConsumer(appConfigs(analyticsGroup));
    await back.subscribe([topic]);
    await pollUntil(back, () => analysed.length >= 20, handler(analysed), 'analytics catching up');
    await back.commitSync();

    const expected = {
      0: [...values('a', 5), ...values('c', 5)].map((record) => String(record.value)),
      1: [...values('b', 5), ...values('d', 5)].map((record) => String(record.value)),
    };
    assert.deepEqual(byPartition(billed), expected, 'billing: every record once, in order within each partition');
    assert.deepEqual(byPartition(analysed), expected, 'analytics: every record once, none it had committed again');
    for (const partition of [0, 1]) {
      assert.equal(await committedOffset(billingGroup, tp(topic, partition)), 10n);
      assert.equal(await committedOffset(analyticsGroup, tp(topic, partition)), 10n);
    }
  },
  TIMEOUT,
);
