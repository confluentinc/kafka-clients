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

// Use case: an application replaces its producer while it runs, as when its
// password is rotated or its settings change, without a restart: it makes a
// new producer, sends through it from then on, and closes the old one, whose
// close() sends every record it still holds, so nothing is lost. To keep
// each key's order too, the application holds its sends while the swap
// takes place, flushes the old producer, and only then sends through the new
// one: every key's events land in order. Two producers keep no order between
// them, so sending through the new producer at once, while the old one's
// last records are still on their way (here the broker holds the old
// producer's produce requests for 500 ms, as a slow broker or a retry
// would), lands newer events of a key before its older ones; still, no
// record is lost.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */
/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Future */

useCaseTests('swap producer');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the swap-producer use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const KEYS = 30;
const EVENTS = 300;
const PARTITIONS = 3;

/** The application's sending side: its current producer, which it can replace while it runs. */
class Sender {
  /** @param {Producer} producer */
  constructor(producer) {
    this.current = producer;
    /** @type {Promise<void> | null} */
    this.swapping = null;
  }

  /** @param {ProducerRecord<string, string>} record */
  async send(record) {
    while (this.swapping) await this.swapping;
    return this.current.send(record);
  }

  /**
   * Replaces the producer with `next`, and closes the old one. With `careful`,
   * sends wait while the old producer flushes, so each key's order holds.
   *
   * @param {Producer} next
   * @param {boolean} careful
   */
  async swap(next, careful) {
    const old = this.current;
    if (careful) {
      this.swapping = old.flush();
      await this.swapping;
      this.swapping = null;
    }
    this.current = next;
    await old.close();
  }
}

/**
 * Sends EVENTS events over KEYS keys through `sender`, swapping in `next`
 * halfway, then reads the topic back: how many records it holds, and the keys
 * whose events are out of order.
 *
 * @param {boolean} careful
 */
async function sendWithSwap(careful) {
  const topic = await newTopic('swap', PARTITIONS);
  const old = stringProducer({ ...clientConfigs(), 'client.id': 'before-swap' });
  const next = stringProducer({ ...clientConfigs(), 'client.id': 'after-swap' });
  await old.partitionsFor(topic);
  await next.partitionsFor(topic);
  const sender = new Sender(old);
  await withSlowRequests({ handler: 'handleProduceRequest', clientId: 'before-swap', count: 1000, delayMs: 500 }, async () => {
    /** @type {Future[]} */
    const futures = [];
    /** @type {Promise<void> | null} */
    let swapped = null;
    for (let i = 0; i < EVENTS; i++) {
      if (i === EVENTS / 2) swapped = sender.swap(next, careful);
      const key = `order-${i % KEYS}`;
      futures.push(await sender.send(new ProducerRecord({ topic, key, value: String(Math.floor(i / KEYS)) })));
    }
    await swapped;
    for (const future of futures) await future.get();
  });
  await next.close();

  /** @type {Map<string, number[]>} */
  const byKey = new Map();
  let stored = 0;
  for (let partition = 0; partition < PARTITIONS; partition++) {
    for (const { key, value } of await readPartition(topic, partition)) {
      byKey.set(String(key), [...(byKey.get(String(key)) ?? []), Number(value)]);
      stored++;
    }
  }
  const outOfOrder = [...byKey]
    .filter(([, order]) => order.some((n, i) => i > 0 && n < /** @type {number} */ (order[i - 1])))
    .map(([key]) => key);
  return { stored, outOfOrder };
}

it(
  "swapped carefully, holding sends while the old producer flushes: nothing is lost, and every key's events are in order",
  async () => {
    const { stored, outOfOrder } = await sendWithSwap(true);
    assert.equal(stored, EVENTS, 'every event once');
    assert.deepEqual(outOfOrder, [], 'keys with events out of order');
  },
  TIMEOUT,
);

it(
  "swapped at once while the old producer's last records are still on their way: nothing is lost, and keys' newer events land before their older ones",
  async () => {
    const { stored, outOfOrder } = await sendWithSwap(false);
    assert.equal(stored, EVENTS, 'every event once');
    assert.ok(outOfOrder.length > 0, 'no key has its events out of order');
    console.log(`keys with events out of order after a swap at once: ${outOfOrder.length} of ${KEYS}`);
  },
  TIMEOUT,
);
