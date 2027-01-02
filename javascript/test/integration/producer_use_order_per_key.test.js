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

// Use case: the events of one order (created, paid, packed, shipped) must be
// read in the order they happened, so the application keys each event by its
// order id: one key goes to one partition, and a partition keeps the order it
// was written in. The producer keeps that order through retries. Here the
// broker refuses six produce requests, as a broker does while a partition's
// leadership moves (NOT_LEADER_OR_FOLLOWER), while later batches are on their
// way; the producer, idempotent by default, retries in sequence, and each
// order's events land once, in order. The application awaits each send()
// before the next, which is what orders them: sends not awaited one by one
// have no order between them (README, "Ordering is the caller's"). The
// refusals come once the producer has written to every partition. A broker
// takes any batch as the first one of a producer that it does not know, so if
// it refuses a new producer's first batch and accepts the second, the first
// no longer fits, and its records fail after delivery.timeout.ms. Java's
// producer does the same.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  freshName,
  metricValue,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withFailingRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Delivery */

useCaseTests('order per key');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the order per key use-case test that makes the broker refuse writes: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

const STEPS = ['created', 'paid', 'packed', 'shipped'];
const PARTITIONS = 4;

withInjector(
  "the broker refuses six produce requests: the producer retries them, and each order's events land once, in one partition, in the order they happened",
  async () => {
    const topic = await newTopic('order-events', PARTITIONS);
    const clientId = freshName('orders-app');
    const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId });
    const orders = Array.from({ length: 50 }, (_, i) => `order-${i}`);
    /** @type {Delivery[]} */
    const deliveries = [];
    // The orders' events come interleaved, each order's in step order: one
    // step of every order, then, a little later, the next step.
    /** @param {string} step */
    const send = async (step) => {
      for (const order of orders)
        deliveries.push(await producer.send(new ProducerRecord({ topic, key: order, value: `${order}:${step}` })));
    };
    await send('created');
    await producer.flush();
    await withFailingRequests({ handler: 'handleProduceRequest', clientId, count: 6, error: 'NOT_LEADER_OR_FOLLOWER' }, async () => {
      for (const step of STEPS.slice(1)) {
        await send(step);
        await sleep(20);
      }
      await producer.flush();
    });
    await Promise.all(deliveries.map((delivery) => delivery.get()));
    const retries = metricValue(producer, 'record-retry-total', 'producer-metrics');
    assert.ok(retries !== null && retries > 0, `record-retry-total ${retries}: the broker refused no write`);
    await producer.close();

    const stored = await Promise.all(Array.from({ length: PARTITIONS }, (_, partition) => readPartition(topic, partition)));
    assert.equal(stored.flat().length, orders.length * STEPS.length, 'each event once');
    for (const order of orders) {
      const holding = stored.filter((records) => records.some(({ key }) => key === order));
      assert.equal(holding.length, 1, `${order}'s events are in ${holding.length} partitions`);
      assert.deepEqual(
        holding[0].filter(({ key }) => key === order).map(({ value }) => value),
        STEPS.map((step) => `${order}:${step}`),
      );
    }
  },
  TIMEOUT,
);
