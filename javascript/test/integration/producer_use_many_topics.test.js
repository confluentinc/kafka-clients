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

// Use case: one producer writes to many topics, routing each event to the
// topic of its type (or of its tenant). Each topic gets exactly its own
// events, and each key's events keep their order within their topic. A
// route to a topic that does not exist, such as a typo in the routing table,
// fails only its own records, each after max.block.ms, with TimeoutError
// "Topic <name> not present in metadata after <ms> ms.", since each send()
// to it waits that long for the topic's metadata. A router that awaits each
// send() before the next is held up that long at every such record, so the
// events of every other topic wait too; one that sends without waiting on
// each send() keeps the other topics' events flowing, and finds the bad route
// from the failed futures. (Java's send() blocks the calling thread the same
// way.)

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  freshName,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Future */

const it = useCaseTests('many topics');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the bad-route use-case test: ${SKIP_CLUSTER}`);

const TYPES = [
  'order-created',
  'order-paid',
  'order-shipped',
  'payment-refunded',
  'customer-updated',
  'cart-abandoned',
  'review-posted',
  'stock-changed',
];
const EVENTS = 2000;
const PARTITIONS = 3;
const MAX_BLOCK_MS = 2000;

it(
  "one producer routes 2,000 events to eight topics by type: each topic holds exactly its type's events, each key's in order",
  async () => {
    /** @type {Map<string, string>} */
    const routes = new Map();
    for (const type of TYPES) routes.set(type, await newTopic(type, PARTITIONS));
    const producer = stringProducer(clientConfigs());
    const futures = [];
    for (let i = 0; i < EVENTS; i++) {
      const type = /** @type {string} */ (TYPES[i % TYPES.length]);
      const record = new ProducerRecord({
        topic: /** @type {string} */ (routes.get(type)),
        key: `customer-${i % 50}`,
        value: `${type}:${i}`,
      });
      futures.push(await producer.send(record));
    }
    for (const future of futures) await future.get();
    await producer.close();

    for (const [type, topic] of routes) {
      /** @type {Map<string, number[]>} */
      const byKey = new Map();
      let count = 0;
      for (let partition = 0; partition < PARTITIONS; partition++) {
        for (const { key, value } of await readPartition(topic, partition)) {
          const [storedType, i] = String(value).split(':');
          assert.equal(storedType, type, `${topic} holds only ${type} events`);
          byKey.set(String(key), [...(byKey.get(String(key)) ?? []), Number(i)]);
          count++;
        }
      }
      assert.equal(count, EVENTS / TYPES.length, `${type}'s events, each once`);
      for (const [key, order] of byKey)
        assert.deepEqual(
          order,
          [...order].sort((a, b) => a - b),
          `${key}'s ${type} events in order`,
        );
    }
  },
  TIMEOUT,
);

(SKIP_CLUSTER ? test.skip : test)(
  "a route to a topic that does not exist fails its records after max.block.ms; awaited one by one, it holds up the other topics' events too; sent without waiting, the others land at once",
  () =>
    withCluster({ serverProperties: { 'auto.create.topics.enable': 'false' } }, async (cluster) => {
      const good = await newTopic('route', 1, { bootstrap: cluster.bootstrap });
      const typo = freshName('route-typo');
      const producer = stringProducer({ ...cluster.configs, 'max.block.ms': MAX_BLOCK_MS });
      await producer.partitionsFor(good);
      /** @param {number} i */
      const topicOf = (i) => (i % 4 === 3 ? typo : good);
      const EVENTS_EACH = 12;

      // Awaited one by one: each record to the typo holds the loop.
      let start = Date.now();
      /** @type {Future[]} */
      const oneByOne = [];
      let lastGoodAccepted = 0;
      for (let i = 0; i < EVENTS_EACH; i++) {
        oneByOne.push(await producer.send(new ProducerRecord({ topic: topicOf(i), key: `k${i}`, value: `awaited:${i}` })));
        if (topicOf(i) === good) lastGoodAccepted = Date.now() - start;
      }
      const typoRecords = EVENTS_EACH / 4;
      assert.ok(
        lastGoodAccepted >= (typoRecords - 1) * MAX_BLOCK_MS,
        `the last record to the good topic waited ${lastGoodAccepted} ms behind ${typoRecords} records to the typo`,
      );

      // Sent without waiting on each send(): the good topic's records land at once.
      start = Date.now();
      const sends = Array.from({ length: EVENTS_EACH }, (_, i) =>
        producer.send(new ProducerRecord({ topic: topicOf(i), key: `k${i}`, value: `concurrent:${i}` })),
      );
      const goodDone = Promise.all(sends.filter((_, i) => topicOf(i) === good).map(async (send) => (await send).get()));
      await goodDone;
      const goodMs = Date.now() - start;
      assert.ok(goodMs < MAX_BLOCK_MS / 2, `the good topic's records landed ${goodMs} ms after they were sent`);
      const concurrent = await Promise.all(sends);

      for (const [i, future] of [...oneByOne, ...concurrent].entries()) {
        if (topicOf(i % EVENTS_EACH) !== typo) continue;
        await assert.rejects(future.get(), (e) => {
          assert.ok(e instanceof ExecutionError && e.cause instanceof TimeoutError, String(e));
          assert.equal(e.cause.message, `Topic ${typo} not present in metadata after ${MAX_BLOCK_MS} ms.`);
          return true;
        });
      }
      await producer.close();
      assert.equal((await readPartition(good, 0, cluster.bootstrap)).length, 2 * (EVENTS_EACH - typoRecords));
    }),
  TIMEOUT,
);
