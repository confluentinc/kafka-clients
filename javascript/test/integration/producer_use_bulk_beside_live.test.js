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

// Use case: an application writes live events, which users wait on, while a
// backfill writes bulk data as fast as Kafka takes it, in big batches (512
// KB) through an 8 MB buffer. Bulk data over a slow link is slow to deliver:
// here the broker holds each produce request that carries it for 200 ms. Through one shared producer, the live events wait
// behind the bulk data: for room in the producer's buffer (buffer.memory),
// which the backfill keeps full, and for a place in its requests. Through a
// producer of their own, they have their own buffer, connection and
// requests, and land in moments. One producer per kind of traffic, not per
// request (producer_fail_producer_per_request), keeps live events fast.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  newTopic,
  sleep,
  stringProducer,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */

useCaseTests('bulk beside live traffic');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the bulk-beside-live use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const BULK_RECORD = 'b'.repeat(100 * 1024);
/** The backfill's settings, for throughput. */
const BULK = { 'batch.size': 512 * 1024, 'buffer.memory': 8 * 1024 * 1024 };
const LIVE_EVENTS = 20;

/**
 * Runs the backfill through `bulk` while `live` writes LIVE_EVENTS events,
 * one each 100 ms, once the backfill has filled the buffer; the milliseconds
 * from each live event's send() to its delivery, sorted.
 *
 * @param {Producer} bulk
 * @param {Producer} live
 * @param {string} bulkTopic
 * @param {string} liveTopic
 */
async function run(bulk, live, bulkTopic, liveTopic) {
  let backfilling = true;
  const backfill = (async () => {
    for (let i = 0; backfilling; i++) await bulk.send(new ProducerRecord({ topic: bulkTopic, key: `row-${i}`, value: BULK_RECORD }));
    await bulk.flush();
  })();
  await sleep(1500);
  /** @type {Promise<number>[]} */
  const latencies = [];
  for (let i = 0; i < LIVE_EVENTS; i++) {
    const start = Date.now();
    latencies.push(
      (async () => {
        await (await live.send(new ProducerRecord({ topic: liveTopic, key: `user-${i}`, value: `clicked-${i}` }))).get();
        return Date.now() - start;
      })(),
    );
    await sleep(100);
  }
  const sorted = (await Promise.all(latencies)).sort((a, b) => a - b);
  backfilling = false;
  await backfill;
  return sorted;
}

/** @param {number[]} sorted */
function median(sorted) {
  return /** @type {number} */ (sorted[Math.floor(sorted.length / 2)]);
}

it(
  'while a backfill keeps the buffer full over a slow link, live events through the shared producer wait behind it; through a producer of their own they land in moments',
  async () => {
    const liveTopic = await newTopic('live-events');
    const bulkTopic = await newTopic('backfill');

    const shared = stringProducer({ ...clientConfigs(), ...BULK, 'client.id': 'shared-producer' });
    const sharedMs = await withSlowRequests(
      { handler: 'handleProduceRequest', clientId: 'shared-producer', count: 1_000_000, delayMs: 200 },
      () => run(shared, shared, bulkTopic, liveTopic),
    );
    await shared.close();

    const bulk = stringProducer({ ...clientConfigs(), ...BULK, 'client.id': 'bulk-producer' });
    const live = stringProducer({ ...clientConfigs(), 'client.id': 'live-producer' });
    const ownMs = await withSlowRequests(
      { handler: 'handleProduceRequest', clientId: 'bulk-producer', count: 1_000_000, delayMs: 200 },
      () => run(bulk, live, bulkTopic, liveTopic),
    );
    await bulk.close();
    await live.close();

    console.log(`live event delivery, ms: shared producer ${JSON.stringify(sharedMs)}; own producer ${JSON.stringify(ownMs)}`);
    assert.ok(median(ownMs) < 100, `through their own producer, live events landed in ${median(ownMs)} ms (median)`);
    assert.ok(
      median(sharedMs) > 5 * median(ownMs) && median(sharedMs) > 500,
      `through the shared producer, live events landed in ${median(sharedMs)} ms (median), against ${median(ownMs)} ms`,
    );
  },
  TIMEOUT,
);
