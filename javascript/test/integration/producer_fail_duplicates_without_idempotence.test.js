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

// Failure: an application turns idempotence off (enable.idempotence=false,
// often copied from an old configuration) and keeps retries on. The same
// stall as in producer_use_retry_no_duplicates: the broker writes the first
// produce request only after the producer's request.timeout.ms, so the
// producer sends those records again and the broker writes them twice. Every
// record has succeeded, as far as the application can tell, and the topic
// holds some of them twice: without idempotence, the broker cannot tell a
// retry from a new record. This is why idempotence is on by default.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const {
  BOOTSTRAP,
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
  withSlowRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Delivery */

useCaseTests('duplicates without idempotence');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the duplicates without idempotence use-case test that stalls the broker: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

const STALL_MS = 5000;

withInjector(
  'idempotence off: the broker writes the first request after it timed out, the producer sends it again, and the records of that request are stored twice, though each send succeeded once',
  async () => {
    const topic = await newTopic('payments');
    const clientId = freshName('payments-app');
    const producer = stringProducer({
      ...clientConfigs(),
      'client.id': clientId,
      'enable.idempotence': false,
      'request.timeout.ms': 2000,
      'linger.ms': 0,
    });
    const payments = Array.from({ length: 20 }, (_, i) => `payment-${i}`);
    await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1, delayMs: STALL_MS }, async () => {
      const started = Date.now();
      /** @type {Delivery[]} */
      const deliveries = [];
      for (const payment of payments)
        deliveries.push(await producer.send(new ProducerRecord({ topic, key: payment, value: `${payment}:paid` })));
      await Promise.all(deliveries.map((delivery) => delivery.get()));
      const retries = metricValue(producer, 'record-retry-total', 'producer-metrics');
      assert.ok(retries !== null && retries > 0, `record-retry-total ${retries}: no record was sent again`);
      await sleep(Math.max(0, started + STALL_MS + 2000 - Date.now()));
    });
    await producer.close();

    const stored = (await readPartition(topic)).map(({ key }) => String(key));
    /** @type {Map<string, number>} */
    const copies = new Map();
    for (const key of stored) copies.set(key, (copies.get(key) ?? 0) + 1);
    assert.deepEqual(
      payments.filter((payment) => !copies.has(payment)),
      [],
      'payments missing',
    );
    const twice = payments.filter((payment) => copies.get(payment) === 2);
    console.log(`${stored.length} records for ${payments.length} payments; twice: ${twice.join(', ')}`);
    assert.ok(twice.length > 0, 'no payment was stored twice');
    assert.equal(stored.length, payments.length + twice.length, 'a payment stored more than twice');
    const { batches } = await fetchBatches(BOOTSTRAP, topic, 0);
    assert.ok(
      batches.every(({ producerId }) => producerId === -1n),
      'the batches carry no producer id',
    );
  },
  TIMEOUT,
);
