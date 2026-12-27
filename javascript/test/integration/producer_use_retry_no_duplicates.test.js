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

// Use case: a payment service must not write a payment twice, though the
// network or the broker may lose the answer to a write that succeeded. Here
// the broker stalls on the first produce request for longer than the
// producer's request.timeout.ms, then writes it: the producer gives up
// waiting, sends the records again, and the broker writes the second copy
// first. The producer is idempotent by default (enable.idempotence), so the
// broker recognises the stalled copy by its producer id and sequence numbers
// and does not write it again: each payment is stored once, in order. The
// producer_fail_duplicates_without_idempotence test runs the same with
// idempotence off.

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

useCaseTests('retry without duplicates');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the retry without duplicates use-case test that stalls the broker: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

const STALL_MS = 5000;

withInjector(
  'the broker answers the first write after the request timed out: the producer sends it again, and each payment is stored once, in order',
  async () => {
    const topic = await newTopic('payments');
    const clientId = freshName('payments-app');
    const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, 'request.timeout.ms': 2000, 'linger.ms': 0 });
    const payments = Array.from({ length: 20 }, (_, i) => `payment-${i}`);
    await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1, delayMs: STALL_MS }, async () => {
      const started = Date.now();
      /** @type {Delivery[]} */
      const deliveries = [];
      for (const payment of payments)
        deliveries.push(await producer.send(new ProducerRecord({ topic, key: payment, value: `${payment}:paid` })));
      const offsets = (await Promise.all(deliveries.map((delivery) => delivery.get()))).map(({ offset }) => Number(offset));
      assert.deepEqual(
        offsets,
        payments.map((_, i) => i),
      );
      const retries = metricValue(producer, 'record-retry-total', 'producer-metrics');
      assert.ok(retries !== null && retries > 0, `record-retry-total ${retries}: no record was sent again`);
      // Until the broker has handled the stalled request.
      await sleep(Math.max(0, started + STALL_MS + 2000 - Date.now()));
    });
    await producer.close();

    assert.deepEqual(
      (await readPartition(topic)).map(({ key }) => key),
      payments,
    );
    const { batches } = await fetchBatches(BOOTSTRAP, topic, 0);
    assert.equal(new Set(batches.map(({ producerId }) => producerId)).size, 1, 'one producer id');
    assert.ok(batches[0].producerId >= 0n, 'an idempotent producer');
  },
  TIMEOUT,
);
