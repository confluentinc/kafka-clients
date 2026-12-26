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

// Failure: the platform team caps how fast the application may read, with a
// consume quota on its client id (consumer_byte_rate). The broker answers
// its fetches late enough to hold it to the quota (throttling, KIP-219).
// Nothing fails: the application reads every record, in order, only slower,
// and keeps its partitions; a consumer of another client id reads at full
// speed. The fetch-throttle-time metrics are how an operator tells a
// throttled consumer from a slow one: Java's network client records each
// response's throttle time in them (NetworkClient, given
// FetchMetricsManager.throttleTimeSensor() by AsyncKafkaConsumer). The
// cluster is the test's own, keeping 2 one-second quota windows instead of
// 11, so the quota bites after one second's worth of bytes, not ten.

const assert = require('node:assert/strict');

const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { ClientQuotaAlteration, ClientQuotaEntity } = require('@confluentinc/kafka-javascript/common/quota');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  metricValue,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('quota throttled');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the quota throttled use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/** The quota, in bytes a second. */
const QUOTA = 50 * 1024;
/** The size of a record's value. */
const RECORD_BYTES = 1005;

/**
 * The alteration that sets, or with null removes, the consume quota of
 * `clientId`, in bytes a second.
 *
 * @param {string} clientId
 * @param {number | null} bytesPerSecond
 */
function consumeQuota(clientId, bytesPerSecond) {
  return new ClientQuotaAlteration({
    entity: new ClientQuotaEntity(new Map([[ClientQuotaEntity.CLIENT_ID, clientId]])),
    ops: [new ClientQuotaAlteration.Op({ key: 'consumer_byte_rate', value: bytesPerSecond })],
  });
}

/**
 * Runs `body` with a cluster of its own, a topic of `count` records of about
 * 1 KB, and a client id with the quota.
 *
 * @param {number} count
 * @param {(cluster: OwnCluster, topic: string, throttledId: string) => Promise<void>} body
 */
function withQuota(count, body) {
  return withCluster({ serverProperties: { 'quota.window.num': '2' } }, async (cluster) => {
    const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
    await produce(
      topic,
      Array.from({ length: count }, (_, i) => ({ value: `${String(i).padStart(4, '0')}:${'x'.repeat(RECORD_BYTES - 5)}` })),
      cluster.configs,
    );
    const throttledId = freshName('throttled');
    const admin = Admin.create(cluster.configs);
    try {
      await admin
        .alterClientQuotas([consumeQuota(throttledId, QUOTA)])
        .all()
        .get();
      await body(cluster, topic, throttledId);
    } finally {
      await admin
        .alterClientQuotas([consumeQuota(throttledId, null)])
        .all()
        .get()
        .catch(() => {});
      await admin.close();
    }
  });
}

/**
 * Reads the `count` records of `topic` as `clientId`, 32 KB a fetch: how
 * long from the first record to the last, and what the consumer saw.
 *
 * @param {OwnCluster} cluster
 * @param {string} topic
 * @param {string} clientId
 * @param {number} count
 */
async function readAll(cluster, topic, clientId, count) {
  const consumer = stringConsumer(
    cluster.appConfigs(freshName('group'), { 'client.id': clientId, 'max.partition.fetch.bytes': 32 * 1024, 'fetch.max.bytes': 32 * 1024 }),
  );
  /** @type {string[]} */
  const events = [];
  await consumer.subscribe({
    topics: [topic],
    callback: {
      onPartitionsAssigned: ({ partitions }) => {
        for (const partition of partitions) events.push(`assigned ${partition.partition}`);
      },
      onPartitionsRevoked: ({ partitions }) => {
        for (const partition of partitions) events.push(`revoked ${partition.partition}`);
      },
    },
  });
  /** @type {number[]} */
  const sequences = [];
  let first = 0;
  await pollUntil(
    consumer,
    () => sequences.length >= count,
    (record) => {
      if (sequences.length === 0) first = Date.now();
      sequences.push(Number(String(record.value).slice(0, 4)));
    },
    `the ${count} records as ${clientId}`,
  );
  const result = {
    sequences,
    ms: Date.now() - first,
    throttleMax: metricValue(consumer, 'fetch-throttle-time-max'),
    throttleAvg: metricValue(consumer, 'fetch-throttle-time-avg'),
    events: [...events],
  };
  await consumer.close();
  return result;
}

it(
  'a consume quota on the client id slows the reads to the quota: no error, every record in order, the partitions kept; another client id reads at full speed',
  () =>
    withQuota(300, async (cluster, topic, throttledId) => {
      const fast = await readAll(cluster, topic, freshName('unthrottled'), 300);
      const slow = await readAll(cluster, topic, throttledId, 300);

      const inOrder = Array.from({ length: 300 }, (_, i) => i);
      assert.deepEqual(slow.sequences, inOrder, 'every record, in order, though throttled');
      assert.deepEqual(fast.sequences, inOrder);
      // One second's worth goes at once; the rest at the quota's pace.
      const bytes = 300 * RECORD_BYTES;
      const floor = ((bytes - QUOTA) / QUOTA) * 1000;
      assert.ok(slow.ms >= floor * 0.5, `${bytes} bytes in ${slow.ms} ms at a quota of ${QUOTA} bytes a second`);
      assert.ok(fast.ms < slow.ms / 2, `full speed ${fast.ms} ms, throttled ${slow.ms} ms`);
      assert.deepEqual(slow.events, ['assigned 0'], 'the throttled member kept its partition');
    }),
  TIMEOUT,
);

it(
  "fetch-throttle-time-max and -avg show the throttle, as Java's do: above 0 for a throttled client id, 0 for one that is not",
  () =>
    withQuota(150, async (cluster, topic, throttledId) => {
      const fast = await readAll(cluster, topic, freshName('unthrottled'), 150);
      const slow = await readAll(cluster, topic, throttledId, 150);

      assert.ok((slow.throttleMax ?? 0) > 0, `throttled: fetch-throttle-time-max ${slow.throttleMax}`);
      assert.ok((slow.throttleAvg ?? 0) > 0, `throttled: fetch-throttle-time-avg ${slow.throttleAvg}`);
      assert.equal(fast.throttleMax, 0, 'not throttled: fetch-throttle-time-max');
      assert.equal(fast.throttleAvg, 0, 'not throttled: fetch-throttle-time-avg');
    }),
  TIMEOUT,
);
