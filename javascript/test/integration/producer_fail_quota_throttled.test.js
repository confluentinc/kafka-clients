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

// Failure: the platform team caps how fast the application may write, with a
// produce quota on its client id (producer_byte_rate). The broker answers
// its writes with a throttle time and holds its connection that long
// (KIP-219), and the producer waits that long before sending to the broker
// again. Nothing fails: every record lands, in order, only slower, and a
// producer of another client id writes at full speed. The
// produce-throttle-time metrics are how an operator tells a throttled
// producer from a slow broker: they are above 0 for the throttled client id
// and 0 for the other, as Java's are. The cluster is the test's own, keeping
// 2 one-second quota windows instead of 11, so the quota bites after one
// second's worth of bytes, not ten.

const assert = require('node:assert/strict');

const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { ClientQuotaAlteration, ClientQuotaEntity } = require('@confluentinc/kafka-javascript/common/quota');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  metricValue,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('produce quota');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the produce quota use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/** The quota, in bytes a second. */
const QUOTA = 100 * 1024;
const RECORDS = 600;
const RECORD_BYTES = 1000;

/**
 * The alteration that sets, or with null removes, the produce quota of
 * `clientId`, in bytes a second.
 *
 * @param {string} clientId
 * @param {number | null} bytesPerSecond
 */
function produceQuota(clientId, bytesPerSecond) {
  return new ClientQuotaAlteration({
    entity: new ClientQuotaEntity(new Map([[ClientQuotaEntity.CLIENT_ID, clientId]])),
    ops: [new ClientQuotaAlteration.Op({ key: 'producer_byte_rate', value: bytesPerSecond })],
  });
}

/**
 * Writes RECORDS records of about RECORD_BYTES to a new topic as
 * `clientId`: how long until the last was delivered, the failures, the
 * produce-throttle-time metrics, and the topic.
 *
 * @param {OwnCluster} cluster
 * @param {string} clientId
 */
async function writeAll(cluster, clientId) {
  const topic = await newTopic('metrics', 1, { bootstrap: cluster.bootstrap });
  const producer = stringProducer({ ...cluster.configs, 'client.id': clientId, 'linger.ms': 5, 'batch.size': 16 * 1024 });
  // The connection and the metadata first: the timing is of the writes.
  await (await producer.send(new ProducerRecord({ topic, value: 'warm-up' }))).get();
  /** @type {Error[]} */
  const failures = [];
  /** @param {{ exception: Error | null }} outcome */
  const callback = ({ exception }) => {
    if (exception) failures.push(exception);
  };
  const started = Date.now();
  for (let i = 0; i < RECORDS; i++) {
    await producer.send({
      record: new ProducerRecord({ topic, value: `${String(i).padStart(4, '0')}:${'x'.repeat(RECORD_BYTES - 5)}` }),
      callback,
    });
  }
  await producer.flush();
  const ms = Date.now() - started;
  const throttleMax = metricValue(producer, 'produce-throttle-time-max', 'producer-metrics');
  const throttleAvg = metricValue(producer, 'produce-throttle-time-avg', 'producer-metrics');
  await producer.close();
  return { ms, failures, throttleMax, throttleAvg, topic };
}

it(
  'a produce quota on the client id slows the writes to the quota: no error, every record in order; another client id writes at full speed; produce-throttle-time shows which is throttled',
  () =>
    withCluster({ serverProperties: { 'quota.window.num': '2' } }, async (cluster) => {
      const throttledId = freshName('throttled');
      const admin = Admin.create(cluster.configs);
      try {
        await admin
          .alterClientQuotas([produceQuota(throttledId, QUOTA)])
          .all()
          .get();
        const fast = await writeAll(cluster, freshName('unthrottled'));
        const slow = await writeAll(cluster, throttledId);
        console.log(
          `full speed ${fast.ms} ms; throttled ${slow.ms} ms, produce-throttle-time-max ${slow.throttleMax}, -avg ${slow.throttleAvg}`,
        );

        assert.deepEqual([fast.failures, slow.failures], [[], []]);
        for (const { topic } of [fast, slow]) {
          assert.deepEqual(
            (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => String(value).slice(0, 4)),
            ['warm', ...Array.from({ length: RECORDS }, (_, i) => String(i).padStart(4, '0'))],
          );
        }
        // About a second's worth goes at once; the rest at the quota's pace.
        const floor = ((RECORDS * RECORD_BYTES - QUOTA) / QUOTA) * 1000;
        assert.ok(slow.ms >= floor * 0.5, `${RECORDS * RECORD_BYTES} bytes in ${slow.ms} ms at a quota of ${QUOTA} bytes a second`);
        assert.ok(fast.ms < slow.ms / 2, `full speed ${fast.ms} ms, throttled ${slow.ms} ms`);
        assert.ok((slow.throttleMax ?? 0) > 0, `throttled: produce-throttle-time-max ${slow.throttleMax}`);
        assert.ok((slow.throttleAvg ?? 0) > 0, `throttled: produce-throttle-time-avg ${slow.throttleAvg}`);
        assert.equal(fast.throttleMax, 0, 'not throttled: produce-throttle-time-max');
        assert.equal(fast.throttleAvg, 0, 'not throttled: produce-throttle-time-avg');
      } finally {
        await admin
          .alterClientQuotas([produceQuota(throttledId, null)])
          .all()
          .get()
          .catch(() => {});
        await admin.close();
      }
    }),
  TIMEOUT,
);
