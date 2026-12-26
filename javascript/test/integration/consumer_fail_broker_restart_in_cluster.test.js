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

// Failure: the brokers restart one at a time while the application runs, as
// in an upgrade or a cloud provider's maintenance (a rolling restart). Here
// a cluster of three brokers of the test's own, every partition with three
// replicas and min.insync.replicas=2; each broker shuts down cleanly and
// comes back, and the next waits until every partition is in sync again, as
// operators wait. Leadership and the group's coordinator move to the brokers
// still up; the application reads and commits on through each restart with
// no error from a poll or a commit, keeps its partitions, and handles every
// record once, in order within its partition.

const assert = require('node:assert/strict');

const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

useCaseTests('broker restart in a cluster');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the broker restart in a cluster use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * Waits until `done()` holds.
 *
 * @param {() => boolean} done
 * @param {() => string} what what it waits for, for the failure's message
 */
async function waitUntil(done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what()}: not within ${DEADLINE_MS / 1000} s`);
    await sleep(100);
  }
}

/**
 * Waits until every partition of each of `topics` has all its replicas in
 * sync, as an operator waits before restarting the next broker.
 *
 * @param {string} bootstrap
 * @param {string[]} topics
 */
async function waitInSync(bootstrap, topics) {
  const deadline = Date.now() + DEADLINE_MS;
  for (const topic of topics) {
    for (;;) {
      const metadata = await topicMetadata(bootstrap, topic);
      const behind = metadata.partitions.filter((partition) => partition.isr.length < partition.replicas.length);
      if (metadata.errorCode === 0 && metadata.partitions.length > 0 && behind.length === 0) break;
      assert.ok(Date.now() < deadline, `${topic}: ${behind.length} partitions not in sync within ${DEADLINE_MS / 1000} s`);
      await sleep(200);
    }
  }
}

it(
  'a rolling restart of three brokers while records flow: the application reads and commits on through each restart with no error, keeps its partitions, and handles every record once, in order within its partition',
  () =>
    withCluster({ brokers: 3, serverProperties: { 'min.insync.replicas': '2' } }, async (cluster) => {
      const PARTITIONS = 3;
      const topic = await newTopic('orders', PARTITIONS, { replicationFactor: 3, bootstrap: cluster.bootstrap });
      const group = freshName('group');
      /** @type {string[]} every record handled, as `partition:sequence`, in the order handled */
      const log = [];
      /** @type {number[]} when each record was handled */
      const handledAt = [];
      /** @type {unknown[]} what a poll or a commit threw */
      const errors = [];
      /** @type {string[]} */
      const events = [];

      // Records keep coming: one to each partition every 100 ms.
      const written = Array.from({ length: PARTITIONS }, () => 0);
      let producing = true;
      const producer = new KafkaProducer({ configs: { ...cluster.configs, acks: 'all' } });
      const writing = (async () => {
        try {
          const futures = [];
          while (producing) {
            for (let partition = 0; partition < PARTITIONS; partition++) {
              const value = Buffer.from(`${partition}:${written[partition]++}`);
              futures.push(await producer.send(new ProducerRecord({ topic, partition, key: null, value })));
            }
            await sleep(100);
          }
          await producer.flush();
          for (const future of futures) await future.get();
        } finally {
          await producer.close();
        }
      })();

      const consumer = stringConsumer(cluster.appConfigs(group));
      let consuming = true;
      const reading = (async () => {
        await consumer.subscribe({
          topics: [topic],
          callback: {
            onPartitionsAssigned: ({ partitions }) => {
              for (const partition of partitions) events.push(`assigned ${partition.partition}`);
            },
            onPartitionsRevoked: ({ partitions }) => {
              for (const partition of partitions) events.push(`revoked ${partition.partition}`);
            },
            onPartitionsLost: ({ partitions }) => {
              for (const partition of partitions) events.push(`lost ${partition.partition}`);
            },
          },
        });
        while (consuming) {
          try {
            const records = await consumer.poll(200);
            for (const record of records) {
              log.push(String(record.value));
              handledAt.push(Date.now());
            }
            if (!records.isEmpty()) await consumer.commitSync();
          } catch (error) {
            errors.push(error);
          }
        }
      })();

      try {
        await waitUntil(
          () => log.length >= 30,
          () => `the first records; ${log.length} so far`,
        );
        for (const node of [0, 1, 2]) {
          await cluster.stopBroker(node);
          const before = log.length;
          await waitUntil(
            () => log.length >= before + 30,
            () => `records read while broker ${node} is down; ${log.length - before} so far`,
          );
          await cluster.startBroker(node);
          await waitInSync(cluster.bootstrap, [topic, '__consumer_offsets']);
        }
        producing = false;
        await writing;
        const total = written.reduce((sum, count) => sum + count, 0);
        await waitUntil(
          () => log.length >= total,
          () => `all ${total} records handled; ${log.length} so far`,
        );
      } finally {
        producing = false;
        consuming = false;
        await Promise.allSettled([writing, reading]);
      }
      // What the application went through before its own close revokes all.
      const eventsBeforeClose = [...events];
      await consumer.close();

      assert.deepEqual(errors.map(String), [], 'no error from a poll or a commit');
      assert.equal(new Set(log).size, log.length, 'no record handled twice');
      let longestPause = 0;
      for (let i = 1; i < handledAt.length; i++) {
        longestPause = Math.max(longestPause, /** @type {number} */ (handledAt[i]) - /** @type {number} */ (handledAt[i - 1]));
      }
      assert.ok(longestPause < 20_000, `the application stalled ${longestPause} ms`);
      for (let partition = 0; partition < PARTITIONS; partition++) {
        const sequences = log.filter((entry) => entry.startsWith(`${partition}:`)).map((entry) => Number(entry.split(':')[1]));
        assert.deepEqual(
          sequences,
          Array.from({ length: written[partition] ?? 0 }, (_, i) => i),
          `partition ${partition}: every record, in order`,
        );
        assert.equal(await committedOffset(group, tp(topic, partition), cluster.configs), BigInt(written[partition] ?? 0));
      }
      assert.deepEqual(eventsBeforeClose.sort(), ['assigned 0', 'assigned 1', 'assigned 2'], 'the partitions kept through every restart');
    }),
  TIMEOUT,
);
