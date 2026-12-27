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

// Failure: too few copies. The topic keeps three replicas and needs two in
// sync to take a write (min.insync.replicas=2); the producer writes with
// acks=all, the default, so a write it is told succeeded is on two brokers.
// Two of the three brokers go down. The remaining leader refuses each acks=all
// write (NOT_ENOUGH_REPLICAS) before storing it; the producer retries,
// record-retry-total grows, and the records wait, undelivered and unstored.
// A producer with acks=1 still writes, with one copy only: the trade the
// setting makes. Once a broker is back in sync, the waiting records land,
// once each, in order.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  metricValue,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Delivery */

useCaseTests('not enough replicas');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the not enough replicas use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * Waits until the topic's partition 0 has `count` replicas in sync.
 *
 * @param {string} bootstrap
 * @param {string} topic
 * @param {number} count
 */
async function inSync(bootstrap, topic, count) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    const { partitions } = await topicMetadata(bootstrap, topic);
    if (partitions[0]?.isr.length === count && partitions[0].leader >= 0) return;
    assert.ok(Date.now() < deadline, `the partition's in-sync replicas: ${JSON.stringify(partitions[0])}`);
    await sleep(200);
  }
}

it(
  'two of three brokers down with min.insync.replicas=2: acks=all writes wait, refused and retried, while acks=1 writes go through; once a broker is back in sync they land, once each, in order',
  () =>
    withCluster({ brokers: 3 }, async (cluster) => {
      const topic = await newTopic('payments', 1, {
        bootstrap: cluster.bootstrap,
        replicationFactor: 3,
        configs: { 'min.insync.replicas': '2' },
      });
      const all = stringProducer({ ...cluster.configs, 'client.id': freshName('acks-all'), 'delivery.timeout.ms': 120000 });
      const one = stringProducer({ ...cluster.configs, acks: '1' });
      /** @param {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} producer @param {string} value */
      const send = (producer, value) => producer.send(new ProducerRecord({ topic, key: value, value }));
      for (let i = 0; i < 5; i++) await (await send(all, `all-${i}`)).get();
      await (await send(one, 'one-warm-up')).get();

      await cluster.stopBroker(1);
      await cluster.stopBroker(2);
      await inSync(cluster.bootstrap, topic, 1);

      /** @type {Delivery[]} */
      const waiting = [];
      for (let i = 5; i < 10; i++) waiting.push(await send(all, `all-${i}`));
      await sleep(5000);
      assert.deepEqual(
        waiting.map((delivery) => delivery.isDone()),
        waiting.map(() => false),
        'acks=all records delivered with one replica in sync',
      );
      const retries = metricValue(all, 'record-retry-total', 'producer-metrics');
      assert.ok(retries !== null && retries > 0, `record-retry-total ${retries}`);
      // acks=1 asks only the leader.
      await (await send(one, 'one-0')).get({ timeout: 10000 });

      await cluster.startBroker(1);
      await inSync(cluster.bootstrap, topic, 2);
      await Promise.all(waiting.map((delivery) => delivery.get({ timeout: 60000 })));
      await all.close();
      await one.close();
      assert.deepEqual(
        (await readPartition(topic, 0, cluster.bootstrap)).map(({ value }) => value),
        ['all-0', 'all-1', 'all-2', 'all-3', 'all-4', 'one-warm-up', 'one-0', 'all-5', 'all-6', 'all-7', 'all-8', 'all-9'],
      );
    }),
  TIMEOUT,
);
