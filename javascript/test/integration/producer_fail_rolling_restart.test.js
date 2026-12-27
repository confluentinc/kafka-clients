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

// Failure: the brokers restart one by one while the application writes, as
// in an upgrade or a config change (a rolling restart). Each broker stops
// cleanly, its partitions' leadership moves to the others, and it starts
// again and catches up before the next one stops. The producer, with its
// defaults (acks=all, idempotent), follows the leaders: no record fails,
// each lands once, and each key's records keep their order.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  metricValue,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

useCaseTests('rolling restart');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the rolling restart use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const BROKERS = 3;
const PARTITIONS = 6;
const KEYS = 30;

/**
 * Waits until each of the topic's partitions has every replica in sync, as
 * an operator waits for no under-replicated partition before the next
 * restart; asks whichever broker answers.
 *
 * @param {string} bootstrap
 * @param {string} topic
 */
async function fullyInSync(bootstrap, topic) {
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    for (const address of bootstrap.split(',')) {
      try {
        const { partitions } = await topicMetadata(address, topic);
        if (partitions.length === PARTITIONS && partitions.every(({ isr, leader }) => isr.length === BROKERS && leader >= 0)) return;
        break;
      } catch {
        // A broker that is down: ask the next.
      }
    }
    assert.ok(Date.now() < deadline, `the partitions are not all in sync within ${DEADLINE_MS / 1000} s`);
    await sleep(500);
  }
}

it(
  'a rolling restart of three brokers while writing keyed records: no record fails, each lands once, and each key keeps its order',
  () =>
    withCluster({ brokers: BROKERS }, async (cluster) => {
      const topic = await newTopic('orders', PARTITIONS, {
        bootstrap: cluster.bootstrap,
        replicationFactor: BROKERS,
        configs: { 'min.insync.replicas': '2' },
      });
      const producer = stringProducer({ ...cluster.configs, 'delivery.timeout.ms': 120000 });
      /** @type {Error[]} */
      const failures = [];
      /** @param {{ exception: Error | null }} outcome */
      const callback = ({ exception }) => {
        if (exception) failures.push(exception);
      };
      let sent = 0;
      let writing = true;
      const writer = (async () => {
        while (writing) {
          for (let i = 0; i < 20; i++, sent++) {
            await producer.send({ record: new ProducerRecord({ topic, key: `key-${sent % KEYS}`, value: String(sent) }), callback });
          }
          await sleep(10);
        }
      })();

      for (let node = 0; node < BROKERS; node++) {
        await sleep(1000);
        await cluster.stopBroker(node);
        await sleep(2000);
        await cluster.startBroker(node);
        await fullyInSync(cluster.bootstrap, topic);
      }
      await sleep(1000);
      writing = false;
      await writer;
      await producer.flush();
      const retries = metricValue(producer, 'record-retry-total', 'producer-metrics');
      await producer.close();
      console.log(`${sent} records through the rolling restart; record-retry-total ${retries}`);
      assert.deepEqual(failures, []);

      /** @type {Map<string, number[]>} */
      const byKey = new Map();
      let stored = 0;
      for (let partition = 0; partition < PARTITIONS; partition++) {
        for (const { key, value } of await readPartition(topic, partition, cluster.bootstrap)) {
          stored++;
          const values = byKey.get(String(key)) ?? [];
          values.push(Number(value));
          byKey.set(String(key), values);
        }
      }
      assert.equal(stored, sent, 'each record once');
      for (const [key, values] of byKey) {
        assert.deepEqual(
          values.filter((value, i) => i > 0 && value <= values[i - 1]),
          [],
          `${key} out of order`,
        );
      }
      assert.equal(new Set([...byKey.values()].flat()).size, sent);
    }),
  TIMEOUT,
);
