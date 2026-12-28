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

// Use case: the brokers restart one by one, as in an upgrade, while an
// exactly-once application commits transactions over input that keeps
// arriving. Each broker in turn stops cleanly and starts again; the leaders
// of the topics' partitions, of the transaction log's and of the group's
// move with it, and the application's clients follow them. A transaction
// that fails on the way is aborted and its batch read again from the
// committed offsets, as the application does for any error but a fatal one.
// Readers at read_committed see each input's result once, in its
// partition's order, and no transaction is left open.

const assert = require('node:assert/strict');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { topicMetadata } = require('./_fetch_records');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  endOffset,
  freshName,
  newTopic,
  readTopic,
  sleep,
  stringConsumer,
  stringProducer,
  transactionalProducer,
  useCaseTests,
  waitUntil,
  withCluster,
} = require('./_use_cases');

useCaseTests('transactions through a rolling restart');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the transactions through a rolling restart use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const BROKERS = 3;
const PARTITIONS = 3;

/**
 * Waits until each partition of `topic` has every replica in sync, as an
 * operator waits for no under-replicated partition before the next restart;
 * asks whichever broker answers.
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
    assert.ok(Date.now() < deadline, `${topic}'s partitions are not all in sync within ${DEADLINE_MS / 1000} s`);
    await sleep(500);
  }
}

it(
  'a rolling restart of three brokers while an exactly-once application commits transactions: each input has one result at read_committed, in its partition order, and no transaction is left open',
  () =>
    withCluster({ brokers: BROKERS }, async (cluster) => {
      const options = { bootstrap: cluster.bootstrap, replicationFactor: BROKERS, configs: { 'min.insync.replicas': '2' } };
      const input = await newTopic('in', PARTITIONS, options);
      const output = await newTopic('out', PARTITIONS, options);
      const group = freshName('group');
      const consumer = stringConsumer(cluster.appConfigs(group, { 'isolation.level': 'read_committed', 'max.poll.records': 10 }));
      const producer = transactionalProducer(cluster.configs);
      const source = stringProducer({ ...cluster.configs, 'delivery.timeout.ms': 120000 });

      // The input arrives at about 100 records a second until the restart is over.
      let written = 0;
      let writing = true;
      const writer = (async () => {
        while (writing) {
          for (let partition = 0; partition < PARTITIONS; partition++) {
            await source.send(
              new ProducerRecord({ topic: input, partition, key: null, value: `p${partition}-${Math.floor(written / PARTITIONS)}` }),
            );
            written++;
          }
          await sleep(30);
        }
        await source.flush();
      })();

      let committed = 0;
      /** @type {string[]} */
      const aborted = [];
      let stopping = false;
      const app = (async () => {
        await producer.initTransactions();
        await consumer.subscribe([input]);
        while (!stopping) {
          const batch = await consumer.poll(200);
          if (batch.isEmpty()) continue;
          try {
            await producer.beginTransaction();
            for (const record of batch) {
              await producer.send(
                new ProducerRecord({ topic: output, partition: record.partition, key: null, value: String(record.value).toUpperCase() }),
              );
            }
            await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
            await producer.commitTransaction();
            committed += batch.count();
          } catch (e) {
            if (e instanceof ProducerFencedError || !(e instanceof KafkaError)) throw e;
            aborted.push(`${e.name}: ${e.message}`);
            await producer.abortTransaction();
            for (const partition of batch.partitions()) {
              const first = batch.records(partition)[0];
              assert.ok(first);
              await consumer.seek({ partition, offset: first.offset });
            }
          }
        }
      })();
      /** @type {unknown} */
      let failure = null;
      app.catch((e) => {
        failure = e;
      });
      const healthy = (/** @type {() => boolean} */ holds) => {
        if (failure) throw failure;
        return holds();
      };

      try {
        await waitUntil(() => healthy(() => committed >= 50), 'the first 50 records committed');
        for (let node = 0; node < BROKERS; node++) {
          await cluster.stopBroker(node);
          await sleep(2000);
          await cluster.startBroker(node);
          for (const topic of [input, output]) await fullyInSync(cluster.bootstrap, topic);
          const before = committed;
          await waitUntil(() => healthy(() => committed > before + 30), `transactions committed after broker ${node} came back`);
        }
        writing = false;
        await writer;
        await waitUntil(() => healthy(() => committed >= written), `all ${written} records committed`);
      } finally {
        writing = false;
        stopping = true;
        await writer;
        await app.catch(() => undefined);
        await consumer.close();
        await producer.close();
        await source.close();
      }
      console.log(`${written} records through the rolling restart, ${aborted.length} transactions aborted: ${aborted.join('; ')}`);
      assert.equal(failure, null);
      assert.equal(committed, written);

      const results = await readTopic(output, 'read_committed', written, cluster.appConfigs);
      for (let partition = 0; partition < PARTITIONS; partition++) {
        const got = results.filter((record) => record.partition === partition).map((record) => record.value);
        assert.deepEqual(
          got,
          Array.from({ length: got.length }, (_, i) => `P${partition}-${i}`),
          `partition ${partition}: each result once, in order`,
        );
      }
      assert.equal(results.length, written);
      for (let partition = 0; partition < PARTITIONS; partition++) {
        assert.equal(
          await endOffset(output, 'read_committed', partition, cluster.configs),
          await endOffset(output, 'read_uncommitted', partition, cluster.configs),
          `no transaction open in partition ${partition}`,
        );
      }
    }),
  TIMEOUT,
);
