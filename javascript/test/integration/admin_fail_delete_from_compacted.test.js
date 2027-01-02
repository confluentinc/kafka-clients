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

// Failure: a customer asks to be forgotten, and the application calls
// deleteRecords() up to that customer's last record. That call deletes all
// that is before an offset, whoever it belongs to. On a compacted topic,
// which keeps the latest record of each key, the brokers refuse it, "Request
// parameters do not satisfy the configured policy", while the other topics in
// the same call lose the records of every customer. It gets worse when
// someone then allows deletes on the compacted topic, cleanup.policy=
// compact,delete: the call works, and the profiles of other customers are
// gone. The right way on a compacted topic is a record with the customer's
// key and a null value: compaction removes the customer's records, then that
// one, and no others. Java's client gets the same refusal.

const assert = require('node:assert/strict');

const { AlterConfigOp, ConfigEntry, RecordsToDelete } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConfigResource, ConfigResourceMap } = require('@confluentinc/kafka-javascript/common/config');
const { PolicyViolationError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  adminClient,
  failureOf,
  newTopic,
  produce,
  readPartition,
  readTopic,
  sleep,
  stringProducer,
  tp,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

const it = useCaseTests('deleting from a compacted topic');
const itWithCluster = SKIP_CLUSTER ? test.skip : test;

const CUSTOMERS = ['ada', 'bo', 'cy', 'dee', 'eve'];

/**
 * The latest value of each key of `topic`, which holds `count` records: what
 * the application loads when it starts.
 *
 * @param {string} topic
 * @param {number} count
 */
async function load(topic, count) {
  const records = await readTopic(topic, 'read_uncommitted', count);
  return Object.fromEntries(records.map((record) => [record.key, record.value]));
}

it(
  'deleting up to the last record of one customer: the compacted topic refuses it, the other topic in the call loses the records of four customers; once the compacted topic allows deletes, it loses three other profiles',
  async () => {
    const admin = adminClient();
    const profiles = await newTopic('profiles', 1, { configs: { 'cleanup.policy': 'compact' } });
    const orders = await newTopic('orders', 1);
    // Two rounds: ada 0 and 5, bo 1 and 6, cy 2 and 7, dee 3 and 8, eve 4 and 9.
    const records = ['v1', 'v2'].flatMap((version) => CUSTOMERS.map((key) => ({ key, value: `${key} ${version}` })));
    for (const topic of [profiles, orders]) await produce(topic, records);
    const all = Object.fromEntries(CUSTOMERS.map((key) => [key, `${key} v2`]));

    // Dee's last record is at 8, in both topics.
    const deleteDee = (/** @type {string[]} */ ...topics) =>
      admin.deleteRecords(
        new TopicPartitionMap(topics.map((topic) => /** @type {const} */ ([tp(topic), RecordsToDelete.beforeOffset(9)]))),
      );
    const refused = await failureOf(deleteDee(profiles, orders).all());
    assert.ok(refused instanceof PolicyViolationError, String(refused));
    assert.equal(refused.message, 'Request parameters do not satisfy the configured policy.');
    assert.deepEqual(await load(profiles, 10), all, 'nothing is gone, dee included');
    assert.deepEqual(await load(orders, 1), { eve: 'eve v2' }, 'the orders of ada, bo and cy are gone too');

    // "Then allow it": the topic is compacted, and may be deleted from.
    const allow = new AlterConfigOp({
      configEntry: new ConfigEntry({ name: 'cleanup.policy', value: 'compact,delete' }),
      operationType: AlterConfigOp.OpType.SET,
    });
    const resource = new ConfigResource({ type: ConfigResource.Type.TOPIC, name: profiles });
    await admin
      .incrementalAlterConfigs(new ConfigResourceMap([[resource, [allow]]]))
      .all()
      .get();
    // The broker hears of the new setting a moment later.
    for (const deadline = Date.now() + 10_000; ; await sleep(50)) {
      const outcome = await deleteDee(profiles)
        .all()
        .get()
        .catch((/** @type {Error} */ e) => e);
      if (!(outcome instanceof Error)) break;
      assert.ok(outcome.cause instanceof PolicyViolationError && Date.now() < deadline, String(outcome));
    }
    assert.deepEqual(await load(profiles, 1), { eve: 'eve v2' }, 'the profiles of ada, bo and cy are gone');
  },
  TIMEOUT,
);

itWithCluster(
  'a null value for the key of each customer who leaves, one and then two at once, while the profiles of the others keep changing: soon none of their records is left, and every other customer has the latest profile',
  () =>
    // A cleaner that looks for work every half second, not every 15 s.
    withCluster({ serverProperties: { 'log.cleaner.backoff.ms': '500' } }, async (cluster) => {
      const topic = await newTopic('profiles', 1, {
        bootstrap: cluster.bootstrap,
        configs: { 'cleanup.policy': 'compact', 'segment.ms': '500', 'min.cleanable.dirty.ratio': '0.01', 'delete.retention.ms': '100' },
      });
      const producer = stringProducer(cluster.configs);
      /** @type {Map<string, string>} */
      const latest = new Map([...CUSTOMERS, 'fay', 'gus', 'hal'].map((key) => [key, '']));
      /** @type {Set<string | null>} */
      const gone = new Set();
      let running = true;
      const updates = (async () => {
        for (let version = 1; running; version++) {
          for (const key of latest.keys()) {
            const value = `${key} v${version}`;
            latest.set(key, value);
            await producer.send(new ProducerRecord({ topic, key, value }));
          }
          await sleep(50);
        }
      })();
      try {
        for (const leaving of [['dee'], ['bo', 'gus']]) {
          await sleep(1000);
          await Promise.all(
            leaving.map(async (key) => {
              latest.delete(key);
              await (await producer.send(new ProducerRecord({ topic, key, value: null }))).get();
              gone.add(key);
            }),
          );
        }
        const started = Date.now();
        for (;;) {
          const left = (await readPartition(topic, 0, cluster.bootstrap)).filter(({ key }) => gone.has(key));
          if (left.length === 0) break;
          assert.ok(Date.now() < started + DEADLINE_MS, `still there: ${JSON.stringify(left)}`);
          await sleep(500);
        }
        console.log(`no record of dee, bo or gus was left after ${Date.now() - started} ms`);
      } finally {
        running = false;
        await updates;
      }
      await producer.flush();
      const kept = new Map((await readPartition(topic, 0, cluster.bootstrap)).map(({ key, value }) => [key, value]));
      assert.deepEqual(Object.fromEntries(kept), Object.fromEntries(latest));
      assert.equal(kept.size, 5);
    }),
  TIMEOUT,
);
