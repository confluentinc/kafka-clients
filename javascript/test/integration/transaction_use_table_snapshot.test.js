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

// Use case: a job publishes a whole table, here a price list, to a compacted
// topic that services read into memory, and replaces it with the next
// version in one transaction: every row of the new version, a tombstone for
// each row it drops, over all of the topic's partitions. While the new
// version is being written, a service that loads the table at read_committed
// gets the old version exactly; once it commits, the new one exactly; never
// a mix. At read_uncommitted the load mid-way is a mix of the two.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { DEADLINE_MS, TIMEOUT, clientConfigs, newTopic, stringConsumer, tp, transactionalProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('table snapshot');

const PARTITIONS = 3;

/**
 * The table in `topic` as a service loads it at `isolation`: each key's last
 * value, read from the start of each partition to its end, a key whose last
 * record is a tombstone left out.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @returns {Promise<Map<string, string>>}
 */
async function load(topic, isolation) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': isolation,
    'auto.offset.reset': 'earliest',
  });
  try {
    const partitions = Array.from({ length: PARTITIONS }, (_, partition) => tp(topic, partition));
    await reader.assign(partitions);
    // At read_committed a partition ends at its last stable offset, before
    // the first record of a transaction still open.
    const ends = await reader.endOffsets(partitions);
    /** @type {Map<string, string>} */
    const rows = new Map();
    const behind = async () => {
      for (const partition of partitions) if ((await reader.position(partition)) < (ends.get(partition) ?? 0n)) return true;
      return false;
    };
    const deadline = Date.now() + DEADLINE_MS;
    while (await behind()) {
      assert.ok(Date.now() < deadline, `${topic} loaded within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) {
        if (record.value === null) rows.delete(String(record.key));
        else rows.set(String(record.key), record.value);
      }
    }
    return rows;
  } finally {
    await reader.close();
  }
}

/**
 * A version of the price list: `skus` with their price in it.
 *
 * @param {string} version
 * @param {number[]} skus
 */
function priceList(version, skus) {
  return new Map(skus.map((sku) => [`sku-${sku}`, `${version}:${(sku * 1.25).toFixed(2)}`]));
}

it(
  'a new version of a table written in one transaction, its dropped rows as tombstones: a load at read_committed mid-way gets the old version exactly, after the commit the new one exactly, while read_uncommitted gets a mix',
  async () => {
    const topic = await newTopic('prices', PARTITIONS, { configs: { 'cleanup.policy': 'compact' } });
    const range = (/** @type {number} */ from, /** @type {number} */ to) => Array.from({ length: to - from }, (_, i) => from + i);
    const v1 = priceList('v1', range(0, 30));
    // v2 drops sku-0 to sku-4, adds sku-30 to sku-34 and reprices the rest.
    const v2 = priceList('v2', range(5, 35));
    const producer = transactionalProducer();
    /** @type {Map<string, string>} */
    let midwayCommitted;
    /** @type {Map<string, string>} */
    let midwayUncommitted;
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      for (const [sku, price] of v1) await producer.send(new ProducerRecord({ topic, key: sku, value: price }));
      await producer.commitTransaction();

      await producer.beginTransaction();
      for (const sku of v1.keys())
        if (!v2.has(sku)) await producer.send(new ProducerRecord({ topic, partition: null, key: sku, value: null }));
      const rows = [...v2];
      for (const [sku, price] of rows.slice(0, 15)) await producer.send(new ProducerRecord({ topic, key: sku, value: price }));
      // The tombstones and half of v2 are in the log; the transaction is open.
      await producer.flush();
      midwayCommitted = await load(topic, 'read_committed');
      midwayUncommitted = await load(topic, 'read_uncommitted');
      for (const [sku, price] of rows.slice(15)) await producer.send(new ProducerRecord({ topic, key: sku, value: price }));
      await producer.commitTransaction();
    } finally {
      await producer.close();
    }

    assert.deepEqual(midwayCommitted, v1, 'mid-way, read_committed loads the old version');
    assert.deepEqual(await load(topic, 'read_committed'), v2, 'after the commit, the new version');
    // Mid-way, read_uncommitted has the dropped rows gone, sku-5 to sku-19
    // repriced and sku-20 to sku-29 still at their old price.
    const mix = new Map([...priceList('v2', range(5, 20)), ...priceList('v1', range(20, 30))]);
    assert.deepEqual(midwayUncommitted, mix, 'read_uncommitted mid-way loads a mix');
  },
  TIMEOUT,
);
