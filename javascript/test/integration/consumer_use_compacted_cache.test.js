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

// Use case: an application keeps reference data, such as prices or settings,
// in a compacted topic, and loads it into an in-memory cache at startup. It
// reads every partition from the start, with no group, up to the end offsets
// it took when it started, and only then reports ready: the cache holds the
// latest value of each key, and a key whose last record is a tombstone (a
// null value) is gone. After that it keeps the cache up to date from the
// records that follow.

const assert = require('node:assert/strict');

const { DEADLINE_MS, TIMEOUT, clientConfigs, newTopic, produce, stringConsumer, tp, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('compacted cache');

/**
 * The cache loader: assigns every partition of `topic`, with no group, seeks
 * to the start, takes the end offsets, and polls until each partition's
 * position reaches them.
 *
 * @param {string} topic
 * @param {number} partitions
 */
async function loadCache(topic, partitions) {
  // Every consumer sets the consumer group protocol, even one with no group.
  const consumer = stringConsumer({ ...clientConfigs(), 'group.protocol': 'consumer' });
  const all = Array.from({ length: partitions }, (_, partition) => tp(topic, partition));
  await consumer.assign(all);
  await consumer.seekToBeginning(all);
  const ends = await consumer.endOffsets(all);
  /** @type {Map<string, string>} */
  const cache = new Map();
  /** @param {StringRecord} record */
  const apply = (record) => {
    if (record.value === null) cache.delete(String(record.key));
    else cache.set(String(record.key), record.value);
  };
  let polls = 0;
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    let behind = false;
    for (const partition of all) if ((await consumer.position(partition)) < (ends.get(partition) ?? 0n)) behind = true;
    if (!behind) break;
    assert.ok(Date.now() < deadline, `the cache not loaded within ${DEADLINE_MS / 1000} s`);
    for (const record of await consumer.poll(200)) apply(record);
    polls++;
  }
  return { consumer, cache, apply, ends, polls, all };
}

/**
 * The cache's entries, sorted by key.
 *
 * @param {Map<string, string>} cache
 */
function entries(cache) {
  return [...cache.entries()].sort(([a], [b]) => a.localeCompare(b));
}

it(
  'the cache loads to the end offsets taken at startup before it reports ready: the latest value of each key, no key whose last record is a tombstone; then it follows the updates',
  async () => {
    const topic = await newTopic('prices', 2, { configs: { 'cleanup.policy': 'compact' } });
    await produce(topic, [
      { key: 'k0', value: 'k0-v1', partition: 0 },
      { key: 'k1', value: 'k1-v1', partition: 1 },
      { key: 'k2', value: 'k2-v1', partition: 0 },
      { key: 'k3', value: 'k3-v1', partition: 1 },
      { key: 'k4', value: 'k4-v1', partition: 0 },
      { key: 'k1', value: 'k1-v2', partition: 1 },
      { key: 'k3', value: 'k3-v2', partition: 1 },
      { key: 'k2', value: null, partition: 0 },
    ]);

    const loader = await loadCache(topic, 2);
    assert.deepEqual([...loader.ends.values()].map(String), ['4', '4'], 'the end offsets at startup');
    assert.deepEqual(entries(loader.cache), [
      ['k0', 'k0-v1'],
      ['k1', 'k1-v2'],
      ['k3', 'k3-v2'],
      ['k4', 'k4-v1'],
    ]);

    // Live updates: a new value, a tombstone and a new key.
    await produce(topic, [
      { key: 'k0', value: 'k0-v3', partition: 0 },
      { key: 'k4', value: null, partition: 0 },
      { key: 'k5', value: 'k5-v1', partition: 1 },
    ]);
    const deadline = Date.now() + DEADLINE_MS;
    while (!(loader.cache.get('k0') === 'k0-v3' && !loader.cache.has('k4') && loader.cache.has('k5'))) {
      assert.ok(Date.now() < deadline, `the updates not applied within ${DEADLINE_MS / 1000} s`);
      for (const record of await loader.consumer.poll(200)) loader.apply(record);
    }
    assert.deepEqual(entries(loader.cache), [
      ['k0', 'k0-v3'],
      ['k1', 'k1-v2'],
      ['k3', 'k3-v2'],
      ['k5', 'k5-v1'],
    ]);
  },
  TIMEOUT,
);

it(
  'an empty topic is ready at once, without a poll, and the first record written afterwards reaches the cache',
  async () => {
    const topic = await newTopic('settings', 2, { configs: { 'cleanup.policy': 'compact' } });
    const loader = await loadCache(topic, 2);
    assert.equal(loader.polls, 0);
    assert.equal(loader.cache.size, 0);

    await produce(topic, [{ key: 'mode', value: 'fast', partition: 1 }]);
    const deadline = Date.now() + DEADLINE_MS;
    while (!loader.cache.has('mode')) {
      assert.ok(Date.now() < deadline, `the first record not applied within ${DEADLINE_MS / 1000} s`);
      for (const record of await loader.consumer.poll(200)) loader.apply(record);
    }
    assert.deepEqual(entries(loader.cache), [['mode', 'fast']]);
  },
  TIMEOUT,
);
