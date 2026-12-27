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

// Failure: an operator adds partitions to a topic of keyed records, to read
// it faster. A key's partition is its hash modulo the partition count, so
// once the producer's metadata shows the new count (within
// metadata.max.age.ms), about half the keys go to another partition than
// before: a key's newer records sit in one partition and its older ones in
// another, with no order between them, and a reader that relies on "one key,
// one partition" sees a key's events out of order. Java's producer does the
// same; here the producer uses Java's murmur2 hashing, and each record lands
// where Java's formula, toPositive(murmur2(key)) % partitions, puts it, before
// and after.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { createPartitions } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  TIMEOUT,
  clientConfigs,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('partitions added');

/**
 * Kafka's Utils.murmur2, the hash Java's producer gives a key.
 *
 * @param {Uint8Array} data
 */
function murmur2(data) {
  const m = 0x5bd1e995;
  let h = 0x9747b28c ^ data.length;
  for (let i = 0; i + 4 <= data.length; i += 4) {
    let k = data[i] | (data[i + 1] << 8) | (data[i + 2] << 16) | (data[i + 3] << 24);
    k = Math.imul(k, m);
    k ^= k >>> 24;
    k = Math.imul(k, m);
    h = Math.imul(h, m) ^ k;
  }
  const tail = data.length & ~3;
  const rest = data.length % 4;
  if (rest === 3) h ^= data[tail + 2] << 16;
  if (rest >= 2) h ^= data[tail + 1] << 8;
  if (rest >= 1) h = Math.imul(h ^ data[tail], m);
  h ^= h >>> 13;
  h = Math.imul(h, m);
  return h ^ (h >>> 15);
}

/**
 * The partition Java's producer gives `key` among `count`.
 *
 * @param {string} key
 * @param {number} count
 */
function javaPartition(key, count) {
  return (murmur2(Buffer.from(key)) & 0x7fffffff) % count;
}

it(
  "partitions added while keyed records are written: about half the keys move to another partition, as Java's formula says, and their older and newer records are then in different partitions",
  async () => {
    // The formula is Java's: the partitions Java's kafka-clients computed
    // (test/java_vectors.json, written by tools/java-vectors/JavaVectors.java).
    /** @type {{ murmur2: { key: string, partition12: number }[] }} */
    const vectors = require('../java_vectors.json');
    assert.deepEqual(
      vectors.murmur2.filter(({ key, partition12 }) => javaPartition(key, 12) !== partition12),
      [],
    );

    const topic = await newTopic('profile-updates', 2);
    const producer = stringProducer({ ...clientConfigs(), 'partitioner.type': 'Murmur2RandomPartitioner', 'metadata.max.age.ms': 1000 });
    const keys = Array.from({ length: 20 }, (_, i) => `user-${i}`);
    /** @param {string} round */
    const writeRound = async (round) => {
      /** @type {Map<string, number>} */
      const landed = new Map();
      for (const key of keys)
        landed.set(key, (await (await producer.send(new ProducerRecord({ topic, key, value: `${key}:${round}` }))).get()).partition);
      return landed;
    };
    const before = await writeRound('before');

    await createPartitions(BOOTSTRAP, topic, 4);
    const deadline = Date.now() + DEADLINE_MS;
    while ((await producer.partitionsFor(topic)).length < 4) {
      assert.ok(Date.now() < deadline, 'the producer did not see the new partitions');
      await sleep(200);
    }
    const after = await writeRound('after');
    await producer.close();

    assert.deepEqual(
      keys.filter((key) => before.get(key) !== javaPartition(key, 2) || after.get(key) !== javaPartition(key, 4)),
      [],
      "keys placed elsewhere than Java's formula",
    );
    const moved = keys.filter((key) => before.get(key) !== after.get(key));
    assert.ok(moved.length > 0 && moved.length < keys.length, `${moved.length} keys moved`);
    // A moved key's two records are in two partitions: nothing orders them.
    const stored = await Promise.all([0, 1, 2, 3].map((partition) => readPartition(topic, partition)));
    for (const key of moved) {
      const holding = [0, 1, 2, 3].filter((partition) => stored[partition].some((record) => record.key === key));
      assert.deepEqual(
        holding,
        [Number(before.get(key)), Number(after.get(key))].sort((a, b) => a - b),
      );
    }
  },
  TIMEOUT,
);
