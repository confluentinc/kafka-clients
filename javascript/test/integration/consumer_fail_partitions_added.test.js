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

// Failure: an operator adds partitions to a topic while the application reads
// it, to spread the load. The group takes the new partitions on its own, with
// no restart and no revocation of the partitions it has, and a new partition
// has no committed offset, so auto.offset.reset decides where it starts. With
// earliest every record written to it is read. With latest, the records
// written to it before the application has it are skipped, as Java skips
// them: a topic that may grow wants earliest.

const assert = require('node:assert/strict');

const { createPartitions } = require('./_fetch_records');
const {
  BOOTSTRAP,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('partitions added');

/**
 * Subscribes `consumer` to `topic`, writing each partition assigned and
 * revoked to `events` as `assigned N` and `revoked N`.
 *
 * @param {StringConsumer} consumer
 * @param {string} topic
 * @param {string[]} events
 */
function subscribe(consumer, topic, events) {
  return consumer.subscribe({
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
}

/** @param {{ value: string | Uint8Array | null }[]} records */
function texts(records) {
  return records.map((record) => String(record.value));
}

it(
  'partitions added while the application runs: the group takes them without a restart or a revocation, and with earliest every record written to them is read, in order',
  async () => {
    const topic = await newTopic('orders', 2);
    await produce(topic, [...values('p0', 3, 0), ...values('p1', 3, 1)]);
    const group = freshName('group');
    /** @type {string[]} */
    const events = [];
    /** @type {string[][]} the values read from each partition */
    const read = [[], [], [], []];
    const total = () => read.reduce((sum, partition) => sum + partition.length, 0);
    /** @param {StringRecord} record */
    const handle = (record) => void read[record.partition].push(String(record.value));

    const consumer = stringConsumer(appConfigs(group));
    await subscribe(consumer, topic, events);
    await pollUntil(consumer, () => total() >= 6, handle, 'the first six records');
    await consumer.commitSync();

    await createPartitions(BOOTSTRAP, topic, 4);
    await produce(
      topic,
      [0, 1, 2, 3].flatMap((partition) => values(`after-p${partition}`, 2, partition)),
    );
    await pollUntil(consumer, () => total() >= 14, handle, 'the records written after the growth');
    await consumer.commitSync();

    assert.deepEqual(read[0], texts([...values('p0', 3, 0), ...values('after-p0', 2, 0)]));
    assert.deepEqual(read[1], texts([...values('p1', 3, 1), ...values('after-p1', 2, 1)]));
    assert.deepEqual(read[2], texts(values('after-p2', 2, 2)), 'the new partition from its start');
    assert.deepEqual(read[3], texts(values('after-p3', 2, 3)), 'the new partition from its start');
    assert.deepEqual(events.slice(0, 2).sort(), ['assigned 0', 'assigned 1']);
    assert.deepEqual(events.slice(2).sort(), ['assigned 2', 'assigned 3'], 'the new partitions added; the old ones kept');
    assert.deepEqual(await Promise.all([0, 1, 2, 3].map((partition) => committedOffset(group, tp(topic, partition)))), [5n, 5n, 2n, 2n]);
  },
  TIMEOUT,
);

it(
  'with latest, the records written to a new partition before the application has it are skipped, as Java skips them; the ones written after are read',
  async () => {
    const topic = await newTopic('orders');
    const group = freshName('group');
    /** @type {string[]} */
    const events = [];
    /** @type {string[][]} */
    const read = [[], []];
    /** @param {StringRecord} record */
    const handle = (record) => void read[record.partition].push(String(record.value));

    const consumer = stringConsumer(appConfigs(group, { 'auto.offset.reset': 'latest' }));
    await subscribe(consumer, topic, events);
    await pollUntil(consumer, () => events.includes('assigned 0'), handle, 'partition 0 assigned');
    assert.equal(await consumer.position(tp(topic, 0)), 0n, 'the end of the empty partition');
    await produce(topic, values('live', 2, 0));
    await pollUntil(consumer, () => read[0].length >= 2, handle, 'the live records');

    // The topic grows while the application is between polls, and a record
    // goes to the new partition at once.
    await createPartitions(BOOTSTRAP, topic, 2);
    await produce(topic, values('early', 3, 1));
    await pollUntil(consumer, () => events.includes('assigned 1'), handle, 'partition 1 assigned');
    assert.equal(await consumer.position(tp(topic, 1)), 3n, "the partition's end when the application got it");
    await produce(topic, values('late', 2, 1));
    await pollUntil(consumer, () => read[1].length >= 2, handle, 'the records written after');
    await consumer.commitSync();

    assert.deepEqual(read[0], texts(values('live', 2, 0)));
    assert.deepEqual(read[1], texts(values('late', 2, 1)), 'the three early records skipped');
    assert.deepEqual(events, ['assigned 0', 'assigned 1']);
    assert.equal(await committedOffset(group, tp(topic, 1)), 5n);
  },
  TIMEOUT,
);
