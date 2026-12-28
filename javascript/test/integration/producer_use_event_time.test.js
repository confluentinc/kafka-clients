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

// Use case: records stamped with the time the event happened, not the time
// they were sent: a device that was offline sends its last hour's readings
// at once, each with the time it was taken (ProducerRecord's timestamp). On a
// topic with the default message.timestamp.type, CreateTime, Kafka keeps that
// time: the delivery report returns it, readers see it, and a reader finds
// the readings from a point in time with offsetsForTimes(). A topic set to
// LogAppendTime stamps each record with the broker's time instead, as some
// teams set audit topics: the producer's time is dropped, and the delivery
// report returns the broker's time, as Java's RecordMetadata does.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Reading */

const it = useCaseTests('event time');

const MINUTE = 60_000n;

/**
 * Every record of `topic`'s partition 0, read from its start.
 *
 * @param {string} topic
 * @param {number} count how many there are
 */
async function readAll(topic, count) {
  const reader = stringConsumer(appConfigs(freshName('dashboard')));
  await reader.assign([tp(topic)]);
  /** @type {Reading[]} */
  const seen = [];
  await pollUntil(
    reader,
    () => seen.length >= count,
    (record) => void seen.push(record),
    `${count} readings`,
  );
  return { reader, seen };
}

it(
  "readings stamped with the time they were taken: Kafka keeps each one's time (CreateTime), the delivery report and readers see it, and offsetsForTimes() finds the readings of the last half hour",
  async () => {
    const topic = await newTopic('readings');
    const producer = stringProducer(clientConfigs());
    const now = BigInt(Date.now());
    // The device's last hour, one reading every 5 minutes, sent at once.
    const readings = Array.from({ length: 12 }, (_, i) => ({
      takenAt: now - 60n * MINUTE + BigInt(i) * 5n * MINUTE,
      value: `celsius=${20 + i}`,
    }));
    const futures = [];
    for (const { takenAt, value } of readings)
      futures.push(await producer.send(new ProducerRecord({ topic, partition: null, timestamp: takenAt, key: 'sensor-7', value })));
    const reports = [];
    for (const future of futures) reports.push(await future.get());
    await producer.close();
    assert.deepEqual(
      reports.map(({ timestamp }) => timestamp),
      readings.map(({ takenAt }) => takenAt),
      'the delivery reports return the time each reading was taken',
    );

    const { reader, seen } = await readAll(topic, readings.length);
    assert.deepEqual(
      seen.map(({ value, timestamp, timestampType }) => [value, timestamp, String(timestampType)]),
      readings.map(({ value, takenAt }) => [value, takenAt, 'CreateTime']),
    );

    const partition = tp(topic);
    const halfHourAgo = now - 30n * MINUTE;
    const found = (await reader.offsetsForTimes(new TopicPartitionMap([[partition, halfHourAgo]]))).get(partition);
    assert.ok(found, 'a reading from the last half hour');
    assert.deepEqual([found.offset(), found.timestamp()], [6n, readings[6].takenAt]);
    const later = (await reader.offsetsForTimes(new TopicPartitionMap([[partition, now + MINUTE]]))).get(partition);
    assert.equal(later, null, 'no reading after the last one');
    await reader.close();
  },
  TIMEOUT,
);

it(
  "a topic set to LogAppendTime stamps each record with the broker's time: the reading's own time is dropped, and the delivery report and readers see the broker's, as with Java's producer",
  async () => {
    const topic = await newTopic('audit', 1, { configs: { 'message.timestamp.type': 'LogAppendTime' } });
    const producer = stringProducer(clientConfigs());
    const before = BigInt(Date.now());
    const takenAt = before - 60n * MINUTE;
    const report = await (
      await producer.send(new ProducerRecord({ topic, partition: null, timestamp: takenAt, key: 'sensor-7', value: 'celsius=20' }))
    ).get();
    const after = BigInt(Date.now());
    await producer.close();
    assert.ok(
      report.timestamp >= before - 1000n && report.timestamp <= after + 1000n,
      `the delivery report's time ${report.timestamp} is not the broker's, between ${before} and ${after}`,
    );

    const { reader, seen } = await readAll(topic, 1);
    assert.deepEqual(
      seen.map(({ value, timestamp, timestampType }) => [value, timestamp, String(timestampType)]),
      [['celsius=20', report.timestamp, 'LogAppendTime']],
    );
    await reader.close();
  },
  TIMEOUT,
);
