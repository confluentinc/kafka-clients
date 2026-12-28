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

// Use case: telemetry, such as click streams or device metrics, where losing
// a record now and then is fine and speed is not: the application writes
// with acks=0 and never waits for the broker. A record counts as sent once
// it is on the wire, so the delivery report has no offset (hasOffset false,
// offset -1), as Java's does, and keeps the record's own time. The records
// land all the same. The price: a record the broker refuses, here one over
// the topic's max.message.bytes, is lost without any error, its callback
// reporting success, since the broker sends no answer. The broker closes the
// connection instead, so the record sent right after it can be lost too; the
// records after that land. Java's producer does the same.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  clientConfigs,
  freshName,
  metricValue,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').RecordMetadata} RecordMetadata */

const it = useCaseTests('telemetry acks=0');

it(
  "acks=0: the delivery reports have no offset (hasOffset false, offset -1) and keep each record's time, as Java's do, and every record lands",
  async () => {
    const topic = await newTopic('clicks');
    const producer = stringProducer({ ...clientConfigs(), acks: '0' });
    const started = BigInt(Date.now());
    const futures = [];
    for (let i = 0; i < 200; i++)
      futures.push(
        await producer.send(new ProducerRecord({ topic, partition: null, timestamp: started + BigInt(i), key: null, value: `click-${i}` })),
      );
    await producer.flush();
    /** @type {RecordMetadata[]} */
    const reports = [];
    for (const future of futures) reports.push(await future.get());
    await producer.close();
    assert.deepEqual(
      reports.map(({ partition, hasOffset, offset, hasTimestamp, timestamp }) => [partition, hasOffset, offset, hasTimestamp, timestamp]),
      reports.map((_, i) => [0, false, -1n, true, started + BigInt(i)]),
    );
    assert.deepEqual(
      (await readPartition(topic)).map(({ value }) => value),
      reports.map((_, i) => `click-${i}`),
    );
  },
  TIMEOUT,
);

it(
  "acks=0: a record the broker refuses (over the topic's max.message.bytes) is lost with no error, its callback reporting success, and the record sent right after it may be lost too; later records land, as with Java's producer",
  async () => {
    const topic = await newTopic('metrics', 1, { configs: { 'max.message.bytes': '1024' } });
    const clientId = freshName('telemetry');
    const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, acks: '0' });
    /** @type {[string, Error | null][]} */
    const outcomes = [];
    /** @param {string} name @param {string} value */
    const send = async (name, value) => {
      await producer.send({
        record: new ProducerRecord({ topic, key: name, value }),
        callback: ({ exception }) => void outcomes.push([name, exception]),
      });
      await producer.flush();
    };
    await send('cpu', 'cpu=0.42');
    await send('heap-dump', 'x'.repeat(5000));
    const samples = Array.from({ length: 10 }, (_, i) => `memory-${i}`);
    for (const name of samples) {
      await send(name, 'memory=0.73');
      await sleep(200);
    }
    assert.deepEqual(
      outcomes,
      ['cpu', 'heap-dump', ...samples].map((name) => [name, null]),
      'every callback reports success',
    );
    assert.equal(metricValue(producer, 'record-error-total', 'producer-metrics'), 0, 'no error is counted');
    await producer.close();
    // The broker answers a refused acks=0 write by closing the connection;
    // memory-0, sent at once after it, goes out on that connection and is
    // lost too, in Java's producer as here, when it beats the close. The
    // records after it go out on a new connection.
    const stored = (await readPartition(topic)).map(({ key }) => String(key));
    console.log(`acks=0, stored after a refused record: ${stored.join(' ')}`);
    assert.deepEqual(
      stored.filter((name) => name !== 'memory-0'),
      ['cpu', ...samples.slice(1)],
      'the refused record is gone, and the later ones land',
    );
  },
  TIMEOUT,
);
