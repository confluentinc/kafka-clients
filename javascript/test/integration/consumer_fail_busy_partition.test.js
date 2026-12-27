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

// Failure: one partition is far busier than the others, as when one key
// floods the topic or a backlog builds up behind an outage. The quiet
// partitions' records do not wait for the busy one's whole backlog: each
// fetch takes up to max.partition.fetch.bytes from every partition, and,
// as in Java, a partition whose records are still waiting in the consumer
// is not fetched again, so a quiet partition's records come after about a
// fetch's worth of the busy one's.

const assert = require('node:assert/strict');

const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('busy partition');

/** The fetch size per partition. */
const PARTITION_FETCH_BYTES = 64 * 1024;
/** How many of these records a fetch of PARTITION_FETCH_BYTES takes: about 600. */
const FETCH_WORTH = 650;

/**
 * `count` records of about 100 bytes, `p<partition>-<n>`, to `partition`.
 *
 * @param {number} partition
 * @param {number} count
 */
function backlog(partition, count) {
  return Array.from({ length: count }, (_, n) => ({ partition, value: `p${partition}-${String(n).padStart(6, '0')}-${'x'.repeat(88)}` }));
}

it(
  "a backlog of 20,000 records on one partition and 10 on the other: the other's records come within the first fetches' worth, not after the backlog",
  async () => {
    const topic = await newTopic('events', 2);
    await produce(topic, [...backlog(0, 20_000), ...backlog(1, 10)]);
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.partition.fetch.bytes': PARTITION_FETCH_BYTES }));
    await consumer.subscribe([topic]);

    /** @type {number[]} */
    const order = [];
    const deadline = Date.now() + DEADLINE_MS;
    while (order.length < 20_010) {
      assert.ok(Date.now() < deadline, `${order.length} of 20,010 within ${DEADLINE_MS / 1000} s`);
      for (const record of await consumer.poll(200)) order.push(record.partition);
    }
    await consumer.close();

    const busyBefore = order.indexOf(1);
    const lastQuiet = order.lastIndexOf(1);
    assert.ok(busyBefore >= 0);
    assert.ok(
      lastQuiet < 3 * FETCH_WORTH,
      `the quiet partition's records came after ${busyBefore} to ${lastQuiet} records of the busy one, of 20,000`,
    );
  },
  TIMEOUT,
);

it(
  "a new record on the quiet partition while the application works through a backlog of 50,000: it comes within a few fetches' worth of the backlog, not after it",
  async () => {
    const topic = await newTopic('events', 2);
    await produce(topic, backlog(0, 50_000));
    const producer = new KafkaProducer({ configs: { ...clientConfigs(), acks: 'all', 'linger.ms': 0 } });
    try {
      // Connected before it is needed, so the record goes out at once.
      await (await producer.send(new ProducerRecord({ topic, partition: 1, key: null, value: Buffer.from('warm-up') }))).get();
      const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.partition.fetch.bytes': PARTITION_FETCH_BYTES }));
      await consumer.subscribe([topic]);

      let busyRead = 0;
      /** @type {number | null} */
      let busyWhenWritten = null;
      /** @type {number | null} */
      let busyWhenArrived = null;
      let writtenAt = 0;
      let arrivedAt = 0;
      const deadline = Date.now() + DEADLINE_MS;
      while (busyWhenArrived === null) {
        assert.ok(Date.now() < deadline, `the new record not within ${DEADLINE_MS / 1000} s`);
        for (const record of await consumer.poll(200)) {
          if (record.partition === 0) busyRead++;
          else if (record.value === 'news') {
            busyWhenArrived = busyRead;
            arrivedAt = Date.now();
          }
        }
        // The application's work on each batch.
        await sleep(10);
        if (busyWhenWritten === null && busyRead >= 5000) {
          await (await producer.send(new ProducerRecord({ topic, partition: 1, key: null, value: Buffer.from('news') }))).get();
          busyWhenWritten = busyRead;
          writtenAt = Date.now();
        }
      }
      await consumer.close();

      assert.ok(busyWhenWritten !== null);
      const waitedFor = busyWhenArrived - busyWhenWritten;
      assert.ok(busyWhenArrived < 50_000, 'before the end of the backlog');
      assert.ok(
        waitedFor < 3 * FETCH_WORTH,
        `the new record came after ${waitedFor} more records of the busy partition, of ${50_000 - busyWhenWritten} left`,
      );
      assert.ok(arrivedAt - writtenAt < 5000, `${arrivedAt - writtenAt} ms after it was written`);
    } finally {
      await producer.close();
    }
  },
  TIMEOUT,
);
