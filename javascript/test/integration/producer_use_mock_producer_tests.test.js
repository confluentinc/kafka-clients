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

// Use case: an application unit-tests its Kafka code without Kafka. The code
// takes a Producer, the interface KafkaProducer and MockProducer share, and
// its tests hand it a MockProducer, Java's mock, which answers as the
// producer does: send() resolves with a future, and the record completes
// when the test says (completeNext(), errorNext()). history() holds the very
// records the code sent, so a test checks keys, values and headers with no
// broker; errorNext() fails the next record as a broker's error would, and
// setSendException() makes send() itself reject, so the code's error
// handling runs too. The same code, given a KafkaProducer, writes to a real
// topic what history() held, in the same order. One difference to keep out
// of unit tests: the mock puts every record on partition 0, as Java's mock
// with its empty cluster does, where the producer spreads the keys over the
// topic's partitions.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { NotEnoughReplicasError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { MockProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').Producer<string, string>} Producer */
/** @typedef {{ id: string, type: string, total: number }} OrderEvent */

const it = useCaseTests('MockProducer in unit tests');

/**
 * The application's code under test: it writes each order event keyed by
 * the order's id, its type in a header, and answers with the record's
 * partition and offset; a failure reaches its caller.
 */
class OrderEvents {
  /**
   * @param {Producer} producer
   * @param {string} topic
   */
  constructor(producer, topic) {
    this.producer = producer;
    this.topic = topic;
  }

  /** @param {OrderEvent} event */
  async publish(event) {
    const record = new ProducerRecord({
      topic: this.topic,
      partition: null,
      key: event.id,
      value: JSON.stringify({ type: event.type, total: event.total }),
      headers: [['event-type', Buffer.from(event.type)]],
    });
    const future = await this.producer.send(record);
    const metadata = await future.get();
    return { partition: metadata.partition, offset: metadata.offset };
  }
}

/** @type {OrderEvent[]} */
const EVENTS = [
  { id: 'order-1', type: 'created', total: 30 },
  { id: 'order-2', type: 'created', total: 12 },
  { id: 'order-1', type: 'paid', total: 30 },
  { id: 'order-3', type: 'created', total: 99 },
  { id: 'order-2', type: 'cancelled', total: 12 },
];

/**
 * A mock with the application's serializers.
 *
 * @param {boolean} autoComplete
 * @returns {MockProducer<string, string>}
 */
function mockProducer(autoComplete) {
  return new MockProducer({
    autoComplete,
    partitioner: null,
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
}

/**
 * Waits, a turn of the event loop at a time, until `mock` has sent `count` records.
 *
 * @param {MockProducer<string, string>} mock
 * @param {number} count
 */
async function sent(mock, count) {
  for (let turn = 0; mock.history().length < count; turn++) {
    assert.ok(turn < 1000, `the application sent ${mock.history().length} records, not ${count}`);
    await new Promise((resolve) => setImmediate(resolve));
  }
}

/**
 * A record the mock holds, as a test compares it: key, value and headers as text.
 *
 * @param {ProducerRecord<string, string>} record
 */
function asText(record) {
  return {
    key: record.key,
    value: record.value,
    headers: [...record.headers].map((header) => `${header.key()}=${String(header.value())}`),
  };
}

it("the application's unit test, with no broker: history() holds what it sent, and a broker's error and a refused send() each reach its caller", async () => {
  const mock = mockProducer(false);
  const app = new OrderEvents(mock, 'orders');

  const first = app.publish(/** @type {OrderEvent} */ (EVENTS[0]));
  await sent(mock, 1);
  assert.ok(mock.completeNext());
  assert.deepEqual(await first, { partition: 0, offset: 0n });
  assert.deepEqual(asText(/** @type {ProducerRecord<string, string>} */ (mock.history()[0])), {
    key: 'order-1',
    value: '{"type":"created","total":30}',
    headers: ['event-type=created'],
  });

  const broker = new NotEnoughReplicasError('Messages are rejected since there are fewer in-sync replicas than required.');
  const second = app.publish(/** @type {OrderEvent} */ (EVENTS[1]));
  await sent(mock, 2);
  assert.ok(mock.errorNext(broker));
  await assert.rejects(second, (e) => e instanceof ExecutionError && e.cause === broker);

  const refused = new Error('the producer is closed');
  mock.setSendException(refused);
  await assert.rejects(app.publish(/** @type {OrderEvent} */ (EVENTS[2])), (e) => e === refused);
  await mock.close();
  assert.ok(mock.closed());
});

it(
  'the same code against a real topic writes what history() held, in the same order; the mock put every record on partition 0, the producer spreads the keys',
  async () => {
    const mock = mockProducer(true);
    const mocked = new OrderEvents(mock, 'orders');
    const mockAnswers = [];
    for (const event of EVENTS) mockAnswers.push(await mocked.publish(event));
    const expected = mock.history().map((record) => asText(record));
    await mock.close();

    const topic = await newTopic('orders', 3);
    const producer = stringProducer(clientConfigs());
    const real = new OrderEvents(producer, topic);
    const realAnswers = [];
    for (const event of EVENTS) realAnswers.push(await real.publish(event));
    await producer.close();

    /** @type {import('./_use_cases').StoredRecord[][]} */
    const partitions = [];
    for (let partition = 0; partition < 3; partition++) partitions.push(await readPartition(topic, partition));
    assert.equal(partitions.flat().length, EVENTS.length, 'nothing else in the topic');
    const written = realAnswers.map(({ partition, offset }) => {
      const record = partitions[partition]?.find((each) => each.offset === Number(offset));
      assert.ok(record, `partition ${partition} holds no record at offset ${offset}`);
      return { key: record.key, value: record.value, headers: record.headers.map(([key, value]) => `${key}=${value}`) };
    });
    assert.deepEqual(written, expected, 'the topic holds what history() held, record for record');
    assert.deepEqual(new Set(mockAnswers.map(({ partition }) => partition)), new Set([0]), 'the mock answers partition 0 for every record');
    assert.ok(new Set(realAnswers.map(({ partition }) => partition)).size > 1, 'the producer spreads the keys over the partitions');
  },
  TIMEOUT,
);
