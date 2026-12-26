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

// Use case: an application consumes typed values, JSON or schema-framed Avro
// or Protobuf, through deserializers, the second looking its schema up
// asynchronously as a schema registry client does, and carries tracing IDs
// in headers.

const assert = require('node:assert/strict');

const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { TIMEOUT, appConfigs, freshName, newTopic, pollUntil, produce, sleep, track, useCaseTests } = require('./_use_cases');

const it = useCaseTests('typed values');

/** @typedef {{ id: number, item: string }} Order */
/** @typedef {{ name: string, age: number | null }} Customer */
/** @template T @typedef {import('@confluentinc/kafka-javascript/common/serialization').Deserializer<T>} Deserializer */
/** @template K, V @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<K, V>} ConsumerRecord */

it(
  'JSON values through a deserializer and a traceparent header: typed values, the header as sent, a tombstone as null without the deserializer',
  async () => {
    const topic = await newTopic('orders');
    const trace = ['00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', '00-4bf92f3577b34da6a3ce929d0e0e4737-00f067aa0ba902b8-01'];
    await produce(topic, [
      { key: 'order-1', value: JSON.stringify({ id: 1, item: 'book' }), headers: [['traceparent', Buffer.from(trace[0] ?? '')]] },
      { key: 'order-2', value: JSON.stringify({ id: 2, item: 'pen' }), headers: [['traceparent', Buffer.from(trace[1] ?? '')]] },
      { key: 'order-1', value: null },
    ]);
    let parsed = 0;
    /** @type {Deserializer<Order>} */
    const json = {
      deserialize: ({ data }) => {
        parsed++;
        return JSON.parse(data.toString('utf8'));
      },
    };
    const consumer = track(
      new KafkaConsumer({ configs: appConfigs(freshName('group')), keyDeserializer: new StringDeserializer(), valueDeserializer: json }),
    );
    await consumer.subscribe([topic]);
    /** @type {ConsumerRecord<string, Order>[]} */
    const records = [];
    await pollUntil(
      consumer,
      () => records.length === 3,
      (record) => void records.push(record),
      'the three records',
    );
    assert.deepEqual(
      records.map((r) => [r.key, r.value]),
      [
        ['order-1', { id: 1, item: 'book' }],
        ['order-2', { id: 2, item: 'pen' }],
        ['order-1', null],
      ],
    );
    assert.deepEqual(
      records.map((r) => r.headers.lastHeader('traceparent')?.value()?.toString() ?? null),
      [trace[0], trace[1], null],
    );
    assert.equal(parsed, 2, 'the tombstone skips the deserializer');
  },
  TIMEOUT,
);

it(
  'schema-framed values (magic byte, schema id, payload) through an async deserializer that looks each schema up once: every value decoded by its own schema, in order',
  async () => {
    const topic = await newTopic('customers');
    /** @type {Map<number, (payload: Buffer) => Customer>} the schemas: the first a name, the second an age byte and a name */
    const registry = new Map();
    registry.set(1, (payload) => ({ name: payload.toString('utf8'), age: null }));
    registry.set(2, (payload) => ({ name: payload.subarray(1).toString('utf8'), age: payload.readUInt8(0) }));
    /**
     * @param {number} schema
     * @param {Buffer} payload
     */
    const frame = (schema, payload) => {
      const header = Buffer.alloc(5);
      header.writeUInt8(0, 0);
      header.writeUInt32BE(schema, 1);
      return Buffer.concat([header, payload]);
    };
    await produce(topic, [
      { value: frame(1, Buffer.from('ada')) },
      { value: frame(2, Buffer.concat([Buffer.from([36]), Buffer.from('grace')])) },
      { value: frame(1, Buffer.from('alan')) },
      { value: frame(2, Buffer.concat([Buffer.from([41]), Buffer.from('edsger')])) },
    ]);
    /** @type {Map<number, (payload: Buffer) => Customer>} */
    const cache = new Map();
    let lookups = 0;
    /** @type {Deserializer<Customer>} */
    const framed = {
      deserialize: async ({ data }) => {
        assert.equal(data.readUInt8(0), 0, 'the magic byte');
        const id = data.readUInt32BE(1);
        let decode = cache.get(id);
        if (decode === undefined) {
          lookups++;
          await sleep(5);
          decode = registry.get(id);
          assert.ok(decode, `schema ${id}`);
          cache.set(id, decode);
        }
        return decode(data.subarray(5));
      },
    };
    const consumer = track(
      new KafkaConsumer({ configs: appConfigs(freshName('group')), keyDeserializer: new StringDeserializer(), valueDeserializer: framed }),
    );
    await consumer.subscribe([topic]);
    /** @type {(Customer | null)[]} */
    const decoded = [];
    await pollUntil(
      consumer,
      () => decoded.length === 4,
      (record) => void decoded.push(record.value),
      'the four records',
    );
    assert.deepEqual(decoded, [
      { name: 'ada', age: null },
      { name: 'grace', age: 36 },
      { name: 'alan', age: null },
      { name: 'edsger', age: 41 },
    ]);
    assert.equal(lookups, 2, 'one lookup per schema');
  },
  TIMEOUT,
);
