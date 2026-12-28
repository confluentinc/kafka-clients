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

// Use case: typed events in Schema Registry's wire format, as most
// applications with a schema write them. The value serializer registers the
// value's schema under the subject <topic>-value on first use, over HTTP, and
// writes each value as a zero byte, the schema id as a big-endian int32, and
// then the JSON. Its serialize() returns a Promise, which the producer awaits
// (README, "Serializers"): the first records wait for the registry together,
// and the schema is registered once. A null value stays null, a tombstone.
// The registry here is a small HTTP server of the test's own that answers the
// register call as Schema Registry does. An application that checks its
// registry at startup builds its producer with KafkaProducer.create(), whose
// serializer function may return a Promise: with the registry down, create()
// rejects with Java's "Failed to construct kafka producer", and the
// application fails at once rather than at its first record.

const assert = require('node:assert/strict');
const http = require('node:http');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchRecords } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, newTopic, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<Order>} OrderSerializer */
/** @typedef {{ id: string, customer: string, total: number, items: string[] }} Order */

const it = useCaseTests('schema registry format');

const ORDER_SCHEMA = {
  type: 'object',
  properties: { id: { type: 'string' }, customer: { type: 'string' }, total: { type: 'number' }, items: { type: 'array' } },
  required: ['id', 'customer', 'total'],
};

/**
 * A stand-in for Schema Registry's register call, POST
 * /subjects/<subject>/versions: it answers the subject's schema id, the same
 * id for the same schema, as the registry does. `requests` counts the calls.
 */
async function startRegistry() {
  /** @type {Map<string, number>} */
  const ids = new Map();
  const registry = { url: '', requests: 0, close: () => {} };
  const server = http.createServer((request, response) => {
    let body = '';
    request.setEncoding('utf8');
    request.on('data', (/** @type {string} */ chunk) => (body += chunk));
    request.on('end', () => {
      registry.requests++;
      const match = /^\/subjects\/([^/]+)\/versions$/.exec(request.url ?? '');
      if (request.method !== 'POST' || !match) {
        response.writeHead(404).end();
        return;
      }
      const key = `${decodeURIComponent(match[1])}\n${JSON.parse(body).schema}`;
      if (!ids.has(key)) ids.set(key, 100 + ids.size);
      response.writeHead(200, { 'content-type': 'application/vnd.schemaregistry.v1+json' }).end(JSON.stringify({ id: ids.get(key) }));
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(undefined)));
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  registry.url = `http://127.0.0.1:${address.port}`;
  registry.close = () => server.close();
  return registry;
}

/**
 * A JSON serializer in Schema Registry's wire format, as an application's:
 * the schema is registered under `<topic>-value` on first use, once however
 * many records wait for it, and registered again after a failed try.
 *
 * @implements {OrderSerializer}
 */
class SchemaRegistryJsonSerializer {
  /** @param {string} url */
  constructor(url) {
    this.url = url;
    /** @type {Map<string, Promise<number>>} */
    this.ids = new Map();
  }

  /** @param {string} subject */
  async register(subject) {
    const response = await fetch(`${this.url}/subjects/${encodeURIComponent(subject)}/versions`, {
      method: 'POST',
      headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
      body: JSON.stringify({ schemaType: 'JSON', schema: JSON.stringify(ORDER_SCHEMA) }),
    });
    if (!response.ok) throw new Error(`registering ${subject}: HTTP ${response.status}`);
    return /** @type {{ id: number }} */ (await response.json()).id;
  }

  /** @param {Parameters<OrderSerializer['serialize']>[0]} options */
  async serialize({ topic, data }) {
    if (data === null) return null;
    const subject = `${topic}-value`;
    let id = this.ids.get(subject);
    if (id === undefined) {
      id = this.register(subject);
      this.ids.set(subject, id);
      id.catch(() => this.ids.delete(subject));
    }
    const json = Buffer.from(JSON.stringify(data));
    const framed = Buffer.alloc(5 + json.length);
    framed.writeInt32BE(await id, 1);
    json.copy(framed, 5);
    return framed;
  }
}

/**
 * The schema id and the value of Schema Registry's wire format, or null for
 * a tombstone.
 *
 * @param {Buffer | null} data
 * @returns {{ schemaId: number, value: unknown } | null}
 */
function decode(data) {
  if (data === null) return null;
  assert.equal(data[0], 0, 'the magic byte');
  return { schemaId: data.readInt32BE(1), value: JSON.parse(data.subarray(5).toString()) };
}

it(
  'orders in Schema Registry format: the schema is registered once, each value is framed with its id, and readers decode every order, in order',
  async () => {
    const registry = await startRegistry();
    const topic = await newTopic('orders');
    /** @type {KafkaProducer<string, Order>} */
    const producer = new KafkaProducer({
      configs: clientConfigs(),
      keySerializer: new StringSerializer(),
      valueSerializer: new SchemaRegistryJsonSerializer(registry.url),
    });
    try {
      /** @type {Order[]} */
      const orders = Array.from({ length: 100 }, (_, i) => ({
        id: `order-${i}`,
        customer: `customer-${i % 7}`,
        total: i * 1.5,
        items: ['book', 'pen'].slice(0, (i % 2) + 1),
      }));
      // The first sends go out together, as an application's first requests
      // do, before the schema is registered; then one at a time.
      const first = await Promise.all(
        orders.slice(0, 10).map((order) => producer.send(new ProducerRecord({ topic, key: order.id, value: order }))),
      );
      const futures = [...first];
      for (const order of orders.slice(10)) futures.push(await producer.send(new ProducerRecord({ topic, key: order.id, value: order })));
      futures.push(await producer.send(new ProducerRecord({ topic, key: 'order-0', value: null })));
      await producer.flush();
      for (const future of futures) await future.get();
      assert.equal(registry.requests, 1, 'the schema is registered once');

      const stored = (await fetchRecords(BOOTSTRAP, topic, 0)).records;
      assert.equal(stored.length, orders.length + 1);
      const decoded = stored.map(({ key, value }) => ({ key: key?.toString(), value: decode(value) }));
      assert.deepEqual(
        decoded
          .slice(0, 10)
          .map(({ key }) => key)
          .sort(),
        orders
          .slice(0, 10)
          .map(({ id }) => id)
          .sort(),
        'the first ten, sent together, in any order',
      );
      assert.deepEqual(decoded.slice(10), [
        ...orders.slice(10).map((order) => ({ key: order.id, value: { schemaId: 100, value: order } })),
        { key: 'order-0', value: null },
      ]);
      for (const { value } of decoded.slice(0, 10)) assert.equal(value?.schemaId, 100);
    } finally {
      await producer.close();
      registry.close();
    }
  },
  TIMEOUT,
);

it(
  'the registry down at startup: KafkaProducer.create() rejects with Java\'s "Failed to construct kafka producer", caused by the failed check, so the application fails before its first record',
  async () => {
    const registry = await startRegistry();
    const url = registry.url;
    registry.close();
    /** @type {unknown} */
    let failure;
    await assert.rejects(
      KafkaProducer.create({
        ...clientConfigs(),
        'schema.registry.url': url,
        'key.serializer': () => new StringSerializer(),
        'value.serializer': async ({ configs }) => {
          const given = String(configs['schema.registry.url']);
          // The application's startup check: the registry answers.
          await fetch(`${given}/subjects`);
          return new SchemaRegistryJsonSerializer(given);
        },
      }),
      (e) => {
        failure = e;
        return true;
      },
    );
    assert.ok(failure instanceof KafkaError, String(failure));
    assert.equal(failure.message, 'Failed to construct kafka producer');
    assert.ok(failure.cause instanceof TypeError, `caused by ${String(failure.cause)}`);
    assert.equal(failure.cause.message, 'fetch failed');
  },
  TIMEOUT,
);
