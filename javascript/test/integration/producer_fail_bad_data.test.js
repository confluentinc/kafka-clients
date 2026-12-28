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

// Failure: bad data reaches the producer. The application's JSON serializer
// checks each order and throws SerializationError, Java's
// SerializationException, for one without a total; and JSON.stringify
// throws TypeError for an amount that is a BigInt, which the producer
// answers as Java answers a ClassCastException in a serializer: a
// SerializationError "Can't convert value of class Object to class
// OrderSerializer specified in value.serializer", the TypeError its cause
// (README, "Serializers"). Either way send() itself rejects, as Java's
// send() throws, and only that record fails: the application catches it,
// sends the raw order to a dead-letter topic with the reason in a header,
// and goes on; the good orders land in order. Java counts each such record
// in record-error-total (KafkaProducer.doSend records its "errors" sensor
// for a KafkaException); this client counts none, so the last check is a
// known issue, which knownIssue() expects to fail until the core and the
// binding record it (design/current/producer/DECISIONS.md, entry 31).

const assert = require('node:assert/strict');
const { inspect } = require('node:util');

const { SerializationError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  clientConfigs,
  freshName,
  knownIssue,
  metricValue,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {{ id: string, total?: number | bigint }} Order */
/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<Order>} ValueSerializer */

const it = useCaseTests('bad data');

/**
 * The application's value serializer: an order as JSON, refusing one with
 * no total.
 *
 * @implements {ValueSerializer}
 */
class OrderSerializer {
  /** @param {{ data: Order | null }} options */
  serialize({ data }) {
    if (data === null) return null;
    if (data.total === undefined) throw new SerializationError(`order ${data.id} has no total`);
    return Buffer.from(JSON.stringify(data));
  }
}

it(
  "a serializer that refuses an order, and JSON.stringify failing on a BigInt: send() rejects with SerializationError, as Java's send() throws; the application sends those orders to a dead-letter topic, and the good ones land in order",
  async () => {
    const topic = await newTopic('orders');
    const deadLetterTopic = await newTopic('orders-dead-letter');
    const clientId = freshName('order-service');
    /** @type {KafkaProducer<string, Order>} */
    const producer = new KafkaProducer({
      configs: { ...clientConfigs(), 'client.id': clientId },
      keySerializer: new StringSerializer(),
      valueSerializer: new OrderSerializer(),
    });
    const deadLetters = stringProducer(clientConfigs());
    try {
      /** @type {Order[]} */
      const orders = Array.from({ length: 20 }, (_, i) => ({ id: `order-${i}`, total: i * 10 }));
      delete orders[5].total;
      orders[12].total = 120n;
      /** @type {[string, unknown][]} */
      const rejected = [];
      const futures = [];
      for (const order of orders) {
        try {
          futures.push(await producer.send(new ProducerRecord({ topic, key: order.id, value: order })));
        } catch (e) {
          if (!(e instanceof SerializationError)) throw e;
          rejected.push([order.id, e]);
          const reason = /** @type {[string, Uint8Array]} */ (['error', Buffer.from(e.message)]);
          futures.push(
            await deadLetters.send(
              new ProducerRecord({ topic: deadLetterTopic, partition: null, key: order.id, value: inspect(order), headers: [reason] }),
            ),
          );
        }
      }
      for (const future of futures) await future.get();

      assert.deepEqual(
        rejected.map(([id]) => id),
        ['order-5', 'order-12'],
      );
      const [[, refused], [, unencodable]] = rejected;
      assert.ok(refused instanceof SerializationError);
      assert.equal(refused.message, 'order order-5 has no total', 'what the serializer threw, as it is');
      assert.ok(unencodable instanceof SerializationError);
      assert.equal(unencodable.message, "Can't convert value of class Object to class OrderSerializer specified in value.serializer");
      assert.ok(unencodable.cause instanceof TypeError, `caused by ${String(unencodable.cause)}`);
      assert.equal(unencodable.cause.message, 'Do not know how to serialize a BigInt');

      assert.deepEqual(
        (await readPartition(topic)).map(({ key }) => key),
        orders.map(({ id }) => id).filter((id) => id !== 'order-5' && id !== 'order-12'),
      );
      assert.deepEqual(
        (await readPartition(deadLetterTopic)).map(({ key, headers }) => [key, headers]),
        [
          ['order-5', [['error', 'order order-5 has no total']]],
          ['order-12', [['error', "Can't convert value of class Object to class OrderSerializer specified in value.serializer"]]],
        ],
      );
      await knownIssue('design/current/producer/DECISIONS.md, entry 31', () =>
        assert.equal(
          metricValue(producer, 'record-error-total', 'producer-metrics'),
          2,
          "record-error-total counts the two records, as Java's does",
        ),
      );
    } finally {
      await producer.close();
      await deadLetters.close();
    }
  },
  TIMEOUT,
);
