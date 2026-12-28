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

// Failure: to save allocations, an app encodes each event into one scratch
// Buffer it reuses, or its serializer does, and sends without awaiting each
// send(). The client reads a Buffer key or value until send()'s Promise
// settles, not only during the call (README, "Keys and values are not
// copied"; MIGRATION.md, "Same code, different result"). A producer that
// already knows the topic, with room in its buffer, takes a record inside
// send(), so the app works in a test on a warm producer. At startup, before
// the producer has the topic's metadata, and when its buffer is full, send()
// waits, and every record that waited goes out with the bytes the Buffer
// holds when the wait ends: the last event's. Java's send() blocks while it
// waits, and copies the bytes into its batch before it returns, and 1.x
// copies a plain Buffer inside send(), so the same code works there. The
// fixes: await send() before writing to the Buffer again, send a copy, or
// have the serializer return a new Buffer for each record.

const assert = require('node:assert/strict');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, useCaseTests, withSlowRequests } = require('./_use_cases');

const it = useCaseTests('reused buffer');

/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<string>} StringValueSerializer */

const EVENTS = 10;
const SIZE = 1000;

/**
 * The id event `i` carries, at the start of its value: of one width, so that
 * each overwrites the one before.
 *
 * @param {number} i
 */
const eventId = (i) => `event-${String(i).padStart(3, '0')}`;

/**
 * The ids of events `from` to `to`, `to` excluded.
 *
 * @param {number} from
 * @param {number} to
 */
const ids = (from, to) => Array.from({ length: to - from }, (_, i) => eventId(from + i));

/**
 * The ids the topic's partition holds, in offset order.
 *
 * @param {string} topic
 */
async function storedIds(topic) {
  return (await readPartition(topic, 0)).map((record) => (record.value ?? '').slice(0, eventId(0).length));
}

/**
 * A producer of the values an app encodes itself, as Buffers.
 *
 * @param {Record<string, string | number>} [configs]
 */
function bytesProducer(configs = {}) {
  return new KafkaProducer({ configs: { ...clientConfigs(), 'linger.ms': 0, ...configs } });
}

/**
 * A serializer that encodes an event id into a value of SIZE bytes: into one
 * Buffer it keeps, with `reuse`, or into a new one for each record.
 *
 * @implements {StringValueSerializer}
 */
class EventSerializer {
  /** @param {{ reuse: boolean }} options */
  constructor({ reuse }) {
    this.reuse = reuse;
    this.out = Buffer.alloc(SIZE);
  }

  configure() {}

  /** @param {Parameters<StringValueSerializer['serialize']>[0]} serialize */
  serialize({ data }) {
    if (data === null) return null;
    const out = this.reuse ? this.out : Buffer.alloc(SIZE);
    out.fill('.');
    out.write(data);
    return out;
  }

  close() {}
}

/**
 * Sends `count` events from `first` on through one scratch Buffer, writing
 * each event over the one before, and awaits the sends only at the end.
 *
 * @param {KafkaProducer<Uint8Array, Uint8Array>} producer
 * @param {string} topic
 * @param {number} first
 * @param {number} count
 */
async function sendThroughScratch(producer, topic, first, count) {
  const scratch = Buffer.alloc(SIZE, '.');
  const sends = [];
  for (let i = first; i < first + count; i++) {
    scratch.write(eventId(i));
    sends.push(producer.send({ record: new ProducerRecord({ topic, value: scratch }) }));
  }
  await Promise.all(sends);
  await producer.flush();
}

it(
  "one scratch Buffer for every event's value, sends not awaited one by one: at startup, before the producer knows the topic, every record carries the last event's bytes; on the warm producer the same code works",
  async () => {
    const topic = await newTopic('events');
    const producer = bytesProducer();
    try {
      await sendThroughScratch(producer, topic, 0, EVENTS);
      assert.deepEqual(await storedIds(topic), Array(EVENTS).fill(eventId(EVENTS - 1)));

      await sendThroughScratch(producer, topic, EVENTS, EVENTS);
      assert.deepEqual((await storedIds(topic)).slice(EVENTS).sort(), ids(EVENTS, 2 * EVENTS));
    } finally {
      await producer.close();
    }
  },
  TIMEOUT,
);

it(
  "when the producer's buffer is full, every send that waits for room carries the last event's bytes",
  async () => {
    const topic = await newTopic('events');
    const clientId = 'reused-buffer-full';
    const total = 60;
    const producer = bytesProducer({
      'client.id': clientId,
      'buffer.memory': 32768,
      'batch.size': 4096,
      'max.in.flight.requests.per.connection': 1,
    });
    try {
      await producer.partitionsFor({ topic });
      await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1000, delayMs: 200 }, () =>
        sendThroughScratch(producer, topic, 0, total),
      );
      const stored = await storedIds(topic);
      const firstWrong = stored.findIndex((id, i) => id !== eventId(i));
      console.log(`full buffer: the first ${firstWrong} of ${total} records have their own bytes, the rest ${eventId(total - 1)}'s`);
      assert.ok(firstWrong > 0 && firstWrong < total, `first wrong record: ${firstWrong}`);
      assert.deepEqual(stored.slice(firstWrong), Array(total - firstWrong).fill(eventId(total - 1)));
    } finally {
      await producer.close();
    }
  },
  TIMEOUT,
);

it(
  "a serializer that reuses its output Buffer: at startup every record carries the last event's bytes",
  async () => {
    const topic = await newTopic('events');
    const producer = new KafkaProducer({
      configs: { ...clientConfigs(), 'linger.ms': 0 },
      keySerializer: new StringSerializer(),
      valueSerializer: new EventSerializer({ reuse: true }),
    });
    try {
      await Promise.all(ids(0, EVENTS).map((id) => producer.send({ record: new ProducerRecord({ topic, value: id }) })));
      await producer.flush();
      assert.deepEqual(await storedIds(topic), Array(EVENTS).fill(eventId(EVENTS - 1)));
    } finally {
      await producer.close();
    }
  },
  TIMEOUT,
);

it(
  'the fixes, at startup: awaiting each send() before writing to the Buffer again, sending a copy, or a serializer that returns a new Buffer for each record; every record has its own bytes',
  async () => {
    const awaited = await newTopic('events');
    const copied = await newTopic('events');
    const serialized = await newTopic('events');
    const plain = bytesProducer();
    const fixed = new KafkaProducer({
      configs: { ...clientConfigs(), 'linger.ms': 0 },
      keySerializer: new StringSerializer(),
      valueSerializer: new EventSerializer({ reuse: false }),
    });
    try {
      const scratch = Buffer.alloc(SIZE, '.');
      for (let i = 0; i < EVENTS; i++) {
        scratch.write(eventId(i));
        await plain.send({ record: new ProducerRecord({ topic: awaited, value: scratch }) });
      }
      const sends = [];
      for (let i = 0; i < EVENTS; i++) {
        scratch.write(eventId(i));
        sends.push(plain.send({ record: new ProducerRecord({ topic: copied, value: Buffer.from(scratch) }) }));
      }
      await Promise.all(sends);
      await Promise.all(ids(0, EVENTS).map((id) => fixed.send({ record: new ProducerRecord({ topic: serialized, value: id }) })));
      await Promise.all([plain.flush(), fixed.flush()]);

      assert.deepEqual(await storedIds(awaited), ids(0, EVENTS));
      assert.deepEqual((await storedIds(copied)).sort(), ids(0, EVENTS));
      assert.deepEqual((await storedIds(serialized)).sort(), ids(0, EVENTS));
    } finally {
      await Promise.all([plain.close(), fixed.close()]);
    }
  },
  TIMEOUT,
);
