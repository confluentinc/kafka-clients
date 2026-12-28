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

// Use case: an ingest endpoint takes a batch of events in one request, as an
// IoT gateway posts the readings it collected, writes each to Kafka, and
// answers with each event's outcome, so the caller resends only the events
// that failed. A record fails one of two ways, and the handler catches both:
// send() rejects, as for a value the serializer refuses (SerializationError),
// or the record's future fails, as for a record larger than max.request.size
// (RecordTooLargeError, Java's text). Neither touches the other events: the
// handler awaits each send() in turn, which keeps their order, then all the
// futures, and the answer lists 498 events with the partition and offset
// that hold them, in the request's order, and 2 with their reason. The
// caller fixes the two and sends them again, and they land.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { SerializationError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, useCaseTests } = require('./_use_cases');

/** @typedef {{ device: string, celsius: unknown, attachment?: string }} Reading */
/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<Reading>} ReadingFormat */
/** @typedef {{ index: number, status: 'ok', partition: number, offset: bigint } | { index: number, status: 'failed', error: string }} Outcome */

const it = useCaseTests('batch endpoint');

const BATCH = 500;
const BAD_VALUE = 100;
const TOO_LARGE = 400;

/**
 * The gateway's JSON format: a reading's temperature must be a number.
 *
 * @implements {ReadingFormat}
 */
class ReadingSerializer {
  /** @param {Parameters<ReadingFormat['serialize']>[0]} options */
  serialize({ data }) {
    if (data === null) return null;
    if (typeof data.celsius !== 'number') throw new SerializationError(`celsius must be a number, not ${JSON.stringify(data.celsius)}`);
    return Buffer.from(JSON.stringify(data));
  }
}

/**
 * The endpoint's handler: writes each event, and answers with each one's
 * outcome, in the request's order.
 *
 * @param {KafkaProducer<string, Reading>} producer
 * @param {string} topic
 * @param {Reading[]} events
 * @returns {Promise<Outcome[]>}
 */
async function ingest(producer, topic, events) {
  /**
   * @param {number} index
   * @param {unknown} e
   * @returns {Outcome}
   */
  const failed = (index, e) => {
    const error = /** @type {Error} */ (e instanceof ExecutionError ? e.cause : e);
    return { index, status: 'failed', error: `${error.constructor.name}: ${error.message}` };
  };
  /** @type {Promise<Outcome>[]} */
  const outcomes = [];
  for (const [index, event] of events.entries()) {
    try {
      const future = await producer.send(new ProducerRecord({ topic, key: event.device, value: event }));
      outcomes.push(
        future.get().then(
          ({ partition, offset }) => ({ index, status: 'ok', partition, offset }),
          (e) => failed(index, e),
        ),
      );
    } catch (e) {
      outcomes.push(Promise.resolve(failed(index, e)));
    }
  }
  return Promise.all(outcomes);
}

it(
  'a batch of 500 events with a bad value and an oversized one: the answer gives the partition and offset of each of the 498 that landed, in order, and the reason for each of the 2 that failed; resent once fixed, they land',
  async () => {
    const topic = await newTopic('readings');
    /** @type {KafkaProducer<string, Reading>} */
    const producer = new KafkaProducer({
      configs: clientConfigs(),
      keySerializer: new StringSerializer(),
      valueSerializer: new ReadingSerializer(),
    });
    try {
      /** @type {Reading[]} */
      const batch = Array.from({ length: BATCH }, (_, i) => ({ device: 'gateway-7', celsius: 20 + (i % 10) / 10 }));
      batch[BAD_VALUE] = { device: 'gateway-7', celsius: 'n/a' };
      batch[TOO_LARGE] = { device: 'gateway-7', celsius: 21.5, attachment: 'x'.repeat(2 * 1024 * 1024) };

      const answer = await ingest(producer, topic, batch);
      const failures = answer.filter((outcome) => outcome.status === 'failed');
      assert.deepEqual(
        failures.map((outcome) => outcome.index),
        [BAD_VALUE, TOO_LARGE],
      );
      assert.deepEqual(failures[0], {
        index: BAD_VALUE,
        status: 'failed',
        error: 'SerializationError: celsius must be a number, not "n/a"',
      });
      assert.match(
        /** @type {{ error: string }} */ (failures[1]).error,
        /^RecordTooLargeError: The message is \d+ bytes when serialized which is larger than 1048576, which is the value of the max\.request\.size configuration\.$/,
      );
      const landed = answer.filter((outcome) => outcome.status === 'ok');
      assert.equal(landed.length, BATCH - 2);
      assert.deepEqual(
        landed.map((outcome) => /** @type {{ offset: bigint }} */ (outcome).offset),
        Array.from({ length: BATCH - 2 }, (_, i) => BigInt(i)),
        'the landed events in the request order',
      );

      // The caller fixes the two events and sends them again.
      /** @type {Reading[]} */
      const resent = [
        { device: 'gateway-7', celsius: 20.1 },
        { device: 'gateway-7', celsius: 21.5 },
      ];
      const second = await ingest(producer, topic, resent);
      assert.deepEqual(
        second.map((outcome) => outcome.status),
        ['ok', 'ok'],
      );
    } finally {
      await producer.close();
    }
    assert.equal((await readPartition(topic)).length, BATCH, 'every event once');
  },
  TIMEOUT,
);
