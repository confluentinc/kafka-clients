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

// Failure: an IoT gateway forwards sensor readings with each device's own
// timestamp, and a device's clock is wrong: reset to 2001, or a year ahead.
// The topic takes timestamps from a day back to an hour ahead
// (message.timestamp.before.max.ms and message.timestamp.after.max.ms), so
// the broker refuses the batch that holds the reading. Not only that reading
// fails: the good readings that went in the same batch fail too, with Java's
// KafkaError "Failed to append record because it was part of a batch which
// had one more more invalid records" (Java's words, its typo included). The
// bad reading fails with InvalidTimestampError and the broker's message, or,
// when the batch held more than one bad reading, each with
// InvalidRecordError, as Java's Sender reports a batch's record errors. The
// gateway resends the readings that failed only for their batch, and stamps
// the bad one with its own clock, keeping the device's in a header. An
// outcome probe ran both cases on Java's producer, 4.4, with the same
// results.

const assert = require('node:assert/strict');

const { InvalidRecordError, KafkaError } = require('@confluentinc/kafka-javascript/common');
const { InvalidTimestampError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('wrong clock');

const DAY_MS = 24 * 3600 * 1000;
const HOUR_MS = 3600 * 1000;
const TOPIC_CONFIGS = { 'message.timestamp.before.max.ms': String(DAY_MS), 'message.timestamp.after.max.ms': String(HOUR_MS) };
const IN_2001 = 1_000_000_000_000;
const DEVICES = 10;
const IN_ITS_BATCH = 'Failed to append record because it was part of a batch which had one more more invalid records';

/**
 * The gateway: a producer whose readings of one moment go in one batch, and
 * a function that forwards one reading of each device, stamped `now` or the
 * device's wrong time, and returns each reading's failure, or null.
 */
async function gateway() {
  const topic = await newTopic('readings', 1, { configs: TOPIC_CONFIGS });
  const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 100 });
  await producer.partitionsFor(topic);
  /**
   * @param {number} now
   * @param {Map<number, number>} wrongClocks
   */
  const forward = async (now, wrongClocks) => {
    /** @type {(Error | null)[]} */
    const failures = [];
    await Promise.all(
      Array.from({ length: DEVICES }, (_, i) =>
        producer.send({
          record: new ProducerRecord({ topic, partition: null, timestamp: wrongClocks.get(i) ?? now, key: `device-${i}`, value: '21.5' }),
          callback: ({ exception }) => void (failures[i] = exception),
        }),
      ),
    );
    await producer.flush();
    return failures;
  };
  return { topic, producer, forward };
}

/**
 * Asserts that `error` carries the broker's message for `timestamp`, out of
 * the topic's range around the broker's clock.
 *
 * @param {Error} error
 * @param {number} timestamp
 */
function assertOutOfRange(error, timestamp) {
  const match = /^Timestamp (\d+) of message with offset \d+ is out of range\. The timestamp should be within \[(\d+), (\d+)\]$/.exec(
    error.message,
  );
  assert.ok(match, error.message);
  const [, refused, from, to] = match.map(Number);
  assert.equal(refused, timestamp);
  assert.equal(to - from, DAY_MS + HOUR_MS, 'a day back to an hour ahead');
  assert.ok(Math.abs(from + DAY_MS - Date.now()) < 60_000, "around the broker's clock");
}

it(
  "one device with a wrong clock: its reading fails with InvalidTimestampError, and the good readings of its batch fail with KafkaError for being in it, as Java's do; the gateway resends those and stamps the bad one with its own clock, and every reading lands",
  async () => {
    const { topic, producer, forward } = await gateway();
    const now = Date.now();
    const failures = await forward(now, new Map([[7, IN_2001]]));

    failures.forEach((failure, i) => {
      if (i === 7) {
        assert.ok(failure instanceof InvalidTimestampError, String(failure));
        assertOutOfRange(failure, IN_2001);
      } else {
        assert.ok(failure instanceof KafkaError, `device-${i}: ${String(failure)}`);
        assert.equal(failure.constructor, KafkaError, `device-${i}: a KafkaError itself`);
        assert.equal(failure.message, IN_ITS_BATCH);
      }
    });
    assert.deepEqual(await readPartition(topic), [], 'the broker stored nothing of the batch');

    const futures = [];
    for (let i = 0; i < DEVICES; i++) {
      const failure = failures[i];
      const record =
        failure instanceof InvalidTimestampError
          ? new ProducerRecord({
              topic,
              partition: null,
              timestamp: Date.now(),
              key: `device-${i}`,
              value: '21.5',
              headers: [['device-time', Buffer.from(String(IN_2001))]],
            })
          : new ProducerRecord({ topic, partition: null, timestamp: now, key: `device-${i}`, value: '21.5' });
      futures.push(await producer.send(record));
    }
    for (const future of futures) await future.get();
    const stored = await readPartition(topic);
    assert.deepEqual(
      stored.map(({ key }) => key),
      Array.from({ length: DEVICES }, (_, i) => `device-${i}`),
    );
    assert.deepEqual(stored[7].headers, [['device-time', String(IN_2001)]], "the device's own time kept in a header");
  },
  TIMEOUT,
);

it(
  "two devices with wrong clocks in one batch, one in 2001 and one a year ahead: each of their readings fails with InvalidRecordError, the others with KafkaError, as Java's do",
  async () => {
    const { topic, forward } = await gateway();
    const yearAhead = Date.now() + 365 * DAY_MS;
    const failures = await forward(
      Date.now(),
      new Map([
        [3, IN_2001],
        [8, yearAhead],
      ]),
    );

    failures.forEach((failure, i) => {
      if (i === 3 || i === 8) {
        assert.ok(failure instanceof InvalidRecordError, `device-${i}: ${String(failure)}`);
        assertOutOfRange(failure, i === 3 ? IN_2001 : yearAhead);
      } else {
        assert.ok(failure instanceof KafkaError, `device-${i}: ${String(failure)}`);
        assert.equal(failure.constructor, KafkaError, `device-${i}: a KafkaError itself`);
        assert.equal(failure.message, IN_ITS_BATCH);
      }
    });
    assert.deepEqual(await readPartition(topic), []);
  },
  TIMEOUT,
);
