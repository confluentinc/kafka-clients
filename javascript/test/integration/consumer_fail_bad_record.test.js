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

// Failure: a record the application's deserializer cannot decode. poll()
// returns the records before it, then rejects with RecordDeserializationError
// naming the record, and keeps rejecting until the application seeks past
// it; the application sends the raw bytes to a dead-letter topic and goes on.

const assert = require('node:assert/strict');

const { RecordDeserializationError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  track,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('bad record');

/** @template T @typedef {import('@confluentinc/kafka-javascript/common/serialization').Deserializer<T>} Deserializer */

it(
  'a value that does not parse: the records before it, then RecordDeserializationError for it on every poll until the application dead-letters it and seeks past; the rest follows',
  async () => {
    const topic = await newTopic('events');
    const dlq = await newTopic('events-dlq');
    await produce(
      topic,
      ['{"id":0}', '{"id":1}', 'not json', '{"id":3}', '{"id":4}'].map((value) => ({ value })),
    );
    /** @type {Deserializer<{ id: number }>} */
    const json = { deserialize: ({ data }) => JSON.parse(data.toString('utf8')) };
    const group = freshName('group');
    const consumer = track(
      new KafkaConsumer({ configs: appConfigs(group), keyDeserializer: new StringDeserializer(), valueDeserializer: json }),
    );
    await consumer.subscribe([topic]);

    /** @type {(number | undefined)[]} */
    const handled = [];
    /** @type {RecordDeserializationError[]} */
    const failures = [];
    /** @type {number[]} */
    const failingPollMs = [];
    const deadline = Date.now() + DEADLINE_MS;
    while (handled.length < 4) {
      assert.ok(Date.now() < deadline, `handled ${handled} within ${DEADLINE_MS / 1000} s`);
      const polled = Date.now();
      try {
        for (const record of await consumer.poll(200)) handled.push(record.value?.id);
      } catch (e) {
        if (!(e instanceof RecordDeserializationError)) throw e;
        failingPollMs.push(Date.now() - polled);
        failures.push(e);
        // The first time, the application polls again as it was: the record
        // fails again. The second time it dead-letters the record and moves on.
        if (failures.length === 1) continue;
        await produce(dlq, [{ key: e.keyBuffer(), value: e.valueBuffer(), headers: [['error', Buffer.from(e.message)]] }]);
        await consumer.seek({ partition: e.topicPartition(), offset: e.offset() + 1n });
      }
    }
    await consumer.commitSync();

    assert.deepEqual(handled, [0, 1, 3, 4]);
    assert.equal(failures.length, 2);
    for (const failure of failures) {
      assert.equal(
        failure.message,
        `Error deserializing VALUE for partition ${topic}-0 at offset 2. If needed, please seek past the record to continue consumption.`,
      );
      assert.equal(failure.origin(), RecordDeserializationError.DeserializationExceptionOrigin.VALUE);
      assert.ok(failure.topicPartition().equals(tp(topic)));
      assert.equal(failure.offset(), 2n);
      assert.equal(failure.valueBuffer()?.toString(), 'not json');
      assert.ok(failure.cause instanceof SyntaxError, String(failure.cause));
    }
    assert.ok(
      failingPollMs.every((ms) => ms < 2000),
      `failing polls took ${failingPollMs} ms`,
    );
    assert.equal(await committedOffset(group, tp(topic)), 5n);

    const reader = stringConsumer(appConfigs(freshName('dlq-reader')));
    await reader.subscribe([dlq]);
    /** @type {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>[]} */
    const dead = [];
    await pollUntil(
      reader,
      () => dead.length === 1,
      (record) => void dead.push(record),
      'the dead letter',
    );
    assert.equal(dead[0]?.value, 'not json');
    assert.equal(dead[0]?.headers.lastHeader('error')?.value()?.toString(), failures[1]?.message);
  },
  TIMEOUT,
);
