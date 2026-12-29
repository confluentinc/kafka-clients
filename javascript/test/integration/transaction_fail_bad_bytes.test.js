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

// Failure: an exactly-once application reads JSON with a deserializer of its
// own, and one record holds bytes of another format, from a producer set up
// wrong. poll() returns the records before it, then rejects with
// RecordDeserializationError for it. The application's loop, which polls
// again after an error, as an exactly-once loop that aborts and goes on
// does, gets the same error on every poll, at once, so that it spins: it
// handles nothing more, and its group's offset stays at the bad record while
// the lag grows. The fix: on that error, a transaction that sends the
// record's raw bytes to a dead-letter topic, with the error in a header, and
// the offset after the record; then a seek past it (consumer_fail_bad_record
// does the same without a transaction). As the dead letter and the offset
// are committed together, a stop between them neither loses the record nor
// sends it to the dead letters twice: here the application stops after
// sending it, and its restart sends it again, the first one aborted.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { RecordDeserializationError } = require('@confluentinc/kafka-javascript/common/errors');
const { ByteArraySerializer, StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  readPartition,
  readTopic,
  tp,
  track,
  useCaseTests,
} = require('./_use_cases');

/** @template T @typedef {import('@confluentinc/kafka-javascript/common/serialization').Deserializer<T>} Deserializer */

const it = useCaseTests('bad bytes in the input');

const EVENTS = 10;
const BAD = 4;
/** Bytes of another format: a Schema Registry frame, magic byte 0 and schema id 7, before an Avro string. */
const BAD_BYTES = Buffer.from([0, 0, 0, 0, 7, 4, 104, 105]);

/** @type {Deserializer<{ id: number }>} */
const json = { deserialize: ({ data }) => JSON.parse(data.toString('utf8')) };

/** The application: a transaction a batch, its results written as bytes. */
class App {
  /**
   * @param {{ group: string, transactionalId: string, events: string, results: string, deadLetters: string }} names
   * @param {{ deadLetter: boolean }} options with `deadLetter`, a record that
   *   does not parse goes to the dead letters; else, the loop polls again
   */
  constructor(names, { deadLetter }) {
    this.names = names;
    this.deadLetter = deadLetter;
    this.consumer = track(
      new KafkaConsumer({
        configs: appConfigs(names.group, { 'max.poll.records': 5 }),
        keyDeserializer: new StringDeserializer(),
        valueDeserializer: json,
      }),
    );
    /** @type {KafkaProducer<Uint8Array, Uint8Array>} */
    this.producer = new KafkaProducer({
      configs: { ...clientConfigs(), 'transactional.id': names.transactionalId },
      keySerializer: new ByteArraySerializer(),
      valueSerializer: new ByteArraySerializer(),
    });
    /** @type {number[]} */
    this.handled = [];
    /** @type {bigint[]} */
    this.failedAt = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.events]);
  }

  /**
   * A poll and its transaction; with `stop`, the application stops after
   * sending a dead letter, before its commit.
   *
   * @param {{ stop?: boolean }} [options]
   * @returns {Promise<boolean>} false when it stopped
   */
  async step({ stop = false } = {}) {
    let batch;
    try {
      batch = await this.consumer.poll(200);
    } catch (e) {
      if (!(e instanceof RecordDeserializationError)) throw e;
      this.failedAt.push(e.offset());
      if (!this.deadLetter) return true;
      await this.producer.beginTransaction();
      await this.producer.send(
        new ProducerRecord({
          topic: this.names.deadLetters,
          partition: null,
          key: e.keyBuffer(),
          value: e.valueBuffer(),
          headers: [['error', Buffer.from(e.message)]],
        }),
      );
      if (stop) return false;
      await this.producer.sendOffsetsToTransaction({
        offsets: new TopicPartitionMap([[e.topicPartition(), new OffsetAndMetadata(e.offset() + 1n)]]),
        groupMetadata: this.consumer.groupMetadata(),
      });
      await this.producer.commitTransaction();
      await this.consumer.seek({ partition: e.topicPartition(), offset: e.offset() + 1n });
      return true;
    }
    if (batch.isEmpty()) return true;
    await this.producer.beginTransaction();
    for (const record of batch) {
      const id = record.value?.id ?? -1;
      await this.producer.send(new ProducerRecord({ topic: this.names.results, key: null, value: Buffer.from(JSON.stringify({ id })) }));
      this.handled.push(id);
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    return true;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

async function setUp() {
  const events = await newTopic('events');
  await produce(
    events,
    Array.from({ length: EVENTS }, (_, id) => ({ value: id === BAD ? BAD_BYTES : JSON.stringify({ id }) })),
  );
  return {
    group: freshName('group'),
    transactionalId: freshName('txn'),
    events,
    results: await newTopic('events-done'),
    deadLetters: await newTopic('events-dead-letters'),
  };
}

it(
  'a record that does not parse, and a loop that polls again after an error: RecordDeserializationError at the same record on every poll, nothing more handled, and the group offset stuck there',
  async () => {
    const names = await setUp();
    const app = new App(names, { deadLetter: false });
    try {
      await app.start();
      const deadline = Date.now() + DEADLINE_MS;
      while (app.failedAt.length === 0) await app.step();
      const stuck = Date.now();
      while (app.failedAt.length < 10) {
        assert.ok(Date.now() < deadline, `10 failed polls within ${DEADLINE_MS / 1000} s`);
        await app.step();
      }
      console.log(`the next 9 polls failed in ${Date.now() - stuck} ms in all`);
    } finally {
      await app.close();
    }
    const committed = await committedOffset(names.group, tp(names.events));
    console.log(
      `handled ${app.handled.join(', ')}; then ${app.failedAt.length} polls failed, at offsets ${[...new Set(app.failedAt)].join(', ')}; committed offset ${committed} of ${EVENTS}`,
    );
    assert.deepEqual(app.handled, [0, 1, 2, 3], 'the records before the bad one');
    assert.deepEqual([...new Set(app.failedAt)], [BigInt(BAD)], 'every poll fails at the bad record');
    assert.equal(committed, BigInt(BAD), "the group's offset stays at the bad record");
  },
  TIMEOUT,
);

it('the fix: the raw bytes to the dead letters and the offset after the record, in one transaction: with a stop in between, the record is dead-lettered once, and the rest is handled', async () => {
  const names = await setUp();
  const first = new App(names, { deadLetter: true });
  try {
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (await first.step({ stop: true })) assert.ok(Date.now() < deadline, `the bad record within ${DEADLINE_MS / 1000} s`);
  } finally {
    await first.close();
  }
  const second = new App(names, { deadLetter: true });
  try {
    await second.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (first.handled.length + second.handled.length < EVENTS - 1) {
      assert.ok(Date.now() < deadline, `every event within ${DEADLINE_MS / 1000} s`);
      await second.step();
    }
  } finally {
    await second.close();
  }

  assert.deepEqual(first.handled, [0, 1, 2, 3]);
  assert.deepEqual(second.failedAt, [BigInt(BAD)], 'the restart reads the bad record again, once');
  assert.deepEqual(
    (await readTopic(names.results, 'read_committed', EVENTS - 1)).map((record) => JSON.parse(String(record.value)).id),
    Array.from({ length: EVENTS }, (_, id) => id).filter((id) => id !== BAD),
    'every other event once',
  );
  const dead = await readTopic(names.deadLetters, 'read_committed', 1);
  assert.equal(dead.length, 1, 'one dead letter');
  assert.equal(dead[0]?.value, BAD_BYTES.toString('utf8'), 'the raw bytes');
  assert.equal(
    dead[0]?.headers.lastHeader('error')?.value()?.toString(),
    `Error deserializing VALUE for partition ${names.events}-0 at offset ${BAD}. If needed, please seek past the record to continue consumption.`,
  );
  assert.equal((await readPartition(names.deadLetters)).length, 2, "the stopped run's dead letter is stored too, aborted");
  assert.equal(await committedOffset(names.group, tp(names.events)), BigInt(EVENTS));
});
