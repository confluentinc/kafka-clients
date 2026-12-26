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

// Use case: an application reads a topic, transforms each record and writes
// the result to another topic exactly once: each batch's output and its
// consumed offsets go in one transaction (groupMetadata(),
// sendOffsetsToTransaction), and readers of the output use
// isolation.level=read_committed. A failed batch is aborted and read again.

const assert = require('node:assert/strict');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('exactly once');

/** A transactional producer of strings with a transactional.id of its own. */
function transactionalProducer() {
  return new KafkaProducer({
    configs: { ...clientConfigs(), 'transactional.id': freshName('txn') },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
}

/**
 * Every value of `topic` a reader at `isolation` reads, once it has read
 * `expected` of them and nothing more comes for two seconds.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @param {number} expected
 */
async function readAll(topic, isolation, expected) {
  const reader = stringConsumer(appConfigs(freshName('reader'), { 'isolation.level': isolation }));
  try {
    await reader.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      reader,
      () => read.length >= expected,
      (record) => void read.push(String(record.value)),
      `${expected} records at ${isolation}`,
    );
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) for (const record of await reader.poll(200)) read.push(String(record.value));
    return read;
  } finally {
    await reader.close();
  }
}

it(
  'transform with a transaction per batch, one batch aborted and read again: read_committed readers see every result once, in order, and the group commits through the transactions',
  async () => {
    const input = await newTopic('in');
    const output = await newTopic('out');
    await produce(input, values('order', 10));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed', 'max.poll.records': 4 }));
    const producer = transactionalProducer();
    let aborted = 0;
    try {
      await producer.initTransactions();
      await consumer.subscribe([input]);
      let transformed = 0;
      const deadline = Date.now() + DEADLINE_MS;
      while (transformed < 10) {
        assert.ok(Date.now() < deadline, `transformed ${transformed} of 10 within ${DEADLINE_MS / 1000} s`);
        const batch = await nextBatch(consumer);
        await producer.beginTransaction();
        for (const record of batch)
          await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: String(record.value).toUpperCase() }));
        if (aborted === 0) {
          // The first batch fails after its results reached the broker: the
          // transaction is aborted, and the batch read again. (abort drops
          // what is not sent yet, so without the flush nothing would reach
          // the log.)
          await producer.flush();
          await producer.abortTransaction();
          aborted = batch.count();
          for (const partition of batch.partitions()) {
            const first = batch.records(partition)[0];
            assert.ok(first);
            await consumer.seek({ partition, offset: first.offset });
          }
          continue;
        }
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
        transformed += batch.count();
      }
    } finally {
      await producer.close();
    }

    assert.ok(aborted > 0);
    const expected = values('order', 10).map((r) => String(r.value).toUpperCase());
    assert.deepEqual(await readAll(output, 'read_committed', 10), expected);
    const uncommitted = await readAll(output, 'read_uncommitted', 10 + aborted);
    assert.equal(uncommitted.length, 10 + aborted, 'a read_uncommitted reader sees the aborted results too');
    assert.equal(await committedOffset(group, tp(input)), 10n);
  },
  TIMEOUT,
);

it(
  'read_committed skips the records of aborted transactions in its input, which read_uncommitted returns',
  async () => {
    const input = await newTopic('in');
    const producer = transactionalProducer();
    try {
      await producer.initTransactions();
      for (const [name, commit] of /** @type {const} */ ([
        ['kept-a', true],
        ['dropped', false],
        ['kept-b', true],
      ])) {
        await producer.beginTransaction();
        for (const { value } of values(name, 3))
          await producer.send(new ProducerRecord({ topic: input, partition: 0, key: null, value: String(value) }));
        if (commit) await producer.commitTransaction();
        else {
          await producer.flush();
          await producer.abortTransaction();
        }
      }
    } finally {
      await producer.close();
    }
    assert.deepEqual(
      await readAll(input, 'read_committed', 6),
      [...values('kept-a', 3), ...values('kept-b', 3)].map((r) => r.value),
    );
    assert.deepEqual(
      await readAll(input, 'read_uncommitted', 9),
      [...values('kept-a', 3), ...values('dropped', 3), ...values('kept-b', 3)].map((r) => r.value),
    );
  },
  TIMEOUT,
);
