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

// Failure: an import job writes each batch of rows in a transaction, and
// forgets to await its sends before commitTransaction(). Its value
// serializer awaits a schema lookup, as a Schema Registry serializer does,
// so the rows reach the producer only after the commit: the commit resolves
// with nothing in it, and every send() rejects with IllegalStateError,
// Java's text, "Cannot add partition <topic>-0 to transaction while in
// state  READY". The job takes the batch for failed, but the producer has
// appended the rows all the same (README and MIGRATION.md, "A send outside
// a transaction"), and the next transaction commits them: the job, which
// sends the batch again in it, writes every row twice. Awaiting each send
// before the next, and so before the commit, puts each batch in its own
// transaction, once, in order. (Promise.all over sends started together puts
// each batch in its transaction too, but the rows reach the producer in the
// order their lookups end. Without its await, beginTransaction() did no
// harm in 10 tries here: it needs no broker round trip; README says a send
// can still overtake it.)

const assert = require('node:assert/strict');

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  readPartition,
  sleep,
  tp,
  track,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common/serialization').Serializer<string>} StringValueSerializer */

const it = useCaseTests('missing await in a transaction');

const ROWS = 10;

/**
 * The job's value serializer: it looks the schema up first, as a Schema
 * Registry serializer does, which takes 100 ms.
 *
 * @implements {StringValueSerializer}
 */
class LookupSerializer {
  /** @param {Parameters<StringValueSerializer['serialize']>[0]} options */
  async serialize({ data }) {
    await sleep(100);
    return data === null ? null : Buffer.from(data);
  }
}

/**
 * The job's producer.
 *
 * @returns {KafkaProducer<string, string>}
 */
function jobProducer() {
  return new KafkaProducer({
    configs: { ...clientConfigs(), 'transactional.id': freshName('import-job'), 'max.block.ms': 5000 },
    keySerializer: new StringSerializer(),
    valueSerializer: new LookupSerializer(),
  });
}

/**
 * What a read_committed reader of `topic` sees once it has `expected` rows:
 * commitTransaction() resolves before the brokers have written the commit's
 * markers, so the rows become visible a moment later.
 *
 * @param {string} topic
 * @param {number} expected
 */
async function committedRows(topic, expected) {
  const reader = track(
    new KafkaConsumer({
      configs: appConfigs(freshName('import-reader'), { 'isolation.level': 'read_committed' }),
      keyDeserializer: new StringDeserializer(),
      valueDeserializer: new StringDeserializer(),
    }),
  );
  await reader.assign([tp(topic)]);
  /** @type {string[]} */
  const seen = [];
  await pollUntil(
    reader,
    () => seen.length >= expected,
    (record) => void seen.push(String(record.value)),
    `${expected} committed rows`,
  );
  await reader.close();
  return seen;
}

/**
 * Batch `batch`'s rows.
 *
 * @param {string} topic
 * @param {string} batch
 */
function rows(topic, batch) {
  return Array.from({ length: ROWS }, (_, i) => new ProducerRecord({ topic, key: `row-${i}`, value: `${batch}-row-${i}` }));
}

it(
  'sends not awaited before commitTransaction(): the commit resolves empty, every send rejects with IllegalStateError, and the rows go out with the next transaction, so the job that sends them again writes each twice',
  async () => {
    const topic = await newTopic('import');
    const producer = jobProducer();
    try {
      await producer.initTransactions();
      await producer.partitionsFor(topic);

      await producer.beginTransaction();
      const sends = rows(topic, 'batch-1').map((record) => producer.send(record)); // no await
      await producer.commitTransaction();
      const outcomes = await Promise.allSettled(sends);
      for (const outcome of outcomes) {
        assert.equal(outcome.status, 'rejected');
        const reason = /** @type {PromiseRejectedResult} */ (outcome).reason;
        assert.ok(reason instanceof IllegalStateError, String(reason));
        assert.equal(reason.message, `Cannot add partition ${topic}-0 to transaction while in state  READY`);
      }
      assert.deepEqual(await readPartition(topic), [], 'nothing written yet');

      // The job takes batch 1 for failed, and sends it again with batch 2.
      await producer.beginTransaction();
      for (const record of [...rows(topic, 'batch-1'), ...rows(topic, 'batch-2')]) await producer.send(record);
      await producer.commitTransaction();
    } finally {
      await producer.close();
    }
    const seen = await committedRows(topic, 3 * ROWS);
    const batch1 = rows(topic, 'batch-1').map((record) => String(record.value));
    assert.deepEqual(seen, [...batch1, ...batch1, ...rows(topic, 'batch-2').map((record) => String(record.value))], 'batch 1 twice');
  },
  TIMEOUT,
);

it(
  'each send awaited before the next, and so before commitTransaction(): each batch is in its own transaction, once, in order',
  async () => {
    const topic = await newTopic('import');
    const producer = jobProducer();
    try {
      await producer.initTransactions();
      for (const batch of ['batch-1', 'batch-2']) {
        await producer.beginTransaction();
        for (const record of rows(topic, batch)) await producer.send(record);
        await producer.commitTransaction();
        assert.equal(
          (await committedRows(topic, batch === 'batch-1' ? ROWS : 2 * ROWS)).length,
          batch === 'batch-1' ? ROWS : 2 * ROWS,
          `${batch} committed with its own commit`,
        );
      }
    } finally {
      await producer.close();
    }
    assert.deepEqual(await committedRows(topic, 2 * ROWS), [
      ...rows(topic, 'batch-1').map((record) => String(record.value)),
      ...rows(topic, 'batch-2').map((record) => String(record.value)),
    ]);
  },
  TIMEOUT,
);
