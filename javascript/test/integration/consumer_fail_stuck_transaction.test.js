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

// Failure: a producer crashes in the middle of a transaction, its records
// written but neither committed nor aborted. read_committed consumers stop
// at the transaction's first record, the last stable offset, even for the
// committed records other producers write after it, and they look caught
// up while they wait: endOffsets() and currentLag() count to the last
// stable offset, as Java's do. The listed offsets tell: the latest offset
// at read_committed stays behind the latest at read_uncommitted. Readers
// go on once the transaction coordinator aborts the transaction, after the
// producer's transaction.timeout.ms, or at once when an operator aborts it
// (describeProducers() finds it, abortTransaction() ends it). They never
// see the aborted records.

const assert = require('node:assert/strict');

const { AbortTransactionSpec, Admin, ListOffsetsOptions, OffsetSpec } = require('@confluentinc/kafka-javascript/admin');
const { IsolationLevel, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').TopicPartition} TopicPartition */

const it = useCaseTests('stuck transaction');

/**
 * Starts a transaction, writes `count` records to `topic` in it, and
 * crashes: the producer closes at once, without ending the transaction.
 *
 * @param {string} topic
 * @param {number} count
 * @param {number} [transactionTimeoutMs] the producer's transaction.timeout.ms
 * @returns {Promise<number>} when the transaction started
 */
async function crashInTransaction(topic, count, transactionTimeoutMs) {
  const producer = new KafkaProducer({
    configs: {
      ...clientConfigs(),
      'transactional.id': freshName('txn'),
      ...(transactionTimeoutMs === undefined ? {} : { 'transaction.timeout.ms': transactionTimeoutMs }),
    },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  await producer.initTransactions();
  await producer.beginTransaction();
  const startedAt = Date.now();
  for (let i = 0; i < count; i++) await producer.send(new ProducerRecord({ topic, partition: 0, key: null, value: `stuck-${i}` }));
  await producer.flush();
  await producer.close({ timeout: 0 });
  return startedAt;
}

/**
 * The partition's latest offset at `isolation`, as an operator lists it.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {TopicPartition} partition
 * @param {IsolationLevel} isolation
 */
async function latestOffset(admin, partition, isolation) {
  const listed = await admin
    .listOffsets({
      topicPartitionOffsets: new TopicPartitionMap([[partition, OffsetSpec.latest()]]),
      options: new ListOffsetsOptions(isolation),
    })
    .all()
    .get();
  return listed.get(partition)?.offset();
}

/**
 * The producers of `partition` with a transaction open, as an operator finds them.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {TopicPartition} partition
 */
async function openTransactions(admin, partition) {
  const state = await admin.describeProducers([partition]).partitionResult(partition).get();
  return (state.activeProducers() ?? []).filter((producer) => producer !== null && producer.currentTransactionStartOffset() !== null);
}

/**
 * A read_committed consumer of `topic` in a group of its own, subscribed,
 * and polled for `quietMs`, in which it must get nothing.
 *
 * @param {string} topic
 * @param {number} quietMs
 */
async function blockedReader(topic, quietMs) {
  const group = freshName('group');
  const reader = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed' }));
  await reader.subscribe([topic]);
  const until = Date.now() + quietMs;
  while (Date.now() < until) for (const record of await reader.poll(200)) assert.fail(`read past the open transaction: ${record.value}`);
  return { group, reader };
}

it(
  'a producer crashes mid-transaction: read_committed readers stop at its first record, even for committed records after it, while endOffsets() and currentLag() say they are caught up; once the transaction times out they read the committed records, never the stuck ones',
  async () => {
    const TRANSACTION_TIMEOUT_MS = 5000;
    const topic = await newTopic('orders');
    const partition = tp(topic);
    const startedAt = await crashInTransaction(topic, 3, TRANSACTION_TIMEOUT_MS);
    const later = values('later', 5);
    await produce(topic, later);

    const admin = Admin.create(clientConfigs());
    try {
      const { group, reader } = await blockedReader(topic, 2000);
      const blocked = {
        position: await reader.position(partition),
        endOffset: (await reader.endOffsets([partition])).get(partition),
        lag: await reader.currentLag(partition),
        committedLatest: await latestOffset(admin, partition, IsolationLevel.READ_COMMITTED),
        uncommittedLatest: await latestOffset(admin, partition, IsolationLevel.READ_UNCOMMITTED),
        open: (await openTransactions(admin, partition)).map((producer) => producer.currentTransactionStartOffset()),
      };

      /** @type {string[]} */
      const read = [];
      await pollUntil(
        reader,
        () => read.length === later.length,
        (record) => void read.push(String(record.value)),
        'the records after the transaction',
      );
      const waitedMs = Date.now() - startedAt;
      const quiet = Date.now() + 1000;
      while (Date.now() < quiet) for (const record of await reader.poll(200)) read.push(String(record.value));
      await reader.commitSync();
      const after = {
        position: await reader.position(partition),
        endOffset: (await reader.endOffsets([partition])).get(partition),
        open: await openTransactions(admin, partition),
      };
      await reader.close();

      const uncommitted = stringConsumer(appConfigs(freshName('group'), { 'isolation.level': 'read_uncommitted' }));
      await uncommitted.subscribe([topic]);
      /** @type {string[]} */
      const all = [];
      await pollUntil(
        uncommitted,
        () => all.length === 8,
        (record) => void all.push(String(record.value)),
        'read_uncommitted',
      );
      await uncommitted.close();

      assert.deepEqual(
        blocked,
        { position: 0n, endOffset: 0n, lag: 0n, committedLatest: 0n, uncommittedLatest: 8n, open: [0n] },
        'stopped at the open transaction, which looks caught up',
      );
      assert.ok(waitedMs >= TRANSACTION_TIMEOUT_MS - 500, `blocked ${waitedMs} ms: for the transaction timeout`);
      assert.ok(waitedMs < TRANSACTION_TIMEOUT_MS + 20_000, `blocked ${waitedMs} ms: the timeout, and the coordinator's check every 10 s`);
      assert.deepEqual(
        read,
        later.map((record) => record.value),
        'the committed records; the stuck ones aborted',
      );
      // Three stuck records, five later ones, and the abort marker.
      assert.deepEqual(after, { position: 9n, endOffset: 9n, open: [] });
      assert.equal(await committedOffset(group, partition), 9n);
      assert.deepEqual(
        all,
        [...['stuck-0', 'stuck-1', 'stuck-2'], ...later.map((record) => record.value)],
        'read_uncommitted reads them all',
      );
    } finally {
      await admin.close();
    }
  },
  TIMEOUT,
);

it(
  'with the default minute-long transaction.timeout.ms, an operator finds the open transaction with describeProducers() and ends it with abortTransaction(): readers go on at once',
  async () => {
    const topic = await newTopic('orders');
    const partition = tp(topic);
    await crashInTransaction(topic, 3);
    const later = values('later', 5);
    await produce(topic, later);

    const admin = Admin.create(clientConfigs());
    try {
      const { reader } = await blockedReader(topic, 2000);
      const [stuck, ...others] = await openTransactions(admin, partition);
      assert.ok(stuck, 'an open transaction found');
      assert.deepEqual(others, []);
      assert.equal(stuck.currentTransactionStartOffset(), 0n);
      const spec = new AbortTransactionSpec({
        topicPartition: partition,
        producerId: stuck.producerId(),
        producerEpoch: stuck.producerEpoch(),
        coordinatorEpoch: stuck.coordinatorEpoch() ?? 0,
      });
      const abortedAt = Date.now();
      assert.equal(await admin.abortTransaction(spec).all().get(), null);

      /** @type {string[]} */
      const read = [];
      await pollUntil(
        reader,
        () => read.length === later.length,
        (record) => void read.push(String(record.value)),
        'the records after the transaction',
      );
      const waitedMs = Date.now() - abortedAt;
      await reader.close();

      assert.ok(waitedMs < 5000, `read ${waitedMs} ms after the abort`);
      assert.deepEqual(
        read,
        later.map((record) => record.value),
      );
      assert.deepEqual(await openTransactions(admin, partition), []);
      assert.equal(await latestOffset(admin, partition, IsolationLevel.READ_COMMITTED), 9n);
    } finally {
      await admin.close();
    }
  },
  TIMEOUT,
);
