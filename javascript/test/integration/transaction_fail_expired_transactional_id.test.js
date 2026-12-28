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

// Failure: a quiet exactly-once service keeps its transactional producer
// open while no input comes for longer than the brokers'
// transactional.id.expiration.ms, 7 days by default, as over a holiday. The
// transaction coordinator forgets the transactional.id, and the producer's
// next transaction fails: its first send fails with InvalidPidMappingError,
// an ApplicationRecoverableError, which, like ProducerFencedError, is fatal to
// the producer. abortTransaction() and every later call reject with Java's
// "error state" KafkaError caused by it, so an application that aborts and
// tries again on the same producer never gets through. One that closes the
// producer and makes a new one with the same transactional.id, as the error's
// class tells it to, starts over under a new producer id, and the batch is
// done once. Java's client does the same, error for error. The cluster is the
// test's own, with the expiration at 3 s.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const {
  ApplicationRecoverableError,
  InvalidPidMappingError,
  TransactionalIdNotFoundError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readPartition,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('expired transactional.id');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the expired transactional.id use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const SERVER_PROPERTIES = {
  'transactional.id.expiration.ms': '3000',
  'transaction.remove.expired.transaction.cleanup.interval.ms': '1000',
};

const PID_MAPPING = 'The producer attempted to use a producer id which is not currently assigned to its transactional id.';

/**
 * Whether `e` is Java's "error state" KafkaError, caused by the
 * InvalidPidMappingError.
 *
 * @param {unknown} e
 */
function errorState(e) {
  return (
    e instanceof KafkaError &&
    e.constructor === KafkaError &&
    e.message === 'Cannot execute transactional method because we are in an error state' &&
    e.cause instanceof InvalidPidMappingError
  );
}

/**
 * Ships `consumer`'s orders, a batch to a transaction of `producer`'s with
 * the batch's offsets, until the order at `lastOffset` is shipped.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} consumer
 * @param {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} producer
 * @param {string} output
 * @param {bigint} lastOffset
 */
async function shipUntil(consumer, producer, output, lastOffset) {
  for (;;) {
    const batch = await nextBatch(consumer);
    await producer.beginTransaction();
    for (const record of batch)
      await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: `shipment for ${record.value}` }));
    await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
    await producer.commitTransaction();
    if ([...batch].some((record) => record.offset === lastOffset)) return;
  }
}

/**
 * The producer id the transaction coordinator holds for `transactionalId`.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {string} transactionalId
 */
async function producerId(admin, transactionalId) {
  return (await admin.describeTransactions([transactionalId]).description(transactionalId).get()).producerId;
}

/**
 * Waits until the transaction coordinator has forgotten `transactionalId`
 * and returns how long that took.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {string} transactionalId
 */
async function forgotten(admin, transactionalId) {
  const started = Date.now();
  for (;;) {
    try {
      await producerId(admin, transactionalId);
    } catch (e) {
      if (e instanceof Error && e.cause instanceof TransactionalIdNotFoundError) return Date.now() - started;
      throw e;
    }
    assert.ok(Date.now() - started < DEADLINE_MS, `${transactionalId} still known after ${DEADLINE_MS / 1000} s`);
    await sleep(500);
  }
}

it(
  'a producer left idle past transactional.id.expiration.ms fails its next transaction with InvalidPidMappingError and is done for, abort and all; a new producer with the same transactional.id ships the batch once',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const input = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      const output = await newTopic('shipments', 1, { bootstrap: cluster.bootstrap });
      const group = freshName('shipping');
      const transactionalId = freshName('shipping');
      const consumer = stringConsumer(cluster.appConfigs(group, { 'isolation.level': 'read_committed' }));
      const newProducer = () => transactionalProducer({ ...cluster.configs, 'transactional.id': transactionalId });
      const admin = Admin.create(cluster.configs);
      try {
        const idle = newProducer();
        await produce(input, values('order', 5), cluster.configs);
        await idle.initTransactions();
        await consumer.subscribe([input]);
        await shipUntil(consumer, idle, output, 4n);
        const before = await producerId(admin, transactionalId);

        // No orders for longer than the expiration.
        const ms = await forgotten(admin, transactionalId);
        console.log(`the coordinator forgot the transactional.id ${ms} ms after the last commit`);
        await produce(input, values('order', 10).slice(5), cluster.configs);
        const batch = await nextBatch(consumer);
        const [first] = batch;
        assert.ok(first);
        await idle.beginTransaction();
        const shipment = await idle.send(
          new ProducerRecord({ topic: output, partition: 0, key: null, value: `shipment for ${first.value}` }),
        );
        await assert.rejects(shipment.get(), (/** @type {unknown} */ e) => {
          assert.ok(e instanceof ExecutionError, `${e}`);
          assert.ok(e.cause instanceof ApplicationRecoverableError, `${e.cause}`);
          assert.equal(e.cause.constructor, InvalidPidMappingError);
          assert.equal(e.cause.message, PID_MAPPING);
          return true;
        });
        // Aborting and trying again on the same producer gets nowhere.
        await assert.rejects(idle.abortTransaction(), errorState);
        await assert.rejects(idle.beginTransaction(), errorState);
        await assert.rejects(idle.initTransactions(), errorState);

        // A new producer with the same transactional.id, and the batch read again.
        await idle.close({ timeout: 0 });
        const fresh = newProducer();
        await fresh.initTransactions();
        const after = await producerId(admin, transactionalId);
        await consumer.seek({ partition: tp(input), offset: first.offset });
        await shipUntil(consumer, fresh, output, 9n);

        assert.notEqual(after, before, 'a new producer id');
        const shipments = values('order', 10).map((order) => `shipment for ${order.value}`);
        const shipped = await readTopic(output, 'read_committed', 10, cluster.appConfigs);
        assert.deepEqual(
          shipped.map((record) => record.value),
          shipments,
        );
        const stored = await readPartition(output, 0, cluster.bootstrap);
        assert.deepEqual(
          stored.map((record) => record.value),
          shipments,
          'the failed send wrote nothing',
        );
        assert.equal(await committedOffset(group, tp(input), cluster.configs), 10n);
      } finally {
        await admin.close();
      }
    }),
  TIMEOUT,
);
