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

// Failure: an exactly-once application reads from one cluster and writes to
// another, as when it copies data between regions or moves to a new
// cluster. A transaction lives on one cluster: sendOffsetsToTransaction()
// commits the consumed offsets through the producer, to the group of that
// name on the producer's cluster, not the one the consumer reads. A
// consumer in a group, whose groupMetadata() carries its member epoch, is
// refused there, where its group does not exist: sendOffsetsToTransaction()
// fails with CommitFailedError at every try, so the application commits
// nothing and makes no progress. The reason changes after the first try:
// the producer looks the input topic up on its own cluster, and that
// creates an empty topic of that name there (a broker creates a topic a
// producer asks about unless auto.create.topics.enable is false). Until
// the producer knows that topic's id it sends an older version of the
// request, and is told "Specified group generation id is not valid."; from
// then on, "The group id does not exist." Java's producer, 4.4, does the
// same, try by try.
// An assign-only consumer's metadata, with no generation, is accepted: the
// offsets go to a new group of the same name on the producer's cluster,
// where the consumer never looks, so a restart reads the input from the
// start and writes every result again. No error or log names the other
// cluster. The application must keep its progress on the producer's
// cluster itself, as records in the transaction, as Kafka Connect does for
// exactly-once source connectors (transaction_use_database_to_kafka), and
// seek to it when it starts: then a crash neither loses nor doubles a
// result.

const assert = require('node:assert/strict');

const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { CommitFailedError } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */
/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */
/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('two clusters');
const it = SKIP_CLUSTER ? test.skip : test;

const TOTAL = 20;
const MISMATCH = 'Transaction offset Commit failed due to consumer group metadata mismatch: ';
const GENERATION_NOT_VALID = 'Specified group generation id is not valid.';
const GROUP_ID_NOT_FOUND = 'The group id does not exist.';

/**
 * A copier's clients: a consumer of the run's cluster, assign-only or in
 * `group`, and a transactional producer of `cluster`.
 *
 * @param {OwnCluster} cluster
 * @param {string} group
 * @param {string} input
 * @param {{ assignOnly: boolean, transactionalId?: string }} options
 */
async function copier(cluster, group, input, { assignOnly, transactionalId = freshName('copier') }) {
  const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 5 }));
  const producer = transactionalProducer({ ...cluster.configs, 'transactional.id': transactionalId });
  await producer.initTransactions();
  if (assignOnly) await consumer.assign([tp(input)]);
  else await consumer.subscribe([input]);
  return { consumer, producer };
}

/**
 * Copies the next batch of `consumer` to `output` in a transaction of
 * `producer`, with the consumed offsets; aborts and goes back to the batch's
 * start when the transaction fails, and returns the failure, or null.
 *
 * @param {{ consumer: Consumer, producer: Producer }} clients
 * @param {string} output
 * @returns {Promise<{ count: number, failure: unknown }>}
 */
async function copyBatch({ consumer, producer }, output) {
  const batch = await nextBatch(consumer);
  await producer.beginTransaction();
  try {
    for (const record of batch) await producer.send(new ProducerRecord({ topic: output, key: record.key, value: record.value }));
    await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
    await producer.commitTransaction();
    return { count: batch.count(), failure: null };
  } catch (e) {
    await producer.abortTransaction();
    const [first] = batch;
    if (first) await consumer.seek({ partition: tp(first.topic, first.partition), offset: first.offset });
    return { count: 0, failure: e };
  }
}

it(
  "a consumer in a group reading one cluster, a transactional producer writing another: sendOffsetsToTransaction() fails with CommitFailedError at every try, as the group does not exist on the producer's cluster, so nothing is ever committed; and the producer's look-up of the input topic creates it there",
  () =>
    withCluster({}, async (cluster) => {
      const input = await newTopic('orders');
      const output = await newTopic('orders-copy', 1, { bootstrap: cluster.bootstrap });
      await produce(input, values('order', TOTAL));
      const group = freshName('group');
      const clients = await copier(cluster, group, input, { assignOnly: false });
      /** @type {string[]} */
      const reasons = [];
      const deadline = Date.now() + DEADLINE_MS;
      // Tries until the reason changes, once the producer knows the id of
      // the input topic its look-up created.
      while (reasons.at(-1) !== GROUP_ID_NOT_FOUND) {
        assert.ok(Date.now() < deadline, `the reason changing within ${DEADLINE_MS / 1000} s: ${reasons.join(' | ')}`);
        const { failure } = await copyBatch(clients, output);
        assert.ok(failure instanceof CommitFailedError, `failed with ${failure}`);
        assert.ok(failure.message.startsWith(MISMATCH), failure.message);
        reasons.push(failure.message.slice(MISMATCH.length));
        await sleep(200);
      }
      await clients.consumer.close();
      await clients.producer.close();

      console.log(`sendOffsetsToTransaction() failed ${reasons.length} times: ${reasons.join(' | ')}`);
      assert.equal(reasons[0], GENERATION_NOT_VALID, 'the first try');
      assert.deepEqual(
        reasons.filter((reason) => reason !== GENERATION_NOT_VALID && reason !== GROUP_ID_NOT_FOUND),
        [],
        'one reason or the other',
      );
      assert.equal(await committedOffset(group, tp(input)), null, 'no offset on the cluster read');
      assert.equal(await committedOffset(group, tp(input), cluster.configs), null, 'nor on the cluster written');
      assert.deepEqual(await readTopic(output, 'read_committed', 0, cluster.appConfigs), [], 'no result committed');
      const admin = Admin.create(cluster.configs);
      try {
        assert.ok((await admin.listTopics().names().get()).has(input), "the input topic created on the producer's cluster");
      } finally {
        await admin.close();
      }
    }),
  TIMEOUT,
);

it(
  "an assign-only consumer reading one cluster, a transactional producer writing another: the offsets go to a group of the same name on the producer's cluster, so a restart reads the input from the start and writes every result twice",
  () =>
    withCluster({}, async (cluster) => {
      const input = await newTopic('orders');
      const output = await newTopic('orders-copy', 1, { bootstrap: cluster.bootstrap });
      await produce(input, values('order', TOTAL));
      const group = freshName('group');
      for (let run = 0; run < 2; run++) {
        const clients = await copier(cluster, group, input, { assignOnly: true });
        try {
          let copied = 0;
          const deadline = Date.now() + DEADLINE_MS;
          while (copied < TOTAL) {
            assert.ok(Date.now() < deadline, `the input copied within ${DEADLINE_MS / 1000} s`);
            const { count, failure } = await copyBatch(clients, output);
            assert.equal(failure, null);
            copied += count;
          }
        } finally {
          await clients.consumer.close();
          await clients.producer.close();
        }
      }

      assert.equal(await committedOffset(group, tp(input)), null, 'no offset on the cluster read');
      assert.equal(await committedOffset(group, tp(input), cluster.configs), BigInt(TOTAL), 'the offsets are on the cluster written');
      const copies = await readTopic(output, 'read_committed', 2 * TOTAL, cluster.appConfigs);
      assert.deepEqual(
        copies.map((record) => record.value),
        [...values('order', TOTAL), ...values('order', TOTAL)].map(({ value }) => value),
        'every result twice',
      );
    }),
  TIMEOUT,
);

it(
  "the copier that keeps its position as records on the producer's cluster, in the transaction, and seeks to it when it starts: after a crash mid-batch each result is there once",
  () =>
    withCluster({}, async (cluster) => {
      const input = await newTopic('orders');
      const output = await newTopic('orders-copy', 1, { bootstrap: cluster.bootstrap });
      const positions = await newTopic('copier-positions', 1, { bootstrap: cluster.bootstrap, configs: { 'cleanup.policy': 'compact' } });
      await produce(input, values('order', TOTAL));
      const transactionalId = freshName('copier');
      const partition = tp(input);

      /** @param {{ crashAfter?: number }} options */
      const run = async ({ crashAfter = Infinity }) => {
        const consumer = stringConsumer({ ...clientConfigs(), 'group.protocol': 'consumer', 'auto.offset.reset': 'earliest' });
        const producer = transactionalProducer({ ...cluster.configs, 'transactional.id': transactionalId });
        await producer.initTransactions();
        // The position committed last, read at read_committed on the
        // producer's cluster.
        const reader = stringConsumer(cluster.appConfigs(freshName('positions'), { 'isolation.level': 'read_committed' }));
        await reader.assign([tp(positions)]);
        const end = (await reader.endOffsets([tp(positions)])).get(tp(positions));
        assert.ok(end !== null);
        let position = 0n;
        while ((await reader.position(tp(positions))) < end) {
          for (const record of await reader.poll(200)) if (record.key === String(partition)) position = BigInt(String(record.value));
        }
        await reader.close();
        await consumer.assign([partition]);
        await consumer.seek({ partition, offset: position });

        let batches = 0;
        try {
          while (position < BigInt(TOTAL)) {
            const batch = await nextBatch(consumer);
            await producer.beginTransaction();
            for (const record of batch) await producer.send(new ProducerRecord({ topic: output, key: record.key, value: record.value }));
            const next = batch.nextOffsets().get(partition);
            assert.ok(next !== null);
            await producer.send(new ProducerRecord({ topic: positions, key: String(partition), value: String(next.offset) }));
            if (++batches > crashAfter) {
              await producer.flush();
              await producer.close({ timeout: 0 });
              return;
            }
            await producer.commitTransaction();
            position = next.offset;
          }
          await producer.close();
        } finally {
          await consumer.close();
        }
      };
      await run({ crashAfter: 2 });
      await run({});

      const copies = await readTopic(output, 'read_committed', TOTAL, cluster.appConfigs);
      assert.deepEqual(
        copies.map((record) => record.value),
        values('order', TOTAL).map(({ value }) => value),
        'each result once, in order',
      );
    }),
  TIMEOUT,
);
