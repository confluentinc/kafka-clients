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

// Failure: an ETL job writes a batch of rows in one transaction, and in the
// middle waits on a slow database query, longer than transaction.timeout.ms
// (2 s here). The transaction coordinator aborts the transaction and bumps
// the producer's epoch (the brokers look for such transactions every 500 ms
// here, every 10 s by default). The job hears of it only at its next call:
// its next send() fails with InvalidProducerEpochError, in the callback and
// the future, and commitTransaction() rejects with InvalidProducerEpochError
// and Java's message naming the transactional id. The rows written so far are
// aborted: a read_committed reader never sees them. The error can be
// aborted: abortTransaction() resolves, and the job runs the batch again in a
// new transaction, which commits, so the reader sees each row once. An
// outcome probe ran the same steps on Java's producer, 4.4, with the same
// results.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { InvalidProducerEpochError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  pollUntil,
  sleep,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

useCaseTests('slow transaction');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the slow-transaction use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const ROWS = 6;

it(
  "a transaction that outlasts transaction.timeout.ms is aborted by the coordinator: the next send() and commitTransaction() fail with InvalidProducerEpochError, as Java's do; the job aborts, runs the batch again in a new transaction, and a read_committed reader sees each row once",
  () =>
    withCluster({ serverProperties: { 'transaction.abort.timed.out.transaction.cleanup.interval.ms': '500' } }, async (cluster) => {
      const topic = await newTopic('warehouse', 1, { bootstrap: cluster.bootstrap });
      const transactionalId = freshName('etl-job');
      const producer = stringProducer({ ...cluster.configs, 'transactional.id': transactionalId, 'transaction.timeout.ms': 2000 });
      /** @param {number} i @param {string} run */
      const row = (i, run) => new ProducerRecord({ topic, key: `row-${i}`, value: run });
      await producer.initTransactions();

      await producer.beginTransaction();
      for (let i = 0; i < ROWS / 2; i++) await (await producer.send(row(i, 'first run'))).get();
      await sleep(5000); // the slow query
      /** @type {Error | null | undefined} */
      let failure;
      const next = await producer.send({ record: row(ROWS / 2, 'first run'), callback: ({ exception }) => void (failure = exception) });
      await assert.rejects(next.get(), (e) => e instanceof ExecutionError && e.cause instanceof InvalidProducerEpochError);
      assert.ok(failure instanceof InvalidProducerEpochError, String(failure));
      assert.equal(failure.message, 'Producer attempted to produce with an old epoch.');
      await assert.rejects(producer.commitTransaction(), (e) => {
        assert.ok(e instanceof InvalidProducerEpochError, String(e));
        assert.match(
          e.message,
          new RegExp(
            `^Producer with transactionalId '${transactionalId}' and \\(producerId=\\d+, epoch=\\d+\\) attempted to produce with an old epoch$`,
          ),
        );
        return true;
      });
      await producer.abortTransaction();

      await producer.beginTransaction();
      for (let i = 0; i < ROWS; i++) await producer.send(row(i, 'second run'));
      await producer.commitTransaction();
      await producer.close();

      // The commit's markers are written after commitTransaction() resolves:
      // the reader waits for the rows rather than for the end it sees at once.
      const reader = stringConsumer(cluster.appConfigs(freshName('warehouse-reader'), { 'isolation.level': 'read_committed' }));
      await reader.assign([tp(topic)]);
      /** @type {string[]} */
      const seen = [];
      await pollUntil(
        reader,
        () => seen.length >= ROWS,
        (record) => void seen.push(`${record.key}: ${record.value}`),
        'the committed rows',
      );
      await reader.close();
      assert.deepEqual(
        seen,
        Array.from({ length: ROWS }, (_, i) => `row-${i}: second run`),
        'the aborted rows are never seen; each row once, from the second run',
      );
    }),
  TIMEOUT,
);
