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

// Failure: a batch job whose transactions take long sets
// transaction.timeout.ms to an hour, above what the brokers allow
// (transaction.max.timeout.ms, 15 minutes by default). The client takes the
// value, as Java's does, but initTransactions() fails with Java's error, a
// plain KafkaError naming the broker's limit, and leaves the producer
// unusable: each later transaction call fails with Java's "error state"
// KafkaError, the first error its cause, so the job must make a new producer
// with a timeout within the limit, or commit in smaller transactions.

const assert = require('node:assert/strict');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, newTopic, readTopic, transactionalProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('transaction timeout too long');

const TOO_LONG =
  'Unexpected error in InitProducerIdResponse; The transaction timeout is larger than the maximum value allowed by the broker (as configured by transaction.max.timeout.ms).';

it(
  "transaction.timeout.ms of an hour, above the brokers' 15-minute limit: initTransactions() fails with Java's KafkaError naming the limit, every later transaction call fails, and a producer within the limit works",
  async () => {
    const topic = await newTopic('nightly');
    const tooLong = transactionalProducer({ 'transaction.timeout.ms': 3600000 });
    try {
      await assert.rejects(tooLong.initTransactions(), (/** @type {unknown} */ e) => {
        assert.ok(e instanceof KafkaError, String(e));
        assert.equal(e.constructor, KafkaError, `a plain KafkaError, not ${e.constructor.name}`);
        assert.equal(e.message, TOO_LONG);
        return true;
      });
      for (const call of [() => tooLong.initTransactions(), () => tooLong.beginTransaction()]) {
        await assert.rejects(call(), (/** @type {unknown} */ e) => {
          assert.ok(e instanceof KafkaError, String(e));
          assert.equal(e.message, 'Cannot execute transactional method because we are in an error state');
          assert.equal(e.cause instanceof Error ? e.cause.message : e.cause, TOO_LONG);
          return true;
        });
      }
    } finally {
      await tooLong.close();
    }

    const withinLimit = transactionalProducer({ 'transaction.timeout.ms': 900000 });
    try {
      await withinLimit.initTransactions();
      await withinLimit.beginTransaction();
      await withinLimit.send(new ProducerRecord({ topic, partition: 0, key: null, value: 'nightly-report' }));
      await withinLimit.commitTransaction();
    } finally {
      await withinLimit.close();
    }
    assert.deepEqual(
      (await readTopic(topic, 'read_committed', 1)).map((record) => record.value),
      ['nightly-report'],
    );
  },
  TIMEOUT,
);
