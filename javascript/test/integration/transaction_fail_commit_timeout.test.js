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

// Failure: commitTransaction() times out, here because the transaction
// coordinator is slow to answer (it holds the producer's EndTxn longer than
// max.block.ms), and the application handles it as any other error. A
// timeout does not mean the commit failed: the coordinator may still commit.
// As in Java, after a timed-out commit only the commit may be retried:
// abortTransaction() and the next beginTransaction() are refused with
// IllegalStateError, and the retried commit returns once the first one has
// gone through. An application that instead gives the producer up and sends
// the batch again from a new one writes it twice when the new producer has a
// transactional.id of its own; with the same transactional.id the new
// producer's initTransactions() fences the old one and aborts its
// transaction first, and the batch is written once.

const assert = require('node:assert/strict');

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  readTopic,
  transactionalProducer,
  useCaseTests,
  values,
  withSlowRequests,
} = require('./_use_cases');

useCaseTests('commit timeout');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the commit timeout use-case tests, which slow the broker down: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/**
 * How long the coordinator holds the EndTxn: past max.block.ms, 3 s, so
 * that the commit times out, and for the retry, within twice that, so that
 * the retried commit, which waits max.block.ms again, sees it through.
 */
const HOLD_MS = 4500;
/**
 * How long it holds the EndTxn of a producer the application gives up: long
 * enough for the new producer to start before the old commit goes through.
 */
const LONG_HOLD_MS = 8000;
const TIMED_OUT = {
  constructor: TimeoutError,
  message:
    'Timeout expired after 3000ms while awaiting EndTxn(true). CommitTransaction timed out - did not complete EndTxn with the transaction coordinator within max.block.ms',
};

/**
 * Begins a transaction on `producer` and writes the batch of rows into it.
 *
 * @param {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} producer
 * @param {string} topic
 */
async function writeBatch(producer, topic) {
  await producer.beginTransaction();
  for (const { value } of values('row', 5))
    await producer.send(new ProducerRecord({ topic, partition: 0, key: null, value: String(value) }));
}

it(
  'after a commit that timed out, abortTransaction() and the next beginTransaction() are refused with IllegalStateError; retrying the commit commits the batch, once',
  async () => {
    const topic = await newTopic('rows');
    const clientId = freshName('committer');
    const producer = transactionalProducer({ 'client.id': clientId, 'max.block.ms': 3000 });
    try {
      await producer.initTransactions();
      await writeBatch(producer, topic);
      await withSlowRequests({ handler: 'handleEndTxnRequest', clientId, count: 1, delayMs: HOLD_MS }, async () => {
        await assert.rejects(producer.commitTransaction(), TIMED_OUT);
        await assert.rejects(producer.abortTransaction(), {
          constructor: IllegalStateError,
          message:
            'Cannot attempt operation `abortTransaction` because the previous call to `commitTransaction` timed out and must be retried',
        });
        await assert.rejects(producer.beginTransaction(), {
          constructor: IllegalStateError,
          message:
            'Cannot attempt operation `beginTransaction` because the previous call to `commitTransaction` timed out and must be retried',
        });
        await producer.commitTransaction();
      });
    } finally {
      await producer.close();
    }
    assert.deepEqual(
      (await readTopic(topic, 'read_committed', 5)).map((record) => record.value),
      values('row', 5).map((record) => record.value),
    );
  },
  TIMEOUT,
);

it(
  'an app that gives up the producer whose commit timed out and sends the batch again from a new one: with a new transactional.id the first commit still lands, and readers see the batch twice; with the same one the old transaction is fenced and aborted, and they see it once',
  async () => {
    /** @param {boolean} sameId */
    const resend = async (sameId) => {
      const topic = await newTopic('rows');
      const clientId = freshName('committer');
      const transactionalId = freshName('job');
      const first = transactionalProducer({ 'client.id': clientId, 'transactional.id': transactionalId, 'max.block.ms': 3000 });
      await first.initTransactions();
      await writeBatch(first, topic);
      await withSlowRequests({ handler: 'handleEndTxnRequest', clientId, count: 1, delayMs: LONG_HOLD_MS }, async () => {
        await assert.rejects(first.commitTransaction(), TIMED_OUT);
        await first.close({ timeout: 0 });
        const second = transactionalProducer(sameId ? { 'transactional.id': transactionalId } : {});
        try {
          await second.initTransactions();
          await writeBatch(second, topic);
          await second.commitTransaction();
        } finally {
          await second.close();
        }
      });
      return (await readTopic(topic, 'read_committed', sameId ? 5 : 10)).map((record) => record.value);
    };
    const rows = values('row', 5).map((record) => record.value);
    assert.deepEqual(await resend(false), [...rows, ...rows], 'a new transactional.id: the batch twice');
    assert.deepEqual(await resend(true), rows, 'the same transactional.id: the batch once');
  },
  TIMEOUT,
);
