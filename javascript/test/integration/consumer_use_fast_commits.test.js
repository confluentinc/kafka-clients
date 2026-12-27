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

// Use case: fast commits, the pattern Java's documentation gives. The
// application commits with commitAsync after each batch, without waiting for
// the broker, and with commitSync once, when it stops. Two things make that
// safe. commitSync waits for the async commits made before it and runs their
// callbacks before it returns, and close() finishes an async commit still on
// its way. And a failed async commit is not retried, as Java's is not: a later
// one would commit a newer offset, which an older retry could overwrite; the
// next commit covers it instead. Here the test server's mock injector makes
// the broker fail one commit with COORDINATOR_LOAD_IN_PROGRESS.

const assert = require('node:assert/strict');

const { CoordinatorLoadInProgressError } = require('@confluentinc/kafka-javascript/common/errors');
const { RetriableCommitFailedError } = require('@confluentinc/kafka-javascript/consumer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withFailingRequests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').OffsetCommitCallback} OffsetCommitCallback */

const it = useCaseTests('fast commits');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the fast commits use-case test that makes the broker fail a commit: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

/**
 * The application's commit callback, and what it recorded: each commit's
 * offset for `topic`'s partition 0, and its error.
 *
 * @param {string} topic
 */
function recorder(topic) {
  /** @type {{ offset: bigint | null, error: Error | null }[]} */
  const calls = [];
  /** @type {OffsetCommitCallback} */
  const callback = ({ offsets, exception }) => void calls.push({ offset: offsets?.get(tp(topic))?.offset ?? null, error: exception });
  return { calls, callback };
}

/**
 * Reads `batches` batches, each followed by a commitAsync that is not waited for.
 *
 * @param {StringConsumer} consumer
 * @param {number} batches
 * @param {OffsetCommitCallback} callback
 */
async function readAndCommitAsync(consumer, batches, callback) {
  for (let i = 0; i < batches; i++) {
    await nextBatch(consumer);
    await consumer.commitAsync(callback);
  }
}

it(
  'by the time commitSync returns, every async commit before it has finished and its callback has run, in order; close() finishes a last async commit and runs its callback',
  async () => {
    const topic = await newTopic('clicks');
    await produce(topic, values('click', 30));
    const group = freshName('group');
    const { calls, callback } = recorder(topic);
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 5 }));
    await consumer.subscribe([topic]);

    await readAndCommitAsync(consumer, 4, callback);
    await consumer.commitSync();
    assert.deepEqual(calls, [
      { offset: 5n, error: null },
      { offset: 10n, error: null },
      { offset: 15n, error: null },
      { offset: 20n, error: null },
    ]);

    // One more batch, committed without waiting, and close() at once.
    await readAndCommitAsync(consumer, 1, callback);
    await consumer.close();
    assert.deepEqual(calls.at(-1), { offset: 25n, error: null }, 'close() finished the last commit');
    assert.equal(await committedOffset(group, tp(topic)), 25n);
  },
  TIMEOUT,
);

withInjector(
  'the broker fails one async commit: its callback gets RetriableCommitFailedError, the application does not retry it, the next commit covers it, and the commit never goes back',
  async () => {
    const topic = await newTopic('clicks');
    await produce(topic, values('click', 30));
    const group = freshName('group');
    const clientId = freshName('client');
    const { calls, callback } = recorder(topic);
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 5, 'client.id': clientId }));
    await consumer.subscribe([topic]);
    await nextBatch(consumer);
    await consumer.commitSync();

    await withFailingRequests(
      { handler: 'handleOffsetCommitRequest', clientId, count: 1, error: 'COORDINATOR_LOAD_IN_PROGRESS' },
      async () => {
        await readAndCommitAsync(consumer, 3, callback);
        await consumer.commitSync();
      },
    );
    await consumer.close();

    // A failed commit's callback gets no offsets, as Java's gets null
    // (AsyncKafkaConsumer.commitAsync passes the failed future's result).
    assert.deepEqual(
      calls.map(({ offset }) => offset),
      [null, 15n, 20n],
    );
    const [failed, ...after] = calls.map(({ error }) => error);
    assert.ok(failed instanceof RetriableCommitFailedError, `RetriableCommitFailedError, not ${String(failed)}`);
    assert.ok(
      failed.cause instanceof CoordinatorLoadInProgressError,
      `caused by CoordinatorLoadInProgressError, not ${String(failed.cause)}`,
    );
    assert.deepEqual(after, [null, null], 'the later commits succeed');
    assert.equal(await committedOffset(group, tp(topic)), 20n);
  },
  TIMEOUT,
);
