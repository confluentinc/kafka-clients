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

// Failure: the broker hangs, its connections open and nothing answering, as
// with a frozen machine or a network that drops packets without a reset.
// Here the test server's process is stopped (SIGSTOP) for a few seconds. The
// application is not stuck: each poll returns when its timeout ends, with
// nothing, and each call that waits for the broker fails with TimeoutError
// after default.api.timeout.ms, with Java's message; commitSync's is this
// client's own, clearer than Java's bare "java.util.concurrent.TimeoutException"
// (a recorded deviation of the Rust core). Once the broker answers again the
// application reads on and commits, nothing lost or read twice. Runs only on
// a test server this run started.

const assert = require('node:assert/strict');

const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { brokerControl } = require('../_test_server');
const {
  SKIP,
  TIMEOUT,
  appConfigs,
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

useCaseTests('broker hangs');
const CONTROL = brokerControl();
const SKIP_CONTROL =
  SKIP || (CONTROL === null ? 'KAFKA_TEST_CLUSTER or KAFKA_TEST_SERVER_PID is not set: no broker this run may stop' : false);
if (SKIP_CONTROL && !SKIP) console.log(`skipping the broker hangs use-case tests: ${SKIP_CONTROL}`);
const it = SKIP_CONTROL ? test.skip : test;

/**
 * How long `call` takes to reject, and with what.
 *
 * @param {() => Promise<unknown>} call
 * @returns {Promise<{ error: unknown, ms: number }>}
 */
async function rejection(call) {
  const start = Date.now();
  try {
    await call();
  } catch (error) {
    return { error, ms: Date.now() - start };
  }
  return assert.fail('it did not fail');
}

it(
  'a broker that stops answering: polls return on time with nothing; commitSync, committed() and endOffsets() fail with TimeoutError after default.api.timeout.ms; once it answers again the application reads on and commits, nothing lost',
  async () => {
    assert.ok(CONTROL);
    const topic = await newTopic('orders');
    await produce(topic, values('before', 5));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group, { 'default.api.timeout.ms': 2000 }));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    /** @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} record */
    const handle = (record) => void read.push(String(record.value));
    await pollUntil(consumer, () => read.length >= 5, handle, 'the first records');
    await consumer.commitSync();

    // The whole test server stops for about seven seconds, below the
    // brokers' own session timeout (9 s), so they come back as they were.
    CONTROL.pause();
    /** @type {{ error: unknown, ms: number }[]} */
    let failures;
    let slowestPoll = 0;
    try {
      const until = Date.now() + 1000;
      while (Date.now() < until) {
        const start = Date.now();
        assert.ok((await consumer.poll(300)).isEmpty());
        slowestPoll = Math.max(slowestPoll, Date.now() - start);
      }
      failures = [
        await rejection(() => consumer.commitSync()),
        await rejection(() => consumer.committed([tp(topic)])),
        await rejection(() => consumer.endOffsets([tp(topic)])),
      ];
    } finally {
      CONTROL.unpause();
    }

    assert.ok(slowestPoll < 1000, `a poll(300) took ${slowestPoll} ms`);
    const messages = [
      'Timeout of 2000ms expired before successfully committing offsets',
      `Timeout of 2000ms expired before the last committed offset for partitions [${topic}-0] could be determined. Try tuning default.api.timeout.ms larger to relax the threshold.`,
      'Failed to get offsets by times in 2000ms',
    ];
    failures.forEach(({ error, ms }, i) => {
      assert.ok(error instanceof TimeoutError, String(error));
      assert.equal(error.message, messages[i]);
      assert.ok(ms >= 1900 && ms < 4000, `${error.message}: after ${ms} ms`);
    });

    await produce(topic, values('after', 5));
    await pollUntil(consumer, () => read.length >= 10, handle, 'the records written after');
    await consumer.commitSync();
    assert.deepEqual(
      read,
      [...values('before', 5), ...values('after', 5)].map((r) => r.value),
      'nothing lost or read twice',
    );
    assert.equal(await committedOffset(group, tp(topic)), 10n);
  },
  TIMEOUT,
);
