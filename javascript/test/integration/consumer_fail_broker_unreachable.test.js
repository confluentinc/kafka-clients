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

// Failure: Kafka is unreachable, at startup or while the application runs
// (a restart, the network). The consumer keeps retrying without failing the
// application's polls, and carries on by itself once Kafka is back; an
// address that does not resolve fails at construction with a clear error.
// The tests that stop the broker run only on a test server this run started.

const assert = require('node:assert/strict');

const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ConfigError } = require('@confluentinc/kafka-javascript/common/config');
const { CloseOptions, KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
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

const it = useCaseTests('broker unreachable');
const CONTROL = brokerControl();
const SKIP_CONTROL =
  SKIP || (CONTROL === null ? 'KAFKA_TEST_CLUSTER or KAFKA_TEST_SERVER_PID is not set: no broker this run may stop' : false);
if (SKIP_CONTROL && !SKIP) console.log(`skipping the broker restart use-case tests: ${SKIP_CONTROL}`);
const withControl = SKIP_CONTROL ? test.skip : test;

/**
 * Polls `consumer` for `ms`, every poll returning no record and no error.
 *
 * @param {KafkaConsumer<string, string>} consumer
 * @param {number} ms
 * @returns {Promise<number>} how many polls returned
 */
async function pollEmptyFor(consumer, ms) {
  let polls = 0;
  const until = Date.now() + ms;
  while (Date.now() < until) {
    assert.equal((await consumer.poll(500)).count(), 0);
    polls++;
  }
  return polls;
}

it(
  'a bootstrap address that refuses connections: subscribe and every poll return without records or errors, and close() ends within its timeout',
  async () => {
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'bootstrap.servers': 'localhost:1' }));
    await consumer.subscribe([freshName('topic')]);
    const polls = await pollEmptyFor(consumer, 5000);
    assert.ok(polls >= 5, `${polls} polls in 5 s`);
    const closing = Date.now();
    await consumer.close({ option: CloseOptions.timeout({ timeout: 2000 }) });
    assert.ok(Date.now() - closing < 4000, `close() took ${Date.now() - closing} ms`);
  },
  TIMEOUT,
);

it(
  'a bootstrap address that does not resolve fails the constructor with a clear error, as Java does',
  () => {
    assert.throws(
      () => new KafkaConsumer({ configs: appConfigs(freshName('group'), { 'bootstrap.servers': 'kafka.invalid:9092' }) }),
      (/** @type {unknown} */ e) => {
        assert.ok(e instanceof KafkaError, String(e));
        assert.equal(e.message, 'Failed to construct kafka consumer');
        assert.ok(e.cause instanceof ConfigError, String(e.cause));
        assert.equal(e.cause.message, 'No resolvable bootstrap urls given in bootstrap.servers');
        return true;
      },
    );
  },
  TIMEOUT,
);

withControl(
  'the broker restarting while the application runs: polls return empty while it is down, then the application reads on from where it was, nothing lost or repeated, and commits again',
  async () => {
    assert.ok(CONTROL);
    const topic = await newTopic('orders');
    await produce(topic, values('before', 5));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length === 5,
      (record) => void read.push(String(record.value)),
      'the first five records',
    );
    await consumer.commitSync();

    await CONTROL.stop();
    try {
      await pollEmptyFor(consumer, 5000);
    } finally {
      await CONTROL.start();
    }
    await produce(topic, values('after', 5));
    await pollUntil(
      consumer,
      () => read.length === 10,
      (record) => void read.push(String(record.value)),
      'the five records written after the restart',
    );
    await consumer.commitSync();
    assert.deepEqual(
      read,
      [...values('before', 5), ...values('after', 5)].map((r) => r.value),
    );
    assert.equal(await committedOffset(group, tp(topic)), 10n);
  },
  TIMEOUT,
);

withControl(
  'the broker down when the application starts: it subscribes and polls without errors, and reads once the broker is up',
  async () => {
    assert.ok(CONTROL);
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const group = freshName('group');
    await CONTROL.stop();
    /** @type {KafkaConsumer<string, string> | undefined} */
    let consumer;
    try {
      consumer = stringConsumer(appConfigs(group));
      await consumer.subscribe([topic]);
      await pollEmptyFor(consumer, 5000);
    } finally {
      await CONTROL.start();
    }
    /** @type {string[]} */
    const read = [];
    await pollUntil(
      consumer,
      () => read.length === 5,
      (record) => void read.push(String(record.value)),
      'the five records once the broker is up',
    );
    assert.deepEqual(
      read,
      values('order', 5).map((r) => r.value),
    );
  },
  TIMEOUT,
);
