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

// Use case gone wrong: the application starts before its topic exists, for
// instance when services are deployed in the wrong order. Production clusters
// usually don't create topics on demand, so the application tells its
// consumer not to (allow.auto.create.topics=false). The consumer waits,
// without errors, and reads the topic once someone creates it; the same holds
// for a partition assigned by hand. With the default, as in Java, a broker
// that allows it creates the topic the consumer subscribes to, so a misspelt
// name makes a new, empty topic.

const assert = require('node:assert/strict');

const { createTopic, topicMetadata } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  pollUntil,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('topic missing');

/** UNKNOWN_TOPIC_OR_PARTITION, the metadata's error for a topic that does not exist. */
const UNKNOWN_TOPIC = 3;

/**
 * Polls `consumer` for `ms` milliseconds, expecting no record and no error.
 *
 * @param {StringConsumer} consumer
 * @param {number} ms
 */
async function pollNothingFor(consumer, ms) {
  const until = Date.now() + ms;
  while (Date.now() < until) assert.equal((await consumer.poll(500)).count(), 0);
}

/**
 * Creates `topic`, writes three records, and checks that `consumer` reads them.
 *
 * @param {StringConsumer} consumer
 * @param {string} topic
 */
async function createAndRead(consumer, topic) {
  await createTopic(BOOTSTRAP, topic);
  await produce(topic, values('order', 3));
  /** @type {string[]} */
  const read = [];
  await pollUntil(
    consumer,
    () => read.length >= 3,
    (record) => void read.push(String(record.value)),
    'the topic, once created',
  );
  assert.deepEqual(read, ['order-0', 'order-1', 'order-2']);
}

it(
  'subscribed to a topic that does not exist, with allow.auto.create.topics=false: polls return nothing and no error, the topic is not created, and once it is created and written to, the consumer reads it',
  async () => {
    const topic = freshName('orders');
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'allow.auto.create.topics': false }));
    await consumer.subscribe([topic]);
    await pollNothingFor(consumer, 5000);
    assert.equal((await topicMetadata(BOOTSTRAP, topic)).errorCode, UNKNOWN_TOPIC, 'the topic still does not exist');
    await createAndRead(consumer, topic);
  },
  TIMEOUT,
);

it(
  'a partition of a topic that does not exist, assigned by hand: polls return nothing and no error, and once the topic is created and written to, the consumer reads it',
  async () => {
    const topic = freshName('orders');
    const consumer = stringConsumer({
      ...clientConfigs(),
      'group.protocol': 'consumer',
      'auto.offset.reset': 'earliest',
      'allow.auto.create.topics': false,
    });
    await consumer.assign([tp(topic)]);
    await pollNothingFor(consumer, 5000);
    assert.equal((await topicMetadata(BOOTSTRAP, topic)).errorCode, UNKNOWN_TOPIC, 'the topic still does not exist');
    await createAndRead(consumer, topic);
  },
  TIMEOUT,
);

it(
  'with allow.auto.create.topics left at its default, a broker that allows it creates the topic the consumer subscribes to, as in Java: a misspelt name makes a new, empty topic',
  async () => {
    const topic = freshName('ordres');
    const consumer = stringConsumer(appConfigs(freshName('group')));
    await consumer.subscribe([topic]);
    const deadline = Date.now() + DEADLINE_MS;
    while ((await topicMetadata(BOOTSTRAP, topic)).errorCode === UNKNOWN_TOPIC) {
      assert.ok(Date.now() < deadline, `the topic not created within ${DEADLINE_MS / 1000} s`);
      assert.equal((await consumer.poll(200)).count(), 0);
      await sleep(100);
    }
    assert.equal((await topicMetadata(BOOTSTRAP, topic)).errorCode, 0);
  },
  TIMEOUT,
);
