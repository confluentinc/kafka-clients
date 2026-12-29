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

// Failure: an application that keeps its data in a topic reads back what it
// wrote before it commits, as when it waits for its write to reach its own
// view of the data before it answers, or checks the view before each write.
// Records written in a transaction are on the brokers once sent, and flush()
// waits for that, but no reader at read_committed, the sender's own
// consumers included, gets them until the commit: a wait for them before
// the commit lasts until it gives up, and a check of the view does not see
// the transaction's own writes. A service that registers usernames, checking
// its view before each write, lets the same name through twice in one
// transaction, and the later registration takes the name from the first
// user; it must check the writes of its open transaction too. A reader at
// read_uncommitted sees the records at once, and those of transactions that
// are later aborted too.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  clientConfigs,
  freshName,
  newTopic,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */

const it = useCaseTests('read own writes');

/**
 * A view of `topic`'s partition 0 at `isolation`, read from the start.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 */
async function view(topic, isolation) {
  const consumer = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': isolation,
    'auto.offset.reset': 'earliest',
  });
  await consumer.assign([tp(topic)]);
  return consumer;
}

/**
 * The values `consumer` gets within `ms`.
 *
 * @param {Consumer} consumer
 * @param {number} ms
 */
async function readFor(consumer, ms) {
  /** @type {string[]} */
  const read = [];
  const until = Date.now() + ms;
  while (Date.now() < until) for (const record of await consumer.poll(100)) read.push(String(record.value));
  return read;
}

it(
  "a record sent and flushed in a transaction: the sender's own reader at read_committed does not get it within 5 s, and gets it once the transaction commits; a reader at read_uncommitted gets it at once",
  async () => {
    const topic = await newTopic('accounts');
    const producer = transactionalProducer();
    const committedView = await view(topic, 'read_committed');
    const uncommittedView = await view(topic, 'read_uncommitted');
    await producer.initTransactions();
    await producer.beginTransaction();
    const future = await producer.send(new ProducerRecord({ topic, key: 'account-1', value: 'opened' }));
    await producer.flush();
    const metadata = await future.get();
    assert.equal(metadata.offset, 0n, 'the record is on the brokers');

    assert.deepEqual(await readFor(uncommittedView, 2000), ['opened'], 'read_uncommitted gets it at once');
    assert.deepEqual(await readFor(committedView, 5000), [], 'read_committed does not get it before the commit');
    await producer.commitTransaction();
    const committedAt = Date.now();
    /** @type {string[]} */
    const read = [];
    while (read.length === 0 && Date.now() - committedAt < 10000) read.push(...(await readFor(committedView, 100)));
    console.log(`read_committed got the record ${Date.now() - committedAt} ms after the commit`);
    assert.deepEqual(read, ['opened']);
    await producer.close();
  },
  TIMEOUT,
);

it(
  "a service that checks its read_committed view of usernames before each registration lets the same name through twice in one transaction, the later one taking it; checking the open transaction's writes too refuses it",
  async () => {
    /** @type {[string, string][]} */
    const requests = [
      ['alice', 'user-1'],
      ['bob', 'user-2'],
      ['alice', 'user-3'],
    ];
    /** @param {boolean} checkOwnWrites */
    const register = async (checkOwnWrites) => {
      const topic = await newTopic('usernames', 1, { configs: { 'cleanup.policy': 'compact' } });
      const producer = transactionalProducer({ 'transactional.id': freshName('usernames') });
      const usernames = await view(topic, 'read_committed');
      /** @type {Map<string, string>} */
      const taken = new Map();
      /** @type {Map<string, string>} */
      const ownWrites = new Map();
      /** @type {string[]} */
      const refused = [];
      await producer.initTransactions();
      await producer.beginTransaction();
      for (const [name, user] of requests) {
        // Refresh the view, then check it.
        for (const record of await usernames.poll(500)) taken.set(String(record.key), String(record.value));
        if (taken.has(name) || (checkOwnWrites && ownWrites.has(name))) {
          refused.push(`${name} for ${user}`);
          continue;
        }
        await producer.send(new ProducerRecord({ topic, key: name, value: user }));
        await producer.flush();
        ownWrites.set(name, user);
      }
      await producer.commitTransaction();
      await producer.close();
      const registered = await readTopic(topic, 'read_committed', requests.length - refused.length);
      return { refused, registered: registered.map((record) => `${record.key}=${record.value}`) };
    };

    const viewOnly = await register(false);
    assert.deepEqual(viewOnly.refused, [], 'the view did not show the name taken in the open transaction');
    assert.deepEqual(viewOnly.registered, ['alice=user-1', 'bob=user-2', 'alice=user-3'], 'alice registered twice, user-3 last');

    const withOwnWrites = await register(true);
    assert.deepEqual(withOwnWrites.refused, ['alice for user-3']);
    assert.deepEqual(withOwnWrites.registered, ['alice=user-1', 'bob=user-2']);
  },
  TIMEOUT,
);
