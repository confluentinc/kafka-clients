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

// Use case: one application reads every topic whose name matches a pattern,
// say one orders topic per region, with a subscription to `orders-.*` instead
// of a list it must keep up to date. Only the matching topics are read, and a
// region's topic created while the application runs joins without a restart:
// the broker resolves the pattern (KIP-848) and resolves it again when topics
// are created, at most every 10 s, and the new topic's partitions come with a
// heartbeat after that. A pattern the broker cannot compile fails the first
// poll after the subscription, with the broker's reason.

const assert = require('node:assert/strict');

const { InvalidRegularExpression } = require('@confluentinc/kafka-javascript/common/errors');
const { SubscriptionPattern } = require('@confluentinc/kafka-javascript/consumer');
const { createTopic } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('topic pattern');

/**
 * Creates the topic `prefix-name`.
 *
 * @param {string} prefix
 * @param {string} name
 * @param {number} [partitions]
 * @returns {Promise<string>} its name
 */
async function topicNamed(prefix, name, partitions = 1) {
  const topic = `${prefix}-${name}`;
  await createTopic(BOOTSTRAP, topic, { partitions });
  return topic;
}

/** @param {{ value: string | Uint8Array | null }[]} records */
function texts(records) {
  return records.map((record) => String(record.value));
}

it(
  'a pattern subscription reads every matching topic and no other; a matching topic created while it runs joins without a restart',
  async () => {
    const prefix = freshName('pattern');
    const eu = await topicNamed(prefix, 'orders-eu', 2);
    const us = await topicNamed(prefix, 'orders-us');
    const payments = await topicNamed(prefix, 'payments');
    await produce(eu, [...values('eu-p0', 3, 0), ...values('eu-p1', 2, 1)]);
    await produce(us, values('us', 4));
    await produce(payments, values('payment', 5));
    const group = freshName('group');
    /** @type {Map<string, string[]>} the values read from each topic */
    const handled = new Map();
    /** @param {string} topic */
    const from = (topic) => handled.get(topic) ?? [];
    /** @type {string[]} each partition assigned, as `topic-partition` */
    const assigned = [];
    /** @param {StringRecord} record */
    const handle = (record) => void handled.set(record.topic, [...from(record.topic), String(record.value)]);

    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe({
      pattern: new SubscriptionPattern(`${prefix}-orders-.*`),
      callback: {
        onPartitionsAssigned: ({ partitions }) => {
          for (const partition of partitions) assigned.push(`${partition.topic}-${partition.partition}`);
        },
        onPartitionsRevoked: () => {},
      },
    });
    await pollUntil(consumer, () => from(eu).length + from(us).length >= 9, handle, 'the two matching topics read');
    await consumer.commitSync();
    assert.deepEqual([...assigned].sort(), [`${eu}-0`, `${eu}-1`, `${us}-0`], 'the matching topics, all their partitions');
    assert.deepEqual(from(payments), [], 'nothing from the topic that does not match');

    // A new region's topic, created while the application runs.
    const asia = await topicNamed(prefix, 'orders-asia');
    await produce(asia, values('asia', 3));
    const created = Date.now();
    await pollUntil(consumer, () => from(asia).length >= 3, handle, 'the new topic read');
    const joinedAfterMs = Date.now() - created;
    await consumer.commitSync();

    assert.ok(assigned.includes(`${asia}-0`), `the new topic assigned; assignments: ${assigned.join(', ')}`);
    assert.ok(joinedAfterMs < DEADLINE_MS, `joined after ${joinedAfterMs} ms`);
    assert.deepEqual(from(eu).sort(), [...texts(values('eu-p0', 3, 0)), ...texts(values('eu-p1', 2, 1))].sort());
    assert.deepEqual(from(us), texts(values('us', 4)), 'in order');
    assert.deepEqual(from(asia), texts(values('asia', 3)), 'in order, from its start');
    assert.deepEqual(from(payments), [], 'still nothing from the topic that does not match');
    assert.equal(await committedOffset(group, tp(eu, 0)), 3n);
    assert.equal(await committedOffset(group, tp(eu, 1)), 2n);
    assert.equal(await committedOffset(group, tp(us)), 4n);
    assert.equal(await committedOffset(group, tp(asia)), 3n);
    assert.equal(await committedOffset(group, tp(payments)), null, 'the group never read it');
  },
  TIMEOUT,
);

it(
  "pattern mistakes fail loudly: a RegExp is refused at once, and a pattern the broker cannot compile fails the first poll with the broker's reason",
  async () => {
    const prefix = freshName('pattern');
    await topicNamed(prefix, 'orders-eu');
    const consumer = stringConsumer(appConfigs(freshName('group')));

    // Java takes the pattern as text; so does this client, and says so to
    // whoever gives it a RegExp.
    assert.throws(() => new SubscriptionPattern(/** @type {any} */ (/orders-.*/)), {
      name: 'TypeError',
      message: "pattern must be a string: a SubscriptionPattern takes an RE2/J pattern as text, such as a RegExp's source",
    });

    // The broker compiles the pattern (RE2/J): subscribing does not, and the
    // broker's answer comes with a poll after it.
    const broken = `${prefix}-orders-[`;
    await consumer.subscribe(new SubscriptionPattern(broken));
    const deadline = Date.now() + DEADLINE_MS;
    /** @type {unknown} */
    let failure;
    while (failure === undefined) {
      assert.ok(Date.now() < deadline, `no failure within ${DEADLINE_MS / 1000} s`);
      try {
        assert.ok((await consumer.poll(200)).isEmpty(), 'no records for a pattern that does not compile');
      } catch (error) {
        failure = error;
      }
    }
    assert.ok(failure instanceof InvalidRegularExpression, `InvalidRegularExpression, not ${String(failure)}`);
    assert.ok(
      failure.message.startsWith(
        `Invalid RE2J SubscriptionPattern provided in the call to subscribe. SubscribedTopicRegex \`${broken}\` is not a valid regular expression: `,
      ),
      `Java's text and the broker's reason; got: ${failure.message}`,
    );
    await consumer.close();
  },
  TIMEOUT,
);
