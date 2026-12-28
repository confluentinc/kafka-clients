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

// Failure: an application forwards what it reads to another topic and
// commits its input once `await producer.flush()` resolves, the loop Java's
// flush() javadoc shows. flush() resolves once every record sent before it
// has completed, and a record that failed has completed too (Java's javadoc:
// "or else it results in an error"): it does not reject. So when one event
// is larger than the output topic takes (max.message.bytes), its write fails
// with RecordTooLargeError, which nobody looks at, and the commit moves past
// it: the event never reaches the output, and a restart starts after it.
// Java's flush() returns the same way. The fix is to check every write's
// outcome, its future or its callback, before committing, and to handle a
// failed one, here by sending it to a dead-letter topic.

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { RecordTooLargeError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readPartition,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('flush is not success');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Future */

const EVENTS = 10;
const LARGE = 4;
const MAX_MESSAGE_BYTES = 10000;

/**
 * The input, `EVENTS` events, event LARGE too large for the output topic, and
 * the output topic.
 */
async function topics() {
  const input = await newTopic('events');
  const output = await newTopic('enriched', 1, { configs: { 'max.message.bytes': String(MAX_MESSAGE_BYTES) } });
  await produce(
    input,
    Array.from({ length: EVENTS }, (_, i) => ({
      key: `event-${i}`,
      value: i === LARGE ? 'x'.repeat(2 * MAX_MESSAGE_BYTES) : `event-${i}`,
    })),
  );
  return { input, output };
}

/**
 * The forwarding application: reads `input` in `group`, writes each record
 * to `output`, awaits flush(), and commits, until it has handled every
 * event. `beforeCommit` sees each batch's writes before the commit; the
 * mistaken application has none.
 *
 * @param {string} group
 * @param {string} input
 * @param {string} output
 * @param {(writes: { key: string | null, value: string | null, future: Future }[]) => Promise<void>} [beforeCommit]
 */
async function forward(group, input, output, beforeCommit) {
  const consumer = stringConsumer(appConfigs(group));
  const producer = stringProducer(clientConfigs());
  await consumer.subscribe([input]);
  /** @type {{ key: string | null, value: string | null, future: Future }[]} */
  const all = [];
  while (all.length < EVENTS) {
    const writes = [];
    for (const { key, value } of await nextBatch(consumer)) {
      writes.push({ key, value, future: await producer.send({ record: new ProducerRecord({ topic: output, key, value }) }) });
    }
    await producer.flush();
    if (beforeCommit) await beforeCommit(writes);
    await consumer.commitSync();
    all.push(...writes);
  }
  await consumer.close();
  await producer.close();
  return all;
}

it(
  'committing once flush() resolves: flush() resolves though a write failed with RecordTooLargeError, and the commit moves past an event the output never got',
  async () => {
    const { input, output } = await topics();
    const group = freshName('forwarder');
    const writes = await forward(group, input, output);

    const stored = (await readPartition(output)).map(({ key }) => key);
    assert.deepEqual(
      stored,
      Array.from({ length: EVENTS }, (_, i) => `event-${i}`).filter((_, i) => i !== LARGE),
    );
    assert.equal(await committedOffset(group, tp(input)), BigInt(EVENTS), 'a restart starts after every event');
    // The failure was there, for whoever looked.
    const failed = writes[LARGE];
    assert.equal(failed?.key, `event-${LARGE}`);
    await assert.rejects(failed.future.get(), (/** @type {Error} */ e) => {
      assert.ok(e instanceof ExecutionError && e.cause instanceof RecordTooLargeError, `${e}`);
      console.log(`event-${LARGE}: ${e.cause.message}`);
      return true;
    });
  },
  TIMEOUT,
);

it(
  "the fix: check every write's outcome before committing, and send a failed one to a dead-letter topic: every event is in the output or the dead letters",
  async () => {
    const { input, output } = await topics();
    const deadLetters = await newTopic('enriched-dead-letters');
    const dlq = stringProducer(clientConfigs());
    const group = freshName('forwarder');
    await forward(group, input, output, async (writes) => {
      for (const { key, value, future } of writes) {
        try {
          await future.get();
        } catch (e) {
          const cause = e instanceof ExecutionError ? e.cause : e;
          const reason = Buffer.from(String(cause));
          await (
            await dlq.send({
              record: new ProducerRecord({ topic: deadLetters, partition: null, key, value, headers: [['error', reason]] }),
            })
          ).get();
        }
      }
    });

    const forwarded = (await readPartition(output)).map(({ key }) => key);
    const dead = await readPartition(deadLetters);
    assert.deepEqual(
      dead.map(({ key }) => key),
      [`event-${LARGE}`],
    );
    assert.match(String(dead[0]?.headers[0]?.[1]), /^RecordTooLargeError: /);
    assert.deepEqual([...forwarded, ...dead.map(({ key }) => key)].sort(), Array.from({ length: EVENTS }, (_, i) => `event-${i}`).sort());
    assert.equal(await committedOffset(group, tp(input)), BigInt(EVENTS));
  },
  TIMEOUT,
);
