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

// Failure: the application writes faster than Kafka takes the records. A
// click tracker fires a send() for each click of a burst, in a loop, without
// awaiting it, while the broker stalls (here it holds the first produce
// request for 3 s). The producer's buffer (buffer.memory) fills, and every
// send that finds no room waits for it up to max.block.ms from its own start:
// all of them started at once, so all of them fail together, with Java's
// BufferExhaustedException message, in the callback and in the future, while
// send() itself resolves, as Java's send() returns a failed future. The clicks
// that found room land, in order, once the broker is back. The remedy is to
// await send(), as a Java thread blocks in send(): the loop then waits for
// room, and nothing is lost. Java counts each dropped record once in
// buffer-exhausted-total (BufferPool.recordBufferExhausted), and does not
// count a record that only waited. This client counts each send that finds
// the buffer full twice more, once for each of the FFI's tries that do not
// wait: a dropped click counts 3 and one that only waited 2, so the last
// check of each test is a known issue, which knownIssue() expects to fail
// until the core changes (design/current/producer/DECISIONS.md, entry 31).

const assert = require('node:assert/strict');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { BufferExhaustedError, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  freshName,
  knownIssue,
  metricValue,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
  withSlowRequests,
} = require('./_use_cases');

useCaseTests('faster than kafka');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the faster-than-Kafka use-case tests that make the broker slow: ${SKIP_CLUSTER}`);
const withInjector = SKIP_CLUSTER ? test.skip : test;

const BUFFER_MEMORY = 256 * 1024;
const MAX_BLOCK_MS = 1500;
const STALL_MS = 3000;
const CLICKS = 400;
const CLICK = 'c'.repeat(1000);

/**
 * A producer of the click tracker `clientId`, with a buffer of 256 KB, and
 * the topic it writes to, with one record already through it, so that the
 * next produce request is the first that carries the clicks.
 *
 * @param {Record<string, string | number>} extra
 */
async function clickTracker(extra) {
  const topic = await newTopic('clicks');
  const clientId = freshName('click-tracker');
  const producer = stringProducer({ ...clientConfigs(), 'client.id': clientId, 'buffer.memory': BUFFER_MEMORY, ...extra });
  await (await producer.send(new ProducerRecord({ topic, key: 'warm-up', value: 'x' }))).get();
  return { topic, clientId, producer };
}

/** @param {number} i */
const click = (i) => `click-${i}`;

/**
 * The keys of what `topic` holds after the warm-up record.
 *
 * @param {string} topic
 */
async function storedClicks(topic) {
  return (await readPartition(topic)).slice(1).map(({ key }) => key);
}

withInjector(
  "clicks sent without awaiting send() while the broker stalls: the sends that find the buffer full wait max.block.ms from their own start and fail together with BufferExhaustedError, as Java's do; the others land in order; buffer-exhausted-total should count each dropped click once, as Java's does (a known issue)",
  async () => {
    const { topic, clientId, producer } = await clickTracker({ 'max.block.ms': MAX_BLOCK_MS });
    /** @type {{ ms: number, error: Error | null }[]} */
    const outcomes = [];
    let started = 0;
    const futures = await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1, delayMs: STALL_MS }, async () => {
      started = Date.now();
      const sends = Array.from({ length: CLICKS }, (_, i) =>
        producer.send({
          record: new ProducerRecord({ topic, key: click(i), value: CLICK }),
          callback: ({ exception }) => void (outcomes[i] = { ms: Date.now() - started, error: exception }),
        }),
      );
      const settled = await Promise.allSettled(sends);
      await producer.flush();
      return settled;
    });

    const rejected = futures.filter(({ status }) => status === 'rejected');
    assert.deepEqual(rejected, [], "send() itself resolves for every click, as Java's send() returns");
    assert.equal(outcomes.filter((outcome) => outcome !== undefined).length, CLICKS, 'every callback ran');
    const delivered = outcomes.flatMap(({ error }, i) => (error === null ? [i] : []));
    const dropped = outcomes.flatMap(({ error }, i) => (error === null ? [] : [i]));
    assert.ok(delivered.length > 200 && dropped.length > 100, `delivered ${delivered.length}, dropped ${dropped.length}`);
    assert.deepEqual(
      delivered,
      Array.from({ length: delivered.length }, (_, i) => i),
      'the clicks that found room are the first ones; every one after them found the buffer full',
    );
    for (const i of dropped) {
      const { ms, error } = outcomes[i];
      assert.ok(error instanceof BufferExhaustedError, `click ${i}: ${String(error)}`);
      assert.match(
        error.message,
        /^Failed to allocate \d+ bytes within the configured max blocking time 1500 ms\. Total memory: 262144 bytes\. Available memory: \d+ bytes\. Poolable size: 16384 bytes$/,
      );
      assert.ok(
        ms >= MAX_BLOCK_MS - 50 && ms < STALL_MS - 300,
        `click ${i} failed at ${ms} ms: after max.block.ms, before the broker came back`,
      );
      const future = /** @type {PromiseFulfilledResult<import('@confluentinc/kafka-javascript/common').KafkaFuture<unknown>>} */ (
        futures[i]
      ).value;
      await assert.rejects(future.get(), (e) => e instanceof ExecutionError && e.cause === error);
    }
    assert.ok(
      delivered.every((i) => outcomes[i].ms >= STALL_MS - 300),
      'the clicks that found room were delivered once the broker came back',
    );
    assert.deepEqual(await storedClicks(topic), delivered.map(click), 'the topic holds the delivered clicks, in order, and nothing else');
    await knownIssue('design/current/producer/DECISIONS.md, entry 31', () =>
      assert.equal(
        metricValue(producer, 'buffer-exhausted-total', 'producer-metrics'),
        dropped.length,
        `buffer-exhausted-total counts the ${dropped.length} dropped clicks once each, as Java's does`,
      ),
    );
  },
  TIMEOUT,
);

withInjector(
  "the same clicks with each send() awaited, the default max.block.ms: the loop waits for room, as a Java thread blocks in send(), and no click is lost; buffer-exhausted-total should stay 0, as Java's does (a known issue)",
  async () => {
    const { topic, clientId, producer } = await clickTracker({});
    /** @type {number[]} */
    const sendMs = [];
    /** @type {Error[]} */
    const failures = [];
    await withSlowRequests({ handler: 'handleProduceRequest', clientId, count: 1, delayMs: STALL_MS }, async () => {
      for (let i = 0; i < CLICKS; i++) {
        const start = Date.now();
        await producer.send({
          record: new ProducerRecord({ topic, key: click(i), value: CLICK }),
          callback: ({ exception }) => void (exception === null || failures.push(exception)),
        });
        sendMs.push(Date.now() - start);
      }
      await producer.flush();
    });

    assert.deepEqual(failures, []);
    const longest = Math.max(...sendMs);
    assert.ok(longest >= STALL_MS - 1000, `one send() waited ${longest} ms for room while the broker stalled`);
    assert.deepEqual(
      await storedClicks(topic),
      Array.from({ length: CLICKS }, (_, i) => click(i)),
      'every click landed, in order',
    );
    await knownIssue('design/current/producer/DECISIONS.md, entry 31', () =>
      assert.equal(metricValue(producer, 'buffer-exhausted-total', 'producer-metrics'), 0, 'no click was dropped, so Java counts none'),
    );
  },
  TIMEOUT,
);
