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

// Failure: the application marks each record sent in its database from the
// delivery callback, and the callback returns the database call's Promise
// (an async function does). The producer awaits a callback's Promise, and
// runs the callbacks one at a time, in completion order, as Java's run on
// its one I/O thread (MIGRATION.md, "Same code, different result"): with a
// 50 ms write, 40 records take 2 s of callbacks, and flush(), and each
// record's future, wait for them. The records themselves landed long
// before. A callback whose Promise never settles, such as a database call
// with no timeout, holds every later callback, flush() and close(), even
// close({ timeout }), with no time limit, as in Java; they all complete once
// it settles. The fix is to hand the slow work off and return nothing from
// the callback: the writes then overlap, and flush() returns at once.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, sleep, stringProducer, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/common').KafkaFuture<import('@confluentinc/kafka-javascript/producer').RecordMetadata>} Future */

const it = useCaseTests('slow callback');

const RECORDS = 40;
const WRITE_MS = 50;

/** A database whose writes take WRITE_MS, counting how many run at once. */
function database() {
  let running = 0;
  const db = {
    most: 0,
    marked: /** @type {string[]} */ ([]),
    /** @param {string} id */
    async markSent(id) {
      running++;
      db.most = Math.max(db.most, running);
      await sleep(WRITE_MS);
      db.marked.push(id);
      running--;
    },
  };
  return db;
}

/**
 * Whether `promise` settles within `ms`.
 *
 * @param {Promise<unknown>} promise
 * @param {number} ms
 */
async function settlesWithin(promise, ms) {
  let settled = false;
  promise.then(
    () => (settled = true),
    () => (settled = true),
  );
  await sleep(ms);
  return settled;
}

it(
  "a callback that returns a 50 ms database write's Promise: the callbacks run one at a time, and flush() waits for all 40, 2 s; returning nothing instead, the writes overlap and flush() returns at once",
  async () => {
    const topic = await newTopic('orders');
    const producer = stringProducer(clientConfigs());
    await producer.partitionsFor(topic);

    const awaited = database();
    let start = Date.now();
    for (let i = 0; i < RECORDS; i++) {
      const id = `order-${i}`;
      await producer.send({ record: new ProducerRecord({ topic, key: id, value: id }), callback: () => awaited.markSent(id) });
    }
    await producer.flush();
    const awaitedMs = Date.now() - start;
    assert.equal(awaited.marked.length, RECORDS, 'every write done when flush() returns');
    assert.equal(awaited.most, 1, 'one write at a time');
    assert.ok(awaitedMs >= RECORDS * WRITE_MS, `flush() returned after ${awaitedMs} ms`);

    const handedOff = database();
    start = Date.now();
    for (let i = 0; i < RECORDS; i++) {
      const id = `order-${RECORDS + i}`;
      await producer.send({
        record: new ProducerRecord({ topic, key: id, value: id }),
        callback: () => {
          handedOff.markSent(id).catch((e) => console.error(e));
        },
      });
    }
    await producer.flush();
    const handedOffMs = Date.now() - start;
    assert.ok(handedOffMs < (RECORDS * WRITE_MS) / 4, `flush() returned after ${handedOffMs} ms`);
    assert.ok(handedOff.most > 1, 'the writes overlap');
    await producer.close();
  },
  TIMEOUT,
);

it(
  "a callback whose Promise never settles holds the later records' callbacks and futures, flush() and close({ timeout }), with no time limit; once it settles they all complete",
  async () => {
    const topic = await newTopic('orders');
    const producer = stringProducer(clientConfigs());
    await producer.partitionsFor(topic);
    /** @type {() => void} */
    let unhang = () => {};
    const hung = new Promise((resolve) => (unhang = () => resolve(undefined)));
    /** @type {string[]} */
    const called = [];
    /** @type {Future[]} */
    const futures = [];
    try {
      for (let i = 0; i < 5; i++) {
        const id = `order-${i}`;
        futures.push(
          await producer.send({
            record: new ProducerRecord({ topic, key: id, value: id }),
            callback: () => {
              called.push(id);
              return i === 1 ? hung : undefined;
            },
          }),
        );
      }
      const flushed = producer.flush();
      assert.equal(await settlesWithin(flushed, 3000), false, 'flush() waits');
      assert.deepEqual(called, ['order-0', 'order-1'], 'the later callbacks wait their turn');
      assert.deepEqual(
        futures.map((future) => future.isDone()),
        [true, false, false, false, false],
        'the records landed, and their futures wait for the callbacks',
      );
      const closed = producer.close({ timeout: 1000 });
      assert.equal(await settlesWithin(closed, 3000), false, 'close({ timeout: 1000 }) waits too');

      unhang();
      await flushed;
      await closed;
      assert.deepEqual(called, ['order-0', 'order-1', 'order-2', 'order-3', 'order-4']);
    } finally {
      unhang();
    }
  },
  TIMEOUT,
);
