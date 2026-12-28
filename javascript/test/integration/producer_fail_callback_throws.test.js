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

// Failure: a bug in the application's delivery callback. Its code throws for
// one record (a TypeError), and an async callback's Promise rejects for
// another. As Java's producer catches what a callback throws and logs it,
// the client logs it and it reaches no caller (README, "The callback"): the
// records are delivered all the same, their futures succeed, the other
// records' callbacks run, in order, nothing rejects unhandled, and the
// producer goes on working. The log line, on the application's stderr, is
// Java's ERROR line, "Error executing user-provided callback on message for
// topic-partition '<topic>-<partition>'", with the error: the application
// finds its bug in its logs, not in lost records.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, readPartition, sleep, startProcess, stringProducer, useCaseTests } = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').Callback} Callback */

const it = useCaseTests('callback throws');

it(
  'a callback that throws and one whose Promise rejects: the records are delivered, their futures succeed, the other callbacks run in order, nothing rejects unhandled, and the producer goes on',
  async () => {
    const topic = await newTopic('payments');
    const producer = stringProducer(clientConfigs());
    /** @type {unknown[]} */
    const unhandled = [];
    /** @param {unknown} reason */
    const onUnhandled = (reason) => void unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      /** @type {Record<string, { delivered: number }> } */
      const stats = { 'payments-eu': { delivered: 0 } };
      /** @type {string[]} */
      const called = [];
      /** @param {number} i @returns {Callback} */
      const callbackFor = (i) =>
        i === 6
          ? async () => {
              called.push(`payment-${i}`);
              await Promise.resolve();
              throw new Error('the audit log is full');
            }
          : ({ exception }) => {
              called.push(`payment-${i}`);
              // The bug: payment-3's region has no stats entry.
              if (exception === null) stats[i === 3 ? 'payments-us' : 'payments-eu'].delivered++;
            };
      const futures = [];
      for (let i = 0; i < 10; i++)
        futures.push(
          await producer.send({
            record: new ProducerRecord({ topic, key: `payment-${i}`, value: `amount=${i}` }),
            callback: callbackFor(i),
          }),
        );
      for (const future of futures) await future.get();
      assert.deepEqual(
        called,
        Array.from({ length: 10 }, (_, i) => `payment-${i}`),
        'every callback ran, in order',
      );
      assert.equal(stats['payments-eu'].delivered, 8);

      await (await producer.send(new ProducerRecord({ topic, key: 'payment-10', value: 'amount=10' }))).get();
      assert.deepEqual(
        (await readPartition(topic)).map(({ key }) => key),
        Array.from({ length: 11 }, (_, i) => `payment-${i}`),
      );
      await sleep(100);
      assert.deepEqual(unhandled, [], 'no unhandled rejection');
    } finally {
      process.off('unhandledRejection', onUnhandled);
      await producer.close();
    }
  },
  TIMEOUT,
);

it(
  "the application's stderr has Java's ERROR line for the callback's error, naming the topic-partition, and every record was delivered",
  async () => {
    const topic = await newTopic('payments');
    const app = startProcess('_use_case_callback_bug.js', [JSON.stringify(clientConfigs()), topic]);
    assert.equal(await app.exited, 0, `stderr: ${app.stderr()}`);
    assert.deepEqual(app.events, [{ event: 'delivered', succeeded: 5 }]);
    const logged = app
      .stderr()
      .split('\n')
      .filter((line) => line.includes('Error executing user-provided callback'));
    assert.equal(logged.length, 1, `one log line for the one error: ${app.stderr()}`);
    assert.match(logged[0], / ERROR /);
    assert.ok(
      logged[0].includes(`Error executing user-provided callback on message for topic-partition '${topic}-0': `),
      `Java's log message: ${logged[0]}`,
    );
    assert.match(logged[0], /RangeError: no ledger for payment-2$/);
    assert.equal((await readPartition(topic)).length, 5);
  },
  TIMEOUT,
);
