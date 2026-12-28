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

// Failure: the application calls the producer at the wrong time. It sends
// after close(), as a request that arrives during shutdown does; it makes
// transaction calls out of order; it calls flush() or close() inside a send
// callback. Each answers as Java's does, with Java's message: an outcome
// probe ran the same steps on Java's producer, 4.4. One of Java's answers is
// a trap: a transactional send() refused before initTransactions() or
// beginTransaction() has already put its record in the buffer, and the
// record goes out with the next transaction, so an application that sends it
// again writes it twice.

const assert = require('node:assert/strict');

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  readPartition,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('producer misuse');

/**
 * The keys a read_committed reader of `topic`'s partition 0 sees, read until
 * it has `count`.
 *
 * @param {string} topic
 * @param {number} count
 */
async function readCommittedKeys(topic, count) {
  const reader = stringConsumer(appConfigs(freshName('auditor'), { 'isolation.level': 'read_committed' }));
  await reader.assign([tp(topic)]);
  /** @type {(string | null)[]} */
  const keys = [];
  await pollUntil(
    reader,
    () => keys.length >= count,
    ({ key }) => void keys.push(key),
    `${count} committed records`,
  );
  return keys;
}

it(
  "calls on a closed producer, as during shutdown: send() rejects with Java's IllegalStateError and calls no callback; flush(), partitionsFor() and metrics() still answer, and a second close() resolves, as Java's do",
  async () => {
    const topic = await newTopic('requests');
    const producer = stringProducer(clientConfigs());
    await (await producer.send(new ProducerRecord({ topic, key: 'before-close', value: '{}' }))).get();
    await producer.close();

    /** @type {unknown[]} */
    const callbacks = [];
    await assert.rejects(
      producer.send({
        record: new ProducerRecord({ topic, key: 'after-close', value: '{}' }),
        callback: ({ exception }) => void callbacks.push(exception),
      }),
      (e) => e instanceof IllegalStateError && e.message === 'Cannot perform operation after producer has been closed',
    );
    await producer.flush();
    assert.equal((await producer.partitionsFor(topic)).length, 1);
    assert.ok(producer.metrics().size > 0);
    await producer.close();
    assert.deepEqual(callbacks, []);
    assert.deepEqual(
      (await readPartition(topic)).map(({ key }) => key),
      ['before-close'],
    );
  },
  TIMEOUT,
);

it(
  "transaction calls out of order fail with Java's IllegalStateError messages; a send() refused before initTransactions() or beginTransaction() keeps its record, which goes out with the next transaction, as Java's does",
  async () => {
    const topic = await newTopic('ledger');
    const plain = stringProducer(clientConfigs());
    await assert.rejects(
      plain.initTransactions(),
      (e) => e instanceof IllegalStateError && e.message === 'Transactional method invoked on a non-transactional producer.',
    );
    await assert.rejects(
      plain.beginTransaction(),
      (e) => e instanceof IllegalStateError && e.message === 'Transactional method invoked on a non-transactional producer.',
    );

    const transactionalId = freshName('ledger-writer');
    const producer = stringProducer({ ...clientConfigs(), 'transactional.id': transactionalId });
    /** @type {[string, unknown][]} */
    const callbacks = [];
    /** @param {string} key */
    const send = (key) =>
      producer.send({
        record: new ProducerRecord({ topic, key, value: '{}' }),
        callback: ({ exception }) => void callbacks.push([key, exception]),
      });
    /** @param {string} from @param {string} to */
    const invalid = (from, to) => (/** @type {unknown} */ e) =>
      e instanceof IllegalStateError &&
      e.message === `TransactionalId ${transactionalId}: Invalid transition attempted from state ${from} to state ${to}`;

    await assert.rejects(
      send('before-init'),
      (e) =>
        e instanceof IllegalStateError &&
        e.message === `Cannot add partition ${topic}-0 to transaction before completing a call to initTransactions`,
    );
    await assert.rejects(producer.beginTransaction(), invalid('UNINITIALIZED', 'IN_TRANSACTION'));
    await assert.rejects(producer.commitTransaction(), invalid('UNINITIALIZED', 'COMMITTING_TRANSACTION'));
    await producer.initTransactions();
    await assert.rejects(
      send('before-begin'),
      // Java's message, with its two spaces.
      (e) => e instanceof IllegalStateError && e.message === `Cannot add partition ${topic}-0 to transaction while in state  READY`,
    );
    await assert.rejects(producer.commitTransaction(), invalid('READY', 'COMMITTING_TRANSACTION'));
    await assert.rejects(producer.abortTransaction(), invalid('READY', 'ABORTING_TRANSACTION'));
    await assert.rejects(producer.initTransactions(), invalid('READY', 'INITIALIZING'));
    await producer.beginTransaction();
    await assert.rejects(producer.beginTransaction(), invalid('IN_TRANSACTION', 'IN_TRANSACTION'));
    await (await send('in-transaction')).get();
    await producer.commitTransaction();

    assert.deepEqual(
      await readCommittedKeys(topic, 3),
      ['before-init', 'before-begin', 'in-transaction'],
      'the two refused records went out with the transaction',
    );
    assert.deepEqual(callbacks, [
      ['before-init', null],
      ['before-begin', null],
      ['in-transaction', null],
    ]);
  },
  TIMEOUT,
);

it(
  'flush() and close() inside a send callback: flush() rejects with Java\'s KafkaError; close() closes at once, as close({ timeout: 0 }) with Java\'s warning, and the record still waiting fails with "Producer is closed forcefully."',
  async () => {
    const topic = await newTopic('orders');
    /** @type {string[]} */
    const warnings = [];
    /** @param {Error} warning */
    const onWarning = (warning) => void (warning.name === 'Warning' && warnings.push(warning.message));
    process.on('warning', onWarning);
    try {
      const flusher = stringProducer(clientConfigs());
      /** @type {Promise<void> | undefined} */
      let flushed;
      await (
        await flusher.send({
          record: new ProducerRecord({ topic, key: 'order-0', value: '{}' }),
          callback: () => void (flushed = flusher.flush()),
        })
      ).get();
      await assert.rejects(
        /** @type {Promise<void>} */ (flushed),
        (e) =>
          e instanceof KafkaError &&
          e.message === 'KafkaProducer.flush() invocation inside a callback is not permitted because it may lead to deadlock.',
      );

      // The callback sends an audit record for the order and then stops the
      // application; the audit record still lingers in the buffer.
      const closer = stringProducer({ ...clientConfigs(), 'linger.ms': 1000 });
      /** @type {[string, unknown][]} */
      const outcomes = [];
      /** @type {Promise<unknown> | undefined} */
      let audit;
      /** @type {Promise<number> | undefined} */
      let closed;
      await closer.send({
        record: new ProducerRecord({ topic, key: 'order-1', value: '{}' }),
        callback: ({ exception }) => {
          outcomes.push(['order-1', exception]);
          audit = closer.send({
            record: new ProducerRecord({ topic, key: 'audit-order-1', value: '{}' }),
            callback: ({ exception: failure }) => void outcomes.push(['audit-order-1', failure]),
          });
          const start = Date.now();
          closed = closer.close().then(() => Date.now() - start);
        },
      });
      await new Promise((resolve) => setTimeout(resolve, 1500));
      assert.ok(closed !== undefined && audit !== undefined, 'the callback ran');
      assert.ok((await closed) < 500, `close() in the callback resolved after ${await closed} ms`);
      await audit;
      assert.deepEqual(
        outcomes.map(([key, exception]) => [
          key,
          exception === null ? null : `${/** @type {Error} */ (exception).constructor.name}: ${/** @type {Error} */ (exception).message}`,
        ]),
        [
          ['order-1', null],
          ['audit-order-1', 'KafkaError: Producer is closed forcefully.'],
        ],
      );
      assert.deepEqual(warnings, [
        'Overriding close timeout 9223372036854775807 ms to 0 ms in order to prevent useless blocking due to self-join. This means you have incorrectly invoked close with a non-zero timeout from the producer call-back.',
      ]);
      await assert.rejects(
        closer.send(new ProducerRecord({ topic, key: 'order-2', value: '{}' })),
        (e) => e instanceof IllegalStateError && e.message === 'Cannot perform operation after producer has been closed',
      );
      assert.deepEqual(
        (await readPartition(topic)).map(({ key }) => key),
        ['order-0', 'order-1'],
      );
    } finally {
      process.off('warning', onWarning);
    }
  },
  TIMEOUT,
);
