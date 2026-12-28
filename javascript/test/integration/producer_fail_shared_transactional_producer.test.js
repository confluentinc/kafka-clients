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

// Failure: a web service writes each checkout (the order, then the payment
// once the card is accepted) in a transaction, through one transactional
// producer that every request shares. A producer has one transaction at a
// time. While request A waits on its card check with its transaction open,
// request B's beginTransaction() is refused with IllegalStateError, Java's
// text "TransactionalId <id>: Invalid transition attempted from state
// IN_TRANSACTION to state IN_TRANSACTION". A handler that carries on
// regardless writes into A's transaction, and its commitTransaction()
// commits A's records too: when A's card is then declined, A's
// abortTransaction() is refused, there being no transaction left to abort,
// and readers see the declined order. The fix is a transactional producer
// per request in flight, each with a transactional.id of its own, taken from
// a pool: the two checkouts run at once, the declined one aborts and the
// other commits, and readers see only the accepted checkout.

const assert = require('node:assert/strict');

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  stringConsumer,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} Producer */

const it = useCaseTests('shared transactional producer');

/**
 * A gate a test opens: the card check that waits for it.
 *
 * @returns {{ wait: Promise<void>, open: () => void }}
 */
function gate() {
  /** @type {() => void} */
  let open = () => {};
  const wait = new Promise((resolve) => (open = () => resolve(undefined)));
  return { wait, open };
}

/**
 * The checkout handler: the order, the card check, then the payment and the
 * commit, or the abort when the card is declined.
 *
 * @param {Producer} producer
 * @param {string} topic
 * @param {string} order
 * @param {() => Promise<boolean>} cardAccepted
 */
async function checkout(producer, topic, order, cardAccepted) {
  await producer.beginTransaction();
  await (await producer.send(new ProducerRecord({ topic, key: order, value: `${order}: order` }))).get();
  if (!(await cardAccepted())) {
    await producer.abortTransaction();
    return 'declined';
  }
  await (await producer.send(new ProducerRecord({ topic, key: order, value: `${order}: payment` }))).get();
  await producer.commitTransaction();
  return 'accepted';
}

/**
 * Every record a read_committed reader of `topic` sees, once it has `expected`.
 *
 * @param {string} topic
 * @param {number} expected
 */
async function committed(topic, expected) {
  const reader = stringConsumer(appConfigs(freshName('checkout-reader'), { 'isolation.level': 'read_committed' }));
  await reader.subscribe([topic]);
  /** @type {string[]} */
  const seen = [];
  await pollUntil(
    reader,
    () => seen.length >= expected,
    (record) => void seen.push(String(record.value)),
    `${expected} committed records`,
  );
  await reader.close();
  return seen;
}

it(
  "two checkouts at once on one shared transactional producer: the second's beginTransaction() is refused; carrying on, it commits the first's open transaction, whose card is then declined and cannot be aborted, and readers see the declined order",
  async () => {
    const topic = await newTopic('checkouts');
    const transactionalId = freshName('checkout-service');
    const shared = stringProducer({ ...clientConfigs(), 'transactional.id': transactionalId });
    await shared.initTransactions();

    const atCardCheck = gate();
    const cardCheckA = gate();
    const requestA = checkout(shared, topic, 'order-A', async () => {
      atCardCheck.open();
      await cardCheckA.wait;
      return false; // declined
    });
    requestA.catch(() => {});
    // Request B arrives while A waits on its card check, its order written.
    await atCardCheck.wait;
    await assert.rejects(
      checkout(shared, topic, 'order-B', async () => true),
      (e) => {
        assert.ok(e instanceof IllegalStateError, String(e));
        assert.equal(
          e.message,
          `TransactionalId ${transactionalId}: Invalid transition attempted from state IN_TRANSACTION to state IN_TRANSACTION`,
        );
        return true;
      },
    );

    // A handler that carries on without its own transaction.
    await (await shared.send(new ProducerRecord({ topic, key: 'order-B', value: 'order-B: order' }))).get();
    await (await shared.send(new ProducerRecord({ topic, key: 'order-B', value: 'order-B: payment' }))).get();
    await shared.commitTransaction();

    cardCheckA.open();
    await assert.rejects(requestA, (e) => {
      assert.ok(e instanceof IllegalStateError, String(e));
      assert.equal(
        e.message,
        `TransactionalId ${transactionalId}: Invalid transition attempted from state READY to state ABORTING_TRANSACTION`,
      );
      return true;
    });
    await shared.close();

    assert.deepEqual(
      await committed(topic, 3),
      ['order-A: order', 'order-B: order', 'order-B: payment'],
      'the declined order-A is committed',
    );
  },
  TIMEOUT,
);

it(
  'a pool of transactional producers, one per checkout in flight: both run at once, the declined one aborts, the other commits, and readers see only the accepted checkout',
  async () => {
    const topic = await newTopic('checkouts');
    const service = freshName('checkout-service');
    /** @type {Producer[]} */
    const idle = [];
    for (let i = 0; i < 2; i++) {
      const producer = stringProducer({ ...clientConfigs(), 'transactional.id': `${service}-${i}` });
      await producer.initTransactions();
      idle.push(producer);
    }
    /**
     * Runs a checkout on a producer of the pool, returned after.
     *
     * @param {string} order
     * @param {() => Promise<boolean>} cardAccepted
     */
    const pooled = async (order, cardAccepted) => {
      const producer = idle.pop();
      assert.ok(producer, 'a free producer');
      try {
        return await checkout(producer, topic, order, cardAccepted);
      } finally {
        idle.push(producer);
      }
    };

    const cardCheckA = gate();
    const requestA = pooled('order-A', async () => {
      await cardCheckA.wait;
      return false;
    });
    const requestB = pooled('order-B', async () => true);
    assert.equal(await requestB, 'accepted');
    cardCheckA.open();
    assert.equal(await requestA, 'declined');
    for (const producer of idle) await producer.close();

    assert.deepEqual(await committed(topic, 2), ['order-B: order', 'order-B: payment']);
  },
  TIMEOUT,
);
