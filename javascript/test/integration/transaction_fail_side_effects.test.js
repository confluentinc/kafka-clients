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

// Failure: an exactly-once application does more than write to Kafka: for
// each payment it reads it charges a card through a payment service, then
// writes a "charged" event in the transaction. A transaction covers only
// Kafka: when one is aborted, here because the payment service times out
// partway through a batch, the batch is read again and its charges made
// again, though the events are written once. Every payment before the
// timeout in the batch is charged twice. The fix is to make the side effect
// idempotent, keyed by what identifies the payment: the service takes an
// idempotency key, the input record's topic, partition and offset, and
// charges each key once, however often the batch is done.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('side effects in a transaction');

/** A payment service that times out once, on the payment `failOn`. */
class PaymentService {
  /** @param {string} failOn */
  constructor(failOn) {
    this.failOn = failOn;
    /** @type {string[]} the card charges made, one entry each */
    this.charges = [];
    /** @type {Set<string>} the idempotency keys seen */
    this.keys = new Set();
  }

  /**
   * Charges `payment`; with `idempotencyKey`, once per key.
   *
   * @param {string} payment
   * @param {string} [idempotencyKey]
   */
  async charge(payment, idempotencyKey) {
    if (payment === this.failOn) {
      this.failOn = '';
      throw new Error('payment service timed out');
    }
    if (idempotencyKey !== undefined) {
      if (this.keys.has(idempotencyKey)) return;
      this.keys.add(idempotencyKey);
    }
    this.charges.push(payment);
  }
}

/**
 * Runs the application over ten payments, 5 a batch, the payment service
 * timing out on payment-7 once; with `idempotent`, each charge carries the
 * record's position as its idempotency key. The charges made and the events
 * at read_committed.
 *
 * @param {boolean} idempotent
 */
async function run(idempotent) {
  const input = await newTopic('payments');
  const output = await newTopic('charged');
  await produce(
    input,
    Array.from({ length: 10 }, (_, i) => ({ key: `payment-${i}`, value: String(10 + i) })),
  );
  const service = new PaymentService('payment-7');
  const consumer = stringConsumer(appConfigs(freshName('billing'), { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
  const producer = transactionalProducer();
  let done = 0;
  let aborted = 0;
  try {
    await producer.initTransactions();
    await consumer.subscribe([input]);
    while (done < 10) {
      const batch = await nextBatch(consumer);
      await producer.beginTransaction();
      try {
        for (const record of batch) {
          const payment = String(record.key);
          await service.charge(payment, idempotent ? `${record.topic}-${record.partition}@${record.offset}` : undefined);
          await producer.send(new ProducerRecord({ topic: output, partition: 0, key: payment, value: `charged ${record.value}` }));
        }
        await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
        done += batch.count();
      } catch {
        aborted++;
        await producer.abortTransaction();
        const [partition] = batch.partitions();
        const first = partition && batch.records(partition)[0];
        assert.ok(partition && first);
        await consumer.seek({ partition, offset: first.offset });
      }
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  assert.equal(aborted, 1);
  return { charges: service.charges, events: (await readTopic(output, 'read_committed', 10)).map((record) => record.key) };
}

const PAYMENTS = Array.from({ length: 10 }, (_, i) => `payment-${i}`);

it(
  'a batch aborted when the payment service times out on payment-7 is done again: each charged event is written once, but payment-5 and payment-6 are charged twice',
  async () => {
    const { charges, events } = await run(false);
    assert.deepEqual(events, PAYMENTS);
    assert.deepEqual(charges, [...PAYMENTS.slice(0, 7), ...PAYMENTS.slice(5)]);
  },
  TIMEOUT,
);

it(
  "charges keyed by the record's position, which the service takes as an idempotency key: the same abort and retry charge each payment once",
  async () => {
    const { charges, events } = await run(true);
    assert.deepEqual(events, PAYMENTS);
    assert.deepEqual(charges, PAYMENTS);
  },
  TIMEOUT,
);
