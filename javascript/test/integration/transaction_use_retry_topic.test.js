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

// Use case: an exactly-once payment worker calls a service that is down
// now and then for a payment (503), and moves such a payment to a retry
// topic rather than hold up the rest: it writes the payment there, with the
// time it is due, in the same transaction as the results of the others and
// the batch's offsets, and goes on. A retry worker reads the retry topic
// at read_committed. At a payment not yet due it seeks back to it and
// pauses until then, polling on, and it handles the due ones in
// transactions of its own, whose offsets name the first payment not handled
// as the next to read. Both workers crash once mid-batch and start again
// with their transactional.ids: the retry worker never sees the forwards of
// the main worker's aborted batch, and each payment is paid once, the
// retried ones after their due time. consumer_use_retry_later does the same
// without transactions, at least once.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  produce,
  readPartition,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Record */

const it = useCaseTests('retry topic');

const PAYMENTS = 30;
const DELAY_MS = 4000;

/**
 * The payment service: down for every fifth payment at its first try.
 *
 * @param {string} payment
 * @param {number} attempt
 */
function serviceUp(payment, attempt) {
  return !(Number(payment.split('-')[1]) % 5 === 0 && attempt === 0);
}

/**
 * @param {Record} record
 * @param {string} key
 */
function header(record, key) {
  return record.headers.lastHeader(key)?.value()?.toString() ?? '';
}

/** A worker: a consumer and a transactional producer. */
class Worker {
  /** @param {{ group: string, transactionalId: string, input: string, paid: string, retry: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.handled = 0;
    this.crashed = false;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  async crash() {
    await this.producer.flush();
    await this.producer.close({ timeout: 0 });
    await this.consumer.close();
    this.crashed = true;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/** The main worker: pays each payment, or forwards it to the retry topic. */
class MainWorker extends Worker {
  constructor(/** @type {ConstructorParameters<typeof Worker>[0]} */ names) {
    super(names);
    /** forwards in the batch it crashed in */
    this.forwardsLost = 0;
  }

  /** @param {{ crash?: boolean }} [options] */
  async step({ crash = false } = {}) {
    const batch = await this.consumer.poll(100);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    let forwards = 0;
    for (const record of batch) {
      const payment = String(record.value);
      if (serviceUp(payment, 0)) {
        await this.producer.send(new ProducerRecord({ topic: this.names.paid, key: record.key, value: `${payment}:paid` }));
      } else {
        const due = String(Date.now() + DELAY_MS);
        await this.producer.send(
          new ProducerRecord({
            topic: this.names.retry,
            partition: null,
            timestamp: null,
            key: record.key,
            value: payment,
            headers: [
              ['attempt', Buffer.from('1')],
              ['due', Buffer.from(due)],
            ],
          }),
        );
        forwards++;
      }
    }
    if (crash) {
      this.forwardsLost = forwards;
      await this.crash();
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.handled += batch.count();
  }
}

/** The retry worker: pays each forwarded payment once it is due. */
class RetryWorker extends Worker {
  constructor(/** @type {ConstructorParameters<typeof Worker>[0]} */ names) {
    super(names);
    this.resumeAt = /** @type {number | null} */ (null);
    this.pauses = 0;
  }

  /** @param {{ crash?: boolean }} [options] */
  async step({ crash = false } = {}) {
    if (this.resumeAt !== null && Date.now() >= this.resumeAt) {
      await this.consumer.resume(this.consumer.paused());
      this.resumeAt = null;
    }
    const batch = await this.consumer.poll(100);
    if (batch.isEmpty()) return;
    /** @type {Record[]} */
    const due = [];
    /** @type {Record | null} */
    let notDue = null;
    for (const record of batch) {
      if (Date.now() < Number(header(record, 'due'))) {
        notDue = record;
        break;
      }
      due.push(record);
    }
    if (notDue !== null) {
      // Not yet: this payment and those after it come again on resume.
      const partition = tp(notDue.topic, notDue.partition);
      await this.consumer.seek({ partition, offset: notDue.offset });
      await this.consumer.pause([partition]);
      this.resumeAt = Number(header(notDue, 'due'));
      this.pauses++;
    }
    if (due.length === 0) return;
    await this.producer.beginTransaction();
    for (const record of due) {
      assert.ok(serviceUp(String(record.value), Number(header(record, 'attempt'))));
      await this.producer.send(
        new ProducerRecord({ topic: this.names.paid, key: record.key, value: `${record.value}:paid:retried:due ${header(record, 'due')}` }),
      );
    }
    if (crash) {
      await this.crash();
      return;
    }
    const offsets =
      notDue === null
        ? batch.nextOffsets()
        : new TopicPartitionMap([[tp(notDue.topic, notDue.partition), new OffsetAndMetadata(notDue.offset)]]);
    await this.producer.sendOffsetsToTransaction({ offsets, groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.handled += due.length;
  }
}

it(
  'payments the service turns away for now go to a retry topic in the same transaction, and a retry worker pays them when due; both workers crash once mid-batch: each payment paid once, the retried ones after their due time',
  async () => {
    const input = await newTopic('payments');
    const paid = await newTopic('payments-paid');
    const retry = await newTopic('payments-retry');
    await produce(input, values('payment', PAYMENTS));
    const main = { group: freshName('main'), transactionalId: freshName('main'), input, paid, retry };
    const later = { group: freshName('retry'), transactionalId: freshName('retry'), input: retry, paid, retry };
    const retried = Array.from({ length: PAYMENTS }, (_, i) => `payment-${i}`).filter((payment) => !serviceUp(payment, 0));

    let mainWorker = new MainWorker(main);
    let retryWorker = new RetryWorker(later);
    await mainWorker.start();
    await retryWorker.start();
    const deadline = Date.now() + DEADLINE_MS;
    // The main worker commits a batch and dies in the next.
    while (mainWorker.handled === 0) {
      assert.ok(Date.now() < deadline, `a main batch within ${DEADLINE_MS / 1000} s`);
      await mainWorker.step();
    }
    while (!mainWorker.crashed) {
      assert.ok(Date.now() < deadline, `a main batch to crash in within ${DEADLINE_MS / 1000} s`);
      await mainWorker.step({ crash: true });
    }
    const crashedMain = mainWorker;
    const mainDone = mainWorker.handled;
    mainWorker = new MainWorker(main);
    await mainWorker.start();
    // The retry worker dies in its first batch of due payments.
    while (!retryWorker.crashed) {
      assert.ok(Date.now() < deadline, `a retry batch to crash in within ${DEADLINE_MS / 1000} s`);
      await mainWorker.step();
      await retryWorker.step({ crash: true });
    }
    const crashedRetry = retryWorker;
    retryWorker = new RetryWorker(later);
    await retryWorker.start();
    try {
      while (mainDone + mainWorker.handled < PAYMENTS || retryWorker.handled < retried.length) {
        assert.ok(Date.now() < deadline, `every payment paid within ${DEADLINE_MS / 1000} s`);
        await mainWorker.step();
        await retryWorker.step();
      }
    } finally {
      await mainWorker.close();
      await retryWorker.close();
    }

    const results = await readTopic(paid, 'read_committed', PAYMENTS);
    const payments = results.map((record) => String(record.value).split(':')[0]);
    assert.deepEqual(
      [...payments].sort(),
      values('payment', PAYMENTS)
        .map(({ value }) => value)
        .sort(),
      'each payment paid once',
    );
    const late = results.filter((record) => String(record.value).includes(':retried:'));
    assert.deepEqual(late.map((record) => String(record.value).split(':')[0]).sort(), [...retried].sort(), 'the retried payments');
    for (const record of late) {
      const due = BigInt(String(record.value).split('due ')[1]);
      assert.ok(record.timestamp >= due, `${record.value} paid at ${record.timestamp}, not before it was due`);
    }
    const forwards = (await readPartition(retry)).length;
    const pauses = crashedRetry.pauses + retryWorker.pauses;
    console.log(
      `${retried.length} payments retried; the retry topic holds ${forwards} forwards, ${crashedMain.forwardsLost} of them from the main worker's aborted batch; the retry workers paused ${pauses} times for payments not yet due`,
    );
    assert.ok(pauses > 0, 'the retry workers waited for payments not yet due');
    assert.equal(forwards, retried.length + crashedMain.forwardsLost, "the aborted batch's forwards are in the log, unread");
  },
  TIMEOUT,
);
