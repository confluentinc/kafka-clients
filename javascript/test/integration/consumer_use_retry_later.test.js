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

// Use case: a record's handling fails for now, say the payment service
// answers 503, and the application tries it again later instead of giving up
// or holding everything. Two common ways:
//
// - A retry topic. The application writes the record to it with the time it
//   is due, commits, and goes on with the main topic at once. A second
//   consumer reads the retry topic; at a record not yet due it seeks back to
//   it and pauses that partition until it is due, polling on meanwhile so
//   the group keeps it. A record that fails again goes to a dead-letter topic.
// - In place, when order within a partition matters. The application seeks
//   back to the record and pauses that partition alone for a backoff; the
//   other partitions go on, and the record is tried again on resume.

const assert = require('node:assert/strict');

const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */

const it = useCaseTests('retry later');

/**
 * The text of `record`'s last header `key`, or null.
 *
 * @param {StringRecord} record
 * @param {string} key
 */
function header(record, key) {
  return record.headers.lastHeader(key)?.value()?.toString() ?? null;
}

it(
  'a record that fails for now goes to a retry topic with the time it is due and the main topic goes on at once; the retry consumer pauses until it is due; a record that fails again goes to the dead-letter topic',
  async () => {
    const main = await newTopic('payments');
    const retry = await newTopic('payments-retry');
    const dead = await newTopic('payments-dlq');
    await produce(main, values('pay', 6));
    const group = freshName('group');
    const DELAY_MS = 2000;
    /** @type {Map<string, number>} how often the payment service was called for each record */
    const calls = new Map();
    /** The payment service: pay-2 fails the first time, pay-4 every time. */
    const pay = (/** @type {string} */ value) => {
      const call = (calls.get(value) ?? 0) + 1;
      calls.set(value, call);
      if (value === 'pay-4' || (value === 'pay-2' && call === 1)) throw new Error(`503 Service Unavailable: ${value}`);
    };
    /** @type {{ value: string, at: number, attempt: number }[]} */
    const paid = [];
    /** @type {{ value: string, due: number }[]} what went to the retry topic */
    const retried = [];
    let pauses = 0;

    const producer = new KafkaProducer({ configs: { ...clientConfigs(), acks: 'all' } });
    try {
      /**
       * Writes `record` to `topic` with `headers` and waits for the broker's
       * acknowledgement, so a commit after it loses nothing.
       *
       * @param {string} topic
       * @param {StringRecord} record
       * @param {Record<string, string>} headers
       */
      const forward = async (topic, record, headers) => {
        const future = await producer.send(
          new ProducerRecord({
            topic,
            partition: null,
            key: null,
            value: Buffer.from(String(record.value)),
            headers: Object.entries(headers).map(([key, text]) => [key, Buffer.from(text)]),
          }),
        );
        await producer.flush();
        await future.get();
      };

      const mainConsumer = stringConsumer(appConfigs(group));
      const retryConsumer = stringConsumer(appConfigs(`${group}-retry`));
      await mainConsumer.subscribe([main]);
      await retryConsumer.subscribe([retry]);
      /** @type {number | null} when the paused retry partition is due */
      let resumeAt = null;
      const deadline = Date.now() + DEADLINE_MS;
      while (paid.length < 5 || calls.get('pay-4') !== 2) {
        assert.ok(Date.now() < deadline, `not done within ${DEADLINE_MS / 1000} s; paid ${paid.map((p) => p.value).join(', ')}`);

        for (const record of await mainConsumer.poll(100)) {
          try {
            pay(String(record.value));
            paid.push({ value: String(record.value), at: Date.now(), attempt: 1 });
          } catch (error) {
            const due = Date.now() + DELAY_MS;
            await forward(retry, record, { attempt: '1', due: String(due), error: String(error) });
            retried.push({ value: String(record.value), due });
          }
        }
        await mainConsumer.commitSync();

        if (resumeAt !== null && Date.now() >= resumeAt) {
          await retryConsumer.resume(retryConsumer.paused());
          resumeAt = null;
        }
        for (const record of await retryConsumer.poll(100)) {
          const due = Number(header(record, 'due'));
          if (Date.now() < due) {
            // Not yet: this record and those after it come again on resume.
            const partition = tp(record.topic, record.partition);
            await retryConsumer.seek({ partition, offset: record.offset });
            await retryConsumer.pause([partition]);
            resumeAt = due;
            pauses++;
            break;
          }
          const attempt = Number(header(record, 'attempt')) + 1;
          try {
            pay(String(record.value));
            paid.push({ value: String(record.value), at: Date.now(), attempt });
          } catch (error) {
            await forward(dead, record, { attempt: String(attempt), error: String(error) });
          }
        }
        await retryConsumer.commitSync();
      }
    } finally {
      await producer.close();
    }

    assert.deepEqual(
      paid.map((p) => `${p.value} (attempt ${p.attempt})`),
      ['pay-0', 'pay-1', 'pay-3', 'pay-5'].map((v) => `${v} (attempt 1)`).concat(['pay-2 (attempt 2)']),
      'the main topic did not wait for the retry',
    );
    assert.deepEqual(
      retried.map((r) => r.value),
      ['pay-2', 'pay-4'],
    );
    const retriedPay2 = /** @type {{ due: number }} */ (retried[0]);
    const paidPay2 = /** @type {{ at: number }} */ (paid[4]);
    assert.ok(paidPay2.at >= retriedPay2.due, `pay-2 retried ${retriedPay2.due - paidPay2.at} ms before it was due`);
    assert.ok(pauses >= 1, 'the retry consumer paused until the record was due');
    assert.equal(calls.get('pay-2'), 2);
    assert.equal(calls.get('pay-4'), 2, 'one try in the main topic, one in the retry topic');
    assert.equal(await committedOffset(group, tp(main)), 6n);
    assert.equal(await committedOffset(`${group}-retry`, tp(retry)), 2n);

    const reader = stringConsumer({ ...clientConfigs(), 'group.protocol': 'consumer', 'auto.offset.reset': 'earliest' });
    await reader.assign([tp(dead)]);
    const letters = [...(await nextBatch(reader))];
    assert.deepEqual(
      letters.map((record) => [record.value, header(record, 'attempt'), header(record, 'error')]),
      [['pay-4', '2', 'Error: 503 Service Unavailable: pay-4']],
      'the dead letter, with its attempts and the last error',
    );
  },
  TIMEOUT,
);

it(
  'a record that fails for now is retried in place after a backoff, keeping its partition in order: the application seeks back and pauses that partition alone; the other partition goes on, and the group keeps the member',
  async () => {
    const topic = await newTopic('orders', 2);
    await produce(topic, [...values('p0', 4, 0), ...values('p1', 4, 1)]);
    const group = freshName('group');
    const BACKOFF_MS = [500, 1000];
    let failures = 0;
    /** @type {string[]} `partition:value`, in the order handled */
    const handled = [];
    /** @type {string[]} */
    const events = [];
    /** @type {Map<number, number>} each paused partition and when it is due */
    const pausedUntil = new Map();
    /** @type {number[]} when each failure happened */
    const failedAt = [];
    let succeededAt = 0;

    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 2 }));
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => {
          for (const partition of partitions) events.push(`assigned ${partition.partition}`);
        },
        onPartitionsRevoked: ({ partitions }) => {
          for (const partition of partitions) events.push(`revoked ${partition.partition}`);
        },
      },
    });
    const deadline = Date.now() + DEADLINE_MS;
    while (handled.length < 8) {
      assert.ok(Date.now() < deadline, `not done within ${DEADLINE_MS / 1000} s; handled ${handled.join(', ')}`);
      for (const [partition, until] of pausedUntil) {
        if (Date.now() < until) continue;
        await consumer.resume([tp(topic, partition)]);
        pausedUntil.delete(partition);
      }
      const records = await consumer.poll(100);
      for (const partition of records.partitions()) {
        for (const record of records.records(partition)) {
          // The order service is down for p0-1's first two tries.
          if (record.value === 'p0-1' && failures < BACKOFF_MS.length) {
            await consumer.seek({ partition, offset: record.offset });
            await consumer.pause([partition]);
            pausedUntil.set(record.partition, Date.now() + /** @type {number} */ (BACKOFF_MS[failures]));
            failedAt.push(Date.now());
            failures++;
            break; // the rest of this partition's batch comes again after the backoff
          }
          if (record.value === 'p0-1') succeededAt = Date.now();
          handled.push(`${record.partition}:${record.value}`);
        }
      }
      await consumer.commitSync();
    }

    assert.deepEqual(
      handled.filter((entry) => entry.startsWith('0:')),
      ['0:p0-0', '0:p0-1', '0:p0-2', '0:p0-3'],
      'partition 0 in order, each record once',
    );
    assert.deepEqual(
      handled.filter((entry) => entry.startsWith('1:')),
      ['1:p1-0', '1:p1-1', '1:p1-2', '1:p1-3'],
    );
    assert.ok(handled.indexOf('1:p1-3') < handled.indexOf('0:p0-1'), `partition 1 did not wait for partition 0: ${handled.join(', ')}`);
    assert.equal(failedAt.length, 2);
    const firstFailure = /** @type {number} */ (failedAt[0]);
    assert.ok(succeededAt - firstFailure >= 1500, `retried after ${succeededAt - firstFailure} ms, before both backoffs`);
    assert.deepEqual(events.sort(), ['assigned 0', 'assigned 1'], 'no rebalance: the member stayed in the group');
    assert.equal(consumer.paused().size, 0);
    assert.equal(await committedOffset(group, tp(topic, 0)), 4n);
    assert.equal(await committedOffset(group, tp(topic, 1)), 4n);
  },
  TIMEOUT,
);
