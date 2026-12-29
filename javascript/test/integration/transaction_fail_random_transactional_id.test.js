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

// Failure: an exactly-once application makes a new transactional.id each
// time it starts, from a random UUID or a pod's random name. The group
// still keeps two instances from committing the same batch (it fences by
// group metadata), so no result is doubled, but nothing ends the open
// transaction an instance leaves when it crashes: the coordinator aborts it
// only after its transaction.timeout.ms, a minute by default and 10 s here,
// at its next check (every 10 s by default). Until then readers at
// read_committed stop at its first record, and the results the restarted
// instance commits after it wait unseen. With the same transactional.id at
// each start, one per instance, the restarted instance's initTransactions()
// aborts the leftover transaction at once, and readers see its results as
// it commits them.

const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  nextBatch,
  produce,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('random transactional id');

const TOTAL = 30;
const TRANSACTION_TIMEOUT_MS = 10000;

/** An instance of the application. */
class Instance {
  /**
   * @param {{ group: string, input: string, output: string }} names
   * @param {string} transactionalId
   */
  constructor(names, transactionalId) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': transactionalId, 'transaction.timeout.ms': TRANSACTION_TIMEOUT_MS });
    this.done = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  /**
   * Handles the next batch; with `crash`, the instance dies once the batch's
   * results are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    for (const record of batch)
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `${record.value}-done` }));
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * An instance crashes with a transaction open and is started again, with
 * the transactional.id `nextId()` gives; a reader at read_committed reads
 * the output meanwhile. Returns what the reader has when the restarted
 * instance has committed every result, and how long it then waits for them.
 *
 * @param {() => string} nextId
 */
async function crashAndRestart(nextId) {
  const names = { group: freshName('group'), input: await newTopic('orders'), output: await newTopic('orders-done') };
  await produce(names.input, values('order', TOTAL));
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  await reader.assign([tp(names.output)]);
  /** @type {string[]} */
  const seen = [];
  /** When the reader had every result. */
  let allAt = 0;
  /** @param {number} ms */
  const read = async (ms) => {
    const until = Date.now() + ms;
    while (Date.now() < until) {
      for (const record of await reader.poll(100)) seen.push(String(record.value));
      if (allAt === 0 && seen.length >= TOTAL) allAt = Date.now();
    }
  };

  const crashed = new Instance(names, nextId());
  await crashed.start();
  await crashed.step();
  await crashed.step({ crash: true });

  const restarted = new Instance(names, nextId());
  try {
    await restarted.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (crashed.done + restarted.done < TOTAL) {
      assert.ok(Date.now() < deadline, `every order handled within ${DEADLINE_MS / 1000} s`);
      await restarted.step();
    }
  } finally {
    await restarted.close();
  }
  const committedAt = Date.now();
  await read(1000);
  const seenAtCommit = seen.length;
  const deadline = Date.now() + DEADLINE_MS;
  while (seen.length < TOTAL) {
    assert.ok(Date.now() < deadline, `every result read within ${DEADLINE_MS / 1000} s`);
    await read(100);
  }
  const waitMs = allAt - committedAt;
  await read(1000);
  await reader.close();
  assert.deepEqual(
    seen,
    values('order', TOTAL).map(({ value }) => `${value}-done`),
    'each result once, in order',
  );
  return { seenAtCommit, waitMs };
}

it(
  "a new random transactional.id at each start: the crashed instance's open transaction holds readers at read_committed until the coordinator times it out, the restarted instance's results waiting unseen; with the same transactional.id the restart aborts it at once",
  async () => {
    const app = freshName('orders-app');
    const random = await crashAndRestart(() => `${app}-${randomUUID()}`);
    const stable = await crashAndRestart(() => `${app}-0`);
    console.log(
      `random transactional.id: readers had ${random.seenAtCommit} of ${TOTAL} results at the restarted instance's last commit and waited ${random.waitMs} ms more; ` +
        `the same transactional.id: ${stable.seenAtCommit}, ${stable.waitMs} ms`,
    );
    assert.equal(random.seenAtCommit, 10, 'readers stop at the open transaction, after the first batch');
    assert.ok(random.waitMs > 3000, `readers waited ${random.waitMs} ms for the coordinator to time the transaction out`);
    assert.equal(stable.seenAtCommit, TOTAL, 'readers see every result as it is committed');
  },
  TIMEOUT,
);
