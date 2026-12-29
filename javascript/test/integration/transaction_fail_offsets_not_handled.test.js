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

// Failure: an exactly-once application keeps each transaction short. A slow
// service takes 150 ms a record, so once a second is spent, the application
// commits what it has done and leaves the rest of the batch for later. But
// it sends the batch's nextOffsets(), the offsets after the whole batch: the
// transaction marks the records it never handled as done, and the next poll
// goes on after them. They are skipped for good, with no error. The fix: send
// the offset of the first record not handled, and seek back to it, so that
// the next poll returns it again: each record is handled once.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Record */

const it = useCaseTests('offsets of records not handled');

const ORDERS = 30;
const BUDGET_MS = 1000;
const SERVICE_MS = 150;

/**
 * Runs the application over `input` until its group's offset is at the end:
 * a transaction a batch, closed once the budget is spent. With `fixed`, the
 * transaction's offset is that of the first record not handled, and the
 * consumer seeks back to it; else, the batch's nextOffsets().
 *
 * @param {{ group: string, input: string, output: string }} names
 * @param {{ fixed: boolean }} options
 */
async function run(names, { fixed }) {
  const consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
  const producer = transactionalProducer();
  await producer.initTransactions();
  await consumer.subscribe([names.input]);
  const handled = [];
  let leftOver = 0;
  let position = 0n;
  const deadline = Date.now() + DEADLINE_MS;
  try {
    while (position < BigInt(ORDERS)) {
      assert.ok(Date.now() < deadline, `every order within ${DEADLINE_MS / 1000} s`);
      const batch = await consumer.poll(200);
      if (batch.isEmpty()) continue;
      await producer.beginTransaction();
      const started = Date.now();
      /** @type {Record | null} */
      let notHandled = null;
      for (const record of batch) {
        if (Date.now() - started >= BUDGET_MS) {
          notHandled = record;
          break;
        }
        await sleep(SERVICE_MS);
        await producer.send(new ProducerRecord({ topic: names.output, key: record.key, value: `${record.value}-done` }));
        handled.push(String(record.value));
      }
      if (notHandled !== null) leftOver += batch.count() - [...batch].indexOf(notHandled);
      let offsets = batch.nextOffsets();
      if (fixed && notHandled !== null) {
        const partition = tp(notHandled.topic, notHandled.partition);
        offsets = new TopicPartitionMap([[partition, new OffsetAndMetadata(notHandled.offset)]]);
        await consumer.seek({ partition, offset: notHandled.offset });
      }
      await producer.sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      position = [...offsets.values()][0]?.offset ?? position;
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
  return { handled, leftOver };
}

it(
  "a transaction closed once a time budget is spent, with the whole batch's nextOffsets(): the records left for later are skipped for good, with no error",
  async () => {
    const input = await newTopic('orders');
    const output = await newTopic('orders-done');
    await produce(input, values('order', ORDERS));
    const names = { group: freshName('group'), input, output };

    const { handled, leftOver } = await run(names, { fixed: false });
    const results = await readTopic(output, 'read_committed', handled.length);
    const skipped = values('order', ORDERS)
      .map(({ value }) => String(value))
      .filter((order) => !handled.includes(order));
    console.log(`${handled.length} of ${ORDERS} orders handled, ${leftOver} left for later and skipped: ${skipped.join(', ')}`);
    assert.ok(skipped.length > 0, 'records were left for later');
    assert.equal(skipped.length, leftOver, 'every record left for later is skipped');
    assert.deepEqual(
      results.map((record) => record.value),
      handled.map((order) => `${order}-done`),
    );
    assert.equal(
      await committedOffset(names.group, tp(input)),
      BigInt(ORDERS),
      "the group's offset is at the end: nothing brings them back",
    );
  },
  TIMEOUT,
);

it('the fix: the offset of the first record not handled, and a seek back to it: each record handled once', async () => {
  const input = await newTopic('orders');
  const output = await newTopic('orders-done');
  await produce(input, values('order', ORDERS));
  const names = { group: freshName('group'), input, output };

  const { handled, leftOver } = await run(names, { fixed: true });
  console.log(`${leftOver} records left for later, all handled in a later transaction`);
  assert.ok(leftOver > 0, 'records were left for later');
  assert.deepEqual(
    (await readTopic(output, 'read_committed', ORDERS)).map((record) => record.value),
    values('order', ORDERS).map(({ value }) => `${value}-done`),
    'each record once, in order',
  );
  assert.equal(handled.length, ORDERS);
});
