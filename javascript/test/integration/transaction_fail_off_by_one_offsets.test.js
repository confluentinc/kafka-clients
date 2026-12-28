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

// Failure: an exactly-once application builds the offsets it sends with each
// transaction by hand, from the offset of the last record it handled, not
// the offset of the next record to read, as sendOffsetsToTransaction() asks.
// Nothing shows while it runs, for the consumer goes on from its own
// position; but after a restart, or a rebalance, the group starts at the
// last record handled, which the application handles again, and whose result
// is committed a second time: each transaction is exactly-once, yet the
// output has a duplicate at each restart. The offset + 1 of the last record,
// or the batch's nextOffsets(), commits each result once.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('off-by-one offsets');

/** @typedef {'the last offset' | 'the last offset + 1' | 'nextOffsets()'} Progress */

/**
 * The offsets to send with `batch`'s transaction, as `progress` tells.
 *
 * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} batch
 * @param {Progress} progress
 */
function offsetsFor(batch, progress) {
  if (progress === 'nextOffsets()') return batch.nextOffsets();
  /** @type {TopicPartitionMap<OffsetAndMetadata>} */
  const offsets = new TopicPartitionMap();
  for (const partition of batch.partitions()) {
    const last = batch.records(partition).at(-1);
    assert.ok(last);
    offsets.set(partition, new OffsetAndMetadata(progress === 'the last offset' ? last.offset : last.offset + 1n));
  }
  return offsets;
}

/**
 * Runs the billing application, which turns each order into an invoice, in
 * batches of up to 5 orders, a transaction to each, until it has handled the
 * order at `lastOffset`, then stops it.
 *
 * @param {{ input: string, output: string, group: string, transactionalId: string }} names
 * @param {Progress} progress
 * @param {bigint} lastOffset
 */
async function runBilling(names, progress, lastOffset) {
  const consumer = stringConsumer(appConfigs(names.group, { 'isolation.level': 'read_committed', 'max.poll.records': 5 }));
  const producer = transactionalProducer({ 'transactional.id': names.transactionalId });
  try {
    await producer.initTransactions();
    await consumer.subscribe([names.input]);
    for (;;) {
      const batch = await nextBatch(consumer);
      await producer.beginTransaction();
      for (const record of batch)
        await producer.send(new ProducerRecord({ topic: names.output, partition: 0, key: null, value: `invoice for ${record.value}` }));
      await producer.sendOffsetsToTransaction({ offsets: offsetsFor(batch, progress), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      if ([...batch].some((record) => record.offset === lastOffset)) return;
    }
  } finally {
    await consumer.close();
    await producer.close();
  }
}

/**
 * Runs the billing application over 10 orders, then restarts it for 5 more;
 * the invoices at read_committed and the group's committed offset.
 *
 * @param {Progress} progress
 */
async function billWithRestart(progress) {
  const input = await newTopic('orders');
  const names = { input, output: await newTopic('invoices'), group: freshName('billing'), transactionalId: freshName('billing') };
  await produce(input, values('order', 10));
  await runBilling(names, progress, 9n);
  await produce(input, values('order', 15).slice(10));
  await runBilling(names, progress, 14n);
  const invoices = await readTopic(names.output, 'read_committed', 15);
  return { invoices: invoices.map((record) => record.value), committed: await committedOffset(names.group, tp(input)) };
}

const INVOICES = values('order', 15).map((order) => `invoice for ${order.value}`);

it(
  'offsets sent as the offset of the last record handled: after the restart the application handles that order again, and its invoice is committed twice',
  async () => {
    const { invoices, committed } = await billWithRestart('the last offset');
    assert.deepEqual(invoices, [...INVOICES.slice(0, 10), 'invoice for order-9', ...INVOICES.slice(10)]);
    assert.equal(committed, 14n, 'the last order handled, not the next to read');
  },
  TIMEOUT,
);

it(
  'offsets sent as the offset + 1 of the last record handled, or as the batch nextOffsets(): each invoice once across the restart',
  async () => {
    for (const progress of /** @type {const} */ (['the last offset + 1', 'nextOffsets()'])) {
      const { invoices, committed } = await billWithRestart(progress);
      assert.deepEqual(invoices, INVOICES, progress);
      assert.equal(committed, 15n, progress);
    }
  },
  TIMEOUT,
);
