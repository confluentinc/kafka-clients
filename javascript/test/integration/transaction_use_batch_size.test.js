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

// Use case: choosing how many records an exactly-once application puts in
// each transaction. Each transaction costs round trips to the coordinators
// and a commit marker in every partition it wrote, whatever its size, and
// one begun right after a commit often waits for the coordinator to finish
// it (the offsets are refused with CONCURRENT_TRANSACTIONS and sent again
// after retry.backoff.ms, as in Java): an application that commits each
// record in a transaction of its own (max.poll.records=1) makes 50 times as
// many transactions as one that commits each poll's batch of up to 50, is
// slower, and fills the output's offsets with as many markers as records.
// How much slower depends on how many transactions wait: for 200 records, a
// transaction to each took from 323 ms to 13 s in our runs, a transaction to
// each poll from 111 to 127 ms. Both deliver each record once.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  endOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('transaction batch size');

const COUNT = 200;

/**
 * Transforms the `COUNT` records of `input` to `output` in a transaction per
 * poll of at most `maxPollRecords`; the transactions it took and its time
 * from the first batch.
 *
 * @param {string} input
 * @param {string} output
 * @param {number} maxPollRecords
 */
async function transform(input, output, maxPollRecords) {
  const consumer = stringConsumer(
    appConfigs(freshName('group'), { 'isolation.level': 'read_committed', 'max.poll.records': maxPollRecords }),
  );
  const producer = transactionalProducer();
  try {
    await producer.initTransactions();
    await consumer.subscribe([input]);
    let batch = await nextBatch(consumer);
    const start = Date.now();
    let done = 0;
    let transactions = 0;
    for (;;) {
      await producer.beginTransaction();
      for (const record of batch) {
        await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: String(record.value).toUpperCase() }));
      }
      await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      transactions++;
      done += batch.count();
      if (done >= COUNT) break;
      assert.ok(Date.now() - start < DEADLINE_MS, `${done} of ${COUNT} within ${DEADLINE_MS / 1000} s`);
      batch = await nextBatch(consumer);
    }
    return { transactions, ms: Date.now() - start };
  } finally {
    await consumer.close();
    await producer.close();
  }
}

it(
  'a transaction per record against one per poll of up to 50: each delivers every record once, in order, but it takes longer and puts a commit marker after each record',
  async () => {
    const input = await newTopic('in');
    await produce(input, values('order', COUNT));
    const expected = values('order', COUNT).map((record) => String(record.value).toUpperCase());

    const single = await newTopic('out-single');
    const perRecord = await transform(input, single, 1);
    const batched = await newTopic('out-batched');
    const perPoll = await transform(input, batched, 50);
    const rate = (/** @type {{ ms: number }} */ run) => Math.round((COUNT * 1000) / Math.max(run.ms, 1));
    console.log(
      `a transaction per record: ${perRecord.transactions} transactions, ${perRecord.ms} ms, ${rate(perRecord)} records/s; ` +
        `per poll: ${perPoll.transactions} transactions, ${perPoll.ms} ms, ${rate(perPoll)} records/s`,
    );

    for (const output of [single, batched]) {
      assert.deepEqual(
        (await readTopic(output, 'read_committed', COUNT)).map((record) => record.value),
        expected,
        `${output}: each record once, in order`,
      );
    }
    assert.equal(perRecord.transactions, COUNT);
    assert.ok(perPoll.transactions <= COUNT / 10, `${perPoll.transactions} transactions of up to 50 records`);
    assert.ok(perRecord.ms > perPoll.ms, `a transaction per record took ${perRecord.ms} ms, per poll ${perPoll.ms} ms`);
    // Each transaction ends with a commit marker, which takes an offset.
    assert.equal(await endOffset(single, 'read_uncommitted'), BigInt(COUNT + perRecord.transactions));
    assert.equal(await endOffset(batched, 'read_uncommitted'), BigInt(COUNT + perPoll.transactions));
  },
  TIMEOUT,
);
