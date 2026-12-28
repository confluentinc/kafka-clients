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

// Failure: an application does sums with offsets on a topic that a
// transactional producer writes, as if each offset held a record it can read.
// Each commit or abort writes a marker that takes an offset but that no
// consumer gets, and a read_committed consumer skips aborted records too, so
// the offsets have gaps: here four transactions, one of them aborted, leave
// 12 records to read at 18 offsets. end - beginning counts 18; the offset + 1
// of the last record stops short of the end, so a loop that waits for it to
// reach the end never stops; the offset before the end holds a marker, so
// seeking there to read the newest record gets nothing; and a group that
// commits the offset + 1 of its last record lags by one, with nothing left to
// read, until the next transaction. The consumer's position, which steps over
// the gaps, and a batch's nextOffsets(), which is the position, get each of
// these right.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  endOffset,
  freshName,
  newTopic,
  nextBatch,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('offset gaps');

/** The transactions written, in order: how many records each holds and whether it commits. */
const TRANSACTIONS = [
  { records: 4, commit: true },
  { records: 2, commit: false },
  { records: 4, commit: true },
  { records: 4, commit: true },
];
/** The offsets they take: one for each record, and one for each transaction's marker. */
const OFFSETS = BigInt(TRANSACTIONS.reduce((sum, transaction) => sum + transaction.records + 1, 0));

/**
 * A topic of one partition that TRANSACTIONS wrote, each record's value
 * `t{transaction}-{record}`, and the values a read_committed consumer gets.
 */
async function transactionalTopic() {
  const topic = await newTopic('readings');
  const producer = transactionalProducer();
  await producer.initTransactions();
  /** @type {string[]} */
  const committed = [];
  for (const [t, { records, commit }] of TRANSACTIONS.entries()) {
    const values = Array.from({ length: records }, (_, i) => `t${t}-${i}`);
    await producer.beginTransaction();
    for (const value of values) await producer.send(new ProducerRecord({ topic, partition: 0, key: null, value }));
    if (commit) {
      await producer.commitTransaction();
      committed.push(...values);
    } else {
      // Written, then aborted.
      await producer.flush();
      await producer.abortTransaction();
    }
  }
  await producer.close();
  return { topic, committed };
}

/** A consumer at read_committed, from the earliest offset, that the test assigns partitions to. */
function reader() {
  return stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
}

it(
  'end - beginning counts the markers and the aborted records too, and the offset + 1 of the last record never reaches the end, though the position does',
  async () => {
    const { topic, committed } = await transactionalTopic();
    const partition = tp(topic);
    const consumer = reader();
    await consumer.assign([partition]);
    const beginning = (await consumer.beginningOffsets([partition])).get(partition);
    const end = (await consumer.endOffsets([partition])).get(partition);
    assert.ok(beginning !== null && end !== null);

    // Reads until the offset + 1 of the last record reaches the end, as if
    // offsets had no gaps, giving up after 3 s.
    /** @type {(string | null)[]} */
    const values = [];
    let last = -1n;
    const giveUp = Date.now() + 3000;
    while (last + 1n < end && Date.now() < giveUp) {
      for (const record of await consumer.poll(100)) {
        values.push(record.value);
        last = record.offset;
      }
    }

    assert.deepEqual(values, committed);
    assert.equal(end - beginning, OFFSETS, `${OFFSETS} offsets for ${committed.length} records`);
    assert.equal(last + 1n, end - 1n, 'one short: the last offset holds a commit marker');
    assert.equal(await consumer.position(partition), end);
  },
  TIMEOUT,
);

it(
  'seeking to the end - 1 to read the newest record gets nothing, for a commit marker is there; reading the last few offsets finds it',
  async () => {
    const { topic, committed } = await transactionalTopic();
    const partition = tp(topic);
    const consumer = reader();
    await consumer.assign([partition]);
    const end = (await consumer.endOffsets([partition])).get(partition);
    assert.ok(end !== null);

    await consumer.seek({ partition, offset: end - 1n });
    /** @type {(string | null)[]} */
    const got = [];
    const until = Date.now() + 2000;
    while (Date.now() < until) for (const record of await consumer.poll(100)) got.push(record.value);
    assert.deepEqual(got, []);
    assert.equal(await consumer.position(partition), end, 'stepped over the marker');

    await consumer.seek({ partition, offset: end - 10n });
    /** @type {string | null} */
    let newest = null;
    while ((await consumer.position(partition)) < end) for (const record of await consumer.poll(100)) newest = record.value;
    assert.equal(newest, committed.at(-1));
  },
  TIMEOUT,
);

it(
  'a group that commits the offset + 1 of its last record lags by one with nothing left to read; one that commits the batch nextOffsets() does not',
  async () => {
    const { topic, committed } = await transactionalTopic();
    const partition = tp(topic);
    const end = await endOffset(topic, 'read_committed');

    /**
     * Reads every record in a group of its own that commits after each batch
     * the offsets `how` tells; the group's lag after.
     *
     * @param {'last offset + 1' | 'nextOffsets()'} how
     */
    const lagAfterReadingAll = async (how) => {
      const group = freshName('report');
      const consumer = stringConsumer(appConfigs(group, { 'isolation.level': 'read_committed' }));
      await consumer.subscribe([topic]);
      let read = 0;
      while (read < committed.length) {
        const batch = await nextBatch(consumer);
        read += batch.count();
        if (how === 'nextOffsets()') {
          await consumer.commitSync(batch.nextOffsets());
        } else {
          const last = batch.records(partition).at(-1);
          assert.ok(last);
          await consumer.commitSync(new TopicPartitionMap([[partition, new OffsetAndMetadata(last.offset + 1n)]]));
        }
      }
      await consumer.close();
      const at = await committedOffset(group, partition);
      assert.ok(at !== null);
      return end - at;
    };

    assert.equal(await lagAfterReadingAll('last offset + 1'), 1n);
    assert.equal(await lagAfterReadingAll('nextOffsets()'), 0n);
  },
  TIMEOUT,
);
