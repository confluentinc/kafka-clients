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

// Use case: an import that must land whole or not at all, such as a daily
// price list: 20,000 rows written to a topic of three partitions in one
// transaction. A bad row near the end makes the importer abort: the rows it
// wrote before did reach the brokers, but a reader with isolation.level
// read_committed sees none of them and stops at the end of the partitions,
// with nothing to read. The importer is fixed and run again with the same
// transactional.id: it commits, and the reader sees every row once, in
// order within each partition. A reader of uncommitted records sees the
// aborted rows too: readers of transactional topics set read_committed.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  readPartition,
  stringConsumer,
  stringProducer,
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('all-or-nothing import');

const PARTITIONS = 3;
const ROWS = 20000;
const BAD_ROW = 19500;

/**
 * The price list, one `sku,price` line a row; `badRow` is malformed when
 * given.
 *
 * @param {number} [badRow]
 */
function priceList(badRow) {
  return Array.from({ length: ROWS }, (_, i) => (i === badRow ? `sku-${i};oops` : `sku-${i},${(i % 500) + 0.99}`));
}

/**
 * Imports `lines` in one transaction, as the importer does: aborts at the
 * first malformed line, else commits. Returns how many rows it wrote, and
 * each row's outcome, from its callback: 'delivered', or the error's name
 * and message.
 *
 * @param {string} topic
 * @param {string} transactionalId
 * @param {string[]} lines
 */
async function runImport(topic, transactionalId, lines) {
  const producer = stringProducer({ ...clientConfigs(), 'transactional.id': transactionalId });
  /** @type {Map<string, number>} */
  const outcomes = new Map();
  /** @param {Parameters<import('@confluentinc/kafka-javascript/producer').Callback>[0]} completion */
  const callback = ({ exception }) => {
    const outcome = exception === null ? 'delivered' : `${exception.name}: ${exception.message}`;
    outcomes.set(outcome, (outcomes.get(outcome) ?? 0) + 1);
  };
  try {
    await producer.initTransactions();
    await producer.beginTransaction();
    let written = 0;
    for (const line of lines) {
      const [sku, price, ...rest] = line.split(',');
      if (price === undefined || rest.length > 0 || Number.isNaN(Number(price))) {
        await producer.abortTransaction();
        return { committed: false, written, outcomes: Object.fromEntries(outcomes) };
      }
      await producer.send({ record: new ProducerRecord({ topic, key: sku, value: price }), callback });
      written++;
    }
    await producer.commitTransaction();
    return { committed: true, written, outcomes: Object.fromEntries(outcomes) };
  } finally {
    await producer.close();
  }
}

/**
 * Every row a read_committed reader sees, read until its position reaches
 * the end of each partition, as a reader that catches up does, and it has
 * at least `expected` rows: commitTransaction() resolves before the brokers
 * have written the commit's markers, and until then the end a reader sees
 * stops short of the transaction's rows.
 *
 * @param {string} topic
 * @param {number} [expected]
 */
async function readCommitted(topic, expected = 0) {
  const reader = stringConsumer(appConfigs(freshName('pricing'), { 'isolation.level': 'read_committed' }));
  const partitions = Array.from({ length: PARTITIONS }, (_, partition) => tp(topic, partition));
  await reader.assign(partitions);
  let ends = await reader.endOffsets(partitions);
  /** @type {string[][]} */
  const rows = partitions.map(() => []);
  const deadline = Date.now() + DEADLINE_MS;
  for (;;) {
    // One call at a time: a consumer refuses calls that overlap, as Java's
    // refuses a second thread.
    const positions = [];
    for (const partition of partitions) positions.push(await reader.position(partition));
    if (positions.every((position, i) => position >= (ends.get(partitions[i]) ?? 0n))) {
      if (rows.flat().length >= expected) break;
      ends = await reader.endOffsets(partitions);
    }
    assert.ok(Date.now() < deadline, `the reader did not reach the end within ${DEADLINE_MS / 1000} s`);
    for (const record of await reader.poll(200)) rows[record.partition].push(`${record.key}=${record.value}`);
  }
  await reader.close();
  return rows;
}

it(
  'a bad row aborts the import: a read_committed reader sees none of the rows written before it, which did reach the brokers; the fixed rerun commits, and the reader sees each row once, in order',
  async () => {
    const topic = await newTopic('prices', PARTITIONS);
    const transactionalId = freshName('price-import');

    const aborted = await runImport(topic, transactionalId, priceList(BAD_ROW));
    assert.deepEqual([aborted.committed, aborted.written], [false, BAD_ROW]);
    assert.deepEqual(await readCommitted(topic), [[], [], []], 'a read_committed reader sees nothing of the aborted import');
    // The rows the producer had sent reached the brokers, and are aborted
    // there; the ones it still held fail with Java's TransactionAbortedError,
    // and never leave it (Java's Sender aborts the undrained batches).
    const { delivered = 0, ...failures } = aborted.outcomes;
    const unsent = failures['TransactionAbortedError: Failing batch since transaction was aborted'] ?? 0;
    assert.deepEqual(Object.keys(failures), unsent > 0 ? ['TransactionAbortedError: Failing batch since transaction was aborted'] : []);
    assert.equal(delivered + unsent, BAD_ROW, 'each row of the aborted import completed once');
    let reached = 0;
    for (let partition = 0; partition < PARTITIONS; partition++) reached += (await readPartition(topic, partition)).length;
    assert.ok(reached > 0, 'some aborted rows reached the brokers');
    assert.equal(reached, delivered, 'the rows delivered before the abort are on the brokers, marked aborted');
    console.log(`aborted import: ${delivered} rows had reached the brokers, ${unsent} failed in the producer`);

    const committed = await runImport(topic, transactionalId, priceList());
    assert.deepEqual([committed.committed, committed.written, committed.outcomes], [true, ROWS, { delivered: ROWS }]);
    const rows = await readCommitted(topic, ROWS);
    const expected = priceList().map((line) => line.replace(',', '='));
    assert.deepEqual(rows.flat().sort(), [...expected].sort(), 'each row once');
    for (const partitionRows of rows) {
      const order = partitionRows.map((row) => Number(row.slice('sku-'.length, row.indexOf('='))));
      assert.deepEqual(
        order,
        [...order].sort((a, b) => a - b),
        'in order within the partition',
      );
    }
  },
  TIMEOUT,
);
