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

// Use case: a relay copies the new rows of a database table, an order log
// with an increasing id, to Kafka exactly once, as Kafka Connect does for
// its exactly-once source connectors. Each batch's events and the relay's
// position, the id of the last row it copied, go in one transaction, the
// position as a record of a compacted progress topic. When the relay
// starts, its initTransactions() aborts whatever the instance before it
// left open, and it reads its position back at read_committed. A relay
// that crashes mid-batch, its events already on the brokers, is started
// again: it goes on from the last committed position, and readers at
// read_committed see each row once, in order, though the log holds the
// crashed batch's copies too. producer_use_outbox_relay, which marks a row
// sent in the database once Kafka has confirmed it, sends a row twice when
// the crash comes between the two.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  clientConfigs,
  freshName,
  newTopic,
  readPartition,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('database to Kafka');

/** Rows a transaction copies at most. */
const BATCH = 10;

/** @typedef {{ id: number, order: string, item: string }} Row */

/**
 * `count` new rows of the order log, their ids following `after`.
 *
 * @param {number} after
 * @param {number} count
 * @returns {Row[]}
 */
function rows(after, count) {
  return Array.from({ length: count }, (_, i) => ({ id: after + i + 1, order: `order-${(after + i) % 4}`, item: `item-${after + i + 1}` }));
}

/**
 * The position `relay` last committed to the progress topic `topic`, the id
 * of the last row it copied, or 0: the last record of the relay's key that a
 * reader at read_committed gets, read to the last stable offset.
 *
 * @param {string} topic
 * @param {string} relay
 * @returns {Promise<number>}
 */
async function committedPosition(topic, relay) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(topic);
    await reader.assign([partition]);
    const end = (await reader.endOffsets([partition])).get(partition);
    assert.ok(end !== null, `no end offset for ${topic}`);
    let position = 0;
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) if (record.key === relay) position = Number(record.value);
    }
    return position;
  } finally {
    await reader.close();
  }
}

/** An instance of the relay. */
class Relay {
  /**
   * @param {{ relay: string, transactionalId: string, events: string, progress: string }} names
   * @param {Row[]} table the order log, which grows as the application writes to it
   */
  constructor(names, table) {
    this.names = names;
    this.table = table;
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.position = 0;
  }

  async start() {
    await this.producer.initTransactions();
    this.position = await committedPosition(this.names.progress, this.names.relay);
  }

  /**
   * Copies the next batch of rows after the relay's position, and returns
   * how many; with `crash`, the relay dies once the batch is on the brokers,
   * before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   * @returns {Promise<number>}
   */
  async copyBatch({ crash = false } = {}) {
    const batch = this.table.filter((row) => row.id > this.position).slice(0, BATCH);
    if (batch.length === 0) return 0;
    const last = batch[batch.length - 1]?.id ?? this.position;
    await this.producer.beginTransaction();
    for (const row of batch) {
      await this.producer.send(new ProducerRecord({ topic: this.names.events, key: row.order, value: `${row.id}:${row.item}` }));
    }
    await this.producer.send(new ProducerRecord({ topic: this.names.progress, key: this.names.relay, value: String(last) }));
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      return 0;
    }
    await this.producer.commitTransaction();
    this.position = last;
    return batch.length;
  }

  /** Copies batches until no row is left. */
  async copyAll() {
    while ((await this.copyBatch()) > 0);
  }

  async close() {
    await this.producer.close();
  }
}

it(
  'a relay that saves its position in the transaction with the rows: after a crash mid-batch the next instance goes on from the last commit, and readers see each row once, in order',
  async () => {
    const events = await newTopic('orders');
    const progress = await newTopic('relay-progress', 1, { configs: { 'cleanup.policy': 'compact' } });
    const names = { relay: 'orders-relay', transactionalId: freshName('orders-relay'), events, progress };
    const table = rows(0, 3 * BATCH);

    const crashed = new Relay(names, table);
    await crashed.start();
    assert.equal(crashed.position, 0);
    assert.equal(await crashed.copyBatch(), BATCH);
    await crashed.copyBatch({ crash: true });

    const restarted = new Relay(names, table);
    try {
      await restarted.start();
      assert.equal(restarted.position, BATCH, 'the restarted relay goes on after the last committed batch');
      await restarted.copyAll();
      // The application writes more rows; the relay copies them too.
      table.push(...rows(3 * BATCH, BATCH));
      await restarted.copyAll();
    } finally {
      await restarted.close();
    }

    const expected = table.map((row) => `${row.id}:${row.item}`);
    const read = await readTopic(events, 'read_committed', expected.length);
    assert.deepEqual(
      read.map((record) => record.value),
      expected,
      'each row once, in order',
    );
    assert.equal(await committedPosition(progress, names.relay), 4 * BATCH);
    // The crashed batch is in the log twice: once aborted, once committed.
    const stored = await readPartition(events);
    assert.equal(stored.length, expected.length + BATCH);
    const copies = stored.filter((record) => record.value === `${BATCH + 1}:item-${BATCH + 1}`);
    assert.equal(copies.length, 2, 'the first row of the crashed batch, aborted, then committed');
  },
  TIMEOUT,
);
