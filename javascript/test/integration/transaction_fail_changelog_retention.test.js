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

// Failure: an exactly-once application keeps each customer's running total
// in a changelog topic, written in the same transaction as its results, and
// loads the totals from there, up to the end, when it starts. The topic was
// made with the cluster's defaults, time-based deletion, so the broker
// deletes its old segments after retention.ms, 7 days by default, here 3 s:
// the last total of a customer who has not ordered since goes with them,
// while the customers who keep ordering keep theirs, written again with
// each order. After a restart, the quiet customers have no total, and their
// next orders start again from zero, with no error. The fix:
// cleanup.policy=compact, which keeps the last record of each key whatever
// its age. The test runs on a cluster of its own whose broker checks
// retention every half second.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP_CLUSTER,
  TIMEOUT,
  freshName,
  newTopic,
  produce,
  readTopic,
  sleep,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('changelog on time-based deletion');
const it = SKIP_CLUSTER ? test.skip : test;

const RETENTION_MS = 3000;
const CUSTOMERS = 6;
const ACTIVE = 3;
const AMOUNT = 10;
const SERVER = { 'log.retention.check.interval.ms': '500', 'log.initial.task.delay.ms': '0' };

/**
 * The totals in `changelog`, read up to its end offset.
 *
 * @param {OwnCluster} cluster
 * @param {string} changelog
 */
async function loadTotals(cluster, changelog) {
  const reader = stringConsumer({
    ...cluster.configs,
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(changelog);
    await reader.assign([partition]);
    const end = (await reader.endOffsets([partition])).get(partition);
    assert.ok(end !== null);
    /** @type {Map<string, number>} */
    const totals = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${changelog} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) totals.set(String(record.key), Number(record.value));
    }
    return totals;
  } finally {
    await reader.close();
  }
}

/** The application: a transaction a batch, each new total written to the results and the changelog. */
class App {
  /**
   * @param {OwnCluster} cluster
   * @param {{ group: string, input: string, output: string, changelog: string }} names
   */
  constructor(cluster, names) {
    this.cluster = cluster;
    this.names = names;
    this.consumer = stringConsumer(cluster.appConfigs(names.group, { 'max.poll.records': 20 }));
    this.producer = transactionalProducer(cluster.configs);
    /** @type {Map<string, number>} */
    this.totals = new Map();
    /** @type {string[]} */
    this.loaded = [];
    this.handled = 0;
  }

  async start() {
    await this.producer.initTransactions();
    this.totals = await loadTotals(this.cluster, this.names.changelog);
    this.loaded = [...this.totals.keys()].sort();
    await this.consumer.subscribe([this.names.input]);
  }

  /** @param {number} count */
  async runUntil(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.handled < count) {
      assert.ok(Date.now() < deadline, `${count} orders within ${DEADLINE_MS / 1000} s`);
      const batch = await this.consumer.poll(100);
      if (batch.isEmpty()) continue;
      await this.producer.beginTransaction();
      for (const record of batch) {
        const total = (this.totals.get(String(record.key)) ?? 0) + AMOUNT;
        this.totals.set(String(record.key), total);
        await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: String(total) }));
        await this.producer.send(new ProducerRecord({ topic: this.names.changelog, key: record.key, value: String(total) }));
      }
      await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
      await this.producer.commitTransaction();
      this.handled += batch.count();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Every customer orders 6 times; then only the first 3 order, for longer
 * than the changelog's retention; the application restarts, and the quiet
 * customers order twice more.
 *
 * @param {OwnCluster} cluster
 * @param {'delete' | 'compact'} policy the changelog's cleanup.policy
 */
async function run(cluster, policy) {
  const { bootstrap } = cluster;
  const input = await newTopic('orders', 1, { bootstrap });
  const output = await newTopic('orders-totals', 1, { bootstrap });
  const changelog = await newTopic('totals-changelog', 1, {
    bootstrap,
    configs: { 'cleanup.policy': policy, 'retention.ms': String(RETENTION_MS), 'segment.ms': '500' },
  });
  const names = { group: freshName('group'), input, output, changelog };
  let written = 0;
  /** @param {number[]} customers */
  const order = async (customers) => {
    await produce(
      input,
      customers.map((customer) => ({ key: `customer-${customer}`, value: `order-${written++}` })),
      cluster.configs,
    );
  };
  const customers = Array.from({ length: CUSTOMERS }, (_, customer) => customer);
  const active = customers.slice(0, ACTIVE);
  const quiet = customers.slice(ACTIVE);

  const first = new App(cluster, names);
  const watcher = stringConsumer({ ...cluster.configs, 'group.protocol': 'consumer' });
  let start = -1n;
  try {
    await first.start();
    for (let round = 0; round < 6; round++) await order(customers);
    await first.runUntil(written);
    const endOfFirst = (await watcher.endOffsets([tp(changelog)])).get(tp(changelog)) ?? -1n;
    const quietSince = Date.now();
    const deadline = quietSince + DEADLINE_MS;
    for (;;) {
      assert.ok(Date.now() < deadline, `the changelog's old segments deleted within ${DEADLINE_MS / 1000} s`);
      await sleep(100);
      await order(active);
      await first.runUntil(written);
      start = (await watcher.beginningOffsets([tp(changelog)])).get(tp(changelog)) ?? -1n;
      if (Date.now() - quietSince > RETENTION_MS + 2000 && (policy === 'compact' || start >= endOfFirst)) break;
    }
  } finally {
    await watcher.close();
    await first.close();
  }
  const second = new App(cluster, names);
  try {
    await second.start();
    for (let round = 0; round < 2; round++) await order(quiet);
    await second.runUntil(written - first.handled);
  } finally {
    await second.close();
  }

  /** @type {Map<string, number>} */
  const totals = new Map();
  /** @type {Map<string, number>} */
  const counts = new Map();
  for (const record of await readTopic(output, 'read_committed', written, cluster.appConfigs)) {
    totals.set(String(record.key), Number(record.value));
    counts.set(String(record.key), (counts.get(String(record.key)) ?? 0) + 1);
  }
  return { start, loaded: second.loaded, totals, counts, quiet: quiet.map((customer) => `customer-${customer}`) };
}

it(
  'a changelog left on time-based deletion: the last totals of the customers who went quiet are deleted with the old segments, and after a restart their totals start again from zero',
  () =>
    withCluster({ serverProperties: SERVER }, async (cluster) => {
      const { start, loaded, totals, counts, quiet } = await run(cluster, 'delete');
      console.log(
        `changelog starts at offset ${start} after the quiet spell; the restart loaded ${loaded.join(', ')}; totals ${[...totals].map(([customer, total]) => `${customer} ${total} (right: ${(counts.get(customer) ?? 0) * AMOUNT})`).join(', ')}`,
      );
      assert.deepEqual(loaded, ['customer-0', 'customer-1', 'customer-2'], 'only the customers who kept ordering');
      for (const [customer, count] of counts) {
        const right = count * AMOUNT;
        assert.equal(
          totals.get(customer),
          quiet.includes(customer) ? 2 * AMOUNT : right,
          `${customer}: ${quiet.includes(customer) ? 'only the orders since the restart' : 'right'}`,
        );
      }
    }),
  TIMEOUT,
);

it(
  'the fix: a compacted changelog keeps the last total of every customer, however old: after the restart, every total is right',
  () =>
    withCluster({ serverProperties: SERVER }, async (cluster) => {
      const { loaded, totals, counts } = await run(cluster, 'compact');
      assert.equal(loaded.length, CUSTOMERS, 'every customer loaded');
      for (const [customer, count] of counts) assert.equal(totals.get(customer), count * AMOUNT, `${customer}: right`);
    }),
  TIMEOUT,
);
