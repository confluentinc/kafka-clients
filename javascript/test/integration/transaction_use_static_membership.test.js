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

// Use case: the instances of an exactly-once application each have a fixed
// group.instance.id and a transactional.id of the same name, as the pods of
// a Kubernetes StatefulSet do, so a deploy that restarts them one by one
// moves no partition. Stopped mid-transaction, as by SIGTERM during a
// deploy, an instance gives its batch up: its producer's close() aborts the
// open transaction, and its consumer's close() leaves the group for now,
// which keeps the instance's partition for it until the session times out.
// The instance started again with both ids gets that partition back within a
// few seconds and redoes the aborted batch from the last commit, while the
// other instance works on and sees no rebalance. Without group.instance.id
// the group gives the partition to the other instance during the restart and
// moves partitions again when the restarted one joins: each result is still
// committed once, but both instances stop for the rebalances.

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
  stringConsumer,
  transactionalProducer,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').OwnCluster} OwnCluster */

useCaseTests('static membership');
const it = SKIP_CLUSTER ? test.skip : test;

/** A quick heartbeat, so a partition the group gives away moves within a second; a session the restart stays well within. */
const SERVER_PROPERTIES = {
  'group.consumer.min.session.timeout.ms': '6000',
  'group.consumer.session.timeout.ms': '20000',
  'group.consumer.min.heartbeat.interval.ms': '1000',
  'group.consumer.heartbeat.interval.ms': '1000',
};

/** An instance of the application. */
class Instance {
  /**
   * @param {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} configs
   * @param {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} producerConfigs
   * @param {{ input: string, output: string }} names
   */
  constructor(configs, producerConfigs, names) {
    this.names = names;
    this.consumer = stringConsumer(configs);
    this.producer = transactionalProducer(producerConfigs);
    /** @type {string[]} */
    this.events = [];
    this.closing = false;
    this.done = 0;
    /**
     * Each partition's offsets committed, in order.
     *
     * @type {Map<number, bigint[]>}
     */
    this.committed = new Map();
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe({
      topics: [this.names.input],
      callback: {
        onPartitionsAssigned: ({ partitions }) =>
          void (partitions.size > 0 && !this.closing && this.events.push(`assigned ${[...partitions]}`)),
        onPartitionsRevoked: ({ partitions }) =>
          void (partitions.size > 0 && !this.closing && this.events.push(`revoked ${[...partitions]}`)),
      },
    });
  }

  /**
   * Polls once and handles the batch in a transaction, committed unless
   * `leaveOpen`; returns whether there was a batch.
   *
   * @param {{ leaveOpen?: boolean }} [options]
   */
  async step({ leaveOpen = false } = {}) {
    const batch = await this.consumer.poll(100);
    if (batch.isEmpty()) return false;
    await this.producer.beginTransaction();
    for (const record of batch) {
      await this.producer.send(
        new ProducerRecord({ topic: this.names.output, partition: record.partition, key: record.key, value: `${record.value}-done` }),
      );
    }
    if (leaveOpen) {
      await this.producer.flush();
      return true;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    for (const record of batch) this.committed.set(record.partition, [...(this.committed.get(record.partition) ?? []), record.offset]);
    this.done += batch.count();
    return true;
  }

  /** Stops, as on SIGTERM: gives the open transaction up and closes. */
  async stop() {
    this.closing = true;
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Steps `instances` in turn until `done()` holds.
 *
 * @param {Instance[]} instances
 * @param {() => boolean} done
 * @param {string} what
 */
async function stepAll(instances, done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    for (const instance of instances) await instance.step();
  }
}

/**
 * Two instances share two partitions; the first is stopped with a
 * transaction open and started again three seconds later.
 *
 * @param {OwnCluster} cluster
 * @param {boolean} staticMembers whether the instances have a group.instance.id
 */
async function restartOne(cluster, staticMembers) {
  const input = await newTopic('orders', 2, { bootstrap: cluster.bootstrap });
  const output = await newTopic('orders-done', 2, { bootstrap: cluster.bootstrap });
  const early = [...values('early', 10, 0), ...values('early', 10, 1)];
  const late = [...values('late', 10, 0), ...values('late', 10, 1)];
  await produce(input, early, cluster.configs);
  const group = freshName('group');
  const app = freshName('app');
  const names = { input, output };
  /** @param {string} id */
  const instance = (id) =>
    new Instance(
      cluster.appConfigs(group, { 'max.poll.records': 5, ...(staticMembers ? { 'group.instance.id': id } : {}) }),
      { ...cluster.configs, 'transactional.id': `${app}-${id}` },
      names,
    );

  const a = instance('app-0');
  const b = instance('app-1');
  await a.start();
  await b.start();
  await stepAll(
    [a, b],
    () => a.consumer.assignment().size === 1 && b.consumer.assignment().size === 1 && a.done + b.done === early.length,
    'one partition each, every early order handled',
  );
  const [kept] = a.consumer.assignment();
  assert.ok(kept !== undefined);
  const bEventsBefore = b.events.length;

  // Orders keep coming; the first instance is stopped mid-transaction.
  await produce(input, late, cluster.configs);
  const deadline = Date.now() + DEADLINE_MS;
  while (!(await a.step({ leaveOpen: true }))) assert.ok(Date.now() < deadline, 'a batch for the first instance');
  await a.stop();
  const restartAt = Date.now() + 3000;
  await stepAll([b], () => Date.now() > restartAt, 'the restart gap');

  const a2 = instance('app-0');
  try {
    await a2.start();
    const startedAt = Date.now();
    await stepAll([a2, b], () => a2.consumer.assignment().size === 1, 'the restarted instance getting a partition');
    const backInMs = Date.now() - startedAt;
    await stepAll([a2, b], () => a.done + a2.done + b.done === early.length + late.length, 'every order handled');
    const settle = Date.now() + 2000;
    await stepAll([a2, b], () => Date.now() > settle, 'the group settling');

    const read = await readTopic(output, 'read_committed', early.length + late.length, cluster.appConfigs);
    for (const partition of [0, 1]) {
      assert.deepEqual(
        read.filter((record) => record.partition === partition).map((record) => record.value),
        [...early, ...late].filter((record) => record.partition === partition).map((record) => `${record.value}-done`),
        `partition ${partition}: each result once, in order`,
      );
    }
    return { kept, a, a2, bEvents: b.events.slice(bEventsBefore), backInMs };
  } finally {
    await a2.stop();
    await b.stop();
  }
}

it(
  'a restart with group.instance.id and a transactional.id of the same name, stopped mid-transaction: the restarted instance gets its partition back and redoes the aborted batch, the other sees no rebalance, and each result is committed once, in order',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const { kept, a, a2, bEvents, backInMs } = await restartOne(cluster, true);
      console.log(`with group.instance.id: back in ${backInMs} ms; the other instance saw ${JSON.stringify(bEvents)}`);
      assert.deepEqual(a2.events.slice(0, 1), [`assigned ${kept}`], 'the same partition back');
      assert.ok(backInMs < 5000, `back in ${backInMs} ms`);
      assert.deepEqual(bEvents, [], 'the other instance saw no rebalance');
      const lastCommitted = a.committed.get(kept.partition)?.at(-1);
      assert.ok(lastCommitted !== undefined);
      assert.equal(
        a2.committed.get(kept.partition)?.[0],
        lastCommitted + 1n,
        'the restarted instance redoes the aborted batch, from the last commit',
      );
    }),
  TIMEOUT,
);

it(
  'the same restart without group.instance.id: the other instance takes the partition during the restart and the group moves partitions again when the restarted one joins; each result is still committed once, in order',
  () =>
    withCluster({ serverProperties: SERVER_PROPERTIES }, async (cluster) => {
      const { kept, bEvents, backInMs } = await restartOne(cluster, false);
      console.log(`without group.instance.id: a partition in ${backInMs} ms; the other instance saw ${JSON.stringify(bEvents)}`);
      assert.equal(bEvents[0], `assigned ${kept}`, 'the other instance took the partition during the restart');
      assert.ok(
        bEvents.some((event) => event.startsWith('revoked')),
        'and gave a partition up when the restarted instance joined',
      );
    }),
  TIMEOUT,
);
