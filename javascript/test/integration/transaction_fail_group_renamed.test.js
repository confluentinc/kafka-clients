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

// Failure: an exactly-once application is redeployed with a new group.id,
// say with the version in it, or copied from another service's settings.
// The group's committed offsets are the application's progress, and a new
// group has none. With auto.offset.reset earliest, the new version starts
// over at the beginning of the topic and writes every result again; with
// latest, it starts at the end, and the records that arrived during the
// deploy are never handled. Each transaction is still exactly-once, within
// its group: nothing fails. The fix: keep the group.id across deploys; to
// rename it, copy the old group's offsets to the new one before the new
// version starts, with Admin's listConsumerGroupOffsets and
// alterConsumerGroupOffsets.

const assert = require('node:assert/strict');

const { Admin } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').OffsetAndMetadata} OffsetAndMetadata */

const it = useCaseTests('group renamed');

/**
 * @param {number} from
 * @param {number} to
 */
function orders(from, to) {
  return Array.from({ length: to - from }, (_, i) => ({ key: `customer-${(from + i) % 3}`, value: `order-${from + i}` }));
}

/** A version of the application: a transaction a batch. */
class Version {
  /**
   * @param {{ group: string, input: string, output: string }} names
   * @param {'earliest' | 'latest'} reset
   */
  constructor(names, reset) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'auto.offset.reset': reset }));
    this.producer = transactionalProducer();
    /** @type {bigint[]} */
    this.handled = [];
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe([this.names.input]);
  }

  async step() {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `${record.value}-done` }));
      this.handled.push(record.offset);
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
  }

  /** Polls until the partition is assigned, and returns the position the version starts at. */
  async placed() {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.consumer.assignment().size === 0) {
      assert.ok(Date.now() < deadline, `assigned within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
    return this.consumer.position(tp(this.names.input));
  }

  /** @param {number} end the offset after the last record to handle */
  async runUntil(end) {
    const deadline = Date.now() + DEADLINE_MS;
    while ((this.handled.at(-1) ?? -1n) < BigInt(end - 1)) {
      assert.ok(Date.now() < deadline, `up to offset ${end} within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

/**
 * Version 1 handles the first 20 orders and stops; 10 more arrive during the
 * deploy.
 */
async function firstVersion() {
  const input = await newTopic('orders');
  const output = await newTopic('orders-done');
  const app = freshName('billing');
  await produce(input, orders(0, 20));
  const first = new Version({ group: app, input, output }, 'earliest');
  try {
    await first.start();
    await first.runUntil(20);
  } finally {
    await first.close();
  }
  await produce(input, orders(20, 30));
  return { app, input, output };
}

/**
 * @param {string} output
 * @param {number} count
 */
async function results(output, count) {
  return (await readTopic(output, 'read_committed', count)).map((record) => String(record.value));
}

it(
  'group renamed in a redeploy, auto.offset.reset earliest: the new group starts over, and the results of every record the old one had handled are written twice',
  async () => {
    const { app, input, output } = await firstVersion();
    const second = new Version({ group: `${app}-v2`, input, output }, 'earliest');
    try {
      await second.start();
      await second.runUntil(30);
    } finally {
      await second.close();
    }

    const read = await results(output, 50);
    const twice = read.filter((value, i) => read.indexOf(value) !== i);
    console.log(`the renamed group began at offset ${second.handled[0]}; ${read.length} results for 30 orders, ${twice.length} twice`);
    assert.equal(second.handled[0], 0n, 'the new group starts at the beginning of the topic');
    assert.deepEqual(
      twice,
      orders(0, 20).map(({ value }) => `${value}-done`),
      'every result of version 1 is written again',
    );
    assert.equal(await committedOffset(app, tp(input)), 20n, 'the old group keeps its offset, unused');
    assert.equal(await committedOffset(`${app}-v2`, tp(input)), 30n);
  },
  TIMEOUT,
);

it(
  'group renamed, auto.offset.reset latest: the new group starts at the end, and the orders that arrived during the deploy are never handled',
  async () => {
    const { app, input, output } = await firstVersion();
    const second = new Version({ group: `${app}-v2`, input, output }, 'latest');
    let began = -1n;
    try {
      await second.start();
      began = await second.placed();
      await produce(input, orders(30, 40));
      await second.runUntil(40);
    } finally {
      await second.close();
    }

    const read = await results(output, 30);
    const skipped = orders(0, 40)
      .map(({ value }) => `${value}-done`)
      .filter((value) => !read.includes(value));
    console.log(`the renamed group began at offset ${began}; skipped: ${skipped.join(', ')}`);
    assert.equal(began, 30n, 'the new group starts at the end of the topic');
    assert.deepEqual(
      skipped,
      orders(20, 30).map(({ value }) => `${value}-done`),
      'the orders that arrived during the deploy',
    );
    assert.equal(new Set(read).size, read.length, 'no result twice');
  },
  TIMEOUT,
);

it("the fix: the old group's offsets copied to the new one before it starts: it goes on where the old one stopped, and each result is written once", async () => {
  const { app, input, output } = await firstVersion();
  const admin = Admin.create(clientConfigs());
  try {
    const old = await admin.listConsumerGroupOffsets(app).partitionsToOffsetAndMetadata().get();
    /** @type {TopicPartitionMap<OffsetAndMetadata>} */
    const offsets = new TopicPartitionMap();
    for (const [partition, offset] of old) if (offset !== null) offsets.set(partition, offset);
    await admin
      .alterConsumerGroupOffsets({ groupId: `${app}-v2`, offsets })
      .all()
      .get();
  } finally {
    await admin.close();
  }
  const second = new Version({ group: `${app}-v2`, input, output }, 'earliest');
  try {
    await second.start();
    await second.runUntil(30);
  } finally {
    await second.close();
  }

  assert.equal(second.handled[0], 20n, 'the new group starts where the old one stopped');
  assert.deepEqual(
    await results(output, 30),
    orders(0, 30).map(({ value }) => `${value}-done`),
    'each result once, in order',
  );
});
