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

// Use case: an exactly-once application serves many tenants, each with a
// topic of its own, and subscribes to a pattern of their names rather than
// a list it must keep up to date (consumer_use_topic_pattern). A batch can
// hold records of several tenants' topics, and nextOffsets() names each
// partition in it, so one transaction carries the offsets of every tenant
// the batch touched. A tenant signed up while the application runs gets its
// topic, which joins the subscription within about 15 s: the broker
// resolves the pattern again at most every 10 s, and the topic's partitions
// come with a heartbeat after that. Its records and offsets join the same
// transactions. The application crashes in the first batch with the new
// tenant's records and restarts with its transactional.id: readers at
// read_committed see each tenant's records handled once, and the group's
// offsets cover the new tenant's topic too.

const assert = require('node:assert/strict');

const { SubscriptionPattern } = require('@confluentinc/kafka-javascript/consumer');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { createTopic } = require('./_fetch_records');
const {
  BOOTSTRAP,
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecords<string, string>} Batch */

const it = useCaseTests('topic pattern in transactions');

/**
 * Creates the topic `prefix-orders-tenant`.
 *
 * @param {string} prefix
 * @param {string} tenant
 * @param {number} [partitions]
 */
async function tenantTopic(prefix, tenant, partitions = 1) {
  const topic = `${prefix}-orders-${tenant}`;
  await createTopic(BOOTSTRAP, topic, { partitions });
  return topic;
}

/** The application: every tenant's orders, handled exactly once. */
class App {
  /** @param {{ group: string, transactionalId: string, prefix: string, output: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 10 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    this.done = 0;
    this.crashed = false;
    /** batches committed with the records of more than one topic */
    this.mixed = 0;
  }

  async start() {
    await this.producer.initTransactions();
    await this.consumer.subscribe({ pattern: new SubscriptionPattern(`${this.names.prefix}-orders-.*`) });
  }

  /** @param {{ crashIf?: (batch: Batch) => boolean }} [options] */
  async step({ crashIf = () => false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    for (const record of batch) {
      const tenant = record.topic.slice(`${this.names.prefix}-orders-`.length);
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: tenant, value: `${tenant}:${record.value}` }));
    }
    if (crashIf(batch)) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashed = true;
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
    if (new Set([...batch.partitions()].map((partition) => partition.topic)).size > 1) this.mixed++;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  "a pattern subscription over tenants' topics, each batch's offsets for every tenant it touched in one transaction; a tenant added while it runs, and a crash in the first batch with its records: each order handled once, and the new tenant's offsets committed",
  async () => {
    const prefix = freshName('tenants');
    const acme = await tenantTopic(prefix, 'acme', 2);
    const globex = await tenantTopic(prefix, 'globex');
    const output = await newTopic('orders-handled');
    await produce(acme, [...values('order', 12, 0), ...values('order', 8, 1)]);
    await produce(globex, values('order', 15));
    const names = { group: freshName('group'), transactionalId: freshName('app'), prefix, output };

    const first = new App(names);
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (first.done < 35) {
      assert.ok(Date.now() < deadline, `the first tenants' orders within ${DEADLINE_MS / 1000} s`);
      await first.step();
    }
    // A tenant signs up.
    const initech = await tenantTopic(prefix, 'initech');
    await produce(initech, values('order', 10));
    const created = Date.now();
    while (!first.crashed) {
      assert.ok(Date.now() < deadline, `the new tenant's orders within ${DEADLINE_MS / 1000} s`);
      await first.step({ crashIf: (batch) => [...batch.partitions()].some((partition) => partition.topic === initech) });
    }
    const joinedAfterMs = Date.now() - created;
    const second = new App(names);
    await second.start();
    try {
      while (first.done + second.done < 45) {
        assert.ok(Date.now() < deadline, `every order within ${DEADLINE_MS / 1000} s`);
        await second.step();
      }
    } finally {
      await second.close();
    }

    const handled = await readTopic(output, 'read_committed', 45);
    console.log(
      `the new tenant's topic joined the subscription ${joinedAfterMs} ms after it was created; ${handled.length} orders handled; ${first.mixed + second.mixed} transactions held more than one tenant's orders and offsets`,
    );
    /** @param {string} tenant */
    const of = (tenant) =>
      handled
        .filter((record) => record.key === tenant)
        .map((record) => record.value)
        .sort();
    /** @param {string} tenant @param {{ value: unknown }[]} sent */
    const expected = (tenant, sent) => sent.map(({ value }) => `${tenant}:${String(value)}`).sort();
    assert.deepEqual(of('acme'), expected('acme', [...values('order', 12, 0), ...values('order', 8, 1)]), 'acme: each once');
    assert.deepEqual(of('globex'), expected('globex', values('order', 15)), 'globex: each once');
    assert.deepEqual(of('initech'), expected('initech', values('order', 10)), 'initech: each once');
    assert.equal(await committedOffset(names.group, tp(acme, 0)), 12n);
    assert.equal(await committedOffset(names.group, tp(acme, 1)), 8n);
    assert.equal(await committedOffset(names.group, tp(globex)), 15n);
    assert.equal(await committedOffset(names.group, tp(initech)), 10n, "the new tenant's offsets went in the transactions");
  },
  TIMEOUT,
);
