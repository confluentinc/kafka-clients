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

// Failure: two instances of the application get the same group.instance.id,
// as when a deployment hands every pod the same value. The second one's
// first poll fails with UnreleasedInstanceIdError, whose message names the
// instance id and the member that holds it; the first keeps its partitions
// and works on, with no rebalance. Java reports the error once and leaves
// the member out of the group; the polls after it return nothing. One id
// used one instance after the other, as in a rolling restart, is what
// group.instance.id is for: after a clean close, the instance restarted
// with the id gets its partitions back at once, and the other instance
// sees no rebalance.

const assert = require('node:assert/strict');

const { UnreleasedInstanceIdError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} Consumer */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */

const it = useCaseTests('same static id');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the cluster-of-its-own same static id use-case test: ${SKIP_CLUSTER}`);

/** One instance of the application: a consumer, what it read, and its rebalance events. */
class Instance {
  /** @type {string[]} */
  read = [];
  /** @type {string[]} */
  events = [];

  /**
   * @param {ConsumerConfigs} configs
   * @param {string} topic
   */
  constructor(configs, topic) {
    this.topic = topic;
    this.consumer = stringConsumer(configs);
  }

  async start() {
    await this.consumer.subscribe({
      topics: [this.topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => void this.events.push(`assigned ${[...partitions].join(',')}`),
        onPartitionsRevoked: ({ partitions }) => void this.events.push(`revoked ${[...partitions].join(',')}`),
        onPartitionsLost: ({ partitions }) => void this.events.push(`lost ${[...partitions].join(',')}`),
      },
    });
  }

  /** One turn of the loop: poll, note the records, commit them. */
  async pollOnce() {
    const records = await this.consumer.poll(100);
    for (const record of records) this.read.push(String(record.value));
    if (!records.isEmpty()) await this.consumer.commitSync();
  }
}

/**
 * Runs each instance's loop in turn until `done()` holds.
 *
 * @param {Instance[]} instances
 * @param {() => boolean} done
 * @param {string} what
 */
async function pollAll(instances, done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    for (const instance of instances) await instance.pollOnce();
  }
}

it(
  'a second instance with the id of a running one: its first poll fails with UnreleasedInstanceIdError naming both members, the polls after return nothing, and the first instance keeps its partitions and works on',
  async () => {
    const topic = await newTopic('orders', 2);
    const early = [...values('early', 3, 0), ...values('early', 3, 1)];
    await produce(topic, early);
    const group = freshName('group');
    const first = new Instance(appConfigs(group, { 'group.instance.id': 'app-0' }), topic);
    await first.start();
    await pollAll([first], () => first.read.length === early.length, 'the first instance reading');

    const second = new Instance(appConfigs(group, { 'group.instance.id': 'app-0' }), topic);
    await second.start();
    /** @type {unknown} */
    let refused = null;
    const deadline = Date.now() + DEADLINE_MS;
    while (refused === null) {
      assert.ok(Date.now() < deadline, `the second instance not refused within ${DEADLINE_MS / 1000} s`);
      await first.pollOnce();
      refused = await second.pollOnce().then(
        () => null,
        (/** @type {unknown} */ e) => e,
      );
    }
    // The application goes on polling regardless: nothing comes, and no error.
    const until = Date.now() + 3000;
    /** @type {unknown[]} */
    const laterErrors = [];
    while (Date.now() < until) {
      await first.pollOnce();
      await second.pollOnce().catch((/** @type {unknown} */ e) => void laterErrors.push(e));
    }
    const late = [...values('late', 3, 0), ...values('late', 3, 1)];
    await produce(topic, late);
    await pollAll([first, second], () => first.read.length === early.length + late.length, 'the first instance reading on');
    const firstMember = first.consumer.groupMetadata().memberId();
    const secondMember = second.consumer.groupMetadata().memberId();
    await second.consumer.close();
    await first.consumer.close();

    assert.ok(refused instanceof UnreleasedInstanceIdError, `refused with ${refused}`);
    assert.match(
      refused.message,
      new RegExp(
        `^Static member \\S+ with instance id app-0 cannot join the group because the instance id is owned by ${firstMember} member\\.$`,
      ),
    );
    // As in Java, group metadata takes a member id only with an epoch, which it never got.
    assert.equal(secondMember, '');
    assert.deepEqual(laterErrors, [], 'reported once');
    assert.deepEqual(second.read, [], 'the second instance read nothing');
    assert.deepEqual(second.events, [], 'and was never assigned anything');
    assert.deepEqual(
      first.events,
      [`assigned ${tp(topic, 0)},${tp(topic, 1)}`, `revoked ${tp(topic, 0)},${tp(topic, 1)}`],
      'no rebalance for the first instance until it closed',
    );
    assert.equal(await committedOffset(group, tp(topic, 0)), 6n);
    assert.equal(await committedOffset(group, tp(topic, 1)), 6n);
  },
  TIMEOUT,
);

(SKIP_CLUSTER ? test.skip : test)(
  'a rolling restart with group.instance.id: the instance closed cleanly and started again with its id gets its partition back at once, its records continue from its commit, and the other instance sees no rebalance',
  () =>
    withCluster(
      {
        // A quick heartbeat, so the other instance would get the partition
        // within a second if the group gave it away; a long session, which
        // the restart stays well within.
        serverProperties: {
          'group.consumer.min.session.timeout.ms': '6000',
          'group.consumer.session.timeout.ms': '20000',
          'group.consumer.min.heartbeat.interval.ms': '1000',
          'group.consumer.heartbeat.interval.ms': '1000',
        },
      },
      async (cluster) => {
        const topic = await newTopic('orders', 2, { bootstrap: cluster.bootstrap });
        const early = [...values('early', 3, 0), ...values('early', 3, 1)];
        await produce(topic, early, cluster.configs);
        const group = freshName('group');
        const a = new Instance(cluster.appConfigs(group, { 'group.instance.id': 'app-0' }), topic);
        const b = new Instance(cluster.appConfigs(group, { 'group.instance.id': 'app-1' }), topic);
        await a.start();
        await b.start();
        await pollAll(
          [a, b],
          () => a.consumer.assignment().size === 1 && b.consumer.assignment().size === 1 && a.read.length + b.read.length === early.length,
          'one partition each, every early record read',
        );
        const [kept] = a.consumer.assignment();
        const bEventsBefore = b.events.length;

        await a.consumer.close();
        const late = [...values('late', 3, 0), ...values('late', 3, 1)];
        await produce(topic, late, cluster.configs);
        const restartAt = Date.now() + 3000;
        await pollAll([b], () => Date.now() > restartAt, 'the restart gap');

        const a2 = new Instance(cluster.appConfigs(group, { 'group.instance.id': 'app-0' }), topic);
        await a2.start();
        const startedAt = Date.now();
        await pollAll([a2, b], () => a2.consumer.assignment().size === 1, 'the restarted instance getting its partition');
        const backInMs = Date.now() - startedAt;
        await pollAll([a2, b], () => a.read.length + b.read.length + a2.read.length === early.length + late.length, 'every record');
        await sleep(2000);
        await b.pollOnce();
        await a2.consumer.close();
        await b.consumer.close();

        assert.deepEqual(a2.events.slice(0, 1), [`assigned ${kept}`], 'the same partition back');
        assert.ok(backInMs < 5000, `back in ${backInMs} ms`);
        assert.deepEqual(b.events.slice(bEventsBefore, -1), [], 'the other instance saw no rebalance until it closed');
        const keptLate = late.filter((record) => record.partition === kept.partition).map((record) => record.value);
        assert.deepEqual(a2.read, keptLate, "the restarted instance continued from its predecessor's commit");
        const all = [...a.read, ...b.read, ...a2.read].sort();
        assert.deepEqual(all, [...early, ...late].map((record) => record.value).sort(), 'each record once');
      },
    ),
  TIMEOUT,
);
