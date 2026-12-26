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

// Failure: the application blocks Node's event loop with synchronous work, a
// huge JSON.parse or a CPU-bound loop, for longer than the group's session
// timeout. The client heartbeats from a thread of its own, as Java's does,
// so the group keeps the member: its partition stays, the instance waiting
// in the group gets nothing, a poll started before the block delivers its
// records after it, and the commit after succeeds. (A client that heartbeats
// from JavaScript timers, as KafkaJS does, misses its heartbeats while the
// loop is blocked and is fenced.) The limit is max.poll.interval.ms between
// polls, the slow handler use case. The cluster is the test's own, with a
// session timeout of 6 s instead of 45 s, so the block lasts 18 s.

const assert = require('node:assert/strict');

const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  startApp,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

useCaseTests('event loop blocked');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the event loop blocked use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/** The group's session timeout on the test's cluster. */
const SESSION_TIMEOUT_MS = 6000;

/**
 * Holds the event loop for `ms`, as synchronous work does.
 *
 * @param {number} ms
 */
function blockEventLoop(ms) {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    // CPU-bound work: nothing else in this process runs JavaScript meanwhile.
  }
}

it(
  'the event loop blocked for three session timeouts: the member keeps its partition and the waiting instance gets nothing, a pending poll delivers after the block, and the commit after succeeds',
  () =>
    withCluster(
      {
        serverProperties: {
          'group.consumer.min.session.timeout.ms': String(SESSION_TIMEOUT_MS),
          'group.consumer.session.timeout.ms': String(SESSION_TIMEOUT_MS),
          'group.consumer.min.heartbeat.interval.ms': '1000',
          'group.consumer.heartbeat.interval.ms': '1000',
        },
      },
      async (cluster) => {
        const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
        await produce(topic, values('before', 3), cluster.configs);
        const group = freshName('group');
        /** @type {string[]} */
        const events = [];
        /** @type {string[]} */
        const read = [];
        /** @param {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} record */
        const handle = (record) => void read.push(String(record.value));

        const consumer = stringConsumer(cluster.appConfigs(group));
        await consumer.subscribe({
          topics: [topic],
          callback: {
            onPartitionsAssigned: ({ partitions }) => {
              for (const partition of partitions) events.push(`assigned ${partition.partition}`);
            },
            onPartitionsRevoked: ({ partitions }) => {
              for (const partition of partitions) events.push(`revoked ${partition.partition}`);
            },
            onPartitionsLost: ({ partitions }) => {
              for (const partition of partitions) events.push(`lost ${partition.partition}`);
            },
          },
        });
        await pollUntil(consumer, () => read.length >= 3, handle, 'the first records');
        await consumer.commitSync();

        // Another instance, a process of its own, waits in the group: it gets
        // the partition if this one is fenced.
        const standby = startApp(cluster.appConfigs(group), topic);
        await standby.waitFor((e) => e.event === 'assigned', 'the standby joining');

        await produce(topic, values('during', 3), cluster.configs);
        const pending = consumer.poll(30_000);
        const blockedAt = Date.now();
        blockEventLoop(3 * SESSION_TIMEOUT_MS);
        const blockedMs = Date.now() - blockedAt;
        for (const record of await pending) handle(record);

        await produce(topic, values('after', 2), cluster.configs);
        await pollUntil(consumer, () => read.length >= 8, handle, 'the records after the block');
        await consumer.commitSync();

        assert.ok(blockedMs >= 3 * SESSION_TIMEOUT_MS, `blocked ${blockedMs} ms`);
        assert.deepEqual(
          read,
          [...values('before', 3), ...values('during', 3), ...values('after', 2)].map((r) => r.value),
        );
        assert.deepEqual(events, ['assigned 0'], 'the partition kept: no revocation, no loss');
        assert.equal(await committedOffset(group, tp(topic), cluster.configs), 8n);
        const taken = standby.events.filter((e) => e.event === 'assigned' && Array.isArray(e.partitions) && e.partitions.length > 0);
        assert.deepEqual(taken, [], 'the standby never got the partition');
        assert.deepEqual(
          standby.events.filter((e) => e.event === 'record'),
          [],
        );
      },
    ),
  TIMEOUT,
);

it(
  'in contrast, a process frozen whole (SIGSTOP, as a suspended container or VM), heartbeat thread and all: the group fences it after the session timeout and the waiting instance takes the partition over at its commit',
  () =>
    withCluster(
      {
        serverProperties: {
          'group.consumer.min.session.timeout.ms': String(SESSION_TIMEOUT_MS),
          'group.consumer.session.timeout.ms': String(SESSION_TIMEOUT_MS),
          'group.consumer.min.heartbeat.interval.ms': '1000',
          'group.consumer.heartbeat.interval.ms': '1000',
        },
      },
      async (cluster) => {
        const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
        await produce(topic, values('before', 3), cluster.configs);
        const group = freshName('group');
        const app = startApp(cluster.appConfigs(group), topic);
        await app.waitFor((e) => e.event === 'committed', 'the app committing the first records');

        const standby = stringConsumer(cluster.appConfigs(group));
        await standby.subscribe([topic]);
        await pollUntil(
          standby,
          () => standby.groupMetadata().generationId() > 0,
          () => {},
          'the standby joining',
        );
        assert.equal(standby.assignment().size, 0);

        const frozenAt = Date.now();
        app.child.kill('SIGSTOP');
        /** @type {bigint[]} */
        const offsets = [];
        try {
          await pollUntil(
            standby,
            () => standby.assignment().size === 1,
            (record) => void offsets.push(record.offset),
            'the standby taking the partition over',
          );
        } finally {
          app.child.kill('SIGCONT');
        }
        const takeoverMs = Date.now() - frozenAt;
        await produce(topic, values('after', 2), cluster.configs);
        await pollUntil(
          standby,
          () => offsets.length >= 2,
          (record) => void offsets.push(record.offset),
          'the records after',
        );

        assert.ok(
          takeoverMs >= SESSION_TIMEOUT_MS - 1000 && takeoverMs < 3 * SESSION_TIMEOUT_MS,
          `taken over ${takeoverMs} ms after the freeze, with a ${SESSION_TIMEOUT_MS} ms session timeout`,
        );
        assert.deepEqual(offsets, [3n, 4n], "from the frozen instance's commit");
      },
    ),
  TIMEOUT,
);
