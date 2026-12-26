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

// Failure: the application meets a cluster without the consumer group
// protocol of KIP-848, the only one this client has: an older cluster, or one
// that turned it off. Here a broker of its own runs with the protocol off
// (group.coordinator.rebalance.protocols=classic). The first poll after
// subscribe fails with UnsupportedVersionError and Java's message; the polls
// after it return nothing, as Java's do, so the application must stop on
// that error rather than poll on. Java's message suggests group.protocol=classic,
// which this client does not have. What does not need the group to share out
// partitions still works on such a cluster: an application that assigns its
// partitions itself reads, and commits under its group id.

const assert = require('node:assert/strict');

const { UnsupportedVersionError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
  withCluster,
} = require('./_use_cases');

useCaseTests('cluster without the consumer group protocol');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the cluster without the consumer group protocol use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

/** The broker setting that turns the protocol off: classic groups alone. */
const CLASSIC_ONLY = { 'group.coordinator.rebalance.protocols': 'classic' };

/** Java's message, AbstractHeartbeatRequestManager.CONSUMER_PROTOCOL_NOT_SUPPORTED_MSG. */
const NOT_SUPPORTED =
  'The cluster does not support the new CONSUMER group protocol. Set group.protocol=classic on the consumer configs to revert to the CLASSIC protocol until the cluster is upgraded.';

it(
  "subscribing on a cluster without the protocol: the first poll fails with UnsupportedVersionError and Java's message; the polls after it return nothing, as Java's do; close() is quick",
  () =>
    withCluster({ serverProperties: CLASSIC_ONLY }, async (cluster) => {
      const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
      await produce(topic, values('order', 3), cluster.configs);
      const consumer = stringConsumer(cluster.appConfigs(freshName('group')));
      await consumer.subscribe([topic]);

      /** @type {unknown} */
      let failure;
      const deadline = Date.now() + 30_000;
      while (failure === undefined) {
        assert.ok(Date.now() < deadline, 'no failure within 30 s');
        try {
          assert.ok((await consumer.poll(200)).isEmpty(), 'records without a group');
        } catch (error) {
          failure = error;
        }
      }
      assert.ok(failure instanceof UnsupportedVersionError, `UnsupportedVersionError, not ${String(failure)}`);
      assert.equal(failure.message, NOT_SUPPORTED);

      // The member is done for (fatal, in Java's terms): later polls neither
      // fail again nor read.
      const until = Date.now() + 3000;
      while (Date.now() < until) assert.ok((await consumer.poll(200)).isEmpty(), 'records after the failure');

      const closing = Date.now();
      await consumer.close();
      assert.ok(Date.now() - closing < 5000, `close() took ${Date.now() - closing} ms`);
    }),
  TIMEOUT,
);

it(
  'on that cluster, an application that assigns its partitions itself reads, and commits under its group id',
  () =>
    withCluster({ serverProperties: CLASSIC_ONLY }, async (cluster) => {
      const topic = await newTopic('orders', 2, { bootstrap: cluster.bootstrap });
      await produce(topic, [...values('order-p0', 3, 0), ...values('order-p1', 2, 1)], cluster.configs);
      const group = freshName('group');
      const consumer = stringConsumer(cluster.appConfigs(group));
      await consumer.assign([tp(topic, 0), tp(topic, 1)]);
      /** @type {string[]} */
      const read = [];
      await pollUntil(
        consumer,
        () => read.length >= 5,
        (record) => void read.push(String(record.value)),
        'both partitions read',
      );
      await consumer.commitSync();
      await consumer.close();

      assert.deepEqual(read.sort(), [...values('order-p0', 3, 0), ...values('order-p1', 2, 1)].map((r) => r.value).sort());
      assert.equal(await committedOffset(group, tp(topic, 0), cluster.configs), 3n);
      assert.equal(await committedOffset(group, tp(topic, 1), cluster.configs), 2n);
    }),
  TIMEOUT,
);
