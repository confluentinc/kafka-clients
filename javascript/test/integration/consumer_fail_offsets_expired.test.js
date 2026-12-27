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

// Failure: the application stays stopped longer than the brokers keep a
// stopped group's saved positions, offsets.retention.minutes (7 days by
// default; 1 minute here). The positions are deleted, and on restart
// auto.offset.reset decides where the group starts: earliest reads
// everything again, latest skips what came while it was stopped, and none
// fails with NoOffsetForPartitionError, which lets the application decide.
// A group that keeps running keeps its positions, even when it has had
// nothing new to commit for longer than the retention.

const assert = require('node:assert/strict');

const { NoOffsetForPartitionError } = require('@confluentinc/kafka-javascript/consumer');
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

useCaseTests('offsets expired');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the offsets expired use-case tests: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const RETENTION_MS = 60_000;

it(
  'the group stays stopped longer than offsets.retention.minutes: its saved positions are deleted; on restart earliest reads everything again, latest skips what came while it was stopped, none fails with NoOffsetForPartitionError; a running group with nothing new keeps its position',
  () =>
    withCluster(
      { serverProperties: { 'offsets.retention.minutes': String(RETENTION_MS / 60_000), 'offsets.retention.check.interval.ms': '1000' } },
      async (cluster) => {
        const topic = await newTopic('orders', 1, { bootstrap: cluster.bootstrap });
        const quiet = await newTopic('quiet', 1, { bootstrap: cluster.bootstrap });
        const before = values('before', 5);
        await produce(topic, before, cluster.configs);
        await produce(quiet, values('quiet', 5), cluster.configs);

        /** @type {Record<'earliest' | 'latest' | 'none', string>} */
        const groups = { earliest: freshName('earliest'), latest: freshName('latest'), none: freshName('none') };
        let lastCommitAt = 0;
        for (const group of Object.values(groups)) {
          const consumer = stringConsumer(cluster.appConfigs(group));
          await consumer.subscribe({ topics: [topic] });
          let read = 0;
          await pollUntil(
            consumer,
            () => read === before.length,
            () => void read++,
            'the first run',
          );
          await consumer.commitSync();
          lastCommitAt = Date.now();
          await consumer.close();
        }
        assert.equal(await committedOffset(groups.earliest, tp(topic), cluster.configs), 5n, 'saved when it stopped');

        // A group that keeps running, on a topic with nothing new.
        const runningGroup = freshName('running');
        const running = stringConsumer(cluster.appConfigs(runningGroup));
        await running.subscribe({ topics: [quiet] });
        let quietRead = 0;
        await pollUntil(
          running,
          () => quietRead === 5,
          () => void quietRead++,
          'the running group',
        );
        await running.commitSync();

        const whileStopped = values('while-stopped', 3);
        await produce(topic, whileStopped, cluster.configs);

        // Wait for the deletion, the running group polling meanwhile.
        const deadline = Date.now() + 2 * RETENTION_MS;
        for (;;) {
          const saved = await Promise.all(Object.values(groups).map((group) => committedOffset(group, tp(topic), cluster.configs)));
          if (saved.every((offset) => offset === null)) break;
          assert.ok(Date.now() < deadline, `saved positions ${saved} still there after ${(2 * RETENTION_MS) / 1000} s`);
          for (const record of await running.poll(1000)) assert.fail(`nothing new on the quiet topic: ${record.value}`);
        }
        const goneAfterMs = Date.now() - lastCommitAt;
        const runningSaved = await committedOffset(runningGroup, tp(quiet), cluster.configs);
        await running.close();

        // earliest: everything again.
        const earliest = stringConsumer(cluster.appConfigs(groups.earliest, { 'auto.offset.reset': 'earliest' }));
        await earliest.subscribe({ topics: [topic] });
        /** @type {string[]} */
        const earliestRead = [];
        await pollUntil(
          earliest,
          () => earliestRead.length === before.length + whileStopped.length,
          (r) => void earliestRead.push(String(r.value)),
          'earliest',
        );
        await earliest.close();

        // latest: from the end; only what comes after the restart.
        const latest = stringConsumer(cluster.appConfigs(groups.latest, { 'auto.offset.reset': 'latest' }));
        await latest.subscribe({ topics: [topic] });
        await pollUntil(
          latest,
          () => latest.assignment().size === 1,
          () => assert.fail('a record before the restart'),
          'latest assigned',
        );
        const latestStart = await latest.position(tp(topic));
        const after = values('after', 2);
        await produce(topic, after, cluster.configs);
        /** @type {string[]} */
        const latestRead = [];
        await pollUntil(
          latest,
          () => latestRead.length === after.length,
          (r) => void latestRead.push(String(r.value)),
          'latest',
        );
        await latest.close();

        // none: an error the application can act on.
        const none = stringConsumer(cluster.appConfigs(groups.none, { 'auto.offset.reset': 'none' }));
        await none.subscribe({ topics: [topic] });
        /** @type {unknown} */
        let failure = null;
        await pollUntil(
          none,
          () => failure !== null,
          () => assert.fail('a record with no position'),
          'none failing',
        ).catch((/** @type {unknown} */ e) => {
          failure = e;
        });
        await none.close();

        assert.ok(goneAfterMs >= RETENTION_MS - 5000, `deleted ${goneAfterMs} ms after the last commit`);
        assert.equal(runningSaved, 5n, 'the running group kept its position');
        assert.deepEqual(
          earliestRead,
          [...before, ...whileStopped].map((r) => r.value),
          'earliest: everything again',
        );
        assert.equal(latestStart, 8n, 'latest: from the end');
        assert.deepEqual(
          latestRead,
          after.map((r) => r.value),
          'latest: what came while stopped skipped',
        );
        assert.ok(failure instanceof NoOffsetForPartitionError, String(failure));
        assert.equal(failure.message, `Undefined offset with no reset policy for partitions: [${topic}-0]`);
      },
    ),
  TIMEOUT,
);
