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

// Use case: an application keeps the latest state of each entity in a
// compacted topic (a user's profile by user id), and deletes an entity by
// writing a tombstone: its key with a null value. Compaction then keeps only
// the latest record of each key, and, once delete.retention.ms has passed,
// drops the tombstone too: the key is gone. A null value is the tombstone; an
// empty string is a value like any other, and its key stays. The cluster is
// the test's own: its log cleaner looks for work every 500 ms instead of 15
// s, and the topic rolls its segments within a second, as the cleaner leaves
// the active segment alone.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  newTopic,
  readPartition,
  sleep,
  stringProducer,
  useCaseTests,
  withCluster,
} = require('./_use_cases');

/** @typedef {import('./_use_cases').StoredRecord} StoredRecord */

useCaseTests('tombstone delete');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the tombstone delete use-case test: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const SEGMENT_MS = 500;

it(
  "a tombstone deletes its key: compaction keeps each key's latest value, then drops the tombstone; a key whose value is an empty string stays",
  () =>
    withCluster({ serverProperties: { 'log.cleaner.backoff.ms': '500' } }, async (cluster) => {
      const topic = await newTopic('profiles', 1, {
        bootstrap: cluster.bootstrap,
        configs: {
          'cleanup.policy': 'compact',
          'segment.ms': String(SEGMENT_MS),
          'min.cleanable.dirty.ratio': '0.01',
          'delete.retention.ms': '100',
        },
      });
      const producer = stringProducer(cluster.configs);
      /** @param {[string, string | null][]} records */
      const write = async (records) => {
        for (const [key, value] of records) await producer.send(new ProducerRecord({ topic, key, value }));
        await producer.flush();
      };
      // Records written a segment later roll the segment that holds the
      // earlier ones, which the cleaner can then compact.
      /** @param {number} n */
      const rollWith = async (n) => {
        await sleep(SEGMENT_MS + 200);
        await write(Array.from({ length: n }, (_, i) => /** @type {[string, string]} */ ([`filler-${n}-${i}`, 'x'])));
      };
      /**
       * Reads the partition until `done` holds for it.
       *
       * @param {(records: StoredRecord[]) => boolean} done
       * @param {string} what
       */
      const compactedUntil = async (done, what) => {
        const deadline = Date.now() + DEADLINE_MS;
        for (;;) {
          const records = await readPartition(topic, 0, cluster.bootstrap);
          if (done(records)) return records;
          assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s; the partition holds ${JSON.stringify(records)}`);
          await sleep(500);
        }
      };
      /** @param {StoredRecord[]} records @param {string} key */
      const valuesOf = (records, key) => records.filter((record) => record.key === key).map(({ value }) => value);

      await write([
        ['user-1', 'alice v1'],
        ['user-2', 'bob v1'],
        ['user-1', 'alice v2'],
        ['user-3', 'carol v1'],
        ['user-4', ''],
        ['user-2', 'bob v2'],
        ['user-3', null],
      ]);
      await rollWith(1);
      // The first cleaning keeps each key's latest record, the tombstone among them.
      const compacted = await compactedUntil((records) => valuesOf(records, 'user-1').length === 1, 'the first compaction');
      assert.deepEqual(
        ['user-1', 'user-2', 'user-3', 'user-4'].map((key) => valuesOf(compacted, key)),
        [['alice v2'], ['bob v2'], valuesOf(compacted, 'user-3').length === 0 ? [] : [null], ['']],
      );

      // A later cleaning, after delete.retention.ms, drops the tombstone: new
      // records in a rolled segment give the cleaner work again.
      const deadline = Date.now() + DEADLINE_MS;
      let records = compacted;
      for (let round = 2; valuesOf(records, 'user-3').length > 0; round++) {
        assert.ok(Date.now() < deadline, `the tombstone is still there after ${DEADLINE_MS / 1000} s`);
        await rollWith(round);
        await sleep(1000);
        records = await readPartition(topic, 0, cluster.bootstrap);
      }
      assert.deepEqual(
        ['user-1', 'user-2', 'user-3', 'user-4'].map((key) => valuesOf(records, key)),
        [['alice v2'], ['bob v2'], [], ['']],
      );
      await producer.close();
    }),
  TIMEOUT,
);
