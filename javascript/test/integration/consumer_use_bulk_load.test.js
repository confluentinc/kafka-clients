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

// Use case: a bulk loader takes a large batch, inserts it in one statement and
// commits once per batch. max.poll.records caps the batch; a failed insert
// commits nothing, and the loader reads the same batch again.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('bulk load');

it(
  'a loader inserting each poll batch in one statement and committing once per batch: batches of at most max.poll.records, every row once, in order',
  async () => {
    const topic = await newTopic('rows');
    await produce(topic, values('row', 500));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 200 }));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const table = [];
    /** @type {number[]} */
    const statements = [];
    let commits = 0;
    while (table.length < 500) {
      const batch = await nextBatch(consumer);
      const rows = [...batch].map((record) => String(record.value));
      table.push(...rows);
      statements.push(rows.length);
      await consumer.commitSync();
      commits++;
    }
    assert.ok(
      statements.every((size) => size <= 200),
      `statement sizes ${statements}`,
    );
    assert.equal(Math.max(...statements), 200, `statement sizes ${statements}`);
    assert.equal(commits, statements.length, 'one commit per statement');
    assert.deepEqual(
      table,
      values('row', 500).map((r) => r.value),
    );
    assert.equal(await committedOffset(group, tp(topic)), 500n);
  },
  TIMEOUT,
);

it(
  'a failed insert commits nothing: the loader seeks back to the batch and loads it whole, once',
  async () => {
    const topic = await newTopic('rows');
    await produce(topic, values('row', 300));
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group, { 'max.poll.records': 100 }));
    await consumer.subscribe([topic]);
    /** @type {string[]} */
    const table = [];
    let loaded = 0;
    let failures = 0;
    while (table.length < 300) {
      const batch = await nextBatch(consumer);
      const rows = [...batch].map((record) => String(record.value));
      // The database refuses the second batch once, and the statement inserts nothing.
      if (loaded === 1 && failures === 0) {
        failures++;
        for (const partition of batch.partitions()) {
          const first = batch.records(partition)[0];
          assert.ok(first);
          await consumer.seek({ partition, offset: first.offset });
        }
        continue;
      }
      table.push(...rows);
      await consumer.commitSync();
      loaded++;
    }
    assert.equal(failures, 1);
    assert.deepEqual(
      table,
      values('row', 300).map((r) => r.value),
    );
    assert.equal(await committedOffset(group, tp(topic)), 300n);
  },
  TIMEOUT,
);
