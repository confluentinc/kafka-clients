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

// Use case: an application saves each event to a database and marks it done
// only after the write, by committing after it. A restart then resumes at the
// first event it had not marked: what it wrote without committing comes again,
// and nothing is skipped.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  pollUntil,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('commit after write');

it(
  'committing after each batch is written: a restart resumes at the first uncommitted record, so the store holds every event once',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 10));
    const group = freshName('group');
    /** @type {Map<string, string>} the store: an upsert by offset */
    const store = new Map();

    const first = stringConsumer(appConfigs(group, { 'max.poll.records': 5 }));
    await first.subscribe([topic]);
    const saved = await nextBatch(first);
    for (const record of saved) store.set(String(record.offset), String(record.value));
    await first.commitSync();
    const resumeAt = BigInt(saved.count());
    assert.equal(await committedOffset(group, tp(topic)), resumeAt);
    // The next batch is written, and the application stops before it commits.
    const unmarked = await nextBatch(first);
    for (const record of unmarked) store.set(String(record.offset), String(record.value));
    assert.equal(await committedOffset(group, tp(topic)), resumeAt, 'nothing commits but the application');
    await first.close();

    const second = stringConsumer(appConfigs(group, { 'max.poll.records': 5 }));
    await second.subscribe([topic]);
    /** @type {bigint[]} */
    const offsets = [];
    await pollUntil(
      second,
      () => offsets.length > 0 && offsets[offsets.length - 1] === 9n,
      (record) => {
        offsets.push(record.offset);
        store.set(String(record.offset), String(record.value));
      },
      'the restart reaching the last record',
    );
    await second.commitSync();
    assert.equal(offsets[0], resumeAt, 'the restart starts at the commit');
    assert.deepEqual(
      offsets,
      Array.from({ length: 10 - Number(resumeAt) }, (_, i) => resumeAt + BigInt(i)),
    );
    assert.deepEqual(
      [...store.entries()].sort(([a], [b]) => Number(a) - Number(b)),
      Array.from({ length: 10 }, (_, i) => [String(i), `order-${i}`]),
    );
    assert.equal(await committedOffset(group, tp(topic)), 10n);
  },
  TIMEOUT,
);

it(
  'committing each record after its write, as the offset after it: a stop inside a batch repeats nothing',
  async () => {
    const topic = await newTopic('payments');
    await produce(topic, values('payment', 8));
    const group = freshName('group');
    /** @type {string[]} */
    const written = [];

    const first = stringConsumer(appConfigs(group));
    await first.subscribe([topic]);
    const batch = await nextBatch(first);
    assert.ok(batch.count() > 3, `a batch of ${batch.count()} records`);
    // The application writes and commits three records, then stops inside
    // the batch.
    for (const record of [...batch].slice(0, 3)) {
      written.push(String(record.value));
      const offsets = new TopicPartitionMap();
      offsets.set(tp(topic, record.partition), new OffsetAndMetadata(record.offset + 1n));
      await first.commitSync(offsets);
    }
    await first.close();

    const second = stringConsumer(appConfigs(group));
    await second.subscribe([topic]);
    await pollUntil(
      second,
      () => written.length === 8,
      (record) => void written.push(String(record.value)),
      'the restart reaching the last record',
    );
    await second.commitSync();
    assert.deepEqual(
      written,
      values('payment', 8).map((r) => r.value),
    );
    assert.equal(await committedOffset(group, tp(topic)), 8n);
  },
  TIMEOUT,
);
