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

// Use case: each record needs an awaited call (HTTP, a database). The
// application handles a poll batch's partitions in parallel and each
// partition's records one after another, so order holds within a partition,
// commits with commitAsync after each batch, and with commitSync before it
// closes.

const assert = require('node:assert/strict');

const {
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
} = require('./_use_cases');

const it = useCaseTests('async per partition');

it(
  'awaited work per record, partitions in parallel: order kept per partition, every record once, commitAsync callbacks all succeed, the final commitSync covers the rest',
  async () => {
    const partitions = 3;
    const topic = await newTopic('requests', partitions);
    await produce(
      topic,
      [0, 1, 2].flatMap((p) => values(`p${p}`, 10, p)),
    );
    const group = freshName('group');
    const consumer = stringConsumer(appConfigs(group));
    await consumer.subscribe([topic]);

    /** @type {Map<number, string[]>} */
    const handled = new Map([0, 1, 2].map((p) => [p, []]));
    let inFlight = 0;
    let mostInFlight = 0;
    /** @type {(Error | null)[]} */
    const callbacks = [];
    let commits = 0;
    /** @param {string} value */
    async function call(value) {
      inFlight++;
      mostInFlight = Math.max(mostInFlight, inFlight);
      await sleep(5 + (value.length % 3) * 5);
      inFlight--;
    }

    const deadline = Date.now() + 60000;
    while ([...handled.values()].some((list) => list.length < 10)) {
      assert.ok(Date.now() < deadline, `handled ${[...handled.values()].map((l) => l.length)} within 60 s`);
      const batch = await consumer.poll(200);
      if (batch.isEmpty()) continue;
      await Promise.all(
        [...batch.partitions()].map(async (partition) => {
          for (const record of batch.records(partition)) {
            await call(String(record.value));
            handled.get(record.partition)?.push(String(record.value));
          }
        }),
      );
      await consumer.commitAsync(({ exception }) => void callbacks.push(exception));
      commits++;
    }
    await consumer.commitSync();

    for (let p = 0; p < partitions; p++)
      assert.deepEqual(
        handled.get(p),
        values(`p${p}`, 10, p).map((r) => r.value),
        `partition ${p}`,
      );
    assert.ok(mostInFlight >= 2, `at most ${mostInFlight} calls at once`);
    assert.equal(callbacks.length, commits, 'commitSync runs the callbacks of the commits before it');
    assert.deepEqual(
      callbacks.filter((e) => e !== null),
      [],
    );
    for (let p = 0; p < partitions; p++) assert.equal(await committedOffset(group, tp(topic, p)), 10n, `partition ${p}`);
  },
  TIMEOUT,
);
