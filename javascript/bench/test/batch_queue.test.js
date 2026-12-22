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

// The EOS consumers' poll() over run({ eachBatch }).

const test = require('node:test');
const assert = require('node:assert/strict');

const { BatchQueue, nextOffsets } = require('../backends/batch_queue');

/**
 * Records of one partition from an offset.
 *
 * @param {number} partition the partition
 * @param {number} from the first offset
 * @param {number} n how many
 * @returns {Array<{key: null, value: Buffer, partition: number, offset: bigint}>} the records
 */
function records(partition, from, n) {
  return Array.from({ length: n }, (_, j) => ({ key: null, value: Buffer.from('v'), partition, offset: BigInt(from + j) }));
}

const tick = () => new Promise((resolve) => setImmediate(resolve));

test("a poll takes up to max records across the partitions' batches, as a Java poll", async () => {
  const q = new BatchQueue(5);
  // Below the capacity, an eachBatch returns at once: the next one queues.
  await q.put(records(1, 0, 2));
  await q.put(records(2, 7, 2));
  const got = await q.take(5, 100);
  assert.deepEqual(
    got.map((r) => `${r.partition}@${r.offset}`),
    ['1@0', '1@1', '2@7', '2@8'],
  );
  assert.deepEqual(await q.take(5, 10), []);
});

test("an eachBatch waits once a poll's worth of records waits, until a poll takes some", async () => {
  const q = new BatchQueue(5);
  await q.put(records(0, 0, 3));
  let returned = false;
  const second = q.put(records(1, 0, 4)).then(() => {
    returned = true;
  });
  await tick();
  assert.equal(returned, false, 'seven records wait, at least the capacity');
  const first = await q.take(5, 100);
  assert.deepEqual(
    first.map((r) => `${r.partition}@${r.offset}`),
    ['0@0', '0@1', '0@2', '1@0', '1@1'],
  );
  await second;
  assert.equal(returned, true);
  const rest = await q.take(5, 100);
  assert.deepEqual(
    rest.map((r) => `${r.partition}@${r.offset}`),
    ['1@2', '1@3'],
  );
});

test('take() waits for a put(), and returns none on a timeout', async () => {
  const q = new BatchQueue(10);
  const started = Date.now();
  assert.deepEqual(await q.take(10, 50), []);
  assert.ok(Date.now() - started >= 40);
  const waiting = q.take(10, 5000);
  await q.put(records(3, 4, 1));
  assert.deepEqual(
    (await waiting).map((r) => r.offset),
    [4n],
  );
});

test('close() releases every put() and every take()', async () => {
  const q = new BatchQueue(2);
  const put = q.put(records(0, 0, 3));
  q.close();
  await put;
  assert.deepEqual(await q.take(5, 5000), []);
  await q.put(records(0, 3, 1));
});

test('nextOffsets: per partition, the highest offset taken plus one', () => {
  const taken = [...records(3, 5, 2), ...records(1, 9, 1), { key: null, value: null, partition: 3, offset: 4n }];
  assert.deepEqual(nextOffsets('src', taken), [
    {
      topic: 'src',
      partitions: [
        { partition: 3, offset: '7' },
        { partition: 1, offset: '10' },
      ],
    },
  ]);
});
