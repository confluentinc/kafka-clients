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

// Use case: a bulk import, such as a nightly export of a database table, or
// a backfill: far more data than fits in memory, written as fast as Kafka
// takes it. The importer awaits each send(), which waits while the
// producer's buffer (buffer.memory) is full, keeps no future, and counts
// failures in the callback; so its memory stays flat however much it
// writes. Here it writes 300 MB in three rounds through a 16 MB buffer: the
// process's resident memory grows in the first round and hardly at all in
// the next two, and every record lands once, in order.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  pollUntil,
  stringConsumer,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('bulk import');

const ROUNDS = 3;
const PER_ROUND = 50_000;
const VALUE_BYTES = 2048;

it(
  '300 MB through a 16 MB buffer, each send() awaited and no future kept: resident memory stays flat after the first round, and every record lands once, in order',
  async () => {
    const topic = await newTopic('import');
    const producer = stringProducer({ ...clientConfigs(), 'buffer.memory': 16 * 1024 * 1024, 'batch.size': 256 * 1024, 'linger.ms': 20 });
    const padding = 'x'.repeat(VALUE_BYTES - 20);
    /** @type {Error[]} */
    const failures = [];
    /** @param {{ exception: Error | null }} outcome */
    const callback = ({ exception }) => {
      if (exception) failures.push(exception);
    };
    let peak = process.memoryUsage.rss();
    const sampler = setInterval(() => {
      peak = Math.max(peak, process.memoryUsage.rss());
    }, 20);
    /** @type {number[]} */
    const peaks = [];
    const started = Date.now();
    try {
      for (let round = 0; round < ROUNDS; round++) {
        for (let i = round * PER_ROUND; i < (round + 1) * PER_ROUND; i++) {
          await producer.send({
            record: new ProducerRecord({ topic, key: String(i), value: `${String(i).padStart(12, '0')}:${padding}` }),
            callback,
          });
        }
        await producer.flush();
        peaks.push(peak);
      }
    } finally {
      clearInterval(sampler);
    }
    const seconds = (Date.now() - started) / 1000;
    const mb = (ROUNDS * PER_ROUND * VALUE_BYTES) / 1e6;
    console.log(
      `${mb.toFixed(0)} MB in ${seconds.toFixed(1)} s (${(mb / seconds).toFixed(0)} MB/s); peak RSS after each round: ${peaks.map((p) => (p / 1e6).toFixed(0)).join(', ')} MB`,
    );
    assert.deepEqual(failures, []);
    await producer.close();
    const laterGrowth = /** @type {number} */ (peaks.at(-1)) - peaks[0];
    assert.ok(laterGrowth < 64e6, `resident memory grew ${(laterGrowth / 1e6).toFixed(0)} MB after the first round`);

    // Every record once, in order, read back by a consumer that keeps none.
    let next = 0;
    let outOfOrder = 0;
    const consumer = stringConsumer(appConfigs(freshName('group')));
    await consumer.subscribe([topic]);
    await pollUntil(
      consumer,
      () => next >= ROUNDS * PER_ROUND,
      (record) => {
        if (record.key !== String(next)) outOfOrder++;
        next++;
      },
      'every record',
    );
    await consumer.close();
    assert.equal(outOfOrder, 0, 'records out of order or repeated');
  },
  TIMEOUT,
);
