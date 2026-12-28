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

// Use case: an application that writes records also does CPU-bound work on
// Node's one JavaScript thread, such as parsing a huge JSON document or
// resizing an image, which blocks the event loop for seconds. Records it sent
// just before still go out and land while the loop is blocked: the producer
// sends from the core's own threads, not from JavaScript. Their callbacks and
// futures, which run on the JavaScript thread, run once the loop is free.
// The producer's timeouts run on the core's threads too, so a block longer
// than delivery.timeout.ms fails no record that landed meanwhile. The topic
// stamps each record with the broker's append time (LogAppendTime), which
// tells when it landed.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, newTopic, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('busy event loop');

const RECORDS = 500;
const BLOCK_MS = 3000;

/**
 * Blocks the event loop for `ms`, as CPU-bound work does.
 *
 * @param {number} ms
 */
function busyFor(ms) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    // the CPU-bound work
  }
}

it(
  'records sent just before a 3 s block of the event loop land during the block, even with a shorter delivery.timeout.ms; their callbacks run once the loop is free, each with success',
  async () => {
    const topic = await newTopic('busy-app', 1, { configs: { 'message.timestamp.type': 'LogAppendTime' } });
    const producer = stringProducer({
      ...clientConfigs(),
      'linger.ms': 100,
      'request.timeout.ms': 1000,
      'delivery.timeout.ms': 1500,
    });
    await (await producer.send(new ProducerRecord({ topic, key: 'warm-up', value: 'warm-up' }))).get();

    /** @type {{ at: number, failed: boolean }[]} */
    const callbacks = [];
    const futures = [];
    for (let i = 0; i < RECORDS; i++) {
      futures.push(
        await producer.send({
          record: new ProducerRecord({ topic, key: `image-${i}`, value: `resized-${i}` }),
          callback: ({ exception }) => void callbacks.push({ at: Date.now(), failed: exception !== null }),
        }),
      );
    }
    const blockStart = Date.now();
    busyFor(BLOCK_MS);
    const blockEnd = Date.now();
    for (const future of futures) await future.get();
    await producer.close();

    const batches = (await fetchBatches(BOOTSTRAP, topic, 0)).batches.filter((batch) => !batch.control && batch.baseOffset > 0);
    assert.equal(
      batches.reduce((sum, batch) => sum + batch.count, 0),
      RECORDS,
    );
    for (const batch of batches) {
      assert.ok(batch.logAppendTime, 'the broker stamps the append time');
      const landed = Number(batch.maxTimestamp);
      assert.ok(
        landed >= blockStart && landed < blockEnd,
        `a batch landed ${landed - blockStart} ms into the ${blockEnd - blockStart} ms block`,
      );
    }
    assert.equal(callbacks.length, RECORDS);
    assert.ok(
      callbacks.every(({ at }) => at >= blockEnd),
      'the callbacks run once the loop is free',
    );
    assert.deepEqual(
      callbacks.filter(({ failed }) => failed),
      [],
      'no record fails, though the block outlasted delivery.timeout.ms',
    );
  },
  TIMEOUT,
);
