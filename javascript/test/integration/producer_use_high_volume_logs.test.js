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

// Use case: an application ships its log lines, or metrics, to Kafka: many
// small records with no key, where throughput matters more than each
// record's latency. It waits a little to fill big batches (linger.ms,
// batch.size) and compresses them (zstd), and it does not wait for each
// record: it awaits send(), which keeps memory bounded, and counts failures
// in the callback. Every line lands once, in send order within its
// partition; the broker stores zstd batches; the producer sent many records
// a request, and its compression-rate-avg shows how much smaller the batches
// became.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { fetchBatches } = require('./_fetch_records');
const { BOOTSTRAP, TIMEOUT, clientConfigs, metricValue, newTopic, readPartition, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('high-volume logs');

const COUNT = 50_000;
const PARTITIONS = 3;

/**
 * Log line `seq`, as a service writes them: JSON, much alike.
 *
 * @param {number} seq
 */
function logLine(seq) {
  return JSON.stringify({
    ts: new Date(Date.UTC(2026, 11, 27, 10, 0, 0, seq)).toISOString(),
    level: seq % 50 === 0 ? 'WARN' : 'INFO',
    service: 'checkout',
    host: `web-${seq % 4}`,
    msg: 'request handled',
    path: '/api/cart',
    status: 200,
    ms: seq % 37,
    seq,
  });
}

it(
  '50,000 log lines with linger.ms, batch.size and zstd: each lands once, in send order within its partition, in zstd batches of many records',
  async () => {
    const topic = await newTopic('logs', PARTITIONS);
    const producer = stringProducer({ ...clientConfigs(), 'linger.ms': 50, 'batch.size': 256 * 1024, 'compression.type': 'zstd' });
    let delivered = 0;
    /** @type {Error[]} */
    const failures = [];
    /** @param {{ exception: Error | null }} outcome */
    const callback = ({ exception }) => {
      if (exception) failures.push(exception);
      else delivered++;
    };
    const started = Date.now();
    for (let seq = 0; seq < COUNT; seq++) await producer.send({ record: new ProducerRecord({ topic, value: logLine(seq) }), callback });
    await producer.flush();
    const ms = Date.now() - started;
    assert.deepEqual(failures, []);
    assert.equal(delivered, COUNT);

    const perRequest = metricValue(producer, 'records-per-request-avg', 'producer-metrics');
    const compression = metricValue(producer, 'compression-rate-avg', 'producer-metrics');
    console.log(`${COUNT} log lines in ${ms} ms; records-per-request-avg ${perRequest}, compression-rate-avg ${compression}`);
    assert.ok(perRequest !== null && perRequest > 100, `records-per-request-avg ${perRequest}`);
    assert.ok(compression !== null && compression > 0 && compression < 0.5, `compression-rate-avg ${compression}`);
    await producer.close();

    /** @type {number[]} */
    const seqs = [];
    for (let partition = 0; partition < PARTITIONS; partition++) {
      const { batches } = await fetchBatches(BOOTSTRAP, topic, partition);
      assert.deepEqual([...new Set(batches.map(({ codec }) => codec))], batches.length > 0 ? ['zstd'] : []);
      const inPartition = (await readPartition(topic, partition)).map(({ value }) => JSON.parse(String(value)).seq);
      assert.deepEqual(
        inPartition.filter((seq, i) => i > 0 && seq <= inPartition[i - 1]),
        [],
        `partition ${partition} out of send order`,
      );
      seqs.push(...inPartition);
    }
    assert.equal(seqs.length, COUNT);
    assert.equal(new Set(seqs).size, COUNT, 'each line once');
  },
  TIMEOUT,
);
