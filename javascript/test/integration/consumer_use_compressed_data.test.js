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

// Use case: the application reads data that other applications wrote, with
// whatever compression their producers chose: gzip, snappy, lz4 or zstd, or
// none, and often several of them in one partition. Here Java's console
// producer (the test server runs Kafka's tools) and this client's producer
// each write a batch with each codec, one after another in one partition; the
// consumer reads every record in order, intact. A large value that compresses
// well arrives whole although it is four times max.partition.fetch.bytes:
// the fetch limits count the compressed bytes the broker holds.

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');

const { withTestServer } = require('../_test_server');
const { fetchBatches } = require('./_fetch_records');
const {
  BOOTSTRAP,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  stringConsumer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('compressed data');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the compressed data use-case test that runs Java's producer: ${SKIP_CLUSTER}`);
const withJava = SKIP_CLUSTER ? test.skip : test;

const CODECS = ['none', 'gzip', 'snappy', 'lz4', 'zstd'];

/**
 * A value that compresses well, as telemetry does.
 *
 * @param {string} name
 */
function reading(name) {
  return `${name} ${'temperature=21.5;humidity=40;'.repeat(20)}`;
}

withJava(
  "batches of each codec, from Java's producer and from this client's, mixed in one partition: every record read in order, intact",
  () =>
    withTestServer(async (server) => {
      const topic = await newTopic('telemetry');
      /** @type {[string, string][]} */
      const expected = [];
      for (const codec of CODECS) {
        // Java's console producer: a record a line, its key before the ':'.
        const lines = Array.from(
          { length: 20 },
          (_, i) => /** @type {[string, string]} */ ([`java-${codec}-${i}`, reading(`java-${codec}-${i}`)]),
        );
        const result = await server.runTool(
          'org.apache.kafka.tools.ConsoleProducer',
          [
            ['--bootstrap-server', BOOTSTRAP],
            ['--topic', topic],
            ['--producer-property', `compression.type=${codec}`],
            ['--producer-property', 'linger.ms=500'],
            ['--property', 'parse.key=true'],
            ['--property', 'key.separator=:'],
          ].flat(),
          { stdin: Buffer.from(lines.map(([key, value]) => `${key}:${value}\n`).join('')) },
        );
        assert.equal(result.exit_code, 0, `ConsoleProducer with ${codec}: ${result.stderr.toString()}`);
        expected.push(...lines);

        /** @type {[string, string][]} */
        const ours = Array.from({ length: 20 }, (_, i) => [`js-${codec}-${i}`, reading(`js-${codec}-${i}`)]);
        await produce(
          topic,
          ours.map(([key, value]) => ({ key, value, partition: 0 })),
          { 'compression.type': /** @type {any} */ (codec), 'linger.ms': 100 },
        );
        expected.push(...ours);
      }

      // The partition holds batches of every codec.
      const { batches } = await fetchBatches(BOOTSTRAP, topic, 0);
      assert.deepEqual([...new Set(batches.map((batch) => batch.codec))].sort(), [...CODECS].sort());

      /** @type {[string, string][]} */
      const read = [];
      const consumer = stringConsumer(appConfigs(freshName('group')));
      await consumer.subscribe([topic]);
      await pollUntil(
        consumer,
        () => read.length >= expected.length,
        (record) => void read.push([String(record.key), String(record.value)]),
        'every record',
      );
      assert.deepEqual(read, expected);
    }),
  TIMEOUT,
);

it(
  'a 4 MB value that zstd shrinks to a few KB arrives whole, with the default 1 MB max.partition.fetch.bytes',
  async () => {
    const topic = await newTopic('reports');
    const value = JSON.stringify({ rows: Array.from({ length: 60_000 }, (_, i) => ({ id: i % 100, status: 'ok' })) }).padEnd(
      4 * 1024 * 1024,
      ' ',
    );
    await produce(topic, [{ key: 'report', value, partition: 0 }], { 'compression.type': 'zstd', 'max.request.size': 8 * 1024 * 1024 });
    const { batches } = await fetchBatches(BOOTSTRAP, topic, 0);
    assert.deepEqual(
      batches.map((batch) => batch.codec),
      ['zstd'],
    );

    /** @type {string[]} */
    const read = [];
    const consumer = stringConsumer(appConfigs(freshName('group')));
    await consumer.subscribe([topic]);
    await pollUntil(
      consumer,
      () => read.length >= 1,
      (record) => void read.push(String(record.value)),
      'the report',
    );
    const [report = ''] = read;
    assert.equal(report.length, value.length);
    assert.equal(createHash('sha256').update(report).digest('hex'), createHash('sha256').update(value).digest('hex'));
  },
  TIMEOUT,
);
