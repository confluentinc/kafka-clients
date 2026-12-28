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

// Use case: records bigger than Kafka's 1 MB defaults, such as scanned
// documents or big JSON payloads, of 5 MB here. Two limits are raised for
// them: the producer's max.request.size, which it checks against each
// record's uncompressed size, and the topic's max.message.bytes, which the
// broker checks against each stored batch, compressed. The consumer reads
// them with its default fetch sizes: the broker returns a batch bigger than
// max.partition.fetch.bytes whole when it is the first one, so readers make
// progress, as Java's do. With compression, a document that shrinks below
// the topic's limit needs only the producer's limit raised.

const assert = require('node:assert/strict');
const { createHash, randomBytes } = require('node:crypto');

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
  tp,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('large records');

const MB = 1024 * 1024;
const LIMIT = 6 * MB;

/** @param {string} text */
function digest(text) {
  return createHash('sha256').update(text).digest('hex');
}

/**
 * Writes `documents` with `producer`, each send() awaited, and returns once
 * Kafka has every one.
 *
 * @param {import('@confluentinc/kafka-javascript/producer').KafkaProducer<string, string>} producer
 * @param {string} topic
 * @param {string[]} documents
 */
async function writeAll(producer, topic, documents) {
  const futures = [];
  for (const [i, document] of documents.entries())
    futures.push(await producer.send(new ProducerRecord({ topic, key: `document-${i}`, value: document })));
  for (const future of futures) await future.get();
}

/**
 * The digest of each value in `topic`, as a consumer with the default fetch
 * sizes reads it.
 *
 * @param {string} topic
 * @param {number} count
 */
async function readDigests(topic, count) {
  const reader = stringConsumer(appConfigs(freshName('archive')));
  await reader.assign([tp(topic)]);
  /** @type {[string | null, string][]} */
  const read = [];
  await pollUntil(
    reader,
    () => read.length >= count,
    (record) => void read.push([record.key, digest(String(record.value))]),
    `${count} documents`,
  );
  await reader.close();
  return read;
}

it(
  "5 MB documents land and are read whole once the producer's max.request.size and the topic's max.message.bytes are raised; the reader keeps its default fetch sizes",
  async () => {
    const topic = await newTopic('documents', 1, { configs: { 'max.message.bytes': String(LIMIT) } });
    const producer = stringProducer({ ...clientConfigs(), 'max.request.size': LIMIT });
    // Base64 of random bytes: 5 MB that compression cannot shrink.
    const documents = Array.from({ length: 4 }, () => randomBytes((5 * MB * 3) / 4).toString('base64'));
    await writeAll(producer, topic, documents);
    await producer.close();
    assert.deepEqual(
      await readDigests(topic, documents.length),
      documents.map((document, i) => [`document-${i}`, digest(document)]),
    );
  },
  TIMEOUT,
);

it(
  "with zstd, a 5 MB JSON document that shrinks below the topic's 1 MB limit needs only the producer's max.request.size raised",
  async () => {
    const topic = await newTopic('reports');
    const producer = stringProducer({ ...clientConfigs(), 'max.request.size': LIMIT, 'compression.type': 'zstd' });
    const rows = Array.from({ length: 85000 }, (_, i) => ({
      id: i,
      region: ['north', 'south', 'east', 'west'][i % 4],
      status: 'shipped',
      amount: i % 100,
    }));
    const report = JSON.stringify(rows);
    assert.ok(report.length > 4 * MB && report.length < LIMIT, `the report is ${report.length} bytes`);
    await writeAll(producer, topic, [report, report]);
    await producer.close();
    assert.deepEqual(await readDigests(topic, 2), [
      ['document-0', digest(report)],
      ['document-1', digest(report)],
    ]);
  },
  TIMEOUT,
);
