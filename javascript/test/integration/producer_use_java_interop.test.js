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

// Use case: Java and JavaScript applications share a topic: a Java service
// and a Node service both write customer events keyed by customer id, and
// readers count on one customer's events being in one partition. That holds
// only if both producers put a key on the same partition. Java's producer
// hashes keys with murmur2; this client's default hashes them with CRC-32,
// as librdkafka does (MIGRATION.md), so the Node service sets
// partitioner.type to Murmur2RandomPartitioner. Here Java's console producer
// (the test server runs Kafka's tools) and this client write the same keys,
// non-ASCII ones among them: with murmur2 every key lands where Java put it;
// with the default most do not. And Java's console consumer reads what this
// client wrote, keys, values and headers, as they were sent.

const assert = require('node:assert/strict');

const { RecordHeader } = require('@confluentinc/kafka-javascript/common/header');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { withTestServer } = require('../_test_server');
const {
  BOOTSTRAP,
  SKIP,
  SKIP_CLUSTER,
  TIMEOUT,
  clientConfigs,
  newTopic,
  readPartition,
  stringProducer,
  useCaseTests,
} = require('./_use_cases');

useCaseTests('Java interop');
if (SKIP_CLUSTER && !SKIP) console.log(`skipping the Java interop use-case tests that run Java's tools: ${SKIP_CLUSTER}`);
const it = SKIP_CLUSTER ? test.skip : test;

const PARTITIONS = 6;
const KEYS = [...Array.from({ length: 40 }, (_, i) => `customer-${i}`), 'kunde-müller', 'клиент-7', '顧客-42', 'cliente-ñ', 'emoji-🙂'];

/**
 * Where each writer's record of each key landed: writer -> key -> partition,
 * the writer being the value's prefix.
 *
 * @param {string} topic
 */
async function placements(topic) {
  /** @type {Map<string, Map<string, number>>} */
  const byWriter = new Map();
  for (let partition = 0; partition < PARTITIONS; partition++) {
    for (const { key, value } of await readPartition(topic, partition)) {
      const writer = String(value).split(':')[0];
      if (!byWriter.has(writer)) byWriter.set(writer, new Map());
      /** @type {Map<string, number>} */ (byWriter.get(writer)).set(String(key), partition);
    }
  }
  return byWriter;
}

it(
  "keyed records from Java's producer and from this client: with Murmur2RandomPartitioner each key lands where Java put it; with the default, most do not",
  () =>
    withTestServer(async (server) => {
      const topic = await newTopic('customers', PARTITIONS);
      const result = await server.runTool(
        'org.apache.kafka.tools.ConsoleProducer',
        ['--bootstrap-server', BOOTSTRAP, '--topic', topic, '--reader-property', 'parse.key=true', '--reader-property', 'key.separator=|'],
        { stdin: Buffer.from(KEYS.map((key) => `${key}|java:${key}\n`).join('')) },
      );
      assert.equal(result.exit_code, 0, `ConsoleProducer: ${result.stderr.toString()}`);

      for (const [writer, configs] of /** @type {const} */ ([
        ['murmur2', { 'partitioner.type': 'Murmur2RandomPartitioner' }],
        ['default', {}],
      ])) {
        const producer = stringProducer({ ...clientConfigs(), ...configs });
        for (const key of KEYS) await producer.send(new ProducerRecord({ topic, key, value: `${writer}:${key}` }));
        await producer.close();
      }

      const landed = await placements(topic);
      const java = /** @type {Map<string, number>} */ (landed.get('java'));
      assert.equal(java.size, KEYS.length);
      /** @param {string} writer */
      const elsewhere = (writer) => KEYS.filter((key) => landed.get(writer)?.get(key) !== java.get(key));
      assert.deepEqual(elsewhere('murmur2'), [], 'keys this client put elsewhere with murmur2');
      const moved = elsewhere('default');
      assert.ok(
        moved.length > KEYS.length / 2,
        `with the default partitioner only ${moved.length} of ${KEYS.length} keys landed elsewhere`,
      );
    }),
  TIMEOUT,
);

it(
  "Java's console consumer reads what this client wrote: keys, values and headers as sent, non-ASCII text and empty values included",
  () =>
    withTestServer(async (server) => {
      const topic = await newTopic('events');
      /** @type {{ key: string, value: string, headers: [string, string][] }[]} */
      const sent = [
        { key: 'order-1', value: '{"total":12.5,"currency":"EUR"}', headers: [['trace-id', 'abc-123']] },
        {
          key: 'kunde-müller',
          value: 'Grüße aus Köln',
          headers: [
            ['source', 'node'],
            ['lang', 'de'],
          ],
        },
        { key: '顧客-42', value: '注文が確定しました 🙂', headers: [] },
        { key: 'empty', value: '', headers: [['note', 'empty value']] },
      ];
      const producer = stringProducer(clientConfigs());
      for (const { key, value, headers } of sent) {
        await producer.send(
          new ProducerRecord({
            topic,
            partition: 0,
            key,
            value,
            headers: headers.map(([name, text]) => new RecordHeader({ key: name, value: Buffer.from(text) })),
          }),
        );
      }
      await producer.close();

      const result = await server.runTool(
        'org.apache.kafka.tools.consumer.ConsoleConsumer',
        [
          ['--bootstrap-server', BOOTSTRAP],
          ['--topic', topic],
          ['--from-beginning'],
          ['--max-messages', String(sent.length)],
          ['--timeout-ms', '30000'],
          ['--formatter-property', 'print.key=true'],
          ['--formatter-property', 'print.headers=true'],
          ['--formatter-property', 'key.separator=|'],
        ].flat(),
      );
      assert.equal(result.exit_code, 0, `ConsoleConsumer: ${result.stderr.toString()}`);
      assert.deepEqual(
        result.stdout.toString('utf8').split('\n').filter(Boolean),
        sent.map(
          ({ key, value, headers }) =>
            `${headers.length ? headers.map(([name, text]) => `${name}:${text}`).join(',') : 'NO_HEADERS'}|${key}|${value}`,
        ),
      );
    }),
  TIMEOUT,
);
