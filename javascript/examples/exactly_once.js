#!/usr/bin/env node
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

// Reads records from one topic, writes each value upper-cased to another, and
// commits what it read in the same transaction as what it wrote, so each input
// record is processed exactly once. Stops after max-records records (default
// 1) or when interrupted.
//
// Usage: node examples/exactly_once.js <bootstrap-servers> <input-topic> <output-topic> <group-id> <transactional-id> [max-records]

// The package's own name resolves inside the package (Node's self-reference
// through package.json `exports`), so this runs without an npm install.
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const {
  AuthorizationError,
  OutOfOrderSequenceError,
  ProducerFencedError,
  WakeupError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

const USAGE =
  'usage: node examples/exactly_once.js <bootstrap-servers> <input-topic> <output-topic> <group-id> <transactional-id> [max-records]';

/**
 * Seeks each partition the consumer has back to its group's committed
 * offset, or to the beginning when the group has none, so the records of an
 * aborted transaction are read again.
 *
 * @param {KafkaConsumer<string, string>} consumer the consumer
 */
async function rewind(consumer) {
  const assignment = consumer.assignment();
  const committed = await consumer.committed(assignment);
  for (const partition of assignment) {
    const offset = committed.get(partition);
    if (offset) await consumer.seek({ partition, offsetAndMetadata: offset });
    else await consumer.seekToBeginning([partition]);
  }
}

/**
 * Processes the records the command line asks for.
 *
 * @param {string[]} argv the command-line arguments
 * @returns {Promise<number>} the exit code
 */
async function main(argv) {
  const [bootstrap, input, output, group, transactionalId, max = '1'] = argv;
  if (!bootstrap || !input || !output || !group || !transactionalId) {
    console.error(USAGE);
    return 2;
  }
  // The consumer commits nothing itself: its offsets are committed by the
  // producer, with the transaction. read_committed skips the records of
  // aborted transactions upstream.
  const consumer = new KafkaConsumer({
    configs: {
      'bootstrap.servers': bootstrap,
      'group.id': group,
      'group.protocol': 'consumer',
      'enable.auto.commit': false,
      'isolation.level': 'read_committed',
      'auto.offset.reset': 'earliest',
    },
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new StringDeserializer(),
  });
  const producer = new KafkaProducer({
    configs: { 'bootstrap.servers': bootstrap, 'transactional.id': transactionalId },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  // Ctrl+C wakes the poll that is waiting, and the loop ends.
  const stop = () => consumer.wakeup();
  process.once('SIGINT', stop);
  let processed = 0;
  try {
    await producer.initTransactions();
    await consumer.subscribe([input]);
    while (processed < Number(max)) {
      const records = await consumer.poll(1000);
      if (records.isEmpty()) continue;
      try {
        await producer.beginTransaction();
        const sends = [];
        for (const record of records) {
          sends.push(
            producer.send(
              new ProducerRecord({ topic: output, partition: null, key: record.key, value: record.value?.toUpperCase() ?? null }),
            ),
          );
        }
        await Promise.all(sends);
        // The next offset of each partition read, committed only if the
        // transaction is.
        await producer.sendOffsetsToTransaction({ offsets: records.nextOffsets(), groupMetadata: consumer.groupMetadata() });
        await producer.commitTransaction();
      } catch (e) {
        if (e instanceof ProducerFencedError || e instanceof OutOfOrderSequenceError || e instanceof AuthorizationError) throw e;
        if (!(e instanceof KafkaError)) throw e;
        // The transaction is aborted, and the records it held are read again.
        console.error(`aborted: ${e.name}: ${e.message}`);
        await producer.abortTransaction();
        await rewind(consumer);
        continue;
      }
      for (const record of records) {
        console.log(`${record.topic}-${record.partition}@${record.offset} ${record.value} -> ${output}`);
        processed++;
      }
    }
  } catch (e) {
    if (!(e instanceof WakeupError)) throw e;
  } finally {
    process.removeListener('SIGINT', stop);
    await producer.close();
    await consumer.close();
  }
  return 0;
}

main(process.argv.slice(2)).then(
  (code) => {
    process.exitCode = code;
  },
  (/** @type {unknown} */ error) => {
    console.error(error instanceof Error ? `${error.name}: ${error.message}` : String(error));
    process.exitCode = 1;
  },
);
