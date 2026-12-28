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

// An exactly-once application the use-case tests run as a process of its own:
//   node _use_case_transform_app.js <configs as JSON> <input> <output> <group> <transactional.id> <work-ms>
// It reads the input in batches of up to 5 at read_committed and writes each
// batch's values in upper case to the output in a transaction with the
// batch's offsets; each batch's work takes work-ms, after its results are
// sent and before the commit. It stops as a deployed application does, on
// SIGTERM: once the work in progress is done it gives up the batch instead
// of committing it, closes its consumer and its producer, whose close()
// aborts the open transaction, and returns, leaving Node to exit by itself.
// It reports on stdout, one JSON object a line: `sent` with the offsets of
// each batch it begins, `committed`, `abandoned` and `closed`.

const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', input = '', output = '', group = '', transactionalId = '', workMs = '0'] = process.argv.slice(2);
  const consumer = new KafkaConsumer({
    configs: {
      ...JSON.parse(configs),
      'group.protocol': 'consumer',
      'group.id': group,
      'auto.offset.reset': 'earliest',
      'enable.auto.commit': false,
      'isolation.level': 'read_committed',
      'max.poll.records': 5,
    },
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new StringDeserializer(),
  });
  const producer = new KafkaProducer({
    configs: { ...JSON.parse(configs), 'transactional.id': transactionalId },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  let stopping = false;
  process.once('SIGTERM', () => {
    stopping = true;
  });
  await producer.initTransactions();
  await consumer.subscribe([input]);
  while (!stopping) {
    const batch = await consumer.poll(200);
    if (batch.isEmpty()) continue;
    await producer.beginTransaction();
    for (const record of batch) {
      await producer.send(new ProducerRecord({ topic: output, partition: 0, key: null, value: String(record.value).toUpperCase() }));
    }
    report({ event: 'sent', offsets: [...batch].map((record) => Number(record.offset)) });
    await new Promise((resolve) => setTimeout(resolve, Number(workMs)));
    if (stopping) {
      report({ event: 'abandoned', count: batch.count() });
      break;
    }
    await producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: consumer.groupMetadata() });
    await producer.commitTransaction();
    report({ event: 'committed', count: batch.count() });
  }
  await consumer.close();
  await producer.close();
  report({ event: 'closed' });
}

main().catch((/** @type {unknown} */ e) => {
  report({ event: 'error', message: e instanceof Error ? `${e.name}: ${e.message}` : String(e) });
  process.exitCode = 1;
});
