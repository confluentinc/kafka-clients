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

// A consumer application the use-case tests run as a process of its own:
//   node _use_case_app.js <configs as JSON> <topic> [max-records]
// It reports on stdout, one JSON object a line: `assigned` and `revoked` with
// the partitions, `record` with each record's partition and offset,
// `committed`, `closed`. Unless its configs turn auto-commit on, it commits
// after each batch it handled. It stops as a deployed application does, on
// SIGTERM or after max-records records: it commits what it handled, closes
// the consumer and returns, leaving Node to exit by itself.

const { StringDeserializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', topic = '', max] = process.argv.slice(2);
  const parsed = JSON.parse(configs);
  const autoCommit = parsed['enable.auto.commit'] === true;
  const limit = max === undefined ? Infinity : Number(max);
  const consumer = new KafkaConsumer({
    configs: parsed,
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new StringDeserializer(),
  });
  // wakeup() is kept for the next call that can throw WakeupError: one that
  // arrives after the loop would fail the final commit instead of the loop.
  let looping = true;
  process.once('SIGTERM', () => {
    if (looping) consumer.wakeup();
  });
  let handled = 0;
  try {
    await consumer.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => report({ event: 'assigned', partitions: [...partitions].map(String) }),
        onPartitionsRevoked: ({ partitions }) => report({ event: 'revoked', partitions: [...partitions].map(String) }),
      },
    });
    while (handled < limit) {
      const records = await consumer.poll(1000);
      for (const record of records) {
        report({ event: 'record', partition: record.partition, offset: String(record.offset), value: record.value });
        handled++;
      }
      if (!records.isEmpty() && !autoCommit) {
        await consumer.commitSync();
        report({ event: 'committed' });
      }
    }
  } catch (e) {
    if (!(e instanceof WakeupError)) throw e;
  } finally {
    looping = false;
    // Every record a poll returned was handled before the next call that
    // wakeup() can interrupt, so the consumer's position is what was handled.
    if (!autoCommit) {
      await consumer.commitSync();
      report({ event: 'committed' });
    }
    await consumer.close();
    report({ event: 'closed' });
  }
}

main().catch((/** @type {unknown} */ e) => {
  report({ event: 'error', message: e instanceof Error ? `${e.name}: ${e.message}` : String(e) });
  process.exitCode = 1;
});
