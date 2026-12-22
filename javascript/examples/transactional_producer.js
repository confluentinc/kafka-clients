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

// Produces a batch of records in a single transaction, and prints how many it
// committed.
//
// Usage: node examples/transactional_producer.js <bootstrap-servers> <topic> <transactional-id> [count]

// The package's own name resolves inside the package (Node's self-reference
// through package.json `exports`), so this runs without an npm install.
const { KafkaError } = require('@confluentinc/kafka-javascript/common');
const { AuthorizationError, OutOfOrderSequenceError, ProducerFencedError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/**
 * Produces the transaction the command line describes.
 *
 * @param {string[]} argv the command-line arguments
 * @returns {Promise<number>} the exit code
 */
async function main(argv) {
  const [bootstrap, topic, transactionalId, count = '10'] = argv;
  if (!bootstrap || !topic || !transactionalId) {
    console.error('usage: node examples/transactional_producer.js <bootstrap-servers> <topic> <transactional-id> [count]');
    return 2;
  }
  // transactional.id enables transactions and idempotence; one producer
  // instance at a time may use it.
  const producer = new KafkaProducer({
    configs: { 'bootstrap.servers': bootstrap, 'transactional.id': transactionalId },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  try {
    await producer.initTransactions();
    try {
      await producer.beginTransaction();
      // A record is in the transaction once its send() has resolved: the
      // sends are awaited together, before the commit. Their futures are not:
      // commitTransaction() fails if a record could not be delivered.
      const sends = [];
      for (let i = 0; i < Number(count); i++) {
        sends.push(producer.send(new ProducerRecord({ topic, partition: null, key: `key-${i}`, value: `value-${i}` })));
      }
      await Promise.all(sends);
      await producer.commitTransaction();
    } catch (e) {
      // The producer can't recover from these: close it, as the finally does.
      if (e instanceof ProducerFencedError || e instanceof OutOfOrderSequenceError || e instanceof AuthorizationError) throw e;
      // Any other error of the client aborts the transaction, which the app
      // may then retry.
      if (e instanceof KafkaError) await producer.abortTransaction();
      throw e;
    }
    console.log(`Committed a transaction of ${count} records to topic ${topic}`);
  } finally {
    await producer.close();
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
