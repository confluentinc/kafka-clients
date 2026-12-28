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

// A script that ends with process.exit(), as a CLI tool does whose author
// added the call because the script did not end by itself, or an app whose
// uncaughtException handler exits, that the use-case tests run as a process
// of its own:
//   node _use_case_exit_script.js <configs as JSON> <topic> <count> <ending>
// It writes job-0 ... job-<count - 1>, each send() awaited, reports `sent`,
// and ends as <ending> says:
//   exit         process.exit(0) at once
//   flush-exit   await producer.flush(), then process.exit(0)
//   close-exit   await producer.close(), then process.exit(0)
//   crash        an error thrown, whose uncaughtException handler calls
//                process.exit(1)
//   crash-close  an error thrown, whose handler closes the producer with a
//                5 s timeout, then calls process.exit(1)
// It reports on stdout, one JSON object a line, with the milliseconds since
// its last send() resolved: `sent`, and `exiting` just before it exits.

const { performance } = require('node:perf_hooks');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

let sentAt = 0;

/** @param {string} event */
function report(event) {
  process.stdout.write(`${JSON.stringify({ event, ms: Math.round(performance.now() - sentAt) })}\n`);
}

/** @param {number} code */
function exit(code) {
  report('exiting');
  process.exit(code);
}

async function main() {
  const [configs = '{}', topic = '', count = '0', ending = 'exit'] = process.argv.slice(2);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  process.on('uncaughtException', (error) => {
    process.stderr.write(`crashed: ${error.message}\n`);
    if (ending === 'crash-close') void producer.close({ timeout: 5000 }).finally(() => exit(1));
    else exit(1);
  });
  for (let i = 0; i < Number(count); i++) {
    await producer.send({ record: new ProducerRecord({ topic, key: `job-${i}`, value: `job-${i}` }) });
  }
  sentAt = performance.now();
  report('sent');
  if (ending === 'crash' || ending === 'crash-close') {
    setImmediate(() => {
      throw new Error('the job failed after sending');
    });
    return;
  }
  if (ending === 'flush-exit') await producer.flush();
  if (ending === 'close-exit') await producer.close();
  exit(0);
}

main().catch((e) => {
  process.stderr.write(`${e?.stack ?? e}\n`);
  process.exitCode = 1;
});
