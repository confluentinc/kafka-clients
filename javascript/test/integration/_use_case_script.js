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

// A short-lived producing script, as a CLI tool, a cron job or a serverless
// function is, that the use-case tests run as a process of its own:
//   node _use_case_script.js <configs as JSON> <topic> <count> <close|no-close>
// It writes job-0 ... job-<count - 1>, each send() awaited, waits for every
// record's delivery, closes the producer unless told not to, and returns,
// leaving Node to exit by itself. It reports on stdout, one JSON object a
// line, with the milliseconds since the process started: `delivered` once
// Kafka has every record, and `closed`.

const { performance } = require('node:perf_hooks');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @param {string} event */
function report(event) {
  process.stdout.write(`${JSON.stringify({ event, ms: Math.round(performance.now()) })}\n`);
}

async function main() {
  const [configs = '{}', topic = '', count = '0', close = 'close'] = process.argv.slice(2);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  const futures = [];
  for (let i = 0; i < Number(count); i++)
    futures.push(await producer.send(new ProducerRecord({ topic, key: `job-${i}`, value: `job-${i}` })));
  for (const future of futures) await future.get();
  report('delivered');
  if (close === 'close') {
    await producer.close();
    report('closed');
  }
}

main().catch((e) => {
  process.stderr.write(`${e?.stack ?? e}\n`);
  process.exitCode = 1;
});
