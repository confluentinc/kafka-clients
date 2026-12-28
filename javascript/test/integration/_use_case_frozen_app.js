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

// A producing function that its platform freezes between requests, as a
// serverless platform freezes an idle function: the use-case tests run it as
// a process of its own,
//   node _use_case_frozen_app.js <configs as JSON> <topic>
// freeze it with SIGSTOP and wake it with SIGCONT. It makes its producer
// once, at start, as such a function does outside its handler, and writes a
// first record. Each SIGUSR2 is a request: the app writes request-<n> and
// awaits the record's delivery. It reports on stdout, one JSON object a
// line: `ready` once the first record is delivered; for each request `sent`
// once its send() resolved, then `delivered` with the milliseconds from the
// request to the delivery, or `failed` with the error's class and message.

const { performance } = require('node:perf_hooks');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', topic = ''] = process.argv.slice(2);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  await (await producer.send(new ProducerRecord({ topic, key: 'start', value: 'start' }))).get();
  report({ event: 'ready' });

  let requests = 0;
  process.on('SIGUSR2', () => {
    const n = requests++;
    const start = performance.now();
    (async () => {
      const future = await producer.send(new ProducerRecord({ topic, key: `request-${n}`, value: `request-${n}` }));
      report({ event: 'sent', n });
      await future.get();
      report({ event: 'delivered', n, ms: Math.round(performance.now() - start) });
    })().catch((e) => {
      const error = e?.cause ?? e;
      report({ event: 'failed', n, ms: Math.round(performance.now() - start), error: error?.constructor?.name, message: error?.message });
    });
  });
}

main().catch((e) => {
  process.stderr.write(`${e?.stack ?? e}\n`);
  process.exitCode = 1;
});
