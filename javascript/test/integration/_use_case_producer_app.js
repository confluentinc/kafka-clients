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

// A producing application the use-case tests run as a process of its own:
//   node _use_case_producer_app.js <configs as JSON> <topic> [close-timeout-ms]
// It writes event-0, event-1, ... to the topic, 50 records every 5 ms, each
// send() awaited, and counts each record's outcome in its callback. It stops
// as a deployed application does, on SIGTERM: it stops writing, closes the
// producer, which sends what it holds (for at most close-timeout-ms when
// given), and returns, leaving Node to exit by itself. It reports on stdout,
// one JSON object a line: `producing` once the first record is delivered,
// `stopping` and `closed`, with the counts of records accepted, delivered and
// failed.

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', topic = '', closeTimeout] = process.argv.slice(2);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  let stopping = false;
  process.once('SIGTERM', () => {
    stopping = true;
  });
  let accepted = 0;
  let delivered = 0;
  let failed = 0;
  /** @param {{ exception: Error | null }} outcome */
  const callback = ({ exception }) => {
    if (exception) failed++;
    else if (++delivered === 1) report({ event: 'producing' });
  };
  while (!stopping) {
    for (let i = 0; i < 50 && !stopping; i++) {
      await producer.send({ record: new ProducerRecord({ topic, value: `event-${accepted}` }), callback });
      accepted++;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  report({ event: 'stopping', accepted, delivered });
  if (closeTimeout === undefined) await producer.close();
  else await producer.close({ timeout: Number(closeTimeout) });
  report({ event: 'closed', accepted, delivered, failed });
}

main().catch((/** @type {unknown} */ e) => {
  report({ event: 'error', message: e instanceof Error ? `${e.name}: ${e.message}` : String(e) });
  process.exitCode = 1;
});
