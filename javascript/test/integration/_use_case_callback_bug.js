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

// A producing application with a bug in its delivery callback, that the
// use-case tests run as a process of its own, to read what the client logs:
//   node _use_case_callback_bug.js <configs as JSON> <topic>
// It writes payment-0 ... payment-4; the callback throws for payment-2. It
// waits for every delivery, closes the producer and reports `delivered` on
// stdout, as one JSON object, with the number of futures that succeeded.

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

async function main() {
  const [configs = '{}', topic = ''] = process.argv.slice(2);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  const futures = [];
  for (let i = 0; i < 5; i++) {
    const callback = () => {
      if (i === 2) throw new RangeError(`no ledger for payment-${i}`);
    };
    futures.push(await producer.send({ record: new ProducerRecord({ topic, key: `payment-${i}`, value: `amount=${i}` }), callback }));
  }
  let succeeded = 0;
  for (const future of futures) {
    await future.get();
    succeeded++;
  }
  await producer.close();
  process.stdout.write(`${JSON.stringify({ event: 'delivered', succeeded })}\n`);
}

main().catch((e) => {
  process.stderr.write(`${e?.stack ?? e}\n`);
  process.exitCode = 1;
});
