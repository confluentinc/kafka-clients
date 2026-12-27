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

// An outbox relay the producer use-case tests run as a process of its own:
//   node _use_case_outbox_relay.js <configs as JSON> <topic> <dir> [crash-after]
// The application's database is two files of <dir>: outbox.json, the rows
// [{ id, payload }] the application wrote, and sent.log, the ids of the rows
// marked sent, one a line. The relay sends each row not marked sent, keyed by
// its id, and marks a row sent only once Kafka has confirmed it, in the
// record's callback. With crash-after it kills itself, as a crash does,
// inside the callback that confirms that many rows, with later rows on their
// way. It reports on stdout, one JSON object a line: `started` with the
// number of rows to send, and `done`.

const fs = require('node:fs');
const path = require('node:path');

const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

/** @param {Record<string, unknown>} event */
function report(event) {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

async function main() {
  const [configs = '{}', topic = '', dir = '', crashAfter] = process.argv.slice(2);
  /** @type {{ id: string, payload: string }[]} */
  const rows = JSON.parse(fs.readFileSync(path.join(dir, 'outbox.json'), 'utf8'));
  const sentLog = path.join(dir, 'sent.log');
  const sent = new Set(fs.existsSync(sentLog) ? fs.readFileSync(sentLog, 'utf8').split('\n').filter(Boolean) : []);
  const unsent = rows.filter(({ id }) => !sent.has(id));
  report({ event: 'started', unsent: unsent.length });
  const crashAt = crashAfter === undefined ? Infinity : Number(crashAfter);
  const producer = new KafkaProducer({
    configs: JSON.parse(configs),
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
  let confirmed = 0;
  /** @type {Error | null} */
  let failure = null;
  for (const { id, payload } of unsent) {
    await producer.send({
      record: new ProducerRecord({ topic, key: id, value: payload }),
      callback: ({ exception }) => {
        if (exception) {
          failure ??= exception;
          return;
        }
        fs.appendFileSync(sentLog, `${id}\n`);
        if (++confirmed >= crashAt) process.kill(process.pid, 'SIGKILL');
      },
    });
  }
  await producer.flush();
  await producer.close();
  if (failure) throw failure;
  report({ event: 'done', sent: confirmed });
}

main().catch((/** @type {unknown} */ e) => {
  report({ event: 'error', message: e instanceof Error ? `${e.name}: ${e.message}` : String(e) });
  process.exitCode = 1;
});
