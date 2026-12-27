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

// Use case: the transactional outbox. The application writes its events as
// rows of its own database, in the same database transaction as its data; a
// relay sends the rows to Kafka and marks a row sent only once Kafka has
// confirmed it (test/integration/_use_case_outbox_relay.js, with two files
// for the database). The relay crashes here with rows on their way, and
// starts again: it sends only the rows not marked sent. Kafka then holds
// every row; each row marked sent before the crash once; and a row twice only
// if it was on its way, unconfirmed, at the crash. Idempotence does not cover
// that: the restarted relay is a new producer. Readers of an outbox topic
// drop a row id they have seen.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { TIMEOUT, clientConfigs, newTopic, readPartition, startProcess, useCaseTests } = require('./_use_cases');

const it = useCaseTests('outbox relay');

const ROWS = 500;
const CRASH_AFTER = 100;

/**
 * The ids the relay marked sent, in the order it marked them.
 *
 * @param {string} dir
 */
function markedSent(dir) {
  const sentLog = path.join(dir, 'sent.log');
  return fs.existsSync(sentLog) ? fs.readFileSync(sentLog, 'utf8').split('\n').filter(Boolean) : [];
}

it(
  'the relay crashes with rows on their way and restarts: Kafka has every row, each row marked sent before the crash once, and a row twice only if it was unconfirmed at the crash',
  async () => {
    const topic = await newTopic('outbox');
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'js-it-outbox-'));
    try {
      const rows = Array.from({ length: ROWS }, (_, i) => ({ id: `row-${i}`, payload: JSON.stringify({ order: i, total: i * 3 }) }));
      fs.writeFileSync(path.join(dir, 'outbox.json'), JSON.stringify(rows));
      const configs = JSON.stringify({ ...clientConfigs(), 'linger.ms': 20 });

      const crashed = startProcess('_use_case_outbox_relay.js', [configs, topic, dir, String(CRASH_AFTER)]);
      assert.equal(await crashed.exited, null, `the relay was to crash; stderr: ${crashed.stderr()}`);
      const before = new Set(markedSent(dir));
      assert.equal(before.size, CRASH_AFTER);

      const restarted = startProcess('_use_case_outbox_relay.js', [configs, topic, dir]);
      assert.equal(await restarted.exited, 0, `stderr: ${restarted.stderr()}`);
      assert.deepEqual(restarted.events[0], { event: 'started', unsent: ROWS - CRASH_AFTER });
      const marked = markedSent(dir);
      assert.equal(marked.length, ROWS, 'each row marked sent once');
      assert.equal(new Set(marked).size, ROWS);

      const stored = (await readPartition(topic)).map(({ key }) => String(key));
      /** @type {Map<string, number>} */
      const copies = new Map();
      for (const id of stored) copies.set(id, (copies.get(id) ?? 0) + 1);
      assert.deepEqual(
        rows.filter(({ id }) => !copies.has(id)).map(({ id }) => id),
        [],
        'rows missing from Kafka',
      );
      const twice = [...copies].filter(([, n]) => n > 1).map(([id]) => id);
      assert.deepEqual(
        twice.filter((id) => before.has(id) || /** @type {number} */ (copies.get(id)) > 2),
        [],
        'a row marked sent before the crash came again, or a row came more than twice',
      );
      console.log(`${twice.length} row(s) were on their way at the crash and came twice`);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
  TIMEOUT,
);
