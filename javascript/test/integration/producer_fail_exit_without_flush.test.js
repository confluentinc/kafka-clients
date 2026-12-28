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

// Failure: a script ends with process.exit() right after its sends
// (test/integration/_use_case_exit_script.js): a CLI tool whose author added
// the call because the script did not end by itself (a producer keeps Node
// running until close(), README, "Close every producer"), or an app whose
// uncaughtException handler exits, as Node's docs advise. send()'s Promise
// means only that the producer took the record, and process.exit() runs no
// cleanup: the records the producer still holds, here for linger.ms, are
// lost, with no error anywhere (README). Java's I/O thread is a daemon
// thread, so System.exit() after send() loses them too. The fixes: await
// close() or flush() before exiting, which send what the producer holds at
// once, without waiting out linger.ms; in a crash handler, close with a
// timeout first.

const assert = require('node:assert/strict');

const { TIMEOUT, clientConfigs, newTopic, readPartition, sleep, startProcess, useCaseTests } = require('./_use_cases');

const it = useCaseTests('exit without flush');

const COUNT = 20;
const LINGER_MS = 1000;
const JOBS = Array.from({ length: COUNT }, (_, i) => `job-${i}`);

/**
 * Runs the script to its end, and returns its exit code, what it reported,
 * what it wrote on stderr, and the keys the topic holds a moment later.
 *
 * @param {string} topic
 * @param {string} ending
 */
async function runScript(topic, ending) {
  const configs = { ...clientConfigs(), 'linger.ms': LINGER_MS };
  const script = startProcess('_use_case_exit_script.js', [JSON.stringify(configs), topic, String(COUNT), ending]);
  const code = await script.exited;
  // Anything already on its way would land by now.
  await sleep(1000);
  const stored = (await readPartition(topic)).map(({ key }) => key);
  return { code, events: script.events, stderr: script.stderr(), stored };
}

it(
  'process.exit() right after the sends, each send() awaited: all 20 records are lost, with exit code 0 and no error',
  async () => {
    const topic = await newTopic('jobs');
    const { code, events, stderr, stored } = await runScript(topic, 'exit');
    assert.equal(code, 0, stderr);
    assert.deepEqual(
      events.map(({ event }) => event),
      ['sent', 'exiting'],
    );
    assert.doesNotMatch(stderr, /Error/);
    assert.deepEqual(stored, []);
  },
  TIMEOUT,
);

it(
  'an uncaughtException handler that calls process.exit(1): the records sent before the crash are lost',
  async () => {
    const topic = await newTopic('jobs');
    const { code, stderr, stored } = await runScript(topic, 'crash');
    assert.equal(code, 1, stderr);
    assert.match(stderr, /crashed: the job failed after sending/);
    assert.deepEqual(stored, []);
  },
  TIMEOUT,
);

it(
  'the fixes: await close() or flush() before process.exit(), or close with a timeout in the crash handler: every record lands, sent at once rather than after linger.ms',
  async () => {
    for (const [ending, exitCode] of /** @type {const} */ ([
      ['close-exit', 0],
      ['flush-exit', 0],
      ['crash-close', 1],
    ])) {
      const topic = await newTopic('jobs');
      const { code, events, stderr, stored } = await runScript(topic, ending);
      assert.equal(code, exitCode, `${ending}: ${stderr}`);
      assert.deepEqual(stored, JOBS, ending);
      const exiting = events.find(({ event }) => event === 'exiting');
      console.log(`${ending}: exited ${String(exiting?.ms)} ms after the last send() resolved`);
      assert.ok(Number(exiting?.ms) < LINGER_MS, `${ending}: ${String(exiting?.ms)} ms`);
    }
  },
  TIMEOUT,
);
