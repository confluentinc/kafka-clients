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

// The producer test's rules: when a run that reached its end still fails. No
// broker, no client.

const test = require('node:test');
const assert = require('node:assert/strict');

const { checkCompletion, newRun } = require('../producer_performance_test');

/**
 * What checkCompletion() makes of a run.
 *
 * @param {number} numMessages the message target, 0 for a timed run
 * @param {object} counts the run's counts
 * @param {boolean} [terminating] whether a signal ended it
 * @returns {{failed: boolean, lines: string[]}} whether it fails, and what it logs
 */
function check(numMessages, counts, terminating = false) {
  const outcome = { failed: false };
  const lines = [];
  const log = console.log;
  console.log = (line) => lines.push(line);
  try {
    checkCompletion({ numMessages }, { terminating }, { ...newRun(), ...counts }, outcome);
  } finally {
    console.log = log;
  }
  return { failed: outcome.failed, lines };
}

test('every record sent must complete, in a timed run as in a counted one', () => {
  for (const numMessages of [0, 1000]) {
    assert.deepEqual(check(numMessages, { sent: 1000, completed: 1000, verified: 1000 }), { failed: false, lines: [] });
    // One record's report never came: the rates would leave it out in silence.
    assert.deepEqual(check(numMessages, { sent: 1000, completed: 999, verified: 999 }), {
      failed: true,
      lines: ['Completed messages 999 does not match produced messages 1000'],
    });
    assert.deepEqual(check(numMessages, { sent: 1000, completed: 1000, verified: 999, failed: 1 }), {
      failed: true,
      lines: ['Verified messages 999 does not match completed messages 1000'],
    });
    assert.deepEqual(check(numMessages, {}), { failed: true, lines: ['No messages completed'] });
    // A signal stops the run before the flush: what it had in flight says nothing.
    assert.deepEqual(check(numMessages, { sent: 1000, completed: 999, verified: 999 }, true), { failed: false, lines: [] });
  }
});
