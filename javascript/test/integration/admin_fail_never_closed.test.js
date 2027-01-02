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

// Failure: a script never closes its admin client. It makes its topic, says
// so, and never ends: an open client keeps Node running, as KafkaJS does (a
// Java program would end, since Java's client runs on daemon threads). The
// deploy that waits for the script waits for ever, and a nightly job that
// starts only when the last one has ended runs one night and never again. A
// script that closes the client on its last line has the same mistake, but it
// shows only when something fails: the error skips that line, so the script
// hangs, and nobody gets to see that it failed. The right way is to close the
// client in `finally`, or with `await using` on Node.js 24 and later.

const assert = require('node:assert/strict');

const { TIMEOUT, clientConfigs, freshName, sleep, startProcess, useCaseTests } = require('./_use_cases');

const it = useCaseTests('never closing the client');

/** How long a script that has done its work gets to end. */
const PATIENCE_MS = 3000;

/**
 * Starts the deploy script _use_case_admin_app.js, which makes the topic
 * `name` and closes its client as `how` says.
 *
 * @param {string} how
 * @param {string} name
 * @param {number} [replicationFactor]
 */
function startScript(how, name, replicationFactor = 1) {
  const topics = [{ name, numPartitions: 1, replicationFactor }];
  return startProcess('_use_case_admin_app.js', [JSON.stringify(clientConfigs()), JSON.stringify(topics), how]);
}

it(
  'six deploy scripts, each way once with a topic that is made and once with one that is refused: without close() neither ends, with close() on the last line the one that failed hangs, with close() in `finally` both end, with the right exit code',
  async () => {
    const runs = await Promise.all(
      ['leave-open', 'close-last', 'get'].flatMap((how) =>
        [1, 3].map(async (replicationFactor) => {
          const script = startScript(how, freshName(how), replicationFactor);
          await script.waitFor(() => true, 'how it went');
          const exitCode = await Promise.race([script.exited, sleep(PATIENCE_MS).then(() => 'still running')]);
          return [how, script.events[0]?.event, exitCode];
        }),
      ),
    );
    assert.deepEqual(runs, [
      ['leave-open', 'created', 'still running'],
      ['leave-open', 'failed', 'still running'],
      ['close-last', 'created', 0],
      ['close-last', 'failed', 'still running'],
      ['get', 'created', 0],
      ['get', 'failed', 1],
    ]);
  },
  TIMEOUT,
);

it(
  'a nightly job that starts only when the last one has ended: with a client left open it runs on the first night and never again, with close() in `finally` it runs every night',
  async () => {
    /**
     * The nights, of four, on which the job runs.
     *
     * @param {string} how
     */
    const runNightly = async (how) => {
      let running = false;
      const ran = [];
      for (let night = 1; night <= 4; night++) {
        if (running) continue;
        running = true;
        const job = startScript(how, freshName(`${how}-night-${night}`));
        const ended = job.exited.then(() => {
          running = false;
        });
        await job.waitFor(({ event }) => event === 'created', 'its topic');
        ran.push(night);
        await Promise.race([ended, sleep(PATIENCE_MS)]);
      }
      return ran;
    };
    const [leftOpen, closed] = await Promise.all([runNightly('leave-open'), runNightly('get')]);
    assert.deepEqual({ leftOpen, closed }, { leftOpen: [1], closed: [1, 2, 3, 4] });
  },
  TIMEOUT,
);
