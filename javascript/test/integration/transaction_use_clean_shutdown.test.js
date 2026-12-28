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

// Use case: an exactly-once application, deployed as a process of its own,
// is stopped with SIGTERM, as an orchestrator stops it to deploy a new
// version or to scale down, while a transaction is open: its batch's results
// already sent, not yet committed. The application gives the batch up and
// closes its consumer and producer; the producer's close() aborts the
// transaction there and then, so readers at read_committed are not held up
// until the coordinator times the transaction out (transaction.timeout.ms, a
// minute by default; consumer_fail_stuck_transaction shows a process that
// dies without closing). The next instance, with the same transactional.id
// and group, does the given-up batch once.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  clientConfigs,
  committedOffset,
  endOffset,
  freshName,
  newTopic,
  produce,
  readTopic,
  sleep,
  startProcess,
  tp,
  useCaseTests,
  values,
  waitUntil,
} = require('./_use_cases');

const it = useCaseTests('clean shutdown mid-transaction');

/** @typedef {ReturnType<typeof startProcess>} App */

/**
 * The events `app` reported of the kind `event`.
 *
 * @param {App} app
 * @param {string} event
 */
function reported(app, event) {
  return app.events.filter((each) => each.event === event);
}

it(
  'SIGTERM while a transaction is open: the app gives up its batch, and its close() aborts the transaction at once, so readers go on within seconds; the restarted app does the batch once',
  async () => {
    const input = await newTopic('in');
    const output = await newTopic('out');
    await produce(input, values('order', 20));
    const group = freshName('group');
    const transactionalId = freshName('transformer-0');
    /** @param {number} workMs */
    const args = (workMs) => [JSON.stringify(clientConfigs()), input, output, group, transactionalId, String(workMs)];

    const first = startProcess('_use_case_transform_app.js', args(1000));
    await waitUntil(
      () => reported(first, 'committed').length >= 1 && reported(first, 'sent').length >= 2,
      'a commit, then a second batch begun',
    );
    const signalled = Date.now();
    first.child.kill('SIGTERM');
    assert.equal(await first.exited, 0, first.stderr());
    const exitMs = Date.now() - signalled;
    assert.deepEqual(
      first.events.slice(-2).map((event) => event.event),
      ['abandoned', 'closed'],
    );
    const givenUp = reported(first, 'sent')[1]?.offsets;
    assert.deepEqual(givenUp, [5, 6, 7, 8, 9]);

    // No transaction stays open: readers at read_committed reach the end of
    // the output within seconds, not after transaction.timeout.ms.
    const deadline = Date.now() + 10000;
    for (;;) {
      const committed = await endOffset(output, 'read_committed');
      const uncommitted = await endOffset(output, 'read_uncommitted');
      if (committed === uncommitted) break;
      assert.ok(Date.now() < deadline, `read_committed still ends at ${committed}, read_uncommitted at ${uncommitted}`);
      await sleep(200);
    }
    console.log(`the app exited ${exitMs} ms after SIGTERM; read_committed readers reached the end ${Date.now() - signalled} ms after it`);
    assert.ok(exitMs < 5000, `the app took ${exitMs} ms to exit`);

    const second = startProcess('_use_case_transform_app.js', args(0));
    await waitUntil(
      () => reported(second, 'committed').reduce((sum, event) => sum + Number(event.count), 0) >= 15,
      'the restarted app committing the other 15 orders',
    );
    second.child.kill('SIGTERM');
    assert.equal(await second.exited, 0, second.stderr());
    assert.deepEqual(reported(second, 'sent')[0]?.offsets, givenUp, 'the restarted app begins with the given-up batch');

    assert.deepEqual(
      (await readTopic(output, 'read_committed', 20)).map((record) => record.value),
      values('ORDER', 20).map((record) => record.value),
      'each result once, in order',
    );
    assert.equal((await readTopic(output, 'read_uncommitted', 25)).length, 25, "the given-up batch's results are in the log, aborted");
    assert.equal(await committedOffset(group, tp(input)), 20n);
  },
  TIMEOUT,
);
