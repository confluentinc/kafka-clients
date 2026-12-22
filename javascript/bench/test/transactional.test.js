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

// The transactional test's rules: the Bresenham abort spread, the message
// target's split across producers, the EOS seed count and the settings.

const test = require('node:test');
const assert = require('node:assert/strict');

const txn = require('../transactional_producer_performance_test');
const { pythonSource } = require('./python_source');

test("shouldAbort spreads floor(n × rate) aborts evenly, Python's formula exactly", () => {
  const py = pythonSource('transactional_producer_performance_test.py');
  assert.match(py, /return math\.floor\(\(i \+ 1\.0\) \* rate\) > math\.floor\(i \* rate\)/);
  for (const rate of [0, 0.1, 0.25, 0.5, 1 / 3, 0.99, 1]) {
    let aborts = 0;
    for (let i = 0; i < 1000; i++) if (txn.shouldAbort(i, rate)) aborts += 1;
    assert.equal(aborts, Math.floor(1000 * rate), `rate ${rate}`);
  }
  // Half of them: every other transaction, the second of each pair.
  assert.deepEqual(
    [0, 1, 2, 3].map((i) => txn.shouldAbort(i, 0.5)),
    [false, true, false, true],
  );
});

test("producerShares splits a target with the remainder first, as Python's _producer_shares", () => {
  assert.deepEqual(txn.producerShares(10, 3), [4, 3, 3]);
  assert.deepEqual(txn.producerShares(2, 4), [1, 1, 0, 0]);
  assert.deepEqual(txn.producerShares(16, 16), new Array(16).fill(1));
});

test('seedRecordCount: SEED_COUNT, else NUM_MESSAGES, else the window at the seed rate', () => {
  const c = txn.configFromEnv({ TXN_MODE: 'eos', TEST_DURATION_SECONDS: '60' });
  assert.equal(txn.seedRecordCount(c), 125000 * 90);
  assert.equal(txn.seedRecordCount({ ...c, seedThroughput: 1000 }), 1000 * 90);
  assert.equal(txn.seedRecordCount({ ...c, numMessages: 5000 }), 5000);
  assert.equal(txn.seedRecordCount({ ...c, seedCount: 7 }), 7);
});

test("the transactional settings: the producer test's, plus the transactions'", () => {
  const d = txn.configFromEnv({});
  assert.equal(d.recordsPerTransaction, 100);
  assert.equal(d.abortRate, 0);
  assert.equal(d.numProducers, 1);
  assert.equal(d.transactionalId, 'perf-txn');
  assert.equal(d.eos, false);
  assert.equal(d.groupId, 'perf-txn-eos-consumer');
  const c = txn.configFromEnv({
    TXN_MODE: 'eos',
    ABORT_RATE: '1.5',
    RECORDS_PER_TRANSACTION: '0',
    TRANSACTIONAL_ID: 'x',
    LIMIT_RPS: '100',
    TEST_DURATION_SECONDS: '10',
  });
  assert.equal(c.eos, true);
  assert.equal(c.abortRate, 1);
  assert.equal(c.recordsPerTransaction, 1);
  assert.equal(c.groupId, 'x-eos-consumer');
  assert.equal(c.numMessages, 1000);
  assert.throws(() => txn.configFromEnv({ ABORT_RATE: 'half' }), /ABORT_RATE/);
});
