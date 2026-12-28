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

// The librdkafka backends' send loop and control calls, over a stand-in for
// the client (LIBRDKAFKA_JS_DIR), so without the baseline or a broker.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');

const common = require('../performance_common');
const txn = require('../transactional_producer_performance_test');

/**
 * Runs `body` with a stand-in client whose producer records its calls.
 *
 * @param {{flushFails?: boolean, refusals?: number}} behaviour what the producer does: with `refusals`, its full queue
 *   refuses that many sends, then takes the rest, and they are recorded too
 * @param {(backends: any, calls: string[]) => Promise<void>} body the test
 */
async function withStandIn(behaviour, body) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'librdkafka-stand-in-'));
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version: '0.0.0', main: 'index.js' }));
  fs.writeFileSync(path.join(dir, 'index.js'), 'module.exports = globalThis.librdkafkaStandIn;\n');
  const calls = [];
  const call = (name) => async () => {
    calls.push(name);
  };
  const producer = {
    connect: call('connect'),
    transaction: call('transaction'),
    send: async () => {
      // A record stays undelivered: only the loop's own turns return a Promise.
      if (behaviour.refusals === undefined) return new Promise(() => {});
      calls.push('send');
      behaviour.refusals -= 1;
      const report =
        behaviour.refusals < 0
          ? Promise.resolve({ topicName: 't', partition: 0, baseOffset: '0' })
          : Promise.reject(Object.assign(new Error('Local: Queue full'), { code: -184 }));
      // As confluent-kafka-js: a refusal comes out of send() a few microtasks later.
      return Promise.all([report]);
    },
    sendOffsets: call('sendOffsets'),
    flush: async () => {
      calls.push('flush');
      if (behaviour.flushFails) throw new Error('flush timed out');
    },
    commit: call('commit'),
    abort: call('abort'),
  };
  class Kafka {
    producer() {
      return producer;
    }
  }
  const saved = process.env.LIBRDKAFKA_JS_DIR;
  process.env.LIBRDKAFKA_JS_DIR = dir;
  globalThis.librdkafkaStandIn = { KafkaJS: { Kafka }, librdkafkaVersion: '0.0.0' };
  try {
    await body(require('../backends/librdkafka'), calls);
  } finally {
    delete globalThis.librdkafkaStandIn;
    if (saved === undefined) delete process.env.LIBRDKAFKA_JS_DIR;
    else process.env.LIBRDKAFKA_JS_DIR = saved;
    fs.rmSync(dir, { recursive: true });
  }
}

test('the librdkafka producer gives the event loop a turn every 50 sends, fewer than the 100 reports the client hands over in one', async () => {
  await withStandIn({}, async ({ Producer }) => {
    const c = common.producerContractFromEnv({ CLIENT_VERSION: '2', VALUE_SIZE: '1024' });
    const producer = new Producer(c, [[null, Buffer.alloc(1024)]]);
    await producer.connect();
    const turns = [];
    for (let i = 1; i <= 120; i++) {
      const turn = producer.send(0, 0, () => {});
      if (turn !== undefined) {
        turns.push(i);
        await turn;
      }
    }
    assert.deepEqual(turns, [50, 100]);
  });
});

/**
 * The calls of one transaction that `end` ends.
 *
 * @param {'produce' | 'eos'} mode TXN_MODE
 * @param {'commit' | 'abort' | 'sendOffsets'} end how it ends
 * @param {{flushFails?: boolean, refusals?: number}} [behaviour] what the producer does
 * @returns {Promise<string[]>} the calls after transaction()
 */
async function endedBy(mode, end, behaviour = {}) {
  let seen = [];
  await withStandIn(behaviour, async ({ Transactional }, calls) => {
    const c = txn.configFromEnv({ CLIENT_VERSION: '2', TXN_MODE: mode, LIMIT_RPS: '100' });
    const t = new Transactional(c, [[null, Buffer.alloc(16)]], 'id');
    await t.init();
    await t.begin();
    t.send(0, null, null);
    await (end === 'sendOffsets' ? t.sendOffsets([], { consumer: null }) : t[end]());
    seen = calls.slice(calls.indexOf('transaction') + 1);
  });
  return seen;
}

test('the librdkafka abort flushes first in both modes: librdkafka cannot end a transaction the coordinator has not opened', async () => {
  assert.deepEqual(await endedBy('produce', 'abort'), ['flush', 'abort']);
  assert.deepEqual(await endedBy('eos', 'abort'), ['flush', 'abort']);
  // A flush that fails is left to the abort to report.
  assert.deepEqual(await endedBy('produce', 'abort', { flushFails: true }), ['flush', 'abort']);
});

test('the librdkafka commit flushes first only in an eos test: librdkafka flushes by itself', async () => {
  assert.deepEqual(await endedBy('produce', 'commit'), ['commit']);
  assert.deepEqual(await endedBy('eos', 'commit'), ['flush', 'commit']);
});

test('a librdkafka control call right after a send() that a full queue refuses waits until the record is in', async () => {
  // Refused when it is sent and when it is sent again, then taken.
  const sent = ['send', 'send', 'send'];
  assert.deepEqual(await endedBy('produce', 'commit', { refusals: 2 }), [...sent, 'commit']);
  assert.deepEqual(await endedBy('produce', 'abort', { refusals: 2 }), [...sent, 'flush', 'abort']);
  assert.deepEqual(await endedBy('eos', 'sendOffsets', { refusals: 2 }), [...sent, 'flush', 'sendOffsets']);
});
