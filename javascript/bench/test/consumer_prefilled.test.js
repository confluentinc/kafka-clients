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

// The consumer test on a topic filled before it starts (PREFILLED_END_OFFSETS):
// its phases, its results, and each client starting a partition over at its
// end. The clients are stand-ins, so there is no broker; the KafkaJS one needs
// the baseline clients installed and the Rust-core one the built package, and
// each is skipped without them.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');

const { BASELINE_DIR } = require('../baseline');
const { endsPartition, sleep } = require('../performance_common');
const { Run, configFromEnv, summarize } = require('../consumer_performance_test');

const RUST_CONSUMER = '@confluentinc/kafka-javascript/consumer';

/**
 * The settings of a run on topic `t`, whose partitions 0 and 1 end at 10 and 20.
 *
 * @param {string} clientVersion CLIENT_VERSION
 * @param {Record<string, string>} [env] more of the environment
 * @returns {any} the settings
 */
function prefilled(clientVersion, env = {}) {
  return configFromEnv({ CLIENT_VERSION: clientVersion, TOPIC_NAME: 't', PREFILLED_END_OFFSETS: '10,20', USE_DEFAULTS: 'True', ...env });
}

/** @returns {{batch: () => void, record: () => void, failed: (e: unknown) => void}} a harness that only fails */
function sink() {
  return {
    batch: () => {},
    record: () => {},
    failed: (e) => {
      throw e;
    },
  };
}

/**
 * A stand-in for a consumer of the KafkaJS API, which keeps its calls.
 *
 * @returns {any} the consumer, with `subscribed`, `handler` and `seeks`
 */
function kafkajsConsumer() {
  const c = {
    seeks: [],
    events: { GROUP_JOIN: 'join', CRASH: 'crash' },
    on: () => {},
    connect: async () => {},
    disconnect: async () => {},
    commitOffsets: async () => {},
    assignment: () => [],
    subscribe: async (options) => {
      c.subscribed = options;
    },
    run: async (handler) => {
      c.handler = handler;
    },
    seek: (to) => c.seeks.push(to),
  };
  return c;
}

/**
 * What eachBatch gets for some records of a partition.
 *
 * @param {number} partition the partition
 * @param {number[]} offsets the records
 * @returns {{batch: any}} the argument
 */
function batch(partition, offsets) {
  const message = (offset) => ({ offset: String(offset), timestamp: '1', key: null, value: Buffer.alloc(1) });
  return { batch: { topic: 't', partition, messages: offsets.map(message) } };
}

/**
 * Hands `consumer` a batch of partition 0 that stops before its end, one of
 * partition 1 that reaches it, and partition 0's last record alone.
 *
 * @param {any} consumer the stand-in
 */
async function readToTheEnds(consumer) {
  await consumer.handler.eachBatch(batch(0, [7, 8]));
  assert.deepEqual(consumer.seeks, []);
  await consumer.handler.eachBatch(batch(1, [18, 19]));
  await consumer.handler.eachBatch(batch(0, [9]));
  assert.deepEqual(consumer.seeks, [
    { topic: 't', partition: 1, offset: '0' },
    { topic: 't', partition: 0, offset: '0' },
  ]);
}

test('PREFILLED_END_OFFSETS gives each partition its end; without it the load is live', () => {
  assert.deepEqual(prefilled('3').prefilledEnds, [10, 20]);
  assert.equal(configFromEnv({ CLIENT_VERSION: '3' }).prefilledEnds, null);
  for (const [value, partition, end] of [
    ['10,0', 1, '0'],
    ['10,', 1, ''],
    ['x,10', 0, 'x'],
  ]) {
    assert.throws(() => prefilled('3', { PREFILLED_END_OFFSETS: value }), {
      message: `PREFILLED_END_OFFSETS: partition ${partition} ends at '${end}', and each one needs records`,
    });
  }
});

test("a partition ends with the record before its end offset, whichever type a client's offset has", () => {
  for (const offset of [9, '9', 9n, 12]) assert.equal(endsPartition([10, 20], 0, offset), true, String(offset));
  assert.equal(endsPartition([10, 20], 0, 8), false);
  assert.equal(endsPartition([10, 20], 1, 9), false);
  // A live load has no end.
  assert.equal(endsPartition(null, 0, 9), false);
});

/**
 * Runs a second of measurement over records an hour old.
 *
 * @param {any} cfg the settings
 * @returns {Promise<{run: any, waitedMs: number}>} the finished run, and how long it took to measure a record
 */
async function measure(cfg) {
  const run = new Run(cfg, { isAssigned: () => true, extraResults: () => ({}) }, { terminating: false });
  const started = performance.now();
  let waitedMs = -1;
  run.startClock();
  while (run.outcome === null) {
    run.batch(Date.now());
    for (let i = 0; i < 25; i++) run.record(Date.now() - 3600000, 100);
    if (waitedMs < 0 && run.measured > 0) waitedMs = performance.now() - started;
    await sleep(10);
  }
  return { run, waitedMs };
}

test('a prefilled run measures at once, with no live edge to settle to, and reports no latency', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'prefilled-'));
  const files = { RESULTS_FILE: path.join(dir, 'results.json'), METRICS_FILE: path.join(dir, 'metrics.jsonl') };
  // A settle would last its whole timeout here: the records never pause.
  const env = { WARMUP_SECONDS: '0', TEST_DURATION_SECONDS: '1', SETTLE_TIMEOUT_SECONDS: '30', VALUE_SIZE: '100', ...files };
  const log = console.log;
  try {
    const cfg = prefilled('3', env);
    console.log = () => {};
    const { run, waitedMs } = await measure(cfg);
    const { stats } = summarize(cfg, run, {});
    console.log = log;
    assert.equal(run.outcome, 'done');
    assert.ok(waitedMs >= 0 && waitedMs < 1000, `measured after ${waitedMs} ms`);
    assert.equal(stats.messages_measured, run.measured);
    assert.equal('latency_ms' in stats, false);
    assert.equal(stats.prefilled_records, 30);
    const written = JSON.parse(fs.readFileSync(files.RESULTS_FILE, 'utf8'));
    assert.equal('latency_ms' in written, false);
    assert.equal(written.prefilled_records, 30);
  } finally {
    console.log = log;
    fs.rmSync(dir, { recursive: true });
  }
});

test('the librdkafka consumer starts at the first record and starts a partition over at its end', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'librdkafka-stand-in-'));
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version: '0.0.0', main: 'index.js' }));
  fs.writeFileSync(path.join(dir, 'index.js'), 'module.exports = globalThis.librdkafkaPrefilledStandIn;\n');
  const consumer = kafkajsConsumer();
  class Kafka {
    consumer() {
      return consumer;
    }
  }
  const saved = process.env.LIBRDKAFKA_JS_DIR;
  process.env.LIBRDKAFKA_JS_DIR = dir;
  globalThis.librdkafkaPrefilledStandIn = { KafkaJS: { Kafka }, librdkafkaVersion: '0.0.0' };
  try {
    const { Consumer } = require('../backends/librdkafka');
    assert.equal(new Consumer(configFromEnv({ CLIENT_VERSION: '2' })).effectiveConfig()['auto.offset.reset'], 'latest');
    const backend = new Consumer(prefilled('2'));
    assert.equal(backend.effectiveConfig()['auto.offset.reset'], 'earliest');
    await backend.start(sink());
    await readToTheEnds(consumer);
    await backend.close();
  } finally {
    delete globalThis.librdkafkaPrefilledStandIn;
    if (saved === undefined) delete process.env.LIBRDKAFKA_JS_DIR;
    else process.env.LIBRDKAFKA_JS_DIR = saved;
    fs.rmSync(dir, { recursive: true });
  }
});

const noBaseline = fs.existsSync(path.join(BASELINE_DIR, 'node_modules', 'kafkajs')) ? false : 'the baseline clients are not installed';

test('the KafkaJS consumer starts at the first record and starts a partition over at its end', { skip: noBaseline }, async () => {
  const { Consumer } = require('../backends/kafkajs');
  for (const [cfg, fromBeginning] of [
    [configFromEnv({ CLIENT_VERSION: 'kafkajs', TOPIC_NAME: 't' }), false],
    [prefilled('kafkajs'), true],
  ]) {
    const consumer = kafkajsConsumer();
    const backend = new Consumer(cfg);
    backend.kafkajs = {
      logLevel: { WARN: 2 },
      Kafka: class {
        consumer() {
          return consumer;
        }
      },
    };
    await backend.start(sink());
    try {
      assert.deepEqual(consumer.subscribed, { topics: ['t'], fromBeginning });
      if (fromBeginning) {
        await readToTheEnds(consumer);
        // A partition that was started over is measured again, unlike what a
        // restart reads a second time.
        const again = () => backend.extraResults().records_read_again;
        await consumer.handler.eachBatch(batch(0, [0, 1, 2]));
        assert.equal(again(), 0);
        await consumer.handler.eachBatch(batch(0, [1, 2, 3]));
        assert.equal(again(), 2);
      }
    } finally {
      await backend.close();
    }
  }
});

let rustConsumer = null;
try {
  rustConsumer = require.resolve(RUST_CONSUMER);
} catch {
  // Skipped below.
}

test(
  'the Rust-core consumer starts at the first record and starts a partition over at its end',
  { skip: rustConsumer === null ? 'the package is not built' : false },
  async () => {
    const records = (partition, from, to) => ({
      isEmpty: () => from === to,
      nextOffsets: () => new Map(from === to ? [] : [[{ topic: 't', partition }, { offset: BigInt(to) }]]),
      *[Symbol.iterator]() {
        for (let offset = from; offset < to; offset++) yield { timestamp: 1n, key: null, value: Buffer.alloc(1) };
      },
    });
    const polls = [records(0, 0, 9), records(1, 0, 20), records(0, 9, 10)];
    const seeks = [];
    let configs = null;
    class KafkaConsumer {
      constructor(options) {
        configs = options.configs;
      }
      async subscribe() {}
      assignment() {
        return new Set([0, 1]);
      }
      async poll() {
        await sleep(1);
        return polls.shift() ?? records(0, 0, 0);
      }
      async seek({ partition, offset }) {
        seeks.push([polls.length, partition.partition, offset]);
      }
      wakeup() {}
      async close() {}
    }
    require(RUST_CONSUMER);
    const module_ = require.cache[rustConsumer];
    const real = module_.exports;
    module_.exports = { KafkaConsumer };
    try {
      const { Consumer } = require('../backends/rust');
      assert.equal(new Consumer(configFromEnv({ CLIENT_VERSION: '3' })).effectiveConfig()['auto.offset.reset'], 'latest');
      const backend = new Consumer(prefilled('3'));
      await backend.start(sink());
      for (let i = 0; i < 200 && seeks.length < 2; i++) await sleep(5);
      await backend.close();
    } finally {
      module_.exports = real;
    }
    assert.equal(configs['auto.offset.reset'], 'earliest');
    // After the poll that read partition 1 to its end, then partition 0's.
    assert.deepEqual(seeks, [
      [1, 1, 0n],
      [0, 0, 0n],
    ]);
  },
);
