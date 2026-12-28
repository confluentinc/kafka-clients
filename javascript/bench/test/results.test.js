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

// Each harness's results.json against its Python twin's: the same keys, in
// the same order, first (`cargo xtask perf-cloud` reads them), then the
// JavaScript harness's own; and what happens when it cannot be written. No
// broker, no client.

const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const common = require('../performance_common');
const producer = require('../producer_performance_test');
const consumer = require('../consumer_performance_test');
const transactional = require('../transactional_producer_performance_test');
const { dictKeys, flatKeys, pythonSource } = require('./python_source');

/**
 * Runs `write(file)` against a temporary results file and returns what it wrote.
 *
 * @param {(file: string) => void} write the summary
 * @returns {any} the results.json object
 */
function written(write) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-results-'));
  const file = path.join(dir, 'results.json');
  const log = console.log;
  console.log = () => {};
  try {
    write(file);
  } finally {
    console.log = log;
  }
  const out = JSON.parse(fs.readFileSync(file, 'utf8'));
  fs.rmSync(dir, { recursive: true });
  return out;
}

test("the producer test's results.json starts with the Python harness's keys", () => {
  const py = pythonSource('producer_performance_test.py');
  const pyKeys = dictKeys(py, py.indexOf('results = {'));
  const results = written((file) => {
    const c = { ...common.producerContractFromEnv({ CLIENT_VERSION: '3' }), resultsFile: file };
    const r = producer.newRun();
    for (const ms of [1.111, 2.5, 9.999]) r.latency.add(ms);
    r.completed = 3;
    r.verified = 3;
    r.sent = 3;
    const backend = { bufferMemoryAllocationStrategy: 'full', extraResults: () => ({ queue_full_retries: 0 }) };
    producer.summarize(c, backend, new common.Metrics(os.devNull), { acks: 'all' }, r, Date.now(), 1234, {
      failed: false,
      budgetExceeded: false,
    });
  });
  assert.deepEqual(flatKeys(results, ['latency_ms']).slice(0, pyKeys.length), pyKeys);
  assert.equal(results.client, 'javascript-rust');
  assert.equal(results.test, 'producer');
  assert.equal(results.messages_measured, 3);
  assert.equal(results.duration_s, 1.23);
  assert.equal(results.latency_ms.min, 1.11);
  assert.equal(results.latency_ms.max, 10);
  assert.equal(results.buffer_memory_allocation_strategy, 'full');
  assert.equal(results.queue_full_retries, 0);
  assert.deepEqual(results.config, { acks: 'all' });
});

test("the consumer test's results.json starts with the Python harness's keys", () => {
  const py = pythonSource('consumer_performance_test.py');
  const pyKeys = dictKeys(py, py.indexOf('stats = {'));
  const results = written((file) => {
    const cfg = { ...consumer.configFromEnv({ CLIENT_VERSION: '2', VALUE_SIZE: '1024' }), resultsFile: file };
    const latency = new common.LatencyStats(common.CONSUMER_MAX_LATENCY_MS);
    for (const ms of [1, 3, 5]) latency.add(ms);
    const run = {
      measuredDurationS: 2,
      measured: 3,
      latency,
      metrics: new common.Metrics(os.devNull),
      backend: { extraResults: () => ({ batch_size: 500 }) },
    };
    consumer.summarize(cfg, run, {});
  });
  // The keys Python adds after the literal, in its order.
  assert.deepEqual(flatKeys(results, ['latency_ms']).slice(0, pyKeys.length), pyKeys);
  assert.deepEqual(Object.keys(results).slice(9, 11), ['cpu_avg_pct', 'rss_avg_kib']);
  assert.equal(results.client, 'javascript-librdkafka-consumer');
  assert.equal(results.test, 'consumer');
  assert.equal(results.throughput_msg_s, 1.5);
  assert.equal(results.throughput_mib_s, common.round2((3 * 1024) / (1024 * 1024) / 2));
  assert.equal(results.latency_ms.p50, 3);
  assert.equal(results.batch_size, 500);
});

test("the consumer test writes no results.json when nothing was measured, as Python's", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-results-'));
  const file = path.join(dir, 'results.json');
  const log = console.log;
  console.log = () => {};
  try {
    const cfg = { ...consumer.configFromEnv({}), resultsFile: file };
    const run = {
      measuredDurationS: 0,
      measured: 0,
      latency: new common.LatencyStats(),
      metrics: new common.Metrics(os.devNull),
      backend: { extraResults: () => ({}) },
    };
    consumer.summarize(cfg, run, {});
  } finally {
    console.log = log;
  }
  assert.equal(fs.existsSync(file), false);
  fs.rmSync(dir, { recursive: true });
});

test('a consumer run fails when it cannot write its results.json', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-results-'));
  // A client that reads 10 records every 5 ms.
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version: '0.0.0', main: 'index.js' }));
  fs.writeFileSync(
    path.join(dir, 'index.js'),
    `class Consumer {
  async connect() {}
  async subscribe() {}
  assignment() { return [{ topic: 't', partition: 0 }]; }
  async run({ eachBatch }) {
    const messages = Array.from({ length: 10 }, (_, i) => ({ offset: String(i), timestamp: '1', key: null, value: Buffer.alloc(1) }));
    this.timer = setInterval(() => eachBatch({ batch: { topic: 't', partition: 0, messages } }), 5);
  }
  async disconnect() { clearInterval(this.timer); }
}
module.exports = { KafkaJS: { Kafka: class { consumer() { return new Consumer(); } } }, librdkafkaVersion: '0.0.0' };
`,
  );
  const run = (resultsFile) =>
    new Promise((resolve, reject) => {
      let output = '';
      const child = spawn(process.execPath, [require.resolve('../consumer_performance_test')], {
        env: {
          ...process.env,
          CLIENT_VERSION: '2',
          LIBRDKAFKA_JS_DIR: dir,
          TOPIC_NAME: 't',
          CREATE_TOPIC: 'False',
          USE_DEFAULTS: 'True',
          PREFILLED_END_OFFSETS: '1000',
          WARMUP_SECONDS: '0',
          TEST_DURATION_SECONDS: '1',
          RESULTS_FILE: resultsFile,
          METRICS_FILE: os.devNull,
        },
      });
      for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => (output += chunk));
      child.on('error', reject);
      child.on('close', (code) => resolve({ code, output }));
    });
  try {
    const file = path.join(dir, 'results.json');
    const missing = path.join(dir, 'missing', 'results.json');
    const [wrote, failed] = await Promise.all([run(file), run(missing)]);
    assert.equal(wrote.code, 0, wrote.output);
    assert.ok(JSON.parse(fs.readFileSync(file, 'utf8')).messages_measured > 0);
    assert.equal(failed.code, 1, failed.output);
    assert.ok(failed.output.includes(`Failed to write ${missing}: ENOENT`), failed.output);
  } finally {
    fs.rmSync(dir, { recursive: true });
  }
});

test("the transactional test's results.json starts with the Python harness's keys", () => {
  const py = pythonSource('transactional_producer_performance_test.py');
  const pyKeys = dictKeys(py, py.indexOf('results = {', py.indexOf('def print_summary')));
  const results = written((file) => {
    const c = { ...transactional.configFromEnv({ CLIENT_VERSION: 'kafkajs', RECORDS_PER_TRANSACTION: '10' }), resultsFile: file };
    const metrics = new common.Metrics(os.devNull, {
      extraBuckets: {
        transactions: () => new common.Bucket(),
        commit_latency: () => new common.LatencyBucket(),
        abort_latency: () => new common.LatencyBucket(),
      },
    });
    const stats = new transactional.Stats(c, metrics);
    stats.commit(4.5);
    stats.abort(2, 10);
    stats.errorAbort(10, true);
    for (let r = 0; r < 10; r++) stats.record(4 + r / 10, true);
    transactional.summarize(c, stats, metrics, 2, {});
  });
  assert.deepEqual(Object.keys(results).slice(0, pyKeys.length), pyKeys);
  assert.equal(results.client, 'javascript-kafkajs-txn');
  assert.equal(results.committed_transactions, 1);
  assert.equal(results.aborted_transactions, 2);
  assert.equal(results.aborted_records, 20);
  assert.equal(results.error_aborted_transactions, 1);
  assert.equal(results.transactions_per_s, 0.5);
  assert.equal(results.messages_measured, 10);
  assert.deepEqual(Object.keys(results.commit_latency_ms), common.LATENCY_KEYS);
  assert.equal(results.commit_latency_ms.max, 4.5);
  assert.equal(results.abort_latency_ms.p50, 2);
  assert.equal(results.records_per_transaction, 10);
});
