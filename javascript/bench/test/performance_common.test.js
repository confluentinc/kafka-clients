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

// The shared contract: metrics.jsonl's line shape, read from the Python
// harness's sources (python/test/performance/), which the plot tool and
// `cargo xtask perf-cloud` parse; and the histogram, message and environment
// rules. No broker, no client.

const test = require('node:test');
const assert = require('node:assert/strict');
const { execFileSync, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const common = require('../performance_common');
const { dictKeys, pythonSource } = require('./python_source');

test("a metrics.jsonl line has Python's Metrics.rollover keys, every value a string, '-inf' unset", () => {
  const py = pythonSource('performance_common.py');
  const metricsClass = py.indexOf('class Metrics');
  const pyTop = dictKeys(py, py.indexOf('return {', py.indexOf('def rollover', metricsClass)));
  const pyBucket = dictKeys(py, py.indexOf('return {', py.indexOf('def rollover', py.indexOf('class Bucket'))));
  const latencyClass = py.slice(py.indexOf('class LatencyBucket'), py.indexOf('class SingleMeasurementBucket'));
  const pyPercentiles = [...latencyClass.matchAll(/ret\["(\w+)"\]/g)].map((m) => m[1]);
  assert.deepEqual(common.METRICS_KEYS, pyTop);
  assert.deepEqual(common.BUCKET_KEYS, pyBucket);
  assert.deepEqual(common.LATENCY_PERCENTILE_KEYS, pyPercentiles);

  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-common-'));
  const file = path.join(dir, 'metrics.jsonl');
  const m = new common.Metrics(file);
  m.fd = fs.openSync(file, 'w');
  m.collect();
  m.measurementStartMs = 1700000000000;
  m.latency.addMeasurement(1.5);
  m.latency.addMeasurement(3.25);
  m.messages.addMeasurement(1);
  m.messages.addMeasurement(1);
  m.bytes.addMeasurement(1024);
  m.bytes.addMeasurement(1024);
  m.collect();
  m.stopCollecting();
  const lines = fs
    .readFileSync(file, 'utf8')
    .trim()
    .split('\n')
    .map((l) => JSON.parse(l));
  fs.rmSync(dir, { recursive: true });
  assert.equal(lines.length, 2);
  for (const line of lines) {
    assert.deepEqual(Object.keys(line), pyTop);
    for (const k of ['rss', 'cpu', 'bytes', 'messages']) assert.deepEqual(Object.keys(line[k]), pyBucket, k);
    assert.deepEqual(Object.keys(line.latency), [...pyBucket, ...pyPercentiles]);
    for (const k of pyTop) {
      const values = typeof line[k] === 'object' ? Object.values(line[k]) : [line[k]];
      for (const v of values) assert.equal(typeof v, 'string', k);
    }
  }
  const [warm, measured] = lines;
  assert.equal(warm.measurement_start_ms, '-inf');
  assert.equal(warm.latency.max, '-inf');
  assert.equal(warm.latency.count, '0');
  // psutil's first cpu_percent(): no baseline yet.
  assert.equal(warm.cpu.average, '0');
  assert.equal(measured.measurement_start_ms, '1700000000000');
  assert.equal(measured.measurement_end_ms, '-inf');
  assert.equal(measured.latency.count, '2');
  assert.equal(measured.latency.average, '2.375');
  assert.equal(measured.latency.max, '3.25');
  assert.equal(measured.latency.p50, '1');
  assert.equal(measured.latency.p99, '3');
  assert.equal(measured.messages.total, '2');
  assert.equal(measured.bytes.total, '2048');
  // Only the measured window counts toward the averages.
  assert.equal(m.aggregations().totalExternalMetrics, 1);
});

test("the transactional buckets follow the standard keys, as Python's TransactionalMetrics adds them", () => {
  const py = pythonSource('transactional_producer_performance_test.py');
  const cls = py.slice(py.indexOf('class TransactionalMetrics'), py.indexOf('metrics = TransactionalMetrics()'));
  const pyExtra = [...cls.matchAll(/result\["(\w+)"\]/g)].map((m) => m[1]);
  assert.deepEqual(pyExtra, ['transactions', 'commit_latency', 'abort_latency']);
  const m = new common.Metrics(os.devNull, {
    extraBuckets: {
      transactions: () => new common.Bucket(),
      commit_latency: () => new common.LatencyBucket(),
      abort_latency: () => new common.LatencyBucket(),
    },
  });
  m.extra.commit_latency.addMeasurement(7.5);
  const line = m.rollover();
  assert.deepEqual(Object.keys(line), [...common.METRICS_KEYS, ...pyExtra]);
  assert.deepEqual(Object.keys(line.commit_latency), [...common.BUCKET_KEYS, ...common.LATENCY_PERCENTILE_KEYS]);
  assert.equal(line.commit_latency.max, '7.5');
  assert.equal(line.transactions.count, '0');
});

test('percentileFromHist: the first bucket whose cumulative count reaches p × total, dense or sparse alike', () => {
  const dense = [0, 0, 5, 0, 3, 2];
  const sparse = new Map([
    [5, 2],
    [2, 5],
    [4, 3],
  ]);
  for (const hist of [dense, sparse]) {
    assert.equal(common.percentileFromHist(hist, 0.5), 2);
    assert.equal(common.percentileFromHist(hist, 0.6), 4);
    assert.equal(common.percentileFromHist(hist, 0.8), 4);
    assert.equal(common.percentileFromHist(hist, 0.9), 5);
    assert.equal(common.percentileFromHist(hist, 1), 5);
  }
  assert.equal(common.percentileFromHist([0, 0], 0.99), 0);
  assert.equal(common.percentileFromHist(new Map(), 0.99), 0);
});

test('nextTick: ticks keep to the start, and a stall skips the ticks less than half a window away', () => {
  assert.deepEqual(common.nextTick(0, 0, 0, 1000), { ticks: 1, delayMs: 1000 });
  // A tick 3 ms late: the next keeps to the start.
  assert.deepEqual(common.nextTick(0, 1, 1003, 1000), { ticks: 2, delayMs: 997 });
  // A stall to 4.7 s: ticks 2 to 5 are skipped (5 would be 300 ms away), and
  // the stalled window runs to tick 6.
  assert.deepEqual(common.nextTick(0, 1, 4700, 1000), { ticks: 6, delayMs: 1300 });
  // Exactly half a window away is kept.
  assert.deepEqual(common.nextTick(0, 1, 4500, 1000), { ticks: 5, delayMs: 500 });
  assert.deepEqual(common.nextTick(250, 0, 250, 5000), { ticks: 1, delayMs: 5000 });
});

test('latencyBucket: the floor in ms, clamped to 0 and to the top bucket', () => {
  assert.equal(common.latencyBucket(0.99), 0);
  assert.equal(common.latencyBucket(1), 1);
  assert.equal(common.latencyBucket(-3), 0);
  assert.equal(common.latencyBucket(10000.5), 10000);
  assert.equal(common.latencyBucket(10001), 10001);
  assert.equal(common.latencyBucket(99999), 10001);
  assert.equal(common.latencyBucket(700000, common.CONSUMER_MAX_LATENCY_MS), common.CONSUMER_MAX_LATENCY_MS);
});

test('LatencyStats: min, avg and max exact, the percentiles from the buckets, zeros without a sample', () => {
  assert.deepEqual(new common.LatencyStats().summary(), { min: 0, avg: 0, p50: 0, p90: 0, p95: 0, p99: 0, p999: 0, max: 0 });
  const s = new common.LatencyStats();
  for (const ms of [1.234, 2.5, 2.9, 40000]) s.add(ms);
  const sum = s.summary();
  assert.deepEqual(Object.keys(sum), common.LATENCY_KEYS);
  assert.equal(sum.min, 1.23);
  assert.equal(sum.avg, common.round2((1.234 + 2.5 + 2.9 + 40000) / 4));
  assert.equal(sum.max, 40000);
  assert.equal(sum.p50, 2);
  // The producer histogram tops out at its overflow bucket.
  assert.equal(sum.p99, common.MAX_LATENCY_MS + 1);
  const consumer = new common.LatencyStats(common.CONSUMER_MAX_LATENCY_MS);
  consumer.add(40000);
  assert.equal(consumer.summary().p99, 40000);
});

test('generateMessages: a constant prefix and a 50% random suffix; KEY_SIZE 0 gives null keys', () => {
  const keyed = common.generateMessages(10, 100, 50);
  assert.equal(keyed.length, 50);
  for (const [key, value] of keyed) {
    assert.equal(key.length, 10);
    assert.equal(value.length, 100);
  }
  // The first half of every value (the constant part) is shared.
  assert.deepEqual(keyed[0][1].subarray(0, 50), keyed[1][1].subarray(0, 50));
  assert.deepEqual(keyed[0][0].subarray(0, 5), keyed[1][0].subarray(0, 5));
  const plain = common.generateMessages(0, 8, 3);
  for (const [key, value] of plain) {
    assert.equal(key, null);
    assert.equal(value.length, 8);
  }
});

test('producerContractFromEnv: the shared names, defaults and units', () => {
  const d = common.producerContractFromEnv({});
  assert.equal(d.clientVersion, '3');
  assert.equal(d.valueSize, 2048);
  assert.equal(d.keySize, 0);
  assert.equal(d.batchSize, 1024 * 1024);
  assert.equal(d.maxRequestSize, 8 * 1024 * 1024);
  assert.equal(d.bufferMemory, null);
  assert.equal(d.lingerMs, 5);
  assert.equal(d.acks, 'all');
  assert.equal(d.enableIdempotence, false);
  assert.equal(d.compressionType, 'none');
  assert.equal(d.warmupS, 120);
  assert.equal(d.testDurationS, 600);
  assert.equal(d.createTopic, true);
  assert.equal(d.doVerify, true);
  assert.equal(d.sasl, null);
  const c = common.producerContractFromEnv({
    CLIENT_VERSION: 'kafkajs',
    BATCH_SIZE: '64',
    BUFFER_MEMORY: '32',
    LIMIT_RPS: '1000',
    TEST_DURATION_SECONDS: '60',
    ENABLE_IDEMPOTENCE: 'true',
    CREATE_TOPIC: 'False',
    KEY_SIZE: '100',
    VALUE_SIZE: '1024',
  });
  assert.equal(c.batchSize, 64 * 1024);
  // max.request.size is 64 batches, up to 8 MiB.
  assert.equal(c.maxRequestSize, 4 * 1024 * 1024);
  assert.equal(c.bufferMemory, 32 * 1024 * 1024);
  assert.equal(c.numMessages, 60000);
  assert.equal(c.messageSize, 1124);
  assert.equal(c.enableIdempotence, true);
  assert.equal(c.createTopic, false);
  assert.equal(common.producerContractFromEnv({ MAX_REQUEST_SIZE: '100000' }).maxRequestSize, 8 * 1024 * 1024);
  assert.equal(common.producerContractFromEnv({ LIMIT_RPS: '-5' }).limitRps, 0);
  assert.throws(() => common.producerContractFromEnv({ ACKS: '2' }), /ACKS=2/);
  assert.equal(common.producerContractFromEnv({ CLIENT_VERSION: '2-callback' }).clientVersion, '2-callback');
  assert.throws(() => common.producerContractFromEnv({ CLIENT_VERSION: '1' }), /CLIENT_VERSION=1: expected 3, 2, 2-callback or kafkajs/);
  assert.throws(() => common.producerContractFromEnv({ COMPRESSION_TYPE: 'brotli' }), /COMPRESSION_TYPE=brotli/);
  assert.throws(() => common.producerContractFromEnv({ LINGER_MS: '5ms' }), /LINGER_MS=5ms is not an integer/);
});

test('SASL is on only for a SASL protocol with mechanism, username and password', () => {
  const full = { SECURITY_PROTOCOL: 'SASL_SSL', SASL_MECHANISM: 'PLAIN', SASL_USERNAME: 'u', SASL_PASSWORD: 'p' };
  assert.deepEqual(common.saslFromEnv(full), { securityProtocol: 'SASL_SSL', mechanism: 'PLAIN', username: 'u', password: 'p' });
  assert.equal(common.saslFromEnv({ ...full, SECURITY_PROTOCOL: 'SSL' }), null);
  assert.equal(common.saslFromEnv({ ...full, SASL_PASSWORD: '' }), null);
  assert.equal(common.saslFromEnv({}), null);
  assert.match(
    common.jaasConfig({ mechanism: 'PLAIN', username: 'u', password: 'p' }),
    /^org\.apache\.kafka\.common\.security\.plain\.PlainLoginModule required username="u" password="p";$/,
  );
  assert.match(common.jaasConfig({ mechanism: 'SCRAM-SHA-512', username: 'u', password: 'p' }), /ScramLoginModule/);
});

test('redacted hides every secret, nested ones too', () => {
  const shown = common.redacted({
    'sasl.jaas.config': 'x',
    'sasl.password': 'y',
    acks: 'all',
    kafkajs: { sasl: { password: 'z', username: 'u' } },
  });
  assert.deepEqual(shown, {
    'sasl.jaas.config': '<hidden>',
    'sasl.password': '<hidden>',
    acks: 'all',
    kafkajs: { sasl: { password: '<hidden>', username: 'u' } },
  });
});

test("clientName: the driver's names, by CLIENT_VERSION and workload", () => {
  assert.equal(common.clientName('3'), 'javascript-rust');
  assert.equal(common.clientName('2', '-consumer'), 'javascript-librdkafka-consumer');
  assert.equal(common.clientName('2-callback'), 'javascript-librdkafka-callback');
  assert.equal(common.clientName('2-callback', '-consumer'), 'javascript-librdkafka-callback-consumer');
  assert.equal(common.clientName('kafkajs', '-txn'), 'javascript-kafkajs-txn');
});

test('a run ends with its exit code while a native call is stuck', { skip: process.execve === undefined }, () => {
  // Opening a FIFO nobody writes to stays in the thread pool for good, as a
  // librdkafka call without an answer does.
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'perf-exit-'));
  const fifo = path.join(dir, 'fifo');
  execFileSync('mkfifo', [fifo]);
  const script = `
    require('node:fs').open(${JSON.stringify(fifo)}, 'r', () => {});
    console.log('the last line');
    require(${JSON.stringify(require.resolve('../performance_common'))}).exitSoon(3, 100);
  `;
  const run = spawnSync(process.execPath, ['-e', script], { encoding: 'utf8', timeout: 20000, killSignal: 'SIGKILL' });
  fs.rmSync(dir, { recursive: true });
  assert.deepEqual([run.status, run.signal, run.stdout], [3, null, 'the last line\n']);
});
