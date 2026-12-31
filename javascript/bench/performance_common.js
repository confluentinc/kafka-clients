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

// What the three performance tests of this directory share: the environment
// contract, the message shape, the latency histograms, the metrics.jsonl
// collector and the results.json writer. A port of
// python/test/performance/performance_common.py and of the shared parts of
// its producer, consumer and transactional harnesses, kept in sync with them
// and with the Rust, C, Java and .NET harnesses (the same settings, message
// shape, metrics-file schema and reported numbers), so that
// `cargo xtask perf-cloud` reads every harness the same way.

const crypto = require('node:crypto');
const fs = require('node:fs');

/**
 * Latency histogram of the producer and transactional harnesses: 1 ms buckets
 * covering 0..MAX_LATENCY_MS, plus one overflow bucket (MAX_LATENCY_MS + 1).
 */
const MAX_LATENCY_MS = 10000;

/**
 * Latency histogram of the consumer harness: 1 ms buckets covering
 * 0..CONSUMER_MAX_LATENCY_MS, a longer latency counted in the top bucket.
 * Under saturation the end-to-end latency is the backlog's age.
 */
const CONSUMER_MAX_LATENCY_MS = 600000;

/** Fraction of each key / value that is random; the rest is a constant prefix. */
const RANDOMNESS = 0.5;

/** Number of pre-generated messages cycled through during the run. */
const GENERATED_MESSAGES = 10000;

/**
 * Seconds to keep collecting metrics after the measured interval, so the
 * cooldown is in metrics.jsonl (but not in the averages).
 */
const POST_TEST_AWAIT_SECONDS = 10;

/**
 * A counted run (a message target) also stops once its measured time reaches
 * TEST_DURATION_SECONDS + this many seconds; it then prints a `capped:` line
 * and does not fail for the shortfall.
 */
const COUNTED_RUN_CAP_SLACK_S = 10;

/** `results.json`'s `latency_ms` keys, in order. */
const LATENCY_KEYS = ['min', 'avg', 'p50', 'p90', 'p95', 'p99', 'p999', 'max'];

/** The top-level keys of a metrics.jsonl line, in Python's order. */
const METRICS_KEYS = [
  'rss',
  'cpu',
  'latency',
  'bytes',
  'messages',
  'window_start_ms',
  'window_end_ms',
  'measurement_start_ms',
  'measurement_end_ms',
];

/** The keys of each bucket object of a metrics.jsonl line. */
const BUCKET_KEYS = ['average', 'max', 'total', 'count'];

/** The extra keys of a latency bucket object. */
const LATENCY_PERCENTILE_KEYS = ['p50', 'p90', 'p99', 'p999'];

/**
 * An environment variable, or `fallback` when it is unset or empty.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @param {string} name the variable
 * @param {string | null} fallback its default
 * @returns {string | null} its value
 */
function envString(env, name, fallback) {
  const v = env[name];
  return v === undefined || v === '' ? fallback : v;
}

/**
 * An integer environment variable, or `fallback` when it is unset or empty.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @param {string} name the variable
 * @param {number | null} fallback its default
 * @returns {number | null} its value
 */
function envInt(env, name, fallback) {
  const v = env[name];
  if (v === undefined || v === '') return fallback;
  if (!/^-?\d+$/.test(v.trim())) throw new Error(`${name}=${v} is not an integer`);
  return Number.parseInt(v, 10);
}

/**
 * A boolean environment variable as the other harnesses read it: true for
 * exactly `True`.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @param {string} name the variable
 * @param {string} fallback its default, `True` or `False`
 * @returns {boolean} its value
 */
function envBool(env, name, fallback) {
  return envString(env, name, fallback) === 'True';
}

/** The clients CLIENT_VERSION picks. */
const CLIENT_VERSIONS = ['3', '2', '2-callback', 'kafkajs'];

/**
 * The client CLIENT_VERSION picks: `3` this repository's client (on the Rust
 * core), `2` the librdkafka-based @confluentinc/kafka-javascript 1.x through
 * its KafkaJS API, `2-callback` the same package through its callback-based
 * API, `kafkajs` KafkaJS.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @returns {string} one of CLIENT_VERSIONS
 */
function clientVersionFromEnv(env = process.env) {
  const v = envString(env, 'CLIENT_VERSION', '3');
  if (!CLIENT_VERSIONS.includes(v)) throw new Error(`CLIENT_VERSION=${v}: expected 3, 2, 2-callback or kafkajs`);
  return v;
}

/**
 * The client name of results.json: `javascript-<backend>`, then the
 * workload's suffix (`-consumer`, `-txn`) as the other groups name theirs.
 *
 * @param {string} clientVersion CLIENT_VERSION
 * @param {string} suffix the workload's suffix, empty for the producer
 * @returns {string} the name
 */
function clientName(clientVersion, suffix = '') {
  const backend = { 3: 'rust', 2: 'librdkafka', '2-callback': 'librdkafka-callback', kafkajs: 'kafkajs' }[clientVersion];
  return `javascript-${backend}${suffix}`;
}

/**
 * The producer settings of the producer and transactional tests, as the
 * other harnesses read them (BATCH_SIZE and MAX_REQUEST_SIZE in KiB,
 * BUFFER_MEMORY in MiB), returned in bytes.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @returns {object} the settings
 */
function producerContractFromEnv(env = process.env) {
  const keySize = envInt(env, 'KEY_SIZE', 0);
  const valueSize = envInt(env, 'VALUE_SIZE', 2048);
  let limitRps = envInt(env, 'LIMIT_RPS', 0);
  // LIMIT_RPS <= 0 is unbounded (max rate), as in the other harnesses.
  if (limitRps <= 0) limitRps = 0;
  const testDurationS = envInt(env, 'TEST_DURATION_SECONDS', 600);
  let numMessages = envInt(env, 'NUM_MESSAGES', 0);
  // A rate-limited run is bounded by rate × duration.
  if (limitRps > 0) numMessages = limitRps * testDurationS;
  // A 1024 KiB batch unless set, as in the C, Rust, Java and Python tests.
  const batchSize = envInt(env, 'BATCH_SIZE', 1024) * 1024;
  // batch.size × 64 unless set, capped at 8 MiB, set or not.
  const maxRequestSizeKib = envInt(env, 'MAX_REQUEST_SIZE', -1);
  const maxRequestSize = Math.min(maxRequestSizeKib >= 0 ? maxRequestSizeKib * 1024 : batchSize * 64, 8 * 1024 * 1024);
  const bufferMemoryMib = envInt(env, 'BUFFER_MEMORY', -1);
  const acks = envString(env, 'ACKS', 'all');
  if (!['all', '-1', '1', '0'].includes(acks)) throw new Error(`ACKS=${acks}: expected one of all, -1, 1, 0`);
  const strategy = envString(env, 'BUFFER_MEMORY_ALLOCATION_STRATEGY', null);
  if (strategy !== null && !['full', 'incremental'].includes(strategy)) {
    throw new Error(`BUFFER_MEMORY_ALLOCATION_STRATEGY=${strategy}: expected full or incremental`);
  }
  const compressionType = envString(env, 'COMPRESSION_TYPE', 'none');
  if (!['none', 'gzip', 'snappy', 'lz4', 'zstd'].includes(compressionType)) {
    throw new Error(`COMPRESSION_TYPE=${compressionType}: expected none, gzip, snappy, lz4 or zstd`);
  }
  const lingerMs = envInt(env, 'LINGER_MS', 5);
  const maxInFlight = envInt(env, 'MAX_IN_FLIGHT', null);
  const enableIdempotence = envString(env, 'ENABLE_IDEMPOTENCE', 'false');
  if (!['true', 'false'].includes(enableIdempotence)) {
    throw new Error(`ENABLE_IDEMPOTENCE=${enableIdempotence}: expected true or false`);
  }
  return {
    clientVersion: clientVersionFromEnv(env),
    bootstrapServers: envString(env, 'BOOTSTRAP_SERVERS', 'localhost:9092'),
    topic: envString(env, 'TOPIC_NAME', 'test-topic'),
    numMessages,
    limitRps,
    keySize,
    valueSize,
    messageSize: keySize + valueSize,
    batchSize,
    maxRequestSize,
    bufferMemory: bufferMemoryMib >= 0 ? bufferMemoryMib * 1024 * 1024 : null,
    bufferMemoryAllocationStrategy: strategy,
    lingerMs,
    maxInFlight,
    compressionType,
    enableIdempotence: enableIdempotence === 'true',
    acks,
    useDefaults: envBool(env, 'USE_DEFAULTS', 'False'),
    createTopic: envBool(env, 'CREATE_TOPIC', 'True'),
    partitions: envInt(env, 'PARTITIONS', -1),
    warmupS: envInt(env, 'WARMUP_SECONDS', 120),
    testDurationS,
    doVerify: envBool(env, 'DO_VERIFY', 'True'),
    p99LimitMs: envInt(env, 'P99_LIMIT_MS', 0),
    metricsFile: envString(env, 'METRICS_FILE', 'metrics.jsonl'),
    resultsFile: envString(env, 'RESULTS_FILE', 'results.json'),
    sasl: saslFromEnv(env),
  };
}

/**
 * The SASL settings, or null: SASL is on only for a SASL security protocol
 * with the mechanism, username and password all set, as in the other
 * harnesses.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @returns {{securityProtocol: string, mechanism: string, username: string, password: string} | null} the settings
 */
function saslFromEnv(env = process.env) {
  const securityProtocol = envString(env, 'SECURITY_PROTOCOL', null);
  const mechanism = envString(env, 'SASL_MECHANISM', null);
  const username = envString(env, 'SASL_USERNAME', null);
  const password = envString(env, 'SASL_PASSWORD', null);
  const enabled = (securityProtocol === 'SASL_PLAINTEXT' || securityProtocol === 'SASL_SSL') && Boolean(mechanism && username && password);
  if (!enabled) return null;
  return { securityProtocol, mechanism, username, password };
}

/**
 * The Java client's `sasl.jaas.config` for the SASL settings: the login module
 * of the mechanism (SCRAM's for SCRAM-SHA-256/512, PLAIN's otherwise).
 *
 * @param {{mechanism: string, username: string, password: string}} sasl the settings
 * @returns {string} the JAAS line
 */
function jaasConfig(sasl) {
  const module = sasl.mechanism.startsWith('SCRAM')
    ? 'org.apache.kafka.common.security.scram.ScramLoginModule'
    : 'org.apache.kafka.common.security.plain.PlainLoginModule';
  return `${module} required username="${sasl.username}" password="${sasl.password}";`;
}

/** The configuration keys whose values are secrets. */
const SECRET_KEYS = ['sasl.jaas.config', 'sasl.password', 'password'];

/**
 * A configuration with its secrets hidden, nested objects included, for the
 * log and results.json's `config`.
 *
 * @param {unknown} conf the configuration
 * @returns {unknown} the copy shown
 */
function redacted(conf) {
  if (conf === null || typeof conf !== 'object' || Array.isArray(conf)) return conf;
  const out = {};
  for (const [key, value] of Object.entries(conf)) {
    out[key] = SECRET_KEYS.includes(key) ? '<hidden>' : redacted(value);
  }
  return out;
}

/**
 * Prints a configuration, its secrets hidden.
 *
 * @param {string} title the heading line
 * @param {object} conf the configuration
 */
function printConfiguration(title, conf) {
  console.log(title);
  for (const [key, value] of Object.entries(redacted(conf))) {
    console.log(`  ${key}: ${typeof value === 'object' && value !== null ? JSON.stringify(value) : value}`);
  }
}

/**
 * The pre-generated messages: `n` [key, value] pairs, each a constant prefix
 * shared by every message plus a random suffix of RANDOMNESS of its size, so
 * payloads compress alike in every harness. KEY_SIZE 0 gives null keys.
 *
 * @param {number} keySize bytes of each key
 * @param {number} valueSize bytes of each value
 * @param {number} n the number of messages
 * @param {number} randomness the random fraction
 * @returns {Array<[Buffer | null, Buffer]>} the messages
 */
function generateMessages(keySize, valueSize, n = GENERATED_MESSAGES, randomness = RANDOMNESS) {
  const valueRand = Math.trunc(valueSize * randomness);
  const valueConst = crypto.randomBytes(valueSize - valueRand);
  const keyRand = Math.trunc(keySize * randomness);
  const keyConst = keySize > 0 ? crypto.randomBytes(keySize - keyRand) : null;
  const out = new Array(n);
  for (let i = 0; i < n; i++) {
    let key = null;
    if (keySize > 0) key = Buffer.concat([keyConst, crypto.randomBytes(keyRand)], keySize);
    const value = Buffer.concat([valueConst, crypto.randomBytes(valueRand)], valueSize);
    out[i] = [key, value];
  }
  return out;
}

/**
 * The 1 ms histogram bucket of a latency in ms: its floor, clamped to
 * 0..`top`.
 *
 * @param {number} latencyMs the latency
 * @param {number} top the top bucket
 * @returns {number} the bucket
 */
function latencyBucket(latencyMs, top = MAX_LATENCY_MS + 1) {
  return Math.min(Math.max(Math.floor(latencyMs), 0), top);
}

/**
 * The smallest latency-ms bucket whose cumulative count reaches the p-th
 * percentile (0 < p <= 1), percentileFromHist of the C, Rust, Java and Python
 * perf tests. `hist` is a dense array indexed by bucket or a sparse Map from
 * bucket to count.
 *
 * @param {number[] | Map<number, number>} hist the histogram
 * @param {number} p the percentile
 * @returns {number} the bucket
 */
function percentileFromHist(hist, p) {
  let buckets;
  let total = 0;
  if (hist instanceof Map) {
    buckets = [...hist.entries()].sort((a, b) => a[0] - b[0]);
    for (const [, count] of buckets) total += count;
  } else {
    buckets = hist.map((count, ms) => [ms, count]);
    for (const count of hist) total += count;
  }
  if (total === 0) return 0;
  const target = p * total;
  let cumulative = 0;
  let ms = 0;
  for (const [bucket, count] of buckets) {
    ms = bucket;
    cumulative += count;
    if (cumulative >= target) return ms;
  }
  return ms;
}

/**
 * Python's str() of a number, as the metrics.jsonl values carry it.
 *
 * @param {number} n the number
 * @returns {string} its text
 */
function pyStr(n) {
  if (n === -Infinity) return '-inf';
  if (n === Infinity) return 'inf';
  if (Number.isNaN(n)) return 'nan';
  return String(n);
}

/**
 * Python's round(x, 2).
 *
 * @param {number} x the number
 * @returns {number} it rounded
 */
function round2(x) {
  return Math.round((x + Number.EPSILON) * 100) / 100;
}

/** performance_common.py's Bucket: total, count and max of one window. */
class Bucket {
  constructor() {
    this.total = 0;
    this.count = 0;
    this.max = -Infinity;
  }

  /**
   * Adds one measurement.
   *
   * @param {number} m the measurement
   */
  addMeasurement(m) {
    this.total += m;
    this.count += 1;
    if (m > this.max) this.max = m;
  }

  /**
   * The window's line and a fresh start.
   *
   * @returns {Record<string, string>} the bucket's metrics.jsonl object
   */
  rollover() {
    const avg = this.count === 0 ? 0 : this.total / this.count;
    const out = { average: pyStr(avg), max: pyStr(this.max), total: pyStr(this.total), count: pyStr(this.count) };
    this.total = 0;
    this.count = 0;
    this.max = -Infinity;
    return out;
  }
}

/** A Bucket with a sparse 1 ms histogram, for the per-window percentiles. */
class LatencyBucket extends Bucket {
  /**
   * @param {number} top the top bucket
   */
  constructor(top = MAX_LATENCY_MS + 1) {
    super();
    this.top = top;
    this.hist = new Map();
  }

  /**
   * Adds one latency.
   *
   * @param {number} m the latency in ms
   */
  addMeasurement(m) {
    super.addMeasurement(m);
    const idx = latencyBucket(m, this.top);
    this.hist.set(idx, (this.hist.get(idx) || 0) + 1);
  }

  /**
   * The window's line, with its percentiles, and a fresh start.
   *
   * @returns {Record<string, string>} the bucket's metrics.jsonl object
   */
  rollover() {
    const out = super.rollover();
    out.p50 = pyStr(percentileFromHist(this.hist, 0.5));
    out.p90 = pyStr(percentileFromHist(this.hist, 0.9));
    out.p99 = pyStr(percentileFromHist(this.hist, 0.99));
    out.p999 = pyStr(percentileFromHist(this.hist, 0.999));
    this.hist = new Map();
    return out;
  }
}

/**
 * The process CPU of psutil's Process.cpu_percent(): the CPU time used since
 * the previous sample over the wall time since then, × 100, so one busy core
 * is 100% and several can exceed it. Every thread counts: the event loop's,
 * libuv's pool and a client's own. The first sample has no baseline: 0, as
 * psutil's first call.
 */
class CpuSampler {
  constructor() {
    this.last = null;
  }

  /**
   * The CPU since the previous sample.
   *
   * @returns {number} percent of one core
   */
  sample() {
    const now = performance.now();
    const usage = process.cpuUsage();
    const cpuUs = usage.user + usage.system;
    if (this.last === null) {
      this.last = { now, cpuUs };
      return 0;
    }
    const wallMs = now - this.last.now;
    const pct = wallMs > 0 ? ((cpuUs - this.last.cpuUs) / 1000 / wallMs) * 100 : 0;
    this.last = { now, cpuUs };
    return pct;
  }
}

/**
 * performance_common.py's Metrics: the per-window buckets, rolled over every
 * second into one metrics.jsonl line (written as it is made, so the driver
 * reports from it while the run goes on), and the CPU and RSS averages over
 * the measured interval only. `extraBuckets` names more buckets, appended
 * after the standard keys (the transactional harness's).
 */
/**
 * The metrics collector's tick after tick `ticks`: the first at least half a
 * window from `now`, ticks counting windows from `start`.
 *
 * @param {number} start the collector's start, performance.now()
 * @param {number} ticks the last tick
 * @param {number} now performance.now()
 * @param {number} intervalMs the window
 * @returns {{ticks: number, delayMs: number}} the next tick and the time to it
 */
function nextTick(start, ticks, now, intervalMs) {
  let next = ticks + 1;
  while (start + next * intervalMs - now < intervalMs / 2) next += 1;
  return { ticks: next, delayMs: start + next * intervalMs - now };
}

class Metrics {
  /**
   * @param {string} file metrics.jsonl's path
   * @param {{latencyTop?: number, extraBuckets?: Record<string, () => Bucket>}} options the
   *   latency histogram's top bucket and the extra buckets' factories
   */
  constructor(file, { latencyTop = MAX_LATENCY_MS + 1, extraBuckets = {} } = {}) {
    this.file = file;
    this.cpuSampler = new CpuSampler();
    this.rss = new Bucket();
    this.cpu = new Bucket();
    this.latency = new LatencyBucket(latencyTop);
    this.bytes = new Bucket();
    this.messages = new Bucket();
    this.extra = {};
    for (const [name, make] of Object.entries(extraBuckets)) this.extra[name] = make();
    this.timer = null;
    this.fd = null;
    this.totalExternalMetrics = 0;
    this.totalCpu = 0;
    this.totalRss = 0;
    this.windowStartMs = Date.now();
    this.measurementStartMs = -Infinity;
    this.measurementEndMs = -Infinity;
    this.lastMetrics = null;
  }

  /**
   * One window's line.
   *
   * @returns {Record<string, unknown>} the metrics.jsonl object
   */
  rollover() {
    const windowStartMs = this.windowStartMs;
    this.windowStartMs = Date.now();
    this.rss.addMeasurement(process.memoryUsage.rss());
    this.cpu.addMeasurement(this.cpuSampler.sample());
    const line = {
      rss: this.rss.rollover(),
      cpu: this.cpu.rollover(),
      latency: this.latency.rollover(),
      bytes: this.bytes.rollover(),
      messages: this.messages.rollover(),
      window_start_ms: pyStr(windowStartMs),
      window_end_ms: pyStr(this.windowStartMs),
      measurement_start_ms: pyStr(this.measurementStartMs),
      measurement_end_ms: pyStr(this.measurementEndMs),
    };
    for (const [name, bucket] of Object.entries(this.extra)) line[name] = bucket.rollover();
    return line;
  }

  /** One window: rolled over, counted in the averages when measured, written. */
  collect() {
    this.lastMetrics = this.rollover();
    // CPU and RSS are averaged over the measured interval only: neither the
    // warmup (not started) nor the cooldown (ended).
    const inMeasured = this.measurementStartMs !== -Infinity && this.measurementEndMs === -Infinity;
    if (inMeasured) {
      this.totalExternalMetrics += 1;
      this.totalCpu += Number(this.lastMetrics.cpu.average);
      this.totalRss += Number(this.lastMetrics.rss.average);
    }
    if (this.fd !== null) fs.writeSync(this.fd, `${JSON.stringify(this.lastMetrics)}\n`);
  }

  /**
   * Restarts the CPU sample's span now, so the next window's CPU covers only
   * what follows (Python's `_reset_cpu_baseline`, at the consumer's
   * measurement start).
   */
  resetCpuBaseline() {
    this.cpuSampler.sample();
  }

  /**
   * Starts the collector. It runs on the event loop (Node has no sampler
   * thread): each tick is scheduled from the collector's own start, so a late
   * tick does not shift the next ones, and the window bounds written are the
   * actual times. A tick that a stall left less than half a window away is
   * skipped, so the stalled window grows instead of being followed by a window
   * too short for its CPU sample to mean anything (Python's sampler sleeps a
   * whole window after each one).
   *
   * @param {number} intervalMs the window
   */
  startCollecting(intervalMs = 1000) {
    if (this.timer !== null) return;
    this.fd = fs.openSync(this.file, 'w');
    const start = performance.now();
    let ticks = 0;
    const schedule = () => {
      const next = nextTick(start, ticks, performance.now(), intervalMs);
      ticks = next.ticks;
      this.timer = setTimeout(() => {
        this.collect();
        schedule();
      }, next.delayMs);
    };
    schedule();
  }

  /** Stops the collector and closes metrics.jsonl. */
  stopCollecting() {
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
    if (this.fd !== null) fs.closeSync(this.fd);
    this.fd = null;
  }

  /**
   * The last window's CPU and RSS.
   *
   * @returns {{lastCpu: number, lastRss: number}} the values
   */
  lastValues() {
    if (this.lastMetrics === null) return { lastCpu: 0, lastRss: 0 };
    return { lastCpu: Number(this.lastMetrics.cpu.average), lastRss: Number(this.lastMetrics.rss.average) };
  }

  /**
   * The measured interval's CPU and RSS averages.
   *
   * @returns {{totalExternalMetrics: number, averageCpu: number, averageRss: number}} the averages
   */
  aggregations() {
    const n = this.totalExternalMetrics;
    return {
      totalExternalMetrics: n,
      averageCpu: n > 0 ? this.totalCpu / n : 0,
      averageRss: n > 0 ? this.totalRss / n : 0,
    };
  }
}

/**
 * A run's latencies: the exact sum, minimum and maximum (min/avg/max of the
 * summary) and the 1 ms histogram (its percentiles), dense for the producer
 * harnesses' 10 s, sparse for the consumer's 600 s.
 */
class LatencyStats {
  /**
   * @param {number} top the top bucket
   */
  constructor(top = MAX_LATENCY_MS + 1) {
    this.top = top;
    this.sparse = top > MAX_LATENCY_MS + 1;
    this.hist = this.sparse ? new Map() : new Array(top + 1).fill(0);
    this.count = 0;
    this.total = 0;
    this.min = Infinity;
    this.max = -Infinity;
  }

  /**
   * Adds one latency.
   *
   * @param {number} ms the latency
   */
  add(ms) {
    const idx = latencyBucket(ms, this.top);
    if (this.sparse) this.hist.set(idx, (this.hist.get(idx) || 0) + 1);
    else this.hist[idx] += 1;
    this.count += 1;
    this.total += ms;
    if (ms < this.min) this.min = ms;
    if (ms > this.max) this.max = ms;
  }

  /**
   * The p-th percentile's bucket.
   *
   * @param {number} p the percentile
   * @returns {number} the bucket
   */
  percentile(p) {
    return percentileFromHist(this.hist, p);
  }

  /**
   * results.json's latency object: the percentiles from the histogram,
   * min/avg/max exact, all 0 without a sample.
   *
   * @returns {Record<string, number>} the object, keys in LATENCY_KEYS' order
   */
  summary() {
    const n = this.count;
    return {
      min: n > 0 ? round2(this.min) : 0,
      avg: n > 0 ? round2(this.total / n) : 0,
      p50: this.percentile(0.5),
      p90: this.percentile(0.9),
      p95: this.percentile(0.95),
      p99: this.percentile(0.99),
      p999: this.percentile(0.999),
      max: n > 0 ? round2(this.max) : 0,
    };
  }
}

/**
 * Whether a prefilled topic's partition ends with the record at `offset`, so
 * that the consumer has to go back to its first record to read on.
 *
 * @param {number[] | null} ends each partition's end offset, or null with a live load
 * @param {number} partition the partition
 * @param {string | number | bigint} offset the record's offset
 * @returns {boolean} whether it does
 */
function endsPartition(ends, partition, offset) {
  return ends !== null && Number(offset) >= ends[partition] - 1;
}

/**
 * Writes results.json, pretty-printed as the Python harnesses write it.
 *
 * @param {string} file the path
 * @param {object} results the summary
 * @returns {boolean} whether it was written
 */
function writeResults(file, results) {
  try {
    fs.writeFileSync(file, `${JSON.stringify(results, null, 2)}\n`);
    console.log(`Results summary written to: ${file}`);
    return true;
  } catch (e) {
    console.log(`Failed to write ${file}: ${e instanceof Error ? e.message : String(e)}`);
    return false;
  }
}

/**
 * The text of a thrown value.
 *
 * @param {unknown} e the value
 * @returns {string} its message
 */
function errorText(e) {
  if (e instanceof Error) return `${e.name}: ${e.message}`;
  return String(e);
}

/**
 * A Promise resolving after `ms` milliseconds.
 *
 * @param {number} ms the wait
 * @returns {Promise<void>} the Promise
 */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * A Promise resolving after one turn of the event loop, so its timers and
 * I/O callbacks run.
 *
 * @returns {Promise<void>} the Promise
 */
function yieldTurn() {
  return new Promise((resolve) => setImmediate(resolve));
}

/**
 * The run's termination flag, set by SIGINT and SIGTERM. Only the flag, as
 * the other harnesses do: it ends the loops, and the clients are closed on
 * the way out.
 *
 * @returns {{terminating: boolean}} the flag holder
 */
function installSignalHandlers() {
  const state = { terminating: false };
  const onSignal = () => {
    process.stdout.write('Termination signal received, shutting down...\n');
    state.terminating = true;
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
  return state;
}

/**
 * Exits with `code` once stdout has drained: a closed client can hold a
 * handle open for a while, and a run must not wait for it. process.exit()
 * waits for the thread pool, so it never returns while a native client's call
 * is stuck there; process.execve() (Node 22.15) leaves with the code all the
 * same.
 *
 * @param {number} code the exit code
 * @param {number} [afterMs] how long it waits for the process to end by itself
 */
function exitSoon(code, afterMs = 5000) {
  process.exitCode = code;
  setTimeout(() => {
    if (process.execve !== undefined) process.execve('/bin/sh', ['sh', '-c', `exit ${Number(code)}`], {});
    process.exit(code);
  }, afterMs).unref();
}

module.exports = {
  MAX_LATENCY_MS,
  CONSUMER_MAX_LATENCY_MS,
  RANDOMNESS,
  GENERATED_MESSAGES,
  POST_TEST_AWAIT_SECONDS,
  COUNTED_RUN_CAP_SLACK_S,
  LATENCY_KEYS,
  METRICS_KEYS,
  BUCKET_KEYS,
  LATENCY_PERCENTILE_KEYS,
  SECRET_KEYS,
  envString,
  envInt,
  envBool,
  clientVersionFromEnv,
  clientName,
  producerContractFromEnv,
  saslFromEnv,
  jaasConfig,
  redacted,
  printConfiguration,
  generateMessages,
  latencyBucket,
  percentileFromHist,
  pyStr,
  round2,
  Bucket,
  LatencyBucket,
  CpuSampler,
  Metrics,
  nextTick,
  LatencyStats,
  endsPartition,
  writeResults,
  errorText,
  sleep,
  yieldTurn,
  installSignalHandlers,
  exitSoon,
};
