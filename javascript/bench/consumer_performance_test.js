#!/usr/bin/env node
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

// Consumer end-to-end latency test of the JavaScript clients. It keeps the
// method of python/test/performance/consumer_performance_test.py, the C, Rust,
// Java and .NET consumer harnesses:
//
// - A record's latency is the wall clock when its poll (or batch) returned
//   minus its timestamp; the load (Kafka's kafka-producer-perf-test.sh) stamps
//   it with its CreateTime.
// - The consumer joins its group (KIP-848 where the client has it), starts at
//   the latest offset and settles to the live edge (no record for two poll
//   timeouts, or SETTLE_TIMEOUT_SECONDS).
// - A readiness gate needs READINESS_MIN_RECORDS records with a latency within
//   READINESS_TIMEOUT_SECONDS (else exit 2, setup not ready). Then
//   WARMUP_SECONDS from the first record, not counted, then
//   TEST_DURATION_SECONDS measured, with a metrics.jsonl window every
//   INTERVAL_SECONDS.
// - results.json has the producer harnesses' keys; it is written before the
//   consumer is closed.
//
// With PREFILLED_END_OFFSETS, each partition's end offset in partition order,
// the topic was filled before the run, which then measures how fast a client
// reads records that are already there: the consumer starts at the earliest
// offset, with no live edge to settle to, and goes back to a partition's first
// record when it reaches its end, so the topic lasts for any TEST_DURATION_SECONDS.
// Everything else is as with a live load. results.json has no latency_ms: it
// would be the records' age.
//
// USE_DEFAULTS=True (the cloud runs) keeps each client's defaults, except the
// settings FETCH_MIN_BYTES, FETCH_MAX_WAIT_MS, MAX_PARTITION_FETCH_BYTES and
// MAX_POLL_RECORDS set, and the two KafkaJS defaults set to Java's (README.md,
// "Fairness"). With KAFKA_BIN set the harness starts the load itself, at
// THROUGHPUT records/s, after the settle; `cargo xtask perf-cloud` starts its own.
//
// CLIENT_VERSION picks the client: 3 (`javascript-rust-consumer`), 2
// (`javascript-librdkafka-consumer`), 2-callback
// (`javascript-librdkafka-callback-consumer`) or kafkajs
// (`javascript-kafkajs-consumer`).

const common = require('./performance_common');
const { recreateTopicInChild } = require('./topic_admin');
const { startPerfProducer } = require('./kafka_tools');

const { CONSUMER_MAX_LATENCY_MS, LatencyStats, envInt, envString, envBool, errorText } = common;

/** The tuned fetch size of a run by hand (USE_DEFAULTS=False). */
const TUNED_FETCH_BYTES = 4 * 1024 * 1024;

/** max.poll.records under USE_DEFAULTS: the Java and Rust clients' default. */
const DEFAULT_MAX_POLL_RECORDS = 500;

/** The exit code of a setup that never went live: the driver retries it. */
const SETUP_NOT_READY_RC = 2;

/** The harness's clock: phase changes and time limits are checked this often. */
const TICK_MS = 100;

/**
 * A run with no record within this long of its measurement's start stops, and
 * so does one whose records stop for this long: its throughput would count the
 * time in which it read nothing.
 */
const NO_DATA_TIMEOUT_MS = 120000;

/**
 * PREFILLED_END_OFFSETS: the end offset of each partition of a topic filled
 * before the run.
 *
 * @param {string | null} value the variable, the offsets in partition order
 * @returns {number[] | null} the offsets, or null for a live load
 */
function prefilledEnds(value) {
  if (value === null) return null;
  return value.split(',').map((v, partition) => {
    const end = /^\d+$/.test(v.trim()) ? Number.parseInt(v, 10) : 0;
    // A consumer would never be sent back to the start of an empty partition.
    if (end < 1) throw new Error(`PREFILLED_END_OFFSETS: partition ${partition} ends at '${v}', and each one needs records`);
    return end;
  });
}

/**
 * The run's settings from the environment, as the Python consumer harness
 * reads them.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @returns {object} the settings
 */
function configFromEnv(env = process.env) {
  const clientVersion = common.clientVersionFromEnv(env);
  const useDefaults = envBool(env, 'USE_DEFAULTS', 'False');
  const tunedFetch = useDefaults ? null : TUNED_FETCH_BYTES;
  const maxPollRecords = envInt(env, 'MAX_POLL_RECORDS', null);
  const batchSize = envInt(env, 'CONSUMER_BATCH_SIZE', 2500);
  const compressionType = envString(env, 'COMPRESSION_TYPE', null);
  if (compressionType !== null && !['none', 'gzip', 'snappy', 'lz4', 'zstd'].includes(compressionType)) {
    throw new Error(`COMPRESSION_TYPE must be one of none, gzip, snappy, lz4, zstd; got ${compressionType}`);
  }
  return {
    clientVersion,
    bootstrapServers: envString(env, 'BOOTSTRAP_SERVERS', 'localhost:9092'),
    topic: envString(env, 'TOPIC_NAME', 'test-topic'),
    groupId: envString(env, 'GROUP_ID', `benchmark-${clientVersion}-${Math.floor(Date.now() / 1000)}`),
    warmupS: envInt(env, 'WARMUP_SECONDS', 120),
    testDurationS: envInt(env, 'TEST_DURATION_SECONDS', 600),
    intervalS: envInt(env, 'INTERVAL_SECONDS', 1),
    pollTimeoutMs: envInt(env, 'POLL_TIMEOUT_MS', 1000),
    messageSize: envInt(env, 'VALUE_SIZE', 2048),
    throughput: envInt(env, 'THROUGHPUT', 125000),
    numMessages: envInt(env, 'NUM_MESSAGES', 0),
    partitions: envInt(env, 'PARTITIONS', -1),
    createTopic: envBool(env, 'CREATE_TOPIC', 'True'),
    p99LimitMs: envInt(env, 'P99_LIMIT_MS', 0),
    joinTimeoutS: envInt(env, 'JOIN_TIMEOUT_SECONDS', 120),
    settleTimeoutS: envInt(env, 'SETTLE_TIMEOUT_SECONDS', 15),
    kafkaBin: envString(env, 'KAFKA_BIN', null),
    prefilledEnds: prefilledEnds(envString(env, 'PREFILLED_END_OFFSETS', null)),
    compressionType,
    useDefaults,
    fetchMinBytes: envInt(env, 'FETCH_MIN_BYTES', tunedFetch),
    maxPartitionFetchBytes: envInt(env, 'MAX_PARTITION_FETCH_BYTES', tunedFetch),
    fetchMaxWaitMs: envInt(env, 'FETCH_MAX_WAIT_MS', null),
    // The most records a poll returns: max.poll.records of the Rust-core
    // client, the batch of the librdkafka client's eachBatch or consume()
    // (MAX_POLL_RECORDS, else the tuned CONSUMER_BATCH_SIZE, or under
    // USE_DEFAULTS 500).
    maxPollRecords: maxPollRecords !== null ? maxPollRecords : useDefaults ? null : batchSize,
    librdkafkaBatch: maxPollRecords !== null ? maxPollRecords : useDefaults ? DEFAULT_MAX_POLL_RECORDS : batchSize,
    pollSingle: envBool(env, 'POLL_SINGLE', 'False'),
    resultsFile: envString(env, 'RESULTS_FILE', 'results.json'),
    metricsFile: envString(env, 'METRICS_FILE', 'metrics.jsonl'),
    readinessMinRecords: envInt(env, 'READINESS_MIN_RECORDS', 20),
    readinessTimeoutS: envInt(env, 'READINESS_TIMEOUT_SECONDS', 20),
    sasl: common.saslFromEnv(env),
  };
}

/**
 * The consumer backend of a CLIENT_VERSION. Only the selected client is loaded.
 *
 * @param {string} version CLIENT_VERSION
 * @returns {any} the backend's class
 */
function loadBackend(version) {
  switch (version) {
    case '3':
      return require('./backends/rust').Consumer;
    case '2':
      return require('./backends/librdkafka').Consumer;
    case '2-callback':
      return require('./backends/librdkafka_callback').Consumer;
    default:
      return require('./backends/kafkajs').Consumer;
  }
}

/**
 * The run: its phases (join, settle, ready, measure, done), driven by the
 * records the backend hands over and by a TICK_MS clock, and Python's
 * _Measurement bookkeeping.
 */
class Run {
  /**
   * @param {object} cfg the settings
   * @param {any} backend the consumer backend
   * @param {{terminating: boolean}} signals the termination flag
   */
  constructor(cfg, backend, signals) {
    this.cfg = cfg;
    this.backend = backend;
    this.signals = signals;
    this.metrics = new common.Metrics(cfg.metricsFile, { latencyTop: CONSUMER_MAX_LATENCY_MS });
    this.latency = new LatencyStats(CONSUMER_MAX_LATENCY_MS);
    this.phase = 'join';
    this.started = performance.now();
    this.phaseStart = this.started;
    this.lastRecordAt = -Infinity;
    this.pollNowMs = 0;
    this.readyMeasurable = 0;
    this.readyReceived = 0;
    this.consumeStart = null;
    this.warmupComplete = cfg.warmupS <= 0;
    this.measureStart = null;
    this.measured = 0;
    this.load = null;
    this.timer = null;
    // How the run ended: 'done', 'not-ready', 'failed'.
    this.outcome = null;
    this.ended = new Promise((resolve) => {
      this.end = resolve;
    });
  }

  /** Starts the clock. */
  startClock() {
    this.timer = setInterval(() => this.#tick(), TICK_MS);
  }

  /**
   * The records of one poll start: the wall clock their latency is taken at.
   *
   * @param {number} pollNowMs Date.now() when the poll returned
   */
  batch(pollNowMs) {
    this.pollNowMs = pollNowMs;
    this.lastRecordAt = performance.now();
  }

  /**
   * One record.
   *
   * @param {number} tsMs its timestamp
   * @param {number} nbytes its key and value bytes
   */
  record(tsMs, nbytes) {
    switch (this.phase) {
      case 'measure':
        this.#measure(tsMs, nbytes);
        return;
      case 'ready':
        this.readyReceived += 1;
        if (tsMs > 0 && Date.now() - tsMs >= 0) this.readyMeasurable += 1;
        if (this.readyMeasurable >= this.cfg.readinessMinRecords) {
          console.log(`>>> pipeline live (${this.readyMeasurable} records confirmed); measuring`);
          this.#begin();
        }
        return;
      default:
    }
  }

  /**
   * The backend failed: the run ends.
   *
   * @param {unknown} e the error
   */
  failed(e) {
    console.error(`ERROR: the consumer failed: ${errorText(e)}`);
    this.#finish('failed');
  }

  /** Python's _Measurement.begin: the collector starts, and the warmup (or the measurement). */
  #begin() {
    this.phase = 'measure';
    this.metrics.resetCpuBaseline();
    this.metrics.startCollecting(this.cfg.intervalS * 1000);
    this.phaseStart = performance.now();
    if (this.warmupComplete) {
      this.measureStart = performance.now();
      this.metrics.measurementStartMs = Date.now();
    }
  }

  /**
   * Python's _Measurement.process_record.
   *
   * @param {number} tsMs the record's timestamp
   * @param {number} nbytes its bytes
   */
  #measure(tsMs, nbytes) {
    const now = performance.now();
    if (this.consumeStart === null) this.consumeStart = now;
    if (!this.warmupComplete) {
      if (now - this.consumeStart >= this.cfg.warmupS * 1000) {
        this.warmupComplete = true;
        this.measureStart = now;
        // The warmup's CPU stays out of the first measured window.
        this.metrics.resetCpuBaseline();
        this.metrics.measurementStartMs = Date.now();
        console.log(`>>> warmup complete (${this.cfg.warmupS}s); measuring`);
      }
      return;
    }
    // Every measured record counts in the throughput; only one with a
    // timestamp has a latency. A negative latency (a clock step) lands in
    // bucket 0.
    this.metrics.bytes.addMeasurement(nbytes);
    this.metrics.messages.addMeasurement(1);
    this.measured += 1;
    // Taken from a prefilled topic's records too, though it is not reported:
    // a record then costs the harness the same in every consumer test.
    if (tsMs > 0) {
      const latency = this.pollNowMs - tsMs;
      this.latency.add(latency);
      this.metrics.latency.addMeasurement(latency);
    }
    if (this.cfg.numMessages > 0 && this.measured >= this.cfg.numMessages) this.#finish('done');
  }

  #tick() {
    const now = performance.now();
    if (this.signals.terminating) {
      this.#finish(this.phase === 'measure' ? 'done' : 'failed');
      return;
    }
    switch (this.phase) {
      case 'join':
        if (this.backend.isAssigned()) {
          console.log(`>>> assigned after ${((now - this.phaseStart) / 1000).toFixed(1)}s`);
          // A prefilled topic has no live edge, and no load to start.
          this.phase = this.cfg.prefilledEnds === null ? 'settle' : 'ready';
          this.phaseStart = now;
        } else if (now - this.phaseStart >= this.cfg.joinTimeoutS * 1000) {
          console.error('ERROR: timed out waiting for assignment');
          this.#finish('failed');
        }
        return;
      case 'settle': {
        // The live edge: no record for two poll timeouts (two empty polls).
        const quiet = now - Math.max(this.phaseStart, this.lastRecordAt) >= 2 * this.cfg.pollTimeoutMs;
        if (quiet || now - this.phaseStart >= this.cfg.settleTimeoutS * 1000) {
          console.log('>>> at live edge');
          this.#startLoad();
          this.phase = 'ready';
          this.phaseStart = now;
        }
        return;
      }
      case 'ready':
        if (now - this.phaseStart >= this.cfg.readinessTimeoutS * 1000) {
          console.error(
            `SETUP_NOT_READY: ${this.readyMeasurable}/${this.cfg.readinessMinRecords} measurable records ` +
              `(${this.readyReceived} received) in ${this.cfg.readinessTimeoutS}s at live edge`,
          );
          this.#finish('not-ready');
        }
        return;
      case 'measure':
        if (this.warmupComplete && this.measureStart !== null && now - this.measureStart >= this.cfg.testDurationS * 1000) {
          this.#finish('done');
        } else if (!this.warmupComplete && this.consumeStart === null && now - this.phaseStart >= NO_DATA_TIMEOUT_MS) {
          console.error('ERROR: no records within 120s (is something producing?)');
          this.#finish('done');
        } else if (this.consumeStart !== null && now - this.lastRecordAt >= NO_DATA_TIMEOUT_MS) {
          console.error('ERROR: the records stopped: none for 120s');
          this.#finish('failed');
        }
        return;
      default:
    }
  }

  /** With KAFKA_BIN, the load: kafka-producer-perf-test.sh at THROUGHPUT. */
  #startLoad() {
    const cfg = this.cfg;
    if (!cfg.kafkaBin) return;
    const pad = cfg.warmupS + cfg.testDurationS + 30;
    const total = cfg.numMessages > 0 ? cfg.numMessages : cfg.throughput * pad;
    console.log(
      `>>> Launching producer: throughput=${cfg.throughput} msg/s, ${cfg.messageSize} bytes, ~${total} records, ` +
        `compression=${cfg.compressionType || 'default'}`,
    );
    this.load = startPerfProducer({
      kafkaBin: cfg.kafkaBin,
      topic: cfg.topic,
      numRecords: total,
      recordSize: cfg.messageSize,
      throughput: cfg.throughput,
      bootstrapServers: cfg.bootstrapServers,
      sasl: cfg.sasl,
      compressionType: cfg.compressionType,
      logFile: 'producer.log',
    });
  }

  /**
   * Ends the run once.
   *
   * @param {string} outcome how it ended
   */
  #finish(outcome) {
    if (this.phase === 'done') return;
    this.phase = 'done';
    this.outcome = outcome;
    this.measuredDurationS = this.measureStart === null ? 0 : (performance.now() - this.measureStart) / 1000;
    this.metrics.measurementEndMs = Date.now();
    if (this.timer !== null) clearInterval(this.timer);
    // The load stops with the measurement.
    if (this.load !== null) this.load.stop();
    // One last line, with measurement_end_ms set and outside the averages, as
    // Python's sampler writes one more window after the measurement ends.
    if (this.metrics.timer !== null) this.metrics.collect();
    this.metrics.stopCollecting();
    this.end();
  }
}

/**
 * Prints the summary and writes results.json, as Python's _summarize: the
 * percentiles from the 1 ms histogram, min/avg/max exact. Not written when
 * nothing was measured.
 *
 * @param {object} cfg the settings
 * @param {Run} run the finished run
 * @param {object} conf the configuration shown
 * @returns {{stats: object, written: boolean}} the summary, and whether results.json has it
 */
function summarize(cfg, run, conf) {
  const d = run.measuredDurationS;
  const thrMsg = d > 0 ? run.measured / d : 0;
  const thrMib = d > 0 ? (run.measured * cfg.messageSize) / (1024 * 1024) / d : 0;
  // The age of a prefilled topic's records says nothing about the client.
  const latency = cfg.prefilledEnds === null ? run.latency.summary() : null;
  const agg = run.metrics.aggregations();
  const stats = {
    test: 'consumer',
    client: common.clientName(cfg.clientVersion, '-consumer'),
    client_version: cfg.clientVersion,
    topic: cfg.topic,
    messages_measured: run.measured,
    duration_s: common.round2(d),
    throughput_msg_s: common.round2(thrMsg),
    throughput_mib_s: common.round2(thrMib),
  };
  if (latency !== null) stats.latency_ms = latency;
  else stats.prefilled_records = cfg.prefilledEnds.reduce((a, b) => a + b, 0);
  let rssAvgMb = 0;
  if (agg.totalExternalMetrics > 0) {
    rssAvgMb = agg.averageRss / (1024 * 1024);
    stats.rss_avg_mb = common.round2(rssAvgMb);
  }
  stats.cpu_avg_pct = common.round2(agg.totalExternalMetrics > 0 ? agg.averageCpu : 0);
  stats.rss_avg_kib = common.round2(rssAvgMb * 1024);
  const extra = run.backend.extraResults();
  Object.assign(stats, extra, { config: common.redacted(conf) });
  const bar = '='.repeat(72);
  console.log(`\n${bar}`);
  console.log(`SUMMARY - CLIENT_VERSION=${cfg.clientVersion} (warmup excluded)`);
  console.log(bar);
  console.log(`Measured messages: ${run.measured}`);
  console.log(`Duration:          ${d.toFixed(2)} s`);
  console.log(`Throughput:        ${thrMsg.toFixed(0)} msg/s  (${thrMib.toFixed(2)} MiB/s)`);
  if (latency !== null) {
    console.log(
      `E2E latency (ms):  min=${latency.min} avg=${latency.avg} p50=${latency.p50} p90=${latency.p90} ` +
        `p95=${latency.p95} p99=${latency.p99} p99.9=${latency.p999} max=${latency.max}`,
    );
  } else {
    console.log(`Prefilled records: ${stats.prefilled_records}, read in a loop; no latency`);
  }
  if (agg.totalExternalMetrics > 0) {
    console.log(`CPU (% one core):  avg=${agg.averageCpu.toFixed(1)}`);
    console.log(`RSS (MB):          avg=${rssAvgMb.toFixed(1)}`);
  }
  if (extra.consumer_rejoins > 0) {
    console.log(`Group rejoins:     ${extra.consumer_rejoins} (${extra.records_read_again} records read again, not counted)`);
  }
  console.log(bar);
  const written = run.measured > 0 && common.writeResults(cfg.resultsFile, stats);
  return { stats, written };
}

/**
 * The test, from the environment.
 *
 * @returns {Promise<number>} the exit code
 */
async function main() {
  const signals = common.installSignalHandlers();
  const cfg = configFromEnv();
  const Backend = loadBackend(cfg.clientVersion);
  const bar = '='.repeat(72);
  console.log(bar);
  console.log(`Consumer E2E Latency Benchmark - CLIENT_VERSION=${cfg.clientVersion} (poll=${cfg.pollSingle ? 'single' : 'batch'})`);
  console.log(bar);
  console.log(`Bootstrap: ${cfg.bootstrapServers}  Topic: ${cfg.topic}  Group: ${cfg.groupId}`);
  console.log(`Warmup: ${cfg.warmupS}s  Measure: ${cfg.testDurationS}s  Interval: ${cfg.intervalS}s  Poll: ${cfg.pollTimeoutMs}ms`);
  console.log(bar);
  if (cfg.createTopic) {
    recreateTopicInChild({ bootstrapServers: cfg.bootstrapServers, topic: cfg.topic, partitions: cfg.partitions, sasl: cfg.sasl });
  }
  const backend = new Backend(cfg);
  const conf = backend.effectiveConfig();
  console.log(`Client: ${backend.label}`);
  common.printConfiguration('Consumer configuration:', conf);
  const run = new Run(cfg, backend, signals);
  let code = 0;
  try {
    run.startClock();
    // The run's own timer ends a join that never comes, so a start() that
    // hangs (a connect that never returns) does not hold the process; its
    // failure after the run ended is moot.
    const started = backend.start(run);
    started.catch(() => {});
    await Promise.race([started, run.ended]);
    await run.ended;
    if (run.outcome === 'not-ready') {
      code = SETUP_NOT_READY_RC;
    } else if (run.outcome === 'failed') {
      code = 1;
    } else {
      const { stats, written } = summarize(cfg, run, conf);
      if (cfg.p99LimitMs > 0 && stats.latency_ms !== undefined && stats.latency_ms.p99 > cfg.p99LimitMs) {
        console.error(`FAIL: p99 latency ${stats.latency_ms.p99} ms exceeds budget ${cfg.p99LimitMs} ms`);
        code = 1;
      }
      if (stats.messages_measured <= 0) {
        console.error('FAIL: no messages measured');
        code = 1;
      } else if (!written) {
        code = 1;
      }
    }
  } catch (e) {
    console.error(`Consumer performance test failed: ${e instanceof Error && e.stack ? e.stack : e}`);
    code = 1;
    run.failed(e);
  } finally {
    // The results are written before the close, so a failing close cannot
    // discard them.
    try {
      await backend.close();
    } catch (e) {
      console.error(`WARNING: closing the consumer failed: ${errorText(e)}`);
    }
  }
  return code;
}

if (require.main === module) {
  main().then(common.exitSoon, (e) => {
    console.error(`Consumer performance test failed: ${errorText(e)}`);
    common.exitSoon(1);
  });
}

module.exports = { main, configFromEnv, summarize, Run };
