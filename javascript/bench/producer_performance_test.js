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

// Producer performance test of the JavaScript clients: throughput, latency,
// CPU and memory. It keeps the contract of the other producer performance
// tests (rust/tests/performance/producer_perf_test.rs,
// python/test/performance/producer_performance_test.py, the C, Java and .NET
// ones): the same settings, message shape, metrics-file schema and reported
// numbers, so `cargo xtask perf-cloud` compares them directly. README.md lists
// the settings and how each client gets them.
//
// CLIENT_VERSION picks the client, one per process:
//   3           this repository's client, on the Rust core (`javascript-rust`)
//   2           @confluentinc/kafka-javascript 1.x on librdkafka, through its
//               KafkaJS API (`javascript-librdkafka`)
//   2-callback  the same package through its callback-based API
//               (`javascript-librdkafka-callback`)
//   kafkajs     KafkaJS, behind the harness's Java accumulator (`javascript-kafkajs`)

const common = require('./performance_common');
const { recreateTopicInChild } = require('./topic_admin');

const { COUNTED_RUN_CAP_SLACK_S, POST_TEST_AWAIT_SECONDS, LatencyStats, sleep, errorText } = common;

/** An unbounded run checks its duration bound once every this many sends. */
const DURATION_CHECK_EVERY = 100;

/** The longest the end of a run waits for the completions after the flush. */
const DRAIN_TIMEOUT_MS = 30000;

/**
 * A send the producer rejects is tried again; this many rejections in a row,
 * with no send accepted between them, stop the run as failed (the Rust and C
 * harnesses' rule).
 */
const MAX_CONSECUTIVE_SEND_REJECTIONS = 1000;

/** Errors are logged for the first this many records, then only counted. */
const ERROR_LOG_LIMIT = 20;

/**
 * The producer backend of a CLIENT_VERSION. Only the selected client is loaded.
 *
 * @param {string} version CLIENT_VERSION
 * @returns {any} the backend's class
 */
function loadBackend(version) {
  switch (version) {
    case '3':
      return require('./backends/rust').Producer;
    case '2':
      return require('./backends/librdkafka').Producer;
    case '2-callback':
      return require('./backends/librdkafka_callback').Producer;
    default:
      return require('./backends/kafkajs').Producer;
  }
}

/**
 * The run's state, written by the loop and the completions.
 *
 * @returns {object} the state
 */
function newRun() {
  return {
    latency: new LatencyStats(),
    completed: 0,
    verified: 0,
    failed: 0,
    sent: 0,
    rejected: 0,
    capped: false,
    errorsLogged: 0,
  };
}

/**
 * Logs one record's error, the first ERROR_LOG_LIMIT of them.
 *
 * @param {object} run the run's state
 * @param {string} text the line
 */
function logError(run, text) {
  if (run.errorsLogged < ERROR_LOG_LIMIT) console.log(text);
  else if (run.errorsLogged === ERROR_LOG_LIMIT) console.log('(further errors counted, not logged)');
  run.errorsLogged += 1;
}

/**
 * Runs the test.
 *
 * @param {object} c the settings
 * @param {{terminating: boolean}} signals the termination flag
 * @param {{metrics: any, failed: boolean, budgetExceeded: boolean}} outcome what main() reports
 */
async function run(c, signals, outcome) {
  const Backend = loadBackend(c.clientVersion);
  const messages = common.generateMessages(c.keySize, c.valueSize);
  const metrics = new common.Metrics(c.metricsFile);
  outcome.metrics = metrics;
  if (c.limitRps === 0) {
    if (c.numMessages > 0) console.log(`Producing ${c.numMessages} messages at max rate`);
    else console.log(`Producing messages at max rate for ${c.testDurationS} seconds`);
  } else {
    console.log(`Producing ${c.numMessages} messages at ${c.limitRps} msg/s`);
  }
  metrics.startCollecting(1000);
  if (c.createTopic) {
    recreateTopicInChild({ bootstrapServers: c.bootstrapServers, topic: c.topic, partitions: c.partitions, sasl: c.sasl });
  }

  const backend = new Backend(c, messages);
  const conf = backend.effectiveConfig();
  console.log(`Running producer performance test with ${backend.label}...`);
  console.log(`Key size: ${c.keySize} bytes`);
  console.log(`Value size: ${c.valueSize} bytes`);
  console.log(`Verify: ${c.doVerify ? 'True' : 'False'}`);
  common.printConfiguration('Producer configuration:', conf);
  const r = newRun();
  // The latency accounting, written only from the completions, which run on
  // the event loop (the single writer). Latencies are performance.now() ms:
  // min/avg/max exact, the percentiles from floor-ms buckets. A failed record
  // counts as completed, and so in the throughput, as in the other
  // harnesses; it adds no latency nor metrics.jsonl sample, and is not
  // verified, which fails the run.
  const complete = (metadata, error, startMs) => {
    try {
      if (error !== null && error !== undefined) {
        r.failed += 1;
        logError(r, `Produce call resulted in error: ${errorText(error)}`);
        return;
      }
      if (!c.doVerify || backend.verify(metadata)) r.verified += 1;
      const latencyMs = performance.now() - startMs;
      metrics.latency.addMeasurement(latencyMs);
      metrics.messages.addMeasurement(1);
      metrics.bytes.addMeasurement(c.messageSize);
      r.latency.add(latencyMs);
    } catch (e) {
      console.log(`Delivery accounting failed: ${errorText(e)}`);
    } finally {
      r.completed += 1;
    }
  };

  try {
    await backend.connect();
    const n = messages.length;
    if (c.warmupS > 0) {
      // The contract's warmup: one record at a time, each awaited, every
      // 100 ms; not counted.
      console.log(`Warming up for ${c.warmupS} seconds ...`);
      const warmupEnd = performance.now() + c.warmupS * 1000;
      for (let i = 0; performance.now() < warmupEnd && !signals.terminating; i++) {
        try {
          const metadata = await backend.sendAndWait(i % n);
          if (c.doVerify && !backend.verify(metadata)) throw new Error('verification failed');
        } catch (e) {
          console.log(`Warmup failed due to message verification error: ${errorText(e)}`);
          outcome.failed = true;
          return;
        }
        await sleep(100);
      }
    }

    const beforeMs = Date.now();
    const first = performance.now();
    metrics.measurementStartMs = beforeMs;
    console.log(`Starting measured interval at ${beforeMs} ms: ${new Date(beforeMs).toISOString()}`);

    // Paced in ~100 ms windows: every max(floor(LIMIT_RPS / 10), 1) records,
    // sleep until first + sent / LIMIT_RPS, as the other harnesses do.
    const checkpoint = c.limitRps > 0 ? Math.max(Math.floor(c.limitRps / 10), 1) : 0;
    const pacingWaitMs = (sent, final) => {
      if (c.limitRps === 0) return 0;
      if (!final && sent % checkpoint !== 0) return 0;
      return first + (sent * 1000) / c.limitRps - performance.now();
    };
    const capMs = (c.testDurationS + COUNTED_RUN_CAP_SLACK_S) * 1000;
    let consecutiveRejections = 0;
    for (;;) {
      if (signals.terminating) break;
      if (c.numMessages > 0) {
        if (r.sent >= c.numMessages) break;
        if (performance.now() - first >= capMs) {
          r.capped = true;
          console.log(
            `capped: sent ${r.sent} of ${c.numMessages} records in ${((performance.now() - first) / 1000).toFixed(2)} s ` +
              `(TEST_DURATION_SECONDS + ${COUNTED_RUN_CAP_SLACK_S} s)`,
          );
          break;
        }
      }
      try {
        const pending = backend.send(r.sent % n, performance.now(), complete);
        if (pending !== undefined) await pending;
      } catch (e) {
        // A send the producer rejects (Java's send() throwing) is not counted
        // and the same record is tried again.
        consecutiveRejections += 1;
        r.rejected += 1;
        logError(r, `Send error: ${errorText(e)}`);
        if (consecutiveRejections >= MAX_CONSECUTIVE_SEND_REJECTIONS) {
          console.log(`${consecutiveRejections} consecutive sends rejected with no send accepted in between; stopping the run as failed`);
          outcome.failed = true;
          break;
        }
        continue;
      }
      consecutiveRejections = 0;
      r.sent += 1;
      const wait = pacingWaitMs(r.sent, false);
      if (wait > 0) await sleep(wait);
      if (c.numMessages === 0 && r.sent % DURATION_CHECK_EVERY === 0) {
        const duration = performance.now() - first;
        if (duration > (c.testDurationS + 1) * 1000) {
          console.log(`Test duration reached, ${(duration / 1000).toFixed(2)} seconds. Interrupting...\n`);
          break;
        }
      }
    }

    if (!signals.terminating) {
      const wait = pacingWaitMs(r.sent, true);
      if (wait > 0) await sleep(wait);
      // Flush, so the producer completes every pending record, then wait for
      // the completions (which record the latencies) to run.
      await backend.flush(() => signals.terminating);
      const drainDeadline = performance.now() + DRAIN_TIMEOUT_MS;
      while (r.completed < r.sent && performance.now() < drainDeadline) await sleep(10);
    }
    const afterMs = Date.now();
    const elapsedMs = performance.now() - first;
    metrics.measurementEndMs = afterMs;
    checkCompletion(c, signals, r, outcome);
    summarize(c, backend, metrics, conf, r, afterMs, elapsedMs, outcome);
  } finally {
    try {
      await backend.close();
    } catch (e) {
      console.log(`WARNING: closing the producer failed: ${errorText(e)}`);
    }
  }
}

/**
 * Fails the run, unless a signal ended it, when a completed record did not
 * verify, not every sent record completed, or none did. A counted run the time
 * cap stopped is held to what it sent. A timed run is held to it as well, where
 * the Rust, Python and C harnesses only check a counted one: the flush and the
 * drain are over, so a record without a report is lost, and the rates leave it
 * out.
 *
 * @param {object} c the settings
 * @param {{terminating: boolean}} signals the termination flag
 * @param {object} r the run's state
 * @param {{failed: boolean}} outcome what main() reports
 */
function checkCompletion(c, signals, r, outcome) {
  if (signals.terminating) return;
  if (r.verified !== r.completed) {
    console.log(`Verified messages ${r.verified} does not match completed messages ${r.completed}`);
    outcome.failed = true;
  }
  if (r.completed !== r.sent) {
    console.log(`Completed messages ${r.completed} does not match produced messages ${r.sent}`);
    outcome.failed = true;
  }
  if (r.completed === 0) {
    console.log(r.capped ? 'No messages completed before the time cap' : 'No messages completed');
    outcome.failed = true;
  }
}

/**
 * Prints the summary and writes results.json.
 *
 * @param {object} c the settings
 * @param {any} backend the backend
 * @param {any} metrics the collector
 * @param {object} conf the configuration shown
 * @param {object} r the run's state
 * @param {number} afterMs the measured interval's end, Date.now()
 * @param {number} elapsedMs the measured interval
 * @param {{failed: boolean, budgetExceeded: boolean}} outcome what main() reports
 */
function summarize(c, backend, metrics, conf, r, afterMs, elapsedMs, outcome) {
  const totalS = elapsedMs / 1000;
  const msgRate = totalS > 0 ? r.completed / totalS : 0;
  const mibRate = totalS > 0 ? (r.completed * c.messageSize) / (1024 * 1024) / totalS : 0;
  const agg = metrics.aggregations();
  const latency = r.latency.summary();
  console.log(`End time: ${afterMs} ms`);
  console.log(`Duration: ${elapsedMs} ms`);
  if (agg.totalExternalMetrics > 0) {
    const cpu = agg.averageCpu;
    const rssKib = agg.averageRss / 1024;
    console.log(`Average CPU: ${cpu.toFixed(2)} %`);
    console.log(`Average RSS: ${rssKib.toFixed(2)} KiB`);
    console.log(`CPU Efficiency: ${(msgRate / (cpu > 0 ? cpu : 1)).toFixed(2)} msg/(s * 1% CPU)`);
    console.log(`Memory Efficiency: ${(msgRate / (rssKib > 0 ? rssKib : 1)).toFixed(2)} msg/(s * KB RSS)`);
  } else {
    console.log('No external metrics collected');
  }
  console.log(`Average time: ${(r.completed > 0 ? elapsedMs / r.completed : 0).toFixed(2)} ms`);
  console.log(`Average rate msg/s: ${msgRate.toFixed(2)} msg/s`);
  console.log(`Average rate MiB/s: ${mibRate.toFixed(2)} MiB/s`);
  console.log(`Average latency: ${latency.avg.toFixed(2)} ms`);
  console.log(`Max latency: ${latency.max.toFixed(2)} ms`);
  console.log(`p50 latency: ${latency.p50} ms`);
  console.log(`p90 latency: ${latency.p90} ms`);
  console.log(`p99 latency: ${latency.p99} ms`);
  console.log(`p999 latency: ${latency.p999} ms`);
  if (r.rejected > 0) console.log(`Rejected sends: ${r.rejected} (not counted, sent again)`);

  const results = {
    test: 'producer',
    client: common.clientName(c.clientVersion),
    topic: c.topic,
    messages_measured: r.completed,
    duration_s: common.round2(totalS),
    throughput_msg_s: common.round2(msgRate),
    throughput_mib_s: common.round2(mibRate),
    latency_ms: latency,
    cpu_avg_pct: common.round2(agg.totalExternalMetrics > 0 ? agg.averageCpu : 0),
    rss_avg_kib: common.round2(agg.totalExternalMetrics > 0 ? agg.averageRss / 1024 : 0),
  };
  if (backend.bufferMemoryAllocationStrategy) results.buffer_memory_allocation_strategy = backend.bufferMemoryAllocationStrategy;
  Object.assign(results, {
    ...backend.extraResults(),
    messages_sent: r.sent,
    failed_sends: r.failed,
    rejected_sends: r.rejected,
    unverified: r.completed - r.failed - r.verified,
    config: common.redacted(conf),
  });
  if (!common.writeResults(c.resultsFile, results)) outcome.failed = true;
  if (c.p99LimitMs > 0 && latency.p99 > c.p99LimitMs) {
    outcome.budgetExceeded = true;
    console.log(`p99 latency ${latency.p99} ms exceeds budget ${c.p99LimitMs} ms`);
  }
}

/**
 * The test, from the environment.
 *
 * @returns {Promise<number>} the exit code
 */
async function main() {
  const signals = common.installSignalHandlers();
  const outcome = { metrics: null, failed: false, budgetExceeded: false };
  try {
    await run(common.producerContractFromEnv(), signals, outcome);
  } catch (e) {
    console.log(`Producer performance test failed: ${e instanceof Error && e.stack ? e.stack : e}`);
    outcome.failed = true;
  }
  if (outcome.metrics !== null) {
    console.log('Waiting for final metrics collection...');
    // Collect through a short cooldown, so the windows after the test are in
    // metrics.jsonl (not in the averages: the measured interval has ended).
    if (!signals.terminating) await sleep(POST_TEST_AWAIT_SECONDS * 1000);
    const last = outcome.metrics.lastValues();
    console.log(`Final CPU: ${last.lastCpu.toFixed(2)} %`);
    console.log(`Final RSS: ${(last.lastRss / 1024).toFixed(2)} KiB`);
    outcome.metrics.stopCollecting();
  }
  console.log('Done');
  return outcome.failed || outcome.budgetExceeded ? 1 : 0;
}

if (require.main === module) {
  main().then(common.exitSoon);
}

module.exports = { main, checkCompletion, summarize, newRun, MAX_CONSECUTIVE_SEND_REJECTIONS };
