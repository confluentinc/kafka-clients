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

// Transactional producer performance test of the JavaScript clients. It keeps
// the contract of the other transactional harnesses
// (python/test/performance/transactional_producer_performance_test.py, the
// Rust, C, Java and .NET ones): the producer test's settings, message shape,
// warmup, pacing and metrics, plus the transactions' numbers
// (committed_transactions, aborted_transactions, aborted_records,
// error_aborted_transactions, transactions_per_s, commit_latency_ms,
// abort_latency_ms, and the transactions / commit_latency / abort_latency
// buckets of metrics.jsonl).
//
// TXN_MODE=produce (the default): each of NUM_TRANSACTIONAL_PRODUCERS
// producers begins a transaction, sends RECORDS_PER_TRANSACTION records and
// commits, or aborts at ABORT_RATE (an even, deterministic spread). TXN_MODE=eos:
// each producer's consumer reads SOURCE_TOPIC (one group, GROUP_ID), and each
// poll's records go to TOPIC_NAME in a transaction with the consumed offsets.
// With KAFKA_BIN, SOURCE_TOPIC is filled first by kafka-producer-perf-test.sh.
//
// A record's latency runs from its send to its transaction's commit
// completing (committed transactions only); a commit's from begin to commit
// completing; an abort's from begin to abort completing (ABORT_RATE's aborts
// only). A commit is complete once it has returned and the outcome of every
// record is known: this client's returns with all of them, as Java's does,
// while confluent-kafka-js hands its delivery reports over after it. With
// LIMIT_RPS each producer paces at the transaction boundary only.
// A commit, abort or send-offsets call failing with a retriable error is made
// again, up to 3 times, as the Rust, C and .NET harnesses do; an abort forced
// by an error, not by ABORT_RATE, fails the run.
//
// CLIENT_VERSION picks the client: 3 (`javascript-rust-txn`), 2
// (`javascript-librdkafka-txn`), 2-callback
// (`javascript-librdkafka-callback-txn`) or kafkajs (`javascript-kafkajs-txn`).

const common = require('./performance_common');
const { recreateTopicInChild } = require('./topic_admin');
const { startPerfProducer } = require('./kafka_tools');

const { COUNTED_RUN_CAP_SLACK_S, POST_TEST_AWAIT_SECONDS, Bucket, LatencyBucket, LatencyStats, envInt, envString, errorText, sleep } =
  common;

/** The attempts a commit, abort or send-offsets call gets while it fails with a retriable error. */
const MAX_TXN_CALL_ATTEMPTS = 3;

/** An EOS poll's longest wait. */
const EOS_POLL_TIMEOUT_MS = 500;

/**
 * EOS with a message target: the run fails when no producer has finished a
 * transaction for this long while the processed records are below it.
 */
const EOS_IDLE_TIMEOUT_MS = 30000;

/**
 * The run's settings: the producer test's, plus the transactions'.
 *
 * @param {NodeJS.ProcessEnv} env the environment
 * @returns {object} the settings
 */
function configFromEnv(env = process.env) {
  const c = common.producerContractFromEnv(env);
  const transactionalId = envString(env, 'TRANSACTIONAL_ID', 'perf-txn');
  const txnMode = envString(env, 'TXN_MODE', 'produce');
  const abortRate = Number.parseFloat(envString(env, 'ABORT_RATE', '0'));
  if (!Number.isFinite(abortRate)) throw new Error(`ABORT_RATE=${env.ABORT_RATE} is not a number`);
  return {
    ...c,
    recordsPerTransaction: Math.max(1, envInt(env, 'RECORDS_PER_TRANSACTION', 100)),
    abortRate: Math.min(1, Math.max(0, abortRate)),
    numProducers: Math.max(1, envInt(env, 'NUM_TRANSACTIONAL_PRODUCERS', 1)),
    transactionalId,
    txnMode,
    eos: txnMode === 'eos',
    sourceTopic: envString(env, 'SOURCE_TOPIC', null),
    groupId: envString(env, 'GROUP_ID', `${transactionalId}-eos-consumer`),
    kafkaBin: envString(env, 'KAFKA_BIN', null),
    seedThroughput: envInt(env, 'SEED_THROUGHPUT', -1),
    seedCount: envInt(env, 'SEED_COUNT', null),
  };
}

/**
 * The client of a CLIENT_VERSION: its Transactional and EosConsumer.
 *
 * @param {string} version CLIENT_VERSION
 * @returns {any} the backend module
 */
function loadBackend(version) {
  switch (version) {
    case '3':
      return require('./backends/rust');
    case '2':
      return require('./backends/librdkafka');
    case '2-callback':
      return require('./backends/librdkafka_callback');
    default:
      return require('./backends/kafkajs');
  }
}

/**
 * The deterministic, evenly spread abort (Bresenham): transaction `i` (from
 * 0) of a producer aborts iff floor((i + 1) × rate) > floor(i × rate), the
 * same IEEE-754 arithmetic as the other harnesses.
 *
 * @param {number} i the transaction's index
 * @param {number} rate ABORT_RATE
 * @returns {boolean} whether it aborts
 */
function shouldAbort(i, rate) {
  if (rate <= 0) return false;
  return Math.floor((i + 1) * rate) > Math.floor(i * rate);
}

/**
 * Splits a message target across producers: the first `total % producers`
 * get one record more.
 *
 * @param {number} total the target
 * @param {number} producers the producers
 * @returns {number[]} each producer's share
 */
function producerShares(total, producers) {
  const base = Math.floor(total / producers);
  const extra = total % producers;
  return Array.from({ length: producers }, (_, k) => base + (k < extra ? 1 : 0));
}

/**
 * The records to seed SOURCE_TOPIC with: SEED_COUNT, else NUM_MESSAGES, else
 * enough for the whole measured window.
 *
 * @param {object} c the settings
 * @returns {number} the records
 */
function seedRecordCount(c) {
  if (c.seedCount !== null) return Math.max(1, c.seedCount);
  if (c.numMessages > 0) return c.numMessages;
  const rate = c.seedThroughput > 0 ? c.seedThroughput : 125000;
  return Math.max(1, rate * (c.testDurationS + 30));
}

/** The run's shared state: the counters, the histograms and its end flags. */
class Stats {
  /**
   * @param {object} c the settings
   * @param {any} metrics the collector
   */
  constructor(c, metrics) {
    this.c = c;
    this.metrics = metrics;
    this.latency = new LatencyStats();
    this.commitLatency = new LatencyStats();
    this.abortLatency = new LatencyStats();
    this.completed = 0;
    this.verified = 0;
    this.committed = 0;
    this.aborted = 0;
    this.abortedRecords = 0;
    this.errorAborted = 0;
    this.reportWaitMs = 0;
    this.eventLoopBusy = 0;
    this.recordsSent = 0;
    this.eosProcessed = 0;
    this.eosLastProgress = performance.now();
    this.capped = false;
    this.failed = false;
  }

  /**
   * Fails the run.
   *
   * @param {string} reason why
   */
  fail(reason) {
    console.error(`ERROR: ${reason}`);
    this.failed = true;
  }

  /**
   * A committed transaction.
   *
   * @param {number} ms begin to commit
   * @param {number} reportWaitMs the part of it after the commit returned, until every record's outcome was known
   */
  commit(ms, reportWaitMs) {
    this.reportWaitMs += reportWaitMs;
    this.metrics.extra.transactions.addMeasurement(1);
    this.metrics.extra.commit_latency.addMeasurement(ms);
    this.committed += 1;
    this.commitLatency.add(ms);
  }

  /**
   * An ABORT_RATE abort.
   *
   * @param {number} ms begin to abort
   * @param {number} records its records
   */
  abort(ms, records) {
    this.metrics.extra.abort_latency.addMeasurement(ms);
    this.aborted += 1;
    this.abortedRecords += records;
    this.abortLatency.add(ms);
  }

  /**
   * An abort an error forced, or a signal (`error` false): no latency.
   *
   * @param {number} records its records
   * @param {boolean} error whether an error forced it
   */
  errorAbort(records, error) {
    this.aborted += 1;
    this.abortedRecords += records;
    if (error) this.errorAborted += 1;
  }

  /**
   * One committed record.
   *
   * @param {number} ms send to commit
   * @param {boolean} ok whether it verified
   */
  record(ms, ok) {
    this.metrics.latency.addMeasurement(ms);
    this.metrics.messages.addMeasurement(1);
    this.metrics.bytes.addMeasurement(this.c.messageSize);
    this.completed += 1;
    if (ok) this.verified += 1;
    this.latency.add(ms);
  }
}

/**
 * A producer's pacing at the transaction boundary: before begin, it sleeps
 * until the measured start plus its records sent over its rate.
 */
class RateLimiter {
  /**
   * @param {number} rate records per second, 0 for no limit
   * @param {number} start the measured start, performance.now()
   */
  constructor(rate, start) {
    this.rate = rate;
    this.start = start;
  }

  /**
   * Waits until `sent` records are due.
   *
   * @param {number} sent the records sent
   */
  async wait(sent) {
    if (this.rate <= 0) return;
    const ms = this.start + (sent * 1000) / this.rate - performance.now();
    if (ms > 0) await sleep(ms);
  }
}

/** One producer's transactions, the .NET and Python harnesses' worker. */
class Worker {
  /**
   * @param {object} ctx the run: settings, stats, backend, messages, signals and measured start
   * @param {number} index the producer's index
   * @param {number} share its records, 0 for the duration or an EOS run
   * @param {number} rate its records per second
   */
  constructor(ctx, index, share, rate) {
    this.ctx = ctx;
    this.c = ctx.c;
    this.stats = ctx.stats;
    this.index = index;
    this.who = `${this.c.eos ? 'EOS producer' : 'Producer'} ${index}`;
    this.share = share;
    this.rate = new RateLimiter(rate, ctx.start);
    this.txnIndex = 0;
    this.sent = 0;
    this.producer = null;
    this.consumer = null;
  }

  /**
   * Makes a transactional call again while it fails with a retriable error,
   * up to MAX_TXN_CALL_ATTEMPTS attempts.
   *
   * @param {() => Promise<void>} call the call
   */
  async retry(call) {
    for (let attempt = 1; ; attempt++) {
      try {
        await call();
        return;
      } catch (e) {
        if (attempt >= MAX_TXN_CALL_ATTEMPTS || this.ctx.signals.terminating || this.producer.classify(e) !== 'retriable') throw e;
        console.log(`Retriable transaction error (attempt ${attempt} of ${MAX_TXN_CALL_ATTEMPTS}): ${errorText(e)}`);
      }
    }
  }

  /**
   * Aborts the open transaction after an error (or a signal, `error` false)
   * and counts it. Returns false when the worker must stop: the error was
   * fatal, or the abort failed.
   *
   * @param {number} records its records
   * @param {boolean} error whether an error forced it
   * @param {unknown} cause the error
   * @returns {Promise<boolean>} whether to go on
   */
  async abortAfterError(records, error, cause) {
    this.stats.errorAbort(records, error);
    if (cause !== null && this.producer.classify(cause) === 'fatal') {
      this.stats.fail(`${this.who}: fatal error, the producer cannot go on: ${errorText(cause)}`);
      return false;
    }
    try {
      await this.retry(() => this.producer.abort());
      return true;
    } catch (e) {
      this.stats.fail(`${this.who}: abort_transaction error: ${errorText(e)}`);
      return false;
    }
  }

  /**
   * Sends one transaction's records: `next()` gives each record as [index,
   * key, value].
   *
   * @param {number} n the records
   * @param {(r: number) => [number, Buffer | null, Buffer | null]} next the r-th record
   * @param {number[]} sendTimes each record's send time, filled
   * @returns {Promise<{attempted: number, rejected: unknown, interrupted: boolean}>} the outcome
   */
  async sendRecords(n, next, sendTimes) {
    let attempted = 0;
    for (let r = 0; r < n; r++) {
      if (this.ctx.signals.terminating) return { attempted, rejected: null, interrupted: true };
      const [i, key, value] = next(r);
      sendTimes[r] = performance.now();
      try {
        const wait = this.producer.send(i, key, value);
        if (wait !== undefined) await wait;
      } catch (e) {
        return { attempted: attempted + 1, rejected: e, interrupted: false };
      }
      attempted += 1;
    }
    return { attempted, rejected: null, interrupted: false };
  }

  /**
   * Ends the transaction: aborts it at ABORT_RATE, else commits it and
   * records its records. Returns false when the worker must stop.
   *
   * @param {number} begin the begin time
   * @param {number} records its records
   * @param {number[]} sendTimes their send times
   * @returns {Promise<boolean>} whether to go on
   */
  async endTransaction(begin, records, sendTimes) {
    if (shouldAbort(this.txnIndex, this.c.abortRate)) {
      try {
        await this.retry(() => this.producer.abort());
      } catch (e) {
        this.stats.fail(`${this.who} failed: abort_transaction: ${errorText(e)}`);
        return false;
      }
      // An aborted transaction's records count toward neither throughput nor latency.
      this.stats.abort(performance.now() - begin, records);
      return true;
    }
    try {
      await this.retry(() => this.producer.commit());
    } catch (e) {
      if (this.producer.classify(e) === 'retriable') {
        // Still failing after the last attempt: the commit may yet complete,
        // so it cannot be aborted either.
        this.stats.fail(`${this.who}: commit_transaction error (giving up, the producer stops): ${errorText(e)}`);
        return false;
      }
      console.log(`commit_transaction error: ${errorText(e)}`);
      return this.abortAfterError(records, true, e);
    }
    const returnedAt = performance.now();
    const outcomes = await this.producer.delivered();
    const committedAt = performance.now();
    this.stats.commit(committedAt - begin, committedAt - returnedAt);
    for (let r = 0; r < records; r++) {
      const o = outcomes[r];
      let ok = false;
      if (o === undefined || o.error !== null) {
        console.log(`Produce call resulted in error: ${o === undefined ? 'no outcome' : errorText(o.error)}`);
      } else {
        ok = !this.c.doVerify || this.producer.verify(o.metadata);
      }
      this.stats.record(committedAt - sendTimes[r], ok);
    }
    return true;
  }

  /** The produce loop: until its share, the time cap or the duration. */
  async produce() {
    const n = this.c.recordsPerTransaction;
    const sendTimes = new Array(n);
    const msgCount = this.ctx.messages.length;
    while (!this.#produceBoundReached()) {
      await this.rate.wait(this.sent);
      const begin = performance.now();
      await this.producer.begin();
      const before = this.sent;
      const out = await this.sendRecords(n, (r) => [(before + r) % msgCount, null, null], sendTimes);
      this.sent = before + out.attempted;
      let goOn;
      if (out.rejected !== null) {
        // Never commit part of a transaction: abort it, and fail the run.
        this.stats.fail(`${this.who}: produce rejected inside a transaction: ${errorText(out.rejected)}`);
        goOn = await this.abortAfterError(out.attempted, true, out.rejected);
      } else if (out.interrupted) {
        goOn = await this.abortAfterError(out.attempted, false, null);
      } else {
        goOn = await this.endTransaction(begin, n, sendTimes);
      }
      this.txnIndex += 1;
      if (!goOn) return;
    }
    // The wait owed for the last transaction's records, which the next begin
    // would have taken: without it a fast client ends a counted run early.
    if (!this.ctx.signals.terminating && this.share > 0 && this.sent >= this.share) await this.rate.wait(this.sent);
  }

  /** The EOS loop: until the shared target, the time cap or the duration. */
  async eos() {
    let emptyPolls = 0;
    let warned = false;
    while (!this.#eosBoundReached()) {
      const polled = await this.consumer.poll(EOS_POLL_TIMEOUT_MS);
      if (polled.records.length === 0) {
        emptyPolls += 1;
        if (emptyPolls >= 10 && !warned) {
          console.error(
            `[WARN] EOS source starved: ${emptyPolls} consecutive empty polls from the source topic; ` +
              'the EOS throughput is bounded by the source, so SOURCE_TOPIC needs more records',
          );
          warned = true;
        }
        if (this.#eosSourceExhausted()) return;
        continue;
      }
      emptyPolls = 0;
      await this.rate.wait(this.sent);
      let goOn = false;
      try {
        goOn = await this.#eosTransaction(polled);
      } finally {
        // The batch's transaction is over (committed, aborted or failed): its
        // records count toward the shared target.
        this.stats.eosProcessed += polled.records.length;
        this.txnIndex += 1;
        this.stats.eosLastProgress = performance.now();
      }
      if (!goOn) return;
    }
    if (!this.ctx.signals.terminating && this.c.numMessages > 0 && this.stats.eosProcessed >= this.c.numMessages) {
      await this.rate.wait(this.sent);
    }
  }

  /**
   * One EOS transaction: the poll's records to TOPIC_NAME with their offsets.
   *
   * @param {{records: Array<[Buffer | null, Buffer | null]>, offsets: any}} polled the poll
   * @returns {Promise<boolean>} whether to go on
   */
  async #eosTransaction(polled) {
    const records = polled.records;
    const n = records.length;
    const begin = performance.now();
    await this.producer.begin();
    const sendTimes = new Array(n);
    const before = this.sent;
    const out = await this.sendRecords(n, (r) => [-1, records[r][0], records[r][1]], sendTimes);
    this.sent = before + out.attempted;
    if (out.rejected !== null) {
      // The source must not advance without its output: no offsets, no commit.
      this.stats.fail(`${this.who}: produce rejected inside a transaction: ${errorText(out.rejected)}`);
      return this.abortAfterError(out.attempted, true, out.rejected);
    }
    if (out.interrupted) return this.abortAfterError(out.attempted, false, null);
    try {
      await this.retry(() => this.producer.sendOffsets(polled.offsets, this.consumer));
    } catch (e) {
      console.log(`send_offsets_to_transaction error: ${errorText(e)}`);
      return this.abortAfterError(n, true, e);
    }
    return this.endTransaction(begin, n, sendTimes);
  }

  #timeBoundReached() {
    return performance.now() - this.ctx.start > (this.c.testDurationS + 1) * 1000;
  }

  #countedRunCapped() {
    if (performance.now() - this.ctx.start < (this.c.testDurationS + COUNTED_RUN_CAP_SLACK_S) * 1000) return false;
    this.stats.capped = true;
    return true;
  }

  #produceBoundReached() {
    if (this.ctx.signals.terminating) return true;
    if (this.share > 0) return this.sent >= this.share || this.#countedRunCapped();
    return this.#timeBoundReached();
  }

  #eosBoundReached() {
    if (this.ctx.signals.terminating) return true;
    if (this.c.numMessages > 0) return this.stats.eosProcessed >= this.c.numMessages || this.#countedRunCapped();
    return this.#timeBoundReached();
  }

  #eosSourceExhausted() {
    if (this.c.numMessages <= 0) return false;
    if (performance.now() - this.stats.eosLastProgress < EOS_IDLE_TIMEOUT_MS) return false;
    if (this.stats.eosProcessed >= this.c.numMessages) return false;
    this.stats.fail(
      `${this.who}: source exhausted before NUM_MESSAGES was reached (no producer made progress for ` +
        `${EOS_IDLE_TIMEOUT_MS / 1000}s, ${this.stats.eosProcessed}/${this.c.numMessages} processed)`,
    );
    return true;
  }

  /** Runs the worker: creates its clients, initializes, loops, closes. */
  async run() {
    const { Transactional, EosConsumer } = this.ctx.backend;
    try {
      this.producer = new Transactional(this.c, this.ctx.messages, `${this.c.transactionalId}-${this.index}`);
      await this.retry(() => this.producer.init());
    } catch (e) {
      this.stats.fail(`${this.who}: client creation failed: ${errorText(e)}`);
      await this.#close();
      return;
    }
    try {
      if (this.c.eos) {
        this.consumer = new EosConsumer(this.c);
        await this.consumer.start();
        await this.eos();
      } else {
        await this.produce();
      }
    } catch (e) {
      this.stats.fail(`${this.who} failed: ${e instanceof Error && e.stack ? e.stack : e}`);
    } finally {
      if (!this.c.eos) this.stats.recordsSent += this.sent;
      await this.#close();
    }
  }

  async #close() {
    for (const client of [this.producer, this.consumer]) {
      if (client === null) continue;
      try {
        await client.close();
      } catch (e) {
        console.log(`${this.who}: close failed: ${errorText(e)}`);
      }
    }
  }
}

/**
 * The warmup: one producer, one record per transaction every 100 ms, each
 * verified. Returns false when it failed.
 *
 * @param {object} ctx the run
 * @returns {Promise<boolean>} whether it passed
 */
async function warmup(ctx) {
  const { c, backend, messages, signals } = ctx;
  console.log(`Warming up for ${c.warmupS} seconds ...`);
  const producer = new backend.Transactional({ ...c, eos: false }, messages, `${c.transactionalId}-warmup`);
  try {
    await producer.init();
    const end = performance.now() + c.warmupS * 1000;
    for (let i = 0; performance.now() < end && !signals.terminating; i++) {
      await producer.begin();
      const wait = producer.send(i % messages.length, null, null);
      if (wait !== undefined) await wait;
      await producer.commit();
      const [outcome] = await producer.delivered();
      if (outcome === undefined || outcome.error !== null || (c.doVerify && !producer.verify(outcome.metadata))) {
        throw new Error(`message verification error${outcome && outcome.error ? `: ${errorText(outcome.error)}` : ''}`);
      }
      await sleep(100);
    }
  } catch (e) {
    console.error(`ERROR: Warmup failed: ${errorText(e)}`);
    return false;
  } finally {
    try {
      await producer.close();
    } catch (e) {
      console.log(`warmup producer close failed: ${errorText(e)}`);
    }
  }
  console.log('Warmup complete.');
  return true;
}

/**
 * Prints the summary and writes results.json, as the Python harness.
 *
 * @param {object} c the settings
 * @param {Stats} stats the run's numbers
 * @param {any} metrics the collector
 * @param {number} measuredS the measured interval
 * @param {object} conf the configuration shown
 * @returns {boolean} whether the p99 budget was exceeded
 */
function summarize(c, stats, metrics, measuredS, conf) {
  const agg = metrics.aggregations();
  const cpu = agg.totalExternalMetrics > 0 ? agg.averageCpu : 0;
  const rssKib = agg.totalExternalMetrics > 0 ? agg.averageRss / 1024 : 0;
  const msgRate = measuredS > 0 ? stats.completed / measuredS : 0;
  const mibRate = measuredS > 0 ? (stats.completed * c.messageSize) / (1024 * 1024) / measuredS : 0;
  const txnRate = measuredS > 0 ? stats.committed / measuredS : 0;
  const latency = stats.latency.summary();
  const commitLatency = stats.commitLatency.summary();
  const abortLatency = stats.abortLatency.summary();
  console.log();
  console.log(`Duration: ${(measuredS * 1000).toFixed(2)} ms`);
  if (agg.totalExternalMetrics > 0) {
    console.log(`Average CPU: ${cpu.toFixed(2)} %`);
    console.log(`Average RSS: ${rssKib.toFixed(2)} KiB`);
  } else {
    console.log('No external metrics collected');
  }
  console.log(`Committed transactions: ${stats.committed}`);
  console.log(`Aborted transactions: ${stats.aborted}`);
  console.log(`Aborted records: ${stats.abortedRecords}`);
  console.log(`Error-driven aborted transactions: ${stats.errorAborted}`);
  console.log(`Committed records: ${stats.completed}`);
  if (c.eos) console.log(`EOS source records processed: ${stats.eosProcessed}`);
  console.log(`Average rate msg/s: ${msgRate.toFixed(2)} msg/s`);
  console.log(`Average rate MiB/s: ${mibRate.toFixed(2)} MiB/s`);
  console.log(`Transactions/s: ${txnRate.toFixed(2)}`);
  console.log(`p99 per-record latency: ${latency.p99} ms`);
  console.log(`p99 commit latency: ${commitLatency.p99} ms`);
  console.log(`p99 abort latency: ${abortLatency.p99} ms`);
  console.log(`Average wait for the delivery reports after a commit: ${(stats.reportWaitMs / Math.max(1, stats.committed)).toFixed(2)} ms`);
  console.log(`Event loop busy: ${(stats.eventLoopBusy * 100).toFixed(1)} %`);
  const results = {
    test: 'producer',
    client: common.clientName(c.clientVersion, '-txn'),
    topic: c.topic,
    messages_measured: stats.completed,
    duration_s: common.round2(measuredS),
    throughput_msg_s: common.round2(msgRate),
    throughput_mib_s: common.round2(mibRate),
    committed_transactions: stats.committed,
    aborted_transactions: stats.aborted,
    aborted_records: stats.abortedRecords,
    error_aborted_transactions: stats.errorAborted,
    transactions_per_s: common.round2(txnRate),
    latency_ms: latency,
    commit_latency_ms: commitLatency,
    abort_latency_ms: abortLatency,
    cpu_avg_pct: common.round2(cpu),
    rss_avg_kib: common.round2(rssKib),
    txn_mode: c.txnMode,
    records_per_transaction: c.recordsPerTransaction,
    transactional_producers: c.numProducers,
    report_wait_avg_ms: common.round2(stats.reportWaitMs / Math.max(1, stats.committed)),
    config: common.redacted(conf),
  };
  if (!common.writeResults(c.resultsFile, results)) stats.fail(`Failed to write ${c.resultsFile}`);
  if (c.p99LimitMs > 0 && latency.p99 > c.p99LimitMs) {
    console.log(`p99 per-record latency ${latency.p99} ms exceeds budget ${c.p99LimitMs} ms`);
    return true;
  }
  return false;
}

/**
 * The test, from the environment.
 *
 * @returns {Promise<number>} the exit code
 */
async function main() {
  const signals = common.installSignalHandlers();
  const c = configFromEnv();
  if (c.eos && !c.sourceTopic) {
    console.error('TXN_MODE=eos requires SOURCE_TOPIC (the input topic to consume from). Aborting.');
    return 2;
  }
  if (!c.eos && c.txnMode !== 'produce') {
    console.error(`Unknown TXN_MODE '${c.txnMode}' (expected 'produce' or 'eos'). Aborting.`);
    return 2;
  }
  if (c.limitRps === 0) {
    if (c.numMessages > 0) console.log(`Producing ${c.numMessages} messages at max rate`);
    else console.log(`Producing messages at max rate for ${c.testDurationS} seconds`);
  } else {
    console.log(`Producing ${c.numMessages} messages at ${c.limitRps} msg/s (total)`);
  }
  const metrics = new common.Metrics(c.metricsFile, {
    extraBuckets: { transactions: () => new Bucket(), commit_latency: () => new LatencyBucket(), abort_latency: () => new LatencyBucket() },
  });
  metrics.startCollecting(1000);
  const backend = loadBackend(c.clientVersion);
  const messages = common.generateMessages(c.keySize, c.valueSize);
  const stats = new Stats(c, metrics);
  const shown = new backend.Transactional(c, messages, `${c.transactionalId}-0`);
  const conf = shown.effectiveConfig();
  console.log(`Running transactional producer performance test with ${shown.label} (TXN_MODE=${c.txnMode})...`);
  console.log(`Key size: ${c.keySize} bytes`);
  console.log(`Value size: ${c.valueSize} bytes`);
  console.log(`Records per transaction: ${c.recordsPerTransaction}`);
  console.log(`Abort rate: ${c.abortRate}`);
  console.log(`Transactional producers: ${c.numProducers}`);
  console.log(`Transactional id base: ${c.transactionalId}`);
  if (c.eos) {
    console.log(`Source topic: ${c.sourceTopic}`);
    console.log(`Consumer group id: ${c.groupId}`);
    console.log(
      c.kafkaBin
        ? `Source seeding: kafka-producer-perf-test.sh from ${c.kafkaBin} (throughput=${c.seedThroughput}, num-records=${seedRecordCount(c)})`
        : 'Source seeding: none (KAFKA_BIN unset; SOURCE_TOPIC assumed pre-populated)',
    );
  }
  console.log(`Verify: ${c.doVerify ? 'True' : 'False'}`);
  common.printConfiguration('Producer configuration:', conf);

  let budgetExceeded = false;
  try {
    // Only the destination topic is created here; the EOS source is seeded.
    if (c.createTopic)
      recreateTopicInChild({ bootstrapServers: c.bootstrapServers, topic: c.topic, partitions: c.partitions, sasl: c.sasl });
    if (c.eos && c.kafkaBin) {
      const total = seedRecordCount(c);
      console.log(
        `>>> Seeding source topic '${c.sourceTopic}': throughput=${c.seedThroughput} ` +
          `(${c.seedThroughput < 0 ? 'PEAK/unbounded' : 'fixed msg/s'}), ${Math.max(1, c.messageSize)} bytes, ${total} records`,
      );
      const seed = startPerfProducer({
        kafkaBin: c.kafkaBin,
        topic: c.sourceTopic,
        numRecords: total,
        recordSize: Math.max(1, c.messageSize),
        throughput: c.seedThroughput,
        bootstrapServers: c.bootstrapServers,
        sasl: c.sasl,
        logFile: 'seed_producer.log',
      });
      const code = await seed.exited;
      if (code !== 0)
        console.error(`WARN: kafka-producer-perf-test.sh exited ${code}; see seed_producer.log (assuming SOURCE_TOPIC has data)`);
    }
    const ctx = { c, stats, backend, messages, signals, start: 0 };
    if (c.warmupS > 0 && !(await warmup(ctx))) {
      metrics.stopCollecting();
      console.log('Run FAILED (see the ERROR lines above)');
      return 1;
    }

    metrics.measurementStartMs = Date.now();
    ctx.start = performance.now();
    const loopStart = performance.eventLoopUtilization();
    stats.eosLastProgress = ctx.start;
    console.log(`Starting measured interval at ${metrics.measurementStartMs} ms: ${new Date(metrics.measurementStartMs).toISOString()}`);
    // A message target in produce mode is split across the producers, and one
    // with no share is not started; in EOS mode the target is one shared count.
    let shares;
    let ids;
    if (c.numMessages > 0 && !c.eos) {
      shares = producerShares(c.numMessages, c.numProducers);
      ids = shares.map((s, k) => k).filter((k) => shares[k] > 0);
    } else {
      shares = new Array(c.numProducers).fill(0);
      ids = shares.map((s, k) => k);
    }
    const rate = c.limitRps > 0 ? c.limitRps / c.numProducers : 0;
    await Promise.all(ids.map((k) => new Worker(ctx, k, shares[k], rate).run()));

    metrics.measurementEndMs = Date.now();
    const measuredS = (performance.now() - ctx.start) / 1000;
    stats.eventLoopBusy = performance.eventLoopUtilization(loopStart).utilization;
    if (stats.capped) {
      const sent = c.eos ? stats.eosProcessed : stats.recordsSent;
      console.log(
        `capped: sent ${sent} of ${c.numMessages} records in ${measuredS.toFixed(2)} s (TEST_DURATION_SECONDS + ${COUNTED_RUN_CAP_SLACK_S} s)`,
      );
    }
    if (stats.verified !== stats.completed && !signals.terminating) {
      stats.fail(`Verified messages ${stats.verified} does not match committed messages ${stats.completed}`);
    }
    if (stats.errorAborted > 0) {
      stats.fail(`${stats.errorAborted} transaction(s) aborted on an error, not by ABORT_RATE (see above)`);
    }
    budgetExceeded = summarize(c, stats, metrics, measuredS, conf);
  } catch (e) {
    stats.fail(`Transactional producer performance test failed: ${e instanceof Error && e.stack ? e.stack : e}`);
  }
  console.log('Waiting for final metrics collection...');
  if (!signals.terminating) await sleep(POST_TEST_AWAIT_SECONDS * 1000);
  metrics.stopCollecting();
  console.log('Done');
  if (stats.failed) console.log('Run FAILED (see the ERROR lines above)');
  return stats.failed || budgetExceeded ? 1 : 0;
}

if (require.main === module) {
  main().then(common.exitSoon, (e) => {
    console.error(`Transactional producer performance test failed: ${errorText(e)}`);
    common.exitSoon(1);
  });
}

module.exports = { main, configFromEnv, summarize, shouldAbort, producerShares, seedRecordCount, Stats };
