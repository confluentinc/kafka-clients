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

// The soak for the JavaScript binding: python/soak/soakclient.py over the
// public @confluentinc/kafka-javascript producer and consumer. The producer
// produces at a fixed rate for days and the consumer consumes the same topic
// beside it; both write the Python soak's JSONL metrics. As in the Python
// soak, the consumer judges loss: each record's offset against its
// partition's high-water mark counts duplicates and missed records, and its
// SoakRecord payload gives each record's end-to-end latency. The producer
// also judges what a producer alone can: every record's delivery callback
// fires exactly once (Java's Callback contract), nothing is left outstanding
// at close, and the delivered offsets of a partition only grow.
//
// Run: `node soakclient.js -i soak1 -t my-soak-topic -r 80 -f ccloud.config`.
// It first creates its topic unless the topic exists (--partitions,
// --replication-factor), as the Python soak does. The configuration file is
// the Python soak's: `key=value` lines, a `producer.`, `consumer.` or `admin.`
// prefix routing a key to that client with the prefix stripped, and an
// unprefixed key that only the other client takes routed to it alone
// (python's route_shared_config); the admin client takes every unprefixed
// key. The exit codes are the Python soak's, so its supervisor's restart
// policy applies: 0 PASS, 1 a missed record or a delivery-report failure (the
// headline failure), 2 a configuration the client rejects or an
// authentication or authorization failure, 3 a topic that could not be
// created or verified (a restart may fix it), 4 a consumer whose poll()
// failed past its bound, or a shutdown that wedged past --shutdown-timeout.

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const { ArgumentParser, ArgumentParserError, HelpRequested, logger: makeLogger, parseProperties } = require('../_common');
const { OtelSink, SoakMetrics } = require('./soak_metrics');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { Admin, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { TopicPartitionMap, TopicPartition } = require('@confluentinc/kafka-javascript/common');
const {
  BrokerNotAvailableError,
  ClusterAuthorizationError,
  CoordinatorLoadInProgressError,
  CoordinatorNotAvailableError,
  GroupAuthorizationError,
  IllegalSaslStateError,
  LeaderNotAvailableError,
  NetworkError,
  NotCoordinatorError,
  NotLeaderOrFollowerError,
  RetriableError,
  SaslAuthenticationError,
  TimeoutError,
  TopicAuthorizationError,
  TopicExistsError,
  UnsupportedSaslMechanismError,
  WakeupError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { CloseOptions, KafkaConsumer, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

// The thing being soaked: the Rust client driven through its JavaScript
// binding, as `rust_python` names the Python soak's (a token that survives the
// OTLP to Prometheus translation unchanged).
const SOAK_CLIENT_TOKEN = 'rust_javascript';
const METRIC_PFX = `kafka.client.soak.${SOAK_CLIENT_TOKEN}.`;

// The Python soak's exit codes, its supervisor's contract.
const EXIT_OK = 0;
const EXIT_DELIVERY_FAILURE = 1;
// The Python soak's name for 1: a missed record, the headline failure.
const EXIT_MESSAGE_LOSS = EXIT_DELIVERY_FAILURE;
const EXIT_FATAL = 2;
const EXIT_TRANSIENT_STARTUP = 3;
const EXIT_WEDGED = 4;

// Consecutive non-retriable poll failures before the consumer is declared
// wedged (python's NON_RETRIABLE_POLL_FAILURE_LIMIT). Deliberately more than
// one: a client-side error such as a timeout is not a RetriableError, so one
// non-retriable poll error is a routine timeout during a broker roll, which a
// run against the rolled cluster must survive.
const NON_RETRIABLE_POLL_FAILURE_LIMIT = 3;

// The errors a broker roll produces, classified as the Python soak classifies
// them by their wire codes (python's COORDINATOR_ERROR_CODES and
// DISCONNECT_ERROR_CODES): here by class, the client's check. Kafka's
// TimeoutError is REQUEST_TIMED_OUT (7); the root TimeoutError, Java's
// java.util.concurrent one, is caught by its message.
const COORDINATOR_ERRORS = [CoordinatorLoadInProgressError, CoordinatorNotAvailableError, NotCoordinatorError];
const DISCONNECT_ERRORS = [LeaderNotAvailableError, NotLeaderOrFollowerError, TimeoutError, BrokerNotAvailableError, NetworkError];
const DISCONNECT_MESSAGE_MARKERS = ['disconnect', 'connection', 'timed out', 'timeout'];

// The failures to create the topic that a restart cannot fix, an
// authentication or an authorization failure (python's create_topic
// auth_codes), by class. Any other failure may clear on a retry.
const AUTH_ERRORS = [
  TopicAuthorizationError,
  GroupAuthorizationError,
  ClusterAuthorizationError,
  UnsupportedSaslMechanismError,
  IllegalSaslStateError,
  SaslAuthenticationError,
];

/** A startup failure a restart cannot fix (bad credentials, no authorization): EXIT_FATAL. */
class FatalStartupError extends Error {
  /**
   * @param {string} message what failed, and what to do about it
   * @param {ErrorOptions} [options] the failure, as its `cause`
   */
  constructor(message, options) {
    super(message, options);
    this.name = 'FatalStartupError';
  }
}

/** A startup failure that may clear on its own (an unreachable broker): EXIT_TRANSIENT_STARTUP. */
class TransientStartupError extends Error {
  /**
   * @param {string} message what failed, and what to do about it
   * @param {ErrorOptions} [options] the failure, as its `cause`
   */
  constructor(message, options) {
    super(message, options);
    this.name = 'TransientStartupError';
  }
}

// Unprefixed keys of a shared soak configuration that belong to the consumer
// only (python's route_shared_config, its CONSUMER_CONFIG_KEYS less its
// PRODUCER_CONFIG_KEYS, and the classic assignors' key): routed to the
// consumer alone, as the producer would only log them as unknown.
// `client.rack` is not one: it is a producer key too (Java's ProducerConfig,
// for the rack-aware sticky partitioner), as Python's soak keeps it.
const CONSUMER_ONLY_KEYS = new Set([
  'allow.auto.create.topics',
  'auto.commit.interval.ms',
  'auto.offset.reset',
  'check.crcs',
  'default.api.timeout.ms',
  'enable.auto.commit',
  'exclude.internal.topics',
  'fetch.max.bytes',
  'fetch.max.wait.ms',
  'fetch.min.bytes',
  'group.id',
  'group.instance.id',
  'group.protocol',
  'group.remote.assignor',
  'heartbeat.interval.ms',
  'internal.throw.on.fetch.stable.offset.unsupported',
  'isolation.level',
  'max.partition.fetch.bytes',
  'max.poll.interval.ms',
  'max.poll.records',
  'partition.assignment.strategy',
  'session.timeout.ms',
  'share.acknowledgement.mode',
  'share.acquire.mode',
]);

// Unprefixed keys that belong to the producer only (python's
// PRODUCER_CONFIG_KEYS less its CONSUMER_CONFIG_KEYS): routed to the producer
// alone.
const PRODUCER_ONLY_KEYS = new Set([
  'acks',
  'batch.size',
  'buffer.memory',
  'buffer.memory.allocation.strategy',
  'compression.gzip.level',
  'compression.lz4.level',
  'compression.type',
  'compression.zstd.level',
  'delivery.timeout.ms',
  'enable.idempotence',
  'linger.ms',
  'max.block.ms',
  'max.in.flight.requests.per.connection',
  'max.request.size',
  'metadata.max.idle.ms',
  'partitioner.adaptive.partitioning.enable',
  'partitioner.availability.timeout.ms',
  'partitioner.ignore.keys',
  'partitioner.rack.aware',
  'partitioner.type',
  'retries',
  'transaction.timeout.ms',
  'transaction.two.phase.commit.enable',
  'transactional.id',
]);

/**
 * The record payload of the Python soak, `${msgid}|${sendTimeMs}|${txcnt}|`
 * padded to the configured size, so the soaks' consumers read each other's
 * topics.
 */
class SoakRecord {
  static PAD_UNIT = ' SoakRecord nr #0';

  constructor(msgid, sendTimeMs = Date.now(), txcnt = 1) {
    this.msgid = msgid;
    this.sendTimeMs = sendTimeMs;
    this.txcnt = txcnt;
  }

  /** The record as bytes, padded to `targetSize` (unpadded if the prefix is longer). */
  serialize(targetSize) {
    const prefix = `${this.msgid}|${this.sendTimeMs}|${this.txcnt}|`;
    const padding = targetSize - prefix.length;
    if (padding <= 0) return Buffer.from(prefix, 'latin1');
    const pad = SoakRecord.PAD_UNIT.repeat(Math.ceil(padding / SoakRecord.PAD_UNIT.length)).slice(0, padding);
    return Buffer.from(prefix + pad, 'latin1');
  }

  /** Parses a serialized record; throws a RangeError for any other payload. */
  static deserialize(bytes) {
    if (bytes === null || bytes === undefined) throw new RangeError('empty payload (null)');
    const text = Buffer.from(bytes).toString('latin1');
    const parts = text.split('|');
    if (parts.length < 4 || !/^\d+$/.test(parts[0]) || !/^\d+$/.test(parts[1]) || !/^\d+$/.test(parts[2])) {
      throw new RangeError(`not a SoakRecord payload: ${JSON.stringify(text.slice(0, 64))}`);
    }
    return new SoakRecord(Number(parts[0]), Number(parts[1]), Number(parts[2]));
  }
}

/**
 * One client's configuration from the soak's shared one (python's
 * filter_config and route_shared_config): the other client's and `admin.`
 * keys left out, the client's own prefix stripped, and the unprefixed keys
 * that only the other client takes routed away. Returns
 * `[config, routedAway]`.
 */
function clientConfig(conf, own, other, otherOnlyKeys) {
  const out = {};
  const routed = [];
  for (const [key, value] of Object.entries(conf)) {
    if (key.startsWith(`${other}.`) || key.startsWith('admin.')) continue;
    const prefixed = key.startsWith(`${own}.`);
    const name = prefixed ? key.slice(own.length + 1) : key;
    if (!prefixed && otherOnlyKeys.has(name)) {
      routed.push(name);
      continue;
    }
    out[name] = value;
  }
  return [out, routed.sort()];
}

/** The producer's configuration: python's pconf. Returns `[config, routedAway]`. */
function producerConfig(conf) {
  return clientConfig(conf, 'producer', 'consumer', CONSUMER_ONLY_KEYS);
}

/** The consumer's configuration: python's cconf. Returns `[config, routedAway]`. */
function consumerConfig(conf) {
  return clientConfig(conf, 'consumer', 'producer', PRODUCER_ONLY_KEYS);
}

/**
 * The admin client's configuration (python's aconf): the producer's and the
 * consumer's keys left out and the `admin.` prefix stripped. It takes every
 * unprefixed key, as the Python soak's does: the admin client ignores the
 * keys it does not know.
 *
 * @param {Record<string, string>} conf the soak's configuration
 * @returns {Record<string, string>} the admin client's
 */
function adminConfig(conf) {
  /** @type {Record<string, string>} */
  const out = {};
  for (const [key, value] of Object.entries(conf)) {
    if (key.startsWith('producer.') || key.startsWith('consumer.')) continue;
    out[key.startsWith('admin.') ? key.slice('admin.'.length) : key] = value;
  }
  return out;
}

/**
 * Per-partition high-water-mark bookkeeping, the Python soak's
 * HighWaterMarks, itself its librdkafka soak's consumer loop:
 *
 * - `offset <= hw`: duplicates, `(hw + 1) - offset` records;
 * - `offset > hw + 1`: loss, `offset - (hw + 1)` records;
 * - the first offset seen on a partition sets the mark and is never counted
 *   (consumption starts at an arbitrary committed position).
 *
 * The mark is set to the observed offset unconditionally, not advance-only:
 * when a rebalance replays a partition from an older offset, the one jump
 * back reports exactly the records about to be redelivered, and the replayed
 * records after it are in order and counted once. As in Python, a mark of 0
 * is the same as no mark, so a duplicate of offset 0, or a gap right after
 * it, is not counted.
 */
class HighWaterMarks {
  #marks = new Map();

  /**
   * The duplicates and missed records seeing `offset` implies.
   *
   * @param {string} key the partition, `<topic>-<partition>`
   * @param {number} offset the record's offset
   * @returns {[number, number]} `[duplicates, missed]`
   */
  observe(key, offset) {
    const hw = this.#marks.get(key) ?? 0;
    let duplicates = 0;
    let missed = 0;
    if (hw > 0) {
      if (offset <= hw) duplicates = hw + 1 - offset;
      else if (offset > hw + 1) missed = offset - (hw + 1);
    }
    this.#marks.set(key, offset);
    return [duplicates, missed];
  }

  /** The marks, by partition. */
  marks() {
    return new Map(this.#marks);
  }

  /** How many partitions have a mark. */
  size() {
    return this.#marks.size;
  }
}

/** A client error's class name, which the client's errors carry as `name`. */
function errorName(error) {
  return error && typeof error.name === 'string' ? error.name : typeof error;
}

/** A client error's message, or its text. */
function errorText(error) {
  return error && typeof error.message === 'string' ? error.message : String(error);
}

/** Where javascript/soak/build.sh writes its manifest, beside run.sh. */
const DEFAULT_BUILD_MANIFEST = path.join(__dirname, '..', '..', 'soak', 'build-manifest.json');

/**
 * Logs the manifest build.sh wrote (SOAK_BUILD_MANIFEST, else beside run.sh),
 * so a two-week run is traceable to an exact commit (python's
 * _log_build_manifest).
 *
 * @param {{ info(message: string): void, warning(message: string): void }} logger the soak's
 * @param {string} [manifestPath] the manifest to read
 */
function logBuildManifest(logger, manifestPath = process.env.SOAK_BUILD_MANIFEST || DEFAULT_BUILD_MANIFEST) {
  /** @type {Record<string, unknown>} */
  let manifest;
  try {
    const parsed = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) throw new Error('not a JSON object');
    manifest = parsed;
  } catch (error) {
    logger.warning(`no build manifest at ${manifestPath} (${errorText(error)}); this build is not traceable to a commit`);
    return;
  }
  const sorted = Object.fromEntries(Object.entries(manifest).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
  logger.info(`build manifest: ${JSON.stringify(sorted)}`);
  // build.sh warns at build time; repeat it here, because this log is what
  // someone reads in two weeks when the manifest file is long gone.
  const sha = manifest.git_sha;
  if (manifest.traceable === false || sha === undefined || sha === null || sha === '' || sha === 'unknown') {
    logger.warning(
      `BUILD IS NOT TRACEABLE TO A COMMIT: the manifest carries no git sha (source_root=${manifest.source_root ?? '?'}, ` +
        `label=${JSON.stringify(manifest.build_label ?? '')}). Rebuild with build.sh --src <dir> --sha <commit> ` +
        "if this run's results need to be attributed to code.",
    );
  }
}

/** The soak: its producer and consumer loops, their accounting and the verdict. */
class SoakClient {
  constructor(
    args,
    conf,
    {
      createProducer = (configs) => new KafkaProducer({ configs }),
      createConsumer = (configs) => new KafkaConsumer({ configs }),
      createAdmin = (configs) => Admin.create({ configs }),
    } = {},
  ) {
    this.testid = args.testid;
    this.topic = args.topic;
    this.partitions = args.partitions;
    this.replicationFactor = args.replicationFactor;
    this.createAdmin = createAdmin;
    this.rate = args.rate;
    this.variant = args.variant;
    this.payloadSize = args.payloadSize;
    this.maxSendAttempts = args.maxSendAttempts;
    this.commitIntervalMs = args.commitInterval * 1000;
    this.pollTimeoutMs = args.pollTimeout * 1000;
    this.stallThresholdMs = args.stallThreshold * 1000;
    this.maxPollFailures = args.maxPollFailures;
    this.logger = makeLogger(`soak.${args.testid}`);
    this.disprate = Math.max(1, Math.trunc(this.rate * 10));
    this.statusIntervalMs = (1000 * this.disprate) / this.rate;
    const hostname = os.hostname();
    const baseTags = { host: `${SOAK_CLIENT_TOKEN}-${hostname}-${this.topic}`, testid: this.testid, variant: this.variant };
    this.metrics = new SoakMetrics({ path: args.metricsFile, baseTags, prefix: METRIC_PFX, otel: OtelSink.create(baseTags, this.logger) });
    // The previous sample of the process's CPU time, for cpu.user and cpu.system.
    this.lastCpu = null;
    this.run = true;
    this.stopWakers = new Set();
    this.msgid = 0;
    this.drCnt = 0;
    this.drErrCnt = 0;
    this.outstanding = 0;
    // msgids sent whose callback has not fired yet, and those that fired twice.
    this.pending = new Set();
    this.duplicateReports = 0;
    // The highest delivered offset of each partition, and the reports below it.
    this.highWaterMarks = new Map();
    this.offsetRegressions = 0;
    this.closeError = null;
    // The consumer's accounting (python's msg_cnt and the rest).
    this.msgCnt = 0;
    this.msgDupCnt = 0;
    this.msgMissCnt = 0;
    this.msgErrCnt = 0;
    this.consumerErrCnt = 0;
    this.rebalanceCnt = 0;
    this.disconnectCnt = 0;
    this.coordinatorMoveCnt = 0;
    this.lastCommitted = null;
    // Set when a loop gives up (the consumer's poll bound): reported in the
    // SUMMARY line, and turned into EXIT_WEDGED by main().
    this.fatalReason = null;
    this.wakeupSent = false;
    this.startTime = Date.now();
    const shared = { ...conf };
    if (!('group.id' in shared) && !('consumer.group.id' in shared)) {
      shared['group.id'] = `soakclient-${SOAK_CLIENT_TOKEN}-${hostname}-${this.topic}-${process.versions.node}`;
    }
    // The configurations are routed before any client is built, and the
    // producer and the consumer are built (which checks their configurations)
    // before the topic is created: a rejected key must not leave a topic
    // behind.
    this.adminConf = adminConfig(shared);
    this.adminConf['client.id'] = this.testid;
    const [pconf, toConsumer] = producerConfig(shared);
    pconf['client.id'] = this.testid;
    if (toConsumer.length > 0) this.logger.info(`producer: not a producer key, routed to the consumer only: ${toConsumer.join(', ')}`);
    const [cconf, toProducer] = consumerConfig(shared);
    cconf['client.id'] = this.testid;
    // The client implements only the KIP-848 protocol, and its default is
    // still Java's classic one, so a configuration that names none gets
    // `consumer`, as the Python soak's example configuration sets it.
    if (!('group.protocol' in cconf)) cconf['group.protocol'] = 'consumer';
    if (toProducer.length > 0) this.logger.info(`consumer: not a consumer key, routed to the producer only: ${toProducer.join(', ')}`);
    this.logger.info(`producer: using client.id ${pconf['client.id']}`);
    this.producer = createProducer(pconf);
    this.logger.info(`consumer: using group.id ${cconf['group.id']}`);
    try {
      // No deserializers: a record's value is a Buffer over the fetched bytes,
      // which SoakRecord.deserialize copies to parse, as Python's parse does.
      this.consumer = createConsumer(cconf);
    } catch (error) {
      // Built after the producer, which must not be left open.
      this.producer.close({ timeout: 0 }).catch(() => {});
      throw error;
    }
    // Counters that must appear in the metrics even while they stay at zero,
    // as the Python soak's: consumer.errorcb has no source here (the client
    // takes no error callback) and is kept for the dashboards' series.
    for (const name of [
      'producer.drerr',
      'consumer.error',
      'consumer.msgdup',
      'consumer.msgerr',
      'consumer.missedmsg',
      'consumer.errorcb',
      'consumer.rebalance',
      'consumer.disconnect',
      'consumer.coordinator_move',
    ]) {
      this.metrics.incrCounter(name, 0);
    }
    this.baselineRss = process.memoryUsage().rss;
  }

  /**
   * Creates the topic unless it exists (python's create_topic): run.sh
   * restarts the soak in a loop, and a restart must never discard the topic.
   * Throws a FatalStartupError for an authentication or authorization
   * failure, which a restart cannot fix, and a TransientStartupError for any
   * other failure.
   */
  async createTopic() {
    const admin = this.createAdmin(this.adminConf);
    try {
      const newTopic = new NewTopic({ name: this.topic, numPartitions: this.partitions, replicationFactor: this.replicationFactor });
      // A failure of the whole call is thrown by the call, a topic's by its
      // future's get(), as an ExecutionError whose cause is the failure.
      let futures;
      try {
        futures = admin.createTopics([newTopic]).values();
      } catch (error) {
        this.topicCreationFailed(this.topic, error);
        return;
      }
      for (const [topic, future] of futures) {
        try {
          await future.get();
          this.logger.info(`Created topic ${topic} (partitions=${this.partitions}, rf=${this.replicationFactor})`);
        } catch (error) {
          this.topicCreationFailed(topic, error instanceof ExecutionError ? error.cause : error);
        }
      }
    } finally {
      await admin.close();
    }
  }

  /**
   * Logs a topic that exists already as good; throws the startup error of any
   * other failure to create `topic`.
   *
   * @param {string} topic the topic
   * @param {unknown} error the failure
   */
  topicCreationFailed(topic, error) {
    if (error instanceof TopicExistsError) {
      this.logger.info(`Topic ${topic} already exists: good`);
    } else if (AUTH_ERRORS.some((type) => error instanceof type)) {
      throw new FatalStartupError(
        `authentication/authorization failed creating topic '${topic}': ${errorText(error)}. ` +
          "Check sasl.jaas.config (username/password) and the API key's ACLs. Restarting will not fix this.",
        { cause: error },
      );
    } else {
      throw new TransientStartupError(
        `could not create or verify topic '${topic}': ${errorText(error)}. If the cluster is reachable this may clear on retry.`,
        { cause: error },
      );
    }
  }

  /** Closes the producer and the consumer of a run that never started, without waiting. */
  async closeClients() {
    await Promise.allSettled([this.producer.close({ timeout: 0 }), this.consumer.close({ option: CloseOptions.timeout({ timeout: 0 }) })]);
  }

  /** Waits `ms`, returning early once stop is requested. */
  wait(ms) {
    return new Promise((resolve) => {
      if (!this.run) {
        resolve();
        return;
      }
      const timer = setTimeout(done, ms);
      const stopWakers = this.stopWakers;
      function done() {
        clearTimeout(timer);
        stopWakers.delete(done);
        resolve();
      }
      stopWakers.add(done);
    });
  }

  /** Stop both loops (from a loop that hit a fatal error). */
  abort() {
    this.run = false;
    for (const wake of [...this.stopWakers]) wake();
  }

  /**
   * Stop both loops and wake the consumer's poll in flight. The wakeup is
   * sent at most once (python's request_stop): each one ends one more
   * waiting call, and a shutdown routinely delivers two signals.
   */
  requestStop() {
    this.abort();
    if (this.wakeupSent) return;
    this.wakeupSent = true;
    try {
      this.consumer.wakeup();
    } catch {
      // The consumer is already closed.
    }
  }

  // The delivery callback of `msgid`: Java's Callback, exactly once per record.
  onDelivery(msgid, sentAt) {
    return ({ metadata, exception }) => {
      if (!this.pending.delete(msgid)) {
        this.duplicateReports += 1;
        this.metrics.incrCounter('producer.dup_report', 1);
        this.logger.error(`producer: second delivery report for msgid ${msgid}`);
        return;
      }
      this.outstanding -= 1;
      if (exception !== null && exception !== undefined) {
        this.drErrCnt += 1;
        this.logger.warning(`producer: delivery failed: ${exception.name}: ${exception.message}`);
        this.metrics.incrCounter('producer.drerr', 1);
        this.metrics.incrCounter('producer.delivery.failure', 1, { err: exception.name });
        return;
      }
      const latencyMs = Date.now() - sentAt;
      this.drCnt += 1;
      this.metrics.incrCounter('producer.drok', 1);
      this.metrics.setGauge('producer.latency', latencyMs, { partition: String(metadata.partition) });
      const previous = this.highWaterMarks.get(metadata.partition);
      if (previous !== undefined && metadata.offset <= previous) {
        this.offsetRegressions += 1;
        this.metrics.incrCounter('producer.offset_regression', 1);
      } else {
        this.highWaterMarks.set(metadata.partition, metadata.offset);
      }
      if (this.drCnt % this.disprate === 0) {
        this.logger.debug(
          `producer: delivered message to ${metadata.topic} [${metadata.partition}] at offset ${metadata.offset} ` + `in ${latencyMs} ms`,
        );
      }
    };
  }

  /**
   * Produces one record. `send()` resolves at the hand-over (Java's send()
   * returning, after a wait for metadata or buffer space); a retriable
   * rejection is retried up to --max-send-attempts, the record's `txcnt`
   * counting the attempts.
   */
  async produceRecord() {
    const msgid = this.msgid++;
    let txcnt = 0;
    while (this.run && txcnt < this.maxSendAttempts) {
      txcnt += 1;
      const sentAt = Date.now();
      const value = new SoakRecord(msgid, sentAt, txcnt).serialize(this.payloadSize);
      const record = new ProducerRecord({ topic: this.topic, value });
      this.pending.add(msgid);
      this.outstanding += 1;
      try {
        await this.producer.send({ record, callback: this.onDelivery(msgid, sentAt) });
      } catch (error) {
        // Rejected at the hand-over: the callback does not run for it.
        this.pending.delete(msgid);
        this.outstanding -= 1;
        if (!(error instanceof RetriableError) || txcnt >= this.maxSendAttempts) {
          this.drErrCnt += 1;
          this.logger.error(`producer: giving up on msgid ${msgid}: ${error && error.name}: ${error && error.message}`);
          this.metrics.incrCounter('producer.drerr', 1);
          return;
        }
        this.logger.warning(`producer: send attempt ${txcnt} for msgid ${msgid} failed (retriable): ${error.message}`);
        await this.wait(100);
        continue;
      }
      this.metrics.incrCounter('producer.send', 1);
      return;
    }
  }

  producerStatus() {
    this.logger.info(
      `producer: ${this.msgid} messages produced, ${this.drCnt} delivered, ${this.drErrCnt} failed, ` +
        `0 error_cbs, ${this.outstanding} outstanding`,
    );
  }

  /**
   * The producing loop: batches of `max(1, rate / 100)` records, the batch's
   * remaining time budget slept off (python's batched pacing), until stopped;
   * then flush.
   */
  async producerRun() {
    const batch = Math.max(1, Math.trunc(this.rate / 100));
    const batchIntervalMs = (1000 * batch) / this.rate;
    let nextStatus = Date.now() + this.statusIntervalMs;
    while (this.run) {
      const started = Date.now();
      for (let i = 0; i < batch && this.run; i++) await this.produceRecord();
      const now = Date.now();
      if (now > nextStatus) {
        this.producerStatus();
        nextStatus = now + this.statusIntervalMs;
      }
      const remaining = batchIntervalMs - (Date.now() - started);
      if (remaining > 0) await this.wait(remaining);
    }
    this.logger.info('producer: flushing');
    await this.producer.flush();
    this.producerStatus();
  }

  consumerStatus() {
    this.logger.info(
      `consumer: ${this.msgCnt} messages consumed, ${this.msgDupCnt} duplicates, ${this.msgMissCnt} missed, ` +
        `${this.msgErrCnt} message errors, ${this.consumerErrCnt} consumer errors, 0 error_cbs`,
    );
  }

  /** Counts a client error, and the roll symptom it shows (python's _classify_error). */
  classifyError(where, error) {
    this.consumerErrCnt += 1;
    this.metrics.incrCounter('consumer.error', 1);
    const name = errorName(error);
    const message = errorText(error).toLowerCase();
    if (COORDINATOR_ERRORS.some((cls) => error instanceof cls)) {
      this.coordinatorMoveCnt += 1;
      this.metrics.incrCounter('consumer.coordinator_move', 1);
      this.logger.warning(`${where}: coordinator moved (${name}): ${errorText(error)}`);
    } else if (DISCONNECT_ERRORS.some((cls) => error instanceof cls) || DISCONNECT_MESSAGE_MARKERS.some((m) => message.includes(m))) {
      this.disconnectCnt += 1;
      this.metrics.incrCounter('consumer.disconnect', 1);
      this.logger.warning(`${where}: broker/connection error (${name}): ${errorText(error)}`);
    } else {
      this.logger.error(`${where}: error (${name}): ${errorText(error)}`);
    }
  }

  /**
   * Reports an assignment change, the only rebalance signal: the soak
   * registers no listener, as the Python soak's does not, so a rebalance is
   * seen after the fact, by polling assignment(). Returns the assignment, as
   * sorted `<topic>-<partition>` keys.
   */
  checkAssignment(previous) {
    let current;
    try {
      current = [...this.consumer.assignment()].map((tp) => `${tp.topic}-${tp.partition}`).sort();
    } catch (error) {
      this.logger.warning(`consumer: assignment() failed: ${errorText(error)}`);
      return previous;
    }
    if (current.join(',') !== previous.join(',')) {
      this.rebalanceCnt += 1;
      this.metrics.incrCounter('consumer.rebalance', 1);
      this.metrics.setGauge('consumer.assignment_size', current.length);
      this.logger.info(`consumer: assignment changed: ${current.length} partition(s): ${current.join(', ')}`);
    }
    return current;
  }

  /** Verifies and accounts for one record (python's _consume_record). */
  consumeRecord(record, hwmarks, pending) {
    const { topic, partition } = record;
    const offset = Number(record.offset);
    let soakRecord;
    try {
      soakRecord = SoakRecord.deserialize(record.value);
    } catch (error) {
      this.logger.info(`consumer: Failed to deserialize message in ${topic} [${partition}] at offset ${offset}: ${errorText(error)}`);
      this.msgErrCnt += 1;
      this.metrics.incrCounter('consumer.msgerr', 1);
      // A bad payload is not counted as consumed, and is not a gap.
      return;
    }
    this.msgCnt += 1;
    this.metrics.incrCounter('consumer.msg', 1);
    // End-to-end latency from the payload's send time, in milliseconds; the
    // metrics export it in seconds, as the Python soak's do.
    const latencyMs = Date.now() - soakRecord.sendTimeMs;
    this.metrics.setGauge('consumer.e2e_latency', latencyMs, { partition: String(partition) });
    this.metrics.observeMessage(record.serializedValueSize, latencyMs);
    if (this.msgCnt % this.disprate === 0) {
      this.logger.info(
        `consumer: ${this.msgCnt} messages consumed: Message ${topic} [${partition}] at offset ${offset} ` +
          `(msgid ${soakRecord.msgid}, txcnt ${soakRecord.txcnt}, latency ${latencyMs} ms)`,
      );
    }
    const [duplicates, missed] = hwmarks.observe(`${topic}-${partition}`, offset);
    if (duplicates > 0) {
      this.logger.warning(
        `consumer: Old or duplicate message ${topic} [${partition}] at offset ${offset}: wanted a higher offset ` +
          `(${duplicates} duplicate(s), last committed ${JSON.stringify(this.lastCommitted)})`,
      );
      this.msgDupCnt += duplicates;
      this.metrics.incrCounter('consumer.msgdup', duplicates);
    } else if (missed > 0) {
      this.logger.warning(
        `consumer: Lost messages, now at ${topic} [${partition}] offset ${offset}: ${missed} message(s) missed ` +
          `(last committed ${JSON.stringify(this.lastCommitted)})`,
      );
      this.msgMissCnt += missed;
      this.metrics.incrCounter('consumer.missedmsg', missed);
    }
    pending.set(new TopicPartition({ topic, partition }), new OffsetAndMetadata(record.offset + 1n));
  }

  /**
   * Commits the pending offsets synchronously, so every commit failure is
   * counted where it happens. A commit a wakeup ends is retried once, as only
   * the soak's own shutdown sends one (python's _commit).
   */
  async commit(pending) {
    if (pending.size === 0) return;
    const offsets = new TopicPartitionMap();
    for (const [tp, oam] of pending.entries()) offsets.set(tp, oam);
    try {
      await this.consumer.commitSync({ offsets });
    } catch (error) {
      if (!(error instanceof WakeupError)) {
        this.classifyError('consumer: offset commit failed', error);
        return;
      }
      this.logger.info('consumer: commit aborted by wakeup; retrying once');
      try {
        await this.consumer.commitSync({ offsets });
      } catch (retryError) {
        this.classifyError('consumer: offset commit failed', retryError);
        return;
      }
    }
    this.lastCommitted = Object.fromEntries([...offsets.entries()].map(([tp, oam]) => [`${tp.topic}-${tp.partition}`, Number(oam.offset)]));
    pending.clear();
  }

  /**
   * Whether `consecutive` poll failures, the last `error`, end the run
   * (python's _poll_failure_is_terminal): --max-poll-failures retriable ones,
   * or NON_RETRIABLE_POLL_FAILURE_LIMIT others, at most --max-poll-failures.
   * Ending sets the fatal reason and aborts both loops.
   */
  pollFailureIsTerminal(error, consecutive) {
    const retriable = error instanceof RetriableError;
    const limit = retriable ? this.maxPollFailures : Math.min(NON_RETRIABLE_POLL_FAILURE_LIMIT, this.maxPollFailures);
    if (consecutive < limit) return false;
    this.fatalReason = `consumer poll failed ${consecutive} consecutive times (${retriable ? '' : 'non-'}retriable), last error: ${errorText(error)}`;
    this.logger.error(`consumer: ${this.fatalReason}; aborting so the run is restarted rather than silently consuming nothing`);
    this.abort();
    return true;
  }

  /** The consuming loop (python's consumer_run), then the consumer's close. */
  async consumerRun() {
    try {
      await this.consumer.subscribe({ topics: [this.topic] });
      const hwmarks = new HighWaterMarks();
      const pending = new TopicPartitionMap();
      let assignment = [];
      let now = Date.now();
      let nextStatus = now + this.statusIntervalMs;
      let nextCommit = now + this.commitIntervalMs;
      let lastProgress = now;
      let stalled = false;
      let pollFailures = 0;
      while (this.run) {
        now = Date.now();
        if (now > nextStatus) {
          this.consumerStatus();
          nextStatus = now + this.statusIntervalMs;
        }
        let records;
        try {
          records = await this.consumer.poll({ timeout: this.pollTimeoutMs });
        } catch (error) {
          // The wakeup of the shutdown.
          if (!this.run) break;
          this.classifyError('consumer: poll', error);
          pollFailures += 1;
          if (this.pollFailureIsTerminal(error, pollFailures)) break;
          await this.wait(500);
          continue;
        }
        pollFailures = 0;
        assignment = this.checkAssignment(assignment);
        if (!records.isEmpty()) {
          if (stalled) {
            const recoveryMs = Date.now() - lastProgress;
            this.metrics.setGauge('consumer.recovery_ms', recoveryMs);
            this.logger.warning(`consumer: recovered after ${recoveryMs} ms without records`);
            stalled = false;
          }
          lastProgress = Date.now();
          for (const record of records) this.consumeRecord(record, hwmarks, pending);
        } else if (!stalled && Date.now() - lastProgress > this.stallThresholdMs) {
          stalled = true;
          this.logger.warning(
            `consumer: no records for ${(Date.now() - lastProgress) / 1000} s (assignment: ${assignment.length} partitions)`,
          );
        }
        if (Date.now() > nextCommit) {
          await this.commit(pending);
          nextCommit = Date.now() + this.commitIntervalMs;
        }
      }
      // Best-effort final commit, so a restart does not replay this window.
      await this.commit(pending);
    } catch (error) {
      this.logger.error(`consumer: fatal error: ${error && error.stack ? error.stack : error}`);
      this.abort();
    } finally {
      try {
        await this.consumer.close();
      } catch (error) {
        this.logger.warning(`consumer: close failed: ${errorText(error)}`);
      }
      this.consumerStatus();
    }
  }

  /** Samples the process's resources into the gauges (python's get_rusage). */
  sampleResources() {
    // CPU time since the previous sample as a percentage of one core, from
    // the second sample on, as python's calc_rusage_deltas.
    const now = performance.now();
    const cpu = process.cpuUsage();
    if (this.lastCpu !== null && now > this.lastCpu.at) {
      const elapsedUs = (now - this.lastCpu.at) * 1000;
      const userCpu = (100 * (cpu.user - this.lastCpu.usage.user)) / elapsedUs;
      const systemCpu = (100 * (cpu.system - this.lastCpu.usage.system)) / elapsedUs;
      // Node gives maxRSS in KiB on every platform.
      const maxRss = process.resourceUsage().maxRSS / 1024;
      this.metrics.setGauge('cpu.user', userCpu);
      this.metrics.setGauge('cpu.system', systemCpu);
      this.metrics.setGauge('memory.rss.max', maxRss);
      this.logger.info(`User CPU: ${userCpu.toFixed(1)}%, System CPU: ${systemCpu.toFixed(1)}%, MaxRSS ${maxRss.toFixed(3)} MiB`);
    }
    this.lastCpu = { at: now, usage: cpu };
    const memory = process.memoryUsage();
    const mib = 1024 * 1024;
    this.metrics.setGauge('memory.rss', memory.rss / mib);
    this.metrics.setGauge('memory.rss.baseline_constructed', this.baselineRss / mib);
    this.metrics.setGauge('memory.rss.delta', (memory.rss - this.baselineRss) / mib);
    // The JavaScript heap and the memory of Buffers, the counterparts of the
    // Python soak's tracemalloc: RSS climbing while these stay flat points at
    // the addon or the Rust core.
    this.metrics.setGauge('memory.heap_used', memory.heapUsed / mib);
    this.metrics.setGauge('memory.external', memory.external / mib);
    this.metrics.setGauge('producer.outq', this.outstanding);
    // Kept so dashboards ported from the Python soak keep their series: the
    // client takes no error callback.
    this.metrics.incrCounter('producer.errorcb', 0);
  }

  /**
   * The verdict: as the Python soak's, FAIL for a missed record (duplicates
   * are reported, not failed) and ABORTED when the consumer gave up; and,
   * judged on the producer, FAIL when a record's callback never ran or ran
   * twice, or close() failed. Offset regressions and failed deliveries are
   * reported, not failed (a failed delivery is a record the client reported,
   * and without idempotence a retry may reorder a partition's batches).
   */
  verdict() {
    if (this.msgMissCnt > 0) return 'FAIL (message loss)';
    if (this.fatalReason !== null) return `ABORTED (${this.fatalReason})`;
    if (this.pending.size > 0) return `FAIL (${this.pending.size} missing delivery report(s))`;
    if (this.duplicateReports > 0) return `FAIL (${this.duplicateReports} duplicate delivery report(s))`;
    if (this.closeError !== null) return `FAIL (close failed: ${this.closeError.message})`;
    return 'PASS';
  }

  /** The one-line result, on stdout whatever the log level; returns the verdict. */
  finalReport() {
    const verdict = this.verdict();
    process.stdout.write(
      `SUMMARY variant=${this.variant} testid=${this.testid} topic=${this.topic} produced=${this.msgid} ` +
        `delivered=${this.drCnt} failed=${this.drErrCnt} missing_reports=${this.pending.size} ` +
        `duplicate_reports=${this.duplicateReports} offset_regressions=${this.offsetRegressions} ` +
        `consumed=${this.msgCnt} duplicates=${this.msgDupCnt} missed=${this.msgMissCnt} ` +
        `errors=${this.drErrCnt + this.msgErrCnt + this.consumerErrCnt} rebalances=${this.rebalanceCnt} ` +
        `disconnects=${this.disconnectCnt} coordinator_moves=${this.coordinatorMoveCnt} verdict=${verdict}\n`,
    );
    return verdict;
  }

  /** Closes the producer (every outstanding record settles first), then the metrics and their export. */
  async terminate() {
    try {
      await this.producer.close();
    } catch (error) {
      this.closeError = error;
      this.logger.error(`producer: close failed: ${error && error.name}: ${error && error.message}`);
    }
    this.sampleResources();
    await this.metrics.close();
  }
}

function buildArgParser() {
  const parser = new ArgumentParser('soakclient', 'Kafka Rust client soak test, the JavaScript producer and consumer');
  parser.addArgument('-i', { dest: 'testid', required: true, metavar: 'TESTID', help: 'Test id' });
  parser.addArgument('-b', { dest: 'brokers', metavar: 'BROKERS', help: 'Bootstrap servers' });
  parser.addArgument('-t', { dest: 'topic', required: true, metavar: 'TOPIC', help: 'Topic to use' });
  parser.addArgument('-r', { dest: 'rate', defaultValue: '80', metavar: 'RATE', help: 'Message produce rate per second' });
  parser.addArgument('-f', { dest: 'conffile', metavar: 'CONFFILE', help: 'Configuration file (configprop=value format)' });
  parser.addArgument('--variant', {
    dest: 'variant',
    defaultValue: process.env.SOAK_VARIANT || 'unspecified',
    metavar: 'VARIANT',
    help: 'Variant label, emitted as the "variant" metric tag',
  });
  parser.addArgument('--payload-size', {
    dest: 'payloadSize',
    type: 'int',
    defaultValue: 50,
    metavar: 'PAYLOAD_SIZE',
    help: 'Target serialized record size in bytes',
  });
  parser.addArgument('--partitions', {
    dest: 'partitions',
    type: 'int',
    defaultValue: 2,
    metavar: 'N',
    help: 'Partitions to create the topic with',
  });
  parser.addArgument('--replication-factor', {
    dest: 'replicationFactor',
    type: 'int',
    defaultValue: -1,
    metavar: 'N',
    help: "Replication factor to create the topic with (-1: the broker's default)",
  });
  parser.addArgument('--metrics-file', {
    dest: 'metricsFile',
    metavar: 'METRICS_FILE',
    help: 'JSONL metrics output path (default: soak-metrics-<variant>-<testid>.jsonl)',
  });
  parser.addArgument('--metrics-interval', {
    dest: 'metricsInterval',
    defaultValue: '10',
    metavar: 'SECONDS',
    help: 'Seconds between metrics windows',
  });
  parser.addArgument('--commit-interval', {
    dest: 'commitInterval',
    defaultValue: '5',
    metavar: 'SECONDS',
    help: 'Seconds between synchronous offset commits',
  });
  parser.addArgument('--poll-timeout', {
    dest: 'pollTimeout',
    defaultValue: '1',
    metavar: 'SECONDS',
    help: 'Consumer poll timeout in SECONDS',
  });
  parser.addArgument('--stall-threshold', {
    dest: 'stallThreshold',
    defaultValue: '5',
    metavar: 'SECONDS',
    help: 'Seconds without records before reporting a stall, and from which consumer.recovery_ms is measured',
  });
  parser.addArgument('--max-poll-failures', {
    dest: 'maxPollFailures',
    type: 'int',
    defaultValue: 20,
    metavar: 'N',
    help: `Consecutive consumer poll() failures before the run is aborted so the supervisor restarts it; non-retriable errors abort after ${NON_RETRIABLE_POLL_FAILURE_LIMIT} instead`,
  });
  parser.addArgument('--max-send-attempts', {
    dest: 'maxSendAttempts',
    type: 'int',
    defaultValue: 10,
    metavar: 'N',
    help: 'Attempts before abandoning a record whose send() rejects with a retriable error',
  });
  parser.addArgument('--runtime-seconds', {
    dest: 'runtimeSeconds',
    defaultValue: '0',
    metavar: 'SECONDS',
    help: 'Exit after this many seconds (0: run forever)',
  });
  parser.addArgument('--shutdown-timeout', {
    dest: 'shutdownTimeout',
    defaultValue: '60',
    metavar: 'SECONDS',
    help: 'Hard-exit if shutdown takes longer than this, in seconds',
  });
  return parser;
}

/** A float argument, as Python's argparse `type=float` reads one. */
function float(name, raw) {
  const value = Number(String(raw).trim());
  if (String(raw).trim() === '' || Number.isNaN(value)) {
    throw new ArgumentParserError(`argument ${name}: invalid float value: '${raw}'`);
  }
  return value;
}

/** Parses the command line; throws ArgumentParserError or HelpRequested. */
function parseArgs(argv) {
  const parser = buildArgParser();
  const args = parser.parseArgs(argv);
  args.rate = float('-r', args.rate);
  args.metricsInterval = float('--metrics-interval', args.metricsInterval);
  args.commitInterval = float('--commit-interval', args.commitInterval);
  args.pollTimeout = float('--poll-timeout', args.pollTimeout);
  args.stallThreshold = float('--stall-threshold', args.stallThreshold);
  args.runtimeSeconds = float('--runtime-seconds', args.runtimeSeconds);
  args.shutdownTimeout = float('--shutdown-timeout', args.shutdownTimeout);
  if (args.rate <= 0) throw new ArgumentParserError('-r must be greater than zero');
  if (args.metricsInterval <= 0) throw new ArgumentParserError('--metrics-interval must be greater than zero');
  if (args.metricsFile === null) args.metricsFile = `soak-metrics-${args.variant}-${args.testid}.jsonl`;
  return args;
}

async function main(argv) {
  let args;
  try {
    args = parseArgs(argv);
  } catch (error) {
    if (error instanceof HelpRequested) {
      process.stdout.write(buildArgParser().formatHelp());
      return EXIT_OK;
    }
    if (!(error instanceof ArgumentParserError)) throw error;
    process.stderr.write(buildArgParser().formatUsage());
    process.stderr.write(`soakclient: error: ${error.message}\n`);
    return EXIT_FATAL;
  }

  let conf = {};
  if (args.conffile !== null) {
    try {
      conf = parseProperties(fs.readFileSync(args.conffile, 'latin1'));
    } catch (error) {
      process.stderr.write(`soakclient: configuration error: ${error.message}\n`);
      return EXIT_FATAL;
    }
  }
  // Overwrite any brokers from the configuration file.
  if (args.brokers !== null) conf['bootstrap.servers'] = args.brokers;

  // First, so that even a run whose clients are rejected says what was built.
  logBuildManifest(makeLogger(`soak.${args.testid}`));

  let soak;
  try {
    soak = new SoakClient(args, conf);
  } catch (error) {
    // A configuration the client rejects (ConfigError and friends) will never
    // work: the supervisor must not restart it.
    process.stderr.write(`soakclient: fatal startup error: ${error && error.name}: ${error && error.message}\n`);
    return EXIT_FATAL;
  }

  try {
    await soak.createTopic();
  } catch (error) {
    // Nothing has run yet, so the clients close without waiting, and the
    // process can exit.
    await soak.closeClients();
    if (error instanceof TransientStartupError) {
      process.stderr.write(`soakclient: transient startup error: ${error.message}\n`);
      return EXIT_TRANSIENT_STARTUP;
    }
    // An authentication or authorization failure, or a configuration the
    // admin client rejects, will never work.
    const reason = error instanceof FatalStartupError ? error.message : `${errorName(error)}: ${errorText(error)}`;
    process.stderr.write(`soakclient: fatal startup error: ${reason}\n`);
    return EXIT_FATAL;
  }

  let watchdog = null;
  /** @type {number | null} The run's exit code, once the run has ended. */
  let finished = null;
  const shutdown = () => {
    if (watchdog !== null) return;
    process.stdout.write('Termination signal received, shutting down...\n');
    // The shutdown watchdog: flush() and close() have no time limit, and a
    // wedged shutdown must not need a human. Exits EXIT_WEDGED, which the
    // supervisor restarts. After the run has ended, only an export to a
    // collector that does not answer can still hold the process (up to the
    // exporter's timeout), so the watchdog then exits with the run's code.
    watchdog = setTimeout(() => {
      process.stderr.write('Shutdown watchdog expired, hard-exiting\n');
      process.exit(finished ?? EXIT_WEDGED);
    }, args.shutdownTimeout * 1000);
    watchdog.unref();
    soak.requestStop();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  soak.sampleResources();
  const windows = setInterval(() => {
    soak.sampleResources();
    soak.metrics.writeRecord(soak.metrics.rollover());
  }, args.metricsInterval * 1000);
  windows.unref();
  let deadline = null;
  if (args.runtimeSeconds > 0) {
    deadline = setTimeout(() => {
      soak.logger.info(`Runtime limit of ${args.runtimeSeconds}s reached`);
      shutdown();
    }, args.runtimeSeconds * 1000);
  }

  // The producer and the consumer run side by side, each its own loop on the
  // event loop, as the Python soak runs each on its own thread.
  const producing = soak.producerRun().catch((error) => {
    soak.logger.error(`producer: fatal error: ${error && error.stack}`);
    soak.abort();
  });
  const consuming = soak.consumerRun();
  // Either loop ending ends the run, and the shutdown wakes the consumer.
  await Promise.race([producing, consuming]);
  if (watchdog === null) shutdown();
  try {
    await Promise.all([producing, consuming]);
  } finally {
    clearInterval(windows);
    if (deadline !== null) clearTimeout(deadline);
  }
  await soak.terminate();
  soak.finalReport();
  finished = exitCode(soak);
  return finished;
}

/**
 * The exit code of a finished run (python's main): a missed record first,
 * then a consumer that gave up, then the producer's own failures.
 */
function exitCode(soak) {
  if (soak.msgMissCnt > 0) return EXIT_MESSAGE_LOSS;
  if (soak.fatalReason !== null) return EXIT_WEDGED;
  return soak.verdict() === 'PASS' ? EXIT_OK : EXIT_DELIVERY_FAILURE;
}

module.exports = {
  EXIT_DELIVERY_FAILURE,
  EXIT_FATAL,
  EXIT_MESSAGE_LOSS,
  EXIT_OK,
  EXIT_TRANSIENT_STARTUP,
  EXIT_WEDGED,
  FatalStartupError,
  HighWaterMarks,
  METRIC_PFX,
  NON_RETRIABLE_POLL_FAILURE_LIMIT,
  SoakClient,
  SoakRecord,
  TransientStartupError,
  adminConfig,
  consumerConfig,
  exitCode,
  logBuildManifest,
  main,
  parseArgs,
  producerConfig,
};

if (require.main === module) {
  main(process.argv.slice(2)).then(
    (code) => {
      process.exitCode = code;
    },
    (error) => {
      process.stderr.write(`${error && error.stack ? error.stack : error}\n`);
      process.exitCode = EXIT_FATAL;
    },
  );
}
