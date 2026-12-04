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

// The soak. The SoakRecord, configuration-routing, topic-creation,
// high-water-mark, error-classification, poll-bound, metric and
// OpenTelemetry tests translate python/soak/test/test_soakclient.py's for the
// parts this soak has (it has no --recreate-topic, and its one thread needs
// no thread-safety test of the gauge store); the delivery accounting runs
// over the MockProducer stand-in, the consumer's over the MockConsumer one,
// and the topic creation over the client's MockAdminClient and, for the
// failures that one does not give, a stand-in like Python's; the export runs
// through the SDK to a reader the tests collect from; and the script runs end
// to end against an unreachable broker, its topic created on a
// MockAdminClient (_preload_mock_admin.js), exporting to collectors in the
// test. Needs the compiled library (dist/).

const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const { spawn, spawnSync } = require('node:child_process');

const grpc = require('@grpc/grpc-js');
const resources = require('@opentelemetry/resources');
const { MeterProvider, MetricReader } = require('@opentelemetry/sdk-metrics');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { MockAdminClient, NewTopic } = require('@confluentinc/kafka-javascript/admin');
const { KafkaError, TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const {
  NetworkError,
  NotCoordinatorError,
  SaslAuthenticationError,
  TimeoutError,
  TopicAuthorizationError,
  UnknownServerError,
  WakeupError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { ConsumerRecord } = require('@confluentinc/kafka-javascript/consumer');

const { LastValueGauges, LatencyBucket, Bucket, OtelSink, SoakMetrics, percentileFromHist } = require('../soak/soak_metrics');
const {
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
  parseArgs,
  producerConfig,
} = require('../soak/soakclient');
const { MockConsumer } = require('./_mock_consumer');
const { MockProducer } = require('./_mock_producer');

const SCRIPT = path.join(__dirname, '..', 'soak', 'soakclient.js');
// Preloaded by the script tests that run to the end: the topic is created on
// a MockAdminClient, as no broker answers.
const PRELOAD_MOCK_ADMIN = path.join(__dirname, '_preload_mock_admin.js');

function tmpDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'js-soak-'));
}

// ---------------------------------------------------------------------------
// SoakRecord
// ---------------------------------------------------------------------------

test('serialize / deserialize round trip', () => {
  const parsed = SoakRecord.deserialize(new SoakRecord(42, 1765432100123, 3).serialize(0));
  assert.deepEqual([parsed.msgid, parsed.sendTimeMs, parsed.txcnt], [42, 1765432100123, 3]);
});

test('serialize defaults the send time to now', () => {
  const record = new SoakRecord(0);
  assert.ok(record.sendTimeMs > 1_700_000_000_000);
  assert.equal(record.txcnt, 1);
});

test('the round trip survives padding', () => {
  const payload = new SoakRecord(7, 1765432100123, 1).serialize(10240);
  assert.equal(payload.length, 10240);
  const parsed = SoakRecord.deserialize(payload);
  assert.deepEqual([parsed.msgid, parsed.sendTimeMs, parsed.txcnt], [7, 1765432100123, 1]);
});

test('the padding target is exact across msgid widths', () => {
  for (const msgid of [0, 9, 10, 999999, 12345678901234]) {
    assert.equal(new SoakRecord(msgid, 1765432100123).serialize(50).length, 50);
  }
});

test('no padding when the prefix exceeds the target', () => {
  assert.equal(new SoakRecord(123456, 1765432100123, 1).serialize(4).toString('latin1'), '123456|1765432100123|1|');
});

test('the padding grows beyond the 10 KB profile', () => {
  assert.equal(new SoakRecord(1, 1765432100123).serialize(100000).length, 100000);
});

test("the padding is the Python soak's", () => {
  const payload = new SoakRecord(1, 2, 3).serialize(30).toString('latin1');
  assert.equal(payload, '1|2|3| SoakRecord nr #0 SoakRe');
});

test('deserialize accepts a Uint8Array', () => {
  const payload = new SoakRecord(5, 1765432100123).serialize(50);
  assert.equal(SoakRecord.deserialize(new Uint8Array(payload)).msgid, 5);
});

test('deserialize rejects a malformed payload', () => {
  for (const payload of [
    '', // empty
    'not-a-soak-record', // no separators at all
    '1|2', // too few fields
    '1|2|3', // missing the trailing separator
    'x|2|3|pad', // non-numeric msgid
    '1|y|3|pad', // non-numeric send time
    '1|2|z|pad', // non-numeric txcnt
    '\xff\xfe|2|3|pad', // non-ascii msgid
    '|2|3|pad', // empty msgid
  ]) {
    assert.throws(() => SoakRecord.deserialize(Buffer.from(payload, 'latin1')), RangeError, payload);
  }
});

test('deserialize rejects null', () => {
  assert.throws(() => SoakRecord.deserialize(null), { name: 'RangeError', message: 'empty payload (null)' });
});

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

test("the producer configuration strips its prefix and drops the other clients'", () => {
  const [conf, routed] = producerConfig({
    'bootstrap.servers': 'x',
    'producer.linger.ms': '5',
    'consumer.group.id': 'g',
    'admin.client.id': 'a',
  });
  assert.deepEqual(conf, { 'bootstrap.servers': 'x', 'linger.ms': '5' });
  assert.deepEqual(routed, []);
});

test("the consumer's unprefixed keys are routed away", () => {
  const [conf, routed] = producerConfig({ 'bootstrap.servers': 'x', 'group.id': 'g', 'linger.ms': '5', 'group.protocol': 'consumer' });
  assert.deepEqual(routed, ['group.id', 'group.protocol']);
  assert.deepEqual(conf, { 'bootstrap.servers': 'x', 'linger.ms': '5' });
});

test('client.rack stays with the producer, as in the Python soak', () => {
  const [conf, routed] = producerConfig({ 'bootstrap.servers': 'x', 'client.rack': 'r1', 'group.id': 'g' });
  assert.deepEqual(conf, { 'bootstrap.servers': 'x', 'client.rack': 'r1' });
  assert.deepEqual(routed, ['group.id']);
});

test('shared connection keys stay with the producer', () => {
  const shared = {
    'metadata.recovery.strategy': 'none',
    'metadata.recovery.rebootstrap.trigger.ms': '60000',
    'socket.connection.setup.timeout.ms': '1000',
    'socket.connection.setup.timeout.max.ms': '5000',
  };
  assert.deepEqual(producerConfig(shared), [shared, []]);
});

test("the consumer configuration strips its prefix, drops the other clients' and routes the producer's keys away", () => {
  // python's route_shared_config, the consumer side.
  const [conf, routed] = consumerConfig({
    'bootstrap.servers': 'x',
    'consumer.group.id': 'g',
    'producer.linger.ms': '5',
    'admin.client.id': 'a',
    acks: 'all',
    'linger.ms': '5',
    'group.protocol': 'consumer',
  });
  assert.deepEqual(conf, { 'bootstrap.servers': 'x', 'group.id': 'g', 'group.protocol': 'consumer' });
  assert.deepEqual(routed, ['acks', 'linger.ms']);
});

test('shared connection keys stay with the consumer too', () => {
  const shared = { 'metadata.recovery.strategy': 'none', 'client.rack': 'r1', 'socket.connection.setup.timeout.ms': '1000' };
  assert.deepEqual(consumerConfig(shared), [shared, []]);
});

test("the admin configuration strips its prefix, drops the other clients' and keeps every unprefixed key", () => {
  // python's aconf: filter_config(conf, ["consumer.", "producer."], "admin.").
  const conf = adminConfig({
    'bootstrap.servers': 'x',
    'admin.request.timeout.ms': '500',
    'producer.linger.ms': '5',
    'consumer.group.id': 'g',
    acks: 'all',
    'group.id': 'h',
  });
  assert.deepEqual(conf, { 'bootstrap.servers': 'x', 'request.timeout.ms': '500', acks: 'all', 'group.id': 'h' });
});

test("the command line takes the Python soak's flags and defaults", () => {
  // The tool's argument parser carries no types: its result is read as a record.
  const args = /** @type {Record<string, unknown>} */ (parseArgs(['-i', 'soak1', '-t', 'topic']));
  assert.deepEqual(
    [args.testid, args.topic, args.rate, args.payloadSize, args.maxSendAttempts, args.runtimeSeconds, args.shutdownTimeout],
    ['soak1', 'topic', 80, 50, 10, 0, 60],
  );
  assert.deepEqual([args.commitInterval, args.pollTimeout, args.stallThreshold, args.maxPollFailures], [5, 1, 5, 20]);
  // -1: the broker's default replication factor.
  assert.deepEqual([args.partitions, args.replicationFactor], [2, -1]);
  assert.equal(args.metricsFile, `soak-metrics-${args.variant}-soak1.jsonl`);
  const sized = /** @type {Record<string, unknown>} */ (
    parseArgs(['-i', 's', '-t', 't', '--partitions', '6', '--replication-factor', '3'])
  );
  assert.deepEqual([sized.partitions, sized.replicationFactor], [6, 3]);
  assert.throws(() => parseArgs(['-i', 's', '-t', 't', '-r', '0']), { message: '-r must be greater than zero' });
  assert.throws(() => parseArgs(['-i', 's', '-t', 't', '-r', 'x']), { message: "argument -r: invalid float value: 'x'" });
  assert.throws(() => parseArgs(['-i', 's', '-t', 't', '--partitions', 'x']), {
    message: "argument --partitions: invalid int value: 'x'",
  });
  assert.throws(() => parseArgs(['-t', 't']), { message: 'the following arguments are required: -i' });
});

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

test('percentiles come from the 1 ms histogram', () => {
  const hist = new Uint32Array(10);
  assert.equal(percentileFromHist(hist, 0.5), 0);
  hist[1] = 50;
  hist[9] = 50;
  assert.equal(percentileFromHist(hist, 0.5), 1);
  assert.equal(percentileFromHist(hist, 0.9), 9);
});

test('a bucket rolls over as strings and resets', () => {
  const bucket = new Bucket();
  bucket.addMeasurement(1);
  bucket.addMeasurement(3);
  assert.deepEqual(bucket.rollover(), { average: '2', max: '3', total: '4', count: '2' });
  assert.deepEqual(bucket.rollover(), { average: '0', max: '-inf', total: '0', count: '0' });
});

test('a latency bucket adds the percentiles', () => {
  const bucket = new LatencyBucket();
  for (let i = 1; i <= 100; i++) bucket.addMeasurement(i);
  const record = bucket.rollover();
  assert.deepEqual([record.p50, record.p90, record.p99, record.p999], ['50', '90', '99', '100']);
});

test("the metrics file holds one window per line in the Python soak's schema", () => {
  const file = path.join(tmpDir(), 'm.jsonl');
  const metrics = new SoakMetrics({ path: file, baseTags: { host: 'h', testid: 't', variant: 'v' }, prefix: METRIC_PFX });
  metrics.incrCounter('producer.send', 2);
  metrics.setGauge('producer.latency', 5, { partition: '0' });
  metrics.observeMessage(50, 5);
  metrics.writeRecord(metrics.rollover());
  metrics.incrCounter('producer.send', 1);
  metrics.close();
  const [first, second] = fs
    .readFileSync(file, 'utf8')
    .split('\n')
    .filter((l) => l !== '')
    .map((l) => JSON.parse(l));
  assert.deepEqual(Object.keys(first), [
    'rss',
    'cpu',
    'latency',
    'bytes',
    'messages',
    'window_start_ms',
    'window_end_ms',
    'measurement_start_ms',
    'measurement_end_ms',
    'prefix',
    'tags',
    'counters',
    'gauges',
  ]);
  assert.equal(first.prefix, 'kafka.client.soak.rust_javascript.');
  assert.deepEqual(first.counters, { 'producer.send': { total: 2, delta: 2 } });
  assert.equal(first.gauges['producer.latency{partition=0}'].p50, '5');
  assert.equal(first.messages.count, '1');
  assert.deepEqual(second.counters, { 'producer.send': { total: 3, delta: 1 } });
});

test("the latency gauges keep their percentiles, in milliseconds, as python's LATENCY_GAUGES", () => {
  const file = path.join(tmpDir(), 'm.jsonl');
  const metrics = new SoakMetrics({ path: file, baseTags: { host: 'h', testid: 't', variant: 'v' }, prefix: METRIC_PFX });
  // 17 ms, the order of magnitude a healthy soak reports.
  metrics.setGauge('producer.latency', 17, { partition: '0' });
  metrics.setGauge('consumer.e2e_latency', 17, { partition: '0' });
  metrics.setGauge('consumer.recovery_ms', 17);
  metrics.setGauge('consumer.assignment_size', 2);
  const gauges = /** @type {Record<string, Record<string, string>>} */ (metrics.rollover().gauges);
  metrics.close();
  for (const key of ['producer.latency{partition=0}', 'consumer.e2e_latency{partition=0}', 'consumer.recovery_ms']) {
    assert.deepEqual([gauges[key].p50, gauges[key].p90, gauges[key].p99, gauges[key].p999], ['17', '17', '17', '17'], key);
  }
  assert.equal('p50' in gauges['consumer.assignment_size'], false);
});

// ---------------------------------------------------------------------------
// OpenTelemetry export
// ---------------------------------------------------------------------------

/** A metric reader the tests collect from when they choose, as the SDK's periodic reader does on its timer. */
class CollectingReader extends MetricReader {
  /** @override */
  async onForceFlush() {}

  /** @override */
  async onShutdown() {}
}

/** A reader whose shutdown fails, as an export to a collector that has gone does. */
class FailingReader extends MetricReader {
  /** @override */
  async onForceFlush() {}

  /** @override */
  async onShutdown() {
    throw new Error('collector gone');
  }
}

/** An OTLP exporter that exports nothing and succeeds, standing in for each protocol's. */
class NullExporter {
  /**
   * @param {unknown} _metrics
   * @param {(result: { code: number }) => void} resultCallback
   */
  export(_metrics, resultCallback) {
    resultCallback({ code: 0 });
  }

  async forceFlush() {}

  async shutdown() {}
}

/**
 * A logger keeping each line it is given, as `<LEVEL> <message>`.
 *
 * @returns {{ lines: string[], logger: Record<'debug' | 'info' | 'warning' | 'error', (message: string) => void> }}
 */
function capturingLogger() {
  /** @type {string[]} */
  const lines = [];
  const at = (/** @type {string} */ level) => (/** @type {string} */ message) => {
    lines.push(`${level} ${message}`);
  };
  return { lines, logger: { debug: at('DEBUG'), info: at('INFO'), warning: at('WARNING'), error: at('ERROR') } };
}

/** The variables the export reads, all unset: a test sets those it needs over them. */
const NO_OTEL = Object.freeze({
  OTEL_METRICS_EXPORTER: undefined,
  OTEL_METRIC_EXPORT_INTERVAL: undefined,
  OTEL_EXPORTER_OTLP_PROTOCOL: undefined,
  OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: undefined,
  OTEL_EXPORTER_OTLP_ENDPOINT: undefined,
  OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: undefined,
  OTEL_SERVICE_NAME: undefined,
  OTEL_RESOURCE_ATTRIBUTES: undefined,
});

/**
 * Runs `fn` with `vars` over NO_OTEL in the environment, `undefined` unsetting
 * one, and restores the environment.
 *
 * @template T
 * @param {Record<string, string | undefined>} vars
 * @param {() => T} fn
 * @returns {T}
 */
function withEnv(vars, fn) {
  const wanted = { ...NO_OTEL, ...vars };
  const saved = Object.fromEntries(Object.keys(wanted).map((name) => [name, process.env[name]]));
  const apply = (/** @type {Record<string, string | undefined>} */ values) => {
    for (const [name, value] of Object.entries(values)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  };
  apply(wanted);
  try {
    return fn();
  } finally {
    apply(saved);
  }
}

/**
 * A SoakMetrics exporting through an OtelSink to a reader the test collects from.
 *
 * @param {string | null} [file]
 */
function exportingMetrics(file = null) {
  const reader = new CollectingReader();
  const { lines, logger } = capturingLogger();
  const otel = new OtelSink(new MeterProvider({ readers: [reader] }), { host: 'h', testid: 't', variant: 'v' }, logger);
  const metrics = new SoakMetrics({ path: file, baseTags: { host: 'h', testid: 't', variant: 'v' }, prefix: METRIC_PFX, otel });
  return { metrics, reader, lines };
}

/**
 * One collection's data points, by metric name, the prefix left out.
 *
 * @param {MetricReader} reader
 * @returns {Promise<Map<string, { attributes: Record<string, unknown>, value: unknown }[]>>}
 */
async function collect(reader) {
  const { resourceMetrics, errors } = await reader.collect();
  assert.deepEqual(errors, []);
  const points = new Map();
  for (const { scope, metrics } of resourceMetrics.scopeMetrics) {
    assert.equal(scope.name, 'confluent.kafka.soak.rust');
    for (const metric of metrics) {
      assert.ok(metric.descriptor.name.startsWith(METRIC_PFX), metric.descriptor.name);
      const series = [];
      for (const point of metric.dataPoints) series.push({ attributes: { ...point.attributes }, value: point.value });
      points.set(metric.descriptor.name.slice(METRIC_PFX.length), series);
    }
  }
  return points;
}

test('a gauge is observed again at every collection after its last update', () => {
  const gauges = new LastValueGauges();
  gauges.record('consumer.assignment_size', 2, { host: 'h' });
  for (let i = 0; i < 5; i++) {
    assert.deepEqual(gauges.snapshot('consumer.assignment_size'), [{ value: 2, tags: { host: 'h' } }]);
  }
});

test('a gauge keeps the latest value of a tag set', () => {
  const gauges = new LastValueGauges();
  for (const value of [1, 2, 3]) gauges.record('g', value, { host: 'h' });
  assert.deepEqual(gauges.snapshot('g'), [{ value: 3, tags: { host: 'h' } }]);
  assert.equal(gauges.seriesCount('g'), 1);
});

test('each tag set of a gauge is a series of its own, whatever its keys’ order', () => {
  const gauges = new LastValueGauges();
  gauges.record('consumer.e2e_latency', 10, { partition: '0', host: 'h' });
  gauges.record('consumer.e2e_latency', 20, { partition: '1', host: 'h' });
  gauges.record('consumer.e2e_latency', 11, { host: 'h', partition: '0' });
  assert.equal(gauges.seriesCount('consumer.e2e_latency'), 2);
  assert.deepEqual(
    gauges.snapshot('consumer.e2e_latency').sort((a, b) => a.tags.partition.localeCompare(b.tags.partition)),
    [
      { value: 11, tags: { host: 'h', partition: '0' } },
      { value: 20, tags: { partition: '1', host: 'h' } },
    ],
  );
});

test('the gauges of two metrics are kept apart', () => {
  const gauges = new LastValueGauges();
  gauges.record('a', 1, {});
  gauges.record('b', 2, {});
  assert.deepEqual(gauges.snapshot('a'), [{ value: 1, tags: {} }]);
  assert.deepEqual(gauges.snapshot('b'), [{ value: 2, tags: {} }]);
  assert.deepEqual(gauges.snapshot('never-recorded'), []);
  assert.equal(gauges.seriesCount('never-recorded'), 0);
});

test('a snapshot is a copy', () => {
  const gauges = new LastValueGauges();
  const tags = { k: 'v' };
  gauges.record('g', 1, tags);
  tags.k = 'changed';
  const snapshot = gauges.snapshot('g');
  snapshot[0].tags.k = 'changed';
  snapshot.length = 0;
  assert.deepEqual(gauges.snapshot('g'), [{ value: 1, tags: { k: 'v' } }]);
});

test('OTEL_METRICS_EXPORTER is read as a list of lowercase exporter names', () => {
  for (const [value, expected] of /** @type {[string | undefined, string[]][]} */ ([
    [undefined, []],
    ['', []],
    ['none', []],
    ['NONE', []],
    ['otlp', ['otlp']],
    ['OTLP', ['otlp']],
    ['otlp,console', ['otlp', 'console']],
    [' otlp , console ', ['otlp', 'console']],
    ['otlp,,', ['otlp']],
  ])) {
    assert.deepEqual(
      withEnv({ OTEL_METRICS_EXPORTER: value }, () => OtelSink.requestedExporters()),
      expected,
      String(value),
    );
  }
});

test('without OTEL_METRICS_EXPORTER nothing is exported, and the log says so', () => {
  for (const value of [undefined, 'none']) {
    const { lines, logger } = capturingLogger();
    assert.equal(
      withEnv({ OTEL_METRICS_EXPORTER: value }, () => OtelSink.create({ host: 'h' }, logger)),
      null,
    );
    assert.deepEqual(lines, ["INFO telemetry: OTEL_METRICS_EXPORTER is unset or 'none'; metrics go to the JSONL file only"]);
  }
});

test('an SDK that cannot be loaded turns the export off with a warning, never silently', () => {
  const { lines, logger } = capturingLogger();
  const missing = (/** @type {string} */ id) => {
    throw new Error(`Cannot find module '${id}'`);
  };
  assert.equal(
    withEnv({ OTEL_METRICS_EXPORTER: 'otlp' }, () => OtelSink.create({ host: 'h' }, logger, missing)),
    null,
  );
  assert.equal(lines.length, 1);
  assert.ok(lines[0].startsWith('WARNING telemetry: DISABLED — OTEL_METRICS_EXPORTER=otlp was requested'), lines[0]);
  assert.ok(lines[0].includes("Cannot find module '@opentelemetry/api'"), lines[0]);
  assert.ok(lines[0].endsWith('(npm ci). Metrics go to the JSONL file only.'), lines[0]);
});

test('an exporter, protocol or interval the soak does not take turns the export off with a warning', () => {
  for (const [vars, reason] of /** @type {[Record<string, string>, string][]} */ ([
    [{ OTEL_METRICS_EXPORTER: 'prometheus' }, "unsupported OTEL_METRICS_EXPORTER 'prometheus' (supported: otlp, console, none)"],
    [{ OTEL_METRICS_EXPORTER: 'otlp,none' }, "unsupported OTEL_METRICS_EXPORTER 'none' (supported: otlp, console, none)"],
    [
      { OTEL_METRICS_EXPORTER: 'otlp', OTEL_EXPORTER_OTLP_PROTOCOL: 'thrift' },
      "unsupported OTLP protocol 'thrift' (supported: grpc, http/protobuf, http/json)",
    ],
    [
      { OTEL_METRICS_EXPORTER: 'otlp', OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: 'thrift', OTEL_EXPORTER_OTLP_PROTOCOL: 'grpc' },
      "unsupported OTLP protocol 'thrift' (supported: grpc, http/protobuf, http/json)",
    ],
    [
      { OTEL_METRICS_EXPORTER: 'console', OTEL_METRIC_EXPORT_INTERVAL: '10s' },
      "OTEL_METRIC_EXPORT_INTERVAL must be a positive whole number of milliseconds, not '10s'",
    ],
    [
      { OTEL_METRICS_EXPORTER: 'console', OTEL_METRIC_EXPORT_INTERVAL: '0' },
      "OTEL_METRIC_EXPORT_INTERVAL must be a positive whole number of milliseconds, not '0'",
    ],
  ])) {
    const { lines, logger } = capturingLogger();
    assert.equal(
      withEnv(vars, () => OtelSink.create({ host: 'h' }, logger)),
      null,
      JSON.stringify(vars),
    );
    const exporters = vars.OTEL_METRICS_EXPORTER;
    assert.deepEqual(lines, [
      `WARNING telemetry: DISABLED — could not build the ${exporters} exporter pipeline: ${reason}. Metrics go to the JSONL file only.`,
    ]);
  }
});

test('each OTLP protocol loads its exporter, the metrics-specific variable first, gRPC by default', async () => {
  for (const [vars, expected] of /** @type {[Record<string, string>, string][]} */ ([
    [{}, '@opentelemetry/exporter-metrics-otlp-grpc'],
    [{ OTEL_EXPORTER_OTLP_PROTOCOL: 'grpc' }, '@opentelemetry/exporter-metrics-otlp-grpc'],
    [{ OTEL_EXPORTER_OTLP_PROTOCOL: 'HTTP/Protobuf' }, '@opentelemetry/exporter-metrics-otlp-proto'],
    [{ OTEL_EXPORTER_OTLP_PROTOCOL: 'http/json' }, '@opentelemetry/exporter-metrics-otlp-http'],
    [
      { OTEL_EXPORTER_OTLP_PROTOCOL: 'grpc', OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: 'http/json' },
      '@opentelemetry/exporter-metrics-otlp-http',
    ],
  ])) {
    /** @type {string[]} */
    const exporters = [];
    const load = (/** @type {string} */ id) => {
      if (!id.startsWith('@opentelemetry/exporter-')) return require(id);
      exporters.push(id);
      return { OTLPMetricExporter: NullExporter };
    };
    const { lines, logger } = capturingLogger();
    const sink = withEnv({ OTEL_METRICS_EXPORTER: 'otlp', OTEL_METRIC_EXPORT_INTERVAL: '5000', ...vars }, () =>
      OtelSink.create({ host: 'h' }, logger, load),
    );
    assert.ok(sink !== null, lines.join('\n'));
    await sink.shutdown();
    assert.deepEqual(exporters, [expected], JSON.stringify(vars));
    assert.deepEqual(lines, [
      'INFO telemetry: OTLP pipeline installed (exporters=otlp, interval=5000ms, endpoint=<sdk default>, scope=confluent.kafka.soak.rust)',
    ]);
  }
});

test('the startup line names the endpoint, the metrics-specific one first', async () => {
  for (const [vars, endpoint] of /** @type {[Record<string, string>, string][]} */ ([
    [{ OTEL_EXPORTER_OTLP_ENDPOINT: 'http://127.0.0.1:4317' }, 'http://127.0.0.1:4317'],
    [{ OTEL_EXPORTER_OTLP_ENDPOINT: 'http://a:4317', OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: 'http://b:4317' }, 'http://b:4317'],
  ])) {
    const { lines, logger } = capturingLogger();
    const sink = withEnv({ OTEL_METRICS_EXPORTER: 'console', ...vars }, () => OtelSink.create({ host: 'h' }, logger));
    assert.ok(sink !== null, lines.join('\n'));
    await sink.shutdown();
    assert.deepEqual(lines, [
      `INFO telemetry: OTLP pipeline installed (exporters=console, interval=60000ms, endpoint=${endpoint}, scope=confluent.kafka.soak.rust)`,
    ]);
  }
});

test("the resource is the soak's service and a UUID per process, under what the environment sets", () => {
  const first = withEnv({}, () => OtelSink.buildResource(resources)).attributes;
  assert.equal(first['service.name'], 'kafka-client-soak-rust');
  assert.match(String(first['service.instance.id']), /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
  assert.equal(first['telemetry.sdk.language'], 'nodejs');
  assert.equal(withEnv({}, () => OtelSink.buildResource(resources)).attributes['service.instance.id'], first['service.instance.id']);
  assert.equal(
    withEnv({ OTEL_SERVICE_NAME: 'njc-rust-soak-tests' }, () => OtelSink.buildResource(resources)).attributes['service.name'],
    'njc-rust-soak-tests',
  );
  const set = withEnv({ OTEL_RESOURCE_ATTRIBUTES: 'service.name=a,service.instance.id=b' }, () =>
    OtelSink.buildResource(resources),
  ).attributes;
  assert.deepEqual([set['service.name'], set['service.instance.id']], ['a', 'b']);
});

test('the counters and gauges are exported under the prefix, the base tags over their own', async () => {
  const { metrics, reader } = exportingMetrics();
  assert.equal(metrics.otelEnabled, true);
  metrics.incrCounter('producer.send', 2);
  metrics.incrCounter('producer.send', 1, { host: 'mine' });
  metrics.incrCounter('consumer.error', 1, { error: 'NetworkError' });
  metrics.setGauge('consumer.assignment_size', 2);
  const base = { host: 'h', testid: 't', variant: 'v' };
  const first = await collect(reader);
  assert.deepEqual(first.get('producer.send'), [{ attributes: base, value: 3 }]);
  assert.deepEqual(first.get('consumer.error'), [{ attributes: { error: 'NetworkError', ...base }, value: 1 }]);
  assert.deepEqual(first.get('consumer.assignment_size'), [{ attributes: base, value: 2 }]);
  // Nothing changes: the counter is cumulative and the gauge keeps its value.
  const second = await collect(reader);
  assert.deepEqual(second.get('producer.send'), [{ attributes: base, value: 3 }]);
  assert.deepEqual(second.get('consumer.assignment_size'), [{ attributes: base, value: 2 }]);
  metrics.setGauge('consumer.assignment_size', 3);
  assert.deepEqual((await collect(reader)).get('consumer.assignment_size'), [{ attributes: base, value: 3 }]);
  await metrics.close();
});

test('the latency gauges are exported in seconds and kept in milliseconds', async () => {
  // python's test_latency_gauges_record_ms_and_export_seconds.
  const { metrics, reader } = exportingMetrics(path.join(tmpDir(), 'm.jsonl'));
  // 17 ms, the order of magnitude a healthy soak reports.
  metrics.setGauge('producer.latency', 17, { partition: '0' });
  metrics.setGauge('consumer.e2e_latency', 17, { partition: '0' });
  metrics.setGauge('consumer.recovery_ms', 17);
  const exported = await collect(reader);
  assert.equal(exported.get('producer.latency')?.[0].value, 0.017);
  assert.equal(exported.get('consumer.e2e_latency')?.[0].value, 0.017);
  assert.equal(exported.get('consumer.recovery_ms')?.[0].value, 17);
  const gauges = /** @type {Record<string, Record<string, string>>} */ (metrics.rollover().gauges);
  for (const key of ['producer.latency{partition=0}', 'consumer.e2e_latency{partition=0}', 'consumer.recovery_ms']) {
    assert.equal(gauges[key].p99, '17', key);
  }
  await metrics.close();
});

test('close writes the file before it stops the export, and can be called twice', async () => {
  const file = path.join(tmpDir(), 'm.jsonl');
  const { metrics, reader } = exportingMetrics(file);
  metrics.incrCounter('producer.send', 1);
  const closing = metrics.close();
  // Before the first await: the record is written and the file closed.
  assert.equal(metrics.fd, null);
  assert.match(fs.readFileSync(file, 'utf8'), /^\{[^\n]*"producer\.send"[^\n]*\}\n$/);
  await closing;
  await metrics.close();
  await assert.rejects(reader.collect(), /MetricReader is shutdown/);
});

test('a failed shutdown of the export neither rejects nor throws, and runs once', async () => {
  const { lines, logger } = capturingLogger();
  const sink = new OtelSink(new MeterProvider({ readers: [new FailingReader()] }), { host: 'h' }, logger);
  const shutdown = sink.shutdown();
  assert.equal(sink.shutdown(), shutdown);
  await shutdown;
  assert.deepEqual(lines, ['DEBUG telemetry: shutdown: collector gone']);
});

// ---------------------------------------------------------------------------
// Delivery accounting
// ---------------------------------------------------------------------------

/**
 * A SoakClient over `mock`, `consumer` and the admin `createAdmin` builds.
 *
 * @param {MockProducer} mock
 * @param {Record<string, unknown>} [overrides] arguments over the defaults
 * @param {MockConsumer} [consumer]
 * @param {(configs: Record<string, string>) => unknown} [createAdmin] a MockAdminClient's by default
 */
function soakOver(mock, overrides = {}, consumer = new MockConsumer(), createAdmin = () => MockAdminClient.create().numBrokers(1).build()) {
  const args = {
    testid: 't',
    topic: 'soak-t',
    partitions: 2,
    replicationFactor: -1,
    rate: 1000,
    variant: 'test',
    payloadSize: 50,
    maxSendAttempts: 3,
    metricsFile: null,
    commitInterval: 5,
    pollTimeout: 0.01,
    stallThreshold: 5,
    maxPollFailures: 20,
    ...overrides,
  };
  // The stand-ins have the members the soak client calls, not a client's others.
  const producer = /** @type {any} */ (mock);
  return new SoakClient(
    args,
    { 'bootstrap.servers': 'x' },
    {
      createProducer: () => producer,
      createConsumer: () => /** @type {any} */ (consumer),
      createAdmin: (configs) => /** @type {any} */ (createAdmin(configs)),
    },
  );
}

test('every delivered record is counted once and the run passes', async () => {
  const soak = soakOver(new MockProducer());
  for (let i = 0; i < 5; i++) await soak.produceRecord();
  assert.deepEqual([soak.msgid, soak.drCnt, soak.drErrCnt, soak.outstanding, soak.pending.size], [5, 5, 0, 0, 0]);
  assert.equal(soak.verdict(), 'PASS');
});

test('a record whose callback never ran fails the run', async () => {
  const mock = new MockProducer({ autoComplete: false });
  const soak = soakOver(mock);
  await soak.produceRecord();
  await soak.produceRecord();
  assert.ok(mock.completeNext());
  assert.equal(soak.verdict(), 'FAIL (1 missing delivery report(s))');
});

test('a second callback for a record fails the run', async () => {
  const mock = new MockProducer({ autoComplete: false });
  const soak = soakOver(mock);
  await soak.produceRecord();
  const [completion] = mock.pending;
  assert.ok(mock.completeNext());
  assert.ok(completion.callback);
  completion.callback({ metadata: { topic: 'soak-t', partition: 0, offset: 7 }, exception: null });
  assert.equal(soak.duplicateReports, 1);
  assert.equal(soak.verdict(), 'FAIL (1 duplicate delivery report(s))');
});

test('a failed delivery is counted, not failed', async () => {
  const mock = new MockProducer({ autoComplete: false });
  const soak = soakOver(mock);
  await soak.produceRecord();
  assert.ok(mock.errorNext(new KafkaError('boom')));
  assert.deepEqual([soak.drCnt, soak.drErrCnt, soak.outstanding], [0, 1, 0]);
  assert.equal(soak.metrics.counter('producer.delivery.failure', { err: 'KafkaError' }), 1);
  assert.equal(soak.verdict(), 'PASS');
});

test('a retriable rejection is retried, the attempts counted in txcnt', async () => {
  const mock = new MockProducer();
  let attempts = 0;
  const send = mock.send.bind(mock);
  mock.send = (options) => {
    attempts += 1;
    if (attempts < 3) return Promise.reject(new TimeoutError('not yet'));
    return send(options);
  };
  const soak = soakOver(mock);
  await soak.produceRecord();
  assert.equal(attempts, 3);
  const [record] = mock.history();
  assert.equal(SoakRecord.deserialize(record.value).txcnt, 3);
  assert.deepEqual([soak.drCnt, soak.drErrCnt, soak.pending.size], [1, 0, 0]);
});

test('a non-retriable rejection gives the record up at once', async () => {
  const mock = new MockProducer();
  mock.setSendError(new KafkaError('refused'));
  const soak = soakOver(mock);
  await soak.produceRecord();
  assert.deepEqual([soak.drCnt, soak.drErrCnt, soak.outstanding, soak.pending.size], [0, 1, 0, 0]);
  assert.equal(soak.verdict(), 'PASS');
});

test("a delivered offset at or below the partition's last one is a regression", async () => {
  const mock = new MockProducer({ autoComplete: false });
  const soak = soakOver(mock);
  await soak.produceRecord();
  await soak.produceRecord();
  const [a, b] = mock.pending.splice(0);
  assert.ok(a.callback && b.callback);
  b.callback({ metadata: { topic: 'soak-t', partition: 0, offset: 10 }, exception: null });
  a.callback({ metadata: { topic: 'soak-t', partition: 0, offset: 9 }, exception: null });
  assert.equal(soak.offsetRegressions, 1);
  assert.equal(soak.verdict(), 'PASS');
});

test('a failed close fails the run', async () => {
  const mock = new MockProducer();
  mock.close = () => Promise.reject(new KafkaError('close failed'));
  const soak = soakOver(mock);
  await soak.terminate();
  assert.equal(soak.verdict(), 'FAIL (close failed: close failed)');
});

// ---------------------------------------------------------------------------
// The consumer's accounting
// ---------------------------------------------------------------------------

for (const [name, marks, offset, expected] of /** @type {Array<[string, number[], number, [number, number]]>} */ ([
  // (description, prior observations, next offset, [duplicates, missed])
  ['first message at offset 0', [], 0, [0, 0]],
  // The first offset seen only sets the mark: consumption starts at an
  // arbitrary committed position, which is not a gap.
  ['first message mid-partition', [], 5, [0, 0]],
  ['in-order', [5], 6, [0, 0]],
  ['in-order after a long run', [1, 2, 3, 4], 5, [0, 0]],
  ['duplicate of the mark itself', [10], 10, [1, 0]],
  ['replay of three', [10], 8, [3, 0]],
  ['gap of one', [10], 12, [0, 1]],
  ['gap of four', [10], 15, [0, 4]],
])) {
  test(`high-water-mark accounting: ${name}`, () => {
    const hwmarks = new HighWaterMarks();
    for (const mark of marks) hwmarks.observe('t-0', mark);
    assert.deepEqual(hwmarks.observe('t-0', offset), expected);
  });
}

for (const [name, marks, offset] of /** @type {Array<[string, number[], number]>} */ ([
  ['a real duplicate of offset 0 is missed', [0], 0],
  ['a real gap after offset 0 is missed', [0], 7],
])) {
  test(`the offset-0 blind spot, a known limitation the Python soak has too: ${name}`, () => {
    // A mark of 0 is the same as no mark, as in python's defaultdict(int):
    // pinned so a change of the sentinel is a decision, not an accident.
    const hwmarks = new HighWaterMarks();
    for (const mark of marks) hwmarks.observe('t-0', mark);
    assert.deepEqual(hwmarks.observe('t-0', offset), [0, 0]);
  });
}

test('the high-water marks are per partition', () => {
  const hwmarks = new HighWaterMarks();
  hwmarks.observe('t-0', 100);
  hwmarks.observe('t-1', 5);
  // A low offset on another partition is no duplicate.
  assert.deepEqual(hwmarks.observe('t-1', 6), [0, 0]);
  assert.deepEqual(hwmarks.observe('t-0', 101), [0, 0]);
  assert.equal(hwmarks.size(), 2);
});

test('a replay counts each replayed record once', () => {
  const hwmarks = new HighWaterMarks();
  for (let offset = 0; offset <= 200; offset++) hwmarks.observe('t-0', offset);
  assert.deepEqual(hwmarks.observe('t-0', 100), [101, 0]);
  let extra = 0;
  for (let offset = 101; offset <= 200; offset++) {
    const [duplicates, missed] = hwmarks.observe('t-0', offset);
    extra += duplicates + missed;
  }
  assert.equal(extra, 0);
  assert.deepEqual(hwmarks.observe('t-0', 201), [0, 0]);
});

test('a gap, then recovery', () => {
  const hwmarks = new HighWaterMarks();
  hwmarks.observe('t-0', 1);
  assert.deepEqual(hwmarks.observe('t-0', 10), [0, 8]);
  assert.deepEqual(hwmarks.observe('t-0', 11), [0, 0]);
});

/**
 * A fetched record of `soak-t` partition 0 carrying a SoakRecord.
 *
 * @param {number} offset
 * @param {number} [msgid]
 */
function fetched(offset, msgid = 1) {
  const value = new SoakRecord(msgid, Date.now()).serialize(50);
  return new ConsumerRecord(
    /** @type {any} */ ({
      topic: 'soak-t',
      partition: 0,
      offset: BigInt(offset),
      timestamp: 0n,
      timestampType: null,
      serializedKeySize: -1,
      serializedValueSize: value.length,
      key: null,
      value,
      headers: [],
      leaderEpoch: null,
    }),
  );
}

test('a record reports the actual duplicate count', () => {
  const soak = soakOver(new MockProducer());
  const hwmarks = new HighWaterMarks();
  const pending = new TopicPartitionMap();
  soak.consumeRecord(fetched(10), hwmarks, pending);
  // A replay of three: the mark is 10 (wants 11), offset 8 is 3 behind.
  soak.consumeRecord(fetched(8), hwmarks, pending);
  assert.equal(soak.msgDupCnt, 3);
  assert.equal(soak.metrics.counter('consumer.msgdup'), 3);
  assert.equal(soak.msgCnt, 2);
});

test('a record reports the actual missed count', () => {
  const soak = soakOver(new MockProducer());
  const hwmarks = new HighWaterMarks();
  const pending = new TopicPartitionMap();
  soak.consumeRecord(fetched(1), hwmarks, pending);
  // A gap of eight: the mark is 1 (wants 2), offset 10 skips 8 records.
  soak.consumeRecord(fetched(10), hwmarks, pending);
  assert.equal(soak.msgMissCnt, 8);
  assert.equal(soak.metrics.counter('consumer.missedmsg'), 8);
  assert.equal(soak.verdict(), 'FAIL (message loss)');
  assert.equal(exitCode(soak), EXIT_MESSAGE_LOSS);
  // The next offset to commit.
  assert.equal(/** @type {any} */ (pending.get(new TopicPartition({ topic: 'soak-t', partition: 0 }))).offset, 11n);
});

test('a record that is no SoakRecord is a message error, not consumed and no gap', () => {
  const soak = soakOver(new MockProducer());
  const record = new ConsumerRecord(
    /** @type {any} */ ({ topic: 'soak-t', partition: 0, offset: 3n, key: null, value: Buffer.from('nope') }),
  );
  const pending = new TopicPartitionMap();
  soak.consumeRecord(record, new HighWaterMarks(), pending);
  assert.deepEqual([soak.msgErrCnt, soak.msgCnt, pending.size], [1, 0, 0]);
});

test('errors are classified as the Python soak classifies them', () => {
  const soak = soakOver(new MockProducer());
  soak.classifyError('consumer: poll', new NotCoordinatorError('moved'));
  soak.classifyError('consumer: poll', new NetworkError('gone'));
  soak.classifyError('consumer: poll', new KafkaError('Timed out waiting for the coordinator'));
  soak.classifyError('consumer: poll', new TopicAuthorizationError('nope'));
  assert.deepEqual([soak.consumerErrCnt, soak.coordinatorMoveCnt, soak.disconnectCnt], [4, 1, 2]);
});

test('an assignment change counts a rebalance', async () => {
  const consumer = new MockConsumer();
  const soak = soakOver(new MockProducer(), {}, consumer);
  let assignment = soak.checkAssignment([]);
  assert.equal(soak.rebalanceCnt, 0);
  await consumer.rebalance([new TopicPartition({ topic: 'soak-t', partition: 1 }), new TopicPartition({ topic: 'soak-t', partition: 0 })]);
  assignment = soak.checkAssignment(assignment);
  assert.deepEqual(assignment, ['soak-t-0', 'soak-t-1']);
  assert.deepEqual(soak.checkAssignment(assignment), assignment);
  assert.equal(soak.rebalanceCnt, 1);
});

for (const consecutive of [1, 5, 19]) {
  test(`retriable poll failures below the bound keep going (${consecutive})`, () => {
    const soak = soakOver(new MockProducer());
    assert.equal(soak.pollFailureIsTerminal(new NetworkError('NetworkException'), consecutive), false);
    assert.equal(soak.fatalReason, null);
    assert.equal(soak.run, true);
  });
}

test('retriable poll failures at the bound end the run', () => {
  const soak = soakOver(new MockProducer());
  assert.equal(soak.pollFailureIsTerminal(new NetworkError('NetworkException'), 20), true);
  assert.equal(soak.run, false);
  assert.ok(String(soak.fatalReason).includes('20 consecutive'));
  assert.equal(String(soak.fatalReason).includes('non-retriable'), false);
  assert.equal(exitCode(soak), EXIT_WEDGED);
});

for (let consecutive = 1; consecutive < NON_RETRIABLE_POLL_FAILURE_LIMIT; consecutive++) {
  test(`one non-retriable poll failure is not fatal (${consecutive})`, () => {
    // A client-side timeout is no RetriableError, and is routine during a
    // broker roll.
    const soak = soakOver(new MockProducer());
    assert.equal(soak.pollFailureIsTerminal(new KafkaError('Timeout waiting for the coordinator'), consecutive), false);
    assert.equal(soak.run, true);
  });
}

test('repeated non-retriable poll failures end the run sooner', () => {
  const soak = soakOver(new MockProducer());
  assert.equal(soak.pollFailureIsTerminal(new TopicAuthorizationError('TopicAuthorizationFailed'), NON_RETRIABLE_POLL_FAILURE_LIMIT), true);
  assert.ok(String(soak.fatalReason).includes('non-retriable'));
  assert.ok(String(soak.fatalReason).includes('TopicAuthorizationFailed'));
});

test('the non-retriable tier never exceeds the configured bound', () => {
  const soak = soakOver(new MockProducer(), { maxPollFailures: 2 });
  assert.equal(soak.pollFailureIsTerminal(new UnknownServerError('auth'), 2), true);
});

test("the exit codes are distinct, and the Python soak's", () => {
  assert.equal(new Set([EXIT_OK, EXIT_MESSAGE_LOSS, EXIT_FATAL, EXIT_TRANSIENT_STARTUP, EXIT_WEDGED]).size, 5);
  assert.equal(EXIT_MESSAGE_LOSS, EXIT_DELIVERY_FAILURE);
  // run.sh's restart policy: 2 stops, 3 and 4 restart.
  assert.deepEqual([EXIT_FATAL, EXIT_TRANSIENT_STARTUP, EXIT_WEDGED], [2, 3, 4]);
});

test('a commit a wakeup ends is retried once', async () => {
  const consumer = new MockConsumer();
  const soak = soakOver(new MockProducer(), {}, consumer);
  let calls = 0;
  const commitSync = consumer.commitSync.bind(consumer);
  consumer.commitSync = async (options) => {
    calls += 1;
    if (calls === 1) throw new WakeupError();
    return commitSync(options);
  };
  const pending = new TopicPartitionMap().set(
    new TopicPartition({ topic: 'soak-t', partition: 0 }),
    new (require('@confluentinc/kafka-javascript/consumer').OffsetAndMetadata)(5n),
  );
  await soak.commit(pending);
  assert.equal(calls, 2);
  assert.deepEqual(soak.lastCommitted, { 'soak-t-0': 5 });
  assert.equal(pending.size, 0);
  assert.equal(soak.consumerErrCnt, 0);
});

test('the consumer loop consumes, commits at the end and closes the consumer', async () => {
  const consumer = new MockConsumer();
  const soak = soakOver(new MockProducer(), {}, consumer);
  const tp = new TopicPartition({ topic: 'soak-t', partition: 0 });
  consumer.schedulePollTask(async () => {
    await consumer.rebalance([tp]);
    consumer.updateBeginningOffsets(new TopicPartitionMap().set(tp, 0n));
    for (const offset of [0, 1, 2]) consumer.addRecord(fetched(offset));
  });
  consumer.schedulePollTask(() => soak.requestStop());
  await soak.consumerRun();
  assert.deepEqual([soak.msgCnt, soak.msgDupCnt, soak.msgMissCnt, soak.rebalanceCnt], [3, 0, 0, 1]);
  assert.equal(/** @type {any} */ (consumer.committedOffsets.get(tp)).offset, 3n);
  assert.equal(consumer.closed(), true);
  assert.equal(soak.verdict(), 'PASS');
});

// ---------------------------------------------------------------------------
// Topic creation
// ---------------------------------------------------------------------------

/**
 * Stands in for the client's admin, as python's _FakeAdmin does, for the
 * failures a MockAdminClient does not give: `topicError` fails the topic's
 * future, in an ExecutionError as the client's do, and `callError` the call
 * itself.
 */
class FakeAdmin {
  /** @param {{ topicError?: Error, callError?: Error }} [failures] */
  constructor({ topicError, callError } = {}) {
    this.topicError = topicError;
    this.callError = callError;
    /** @type {[string, number, number][]} each topic created: its name, partitions and replication factor */
    this.created = [];
    this.closed = false;
  }

  /** @param {NewTopic[]} newTopics */
  createTopics(newTopics) {
    if (this.callError !== undefined) throw this.callError;
    for (const topic of newTopics) this.created.push([topic.name(), topic.numPartitions(), topic.replicationFactor()]);
    const cause = this.topicError;
    const get = async () => {
      if (cause !== undefined) throw new ExecutionError({ message: cause.message, cause });
    };
    return { values: () => new Map(newTopics.map((topic) => [topic.name(), { get }])) };
  }

  async close() {
    this.closed = true;
  }
}

test('the topic is created with --partitions and --replication-factor, and the admin closed', async () => {
  const admin = new FakeAdmin();
  /** @type {Record<string, string>[]} */
  const configs = [];
  const soak = soakOver(new MockProducer(), { partitions: 3, replicationFactor: 1 }, new MockConsumer(), (conf) => {
    configs.push(conf);
    return admin;
  });
  const { lines, logger } = capturingLogger();
  soak.logger = /** @type {any} */ (logger);
  await soak.createTopic();
  assert.deepEqual(admin.created, [['soak-t', 3, 1]]);
  assert.equal(admin.closed, true);
  // The admin's configuration: every unprefixed key, and the test id as its client.id.
  assert.deepEqual(configs, [{ 'bootstrap.servers': 'x', 'group.id': configs[0]['group.id'], 'client.id': 't' }]);
  assert.deepEqual(lines, ['INFO Created topic soak-t (partitions=3, rf=1)']);
});

test('the topic is created on the client, and a second run finds it there', async () => {
  const admin = MockAdminClient.create().numBrokers(1).build();
  await admin
    .createTopics([new NewTopic({ name: 'soak-t', numPartitions: 2, replicationFactor: 1 })])
    .all()
    .get();
  const soak = soakOver(new MockProducer(), {}, new MockConsumer(), () => admin);
  const { lines, logger } = capturingLogger();
  soak.logger = /** @type {any} */ (logger);
  await soak.createTopic();
  assert.deepEqual(lines, ['INFO Topic soak-t already exists: good']);
});

test('an authentication or authorization failure is fatal, and the admin closed', async () => {
  for (const [failures, error] of /** @type {[{ topicError?: Error, callError?: Error }, Error][]} */ ([
    [{ topicError: new TopicAuthorizationError('not authorized') }, new TopicAuthorizationError('not authorized')],
    // python's call_error: the call itself fails.
    [{ callError: new SaslAuthenticationError('bad creds') }, new SaslAuthenticationError('bad creds')],
  ])) {
    const admin = new FakeAdmin(failures);
    const soak = soakOver(new MockProducer(), {}, new MockConsumer(), () => admin);
    await assert.rejects(soak.createTopic(), (/** @type {unknown} */ thrown) => {
      assert.ok(thrown instanceof FatalStartupError);
      assert.equal(
        thrown.message,
        `authentication/authorization failed creating topic 'soak-t': ${error.message}. ` +
          "Check sasl.jaas.config (username/password) and the API key's ACLs. Restarting will not fix this.",
      );
      assert.ok(thrown.cause instanceof error.constructor);
      return true;
    });
    assert.equal(admin.closed, true);
  }
});

test('any other failure is transient', async () => {
  const moved = new FakeAdmin({ topicError: new NotCoordinatorError('moved') });
  const timedOut = MockAdminClient.create().numBrokers(1).build();
  timedOut.timeoutNextRequest(1);
  for (const [admin, overrides, cause] of /** @type {[unknown, Record<string, unknown>, string][]} */ ([
    [moved, {}, 'NotCoordinatorError'],
    [timedOut, {}, 'TimeoutError'],
    // More replicas than brokers: python's create_topic retries this too.
    [MockAdminClient.create().numBrokers(1).build(), { replicationFactor: 3 }, 'InvalidReplicationFactorError'],
  ])) {
    const soak = soakOver(new MockProducer(), overrides, new MockConsumer(), () => admin);
    await assert.rejects(soak.createTopic(), (/** @type {unknown} */ thrown) => {
      assert.ok(thrown instanceof TransientStartupError);
      assert.match(
        thrown.message,
        /^could not create or verify topic 'soak-t': .+\. If the cluster is reachable this may clear on retry\.$/,
      );
      assert.equal(/** @type {Error} */ (thrown.cause).name, cause);
      return true;
    });
  }
  assert.equal(moved.closed, true);
});

test('the clients of a run that never started close without waiting', async () => {
  const producer = new MockProducer();
  const consumer = new MockConsumer();
  const soak = soakOver(producer, {}, consumer);
  await soak.closeClients();
  assert.equal(producer.isClosed, true);
  assert.equal(consumer.closed(), true);
});

// ---------------------------------------------------------------------------
// The build manifest
// ---------------------------------------------------------------------------

test('the build manifest is logged with its keys sorted', () => {
  const manifest = path.join(tmpDir(), 'build-manifest.json');
  fs.writeFileSync(manifest, JSON.stringify({ traceable: true, git_sha: 'abc123', build_label: 'batch-1' }));
  const { lines, logger } = capturingLogger();
  logBuildManifest(logger, manifest);
  assert.deepEqual(lines, ['INFO build manifest: {"build_label":"batch-1","git_sha":"abc123","traceable":true}']);
});

test('a build manifest with no git sha is logged, and warned about', () => {
  for (const fields of [{ git_sha: 'unknown', traceable: false }, { git_sha: '' }, { traceable: false, git_sha: 'abc123' }, {}]) {
    const manifest = path.join(tmpDir(), 'build-manifest.json');
    fs.writeFileSync(manifest, JSON.stringify({ ...fields, source_root: '/src', build_label: 'b' }));
    const { lines, logger } = capturingLogger();
    logBuildManifest(logger, manifest);
    assert.equal(lines.length, 2, JSON.stringify(lines));
    assert.match(lines[0], /^INFO build manifest: \{/);
    assert.equal(
      lines[1],
      'WARNING BUILD IS NOT TRACEABLE TO A COMMIT: the manifest carries no git sha (source_root=/src, label="b"). ' +
        "Rebuild with build.sh --src <dir> --sha <commit> if this run's results need to be attributed to code.",
    );
  }
});

test('a missing or unreadable build manifest is warned about', () => {
  const dir = tmpDir();
  const missing = path.join(dir, 'none.json');
  const garbled = path.join(dir, 'garbled.json');
  fs.writeFileSync(garbled, '{"git_sha":');
  const array = path.join(dir, 'array.json');
  fs.writeFileSync(array, '[]');
  /** @type {[string, RegExp][]} */
  const cases = [
    [missing, /ENOENT/],
    [garbled, /JSON/],
    [array, /^not a JSON object$/],
  ];
  for (const [manifest, reason] of cases) {
    const { lines, logger } = capturingLogger();
    logBuildManifest(logger, manifest);
    assert.equal(lines.length, 1, JSON.stringify(lines));
    const match = /^WARNING no build manifest at (.+) \((.+)\); this build is not traceable to a commit$/.exec(lines[0]);
    assert.ok(match, lines[0]);
    assert.equal(match[1], manifest);
    assert.match(match[2], reason);
  }
});

test('the build manifest is SOAK_BUILD_MANIFEST, else the one beside run.sh', () => {
  const saved = process.env.SOAK_BUILD_MANIFEST;
  try {
    process.env.SOAK_BUILD_MANIFEST = path.join(tmpDir(), 'none.json');
    const named = capturingLogger();
    logBuildManifest(named.logger);
    assert.ok(named.lines[0].includes(` at ${process.env.SOAK_BUILD_MANIFEST} (`), named.lines[0]);
    delete process.env.SOAK_BUILD_MANIFEST;
    const beside = capturingLogger();
    logBuildManifest(beside.logger);
    // javascript/soak/build-manifest.json, which a local build.sh may have
    // written: whatever it holds, it is the one read.
    const explicit = capturingLogger();
    logBuildManifest(explicit.logger, path.join(__dirname, '..', '..', 'soak', 'build-manifest.json'));
    assert.deepEqual(beside.lines, explicit.lines);
  } finally {
    if (saved === undefined) delete process.env.SOAK_BUILD_MANIFEST;
    else process.env.SOAK_BUILD_MANIFEST = saved;
  }
});

// ---------------------------------------------------------------------------
// The script
// ---------------------------------------------------------------------------

test('the script with a bad command line exits EXIT_FATAL', () => {
  const result = spawnSync(process.execPath, [SCRIPT, '-t', 't'], { encoding: 'utf8', timeout: 30_000 });
  assert.equal(result.status, EXIT_FATAL);
  assert.ok(result.stderr.endsWith('soakclient: error: the following arguments are required: -i\n'), result.stderr);
});

test('the script with a configuration the client rejects exits EXIT_FATAL', () => {
  const dir = tmpDir();
  const conf = path.join(dir, 'c.config');
  fs.writeFileSync(conf, 'bootstrap.servers=localhost:1\nacks=sometimes\n');
  const result = spawnSync(process.execPath, [SCRIPT, '-i', 's', '-t', 't', '-f', conf, '--metrics-file', path.join(dir, 'm.jsonl')], {
    encoding: 'utf8',
    timeout: 30_000,
  });
  assert.equal(result.status, EXIT_FATAL, result.stderr);
  assert.match(result.stderr, /^soakclient: fatal startup error: ConfigError: /m);
});

test('the script with a configuration the admin client rejects exits EXIT_FATAL', () => {
  // The producer and the consumer take the configuration; the admin, built
  // next, refuses its own key.
  const dir = tmpDir();
  const conf = path.join(dir, 'c.config');
  fs.writeFileSync(conf, 'bootstrap.servers=localhost:1\nadmin.request.timeout.ms=abc\n');
  const result = spawnSync(process.execPath, [SCRIPT, '-i', 's', '-t', 't', '-f', conf, '--metrics-file', path.join(dir, 'm.jsonl')], {
    encoding: 'utf8',
    timeout: 30_000,
  });
  assert.equal(result.status, EXIT_FATAL, result.stderr);
  assert.match(
    result.stderr,
    /^soakclient: fatal startup error: ConfigError: Invalid value abc for configuration request\.timeout\.ms: Not a number of type INT$/m,
  );
});

test('the script that cannot create its topic exits EXIT_TRANSIENT_STARTUP', () => {
  // The real admin client, against no broker: createTopics times out, which
  // a restart may fix.
  const dir = tmpDir();
  const conf = path.join(dir, 'c.config');
  fs.writeFileSync(conf, 'bootstrap.servers=localhost:1\nadmin.default.api.timeout.ms=1000\nadmin.request.timeout.ms=500\n');
  const started = Date.now();
  const result = spawnSync(process.execPath, [SCRIPT, '-i', 's', '-t', 'soak-t', '-f', conf, '--metrics-file', path.join(dir, 'm.jsonl')], {
    encoding: 'utf8',
    timeout: 30_000,
  });
  assert.equal(result.status, EXIT_TRANSIENT_STARTUP, result.stderr);
  assert.match(
    result.stderr,
    /^soakclient: transient startup error: could not create or verify topic 'soak-t': .+\. If the cluster is reachable this may clear on retry\.$/m,
  );
  // The clients closed without waiting: nothing held the process.
  assert.ok(Date.now() - started < 15_000, `${Date.now() - started} ms`);
});

test('the script runs for --runtime-seconds against an unreachable broker and accounts for every record', () => {
  // No broker: every send fails after max.block.ms, in its callback, so the
  // run passes (each record reported once) with nothing delivered.
  const dir = tmpDir();
  const conf = path.join(dir, 'c.config');
  fs.writeFileSync(
    conf,
    'bootstrap.servers=localhost:1\nproducer.max.block.ms=200\nconsumer.group.id=g\nconsumer.group.protocol=consumer\n',
  );
  const metrics = path.join(dir, 'm.jsonl');
  const result = spawnSync(
    process.execPath,
    [
      '--require',
      PRELOAD_MOCK_ADMIN,
      SCRIPT,
      '-i',
      's',
      '-t',
      'soak-t',
      '-r',
      '10',
      '-f',
      conf,
      '--metrics-file',
      metrics,
      '--metrics-interval',
      '0.5',
      '--runtime-seconds',
      '2',
    ],
    { encoding: 'utf8', timeout: 60_000 },
  );
  assert.equal(result.status, EXIT_OK, result.stderr);
  const summary = result.stdout.split('\n').find((line) => line.startsWith('SUMMARY '));
  assert.ok(summary, result.stdout);
  assert.match(summary, / delivered=0 /);
  assert.match(summary, / missing_reports=0 duplicate_reports=0 /);
  // No broker: nothing assigned, nothing consumed, nothing missed.
  assert.match(summary, / consumed=0 duplicates=0 missed=0 /);
  assert.match(summary, / verdict=PASS$/);
  const windows = fs
    .readFileSync(metrics, 'utf8')
    .split('\n')
    .filter((l) => l !== '')
    .map((l) => JSON.parse(l));
  assert.ok(windows.length >= 2, `${windows.length}`);
  const last = windows[windows.length - 1];
  assert.equal(last.tags.testid, 's');
  assert.ok(last.counters['producer.drerr'].total >= 1, JSON.stringify(last.counters));
});

/**
 * Runs the script for 2 s against an unreachable broker, its topic created on
 * a MockAdminClient, exporting as `otel` sets the environment, without
 * blocking the event loop the test's collector answers on.
 *
 * @param {Record<string, string>} otel the OTEL_* variables, over none
 * @param {string[]} [extraArgs]
 * @returns {Promise<{ status: number | null, stdout: string, stderr: string, elapsedMs: number }>}
 */
function runExporting(otel, extraArgs = []) {
  const dir = tmpDir();
  const conf = path.join(dir, 'c.config');
  fs.writeFileSync(
    conf,
    'bootstrap.servers=localhost:1\nproducer.max.block.ms=200\nconsumer.group.id=g\nconsumer.group.protocol=consumer\n',
  );
  /** @type {NodeJS.ProcessEnv} */
  const env = {};
  for (const [name, value] of Object.entries(process.env)) {
    if (!name.startsWith('OTEL_') && name !== 'SOAK_VARIANT') env[name] = value;
  }
  const args = [
    '--require',
    PRELOAD_MOCK_ADMIN,
    SCRIPT,
    '-i',
    's',
    '-t',
    'soak-t',
    '-r',
    '10',
    '-f',
    conf,
    '--metrics-file',
    path.join(dir, 'm.jsonl'),
  ];
  args.push('--metrics-interval', '0.5', '--runtime-seconds', '2', '--variant', 'otel', ...extraArgs);
  const started = Date.now();
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { env: { ...env, ...otel }, stdio: ['ignore', 'pipe', 'pipe'], timeout: 50_000 });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.setEncoding('utf8').on('data', (chunk) => {
      stderr += chunk;
    });
    child.on('error', reject);
    child.on('close', (status) => resolve({ status, stdout, stderr, elapsedMs: Date.now() - started }));
  });
}

/**
 * An OTLP/JSON attribute list as an object of its string values.
 *
 * @param {{ key: string, value: { stringValue?: string } }[]} list
 * @returns {Record<string, string | undefined>}
 */
function otlpAttributes(list) {
  return Object.fromEntries(list.map(({ key, value }) => [key, value.stringValue]));
}

test('the script exports its counters and gauges over OTLP, the last values at shutdown', async () => {
  /** @type {{ url: string | undefined, body: string }[]} */
  const requests = [];
  const collector = http.createServer((request, response) => {
    let body = '';
    request.setEncoding('utf8');
    request.on('data', (chunk) => {
      body += chunk;
    });
    request.on('end', () => {
      requests.push({ url: request.url, body });
      response.writeHead(200, { 'content-type': 'application/json' });
      response.end('{}');
    });
  });
  await new Promise((resolve) => collector.listen(0, '127.0.0.1', () => resolve(undefined)));
  try {
    const { port } = /** @type {net.AddressInfo} */ (collector.address());
    const result = await runExporting({
      OTEL_METRICS_EXPORTER: 'otlp',
      OTEL_EXPORTER_OTLP_PROTOCOL: 'http/json',
      OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${port}`,
      // Longer than the run: the one export is the shutdown's.
      OTEL_METRIC_EXPORT_INTERVAL: '60000',
      VERIFIABLE_CLIENT_LOG_LEVEL: 'INFO',
    });
    assert.equal(result.status, EXIT_OK, result.stderr);
    assert.match(result.stdout, / verdict=PASS$/m);
    assert.ok(result.stderr.includes('Created topic soak-t (partitions=2, rf=-1)'), result.stderr);
    assert.ok(
      result.stderr.includes(
        `telemetry: OTLP pipeline installed (exporters=otlp, interval=60000ms, endpoint=http://127.0.0.1:${port}, scope=confluent.kafka.soak.rust)`,
      ),
      result.stderr,
    );
    assert.equal(requests.length, 1, JSON.stringify(requests.map((r) => r.url)));
    assert.equal(requests[0].url, '/v1/metrics');
    const [resourceMetrics] = JSON.parse(requests[0].body).resourceMetrics;
    const resource = otlpAttributes(resourceMetrics.resource.attributes);
    assert.equal(resource['service.name'], 'kafka-client-soak-rust');
    assert.match(String(resource['service.instance.id']), /^[0-9a-f-]{36}$/);
    const [scopeMetrics] = resourceMetrics.scopeMetrics;
    assert.equal(scopeMetrics.scope.name, 'confluent.kafka.soak.rust');
    /** @type {Map<string, { sum?: { isMonotonic: boolean, aggregationTemporality: number, dataPoints: { attributes: { key: string, value: { stringValue?: string } }[], asDouble?: number }[] }, gauge?: { dataPoints: { attributes: { key: string, value: { stringValue?: string } }[] }[] } }>} */
    const byName = new Map(scopeMetrics.metrics.map((/** @type {{ name: string }} */ metric) => [metric.name, metric]));
    const base = { host: `rust_javascript-${os.hostname()}-soak-t`, testid: 's', variant: 'otel' };
    for (const [name, metric] of byName) {
      assert.ok(name.startsWith(METRIC_PFX), name);
      for (const point of (metric.sum ?? metric.gauge)?.dataPoints ?? []) {
        assert.deepEqual({ ...otlpAttributes(point.attributes), ...base }, otlpAttributes(point.attributes), name);
      }
    }
    const send = byName.get(`${METRIC_PFX}producer.send`)?.sum;
    assert.ok(send, [...byName.keys()].join(', '));
    // Monotonic and cumulative (AGGREGATION_TEMPORALITY_CUMULATIVE), as Prometheus takes a counter.
    assert.deepEqual([send.isMonotonic, send.aggregationTemporality], [true, 2]);
    assert.ok((byName.get(`${METRIC_PFX}producer.drerr`)?.sum?.dataPoints[0].asDouble ?? 0) >= 1);
    for (const gauge of ['memory.rss', 'memory.rss.delta', 'memory.rss.max', 'cpu.user', 'cpu.system', 'producer.outq']) {
      assert.ok(byName.get(`${METRIC_PFX}${gauge}`)?.gauge, gauge);
    }
  } finally {
    collector.close();
  }
}, 60_000);

test('the script exports over gRPC when no protocol is named', async () => {
  /** @type {Buffer[]} */
  const requests = [];
  const collector = new grpc.Server();
  /** @type {grpc.handleUnaryCall<Buffer, Buffer>} */
  const exportMetrics = (call, callback) => {
    requests.push(call.request);
    // An empty ExportMetricsServiceResponse: no fields, no bytes.
    callback(null, Buffer.alloc(0));
  };
  collector.addService(
    {
      export: {
        path: '/opentelemetry.proto.collector.metrics.v1.MetricsService/Export',
        requestStream: false,
        responseStream: false,
        requestSerialize: (/** @type {Buffer} */ value) => value,
        requestDeserialize: (/** @type {Buffer} */ bytes) => bytes,
        responseSerialize: (/** @type {Buffer} */ value) => value,
        responseDeserialize: (/** @type {Buffer} */ bytes) => bytes,
      },
    },
    { export: exportMetrics },
  );
  const port = await new Promise((resolve, reject) => {
    collector.bindAsync('127.0.0.1:0', grpc.ServerCredentials.createInsecure(), (error, bound) => (error ? reject(error) : resolve(bound)));
  });
  try {
    const result = await runExporting({
      OTEL_METRICS_EXPORTER: 'otlp',
      OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${port}`,
      OTEL_METRIC_EXPORT_INTERVAL: '60000',
      OTEL_SERVICE_NAME: 'njc-rust-soak-tests',
    });
    assert.equal(result.status, EXIT_OK, result.stderr);
    assert.equal(requests.length, 1);
    // The request's protobuf holds its strings as they are.
    const bytes = requests[0].toString('latin1');
    for (const text of ['njc-rust-soak-tests', 'confluent.kafka.soak.rust', `${METRIC_PFX}producer.send`, `${METRIC_PFX}memory.rss`]) {
      assert.ok(bytes.includes(text), text);
    }
  } finally {
    collector.forceShutdown();
  }
}, 60_000);

test('a collector that never answers costs the shutdown its cap, and the run keeps its exit code', async () => {
  // Accepts the connection and says nothing, so every export runs to its
  // timeout. The watchdog fires while the shutdown's export still holds the
  // process: past the 5 s cap, before the exporter's own 10 s timeout.
  const silent = net.createServer(() => {});
  /** @type {Set<net.Socket>} */
  const sockets = new Set();
  silent.on('connection', (socket) => sockets.add(socket));
  await new Promise((resolve) => silent.listen(0, '127.0.0.1', () => resolve(undefined)));
  try {
    const { port } = /** @type {net.AddressInfo} */ (silent.address());
    const result = await runExporting(
      { OTEL_METRICS_EXPORTER: 'otlp', OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${port}`, OTEL_METRIC_EXPORT_INTERVAL: '60000' },
      ['--shutdown-timeout', '8'],
    );
    assert.equal(result.status, EXIT_OK, result.stderr);
    assert.match(result.stdout, / verdict=PASS$/m);
    assert.ok(result.elapsedMs < 20_000, `${result.elapsedMs} ms`);
  } finally {
    for (const socket of sockets) socket.destroy();
    silent.close();
  }
}, 60_000);
