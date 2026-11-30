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

// The soak. The SoakRecord, configuration-routing, high-water-mark,
// error-classification, poll-bound and metric tests translate
// python/soak/test/test_soakclient.py's for the parts this soak has (it has
// no admin client and no OTLP pipeline); the delivery accounting runs over
// the MockProducer stand-in and the consumer's over the MockConsumer one; and
// the script runs end to end against an unreachable broker. Needs the compiled
// library (dist/).

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const { KafkaError, TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const {
  NetworkError,
  NotCoordinatorError,
  TimeoutError,
  TopicAuthorizationError,
  UnknownServerError,
  WakeupError,
} = require('@confluentinc/kafka-javascript/common/errors');
const { ConsumerRecord } = require('@confluentinc/kafka-javascript/consumer');

const { LatencyBucket, Bucket, SoakMetrics, percentileFromHist } = require('../soak/soak_metrics');
const {
  EXIT_DELIVERY_FAILURE,
  EXIT_FATAL,
  EXIT_MESSAGE_LOSS,
  EXIT_OK,
  EXIT_WEDGED,
  HighWaterMarks,
  METRIC_PFX,
  NON_RETRIABLE_POLL_FAILURE_LIMIT,
  SoakClient,
  SoakRecord,
  consumerConfig,
  exitCode,
  parseArgs,
  producerConfig,
} = require('../soak/soakclient');
const { MockConsumer } = require('./_mock_consumer');
const { MockProducer } = require('./_mock_producer');

const SCRIPT = path.join(__dirname, '..', 'soak', 'soakclient.js');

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

test("the command line takes the Python soak's flags and defaults", () => {
  // The tool's argument parser carries no types: its result is read as a record.
  const args = /** @type {Record<string, unknown>} */ (parseArgs(['-i', 'soak1', '-t', 'topic']));
  assert.deepEqual(
    [args.testid, args.topic, args.rate, args.payloadSize, args.maxSendAttempts, args.runtimeSeconds, args.shutdownTimeout],
    ['soak1', 'topic', 80, 50, 10, 0, 60],
  );
  assert.deepEqual([args.commitInterval, args.pollTimeout, args.stallThreshold, args.maxPollFailures], [5, 1, 5, 20]);
  assert.equal(args.metricsFile, `soak-metrics-${args.variant}-soak1.jsonl`);
  assert.throws(() => parseArgs(['-i', 's', '-t', 't', '-r', '0']), { message: '-r must be greater than zero' });
  assert.throws(() => parseArgs(['-i', 's', '-t', 't', '-r', 'x']), { message: "argument -r: invalid float value: 'x'" });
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
  // The JSONL half of python's test_latency_gauges_record_ms_and_export_seconds
  // (this soak exports no OpenTelemetry, so it has no seconds half).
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
// Delivery accounting
// ---------------------------------------------------------------------------

/**
 * A SoakClient over `mock` and `consumer`.
 *
 * @param {MockProducer} mock
 * @param {Record<string, unknown>} [overrides] arguments over the defaults
 * @param {MockConsumer} [consumer]
 */
function soakOver(mock, overrides = {}, consumer = new MockConsumer()) {
  const args = {
    testid: 't',
    topic: 'soak-t',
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
    { createProducer: () => producer, createConsumer: () => /** @type {any} */ (consumer) },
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
  assert.deepEqual([soak.msgErrCnt, soak.msgCnt, pending.size()], [1, 0, 0]);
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

test('the exit codes are distinct', () => {
  assert.equal(new Set([EXIT_OK, EXIT_MESSAGE_LOSS, EXIT_FATAL, EXIT_WEDGED]).size, 4);
  assert.equal(EXIT_MESSAGE_LOSS, EXIT_DELIVERY_FAILURE);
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
  assert.equal(pending.size(), 0);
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
  assert.ok(result.stderr.startsWith('soakclient: fatal startup error: ConfigError: '), result.stderr);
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
