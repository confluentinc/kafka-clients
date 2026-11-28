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

// VerifiableConsumer. Java has no test of its own; these are the Python
// tool's (python/verifiable_clients/test/test_verifiable_consumer.py), each
// checked against Java's VerifiableConsumer and this client, over a
// MockConsumer stand-in (./_mock_consumer.js), plus the script run end to end
// against an unreachable broker. Needs the compiled library (dist/).

const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawn, spawnSync } = require('node:child_process');

const { IllegalArgumentError, UnsupportedOperationError } = require('@confluentinc/kafka-javascript');
const { KafkaError, TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { FencedInstanceIdError, WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
const {
  CloseOptions,
  ConsumerRecord,
  ConsumerRecords,
  KafkaConsumer,
  OffsetAndMetadata,
} = require('@confluentinc/kafka-javascript/consumer');

const common = require('../_common');
const { ArgumentParserError } = common;
const {
  VerifiableConsumer,
  argParser,
  createFromArgs,
  groupProtocolOf,
  offsetsCommitted,
  parseArgs,
  partitionsAssigned,
  partitionsRevoked,
  recordData,
  recordsConsumed,
  runWithShutdownHook,
  shutdownComplete,
  shutdownRequested,
  startupComplete,
  timing,
} = require('../verifiable_consumer');
const { MockConsumer } = require('./_mock_consumer');

const SCRIPT = path.join(__dirname, '..', 'verifiable_consumer.js');
const TP0 = new TopicPartition({ topic: 't', partition: 0 });
const TP1 = new TopicPartition({ topic: 't', partition: 1 });

const defaultTiming = { ...timing };
beforeEach(() => {
  // As the Python tests' fixture: no wait for the startup to stay visible.
  timing.minStartupVisibleMs = 0;
});
afterEach(() => {
  Object.assign(timing, defaultTiming);
});

/**
 * A VerifiableConsumer over `consumer`, topic `t`.
 *
 * @param {any} [consumer]
 * @param {{ maxMessages?: number, verbose?: boolean, useAutoCommit?: boolean, closeTimeoutMs?: number }} [options]
 */
function verifiable(consumer = new MockConsumer(), options = {}) {
  return new VerifiableConsumer({
    consumer,
    topic: 't',
    maxMessages: options.maxMessages ?? -1,
    useAutoCommit: options.useAutoCommit ?? false,
    useAsyncCommit: false,
    verbose: options.verbose ?? false,
    closeTimeoutMs: options.closeTimeoutMs ?? 30000,
  });
}

/**
 * @param {TopicPartition} tp
 * @param {number} offset
 * @param {string | null} [key]
 * @param {string | null} [value]
 */
function record(tp, offset, key = null, value = 'v') {
  return new ConsumerRecord(/** @type {any} */ ({ topic: tp.topic, partition: tp.partition, offset: BigInt(offset), key, value }));
}

/** @param {Array<[TopicPartition, number[]]>} byPartition */
function records(byPartition) {
  const map = new TopicPartitionMap();
  for (const [tp, offsets] of byPartition)
    map.set(
      tp,
      offsets.map((offset) => record(tp, offset)),
    );
  return new ConsumerRecords({ records: map, nextOffsets: new TopicPartitionMap() });
}

/**
 * Captures the JSON lines the tool prints while `fn` runs.
 *
 * @param {() => unknown} fn
 * @returns {Promise<Array<Record<string, any>>>}
 */
async function captured(fn) {
  /** @type {string[]} */
  const lines = [];
  const original = fs.writeSync;
  // A stub with the form the tool calls, writeSync(fd, buffer), passing the others on.
  fs.writeSync = /** @type {typeof fs.writeSync} */ (
    /** @type {unknown} */ (
      (/** @type {number} */ fd, /** @type {Uint8Array} */ buffer, /** @type {unknown[]} */ ...rest) => {
        if (fd !== 1) return Reflect.apply(original, fs, [fd, buffer, ...rest]);
        lines.push(
          ...Buffer.from(buffer)
            .toString('utf8')
            .split('\n')
            .filter((l) => l !== ''),
        );
        return buffer.length;
      }
    )
  );
  try {
    await fn();
  } finally {
    fs.writeSync = original;
  }
  return lines.map((line) => JSON.parse(line));
}

/**
 * The lines the tool logs on stderr while `fn` runs.
 *
 * @param {() => unknown} fn
 * @returns {Promise<string[]>}
 */
async function logged(fn) {
  /** @type {string[]} */
  const lines = [];
  const original = fs.writeSync;
  const before = process.env.VERIFIABLE_CLIENT_LOG_LEVEL;
  process.env.VERIFIABLE_CLIENT_LOG_LEVEL = 'DEBUG';
  fs.writeSync = /** @type {typeof fs.writeSync} */ (
    /** @type {unknown} */ (
      (/** @type {number} */ fd, /** @type {any} */ data, /** @type {unknown[]} */ ...rest) => {
        if (fd === 2) {
          lines.push(String(data));
          return String(data).length;
        }
        return Reflect.apply(original, fs, [fd, data, ...rest]);
      }
    )
  );
  try {
    await fn();
  } finally {
    fs.writeSync = original;
    if (before === undefined) delete process.env.VERIFIABLE_CLIENT_LOG_LEVEL;
    else process.env.VERIFIABLE_CLIENT_LOG_LEVEL = before;
  }
  return lines;
}

/** @param {Record<string, unknown>} data */
function withoutTimestamp(data) {
  assert.equal(typeof data.timestamp, 'number');
  const { timestamp: _, ...rest } = data;
  return rest;
}

/** The offsets as `[[topic, partition, offset], ...]`. */
function offsetsOf(/** @type {TopicPartitionMap<OffsetAndMetadata>} */ offsets) {
  return [...offsets.entries()].map(([tp, om]) => [tp.topic, tp.partition, om.offset]);
}

// ---- the message limit and the records received ------------------------------

test('hasMessageLimit is false for a negative max', () => {
  const consumer = verifiable(undefined, { maxMessages: -1 });
  assert.equal(consumer.hasMessageLimit(), false);
  assert.equal(consumer.isFinished(), false);
});

test('hasMessageLimit is true for a zero or positive max', () => {
  assert.equal(verifiable(undefined, { maxMessages: 0 }).hasMessageLimit(), true);
  assert.equal(verifiable(undefined, { maxMessages: 5 }).hasMessageLimit(), true);
  assert.equal(verifiable(undefined, { maxMessages: 0 }).isFinished(), true);
  assert.equal(verifiable(undefined, { maxMessages: 5 }).isFinished(), false);
});

test('onRecordsReceived commits the max offset plus one', async () => {
  const consumer = verifiable();
  /** @type {any} */
  let offsets;
  const lines = await captured(() => {
    offsets = consumer.onRecordsReceived(records([[TP0, [10, 11, 12]]]));
  });
  assert.deepEqual(offsetsOf(offsets), [['t', 0, 13n]]);
  assert.equal(consumer.consumedMessages, 3);
  assert.deepEqual(lines.map(withoutTimestamp), [
    { name: 'records_consumed', count: 3, partitions: [{ topic: 't', partition: 0, count: 3, minOffset: 10, maxOffset: 12 }] },
  ]);
});

test('onRecordsReceived truncates at maxMessages', async () => {
  const consumer = verifiable(undefined, { maxMessages: 2 });
  /** @type {any} */
  let offsets;
  const lines = await captured(() => {
    offsets = consumer.onRecordsReceived(records([[TP0, [100, 101, 102, 103, 104]]]));
  });
  assert.deepEqual(offsetsOf(offsets), [['t', 0, 102n]]);
  assert.equal(consumer.consumedMessages, 2);
  assert.equal(consumer.isFinished(), true);
  // The count is the whole poll's; the summary is the records kept.
  assert.deepEqual(lines.map(withoutTimestamp), [
    { name: 'records_consumed', count: 5, partitions: [{ topic: 't', partition: 0, count: 2, minOffset: 100, maxOffset: 101 }] },
  ]);
});

test('onRecordsReceived stops at the partition that finishes', async () => {
  const consumer = verifiable(undefined, { maxMessages: 1 });
  /** @type {any} */
  let offsets;
  const lines = await captured(() => {
    offsets = consumer.onRecordsReceived(
      records([
        [TP0, [5]],
        [TP1, [7]],
      ]),
    );
  });
  assert.equal(offsets.size(), 1);
  assert.equal(consumer.consumedMessages, 1);
  assert.equal(consumer.isFinished(), true);
  assert.equal(lines.length, 1);
  assert.equal(lines[0].count, 2);
  assert.equal(lines[0].partitions.length, 1);
});

test('onRecordsReceived after the limit keeps nothing', async () => {
  const consumer = verifiable(undefined, { maxMessages: 1 });
  consumer.consumedMessages = 1;
  /** @type {any} */
  let offsets;
  const lines = await captured(() => {
    offsets = consumer.onRecordsReceived(records([[TP0, [1, 2]]]));
  });
  assert.equal(offsets.size(), 0);
  assert.deepEqual(
    lines.map((line) => [line.count, line.partitions]),
    [[2, []]],
  );
});

test('verbose prints each record kept', async () => {
  const consumer = verifiable(undefined, { maxMessages: 1, verbose: true });
  const map = new TopicPartitionMap().set(TP0, [record(TP0, 3, 'k', '3'), record(TP0, 4)]);
  const lines = (
    await captured(() => consumer.onRecordsReceived(new ConsumerRecords({ records: map, nextOffsets: new TopicPartitionMap() })))
  ).map(withoutTimestamp);
  assert.deepEqual(lines[0], { name: 'record_data', key: 'k', value: '3', topic: 't', partition: 0, offset: 3 });
  assert.deepEqual(
    lines.map((line) => line.name),
    ['record_data', 'records_consumed'],
  );
});

// ---- the JSON events --------------------------------------------------------

test('lifecycle events put timestamp then name first', () => {
  for (const [build, name] of /** @type {Array<[() => Record<string, unknown>, string]>} */ ([
    [startupComplete, 'startup_complete'],
    [shutdownRequested, 'shutdown_requested'],
    [shutdownComplete, 'shutdown_complete'],
  ])) {
    const data = build();
    assert.deepEqual(Object.keys(data), ['timestamp', 'name']);
    assert.equal(data.name, name);
  }
});

test('partition events write topic partitions as objects', () => {
  assert.deepEqual(withoutTimestamp(partitionsAssigned([TP1])), {
    name: 'partitions_assigned',
    partitions: [{ topic: 't', partition: 1 }],
  });
  assert.deepEqual(withoutTimestamp(partitionsRevoked([TP0])), { name: 'partitions_revoked', partitions: [{ topic: 't', partition: 0 }] });
});

test('records_consumed fields are in Java order', () => {
  assert.deepEqual(Object.keys(recordsConsumed(3, [])), ['timestamp', 'name', 'count', 'partitions']);
});

test('record_data fields are in Java order', () => {
  const data = recordData(record(TP1, 9, null, 'x'));
  assert.deepEqual(Object.keys(data), ['timestamp', 'name', 'key', 'value', 'topic', 'partition', 'offset']);
  assert.deepEqual(withoutTimestamp(data), { name: 'record_data', key: null, value: 'x', topic: 't', partition: 1, offset: 9n });
});

test('offsets_committed on success omits the error', () => {
  const data = offsetsCommitted([[TP0, new OffsetAndMetadata(13n)]], null, true);
  assert.deepEqual(Object.keys(data), ['timestamp', 'name', 'offsets', 'success']);
  assert.deepEqual(withoutTimestamp(data), {
    name: 'offsets_committed',
    offsets: [{ topic: 't', partition: 0, offset: 13n }],
    success: true,
  });
});

test('offsets_committed on failure includes the error', () => {
  const data = offsetsCommitted([[TP0, new OffsetAndMetadata(13n)]], 'boom', false);
  assert.deepEqual(Object.keys(data), ['timestamp', 'name', 'offsets', 'error', 'success']);
  assert.deepEqual([data.error, data.success], ['boom', false]);
});

test('onComplete reports the error message', async () => {
  const consumer = verifiable();
  const offsets = new TopicPartitionMap().set(TP0, new OffsetAndMetadata(1n));
  const lines = (
    await captured(() => {
      consumer.onComplete({ offsets, exception: new KafkaError('boom') });
      consumer.onComplete({ offsets, exception: new KafkaError() });
      consumer.onComplete({ offsets: null, exception: new KafkaError('async') });
    })
  ).map(withoutTimestamp);
  assert.deepEqual(lines[0], {
    name: 'offsets_committed',
    offsets: [{ topic: 't', partition: 0, offset: 1 }],
    error: 'boom',
    success: false,
  });
  // Java's null message is left out.
  assert.equal('error' in lines[1], false);
  assert.equal(lines[1].success, false);
  assert.deepEqual(lines[2].offsets, []);
});

test('the listener methods print the rebalance, and lost partitions as revoked', async () => {
  // The client runs Java's default onPartitionsLost, which calls
  // onPartitionsRevoked, when the listener lacks one, as the tool's does.
  const { ConsumerRebalanceListenerDefaults } = require('../../dist/internal/consumer_rebalance_listener_defaults');
  const consumer = verifiable();
  const lines = await captured(async () => {
    consumer.onPartitionsAssigned({ partitions: [TP0] });
    consumer.onPartitionsRevoked({ partitions: [TP0] });
    assert.equal(/** @type {any} */ (consumer).onPartitionsLost, undefined);
    await ConsumerRebalanceListenerDefaults.prototype.onPartitionsLost.call(consumer, { partitions: [TP1] });
  });
  assert.deepEqual(
    lines.map((line) => [line.name, line.partitions]),
    [
      ['partitions_assigned', [{ topic: 't', partition: 0 }]],
      ['partitions_revoked', [{ topic: 't', partition: 0 }]],
      ['partitions_revoked', [{ topic: 't', partition: 1 }]],
    ],
  );
});

// ---- commitSync -------------------------------------------------------------

/** A consumer whose commitSync() throws the errors given, one per call, then succeeds. */
class CommitScript {
  /** @param {unknown[]} errors */
  constructor(...errors) {
    this.errors = errors;
    /** @type {unknown[]} */
    this.commits = [];
  }

  async commitSync(/** @type {{offsets: unknown}} */ { offsets }) {
    this.commits.push(offsets);
    if (this.errors.length > 0) throw this.errors.shift();
  }
}

const OFFSETS = new TopicPartitionMap().set(TP0, new OffsetAndMetadata(13n));

test('commitSync reports success', async () => {
  const script = new CommitScript();
  const lines = await captured(() => verifiable(script).commitSync(OFFSETS));
  assert.deepEqual(script.commits, [OFFSETS]);
  assert.deepEqual(
    lines.map((line) => line.success),
    [true],
  );
});

test('commitSync retries after a wakeup, then throws it', async () => {
  const wakeup = new WakeupError();
  const script = new CommitScript(wakeup);
  const lines = await captured(() => assert.rejects(verifiable(script).commitSync(OFFSETS), (e) => e === wakeup));
  assert.deepEqual(script.commits, [OFFSETS, OFFSETS]);
  assert.deepEqual(
    lines.map((line) => line.success),
    [true],
  );
});

test('commitSync throws FencedInstanceIdError', async () => {
  const script = new CommitScript(new FencedInstanceIdError('fenced'));
  const lines = await captured(() => assert.rejects(verifiable(script).commitSync(OFFSETS), FencedInstanceIdError));
  assert.deepEqual(lines, []);
});

test('commitSync reports any other error', async () => {
  const script = new CommitScript(new KafkaError('commit failed'));
  const lines = await captured(() => verifiable(script).commitSync(OFFSETS));
  assert.deepEqual(
    lines.map((line) => [line.success, line.error]),
    [[false, 'commit failed']],
  );
});

// ---- run over the MockConsumer stand-in ---------------------------------------

/**
 * @param {MockConsumer} mock
 * @param {number[]} offsets
 */
async function assignAndAdd(mock, offsets) {
  await mock.rebalance([TP0]);
  mock.updateBeginningOffsets(new TopicPartitionMap().set(TP0, 0n));
  for (const offset of offsets) mock.addRecord(record(TP0, offset, null, String(offset)));
}

test('run consumes, commits and shuts down', async () => {
  const mock = new MockConsumer();
  /** @type {any} */
  let committedAtClose;
  /** @type {any} */
  let subscriptionAtClose;
  const close = mock.close.bind(mock);
  mock.close = async (options) => {
    committedAtClose = await mock.committed({ partitions: [TP0] });
    subscriptionAtClose = mock.subscription();
    return close(options);
  };
  mock.schedulePollTask(() => assignAndAdd(mock, [0, 1, 2]));
  const lines = (await captured(() => verifiable(mock, { maxMessages: 3 }).run())).map(withoutTimestamp);
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'partitions_assigned', 'records_consumed', 'offsets_committed', 'shutdown_complete'],
  );
  assert.deepEqual(lines[3], { name: 'offsets_committed', offsets: [{ topic: 't', partition: 0, offset: 3 }], success: true });
  assert.deepEqual(offsetsOf(committedAtClose), [['t', 0, 3n]]);
  assert.deepEqual(subscriptionAtClose, new Set(['t']));
  assert.equal(mock.closed(), true);
});

test('run with auto-commit does not commit', async () => {
  const mock = new MockConsumer();
  mock.schedulePollTask(() => assignAndAdd(mock, [0]));
  const lines = await captured(() => verifiable(mock, { maxMessages: 1, useAutoCommit: true }).run());
  // The whole sequence, so the test cannot pass with a loop that never ran.
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'partitions_assigned', 'records_consumed', 'shutdown_complete'],
  );
});

test('close wakes the consumer even if printing fails', () => {
  // The loop waits in poll() with no time limit, so the hook must wake it
  // whatever happens to its own output.
  const mock = new MockConsumer();
  let wakeups = 0;
  mock.wakeup = () => {
    wakeups += 1;
  };
  const consumer = verifiable(mock);
  // printJson itself never throws (a failed write is dropped): the event's
  // clock failing stands for the lost output, as Python's failing print_json
  // does.
  const now = Date.now;
  Date.now = () => {
    throw new Error('stdout is gone');
  };
  try {
    assert.throws(() => consumer.close(), /stdout is gone/);
  } finally {
    Date.now = now;
  }
  assert.equal(wakeups, 1);
});

test('run ends quietly on a wakeup', async () => {
  const mock = new MockConsumer();
  mock.schedulePollTask(() => mock.wakeup());
  /** @type {any[]} */
  let lines = [];
  const stderr = await logged(async () => {
    lines = await captured(() => verifiable(mock).run());
  });
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'shutdown_complete'],
  );
  assert.equal(
    stderr.some((line) => line.includes(' ERROR ')),
    false,
  );
  assert.equal(mock.closed(), true);
});

test('run logs any other error and still shuts down', async () => {
  const mock = new MockConsumer();
  mock.setPollException(new KafkaError('poll failed'));
  /** @type {any[]} */
  let lines = [];
  const stderr = await logged(async () => {
    lines = await captured(() => verifiable(mock).run());
  });
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'shutdown_complete'],
  );
  const errors = stderr.filter((line) => line.includes(' ERROR '));
  assert.equal(errors.length, 1);
  assert.ok(errors[0].includes('Error during processing, terminating consumer process: KafkaError: poll failed'), errors[0]);
  assert.equal(mock.closed(), true);
});

/**
 * The clock run() reads, scripted: comparing the events' wall-clock
 * timestamps instead would race the tool's timer.
 *
 * @param {number[]} readings
 */
function fakeClock(...readings) {
  /** @type {number[]} */
  const sleeps = [];
  timing.now = () => /** @type {number} */ (readings.shift());
  timing.sleep = async (ms) => {
    sleeps.push(ms);
  };
  return sleeps;
}

test('run keeps the startup visible for the minimum', async () => {
  timing.minStartupVisibleMs = 3000;
  const sleeps = fakeClock(100_000, 100_500);
  const mock = new MockConsumer();
  mock.schedulePollTask(() => mock.wakeup());
  const lines = await captured(() => verifiable(mock).run());
  assert.deepEqual(sleeps, [2500]);
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'shutdown_complete'],
  );
});

test('run does not wait once the minimum has passed', async () => {
  timing.minStartupVisibleMs = 3000;
  const sleeps = fakeClock(100_000, 103_500);
  const mock = new MockConsumer();
  mock.schedulePollTask(() => mock.wakeup());
  await captured(() => verifiable(mock).run());
  assert.deepEqual(sleeps, []);
});

test('run closes with the close timeout', async () => {
  // Java's consumer.close(CloseOptions.timeout(Duration.ofMillis(closeTimeoutMs))).
  const mock = new MockConsumer();
  mock.schedulePollTask(() => mock.wakeup());
  await captured(() => verifiable(mock, { closeTimeoutMs: 15000 }).run());
  assert.equal(mock.closeOptions.length, 1);
  const { option } = /** @type {{option: CloseOptions}} */ (mock.closeOptions[0]);
  assert.equal(option.timeout(), 15000);
  assert.equal(option.groupMembershipOperation(), CloseOptions.GroupMembershipOperation.DEFAULT);
  assert.equal(mock.closed(), true);
});

test('a run that ends at --max-messages prints shutdown_requested after shutdown_complete, once', async () => {
  // Java's VerifiableConsumer#main registers consumer::close as a shutdown
  // hook, which the JVM runs at its exit too.
  const mock = new MockConsumer();
  let wakeups = 0;
  const wakeup = mock.wakeup.bind(mock);
  mock.wakeup = () => {
    wakeups += 1;
    wakeup();
  };
  mock.schedulePollTask(() => assignAndAdd(mock, [0]));
  /** @type {(() => void) | null} */
  let hookBody = null;
  const installHook = (/** @type {() => void} */ body) => {
    hookBody = body;
    return { finish: async () => {} };
  };
  const lines = await captured(async () => {
    await runWithShutdownHook(verifiable(mock, { maxMessages: 1 }), /** @type {any} */ (installHook));
    // A signal after the normal end runs the hook's body again: it prints nothing.
    /** @type {() => void} */ (/** @type {unknown} */ (hookBody))();
  });
  assert.deepEqual(
    lines.map((line) => line.name),
    ['startup_complete', 'partitions_assigned', 'records_consumed', 'offsets_committed', 'shutdown_complete', 'shutdown_requested'],
  );
  assert.equal(wakeups, 1);
});

test('close announces the shutdown and wakes the consumer', async () => {
  const mock = new MockConsumer();
  await mock.subscribe({ topics: ['t'] });
  const lines = await captured(() => verifiable(mock).close());
  assert.deepEqual(
    lines.map((line) => line.name),
    ['shutdown_requested'],
  );
  await assert.rejects(mock.poll(), WakeupError);
});

// ---- the group protocol -----------------------------------------------------

test('groupProtocolOf ignores case', () => {
  assert.equal(groupProtocolOf('consumer'), 'CONSUMER');
  assert.equal(groupProtocolOf('Classic'), 'CLASSIC');
});

test('groupProtocolOf rejects an unknown protocol', () => {
  assert.throws(
    () => groupProtocolOf('bogus'),
    (e) => e instanceof IllegalArgumentError && e.message === 'No enum constant org.apache.kafka.clients.consumer.GroupProtocol.BOGUS',
  );
});

// ---- arguments --------------------------------------------------------------

const MINIMAL = ['--bootstrap-server', 'b', '--topic', 't', '--group-id', 'g'];

/** @param {string[]} args */
function parse(...args) {
  return parseArgs(argParser(), args);
}

/** @param {string[]} args */
function parseError(...args) {
  try {
    parse(...args);
  } catch (error) {
    assert.ok(error instanceof ArgumentParserError, String(error));
    return error.message;
  }
  throw new assert.AssertionError({ message: 'no ArgumentParserError' });
}

/** @param {string} contents */
function tmpFile(contents) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'js-verifiable-'));
  const file = path.join(dir, 'c.properties');
  fs.writeFileSync(file, contents);
  return file;
}

test('parseArgs minimal is classic by default', () => {
  const [res, props] = parse(...MINIMAL);
  assert.deepEqual(
    [
      res.groupProtocol,
      res.groupRemoteAssignor,
      res.groupInstanceId,
      res.maxMessages,
      res.sessionTimeout,
      res.verbose,
      res.useAutoCommit,
      res.resetPolicy,
    ],
    ['classic', null, null, -1, null, false, false, 'earliest'],
  );
  assert.deepEqual(props, {
    'group.protocol': 'CLASSIC',
    'partition.assignment.strategy': 'org.apache.kafka.clients.consumer.RangeAssignor',
    'group.id': 'g',
    'bootstrap.servers': 'b',
    'enable.auto.commit': false,
    'auto.offset.reset': 'earliest',
  });
});

test('parseArgs with the consumer protocol', () => {
  const [res, props] = parse(
    ...MINIMAL,
    '--group-protocol',
    'consumer',
    '--group-remote-assignor',
    'uniform',
    '--group-instance-id',
    'inst-1',
    '--max-messages',
    '100',
    '--session-timeout',
    '30000',
    '--verbose',
    '--enable-autocommit',
    '--reset-policy',
    'latest',
  );
  assert.deepEqual([res.maxMessages, res.verbose, res.useAutoCommit], [100, true, true]);
  assert.deepEqual(props, {
    'group.protocol': 'CONSUMER',
    'group.remote.assignor': 'uniform',
    'session.timeout.ms': '30000',
    'group.id': 'g',
    'group.instance.id': 'inst-1',
    'bootstrap.servers': 'b',
    'enable.auto.commit': true,
    'auto.offset.reset': 'latest',
  });
});

test('parseArgs takes the close timeout, which is no consumer config', () => {
  // Kafka 4.4's system tests always pass it.
  const [res, props] = parse(...MINIMAL);
  assert.equal(res.closeTimeout, 30000);
  const [withTimeout, propsWithTimeout] = parse(...MINIMAL, '--close-timeout', '15000');
  assert.equal(withTimeout.closeTimeout, 15000);
  assert.deepEqual(propsWithTimeout, props);
});

test('parseArgs: the close timeout must be an integer', () => {
  assert.equal(parseError(...MINIMAL, '--close-timeout', '15s'), "argument --close-timeout: invalid int value: '15s'");
});

test('parseArgs with the consumer protocol ignores the assignment strategy', () => {
  const [, props] = parse(...MINIMAL, '--group-protocol', 'CONSUMER', '--assignment-strategy', 'x');
  assert.equal('partition.assignment.strategy' in props, false);
  assert.equal('group.remote.assignor' in props, false);
});

test('parseArgs: the last repeated option wins', () => {
  // The ducktape service repeats --session-timeout.
  const [, props] = parse(
    ...MINIMAL,
    '--session-timeout',
    '10',
    '--session-timeout',
    '10',
    '--session-timeout',
    '10',
    '--session-timeout',
    '20',
  );
  assert.equal(props['session.timeout.ms'], '20');
});

test('the command line overrides the config file', () => {
  const config = tmpFile('group.id=from-file\nclient.id=tool\nauto.offset.reset=none\n');
  const [, props] = parse(...MINIMAL, '--command-config', config);
  assert.deepEqual([props['group.id'], props['client.id'], props['auto.offset.reset']], ['g', 'tool', 'earliest']);
});

test('the deprecated consumer config still loads', async () => {
  const config = tmpFile('client.id=tool\n');
  /** @type {any} */
  let props;
  /** @type {string[]} */
  const out = [];
  const original = fs.writeSync;
  fs.writeSync = /** @type {typeof fs.writeSync} */ (
    /** @type {unknown} */ (
      (/** @type {number} */ fd, /** @type {Uint8Array} */ buffer, /** @type {unknown[]} */ ...rest) => {
        if (fd !== 1) return Reflect.apply(original, fs, [fd, buffer, ...rest]);
        out.push(Buffer.from(buffer).toString('utf8'));
        return buffer.length;
      }
    )
  );
  try {
    [, props] = parse(...MINIMAL, '--consumer.config', config);
  } finally {
    fs.writeSync = original;
  }
  assert.equal(props['client.id'], 'tool');
  assert.equal(
    out.join(''),
    'Option --consumer.config has been deprecated and will be removed in a future version. Use --command-config instead.\n',
  );
});

test('the config files are mutually exclusive', () => {
  const config = tmpFile('');
  assert.equal(
    parseError(...MINIMAL, '--consumer.config', config, '--command-config', config),
    'Options --consumer.config and --command-config are mutually exclusive.',
  );
});

test('parseArgs missing the bootstrap server', () => {
  assert.equal(parseError('--topic', 't', '--group-id', 'g'), 'one of the arguments --bootstrap-server is required');
});

test('parseArgs missing the topic and the group id', () => {
  assert.equal(parseError('--bootstrap-server', 'b'), 'the following arguments are required: --topic, --group-id');
});

test('parseArgs missing a value', () => {
  assert.equal(parseError(...MINIMAL, '--topic'), 'argument --topic: expected one argument');
});

test('parseArgs with an unrecognized argument', () => {
  assert.equal(parseError(...MINIMAL, '--bogus'), 'unrecognized arguments: --bogus');
});

test('parseArgs with an unknown group protocol', () => {
  assert.throws(() => parse(...MINIMAL, '--group-protocol', 'bogus'), IllegalArgumentError);
});

test('createFromArgs builds a KafkaConsumer', async () => {
  const consumer = createFromArgs(argParser(), [
    '--bootstrap-server',
    'localhost:1',
    '--topic',
    't',
    '--group-id',
    'g',
    '--group-protocol',
    'consumer',
    '--max-messages',
    '4',
    '--verbose',
    '--close-timeout',
    '15000',
  ]);
  try {
    assert.ok(consumer.consumer instanceof KafkaConsumer);
    assert.deepEqual(
      [consumer.topic, consumer.maxMessages, consumer.verbose, consumer.useAutoCommit, consumer.useAsyncCommit, consumer.closeTimeoutMs],
      ['t', 4, true, false, false, 15000],
    );
  } finally {
    await consumer.consumer.close();
  }
});

test('createFromArgs: the classic protocol is unsupported', () => {
  // The default --group-protocol is Java's, classic, which the client does
  // not implement.
  assert.throws(
    () => createFromArgs(argParser(), ['--bootstrap-server', 'localhost:1', '--topic', 't', '--group-id', 'g']),
    (e) =>
      e instanceof UnsupportedOperationError &&
      e.message === 'Classic group protocol is not yet supported in this client; set group.protocol=consumer (KIP-848).',
  );
});

// ---- the script -------------------------------------------------------------

/**
 * @param {string[]} args
 * @param {number} [timeout]
 */
function runScript(args, timeout = 60_000) {
  return spawnSync(process.execPath, [SCRIPT, ...args], { encoding: 'utf8', timeout });
}

test('the script without arguments prints help', () => {
  const result = runScript([]);
  assert.equal(result.status, 0, result.stderr);
  assert.ok(result.stdout.startsWith('usage: verifiable-consumer'), result.stdout);
});

test('the script with bad arguments exits 1', () => {
  const result = runScript(['--bootstrap-server', 'b']);
  assert.equal(result.status, 1);
  assert.ok(
    result.stderr.endsWith('verifiable-consumer: error: the following arguments are required: --topic, --group-id\n'),
    result.stderr,
  );
});

for (const signal of /** @type {const} */ (['SIGTERM', 'SIGINT'])) {
  test(`the script shuts down cleanly on ${signal}`, async () => {
    // No broker: the consumer polls until the shutdown hook wakes it.
    const child = spawn(
      process.execPath,
      [SCRIPT, '--bootstrap-server', 'localhost:1', '--topic', 't', '--group-id', 'g', '--group-protocol', 'consumer'],
      {
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    let out = '';
    let err = '';
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk) => {
      err += chunk;
    });
    const exited = new Promise((resolve) => child.on('exit', (code) => resolve(code)));
    try {
      const startup = await new Promise((resolve) => {
        let resolved = false;
        child.stdout.on('data', (chunk) => {
          out += chunk;
          const nl = out.indexOf('\n');
          if (nl >= 0 && !resolved) {
            resolved = true;
            resolve(JSON.parse(out.slice(0, nl)));
          }
        });
      });
      assert.equal(/** @type {any} */ (startup).name, 'startup_complete');
      const signalled = Date.now();
      child.kill(signal);
      const timer = setTimeout(() => child.kill('SIGKILL'), 60_000);
      const code = await exited;
      clearTimeout(timer);
      assert.equal(code, 0, err);
      const lines = out
        .split('\n')
        .filter((l) => l !== '')
        .map((l) => JSON.parse(l));
      assert.deepEqual(
        lines.map((line) => line.name),
        ['startup_complete', 'shutdown_requested', 'shutdown_complete'],
        err,
      );
      // The startup stays visible for the script's minimum of 3 s (the tests
      // lower it only in this process), less the moment between the tool's
      // start and its first event, and no longer than the close.
      assert.ok(
        lines[2].timestamp - /** @type {any} */ (startup).timestamp >= 2900,
        String(lines[2].timestamp - /** @type {any} */ (startup).timestamp),
      );
      assert.ok(Date.now() - signalled < 30_000);
      assert.equal(err.includes('Error during processing'), false, err);
    } finally {
      child.kill('SIGKILL');
    }
  });
}
