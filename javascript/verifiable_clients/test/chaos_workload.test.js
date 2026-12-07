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

// The chaos workload service. The Python servers' ChaosWorkloadService has no
// tests of its own; these cover the record encoding against the Rust
// harness's build_value (rust/tests/chaos/workload.rs), the settle-once rule,
// the event stream's batching, flow control and end, the RPC handlers over a
// stand-in for grpc-js's call objects, a whole producer workload against
// an unreachable broker, and the consumer workload: the record check against
// the Rust harness's check_record, its listener over a stand-in consumer, and
// a whole consumer workload against an unreachable broker. Needs the compiled
// library (dist/).

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');

const { KafkaError, TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ConsumerRecord, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');

const {
  ChaosRebalanceListener,
  ChaosWorkloadService,
  EventStream,
  RecordOutcomes,
  checkRecord,
  consumedEvents,
  keyOf,
  valueOf,
} = require('../chaos_workload');

/**
 * The translation grpc_translate.js makes, reduced to what these tests read.
 *
 * @param {unknown} error the error, always an Error here
 * @returns {{ code: number, message: string }}
 */
function errorToProto(error) {
  return { code: error instanceof KafkaError ? -1 : -4, message: error instanceof Error ? error.message : String(error) };
}

/**
 * An event the service writes, with the fields these tests read.
 *
 * @typedef {{ sent?: { index: number }, send_failed?: { index: number }, producer_stats?: { sent: number, elapsed_seconds: number }, failed?: unknown }} Event
 */
/** @typedef {{ events: Event[] }} Message */

/** A stand-in for grpc-js's ServerWritableStream. */
class FakeCall extends EventEmitter {
  /**
   * @param {unknown} request
   * @param {{ writable?: (count: number) => boolean }} [options]
   */
  constructor(request, { writable = () => true } = {}) {
    super();
    this.request = request;
    /** @type {Message[]} */
    this.writes = [];
    this.ended = false;
    this.metadataSent = false;
    this.writable = writable;
  }

  sendMetadata() {
    this.metadataSent = true;
  }

  /**
   * @param {Message} message
   * @returns {boolean}
   */
  write(message) {
    assert.equal(this.ended, false, 'write after end');
    this.writes.push(message);
    return this.writable(this.writes.length);
  }

  end() {
    this.ended = true;
    this.emit('ended');
  }

  /** Every event written, in order. */
  events() {
    return this.writes.flatMap((message) => message.events);
  }
}

/** @returns {Promise<void>} */
function turn() {
  return new Promise((resolve) => setImmediate(resolve));
}

/**
 * @param {(call: { request: unknown }, callback: (error: unknown, response: unknown) => void) => void} handler
 * @param {unknown} request
 * @returns {Promise<unknown>}
 */
function unary(handler, request) {
  return new Promise((resolve, reject) => {
    handler({ request }, (error, response) => (error ? reject(error) : resolve(response)));
  });
}

test('the key is the 8-byte big-endian index', () => {
  assert.deepEqual([...keyOf(0)], [0, 0, 0, 0, 0, 0, 0, 0]);
  assert.deepEqual([...keyOf(0x0102030405)], [0, 0, 0, 1, 2, 3, 4, 5]);
});

test('the value is the index zero-padded to msg_size, or cut to it', () => {
  assert.deepEqual([...valueOf(1, 12)], [0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0]);
  assert.deepEqual([...valueOf(0x0102, 8)], [0, 0, 0, 0, 0, 0, 1, 2]);
  assert.deepEqual([...valueOf(0x0102, 7)], [0, 0, 0, 0, 0, 0, 1]);
  assert.deepEqual([...valueOf(5, 0)], []);
});

test('a delivery is reported with its partition and offset', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  const { callback } = outcomes.onDelivery(3);
  callback({ metadata: { partition: 2, offset: 40 }, exception: null });
  assert.deepEqual(events, [{ delivered: { index: 3, partition: 2, offset: 40 } }]);
});

test('a failed delivery is reported with its error', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  const { callback } = outcomes.onDelivery(1);
  callback({ metadata: { partition: -1, offset: -1 }, exception: new KafkaError('boom') });
  assert.deepEqual(events, [{ send_failed: { index: 1, error: { code: -1, message: 'boom' } } }]);
});

test('a second callback for one record is reported too', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  const { callback } = outcomes.onDelivery(0);
  callback({ metadata: { partition: 0, offset: 1 }, exception: null });
  callback({ metadata: { partition: 0, offset: 2 }, exception: null });
  assert.equal(events.length, 2);
});

test('a rejected send settles its record once: the later callback is absorbed', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  const { callback, state } = outcomes.onDelivery(4);
  outcomes.sendRejected(4, state, new KafkaError('rejected'));
  callback({ metadata: { partition: 0, offset: 9 }, exception: null });
  assert.deepEqual(events, [{ send_failed: { index: 4, error: { code: -1, message: 'rejected' } } }]);
  // A further callback is a client that settled the record twice.
  callback({ metadata: { partition: 0, offset: 10 }, exception: null });
  assert.equal(events.length, 2);
});

test('a rejection after the callback settled the record is not reported', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  const { callback, state } = outcomes.onDelivery(5);
  callback({ metadata: { partition: 0, offset: 1 }, exception: null });
  outcomes.sendRejected(5, state, new KafkaError('late'));
  assert.deepEqual(events, [{ delivered: { index: 5, partition: 0, offset: 1 } }]);
});

test('a callback with neither metadata nor error is the server reporting a failure', () => {
  /** @type {unknown[]} */
  const events = [];
  const outcomes = new RecordOutcomes((/** @type {unknown} */ e) => events.push(e), 'w', errorToProto);
  outcomes.onDelivery(6).callback({ metadata: null, exception: null });
  assert.deepEqual(events, [
    {
      send_failed: {
        index: 6,
        error: { code: -4, message: 'js server: delivery callback fired with neither metadata nor error' },
      },
    },
  ]);
});

test('the stream batches the events queued in one turn and ends after Finished', async () => {
  const call = new FakeCall({});
  const stream = new EventStream(call);
  stream.emit({ sent: { index: 0 } });
  stream.emit({ sent: { index: 1 } });
  await turn();
  assert.deepEqual(call.writes, [{ events: [{ sent: { index: 0 } }, { sent: { index: 1 } }] }]);
  stream.emit({ finished: {} });
  stream.emit({ sent: { index: 2 } });
  await turn();
  assert.equal(call.ended, true);
  assert.deepEqual(call.writes[1], { events: [{ finished: {} }, { sent: { index: 2 } }] });
  // Nothing is written after the end.
  stream.emit({ sent: { index: 3 } });
  await turn();
  assert.equal(call.writes.length, 2);
});

test('the stream caps a batch at 4096 events', async () => {
  const call = new FakeCall({});
  const stream = new EventStream(call);
  for (let i = 0; i < 5000; i++) stream.emit({ sent: { index: i } });
  await turn();
  assert.deepEqual(
    call.writes.map((message) => message.events.length),
    [4096, 904],
  );
});

test('the stream waits for drain once a write reports a full buffer', async () => {
  const call = new FakeCall({}, { writable: (count) => count !== 1 });
  const stream = new EventStream(call);
  for (let i = 0; i < 5000; i++) stream.emit({ sent: { index: i } });
  await turn();
  assert.equal(call.writes.length, 1);
  stream.emit({ sent: { index: 5000 } });
  await turn();
  assert.equal(call.writes.length, 1);
  call.emit('drain');
  assert.deepEqual(
    call.writes.map((message) => message.events.length),
    [4096, 905],
  );
});

test('StopWorkload of an unknown workload succeeds', async () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  assert.deepEqual(await unary(handlers.StopWorkload, { workload_id: 'nobody' }), {});
});

test('MarkWorkload of an unknown workload is not found', async () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  assert.deepEqual(await unary(handlers.MarkWorkload, { workload_id: 'nobody', marker: '1' }), { found: false });
});

test('the service has RunProducer, RunConsumer, StopWorkload and MarkWorkload', () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  assert.deepEqual(Object.keys(handlers).sort(), ['MarkWorkload', 'RunConsumer', 'RunProducer', 'StopWorkload']);
});

// ---- the consumer workload ---------------------------------------------------

test('checkRecord takes a producer record and names what is wrong with any other', () => {
  // rust/tests/chaos/workload.rs check_record, messages included.
  assert.equal(checkRecord(keyOf(5), valueOf(5, 16), 16), 5n);
  assert.equal(checkRecord(keyOf(5), valueOf(5, 4), 4), 5n);
  assert.equal(checkRecord(keyOf(5), null, 0), 5n);
  assert.throws(() => checkRecord(null, valueOf(5, 16), 16), { message: 'key is missing (expected the 8-byte index)' });
  assert.throws(() => checkRecord(Buffer.alloc(3), valueOf(5, 16), 16), { message: 'key is 3 byte(s), expected the 8-byte index' });
  assert.throws(() => checkRecord(keyOf(5), null, 16), { message: 'value is missing (expected 16 byte(s) encoding index 5)' });
  assert.throws(() => checkRecord(keyOf(5), valueOf(6, 16), 16), {
    message: "value of 16 byte(s) does not match the producer's encoding of index 5 (16 byte(s))",
  });
});

test('a poll reports each record as Consumed, or Corrupted with what was wrong', () => {
  const records = [
    new ConsumerRecord({ topic: 't', partition: 1, offset: 7n, key: keyOf(3), value: valueOf(3, 8) }),
    new ConsumerRecord({ topic: 't', partition: 1, offset: 8n, key: Buffer.alloc(2), value: valueOf(3, 8) }),
  ];
  assert.deepEqual(consumedEvents(records, 8), [
    { consumed: { index: '3', topic: 't', partition: 1, offset: '7' } },
    { corrupted: { topic: 't', partition: 1, offset: '8', detail: 'key is 2 byte(s), expected the 8-byte index' } },
  ]);
});

/** A consumer for the listener: commitSync and committed only. */
class ListenerConsumer {
  /** @param {{ commitError?: unknown, committedError?: unknown }} [options] */
  constructor({ commitError = null, committedError = null } = {}) {
    this.commitError = commitError;
    this.committedError = committedError;
    /** @type {string[]} */
    this.calls = [];
  }

  async commitSync() {
    this.calls.push('commitSync');
    if (this.commitError !== null) throw this.commitError;
  }

  /** @param {{ partitions: Iterable<TopicPartition> }} options */
  async committed({ partitions }) {
    this.calls.push('committed');
    if (this.committedError !== null) throw this.committedError;
    const out = new TopicPartitionMap();
    let first = true;
    for (const tp of partitions) {
      // The first partition has a committed offset, the others none.
      out.set(tp, first ? new OffsetAndMetadata(42n) : null);
      first = false;
    }
    return out;
  }
}

const P1 = new TopicPartition({ topic: 't', partition: 1 });
const P0 = new TopicPartition({ topic: 't', partition: 0 });

/**
 * The listener's events, without the time each callback started.
 *
 * @param {any[]} events
 */
function untimed(events) {
  return events.map((event) => {
    if (!event.rebalance) return event;
    assert.ok(BigInt(event.rebalance.observed_at_unix_nanos) > 0n);
    const { observed_at_unix_nanos: _, ...rebalance } = event.rebalance;
    return { rebalance };
  });
}

test('the listener reports each callback, sorted, and commits then reads back on a revoke', async () => {
  /** @type {any[]} */
  const events = [];
  const consumer = new ListenerConsumer();
  const listener = new ChaosRebalanceListener((/** @type {any} */ e) => events.push(e), consumer, true, errorToProto);
  listener.onPartitionsAssigned({ partitions: [P1, P0] });
  await listener.onPartitionsRevoked({ partitions: [P0, P1] });
  listener.onPartitionsLost({ partitions: [P1] });
  assert.deepEqual(consumer.calls, ['commitSync', 'committed']);
  assert.deepEqual(untimed(events), [
    {
      rebalance: {
        kind: 0,
        partitions: [
          { topic: 't', partition: 0 },
          { topic: 't', partition: 1 },
        ],
      },
    },
    {
      rebalance: {
        kind: 1,
        partitions: [
          { topic: 't', partition: 0 },
          { topic: 't', partition: 1 },
        ],
      },
    },
    { committed: { topic: 't', partition: 0, offset: '42' } },
    { rebalance: { kind: 2, partitions: [{ topic: 't', partition: 1 }] } },
  ]);
});

test('the listener reports a failed revoke commit and reads nothing back', async () => {
  /** @type {any[]} */
  const events = [];
  const consumer = new ListenerConsumer({ commitError: new KafkaError('commit failed') });
  const listener = new ChaosRebalanceListener((/** @type {any} */ e) => events.push(e), consumer, true, errorToProto);
  await listener.onPartitionsRevoked({ partitions: [P0] });
  assert.deepEqual(consumer.calls, ['commitSync']);
  assert.deepEqual(untimed(events).slice(1), [{ consumer_error: { op: 2, error: { code: -1, message: 'commit failed' } } }]);
});

test('the listener reports a failed read-back, and reads nothing back while closing or without checks', async () => {
  /** @type {any[]} */
  const events = [];
  const failing = new ChaosRebalanceListener(
    (/** @type {any} */ e) => events.push(e),
    new ListenerConsumer({ committedError: new KafkaError('fetch failed') }),
    true,
    errorToProto,
  );
  await failing.onPartitionsRevoked({ partitions: [P0] });
  assert.deepEqual(untimed(events).slice(1), [{ consumer_error: { op: 3, error: { code: -1, message: 'fetch failed' } } }]);

  for (const [checkCommits, closing] of [
    [true, true],
    [false, false],
  ]) {
    const consumer = new ListenerConsumer();
    const listener = new ChaosRebalanceListener(() => {}, consumer, checkCommits, errorToProto);
    listener.closing = closing;
    await listener.onPartitionsRevoked({ partitions: [P0] });
    assert.deepEqual(consumer.calls, ['commitSync']);
  }
});

test('the service needs the error translation', () => {
  // @ts-expect-error no errorToProto, which the constructor takes: it throws TypeError
  assert.throws(() => new ChaosWorkloadService({}), { name: 'TypeError', message: 'errorToProto must be a function' });
});

/**
 * Waits until `call` has ended, or fails after `ms`.
 *
 * @param {FakeCall} call
 * @param {number} ms
 * @returns {Promise<void>}
 */
function ended(call, ms) {
  if (call.ended) return Promise.resolve();
  return new Promise((/** @type {(value?: void) => void} */ resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('the stream did not end')), ms);
    call.once('ended', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

const UNREACHABLE = {
  'bootstrap.servers': '127.0.0.1:1',
  'max.block.ms': '200',
  'delivery.timeout.ms': '1000',
  'request.timeout.ms': '500',
};

test('a producer workload streams its records, a marker, its stats, then Finished', async () => {
  const service = new ChaosWorkloadService({ errorToProto });
  const handlers = service.handlers();
  const call = new FakeCall({ workload_id: 'p1', config: UNREACHABLE, topic: 'chaos-t', target_rps: 20, msg_size: 16 });
  handlers.RunProducer(call);
  assert.equal(call.metadataSent, true);
  // A second workload under the same id fails at once.
  const duplicate = new FakeCall({ workload_id: 'p1', config: UNREACHABLE, topic: 'chaos-t' });
  handlers.RunProducer(duplicate);
  assert.equal(duplicate.ended, true);
  assert.deepEqual(duplicate.events(), [{ failed: { error: { code: -3, message: "js server: workload_id 'p1' is already running" } } }]);

  await new Promise((resolve) => setTimeout(resolve, 600));
  assert.deepEqual(await unary(handlers.MarkWorkload, { workload_id: 'p1', marker: '7' }), { found: true });
  assert.deepEqual(await unary(handlers.StopWorkload, { workload_id: 'p1' }), {});
  await ended(call, 30_000);

  const events = call.events();
  const kinds = events.map((event) => Object.keys(event)[0]);
  assert.deepEqual(kinds.slice(-2), ['producer_stats', 'finished']);
  assert.ok(kinds.includes('marker'));
  const sentIndexes = events.flatMap((e) => (e.sent ? [e.sent.index] : []));
  assert.deepEqual(
    sentIndexes,
    sentIndexes.map((_, i) => i),
  );
  // No broker: every record sent fails, after its Sent, once.
  const failedIndexes = events.flatMap((e) => (e.send_failed ? [e.send_failed.index] : []));
  assert.deepEqual(
    [...failedIndexes].sort((a, b) => a - b),
    sentIndexes,
  );
  for (const index of sentIndexes) {
    const sentAt = events.findIndex((e) => e.sent && e.sent.index === index);
    const settledAt = events.findIndex((e) => e.send_failed && e.send_failed.index === index);
    assert.ok(sentAt < settledAt, `record ${index} settled before its Sent`);
  }
  const stats = events[events.length - 2].producer_stats;
  assert.ok(stats);
  assert.equal(stats.sent, sentIndexes.length);
  assert.ok(stats.elapsed_seconds > 0);
  // Gone once finished.
  assert.deepEqual(await unary(handlers.MarkWorkload, { workload_id: 'p1', marker: '8' }), { found: false });
});

test('a producer that cannot be built fails its workload', async () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  const call = new FakeCall({ workload_id: 'bad', config: { acks: 'not-a-number' }, topic: 't' });
  handlers.RunProducer(call);
  await ended(call, 30_000);
  const events = call.events();
  assert.equal(events.length, 1);
  assert.ok(events[0].failed, JSON.stringify(events));
});

test('a consumer workload against no broker polls until stopped, then commits, closes and finishes', async () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  const call = new FakeCall({
    workload_id: 'c1',
    config: {
      'bootstrap.servers': '127.0.0.1:1',
      'group.id': 'chaos-g',
      'group.protocol': 'consumer',
      'default.api.timeout.ms': '500',
      'request.timeout.ms': '500',
    },
    topics: ['chaos-t'],
    poll_timeout_ms: 50,
    commit_check_interval_ms: 0,
    msg_size: 8,
  });
  handlers.RunConsumer(call);
  assert.equal(call.metadataSent, true);
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.deepEqual(await unary(handlers.MarkWorkload, { workload_id: 'c1', marker: '3' }), { found: true });
  assert.deepEqual(await unary(handlers.StopWorkload, { workload_id: 'c1' }), {});
  await ended(call, 60_000);
  const kinds = call.events().map((event) => Object.keys(event)[0]);
  assert.ok(kinds.includes('marker'), kinds.join(','));
  assert.deepEqual(kinds.slice(-3), ['consumer_closing', 'consumer_closed', 'finished'], kinds.join(','));
  // Nothing was assigned, so nothing was consumed.
  assert.equal(kinds.includes('consumed'), false);
});

test('a consumer that cannot be built fails its workload', async () => {
  const handlers = new ChaosWorkloadService({ errorToProto }).handlers();
  const call = new FakeCall({
    workload_id: 'badc',
    config: { 'bootstrap.servers': '127.0.0.1:1', 'group.protocol': 'classic' },
    topics: ['t'],
  });
  handlers.RunConsumer(call);
  await ended(call, 30_000);
  const events = call.events();
  assert.equal(events.length, 1);
  assert.ok(events[0].failed, JSON.stringify(events));
});

test('stopAll stops and drains every running workload', async () => {
  const service = new ChaosWorkloadService({ errorToProto });
  const call = new FakeCall({ workload_id: 'p2', config: UNREACHABLE, topic: 'chaos-u', target_rps: 10, msg_size: 8 });
  service.handlers().RunProducer(call);
  await new Promise((resolve) => setTimeout(resolve, 100));
  await service.stopAll();
  await ended(call, 30_000);
  const last = call.events().at(-1);
  assert.ok(last);
  assert.equal(Object.keys(last)[0], 'finished');
});
