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

// The Java accumulator the KafkaJS backends put in front of KafkaJS, driven
// with a fake send(): batching, linger.ms, the per-leader drains,
// max.request.size, the in-flight limit, buffer.memory, flush and the
// partitioner. No broker, no KafkaJS.

const test = require('node:test');
const assert = require('node:assert/strict');

const common = require('../performance_common');
const { KafkajsAccumulator, murmur2, toPositive, BATCH_OVERHEAD, RECORD_OVERHEAD } = require('../backends/kafkajs_accumulator');

const tick = () => new Promise((resolve) => setImmediate(resolve));

/**
 * An accumulator over a fake send(): `sends` holds each drain's messages and
 * its resolve / reject; `done` each completion.
 *
 * @param {object} overrides the settings changed
 * @returns {{acc: KafkajsAccumulator, sends: any[], done: any[]}} the parts
 */
function accumulator(overrides = {}) {
  const sends = [];
  const done = [];
  const acc = new KafkajsAccumulator({
    topic: 't',
    numPartitions: 1,
    batchSize: 1024 * 1024,
    lingerMs: 5,
    maxRequestSize: 8 * 1024 * 1024,
    bufferMemory: 32 * 1024 * 1024,
    allocationStrategy: 'full',
    maxInFlight: 5,
    send: (messages) =>
      new Promise((resolve, reject) => {
        sends.push({ messages, resolve, reject });
      }),
    onComplete: (start, metadata, error) => done.push({ start, metadata, error }),
    ...overrides,
  });
  return { acc, sends, done };
}

/**
 * Acknowledges a drain as KafkaJS does: one RecordMetadata per partition.
 *
 * @param {{messages: any[], resolve: (v: any) => void}} send the drain
 * @param {Record<number, number>} baseOffsets each partition's base offset
 */
function ack(send, baseOffsets = {}) {
  const partitions = [...new Set(send.messages.map((m) => m.partition))];
  send.resolve(partitions.map((p) => ({ topicName: 't', partition: p, errorCode: 0, baseOffset: String(baseOffsets[p] || 0) })));
}

/**
 * A key murmur2 puts in `partition` of `numPartitions`.
 *
 * @param {number} partition the partition
 * @param {number} numPartitions the topic's partitions
 * @returns {Buffer} the key
 */
function keyFor(partition, numPartitions) {
  for (let i = 0; ; i++) {
    const key = Buffer.from(`k${i}`);
    if (toPositive(murmur2(key)) % numPartitions === partition) return key;
  }
}

/**
 * A random source returning `values` in turn.
 *
 * @param {number[]} values the values
 * @returns {() => number} the source
 */
function scripted(values) {
  let i = 0;
  return () => values[i++ % values.length];
}

/**
 * The partitions a drain carries.
 *
 * @param {{messages: any[]}} send the drain
 * @returns {number[]} its partitions, sorted
 */
function partitionsOf(send) {
  return [...new Set(send.messages.map((m) => m.partition))].sort((a, b) => a - b);
}

test('murmur2 is Java Utils.murmur2 (UtilsTest.testMurmur2 vectors)', () => {
  const cases = [
    ['21', -973932308],
    ['foobar', -790332482],
    ['a-little-bit-long-string', -985981536],
    ['a-little-bit-longer-string', -1486304829],
    ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
    ['abc', 479470107],
  ];
  for (const [s, h] of cases) assert.equal(murmur2(Buffer.from(s)), h, s);
  assert.equal(toPositive(-1), 0x7fffffff);
});

test('records wait for linger.ms, then go in one send per drain, each with its offset', async () => {
  const { acc, sends, done } = accumulator({ lingerMs: 20 });
  const [msg] = common.generateMessages(0, 100, 1);
  for (let i = 0; i < 5; i++) assert.equal(acc.append(null, msg[1], i), undefined);
  await tick();
  assert.equal(sends.length, 0, 'not before linger.ms');
  await common.sleep(40);
  assert.equal(sends.length, 1);
  assert.equal(sends[0].messages.length, 5);
  assert.ok(sends[0].messages.every((m) => m.partition === 0 && m.key === null));
  ack(sends[0], { 0: 40 });
  await tick();
  assert.deepEqual(
    done.map((d) => [d.start, d.metadata.offset]),
    [
      [0, 40],
      [1, 41],
      [2, 42],
      [3, 43],
      [4, 44],
    ],
  );
  assert.ok(done.every((d) => d.error === null && d.metadata.topic === 't' && d.metadata.partition === 0));
  assert.equal(acc.requests, 1);
  acc.close();
});

test('a full batch goes at once, without waiting for linger.ms; max.request.size splits a drain', async () => {
  // 1 KiB batches of 229-byte records (8 + 200 + 21): 4 per batch.
  const { acc, sends } = accumulator({ numPartitions: 4, batchSize: 1024, lingerMs: 10000, maxRequestSize: 1024 });
  const msgs = common.generateMessages(8, 200, 64);
  for (const [key, value] of msgs) acc.append(key, value, 0);
  await tick();
  assert.ok(sends.length > 0, 'full batches are sent at once');
  assert.ok(sends.length <= 5, 'no more than max.in.flight sends outstanding');
  for (const s of sends) {
    const bytes = s.messages.reduce((a, m) => a + m.value.length + m.key.length + 21, 61);
    assert.ok(bytes <= 1024 + 61, `a request of ${bytes} bytes`);
    for (const m of s.messages) assert.equal(m.partition, toPositive(murmur2(m.key)) % 4);
  }
  acc.close();
});

test('at most max.in.flight sends are outstanding to a leader; an acknowledgement lets the next one go', async () => {
  const { acc, sends } = accumulator({ batchSize: 1024, lingerMs: 0, maxInFlight: 2, maxRequestSize: 1024 });
  const [[, value]] = common.generateMessages(0, 1000, 1);
  for (let i = 0; i < 6; i++) acc.append(null, value, i);
  await common.sleep(5);
  assert.equal(sends.length, 2);
  ack(sends[0]);
  await common.sleep(5);
  assert.equal(sends.length, 3);
  acc.close();
});

test('buffer.memory: an append that does not fit waits; the next drain takes every batch, and the release lets it in', async () => {
  // 1 MiB of buffer, 512 KiB batches: two open batches at most. The sticky
  // partition goes 0, 1, 0.
  const { acc, sends } = accumulator({
    numPartitions: 2,
    batchSize: 512 * 1024,
    bufferMemory: 1024 * 1024,
    lingerMs: 80,
    random: scripted([0, 0.5]),
  });
  const [[, value]] = common.generateMessages(0, 400 * 1024, 1);
  // Each 400 KiB record moves the sticky partition on.
  assert.equal(acc.append(null, value, 0), undefined);
  await common.sleep(40);
  acc.stickyBytes = Infinity;
  assert.equal(acc.append(null, value, 1), undefined);
  acc.stickyBytes = Infinity;
  const waiting = acc.append(null, value, 2);
  assert.ok(waiting instanceof Promise, 'the third batch waits for memory');
  await tick();
  assert.equal(sends.length, 0, "the wait does not start a drain, as it does not wake Java's sender");
  // Partition 0's linger.ms ends at 80 ms, partition 1's at 120: while the
  // append waits, that drain takes both.
  await common.sleep(60);
  assert.equal(sends.length, 1);
  assert.deepEqual(partitionsOf(sends[0]), [0, 1]);
  assert.equal(acc.memoryWaits, 1);
  ack(sends[0]);
  await waiting;
  assert.equal(acc.queued(), 1);
  acc.close();
});

test('incremental strategy reserves 16 KiB chunks as a batch grows (KIP-1332)', () => {
  const { acc } = accumulator({ allocationStrategy: 'incremental', lingerMs: 10000 });
  assert.equal(acc.reservationFor(100), 16384);
  assert.equal(acc.reservationFor(16385), 32768);
  const full = accumulator({ lingerMs: 10000 }).acc;
  assert.equal(full.reservationFor(100), 1024 * 1024);
  assert.equal(full.reservationFor(2 * 1024 * 1024), 2 * 1024 * 1024);
  acc.close();
  full.close();
});

test("a record larger than buffer.memory is refused with Java's message", () => {
  const { acc } = accumulator({ bufferMemory: 1000, batchSize: 100 });
  assert.throws(() => acc.append(null, Buffer.alloc(2000), 0), {
    message:
      'The message is 2082 bytes when serialized which is larger than the total memory buffer you have configured with the ' +
      'buffer.memory configuration.',
  });
  acc.close();
});

test('a tombstone goes out with its null value, which takes no bytes', async () => {
  const { acc, sends, done } = accumulator({ lingerMs: 0 });
  const key = Buffer.from('k');
  acc.append(key, null, 0);
  assert.equal(acc.deques[0][0].bytes, BATCH_OVERHEAD + key.length + RECORD_OVERHEAD);
  while (sends.length === 0) await tick();
  assert.deepEqual(sends[0].messages, [{ partition: 0, key, value: null }]);
  ack(sends[0]);
  await tick();
  assert.equal(done[0].error, null);
});

test('flush makes every batch ready and resolves once all are acknowledged; a failure completes with the error', async () => {
  const { acc, sends, done } = accumulator({ lingerMs: 10000 });
  for (let i = 0; i < 3; i++) acc.append(null, Buffer.from('v'), i);
  let flushed = false;
  const f = acc.flush().then(() => {
    flushed = true;
  });
  await tick();
  assert.equal(sends.length, 1);
  assert.equal(flushed, false);
  sends[0].reject(new Error('broker down'));
  await f;
  assert.equal(flushed, true);
  assert.deepEqual(
    done.map((d) => d.error.message),
    ['broker down', 'broker down', 'broker down'],
  );
  acc.close();
});

test('null keys stick to a partition until twice batch.size while its last batch is open (KIP-794)', () => {
  let seed = 7;
  const random = () => {
    seed = (seed * 1103515245 + 12345) % 2147483648;
    return seed / 2147483648;
  };
  const { acc } = accumulator({ numPartitions: 8, batchSize: 4096, lingerMs: 10000, random });
  const [[, value]] = common.generateMessages(0, 1000, 1);
  const switches = [];
  for (let i = 0; i < 40; i++) {
    const before = acc.sticky;
    const bytes = acc.stickyBytes;
    acc.append(null, value, i);
    if (acc.stickyBytes < bytes || before < 0) switches.push(i);
  }
  // 1,021-byte records, three to a 4 KiB batch: a batch never fills (the
  // fourth record opens the next one), so the partition switches only once
  // 8 KiB went to it, after 9 records (3 batches), where switching at 4 KiB
  // would leave a one-record batch behind every run.
  assert.deepEqual(switches, [0, 9, 18, 27, 36]);
  acc.close();
});

test('the sticky partition switches at batch.size once its batches are drained', async () => {
  const { acc, sends } = accumulator({ numPartitions: 8, batchSize: 4096, lingerMs: 10000, random: scripted([0, 0.5]) });
  const [[, value]] = common.generateMessages(0, 1000, 1);
  for (let i = 0; i < 5; i++) acc.append(null, value, i);
  assert.equal(acc.sticky, 0);
  const flushed = acc.flush();
  await tick();
  for (const s of sends) ack(s);
  await flushed;
  assert.equal(acc.queued(), 0);
  // 5,105 bytes went to partition 0, and its deque is empty: the next record
  // moves on.
  acc.append(null, value, 5);
  assert.equal(acc.sticky, 4);
  acc.close();
});

test('each leader is drained into its own send(), with max.in.flight counted per leader', async () => {
  // Partitions 0 and 2 on broker 1, 1 and 3 on broker 2.
  const { acc, sends } = accumulator({ numPartitions: 4, leaders: [1, 2, 1, 2], batchSize: 1024, lingerMs: 10000, maxInFlight: 1 });
  const [[, value]] = common.generateMessages(0, 1000, 1);
  // Each 1,021-byte record fills a batch, which is ready at once.
  acc.append(keyFor(0, 4), value, 'p0');
  acc.append(keyFor(1, 4), value, 'p1');
  await tick();
  assert.deepEqual(sends.map(partitionsOf), [[0], [1]], 'one send per leader');
  acc.append(keyFor(2, 4), value, 'p2');
  acc.append(keyFor(3, 4), value, 'p3');
  await tick();
  assert.equal(sends.length, 2, 'each leader has its one send outstanding');
  ack(sends[0]);
  await tick();
  assert.deepEqual(sends.map(partitionsOf), [[0], [1], [2]], "broker 1's acknowledgement frees broker 1 only");
  ack(sends[1]);
  await tick();
  assert.deepEqual(sends.map(partitionsOf), [[0], [1], [2], [3]]);
  acc.close();
});

test("a ready leader's drain takes the first batch of each of its partitions, ready or not", async () => {
  // Partitions 0 and 1 on broker 1, 2 on broker 2.
  const { acc, sends } = accumulator({ numPartitions: 3, leaders: [1, 1, 2], batchSize: 1024, lingerMs: 10000 });
  acc.append(keyFor(1, 3), Buffer.from('lingering'), 'p1');
  acc.append(keyFor(2, 3), Buffer.from('lingering'), 'p2');
  await tick();
  assert.equal(sends.length, 0, 'nothing is ready yet');
  const [[, value]] = common.generateMessages(0, 1000, 1);
  acc.append(keyFor(0, 3), value, 'p0');
  await tick();
  assert.equal(sends.length, 1);
  assert.deepEqual(partitionsOf(sends[0]), [0, 1], "partition 1's batch goes with broker 1's ready one");
  assert.equal(acc.queued(), 1, "broker 2's batch waits for its own linger.ms");
  acc.close();
});

test('the next drain of a leader starts where its last one stopped (Java drainIndex)', async () => {
  // One batch per request, one request in flight.
  const { acc, sends } = accumulator({ numPartitions: 3, batchSize: 1024, maxRequestSize: 1100, lingerMs: 10000, maxInFlight: 1 });
  const [[, value]] = common.generateMessages(0, 1000, 1);
  acc.append(keyFor(0, 3), value, 'a');
  acc.append(keyFor(1, 3), value, 'b');
  acc.append(keyFor(2, 3), value, 'c');
  acc.append(keyFor(0, 3), value, 'd');
  for (let i = 0; i < 4; i++) {
    await tick();
    ack(sends[i]);
  }
  await tick();
  // The first drain visited 0, 1 and 2 and so starts the second at 2; the
  // second stopped at 0 (max.request.size), where the third starts; the
  // third stopped at 1.
  assert.deepEqual(
    sends.map((s) => s.messages.length === 1 && partitionsOf(s)[0]),
    [0, 2, 0, 1],
  );
  acc.close();
});

test('the leaders must cover every partition', () => {
  assert.throws(() => accumulator({ numPartitions: 3, leaders: [1, 2] }), { message: '2 leaders for 3 partitions' });
});
