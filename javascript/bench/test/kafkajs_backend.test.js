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

// The KafkaJS backends: acks=0's completion on a socket flush, and their
// setup, which needs the baseline clients installed (baseline/package.json)
// and is skipped when they are not. No broker.

const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');

const { BASELINE_DIR, requireBaseline } = require('../baseline');
const consumer = require('../consumer_performance_test');
const txn = require('../transactional_producer_performance_test');

const skip = fs.existsSync(path.join(BASELINE_DIR, 'node_modules', 'kafkajs')) ? false : 'the baseline clients are not installed';

test('both KafkaJS consumers register the snappy, lz4 and zstd codecs, whatever the test compresses with', { skip }, () => {
  const { CompressionTypes, CompressionCodecs } = requireBaseline('kafkajs');
  const { Consumer, EosConsumer } = require('../backends/kafkajs');
  const types = ['Snappy', 'LZ4', 'ZSTD'];
  // KafkaJS's own entries, which throw KafkaJSNotImplemented.
  const unregistered = Object.fromEntries(types.map((t) => [t, CompressionCodecs[CompressionTypes[t]]]));
  for (const t of types) assert.throws(() => unregistered[t](), { name: 'KafkaJSNotImplemented' }, t);
  try {
    for (const make of [
      () => new Consumer(consumer.configFromEnv({ CLIENT_VERSION: 'kafkajs' })),
      () => new EosConsumer(txn.configFromEnv({ CLIENT_VERSION: 'kafkajs', TXN_MODE: 'eos', LIMIT_RPS: '100' })),
    ]) {
      for (const t of types) CompressionCodecs[CompressionTypes[t]] = unregistered[t];
      make();
      for (const t of types) {
        const codec = CompressionCodecs[CompressionTypes[t]]();
        assert.equal(typeof codec.decompress, 'function', t);
      }
    }
  } finally {
    for (const t of types) CompressionCodecs[CompressionTypes[t]] = unregistered[t];
  }
});

test("the KafkaJS producer reports its accumulator's allocation strategy: the test's, else full, none with USE_DEFAULTS", () => {
  const common = require('../performance_common');
  const { Producer } = require('../backends/kafkajs');
  // Enough of KafkaJS for an uncompressed producer's constructor.
  const kafkajs = { CompressionTypes: { None: 0 }, CompressionCodecs: {} };
  const strategy = (env) =>
    new Producer(common.producerContractFromEnv({ CLIENT_VERSION: 'kafkajs', ...env }), [], kafkajs).bufferMemoryAllocationStrategy;
  assert.equal(strategy({}), 'full');
  assert.equal(strategy({ BUFFER_MEMORY_ALLOCATION_STRATEGY: 'incremental' }), 'incremental');
  assert.equal(strategy({ BUFFER_MEMORY_ALLOCATION_STRATEGY: 'incremental', USE_DEFAULTS: 'True' }), null);
});

/**
 * A socket stand-in with Node's writable state.
 *
 * @param {number} writableLength the bytes Node holds
 * @param {boolean} writableNeedDrain whether Node will emit 'drain'
 * @returns {any} the stand-in
 */
function fakeSocket(writableLength, writableNeedDrain) {
  return Object.assign(new EventEmitter(), { writableLength, writableNeedDrain, destroyed: false });
}

test("socketFlushed: nothing to wait for on an empty socket; else 'drain', or a look every 1 ms below the high-water mark", async () => {
  const { socketFlushed } = require('../backends/kafkajs');
  assert.equal(socketFlushed(fakeSocket(0, false)), undefined);
  const full = fakeSocket(1 << 20, true);
  let flushed = false;
  const wait = socketFlushed(full).then(() => {
    flushed = true;
  });
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(flushed, false, 'not before the buffer empties');
  full.writableLength = 0;
  full.emit('drain');
  await wait;
  assert.equal(full.listenerCount('drain'), 0);
  const small = fakeSocket(100, false);
  const waitSmall = socketFlushed(small);
  setTimeout(() => {
    small.writableLength = 0;
  }, 3);
  await waitSmall;
});

const LOST = { message: 'the connection closed before Node had written its records' };

test('socketFlushed: a connection that closes first lost what Node held', async () => {
  const { socketFlushed } = require('../backends/kafkajs');
  for (const needDrain of [true, false]) {
    const closed = fakeSocket(100, needDrain);
    const wait = socketFlushed(closed);
    // Node empties a destroyed socket's buffer, so its length says nothing.
    Object.assign(closed, { destroyed: true, writableLength: 0 });
    closed.emit('close');
    await assert.rejects(wait, LOST);
    assert.equal(closed.listenerCount('drain') + closed.listenerCount('close'), 0);
  }
  await assert.rejects(socketFlushed(Object.assign(fakeSocket(0, false), { destroyed: true })), LOST);
});

test("SocketFlushes: an acks=0 drain waits for its own broker's sockets only", async () => {
  const { SocketFlushes } = require('../backends/kafkajs');
  const flushes = new SocketFlushes();
  const a = fakeSocket(1 << 20, true);
  const b = fakeSocket(1 << 20, true);
  flushes.byAddress.set('a:9092', new Set([a]));
  flushes.byAddress.set('b:9092', new Set([b]));
  flushes.addresses.set(1, 'a:9092');
  flushes.addresses.set(2, 'b:9092');
  let done = false;
  const wait = flushes.flushed(1).then(() => {
    done = true;
  });
  b.writableLength = 0;
  b.emit('drain');
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(done, false, "broker 2's flush does not complete broker 1's drain");
  a.writableLength = 0;
  a.emit('drain');
  await wait;
  // An unknown broker waits for every socket.
  a.writableLength = 10;
  a.writableNeedDrain = true;
  let all = false;
  const waitAll = flushes.flushed(3).then(() => {
    all = true;
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(all, false);
  a.writableLength = 0;
  a.emit('drain');
  await waitAll;
});

/**
 * Runs `body` with a connection of SocketFlushes that holds more than the
 * kernel's buffers take, as its peer reads nothing yet.
 *
 * @param {(parts: {socket: net.Socket, peer: net.Socket, wait: Promise<unknown>}) => Promise<void>} body the test,
 *   given both ends and the wait for the flush
 */
async function withUnreadBytes(body) {
  const { SocketFlushes } = require('../backends/kafkajs');
  let peer = null;
  const server = net.createServer({ pauseOnConnect: true }, (s) => {
    peer = s;
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  const flushes = new SocketFlushes();
  const socket = await new Promise((resolve) => {
    const s = flushes.factory()({ host: '127.0.0.1', port, ssl: null, onConnect: () => resolve(s) });
  });
  flushes.addresses.set(7, `127.0.0.1:${port}`);
  try {
    while (peer === null) await new Promise((resolve) => setImmediate(resolve));
    socket.on('error', () => {});
    socket.write(Buffer.alloc(64 * 1024 * 1024));
    await body({ socket, peer, wait: flushes.flushed(7) });
  } finally {
    socket.destroy();
    if (peer !== null) peer.destroy();
    await new Promise((resolve) => server.close(resolve));
  }
}

test('SocketFlushes: a real socket that the peer does not read waits, and completes once the peer reads', async () => {
  await withUnreadBytes(async ({ socket, peer, wait }) => {
    let done = false;
    wait.then(() => {
      done = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(done, false, 'Node still holds bytes the kernel could not take');
    peer.on('data', () => {});
    peer.resume();
    await wait;
    assert.equal(socket.writableLength, 0);
  });
});

test('SocketFlushes: a real connection the peer closes with bytes still in Node fails the wait', async () => {
  await withUnreadBytes(async ({ peer, wait }) => {
    peer.destroy();
    await assert.rejects(wait, LOST);
  });
});

test('an acks=0 record whose connection closed before Node had written it fails', async () => {
  const common = require('../performance_common');
  const { Producer } = require('../backends/kafkajs');
  const admin = {
    connect: async () => {},
    disconnect: async () => {},
    fetchTopicMetadata: async () => ({ topics: [{ partitions: [{ partitionId: 0, leader: 1 }] }] }),
    describeCluster: async () => ({ brokers: [{ nodeId: 1, host: 'a', port: 9092 }] }),
  };
  const kafkajs = {
    CompressionTypes: { None: 0 },
    CompressionCodecs: {},
    Partitioners: {},
    logLevel: { WARN: 2 },
    Kafka: class {
      admin() {
        return admin;
      }
      producer() {
        return { connect: async () => {}, disconnect: async () => {}, send: async () => [{ partition: 0, baseOffset: '-1' }] };
      }
    },
  };
  const c = common.producerContractFromEnv({ CLIENT_VERSION: 'kafkajs', ACKS: '0', LINGER_MS: '0' });
  const producer = new Producer(c, [[null, Buffer.alloc(16)]], kafkajs);
  await producer.connect();
  const socket = fakeSocket(100, true);
  producer.flushes.byAddress.set('a:9092', new Set([socket]));
  try {
    // KafkaJS has resolved its send() by then.
    const sent = producer.sendAndWait(0);
    while (socket.listenerCount('close') === 0) await new Promise((resolve) => setImmediate(resolve));
    socket.destroyed = true;
    socket.emit('close');
    await assert.rejects(sent, LOST);
  } finally {
    await producer.close();
  }
});

test('a KafkaJS consumer that joins its group again measures once what it reads again from its last commit', { skip }, async () => {
  const { Consumer } = require('../backends/kafkajs');
  for (const env of [{}, { POLL_SINGLE: 'True' }]) {
    const events = new EventEmitter();
    let handler = null;
    const stand = {
      events: { GROUP_JOIN: 'join', CRASH: 'crash' },
      on: (name, listener) => events.on(name, listener),
      connect: async () => {},
      disconnect: async () => {},
      subscribe: async () => {},
      commitOffsets: async () => {},
      run: async (h) => {
        handler = h;
      },
    };
    const backend = new Consumer(consumer.configFromEnv({ CLIENT_VERSION: 'kafkajs', ...env }));
    backend.kafkajs = {
      logLevel: { WARN: 2 },
      Kafka: class {
        consumer() {
          return stand;
        }
      },
    };
    const measured = [];
    const sink = {
      batch: () => {},
      record: (timestamp) => measured.push(timestamp),
      failed: (e) => {
        throw e;
      },
    };
    // Offsets `from` to `to` (excluded) of a partition; a record's timestamp names it.
    const read = async (partition, from, to) => {
      const messages = [];
      for (let o = from; o < to; o++) messages.push({ offset: String(o), timestamp: String(partition * 100 + o), key: null, value: null });
      if (handler.eachBatch !== undefined) await handler.eachBatch({ batch: { partition, messages } });
      else for (const message of messages) await handler.eachMessage({ partition, message });
    };
    const joined = () => events.emit('join', { payload: { memberAssignment: { t: [0, 1] } } });
    const counts = () => {
      const r = backend.extraResults();
      return [r.consumer_restarts, r.consumer_rejoins, r.records_read_again];
    };
    await backend.start(sink);
    assert.deepEqual(counts(), [0, 0, 0]);
    try {
      joined();
      await read(0, 0, 5);
      await read(1, 0, 3);
      assert.deepEqual(counts(), [0, 0, 0]);
      events.emit('crash', { payload: { restart: true, error: new Error('timed out') } });
      joined();
      // Partition 0 was committed at 2, partition 1 not yet.
      await read(0, 2, 4);
      await read(0, 4, 7);
      await read(1, 0, 3);
      await read(1, 3, 4);
      assert.deepEqual(measured, [0, 1, 2, 3, 4, 100, 101, 102, 5, 6, 103]);
      assert.deepEqual(counts(), [1, 1, 6]);
      // A lost session takes it back too, without a crash.
      joined();
      await read(0, 6, 8);
      assert.deepEqual([measured.at(-1), measured.length], [7, 12]);
      assert.deepEqual(counts(), [1, 2, 7]);
    } finally {
      await backend.close();
    }
  }
});

test("the KafkaJS lz4 codec writes LZ4 frames Java's reader accepts and reads them back", { skip }, async () => {
  const { CompressionTypes, CompressionCodecs } = requireBaseline('kafkajs');
  const { kafkajsCompression } = require('../baseline');
  const saved = CompressionCodecs[CompressionTypes.LZ4];
  try {
    assert.equal(kafkajsCompression(requireBaseline('kafkajs'), 'lz4'), CompressionTypes.LZ4);
    const codec = CompressionCodecs[CompressionTypes.LZ4]();
    const value = Buffer.concat([Buffer.alloc(100000, 7), Buffer.from(Array.from({ length: 100000 }, (_, i) => (i * 7919) % 251))]);
    const frame = await codec.compress({ buffer: value });
    // What org.apache.kafka.common.compress.Lz4BlockInputStream checks: the
    // magic; FLG version 1, independent blocks, reserved bits 0; BD a block
    // size of 64 KiB to 4 MiB, reserved bits 0.
    assert.equal(frame.readUInt32LE(0), 0x184d2204);
    assert.equal(frame[4] & 0xe3, 0x60);
    assert.equal(frame[5] & 0x8f, 0);
    const blockSize = (frame[5] >> 4) & 7;
    assert.ok(blockSize >= 4 && blockSize <= 7, `block size value ${blockSize}`);
    assert.ok((await codec.decompress(frame)).equals(value));
  } finally {
    CompressionCodecs[CompressionTypes.LZ4] = saved;
  }
});

test('the KafkaJS producer gives the event loop a turn every 100 sends', async () => {
  const common = require('../performance_common');
  const { Producer } = require('../backends/kafkajs');
  const kafkajs = { CompressionTypes: { None: 0 }, CompressionCodecs: {} };
  const producer = new Producer(common.producerContractFromEnv({ CLIENT_VERSION: 'kafkajs' }), [[null, Buffer.alloc(16)]], kafkajs);
  producer.accumulator = /** @type {any} */ ({ append: () => undefined });
  const turns = [];
  for (let i = 1; i <= 250; i++) {
    const turn = producer.send(0, 0, () => {});
    if (turn !== undefined) {
      turns.push(i);
      await turn;
    }
  }
  assert.deepEqual(turns, [100, 200]);
});

test('the KafkaJS transactional producer gives the event loop a turn every 100 records of a transaction', async () => {
  const { Transactional } = require('../backends/kafkajs');
  const transactional = Object.create(Transactional.prototype);
  transactional.messages = [[null, Buffer.alloc(16)]];
  transactional.producer = { transaction: async () => ({}) };
  const full = Promise.resolve();
  // The 150th append waits for buffer.memory, which is a turn already.
  let appended = 0;
  transactional.accumulator = { append: () => ((appended += 1) === 150 ? full : undefined) };
  await transactional.begin();
  const turns = [];
  for (let i = 1; i <= 250; i++) {
    const turn = transactional.send(0, null, null);
    if (turn !== undefined) {
      turns.push([i, turn === full]);
      await turn;
    }
  }
  assert.deepEqual(turns, [
    [100, false],
    [150, true],
    [200, false],
  ]);
  // Each transaction counts its own records.
  await transactional.begin();
  assert.equal(transactional.send(0, null, null), undefined);
  assert.equal(transactional.results.length, 1);
});

test("KafkaJS's sendOffsets is made again while the coordinator still writes the last transaction's markers", async (t) => {
  const { Transactional } = require('../backends/kafkajs');
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const refused = (type) => Object.assign(new Error(type), { type, retriable: true });
  const answers = [];
  const sent = [];
  const transactional = Object.create(Transactional.prototype);
  transactional.txn = {
    sendOffsets: async (request) => {
      sent.push(request);
      const answer = answers.shift();
      if (answer !== undefined) throw answer;
    },
  };
  const settle = () => new Promise((resolve) => setImmediate(resolve));
  const offsets = [{ topic: 'source', partitions: [] }];

  // Refused twice: made again after 100 ms, then 200 ms, as KafkaJS's own retries.
  answers.push(refused('CONCURRENT_TRANSACTIONS'), refused('CONCURRENT_TRANSACTIONS'));
  const done = transactional.sendOffsets(offsets, { groupId: 'g' });
  await settle();
  assert.equal(sent.length, 1);
  t.mock.timers.tick(99);
  await settle();
  assert.equal(sent.length, 1);
  t.mock.timers.tick(1);
  await settle();
  assert.equal(sent.length, 2);
  t.mock.timers.tick(200);
  await done;
  assert.deepEqual(sent, Array(3).fill({ consumerGroupId: 'g', topics: offsets }));

  // Any other error is the caller's, at once.
  sent.length = 0;
  answers.push(refused('NOT_COORDINATOR_FOR_GROUP'));
  await assert.rejects(transactional.sendOffsets(offsets, { groupId: 'g' }), { message: 'NOT_COORDINATOR_FOR_GROUP' });
  assert.equal(sent.length, 1);
});
