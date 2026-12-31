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

// The callback API's backends (CLIENT_VERSION=2-callback), over a stand-in for
// the client (LIBRDKAFKA_JS_DIR), so without the baseline or a broker.

const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');

const common = require('../performance_common');
const consumerTest = require('../consumer_performance_test');
const txn = require('../transactional_producer_performance_test');

/** librdkafka's refusal of a record its queue has no room for. */
const queueFull = () => Object.assign(new Error('Local: Queue full'), { code: -184 });

/**
 * What a stand-in client does other than work.
 *
 * @typedef {object} Behaviour
 * @property {number} [refusals] a producer's full queue refuses its first records, this many
 * @property {boolean} [undelivered] the delivery reports are kept back
 * @property {boolean} [flushFails] a flush fails
 * @property {Record<string, number>} [failures] the calls that fail the first time or times, and how often
 * @property {string[]} [unanswered] the calls that never answer
 */

/**
 * A stand-in for the package's callback API. Its clients keep their calls in
 * `calls`, and call back on a later turn, as the package's do.
 *
 * @param {Behaviour} behaviour what its clients do
 * @returns {any} the package, with `calls`, and the clients made in `producers` and `consumers`
 */
function standIn(behaviour) {
  const calls = [];
  const kafka = { calls, producers: [], consumers: [], KafkaJS: {}, librdkafkaVersion: '0.0.0' };
  const failures = { ...behaviour.failures };
  const called = (name, error = null) =>
    function (...args) {
      calls.push(name);
      const callback = args.pop();
      if (behaviour.unanswered?.includes(name)) return this;
      const fails = failures[name] > 0;
      if (fails) failures[name] -= 1;
      setImmediate(() => callback(fails ? new Error(`${name} failed`) : error));
      return this;
    };
  kafka.Producer = class extends EventEmitter {
    constructor(config) {
      super();
      this.config = config;
      this.sent = [];
      kafka.producers.push(this);
    }

    setPollInBackground(set) {
      calls.push(`setPollInBackground(${set})`);
    }

    produce(topic, partition, value, key, timestamp, opaque) {
      if (behaviour.refusals > 0) {
        behaviour.refusals -= 1;
        calls.push('refused');
        throw queueFull();
      }
      calls.push('produce');
      const n = this.sent.push({ topic, partition, value, key, timestamp, opaque }) - 1;
      if (behaviour.undelivered !== true) setImmediate(() => this.report(n));
    }

    /** The delivery report of the `n`th record sent, a failed one with `error`. */
    report(n, error = null) {
      const { topic, key, opaque } = this.sent[n];
      this.emit('delivery-report', error, { topic, partition: 0, offset: n, key, opaque, size: 1 });
    }
  };
  const flushError = behaviour.flushFails === true ? new Error('Local: Timed out') : null;
  Object.assign(kafka.Producer.prototype, {
    connect: called('connect'),
    flush: called('flush', flushError),
    initTransactions: called('initTransactions'),
    beginTransaction: called('beginTransaction'),
    sendOffsetsToTransaction: called('sendOffsetsToTransaction'),
    commitTransaction: called('commitTransaction'),
    abortTransaction: called('abortTransaction'),
    disconnect: called('disconnect'),
  });
  kafka.KafkaConsumer = class extends EventEmitter {
    constructor(config, topicConfig) {
      super();
      // Topic settings of its own, even empty, take the place of those in `config`.
      const { 'auto.offset.reset': reset, ...others } = config;
      this.startsAt = topicConfig === undefined ? reset : (topicConfig['auto.offset.reset'] ?? 'latest');
      this.config = others;
      this.reads = [];
      this.seeks = [];
      kafka.consumers.push(this);
    }

    subscribe(topics) {
      this.subscribed = topics;
    }

    assignments() {
      return [{ topic: 't', partition: 0 }];
    }

    pause(topicPartitions) {
      calls.push(`pause(${topicPartitions.map((tp) => `${tp.topic}-${tp.partition}`)})`);
    }

    setDefaultConsumeTimeout(timeoutMs) {
      this.consumeTimeoutMs = timeoutMs;
    }

    /** consume(n, cb) reads a batch, consume(cb) flows: the test answers either. */
    consume(...args) {
      this.reads.push(args);
    }

    seek(topicPartition, timeoutMs, callback) {
      this.seeks.push(topicPartition);
      const fails = failures.seek > 0;
      if (fails) failures.seek -= 1;
      setImmediate(() => callback(fails ? new Error('Local: Timed out') : undefined));
    }
  };
  Object.assign(kafka.KafkaConsumer.prototype, { connect: called('connect'), disconnect: called('disconnect') });
  return kafka;
}

/**
 * Runs `body` with a stand-in client.
 *
 * @param {Behaviour} behaviour what its clients do
 * @param {(backends: any, kafka: any) => Promise<void>} body the test
 */
async function withStandIn(behaviour, body) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'librdkafka-callback-stand-in-'));
  fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ version: '0.0.0', main: 'index.js' }));
  fs.writeFileSync(path.join(dir, 'index.js'), 'module.exports = globalThis.librdkafkaCallbackStandIn;\n');
  const saved = process.env.LIBRDKAFKA_JS_DIR;
  process.env.LIBRDKAFKA_JS_DIR = dir;
  const kafka = standIn(behaviour);
  globalThis.librdkafkaCallbackStandIn = kafka;
  try {
    await body(require('../backends/librdkafka_callback'), kafka);
  } finally {
    delete globalThis.librdkafkaCallbackStandIn;
    if (saved === undefined) delete process.env.LIBRDKAFKA_JS_DIR;
    else process.env.LIBRDKAFKA_JS_DIR = saved;
    fs.rmSync(dir, { recursive: true });
  }
}

/** A few turns of the event loop: what the stand-in had put off has run. */
const settle = () => common.sleep(10);

/**
 * What `body` writes to the error log.
 *
 * @param {() => Promise<void>} body the code
 * @returns {Promise<string[]>} its lines
 */
async function logged(body) {
  const lines = [];
  const { error } = console;
  console.error = (line) => lines.push(line);
  try {
    await body();
  } finally {
    console.error = error;
  }
  return lines;
}

/**
 * A record as the callback API hands it over.
 *
 * @param {number} partition its partition
 * @param {number} offset its offset
 * @returns {any} the message
 */
const message = (partition, offset) => ({
  topic: 't',
  partition,
  offset,
  key: null,
  value: Buffer.alloc(8),
  timestamp: 1000 + offset,
  size: 8,
});

test('both librdkafka arms run on the same settings', async () => {
  await withStandIn({}, async (callback) => {
    const kafkaJSApi = require('../backends/librdkafka');
    const env = {
      VALUE_SIZE: '1024',
      BUFFER_MEMORY: '32',
      MAX_IN_FLIGHT: '5',
      FETCH_MIN_BYTES: '1',
      LIMIT_RPS: '100',
      TXN_MODE: 'eos',
      GROUP_ID: 'g',
    };
    const producer = common.producerContractFromEnv(env);
    assert.deepEqual(new callback.Producer(producer, []).effectiveConfig(), new kafkaJSApi.Producer(producer, []).effectiveConfig());
    const transactional = txn.configFromEnv(env);
    assert.deepEqual(
      new callback.Transactional(transactional, [], 'id').effectiveConfig(),
      new kafkaJSApi.Transactional(transactional, [], 'id').effectiveConfig(),
    );
    // The batch size is a setting of the KafkaJS API alone: the callback API takes it with each read.
    const { 'js.consumer.max.batch.size': batch, ...rest } = new kafkaJSApi.EosConsumer(transactional).config;
    assert.equal(batch, transactional.recordsPerTransaction);
    assert.deepEqual(new callback.EosConsumer(transactional).config, rest);
    const consumer = consumerTest.configFromEnv(env);
    const {
      'js.consumer.max.batch.size': _batch,
      'harness.read': kafkaJSRead,
      ...settings
    } = new kafkaJSApi.Consumer(consumer).effectiveConfig();
    const { 'harness.read': callbackRead, ...same } = new callback.Consumer(consumer).effectiveConfig();
    assert.deepEqual(same, settings);
    assert.equal(kafkaJSRead, 'eachBatch');
    assert.equal(callbackRead, 'consume(2500, cb)');
  });
});

test('the callback producer has its delivery reports polled in the background, and gives the event loop a turn every 50 sends', async () => {
  await withStandIn({ undelivered: true }, async ({ Producer }, kafka) => {
    const producer = new Producer(common.producerContractFromEnv({ VALUE_SIZE: '1024' }), [[null, Buffer.alloc(1024)]]);
    assert.match(producer.label, /callback API$/);
    await producer.connect();
    assert.deepEqual(kafka.calls, ['connect', 'setPollInBackground(true)']);
    assert.equal(kafka.producers[0].config.dr_cb, true);
    const turns = [];
    for (let i = 1; i <= 120; i++) {
      const turn = producer.send(0, 0, () => {});
      if (turn !== undefined) {
        turns.push(i);
        await turn;
      }
    }
    assert.deepEqual(turns, [50, 100]);
  });
});

test('a connect that fails is tried again on a fresh client, up to six times', async () => {
  for (const [failures, clients] of [
    [{ connect: 2 }, 3],
    [{ connect: 1, initTransactions: 1 }, 3],
  ]) {
    await withStandIn({ failures }, async ({ Transactional }, kafka) => {
      const t = new Transactional(txn.configFromEnv({ TOPIC_NAME: 't' }), [[null, Buffer.alloc(1)]], 'id');
      const lines = await logged(() => t.init());
      assert.equal(kafka.producers.length, clients);
      assert.match(lines[0], /^librdkafka: connecting failed \(attempt 1 of 6\): connect failed$/);
      assert.equal(lines.length, clients - 1);
      // The one that connected is the one in use.
      await t.begin();
      t.send(0, null, null);
      assert.deepEqual(
        kafka.producers.map((p) => p.sent.length),
        [...Array(clients - 1).fill(0), 1],
      );
    });
  }
  await withStandIn({ failures: { connect: 1 } }, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    await logged(() => backend.start(keeping()));
    assert.equal(kafka.consumers.length, 2);
    assert.deepEqual(kafka.consumers[1].subscribed, ['t']);
  });
});

test('a connect that keeps failing fails with its error', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  await withStandIn({ failures: { connect: 9 } }, async ({ Producer }, kafka) => {
    const producer = new Producer(common.producerContractFromEnv({}), [[null, Buffer.alloc(1)]]);
    await logged(async () => {
      const connected = producer.connect();
      const waits = setInterval(() => t.mock.timers.tick(10000), 1);
      await assert.rejects(connected, /^Error: connect failed$/);
      clearInterval(waits);
    });
    assert.equal(kafka.producers.length, 6);
  });
});

test("what a client reports outside its calls is logged, librdkafka's own lines included", async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    await backend.start(keeping());
    const [client] = kafka.consumers;
    const lines = await logged(async () => {
      client.emit('event.error', new Error('broker transport failure'));
      client.emit('event.log', { severity: 4, fac: 'SESSTMOUT', message: 'Consumer group session timed out' });
      client.emit('warning', new Error('Broker: Unknown topic or partition'));
      for (let i = 0; i < 100; i++) client.emit('event.error', new Error('again'));
    });
    assert.deepEqual(lines.slice(0, 3), [
      'librdkafka: error: broker transport failure',
      'librdkafka: SESSTMOUT: Consumer group session timed out',
      'librdkafka: warning: Broker: Unknown topic or partition',
    ]);
    assert.equal(lines.length, 103);
  });
});

test('a disconnect() that never answers does not hold the run', async (t) => {
  await withStandIn({ unanswered: ['disconnect'] }, async ({ Producer, Consumer, EosConsumer }) => {
    const producer = new Producer(common.producerContractFromEnv({}), [[null, Buffer.alloc(1)]]);
    await producer.connect();
    const consumer = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    await consumer.start(keeping());
    const eos = new EosConsumer(txn.configFromEnv({ TXN_MODE: 'eos', LIMIT_RPS: '100' }));
    await eos.start();
    t.mock.timers.enable({ apis: ['setTimeout'] });
    for (const client of [producer, consumer, eos]) {
      const closed = client.close();
      setImmediate(() => t.mock.timers.tick(30000));
      await assert.rejects(closed, /^Error: no answer to disconnect\(\) in 30 s$/);
    }
  });
});

test('a transactional call librdkafka never answers fails: 30 s after its own limit', async (t) => {
  await withStandIn({ unanswered: ['sendOffsetsToTransaction', 'commitTransaction'] }, async ({ Transactional }) => {
    const producer = new Transactional(txn.configFromEnv({ TOPIC_NAME: 't' }), [[null, Buffer.alloc(1)]], 'id');
    await producer.init();
    await producer.begin();
    t.mock.timers.enable({ apis: ['setTimeout'] });
    for (const [method, send] of [
      ['sendOffsetsToTransaction', () => producer.sendOffsets([], { consumer: null })],
      ['commitTransaction', () => producer.commit()],
    ]) {
      const sent = send();
      setImmediate(() => t.mock.timers.tick(35000));
      await assert.rejects(sent, new RegExp(`^Error: no answer to ${method}\\(\\) in 35 s$`));
    }
  });
});

test("a record's delivery report completes it, once, with its report or its error", async () => {
  await withStandIn({ undelivered: true }, async ({ Producer }, kafka) => {
    const key = Buffer.from('k');
    const value = Buffer.from('v');
    const producer = new Producer(common.producerContractFromEnv({ TOPIC_NAME: 't' }), [[key, value]]);
    await producer.connect();
    const completed = [];
    producer.send(0, 7, (...args) => completed.push(args));
    producer.send(0, 8, (...args) => completed.push(args));
    assert.equal(producer.outstanding, 2);
    const [client] = kafka.producers;
    const { opaque: _opaque, ...record } = client.sent[0];
    // No partition and no timestamp: librdkafka picks both.
    assert.deepEqual(record, { topic: 't', partition: null, value, key, timestamp: null });
    client.report(0);
    const failure = new Error('Local: Message timed out');
    client.report(1, failure);
    assert.equal(producer.outstanding, 0);
    const [[report, none, start], failed] = completed;
    assert.deepEqual([report.offset, none, start], [0, null, 7]);
    assert.deepEqual(failed, [null, failure, 8]);
    assert.equal(producer.verify(report), true);
    assert.equal(producer.verify({ ...report, topic: 'other' }), false);
    assert.equal(producer.verify({ ...report, offset: -1001 }), false);
  });
});

test('a record that a full queue refuses is sent again until the queue takes it, and completes once', async () => {
  await withStandIn({ refusals: 2 }, async ({ Producer }, kafka) => {
    const producer = new Producer(common.producerContractFromEnv({ TOPIC_NAME: 't' }), [[null, Buffer.alloc(1)]]);
    await producer.connect();
    const report = await producer.sendAndWait(0);
    assert.equal(report.offset, 0);
    assert.deepEqual(kafka.calls.slice(2), ['refused', 'refused', 'produce']);
    assert.deepEqual(producer.extraResults(), { queue_full_retries: 2, buffer_memory_waits: 0 });
    // Two sent in one turn complete each with its own report.
    const reports = await Promise.all([producer.sendAndWait(0), producer.sendAndWait(0)]);
    assert.deepEqual(
      reports.map((r) => r.offset),
      [1, 2],
    );
    await producer.flush();
    await producer.close();
    assert.deepEqual(kafka.calls.slice(-2), ['flush', 'disconnect']);
  });
});

/**
 * A harness that keeps what a consumer hands it.
 *
 * @returns {any} the sink, with `records` (each the timestamp and the bytes), `batches` and `failures`
 */
function keeping() {
  const kept = { records: [], batches: 0, failures: [] };
  return {
    ...kept,
    batch() {
      this.batches += 1;
    },
    record(timestampMs, bytes) {
      this.records.push([timestampMs, bytes]);
    },
    failed(e) {
      this.failures.push(e);
    },
  };
}

test('the callback consumer reads batches, the next one once a batch is handled', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    assert.equal(backend.isAssigned(), false);
    const sink = keeping();
    await backend.start(sink);
    const [client] = kafka.consumers;
    assert.deepEqual(client.subscribed, ['t']);
    assert.equal(backend.isAssigned(), true);
    assert.deepEqual(
      client.reads.map(([n]) => n),
      [500],
    );
    client.reads[0][1](null, [message(0, 5), message(1, 6)]);
    // An empty read, after the consume timeout, is no batch.
    client.reads[1][1](null, []);
    assert.equal(client.reads.length, 3);
    assert.deepEqual(sink.records, [
      [1005, 8],
      [1006, 8],
    ]);
    assert.equal(sink.batches, 1);
    // A read that fails is logged and made again, as the KafkaJS API does.
    const lines = await logged(async () => {
      client.reads[2][1](new Error('Broker: Request timed out'));
      assert.equal(client.reads.length, 3);
      await common.sleep(150);
    });
    assert.deepEqual(lines, ['librdkafka: a read failed, reading on: Broker: Request timed out']);
    assert.equal(client.reads.length, 4);
    client.reads[3][1](null, [message(1, 7)]);
    assert.equal(sink.records.length, 3);
    // A fatal error ends the run.
    const fatal = Object.assign(new Error('Local: Fatal error'), { isFatal: true });
    client.reads[4][1](fatal);
    assert.deepEqual(sink.failures, [fatal]);
    assert.equal(client.reads.length, 5);
    await backend.close();
    assert.equal(backend.isAssigned(), false);
  });
});

test('a read is not made again after a close', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    await backend.start(keeping());
    const [client] = kafka.consumers;
    await logged(async () => {
      client.reads[0][1](new Error('Broker: Request timed out'));
      await backend.close();
      await common.sleep(150);
    });
    assert.equal(client.reads.length, 1);
  });
});

test('a read the close interrupts is dropped, and none follows it', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True' }));
    const sink = keeping();
    await backend.start(sink);
    const [client] = kafka.consumers;
    await backend.close();
    client.reads[0][1](new Error('Local: Erroneous state'));
    client.reads[0][1](null, [message(0, 1)]);
    assert.deepEqual([sink.records, sink.failures, client.reads.length], [[], [], 1]);
  });
});

test('with POLL_SINGLE the callback consumer flows, one record a call', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True', POLL_SINGLE: 'True' }));
    assert.equal(backend.effectiveConfig()['harness.read'], 'consume(cb)');
    const sink = keeping();
    await backend.start(sink);
    const [client] = kafka.consumers;
    assert.equal(client.reads.length, 1);
    const [flow] = client.reads[0];
    flow(null, message(0, 1));
    flow(null, message(0, 2));
    assert.deepEqual([sink.batches, sink.records.length], [2, 2]);
    // The thread's queue still empties after the pause. The client would never
    // answer a disconnect() before that.
    let queued = 3;
    const queue = setInterval(() => {
      flow(null, message(0, queued));
      queued += 1;
      if (queued > 8) clearInterval(queue);
    }, 40);
    const closed = backend.close();
    await common.sleep(160);
    assert.deepEqual(kafka.calls.slice(-2), ['connect', 'pause(t-0)']);
    await closed;
    assert.equal(queued, 9);
    assert.equal(kafka.calls.at(-1), 'disconnect');
    assert.equal(sink.records.length, 2);
  });
});

test('flowing mode fails the run before its queue fills the machine', async () => {
  await withStandIn({}, async ({ Consumer, FLOWING_MAX_RSS_BYTES, FLOWING_RSS_CHECK_EVERY }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True', POLL_SINGLE: 'True' }));
    const sink = keeping();
    await backend.start(sink);
    const [flow] = kafka.consumers[0].reads[0];
    const { rss } = process.memoryUsage;
    let now = FLOWING_MAX_RSS_BYTES;
    process.memoryUsage.rss = () => now;
    try {
      for (let i = 0; i < FLOWING_RSS_CHECK_EVERY; i++) flow(null, message(0, i));
      assert.deepEqual(sink.failures, []);
      now += 1;
      for (let i = 0; i < 2 * FLOWING_RSS_CHECK_EVERY; i++) flow(null, message(0, i));
    } finally {
      process.memoryUsage.rss = rss;
    }
    assert.equal(sink.failures.length, 1);
    assert.match(sink.failures[0].message, /^flowing mode queues records faster than the event loop takes them: 8\.0 GiB/);
    // The message says how fast the event loop was: the result of a run that could not keep up.
    assert.match(sink.failures[0].message, /GiB of memory after \d+ s, in which the event loop took \d+ records a second$/);
    // What was queued behind the failure is dropped.
    assert.equal(sink.records.length, 2 * FLOWING_RSS_CHECK_EVERY);
  });
});

test('the error that ended a flow comes only with the disconnect, and changes nothing then', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True', POLL_SINGLE: 'True' }));
    const sink = keeping();
    await backend.start(sink);
    const [flow] = kafka.consumers[0].reads[0];
    flow(null, message(0, 1));
    flow(new Error('Broker: Unknown server error'));
    assert.deepEqual([sink.records.length, sink.failures], [1, []]);
    await backend.close();
  });
});

test('the callback consumer starts a prefilled partition over at its end', async () => {
  await withStandIn({}, async ({ Consumer }, kafka) => {
    const env = { TOPIC_NAME: 't', USE_DEFAULTS: 'True', PREFILLED_END_OFFSETS: '10,20' };
    const backend = new Consumer(consumerTest.configFromEnv(env));
    assert.equal(backend.effectiveConfig()['auto.offset.reset'], 'earliest');
    await backend.start(keeping());
    const [client] = kafka.consumers;
    assert.equal(client.startsAt, 'earliest');
    // A batch mixes partitions: only partition 0 ends in it.
    client.reads[0][1](null, [message(0, 8), message(1, 9), message(0, 9), message(1, 10)]);
    assert.deepEqual(client.seeks, [{ topic: 't', partition: 0, offset: 0 }]);
  });
});

test('a seek that fails is made again: the partition would give nothing more', async () => {
  await withStandIn({ failures: { seek: 1 } }, async ({ Consumer }, kafka) => {
    const backend = new Consumer(consumerTest.configFromEnv({ TOPIC_NAME: 't', USE_DEFAULTS: 'True', PREFILLED_END_OFFSETS: '10' }));
    const sink = keeping();
    await backend.start(sink);
    const [client] = kafka.consumers;
    const lines = await logged(async () => {
      client.reads[0][1](null, [message(0, 9)]);
      await common.sleep(150);
    });
    assert.deepEqual(client.seeks, Array(2).fill({ topic: 't', partition: 0, offset: 0 }));
    assert.deepEqual(lines, ['librdkafka: the seek of partition 0 to its start failed, seeking again: Local: Timed out']);
    assert.deepEqual(sink.failures, []);
  });
});

test('a consumer run whose records stop fails: its throughput would count the time without any', async () => {
  const cfg = consumerTest.configFromEnv({ USE_DEFAULTS: 'True', METRICS_FILE: os.devNull, TEST_DURATION_SECONDS: '600' });
  for (const [quietMs, warmupComplete, outcome] of [
    [119000, true, null],
    [121000, true, 'failed'],
    // During the warmup too, which would never end.
    [121000, false, 'failed'],
  ]) {
    const run = new consumerTest.Run(cfg, { isAssigned: () => true }, { terminating: false });
    Object.assign(run, { phase: 'measure', warmupComplete, measureStart: warmupComplete ? performance.now() : null });
    run.consumeStart = performance.now() - 130000;
    run.lastRecordAt = performance.now() - quietMs;
    const lines = await logged(async () => {
      run.startClock();
      await common.sleep(150);
    });
    assert.equal(run.outcome, outcome, `${quietMs} ms, warmup complete: ${warmupComplete}`);
    assert.deepEqual(lines, outcome === null ? [] : ['ERROR: the records stopped: none for 120s']);
    clearInterval(run.timer);
  }
});

/**
 * The calls of one transaction that `end` ends.
 *
 * @param {'produce' | 'eos'} mode TXN_MODE
 * @param {'commit' | 'abort' | 'sendOffsets'} end how it ends
 * @param {Behaviour} [behaviour] what the producer does
 * @returns {Promise<string[]>} the calls after beginTransaction()
 */
async function endedBy(mode, end, behaviour = {}) {
  let seen = [];
  await withStandIn(behaviour, async ({ Transactional }, kafka) => {
    const t = new Transactional(txn.configFromEnv({ TXN_MODE: mode, LIMIT_RPS: '100' }), [[null, Buffer.alloc(16)]], 'id');
    await t.init();
    await t.begin();
    t.send(0, null, null);
    await (end === 'sendOffsets' ? t.sendOffsets([], { consumer: null }) : t[end]());
    seen = kafka.calls.slice(kafka.calls.indexOf('beginTransaction') + 1);
  });
  return seen;
}

test("the callback API's control calls flush as the KafkaJS API's do", async () => {
  assert.deepEqual(await endedBy('produce', 'commit'), ['produce', 'commitTransaction']);
  assert.deepEqual(await endedBy('eos', 'commit'), ['produce', 'flush', 'commitTransaction']);
  assert.deepEqual(await endedBy('eos', 'sendOffsets'), ['produce', 'flush', 'sendOffsetsToTransaction']);
  assert.deepEqual(await endedBy('produce', 'abort'), ['produce', 'flush', 'abortTransaction']);
  // A flush that fails is left to the abort to report.
  assert.deepEqual(await endedBy('produce', 'abort', { flushFails: true }), ['produce', 'flush', 'abortTransaction']);
});

test('a control call waits until a full queue has taken every record', async () => {
  const taken = ['refused', 'refused', 'produce'];
  assert.deepEqual(await endedBy('produce', 'commit', { refusals: 2 }), [...taken, 'commitTransaction']);
  assert.deepEqual(await endedBy('produce', 'abort', { refusals: 2 }), [...taken, 'flush', 'abortTransaction']);
});

test("delivered() gives a transaction's outcomes in the order of its sends, refused records included", async () => {
  const behaviour = { undelivered: true, refusals: 1 };
  await withStandIn(behaviour, async ({ Transactional }, kafka) => {
    const messages = ['a', 'b', 'c'].map((v) => [null, Buffer.from(v)]);
    const t = new Transactional(txn.configFromEnv({ TOPIC_NAME: 't' }), messages, 'id');
    await t.init();
    await t.begin();
    for (const i of [0, 1]) t.send(i, null, null);
    t.send(-1, null, Buffer.from('d'));
    await settle();
    const [client] = kafka.producers;
    // The refused record went first: no record overtakes another.
    assert.deepEqual(
      client.sent.map((r) => String(r.value)),
      ['a', 'b', 'd'],
    );
    const outcomes = t.delivered();
    const failure = new Error('Local: Purged in queue');
    client.report(2);
    client.report(1, failure);
    client.report(0);
    const [a, b, d] = await outcomes;
    assert.deepEqual([a.metadata.offset, a.error], [0, null]);
    assert.deepEqual([b.metadata, b.error], [null, failure]);
    assert.deepEqual([d.metadata.offset, d.error], [2, null]);
    assert.equal(t.verify(a.metadata), true);
  });
});

test('a late report of the last transaction does not complete a record of the next', async () => {
  await withStandIn({ undelivered: true }, async ({ Transactional }, kafka) => {
    const t = new Transactional(txn.configFromEnv({ TOPIC_NAME: 't' }), [[null, Buffer.alloc(1)]], 'id');
    await t.init();
    await t.begin();
    t.send(0, null, null);
    await t.begin();
    t.send(0, null, null);
    const [client] = kafka.producers;
    let done = false;
    const outcomes = t.delivered().then((o) => {
      done = true;
      return o;
    });
    client.report(0);
    await settle();
    assert.equal(done, false);
    client.report(1);
    const [only, ...more] = await outcomes;
    assert.deepEqual([only.metadata.offset, more.length], [1, 0]);
  });
});

test("the callback API's error flags give how a transactional error is handled", async () => {
  await withStandIn({}, async ({ classify }) => {
    assert.equal(classify({ isFatal: true, isRetriable: true }), 'fatal');
    assert.equal(classify({ isFatal: false, isRetriable: true }), 'retriable');
    assert.equal(classify({ isTxnRequiresAbort: true }), 'abortable');
    assert.equal(classify(new Error('any')), 'abortable');
    assert.equal(classify(null), 'abortable');
  });
});

test("the callback API's eos consumer polls a transaction's records with one consume()", async () => {
  await withStandIn({}, async ({ EosConsumer }, kafka) => {
    const eos = new EosConsumer(txn.configFromEnv({ TXN_MODE: 'eos', LIMIT_RPS: '100', SOURCE_TOPIC: 't', RECORDS_PER_TRANSACTION: '3' }));
    await eos.start();
    const [client] = kafka.consumers;
    assert.equal(client.startsAt, 'earliest');
    const answer = (messages) => client.reads.at(-1)[1](null, messages);
    let poll = eos.poll(500);
    assert.equal(client.reads.at(-1)[0], 3);
    assert.equal(client.consumeTimeoutMs, 500);
    answer([message(1, 7), message(0, 3), message(1, 8)]);
    const { records, offsets } = await poll;
    assert.equal(records.length, 3);
    assert.deepEqual(offsets, [
      { topic: 't', partition: 1, offset: 9 },
      { topic: 't', partition: 0, offset: 4 },
    ]);
    poll = eos.poll(500);
    answer([]);
    assert.deepEqual(await poll, { records: [], offsets: null });
    // A failed read is a poll without records; a fatal error ends the run.
    const lines = await logged(async () => {
      poll = eos.poll(500);
      client.reads.at(-1)[1](new Error('Broker: Request timed out'));
      assert.deepEqual(await poll, { records: [], offsets: null });
    });
    assert.deepEqual(lines, ['librdkafka: a read failed, reading on: Broker: Request timed out']);
    poll = eos.poll(500);
    client.reads.at(-1)[1](Object.assign(new Error('Local: Fatal error'), { isFatal: true }));
    await assert.rejects(poll, /Fatal error/);
    await eos.close();
    assert.equal(kafka.calls.at(-1), 'disconnect');
  });
});
