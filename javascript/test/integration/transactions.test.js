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

// The producer's transactions against a broker. What a reader gets is read
// back with the client's own consumer, under read_committed and
// read_uncommitted, and the group's offsets with its committed(); the admin
// client's describeTransactions and fenceProducers check what no reader sees.
// The exactly-once round trip runs over the listener KAFKA_TEST_LISTENER
// names (_security.js), so the SSL and SASL targets run it again over TLS and
// over SASL_SSL; the other tests run over PLAINTEXT only.

const assert = require('node:assert/strict');

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { Admin, TransactionState } = require('@confluentinc/kafka-javascript/admin');
const { KafkaError, TopicPartition, TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { ProducerFencedError, RecordTooLargeError } = require('@confluentinc/kafka-javascript/common/errors');
const { StringDeserializer, StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { CommitFailedError, KafkaConsumer, MockConsumer, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { createTopic, waitForBroker } = require('./_fetch_records');
const { testBroker } = require('./_security');
const { createConsumerGroupMetadata } = require('../_internal');

/** @typedef {import('@confluentinc/kafka-javascript/producer').RecordMetadata} RecordMetadata */
/** @typedef {import('@confluentinc/kafka-javascript/producer').ProducerConfigs} ProducerConfigs */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} Record */
/** @typedef {[string, number, bigint, Error | null]} Call */

const { listener: LISTENER, plaintext: BOOTSTRAP, skip: SKIP, clientConfigs } = testBroker();
if (SKIP) console.log(`skipping the transaction integration tests: ${SKIP}`);
const SKIP_PLAINTEXT_ONLY = SKIP || (LISTENER === 'PLAINTEXT' ? false : `runs over PLAINTEXT only, not ${LISTENER}`);
if (!SKIP && SKIP_PLAINTEXT_ONLY) console.log(`skipping the PLAINTEXT-only transaction tests: ${SKIP_PLAINTEXT_ONLY}`);

// The broker `make test-integration` has just started may not listen yet, and
// this file may be the first to run.
beforeAll(async () => {
  if (!SKIP) await waitForBroker(BOOTSTRAP);
}, 90_000);

let count = 0;
/** @param {string} what */
function fresh(what) {
  return `js-it-txn-${what}-${process.pid}-${Date.now()}-${count++}`;
}

/**
 * A new topic of one partition, and that partition.
 *
 * @param {string} what
 * @returns {Promise<[string, TopicPartition]>}
 */
async function newTopic(what) {
  const topic = fresh(what);
  await createTopic(BOOTSTRAP, topic);
  return [topic, new TopicPartition({ topic, partition: 0 })];
}

/**
 * A transactional producer of strings, with a transactional.id of its own
 * unless `configs` names one.
 *
 * @param {ProducerConfigs} [configs]
 * @returns {KafkaProducer<string, string>}
 */
function transactional(configs = {}) {
  return new KafkaProducer({
    configs: { ...clientConfigs(), 'transactional.id': fresh('id'), ...configs },
    keySerializer: new StringSerializer(),
    valueSerializer: new StringSerializer(),
  });
}

/**
 * A record of `topic`'s partition 0.
 *
 * @param {string} topic
 * @param {string} value
 * @returns {ProducerRecord<string, string>}
 */
function record(topic, value) {
  return new ProducerRecord({ topic, partition: 0, key: 'key', value });
}

/**
 * A send callback appending `[label, partition, offset, exception]` to `calls`.
 *
 * @param {Call[]} calls
 * @param {string} label
 * @returns {(args: { metadata: RecordMetadata, exception: Error | null }) => void}
 */
function recorder(calls, label) {
  return ({ metadata, exception }) => {
    calls.push([label, metadata.partition, metadata.offset, exception]);
  };
}

/**
 * Waits until `condition()` holds, for at most `ms`.
 *
 * @param {() => boolean | Promise<boolean>} condition
 * @param {string} what what is awaited, for the failure
 * @param {number} [ms]
 */
async function until(condition, what, ms = 60_000) {
  const deadline = Date.now() + ms;
  while (!(await condition())) {
    assert.ok(Date.now() < deadline, `timed out waiting until ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

/**
 * The first `n` records of partition 0 of `topic` a consumer reads under
 * `isolation`, as `[offset, value]`: a record of an aborted or open
 * transaction never comes back under read_committed.
 *
 * @param {string} topic
 * @param {'read_committed' | 'read_uncommitted'} isolation
 * @param {number} n
 * @returns {Promise<[bigint, string | null][]>}
 */
async function read(topic, isolation, n) {
  const consumer = new KafkaConsumer({
    configs: { ...clientConfigs(), 'group.protocol': 'consumer', 'isolation.level': isolation },
    keyDeserializer: new StringDeserializer(),
    valueDeserializer: new StringDeserializer(),
  });
  try {
    const tp = new TopicPartition({ topic, partition: 0 });
    await consumer.assign([tp]);
    await consumer.seek({ partition: tp, offset: 0 });
    /** @type {[bigint, string | null][]} */
    const out = [];
    const deadline = Date.now() + 60_000;
    while (out.length < n && Date.now() < deadline) {
      for (const r of await consumer.poll({ timeout: 500 })) out.push([r.offset, r.value]);
    }
    return out;
  } finally {
    await consumer.close();
  }
}

/**
 * The coordinator's description of `transactionalId`, once `accept` takes it.
 *
 * @param {import('@confluentinc/kafka-javascript/admin').Admin} admin
 * @param {string} transactionalId
 * @param {(d: import('@confluentinc/kafka-javascript/admin').TransactionDescription) => boolean} accept
 * @returns {Promise<import('@confluentinc/kafka-javascript/admin').TransactionDescription>}
 */
async function describedAs(admin, transactionalId, accept) {
  /** @type {import('@confluentinc/kafka-javascript/admin').TransactionDescription | null} */
  let last = null;
  const deadline = Date.now() + 60_000;
  for (;;) {
    last = await admin.describeTransactions([transactionalId]).description(transactionalId).get();
    if (accept(last)) return last;
    assert.ok(Date.now() < deadline, `the transaction is still ${String(last)}`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

/**
 * The value of the producer metric `name` of the group producer-metrics.
 *
 * @param {KafkaProducer<string, string>} producer
 * @param {string} name
 * @returns {unknown}
 */
function txnMetric(producer, name) {
  const found = [...producer.metrics()].find(([n]) => n.name() === name && n.group() === 'producer-metrics');
  assert.ok(found, name);
  return found[1].metricValue();
}

(SKIP ? test.skip : test)(
  'the exactly-once round trip: consume, produce, send the offsets, abort, then commit; the offsets and records come with the commit only',
  async () => {
    const [source, input] = await newTopic('eos-in');
    const [sink] = await newTopic('eos-out');
    const seed = new KafkaProducer({
      configs: { ...clientConfigs(), acks: 'all' },
      keySerializer: new StringSerializer(),
      valueSerializer: new StringSerializer(),
    });
    try {
      for (const value of ['a', 'b', 'c']) await (await seed.send(record(source, value))).get();
    } finally {
      await seed.close();
    }
    const consumer = new KafkaConsumer({
      configs: {
        ...clientConfigs(),
        'group.protocol': 'consumer',
        'group.id': `${source}-group`,
        'enable.auto.commit': false,
        'isolation.level': 'read_committed',
        'auto.offset.reset': 'earliest',
      },
      keyDeserializer: new StringDeserializer(),
      valueDeserializer: new StringDeserializer(),
    });
    const producer = transactional();
    try {
      await consumer.subscribe([source]);
      /** @type {Record[]} */
      const records = [];
      await until(async () => {
        records.push(...(await consumer.poll({ timeout: 500 })));
        return records.length >= 3;
      }, 'the consumer has read the three records');
      assert.deepEqual(
        records.map((r) => r.value),
        ['a', 'b', 'c'],
      );
      const last = records[2];
      const offsets = () =>
        new TopicPartitionMap().set(
          input,
          new OffsetAndMetadata({ offset: last.offset + 1n, leaderEpoch: last.leaderEpoch, metadata: 'eos' }),
        );
      /** @param {string} value */
      const upper = (value) => value.toUpperCase();

      await producer.initTransactions();
      // An aborted transaction: neither its records nor its offsets are kept.
      await producer.beginTransaction();
      await Promise.all(records.map((r) => producer.send(record(sink, upper(String(r.value))))));
      await producer.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata: consumer.groupMetadata() });
      await producer.abortTransaction();
      assert.equal((await consumer.committed([input])).get(input), null);

      await producer.beginTransaction();
      await Promise.all(records.map((r) => producer.send(record(sink, upper(String(r.value))))));
      await producer.sendOffsetsToTransaction({ offsets: offsets(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      /** @type {OffsetAndMetadata | null | undefined} */
      let committed = null;
      await until(async () => {
        committed = (await consumer.committed([input])).get(input);
        return committed !== null && committed !== undefined;
      }, 'the group has the committed offsets');
      assert.ok(committed);
      const offset = /** @type {OffsetAndMetadata} */ (committed);
      assert.equal(offset.offset, 3n);
      assert.equal(offset.metadata, 'eos');
      assert.equal(offset.leaderEpoch, last.leaderEpoch);
      const sendOffsets = txnMetric(producer, 'txn-send-offsets-time-ns-total');
      assert.ok(typeof sendOffsets === 'number' && sendOffsets > 0, `txn-send-offsets-time-ns-total: ${String(sendOffsets)}`);
    } finally {
      await producer.close();
      await consumer.close();
    }
    // The aborted batch is at offsets 0 to 2 and its marker at 3.
    // The sends were awaited together, so their order is not promised.
    const out = await read(sink, 'read_committed', 3);
    assert.deepEqual(
      out.map(([offset]) => offset),
      [4n, 5n, 6n],
    );
    assert.deepEqual(out.map(([, value]) => value).sort(), ['A', 'B', 'C']);
  },
  180_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'an aborted transaction is hidden from read_committed and read by read_uncommitted',
  async () => {
    const [topic] = await newTopic('abort');
    const producer = transactional();
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      const futures = await Promise.all(['x1', 'x2'].map((v) => producer.send(record(topic, v))));
      // The records reach the log before the abort marks them aborted.
      await producer.flush();
      // Sent together, so in either order.
      assert.deepEqual((await Promise.all(futures.map(async (f) => (await f.get()).offset))).sort(), [0n, 1n]);
      await producer.abortTransaction();
      await producer.beginTransaction();
      await producer.send(record(topic, 'kept'));
      await producer.commitTransaction();
    } finally {
      await producer.close();
    }
    // Offset 2 is the abort marker, 3 the committed record, 4 its marker.
    const uncommitted = await read(topic, 'read_uncommitted', 3);
    assert.deepEqual(
      uncommitted.map(([offset]) => offset),
      [0n, 1n, 3n],
    );
    assert.deepEqual(
      [
        ...uncommitted
          .slice(0, 2)
          .map(([, value]) => value)
          .sort(),
        uncommitted[2][1],
      ],
      ['x1', 'x2', 'kept'],
    );
    assert.deepEqual(await read(topic, 'read_committed', 1), [[3n, 'kept']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'a send before initTransactions() rejects, and its callback runs at close({ timeout: 0 }) with "Producer is closed forcefully."',
  async () => {
    const [topic] = await newTopic('before-init');
    /** @type {Call[]} */
    const calls = [];
    const producer = transactional();
    try {
      await assert.rejects(producer.send({ record: record(topic, 'value'), callback: recorder(calls, 'value') }), {
        constructor: IllegalStateError,
        message: `Cannot add partition ${topic}-0 to transaction before completing a call to initTransactions`,
      });
      assert.equal(calls.length, 0);
    } finally {
      await producer.close({ timeout: 0 });
    }
    await until(() => calls.length === 1, 'the callback has run');
    const [first] = calls;
    assert.ok(first);
    const [label, partition, offset, exception] = first;
    assert.deepEqual([label, partition, offset], ['value', 0, -1n]);
    assert.ok(exception instanceof KafkaError);
    assert.equal(exception.constructor, KafkaError);
    assert.equal(exception.message, 'Producer is closed forcefully.');
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'a send between transactions rejects, and its record is committed with the next transaction that writes to its partition, ahead of the one sent in it',
  async () => {
    // The topic has one partition, so the next transaction writes to the
    // stray record's partition: a transaction that doesn't would wait for it
    // and time out at commit.
    const [topic] = await newTopic('between');
    /** @type {Call[]} */
    const calls = [];
    const producer = transactional();
    /** @type {bigint} */
    let inside;
    try {
      await producer.initTransactions();
      await assert.rejects(producer.send({ record: record(topic, 'outside'), callback: recorder(calls, 'outside') }), {
        constructor: IllegalStateError,
        // The transaction manager's text, with its double space.
        message: `Cannot add partition ${topic}-0 to transaction while in state  READY`,
      });
      assert.equal(calls.length, 0);
      await producer.beginTransaction();
      const future = await producer.send({ record: record(topic, 'inside'), callback: recorder(calls, 'inside') });
      await producer.commitTransaction();
      inside = (await future.get()).offset;
      // The commit returns once the callbacks of its records have run, in
      // send order.
      assert.deepEqual(calls, [
        ['outside', 0, 0n, null],
        ['inside', 0, inside, null],
      ]);
    } finally {
      await producer.close({ timeout: 0 });
    }
    assert.deepEqual(await read(topic, 'read_committed', 2), [
      [0n, 'outside'],
      [inside, 'inside'],
    ]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'a second beginTransaction() fails at once, and the open transaction keeps its record',
  async () => {
    const [topic] = await newTopic('second-begin');
    const id = fresh('id');
    const producer = transactional({ 'transactional.id': id });
    /** @type {bigint} */
    let offset;
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      const future = await producer.send(record(topic, 'value'));
      const start = Date.now();
      await assert.rejects(producer.beginTransaction(), {
        constructor: IllegalStateError,
        message: `TransactionalId ${id}: Invalid transition attempted from state IN_TRANSACTION to state IN_TRANSACTION`,
      });
      assert.ok(Date.now() - start < 5000);
      await producer.commitTransaction();
      offset = (await future.get()).offset;
    } finally {
      await producer.close({ timeout: 0 });
    }
    assert.deepEqual(await read(topic, 'read_committed', 1), [[offset, 'value']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "commitTransaction() waits for a send callback's Promise, and a callback that throws or rejects does not stop the commit",
  async () => {
    const [topic] = await newTopic('callback-promise');
    const producer = transactional();
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      /** @type {() => void} */
      let release = () => {};
      const released = new Promise((resolve) => (release = () => resolve(undefined)));
      let started = false;
      let finished = false;
      const future = await producer.send({
        record: record(topic, 'slow'),
        callback: async ({ exception }) => {
          assert.equal(exception, null);
          started = true;
          await released;
          finished = true;
        },
      });
      await producer.send({
        record: record(topic, 'throws'),
        callback: () => {
          throw new Error('a callback that throws');
        },
      });
      await producer.send({
        record: record(topic, 'rejects'),
        callback: async () => {
          await Promise.resolve();
          throw new Error('a callback that rejects');
        },
      });
      let committed = false;
      const commit = producer.commitTransaction().then(() => (committed = true));
      await until(() => started, 'the callback has started');
      await new Promise((resolve) => setTimeout(resolve, 500));
      assert.equal(committed, false);
      assert.equal(future.isDone(), false);
      assert.equal(finished, false);
      release();
      await commit;
      assert.equal(finished, true);
      assert.equal(future.isDone(), true);
    } finally {
      await producer.close({ timeout: 0 });
    }
    assert.deepEqual(await read(topic, 'read_committed', 3), [
      [0n, 'slow'],
      [1n, 'throws'],
      [2n, 'rejects'],
    ]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'commitTransaction() inside a send callback rejects at once, and the commit made after the callback returned commits the record',
  async () => {
    const [topic] = await newTopic('commit-in-callback');
    const producer = transactional();
    /** @type {unknown[]} */
    const refused = [];
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      const future = await producer.send({
        record: record(topic, 'value'),
        callback: async () => {
          try {
            await producer.commitTransaction();
          } catch (e) {
            refused.push(e);
          }
        },
      });
      await future.get();
      assert.equal(refused.length, 1);
      const [error] = refused;
      assert.ok(error instanceof KafkaError);
      assert.equal(error.constructor, KafkaError);
      assert.equal(
        error.message,
        'KafkaProducer.commitTransaction() invocation inside a callback is not permitted because it may lead to deadlock.',
      );
      await producer.commitTransaction();
    } finally {
      await producer.close({ timeout: 0 });
    }
    assert.deepEqual(await read(topic, 'read_committed', 1), [[0n, 'value']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'a send that fails inside the transaction makes commitTransaction() reject; abortTransaction() then succeeds',
  async () => {
    const [topic] = await newTopic('too-large');
    const producer = transactional({ 'max.request.size': 1024 });
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      const future = await producer.send(record(topic, 'x'.repeat(2048)));
      await assert.rejects(future.get(), (/** @type {unknown} */ e) => {
        assert.ok(e instanceof Error && e.cause instanceof RecordTooLargeError, String(e));
        return true;
      });
      await assert.rejects(producer.commitTransaction(), (/** @type {unknown} */ e) => {
        assert.ok(e instanceof KafkaError, String(e));
        assert.equal(e.message, 'Cannot execute transactional method because we are in an error state');
        assert.ok(e.cause instanceof RecordTooLargeError, String(e.cause));
        return true;
      });
      await producer.abortTransaction();
      // The producer is usable again.
      await producer.beginTransaction();
      await producer.send(record(topic, 'small'));
      await producer.commitTransaction();
    } finally {
      await producer.close({ timeout: 0 });
    }
    assert.deepEqual(await read(topic, 'read_committed', 1), [[0n, 'small']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "empty offsets in sendOffsetsToTransaction() inside a transaction resolve, and the commit leaves the group's offsets as they were",
  async () => {
    const [topic, tp] = await newTopic('empty-offsets');
    const consumer = new KafkaConsumer({
      configs: { ...clientConfigs(), 'group.protocol': 'consumer', 'group.id': `${topic}-group`, 'enable.auto.commit': false },
    });
    const producer = transactional();
    try {
      await consumer.subscribe([topic]);
      await producer.initTransactions();
      await producer.beginTransaction();
      await producer.sendOffsetsToTransaction({ offsets: new TopicPartitionMap(), groupMetadata: consumer.groupMetadata() });
      await producer.commitTransaction();
      assert.equal((await consumer.committed([tp])).get(tp), null);
    } finally {
      await producer.close();
      await consumer.close();
    }
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'a lone surrogate in the group id commits the offsets for the group Java names, with `?` in its place',
  async () => {
    const [topic, tp] = await newTopic('lone-surrogate-group');
    const prefix = `${topic}-group`;
    const producer = transactional();
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      // An unjoined consumer's metadata, as Java's new ConsumerGroupMetadata(groupId) builds it.
      const groupMetadata = createConsumerGroupMetadata(`${prefix}\uD800`, -1, '', null);
      await producer.sendOffsetsToTransaction({ offsets: new TopicPartitionMap().set(tp, new OffsetAndMetadata(7)), groupMetadata });
      await producer.commitTransaction();
    } finally {
      await producer.close();
    }
    /** @param {string} group */
    const committed = async (group) => {
      const consumer = new KafkaConsumer({ configs: { ...clientConfigs(), 'group.protocol': 'consumer', 'group.id': group } });
      try {
        return (await consumer.committed([tp])).get(tp);
      } finally {
        await consumer.close();
      }
    };
    assert.equal((await committed(`${prefix}?`))?.offset, 7n);
    assert.equal(await committed(`${prefix}�`), null);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'empty transactions commit and abort, and an empty abort right after a commit succeeds',
  async () => {
    const producer = transactional();
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      await producer.commitTransaction();
      await producer.beginTransaction();
      await producer.abortTransaction();
      await producer.beginTransaction();
      await producer.commitTransaction();
    } finally {
      await producer.close();
    }
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "a transaction.timeout.ms above the broker's transaction.max.timeout.ms makes initTransactions() reject",
  async () => {
    // The broker's default transaction.max.timeout.ms is 15 minutes.
    const producer = transactional({ 'transaction.timeout.ms': 900_001 });
    try {
      // The transaction manager's fatal error for an unexpected InitProducerId
      // error, a bare KafkaError carrying the broker's text.
      await assert.rejects(producer.initTransactions(), {
        constructor: KafkaError,
        message:
          'Unexpected error in InitProducerIdResponse; The transaction timeout is larger than the maximum value allowed by the broker (as configured by transaction.max.timeout.ms).',
      });
    } finally {
      await producer.close({ timeout: 0 });
    }
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'the transaction metrics grow with each call: txn-init, txn-begin, txn-commit and txn-abort time',
  async () => {
    const [topic] = await newTopic('metrics');
    const producer = transactional();
    try {
      const names = ['txn-init-time-ns-total', 'txn-begin-time-ns-total', 'txn-commit-time-ns-total', 'txn-abort-time-ns-total'];
      assert.deepEqual(
        names.map((name) => txnMetric(producer, name)),
        [0, 0, 0, 0],
      );
      await producer.initTransactions();
      await producer.beginTransaction();
      await producer.send(record(topic, 'value'));
      await producer.commitTransaction();
      await producer.beginTransaction();
      await producer.abortTransaction();
      for (const name of names) {
        const value = txnMetric(producer, name);
        assert.ok(typeof value === 'number' && value > 0, `${name}: ${String(value)}`);
      }
    } finally {
      await producer.close();
    }
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "a MockConsumer's group metadata is taken by a real producer, and the broker refuses its offsets with CommitFailedError",
  async () => {
    const [, tp] = await newTopic('mock-group');
    const producer = transactional();
    const consumer = new MockConsumer({ offsetResetStrategy: 'earliest' });
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      await assert.rejects(
        producer.sendOffsetsToTransaction({
          offsets: new TopicPartitionMap().set(tp, new OffsetAndMetadata(1)),
          groupMetadata: consumer.groupMetadata(),
        }),
        {
          constructor: CommitFailedError,
          message: 'Transaction offset Commit failed due to consumer group metadata mismatch: Specified group generation id is not valid.',
        },
      );
      await assert.rejects(producer.commitTransaction(), {
        constructor: KafkaError,
        message: 'Cannot execute transactional method because we are in an error state',
      });
      await producer.abortTransaction();
    } finally {
      await producer.close({ timeout: 0 });
      await consumer.close();
    }
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "fenced by a second producer with the same transactional.id: the first one's commit rejects with ProducerFencedError",
  async () => {
    const [topic] = await newTopic('fenced-by-producer');
    const id = fresh('id');
    const first = transactional({ 'transactional.id': id });
    const second = transactional({ 'transactional.id': id });
    try {
      await first.initTransactions();
      await first.beginTransaction();
      await (await first.send(record(topic, 'fenced'))).get();
      await second.initTransactions();
      await assert.rejects(first.commitTransaction(), {
        constructor: ProducerFencedError,
        message: 'There is a newer producer with the same transactionalId which fences the current one.',
      });
      await second.beginTransaction();
      await second.send(record(topic, 'kept'));
      await second.commitTransaction();
    } finally {
      await first.close({ timeout: 0 });
      await second.close();
    }
    // The fenced record at 0 and the abort marker at 1.
    assert.deepEqual(await read(topic, 'read_committed', 1), [[2n, 'kept']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "fenced by the admin client's fenceProducers: the producer's commit rejects with ProducerFencedError",
  async () => {
    const [topic] = await newTopic('fenced-by-admin');
    const id = fresh('id');
    const producer = transactional({ 'transactional.id': id });
    const admin = Admin.create({ configs: clientConfigs() });
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      await (await producer.send(record(topic, 'fenced'))).get();
      const open = await describedAs(admin, id, () => true);
      assert.equal(open.state, TransactionState.ONGOING);
      const fence = admin.fenceProducers([id]);
      assert.equal(await fence.all().get(), null);
      await assert.rejects(producer.commitTransaction(), {
        constructor: ProducerFencedError,
        message: 'There is a newer producer with the same transactionalId which fences the current one.',
      });
      // The coordinator aborts the open transaction and bumps the epoch, which
      // leaves the transactional id with no transaction.
      const fenced = await describedAs(
        admin,
        id,
        (d) => d.state !== TransactionState.ONGOING && d.state !== TransactionState.PREPARE_EPOCH_FENCE,
      );
      assert.equal(fenced.state, TransactionState.EMPTY, String(fenced));
      // The fence bumped the epoch (or, at the last epoch, gave a new producer
      // id), and the coordinator now holds the fence's.
      const [producerId, epoch] = [await fence.producerId(id).get(), await fence.epochId(id).get()];
      assert.ok(producerId !== open.producerId || epoch > open.producerEpoch, `${String(open)} then ${producerId}/${epoch}`);
      assert.deepEqual([fenced.producerId, fenced.producerEpoch], [producerId, epoch]);
    } finally {
      await producer.close({ timeout: 0 });
      await admin.close();
    }
    assert.deepEqual(await read(topic, 'read_uncommitted', 1), [[0n, 'fenced']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'close() with a transaction open aborts it: the coordinator completes the abort, and read_committed reads none of it',
  async () => {
    const [topic] = await newTopic('close-open');
    const id = fresh('id');
    const producer = transactional({ 'transactional.id': id });
    const admin = Admin.create({ configs: clientConfigs() });
    try {
      let closed = false;
      try {
        await producer.initTransactions();
        await producer.beginTransaction();
        await (await producer.send(record(topic, 'open'))).get();
        assert.equal((await describedAs(admin, id, () => true)).state, TransactionState.ONGOING);
        await producer.close();
        closed = true;
      } finally {
        if (!closed) await producer.close({ timeout: 0 });
      }
      const described = await describedAs(
        admin,
        id,
        (d) => d.state !== TransactionState.ONGOING && d.state !== TransactionState.PREPARE_ABORT,
      );
      assert.equal(described.state, TransactionState.COMPLETE_ABORT);
    } finally {
      await admin.close();
    }
    const next = transactional();
    try {
      await next.initTransactions();
      await next.beginTransaction();
      await next.send(record(topic, 'kept'));
      await next.commitTransaction();
    } finally {
      await next.close();
    }
    // The aborted record at 0, its marker at 1.
    assert.deepEqual(await read(topic, 'read_committed', 1), [[2n, 'kept']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  "close({ timeout: 0 }) with a transaction open leaves it open, and the next producer's initTransactions() aborts it",
  async () => {
    const [topic] = await newTopic('force-close-open');
    const id = fresh('id');
    const admin = Admin.create({ configs: clientConfigs() });
    try {
      const producer = transactional({ 'transactional.id': id });
      try {
        await producer.initTransactions();
        await producer.beginTransaction();
        await (await producer.send(record(topic, 'open'))).get();
      } finally {
        await producer.close({ timeout: 0 });
      }
      const open = await describedAs(admin, id, () => true);
      assert.equal(open.state, TransactionState.ONGOING);
      assert.deepEqual([...(open.topicPartitions ?? [])].map(String), [`${topic}-0`]);

      const next = transactional({ 'transactional.id': id });
      try {
        await next.initTransactions();
        const after = await describedAs(admin, id, () => true);
        assert.equal(after.state, TransactionState.EMPTY);
        assert.ok(after.producerId !== open.producerId || after.producerEpoch > open.producerEpoch, String(after));
        await next.beginTransaction();
        await next.send(record(topic, 'kept'));
        await next.commitTransaction();
      } finally {
        await next.close();
      }
    } finally {
      await admin.close();
    }
    assert.deepEqual(await read(topic, 'read_committed', 1), [[2n, 'kept']]);
  },
  120_000,
);

(SKIP_PLAINTEXT_ONLY ? test.skip : test)(
  'close() while commitTransaction() is pending: both settle',
  async () => {
    const [topic] = await newTopic('close-pending');
    const producer = transactional();
    try {
      await producer.initTransactions();
      await producer.beginTransaction();
      await producer.send(record(topic, 'value'));
    } catch (e) {
      await producer.close({ timeout: 0 });
      throw e;
    }
    let settled = false;
    const commit = producer.commitTransaction().finally(() => (settled = true));
    assert.equal(settled, false);
    const closing = producer.close();
    /** @type {ReturnType<typeof setTimeout> | undefined} */
    let timer;
    const outcomes = await Promise.race([
      Promise.allSettled([commit, closing]),
      new Promise((_, reject) => (timer = setTimeout(() => reject(new Error('commit or close did not settle')), 60_000))),
    ]).finally(() => clearTimeout(timer));
    const [committed, closed] = /** @type {PromiseSettledResult<unknown>[]} */ (outcomes);
    assert.equal(closed.status, 'fulfilled', String(closed.status === 'rejected' && closed.reason));
    if (committed.status === 'fulfilled') {
      assert.deepEqual(await read(topic, 'read_committed', 1), [[0n, 'value']]);
    } else {
      assert.ok(committed.reason instanceof Error, String(committed.reason));
    }
  },
  120_000,
);
