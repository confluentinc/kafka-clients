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

// CLIENT_VERSION=3: this repository's client (@confluentinc/kafka-javascript
// 4.x on the Rust core), configured with Java's keys as the Rust and the
// Python and .NET Rust-core harnesses are. The package is loaded by its own
// name (Node's self-reference), from the dist/ of `make -C javascript build`.

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { endsPartition, jaasConfig } = require('../performance_common');

const LABEL = '@confluentinc/kafka-javascript (this repository, on the Rust core)';

/**
 * The SASL keys of Java's configuration.
 *
 * @param {{securityProtocol: string, mechanism: string, username: string, password: string} | null} sasl the settings
 * @returns {Record<string, string>} the keys
 */
function saslConfig(sasl) {
  if (sasl === null) return {};
  return { 'security.protocol': sasl.securityProtocol, 'sasl.mechanism': sasl.mechanism, 'sasl.jaas.config': jaasConfig(sasl) };
}

/**
 * The producer settings of the producer and transactional tests, in Java's
 * keys, as the Python Rust-core harness sets them.
 *
 * @param {object} c the run's settings
 * @param {boolean} transactional whether a transactional producer (it takes no acks, idempotence or strategy)
 * @returns {Record<string, string>} the configuration
 */
function producerConfig(c, transactional) {
  const conf = { 'bootstrap.servers': c.bootstrapServers, ...saslConfig(c.sasl) };
  if (c.useDefaults) return conf;
  if (!transactional) {
    conf.acks = c.acks;
    conf['enable.idempotence'] = String(c.enableIdempotence);
    // The strategy the test sets, else `full`, the core's default, as the
    // Python harness: the core's non-blocking send fails a record whose
    // incremental append has to start over (KAFKA-21470), so `incremental`
    // is a test of its own.
    conf['buffer.memory.allocation.strategy'] = c.bufferMemoryAllocationStrategy || 'full';
  }
  conf['batch.size'] = String(c.batchSize);
  conf['max.request.size'] = String(c.maxRequestSize);
  conf['compression.type'] = c.compressionType;
  if (c.maxInFlight !== null) conf['max.in.flight.requests.per.connection'] = String(c.maxInFlight);
  if (c.bufferMemory !== null) conf['buffer.memory'] = String(c.bufferMemory);
  conf['linger.ms'] = String(c.lingerMs);
  return conf;
}

/**
 * A future's value, or the error it failed with: the cause of the
 * ExecutionError its get() rejects with, as the other backends reject with
 * theirs.
 *
 * @param {any} future the KafkaFuture
 * @returns {Promise<any>} its value
 */
async function futureValue(future) {
  try {
    return await future.get();
  } catch (e) {
    throw e instanceof ExecutionError && e.cause instanceof Error ? e.cause : e;
  }
}

/**
 * Whether a RecordMetadata is a record delivered to `topic`, as the Python
 * harness checks it.
 *
 * @param {any} m the metadata
 * @param {string} topic the topic
 * @returns {boolean} whether it verifies
 */
function verifyMetadata(m, topic) {
  return m !== null && m !== undefined && m.hasOffset && m.offset >= 0n && m.partition >= 0 && m.topic === topic && m.timestamp >= 0n;
}

/**
 * The producer test's backend: a measured send awaits send(), which resolves
 * at the hand-over (where Java's blocking send() returns), and stamps the
 * latency in the record's callback; the loop never awaits the future's get().
 */
class Producer {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   */
  constructor(c, messages) {
    this.label = LABEL;
    this.topic = c.topic;
    this.config = producerConfig(c, false);
    this.bufferMemoryAllocationStrategy = c.useDefaults ? null : this.config['buffer.memory.allocation.strategy'];
    // One immutable record per pre-generated message, reused as Java allows.
    this.records = messages.map(([key, value]) => new ProducerRecord({ topic: c.topic, partition: null, key, value }));
    this.producer = null;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config };
  }

  /** Creates the producer. */
  async connect() {
    this.producer = new KafkaProducer({ configs: this.config });
  }

  /**
   * A warmup send: waits for the delivery.
   *
   * @param {number} i the message's index
   * @returns {Promise<any>} the metadata; rejects with the delivery's error
   */
  async sendAndWait(i) {
    return futureValue(await this.producer.send({ record: this.records[i] }));
  }

  /**
   * A measured send. `complete(metadata, error, startMs)` runs from the
   * record's callback, a block that returns nothing: a callback returning a
   * value is awaited by the client as a Promise, which costs throughput.
   *
   * @param {number} i the message's index
   * @param {number} startMs the latency's start
   * @param {(metadata: any, error: unknown, startMs: number) => void} complete the completion
   * @returns {Promise<unknown>} the hand-over, which the loop awaits
   */
  send(i, startMs, complete) {
    return this.producer.send({
      record: this.records[i],
      callback: ({ metadata, exception }) => {
        complete(metadata, exception, startMs);
      },
    });
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} metadata its metadata
   * @returns {boolean} whether it verifies
   */
  verify(metadata) {
    return verifyMetadata(metadata, this.topic);
  }

  /** Java's flush(): resolves once every record sent before it completed. */
  async flush() {
    await this.producer.flush();
  }

  /** Closes the producer. */
  async close() {
    if (this.producer !== null) await this.producer.close();
    this.producer = null;
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return {};
  }
}

/**
 * The consumer test's backend: a poll() loop, as Java's application thread
 * runs one. Key and value are the default Buffers over the fetched bytes, so
 * reading them adds no copy to what is measured.
 */
class Consumer {
  /**
   * @param {object} cfg the run's settings
   */
  constructor(cfg) {
    this.label = LABEL;
    this.topic = cfg.topic;
    this.pollTimeoutMs = cfg.pollTimeoutMs;
    // A prefilled topic's end offsets, or null with a live load.
    this.ends = cfg.prefilledEnds;
    const tuning = {};
    if (cfg.fetchMinBytes !== null) tuning['fetch.min.bytes'] = String(cfg.fetchMinBytes);
    if (cfg.maxPartitionFetchBytes !== null) tuning['max.partition.fetch.bytes'] = String(cfg.maxPartitionFetchBytes);
    if (cfg.fetchMaxWaitMs !== null) tuning['fetch.max.wait.ms'] = String(cfg.fetchMaxWaitMs);
    if (cfg.maxPollRecords !== null) tuning['max.poll.records'] = String(cfg.maxPollRecords);
    this.config = {
      'bootstrap.servers': cfg.bootstrapServers,
      'group.id': cfg.groupId,
      'group.protocol': 'consumer',
      'client.id': 'javascript-rust-consumer-perf',
      'auto.offset.reset': this.ends === null ? 'latest' : 'earliest',
      'enable.auto.commit': 'true',
      // The system sizes the socket's receive buffer, as it does for the other
      // two clients. At the default, Java's 64 KiB, a large record takes
      // several network round trips.
      'receive.buffer.bytes': '-1',
      ...tuning,
      ...saslConfig(cfg.sasl),
    };
    this.consumer = null;
    this.running = false;
    this.loop = null;
    this.assigned = false;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config };
  }

  /**
   * Subscribes and starts the poll loop, which hands each poll's records to
   * `sink` until close().
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  async start(sink) {
    const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
    const { WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
    this.consumer = new KafkaConsumer({ configs: this.config });
    await this.consumer.subscribe([this.topic]);
    this.running = true;
    this.loop = (async () => {
      try {
        while (this.running) {
          const records = await this.consumer.poll(this.pollTimeoutMs);
          // Only until the group is joined, which is all the harness asks:
          // between polls, as the consumer takes one call at a time.
          if (!this.assigned) this.assigned = this.consumer.assignment().size > 0;
          if (records.isEmpty()) continue;
          sink.batch(Date.now());
          for (const r of records) {
            const value = r.value;
            const key = r.key;
            sink.record(Number(r.timestamp), (value === null ? 0 : value.length) + (key === null ? 0 : key.length));
          }
          if (this.ends !== null) await this.#rewind(records);
        }
      } catch (e) {
        if (!(e instanceof WakeupError) || this.running) sink.failed(e);
      }
    })();
  }

  /**
   * Sends each partition that a poll read to its end back to its first record.
   *
   * @param {any} records the poll's records
   */
  async #rewind(records) {
    for (const [partition, next] of records.nextOffsets()) {
      if (endsPartition(this.ends, partition.partition, next.offset - 1n)) await this.consumer.seek({ partition, offset: 0n });
    }
  }

  /**
   * Whether the consumer has partitions.
   *
   * @returns {boolean} whether it has
   */
  isAssigned() {
    return this.assigned;
  }

  /** Ends the poll loop (waking a poll that waits) and closes the consumer. */
  async close() {
    if (this.consumer === null) return;
    this.running = false;
    this.consumer.wakeup();
    await this.loop;
    await this.consumer.close();
    this.consumer = null;
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return {};
  }
}

/**
 * How a transactional call's error is handled, as Java's transactional
 * producer documents it: `fatal` (the producer cannot go on: fenced, out of
 * sequence, not authorized), `retriable` (the call may be made again) or
 * `abortable` (the transaction is aborted).
 *
 * @param {unknown} e the error
 * @returns {'fatal' | 'retriable' | 'abortable'} the kind
 */
function classify(e) {
  const errors = require('@confluentinc/kafka-javascript/common/errors');
  if (e instanceof errors.ProducerFencedError || e instanceof errors.OutOfOrderSequenceError || e instanceof errors.AuthorizationError) {
    return 'fatal';
  }
  if (e instanceof errors.RetriableError) return 'retriable';
  return 'abortable';
}

/**
 * One transactional producer of the transactional test. A send awaits the
 * hand-over, as in the producer test; the record's future is read after the
 * commit, to verify it.
 */
class Transactional {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   * @param {string} transactionalId its transactional.id
   */
  constructor(c, messages, transactionalId) {
    this.label = LABEL;
    this.topic = c.topic;
    this.config = {
      ...producerConfig(c, true),
      'transactional.id': transactionalId,
      'client.id': `javascript-rust-txn-${transactionalId}`,
    };
    this.records = messages.map(([key, value]) => new ProducerRecord({ topic: c.topic, partition: null, key, value }));
    this.producer = null;
    this.futures = [];
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config };
  }

  /** Creates the producer and initializes its transactions. */
  async init() {
    if (this.producer === null) this.producer = new KafkaProducer({ configs: this.config });
    await this.producer.initTransactions();
  }

  /** Begins a transaction. */
  async begin() {
    this.futures = [];
    await this.producer.beginTransaction();
  }

  /**
   * Sends a record: message `i`, or `key` and `value` when `i` is -1.
   *
   * @param {number} i the message's index, or -1
   * @param {Buffer | null} key the key when `i` is -1
   * @param {Buffer | null} value the value when `i` is -1
   * @returns {Promise<void>} the hand-over; rejects when the producer refuses the record
   */
  async send(i, key, value) {
    const record = i >= 0 ? this.records[i] : new ProducerRecord({ topic: this.topic, partition: null, key, value });
    this.futures.push(await this.producer.send({ record }));
  }

  /**
   * Adds the consumed offsets to the transaction.
   *
   * @param {any} offsets the EOS consumer's offsets
   * @param {EosConsumer} consumer the EOS consumer
   */
  async sendOffsets(offsets, consumer) {
    await this.producer.sendOffsetsToTransaction({ offsets, groupMetadata: consumer.groupMetadata() });
  }

  /** Commits the transaction, sending its records first. */
  async commit() {
    await this.producer.commitTransaction();
  }

  /** Aborts the transaction. */
  async abort() {
    await this.producer.abortTransaction();
  }

  /**
   * The outcome of each record of the transaction, in order. After the
   * commit every future is done, so each is read at once (`getNow`), without
   * a Promise per record; one still pending is awaited.
   *
   * @returns {Promise<Array<{metadata: any, error: unknown}>>} the outcomes
   */
  async delivered() {
    const out = [];
    for (const f of this.futures) {
      try {
        const metadata = f.getNow(null);
        out.push({ metadata: metadata !== null ? metadata : await futureValue(f), error: null });
      } catch (e) {
        out.push({ metadata: null, error: e instanceof ExecutionError && e.cause instanceof Error ? e.cause : e });
      }
    }
    return out;
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} metadata its metadata
   * @returns {boolean} whether it verifies
   */
  verify(metadata) {
    return verifyMetadata(metadata, this.topic);
  }

  /**
   * How an error of a transactional call is handled.
   *
   * @param {unknown} e the error
   * @returns {'fatal' | 'retriable' | 'abortable'} the kind
   */
  classify(e) {
    return classify(e);
  }

  /** Closes the producer. */
  async close() {
    if (this.producer !== null) await this.producer.close();
    this.producer = null;
  }
}

/**
 * The consumer of a TXN_MODE=eos test: KIP-848, no auto-commit (the offsets
 * go with the transaction), read_committed, from the earliest offset, at most
 * RECORDS_PER_TRANSACTION records a poll.
 */
class EosConsumer {
  /**
   * @param {object} c the run's settings
   */
  constructor(c) {
    this.sourceTopic = c.sourceTopic;
    this.config = {
      'bootstrap.servers': c.bootstrapServers,
      'group.id': c.groupId,
      'group.protocol': 'consumer',
      'enable.auto.commit': 'false',
      'auto.offset.reset': 'earliest',
      'isolation.level': 'read_committed',
      'client.id': `javascript-rust-txn-consumer-${c.groupId}`,
      'max.poll.records': String(c.recordsPerTransaction),
      ...saslConfig(c.sasl),
    };
    this.consumer = null;
  }

  /** Creates the consumer and subscribes to the source topic. */
  async start() {
    const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
    this.consumer = new KafkaConsumer({ configs: this.config });
    await this.consumer.subscribe([this.sourceTopic]);
  }

  /**
   * One poll: its records' keys and values, and the offsets to commit.
   *
   * @param {number} timeoutMs how long to wait for a record
   * @returns {Promise<{records: Array<[Buffer | null, Buffer | null]>, offsets: any}>} the poll
   */
  async poll(timeoutMs) {
    const polled = await this.consumer.poll(timeoutMs);
    const records = [];
    for (const r of polled) records.push([r.key, r.value]);
    return { records, offsets: records.length > 0 ? polled.nextOffsets() : null };
  }

  /**
   * The consumer group's metadata, for sendOffsetsToTransaction.
   *
   * @returns {any} the metadata
   */
  groupMetadata() {
    return this.consumer.groupMetadata();
  }

  /** Closes the consumer. */
  async close() {
    if (this.consumer !== null) await this.consumer.close();
    this.consumer = null;
  }
}

module.exports = {
  Producer,
  Consumer,
  Transactional,
  EosConsumer,
  producerConfig,
  saslConfig,
  futureValue,
  verifyMetadata,
  classify,
  LABEL,
};
