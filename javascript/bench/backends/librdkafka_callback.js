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

// CLIENT_VERSION=2-callback: the librdkafka-based @confluentinc/kafka-javascript
// 1.x (baseline/) through its callback-based API (`new Kafka.Producer()`,
// `new Kafka.KafkaConsumer()`), the one node-rdkafka has. The KafkaJS API of
// librdkafka.js is a layer on top of it. Both arms get the same librdkafka
// settings and the same bound on the records in flight, so they differ in the
// API alone. README.md, "The callback API", says how each call is used.

const { endsPartition, sleep } = require('../performance_common');
const {
  Producer: KafkaJSApiProducer,
  Consumer: KafkaJSApiConsumer,
  consumerConfig,
  transactionalConfig,
  eosConsumerConfig,
  loadClient,
  isQueueFull,
} = require('./librdkafka');

/** The API's name in the harness's output. */
const API = 'callback API';

/** Client errors are logged for the first this many, then dropped. */
const ERROR_LOG_LIMIT = 20;

/** The most memory (RSS) a consumer in flowing mode may take, and how often it is checked, in records. */
const FLOWING_MAX_RSS_BYTES = 8 * 1024 ** 3;
const FLOWING_RSS_CHECK_EVERY = 10000;

/** A paused consumer's flow has ended once no record came for this long. */
const FLOWING_QUIET_MS = 100;

/**
 * Calls a method whose last parameter is a callback.
 *
 * @param {any} client the client
 * @param {string} method the method
 * @param {...any} args its other arguments
 * @returns {Promise<any>} what it calls back with; rejects with its error
 */
function call(client, method, ...args) {
  return new Promise((resolve, reject) => {
    client[method](...args, (error, value) => (error ? reject(error) : resolve(value)));
  });
}

/**
 * Logs what a client reports outside a call, such as a lost connection.
 *
 * @param {any} client the client
 */
function logErrors(client) {
  let logged = 0;
  client.on('event.error', (e) => {
    logged += 1;
    if (logged <= ERROR_LOG_LIMIT) console.error(`librdkafka: ${e.message}`);
  });
}

/**
 * Connects a producer. Its delivery reports are polled on librdkafka's
 * background thread, as the package's documentation advises for high-throughput
 * producers and as its KafkaJS API does.
 *
 * @param {object} config librdkafka's settings
 * @param {(error: any, report: any) => void} delivered what runs for each delivery report
 * @returns {Promise<any>} the producer
 */
async function connectProducer(config, delivered) {
  const { Kafka } = loadClient(API);
  const producer = new Kafka.Producer({ ...config, dr_cb: true });
  producer.on('delivery-report', delivered);
  logErrors(producer);
  await call(producer, 'connect', {});
  producer.setPollInBackground(true);
  return producer;
}

/**
 * Connects a consumer and subscribes it. The client takes the topic's settings
 * as a second argument, which is left out: given one, even an empty one, it
 * drops those in `config`, auto.offset.reset among them.
 *
 * @param {object} config librdkafka's settings
 * @param {string} topic the topic
 * @returns {Promise<any>} the consumer
 */
async function connectConsumer(config, topic) {
  const { Kafka } = loadClient(API);
  const consumer = new Kafka.KafkaConsumer(config);
  logErrors(consumer);
  await call(consumer, 'connect', {});
  consumer.subscribe([topic]);
  return consumer;
}

/**
 * Whether a delivery report verifies: an offset and a partition of the topic.
 *
 * @param {any} report the delivery report
 * @param {string} topic the topic
 * @returns {boolean} whether it verifies
 */
function verifyReport(report, topic) {
  return report !== null && report !== undefined && report.offset >= 0 && report.partition >= 0 && report.topic === topic;
}

/**
 * The producer: produce() puts a record in librdkafka's queue, and its delivery
 * report brings back the opaque it was given, here its completion. The bound on
 * the records in flight, the event loop's turns and the retry of a full queue
 * work as in the KafkaJS API's arm.
 */
class Producer extends KafkaJSApiProducer {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   */
  constructor(c, messages) {
    super(c, messages);
    this.label = loadClient(API).label;
  }

  /** Creates and connects the producer. */
  async connect() {
    this.producer = await connectProducer(this.config, (error, report) => {
      this.released();
      if (error) report.opaque(null, error);
      else report.opaque(report, null);
    });
  }

  /**
   * Sends message `i`, calling `done(report, error)` once; a full queue sends
   * it again after 1 ms.
   *
   * @param {number} i the message's index
   * @param {(report: any, error: unknown) => void} done its completion
   */
  produce(i, done) {
    const { key, value } = this.messages[i];
    try {
      this.producer.produce(this.topic, null, value, key, null, done);
    } catch (e) {
      this.refused(i, done, e);
    }
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} report its delivery report
   * @returns {boolean} whether it verifies
   */
  verify(report) {
    return verifyReport(report, this.topic);
  }

  /**
   * One flush.
   *
   * @param {number} timeoutMs the most it waits
   * @returns {Promise<void>} once the queue is empty; rejects on the timeout
   */
  flushOnce(timeoutMs) {
    return call(this.producer, 'flush', timeoutMs);
  }

  /** Disconnects the producer. */
  async close() {
    const producer = this.producer;
    this.producer = null;
    if (producer !== null) await call(producer, 'disconnect', 5000);
  }
}

/**
 * The consumer, in one of the API's two modes. By default it reads batches:
 * consume(n, cb), asked for again as soon as one is handled. With POLL_SINGLE it
 * flows: consume(cb), which calls back with one record at a time from a thread
 * of its own.
 *
 * Flowing mode has no back-pressure: the thread queues every record librdkafka
 * has for the event loop, however far behind the event loop is. So the run
 * fails once the process holds FLOWING_MAX_RSS_BYTES, before the machine it
 * shares with the driver and the load runs out of memory.
 */
class Consumer extends KafkaJSApiConsumer {
  /**
   * @param {object} cfg the run's settings
   */
  constructor(cfg) {
    super(cfg);
    this.label = loadClient(API).label;
    this.config = consumerConfig(cfg);
    // The records flowing mode has handed over, those after a close included.
    this.flowed = 0;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config, 'harness.read': this.pollSingle ? 'consume(cb)' : `consume(${this.batchSize}, cb)` };
  }

  /**
   * Connects, subscribes and hands what it reads to `sink` until close().
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  async start(sink) {
    this.consumer = await connectConsumer(this.config, this.topic);
    if (this.pollSingle) this.#flow(sink);
    else this.#readBatches(sink);
  }

  /**
   * Flowing mode.
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  #flow(sink) {
    let untilCheck = FLOWING_RSS_CHECK_EVERY;
    let failed = false;
    const fail = (e) => {
      failed = true;
      sink.failed(e);
    };
    this.consumer.consume((error, message) => {
      this.flowed += 1;
      // What the thread had queued still comes after a close or a failure.
      if (this.consumer === null || failed) return;
      if (error) {
        fail(error);
        return;
      }
      sink.batch(Date.now());
      this.#record(sink, message);
      untilCheck -= 1;
      if (untilCheck > 0) return;
      untilCheck = FLOWING_RSS_CHECK_EVERY;
      const rss = process.memoryUsage.rss();
      if (rss > FLOWING_MAX_RSS_BYTES) {
        fail(new Error(`flowing mode queues records faster than the event loop takes them: ${(rss / 1024 ** 3).toFixed(1)} GiB of memory`));
      }
    });
  }

  /**
   * Batches: the next read starts when one is handled.
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  #readBatches(sink) {
    const read = () => {
      this.consumer.consume(this.batchSize, (error, messages) => {
        if (this.consumer === null) return;
        if (error) {
          sink.failed(error);
          return;
        }
        if (messages.length > 0) sink.batch(Date.now());
        for (const m of messages) this.#record(sink, m);
        read();
      });
    };
    read();
  }

  /**
   * One record. A prefilled topic's partition goes back to its first record
   * once it was read to its end.
   *
   * @param {{record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   * @param {any} m the message
   */
  #record(sink, m) {
    sink.record(m.timestamp, (m.value ? m.value.length : 0) + (m.key ? m.key.length : 0));
    if (!endsPartition(this.ends, m.partition, m.offset)) return;
    this.consumer.seek({ topic: this.topic, partition: m.partition, offset: 0 }, 1000, (e) => {
      if (e) sink.failed(e);
    });
  }

  /**
   * Whether the consumer has partitions.
   *
   * @returns {boolean} whether it has
   */
  isAssigned() {
    try {
      return this.consumer !== null && this.consumer.assignments().length > 0;
    } catch {
      return false;
    }
  }

  /**
   * Ends a flow. A disconnect() while the thread's queue still holds records
   * never answers: the client drops them without freeing them, and librdkafka
   * waits for them. So the partitions are paused and the queue runs empty first.
   *
   * @param {any} consumer the consumer
   */
  async #endFlow(consumer) {
    consumer.pause(consumer.assignments());
    let before;
    do {
      before = this.flowed;
      await sleep(FLOWING_QUIET_MS);
    } while (this.flowed !== before);
  }

  /** Stops reading and disconnects. */
  async close() {
    const consumer = this.consumer;
    this.consumer = null;
    if (consumer === null) return;
    if (this.pollSingle) await this.#endFlow(consumer);
    await call(consumer, 'disconnect');
  }
}

/**
 * How a transactional call's error is handled, from the flags the callback
 * API's errors carry for the transactional producer.
 *
 * @param {any} e the error
 * @returns {'fatal' | 'retriable' | 'abortable'} the kind
 */
function classify(e) {
  if (e !== null && typeof e === 'object') {
    if (e.isFatal === true) return 'fatal';
    if (e.isRetriable === true) return 'retriable';
  }
  return 'abortable';
}

/**
 * One transactional producer of the transactional test. Its control calls keep
 * the API's own time limit, 5 s, which is also what the KafkaJS API gives them.
 * The queued records are flushed before an abort and, in a TXN_MODE=eos test,
 * before every control call, for the reasons librdkafka.js gives.
 */
class Transactional {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   * @param {string} transactionalId its transactional.id
   */
  constructor(c, messages, transactionalId) {
    this.label = loadClient(API).label;
    this.topic = c.topic;
    this.eos = c.eos;
    this.config = transactionalConfig(c, transactionalId);
    this.messages = messages;
    this.producer = null;
    this.transaction = null;
    // Records librdkafka's full queue refused, in order, and what hands them
    // over again: a control call waits for it, so none lands after the call.
    this.refused = [];
    this.handingOver = null;
    this.queueFullRetries = 0;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config };
  }

  /** Creates and connects the producer and initializes the transactions (a fresh producer each attempt). */
  async init() {
    await this.close().catch(() => {});
    const producer = await connectProducer(this.config, (error, report) => {
      this.#settle(report.opaque, error ? null : report, error || null);
    });
    try {
      await call(producer, 'initTransactions');
    } catch (e) {
      await call(producer, 'disconnect', 5000).catch(() => {});
      throw e;
    }
    this.producer = producer;
  }

  /** Begins a transaction. */
  async begin() {
    this.transaction = { outcomes: [], undelivered: 0, allDelivered: null };
    await call(this.producer, 'beginTransaction');
  }

  /**
   * Keeps a record's outcome for delivered().
   *
   * @param {{transaction: any, metadata: any, error: unknown}} outcome the record's
   * @param {any} report its delivery report, or null
   * @param {unknown} error its error, or null
   */
  #settle(outcome, report, error) {
    outcome.metadata = report;
    outcome.error = error;
    const t = outcome.transaction;
    t.undelivered -= 1;
    if (t.undelivered === 0 && t.allDelivered !== null) t.allDelivered();
  }

  /**
   * Hands one record to librdkafka.
   *
   * @param {{key: Buffer | null, value: Buffer | null, outcome: any}} r the record
   * @returns {boolean} false when its queue is full
   */
  #hand({ key, value, outcome }) {
    if (this.producer === null) {
      this.#settle(outcome, null, new Error('the producer is closed'));
      return true;
    }
    try {
      this.producer.produce(this.topic, null, value, key, null, outcome);
    } catch (e) {
      if (isQueueFull(e)) {
        this.queueFullRetries += 1;
        return false;
      }
      this.#settle(outcome, null, e);
    }
    return true;
  }

  /** Hands the refused records over again, in order, every 1 ms until librdkafka has taken them all. */
  async #handOver() {
    while (this.refused.length > 0) {
      await sleep(1);
      const stillFull = this.refused.findIndex((r) => !this.#hand(r));
      this.refused.splice(0, stillFull === -1 ? this.refused.length : stillFull);
    }
    this.handingOver = null;
  }

  /**
   * Sends a record: message `i`, or `key` and `value` when `i` is -1.
   *
   * @param {number} i the message's index, or -1
   * @param {Buffer | null} key the key when `i` is -1
   * @param {Buffer | null} value the value when `i` is -1
   * @returns {undefined} nothing to wait for
   */
  send(i, key, value) {
    const outcome = { transaction: this.transaction, metadata: null, error: null };
    this.transaction.outcomes.push(outcome);
    this.transaction.undelivered += 1;
    const r = i >= 0 ? { key: this.messages[i][0], value: this.messages[i][1], outcome } : { key, value, outcome };
    if (this.refused.length === 0 && this.#hand(r)) return undefined;
    this.refused.push(r);
    if (this.handingOver === null) this.handingOver = this.#handOver();
    return undefined;
  }

  /** Before a control call: librdkafka has every record and, in a TXN_MODE=eos test, has delivered them. */
  async #allTaken() {
    if (this.handingOver !== null) await this.handingOver;
    if (this.eos) await call(this.producer, 'flush', 30000);
  }

  /**
   * Adds the consumed offsets to the transaction.
   *
   * @param {any} offsets the EOS consumer's offsets
   * @param {any} consumer the EOS consumer
   */
  async sendOffsets(offsets, consumer) {
    await this.#allTaken();
    await call(this.producer, 'sendOffsetsToTransaction', offsets, consumer.consumer);
  }

  /** Commits the transaction (librdkafka flushes first). */
  async commit() {
    await this.#allTaken();
    await call(this.producer, 'commitTransaction');
  }

  /** Aborts the transaction, its queued records flushed first. A flush that fails is left to the abort to report. */
  async abort() {
    if (this.handingOver !== null) await this.handingOver;
    await call(this.producer, 'flush', 30000).catch(() => {});
    await call(this.producer, 'abortTransaction');
  }

  /**
   * The outcome of each record of the transaction, in order.
   *
   * @returns {Promise<Array<{metadata: any, error: unknown}>>} the outcomes, once every record has one
   */
  async delivered() {
    const t = this.transaction;
    if (t.undelivered > 0) {
      await new Promise((resolve) => {
        t.allDelivered = resolve;
      });
    }
    return t.outcomes;
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} report its delivery report
   * @returns {boolean} whether it verifies
   */
  verify(report) {
    return verifyReport(report, this.topic);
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

  /** Disconnects the producer. */
  async close() {
    const producer = this.producer;
    this.producer = null;
    if (producer !== null) await call(producer, 'disconnect', 5000);
  }
}

/**
 * The offsets to commit for a poll's messages: per partition, its highest
 * offset plus one.
 *
 * @param {any[]} messages the messages
 * @returns {Array<{topic: string, partition: number, offset: number}>} the offsets
 */
function nextOffsets(messages) {
  const next = new Map();
  for (const { topic, partition, offset } of messages) {
    const known = next.get(partition);
    if (known === undefined || offset >= known.offset) next.set(partition, { topic, partition, offset: offset + 1 });
  }
  return [...next.values()];
}

/** The consumer of a TXN_MODE=eos test: a poll is one consume() of up to RECORDS_PER_TRANSACTION records. */
class EosConsumer {
  /**
   * @param {object} c the run's settings
   */
  constructor(c) {
    this.sourceTopic = c.sourceTopic;
    this.maxRecords = c.recordsPerTransaction;
    this.config = eosConsumerConfig(c);
    this.consumer = null;
  }

  /** Connects and subscribes. */
  async start() {
    this.consumer = await connectConsumer(this.config, this.sourceTopic);
  }

  /**
   * One poll: the records' keys and values, and the offsets to commit.
   *
   * @param {number} timeoutMs how long to wait for a record
   * @returns {Promise<{records: Array<[Buffer | null, Buffer | null]>, offsets: any}>} the poll
   */
  async poll(timeoutMs) {
    this.consumer.setDefaultConsumeTimeout(timeoutMs);
    const messages = await call(this.consumer, 'consume', this.maxRecords);
    return { records: messages.map((m) => [m.key, m.value]), offsets: messages.length > 0 ? nextOffsets(messages) : null };
  }

  /** Disconnects. */
  async close() {
    const consumer = this.consumer;
    this.consumer = null;
    if (consumer !== null) await call(consumer, 'disconnect');
  }
}

module.exports = { Producer, Consumer, Transactional, EosConsumer, classify, nextOffsets, FLOWING_MAX_RSS_BYTES, FLOWING_RSS_CHECK_EVERY };
