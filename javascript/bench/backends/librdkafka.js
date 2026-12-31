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

// CLIENT_VERSION=2: the librdkafka-based @confluentinc/kafka-javascript 1.x
// (baseline/), through its KafkaJS-compatible API
// (`require('@confluentinc/kafka-javascript').KafkaJS`), configured with
// librdkafka's keys at the top of its configuration, as the Python and .NET
// librdkafka harnesses map them. No `kafkaJS` block is given: with one, the
// API forces the murmur2_random partitioner and 5 retries, where every other
// librdkafka arm runs librdkafka's own defaults (README.md, "Fairness").
// librdkafka_callback.js runs the same package through its other API, with the
// settings and the bound on records in flight of this file.

const { requireLibrdkafkaClient, baselineVersion } = require('../baseline');
const { endsPartition, sleep, yieldTurn } = require('../performance_common');

/**
 * send() never waits, so the loop yields one event-loop turn every this many
 * sends: the delivery reports, the pacing timers and the metrics collector run
 * on the event loop. The client hands over at most 100 delivery reports a turn,
 * so the loop has to send clearly fewer than 100: at 100, the reports a pause
 * of the loop left behind never drain, and above it they pile up until
 * buffer.memory is full. Either way a record's latency measures the pile.
 */
const YIELD_EVERY = 50;

/** librdkafka's batch.size ceiling (its configuration range). */
const LIBRDKAFKA_MAX_BATCH_SIZE = 2147483647;

/** librdkafka's ERR__QUEUE_FULL. */
const QUEUE_FULL = -184;

/**
 * The client, with the name the harness prints.
 *
 * @param {string} api the API the harness uses it through
 * @returns {{Kafka: any, KafkaJS: any, label: string}} the module, its KafkaJS API and the name
 */
function loadClient(api = 'KafkaJS API') {
  const Kafka = requireLibrdkafkaClient();
  return {
    Kafka,
    KafkaJS: Kafka.KafkaJS,
    label: `@confluentinc/kafka-javascript ${baselineVersion('@confluentinc/kafka-javascript')} (librdkafka ${Kafka.librdkafkaVersion}), ${api}`,
  };
}

/**
 * The SASL keys of librdkafka's configuration.
 *
 * @param {{securityProtocol: string, mechanism: string, username: string, password: string} | null} sasl the settings
 * @returns {Record<string, string>} the keys
 */
function saslConfig(sasl) {
  if (sasl === null) return {};
  return {
    'security.protocol': sasl.securityProtocol,
    'sasl.mechanism': sasl.mechanism,
    'sasl.username': sasl.username,
    'sasl.password': sasl.password,
  };
}

/**
 * The producer settings of the producer and transactional tests, in
 * librdkafka's keys, as the Python librdkafka harness sets them.
 *
 * @param {object} c the run's settings
 * @param {boolean} transactional whether a transactional producer (it takes no acks or idempotence)
 * @returns {Record<string, unknown>} the configuration
 */
function producerConfig(c, transactional) {
  const conf = { 'bootstrap.servers': c.bootstrapServers, ...saslConfig(c.sasl) };
  if (c.useDefaults) return conf;
  if (!transactional) {
    conf.acks = c.acks;
    conf['enable.idempotence'] = c.enableIdempotence;
  }
  conf['batch.size'] = Math.min(c.batchSize, LIBRDKAFKA_MAX_BATCH_SIZE);
  // librdkafka's name for max.request.size.
  conf['message.max.bytes'] = c.maxRequestSize;
  conf['compression.type'] = c.compressionType;
  if (c.maxInFlight !== null) conf['max.in.flight.requests.per.connection'] = c.maxInFlight;
  if (c.bufferMemory !== null) {
    // buffer.memory as librdkafka's queue bound, in KiB, with no bound on
    // the message count.
    conf['queue.buffering.max.kbytes'] = Math.floor(c.bufferMemory / 1024);
    conf['queue.buffering.max.messages'] = 2147483647;
  }
  conf['linger.ms'] = c.lingerMs;
  // CRC-32 key hashing, the Rust client's default and librdkafka's own:
  // explicit, as in the Python and .NET harnesses.
  conf.partitioner = 'consistent_random';
  return conf;
}

/**
 * Whether an error is librdkafka's full local queue.
 *
 * @param {any} e the error
 * @returns {boolean} whether it is
 */
function isQueueFull(e) {
  if (e === null || e === undefined) return false;
  if (e.code === QUEUE_FULL) return true;
  return /queue full/i.test(String(e.message || e));
}

/**
 * Whether a send() result verifies: KafkaJS's RecordMetadata of one record
 * sent to `topic`. The API reports no timestamp.
 *
 * @param {any} m the RecordMetadata
 * @param {string} topic the topic
 * @returns {boolean} whether it verifies
 */
function verifyMetadata(m, topic) {
  return m !== null && m !== undefined && Number(m.baseOffset) >= 0 && m.partition >= 0 && m.topicName === topic;
}

/**
 * The producer test's backend: one `send({ topic, messages: [record] })` per
 * record, not awaited. Two bounds stand in for Java's buffer.memory:
 *
 * - librdkafka's queue (`queue.buffering.max.kbytes`), which covers a record
 *   until librdkafka hands its delivery report to the client;
 * - the harness's own bound on records sent and not yet completed. Once
 *   acknowledged, a record's delivery report waits in the client's C++
 *   dispatcher, an unbounded queue the event loop drains at most 100 at a
 *   time; at a high rate the reports outpace the loop and pile up (RSS in
 *   GB, latency growing with the run). send() waits while the bytes sent and
 *   not completed reach buffer.memory, as Java's send() blocks on it, and
 *   results.json counts the waits.
 *
 * The API rejects a record librdkafka's queue refuses (`Local: Queue full`)
 * instead of waiting; the harness sends it again after 1 ms, as the Python
 * and .NET harnesses do, and counts it.
 */
class Producer {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   */
  constructor(c, messages) {
    const client = loadClient();
    this.KafkaJS = client.KafkaJS;
    this.label = client.label;
    this.topic = c.topic;
    this.config = producerConfig(c, false);
    this.messages = messages.map(([key, value]) => ({ key, value }));
    const [k0, v0] = messages[0] || [null, null];
    const recordBytes = Math.max(1, (k0 ? k0.length : 0) + (v0 ? v0.length : 0));
    const bound = c.bufferMemory !== null ? c.bufferMemory : 32 * 1024 * 1024;
    this.maxOutstanding = Math.max(1, Math.floor(bound / recordBytes));
    // A waiting send() resumes once a batch's worth of the bound is free, as
    // Java's send() blocked in BufferPool.allocate() resumes when a completed
    // batch returns its batch.size bytes, then fills the new batch without
    // waiting: one wake-up per batch, not one per record.
    const batchRecords = Math.max(1, Math.floor(c.batchSize / recordBytes));
    this.resumeBelow = Math.max(1, this.maxOutstanding - Math.min(batchRecords, Math.floor(this.maxOutstanding / 2)));
    this.outstanding = 0;
    this.waiter = null;
    this.producer = null;
    this.sends = 0;
    this.queueFullRetries = 0;
    this.bufferMemoryWaits = 0;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return {
      ...this.config,
      'harness.max.outstanding.records': this.maxOutstanding,
      'harness.resume.below.records': this.resumeBelow,
    };
  }

  /** Creates and connects the producer. */
  async connect() {
    const kafka = new this.KafkaJS.Kafka({});
    this.producer = kafka.producer(this.config);
    await this.producer.connect();
  }

  /** A record completed: the send the bound held back goes on once a batch's worth is free. */
  released() {
    this.outstanding -= 1;
    if (this.waiter !== null && this.outstanding <= this.resumeBelow) {
      const w = this.waiter;
      this.waiter = null;
      w();
    }
  }

  /**
   * Sends message `i`, calling `done(metadata, error)` once; a full queue
   * sends it again after 1 ms.
   *
   * @param {number} i the message's index
   * @param {(metadata: any, error: unknown) => void} done its completion
   */
  produce(i, done) {
    this.producer.send({ topic: this.topic, messages: [this.messages[i]] }).then(
      (results) => {
        this.released();
        done(results[0], null);
      },
      (error) => this.refused(i, done, error),
    );
  }

  /**
   * A send failed: a full queue is tried again after 1 ms, any other error is
   * the message's outcome.
   *
   * @param {number} i the message's index
   * @param {(metadata: any, error: unknown) => void} done its completion
   * @param {unknown} error the error
   */
  refused(i, done, error) {
    if (isQueueFull(error)) {
      this.queueFullRetries += 1;
      sleep(1).then(() => {
        // A retry the close overtook completes with the refusal.
        if (this.producer !== null) {
          this.produce(i, done);
        } else {
          this.released();
          done(null, error);
        }
      });
      return;
    }
    this.released();
    done(null, error);
  }

  /**
   * A warmup send: waits for the delivery.
   *
   * @param {number} i the message's index
   * @returns {Promise<any>} the metadata; rejects with the delivery's error
   */
  sendAndWait(i) {
    this.outstanding += 1;
    return new Promise((resolve, reject) => {
      this.produce(i, (metadata, error) => (error ? reject(error) : resolve(metadata)));
    });
  }

  /**
   * A measured send: returns undefined, or a Promise the loop awaits when the
   * bound is reached or a yield is due.
   *
   * @param {number} i the message's index
   * @param {number} startMs the latency's start
   * @param {(metadata: any, error: unknown, startMs: number) => void} complete the completion
   * @returns {Promise<void> | undefined} the wait, if any
   */
  send(i, startMs, complete) {
    this.outstanding += 1;
    this.produce(i, (metadata, error) => {
      complete(metadata, error, startMs);
    });
    this.sends += 1;
    if (this.outstanding >= this.maxOutstanding) {
      this.bufferMemoryWaits += 1;
      return new Promise((resolve) => {
        this.waiter = resolve;
      });
    }
    if (this.sends % YIELD_EVERY === 0) return yieldTurn();
    return undefined;
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} metadata its RecordMetadata
   * @returns {boolean} whether it verifies
   */
  verify(metadata) {
    return verifyMetadata(metadata, this.topic);
  }

  /**
   * One flush.
   *
   * @param {number} timeoutMs the most it waits
   * @returns {Promise<void>} once the queue is empty; rejects on the timeout
   */
  flushOnce(timeoutMs) {
    return this.producer.flush({ timeout: timeoutMs });
  }

  /**
   * Waits until librdkafka's queue is empty, as the Python harness's flush()
   * with no timeout: 30 s per call, called again on a timeout, until the run
   * is terminating.
   *
   * @param {() => boolean} isTerminating whether the run is stopping
   */
  async flush(isTerminating = () => false) {
    for (;;) {
      try {
        await this.flushOnce(30000);
        return;
      } catch (e) {
        if (isTerminating()) throw e;
        console.log(`flush: ${e instanceof Error ? e.message : e}; flushing again`);
      }
    }
  }

  /** Disconnects the producer. */
  async close() {
    if (this.producer !== null) await this.producer.disconnect();
    this.producer = null;
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return { queue_full_retries: this.queueFullRetries, buffer_memory_waits: this.bufferMemoryWaits };
  }
}

/**
 * librdkafka's settings for the consumer test.
 *
 * @param {object} cfg the run's settings
 * @returns {object} the configuration
 */
function consumerConfig(cfg) {
  const tuning = {};
  if (cfg.fetchMinBytes !== null) tuning['fetch.min.bytes'] = cfg.fetchMinBytes;
  if (cfg.maxPartitionFetchBytes !== null) tuning['fetch.message.max.bytes'] = cfg.maxPartitionFetchBytes;
  if (cfg.fetchMaxWaitMs !== null) tuning['fetch.wait.max.ms'] = cfg.fetchMaxWaitMs;
  if (!cfg.useDefaults) tuning['check.crcs'] = false;
  return {
    'bootstrap.servers': cfg.bootstrapServers,
    'group.id': cfg.groupId,
    'group.protocol': 'consumer',
    'client.id': 'javascript-librdkafka-consumer-perf',
    'auto.offset.reset': cfg.prefilledEnds === null ? 'latest' : 'earliest',
    'enable.auto.commit': true,
    ...tuning,
    ...saslConfig(cfg.sasl),
  };
}

/**
 * The consumer test's backend: the KafkaJS API's `run()`, with `eachBatch`
 * (or `eachMessage` with POLL_SINGLE). The API hands `eachBatch` 32 records
 * at a time by default; `js.consumer.max.batch.size` makes it the most a
 * Java poll returns (max.poll.records, 500 by default), as the Python and
 * .NET librdkafka harnesses batch. The fetch settings take librdkafka's
 * names at the top of the configuration: the API's `maxBytes` would set the
 * per-partition limit, not the total.
 */
class Consumer {
  /**
   * @param {object} cfg the run's settings
   */
  constructor(cfg) {
    const client = loadClient();
    this.KafkaJS = client.KafkaJS;
    this.label = client.label;
    this.topic = cfg.topic;
    this.pollSingle = cfg.pollSingle;
    // A prefilled topic's end offsets, or null with a live load.
    this.ends = cfg.prefilledEnds;
    this.batchSize = cfg.librdkafkaBatch;
    this.config = { ...consumerConfig(cfg), 'js.consumer.max.batch.size': this.batchSize };
    this.consumer = null;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config, 'harness.read': this.pollSingle ? 'eachMessage' : 'eachBatch' };
  }

  /**
   * Connects, subscribes and starts `run()`, which hands each batch to `sink`
   * until close().
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  async start(sink) {
    const kafka = new this.KafkaJS.Kafka({});
    this.consumer = kafka.consumer(this.config);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.topic] });
    const size = (m) => (m.value ? m.value.length : 0) + (m.key ? m.key.length : 0);
    const handler = this.pollSingle
      ? {
          eachMessage: async ({ partition, message }) => {
            sink.batch(Date.now());
            sink.record(Number(message.timestamp), size(message));
            this.#rewind(partition, message);
          },
        }
      : {
          eachBatch: async ({ batch }) => {
            sink.batch(Date.now());
            for (const m of batch.messages) sink.record(Number(m.timestamp), size(m));
            this.#rewind(batch.partition, batch.messages.at(-1));
          },
        };
    this.consumer.run(handler).catch((e) => sink.failed(e));
  }

  /**
   * Sends a prefilled topic's partition back to its first record once it was
   * read to its end.
   *
   * @param {number} partition the partition
   * @param {any} last the last record read from it, undefined for none
   */
  #rewind(partition, last) {
    if (last === undefined || !endsPartition(this.ends, partition, last.offset)) return;
    this.consumer.seek({ topic: this.topic, partition, offset: '0' });
  }

  /**
   * Whether the consumer has partitions.
   *
   * @returns {boolean} whether it has
   */
  isAssigned() {
    try {
      return this.consumer !== null && this.consumer.assignment().length > 0;
    } catch {
      return false;
    }
  }

  /** Stops `run()` and disconnects. */
  async close() {
    if (this.consumer === null) return;
    const c = this.consumer;
    this.consumer = null;
    await c.disconnect();
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return { batch_size: this.batchSize };
  }
}

/**
 * librdkafka's settings for one producer of the transactional test.
 *
 * @param {object} c the run's settings
 * @param {string} transactionalId its transactional.id
 * @returns {object} the configuration
 */
function transactionalConfig(c, transactionalId) {
  return {
    ...producerConfig(c, true),
    'transactional.id': transactionalId,
    'client.id': `javascript-librdkafka-txn-${transactionalId}`,
  };
}

/**
 * librdkafka's settings for the consumer of a TXN_MODE=eos test: KIP-848, no
 * auto-commit, read_committed, from the earliest offset.
 *
 * @param {object} c the run's settings
 * @returns {object} the configuration
 */
function eosConsumerConfig(c) {
  return {
    'bootstrap.servers': c.bootstrapServers,
    'group.id': c.groupId,
    'group.protocol': 'consumer',
    'enable.auto.commit': false,
    'auto.offset.reset': 'earliest',
    'isolation.level': 'read_committed',
    'client.id': `javascript-librdkafka-txn-consumer-${c.groupId}`,
    ...saslConfig(c.sasl),
  };
}

/**
 * How a transactional call's error is handled, from the flags the KafkaJS
 * API's errors carry for the transactional producer.
 *
 * @param {any} e the error
 * @returns {'fatal' | 'retriable' | 'abortable'} the kind
 */
function classify(e) {
  if (e !== null && typeof e === 'object') {
    if (e.fatal === true) return 'fatal';
    if (e.retriable === true) return 'retriable';
  }
  return 'abortable';
}

/**
 * One transactional producer of the transactional test, through the KafkaJS
 * API: connect() initializes the transactions, transaction() begins one, and
 * each record is one send() whose Promise settles at its delivery report. The
 * API gives commit() and abort() 5 s each (librdkafka's call takes a
 * timeout); a retriable failure is retried by the harness. The queued records
 * are flushed before an abort and, in a TXN_MODE=eos test, before every control
 * call, as the Python librdkafka harness does: an abort that purges records
 * already given sequence numbers leaves the next transaction out of sequence.
 */
class Transactional {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   * @param {string} transactionalId its transactional.id
   */
  constructor(c, messages, transactionalId) {
    const client = loadClient();
    this.KafkaJS = client.KafkaJS;
    this.label = client.label;
    this.topic = c.topic;
    this.eos = c.eos;
    this.config = transactionalConfig(c, transactionalId);
    this.messages = messages.map(([key, value]) => ({ key, value }));
    this.producer = null;
    this.pending = [];
    this.queueFullRetries = 0;
    // Records of the transaction librdkafka refused (Local: Queue full) and
    // not yet taken: a control call waits for them, so none lands after it.
    this.retrying = 0;
    this.retryWaiters = [];
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return { ...this.config };
  }

  /** Creates the producer and connects it, which initializes the transactions (a fresh producer each attempt). */
  async init() {
    if (this.producer !== null) {
      const failed = this.producer;
      this.producer = null;
      await failed.disconnect().catch(() => {});
    }
    const producer = new this.KafkaJS.Kafka({}).producer(this.config);
    await producer.connect();
    this.producer = producer;
  }

  /** Begins a transaction. */
  async begin() {
    this.pending = [];
    await this.producer.transaction();
  }

  /**
   * Sends one record, its outcome kept for delivered(); a full queue sends it
   * again after 1 ms.
   *
   * @param {{key: Buffer | null, value: Buffer | null}} message the record
   * @returns {Promise<{metadata: any, error: unknown}>} its outcome
   */
  #produce(message) {
    return new Promise((resolve) => {
      let retrying = false;
      const settle = (outcome) => {
        if (retrying) this.#retried();
        resolve(outcome);
      };
      const attempt = () => {
        if (this.producer === null) {
          settle({ metadata: null, error: new Error('the producer is closed') });
          return;
        }
        this.producer.send({ topic: this.topic, messages: [message] }).then(
          (results) => settle({ metadata: results[0], error: null }),
          (error) => {
            if (isQueueFull(error)) {
              this.queueFullRetries += 1;
              if (!retrying) {
                retrying = true;
                this.retrying += 1;
              }
              sleep(1).then(attempt);
              return;
            }
            settle({ metadata: null, error });
          },
        );
      };
      attempt();
    });
  }

  /** One refused record is in librdkafka, or failed: a waiting control call may go on once none is left. */
  #retried() {
    this.retrying -= 1;
    if (this.retrying === 0) {
      const waiters = this.retryWaiters;
      this.retryWaiters = [];
      for (const w of waiters) w();
    }
  }

  /**
   * Waits until librdkafka has taken every record sent so far (or it failed).
   * send() reports a full queue a few microtasks after it returns, so right
   * after the last one its refusal may not show yet: a turn of the event loop
   * brings it.
   */
  async #allTaken() {
    await yieldTurn();
    while (this.retrying > 0) {
      await new Promise((resolve) => {
        this.retryWaiters.push(resolve);
      });
    }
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
    this.pending.push(this.#produce(i >= 0 ? this.messages[i] : { key, value }));
    return undefined;
  }

  /** In a TXN_MODE=eos test, waits until librdkafka's queue is empty. */
  async #flushIfEos() {
    if (this.eos) await this.producer.flush({ timeout: 30000 });
  }

  /**
   * Adds the consumed offsets to the transaction.
   *
   * @param {any} offsets the EOS consumer's offsets
   * @param {any} consumer the EOS consumer
   */
  async sendOffsets(offsets, consumer) {
    await this.#allTaken();
    await this.#flushIfEos();
    await this.producer.sendOffsets({ consumer: consumer.consumer, topics: offsets });
  }

  /** Commits the transaction (librdkafka flushes first). */
  async commit() {
    await this.#allTaken();
    await this.#flushIfEos();
    await this.producer.commit();
  }

  /**
   * Aborts the transaction, its queued records flushed first. While the
   * coordinator still writes the last transaction's markers it refuses this
   * one's AddPartitionsToTxn (CONCURRENT_TRANSACTIONS). An abort in that window
   * makes librdkafka end a transaction the coordinator has not opened, and the
   * INVALID_TXN_STATE it answers is fatal. Once the records are delivered the
   * transaction is open. A flush that fails is left to the abort to report.
   */
  async abort() {
    await this.#allTaken();
    await this.producer.flush({ timeout: 30000 }).catch(() => {});
    await this.producer.abort();
  }

  /**
   * The outcome of each record of the transaction, in order.
   *
   * @returns {Promise<Array<{metadata: any, error: unknown}>>} the outcomes
   */
  delivered() {
    return Promise.all(this.pending);
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} metadata its RecordMetadata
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

  /** Disconnects the producer. */
  async close() {
    if (this.producer !== null) await this.producer.disconnect();
    this.producer = null;
  }
}

/**
 * The consumer of a TXN_MODE=eos test, through the KafkaJS API. A poll takes up to
 * RECORDS_PER_TRANSACTION records across the partitions' batches, as a Java
 * consumer's poll does (BatchQueue).
 */
class EosConsumer {
  /**
   * @param {object} c the run's settings
   */
  constructor(c) {
    const client = loadClient();
    this.KafkaJS = client.KafkaJS;
    this.sourceTopic = c.sourceTopic;
    this.maxRecords = c.recordsPerTransaction;
    this.config = { ...eosConsumerConfig(c), 'js.consumer.max.batch.size': c.recordsPerTransaction };
    const { BatchQueue } = require('./batch_queue');
    this.queue = new BatchQueue(c.recordsPerTransaction);
    this.consumer = null;
    // The error run() failed with: the next poll throws it, which fails the run.
    this.failure = null;
  }

  /** Connects, subscribes and starts run(). */
  async start() {
    this.consumer = new this.KafkaJS.Kafka({}).consumer(this.config);
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.sourceTopic] });
    this.consumer
      .run({
        eachBatch: ({ batch }) =>
          this.queue.put(batch.messages.map((m) => ({ key: m.key, value: m.value, partition: batch.partition, offset: BigInt(m.offset) }))),
      })
      .catch((e) => {
        if (this.failure === null) this.failure = e instanceof Error ? e : new Error(String(e));
        this.queue.close();
      });
  }

  /**
   * One poll: the records' keys and values, and the offsets to commit.
   *
   * @param {number} timeoutMs how long to wait for a record
   * @returns {Promise<{records: Array<[Buffer | null, Buffer | null]>, offsets: any}>} the poll
   */
  async poll(timeoutMs) {
    const { nextOffsets } = require('./batch_queue');
    if (this.failure !== null) throw this.failure;
    const taken = await this.queue.take(this.maxRecords, timeoutMs);
    if (this.failure !== null) throw this.failure;
    return { records: taken.map((r) => [r.key, r.value]), offsets: taken.length > 0 ? nextOffsets(this.sourceTopic, taken) : null };
  }

  /** Stops run() and disconnects. */
  async close() {
    this.queue.close();
    if (this.consumer !== null) await this.consumer.disconnect();
    this.consumer = null;
  }
}

module.exports = {
  Producer,
  Consumer,
  Transactional,
  EosConsumer,
  producerConfig,
  consumerConfig,
  transactionalConfig,
  eosConsumerConfig,
  saslConfig,
  loadClient,
  isQueueFull,
  verifyMetadata,
  classify,
  QUEUE_FULL,
};
