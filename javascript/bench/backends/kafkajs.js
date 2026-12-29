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

// CLIENT_VERSION=kafkajs: KafkaJS 2.x (baseline/). Its producer has no
// accumulator, so the producer and transactional backends put Java's in front
// of it (kafkajs_accumulator.js). Its client keeps its defaults except where
// they would end a run the other clients survive: a retry budget like Java's
// delivery.timeout.ms (120 s) instead of 5 retries within about 10 s, and a
// 10 s connection timeout instead of 1 s (README.md, "Fairness").

const { requireBaseline, baselineVersion, kafkajsCompression, registerKafkajsCodecs } = require('../baseline');
const { endsPartition, sleep, yieldTurn } = require('../performance_common');
const { KafkajsAccumulator } = require('./kafkajs_accumulator');

/**
 * The appending loop yields one event-loop turn every this many sends: the
 * sender, KafkaJS's network I/O and the acknowledgements run there, so with
 * fewer turns the records wait on the loop. One turn handles everything that
 * is ready, so what a pause of the loop leaves behind drains, and more turns
 * only cost throughput.
 */
const YIELD_EVERY = 100;

/** The Java producer's defaults, where KafkaJS has no setting and the run sets none. */
const JAVA_DEFAULTS = {
  batchSize: 16384,
  lingerMs: 5,
  maxRequestSize: 1048576,
  bufferMemory: 32 * 1024 * 1024,
  maxInFlight: 5,
};

/** Kafka's idempotence bound: at most 5 requests in flight per connection. */
const IDEMPOTENT_MAX_IN_FLIGHT = 5;

/**
 * KafkaJS's retry: 100 ms growing to 1 s, 120 times, about two minutes, Java's
 * delivery.timeout.ms; its default gives up after 5 retries within about
 * 10 s.
 */
const RETRY = { initialRetryTime: 100, maxRetryTime: 1000, retries: 120 };

/** KafkaJS's connection timeout: 10 s, Java's socket.connection.setup.timeout.ms; its default is 1 s. */
const CONNECTION_TIMEOUT_MS = 10000;

/**
 * The KafkaJS module and its label.
 *
 * @returns {{kafkajs: any, label: string}} the module
 */
function loadClient() {
  return { kafkajs: requireBaseline('kafkajs'), label: `kafkajs ${baselineVersion('kafkajs')}` };
}

/**
 * The KafkaJS client: its brokers, SASL, retry and timeouts.
 *
 * @param {any} kafkajs the module
 * @param {object} c the run's settings
 * @param {string} clientId the client id
 * @returns {any} the Kafka instance
 */
function createKafka(kafkajs, c, clientId, socketFactory = undefined) {
  const opts = {
    clientId,
    brokers: c.bootstrapServers.split(','),
    logLevel: kafkajs.logLevel.WARN,
    connectionTimeout: CONNECTION_TIMEOUT_MS,
    retry: RETRY,
  };
  if (socketFactory !== undefined) opts.socketFactory = socketFactory;
  if (c.sasl !== null) {
    opts.ssl = c.sasl.securityProtocol === 'SASL_SSL';
    opts.sasl = { mechanism: c.sasl.mechanism.toLowerCase(), username: c.sasl.username, password: c.sasl.password };
  }
  return new kafkajs.Kafka(opts);
}

/** KafkaJS's default socket keep-alive (its network/socketFactory.js). */
const KEEP_ALIVE_DELAY_MS = 60000;

/**
 * Whether a socket has written to the kernel all it was given: at once, or
 * once Node's buffer empties. When the connection closes first, what Node
 * still held is lost (a destroyed socket's writableLength no longer tells):
 * the wait fails, and with it the drain's records, which KafkaJS has already
 * reported as sent.
 *
 * @param {import('node:net').Socket} socket the socket
 * @returns {Promise<void> | undefined} the wait, if any
 */
function socketFlushed(socket) {
  if (!socket.destroyed && socket.writableLength === 0) return undefined;
  return new Promise((resolve, reject) => {
    let timer = null;
    const check = () => {
      if (socket.destroyed || socket.writableLength === 0) {
        socket.off('drain', check);
        socket.off('close', check);
        if (timer !== null) clearTimeout(timer);
        if (socket.destroyed) reject(new Error('the connection closed before Node had written its records'));
        else resolve();
      } else if (!socket.writableNeedDrain && timer === null) {
        // Below the high-water mark Node emits no 'drain': look again.
        timer = setTimeout(() => {
          timer = null;
          check();
        }, 1);
      }
    };
    socket.on('drain', check);
    socket.on('close', check);
    check();
  });
}

/**
 * acks=0's completion. Java completes an acks=0 send once its bytes are
 * written to the socket (NetworkClient.handleCompletedSends), so
 * buffer.memory bounds what waits to be written. KafkaJS resolves an acks=0
 * send() as soon as it calls socket.write(), and Node buffers what the socket
 * cannot take yet, without bound: the accumulator would free the memory of
 * records still in Node's buffer and count them as sent. This keeps the
 * client's sockets (KafkaJS's public socketFactory option, building them as
 * its default does) so that an acks=0 drain completes once its broker's
 * sockets have written it.
 */
class SocketFlushes {
  constructor() {
    /** The open sockets by host:port. */
    this.byAddress = new Map();
    /** Each broker id's host:port. */
    this.addresses = new Map();
  }

  /**
   * KafkaJS's default socket factory, keeping each socket.
   *
   * @returns {(args: {host: string, port: number, ssl: any, onConnect: () => void}) => any} the factory
   */
  factory() {
    const net = require('node:net');
    const tls = require('node:tls');
    return ({ host, port, ssl, onConnect }) => {
      const socket = ssl
        ? tls.connect(Object.assign({ host, port }, !net.isIP(host) ? { servername: host } : {}, ssl), onConnect)
        : net.connect({ host, port }, onConnect);
      socket.setKeepAlive(true, KEEP_ALIVE_DELAY_MS);
      const address = `${host}:${port}`;
      let sockets = this.byAddress.get(address);
      if (sockets === undefined) {
        sockets = new Set();
        this.byAddress.set(address, sockets);
      }
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
      return socket;
    };
  }

  /**
   * Reads the brokers' addresses.
   *
   * @param {any} kafka the Kafka instance
   */
  async readBrokers(kafka) {
    const admin = kafka.admin();
    await admin.connect();
    try {
      const { brokers } = await admin.describeCluster();
      for (const b of brokers) this.addresses.set(b.nodeId, `${b.host}:${b.port}`);
    } finally {
      await admin.disconnect();
    }
  }

  /**
   * Waits until the sockets to broker `leader` (every socket, when its
   * address is unknown) have written what they were given.
   *
   * @param {number} leader the broker id
   * @returns {Promise<unknown> | undefined} the wait, if any
   */
  flushed(leader) {
    const address = this.addresses.get(leader);
    const sockets =
      address === undefined ? [...this.byAddress.values()].flatMap((set) => [...set]) : [...(this.byAddress.get(address) || [])];
    const waits = [];
    for (const socket of sockets) {
      const wait = socketFlushed(socket);
      if (wait !== undefined) waits.push(wait);
    }
    return waits.length === 0 ? undefined : Promise.all(waits);
  }
}

/**
 * The client settings shown in the log and results.json, its secrets out.
 *
 * @returns {object} the settings
 */
function clientSettings() {
  return { connectionTimeout: CONNECTION_TIMEOUT_MS, retry: RETRY, socket: 'Node default (Nagle on)' };
}

/**
 * The topic's partitions' leaders, indexed by partition: the accumulator
 * drains each leader's batches into a send() of its own, as Java's sender
 * does. KafkaJS routes each send() by its own metadata, so a leader that
 * moves during the run only makes the grouping coarser.
 *
 * @param {any} kafka the Kafka instance
 * @param {string} topic the topic
 * @returns {Promise<number[]>} each partition's leader
 */
async function partitionLeaders(kafka, topic) {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const meta = await admin.fetchTopicMetadata({ topics: [topic] });
    const topics = Array.isArray(meta) ? meta : meta.topics;
    const leaders = new Array(topics[0].partitions.length).fill(-1);
    for (const p of topics[0].partitions) leaders[p.partitionId] = p.leader;
    return leaders;
  } finally {
    await admin.disconnect();
  }
}

/**
 * The accumulator's settings: the run's, or Java's defaults where neither
 * KafkaJS nor the run has one.
 *
 * @param {object} c the run's settings
 * @param {boolean} transactional whether a transactional producer
 * @returns {object} the settings
 */
function accumulatorSettings(c, transactional) {
  const idempotent = transactional || (!c.useDefaults && c.enableIdempotence);
  let maxInFlight = JAVA_DEFAULTS.maxInFlight;
  if (!c.useDefaults && c.maxInFlight !== null) maxInFlight = c.maxInFlight;
  if (idempotent) maxInFlight = Math.min(maxInFlight, IDEMPOTENT_MAX_IN_FLIGHT);
  // KafkaJS's transactions take one request at a time (its documentation sets
  // `maxInFlightRequests: 1`), and each send() first adds its new partitions
  // to the transaction: one drain at a time, so no two of them race to add
  // the same partition.
  if (transactional) maxInFlight = 1;
  let acks = -1;
  if (!transactional && !c.useDefaults && c.acks !== 'all') acks = Number(c.acks);
  const s = {
    batchSize: c.useDefaults ? JAVA_DEFAULTS.batchSize : c.batchSize,
    lingerMs: c.useDefaults ? JAVA_DEFAULTS.lingerMs : c.lingerMs,
    maxRequestSize: c.useDefaults ? JAVA_DEFAULTS.maxRequestSize : c.maxRequestSize,
    bufferMemory: c.useDefaults || c.bufferMemory === null ? JAVA_DEFAULTS.bufferMemory : c.bufferMemory,
    allocationStrategy: (!c.useDefaults && c.bufferMemoryAllocationStrategy) || 'full',
    maxInFlight,
    // KafkaJS's acks: -1 (all), 1 or 0; its default is -1.
    acks,
    idempotent,
    compression: c.useDefaults ? 'none' : c.compressionType,
  };
  if (s.idempotent && s.acks !== -1) throw new Error(`ACKS=${c.acks} with ENABLE_IDEMPOTENCE=true: an idempotent producer needs ACKS=all`);
  return s;
}

/**
 * The configuration shown for the accumulator's settings.
 *
 * @param {object} c the run's settings
 * @param {object} s the accumulator's settings
 * @param {object} producerOptions KafkaJS's producer options
 * @returns {object} the configuration
 */
function describeConfig(c, s, producerOptions) {
  return {
    'bootstrap.servers': c.bootstrapServers,
    acks: s.acks,
    'batch.size': s.batchSize,
    'linger.ms': s.lingerMs,
    'max.request.size': s.maxRequestSize,
    'buffer.memory': s.bufferMemory,
    'buffer.memory.allocation.strategy': s.allocationStrategy,
    'max.in.flight.requests.per.connection': s.maxInFlight,
    'compression.type': s.compression,
    'enable.idempotence': s.idempotent,
    partitioner: 'keyed: murmur2 (Java); null key: sticky, switched after batch.size bytes (KIP-794, not adaptive)',
    accumulator: 'the harness (backends/kafkajs_accumulator.js)',
    kafkajs: { ...clientSettings(), producer: producerOptions },
  };
}

/** The producer test's backend: the accumulator appends, KafkaJS sends its drains. */
class Producer {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   * @param {any} [kafkajs] the KafkaJS module (a stand-in in the unit test)
   */
  constructor(c, messages, kafkajs = undefined) {
    const client = kafkajs === undefined ? loadClient() : { kafkajs, label: 'kafkajs (stand-in)' };
    this.kafkajs = client.kafkajs;
    this.label = `${client.label}, with the harness's Java accumulator`;
    this.c = c;
    this.topic = c.topic;
    this.s = accumulatorSettings(c, false);
    // Written to results.json, as the Rust-core backend writes its own.
    this.bufferMemoryAllocationStrategy = c.useDefaults ? null : this.s.allocationStrategy;
    this.compression = kafkajsCompression(this.kafkajs, this.s.compression);
    this.messages = messages;
    this.producerOptions = {
      maxInFlightRequests: this.s.maxInFlight,
      idempotent: this.s.idempotent,
      allowAutoTopicCreation: false,
    };
    this.kafka = null;
    this.producer = null;
    this.accumulator = null;
    this.complete = null;
    this.sends = 0;
    // acks=0 completes a drain once its broker's sockets wrote it.
    this.flushes = this.s.acks === 0 ? new SocketFlushes() : null;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return describeConfig(this.c, this.s, this.producerOptions);
  }

  /** Connects the producer and sizes the accumulator to the topic. */
  async connect() {
    this.kafka = createKafka(this.kafkajs, this.c, 'perf-test-kafkajs', this.flushes === null ? undefined : this.flushes.factory());
    const leaders = await partitionLeaders(this.kafka, this.topic);
    if (this.flushes !== null) await this.flushes.readBrokers(this.kafka);
    this.producer = this.kafka.producer({ ...this.producerOptions, createPartitioner: this.kafkajs.Partitioners.DefaultPartitioner });
    await this.producer.connect();
    this.accumulator = new KafkajsAccumulator({
      topic: this.topic,
      numPartitions: leaders.length,
      leaders,
      ...this.s,
      send: async (messages, leader) => {
        const results = await this.producer.send({ topic: this.topic, messages, acks: this.s.acks, compression: this.compression });
        if (this.flushes !== null) await this.flushes.flushed(leader);
        return results;
      },
      onComplete: (start, metadata, error) => {
        if (typeof start === 'number') this.complete(metadata, error, start);
        else start(metadata, error);
      },
    });
  }

  /**
   * A warmup send: waits for the delivery.
   *
   * @param {number} i the message's index
   * @returns {Promise<any>} the metadata; rejects with the delivery's error
   */
  sendAndWait(i) {
    const [key, value] = this.messages[i];
    return new Promise((resolve, reject) => {
      const done = (metadata, error) => (error ? reject(error) : resolve(metadata));
      const p = this.accumulator.append(key, value, done);
      if (p !== undefined) p.catch(reject);
    });
  }

  /**
   * A measured send: synchronous unless it waits for memory or a yield is due.
   *
   * @param {number} i the message's index
   * @param {number} startMs the latency's start
   * @param {(metadata: any, error: unknown, startMs: number) => void} complete the completion
   * @returns {Promise<void> | undefined} the wait, if any
   */
  send(i, startMs, complete) {
    this.complete = complete;
    const [key, value] = this.messages[i];
    const p = this.accumulator.append(key, value, startMs);
    if (p !== undefined) return p;
    this.sends += 1;
    if (this.sends % YIELD_EVERY === 0) return yieldTurn();
    return undefined;
  }

  /**
   * Whether a delivered record verifies: its offset (the partition's
   * baseOffset plus its index), partition and topic. KafkaJS reports no
   * timestamp.
   *
   * @param {any} metadata its metadata
   * @returns {boolean} whether it verifies
   */
  verify(metadata) {
    return metadata !== null && metadata.offset >= 0 && metadata.partition >= 0 && metadata.topic === this.topic;
  }

  /** Java's flush(): every batch sent, resolved when all are acknowledged. */
  async flush() {
    await this.accumulator.flush();
  }

  /** Disconnects the producer. */
  async close() {
    if (this.accumulator !== null) this.accumulator.close();
    if (this.producer !== null) await this.producer.disconnect();
    this.producer = null;
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return {
      produce_requests: this.accumulator === null ? 0 : this.accumulator.requests,
      buffer_memory_waits: this.accumulator === null ? 0 : this.accumulator.memoryWaits,
    };
  }
}

/** Java's fetch.max.bytes (KafkaJS's `maxBytes` defaults to 10 MiB). */
const JAVA_FETCH_MAX_BYTES = 52428800;

/** Java's fetch.max.wait.ms (KafkaJS's `maxWaitTimeInMs` defaults to 5000). */
const JAVA_FETCH_MAX_WAIT_MS = 500;

/** Java's auto.commit.interval.ms. */
const AUTO_COMMIT_INTERVAL_MS = 5000;

/**
 * The consumer test's backend: KafkaJS's `run()` with `eachBatch` (or
 * `eachMessage` with POLL_SINGLE), one batch per partition fetched. Two of
 * KafkaJS's defaults are set to Java's: `maxWaitTimeInMs` 500 (5000) and
 * `maxBytes` 50 MiB (10 MiB). With `autoCommit` on, KafkaJS awaits an offset
 * commit after every batch, before the next one; Java's consumer commits in
 * the background every auto.commit.interval.ms. So `autoCommit` is off and
 * the backend commits the positions read every 5 s, at most one commit at a
 * time, without holding the batches back. KafkaJS speaks the classic group
 * protocol only (no KIP-848). Its consumer gets the client's retry budget
 * (`consumer()` defaults to 5 retries), and a crash it does not restart
 * from fails the run. After one it restarts from, or a session it lost, it
 * joins its group again and reads on from the last commit: the records read
 * since are read again, and measured once. results.json counts the restarts,
 * the joins after the first, and those records.
 */
class Consumer {
  /**
   * @param {object} cfg the run's settings
   */
  constructor(cfg) {
    const client = loadClient();
    this.kafkajs = client.kafkajs;
    this.label = client.label;
    this.c = cfg;
    this.topic = cfg.topic;
    this.pollSingle = cfg.pollSingle;
    // A prefilled topic's end offsets, or null with a live load.
    this.ends = cfg.prefilledEnds;
    // The load's codec is the test's: register the ones KafkaJS lacks.
    registerKafkajsCodecs(this.kafkajs);
    this.consumerOptions = {
      groupId: cfg.groupId,
      maxWaitTimeInMs: cfg.fetchMaxWaitMs !== null ? cfg.fetchMaxWaitMs : JAVA_FETCH_MAX_WAIT_MS,
      maxBytes: JAVA_FETCH_MAX_BYTES,
      allowAutoTopicCreation: false,
      retry: RETRY,
    };
    if (cfg.fetchMinBytes !== null) this.consumerOptions.minBytes = cfg.fetchMinBytes;
    if (cfg.maxPartitionFetchBytes !== null) this.consumerOptions.maxBytesPerPartition = cfg.maxPartitionFetchBytes;
    this.consumer = null;
    this.assigned = false;
    this.joins = 0;
    this.restarts = 0;
    this.recordsReadAgain = 0;
    // Per partition: the first offset not read yet, which the next commit
    // sends, and the last one committed.
    this.positions = new Map();
    this.committedPositions = new Map();
    this.commitTimer = null;
    this.committing = null;
    this.commits = 0;
    this.commitErrors = 0;
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return {
      'bootstrap.servers': this.c.bootstrapServers,
      ...clientSettings(),
      consumer: this.consumerOptions,
      run: { autoCommit: false, read: this.pollSingle ? 'eachMessage' : 'eachBatch' },
      'harness.commit.interval.ms': AUTO_COMMIT_INTERVAL_MS,
      'group.protocol': 'classic (KafkaJS has no KIP-848)',
    };
  }

  /**
   * Connects, subscribes and starts `run()`, which hands each batch to `sink`
   * until close().
   *
   * @param {{batch: (pollNowMs: number) => void, record: (timestampMs: number, bytes: number) => void, failed: (e: unknown) => void}} sink the harness
   */
  async start(sink) {
    const kafka = createKafka(this.kafkajs, this.c, 'javascript-kafkajs-consumer-perf');
    this.consumer = kafka.consumer(this.consumerOptions);
    const { GROUP_JOIN, CRASH } = this.consumer.events;
    this.consumer.on(GROUP_JOIN, (e) => {
      this.joins += 1;
      const assignment = e.payload.memberAssignment || {};
      this.assigned = Object.values(assignment).some((partitions) => partitions.length > 0);
    });
    this.consumer.on(CRASH, (e) => {
      if (e.payload.restart) this.restarts += 1;
      else sink.failed(e.payload.error);
    });
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.topic], fromBeginning: this.ends !== null });
    const size = (m) => (m.value ? m.value.length : 0) + (m.key ? m.key.length : 0);
    const handler = this.pollSingle
      ? {
          eachMessage: async ({ partition, message }) => {
            sink.batch(Date.now());
            if (this.#readAgain(partition, [message]) === 0) sink.record(Number(message.timestamp), size(message));
            this.#read(partition, message);
          },
        }
      : {
          eachBatch: async ({ batch }) => {
            sink.batch(Date.now());
            const { partition, messages } = batch;
            for (let i = this.#readAgain(partition, messages); i < messages.length; i++) {
              sink.record(Number(messages[i].timestamp), size(messages[i]));
            }
            this.#read(partition, messages.at(-1));
          },
        };
    this.commitTimer = setInterval(() => this.#commit(), AUTO_COMMIT_INTERVAL_MS);
    this.consumer.run({ autoCommit: false, ...handler }).catch((e) => sink.failed(e));
  }

  /**
   * How many of a batch's first records were read before, and so measured.
   *
   * @param {number} partition the partition
   * @param {any[]} messages its records, in offset order
   * @returns {number} their count: 0 unless the consumer joined its group again
   */
  #readAgain(partition, messages) {
    const position = this.positions.get(partition) ?? 0n;
    let n = 0;
    while (n < messages.length && BigInt(messages[n].offset) < position) n += 1;
    this.recordsReadAgain += n;
    return n;
  }

  /**
   * Keeps how far a partition was read; a prefilled topic's goes back to its
   * first record once it was read to its end.
   *
   * @param {number} partition the partition
   * @param {any} last the last record read from it, undefined for none
   */
  #read(partition, last) {
    if (last === undefined) return;
    if (endsPartition(this.ends, partition, last.offset)) {
      this.consumer.seek({ topic: this.topic, partition, offset: '0' });
      this.positions.set(partition, 0n);
      return;
    }
    const next = BigInt(last.offset) + 1n;
    if (next > (this.positions.get(partition) ?? 0n)) this.positions.set(partition, next);
  }

  /** Commits the positions read since the last commit, unless one is still running. */
  #commit() {
    if (this.committing !== null || this.consumer === null) return;
    const offsets = [];
    for (const [partition, next] of this.positions) {
      if (this.committedPositions.get(partition) !== next) offsets.push({ topic: this.topic, partition, offset: String(next) });
    }
    if (offsets.length === 0) return;
    this.committing = this.consumer
      .commitOffsets(offsets)
      .then(
        () => {
          this.commits += 1;
          for (const o of offsets) this.committedPositions.set(o.partition, BigInt(o.offset));
        },
        (e) => {
          this.commitErrors += 1;
          console.log(`commitOffsets failed: ${e instanceof Error ? e.message : e}`);
        },
      )
      .finally(() => {
        this.committing = null;
      });
  }

  /**
   * Whether the consumer has partitions.
   *
   * @returns {boolean} whether it has
   */
  isAssigned() {
    return this.assigned;
  }

  /** Stops `run()` and disconnects. */
  async close() {
    if (this.commitTimer !== null) clearInterval(this.commitTimer);
    this.commitTimer = null;
    if (this.consumer === null) return;
    const c = this.consumer;
    this.consumer = null;
    if (this.committing !== null) await this.committing;
    await c.disconnect();
  }

  /**
   * The backend's own results.json keys.
   *
   * @returns {object} the keys
   */
  extraResults() {
    return {
      offset_commits: this.commits,
      offset_commit_errors: this.commitErrors,
      consumer_restarts: this.restarts,
      consumer_rejoins: Math.max(0, this.joins - 1),
      records_read_again: this.recordsReadAgain,
    };
  }
}

/** A transactional record's outcome until its drain completes. */
const NOT_COMPLETED = Object.freeze({ metadata: null, error: new Error('the record did not complete') });

/** KafkaJS's error types after which a transactional producer cannot go on. */
const FATAL_TYPES = new Set([
  'PRODUCER_FENCED',
  'INVALID_PRODUCER_EPOCH',
  'TRANSACTIONAL_ID_AUTHORIZATION_FAILED',
  'CLUSTER_AUTHORIZATION_FAILED',
  'OUT_OF_ORDER_SEQUENCE_NUMBER',
  'UNSUPPORTED_VERSION',
]);

/**
 * How a transactional call's error is handled: KafkaJS retried it already
 * within its retry budget, so an error left is fatal by its type, retriable
 * by its flag, or else abortable.
 *
 * @param {any} e the error
 * @returns {'fatal' | 'retriable' | 'abortable'} the kind
 */
function classify(e) {
  if (e !== null && typeof e === 'object') {
    if (FATAL_TYPES.has(e.type)) return 'fatal';
    if (e.retriable === true) return 'retriable';
  }
  return 'abortable';
}

/**
 * One transactional producer of the transactional test: `idempotent` and
 * `maxInFlightRequests: 1`, as KafkaJS's transaction documentation sets them,
 * behind the harness's accumulator. KafkaJS has no initTransactions(): its
 * first transaction() sends InitProducerId, so init() begins one and aborts
 * it, which sends no EndTxn. commit() flushes the accumulator first, as
 * Java's commitTransaction() does, and a record its drain failed makes the
 * commit fail, as a failed send makes Java's; abort() sends what the
 * transaction appended first, as a KafkaJS app's send() would have.
 */
class Transactional {
  /**
   * @param {object} c the run's settings
   * @param {Array<[Buffer | null, Buffer]>} messages the pre-generated messages
   * @param {string} transactionalId its transactional.id
   */
  constructor(c, messages, transactionalId) {
    const client = loadClient();
    this.kafkajs = client.kafkajs;
    this.label = `${client.label}, with the harness's Java accumulator`;
    this.c = c;
    this.topic = c.topic;
    this.transactionalId = transactionalId;
    this.s = accumulatorSettings(c, true);
    this.compression = kafkajsCompression(this.kafkajs, this.s.compression);
    this.messages = messages;
    this.producerOptions = { transactionalId, idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false };
    this.kafka = null;
    this.producer = null;
    this.accumulator = null;
    this.txn = null;
    this.results = [];
  }

  /**
   * The configuration the client runs with.
   *
   * @returns {object} the configuration
   */
  effectiveConfig() {
    return describeConfig(this.c, this.s, this.producerOptions);
  }

  /** Connects the producer, initializes its producer id and sizes the accumulator. */
  async init() {
    if (this.producer === null) {
      this.kafka = createKafka(this.kafkajs, this.c, `javascript-kafkajs-txn-${this.transactionalId}`);
      const leaders = await partitionLeaders(this.kafka, this.topic);
      this.producer = this.kafka.producer({ ...this.producerOptions, createPartitioner: this.kafkajs.Partitioners.DefaultPartitioner });
      await this.producer.connect();
      this.accumulator = new KafkajsAccumulator({
        topic: this.topic,
        numPartitions: leaders.length,
        leaders,
        ...this.s,
        send: (messages) => this.txn.send({ topic: this.topic, messages, acks: -1, compression: this.compression }),
        onComplete: (r, metadata, error) => {
          this.results[r] = { metadata, error };
        },
      });
    }
    const t = await this.producer.transaction();
    await t.abort();
  }

  /** Begins a transaction. */
  async begin() {
    this.results = [];
    this.txn = await this.producer.transaction();
  }

  /**
   * Appends a record: message `i`, or `key` and `value` when `i` is -1. Every
   * YIELD_EVERY records of a transaction it yields, as the producer test's
   * send() does: the other clients send a full batch from their own threads
   * while the loop fills the next.
   *
   * @param {number} i the message's index, or -1
   * @param {Buffer | null} key the key when `i` is -1
   * @param {Buffer | null} value the value when `i` is -1
   * @returns {Promise<void> | undefined} the wait for buffer.memory or the yield, if any
   */
  send(i, key, value) {
    const r = this.results.length;
    this.results.push(NOT_COMPLETED);
    const [k, v] = i >= 0 ? this.messages[i] : [key, value];
    const wait = this.accumulator.append(k, v, r);
    if (wait !== undefined) return wait;
    if (this.results.length % YIELD_EVERY === 0) return yieldTurn();
    return undefined;
  }

  /**
   * Adds the consumed offsets to the transaction. While the coordinator still
   * writes the last transaction's markers it refuses this one's calls with
   * CONCURRENT_TRANSACTIONS. KafkaJS retries that by itself for the records but
   * not for the offsets, so the harness does, on the same schedule (RETRY).
   *
   * @param {any} offsets the EOS consumer's offsets
   * @param {EosConsumer} consumer the EOS consumer
   */
  async sendOffsets(offsets, consumer) {
    for (let retry = 0; ; retry++) {
      try {
        await this.txn.sendOffsets({ consumerGroupId: consumer.groupId, topics: offsets });
        return;
      } catch (e) {
        if (retry >= RETRY.retries || !(e instanceof Error) || /** @type {any} */ (e).type !== 'CONCURRENT_TRANSACTIONS') throw e;
        await sleep(Math.min(RETRY.initialRetryTime * 2 ** retry, RETRY.maxRetryTime));
      }
    }
  }

  /** Flushes the accumulator, then commits; a failed record fails the commit. */
  async commit() {
    await this.accumulator.flush();
    const failed = this.results.find((x) => x.error !== null);
    if (failed !== undefined) throw failed.error;
    await this.txn.commit();
  }

  /**
   * Sends the records the transaction appended, then aborts. KafkaJS adds a
   * partition to a transaction only by producing to it, so a transaction whose
   * records never left the accumulator would abort with no EndTxn, for free;
   * a KafkaJS app's send() produces at once, and its abort ends a transaction
   * the coordinator knows, as Java's does.
   */
  async abort() {
    if (this.results.length > 0) await this.accumulator.flush();
    await this.txn.abort();
  }

  /**
   * The outcome of each record of the transaction, in order.
   *
   * @returns {Promise<Array<{metadata: any, error: unknown}>>} the outcomes
   */
  async delivered() {
    return this.results;
  }

  /**
   * Whether a delivered record verifies.
   *
   * @param {any} metadata its metadata
   * @returns {boolean} whether it verifies
   */
  verify(metadata) {
    return metadata !== null && metadata.offset >= 0 && metadata.partition >= 0 && metadata.topic === this.topic;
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
    if (this.accumulator !== null) this.accumulator.close();
    if (this.producer !== null) await this.producer.disconnect();
    this.producer = null;
  }
}

/**
 * The consumer of a TXN_MODE=eos test: KafkaJS's classic group protocol,
 * `readUncommitted: false`, no auto-commit, from the beginning, Java's fetch
 * wait and size. A poll takes up to RECORDS_PER_TRANSACTION records across
 * the partitions' batches, as a Java consumer's poll does (BatchQueue).
 */
class EosConsumer {
  /**
   * @param {object} c the run's settings
   */
  constructor(c) {
    const client = loadClient();
    this.kafkajs = client.kafkajs;
    this.c = c;
    this.sourceTopic = c.sourceTopic;
    this.groupId = c.groupId;
    this.maxRecords = c.recordsPerTransaction;
    registerKafkajsCodecs(this.kafkajs);
    const { BatchQueue } = require('./batch_queue');
    this.queue = new BatchQueue(c.recordsPerTransaction);
    this.consumer = null;
    // The error of a crash KafkaJS does not restart from: the next poll
    // throws it, which fails the run.
    this.failure = null;
  }

  /** Connects, subscribes and starts run(). */
  async start() {
    const kafka = createKafka(this.kafkajs, this.c, `javascript-kafkajs-txn-consumer-${this.groupId}`);
    this.consumer = kafka.consumer({
      groupId: this.groupId,
      readUncommitted: false,
      maxWaitTimeInMs: JAVA_FETCH_MAX_WAIT_MS,
      maxBytes: JAVA_FETCH_MAX_BYTES,
      allowAutoTopicCreation: false,
      retry: RETRY,
    });
    const fail = (e) => {
      if (this.failure === null) this.failure = e instanceof Error ? e : new Error(String(e));
      this.queue.close();
    };
    this.consumer.on(this.consumer.events.CRASH, (e) => {
      if (!e.payload.restart) fail(e.payload.error);
    });
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [this.sourceTopic], fromBeginning: true });
    this.consumer
      .run({
        autoCommit: false,
        eachBatch: ({ batch }) =>
          this.queue.put(batch.messages.map((m) => ({ key: m.key, value: m.value, partition: batch.partition, offset: BigInt(m.offset) }))),
      })
      .catch(fail);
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
  classify,
  loadClient,
  createKafka,
  clientSettings,
  partitionLeaders,
  socketFlushed,
  SocketFlushes,
  accumulatorSettings,
  describeConfig,
  JAVA_DEFAULTS,
  RETRY,
  CONNECTION_TIMEOUT_MS,
};
