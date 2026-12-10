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

// ChaosWorkloadService for the JavaScript gRPC server: runs a chaos-harness
// workload (rust/tests/chaos/, `--workload producer:javascript` or
// `--workload consumer:javascript`) inside the server's process, against the
// @confluentinc/kafka-javascript producer or consumer, and streams its events
// back to the harness. See
// rust/multilanguage-test-server/proto/chaos_service.proto for the contract.
//
// The producer loop is the JavaScript counterpart of the asyncio Python
// server's (python/grpc_chaos.py `_run_producer_async`), itself the Rust
// harness's in-process ProducerWorkload (rust/tests/chaos/workload.rs), step
// for step: it sends on an absolute schedule, awaiting each send() only to its
// hand-over (Java's send() returning), never to its delivery, so the client
// batches and pipelines as an application's would, and reports each record's
// outcome from its delivery callback; at StopWorkload it reports its stats,
// closes the producer (every record settles first) and finishes.
//
// The consumer loop is python/grpc_chaos.py's `_run_consumer_async`, step for
// step: it subscribes with a listener that reports each callback and, in
// onPartitionsRevoked, commits (then reads the commit back); it polls, reports
// each record as Consumed or Corrupted, and commits after each non-empty poll
// as the harness asks; at StopWorkload it commits a last time, reads that
// back, reports ConsumerClosing, closes the consumer and finishes.
//
// Every event is queued from the callback or loop step that observed it, and
// MarkWorkload queues its marker on the same FIFO, so the harness can tell
// which events its client observed before a topic-id switch however far
// behind the stream it reads (chaos_service.proto, "Topic ids"). Everything
// runs on the one JavaScript thread, so the queue and the registry need no
// lock.
//
// Wiring, in grpc-server/grpc_server.js (which loads chaos_service.proto already):
//
//     const { ChaosWorkloadService } = require('../verifiable_clients/chaos_workload');
//     const chaos = new ChaosWorkloadService({ errorToProto: kafkaErrorToProto });
//     server.addService(pkg.ChaosWorkloadService.service, chaos.handlers());
//     // at shutdown, before the producers close:
//     await chaos.stopAll();

const grpc = require('@grpc/grpc-js');

const { KafkaConsumer } = require('@confluentinc/kafka-javascript/consumer');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');

// Upper bound on events per stream message. The server flushes whatever it has
// queued each time it writes; this only caps one message's size when the
// harness falls behind a very fast workload.
const MAX_BATCH = 4096;

// A schedule more than this far behind (a long send() wait while the client
// waits out a fault) resumes from now rather than replaying the backlog.
const MAX_SCHEDULE_LAG_MS = 1000;

// A producer that is behind schedule (or unlimited) yields to the event loop
// once per this many records, as the asyncio Python server does: the loop
// also writes the gRPC stream and serves StopWorkload / MarkWorkload, so it
// must get turns, while a turn per record would cap the rate.
const YIELD_EVERY = 10;

// The FFI code of the errors this server manufactures (grpc_translate.js's
// LOCAL_ILLEGAL_STATE / python's _LOCAL_ILLEGAL_ARGUMENT).
const LOCAL_ILLEGAL_STATE = -4;
const LOCAL_ILLEGAL_ARGUMENT = -3;

// The prefix of every message this server writes itself.
const SERVER_PREFIX = 'js server: ';

function log(message) {
  process.stderr.write(`${SERVER_PREFIX}chaos: ${message}\n`);
}

// ---------------------------------------------------------------------------
// Record encoding and events
// ---------------------------------------------------------------------------

/** The record key: its 8-byte big-endian logical index. */
function keyOf(index) {
  const key = Buffer.alloc(8);
  key.writeBigUInt64BE(BigInt(index));
  return key;
}

/**
 * The record value: the index's 8 bytes zero-padded to `msgSize`, or the first
 * `msgSize` of those bytes when smaller (rust/tests/chaos/workload.rs
 * `build_value`).
 */
function valueOf(index, msgSize) {
  const key = keyOf(index);
  if (msgSize <= key.length) return key.subarray(0, msgSize);
  const value = Buffer.alloc(msgSize);
  key.copy(value);
  return value;
}

function sent(index) {
  return { sent: { index } };
}

function delivered(index, metadata) {
  return { delivered: { index, partition: metadata.partition, offset: metadata.offset } };
}

function stats(count, elapsedSeconds) {
  return { producer_stats: { sent: count, elapsed_seconds: elapsedSeconds } };
}

function marker(value) {
  return { marker: { marker: value } };
}

function finished() {
  return { finished: {} };
}

function isTerminal(event) {
  return event.finished !== undefined || event.failed !== undefined;
}

/**
 * Settles each record from its delivery callback, exactly once against a
 * send() that rejected (python/grpc_chaos.py `_RecordOutcomes`).
 *
 * A send() can reject after the client has queued the record (while it waits
 * for buffer space), and then the record's callback still fires. So a
 * rejection is reported as `SendFailed` only if the callback has not fired
 * yet, and the first callback after such a report is absorbed (logged): either
 * way the record is settled once. Any other callback is reported, including a
 * second one for the same record, so the verifier sees a client that settles a
 * record twice. An error building the outcome event is not left to the client,
 * which logs and drops what a callback throws (the record would then look
 * unsettled and the client would be blamed): it ends the workload with
 * `Failed`, as a server-side fault.
 */
class RecordOutcomes {
  constructor(emit, workloadId, errorToProto) {
    this.emit = emit;
    this.workloadId = workloadId;
    this.errorToProto = errorToProto;
  }

  /** The delivery callback for record `index`, and its settlement state. */
  onDelivery(index) {
    const state = { callbacks: 0, sendFailed: false };
    const callback = ({ metadata, exception }) => {
      state.callbacks += 1;
      if (state.sendFailed && state.callbacks === 1) {
        log(
          `producer ${this.workloadId}: record ${index} settled by its failed send(); its callback ` +
            `fired afterwards with ${exception ? 'an error' : 'metadata'}`,
        );
        return;
      }
      let event;
      try {
        event = this.outcome(index, metadata, exception);
      } catch (error) {
        log(`producer ${this.workloadId}: building record ${index}'s outcome failed: ${error && error.stack}`);
        event = this.failed(error);
      }
      this.emit(event);
    };
    return { callback, state };
  }

  /** send() of record `index` rejected with `error`. */
  sendRejected(index, state, error) {
    const report = state.callbacks === 0 && !state.sendFailed;
    state.sendFailed = true;
    if (report) {
      this.emit({ send_failed: { index, error: this.errorToProto(error) } });
    } else {
      log(`producer ${this.workloadId}: send() of record ${index} rejected after its callback had settled it: ${error}`);
    }
  }

  outcome(index, metadata, error) {
    if (error !== null && error !== undefined) return { send_failed: { index, error: this.errorToProto(error) } };
    if (metadata === null || metadata === undefined) {
      return {
        send_failed: {
          index,
          error: {
            code: LOCAL_ILLEGAL_STATE,
            message: `${SERVER_PREFIX}delivery callback fired with neither metadata nor error`,
          },
        },
      };
    }
    return delivered(index, metadata);
  }

  failed(error) {
    return { failed: { error: this.errorToProto(error) } };
  }
}

/**
 * Resolves after `ms`, or as soon as `stop.stopped` is set (`stop.wake` is
 * called then).
 */
function sleep(ms, stop) {
  return new Promise((resolve) => {
    const timer = setTimeout(done, ms);
    function done() {
      clearTimeout(timer);
      stop.wakers.delete(done);
      resolve();
    }
    stop.wakers.add(done);
  });
}

/**
 * The producer workload: sends until stopped, then reports its stats, closes
 * the producer and finishes. Emits `Failed` if the producer cannot be built or
 * the loop dies.
 */
async function runProducer(request, emit, stop, errorToProto) {
  const outcomes = new RecordOutcomes(emit, request.workload_id, errorToProto);
  let producer;
  try {
    // Forwarded verbatim; keys and values are the bytes below.
    producer = new KafkaProducer({ configs: { ...(request.config || {}) } });
  } catch (error) {
    log(`producer ${request.workload_id}: construction failed: ${error && error.stack}`);
    emit(outcomes.failed(error));
    return;
  }

  const topic = request.topic;
  const msgSize = Number(request.msg_size || 0);
  const targetRps = Number(request.target_rps || 0);
  const intervalMs = targetRps ? 1000 / targetRps : 0;
  const started = performance.now();
  let nextDue = started;
  let index = 0;
  try {
    while (!stop.stopped) {
      // Java's ProducerRecord(topic, key, value): no partition, no timestamp.
      const record = new ProducerRecord({ topic, key: keyOf(index), value: valueOf(index, msgSize) });
      // Open the record's in-flight window before handing it over; the
      // delivery callback's event closes it.
      emit(sent(index));
      const { callback, state } = outcomes.onDelivery(index);
      try {
        // Awaits the hand-over only (metadata, buffer space); the outcome
        // arrives through the callback.
        await producer.send({ record, callback });
      } catch (error) {
        outcomes.sendRejected(index, state, error);
      }
      index += 1;
      if (intervalMs) {
        nextDue += intervalMs;
        const now = performance.now();
        if (nextDue > now) {
          await sleep(nextDue - now, stop);
          continue;
        }
        if (now - nextDue > MAX_SCHEDULE_LAG_MS) nextDue = now;
      }
      if (index % YIELD_EVERY === 0) await new Promise((resolve) => setImmediate(resolve));
    }
    emit(stats(index, Math.max((performance.now() - started) / 1000, 1e-9)));
  } catch (error) {
    log(`producer ${request.workload_id}: send loop died: ${error && error.stack}`);
    try {
      await producer.close();
    } catch (closeError) {
      log(`close after a failed loop rejected: ${closeError && closeError.stack}`);
    }
    emit(outcomes.failed(error));
    return;
  }

  try {
    await producer.close();
  } catch (error) {
    emit(outcomes.failed(error));
    return;
  }
  emit(finished());
}

// ---------------------------------------------------------------------------
// The consumer workload
// ---------------------------------------------------------------------------

// Pause after a failed poll before polling again, so a persistent error does
// not spin at full CPU (rust/tests/chaos/workload.rs POLL_ERROR_BACKOFF).
const POLL_ERROR_BACKOFF_MS = 100;

/** chaos_service.proto's CommitMode, RebalanceKind and ConsumerOp. */
const COMMIT_MODE_SYNC = 0;
const REBALANCE_KIND = { assigned: 0, revoked: 1, lost: 2 };
const CONSUMER_OP_POLL = 0;
const CONSUMER_OP_COMMIT = 1;
const CONSUMER_OP_REVOKE_COMMIT = 2;
const CONSUMER_OP_READ_COMMITTED = 3;
const CONSUMER_OP_CLOSE = 4;

/**
 * The record's index if it is what a producer wrote: an 8-byte big-endian
 * index key and that index's `valueOf` at `msgSize`. Otherwise throws a
 * plain Error saying what is wrong. Mirrors the Rust harness's `check_record`
 * (rust/tests/chaos/workload.rs), messages included, as python/grpc_chaos.py's
 * `_check_record` does.
 *
 * @param {Buffer | null} key the record's key
 * @param {Buffer | null} value the record's value
 * @param {number} msgSize the producers' message size
 * @returns {bigint} the index
 */
function checkRecord(key, value, msgSize) {
  if (key === null) throw new Error('key is missing (expected the 8-byte index)');
  if (key.length !== 8) throw new Error(`key is ${key.length} byte(s), expected the 8-byte index`);
  const index = key.readBigUInt64BE(0);
  if (value === null) {
    if (msgSize === 0) return index;
    throw new Error(`value is missing (expected ${msgSize} byte(s) encoding index ${index})`);
  }
  if (!value.equals(valueOf(index, msgSize))) {
    throw new Error(`value of ${value.length} byte(s) does not match the producer's encoding of index ${index} (${msgSize} byte(s))`);
  }
  return index;
}

/**
 * One event per record of a poll's batch: Consumed when it is what a producer
 * wrote, Corrupted otherwise (see `checkRecord`). The consumer has no
 * deserializers, so its keys and values are Buffers or null.
 */
function consumedEvents(records, msgSize) {
  const events = [];
  for (const r of records) {
    let index;
    try {
      index = checkRecord(r.key, r.value, msgSize);
    } catch (error) {
      events.push({ corrupted: { topic: r.topic, partition: r.partition, offset: r.offset.toString(), detail: error.message } });
      continue;
    }
    events.push({ consumed: { index: index.toString(), topic: r.topic, partition: r.partition, offset: r.offset.toString() } });
  }
  return events;
}

/**
 * A Rebalance event, the partitions sorted, stamped with the wall-clock time
 * the callback started (python/grpc_chaos.py `_rebalance`).
 */
function rebalance(kind, partitions) {
  const observedAt = BigInt(Date.now()) * 1_000_000n;
  const refs = [...partitions]
    .map((tp) => ({ topic: tp.topic, partition: tp.partition }))
    .sort((a, b) => (a.topic === b.topic ? a.partition - b.partition : a.topic < b.topic ? -1 : 1));
  return { rebalance: { kind: REBALANCE_KIND[kind], partitions: refs, observed_at_unix_nanos: observedAt.toString() } };
}

/**
 * One Committed per partition committed() reports an offset for; a partition
 * with no committed offset maps to null and has no event, as the Rust
 * workload's map leaves it out (python/grpc_chaos.py `_committed_events`).
 */
function committedEvents(offsets) {
  const events = [];
  for (const [tp, oam] of offsets.entries()) {
    if (oam !== null) events.push({ committed: { topic: tp.topic, partition: tp.partition, offset: oam.offset.toString() } });
  }
  return events;
}

/**
 * The rebalance listener of the chaos consumer (rust/tests/chaos/workload.rs
 * ChaosRebalanceListener, python/grpc_chaos.py `_AsyncChaosRebalanceListener`).
 *
 * It reports each callback, and in onPartitionsRevoked commits through its
 * consumer, which the client routes to the core's ConsumerHandle while the
 * listener runs, then reads the commit back, unless the consumer is closing:
 * once closing, the client only drains commits, so an offset fetch queued from
 * this callback would wait out the API timeout, and the workload's own
 * read-back after its final commit already covers that state.
 * onPartitionsLost is its own method, not Java's default of revoking, so a
 * fenced member's callback is reported as lost.
 */
class ChaosRebalanceListener {
  constructor(emit, consumer, checkCommits, errorToProto) {
    this.emit = emit;
    this.consumer = consumer;
    this.checkCommits = checkCommits;
    this.errorToProto = errorToProto;
    this.closing = false;
  }

  onPartitionsAssigned({ partitions }) {
    this.emit(rebalance('assigned', partitions));
  }

  async onPartitionsRevoked({ partitions }) {
    this.emit(rebalance('revoked', partitions));
    try {
      await this.consumer.commitSync();
    } catch (error) {
      this.emit(consumerError(CONSUMER_OP_REVOKE_COMMIT, error, this.errorToProto));
      return;
    }
    if (this.checkCommits && !this.closing) {
      try {
        for (const event of committedEvents(await this.consumer.committed({ partitions }))) this.emit(event);
      } catch (error) {
        this.emit(consumerError(CONSUMER_OP_READ_COMMITTED, error, this.errorToProto));
      }
    }
  }

  onPartitionsLost({ partitions }) {
    this.emit(rebalance('lost', partitions));
  }
}

function consumerError(op, error, errorToProto) {
  return { consumer_error: { op, error: errorToProto(error) } };
}

/**
 * The consumer workload: subscribes, polls and commits until stopped, then
 * commits a last time, closes the consumer and finishes. Emits `Failed` if
 * the consumer cannot be built or subscribed.
 */
async function runConsumer(request, emit, stop, errorToProto) {
  let consumer;
  try {
    // Forwarded verbatim; no deserializers, so keys and values are Buffers.
    consumer = new KafkaConsumer({ configs: { ...(request.config || {}) } });
  } catch (error) {
    log(`consumer ${request.workload_id}: construction failed: ${error && error.stack}`);
    emit({ failed: { error: errorToProto(error) } });
    return;
  }

  // Whether to read committed offsets back after the revoke-time and final
  // commits (both synchronous, so in either commit mode); the periodic
  // poll-loop read-back also needs COMMIT_MODE_SYNC, as an async commit may
  // not have reached the broker yet.
  const checkCommits = Number(request.commit_check_interval_ms || 0) > 0;
  const listener = new ChaosRebalanceListener(emit, consumer, checkCommits, errorToProto);
  try {
    await consumer.subscribe({ topics: [...(request.topics || [])], callback: listener });
  } catch (error) {
    await consumer.close();
    emit({ failed: { error: errorToProto(error) } });
    return;
  }

  const pollTimeout = Number(request.poll_timeout_ms || 0);
  const checkInterval = Number(request.commit_check_interval_ms || 0);
  const syncCommit = (request.commit_mode || COMMIT_MODE_SYNC) === COMMIT_MODE_SYNC;
  const msgSize = Number(request.msg_size || 0);
  // It runs inside a later awaited poll, commitSync or close.
  const onCommit = ({ exception }) => {
    if (exception !== null) emit(consumerError(CONSUMER_OP_COMMIT, exception, errorToProto));
  };
  let lastCheck = performance.now();

  const readBack = async () => {
    try {
      for (const event of committedEvents(await consumer.committed({ partitions: consumer.assignment() }))) emit(event);
    } catch (error) {
      emit(consumerError(CONSUMER_OP_READ_COMMITTED, error, errorToProto));
    }
  };

  while (!stop.stopped) {
    let records;
    try {
      records = await consumer.poll({ timeout: pollTimeout });
    } catch (error) {
      emit(consumerError(CONSUMER_OP_POLL, error, errorToProto));
      await sleep(POLL_ERROR_BACKOFF_MS, stop);
      continue;
    }
    if (records.isEmpty()) continue;
    for (const event of consumedEvents(records, msgSize)) emit(event);
    try {
      if (syncCommit) {
        await consumer.commitSync();
      } else {
        // Java's commitAsync: resolves once the core has taken the commit;
        // its failure arrives through onCommit, inside a later awaited poll,
        // commitSync or close.
        await consumer.commitAsync({ callback: onCommit });
      }
    } catch (error) {
      emit(consumerError(CONSUMER_OP_COMMIT, error, errorToProto));
      continue;
    }
    if (syncCommit && checkCommits && performance.now() - lastCheck >= checkInterval) {
      lastCheck = performance.now();
      await readBack();
    }
  }

  let committed = true;
  try {
    await consumer.commitSync();
  } catch (error) {
    committed = false;
    emit(consumerError(CONSUMER_OP_COMMIT, error, errorToProto));
  }
  if (committed && checkCommits) await readBack();
  listener.closing = true;
  emit({ consumer_closing: {} });
  try {
    // The close-time onPartitionsRevoked still commits through the consumer.
    await consumer.close();
  } catch (error) {
    // The consumer's error, not the workload's: it drained and is closed.
    emit(consumerError(CONSUMER_OP_CLOSE, error, errorToProto));
  }
  emit({ consumer_closed: {} });
  emit(finished());
}

/**
 * The events of one workload's stream, in the order they were queued, written
 * in batches of at most MAX_BATCH, with the stream's flow control respected:
 * once a write reports a full buffer, the next waits for `drain`. The stream
 * ends after the batch holding `Finished` or `Failed`.
 */
class EventStream {
  #call;
  #queue = [];
  #scheduled = false;
  #waitingDrain = false;
  #ended = false;

  constructor(call) {
    this.#call = call;
  }

  get ended() {
    return this.#ended;
  }

  emit(event) {
    if (this.#ended) return;
    this.#queue.push(event);
    this.#schedule();
  }

  /** Ends the stream with nothing more written (the call was cancelled). */
  abandon() {
    this.#ended = true;
    this.#queue.length = 0;
  }

  #schedule() {
    if (this.#scheduled || this.#waitingDrain) return;
    this.#scheduled = true;
    setImmediate(() => {
      this.#scheduled = false;
      this.#flush();
    });
  }

  #flush() {
    while (this.#queue.length > 0 && !this.#waitingDrain && !this.#ended) {
      const batch = this.#queue.splice(0, MAX_BATCH);
      const terminal = batch.some(isTerminal);
      const ok = this.#call.write({ events: batch });
      if (terminal) {
        this.#ended = true;
        this.#queue.length = 0;
        this.#call.end();
        return;
      }
      if (!ok) {
        this.#waitingDrain = true;
        this.#call.once('drain', () => {
          this.#waitingDrain = false;
          this.#flush();
        });
      }
    }
  }
}

/** A stop signal: `stopped`, and the sleeps to cut short when it is set. */
function stopSignal() {
  const stop = { stopped: false, wakers: new Set() };
  stop.set = () => {
    stop.stopped = true;
    for (const wake of [...stop.wakers]) wake();
  };
  return stop;
}

/**
 * ChaosWorkloadService over the producer and the consumer: each workload is a
 * loop on the server's event loop.
 */
class ChaosWorkloadService {
  // workload_id -> { stop, emit, done }
  #workloads = new Map();
  #errorToProto;

  /**
   * @param {object} options
   * @param {(error: unknown) => {code: number, message: string}} options.errorToProto -
   *   the server's translation of an error into a proto KafkaError
   *   (grpc_translate.js `kafkaErrorToProto`)
   */
  constructor({ errorToProto }) {
    if (typeof errorToProto !== 'function') throw new TypeError('errorToProto must be a function');
    this.#errorToProto = errorToProto;
  }

  /** The handlers, by RPC name, for grpc-js's addService. */
  handlers() {
    return {
      RunProducer: (call) => this.#run(call, runProducer),
      RunConsumer: (call) => this.#run(call, runConsumer),
      StopWorkload: (call, callback) => {
        this.#stop(call.request.workload_id);
        callback(null, {});
      },
      MarkWorkload: (call, callback) => {
        callback(null, { found: this.#mark(call.request.workload_id, call.request.marker) });
      },
    };
  }

  /** Stops every running workload and waits for each to drain. */
  async stopAll() {
    const running = [...this.#workloads.values()];
    for (const workload of running) workload.stop.set();
    await Promise.allSettled(running.map((workload) => workload.done));
  }

  #stop(workloadId) {
    const workload = this.#workloads.get(workloadId);
    if (workload !== undefined) workload.stop.set();
  }

  #mark(workloadId, value) {
    const workload = this.#workloads.get(workloadId);
    // A workload that queued its last event carries no further events.
    if (workload === undefined || workload.terminal) return false;
    workload.emit(marker(value));
    return true;
  }

  #run(call, loop) {
    const request = call.request;
    const workloadId = request.workload_id;
    const stream = new EventStream(call);
    if (this.#workloads.has(workloadId)) {
      call.write({
        events: [
          {
            failed: {
              error: {
                code: LOCAL_ILLEGAL_ARGUMENT,
                message: `${SERVER_PREFIX}workload_id '${workloadId}' is already running`,
              },
            },
          },
        ],
      });
      call.end();
      return;
    }
    const stop = stopSignal();
    const workload = { stop, emit: null, done: null, terminal: false };
    const emit = (event) => {
      if (isTerminal(event)) workload.terminal = true;
      stream.emit(event);
    };
    workload.emit = emit;
    this.#workloads.set(workloadId, workload);
    // Headers now, not with the first event: the harness's call resolves on
    // them (chaos_service.proto, lifecycle step 1).
    call.sendMetadata(new grpc.Metadata());
    // The harness going away stops the workload, which still drains and
    // closes its client.
    call.on('cancelled', () => {
      stream.abandon();
      stop.set();
    });
    workload.done = loop(request, emit, stop, this.#errorToProto)
      .catch((error) => {
        // Never leave the stream open.
        log(`workload ${workloadId} died: ${error && error.stack}`);
        emit({ failed: { error: this.#errorToProto(error) } });
      })
      .finally(() => {
        this.#workloads.delete(workloadId);
      });
  }
}

module.exports = {
  ChaosRebalanceListener,
  ChaosWorkloadService,
  EventStream,
  RecordOutcomes,
  checkRecord,
  consumedEvents,
  keyOf,
  runConsumer,
  runProducer,
  valueOf,
};
