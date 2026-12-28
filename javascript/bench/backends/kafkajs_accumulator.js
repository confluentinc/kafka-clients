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

// The Java producer's accumulator, in front of KafkaJS. KafkaJS has none:
// producer.send() sends the messages it is given at once, as one Produce
// request per partition leader, and it has no linger.ms, batch.size,
// buffer.memory or max.request.size. A loop calling send() per record would
// measure one request per record, not the producer the test configures, so
// the KafkaJS backends append each record here instead (README.md, "KafkaJS"):
//
// - Records are appended to per-partition batches of up to batch.size bytes
//   (Java's estimate: the key and value, plus 21 bytes of record overhead and
//   61 of batch header). A keyed record goes to murmur2(key) % partitions
//   (Java's and KafkaJS's default partitioner); a null-keyed one to a sticky
//   partition, which moves to a random one (possibly the same) once
//   batch.size bytes went to it and its batches are full (or drained), or once
//   twice batch.size went to it (Java's built-in partitioner, KIP-794, without
//   its adaptive weighting).
// - A partition is ready when its first batch is full (or has one behind it),
//   when linger.ms has passed since that batch's first record, while a flush
//   runs, or while an append waits for memory; a leader is ready when one of
//   its partitions is (Java's RecordAccumulator.ready).
// - The sender drains each ready leader, as Java's Sender drains each ready
//   node: the first batch of each of the leader's partitions, ready or not,
//   round-robin, up to max.request.size, into one send(), with at most
//   max.in.flight send()s outstanding per leader. Each send() then goes to
//   one broker.
// - buffer.memory bounds the batches open or in flight: the full strategy
//   reserves max(batch.size, record) per batch, incremental 16 KiB chunks as
//   the batch grows (KIP-1332). An append that does not fit waits, as Java's
//   send() blocks, and while it waits every batch is ready to the next drain
//   (the wait itself does not start one, as it does not wake Java's sender).
// - A record's offset is its partition's baseOffset plus its index in the
//   batch.

/** Java's DefaultRecord.MAX_RECORD_OVERHEAD: a record's size beyond its key and value. */
const RECORD_OVERHEAD = 21;

/** Java's DefaultRecordBatch.RECORD_BATCH_OVERHEAD. */
const BATCH_OVERHEAD = 61;

/** The incremental allocation strategy's chunk (KIP-1332). */
const INCREMENTAL_CHUNK = 16 * 1024;

/**
 * Java's Utils.murmur2 over a Buffer (KafkaJS's DefaultPartitioner hashes the
 * same way).
 *
 * @param {Uint8Array} data the key
 * @returns {number} the 32-bit hash
 */
function murmur2(data) {
  const length = data.length;
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;
  let h = (seed ^ length) | 0;
  const length4 = length >> 2;
  for (let i = 0; i < length4; i++) {
    const i4 = i * 4;
    let k = (data[i4] & 0xff) | ((data[i4 + 1] & 0xff) << 8) | ((data[i4 + 2] & 0xff) << 16) | ((data[i4 + 3] & 0xff) << 24);
    k = Math.imul(k, m);
    k ^= k >>> r;
    k = Math.imul(k, m);
    h = Math.imul(h, m);
    h ^= k;
  }
  const rest = length & 3;
  const base = length & ~3;
  if (rest === 3) h ^= (data[base + 2] & 0xff) << 16;
  if (rest >= 2) h ^= (data[base + 1] & 0xff) << 8;
  if (rest >= 1) {
    h ^= data[base] & 0xff;
    h = Math.imul(h, m);
  }
  h ^= h >>> 13;
  h = Math.imul(h, m);
  h ^= h >>> 15;
  return h | 0;
}

/**
 * Java's Utils.toPositive.
 *
 * @param {number} n the number
 * @returns {number} its low 31 bits
 */
function toPositive(n) {
  return n & 0x7fffffff;
}

/** One batch of one partition: its messages, their completions, its size and reservation. */
class Batch {
  /**
   * @param {number} partition the partition
   * @param {number} createdMs when its first record came, performance.now()
   */
  constructor(partition, createdMs) {
    this.partition = partition;
    this.createdMs = createdMs;
    this.messages = [];
    this.starts = [];
    this.bytes = BATCH_OVERHEAD;
    this.reserved = 0;
  }
}

/**
 * The accumulator. `send(messages, leader)` sends one drain, the batches of
 * one leader (KafkaJS's producer or transaction `send()`), resolving with
 * KafkaJS's RecordMetadata array; `onComplete(start, metadata, error)` runs
 * once per record, `start` being what its append was given.
 */
class KafkajsAccumulator {
  /**
   * @param {object} options the accumulator's settings
   * @param {string} options.topic the topic
   * @param {number} options.numPartitions its partitions
   * @param {number[]} [options.leaders] each partition's leader (broker id); all one broker when absent
   * @param {number} options.batchSize batch.size
   * @param {number} options.lingerMs linger.ms
   * @param {number} options.maxRequestSize max.request.size
   * @param {number} options.bufferMemory buffer.memory
   * @param {string} options.allocationStrategy full or incremental
   * @param {number} options.maxInFlight the most send()s outstanding per leader
   * @param {(messages: object[], leader: number) => Promise<any[]>} options.send sends one drain to a leader
   * @param {(start: any, metadata: object | null, error: unknown) => void} options.onComplete a record's completion
   * @param {() => number} [options.random] the sticky partitioner's random source
   */
  constructor({
    topic,
    numPartitions,
    leaders = null,
    batchSize,
    lingerMs,
    maxRequestSize,
    bufferMemory,
    allocationStrategy,
    maxInFlight,
    send,
    onComplete,
    random = Math.random,
  }) {
    if (numPartitions <= 0) throw new Error(`topic ${topic} has no partitions`);
    const leaderOf = leaders === null ? new Array(numPartitions).fill(0) : leaders;
    if (leaderOf.length !== numPartitions) throw new Error(`${leaderOf.length} leaders for ${numPartitions} partitions`);
    this.topic = topic;
    this.numPartitions = numPartitions;
    this.batchSize = batchSize;
    this.lingerMs = lingerMs;
    this.maxRequestSize = maxRequestSize;
    this.bufferMemory = bufferMemory;
    this.allocationStrategy = allocationStrategy;
    this.maxInFlight = maxInFlight;
    this.sendDrain = send;
    this.onComplete = onComplete;
    this.random = random;
    this.deques = Array.from({ length: numPartitions }, () => []);
    // The leaders, each with its partitions, its send()s outstanding and
    // where its next drain starts (Java's per-node drain index).
    const byLeader = new Map();
    for (let p = 0; p < numPartitions; p++) {
      let node = byLeader.get(leaderOf[p]);
      if (node === undefined) {
        node = { leader: leaderOf[p], partitions: [], inFlight: 0, drainIndex: 0 };
        byLeader.set(leaderOf[p], node);
      }
      node.partitions.push(p);
    }
    this.nodes = [...byLeader.values()];
    this.available = bufferMemory;
    this.memoryWaiters = [];
    this.inFlight = 0;
    this.flushing = 0;
    this.flushWaiters = [];
    this.lingerTimer = null;
    this.lingerDeadline = Infinity;
    this.sticky = -1;
    this.stickyBytes = 0;
    this.closed = false;
    /** send() calls made. */
    this.requests = 0;
    /** Appends that waited for buffer.memory. */
    this.memoryWaits = 0;
  }

  /**
   * The partition of a record: murmur2 of its key, else the sticky one.
   *
   * @param {Uint8Array | null} key the key
   * @param {number} size the record's size
   * @returns {number} the partition
   */
  partitionFor(key, size) {
    if (key !== null) return toPositive(murmur2(key)) % this.numPartitions;
    if (this.sticky < 0 || this.#stickySwitchDue()) {
      // Java's nextPartition: uniform over the partitions, the current one
      // included.
      this.sticky = Math.floor(this.random() * this.numPartitions);
      this.stickyBytes = 0;
    }
    this.stickyBytes += size;
    return this.sticky;
  }

  /**
   * KIP-794's switch (Java's BuiltInPartitioner.updatePartitionInfo): once
   * batch.size bytes went to the sticky partition and its last batch is full
   * or drained, or once twice batch.size went to it.
   *
   * @returns {boolean} whether the sticky partition moves on
   */
  #stickySwitchDue() {
    if (this.stickyBytes >= 2 * this.batchSize) return true;
    if (this.stickyBytes < this.batchSize) return false;
    const deque = this.deques[this.sticky];
    return deque.length === 0 || deque[deque.length - 1].bytes >= this.batchSize;
  }

  /**
   * The bytes a batch of `bytes` must hold reserved under the allocation
   * strategy.
   *
   * @param {number} bytes the batch's size
   * @returns {number} its reservation
   */
  reservationFor(bytes) {
    if (this.allocationStrategy === 'incremental') return Math.ceil(bytes / INCREMENTAL_CHUNK) * INCREMENTAL_CHUNK;
    return Math.max(this.batchSize, bytes);
  }

  /**
   * Where a record of `size` goes in `partition`: the batch it joins (null:
   * a new one) and the bytes to reserve.
   *
   * @param {number} partition the partition
   * @param {number} size the record's size
   * @returns {{partition: number, batch: Batch | null, need: number}} the placement
   */
  placementIn(partition, size) {
    const deque = this.deques[partition];
    let batch = deque.length > 0 ? deque[deque.length - 1] : null;
    if (batch !== null && batch.messages.length > 0 && batch.bytes + size > this.batchSize) batch = null;
    const need =
      batch === null ? this.reservationFor(BATCH_OVERHEAD + size) : Math.max(0, this.reservationFor(batch.bytes + size) - batch.reserved);
    return { partition, batch, need };
  }

  /**
   * Appends a record with its completion `start`. Returns undefined when the
   * memory it needs is free, else a Promise resolving once it is appended.
   *
   * @param {Buffer | null} key the key
   * @param {Buffer | null} value the value, null for a tombstone
   * @param {any} start what onComplete gets for it
   * @returns {Promise<void> | undefined} the wait, if any
   */
  append(key, value, start) {
    if (this.closed) throw new Error('the accumulator is closed');
    const size = (key === null ? 0 : key.length) + (value === null ? 0 : value.length) + RECORD_OVERHEAD;
    const partition = this.partitionFor(key, size);
    const place = this.placementIn(partition, size);
    if (place.need > this.bufferMemory) {
      throw new Error(
        `The message is ${place.need} bytes when serialized which is larger than the total memory buffer ` +
          'you have configured with the buffer.memory configuration.',
      );
    }
    if (this.available < place.need) return this.#appendWaiting(key, value, size, start, partition);
    this.#take(key, value, size, start, place);
    return undefined;
  }

  async #appendWaiting(key, value, size, start, partition) {
    this.memoryWaits += 1;
    for (;;) {
      // As Java's BufferPool.allocate, the wait does not wake the sender: the
      // next drain (a linger.ms expiry or an acknowledgement) finds every
      // batch ready while an append waits.
      await new Promise((resolve) => {
        this.memoryWaiters.push(resolve);
      });
      // The batches may have changed meanwhile: place the record again, in
      // the partition already chosen.
      const place = this.placementIn(partition, size);
      if (this.available >= place.need) {
        this.#take(key, value, size, start, place);
        return;
      }
    }
  }

  #take(key, value, size, start, place) {
    this.available -= place.need;
    const now = performance.now();
    let b = place.batch;
    let created = false;
    if (b === null) {
      b = new Batch(place.partition, now);
      this.deques[place.partition].push(b);
      this.#armLinger(now + this.lingerMs);
      created = true;
    }
    b.reserved += place.need;
    b.messages.push({ partition: place.partition, key, value });
    b.starts.push(start);
    b.bytes += size;
    // A full batch, or a new one behind another: the sender takes it as soon
    // as it can (Java wakes the sender on batchIsFull || newBatchCreated).
    if (b.bytes >= this.batchSize || (created && this.deques[place.partition].length > 1)) this.#drain();
  }

  #release(n) {
    this.available += n;
    if (this.memoryWaiters.length > 0) {
      const waiters = this.memoryWaiters;
      this.memoryWaiters = [];
      for (const w of waiters) w();
    }
  }

  #armLinger(deadline) {
    if (this.closed) return;
    if (this.lingerTimer !== null && this.lingerDeadline <= deadline) return;
    if (this.lingerTimer !== null) clearTimeout(this.lingerTimer);
    this.lingerDeadline = deadline;
    this.lingerTimer = setTimeout(
      () => {
        this.lingerTimer = null;
        this.lingerDeadline = Infinity;
        this.#drain();
      },
      Math.max(0, deadline - performance.now()),
    );
  }

  /**
   * Whether a partition's first batch can be sent now (Java's
   * RecordAccumulator.ready), else when it can.
   *
   * @param {Batch[]} deque the partition's batches
   * @param {number} now performance.now()
   * @returns {number} 0 when ready, else the time it will be (Infinity: empty)
   */
  #readyAt(deque, now) {
    if (deque.length === 0) return Infinity;
    if (deque.length > 1 || this.flushing > 0 || this.memoryWaiters.length > 0) return 0;
    const front = deque[0];
    if (front.bytes >= this.batchSize) return 0;
    const at = front.createdMs + this.lingerMs;
    return at <= now ? 0 : at;
  }

  /** The sender: drains each ready leader into send()s while it has fewer than max.in.flight outstanding. */
  #drain() {
    const now = performance.now();
    let earliest = Infinity;
    for (const node of this.nodes) {
      while (node.inFlight < this.maxInFlight) {
        let next = Infinity;
        for (const p of node.partitions) {
          next = Math.min(next, this.#readyAt(this.deques[p], now));
          if (next === 0) break;
        }
        if (next !== 0) {
          earliest = Math.min(earliest, next);
          break;
        }
        this.#sendBatches(node, this.#drainNode(node));
      }
    }
    if (earliest !== Infinity) this.#armLinger(earliest);
    this.#checkFlushed();
  }

  /**
   * One request's batches for a ready leader (Java's drainBatchesForOneNode):
   * the first batch of each of its partitions, from where its last drain
   * stopped, up to max.request.size (one batch at least).
   *
   * @param {{partitions: number[], drainIndex: number}} node the leader
   * @returns {Batch[]} the batches
   */
  #drainNode(node) {
    const parts = node.partitions;
    const n = parts.length;
    const taken = [];
    let bytes = 0;
    const start = node.drainIndex % n;
    for (let k = 0; k < n; k++) {
      const i = (start + k) % n;
      // The next drain starts at the last partition this one visited, as
      // Java's updateDrainIndex keeps it.
      node.drainIndex = i;
      const deque = this.deques[parts[i]];
      if (deque.length === 0) continue;
      if (taken.length > 0 && bytes + deque[0].bytes > this.maxRequestSize) return taken;
      const batch = deque.shift();
      taken.push(batch);
      bytes += batch.bytes;
    }
    return taken;
  }

  #sendBatches(node, batches) {
    node.inFlight += 1;
    this.inFlight += 1;
    this.requests += 1;
    const messages = [];
    for (const b of batches) for (const m of b.messages) messages.push(m);
    let sent;
    try {
      sent = Promise.resolve(this.sendDrain(messages, node.leader));
    } catch (e) {
      sent = Promise.reject(e);
    }
    sent
      .then(
        (results) => this.#onAcked(batches, results),
        (error) => this.#onFailed(batches, error),
      )
      .finally(() => {
        node.inFlight -= 1;
        this.inFlight -= 1;
        for (const b of batches) this.#release(b.reserved);
        this.#drain();
      });
  }

  #onAcked(batches, results) {
    const byPartition = new Map();
    for (const r of results || []) byPartition.set(r.partition, r);
    for (const b of batches) {
      const r = byPartition.get(b.partition);
      const base = r === undefined ? -1 : Number(r.baseOffset);
      for (let j = 0; j < b.starts.length; j++) {
        this.#complete(b.starts[j], { topic: this.topic, partition: b.partition, offset: base >= 0 ? base + j : -1 }, null);
      }
    }
  }

  #onFailed(batches, error) {
    for (const b of batches) for (const start of b.starts) this.#complete(start, null, error);
  }

  #complete(start, metadata, error) {
    try {
      this.onComplete(start, metadata, error);
    } catch (e) {
      console.log(`Completion failed: ${e instanceof Error ? e.message : e}`);
    }
  }

  #checkFlushed() {
    if (this.flushWaiters.length === 0 || this.inFlight > 0) return;
    for (const deque of this.deques) if (deque.length > 0) return;
    const waiters = this.flushWaiters;
    this.flushWaiters = [];
    for (const w of waiters) w();
  }

  /**
   * Java's flush(): every batch ready at once, resolved when all of them are
   * acknowledged (or failed).
   *
   * @returns {Promise<void>} the flush
   */
  flush() {
    this.flushing += 1;
    return new Promise((resolve) => {
      this.flushWaiters.push(resolve);
      this.#drain();
      this.#checkFlushed();
    }).finally(() => {
      this.flushing -= 1;
    });
  }

  /** Stops the linger timer; batches still queued are not sent. */
  close() {
    this.closed = true;
    if (this.lingerTimer !== null) clearTimeout(this.lingerTimer);
    this.lingerTimer = null;
  }

  /**
   * Records appended and not yet sent.
   *
   * @returns {number} their count
   */
  queued() {
    let n = 0;
    for (const deque of this.deques) for (const b of deque) n += b.messages.length;
    return n;
  }
}

module.exports = { KafkajsAccumulator, murmur2, toPositive, RECORD_OVERHEAD, BATCH_OVERHEAD, INCREMENTAL_CHUNK };
