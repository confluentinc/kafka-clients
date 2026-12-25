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

// A poll() over a KafkaJS-style `run({ eachBatch })`, for the EOS consumers of
// the librdkafka and KafkaJS backends. Their run() hands over one partition's
// batch at a time, where a Java consumer's poll() returns up to
// max.poll.records from any partitions, so the transactional loop takes up to
// RECORDS_PER_TRANSACTION records across the batches queued, as it polls a
// Java consumer. An eachBatch returns at once while fewer than that many
// records wait, so the batches of several partitions queue up, as in a Java
// consumer's fetch buffer; once that many wait, it returns when they are
// taken, so the queue holds at most one poll's worth and one batch more.

/**
 * A record handed over: its key, value, partition and offset.
 *
 * @typedef {{key: Buffer | null, value: Buffer | null, partition: number, offset: bigint}} QueuedRecord
 */

class BatchQueue {
  /**
   * @param {number} capacity the records queued before an eachBatch waits: the most a poll takes
   */
  constructor(capacity) {
    this.capacity = capacity;
    this.batches = [];
    this.queued = 0;
    this.putWaiters = [];
    this.waiter = null;
    this.closed = false;
  }

  /**
   * Hands a batch over (from eachBatch).
   *
   * @param {QueuedRecord[]} records the batch's records
   * @returns {Promise<void>} resolved once fewer than `capacity` records wait
   */
  put(records) {
    if (this.closed || records.length === 0) return Promise.resolve();
    this.batches.push({ records, index: 0 });
    this.queued += records.length;
    if (this.waiter !== null) {
      const w = this.waiter;
      this.waiter = null;
      w();
    }
    if (this.queued < this.capacity) return Promise.resolve();
    return new Promise((resolve) => {
      this.putWaiters.push(resolve);
    });
  }

  /**
   * Takes up to `max` records, waiting up to `timeoutMs` for the first.
   *
   * @param {number} max the most records
   * @param {number} timeoutMs the longest wait
   * @returns {Promise<QueuedRecord[]>} the records, none on a timeout
   */
  async take(max, timeoutMs) {
    if (this.batches.length === 0 && !this.closed) {
      await new Promise((resolve) => {
        const timer = setTimeout(() => {
          this.waiter = null;
          resolve();
        }, timeoutMs);
        this.waiter = () => {
          clearTimeout(timer);
          resolve();
        };
      });
    }
    const out = [];
    while (out.length < max && this.batches.length > 0) {
      const head = this.batches[0];
      const n = Math.min(max - out.length, head.records.length - head.index);
      for (let j = 0; j < n; j++) out.push(head.records[head.index + j]);
      head.index += n;
      if (head.index === head.records.length) this.batches.shift();
    }
    this.queued -= out.length;
    this.#release();
    return out;
  }

  /** Lets the eachBatch calls waiting go on while fewer than `capacity` records wait. */
  #release() {
    if (this.queued >= this.capacity && !this.closed) return;
    const waiters = this.putWaiters;
    this.putWaiters = [];
    for (const w of waiters) w();
  }

  /** Releases every eachBatch and take() waiting: the consumer is closing. */
  close() {
    this.closed = true;
    this.batches = [];
    this.queued = 0;
    this.#release();
    if (this.waiter !== null) {
      const w = this.waiter;
      this.waiter = null;
      w();
    }
  }
}

/**
 * The offsets to commit for records taken from one topic: per partition, its
 * highest offset plus one, in the KafkaJS API's `topics` shape.
 *
 * @param {string} topic the topic
 * @param {QueuedRecord[]} records the records
 * @returns {Array<{topic: string, partitions: Array<{partition: number, offset: string}>}>} the offsets
 */
function nextOffsets(topic, records) {
  const next = new Map();
  for (const r of records) {
    const n = r.offset + 1n;
    const cur = next.get(r.partition);
    if (cur === undefined || n > cur) next.set(r.partition, n);
  }
  return [{ topic, partitions: [...next].map(([partition, offset]) => ({ partition, offset: String(offset) })) }];
}

module.exports = { BatchQueue, nextOffsets };
