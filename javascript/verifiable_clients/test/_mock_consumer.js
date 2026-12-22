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

// A stand-in for Java's MockConsumer: the Python tests of the verifiable
// consumer run over the Python MockConsumer, and these run over this one,
// rather than the client's MockConsumer, because they schedule poll tasks
// (Java's schedulePollTask(Runnable)), which the FFI's mock does not have. It
// does what Java's MockConsumer does for the calls the tool makes: poll()
// checks the closed state, runs the next scheduled task, throws a pending
// wakeup once, then the injected poll error, and returns the records added
// for the assigned partitions from their positions, which the first poll of a
// partition takes from its beginning offset; rebalance() assigns and calls the
// listener; commitSync() and commitAsync() record the offsets, and the
// callback of commitAsync() runs inside it; close() takes its options and
// marks the consumer closed.

const { IllegalStateError } = require('@confluentinc/kafka-javascript');
const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { WakeupError } = require('@confluentinc/kafka-javascript/common/errors');
const { ConsumerRecords, OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');

/** A stand-in for Java's MockConsumer, with its schedulePollTask. */
class MockConsumer {
  constructor() {
    /** @type {Array<() => unknown>} */
    this.pollTasks = [];
    /** @type {Set<string>} */
    this.subscribed = new Set();
    /** @type {any} */
    this.listener = null;
    /** @type {import('@confluentinc/kafka-javascript/common').TopicPartition[]} */
    this.assigned = [];
    this.records = new TopicPartitionMap();
    this.positions = new TopicPartitionMap();
    this.beginningOffsets = new TopicPartitionMap();
    this.committedOffsets = new TopicPartitionMap();
    /** @type {unknown} */
    this.pollException = null;
    this.woken = false;
    this.isClosed = false;
    /** @type {unknown[]} */
    this.closeOptions = [];
  }

  /** Java's MockConsumer.schedulePollTask: `task` runs at the start of a later poll. */
  /** @param {() => unknown} task */
  schedulePollTask(task) {
    this.pollTasks.push(task);
  }

  /** Java's MockConsumer.setPollException. */
  /** @param {unknown} exception */
  setPollException(exception) {
    this.pollException = exception;
  }

  /** Java's MockConsumer.updateBeginningOffsets. */
  /** @param {TopicPartitionMap<bigint | number>} newOffsets */
  updateBeginningOffsets(newOffsets) {
    for (const [tp, offset] of newOffsets.entries()) this.beginningOffsets.set(tp, BigInt(offset));
  }

  /** Java's MockConsumer.addRecord: the record goes to its partition's list. */
  /** @param {any} record */
  addRecord(record) {
    const tp = this.assigned.find((p) => p.topic === record.topic && p.partition === record.partition);
    if (tp === undefined) throw new IllegalStateError(`Cannot add records for a partition that is not assigned to the consumer`);
    const list = this.records.get(tp) ?? [];
    list.push(record);
    this.records.set(tp, list);
  }

  /** Java's MockConsumer.rebalance: the new assignment, announced to the listener. */
  /** @param {any[]} newAssignment */
  async rebalance(newAssignment) {
    this.assigned = [...newAssignment];
    if (this.listener !== null) await this.listener.onPartitionsAssigned({ partitions: new Set(this.assigned) });
  }

  /** @param {{ topics: string[], callback?: any }} options */
  async subscribe({ topics, callback }) {
    this.ensureNotClosed();
    this.subscribed = new Set(topics);
    this.listener = callback ?? null;
  }

  subscription() {
    return new Set(this.subscribed);
  }

  assignment() {
    return new Set(this.assigned);
  }

  async poll() {
    this.ensureNotClosed();
    const task = this.pollTasks.shift();
    if (task !== undefined) await task();
    if (this.woken) {
      this.woken = false;
      throw new WakeupError();
    }
    if (this.pollException !== null) {
      const exception = this.pollException;
      this.pollException = null;
      throw exception;
    }
    const records = new TopicPartitionMap();
    for (const tp of this.assigned) {
      if (this.positions.get(tp) === null) {
        const beginning = this.beginningOffsets.get(tp);
        if (beginning === null)
          throw new IllegalStateError(`MockConsumer didn't have beginning offset specified, but tried to seek to beginning`);
        this.positions.set(tp, beginning);
      }
      const position = /** @type {bigint} */ (this.positions.get(tp));
      const fetched = (this.records.get(tp) ?? []).filter((/** @type {any} */ r) => r.offset >= position);
      if (fetched.length === 0) continue;
      records.set(tp, fetched);
      this.positions.set(tp, fetched[fetched.length - 1].offset + 1n);
    }
    this.records.clear();
    return new ConsumerRecords({ records, nextOffsets: new TopicPartitionMap() });
  }

  /** @param {{ offsets: TopicPartitionMap<any> }} options */
  async commitSync({ offsets }) {
    this.ensureNotClosed();
    for (const [tp, offset] of offsets.entries()) this.committedOffsets.set(tp, offset);
  }

  /** @param {{ offsets: TopicPartitionMap<any>, callback: any }} options */
  async commitAsync({ offsets, callback }) {
    await this.commitSync({ offsets });
    if (callback) await callback({ offsets, exception: null });
  }

  /** Java's committed(partitions): the committed offset of each partition that has one. */
  /** @param {{ partitions: any[] }} options */
  async committed({ partitions }) {
    const out = new TopicPartitionMap();
    for (const tp of partitions) {
      const offset = this.committedOffsets.get(tp);
      if (offset !== null) out.set(tp, new OffsetAndMetadata(offset.offset));
    }
    return out;
  }

  /** @param {unknown} options */
  async close(options) {
    this.closeOptions.push(options);
    this.isClosed = true;
  }

  closed() {
    return this.isClosed;
  }

  wakeup() {
    this.woken = true;
  }

  ensureNotClosed() {
    if (this.isClosed) throw new IllegalStateError('This consumer has already been closed.');
  }
}

module.exports = { MockConsumer };
