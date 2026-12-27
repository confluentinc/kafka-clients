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

// Failure: the database the application writes to goes down, for longer
// than max.poll.interval.ms. An application that waited for it without
// polling would be put out of the group. This one does what Java's
// documentation advises: on the failed write it seeks each partition of the
// batch back to its first unwritten record, pauses its partitions and keeps
// polling, which returns nothing while paused and keeps it in the group;
// once the database answers, it resumes from those records. A partition the
// group gives it during the outage arrives unpaused, as in Java, so its
// rebalance listener pauses it; the partitions it keeps stay paused.

const assert = require('node:assert/strict');

const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerConfigs} ConsumerConfigs */

const it = useCaseTests('downstream outage');

const MAX_POLL_INTERVAL_MS = 3000;
const OUTAGE_MS = 8000;

/** The database: down when the test takes it down, or at a given write. */
class Database {
  /** @type {string[]} */
  rows = [];
  up = true;
  downAt = 0;
  upAt = 0;

  /**
   * @param {{ downAfter?: number, outageMs?: number }} [outage] at write
   *   `downAfter`, down for `outageMs`; otherwise only when the test says
   */
  constructor({ downAfter = -1, outageMs = 0 } = {}) {
    this.downAfter = downAfter;
    this.outageMs = outageMs;
  }

  /** @param {string} value */
  write(value) {
    if (this.rows.length === this.downAfter && this.downAt === 0) {
      this.down();
      setTimeout(() => this.restore(), this.outageMs).unref();
    }
    if (!this.up) throw new Error('database unavailable');
    this.rows.push(value);
  }

  down() {
    this.up = false;
    this.downAt = Date.now();
  }

  restore() {
    this.up = true;
    this.upAt = Date.now();
  }
}

/** One instance of the application. */
class Instance {
  paused = false;
  readWhilePaused = 0;
  /** @type {number | null} the member's generation when it paused */
  generationAtPause = null;
  /** @type {string[]} */
  events = [];
  /** @type {{ added: string[], alreadyPaused: string[] }[]} */
  assignments = [];

  /**
   * @param {string} group
   * @param {string} topic
   * @param {Database} db
   * @param {ConsumerConfigs} [extra]
   */
  constructor(group, topic, db, extra = {}) {
    this.topic = topic;
    this.db = db;
    this.consumer = stringConsumer(appConfigs(group, extra));
  }

  async start() {
    const { consumer } = this;
    await consumer.subscribe({
      topics: [this.topic],
      callback: {
        onPartitionsAssigned: async ({ partitions }) => {
          this.events.push(`assigned ${[...partitions]}`);
          this.assignments.push({ added: [...partitions].map(String), alreadyPaused: [...consumer.paused()].map(String) });
          // New partitions come unpaused: while the database is down, they wait too.
          if (!this.db.up) {
            await consumer.pause(partitions);
            this.paused = true;
          }
        },
        onPartitionsRevoked: ({ partitions }) => void this.events.push(`revoked ${[...partitions]}`),
        onPartitionsLost: ({ partitions }) => void this.events.push(`lost ${[...partitions]}`),
      },
    });
  }

  /** One turn of the loop: resume if the database is back, poll, write, commit. */
  async pollOnce() {
    const { consumer, db } = this;
    if (this.paused && db.up) {
      await consumer.resume(consumer.assignment());
      this.paused = false;
    }
    const records = await consumer.poll(100);
    if (this.paused) {
      this.readWhilePaused += records.count();
      return;
    }
    /** @type {Map<number, bigint>} each partition's first record not written */
    const unwritten = new Map();
    for (const record of records) {
      if (unwritten.size === 0 && this.#write(String(record.value))) continue;
      if (!unwritten.has(record.partition)) unwritten.set(record.partition, record.offset);
    }
    if (unwritten.size > 0) {
      // Back to the first unwritten records, and wait for the database while polling.
      for (const [partition, offset] of unwritten) await consumer.seek({ partition: tp(this.topic, partition), offset });
      await consumer.pause(consumer.assignment());
      this.paused = true;
      this.generationAtPause ??= consumer.groupMetadata().generationId();
    }
    await consumer.commitSync();
  }

  /** @param {string} value */
  #write(value) {
    try {
      this.db.write(value);
      return true;
    } catch {
      return false;
    }
  }
}

/**
 * Runs each instance's loop in turn until `done()` holds.
 *
 * @param {Instance[]} instances
 * @param {() => boolean} done
 * @param {string} what
 */
async function pollAll(instances, done, what) {
  const deadline = Date.now() + DEADLINE_MS;
  while (!done()) {
    assert.ok(Date.now() < deadline, `${what}: not within ${DEADLINE_MS / 1000} s`);
    for (const instance of instances) await instance.pollOnce();
  }
}

/**
 * The rows written from partition `partition`, whose values start
 * `p${partition}-`.
 *
 * @param {string[]} rows
 * @param {number} partition
 */
function rowsOf(rows, partition) {
  return rows.filter((row) => row.startsWith(`p${partition}-`));
}

it(
  'the database is down for longer than max.poll.interval.ms: the application pauses and keeps polling, keeps its partition and its place in the group, and resumes at the failed record; every record written once, in order',
  async () => {
    const topic = await newTopic('payments');
    const all = values('payment', 30);
    await produce(topic, all);
    const group = freshName('group');
    const db = new Database({ downAfter: 10, outageMs: OUTAGE_MS });
    const app = new Instance(group, topic, db, { 'max.poll.interval.ms': MAX_POLL_INTERVAL_MS, 'max.poll.records': 5 });
    await app.start();

    await pollAll([app], () => db.rows.length === all.length, 'every row');
    const generation = app.consumer.groupMetadata().generationId();
    await app.consumer.close();

    assert.ok(db.upAt - db.downAt >= OUTAGE_MS - 100, `the outage lasted ${db.upAt - db.downAt} ms`);
    assert.deepEqual(
      db.rows,
      all.map((record) => record.value),
      'each record once, in order',
    );
    assert.equal(app.readWhilePaused, 0, 'nothing returned while paused');
    assert.deepEqual(app.events, [`assigned ${tp(topic)}`, `revoked ${tp(topic)}`], 'no change in the group until close()');
    assert.notEqual(app.generationAtPause, null);
    assert.equal(generation, app.generationAtPause, 'the member epoch did not move');
    assert.equal(await committedOffset(group, tp(topic)), 30n);
  },
  TIMEOUT,
);

it(
  'a deploy stops one of two instances during the outage: the other takes over its partition, which arrives unpaused while the one it kept stays paused; once the database is back, each partition continues at its first unwritten record',
  async () => {
    const topic = await newTopic('orders', 2);
    const early = [...values('p0', 5, 0), ...values('p1', 5, 1)];
    const late = [0, 1].flatMap((partition) => Array.from({ length: 5 }, (_, i) => ({ partition, value: `p${partition}-${5 + i}` })));
    await produce(topic, early);
    const group = freshName('group');
    const db = new Database();
    const a = new Instance(group, topic, db);
    await a.start();
    await pollAll([a], () => db.rows.length === early.length, 'the early records');
    const b = new Instance(group, topic, db);
    await b.start();
    await pollAll([a, b], () => a.consumer.assignment().size === 1 && b.consumer.assignment().size === 1, 'the partition move');

    db.down();
    await produce(topic, late);
    await pollAll([a, b], () => a.paused && b.paused, 'both instances pausing');
    const [kept] = a.consumer.assignment();
    const [moved] = b.consumer.assignment();
    await b.consumer.close();
    await pollAll([a], () => a.consumer.assignment().size === 2, 'the other instance taking over');
    const pausedAfter = [...a.consumer.paused()].map(String).sort();
    const quietUntil = Date.now() + 3000;
    await pollAll([a], () => Date.now() > quietUntil, 'three quiet seconds');
    const rowsDuringOutage = db.rows.length;

    db.restore();
    await pollAll([a], () => db.rows.length === early.length + late.length, 'every row');
    await a.consumer.close();

    assert.deepEqual(
      a.assignments.at(-1),
      { added: [String(moved)], alreadyPaused: [String(kept)] },
      'the kept partition stayed paused; the new one came unpaused',
    );
    assert.deepEqual(pausedAfter, [String(kept), String(moved)].sort(), 'both paused once the listener ran');
    assert.equal(a.readWhilePaused + b.readWhilePaused, 0, 'nothing returned while paused');
    assert.equal(rowsDuringOutage, early.length);
    for (const partition of [0, 1]) {
      const expected = [...early, ...late].filter((record) => record.partition === partition).map((record) => record.value);
      assert.deepEqual(rowsOf(db.rows, partition), expected, `partition ${partition}: each record once, in order`);
    }
    assert.equal(db.rows.length, early.length + late.length);
    assert.equal(await committedOffset(group, tp(topic, 0)), 10n);
    assert.equal(await committedOffset(group, tp(topic, 1)), 10n);
  },
  TIMEOUT,
);
