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

// Use case: an application that needs more parallel work than it has
// partitions, and order only per key, such as events per customer. Within a
// partition it handles the records of different keys at the same time and
// those of one key one after another, so records finish out of offset order.
// It keeps polling while work runs, and commits only up to the first record
// that has not finished: the offsets below it are all done, while those above
// it may be. After a crash the restart reads again from that offset: nothing
// is lost, and only records that had finished out of order are repeated.

const assert = require('node:assert/strict');

const { TopicPartitionMap } = require('@confluentinc/kafka-javascript/common');
const { OffsetAndMetadata } = require('@confluentinc/kafka-javascript/consumer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  produce,
  sleep,
  stringConsumer,
  tp,
  useCaseTests,
} = require('./_use_cases');

/** @typedef {import('@confluentinc/kafka-javascript/consumer').ConsumerRecord<string, string>} StringRecord */
/** @typedef {import('@confluentinc/kafka-javascript/consumer').KafkaConsumer<string, string>} StringConsumer */

const it = useCaseTests('parallel by key');

const KEYS = ['customer-0', 'customer-1', 'customer-2', 'customer-3'];
/** How long a record of `customer-0` takes, in ms; the others take 1 ms. */
const SLOW_MS = 40;

/**
 * `count` records to partition 0, the keys in turn, each value its key and
 * its number within the key.
 *
 * @param {number} count
 */
function events(count) {
  return Array.from({ length: count }, (_, i) => {
    const key = KEYS[i % KEYS.length] ?? '';
    return { key, value: `${key}:${Math.floor(i / KEYS.length)}`, partition: 0 };
  });
}

/**
 * The application: one chain of work per key, and the offset below which
 * every record is done.
 */
class ParallelByKey {
  /** @type {Map<string, Promise<void>>} */
  chains = new Map();
  /** @type {Set<bigint>} the offsets whose work is done */
  done = new Set();
  /** @type {string[]} the values, in the order their work finished */
  finished = [];
  /** @type {bigint | null} the first offset not done: what the application commits */
  next = null;
  running = 0;
  mostAtOnce = 0;
  stopped = false;

  /**
   * @param {StringConsumer} consumer
   * @param {string} topic
   */
  constructor(consumer, topic) {
    this.consumer = consumer;
    this.topic = topic;
  }

  /** @param {StringRecord} record */
  submit(record) {
    if (this.next === null) this.next = record.offset;
    const key = String(record.key);
    const work = async () => {
      this.running++;
      this.mostAtOnce = Math.max(this.mostAtOnce, this.running);
      await sleep(key === KEYS[0] ? SLOW_MS : 1);
      this.running--;
      // Work that finishes after a crash never reaches the database.
      if (this.stopped) return;
      this.done.add(record.offset);
      this.finished.push(String(record.value));
    };
    this.chains.set(key, (this.chains.get(key) ?? Promise.resolve()).then(work));
  }

  /** Commits up to the first record not done, when that moved. */
  async commit() {
    if (this.next === null) return;
    const before = this.next;
    while (this.done.has(this.next)) this.next++;
    if (this.next === before) return;
    await this.consumer.commitSync(new TopicPartitionMap([[tp(this.topic), new OffsetAndMetadata(this.next)]]));
  }

  /**
   * Polls, hands the records out and commits, until `until()` holds.
   *
   * @param {() => boolean} until
   */
  async run(until) {
    const deadline = Date.now() + DEADLINE_MS;
    while (!until()) {
      assert.ok(Date.now() < deadline, `${this.done.size} records done within ${DEADLINE_MS / 1000} s`);
      for (const record of await this.consumer.poll(20)) this.submit(record);
      await this.commit();
    }
  }
}

/**
 * The values of `key` among `values`, in their order there.
 *
 * @param {string[]} values
 * @param {string} key
 */
function ofKey(values, key) {
  return values.filter((value) => value.startsWith(`${key}:`));
}

it(
  'records of different keys run at the same time and finish out of offset order, those of one key in order; every record is handled once and the commit reaches the end',
  async () => {
    const topic = await newTopic('customer-events');
    const all = events(40);
    await produce(topic, all);
    const group = freshName('group');
    const app = new ParallelByKey(stringConsumer(appConfigs(group, { 'max.poll.records': 8 })), topic);
    await app.consumer.subscribe([topic]);

    await app.run(() => app.done.size >= all.length);
    await app.commit();
    await app.consumer.close();

    for (const key of KEYS)
      assert.deepEqual(
        ofKey(app.finished, key),
        ofKey(
          all.map((record) => record.value),
          key,
        ),
        `${key} in order`,
      );
    assert.equal(new Set(app.finished).size, all.length, 'each record once');
    assert.notDeepEqual(
      app.finished,
      all.map((record) => record.value),
      'records finished out of offset order',
    );
    assert.ok(app.mostAtOnce > 1, `at most ${app.mostAtOnce} records ran at once`);
    assert.equal(await committedOffset(group, tp(topic)), BigInt(all.length));
  },
  TIMEOUT,
);

it(
  'a crash while the slow key lags: the commit stopped at its first unfinished record, so the restart reads from there, loses nothing, and repeats only records that had finished out of order',
  async () => {
    const topic = await newTopic('customer-events');
    const all = events(40);
    await produce(topic, all);
    const group = freshName('group');

    const first = new ParallelByKey(stringConsumer(appConfigs(group, { 'max.poll.records': 8 })), topic);
    await first.consumer.subscribe([topic]);
    // The fast keys' 30 records are done, the slow key's first two.
    await first.run(() => first.done.size >= 32);
    // The process dies: the work in progress is lost, and nothing more is committed.
    first.stopped = true;
    await first.consumer.close();

    const committed = await committedOffset(group, tp(topic));
    assert.ok(committed !== null, 'the first run committed');
    const doneBefore = [...first.done];
    assert.ok(
      doneBefore.some((offset) => offset >= committed),
      `records past the commit ${committed} had finished: ${doneBefore.sort((a, b) => Number(a - b))}`,
    );
    for (let offset = 0n; offset < committed; offset++) assert.ok(first.done.has(offset), `offset ${offset}, below the commit, was done`);

    const second = new ParallelByKey(stringConsumer(appConfigs(group, { 'max.poll.records': 8 })), topic);
    await second.consumer.subscribe([topic]);
    await second.run(() => second.done.size >= all.length - Number(committed));
    await second.commit();
    await second.consumer.close();

    assert.equal(Math.min(...[...second.done].map(Number)), Number(committed), 'the restart starts at the commit');
    const handled = new Set([...first.done, ...second.done]);
    assert.equal(handled.size, all.length, 'nothing lost');
    const repeated = doneBefore.filter((offset) => second.done.has(offset)).sort((a, b) => Number(a - b));
    assert.deepEqual(
      repeated,
      doneBefore.filter((offset) => offset >= committed).sort((a, b) => Number(a - b)),
      'only what had finished past the commit is repeated',
    );
    assert.equal(await committedOffset(group, tp(topic)), BigInt(all.length));
  },
  TIMEOUT,
);
