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

// Use case: the input holds repeats, events an upstream system sent twice,
// as one that writes at least once does after a retry or a restart, each
// with the event id it carries. Exactly-once processing does not remove them:
// it handles each record of the input once, and a repeat is a record of its
// own, so its result is written twice. The application drops them itself:
// it keeps the ids it has seen in a compacted topic, written in the same
// transaction as the batch's results and offsets, and skips an event whose
// id it has seen. When it starts, its initTransactions() aborts whatever the
// instance before it left open, and it rebuilds the ids at read_committed,
// so the ids of a crashed batch, aborted, do not count as seen. Readers then
// see each event once, even across a crash. (A real application also forgets
// ids after a while, to keep the set small.)

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  committedOffset,
  freshName,
  newTopic,
  nextBatch,
  produce,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('drop repeats');

const EVENTS = 30;
/** The events sent twice, and how many events later each repeat comes. */
const REPEATS = [
  [3, 1],
  [7, 5],
  [12, 14],
  [16, 2],
  [21, 6],
];

/** The input: `EVENTS` events, `event-n` keyed by account, with the repeats. */
function input() {
  /** @type {{ key: string, value: string }[]} */
  const events = Array.from({ length: EVENTS }, (_, i) => ({ key: `account-${i % 3}`, value: `event-${i}` }));
  // Repeats go in from the last, so that each one's place counts in events.
  for (const [event, later] of [...REPEATS].reverse()) {
    events.splice(event + later + 1, 0, { key: `account-${event % 3}`, value: `event-${event}` });
  }
  return events;
}

/**
 * The ids in the compacted topic `topic`, at read_committed, read to the last
 * stable offset.
 *
 * @param {string} topic
 * @returns {Promise<Set<string>>}
 */
async function seenIds(topic) {
  const reader = stringConsumer({
    ...clientConfigs(),
    'group.protocol': 'consumer',
    'isolation.level': 'read_committed',
    'auto.offset.reset': 'earliest',
  });
  try {
    const partition = tp(topic);
    await reader.assign([partition]);
    const end = (await reader.endOffsets([partition])).get(partition);
    assert.ok(end !== null, `no end offset for ${topic}`);
    /** @type {Set<string>} */
    const seen = new Set();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) seen.add(String(record.key));
    }
    return seen;
  } finally {
    await reader.close();
  }
}

/** An instance of the application. */
class Handler {
  /**
   * @param {{ group: string, transactionalId: string, input: string, output: string, seen: string | null }} names `seen`, the compacted topic of the ids seen, or null to keep none
   */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 6 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /** @type {Set<string>} */
    this.seen = new Set();
    this.done = 0;
    /** Repeats dropped in committed batches. */
    this.dropped = 0;
  }

  async start() {
    await this.producer.initTransactions();
    if (this.names.seen !== null) this.seen = await seenIds(this.names.seen);
    await this.consumer.subscribe([this.names.input]);
  }

  /**
   * Handles the next batch; with `crash`, the instance dies once the batch's
   * results are on the brokers, before the commit.
   *
   * @param {{ crash?: boolean }} [options]
   */
  async step({ crash = false } = {}) {
    const batch = await nextBatch(this.consumer);
    await this.producer.beginTransaction();
    let dropped = 0;
    for (const record of batch) {
      const id = String(record.value);
      if (this.names.seen !== null) {
        if (this.seen.has(id)) {
          dropped++;
          continue;
        }
        this.seen.add(id);
        await this.producer.send(new ProducerRecord({ topic: this.names.seen, key: id, value: `${record.offset}` }));
      }
      await this.producer.send(new ProducerRecord({ topic: this.names.output, key: record.key, value: `${id} applied` }));
    }
    if (crash) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.done += batch.count();
    this.dropped += dropped;
  }

  /** @param {number} count */
  async runUntilDone(count) {
    const deadline = Date.now() + DEADLINE_MS;
    while (this.done < count) {
      assert.ok(Date.now() < deadline, `${count} records within ${DEADLINE_MS / 1000} s`);
      await this.step();
    }
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  'repeats in the input dropped by the ids seen, kept in a compacted topic in the same transaction: after a crash mid-batch the next instance rebuilds them, and each event is applied once',
  async () => {
    const events = input();
    const topic = await newTopic('account-events');
    const output = await newTopic('account-events-applied');
    const seen = await newTopic('seen-event-ids', 1, { configs: { 'cleanup.policy': 'compact' } });
    await produce(topic, events);
    const names = { group: freshName('group'), transactionalId: freshName('handler-0'), input: topic, output, seen };

    const crashed = new Handler(names);
    await crashed.start();
    await crashed.step();
    await crashed.step();
    const atCommit = new Set(crashed.seen);
    await crashed.step({ crash: true });

    const restarted = new Handler(names);
    try {
      await restarted.start();
      assert.deepEqual(restarted.seen, atCommit, 'the ids seen at the last commit, none of the crashed batch');
      await restarted.runUntilDone(events.length - crashed.done);
    } finally {
      await restarted.close();
    }

    assert.equal(restarted.dropped + crashed.dropped, REPEATS.length);
    const applied = await readTopic(output, 'read_committed', EVENTS);
    assert.deepEqual(
      applied.map((record) => record.value),
      Array.from({ length: EVENTS }, (_, i) => `event-${i} applied`),
      'each event applied once, in order',
    );
    assert.equal(await committedOffset(names.group, tp(topic)), BigInt(events.length));
  },
  TIMEOUT,
);

it('without the ids seen, exactly-once processing writes each repeat as a record of its own: the repeated events are applied twice', async () => {
  const events = input();
  const topic = await newTopic('account-events');
  const output = await newTopic('account-events-applied');
  await produce(topic, events);
  const handler = new Handler({ group: freshName('group'), transactionalId: freshName('handler-0'), input: topic, output, seen: null });
  try {
    await handler.start();
    await handler.runUntilDone(events.length);
  } finally {
    await handler.close();
  }

  const applied = await readTopic(output, 'read_committed', events.length);
  assert.equal(applied.length, EVENTS + REPEATS.length);
  /** @type {Map<string, number>} */
  const times = new Map();
  for (const record of applied) times.set(String(record.value), (times.get(String(record.value)) ?? 0) + 1);
  assert.deepEqual(
    [...times].filter(([, count]) => count > 1).map(([value]) => value),
    REPEATS.map(([event]) => `event-${event} applied`),
  );
});
