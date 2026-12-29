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

// Use case: an exactly-once application counts page views per page in
// windows of ten seconds of event time, and sends each window's count once,
// when the window is over, as Kafka Streams' suppress(untilWindowCloses)
// does: its readers, a billing or an alerting service, get one final number
// per window rather than a running count. The open windows' counts are kept
// in a compacted changelog topic, written in the same transaction as the
// input's offsets. Once the newest event time passes a window's end, the
// application sends the window's final count and deletes the window from
// the changelog with a tombstone, in the same transaction. It crashes in a
// batch that closes a window, its final counts sent but not committed: the
// restarted application rebuilds the open windows from the changelog at
// read_committed, reads the batch again and closes the window again, and
// readers at read_committed get each window's count once, and right.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  clientConfigs,
  freshName,
  newTopic,
  produce,
  readPartition,
  readTopic,
  stringConsumer,
  tp,
  transactionalProducer,
  useCaseTests,
} = require('./_use_cases');

const it = useCaseTests('window final results');

const WINDOW_MS = 10000;
const PAGES = 3;
const VIEWS = 60;
const START = Date.UTC(2026, 0, 1);

/**
 * The open windows' counts last committed to the changelog `topic`, read at
 * read_committed to its last stable offset.
 *
 * @param {string} topic
 * @returns {Promise<Map<string, number>>}
 */
async function openWindows(topic) {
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
    assert.ok(end !== null);
    /** @type {Map<string, number>} */
    const windows = new Map();
    const deadline = Date.now() + DEADLINE_MS;
    while ((await reader.position(partition)) < end) {
      assert.ok(Date.now() < deadline, `${topic} read to ${end} within ${DEADLINE_MS / 1000} s`);
      for (const record of await reader.poll(200)) {
        if (record.value === null) windows.delete(String(record.key));
        else windows.set(String(record.key), Number(record.value));
      }
    }
    return windows;
  } finally {
    await reader.close();
  }
}

/** The application: page views counted per page and window of event time. */
class WindowCounter {
  /** @param {{ group: string, transactionalId: string, views: string, changelog: string, counts: string }} names */
  constructor(names) {
    this.names = names;
    this.consumer = stringConsumer(appConfigs(names.group, { 'max.poll.records': 7 }));
    this.producer = transactionalProducer({ 'transactional.id': names.transactionalId });
    /** @type {Map<string, number>} `page@windowStart` to its count so far */
    this.windows = new Map();
    this.streamTime = 0;
    this.crashed = false;
    this.position = 0n;
  }

  async start() {
    await this.producer.initTransactions();
    this.windows = await openWindows(this.names.changelog);
    await this.consumer.subscribe([this.names.views]);
  }

  /**
   * Handles the next batch, if a poll returns one; with `crashOnClose`, the
   * application dies in a batch that closes a window, once the batch's
   * records are on the brokers, before the commit.
   *
   * @param {{ crashOnClose?: boolean }} [options]
   */
  async step({ crashOnClose = false } = {}) {
    const batch = await this.consumer.poll(200);
    if (batch.isEmpty()) return;
    await this.producer.beginTransaction();
    /** @type {Set<string>} */
    const touched = new Set();
    for (const record of batch) {
      const time = Number(record.timestamp);
      const window = `${record.key}@${time - (time % WINDOW_MS)}`;
      this.windows.set(window, (this.windows.get(window) ?? 0) + 1);
      touched.add(window);
      this.streamTime = Math.max(this.streamTime, time);
    }
    let closed = 0;
    for (const [window, count] of [...this.windows]) {
      if (Number(window.split('@')[1]) + WINDOW_MS > this.streamTime) continue;
      await this.producer.send(new ProducerRecord({ topic: this.names.counts, key: window, value: String(count) }));
      await this.producer.send(new ProducerRecord({ topic: this.names.changelog, key: window, value: null }));
      this.windows.delete(window);
      touched.delete(window);
      closed++;
    }
    for (const window of touched) {
      await this.producer.send(new ProducerRecord({ topic: this.names.changelog, key: window, value: String(this.windows.get(window)) }));
    }
    if (crashOnClose && closed > 0) {
      await this.producer.flush();
      await this.producer.close({ timeout: 0 });
      await this.consumer.close();
      this.crashed = true;
      return;
    }
    await this.producer.sendOffsetsToTransaction({ offsets: batch.nextOffsets(), groupMetadata: this.consumer.groupMetadata() });
    await this.producer.commitTransaction();
    this.position = batch.nextOffsets().get(tp(this.names.views))?.offset ?? this.position;
  }

  async close() {
    await this.consumer.close();
    await this.producer.close();
  }
}

it(
  "counts per page and window of event time, each window's final count sent once when the window is over, with a crash in a batch that closes a window: one final count per window, each right",
  async () => {
    const views = await newTopic('page-views');
    const changelog = await newTopic('page-view-windows', 1, { configs: { 'cleanup.policy': 'compact' } });
    const counts = await newTopic('page-view-counts');
    // A view a second for a minute, then one more twenty seconds later, which
    // closes the last window of the minute.
    const input = Array.from({ length: VIEWS }, (_, i) => ({ key: `page-${i % PAGES}`, value: `view-${i}`, timestamp: START + i * 1000 }));
    input.push({ key: 'page-0', value: `view-${VIEWS}`, timestamp: START + (VIEWS + 10) * 1000 });
    await produce(
      views,
      input.map((view) => ({ ...view, timestamp: BigInt(view.timestamp) })),
    );
    /** @type {Map<string, number>} */
    const expected = new Map();
    for (const view of input.slice(0, VIEWS)) {
      const window = `${view.key}@${view.timestamp - (view.timestamp % WINDOW_MS)}`;
      expected.set(window, (expected.get(window) ?? 0) + 1);
    }
    const names = { group: freshName('counter'), transactionalId: freshName('counter'), views, changelog, counts };

    const first = new WindowCounter(names);
    await first.start();
    const deadline = Date.now() + DEADLINE_MS;
    while (!first.crashed) {
      assert.ok(Date.now() < deadline, `a batch closing a window within ${DEADLINE_MS / 1000} s`);
      await first.step({ crashOnClose: true });
    }
    const second = new WindowCounter(names);
    await second.start();
    const rebuilt = second.windows.size;
    try {
      while (second.position < BigInt(input.length)) {
        assert.ok(Date.now() < deadline, `every view counted within ${DEADLINE_MS / 1000} s`);
        await second.step();
      }
    } finally {
      await second.close();
    }

    const finals = await readTopic(counts, 'read_committed', expected.size);
    const stored = (await readPartition(counts)).length;
    console.log(
      `${finals.length} final counts for ${expected.size} windows; the restart rebuilt ${rebuilt} open windows from the changelog; the counts topic holds ${stored} records, the crashed batch's finals among them`,
    );
    assert.deepEqual(
      finals.map((record) => [String(record.key), Number(record.value)]).sort(),
      [...expected].sort(),
      'one final count per window, each right',
    );
    assert.ok(stored > finals.length, "the crashed batch's final counts are in the log, but no reader at read_committed sees them");
    assert.deepEqual(
      [...(await openWindows(changelog)).keys()],
      [`page-0@${START + (VIEWS + 10) * 1000}`],
      'only the last window left open',
    );
  },
  TIMEOUT,
);
