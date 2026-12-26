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

// Use case: a deploy stops an application with SIGTERM. It interrupts its
// poll with wakeup(), commits what it handled, closes, and Node exits; the
// group hands its partitions over at once. With group.instance.id, a
// restart gets the same partitions back and the other instances see no
// reshuffle.

const assert = require('node:assert/strict');

const {
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  startApp,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('clean shutdown');

/**
 * The partitions an application of its own process holds, from what it
 * reported.
 *
 * @param {Record<string, unknown>[]} events
 */
function held(events) {
  /** @type {Set<string>} */
  const partitions = new Set();
  for (const e of events) {
    const list = /** @type {string[]} */ (e.partitions ?? []);
    if (e.event === 'assigned') for (const p of list) partitions.add(p);
    if (e.event === 'revoked') for (const p of list) partitions.delete(p);
  }
  return partitions;
}

it(
  'on SIGTERM the application commits what it handled, closes and exits 0 by itself; the instance waiting in the group takes the partition over at that commit within seconds',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 20));
    const group = freshName('group');
    const app = startApp(appConfigs(group), topic);
    await app.waitFor((e) => e.event === 'record' && e.offset === '19', 'offset 19');

    const standby = stringConsumer(appConfigs(group));
    await standby.subscribe([topic]);
    /** @type {bigint[]} */
    const offsets = [];
    await pollUntil(
      standby,
      () => standby.groupMetadata().generationId() > 0,
      () => {},
      'the standby joining',
    );
    assert.equal(standby.assignment().size, 0);

    const stopped = Date.now();
    app.child.kill('SIGTERM');
    const code = await app.exited;
    const exitMs = Date.now() - stopped;
    assert.equal(code, 0, app.stderr());
    assert.ok(exitMs < 10000, `exited ${exitMs} ms after SIGTERM`);
    assert.deepEqual(
      app.events.filter((e) => e.event === 'error'),
      [],
    );
    // close() gives the partition up through the listener.
    assert.deepEqual(
      app.events.slice(-3).map((e) => e.event),
      ['committed', 'revoked', 'closed'],
    );
    assert.equal(await committedOffset(group, tp(topic)), 20n);

    await pollUntil(
      standby,
      () => standby.assignment().size === 1,
      (record) => void offsets.push(record.offset),
      'the standby taking the partition over',
    );
    const takeoverMs = Date.now() - stopped;
    assert.ok(takeoverMs < 15000, `taken over ${takeoverMs} ms after SIGTERM, under the 45 s session timeout`);
    await produce(topic, values('after', 3));
    await pollUntil(
      standby,
      () => offsets.length === 3,
      (record) => void offsets.push(record.offset),
      'the three new records',
    );
    assert.deepEqual(offsets, [20n, 21n, 22n]);
  },
  TIMEOUT,
);

it(
  'with group.instance.id, a restart within the session timeout gets its partition back and the other instance keeps its own, with no revocation or new assignment',
  async () => {
    const topic = await newTopic('orders', 2);
    const group = freshName('group');
    const instance = freshName('instance');
    const app = startApp(appConfigs(group, { 'group.instance.id': instance }), topic);
    const other = stringConsumer(appConfigs(group, { 'group.instance.id': freshName('instance') }));
    /** @type {string[]} */
    const changes = [];
    await other.subscribe({
      topics: [topic],
      callback: {
        onPartitionsAssigned: ({ partitions }) => void (partitions.size > 0 && changes.push(`assigned ${[...partitions]}`)),
        onPartitionsRevoked: ({ partitions }) => void (partitions.size > 0 && changes.push(`revoked ${[...partitions]}`)),
      },
    });
    await pollUntil(
      other,
      () => other.assignment().size === 1 && held(app.events).size === 1,
      () => {},
      'the two instances holding a partition each',
    );
    const before = changes.length;
    const mine = [...other.assignment()].map(String);
    const its = [...held(app.events)];

    app.child.kill('SIGTERM');
    assert.equal(await app.exited, 0, app.stderr());
    // Two heartbeat intervals: a dynamic member's partition would have moved.
    const quiet = Date.now() + 11000;
    while (Date.now() < quiet) await other.poll(200);
    assert.deepEqual([...other.assignment()].map(String), mine);

    const restarted = startApp(appConfigs(group, { 'group.instance.id': instance }), topic);
    await restarted.waitFor((e) => e.event === 'assigned' && Array.isArray(e.partitions) && e.partitions.length > 0, 'its partition');
    assert.deepEqual([...held(restarted.events)], its);
    const settle = Date.now() + 2000;
    while (Date.now() < settle) await other.poll(200);
    assert.deepEqual([...other.assignment()].map(String), mine);
    assert.deepEqual(changes.slice(before), [], 'the other instance saw no change');
  },
  TIMEOUT,
);
