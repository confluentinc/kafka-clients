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

// Use case: an application pushes records live to browsers over WebSockets.
// When the browsers fall behind and its send buffer fills, it pauses its
// partitions and keeps polling, so it stays in the group; when the buffer
// drains, it resumes.

const assert = require('node:assert/strict');

const { DEADLINE_MS, TIMEOUT, appConfigs, freshName, newTopic, produce, stringConsumer, useCaseTests, values } = require('./_use_cases');

const it = useCaseTests('backpressure');

it(
  'pausing at a full send buffer and resuming once it drains: no record while paused, every record delivered once, in order',
  async () => {
    const topic = await newTopic('ticks');
    await produce(topic, values('tick', 60));
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'max.poll.records': 5 }));
    await consumer.subscribe([topic]);
    const HIGH = 10;
    const LOW = 2;
    /** @type {string[]} what the slow browser has not taken yet */
    const buffer = [];
    /** @type {string[]} */
    const delivered = [];
    const browser = setInterval(() => {
      const value = buffer.shift();
      if (value !== undefined) delivered.push(value);
    }, 15);
    let pauses = 0;
    let resumes = 0;
    let readWhilePaused = 0;
    let mostBuffered = 0;
    try {
      const deadline = Date.now() + DEADLINE_MS;
      while (delivered.length < 60) {
        assert.ok(Date.now() < deadline, `delivered ${delivered.length} of 60 within ${DEADLINE_MS / 1000} s`);
        const paused = consumer.paused().size > 0;
        const records = await consumer.poll(50);
        if (paused) readWhilePaused += records.count();
        for (const record of records) buffer.push(String(record.value));
        mostBuffered = Math.max(mostBuffered, buffer.length);
        if (!paused && buffer.length >= HIGH) {
          await consumer.pause(consumer.assignment());
          pauses++;
        } else if (paused && buffer.length <= LOW) {
          await consumer.resume(consumer.paused());
          resumes++;
        }
      }
    } finally {
      clearInterval(browser);
    }
    assert.equal(readWhilePaused, 0);
    assert.ok(pauses > 0 && resumes > 0, `${pauses} pauses, ${resumes} resumes`);
    assert.ok(mostBuffered < HIGH + 5, `the buffer held ${mostBuffered} records`);
    assert.deepEqual(
      delivered,
      values('tick', 60).map((r) => r.value),
    );
  },
  TIMEOUT,
);
