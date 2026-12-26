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

// Use case: logs, metrics and analytics, where an occasional repeat is fine,
// leave the commits to auto-commit. Progress is saved on the interval and on
// close without a commit call; a crash repeats only what came after the last
// auto-commit.

const assert = require('node:assert/strict');

const {
  DEADLINE_MS,
  TIMEOUT,
  appConfigs,
  committedOffset,
  freshName,
  newTopic,
  pollUntil,
  produce,
  sleep,
  startApp,
  stringConsumer,
  tp,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('auto-commit');

it(
  'auto-commit saves progress on its interval and on close, with no commit call; a restart reads only what is new',
  async () => {
    const topic = await newTopic('logs');
    await produce(topic, values('log', 20));
    const group = freshName('group');

    // The application only polls: the committed offset reaches 20 on the
    // interval.
    const running = stringConsumer(appConfigs(group, { 'enable.auto.commit': true, 'auto.commit.interval.ms': 500 }));
    await running.subscribe([topic]);
    let seen = 0;
    /** @type {bigint | null} */
    let saved = null;
    const deadline = Date.now() + DEADLINE_MS;
    while (saved !== 20n) {
      assert.ok(
        Date.now() < deadline,
        `read ${seen} records, committed ${saved}: auto-commit did not save offset 20 within ${DEADLINE_MS / 1000} s`,
      );
      seen += (await running.poll(200)).count();
      if (seen === 20) saved = await committedOffset(group, tp(topic));
    }
    await running.close();

    await produce(topic, values('late', 5));
    const closing = stringConsumer(appConfigs(group, { 'enable.auto.commit': true, 'auto.commit.interval.ms': 600000 }));
    await closing.subscribe([topic]);
    /** @type {string[]} */
    const late = [];
    await pollUntil(
      closing,
      () => late.length === 5,
      (record) => void late.push(String(record.value)),
      'the 5 new records',
    );
    assert.deepEqual(
      late,
      values('late', 5).map((r) => r.value),
    );
    // The interval is ten minutes away: close saves the rest.
    await closing.close();
    assert.equal(await committedOffset(group, tp(topic)), 25n);

    const restarted = stringConsumer(appConfigs(group, { 'enable.auto.commit': true }));
    await restarted.subscribe([topic]);
    let read = 0;
    await pollUntil(
      restarted,
      () => restarted.assignment().size === 1,
      () => void read++,
      'the restart being assigned the partition',
    );
    const quiet = Date.now() + 2000;
    while (Date.now() < quiet) read += (await restarted.poll(200)).count();
    assert.equal(read, 0, 'records read again after close saved them');
  },
  TIMEOUT,
);

it(
  'after a crash, the next instance repeats only the records after the last auto-commit',
  async () => {
    const topic = await newTopic('metrics');
    await produce(topic, values('before', 10));
    const group = freshName('group');
    const configs = appConfigs(group, { 'enable.auto.commit': true, 'auto.commit.interval.ms': 5000 });
    const app = startApp(configs, topic);
    await app.waitFor((e) => e.event === 'record' && e.offset === '9', 'offset 9');
    const deadline = Date.now() + DEADLINE_MS;
    while ((await committedOffset(group, tp(topic))) !== 10n) {
      assert.ok(Date.now() < deadline, 'no auto-commit of offset 10');
      await sleep(250);
    }
    await produce(topic, values('after', 10));
    await app.waitFor((e) => e.event === 'record' && e.offset === '19', 'offset 19');
    // The process dies before its next auto-commit, without closing.
    app.child.kill('SIGKILL');
    await app.exited;
    assert.equal(await committedOffset(group, tp(topic)), 10n);

    const next = stringConsumer(appConfigs(group));
    await next.subscribe([topic]);
    /** @type {string[]} */
    const repeated = [];
    await pollUntil(
      next,
      () => repeated.length === 10,
      (record) => void repeated.push(String(record.value)),
      'the 10 records after the last auto-commit',
    );
    assert.deepEqual(
      repeated,
      values('after', 10).map((r) => r.value),
    );
  },
  TIMEOUT,
);
