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

// Failure: shutting down goes wrong. close() while Kafka is down ends within
// its timeout; a process killed without close() keeps its partitions until
// the group's session timeout (45 s) passes, and then another instance takes
// them over at the last commit; an application that closes its consumer
// exits by itself. The test that stops the broker runs only on a test server
// this run started.

const assert = require('node:assert/strict');

const { CloseOptions } = require('@confluentinc/kafka-javascript/consumer');
const { brokerControl } = require('../_test_server');
const {
  SKIP,
  TIMEOUT,
  appConfigs,
  freshName,
  newTopic,
  pollUntil,
  produce,
  startApp,
  stringConsumer,
  useCaseTests,
  values,
} = require('./_use_cases');

const it = useCaseTests('shutdown trouble');
const CONTROL = brokerControl();
const SKIP_CONTROL =
  SKIP || (CONTROL === null ? 'KAFKA_TEST_CLUSTER or KAFKA_TEST_SERVER_PID is not set: no broker this run may stop' : false);
if (SKIP_CONTROL && !SKIP) console.log(`skipping the close-while-down use-case test: ${SKIP_CONTROL}`);

(SKIP_CONTROL ? test.skip : test)(
  'close() with a 3 s timeout while the broker is down, with offsets to auto-commit and a group to leave: it returns within the timeout without an error, as in Java, which logs the failed commit and leave instead',
  async () => {
    assert.ok(CONTROL);
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const consumer = stringConsumer(appConfigs(freshName('group'), { 'enable.auto.commit': true, 'auto.commit.interval.ms': 600000 }));
    await consumer.subscribe([topic]);
    let read = 0;
    await pollUntil(
      consumer,
      () => read === 5,
      () => void read++,
      'the five records',
    );
    await CONTROL.stop();
    try {
      const closing = Date.now();
      const outcome = await consumer.close({ option: CloseOptions.timeout({ timeout: 3000 }) }).then(
        () => 'closed',
        (/** @type {unknown} */ e) => e,
      );
      const ms = Date.now() - closing;
      assert.ok(ms < 4500, `close() took ${ms} ms; it ended with ${outcome}`);
      assert.equal(outcome, 'closed');
    } finally {
      await CONTROL.start();
    }
  },
  TIMEOUT,
);

it(
  'a process killed without close(): its partition moves to the waiting instance only after the 45 s session timeout, which goes on from the last commit',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const group = freshName('group');
    const app = startApp(appConfigs(group), topic);
    await app.waitFor((e) => e.event === 'record' && e.offset === '4', 'offset 4');
    await app.waitFor((e) => e.event === 'committed', 'its commit');

    const standby = stringConsumer(appConfigs(group));
    await standby.subscribe([topic]);
    await pollUntil(
      standby,
      () => standby.groupMetadata().generationId() > 0,
      () => {},
      'the standby joining',
    );
    assert.equal(standby.assignment().size, 0);

    const killed = Date.now();
    app.child.kill('SIGKILL');
    await app.exited;
    /** @type {bigint[]} */
    const offsets = [];
    const deadline = killed + 90000;
    while (standby.assignment().size === 0) {
      assert.ok(Date.now() < deadline, 'the partition did not move within 90 s');
      for (const record of await standby.poll(500)) offsets.push(record.offset);
    }
    const movedMs = Date.now() - killed;
    assert.ok(movedMs >= 30000, `moved after ${movedMs} ms, before the session timeout`);

    await produce(topic, values('after', 1));
    await pollUntil(
      standby,
      () => offsets.length === 1,
      (record) => void offsets.push(record.offset),
      'the record written after the kill',
    );
    assert.deepEqual(offsets, [5n]);
  },
  TIMEOUT,
);

it(
  'an application that stops by itself and closes its consumer exits on its own, with code 0, soon after close() returns',
  async () => {
    const topic = await newTopic('orders');
    await produce(topic, values('order', 5));
    const app = startApp(appConfigs(freshName('group')), topic, 5);
    const code = await app.exited;
    assert.equal(code, 0, app.stderr());
    assert.deepEqual(
      app.events.filter((e) => e.event === 'record').map((e) => e.offset),
      ['0', '1', '2', '3', '4'],
    );
    assert.equal(app.events[app.events.length - 1]?.event, 'closed');
  },
  TIMEOUT,
);
