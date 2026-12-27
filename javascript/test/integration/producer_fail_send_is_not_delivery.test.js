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

// Failure: the application treats `await producer.send()` as "the record is
// in Kafka", a habit from KafkaJS, whose send() resolved at delivery. Here
// send()'s Promise means only that the producer took the record (README,
// "send in two steps"); delivery is the future's, or the callback's. With
// Kafka not answering (the broker paused: connections open, nothing
// answered, as in a network cut), `await send()` resolves at once, and the
// record fails afterwards, after delivery.timeout.ms, with TimeoutError: a
// service that answered "OK" once send() resolved told its caller something
// false. Code that never looks at the future or a callback (fire and forget)
// hears nothing of the failures, no exception and no unhandled rejection;
// only the producer's record-error-total counts them. The fix is to await
// the future's get() before answering, or to handle the error in a callback.

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const path = require('node:path');

const { ExecutionError } = require('@confluentinc/kafka-javascript');
const { TimeoutError } = require('@confluentinc/kafka-javascript/common/errors');
const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { brokerControl } = require('../_test_server');
const { waitForBroker } = require('./_fetch_records');
const { BOOTSTRAP, DEADLINE_MS, SKIP, TIMEOUT, clientConfigs, newTopic, sleep, stringProducer, useCaseTests } = require('./_use_cases');

useCaseTests('send is not delivery');
const CONTROL = brokerControl();
if (!SKIP && CONTROL === null)
  console.log('skipping the send is not delivery use-case tests: they pause the broker, which this run did not start');
const it = SKIP || CONTROL === null ? test.skip : test;

const DELIVERY_TIMEOUT_MS = 4000;
const CONFIGS = { 'delivery.timeout.ms': DELIVERY_TIMEOUT_MS, 'request.timeout.ms': 2000, 'linger.ms': 0 };
// The fire-and-forget app needs about 9 s with the broker paused (its 7 s
// wait, then close(), which returns as Java's does); the broker is unpaused
// after this long whatever the app does, so a stuck app cannot leave it paused.
const PAUSED_MS = 30000;

/**
 * Runs `body` with the broker paused, unpausing it afterwards whatever
 * happens.
 *
 * @template T
 * @param {() => Promise<T>} body
 * @returns {Promise<T>}
 */
async function withBrokerPaused(body) {
  const control = /** @type {NonNullable<typeof CONTROL>} */ (CONTROL);
  control.pause();
  try {
    return await body();
  } finally {
    control.unpause();
    await waitForBroker(BOOTSTRAP);
  }
}

// An application that fires and forgets: it awaits each send() and nothing
// else, and reports record-error-total. Node ends a process on an unhandled
// rejection, so a rejection it did not handle would end it with code 1.
const FIRE_AND_FORGET = `
const readline = require('node:readline');
const { StringSerializer } = require('@confluentinc/kafka-javascript/common/serialization');
const { KafkaProducer, ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
(async () => {
  const producer = new KafkaProducer({ configs: JSON.parse(process.env.CONFIGS), keySerializer: new StringSerializer(), valueSerializer: new StringSerializer() });
  const topic = process.env.TOPIC;
  await (await producer.send(new ProducerRecord({ topic, value: 'warm-up' }))).get();
  console.log('ready');
  for await (const line of readline.createInterface({ input: process.stdin })) if (line === 'go') break;
  for (let i = 0; i < 20; i++) await producer.send(new ProducerRecord({ topic, value: 'event-' + i }));
  console.log('sent');
  await new Promise((resolve) => setTimeout(resolve, ${DELIVERY_TIMEOUT_MS + 3000}));
  const [, errors] = [...producer.metrics()].find(([name]) => name.name() === 'record-error-total' && name.group() === 'producer-metrics' && name.tags().size === 1);
  console.log('record-error-total ' + errors.metricValue());
  await producer.close();
})();
`;

it(
  'with Kafka not answering, `await send()` resolves at once and the record fails afterwards with TimeoutError: send() is not delivery',
  async () => {
    const topic = await newTopic('orders');
    const producer = stringProducer({ ...clientConfigs(), ...CONFIGS });
    await (await producer.send(new ProducerRecord({ topic, value: 'warm-up' }))).get();
    await withBrokerPaused(async () => {
      const started = Date.now();
      const future = await producer.send(new ProducerRecord({ topic, key: 'order-1', value: 'created' }));
      const accepted = Date.now() - started;
      assert.ok(accepted < 1000, `send() resolved after ${accepted} ms`);
      assert.equal(future.isDone(), false, 'not delivered when send() resolved');
      /** @type {unknown} */
      let failure;
      await assert.rejects(future.get(), (e) => {
        assert.ok(e instanceof ExecutionError, String(e));
        failure = e.cause;
        return true;
      });
      assert.ok(failure instanceof TimeoutError, String(failure));
      assert.match(failure.message, new RegExp(`^Expiring 1 record\\(s\\) for ${topic}-0:\\d+ ms has passed since batch creation`));
      const failedAfter = Date.now() - started;
      assert.ok(failedAfter >= DELIVERY_TIMEOUT_MS - 500, `the record failed after ${failedAfter} ms`);
    });
    await producer.close();
  },
  TIMEOUT,
);

it(
  'fire and forget: records that fail raise no exception and no unhandled rejection; only record-error-total counts them',
  async () => {
    const topic = await newTopic('events');
    const child = spawn(process.execPath, ['-e', FIRE_AND_FORGET], {
      cwd: path.join(__dirname, '..', '..'),
      env: { ...process.env, CONFIGS: JSON.stringify({ ...clientConfigs(), ...CONFIGS }), TOPIC: topic },
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (/** @type {string} */ chunk) => (stdout += chunk));
    child.stderr.setEncoding('utf8').on('data', (/** @type {string} */ chunk) => (stderr += chunk));
    /** @type {Promise<number | null>} */
    const exited = new Promise((resolve) => child.once('exit', (code) => resolve(code)));
    try {
      const deadline = Date.now() + DEADLINE_MS;
      while (!stdout.includes('ready')) {
        assert.ok(Date.now() < deadline, `the app did not get ready; stderr: ${stderr}`);
        await sleep(50);
      }
      const code = await withBrokerPaused(async () => {
        // end(), not write(): an open stdin pipe keeps Node alive after close().
        child.stdin.end('go\n');
        return Promise.race([exited, sleep(PAUSED_MS).then(() => `still running after ${PAUSED_MS} ms`)]);
      });
      assert.equal(code, 0, `the app ended with code ${code}; stderr: ${stderr}`);
      assert.deepEqual(stdout.trim().split('\n'), ['ready', 'sent', 'record-error-total 20']);
    } finally {
      child.kill('SIGKILL');
    }
  },
  TIMEOUT,
);
