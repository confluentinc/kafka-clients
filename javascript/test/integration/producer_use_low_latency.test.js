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

// Use case: low latency, such as chat messages, notifications or price
// updates, where each record should reach Kafka as soon as it is sent. The
// application sets linger.ms=0, so a record goes out without waiting for
// others to fill its batch, and it waits for each delivery, with acks=all.
// Against a local broker, a record is then confirmed within a few
// milliseconds. linger.ms is the knob: at 100 ms, a lone record waits 100 ms
// for company before it goes, as Java's producer makes it wait.

const assert = require('node:assert/strict');

const { ProducerRecord } = require('@confluentinc/kafka-javascript/producer');
const { TIMEOUT, clientConfigs, newTopic, sleep, stringProducer, useCaseTests } = require('./_use_cases');

const it = useCaseTests('low latency');

/**
 * How long each of `count` lone records takes from send() to its delivery,
 * in milliseconds, sorted, with `lingerMs`; one record every 10 ms, after a
 * first one that fetches the topic's metadata.
 *
 * @param {string} topic
 * @param {number} lingerMs
 * @param {number} count
 */
async function deliveryTimes(topic, lingerMs, count) {
  const producer = stringProducer({ ...clientConfigs(), 'linger.ms': lingerMs, acks: 'all' });
  await (await producer.send(new ProducerRecord({ topic, key: 'warm-up', value: '' }))).get();
  const times = [];
  for (let i = 0; i < count; i++) {
    const started = process.hrtime.bigint();
    await (await producer.send(new ProducerRecord({ topic, key: `message-${i}`, value: `hello ${i}` }))).get();
    times.push(Number(process.hrtime.bigint() - started) / 1e6);
    await sleep(10);
  }
  await producer.close();
  return times.sort((a, b) => a - b);
}

/**
 * @param {number[]} sorted
 * @param {number} fraction
 */
function percentile(sorted, fraction) {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))];
}

it(
  'with linger.ms=0 each record is confirmed within a few milliseconds; with linger.ms=100 a lone record waits 100 ms first, as with Java',
  async () => {
    const topic = await newTopic('chat');
    const fast = await deliveryTimes(topic, 0, 200);
    const lingering = await deliveryTimes(topic, 100, 20);
    const summary = (/** @type {number[]} */ times) =>
      `median ${percentile(times, 0.5).toFixed(1)} ms, p99 ${percentile(times, 0.99).toFixed(1)} ms, min ${times[0].toFixed(1)} ms`;
    console.log(`linger.ms=0: ${summary(fast)}; linger.ms=100: ${summary(lingering)}`);
    assert.ok(percentile(fast, 0.5) < 20, `linger.ms=0: ${summary(fast)}`);
    assert.ok(percentile(fast, 0.99) < 200, `linger.ms=0: ${summary(fast)}`);
    assert.ok(lingering[0] >= 95, `linger.ms=100: ${summary(lingering)}`);
  },
  TIMEOUT,
);
